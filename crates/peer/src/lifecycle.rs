//! The model lifecycle over the three abstractions: a deploy is placed on a device with the memory it asks for,
//! its image pulled, its container started, its engine made ready and its model loaded, each step a fact on the
//! stream with the command's correlation id; a job is an image run once; an undeploy and a stop end them. Progress
//! (a pull, the weights) is told to the handler as it happens and reaches the stream in order, before the outcome.
//! What the engine does on its own (exits, runs out of memory, fails) is forwarded from the runtime's events, under
//! the correlation id of the command that started the workload. The state is the fold of the facts, rebuilt from the
//! log at start and squared with what the engine still runs, then and on a timer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::{broadcast, Semaphore};
use windlet_node_door::auth::{holder_of_hash, Credential};
use windlet_node_door::{BestError, Emitter, Envelope, EventLog};
use windlet_node_engine::{Engine, EngineError, Kind, Message, Options, Source};
use windlet_node_gpu::{Compute, DeviceId, Gpu, Host};
use windlet_node_runtime::{
    Confinement, ContainerId, Event as RuntimeEvent, Isolation, Mount, Runtime, RuntimeError, Spec,
};

use crate::domain::Service;
use crate::holdings::Holdings;
use crate::images;
use crate::state::{JobPhase, Owner, Phase, Reservation, State};

/// The operator's say over the engines: their images (a pinned tag, a mirror; none means the engine's default), a
/// store of models (`WINDLET_NODE_MODEL_STORE`) beside the registry: a model found in it is served from it, seen
/// read-only, and nothing is pulled; one not found is pulled as before. And when a deploy or a job pulls its image.
#[derive(Clone, Debug, Default)]
pub struct Images {
    pub ollama: Option<String>,
    pub vllm: Option<String>,
    pub model_store: Option<String>,
    pub pull: Pull,
}

/// When a deploy or a job pulls its image: `Tags`, a reference by tag each time, since a tag may have moved, and one
/// pinned by digest only when it is not held; `Missing`, any image only when it is not held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Pull {
    #[default]
    Tags,
    Missing,
}

impl Images {
    fn for_engine(&self, kind: Kind) -> Option<&str> {
        match kind {
            Kind::Ollama => self.ollama.as_deref(),
            Kind::Vllm => self.vllm.as_deref(),
        }
    }
}

/// How the containers are confined, as the operator set it. A job of a credential with a share runs code from a
/// tenant, so it gets the closed box: no network, no capabilities and a read-only filesystem, a private tmpfs for
/// `/tmp` and every volume its image declares, no core dump, the driver's compute and utility capabilities alone,
/// under ceilings on host memory and tasks the operator sets (`WINDLET_NODE_JOB_MEMORY`, `WINDLET_NODE_JOB_PIDS`) and on
/// half the host's cores and 65536 open files. Any other job, the owner's or one whose credential was approved with
/// `--open-jobs`, keeps the network, a writable filesystem, the host's memory and cores, under the same capability
/// and privilege rules and the same task ceiling. An engine is confined as
/// an open job is, with its own ceilings (`WINDLET_NODE_ENGINE_MEMORY`, `WINDLET_NODE_ENGINE_PIDS`).
#[derive(Clone, Debug)]
pub struct Confine {
    pub job: Confinement,
    pub open_job: Confinement,
    pub engine: Confinement,
}

impl Default for Confine {
    fn default() -> Self {
        Self {
            job: Confinement::default(),
            open_job: Confinement::serving(),
            engine: Confinement::serving(),
        }
    }
}

/// Whether a job of `who` runs in the closed box: a credential with a share does, unless its approver opened it.
pub fn boxed(who: &Credential) -> bool {
    who.grant.memory_bytes.is_some() && !who.grant.open_jobs
}

/// How long the peer waits on an engine: to answer after its container started, to load a model, to unload one,
/// to answer a prompt.
#[derive(Clone, Copy, Debug)]
pub struct Patience {
    pub ready: Duration,
    pub load: Duration,
    pub unload: Duration,
    pub prompt: Duration,
}

impl Default for Patience {
    fn default() -> Self {
        Self {
            ready: Duration::from_secs(900),
            load: Duration::from_secs(3600),
            unload: Duration::from_secs(30),
            prompt: Duration::from_secs(600),
        }
    }
}

/// How often the state is squared with what the engine runs, for the exits the event feed may have missed.
const RECONCILE_EVERY: Duration = Duration::from_secs(30);

/// How many prompts a peer has in flight at once: each holds a blocking thread while the engine answers, and the
/// engines answer a few at a time anyway; the rest wait their turn, accepted, in order.
const PROMPTS_AT_ONCE: usize = 16;

/// How many prompts fetch their images at once, apart from the engine's turns: an address that answers slowly holds
/// one of these, never a turn other holders' prompts wait for.
const FETCHING_AT_ONCE: usize = 4;

/// The most runtime events kept for containers the state does not know yet: a job can exit before its start is
/// told, and its exit is replayed once it is.
const MAX_UNOWNED: usize = 64;

/// Why a workload ended when whoever runs this peer took its credential back.
pub const TAKEN_BACK: &str = "its credential was taken back by whoever runs this peer";

/// The most of what a job printed that its end carries: twenty lines and 2000 characters, the end kept.
const OUTPUT_LINES: usize = 20;
const OUTPUT_CHARS: usize = 2000;

/// The last of `words` a job's end carries as `output`, whatever the runtime handed over: at most [`OUTPUT_LINES`]
/// lines and [`OUTPUT_CHARS`] characters, the end kept, since the last line is usually the one that matters; none
/// when nothing but whitespace was printed.
pub(crate) fn last_lines(words: &str) -> Option<String> {
    let words = words.trim();
    if words.is_empty() {
        return None;
    }
    let lines: Vec<&str> = words.lines().collect();
    let kept = lines[lines.len().saturating_sub(OUTPUT_LINES)..].join("\n");
    let count = kept.chars().count();
    Some(kept.chars().skip(count.saturating_sub(OUTPUT_CHARS)).collect())
}

/// Why a job stopped while its outputs were being stored ended so: what reached the store is not its outputs.
pub const STOPPED_STORING: &str = "stopped while its outputs were being stored: they were not stored, and anything under its key is not to be relied on";

/// A job whose outputs are being stored: what ends the transfer, and what tells its storing a stop came.
struct Storing {
    stop: Arc<std::sync::atomic::AtomicBool>,
    stopped: tokio::sync::Notify,
}

/// What became of a job's outputs.
enum Stored {
    /// In the store, or there were none to send.
    Done,
    /// The store did not take them, or they could not be read: why.
    Failed(String),
    /// A stop came first.
    Stopped,
    /// Its deadline came first.
    Late,
}

/// How long a job's outputs may take to be stored at `now`: what is left of its order's `deadline_seconds`, counted
/// from `started_at` (its JobStarted); none when the order set none here, and then the transfer's own bound holds
/// (a job a cloud placed is bounded by the cloud, which stops it at its deadline).
pub(crate) fn storing_for(
    started_at: Option<&str>,
    deadline_seconds: Option<u64>,
    now: OffsetDateTime,
) -> Option<Duration> {
    let started =
        started_at.and_then(|t| OffsetDateTime::parse(t, &time::format_description::well_known::Rfc3339).ok())?;
    let seconds = i64::try_from(deadline_seconds?).ok()?;
    let left = started.checked_add(time::Duration::seconds(seconds))? - now;
    Some(Duration::try_from(left).unwrap_or(Duration::ZERO))
}

pub struct Peer {
    pub gpu: Arc<dyn Gpu>,
    pub runtime: Arc<dyn Runtime>,
    pub engine: Arc<dyn Engine>,
    pub log: Arc<EventLog>,
    service: String,
    dataschemas: Arc<HashMap<String, String>>,
    completions: Arc<HashMap<String, std::collections::HashSet<String>>>,
    /// The host the peer itself reaches the engines at: where the containers' ports are bound, on this machine.
    engine_host: String,
    images: Images,
    patience: Patience,
    confine: Confine,
    pub state: Mutex<State>,
    /// Runtime events for containers the state did not know when they arrived, by container.
    unowned: Mutex<HashMap<ContainerId, RuntimeEvent>>,
    /// The tasks that follow the engine, so a peer that stops stops hearing.
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// The turns to prompt the engines, `PROMPTS_AT_ONCE` of them.
    prompts: Semaphore,
    /// The places to fetch a prompt's images, `FETCHING_AT_ONCE` of them, each held until its prompt has a turn, so
    /// the images in memory are bounded by both.
    fetching: Semaphore,
    /// What a credential holds across the door, for its share: this peer's own promises and every workspace's.
    holdings: Arc<Holdings>,
    /// The peer itself, for the placement step its queue starts (behavioralstate/spec#76).
    me: std::sync::OnceLock<std::sync::Weak<Peer>>,
    stepper: crate::queue::Stepper,
    /// One placement step at a time.
    steps: tokio::sync::Mutex<()>,
    /// The orders placed and starting (their image pulled, their container started), not yet told as started.
    /// Locked after `state` when both are held, never before.
    starting: Mutex<std::collections::HashSet<String>>,
    /// The waiting orders claimed for their end, by a stop admitted for one or by its expiry, until it is told: a step
    /// starts none of them, and nothing else ends them. Locked after `state` when both are held, never before.
    stopping: Mutex<std::collections::HashSet<String>>,
    /// The workloads admitted on a device a hold with `now` then cleared, before they started: each is ended, with
    /// the hold's reason, as soon as it starts.
    pub(crate) cleared: Mutex<HashMap<String, (String, String)>>,
    /// The command behind each order, by the order's id: what completes the command.
    keys: Mutex<HashMap<String, String>>,
    /// The holders whose credentials whoever runs this peer took back, ending their work: a job of theirs that was
    /// starting meanwhile is stopped as soon as it is told started.
    taken_back: Mutex<std::collections::HashSet<String>>,
    /// The jobs whose outputs are being stored, by job id: what a stop ends.
    storing: Mutex<HashMap<String, Arc<Storing>>>,
    /// The commands admitted from a credential held to the accelerators, until the order is told.
    held_to_accelerators: Mutex<std::collections::HashSet<String>>,
    /// The owner's use of each card, when the operator left it on.
    watch: Option<Arc<crate::availability::Watch>>,
    /// A job's inputs, outputs and disk, by its command's key, from admission to its start.
    pending_io: Mutex<HashMap<String, JobIo>>,
    /// The disk of each job that has one, by job, from when it is made until its end is told.
    job_disks: Mutex<HashMap<String, JobDisk>>,
    /// The disk promised to each job admitted with one and not yet given it, by job: room the runtime does not count
    /// until the disk is made.
    promised_disks: Arc<Mutex<HashMap<String, u64>>>,
    /// Whether a job may fetch from, and send to, a store over plain http on this host's loopback (a store on the
    /// same machine, as in a test); otherwise https only.
    store_cleartext: std::sync::atomic::AtomicBool,
}

#[derive(Deserialize)]
struct DeployData {
    model: String,
    engine: Kind,
    memory_bytes: u64,
    #[serde(default)]
    device: Option<String>,
    #[serde(default)]
    isolation: Option<Isolation>,
}

#[derive(Deserialize)]
struct PromptData {
    deployment: String,
    messages: Vec<Said>,
    #[serde(default)]
    max_tokens: Option<u32>,
    #[serde(default)]
    temperature: Option<f64>,
    #[serde(default)]
    stop: Vec<String>,
}

/// A turn as a prompt sends it: the images it shows are named by their address and digest, never sent.
#[derive(Deserialize)]
struct Said {
    role: String,
    content: String,
    #[serde(default)]
    images: Vec<images::At>,
}

#[derive(Deserialize)]
struct RunJobData {
    image: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    memory_bytes: Option<u64>,
    #[serde(default)]
    device: Option<String>,
    #[serde(default)]
    isolation: Option<Isolation>,
    /// How long it may wait for a device with its room; an order that says none is refused when there is none.
    #[serde(default)]
    queue_seconds: Option<u64>,
    /// How long its job may run before it is stopped.
    #[serde(default)]
    deadline_seconds: Option<u64>,
    /// The files the job finds under /in, each fetched from a URL such as a cloud signs for its store.
    #[serde(default)]
    inputs: Vec<InputData>,
    /// Where what the job leaves under /out goes, packed as one archive.
    #[serde(default)]
    outputs: Option<OutputData>,
    /// The size of the job's own disk, where its inputs land and its outputs are written.
    #[serde(default)]
    disk_bytes: Option<u64>,
}

/// One input: the URL it is fetched from, the path under /in it lands at, and its size when the sender knows it.
#[derive(Clone, Deserialize)]
pub(crate) struct InputData {
    pub url: String,
    pub path: String,
    #[serde(default)]
    pub bytes: Option<u64>,
}

/// Where the outputs go: a URL that takes the archive with a PUT, and the key it names in the store.
#[derive(Clone, Deserialize)]
pub(crate) struct OutputData {
    pub url: String,
    pub key: String,
}

/// A job's inputs, outputs and disk, held in memory from its admission to its start: the URLs are never recorded.
#[derive(Clone)]
pub(crate) struct JobIo {
    pub inputs: Vec<InputData>,
    pub outputs: Option<OutputData>,
    pub disk_bytes: u64,
}

/// A job's disk while it runs, and where its outputs go when it exits.
struct JobDisk {
    path: std::path::PathBuf,
    outputs: Option<OutputData>,
    /// Whether where its outputs go is known: not for a disk found after a restart without its record.
    known: bool,
}

/// A disk promised at admission, let go again when the admission is refused after it, unless kept.
pub(crate) struct Promise {
    disks: Arc<Mutex<HashMap<String, u64>>>,
    job: Option<String>,
}

impl Promise {
    /// The admission went through: the promise stands until the disk is made or the job ends.
    fn keep(&mut self) {
        self.job = None;
    }
}

impl Drop for Promise {
    fn drop(&mut self) {
        if let Some(job) = self.job.take() {
            self.disks.lock().unwrap().remove(&job);
        }
    }
}

/// The record a job's disk keeps of where its outputs go, in the disk's `peer/` beside /in and /out and outside what
/// the job's container sees, readable by the peer alone: what a restart reads back. It goes with the disk. A disk an
/// older peer made keeps it at its root, where it is read too.
const RECORD: &str = "peer/job.json";
const OLDER_RECORD: &str = "job.json";

/// Makes everything under `dir` readable by the job, whatever user it runs as and whatever the peer's umask made it:
/// every file readable by all, and runnable by all when its owner may run it, every directory readable and searchable
/// by all, nothing else of its mode changed. A link is left as it is and not followed.
fn open_to_the_job(dir: &std::path::Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let open = |path: &std::path::Path, more: u32| -> Result<(), String> {
            let meta = std::fs::symlink_metadata(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            let mode = meta.permissions().mode();
            if mode & more != more {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode((mode | more) & 0o7777))
                    .map_err(|e| format!("cannot open {} to the job: {e}", path.display()))?;
            }
            Ok(())
        };
        open(dir, 0o555)?;
        for entry in std::fs::read_dir(dir).map_err(|e| format!("cannot read {}: {e}", dir.display()))? {
            let entry = entry.map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
            let kind = entry.file_type().map_err(|e| e.to_string())?;
            if kind.is_dir() {
                open_to_the_job(&entry.path())?;
            } else if kind.is_file() {
                let runs = entry
                    .metadata()
                    .map(|m| m.permissions().mode() & 0o100 != 0)
                    .unwrap_or(false);
                open(&entry.path(), if runs { 0o555 } else { 0o444 })?;
            }
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Makes everything under `dir` readable by the peer, once it is the peer's: every file readable by its owner, every
/// directory readable and searchable by its owner, nothing else of its mode changed. A link is left as it is and not
/// followed. A file the job left `0000` is packed so.
fn open_to_the_peer(dir: &std::path::Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let open = |path: &std::path::Path, more: u32| -> Result<(), String> {
            let meta = std::fs::symlink_metadata(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            let mode = meta.permissions().mode();
            if mode & more != more {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode((mode | more) & 0o7777))
                    .map_err(|e| format!("cannot open {} to the peer: {e}", path.display()))?;
            }
            Ok(())
        };
        open(dir, 0o500)?;
        for entry in std::fs::read_dir(dir).map_err(|e| format!("cannot read {}: {e}", dir.display()))? {
            let entry = entry.map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
            let kind = entry.file_type().map_err(|e| e.to_string())?;
            if kind.is_dir() {
                open_to_the_peer(&entry.path())?;
            } else if kind.is_file() {
                open(&entry.path(), 0o400)?;
            }
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn keep_record(disk: &std::path::Path, outputs: Option<&OutputData>) -> Result<(), String> {
    let record = json!({ "outputs": outputs.map(|o| json!({ "url": o.url, "key": o.key })) });
    crate::tls::write_private(&disk.join(RECORD), &serde_json::to_vec(&record).unwrap_or_default())
        .map_err(|e| format!("the job's disk could not keep where its outputs go: {e}"))
}

/// Where a disk's job sends its outputs, as its record says: none when it has none to send, and nothing at all when
/// the record is gone.
fn read_record(disk: &std::path::Path) -> Option<Option<OutputData>> {
    let kept = std::fs::read(disk.join(RECORD)).or_else(|_| std::fs::read(disk.join(OLDER_RECORD)));
    let record: Value = serde_json::from_slice(&kept.ok()?).ok()?;
    serde_json::from_value(record["outputs"].clone()).ok()
}

/// The most disks `runtime` keeps at once, when as many are there already or promised to jobs admitted (`promised`),
/// each job counted once, so a disk being made, there and promised alike, is one: a disk past it would be refused
/// when it is made, so none is promised. Asks the file system: call it off the executor.
fn at_most_disks<'a>(runtime: &dyn Runtime, promised: impl IntoIterator<Item = &'a String>) -> Option<usize> {
    let most = runtime.most_disks()?;
    let mut ids: std::collections::HashSet<String> = runtime.disk_ids().into_iter().collect();
    ids.extend(promised.into_iter().cloned());
    (ids.len() >= most).then_some(most)
}

/// `why`, with every path on the job's disk at `disk` named as the job sees it: its `/in` and `/out` by those names,
/// anything else on it as the job's disk. A reason is told to whoever ordered the job, who has no business knowing
/// where on this host the disk is.
fn as_the_job_sees_it(why: &str, disk: &std::path::Path) -> String {
    let disk = disk.to_string_lossy();
    let mut told = String::new();
    let mut rest = why;
    while let Some(at) = rest.find(disk.as_ref()) {
        told.push_str(&rest[..at]);
        let after = &rest[at + disk.len()..];
        let end = after
            .find(|c: char| c == ':' || c.is_whitespace())
            .unwrap_or(after.len());
        let tail = &after[..end];
        match ["/in", "/out"]
            .iter()
            .any(|d| tail == *d || tail.starts_with(&format!("{d}/")))
        {
            true => told.push_str(tail),
            false => told.push_str("the job's disk"),
        }
        rest = &after[end..];
    }
    told.push_str(rest);
    told
}

/// The first input whose path another's takes too, or that lies under another's, which is a file and so no
/// directory: its index and why.
pub(crate) fn path_clash<'a>(paths: impl IntoIterator<Item = &'a str>) -> Option<(usize, String)> {
    let paths: Vec<&str> = paths.into_iter().collect();
    for (n, p) in paths.iter().enumerate() {
        for q in &paths[..n] {
            if p == q {
                return Some((
                    n,
                    format!("input path {p:?} is named twice: each input lands at a path of its own"),
                ));
            }
            let (short, long) = if p.len() < q.len() { (p, q) } else { (q, p) };
            if long.starts_with(&format!("{short}/")) {
                return Some((
                    n,
                    format!("input paths {q:?} and {p:?} clash: {short:?} is a file, so nothing lands under it"),
                ));
            }
        }
    }
    None
}

/// Whether `path` is a plain relative path under /in: no root, no `..`, no backslash, not empty.
pub(crate) fn is_relative(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\\')
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

impl RunJobData {
    /// Whether it goes through the queue: it asked to wait, or to be stopped at a deadline.
    fn queued(&self) -> bool {
        self.queue_seconds.is_some() || self.deadline_seconds.is_some()
    }
}

/// Where a deploy stands when it fails: before its start was told, with the container to stop if one was started
/// anyway; or after, when the state holds it.
enum Stage {
    BeforeStart(Option<ContainerId>),
    AfterStart,
}

/// The compute APIs any job may run on: a job names an image, not an engine, so any device will do.
pub(crate) fn any_compute() -> Vec<Compute> {
    vec![
        Compute::Cuda("0".into()),
        Compute::Rocm("0".into()),
        Compute::OneApi("0".into()),
        Compute::Metal,
        Compute::Vulkan,
        Compute::Cpu,
    ]
}

impl Peer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint: &str,
        engine_host: &str,
        service: &str,
        gpu: Arc<dyn Gpu>,
        runtime: Arc<dyn Runtime>,
        engine: Arc<dyn Engine>,
        log: Arc<EventLog>,
        images: Images,
        patience: Patience,
        confine: Confine,
    ) -> Self {
        Self {
            gpu,
            runtime,
            engine,
            log,
            service: service.into(),
            dataschemas: Arc::new(crate::domain::event_dataschemas(endpoint)),
            completions: Arc::new(crate::domain::completions()),
            engine_host: engine_host.into(),
            images,
            patience,
            confine,
            state: Mutex::new(State::default()),
            unowned: Mutex::new(HashMap::new()),
            tasks: Mutex::new(Vec::new()),
            prompts: Semaphore::new(PROMPTS_AT_ONCE),
            fetching: Semaphore::new(FETCHING_AT_ONCE),
            holdings: Arc::new(Holdings::default()),
            me: std::sync::OnceLock::new(),
            stepper: crate::queue::Stepper::default(),
            steps: tokio::sync::Mutex::new(()),
            starting: Mutex::new(std::collections::HashSet::new()),
            stopping: Mutex::new(std::collections::HashSet::new()),
            cleared: Mutex::new(HashMap::new()),
            taken_back: Mutex::new(std::collections::HashSet::new()),
            keys: Mutex::new(HashMap::new()),
            storing: Mutex::new(HashMap::new()),
            held_to_accelerators: Mutex::new(std::collections::HashSet::new()),
            watch: None,
            pending_io: Mutex::new(HashMap::new()),
            job_disks: Mutex::new(HashMap::new()),
            promised_disks: Arc::new(Mutex::new(HashMap::new())),
            store_cleartext: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Finds when the owner uses a card, with these thresholds.
    pub fn with_owner_use(mut self, thresholds: crate::availability::Thresholds) -> Self {
        self.watch = Some(Arc::new(crate::availability::Watch::new(thresholds)));
        self
    }

    /// Reads the owner's use of each card every few seconds, while the peer runs. Nothing when it is off.
    pub fn watch_owner(self: &Arc<Self>) {
        if self.watch.is_none() {
            return;
        }
        let me = self.clone();
        let sampling = tokio::spawn(async move {
            loop {
                me.sample().await;
                tokio::time::sleep(crate::availability::SAMPLE_EVERY).await;
            }
        });
        self.tasks.lock().unwrap().push(sampling);
    }

    /// One reading of the owner's use: the processes on each card that are not this peer's workloads. A card that
    /// turned free may let an order in. A driver that cannot say leaves the last reading as it was.
    pub async fn sample(&self) {
        let Some(watch) = self.watch.clone() else {
            return;
        };
        let gpu = self.gpu.clone();
        let usage = match tokio::task::spawn_blocking(move || gpu.usage()).await {
            Ok(Ok(u)) => u,
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "the accelerator library did not say who uses the cards");
                return;
            }
            Err(_) => return,
        };
        let peers = self.runtime.processes().await;
        let holds: std::collections::HashSet<DeviceId> = {
            let s = self.state.lock().unwrap();
            s.deployments
                .values()
                .map(|d| d.device.clone())
                .chain(s.jobs.values().filter_map(|j| j.device.clone()))
                .collect()
        };
        let readings = crate::availability::readings(&usage, peers.as_deref(), &holds);
        if watch.observe(std::time::Instant::now(), &readings) {
            self.kick();
        }
    }

    /// Lets a job fetch from, and send to, a store over plain http on this host's loopback.
    pub fn allow_store_cleartext(&self) {
        self.store_cleartext.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Measures shares against the whole door's holdings, not this peer's alone.
    pub fn with_holdings(mut self, holdings: Arc<Holdings>) -> Self {
        self.holdings = holdings;
        self
    }

    /// Registers what this peer has promised with the door's holdings, so a share is counted across surfaces.
    pub fn register_holdings(self: &Arc<Self>) {
        let _ = self.me.set(Arc::downgrade(self));
        let weak = Arc::downgrade(self);
        self.holdings.add(move |holder| {
            weak.upgrade()
                .map(|p| p.state.lock().unwrap().holdings_of(holder))
                .unwrap_or_default()
        });
    }

    /// Folds every fact the log holds into the state, then squares it with the engine. Run once, before the door
    /// opens, with the runtime's events already subscribed so nothing told meanwhile is lost.
    pub async fn rebuild(&self) {
        {
            let mut state = self.state.lock().unwrap();
            self.log.replay(|e| state.apply(e));
        }
        self.reconcile(true).await;
        self.recover_disks().await;
    }

    /// After a restart: each disk a running job still has is followed again, with where its outputs go as its record
    /// keeps it; every other, of a job that ended while the peer was down or never started, is removed.
    async fn recover_disks(&self) {
        let running: std::collections::HashSet<String> = {
            let s = self.state.lock().unwrap();
            s.jobs
                .values()
                .filter(|j| j.phase == JobPhase::Running)
                .map(|j| j.id.clone())
                .collect()
        };
        for id in self.runtime.disks() {
            match running.contains(&id).then(|| self.runtime.disk_at(&id)).flatten() {
                Some(path) => {
                    let record = read_record(&path);
                    self.job_disks.lock().unwrap().insert(
                        id,
                        JobDisk {
                            path,
                            known: record.is_some(),
                            outputs: record.flatten(),
                        },
                    );
                }
                None => {
                    tracing::info!(job = %id, "a job's disk no running job has is removed");
                    if let Err(e) = self.runtime.remove_disk(&id).await {
                        tracing::warn!(job = %id, error = %e, "a job's disk could not be removed");
                    }
                }
            }
        }
    }

    /// Squares the state with what the engine runs: a workload whose container is gone ended while nobody watched,
    /// and is told so now; a container the peer started but never told (it died in between) is stopped. After a
    /// restart (`restarted`), a deployment still starting has no handler left to finish it, and is failed; on the
    /// timer and after a lag it is left to its handler.
    pub async fn reconcile(&self, restarted: bool) {
        let running = match self.runtime.running().await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "the engine could not be asked what runs: the state is the log's");
                return;
            }
        };
        let (deployments, jobs) = {
            let s = self.state.lock().unwrap();
            (
                s.deployments.values().cloned().collect::<Vec<_>>(),
                s.jobs.values().cloned().collect::<Vec<_>>(),
            )
        };
        for d in &deployments {
            let em = self.emitter(&d.correlation);
            let alive = running.contains(&d.container);
            match (alive, d.phase) {
                (true, Phase::Ready) | (true, Phase::Ending) => {}
                (true, Phase::Starting) if !restarted => {}
                (true, Phase::Starting) => {
                    self.fail_deployment(
                        &em,
                        &d.id,
                        &d.model,
                        "the peer restarted before the deployment was ready",
                        "deploy it again",
                        Stage::AfterStart,
                    )
                    .await
                }
                (false, phase) => {
                    if !self.claim_deployment(&d.id) {
                        continue;
                    }
                    // The engine may still hold the model (an engine outside any container): ask it to let go.
                    let _ = tokio::time::timeout(
                        self.patience.unload,
                        self.engine.unload(d.engine, &self.engine_base(d.port), &d.model),
                    )
                    .await;
                    if phase == Phase::Starting {
                        self.tell(
                            &em,
                            "DeploymentFailed",
                            json!({ "deployment": d.id, "model": d.model, "reason": "the container is not running and the deployment was not ready; its exit was not observed", "fix": "deploy it again" }),
                        );
                    } else {
                        self.tell(
                            &em,
                            "DeploymentEnded",
                            json!({ "deployment": d.id, "model": d.model, "exit_code": null, "reason": "the container is not running; its exit was not observed" }),
                        );
                    }
                }
            }
        }
        for j in &jobs {
            if !running.contains(&j.container) && self.job_running(&j.id) {
                self.tell(
                    &self.emitter(&j.correlation),
                    "JobFailed",
                    json!({ "job": j.id, "image": j.image.0, "reason": "the container is not running; its exit was not observed", "fix": "run it again" }),
                );
            }
        }
        let known: Vec<ContainerId> = deployments
            .iter()
            .map(|d| d.container.clone())
            .chain(jobs.iter().map(|j| j.container.clone()))
            .collect();
        for orphan in running.iter().filter(|c| !known.contains(c)) {
            if self.unowned.lock().unwrap().contains_key(orphan) {
                continue;
            }
            tracing::warn!(container = %orphan.0, "a container of this peer that no workload claims is stopped");
            if let Err(e) = self.runtime.stop(orphan).await {
                tracing::warn!(container = %orphan.0, error = %e, "the orphan could not be stopped");
            }
        }
    }

    /// Follows the runtime's events for as long as the peer runs, telling each as a fact under the correlation id
    /// of the command it belongs to, and squares the state with the engine on a timer.
    pub fn follow(self: &Arc<Self>, mut rx: broadcast::Receiver<RuntimeEvent>) {
        let me = self.clone();
        let listening = tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(e) => me.on_runtime(e).await,
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(
                            missed = n,
                            "the engine's events outran the peer; squaring with the engine"
                        );
                        me.reconcile(false).await;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        let me = self.clone();
        let squaring = tokio::spawn(async move {
            loop {
                tokio::time::sleep(RECONCILE_EVERY).await;
                me.reconcile(false).await;
                me.kick();
            }
        });
        self.tasks.lock().unwrap().extend([listening, squaring]);
    }

    /// Stops following the engine: what happens after this is told by the next peer over the same log.
    pub fn halt(&self) {
        for t in self.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
    }

    pub fn emitter(&self, correlation: &str) -> Emitter {
        Emitter::new(self.log.clone(), &self.service, correlation, self.dataschemas.clone())
            .with_completions(self.completions.clone())
    }

    /// Tells a fact: appended to the log, then folded into the state. A fact about a workload, told by an emitter
    /// that speaks for no command, completes the command that made the workload when its type says so. Never
    /// called with the state locked.
    fn tell(&self, em: &Emitter, r#type: &str, data: Value) -> Envelope {
        let workload = data["deployment"].as_str().or(data["job"].as_str()).map(str::to_string);
        let e = em.emit(r#type, data);
        if let Some(w) = workload {
            em.completes_workload(&w, r#type);
        }
        self.state.lock().unwrap().apply(&e);
        // A job that ended otherwise than by its exit (stopped, failed, past its deadline) leaves its disk behind.
        if matches!(r#type, "JobFailed" | "JobStopped") {
            if let Some(job) = e.data["job"].as_str() {
                self.promised_disks.lock().unwrap().remove(job);
            }
            let gone = e.data["job"]
                .as_str()
                .and_then(|j| self.job_disks.lock().unwrap().remove(j).map(|_| j.to_string()));
            if let (Some(job), Some(me)) = (gone, self.me.get().and_then(|m| m.upgrade())) {
                tokio::spawn(async move {
                    let _ = me.runtime.remove_disk(&job).await;
                });
            }
        }
        // A workload that ended may have freed the device an order waits for.
        if matches!(
            r#type,
            "JobFinished"
                | "JobFailed"
                | "JobStopped"
                | "Undeployed"
                | "DeploymentEnded"
                | "DeploymentFailed"
                | "OutOfMemory"
        ) {
            self.kick();
        }
        e
    }

    /// Claims the waiting order `id` for its end, by a stop or by its expiry, with the state's lock held by the caller:
    /// no step starts it then, and nothing else ends it, until the claimant tells its end and lets the claim go.
    /// Refused for an order that is starting, or already claimed.
    fn claim_end(&self, id: &str) -> Result<(), BestError> {
        if self.starting.lock().unwrap().contains(id) {
            return Err(BestError::bad_request(
                "ALREADY_STARTING",
                format!("order {id} is starting: stop it once JobStarted says it runs"),
            )
            .with_details(json!({ "job": id })));
        }
        if !self.stopping.lock().unwrap().insert(id.to_string()) {
            return Err(BestError::bad_request(
                "ALREADY_STOPPING",
                format!("order {id} is already ending: its JobStopped or JobFailed event follows"),
            )
            .with_details(json!({ "job": id })));
        }
        Ok(())
    }

    /// The orders claimed for their end and not yet told, for a test to see the claim let go.
    #[cfg(test)]
    pub fn ending(&self) -> std::collections::HashSet<String> {
        self.stopping.lock().unwrap().clone()
    }

    /// Starts a placement step of this peer's queue, unless one runs.
    fn kick(&self) {
        if let Some(me) = self.me.get() {
            crate::queue::kick(me);
        }
    }

    /// The emitter of the command behind order `o`: its correlation, its key when known, and what completes it.
    fn order_emitter(&self, o: &crate::state::Order) -> Emitter {
        let key = self.keys.lock().unwrap().get(&o.id).cloned().unwrap_or_default();
        let completes: Vec<String> = self
            .completions
            .get("RunJob")
            .map(|c| c.iter().cloned().collect())
            .unwrap_or_default();
        self.emitter(&o.correlation).with_key(&key).with_completes(&completes)
    }

    /// One placement step of this peer's queue at `now`: an order waiting past its `queue_seconds` ends unplaced; a
    /// job running past its `deadline_seconds` is stopped; then every order that waits, oldest first, is started on
    /// a device of this peer with its room, an order that does not fit holding back none after it.
    pub async fn step(self: &Arc<Self>, now: OffsetDateTime) {
        let _one = self.steps.lock().await;
        let taken_back: Vec<String> = self.taken_back.lock().unwrap().iter().cloned().collect();
        if !taken_back.is_empty() {
            self.end_work_of(&taken_back).await;
        }
        // An order that is starting is no longer waiting for room, and one being stopped is the stop's to tell.
        // Read with the state's lock held, as the lock order asks.
        let held = || {
            let mut held = self.starting.lock().unwrap().clone();
            held.extend(self.stopping.lock().unwrap().iter().cloned());
            held
        };
        let due = {
            let s = self.state.lock().unwrap();
            let held = held();
            let mut due = crate::queue::due(&s, now);
            due.expired.retain(|o| !held.contains(&o.id));
            due
        };
        for o in due.expired {
            // Claimed for its end under the state's lock, as a stop claims one: whichever comes first tells it, once.
            let claimed = {
                let s = self.state.lock().unwrap();
                s.orders.get(&o.id).is_some_and(|x| x.waiting()) && self.claim_end(&o.id).is_ok()
            };
            if !claimed {
                continue;
            }
            self.tell(
                &self.order_emitter(&o),
                "JobFailed",
                json!({ "job": o.id, "image": o.image, "reason": crate::queue::expired_reason(&o, "no device of this peer"), "fix": "order it again with a longer queue_seconds or less memory_bytes, or when get-workloads shows room" }),
            );
            self.stopping.lock().unwrap().remove(&o.id);
        }
        for (o, job, _) in due.overdue {
            let container = {
                let mut s = self.state.lock().unwrap();
                let Some(j) = s.jobs.get_mut(&job) else {
                    continue;
                };
                j.phase = JobPhase::Stopping;
                j.container.clone()
            };
            match self.runtime.stop(&container).await {
                Ok(()) | Err(RuntimeError::NoSuchContainer(_)) => {
                    self.tell(
                        &self.order_emitter(&o),
                        "JobStopped",
                        json!({ "job": job, "reason": crate::queue::deadline_reason(&o) }),
                    );
                }
                Err(e) => {
                    tracing::warn!(%job, why = %e, "a job past its deadline could not be stopped; trying again at the next tick");
                    if let Some(j) = self.state.lock().unwrap().jobs.get_mut(&job) {
                        j.phase = JobPhase::Running;
                    }
                }
            }
        }
        let waiting: Vec<crate::state::Order> = {
            let s = self.state.lock().unwrap();
            let held = held();
            s.waiting().into_iter().filter(|o| !held.contains(&o.id)).collect()
        };
        if waiting.is_empty() {
            return;
        }
        let Ok(host) = self.hardware().await else {
            return;
        };
        for o in waiting {
            let reservation = {
                let mut s = self.state.lock().unwrap();
                // Stopped, or started, while the hardware was read.
                if !s.orders.get(&o.id).is_some_and(|x| x.waiting()) || held().contains(&o.id) {
                    continue;
                }
                let key = self
                    .keys
                    .lock()
                    .unwrap()
                    .get(&o.id)
                    .cloned()
                    .unwrap_or_else(|| o.id.clone());
                // Its own promise is not in its way: a promise admission made again after a restart, with the room
                // it found then, is set aside while the order is placed, and made again from the order.
                s.reserved.retain(|_, r| r.id != o.id);
                let mut promise = Reservation {
                    id: o.id.clone(),
                    device: None,
                    compute: None,
                    memory_bytes: o.memory_bytes.unwrap_or(0),
                    holder: o.holder.clone(),
                    boxed: o.boxed,
                };
                // An order with no memory_bytes runs with no device: nothing to place.
                if let Some(needed) = o.memory_bytes {
                    let on = if o.accelerators_only {
                        accelerators(&host)
                    } else {
                        host.clone()
                    };
                    match place(&on, &s, &any_compute(), needed, o.device.as_deref(), "", None) {
                        Ok((device, compute)) => {
                            promise.device = Some(device);
                            promise.compute = Some(compute);
                        }
                        Err(_) => {
                            // Still waiting: it holds no device, and counts against its holder's share as before.
                            s.reserved.insert(key, promise);
                            continue;
                        }
                    }
                }
                // Promised there now, so the next order in this step sees the room taken.
                s.reserved.insert(key, promise.clone());
                self.starting.lock().unwrap().insert(o.id.clone());
                promise
            };
            let (me, em) = (self.clone(), self.order_emitter(&o));
            tokio::spawn(async move {
                me.start_job(&em, &o.image, &o.args, reservation, true, None).await;
            });
        }
    }

    /// The hardware now, each device with whether it takes new work: busy while its owner uses it or holds it.
    pub async fn hardware(&self) -> Result<Host, BestError> {
        let gpu = self.gpu.clone();
        let mut host = tokio::task::spawn_blocking(move || gpu.snapshot())
            .await
            .map_err(|e| BestError::internal(format!("the hardware query did not complete: {e}")))?
            .map_err(|e| BestError::internal(format!("the accelerator library failed: {e}")))?;
        let holds = self.state.lock().unwrap().holds.clone();
        crate::availability::annotate(&mut host, &holds, self.watch.as_deref(), OffsetDateTime::now_utc());
        Ok(host)
    }

    // ----- the owner's hold -----------------------------------------------------------------------------------------

    /// The owner, at the machine, holds `devices` (every device the peer lists when none is named) until `until` or
    /// a release: they take no new work. With `now`, what runs on them ends as well, each told under its own
    /// correlation with the hold as the reason, so the card is the owner's at once. Told as `DeviceHeldV1`, under a
    /// correlation of its own that no credential owns, so only a credential approved for all reads it on the stream;
    /// every approved credential reads its effect in `get-hardware-state`.
    pub async fn hold(
        &self,
        devices: Option<Vec<String>>,
        until: Option<String>,
        reason: Option<String>,
        now: bool,
    ) -> Result<Value, BestError> {
        let host = self.hardware().await?;
        let ids: Vec<String> = host.devices.iter().map(|d| d.id.0.clone()).collect();
        let held = match devices {
            None => ids.clone(),
            Some(named) => {
                if let Some(unknown) = named.iter().find(|n| !ids.contains(n)) {
                    return Err(BestError::bad_request(
                        "NO_SUCH_DEVICE",
                        format!(
                            "device {unknown} is not on this host: the devices are {}",
                            list(ids.iter())
                        ),
                    )
                    .with_details(json!({ "device": unknown, "devices": ids })));
                }
                named
            }
        };
        if let Some(u) = &until {
            match OffsetDateTime::parse(u, &Rfc3339) {
                Ok(t) if t > OffsetDateTime::now_utc() => {}
                _ => {
                    return Err(BestError::bad_request(
                        "INVALID_PARAMETER",
                        format!("until is {u:?}: an RFC 3339 time still to come, such as 2026-10-20T22:00:00Z"),
                    )
                    .with_details(json!({ "field": "until" })))
                }
            }
        }
        let reason = reason
            .map(|r| crate::availability::reason(&r))
            .transpose()
            .map_err(|why| {
                BestError::bad_request("INVALID_PARAMETER", why).with_details(json!({ "field": "reason" }))
            })?;
        let mut fact = json!({ "devices": held });
        if let Some(u) = &until {
            fact["until"] = json!(u);
        }
        if let Some(r) = &reason {
            fact["reason"] = json!(r);
        }
        let id = new_id("hold");
        self.tell(&self.emitter(&id), "DeviceHeldV1", fact);
        let ended = match now {
            true => {
                self.end_on(&held, &crate::availability::held_reason(reason.as_deref()), None)
                    .await
            }
            false => Vec::new(),
        };
        Ok(json!({ "hold": id, "held": held, "until": until, "reason": reason, "ended": ended }))
    }

    /// The owner releases `devices` (every one held when none is named): they take work again, and an order waiting
    /// for one may start. Told as `DeviceReleasedV1`. A device that is not held is refused by name. With `hold`, only
    /// the devices that hold still holds are released; one a later hold took over is kept, and answered as such.
    pub fn release(&self, devices: Option<Vec<String>>, hold: Option<String>) -> Result<Value, BestError> {
        let (held, others): (Vec<String>, Vec<String>) = {
            let s = self.state.lock().unwrap();
            let mut h: Vec<String> = s.holds.keys().cloned().collect();
            h.sort();
            let others = h
                .iter()
                .filter(|d| hold.as_ref().is_some_and(|id| s.holds[*d].id != *id))
                .cloned()
                .collect();
            (h, others)
        };
        let released = match devices {
            None if held.is_empty() => {
                return Err(BestError::bad_request("NOT_HELD", "no device of this peer is held"));
            }
            None => held.clone(),
            Some(named) => {
                if let Some(free) = named.iter().find(|n| !held.contains(n)) {
                    return Err(BestError::bad_request(
                        "NOT_HELD",
                        format!("device {free} is not held: the held ones are {}", list(held.iter())),
                    )
                    .with_details(json!({ "device": free, "held": held })));
                }
                named
            }
        };
        let (kept, released): (Vec<String>, Vec<String>) = released.into_iter().partition(|d| others.contains(d));
        if !released.is_empty() {
            self.cleared.lock().unwrap().retain(|_, (d, _)| !released.contains(d));
            self.tell(
                &self.emitter(&new_id("hold")),
                "DeviceReleasedV1",
                json!({ "devices": released }),
            );
            self.kick();
        }
        Ok(json!({ "released": released, "kept": kept }))
    }

    /// Ends every job and deployment on `devices` for a hold, or only the one `only` names: each told under its own
    /// correlation, with `reason`, the hold's. Answers what ended, or could not be ended.
    async fn end_on(&self, devices: &[String], reason: &str, only: Option<&str>) -> Vec<Value> {
        let cpu = self
            .hardware()
            .await
            .ok()
            .and_then(|h| host_cpu(&h).map(|d| d.id.0.clone()));
        let cpu_held = cpu.is_some_and(|c| devices.contains(&c));
        let on = |d: Option<&DeviceId>| d.is_some_and(|d| devices.contains(&d.0));
        let picked = |id: &str| only.is_none_or(|o| o == id);
        let (jobs, deployments) = {
            let mut s = self.state.lock().unwrap();
            let admitted: Vec<(String, String)> = s
                .reserved
                .values()
                .filter_map(|r| {
                    r.device
                        .as_ref()
                        .filter(|d| on(Some(d)))
                        .map(|d| (r.id.clone(), d.0.clone()))
                })
                .collect();
            self.cleared
                .lock()
                .unwrap()
                .extend(admitted.into_iter().map(|(id, d)| (id, (d, reason.to_string()))));
            let mut jobs = Vec::new();
            for j in s.jobs.values_mut() {
                let here = on(j.device.as_ref()) || (j.device.is_none() && cpu_held);
                if here && picked(&j.id) && j.phase == JobPhase::Running {
                    j.phase = JobPhase::Stopping;
                    jobs.push(j.clone());
                }
            }
            let mut deployments = Vec::new();
            for d in s.deployments.values_mut() {
                if on(Some(&d.device)) && picked(&d.id) && d.phase != Phase::Ending {
                    d.phase = Phase::Ending;
                    deployments.push(d.clone());
                }
            }
            (jobs, deployments)
        };
        let mut ended = Vec::new();
        for j in jobs {
            let em = match self.state.lock().unwrap().order_of_job(&j.id) {
                Some(o) => self.order_emitter(&o),
                None => self.emitter(&j.correlation),
            };
            match self.runtime.stop(&j.container).await {
                Ok(()) | Err(RuntimeError::NoSuchContainer(_)) => {
                    self.tell(&em, "JobStopped", json!({ "job": j.id, "reason": reason }));
                    ended.push(json!({ "job": j.id }));
                }
                Err(e) => {
                    if let Some(x) = self.state.lock().unwrap().jobs.get_mut(&j.id) {
                        x.phase = JobPhase::Running;
                    }
                    ended.push(json!({ "job": j.id, "error": e.to_string() }));
                }
            }
        }
        for d in deployments {
            if d.ready {
                let unloaded = tokio::time::timeout(
                    self.patience.unload,
                    self.engine.unload(d.engine, &self.engine_base(d.port), &d.model),
                )
                .await;
                if !matches!(unloaded, Ok(Ok(()))) {
                    tracing::warn!(deployment = %d.id, "the engine did not unload the model for the hold; its container is stopped next");
                }
            }
            match self.runtime.stop(&d.container).await {
                Ok(()) | Err(RuntimeError::NoSuchContainer(_)) => {
                    self.tell(
                        &self.emitter(&d.correlation),
                        "DeploymentEnded",
                        json!({ "deployment": d.id, "model": d.model, "reason": reason }),
                    );
                    ended.push(json!({ "deployment": d.id }));
                }
                Err(e) => {
                    if let Some(x) = self.state.lock().unwrap().deployments.get_mut(&d.id) {
                        x.phase = if x.ready { Phase::Ready } else { Phase::Starting };
                    }
                    ended.push(json!({ "deployment": d.id, "error": e.to_string() }));
                }
            }
        }
        ended
    }

    /// Where `model` comes from for `kind`: the operator's store when the engine reads one and the model is in it,
    /// the engine's registry otherwise.
    fn source(&self, kind: Kind, model: &str) -> Source {
        match (&self.images.model_store, kind) {
            (Some(store), Kind::Ollama) if in_store(std::path::Path::new(store), model) => Source::Store,
            _ => Source::Registry,
        }
    }

    /// The base URL the peer itself reaches an engine at.
    fn engine_base(&self, port: u16) -> String {
        format!("http://{}:{port}", self.engine_host)
    }

    // ----- prompt ---------------------------------------------------------------------------------------------------

    /// A prompt needs the prompt scope and a deployment that is ready and the caller's, and shows at most
    /// [`images::MOST`] images, each at an address this peer may fetch from.
    pub fn admit_prompt(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        require(who, "prompt")?;
        let id = cmd.data["deployment"].as_str().unwrap_or_default();
        ready_deployment(&self.state.lock().unwrap(), id, who)?;
        images::admit(
            &cmd.data,
            self.store_cleartext.load(std::sync::atomic::Ordering::SeqCst),
        )
    }

    /// The conversation as the engine takes it, each image fetched and checked against its digest; the first that is
    /// not what its prompt names is the reason none is shown.
    async fn shown(said: Vec<Said>) -> Result<Vec<Message>, String> {
        let mut messages = Vec::with_capacity(said.len());
        for s in said {
            let mut shown = Vec::with_capacity(s.images.len());
            for at in s.images {
                let url = at.url.clone();
                let image = tokio::task::spawn_blocking(move || images::fetch(&at))
                    .await
                    .map_err(|e| format!("the image at {url} could not be fetched: {e}"))?
                    .map_err(|e| format!("the image at {url} cannot be shown: {e}"))?;
                shown.push(image);
            }
            messages.push(Message {
                role: s.role,
                content: s.content,
                images: shown,
            });
        }
        Ok(messages)
    }

    /// Asks the deployment's engine for the answer and tells it whole, under the command's correlation id; what the
    /// engine could not do is `PromptFailed` with the reason and the fix. The engine's API is reached here and
    /// nowhere else.
    pub async fn prompt(&self, cmd: Envelope, em: Emitter) {
        // What the prompt showed is named on its outcome, whatever it is, by address and digest, as it named them.
        let named = images::named(&cmd.data);
        let data = match parse::<PromptData>(&cmd.data) {
            Ok(d) => d,
            Err(e) => {
                // Accepted by the schema and still not readable here: the outcome is told, never silence.
                self.tell(
                    &em,
                    "PromptFailed",
                    images::on(json!({ "deployment": cmd.data["deployment"], "reason": format!("the prompt could not be read: {}", e.message), "fix": "send it as the schema at the catalogue's dataschema for prompt describes" }), &named),
                );
                return;
            }
        };
        let Some(d) = self.state.lock().unwrap().deployments.get(&data.deployment).cloned() else {
            self.tell(
                &em,
                "PromptFailed",
                images::on(json!({ "deployment": data.deployment, "reason": "the deployment ended between the prompt's admission and now", "fix": "deploy the model again, then prompt it" }), &named),
            );
            return;
        };
        let options = Options {
            max_tokens: data.max_tokens,
            temperature: data.temperature,
            stop: data.stop,
        };
        // A prompt with images fetches them in a place of its own, kept until it has its turn; one of text alone needs
        // none.
        let fetching = match named.is_empty() {
            true => None,
            false => Some(self.fetching.acquire().await),
        };
        let messages = match Self::shown(data.messages).await {
            Ok(m) => m,
            Err(reason) => {
                self.tell(
                    &em,
                    "PromptFailed",
                    images::on(json!({ "deployment": d.id, "reason": reason, "fix": "send each image's address where the peer can fetch it and the SHA-256 of its bytes as they are there, a JPEG or a PNG of at most 8 MiB" }), &named),
                );
                return;
            }
        };
        let within = self.patience.prompt;
        // A turn: the engine is asked a few prompts at a time, the rest wait, accepted.
        let _turn = self.prompts.acquire().await;
        drop(fetching);
        let asked = tokio::time::timeout(
            within,
            self.engine.complete(
                d.engine,
                &self.engine_base(d.port),
                &d.model,
                &messages,
                &options,
                within,
            ),
        )
        .await;
        match asked {
            Ok(Ok(a)) => self.tell(
                &em,
                "PromptAnswered",
                images::on(json!({ "deployment": d.id, "model": a.model, "content": a.content, "finish": a.finish, "prompt_tokens": a.prompt_tokens, "completion_tokens": a.completion_tokens }), &named),
            ),
            Ok(Err(e)) => self.tell(
                &em,
                "PromptFailed",
                images::on(json!({ "deployment": d.id, "reason": e.to_string(), "fix": fix_for_engine(&e, Source::Registry) }), &named),
            ),
            Err(_) => self.tell(
                &em,
                "PromptFailed",
                images::on(json!({ "deployment": d.id, "reason": format!("the engine did not answer within {within:?}"), "fix": "send a shorter conversation or a smaller max_tokens; if the engine is stuck, DeploymentEnded follows when it stops" }), &named),
            ),
        };
    }

    // ----- pull-image -----------------------------------------------------------------------------------------------

    /// A pull is a deploy's first step and needs the same scope; an engine that pulls no image refuses it.
    pub fn admit_pull(&self, _cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        require(who, "deploy")?;
        if !self.runtime.pulls_images() {
            return Err(BestError::bad_request(
                "NO_CONTAINER_ENGINE",
                "no container engine on this host: an image is pulled where Docker runs it (WINDLET_NODE_RUNTIME=docker); this peer deploys to an engine already installed, which pulls its own models",
            ));
        }
        Ok(())
    }

    pub async fn pull_image(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        let image = windlet_node_runtime::ImageRef(cmd.data["image"].as_str().unwrap_or_default().to_string());
        match self.pull(&em, &image).await {
            Ok(()) => {
                self.tell(&em, "ImagePulled", json!({ "image": image.0, "held": false }));
            }
            Err(e) => {
                self.tell(
                    &em,
                    "ImagePullFailed",
                    json!({ "image": image.0, "reason": e.to_string(), "fix": fix_for_runtime(&e) }),
                );
            }
        }
    }

    // ----- deploy-model ---------------------------------------------------------------------------------------------

    pub async fn admit_deploy(&self, cmd: Envelope, who: Credential, key: String) -> Result<(), BestError> {
        require(&who, "deploy")?;
        let data: DeployData = parse(&cmd.data)?;
        within_isolation(data.isolation, self.runtime.isolation().await, "this peer offers")?;
        let host = usable_by(self.hardware().await?, &who, data.device.as_deref())?;
        // One admission at a time across the door, and what the credential holds is read before the state is
        // locked, since the door's holdings read this state too.
        let _admitting = self.holdings.admitting();
        let held = self.holdings.of(&who.holder());
        let mut state = self.state.lock().unwrap();
        within_share(held.memory_bytes, &who, data.memory_bytes)?;
        within_count("deployment", held.deployments, who.grant.deployments)?;
        let (device, compute) = place(
            &host,
            &state,
            &data.engine.runs_on(),
            data.memory_bytes,
            data.device.as_deref(),
            &format!("{} on {}", data.model, data.engine),
            mine(&who).as_deref(),
        )?;
        state.reserved.insert(
            key,
            Reservation {
                id: new_id("dep"),
                device: Some(device),
                compute: Some(compute),
                memory_bytes: data.memory_bytes,
                holder: who.holder(),
                boxed: false,
            },
        );
        Ok(())
    }

    pub async fn deploy(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        let Ok(data) = parse::<DeployData>(&cmd.data) else {
            return;
        };
        let reservation = self.state.lock().unwrap().reserved.get(em.command_key()).cloned();
        let Some(Reservation {
            id,
            device: Some(device),
            compute: Some(compute),
            holder,
            ..
        }) = reservation
        else {
            self.tell(
                &em,
                "CommandFailed",
                json!({ "type": cmd.r#type, "reason": "the command was accepted but its placement is gone; send it again" }),
            );
            return;
        };
        let mut recipe = data
            .engine
            .recipe(&data.model, &compute, self.images.for_engine(data.engine));
        let source = self.source(data.engine, &data.model);
        let mut mounts = Vec::new();
        if let (Source::Store, Some(store), Some(at)) = (source, &self.images.model_store, &recipe.store) {
            recipe.env.extend(at.env.iter().cloned());
            mounts.push(Mount {
                host: store.clone(),
                container: at.path.clone(),
                read_only: true,
            });
        }
        let image = recipe.image.clone();
        // An engine installed on the host has no image to pull, so no pull is told.
        if self.runtime.pulls_images() {
            let held = match self.ensure(&em, &image).await {
                Ok(held) => held,
                Err(e) => {
                    self.fail_deployment(
                        &em,
                        &id,
                        &data.model,
                        &e.to_string(),
                        fix_for_runtime(&e),
                        Stage::BeforeStart(None),
                    )
                    .await;
                    return;
                }
            };
            self.tell(&em, "ImagePulled", json!({ "image": image.0, "held": held }));
        }
        let spec = Spec {
            image,
            args: recipe.args,
            env: recipe.env,
            devices: if compute == Compute::Cpu {
                vec![]
            } else {
                vec![device.clone()]
            },
            ports: vec![recipe.port],
            mounts,
            confinement: self.confine.engine.clone(),
            name: None,
        };
        let started = match self.runtime.start(spec).await {
            Ok(s) => s,
            Err(e) => {
                self.fail_deployment(
                    &em,
                    &id,
                    &data.model,
                    &e.to_string(),
                    fix_for_runtime(&e),
                    Stage::BeforeStart(None),
                )
                .await;
                return;
            }
        };
        let Some(port) = started
            .ports
            .iter()
            .find(|p| p.container == recipe.port)
            .map(|p| p.host)
        else {
            self.fail_deployment(
                &em,
                &id,
                &data.model,
                &format!("the engine published no host port for container port {}", recipe.port),
                "read the container engine's logs on the host",
                Stage::BeforeStart(Some(started.id)),
            )
            .await;
            return;
        };
        self.tell(
            &em,
            "DeploymentStarted",
            json!({ "deployment": id, "model": data.model, "engine": data.engine, "device": device.0, "memory_bytes": data.memory_bytes, "container": started.id.0, "port": port, "holder": holder }),
        );
        em.bind_workload(&id);
        self.replay_unowned(&started.id).await;
        let cleared = self.still_cleared(&id);
        if self.taken_back.lock().unwrap().contains(&holder) {
            self.end_work_of(std::slice::from_ref(&holder)).await;
            return;
        }
        if let Some((d, reason)) = cleared {
            if self.end_cleared(&id, d, &reason).await {
                return;
            }
        }
        let base = self.engine_base(port);
        let loading: windlet_node_engine::Progress = {
            let (me, em, id, model, pace) = (
                self.clone(),
                em.clone(),
                id.clone(),
                data.model.clone(),
                Pace::default(),
            );
            Arc::new(move |pct| {
                if pace.due(pct) {
                    me.tell(
                        &em,
                        "WeightsLoading",
                        json!({ "deployment": id, "model": model, "progress_pct": pct }),
                    );
                }
            })
        };
        let outcome = async {
            self.engine.ready(data.engine, &base, self.patience.ready).await?;
            let loaded = tokio::time::timeout(
                self.patience.load,
                self.engine
                    .load(data.engine, &base, &data.model, source, loading.clone()),
            )
            .await
            .unwrap_or_else(|_| {
                Err(EngineError::Engine(format!(
                    "the model was not loaded within {:?}",
                    self.patience.load
                )))
            });
            // A model that loaded is at 100, whether or not the engine said so on the way.
            if loaded.is_ok() {
                loading(Some(100));
            }
            loaded
        }
        .await;
        match outcome {
            Ok(()) if self.phase_of(&id) == Some(Phase::Starting) => {
                self.tell(
                    &em,
                    "DeploymentReady",
                    json!({ "deployment": id, "model": data.model, "engine": data.engine }),
                );
            }
            Ok(()) => {}
            Err(e) => {
                self.fail_deployment(
                    &em,
                    &id,
                    &data.model,
                    &e.to_string(),
                    &fix_for_engine(&e, source),
                    Stage::AfterStart,
                )
                .await
            }
        }
    }

    /// Makes an image present for a deploy or a job. A reference by tag is pulled each time unless the operator said
    /// `missing`, since a tag may have moved; one pinned by digest, or any under `missing`, is not pulled when the
    /// engine holds it, so a host with no way to a registry runs what it holds, told at 100 at once. Says whether it
    /// was held.
    async fn ensure(
        self: &Arc<Self>,
        em: &Emitter,
        image: &windlet_node_runtime::ImageRef,
    ) -> Result<bool, RuntimeError> {
        let pinned = image.0.contains('@');
        if (pinned || self.images.pull == Pull::Missing) && self.runtime.holds(image).await? {
            self.pulling(em, image)(Some(100));
            return Ok(true);
        }
        self.pull(em, image).await.map(|()| false)
    }

    /// Pulls an image from the registry, held or not, telling its progress; a pull that completed is 100, whether or
    /// not the engine said so. What pull-image does, so that is how a held image is refreshed. While the pull runs
    /// the share told is 99 at most: the engine learns of more to fetch as it goes, so a share it reports as whole
    /// is not the end, and 100 is told only once the pull has ended, before ImagePulled.
    async fn pull(self: &Arc<Self>, em: &Emitter, image: &windlet_node_runtime::ImageRef) -> Result<(), RuntimeError> {
        let told = self.pulling(em, image);
        let running: windlet_node_runtime::Progress = {
            let told = told.clone();
            Arc::new(move |p: windlet_node_runtime::Pull| told(p.pct.map(|p| p.min(99))))
        };
        self.runtime.pull(image, running).await?;
        told(Some(100));
        Ok(())
    }

    /// The progress sink of a pull: ImagePulling facts under the command's correlation, at the pace a consumer reads.
    fn pulling(
        self: &Arc<Self>,
        em: &Emitter,
        image: &windlet_node_runtime::ImageRef,
    ) -> Arc<dyn Fn(Option<u8>) + Send + Sync> {
        let (me, em, image, pace) = (self.clone(), em.clone(), image.0.clone(), Pace::default());
        Arc::new(move |pct| {
            if pace.due(pct) {
                me.tell(&em, "ImagePulling", json!({ "image": image, "progress_pct": pct }));
            }
        })
    }

    fn phase_of(&self, deployment: &str) -> Option<Phase> {
        self.state.lock().unwrap().deployments.get(deployment).map(|d| d.phase)
    }

    /// Tells that a deployment failed, after its container is stopped when it has one, so the fact is true when
    /// told. After its start was told, a deployment the state no longer holds, or already ending, has told or
    /// will tell its own end: nothing is said twice.
    async fn fail_deployment(&self, em: &Emitter, id: &str, model: &str, reason: &str, fix: &str, stage: Stage) {
        self.cleared.lock().unwrap().remove(id);
        let container = match stage {
            Stage::BeforeStart(c) => c,
            Stage::AfterStart => {
                if !self.claim_deployment(id) {
                    return;
                }
                self.state
                    .lock()
                    .unwrap()
                    .deployments
                    .get(id)
                    .map(|d| d.container.clone())
            }
        };
        let mut reason = reason.to_string();
        if let Some(c) = container {
            if let Err(e) = self.runtime.stop(&c).await {
                reason = format!("{reason}; its container {} could not be stopped: {e}", c.0);
            }
        }
        self.tell(
            em,
            "DeploymentFailed",
            json!({ "deployment": id, "model": model, "reason": reason, "fix": fix }),
        );
    }

    // ----- undeploy-model -------------------------------------------------------------------------------------------

    /// Admits an undeploy and claims the deployment at once, so a second undeploy admitted before the first ran is
    /// refused rather than told twice.
    pub fn admit_undeploy(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        require(who, "deploy")?;
        let id = cmd.data["deployment"].as_str().unwrap_or_default();
        let mut s = self.state.lock().unwrap();
        let live: Vec<String> = s
            .deployments
            .values()
            .filter(|d| who.grant.is_all() || d.holder == who.holder())
            .map(|d| d.id.clone())
            .collect();
        match s.deployments.get_mut(id) {
            None => Err(BestError::bad_request(
                "NO_SUCH_DEPLOYMENT",
                format!(
                    "no deployment {id}: the live ones are {}; get-workloads lists them",
                    list(live.iter())
                ),
            )
            .with_details(json!({ "deployment": id, "live": live }))),
            Some(d) if !who.grant.is_all() && d.holder != who.holder() => Err(not_yours("deployment", id)),
            Some(d) if d.phase == Phase::Ending => Err(BestError::bad_request(
                "ALREADY_ENDING",
                format!("deployment {id} is already ending: its Undeployed or DeploymentFailed event follows"),
            )
            .with_details(json!({ "deployment": id }))),
            Some(d) => {
                d.phase = Phase::Ending;
                Ok(())
            }
        }
    }

    pub async fn undeploy(&self, cmd: Envelope, em: Emitter) {
        let id = cmd.data["deployment"].as_str().unwrap_or_default().to_string();
        // Ended by itself between admission and now: it is not deployed, and that is what this command asked for.
        let Some(d) = self.state.lock().unwrap().deployments.get(&id).cloned() else {
            self.tell(&em, "Undeployed", json!({ "deployment": id, "model": null }));
            return;
        };
        // The engine frees the model's memory where it can; an engine that cannot is ended with its container.
        if d.ready {
            match tokio::time::timeout(
                self.patience.unload,
                self.engine.unload(d.engine, &self.engine_base(d.port), &d.model),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(deployment = %id, error = %e, "the engine did not unload the model; its container is stopped next")
                }
                Err(_) => {
                    tracing::warn!(deployment = %id, "the engine did not answer the unload in time; its container is stopped next")
                }
            }
        }
        match self.runtime.stop(&d.container).await {
            Ok(()) | Err(RuntimeError::NoSuchContainer(_)) => {
                if !d.ready {
                    // Undeployed before it was ready: the deploy's outcome is that it did not get there.
                    self.tell(
                        &self.emitter(&d.correlation),
                        "DeploymentFailed",
                        json!({ "deployment": id, "model": d.model, "reason": "undeployed before the deployment was ready", "fix": "deploy it again if it is still wanted" }),
                    );
                }
                self.tell(&em, "Undeployed", json!({ "deployment": id, "model": d.model }));
            }
            Err(e) => {
                if let Some(d) = self.state.lock().unwrap().deployments.get_mut(&id) {
                    d.phase = if d.ready { Phase::Ready } else { Phase::Starting };
                }
                self.tell(
                    &em,
                    "CommandFailed",
                    json!({ "type": cmd.r#type, "reason": format!("{e}; the deployment stays: {}", fix_for_runtime(&e)) }),
                );
            }
        }
    }

    // ----- run-job --------------------------------------------------------------------------------------------------

    pub async fn admit_run_job(&self, cmd: Envelope, who: Credential, key: String) -> Result<(), BestError> {
        require(&who, "jobs")?;
        if !self.runtime.runs_jobs() {
            return Err(BestError::bad_request(
                "NO_CONTAINER_ENGINE",
                "no container engine on this host: a job needs Docker (WINDLET_NODE_RUNTIME=docker); this peer deploys to an engine already installed, and serves no job",
            ));
        }
        let data: RunJobData = parse(&cmd.data)?;
        if data.device.is_some() && data.memory_bytes.is_none() {
            return Err(BestError::bad_request(
                "DEVICE_NEEDS_MEMORY",
                "device names a device but memory_bytes is missing: send memory_bytes with it, or omit device to run with none",
            )
            .with_details(json!({ "field": "memory_bytes" })));
        }
        let io = self.admit_io(&data)?;
        if has_share(&who) && data.memory_bytes.is_none() {
            return Err(BestError::bad_request(
                "JOB_NEEDS_DEVICE",
                "this credential has a share, so its jobs run on a device, where the share counts them, never on the host with no device: send memory_bytes, the device memory the job needs",
            )
            .with_details(json!({ "field": "memory_bytes" })));
        }
        within_isolation(data.isolation, self.runtime.isolation().await, "this peer offers")?;
        let host = match data.memory_bytes {
            Some(_) => Some(usable_by(self.hardware().await?, &who, data.device.as_deref())?),
            None => {
                let now = self.hardware().await?;
                if let Some(cpu) = host_cpu(&now).filter(|d| !d.availability.is_free()) {
                    return Err(device_busy(
                        &[cpu],
                        "a job with no device, which runs on the host's CPU,",
                        false,
                    ));
                }
                None
            }
        };
        // A queued order's id is its command's, so the command run again after a restart finds its order.
        let id = match data.queued() {
            true => crate::queue::order_id(&key),
            false => new_id("job"),
        };
        // Its disk first, before the state is held: the room is read with the promises held, which may take a while.
        // The promise comes back armed, and is let go if the job is refused after this.
        let mut disk = match &io {
            Some(io) => Some(self.claim_disk(&id, io.disk_bytes).await?),
            None => None,
        };
        let _admitting = self.holdings.admitting();
        let held = self.holdings.of(&who.holder());
        let mut state = self.state.lock().unwrap();
        within_share(held.memory_bytes, &who, data.memory_bytes.unwrap_or(0))?;
        within_count("job", held.jobs, who.grant.jobs)?;
        let placement = match (data.memory_bytes, &host) {
            (Some(needed), Some(host)) => match place(
                host,
                &state,
                &any_compute(),
                needed,
                data.device.as_deref(),
                &format!("a job from {}", data.image),
                mine(&who).as_deref(),
            ) {
                Ok(p) => Some(p),
                // Asked to wait, and room can come free: taken, it waits its turn.
                Err(e)
                    if data.queue_seconds.is_some()
                        && crate::queue::waits_for(e.code)
                        && crate::queue::could_ever_hold(host, needed, data.device.as_deref()) =>
                {
                    None
                }
                Err(e) => return Err(e),
            },
            _ => None,
        };
        if let Some(promise) = disk.as_mut() {
            promise.keep();
        }
        if data.queued() && accelerators_only(&who) {
            self.held_to_accelerators.lock().unwrap().insert(key.clone());
        }
        if let Some(io) = io {
            self.pending_io.lock().unwrap().insert(key.clone(), io);
        }
        state.reserved.insert(
            key,
            Reservation {
                id,
                device: placement.as_ref().map(|(d, _)| d.clone()),
                compute: placement.map(|(_, c)| c),
                memory_bytes: data.memory_bytes.unwrap_or(0),
                holder: who.holder(),
                boxed: boxed(&who),
            },
        );
        Ok(())
    }

    /// The inputs, outputs and disk of a job, checked: each input from a URL this machine may reach to a plain path
    /// under /in, the outputs to one, a disk given, and room for it here. None for a job with none of them.
    fn admit_io(&self, data: &RunJobData) -> Result<Option<JobIo>, BestError> {
        if data.inputs.is_empty() && data.outputs.is_none() && data.disk_bytes.is_none() {
            return Ok(None);
        }
        let bad = |code: &'static str, field: &str, message: String| {
            Err(BestError::bad_request(code, message).with_details(json!({ "field": field })))
        };
        if data.queue_seconds.is_some() {
            return bad(
                "IO_DOES_NOT_WAIT",
                "queue_seconds",
                "a job with inputs, outputs or a disk does not wait on a peer's own door: its URLs are not kept; send it without queue_seconds, or through a cloud, whose queue keeps it".into(),
            );
        }
        let Some(bytes) = data.disk_bytes else {
            return bad(
                "DISK_NEEDED",
                "disk_bytes",
                "a job with inputs or outputs needs a disk of its own, where they are kept: send disk_bytes".into(),
            );
        };
        let cleartext = self.store_cleartext.load(std::sync::atomic::Ordering::SeqCst);
        for (n, i) in data.inputs.iter().enumerate() {
            if !crate::store::allowed(&i.url, cleartext) {
                return bad(
                    "INVALID_STORE_URL",
                    &format!("inputs/{n}/url"),
                    "an input is fetched over https: a URL such as a cloud signs for its store".into(),
                );
            }
            if !is_relative(&i.path) {
                return bad(
                    "INVALID_INPUT_PATH",
                    &format!("inputs/{n}/path"),
                    format!(
                        "input path {:?} is not a plain relative path under /in: no leading /, no .., no empty part",
                        i.path
                    ),
                );
            }
        }
        if let Some((n, why)) = path_clash(data.inputs.iter().map(|i| i.path.as_str())) {
            return bad("INVALID_INPUT_PATH", &format!("inputs/{n}/path"), why);
        }
        let inputs: u64 = data.inputs.iter().filter_map(|i| i.bytes).sum();
        if inputs > crate::cloud::usable(bytes) {
            return bad(
                "INPUTS_EXCEED_DISK",
                "disk_bytes",
                format!("the inputs are {inputs} bytes together, more than a disk of {bytes} bytes holds once its file system takes its share: ask for more disk_bytes"),
            );
        }
        if let Some(o) = &data.outputs {
            if !crate::store::allowed(&o.url, cleartext) {
                return bad(
                    "INVALID_STORE_URL",
                    "outputs/url",
                    "outputs are sent over https: a URL such as a cloud signs for its store".into(),
                );
            }
        }
        if !self.runtime.makes_disks() {
            return Err(BestError::bad_request(
                "NO_DISK",
                "this peer makes no disk for a job: a job with inputs or outputs runs on a peer whose container engine is Docker on Linux, run so that it can mount one",
            ));
        }
        if let Some(most) = self.runtime.most_disk_bytes().filter(|most| bytes > *most) {
            return Err(BestError::bad_request(
                "NO_DISK_ROOM",
                format!("this peer makes a disk of {most} bytes at most, less than the {bytes} asked for: ask for less disk_bytes, or order where a larger disk is made"),
            )
            .with_details(json!({ "field": "disk_bytes", "most_bytes": most })));
        }
        Ok(Some(JobIo {
            inputs: data.inputs.clone(),
            outputs: data.outputs.clone(),
            disk_bytes: bytes,
        }))
    }

    /// The room for jobs' disks here, free and in all: what the runtime says is free, the disks it made counted, less
    /// what is promised to jobs admitted and not given theirs yet; and the size, the largest disk that could ever be
    /// made here, held to the most one disk may be.
    async fn disk_room(&self) -> Option<(u64, u64)> {
        let runtime = self.runtime.clone();
        let promises: Vec<String> = self.promised_disks.lock().unwrap().keys().cloned().collect();
        let (free, total, full) = tokio::task::spawn_blocking(move || {
            let (free, total) = runtime.disk_room()?;
            Some((free, total, at_most_disks(runtime.as_ref(), &promises).is_some()))
        })
        .await
        .ok()
        .flatten()?;
        let promised: u64 = self.promised_disks.lock().unwrap().values().sum();
        let total = self.runtime.most_disk_bytes().map_or(total, |most| total.min(most));
        match full {
            true => Some((0, total)),
            false => Some((free.saturating_sub(promised), total)),
        }
    }

    /// Promises the job `id` a disk of `bytes`, until the disk is made or the job ends; refused, with what is free,
    /// when the room is not there. The room is read with the promises held, and a promise goes only once its disk is
    /// made, so every disk counts once, as promised or as taken; the reading runs off the executor, and a room the
    /// engine cannot say is none. The promise comes back armed: dropped, by an admission refused later or abandoned
    /// while it waited here, it is let go.
    pub(crate) async fn claim_disk(&self, id: &str, bytes: u64) -> Result<Promise, BestError> {
        let disks = self.promised_disks.clone();
        let (promised, runtime, id) = (self.promised_disks.clone(), self.runtime.clone(), id.to_string());
        tokio::task::spawn_blocking(move || {
            let mut promised = promised.lock().unwrap();
            let Some((free, _)) = runtime.disk_room() else {
                // Told as no room now, so a cloud keeps the order to place again.
                return Err(BestError::bad_request(
                    "INSUFFICIENT_DISK",
                    "this peer could not read the room for a job's disk now, so it has none to promise: its operator finds why in its log; order where there is room, or again later",
                )
                .with_details(json!({ "field": "disk_bytes" })));
            };
            if let Some(most) = at_most_disks(runtime.as_ref(), promised.keys()) {
                return Err(BestError::bad_request(
                    "INSUFFICIENT_DISK",
                    format!("this peer keeps {most} disks at once, and as many are made or promised: wait for one to go"),
                )
                .with_details(json!({ "field": "disk_bytes", "free_bytes": 0 })));
            }
            let free = free.saturating_sub(promised.values().sum());
            if free < bytes {
                return Err(BestError::bad_request(
                    "INSUFFICIENT_DISK",
                    format!("this peer has {free} bytes free for a job's disk, less than the {bytes} asked for: ask for less disk_bytes, or wait for room"),
                )
                .with_details(json!({ "field": "disk_bytes", "free_bytes": free })));
            }
            promised.insert(id.clone(), bytes);
            Ok(Promise { disks, job: Some(id) })
        })
        .await
        .map_err(|e| BestError::internal(format!("the room for a disk could not be read: {e}")))?
    }

    pub async fn run_job(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        let Ok(data) = parse::<RunJobData>(&cmd.data) else {
            return;
        };
        let key = em.command_key().to_string();
        if data.queued() {
            let id = crate::queue::order_id(&key);
            self.keys.lock().unwrap().insert(id.clone(), key.clone());
            // Run again after a restart: the fold holds the order, and the queue goes on.
            if self.state.lock().unwrap().orders.contains_key(&id) {
                self.kick();
                return;
            }
        }
        let Some(reservation) = self.state.lock().unwrap().reserved.get(&key).cloned() else {
            self.tell(
                &em,
                "CommandFailed",
                json!({ "type": cmd.r#type, "reason": "the command was accepted but its placement is gone; send it again" }),
            );
            return;
        };
        if data.queued() {
            let waiting = reservation.device.is_none() && data.memory_bytes.is_some();
            let order = crate::state::Order {
                id: reservation.id.clone(),
                correlation: em.correlation().to_string(),
                holder: reservation.holder.clone(),
                image: data.image.clone(),
                args: data.args.clone(),
                memory_bytes: data.memory_bytes,
                device: data.device.clone(),
                queue_seconds: data.queue_seconds,
                deadline_seconds: data.deadline_seconds,
                accelerators_only: self.held_to_accelerators.lock().unwrap().remove(&key),
                boxed: reservation.boxed,
                isolation: data.isolation,
                attempt: 1,
                queued_at: String::new(),
                arrival: 0,
                placed: None,
                job: None,
                started_at: None,
                size: None,
                receipt: None,
                io: None,
            };
            let reason = waiting.then(|| {
                format!(
                    "no device of this peer has {} bytes free now: it is started as soon as one has, after the orders before it",
                    data.memory_bytes.unwrap_or(0)
                )
            });
            if !waiting {
                self.starting.lock().unwrap().insert(order.id.clone());
            }
            self.tell(
                &em,
                "JobQueued",
                crate::queue::queued_fact(&order, 1, waiting, reason, None),
            );
            if waiting {
                self.kick();
                return;
            }
        }
        let io = self.pending_io.lock().unwrap().remove(&key);
        self.start_job(&em, &data.image, &data.args, reservation, data.queued(), io)
            .await;
    }

    /// Makes the job `id`'s disk, keeps where its outputs go beside it for a restart to find, and fetches its inputs
    /// there, telling `InputsFetched`; or why not, with the fix, and nothing of the disk left.
    async fn prepare_disk(
        &self,
        em: &Emitter,
        id: &str,
        io: &JobIo,
    ) -> Result<std::path::PathBuf, (String, &'static str)> {
        let made = self.runtime.make_disk(id, io.disk_bytes).await;
        // Made or not, it is promised no longer: a disk made counts in the runtime's room as it is.
        self.promised_disks.lock().unwrap().remove(id);
        let disk = match made {
            Ok(disk) => disk,
            Err(e) => {
                // What it made before it failed goes too.
                let _ = self.runtime.remove_disk(id).await;
                return Err((e.to_string(), fix_for_runtime(&e)));
            }
        };
        self.job_disks.lock().unwrap().insert(
            id.to_string(),
            JobDisk {
                path: disk.clone(),
                outputs: io.outputs.clone(),
                known: true,
            },
        );
        let fetched = {
            let (disk, inputs, outputs) = (disk.clone(), io.inputs.clone(), io.outputs.clone());
            tokio::task::spawn_blocking(move || -> Result<(u64, f64), String> {
                keep_record(&disk, outputs.as_ref())?;
                let started = Instant::now();
                let mut bytes = 0;
                for i in &inputs {
                    bytes += crate::store::fetch(&i.url, &disk.join("in").join(&i.path), i.bytes)
                        .map_err(|why| format!("input {} could not be fetched: {why}", i.path))?;
                }
                open_to_the_job(&disk.join("in"))?;
                Ok((bytes, started.elapsed().as_secs_f64()))
            })
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r)
        };
        match fetched {
            Ok((bytes, seconds)) => {
                if !io.inputs.is_empty() {
                    self.tell(
                        em,
                        "InputsFetched",
                        json!({ "job": id, "inputs": io.inputs.len(), "bytes": bytes, "seconds": (seconds * 1000.0).round() / 1000.0 }),
                    );
                }
                Ok(disk)
            }
            Err(why) => {
                self.job_disks.lock().unwrap().remove(id);
                let _ = self.runtime.remove_disk(id).await;
                Err((
                    as_the_job_sees_it(&why, &disk),
                    "check the input is in the store and the disk holds every input, then order it again",
                ))
            }
        }
    }

    /// Sends what the job `job` left under /out where its outputs go, packed as it is sent, telling `OutputsStored`;
    /// or why not. What it left is released to the peer by the runtime first, and opened to the peer. It takes `within` at most, and a stop ends it; then the transfer is cut and handed back, to be
    /// waited for before the disk it reads goes.
    async fn store_outputs(
        &self,
        em: &Emitter,
        job: &str,
        disk: &JobDisk,
        storing: &Storing,
        within: Option<Duration>,
    ) -> (Stored, Option<tokio::task::JoinHandle<Result<u64, String>>>) {
        if !disk.known {
            return (
                Stored::Failed(
                    "the peer restarted while the job ran and lost where they go; what it left under /out was not sent"
                        .into(),
                ),
                None,
            );
        }
        let Some(outputs) = disk.outputs.clone() else {
            return (Stored::Done, None);
        };
        // A stop admitted between the job's exit and now: nothing is sent.
        if storing.stop.load(std::sync::atomic::Ordering::SeqCst) {
            return (Stored::Stopped, None);
        }
        let started = Instant::now();
        let mut sending = {
            let (out, stop) = (disk.path.join("out"), storing.stop.clone());
            let (runtime, job) = (self.runtime.clone(), job.to_string());
            tokio::spawn(async move {
                runtime
                    .release(&job)
                    .await
                    .map_err(|e| format!("what the job left could not be released to the peer: {e}"))?;
                tokio::task::spawn_blocking(move || {
                    open_to_the_peer(&out)?;
                    crate::store::send_outputs(&out, &outputs.url, stop)
                })
                .await
                .map_err(|e| e.to_string())?
            })
        };
        let stored = tokio::select! {
            sent = &mut sending => Some(sent.map_err(|e| e.to_string()).and_then(|r| r)),
            _ = storing.stopped.notified() => None,
            _ = tokio::time::sleep(within.unwrap_or(Duration::MAX)), if within.is_some() => {
                storing.stop.store(true, std::sync::atomic::Ordering::SeqCst);
                return (Stored::Late, Some(sending));
            }
        };
        match stored {
            Some(Ok(bytes)) => {
                self.tell(
                    em,
                    "OutputsStored",
                    json!({ "job": job, "key": disk.outputs.as_ref().map(|o| o.key.clone()), "bytes": bytes, "seconds": (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0 }),
                );
                (Stored::Done, None)
            }
            Some(Err(_)) if storing.stop.load(std::sync::atomic::Ordering::SeqCst) => (Stored::Stopped, None),
            Some(Err(why)) => (Stored::Failed(as_the_job_sees_it(&why, &disk.path)), None),
            None => (Stored::Stopped, Some(sending)),
        }
    }

    /// How long the job `job`'s outputs may take to be stored now: what is left of its order's deadline, or no bound
    /// of its own when the order set none here.
    fn storing_within(&self, job: &str) -> Option<Duration> {
        let order = self.state.lock().unwrap().order_of_job(job);
        storing_for(
            order.as_ref().and_then(|o| o.started_at.as_deref()),
            order.as_ref().and_then(|o| o.deadline_seconds),
            OffsetDateTime::now_utc(),
        )
    }

    /// Starts the job `reservation` holds the place of: its image held, then its container, told as `JobStarted`, or
    /// `JobFailed` with the reason. A job of this peer's queue names its order, which it ends.
    async fn start_job(
        self: &Arc<Self>,
        em: &Emitter,
        image_name: &str,
        args: &[String],
        reservation: Reservation,
        queued: bool,
        io: Option<JobIo>,
    ) {
        let id = reservation.id.clone();
        self.run_container(em, image_name, args, reservation, queued, io).await;
        self.starting.lock().unwrap().remove(&id);
        self.cleared.lock().unwrap().remove(&id);
    }

    async fn run_container(
        self: &Arc<Self>,
        em: &Emitter,
        image_name: &str,
        args: &[String],
        reservation: Reservation,
        queued: bool,
        io: Option<JobIo>,
    ) {
        let em = em.clone();
        let id = reservation.id.clone();
        let image = windlet_node_runtime::ImageRef(image_name.to_string());
        let fail = |reason: String, fix: &str| {
            self.tell(
                &em,
                "JobFailed",
                json!({ "job": id, "image": image_name, "reason": reason, "fix": fix }),
            );
        };
        let held = match self.ensure(&em, &image).await {
            Ok(held) => held,
            Err(e) => {
                fail(e.to_string(), fix_for_runtime(&e));
                return;
            }
        };
        self.tell(&em, "ImagePulled", json!({ "image": image.0, "held": held }));
        let devices = match (&reservation.device, &reservation.compute) {
            (Some(d), Some(c)) if *c != Compute::Cpu => vec![d.clone()],
            _ => vec![],
        };
        // Its own disk, its inputs fetched there: /in to read, /out to write.
        let mut mounts = vec![];
        if let Some(io) = io {
            match self.prepare_disk(&em, &id, &io).await {
                Ok(disk) => {
                    mounts.push(Mount {
                        host: disk.join("in").to_string_lossy().to_string(),
                        container: "/in".into(),
                        read_only: true,
                    });
                    mounts.push(Mount {
                        host: disk.join("out").to_string_lossy().to_string(),
                        container: "/out".into(),
                        read_only: false,
                    });
                }
                Err((reason, fix)) => {
                    fail(reason, fix);
                    return;
                }
            }
        }
        let spec = Spec {
            image,
            args: args.to_vec(),
            env: vec![],
            devices,
            ports: vec![],
            mounts,
            confinement: match reservation.boxed {
                true => self.confine.job.clone(),
                false => self.confine.open_job.clone(),
            },
            name: None,
        };
        let host_memory_bytes = match reservation.boxed {
            true => self.confine.job.memory_bytes,
            false => self.confine.open_job.memory_bytes,
        };
        match self.runtime.start(spec).await {
            Ok(started) => {
                let mut fact = json!({ "job": id, "image": image_name, "device": reservation.device.as_ref().map(|d| d.0.clone()), "memory_bytes": reservation.memory_bytes, "container": started.id.0, "holder": reservation.holder, "boxed": reservation.boxed, "host_memory_bytes": host_memory_bytes });
                if queued {
                    fact["order"] = json!(id);
                }
                self.tell(&em, "JobStarted", fact);
                em.bind_workload(&id);
                self.replay_unowned(&started.id).await;
                let cleared = self.still_cleared(&id);
                let holder = reservation.holder.clone();
                if self.taken_back.lock().unwrap().contains(&holder) {
                    self.end_work_of(&[holder]).await;
                } else if let Some((d, reason)) = cleared {
                    self.end_cleared(&id, d, &reason).await;
                }
            }
            Err(e) => fail(e.to_string(), fix_for_runtime(&e)),
        }
    }

    /// The device and reason of a hold with `now` that cleared the workload `id` while it was starting, taken off
    /// the list; none when there was none, or its hold has passed since.
    fn still_cleared(&self, id: &str) -> Option<(String, String)> {
        let (device, reason) = self.cleared.lock().unwrap().remove(id)?;
        let holds = self
            .state
            .lock()
            .unwrap()
            .holds
            .get(&device)
            .is_some_and(|h| h.holds_at(OffsetDateTime::now_utc()));
        holds.then_some((device, reason))
    }

    /// Ends the workload `id` a hold with `now` cleared while it was starting; a credential taken back is checked
    /// first, since its ending is final where the hold's re-queues a cloud's order. False when the engine could not
    /// stop it: logged, and it runs on as what a hold could not stop does, until a hold with `now` ends it.
    async fn end_cleared(&self, id: &str, device: String, reason: &str) -> bool {
        let ended = self.end_on(&[device], reason, Some(id)).await;
        let failed = ended.iter().find_map(|e| e["error"].as_str());
        if let Some(why) = failed {
            tracing::warn!(workload = %id, why = %why, "a hold could not end what was starting on its device; it runs on until a hold with now ends it");
        }
        failed.is_none()
    }

    // ----- a credential taken back ------------------------------------------------------------------------------------

    /// The holders whose credentials were taken back with their work before this start: the first step ends what of
    /// theirs the log folds back as running or waiting, as the revoke would have, had the engine stopped it then.
    pub fn taken_back_before(&self, holders: Vec<String>) {
        if holders.is_empty() {
            return;
        }
        self.taken_back.lock().unwrap().extend(holders);
        self.kick();
    }

    /// Ends the work of `holders`, whose credentials whoever runs this peer took back: their orders that wait end
    /// before they start, their jobs are stopped and their deployments ended, each told under its own correlation
    /// with [`TAKEN_BACK`] as the reason. One the engine cannot stop now is left as it was, logged and answered, and
    /// every step of the queue tries again, as it does for what started or queued after the take-back. One another
    /// stop is already ending is answered too, as not ended yet, since that stop may still fail.
    pub async fn end_work_of(&self, holders: &[String]) -> Vec<String> {
        let mut left = Vec::new();
        self.taken_back.lock().unwrap().extend(holders.iter().cloned());
        let theirs = |h: &str| holders.iter().any(|x| x == h);
        let (orders, jobs, deployments) = {
            let mut s = self.state.lock().unwrap();
            let mut orders = Vec::new();
            for o in s.waiting().into_iter().filter(|o| theirs(&o.holder)) {
                match self.claim_end(&o.id) {
                    Ok(()) => orders.push(o),
                    Err(_) => left.push(o.id),
                }
            }
            let mut jobs = Vec::new();
            for j in s.jobs.values_mut().filter(|j| theirs(&j.holder)) {
                match j.phase {
                    JobPhase::Running => {
                        j.phase = JobPhase::Stopping;
                        jobs.push(j.clone());
                    }
                    JobPhase::Stopping => left.push(j.id.clone()),
                    _ => {}
                }
            }
            let mut deployments = Vec::new();
            for d in s.deployments.values_mut().filter(|d| theirs(&d.holder)) {
                match d.phase {
                    Phase::Ending => left.push(d.id.clone()),
                    _ => {
                        d.phase = Phase::Ending;
                        deployments.push(d.clone());
                    }
                }
            }
            (orders, jobs, deployments)
        };
        for o in orders {
            self.tell(
                &self.order_emitter(&o),
                "JobStopped",
                json!({ "job": o.id, "reason": TAKEN_BACK }),
            );
            self.stopping.lock().unwrap().remove(&o.id);
        }
        for j in jobs {
            let em = match self.state.lock().unwrap().order_of_job(&j.id) {
                Some(o) => self.order_emitter(&o),
                None => self.emitter(&j.correlation),
            };
            match self.runtime.stop(&j.container).await {
                Ok(()) | Err(RuntimeError::NoSuchContainer(_)) => {
                    self.tell(&em, "JobStopped", json!({ "job": j.id, "reason": TAKEN_BACK }));
                }
                Err(e) => {
                    tracing::warn!(job = %j.id, why = %e, "a job of a credential taken back could not be stopped; trying again at the next step");
                    left.push(j.id.clone());
                    if let Some(x) = self.state.lock().unwrap().jobs.get_mut(&j.id) {
                        x.phase = JobPhase::Running;
                    }
                }
            }
        }
        for d in deployments {
            if d.ready {
                let unloaded = tokio::time::timeout(
                    self.patience.unload,
                    self.engine.unload(d.engine, &self.engine_base(d.port), &d.model),
                )
                .await;
                if !matches!(unloaded, Ok(Ok(()))) {
                    tracing::warn!(deployment = %d.id, "the engine did not unload the model; its container is stopped next");
                }
            }
            match self.runtime.stop(&d.container).await {
                Ok(()) | Err(RuntimeError::NoSuchContainer(_)) => {
                    self.tell(
                        &self.emitter(&d.correlation),
                        "DeploymentEnded",
                        json!({ "deployment": d.id, "model": d.model, "reason": TAKEN_BACK }),
                    );
                }
                Err(e) => {
                    tracing::warn!(deployment = %d.id, why = %e, "a deployment of a credential taken back could not be ended; trying again at the next step");
                    left.push(d.id.clone());
                    if let Some(x) = self.state.lock().unwrap().deployments.get_mut(&d.id) {
                        x.phase = if x.ready { Phase::Ready } else { Phase::Starting };
                    }
                }
            }
        }
        left
    }

    // ----- stop-job -------------------------------------------------------------------------------------------------

    /// Admits a stop and claims the job at once, so a second stop admitted before the first ran is refused rather
    /// than told twice.
    pub fn admit_stop_job(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        require(who, "jobs")?;
        let id = cmd.data["job"].as_str().unwrap_or_default();
        let mut s = self.state.lock().unwrap();
        // An order of this peer's queue that waits: stopped here, before it started.
        if let Some(o) = s.orders.get(id).filter(|o| o.waiting()) {
            if !who.grant.is_all() && o.holder != who.holder() {
                return Err(not_yours("job", id));
            }
            return self.claim_end(id);
        }
        let running: Vec<String> = s
            .jobs
            .values()
            .filter(|j| who.grant.is_all() || j.holder == who.holder())
            .map(|j| j.id.clone())
            .collect();
        match s.jobs.get_mut(id) {
            None => Err(BestError::bad_request(
                "NO_SUCH_JOB",
                format!(
                    "no job {id} is running: the running ones are {}; get-workloads lists them",
                    list(running.iter())
                ),
            )
            .with_details(json!({ "job": id, "running": running }))),
            Some(j) if !who.grant.is_all() && j.holder != who.holder() => Err(not_yours("job", id)),
            Some(j) if j.phase == JobPhase::Stopping => Err(BestError::bad_request(
                "ALREADY_STOPPING",
                format!("job {id} is already stopping: its JobStopped event follows"),
            )
            .with_details(json!({ "job": id }))),
            Some(j) => {
                j.phase = JobPhase::Stopping;
                Ok(())
            }
        }
    }

    pub async fn stop_job(&self, cmd: Envelope, em: Emitter) {
        let id = cmd.data["job"].as_str().unwrap_or_default().to_string();
        let waiting = {
            let mut s = self.state.lock().unwrap();
            let o = s.orders.get(&id).filter(|o| o.waiting()).cloned();
            if o.is_some() {
                s.reserved.retain(|_, r| r.id != id);
            }
            o
        };
        if let Some(o) = waiting {
            // The order ends under its own correlation, completing its command, and under the stop's.
            let stopped = json!({ "job": id, "reason": "stopped before it started" });
            self.tell(&self.order_emitter(&o), "JobStopped", stopped.clone());
            self.tell(&em, "JobStopped", stopped);
            self.stopping.lock().unwrap().remove(&id);
            return;
        }
        // It exited and its outputs are being sent: the transfer is cut, and the stop tells its end.
        let storing = self.storing.lock().unwrap().remove(&id);
        if let Some(storing) = storing {
            storing.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            storing.stopped.notify_one();
            self.tell(&em, "JobStopped", json!({ "job": id, "reason": STOPPED_STORING }));
            return;
        }
        let container = self.state.lock().unwrap().jobs.get(&id).map(|j| j.container.clone());
        let stopped = match &container {
            Some(c) => self.runtime.stop(c).await,
            // Ended by itself between admission and now: it is not running, and that is what was asked.
            None => Ok(()),
        };
        match stopped {
            Ok(()) | Err(RuntimeError::NoSuchContainer(_)) => {
                self.tell(&em, "JobStopped", json!({ "job": id }));
            }
            Err(e) => {
                if let Some(j) = self.state.lock().unwrap().jobs.get_mut(&id) {
                    j.phase = JobPhase::Running;
                }
                self.tell(
                    &em,
                    "CommandFailed",
                    json!({ "type": cmd.r#type, "reason": format!("{e}; the job keeps running: {}", fix_for_runtime(&e)) }),
                );
            }
        }
    }

    // ----- what the engine says on its own --------------------------------------------------------------------------

    async fn on_runtime(&self, e: RuntimeEvent) {
        let container = match &e {
            RuntimeEvent::Exited { id, .. } | RuntimeEvent::OutOfMemory { id } | RuntimeEvent::Failed { id, .. } => {
                id.clone()
            }
            RuntimeEvent::Started { .. } => return,
        };
        let Some((owner, em)) = self.owner_of(&container) else {
            // Not ours yet: a job can exit before its start is told. Kept, and replayed once it is.
            let mut unowned = self.unowned.lock().unwrap();
            if unowned.len() >= MAX_UNOWNED {
                let oldest = unowned.keys().next().cloned();
                if let Some(k) = oldest {
                    unowned.remove(&k);
                }
            }
            unowned.insert(container, e);
            return;
        };
        match (e, owner) {
            (RuntimeEvent::Exited { code, last_words, .. }, Owner::Deployment(dep)) => {
                let starting = dep.phase == Phase::Starting;
                if self.claim_deployment(&dep.id) {
                    let said = last_words
                        .as_deref()
                        .map(|w| format!(": its last words were {w:?}"))
                        .unwrap_or_default();
                    if starting {
                        // It never served: the deploy failed, and the engine's own words say why.
                        self.tell(
                            &em,
                            "DeploymentFailed",
                            json!({ "deployment": dep.id, "model": dep.model, "exit_code": code, "reason": format!("the engine's container exited with code {code} before the model was ready{said}"), "fix": "read its last words: an image that does not start on this host is the operator's to change (WINDLET_NODE_OLLAMA_IMAGE, WINDLET_NODE_VLLM_IMAGE, or the driver); a model the engine cannot load is yours to change, then deploy again" }),
                        );
                    } else {
                        self.tell(
                            &em,
                            "DeploymentEnded",
                            json!({ "deployment": dep.id, "model": dep.model, "exit_code": code, "reason": format!("the container exited by itself{said}") }),
                        );
                    }
                }
            }
            (RuntimeEvent::Exited { code, last_words, .. }, Owner::Job(job)) => {
                if !self.job_running(&job) {
                    return;
                }
                // What the job printed last, told with its end (behavioralstate/spec#39).
                let ended = move |mut fact: serde_json::Value| {
                    if let Some(words) = last_words.as_deref().and_then(last_lines) {
                        fact["output"] = json!(words);
                    }
                    fact
                };
                let disk = self.job_disks.lock().unwrap().remove(&job);
                match (disk, self.me.get().and_then(|m| m.upgrade())) {
                    // Its outputs go first, off the engine's events, which keep flowing meanwhile, within what is
                    // left of its order's deadline. A stop ends it, and tells its end; otherwise its end is told here,
                    // once.
                    (Some(disk), Some(me)) if disk.outputs.is_some() || !disk.known => {
                        // Claimed and registered at once, so a stop admitted from now on finds what it ends; one
                        // admitted before this has told the job's end, and nothing is sent.
                        let storing = Arc::new(Storing {
                            stop: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                            stopped: tokio::sync::Notify::new(),
                        });
                        let claimed = {
                            let mut s = self.state.lock().unwrap();
                            match s.jobs.get_mut(&job) {
                                Some(j) if j.phase == JobPhase::Running => {
                                    j.phase = JobPhase::Storing;
                                    self.storing.lock().unwrap().insert(job.clone(), storing.clone());
                                    true
                                }
                                _ => false,
                            }
                        };
                        if !claimed {
                            let _ = self.runtime.remove_disk(&job).await;
                            return;
                        }
                        let within = self.storing_within(&job);
                        tokio::spawn(async move {
                            let (stored, sending) = me.store_outputs(&em, &job, &disk, &storing, within).await;
                            me.storing.lock().unwrap().remove(&job);
                            // Claimed here, so a stop admitted from now on is told its end follows.
                            let ours = match me.state.lock().unwrap().jobs.get_mut(&job) {
                                Some(j) if j.phase == JobPhase::Storing => {
                                    j.phase = JobPhase::Stopping;
                                    true
                                }
                                _ => false,
                            };
                            match stored {
                                _ if !ours => {}
                                Stored::Done => {
                                    me.tell(&em, "JobFinished", ended(json!({ "job": job, "exit_code": code })));
                                }
                                Stored::Failed(why) => {
                                    me.tell(
                                        &em,
                                        "JobFailed",
                                        ended(json!({ "job": job, "exit_code": code, "reason": format!("its outputs could not be stored: {why}"), "fix": "check the store takes what the order names, then order it again" })),
                                    );
                                }
                                Stored::Late => {
                                    me.tell(
                                        &em,
                                        "JobFailed",
                                        ended(json!({ "job": job, "exit_code": code, "reason": format!("its outputs were not stored within {} s, what was left of its deadline_seconds: they were not stored", within.unwrap_or_default().as_secs()), "fix": "leave less under /out, give the order a longer deadline_seconds, or check the store answers, then order it again" })),
                                    );
                                }
                                // The stop told it.
                                Stored::Stopped => {}
                            }
                            if let Some(sending) = sending {
                                let _ = sending.await;
                            }
                            let _ = me.runtime.remove_disk(&job).await;
                        });
                    }
                    (disk, _) => {
                        self.tell(&em, "JobFinished", ended(json!({ "job": job, "exit_code": code })));
                        if disk.is_some() {
                            let _ = self.runtime.remove_disk(&job).await;
                        }
                    }
                }
            }
            (RuntimeEvent::OutOfMemory { .. }, Owner::Deployment(dep)) => {
                if self.claim_deployment(&dep.id) {
                    // The engine said the device ran out, not that the container died: it is stopped so the memory
                    // the fact releases is really free.
                    if let Err(e) = self.runtime.stop(&dep.container).await {
                        tracing::warn!(container = %dep.container.0, error = %e, "the out-of-memory container could not be stopped");
                    }
                    let fix = match self.confine.engine.memory_bytes {
                        Some(ceiling) => format!("deploy a smaller model, or ask for more memory_bytes so it is placed where it fits; an engine may also hold {ceiling} bytes of host memory at most, which whoever runs the peer sets"),
                        None => "deploy a smaller model, or ask for more memory_bytes so it is placed where it fits".to_string(),
                    };
                    self.tell(
                        &em,
                        "OutOfMemory",
                        json!({ "deployment": dep.id, "model": dep.model, "device": dep.device.0, "memory_bytes": dep.memory_bytes, "fix": fix }),
                    );
                }
            }
            (RuntimeEvent::OutOfMemory { id }, Owner::Job(job)) => {
                if self.job_running(&job) {
                    let _ = self.runtime.stop(&id).await;
                    // The container's own memory ran out, the host's and not the device's: memory_bytes does not move it.
                    let ceiling = self
                        .state
                        .lock()
                        .unwrap()
                        .jobs
                        .get(&job)
                        .and_then(|j| j.host_memory_bytes);
                    let (reason, fix) = match ceiling {
                        Some(ceiling) => (
                            format!("out of host memory: a job holds {ceiling} bytes of host memory at most on this peer, device memory apart"),
                            "hold less in host memory (fewer loader workers, smaller batches, weights streamed to the device), or ask whoever runs the peer to raise the ceiling".to_string(),
                        ),
                        None => (
                            "out of host memory: the host had no more to give".to_string(),
                            "hold less in host memory (fewer loader workers, smaller batches, weights streamed to the device)".to_string(),
                        ),
                    };
                    self.tell(
                        &em,
                        "JobFailed",
                        json!({ "job": job, "reason": reason, "host_memory_bytes": ceiling, "fix": fix }),
                    );
                }
            }
            (RuntimeEvent::Failed { reason, .. }, Owner::Deployment(dep)) => {
                if self.claim_deployment(&dep.id) {
                    if dep.ready {
                        // The deploy's outcome stands; what it made has ended, and that is the deployment's own fact.
                        self.tell(
                            &em,
                            "DeploymentEnded",
                            json!({ "deployment": dep.id, "model": dep.model, "exit_code": null, "reason": reason }),
                        );
                    } else {
                        self.tell(
                            &em,
                            "DeploymentFailed",
                            json!({ "deployment": dep.id, "model": dep.model, "reason": reason, "fix": "read the container's logs on the host" }),
                        );
                    }
                }
            }
            (RuntimeEvent::Failed { reason, .. }, Owner::Job(job)) => {
                if self.job_running(&job) {
                    self.tell(
                        &em,
                        "JobFailed",
                        json!({ "job": job, "reason": reason, "fix": "read the container's logs on the host" }),
                    );
                }
            }
            (RuntimeEvent::Started { .. }, _) => {}
        }
    }

    /// Replays the runtime events that arrived for `container` before its start was told.
    async fn replay_unowned(&self, container: &ContainerId) {
        let kept = self.unowned.lock().unwrap().remove(container);
        if let Some(e) = kept {
            self.on_runtime(e).await;
        }
    }

    /// Marks a deployment as ending for the fact about to be told, unless it is already ending or gone, in which
    /// case the fact was or will be told by whoever claimed it.
    fn claim_deployment(&self, id: &str) -> bool {
        let mut s = self.state.lock().unwrap();
        match s.deployments.get_mut(id) {
            Some(d) if d.phase != Phase::Ending => {
                d.phase = Phase::Ending;
                true
            }
            _ => false,
        }
    }

    /// Who a container belongs to, with the emitter of the command that started it.
    fn owner_of(&self, container: &ContainerId) -> Option<(Owner, Emitter)> {
        let s = self.state.lock().unwrap();
        match s.by_container(container)? {
            Owner::Deployment(d) => {
                let em = self.emitter(&d.correlation);
                Some((Owner::Deployment(d), em))
            }
            Owner::Job(id) => {
                let j = s.jobs.get(&id)?;
                Some((Owner::Job(id), self.emitter(&j.correlation)))
            }
        }
    }

    fn job_running(&self, id: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .jobs
            .get(id)
            .is_some_and(|j| j.phase == JobPhase::Running)
    }

    /// `get-workloads`: what is deployed and what runs, now.
    pub fn workloads(&self, who: &Credential) -> Result<Value, BestError> {
        let held = self.holdings.held_by(&who.holder());
        let s = self.state.lock().unwrap();
        let mut v = workloads_view(&s, who, None);
        v["held_bytes"] = json!(held);
        // The orders of this peer's queue that wait for room, oldest first: one starting has its device already.
        let starting = self.starting.lock().unwrap().clone();
        v["queued"] = json!(s
            .waiting()
            .iter()
            .filter(|o| !starting.contains(&o.id))
            .filter(|o| who.grant.is_all() || o.holder == who.holder())
            .map(|o| json!({
                "job": o.id, "image": o.image, "memory_bytes": o.memory_bytes, "device": o.device,
                "holder": o.holder, "queued_at": o.queued_at, "queue_seconds": o.queue_seconds, "waiting": true
            }))
            .collect::<Vec<_>>());
        Ok(v)
    }
}

impl crate::queue::Steps for Peer {
    fn stepper(&self) -> &crate::queue::Stepper {
        &self.stepper
    }

    fn step_now(self: Arc<Self>) -> futures::future::BoxFuture<'static, ()> {
        Box::pin(async move { self.step(OffsetDateTime::now_utc()).await })
    }
}

#[async_trait]
impl Service for Peer {
    async fn hardware_state(&self, who: &Credential) -> Result<Value, BestError> {
        let mut v = crate::domain::host_state(&shown_to(self.hardware().await?, who));
        // Every device here offers what the container engine stands between a workload and the host.
        let isolation = self.runtime.isolation().await;
        for d in v["devices"].as_array_mut().into_iter().flatten() {
            d["isolation"] = json!(isolation);
        }
        // A peer that makes disks says so, its room null when its file system did not say it just now.
        if self.runtime.makes_disks() {
            v["disk"] = match self.disk_room().await {
                Some((free, total)) => json!({ "free_bytes": free, "total_bytes": total }),
                None => json!({ "free_bytes": null, "total_bytes": null }),
            };
        }
        Ok(v)
    }

    fn workloads(&self, who: &Credential) -> Result<Value, BestError> {
        Peer::workloads(self, who)
    }

    fn admit_pull(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        Peer::admit_pull(self, cmd, who)
    }

    async fn pull_image(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        Peer::pull_image(self, cmd, em).await
    }

    async fn admit_deploy(&self, cmd: Envelope, who: Credential, key: String) -> Result<(), BestError> {
        Peer::admit_deploy(self, cmd, who, key).await
    }

    async fn deploy(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        Peer::deploy(self, cmd, em).await
    }

    fn admit_undeploy(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        Peer::admit_undeploy(self, cmd, who)
    }

    async fn undeploy(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        Peer::undeploy(&self, cmd, em).await
    }

    async fn admit_run_job(&self, cmd: Envelope, who: Credential, key: String) -> Result<(), BestError> {
        Peer::admit_run_job(self, cmd, who, key).await
    }

    async fn run_job(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        Peer::run_job(self, cmd, em).await
    }

    fn admit_stop_job(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        Peer::admit_stop_job(self, cmd, who)
    }

    async fn stop_job(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        Peer::stop_job(&self, cmd, em).await
    }

    fn admit_prompt(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        Peer::admit_prompt(self, cmd, who)
    }

    fn admit_forget(&self, cmd: Envelope, who: &Credential) -> Result<(), BestError> {
        crate::forget::admit(&self.log, &cmd, who).map(|_| ())
    }

    async fn forget(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        let Ok(scope) = crate::forget::scope_of(&cmd) else {
            return;
        };
        match crate::forget::forget(&self.log, &crate::forget::sender_of(&em), &scope) {
            Ok(forgot) => {
                crate::forget::tell_forgotten(&em, &scope, &forgot, None);
            }
            Err(why) => {
                em.emit(
                    "CommandFailed",
                    json!({ "type": cmd.r#type, "reason": format!("the content is gone from what this peer serves, but its files could not all be rewritten: {why}; send forget again") }),
                );
            }
        }
    }

    async fn prompt(self: Arc<Self>, cmd: Envelope, em: Emitter) {
        Peer::prompt(&self, cmd, em).await
    }
}

/// The deployment `id` while it is ready and the caller's to prompt; otherwise the refusal at ingest that says what
/// to do.
pub(crate) fn ready_deployment<'a>(
    state: &'a State,
    id: &str,
    who: &Credential,
) -> Result<&'a crate::state::Deployment, BestError> {
    let Some(d) = state.deployments.get(id) else {
        return Err(BestError::bad_request(
            "NO_SUCH_DEPLOYMENT",
            format!("no deployment {id}: get-workloads lists what this peer runs for you, and deploy-model starts one"),
        )
        .with_details(json!({ "deployment": id })));
    };
    if !who.grant.is_all() && d.holder != who.holder() {
        return Err(not_yours("deployment", id));
    }
    match d.phase {
        Phase::Ready => Ok(d),
        Phase::Starting => Err(BestError::bad_request(
            "DEPLOYMENT_NOT_READY",
            format!("deployment {id} is not ready yet: follow its events to DeploymentReady, then prompt it"),
        )
        .with_details(json!({ "deployment": id }))),
        Phase::Ending => Err(BestError::bad_request(
            "DEPLOYMENT_ENDING",
            format!(
                "deployment {id} is ending: an undeploy was accepted; deploy the model again if it is still wanted"
            ),
        )
        .with_details(json!({ "deployment": id }))),
    }
}

/// `get-workloads`' body: what `state` holds for `who`, each row with the `cloud` when the state is a cloud's.
/// `held_bytes` is this state's alone; a door with more than one surface puts the whole door's in.
pub(crate) fn workloads_view(s: &State, who: &Credential, cloud: Option<&str>) -> Value {
    let mine = |holder: &str| who.grant.is_all() || holder == who.holder();
    let with_cloud = |mut row: Value| {
        if let Some(c) = cloud {
            row["cloud"] = json!(c);
        }
        row
    };
    let deployments: Vec<Value> = s
        .deployments
        .values()
        .filter(|d| mine(&d.holder))
        .map(|d| {
            with_cloud(json!({
                "deployment": d.id, "model": d.model, "engine": d.engine, "device": d.device.0,
                "memory_bytes": d.memory_bytes, "holder": d.holder, "peer": d.peer,
                "phase": d.phase.name(),
                "prompts": {
                    "answered": d.prompts.answered, "failed": d.prompts.failed,
                    "prompt_tokens": d.prompts.prompt_tokens, "completion_tokens": d.prompts.completion_tokens
                }
            }))
        })
        .collect();
    let jobs: Vec<Value> = s
        .jobs
        .values()
        .filter(|j| mine(&j.holder))
        .map(|j| {
            with_cloud(json!({
                "job": j.id, "image": j.image.0, "device": j.device.as_ref().map(|d| d.0.clone()),
                "memory_bytes": j.memory_bytes, "holder": j.holder, "peer": j.peer,
                "phase": j.phase.name()
            }))
        })
        .collect();
    json!({ "deployments": deployments, "jobs": jobs, "held_bytes": s.held_by(&who.holder()), "share_bytes": who.grant.memory_bytes })
}

/// A credential that may not use `scope` is refused with what it was approved for and what to do.
pub(crate) fn require(who: &Credential, scope: &str) -> Result<(), BestError> {
    if who.grant.allows(scope) {
        return Ok(());
    }
    Err(BestError::bad_request(
        "FORBIDDEN",
        format!(
            "this credential may not {scope}: it was approved for {}; ask whoever controls the machine to approve a credential that may (windlet-node approve <code> --may {scope})",
            who.grant.said()
        ),
    )
    .with_details(json!({ "needs": scope, "may": who.grant.scopes })))
}

/// A deploy or a job past the credential's share is refused with what it holds and what to do. `held` is what the
/// credential holds across the door, admitted workloads included.
pub(crate) fn within_share(held: u64, who: &Credential, needed: u64) -> Result<(), BestError> {
    let Some(share) = who.grant.memory_bytes else {
        return Ok(());
    };
    if held.saturating_add(needed) <= share {
        return Ok(());
    }
    Err(BestError::bad_request(
        "SHARE_EXCEEDED",
        format!(
            "this credential may hold {share} bytes of device memory and holds {held} across this door, every workspace counted: {needed} more does not fit; undeploy or stop something of yours first (get-workloads on each door you use lists them, with held_bytes the total), or ask for a larger share"
        ),
    )
    .with_details(json!({ "share_bytes": share, "held_bytes": held, "needed_bytes": needed, "room_bytes": share.saturating_sub(held) })))
}

/// Whether `who` was approved for a share of device memory. Such a credential runs its jobs on a device, where its
/// share counts them: a job with no device would hold the host's memory and processors outside the share.
pub(crate) fn has_share(who: &Credential) -> bool {
    who.grant.memory_bytes.is_some()
}

/// A credential whose approver set a count runs `ceiling` workloads of `kind` at once across the door, `running` of
/// them already, every workspace counted: one more is refused with what it runs and how to make room.
pub(crate) fn within_count(kind: &str, running: usize, ceiling: Option<u32>) -> Result<(), BestError> {
    let Some(ceiling) = ceiling.map(|c| c as usize) else {
        return Ok(());
    };
    if running < ceiling {
        return Ok(());
    }
    let (code, room) = match kind {
        "job" => ("JOBS_EXCEEDED", "stop one or let one finish first"),
        _ => ("DEPLOYMENTS_EXCEEDED", "undeploy one first"),
    };
    Err(BestError::bad_request(
        code,
        format!(
            "this credential may run {ceiling} {kind}(s) at once and runs {running} across this door, every workspace counted: {room} (get-workloads on each door you use lists them), or ask whoever approved it for more"
        ),
    )
    .with_details(json!({ "ceiling": ceiling, "running": running })))
}

/// Whether `who` sees and uses the accelerators alone, as its approver said (`approve --accelerators-only`): the
/// host's CPU and memory stay the operator's.
pub(crate) fn accelerators_only(who: &Credential) -> bool {
    who.grant.accelerators_only
}

/// `host` without the devices that offer the CPU alone.
pub(crate) fn accelerators(host: &Host) -> Host {
    Host {
        driver: host.driver.clone(),
        devices: host
            .devices
            .iter()
            .filter(|d| d.compute.iter().any(|c| *c != Compute::Cpu))
            .cloned()
            .collect(),
        observed_at: host.observed_at,
    }
}

/// The devices `who` is shown: every one, or the accelerators alone for a credential held to them.
pub(crate) fn shown_to(host: Host, who: &Credential) -> Host {
    if accelerators_only(who) {
        accelerators(&host)
    } else {
        host
    }
}

/// The devices a workload of `who` may be placed on. A credential held to the accelerators that names a device
/// offering the CPU alone, or asks on a host with no accelerator, is refused with why and what it may do instead.
pub(crate) fn usable_by(host: Host, who: &Credential, pinned: Option<&str>) -> Result<Host, BestError> {
    if !accelerators_only(who) {
        return Ok(host);
    }
    let usable = accelerators(&host);
    let ids: Vec<String> = usable.devices.iter().map(|d| d.id.0.clone()).collect();
    let cpu = pinned.filter(|p| host.devices.iter().any(|d| d.id.0 == *p) && !ids.iter().any(|i| i == p));
    if cpu.is_none() && !ids.is_empty() {
        return Ok(usable);
    }
    let condition = match cpu {
        Some(p) => format!("device {p} offers the CPU alone"),
        None => "no device here is an accelerator".into(),
    };
    let fix = if ids.is_empty() {
        "the owner can approve a key that is not held to the accelerators for work on the CPU".into()
    } else {
        format!("name one of {}, or leave device out", list(ids.iter()))
    };
    Err(BestError::bad_request(
        "ACCELERATORS_ONLY",
        format!("{condition}, and this credential runs on the accelerators alone, as its approver said: {fix}"),
    )
    .with_details(json!({ "device": pinned, "devices": ids })))
}

/// A workload asking for `asked` isolation where `offered` is the most there is is refused with what is offered and
/// what would meet it; `who_offers` says where, with its verb ("this peer offers").
pub(crate) fn within_isolation(
    asked: Option<Isolation>,
    offered: Isolation,
    who_offers: &str,
) -> Result<(), BestError> {
    let Some(asked) = asked.filter(|a| *a > offered) else {
        return Ok(());
    };
    Err(isolation_refused(asked, &[offered], who_offers))
}

/// The refusal of a workload asking for `asked` isolation where only `offered` is: what each level needs. `who_offers`
/// is the subject with its verb, as it agrees ("this peer offers", "cloud lab's members offer").
pub(crate) fn isolation_refused(asked: Isolation, offered: &[Isolation], who_offers: &str) -> BestError {
    let fix = match asked {
        Isolation::Process | Isolation::Container => {
            "the owner runs the peer over a container engine (WINDLET_NODE_RUNTIME=docker), not an engine installed on the host"
        }
        Isolation::UserNamespace => {
            "the owner runs the container engine rootless, or with its users remapped (userns-remap), or the workload goes where get-hardware-state says user-namespace"
        }
        Isolation::Vm => "no peer runs a workload in a virtual machine yet: ask for user-namespace or container",
    };
    let mut names: Vec<&str> = offered.iter().map(|o| o.name()).collect();
    names.sort();
    names.dedup();
    let offered_text = if names.is_empty() {
        "nothing".to_string()
    } else {
        names.join(", ")
    };
    BestError::bad_request(
        "ISOLATION_UNAVAILABLE",
        format!(
            "it asks for {} isolation and {who_offers} {offered_text}: {fix}",
            asked.name()
        ),
    )
    .with_details(json!({ "field": "isolation", "isolation": asked, "offered": names }))
}

/// A workload another credential holds is not this one's to end.
pub(crate) fn not_yours(kind: &str, id: &str) -> BestError {
    BestError::bad_request(
        "FORBIDDEN",
        format!("{kind} {id} was started by another credential: get-workloads lists yours, and only a credential approved for all may reach another's"),
    )
    .with_details(json!({ kind: id }))
}

/// The holder a credential may be told about: every one for a credential approved for all, else its own.
pub(crate) fn mine(who: &Credential) -> Option<String> {
    (!who.grant.is_all()).then(|| who.holder())
}

/// Where a workload needing `memory_bytes` on a device offering one of `apis` goes: the fitting device with the most
/// memory free after what is already promised there, or `pinned` when the caller named one. A refusal names what is
/// in the way and what to do about it.
pub(crate) fn place(
    host: &Host,
    state: &State,
    apis: &[Compute],
    memory_bytes: u64,
    pinned: Option<&str>,
    what: &str,
    mine: Option<&str>,
) -> Result<(DeviceId, Compute), BestError> {
    let ids: Vec<String> = host.devices.iter().map(|d| d.id.0.clone()).collect();
    let candidates: Vec<&windlet_node_gpu::Device> = match pinned {
        Some(p) => vec![host.devices.iter().find(|d| d.id.0 == p).ok_or_else(|| {
            BestError::bad_request(
                "NO_SUCH_DEVICE",
                format!(
                    "device {p} is not on this host: get-hardware-state lists {}",
                    list(ids.iter())
                ),
            )
            .with_details(json!({ "device": p, "devices": ids }))
        })?],
        None => host.devices.iter().collect(),
    };
    // The API each candidate offers among the wanted ones, the first wanted one winning.
    let offering: Vec<(&windlet_node_gpu::Device, Compute)> = candidates
        .iter()
        .filter_map(|d| {
            apis.iter()
                .find(|w| host.fit(w, 0).iter().any(|f| f.id == d.id))
                .map(|w| (*d, w.clone()))
        })
        .collect();
    if offering.is_empty() {
        let wanted: Vec<String> = apis.iter().map(api_name).collect();
        let offered: Vec<Value> = candidates
            .iter()
            .map(|d| json!({ "id": d.id.0, "compute": d.compute }))
            .collect();
        return Err(BestError::bad_request(
            "NO_DEVICE_FOR_ENGINE",
            format!(
                "{what} runs on {} and no device here offers one: get-hardware-state says what they offer",
                wanted.join(", ")
            ),
        )
        .with_details(json!({ "wanted": wanted, "devices": offered })));
    }
    let room = |d: &windlet_node_gpu::Device| {
        d.memory
            .free_bytes
            .min(d.memory.total_bytes.saturating_sub(state.reserved_on(&d.id)))
    };
    // The engine's APIs are listed in the order it prefers them (an accelerator before the CPU, which always has the
    // most room): the first API any fitting device offers wins, and among those the device with the most room.
    let rank = |c: &Compute| apis.iter().position(|w| w == c).unwrap_or(apis.len());
    let best = offering
        .iter()
        .filter(|(d, _)| d.availability.is_free() && room(d) >= memory_bytes)
        .min_by_key(|(d, c)| (rank(c), std::cmp::Reverse(room(d))));
    if let Some((d, c)) = best {
        return Ok((d.id.clone(), c.clone()));
    }
    // A busy device would hold it once its owner is done: what its owner holds of its memory is theirs for now.
    let waits: Vec<&windlet_node_gpu::Device> = offering
        .iter()
        .filter(|(d, _)| {
            !d.availability.is_free() && d.memory.total_bytes.saturating_sub(state.reserved_on(&d.id)) >= memory_bytes
        })
        .map(|(d, _)| *d)
        .collect();
    if !waits.is_empty() {
        return Err(device_busy(&waits, what, true));
    }
    let devices: Vec<Value> = offering
        .iter()
        .map(|(d, _)| {
            json!({
                "id": d.id.0, "name": d.name, "free_bytes": d.memory.free_bytes, "total_bytes": d.memory.total_bytes,
                "promised_bytes": state.reserved_on(&d.id), "room_bytes": room(d), "holders": state.holders_on(&d.id, mine)
            })
        })
        .collect();
    let told: Vec<String> = offering
        .iter()
        .map(|(d, _)| {
            format!(
                "{} ({}) has {} free of {} with {} promised",
                d.id.0,
                d.name,
                d.memory.free_bytes,
                d.memory.total_bytes,
                state.reserved_on(&d.id)
            )
        })
        .collect();
    Err(BestError::bad_request(
        "INSUFFICIENT_MEMORY",
        format!(
            "no device has {memory_bytes} bytes for {what}: {}. Undeploy a model (UndeployModel) or stop a job (StopJob) named in the details, or ask for less memory_bytes",
            told.join("; ")
        ),
    )
    .with_details(json!({ "memory_bytes": memory_bytes, "devices": devices })))
}

/// The host's CPU, as the device a job with no device runs on: the one that offers the CPU alone.
fn host_cpu(host: &Host) -> Option<&windlet_node_gpu::Device> {
    host.devices.iter().find(|d| d.compute == [Compute::Cpu])
}

/// The refusal of a workload that a busy device would hold: which, until when where the peer knows, and the owner's
/// reason where they gave one. `waits` when a run-job with queue_seconds would wait for it.
fn device_busy(busy: &[&windlet_node_gpu::Device], what: &str, waits: bool) -> BestError {
    let mut told = Vec::new();
    let mut details = Vec::new();
    for d in busy {
        let (until, reason) = match &d.availability {
            windlet_node_gpu::Availability::Busy { until, reason } => (until.clone(), reason.clone()),
            windlet_node_gpu::Availability::Free => (None, None),
        };
        let mut t = format!("{} ({})", d.id.0, d.name);
        if let Some(u) = &until {
            t.push_str(&format!(" until {u}"));
        }
        if let Some(r) = &reason {
            t.push_str(&format!(": {r}"));
        }
        told.push(t);
        details.push(json!({ "id": d.id.0, "until": until, "reason": reason }));
    }
    let what = if what.is_empty() {
        "it".to_string()
    } else {
        what.to_string()
    };
    BestError::bad_request(
        "DEVICE_BUSY",
        format!(
            "{what} would fit on {}, which its owner is using or holds: {}send it again once get-hardware-state shows it free{}",
            told.join("; "),
            if waits { "a run-job with queue_seconds waits for it; otherwise " } else { "" },
            if waits { ", or name another device" } else { "" }
        ),
    )
    .with_details(json!({ "devices": details }))
}

fn api_name(c: &Compute) -> String {
    match c {
        Compute::Cuda(_) => "cuda".into(),
        Compute::Rocm(_) => "rocm".into(),
        Compute::OneApi(_) => "one-api".into(),
        Compute::Metal => "metal".into(),
        Compute::Vulkan => "vulkan".into(),
        Compute::Cpu => "cpu".into(),
    }
}

/// The pace progress is told at. An engine reports every percent, sometimes every byte; a consumer that catches up
/// on the log reads every event told, so one workload tells its progress at steps of ten points on from the last
/// value told, at once when the value is final or went back (a new layer appeared), and at least
/// every few seconds while the engine keeps reporting, so a slow pull is seen to move. A report without a value
/// (the engine knows it is working, not how far) is told by time alone and moves no baseline.
pub struct Pace {
    inner: Mutex<Paced>,
}

#[derive(Default)]
struct Paced {
    /// The last value told: what the next step is measured from.
    value: Option<u8>,
    /// When anything was last told.
    at: Option<Instant>,
}

impl Pace {
    pub const STEP: u8 = 10;
    pub const AT_LEAST_EVERY: Duration = Duration::from_secs(5);

    /// Whether this report is told now.
    pub fn due(&self, pct: Option<u8>) -> bool {
        self.due_at(pct, Instant::now())
    }

    /// Whether a report arriving at `now` is told, and if so it is what the next is measured from.
    pub fn due_at(&self, pct: Option<u8>, now: Instant) -> bool {
        let mut p = self.inner.lock().unwrap();
        let overdue = p.at.is_none_or(|at| now.duration_since(at) >= Self::AT_LEAST_EVERY);
        let due = match (p.value, pct) {
            (_, None) => overdue,
            (None, Some(_)) => true,
            (Some(told), Some(v)) => {
                v != told && (v == 100 || v < told || v >= told.saturating_add(Self::STEP) || overdue)
            }
        };
        if due {
            p.at = Some(now);
            if pct.is_some() {
                p.value = pct;
            }
        }
        due
    }
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Paced::default()),
        }
    }
}

fn fix_for_runtime(e: &RuntimeError) -> &'static str {
    match e {
        RuntimeError::ImageNotFound(_) => "the registry has no such image: check the name and the tag",
        RuntimeError::NoSuchContainer(_) => "the container is already gone",
        RuntimeError::DeviceUnavailable(_) => {
            "the container engine cannot hand over that device: check the container toolkit on the host"
        }
        RuntimeError::Unreachable(_) => "the container engine is not running on the host: start it",
        // The NVIDIA toolkit refuses an image built for a CUDA newer than the host's driver offers.
        RuntimeError::Engine(m) if m.contains("unsatisfied condition: cuda") => {
            "the image needs a newer NVIDIA driver than this host has (get-hardware-state says the CUDA version it offers): ask whoever runs the peer to update the driver, or to name an engine built for that CUDA (WINDLET_NODE_VLLM_IMAGE, WINDLET_NODE_OLLAMA_IMAGE); a job may instead name an image built for that CUDA"
        }
        RuntimeError::Engine(_) => "read the container engine's logs on the host",
        RuntimeError::NoDisk(_) => {
            "a job with inputs or outputs needs a disk of its own on the machine: order it with less disk_bytes, or where the cloud says there is room"
        }
        RuntimeError::NoName(_) => "this runtime does not find a container by name: keep the id that start answered",
        RuntimeError::TooLarge(_) => "the image is larger than this peer pulls: order a smaller one",
        RuntimeError::NoRoom(_) => {
            "the machine's disk has too little room for the image: ask whoever runs the peer to free some, or order a smaller one"
        }
        RuntimeError::RoomUnknown(_) => {
            "the peer cannot read the room on the container engine's disk: ask whoever runs it to run it on the engine's host, where it can read the engine's root directory, or to hold its pulls to no floor"
        }
        RuntimeError::NoFollow(_) => "this runtime does not tell what a container writes: run it where Docker does",
    }
}

/// What to do about an engine's refusal; a peer serving from a store says where the model was looked for.
fn fix_for_engine(e: &EngineError, source: Source) -> String {
    match (e, source) {
        (EngineError::NotReady { .. }, _) => {
            "the engine did not come up in time: read its container's logs on the host".into()
        }
        (EngineError::ModelNotFound(_), Source::Registry) => {
            "the engine's library has no model by that name: check the name".into()
        }
        (EngineError::ModelNotFound(_), Source::Store) => {
            "the model is in the operator's model store only in part: ask whoever runs the peer to put it there again"
                .into()
        }
        (EngineError::Engine(_), _) => "read the engine's logs on the host".into(),
    }
}

/// Whether Ollama's library at `store` holds `model`: its manifest, where `ollama pull` writes one. A name with no
/// registry is Ollama's own, one with no namespace is in `library`, one with no tag is `latest`.
pub(crate) fn in_store(store: &std::path::Path, model: &str) -> bool {
    let after_slash = model.rfind('/').map(|i| i + 1).unwrap_or(0);
    let (name, tag) = match model[after_slash..].rfind(':') {
        Some(i) => (&model[..after_slash + i], &model[after_slash + i + 1..]),
        None => (model, "latest"),
    };
    let parts: Vec<&str> = name.split('/').collect();
    let path: Vec<&str> = match parts.as_slice() {
        [name] => vec!["registry.ollama.ai", "library", name],
        [namespace, name] => vec!["registry.ollama.ai", namespace, name],
        _ => parts,
    };
    if tag.is_empty() || path.iter().any(|p| p.is_empty() || *p == "." || *p == "..") {
        return false;
    }
    let mut manifest = store.join("manifests");
    for p in path.iter().chain([&tag]) {
        manifest.push(p);
    }
    manifest.is_file()
}

pub(crate) fn parse<T: serde::de::DeserializeOwned>(data: &Value) -> Result<T, BestError> {
    serde_json::from_value(data.clone())
        .map_err(|e| BestError::internal(format!("the command passed its schema but could not be read: {e}")))
}

pub(crate) fn list<'a, S: AsRef<str> + 'a>(items: impl Iterator<Item = &'a S>) -> String {
    let v: Vec<&str> = items.map(AsRef::as_ref).collect();
    if v.is_empty() {
        "none".into()
    } else {
        v.join(", ")
    }
}

/// The holder a command key names: its sender part is the credential's hash.
#[allow(dead_code)]
fn holder_of_key(key: &str) -> String {
    holder_of_hash(key.split(':').next().unwrap_or(""))
}

pub(crate) fn new_id(prefix: &str) -> String {
    format!("{prefix}-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
}

#[cfg(test)]
mod tests {
    use super::Pace;
    use std::time::Duration;

    #[test]
    fn a_reason_names_a_jobs_disk_as_the_job_sees_it_and_never_where_it_is_on_the_host() {
        let disk = std::path::Path::new("/home/u/.windlet-node/disks/job-0123456789ab");
        let said = |why: &str| super::as_the_job_sees_it(why, disk);
        assert_eq!(
            said("cannot write /home/u/.windlet-node/disks/job-0123456789ab/in/scene/a.txt: Permission denied"),
            "cannot write /in/scene/a.txt: Permission denied"
        );
        assert_eq!(
            said("cannot read /home/u/.windlet-node/disks/job-0123456789ab/out: Permission denied"),
            "cannot read /out: Permission denied"
        );
        assert_eq!(
            said("cannot read /home/u/.windlet-node/disks/job-0123456789ab/peer/job.json"),
            "cannot read the job's disk"
        );
        assert_eq!(said("the store answered 403"), "the store answered 403");
    }

    #[test]
    fn progress_is_told_at_steps_of_ten_at_the_end_and_when_it_went_back_whatever_the_engine_reports() {
        let t0 = std::time::Instant::now();
        let pace = Pace::default();
        let told: Vec<u8> = (0..=100).filter(|&p| pace.due_at(Some(p), t0)).collect();
        assert_eq!(told, vec![0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]);
        // A repeated final value is not told again.
        assert!(!pace.due_at(Some(100), t0));
        // A jump straight to the end is told at once, whatever the step.
        let pace = Pace::default();
        assert!(pace.due_at(Some(3), t0));
        assert!(!pace.due_at(Some(7), t0));
        assert!(pace.due_at(Some(100), t0));
        // A value that went back is told at once and is the new baseline: downloads done, extraction begun.
        assert!(pace.due_at(Some(12), t0));
        assert!(!pace.due_at(Some(19), t0));
        assert!(pace.due_at(Some(22), t0));
        assert!(
            pace.due_at(Some(100), t0),
            "the end, again, once the pull is really there"
        );
        // Time: a small move is told once the interval passed, not before.
        let pace = Pace::default();
        assert!(pace.due_at(Some(40), t0));
        assert!(!pace.due_at(Some(44), t0 + Pace::AT_LEAST_EVERY - Duration::from_millis(1)));
        assert!(pace.due_at(Some(44), t0 + Pace::AT_LEAST_EVERY));
        assert!(
            !pace.due_at(Some(44), t0 + Pace::AT_LEAST_EVERY * 2),
            "the same value is never told twice"
        );
        // A report without a value is told by time alone and does not move the baseline.
        let pace = Pace::default();
        assert!(pace.due_at(None, t0));
        assert!(!pace.due_at(None, t0));
        assert!(pace.due_at(Some(5), t0), "the first value is told whatever came before");
        assert!(!pace.due_at(Some(9), t0));
        assert!(pace.due_at(None, t0 + Pace::AT_LEAST_EVERY));
        assert!(
            pace.due_at(Some(15), t0 + Pace::AT_LEAST_EVERY),
            "the step is still measured from 5, not from the None"
        );
    }

    use super::*;

    #[test]
    fn an_image_built_for_a_newer_cuda_than_the_driver_is_refused_with_the_driver_and_the_override_named() {
        let refused = RuntimeError::Engine("the container did not start: Docker responded with status code 500: failed to create task for container: failed to create shim task: OCI runtime create failed: runc create failed: unable to start container process: error during container init: error running prestart hook #0: exit status 1, stdout: , stderr: Auto-detected mode as 'legacy'\nnvidia-container-cli: requirement error: unsatisfied condition: cuda>=13.0, please update your driver to a newer version, or use an earlier cuda container: unknown".into());
        let fix = fix_for_runtime(&refused);
        assert!(
            fix.contains("newer NVIDIA driver") && fix.contains("WINDLET_NODE_VLLM_IMAGE"),
            "{fix}"
        );
        assert_eq!(
            fix_for_runtime(&RuntimeError::Engine("anything else".into())),
            "read the container engine's logs on the host"
        );
    }

    #[cfg(unix)]
    #[test]
    fn every_input_and_directory_under_in_is_readable_by_the_job_whatever_the_peers_umask_made_it() {
        use std::os::unix::fs::PermissionsExt;
        let disk = tempfile::tempdir().unwrap();
        let input = disk.path().join("in");
        std::fs::create_dir_all(input.join("a/b")).unwrap();
        std::fs::write(input.join("top.txt"), "x").unwrap();
        std::fs::write(input.join("a/b/deep.bin"), "y").unwrap();
        std::fs::write(input.join("a/run.sh"), "z").unwrap();
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o7777;
        let set =
            |p: &std::path::Path, m: u32| std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap();
        for f in ["top.txt", "a/b/deep.bin"] {
            set(&input.join(f), 0o600);
        }
        set(&input.join("a/run.sh"), 0o700);
        for d in ["a/b", "a"] {
            set(&input.join(d), 0o700);
        }
        set(&input, 0o777);
        std::os::unix::fs::symlink("/etc/hostname", input.join("link")).unwrap();
        open_to_the_job(&input).unwrap();
        assert_eq!(mode(&input.join("top.txt")), 0o644);
        assert_eq!(mode(&input.join("a/b/deep.bin")), 0o644);
        assert_eq!(
            mode(&input.join("a/run.sh")),
            0o755,
            "what the owner may run, the job may too"
        );
        assert_eq!(mode(&input.join("a")), 0o755);
        assert_eq!(mode(&input.join("a/b")), 0o755);
        assert_eq!(mode(&input), 0o777, "what was more open stays so");
    }

    #[test]
    fn a_disk_too_full_and_a_disk_whose_room_cannot_be_read_are_each_given_their_own_fix() {
        let full = fix_for_runtime(&RuntimeError::NoRoom("x: under its floor".into()));
        assert!(full.contains("free some"), "{full}");
        let unknown = fix_for_runtime(&RuntimeError::RoomUnknown("x: cannot be read".into()));
        assert!(
            unknown.contains("engine's root directory")
                && unknown.contains("no floor")
                && !unknown.contains("free some"),
            "{unknown}"
        );
    }

    #[test]
    fn a_runtime_that_finds_no_container_by_name_is_refused_with_the_id_to_keep() {
        let fix = fix_for_runtime(&RuntimeError::NoName("anything".into()));
        assert!(fix.contains("keep the id"), "{fix}");
        assert!(!fix.contains("engine's logs"), "{fix}");
    }

    #[test]
    fn a_card_with_room_wins_over_the_host_cpu_whatever_the_ram() {
        let mut cpu = windlet_node_gpu::Fake::cuda_card("cpu-0", "host", 120, "0");
        cpu.compute = vec![Compute::Cpu];
        let host = Host {
            driver: None,
            devices: vec![cpu, windlet_node_gpu::Fake::cuda_card("GPU-a", "card", 24, "12.8")],
            observed_at: std::time::SystemTime::now(),
        };
        let state = State::default();
        let ollama = windlet_node_engine::Kind::Ollama.runs_on();
        let (id, api) = place(&host, &state, &ollama, 4 << 30, None, "ollama", None).unwrap();
        assert_eq!((id.0.as_str(), api), ("GPU-a", Compute::Cuda("0".into())));
        // Only when no card has the room does the CPU take it.
        let (id, api) = place(&host, &state, &ollama, 30 << 30, None, "ollama", None).unwrap();
        assert_eq!((id.0.as_str(), api), ("cpu-0", Compute::Cpu));
        // A job with no stated API goes to the card too.
        let (id, _) = place(&host, &state, &any_compute(), 1 << 30, None, "a job", None).unwrap();
        assert_eq!(id.0, "GPU-a");
    }
}
