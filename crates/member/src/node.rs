use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use serde_json::{json, Value};
use tokio::sync::{broadcast, oneshot};
use tokio::task::JoinSet;
use windlet_node_gpu::{DeviceId, Gpu, Host, Usage};
use windlet_node_runtime::{
    Confinement, ContainerId, Event, ImageRef, Isolation, Mount, Network, Progress, Pull, PullLimits, RegistryToken,
    Runtime, RuntimeError, Spec,
};

use crate::busy::{self, Watch};
use crate::facts::{fact, Outbox, Settled};
use crate::landing::{Dirs, Names, Seen, LAND};
use crate::logs::Logs;
use crate::node_logs::{Lines, NodeLogs};
use crate::platform::{Credential, Landing, Platform, Room, Running, Sent, LONGEST_THROTTLE, MOST_IMAGE_BOUND_TOLD};
use crate::readings::{self, gib};
use crate::recent::Recent;
use crate::records::{Found, LeftImage, Record, Records};
use crate::settable::{self, Refusal};
use crate::settings::{Settings, DEFAULT_JOB_MEMORY, SMALLEST_FLOOR};
use crate::storage::{Input, NotFetched, Storage};
use crate::stream::Sse;
use crate::tunnel::{Door, Doors, Holding};
use crate::upgrade::Upgrades;

pub const STOPPING_GRACE: Duration = Duration::from_secs(5);
pub const LONGEST_STOP_WAIT: Duration = Duration::from_secs(60);
pub const UNRECORDED: &str =
    "the node could not record its run in WINDLET_NODE_MEMBER_DATA, so it stopped it rather than leave it to outlive the node";
pub const HELD_UNSTOPPED: &str = "its device is still held by an order that did not stop";
pub const HOST_MEMORY_HELD: &str =
    "the host memory this node's jobs share is held by the orders it runs: its size's host memory is not free here";
pub const HOST_MEMORY_SHORT: &str = "its size's host memory is more than this node's jobs share";
pub const RESTARTING_FOR_SETTINGS: &str = "this node was restarting to take a change to its settings";
pub const FLUSH_ALLOWANCE: Duration = Duration::from_secs(5);
const OWN_LINES_ALLOWANCE: Duration = Duration::from_secs(2);
pub const HEARD_AT_MOST: usize = 10_000;
pub const NODE_RESTARTED: &str = "the node that ran it was restarted";
pub const NODE_STOPPED: &str = "the node that ran it was stopped by its owner";
pub const IMAGE_UNPULLED: &str = "its image was not found, or its registry refused it or could not be reached";
const MOST_HELD_CHARS: usize = 600;
pub const ENGINE_FAILED: &str = "the container engine failed: the node's owner reads why in its log";
pub const ENGINE_REFUSED: &str = "the container engine refused to start its container";
pub const DEVICE_UNAVAILABLE: &str = "the device is not available to this engine";
pub const CONTAINER_FAILED: &str = "the container engine says its container failed";
pub const NO_ROOM: &str = "the node has no room for its image";
pub const IMAGE_LARGE: &str = "its image is larger than the node allows";
pub const PULL_STALLED: &str = "its image's pull made no progress within the node's bound, so the node gave it up";
pub const PULL_LATE: &str = "its image was not pulled within the longest pull the node allows";
pub const REGISTRY_UNLISTED: &str = "its image's registry is not one its owner lets this node pull from";
pub const REGISTRY_LOCAL: &str =
    "its image's registry is on a loopback, private or link-local address, which the node never pulls from";
pub const INPUTS_NOT_FETCHED: &str = "its inputs were not fetched";
pub const INPUTS_NEED_DISK: &str = "its inputs need more disk than the node has free";
pub const NO_DISK_ROOM: &str = "the node has no room for the order's disk";
pub const NO_DISK: &str = "the node could not make the order's disk";
pub const DISK_DIRS: [&str; 4] = ["in", "out", "work", "land"];
pub const PROBE_DISK: &str = "windlet-node-member-probe";
const PROBE_BYTES: u64 = 16 << 20;
pub const HELPER_TOO_OLD: &str = "the disk helper made a disk without what this node mounts: it is older than this node. Install the helper of this node's build in its place, as root, and restart the node; until then this node makes no disk and offers no room for one, so it is given no order that names one";
pub const NO_JOB_NETWORK: &str = "this node does not offer the network its placement named";
pub const NETWORK_UNOPENED: &str = "the node could not open the order's network";
pub const NO_JOB_LAND: &str = "this node does not land an order's results as its placement asked";
const MOST_LAND_NOTES: usize = 100;
pub const PROXY_IMAGE: &str =
    "gcr.io/distroless/cc-debian12@sha256:e5d81ddde149641e2a9ba55be4545bc125c67de07508b03ba4c22e6eb0ded5aa";
pub const PROXY_BINARY: &str = "/windlet-node-member-proxy";
pub const WORK: &str = "/work";
const DOOR_MEMORY: u64 = 256 << 20;
const DOOR_PIDS: u64 = 64;
const DOOR_FILES: u64 = 4096;
pub const OUTPUT_LARGER: &str = "its output was larger than its disk";
pub const OUTPUT_LATE: &str = "its output was not uploaded within storage.output_seconds";
pub const OUTPUT_REFUSED: &str = "the store refused its output";
pub const DEFAULT_OUTPUT_SECONDS: u64 = 7200;
pub const MOST_PARTS: u32 = 10_000;
pub const PART_ATTEMPTS: usize = 3;
/// How long the abort of an unfinished upload in the node's own store may hold up telling the door the output failed.
pub const ABORT_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

/// Where an output's parts go: the door's store, each part's URL asked of the door, or the node's own, each signed by the node.
enum Target<'a> {
    Door,
    Store {
        store: &'a crate::own_store::OwnStore,
        key: &'a str,
        upload: &'a str,
    },
}
pub const DRAINED_READINGS: u32 = 2;
pub const IMAGE_UNREADABLE: &str =
    "its image is not an image reference: a registry, a path, a tag and a digest as Docker reads them";

const ROOM_MISSES: u32 = 3;

#[derive(Clone, Debug)]
pub struct Tuning {
    pub call_bound: Duration,
    pub retry_after: Duration,
    pub reconnect_after: Duration,
    pub stream_idle: Duration,
    pub stop_bound: Duration,
    pub stop_retry_after: Duration,
    pub logs_every: Duration,
    pub node_logs_every: Duration,
    pub resolve: crate::image::Resolve,
    pub link_speed: fn() -> Option<u64>,
    pub transfer_stall: Duration,
    pub update_after: Duration,
    pub update_every: Duration,
    pub upgrade_bound: Duration,
    pub listening_every: Duration,
    pub land_every: Duration,
    pub land_refused_after: Duration,
    pub land_end_bound: Duration,
    pub room_unknown_again: Duration,
    pub disk_slack: u64,
    pub settings_held: u32,
    pub settings_restart_after: Duration,
    pub relay_host: std::net::Ipv4Addr,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            call_bound: Duration::from_secs(10),
            retry_after: Duration::from_secs(2),
            reconnect_after: Duration::from_secs(1),
            stream_idle: Duration::from_secs(45),
            stop_bound: Duration::from_secs(30),
            stop_retry_after: Duration::from_secs(5),
            logs_every: Duration::from_secs(2),
            node_logs_every: Duration::from_secs(10),
            resolve: crate::image::Resolve::default(),
            link_speed: crate::speed::link_mbps,
            transfer_stall: Duration::from_secs(300),
            update_after: Duration::from_secs(60),
            update_every: Duration::from_secs(6 * 60 * 60),
            upgrade_bound: Duration::from_secs(20 * 60),
            listening_every: Duration::from_secs(2),
            land_every: Duration::from_secs(1),
            land_refused_after: Duration::from_secs(60),
            land_end_bound: Duration::from_secs(30 * 60),
            room_unknown_again: Duration::from_secs(10 * 60),
            disk_slack: 1 << 30,
            settings_held: settable::HELD_READINGS,
            settings_restart_after: Duration::ZERO,
            relay_host: crate::proxy::RELAY_HOST,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    Asked,
    KeyRefused,
    SettingsChanged,
}

pub const KEY_REFUSED_EXIT: i32 = 3;
pub const SETTINGS_CHANGED_EXIT: i32 = 4;

#[derive(Debug)]
enum Stop {
    Asked(String),
    Ended(String),
    NodeStopping,
}

struct Live {
    device: String,
    host_memory: u64,
    unstopped: bool,
    stop: Option<oneshot::Sender<Stop>>,
}

struct Order {
    id: String,
    device: String,
    host_memory: u64,
    image: String,
    args: Vec<String>,
    disk_bytes: Option<u64>,
    sites: Option<Vec<String>>,
    port: Option<u16>,
    land: bool,
}

impl Order {
    fn behind_a_door(&self) -> bool {
        self.sites.is_some() || self.port.is_some()
    }
}

pub fn missing_dirs(disk: &std::path::Path) -> Vec<&'static str> {
    DISK_DIRS.into_iter().filter(|dir| !disk.join(dir).is_dir()).collect()
}

async fn whole_disks(runtime: &Arc<dyn Runtime>, bound: Duration) -> bool {
    if !runtime.makes_disks() {
        return false;
    }
    let remove_probe = || async {
        match tokio::time::timeout(bound, runtime.remove_disk(PROBE_DISK)).await {
            Ok(Ok(())) => true,
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "the probe disk could not be removed: the next start removes it first");
                false
            }
            Err(_) => {
                tracing::warn!(
                    bound_s = bound.as_secs(),
                    "the probe disk was not removed in time: the next start removes it first"
                );
                false
            }
        }
    };
    let _ = tokio::time::timeout(bound, runtime.remove_disk(PROBE_DISK)).await;
    let made = match tokio::time::timeout(bound, runtime.make_disk(PROBE_DISK, PROBE_BYTES)).await {
        Ok(Ok(disk)) => disk,
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "the disk helper made no probe disk at start: the first order's disk tells whether it makes what this node mounts");
            remove_probe().await;
            return true;
        }
        Err(_) => {
            tracing::warn!(bound_s = bound.as_secs(), "the disk helper made no probe disk in time at start: the first order's disk tells whether it makes what this node mounts");
            remove_probe().await;
            return true;
        }
    };
    let missing = missing_dirs(&made);
    remove_probe().await;
    if missing.is_empty() {
        return true;
    }
    tracing::warn!(missing = %missing.join(", "), "{HELPER_TOO_OLD}");
    false
}

pub fn door_of(order: &str) -> String {
    format!("windlet-node-member-door-{order}")
}

fn behind_the_door() -> Vec<(String, String)> {
    let proxy = format!("http://{}:{}", crate::proxy::ALIAS, crate::proxy::PORT);
    let own = "localhost,127.0.0.1,0.0.0.0,::1";
    [
        ("HTTPS_PROXY", proxy.as_str()),
        ("HTTP_PROXY", proxy.as_str()),
        ("https_proxy", proxy.as_str()),
        ("http_proxy", proxy.as_str()),
        ("NO_PROXY", own),
        ("no_proxy", own),
        ("HOME", WORK),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value.to_string()))
    .collect()
}

#[derive(Default)]
struct Upgrading {
    target: Option<String>,
    drained: u32,
    asked: Option<std::time::Instant>,
    resting: HashMap<String, std::time::Instant>,
    confirmed: bool,
    automatic: bool,
    told: Option<String>,
    failed_build: Option<String>,
    held: Option<String>,
}

#[derive(Default)]
struct Following {
    accepted: Option<settable::Values>,
    held: u32,
    refused: Vec<Refusal>,
    told: std::collections::BTreeMap<String, String>,
    applying: bool,
    unwritten_told: bool,
}

enum Step {
    Wait,
    Ask(String),
    GiveUp(String),
    Stop,
}

#[derive(Default)]
struct Tally {
    started: bool,
    platform_ended: bool,
    lander: Option<Lander>,
}

struct Lander {
    order: String,
    bound: Duration,
    ended: tokio::sync::watch::Sender<bool>,
    running: tokio::task::JoinHandle<()>,
}

impl Lander {
    async fn finish(lander: Option<Lander>) {
        if let Some(mut lander) = lander {
            let _ = lander.ended.send(true);
            if tokio::time::timeout(lander.bound, &mut lander.running).await.is_err() {
                tracing::warn!(order = %lander.order, "what the order's job left in /land was not all stored in time: the rest goes with its disk");
                lander.running.abort();
                let _ = lander.running.await;
            }
        }
    }
}

#[derive(Default)]
struct Landed {
    names: Names,
    pending: std::collections::BTreeMap<String, Pending>,
    told: std::collections::HashSet<String>,
}

#[derive(Default)]
struct Pending {
    begun: Option<(Landing, u64)>,
    sha256: Option<String>,
    puts: usize,
    refused: bool,
    not_before: Option<tokio::time::Instant>,
}

enum End {
    Tell(&'static str, Value),
    Quiet,
}

fn tell(r#type: &'static str, data: Value) -> End {
    End::Tell(r#type, data)
}

struct InputsAt {
    objects: usize,
    fetched: AtomicUsize,
    bytes: AtomicU64,
    /// The bytes of all the inputs; none when one is in the team's own store, whose size the door does not know.
    total: Option<u64>,
}

struct Fetching {
    order: String,
    all: Arc<Mutex<HashMap<String, Arc<InputsAt>>>>,
}

/// An order's image being pulled, as the engine said it last, and the bytes the last reading told, and when: its rate
/// is of the time between two readings.
struct PullAt {
    now: Mutex<Pull>,
    told: Mutex<(u64, std::time::Instant)>,
}

/// An order being set up once its image is there, until its job starts: the step it is at, and since when. Dropped
/// however that ends.
struct SettingUp {
    order: String,
    all: Arc<Mutex<HashMap<String, (&'static str, std::time::Instant)>>>,
}

impl SettingUp {
    fn at(&self, step: &'static str) {
        let now = std::time::Instant::now();
        self.all.lock().unwrap().insert(self.order.clone(), (step, now));
    }
}

impl Drop for SettingUp {
    fn drop(&mut self) {
        self.all.lock().unwrap().remove(&self.order);
    }
}

/// While held, its order's pull is told with the node's readings; dropped when the pull ends, however it ends.
struct Pulling {
    order: String,
    all: Arc<Mutex<HashMap<String, Arc<PullAt>>>>,
}

impl Drop for Pulling {
    fn drop(&mut self) {
        self.all.lock().unwrap().remove(&self.order);
    }
}

impl Drop for Fetching {
    fn drop(&mut self) {
        self.all.lock().unwrap().remove(&self.order);
    }
}

fn failed_with_output(order: &Order, mut data: Value) -> End {
    if order.disk_bytes.is_some() {
        data["output_follows"] = json!(true);
    }
    tell("JobFailed", data)
}

#[derive(Default)]
struct PullsAtOnce {
    running: usize,
    begun: u64,
}

struct PullUnderWay {
    at_once: Arc<Mutex<PullsAtOnce>>,
    began: u64,
    beside_another: bool,
}

impl PullUnderWay {
    fn begin(at_once: &Arc<Mutex<PullsAtOnce>>) -> Self {
        let mut now = at_once.lock().unwrap();
        let beside_another = now.running > 0;
        now.running += 1;
        now.begun += 1;
        Self {
            at_once: at_once.clone(),
            began: now.begun,
            beside_another,
        }
    }

    fn alone(&self) -> bool {
        let now = self.at_once.lock().unwrap();
        !self.beside_another && now.running == 1 && now.begun == self.began
    }
}

impl Drop for PullUnderWay {
    fn drop(&mut self) {
        self.at_once.lock().unwrap().running -= 1;
    }
}

pub struct Node {
    job_network: bool,
    doors: Doors,
    tunnel: Mutex<Option<Holding>>,
    tunnel_refused: Mutex<Option<String>>,
    disks: AtomicBool,
    settings: Settings,
    gpu: Arc<dyn Gpu>,
    runtime: Arc<dyn Runtime>,
    platform: Platform,
    outbox: Outbox,
    logs: Arc<Logs>,
    node_logs: Arc<NodeLogs>,
    tuning: Tuning,
    isolation: Isolation,
    confinement: Confinement,
    watch: Option<Watch>,
    reporting: Mutex<Option<bool>>,
    throttled: Mutex<(Option<std::time::Instant>, Duration)>,
    live: Mutex<HashMap<String, Live>>,
    heard: Mutex<Recent>,
    runs: Mutex<JoinSet<()>>,
    records: Arc<Records>,
    pulled: tokio::sync::Mutex<HashMap<String, String>>,
    landed: Mutex<HashMap<String, (u64, u64)>>,
    left: Mutex<Vec<LeftImage>>,
    left_writes: Mutex<()>,
    left_stuck: Mutex<HashSet<String>>,
    pulls_at_once: Arc<Mutex<PullsAtOnce>>,
    undecided: Mutex<HashSet<String>>,
    storage: Storage,
    closing: tokio::sync::watch::Sender<bool>,
    disk_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    held_disks: Arc<Mutex<HashMap<String, u64>>>,
    room_misses: Mutex<(u32, std::time::Instant)>,
    fetching: Arc<Mutex<HashMap<String, Arc<InputsAt>>>>,
    pulling: Arc<Mutex<HashMap<String, Arc<PullAt>>>>,
    starting: Arc<Mutex<HashMap<String, (&'static str, std::time::Instant)>>>,
    link: Mutex<crate::speed::Link>,
    upgrades: Option<Upgrades>,
    upgrading: Mutex<Upgrading>,
    following: Mutex<Following>,
    settings_changed: tokio::sync::Notify,
    restarting: AtomicBool,
}

/// Whether the door is at a private address, on this machine or its LAN, where the urls it hands may be too.
fn door_is_private(url: &str) -> bool {
    use std::net::ToSocketAddrs;
    match crate::storage::host_address(url) {
        Ok(Some(ip)) => !crate::image::public(ip),
        Ok(None) => reqwest::Url::parse(url)
            .ok()
            .and_then(|u| {
                u.host_str()
                    .map(|h| (h.to_string(), u.port_or_known_default().unwrap_or(443)))
            })
            .and_then(|(host, port)| (host.as_str(), port).to_socket_addrs().ok())
            .is_some_and(|mut found| found.any(|a| !crate::image::public(a.ip()))),
        Err(()) => false,
    }
}

impl Node {
    pub async fn new(
        settings: Settings,
        gpu: Arc<dyn Gpu>,
        runtime: Arc<dyn Runtime>,
        tuning: Tuning,
    ) -> Result<Arc<Self>, String> {
        let platform = Platform::new(&settings, tuning.call_bound)?;
        let storage = Storage::new(
            settings.cleartext,
            door_is_private(&settings.url),
            tuning.call_bound,
            tuning.transfer_stall,
        )?;
        let (data, name, account) = (settings.data.clone(), settings.node.clone(), settings.account.clone());
        let records = tokio::task::spawn_blocking(move || Records::open(&data, &name, &account))
            .await
            .map_err(|e| format!("WINDLET_NODE_MEMBER_DATA: the node's records could not be opened: {e}"))??;
        let records = Arc::new(records);
        let held_disks: Arc<Mutex<HashMap<String, u64>>> = Arc::new(Mutex::new(HashMap::new()));
        let settled: Settled = {
            let (records, held) = (records.clone(), held_disks.clone());
            Arc::new(move |orders: &[String]| {
                for order in orders {
                    match records.settle(order) {
                        Ok(true) => {
                            held.lock().unwrap().remove(order);
                        }
                        Ok(false) => {}
                        Err(e) => {
                            tracing::warn!(%order, error = %e, "the record of an ended run could not be removed")
                        }
                    }
                }
            })
        };
        let isolation = runtime.isolation().await;
        let job_network = settings.job_network && runtime.closes_networks().await;
        if settings.job_network && !job_network {
            tracing::warn!(
                "WINDLET_NODE_MEMBER_JOB_NETWORK is on, but this container engine does not hold a job's network closed: it needs Docker 26 or later, so this node offers no network"
            );
        }
        let link_mbps = (tuning.link_speed)();
        let outbox = Outbox::start(platform.clone(), tuning.retry_after, settled);
        let logs = Logs::start(platform.clone(), tuning.logs_every, settings.log_bound_bytes);
        let node_logs = NodeLogs::start(platform.clone(), Lines::shared(), tuning.node_logs_every);
        let confinement = Confinement {
            memory_bytes: Some(settings.job_memory_bytes),
            cpus: Some(settings.cpus),
            pids: Some(settings.job_pids),
            open_files: Some(settings.job_files),
            ..Confinement::default()
        };
        let watch = settings.busy.clone().map(Watch::new);
        let upgrades = Upgrades::at(&settings.data);
        Ok(Arc::new(Self {
            job_network,
            doors: Doors::default(),
            tunnel: Mutex::new(None),
            tunnel_refused: Mutex::new(None),
            disks: AtomicBool::new(whole_disks(&runtime, tuning.call_bound).await),
            watch,
            settings,
            gpu,
            runtime,
            platform,
            outbox,
            logs,
            node_logs,
            tuning,
            isolation,
            confinement,
            reporting: Mutex::new(None),
            throttled: Mutex::new((None, Duration::ZERO)),
            live: Mutex::new(HashMap::new()),
            heard: Mutex::new(Recent::new(HEARD_AT_MOST)),
            runs: Mutex::new(JoinSet::new()),
            landed: Mutex::new(HashMap::new()),
            left: Mutex::new(records.left()),
            left_writes: Mutex::new(()),
            left_stuck: Mutex::new(HashSet::new()),
            pulls_at_once: Arc::default(),
            records,
            pulled: tokio::sync::Mutex::new(HashMap::new()),
            undecided: Mutex::new(HashSet::new()),
            storage,
            closing: tokio::sync::watch::channel(false).0,
            disk_locks: Mutex::new(HashMap::new()),
            held_disks,
            room_misses: Mutex::new((0, std::time::Instant::now())),
            fetching: Arc::new(Mutex::new(HashMap::new())),
            pulling: Arc::new(Mutex::new(HashMap::new())),
            starting: Arc::new(Mutex::new(HashMap::new())),
            link: Mutex::new(crate::speed::Link { link_mbps }),
            upgrades,
            upgrading: Mutex::new(Upgrading::default()),
            following: Mutex::new(Following::default()),
            settings_changed: tokio::sync::Notify::new(),
            restarting: AtomicBool::new(false),
        }))
    }

    pub fn records(&self) -> &Records {
        &self.records
    }

    pub fn look(&self) -> Result<Host, String> {
        self.gpu.snapshot().map_err(|e| e.to_string())
    }

    pub fn announce(&self, host: &Host) {
        tracing::info!(
            node = %self.settings.node,
            build = self.settings.build.as_deref().unwrap_or("unknown"),
            driver = host.driver.as_deref().unwrap_or("none"),
            devices = ?readings::described(host),
            isolation = self.isolation.name(),
            r#box = %boxed(&self.confinement),
            readings_every_s = self.settings.readings_every.as_secs(),
            disk_floor_bytes = self.settings.disk_floor_bytes,
            image_bound_bytes = self.settings.image_bound_bytes,
            job_network = self.job_network,
            pull_bound_s = self.settings.pull_bound.as_secs(),
            pull_longest_s = self.settings.pull_longest.as_secs(),
            log_bound_bytes = self.settings.log_bound_bytes,
            registries = %self.settings.registries.as_ref().map_or("*".to_string(), |r| r.join(",")),
            "windlet-node-member is on the platform"
        );
        if !self.settings.applied.is_empty() {
            tracing::info!(
                settings = %settable::listed(&settable::Values::new(), &self.settings.applied),
                "the values the platform set for this node are in force over its env"
            );
        }
        match &self.settings.registries {
            None => tracing::warn!(
                "WINDLET_NODE_MEMBER_REGISTRIES=*: any registry is allowed, so a renter's own registry sees this host's public address and can steer its Docker, through its login or a redirect, at the host's loopback, network or cloud metadata address; name the registries instead"
            ),
            Some(list) => {
                for named in list.iter().filter(|r| crate::image::named_by_default_port(r)) {
                    tracing::warn!(
                        registry = %named,
                        "WINDLET_NODE_MEMBER_REGISTRIES names a registry with its scheme's default port: Docker reads that as a registry apart from the one without it, so this entry never matches an image written without the port; drop the port"
                    );
                }
            }
        }
        if self.settings.smallest_size_set {
            tracing::warn!(
                "WINDLET_NODE_MEMBER_SMALLEST_SIZE is no longer read: a card sells as every size it and the node meet and as its GPU model's offer, so no card is kept for a larger size; remove the setting"
            );
        }
        if self.settings.job_memory_bytes < SMALLEST_FLOOR {
            tracing::warn!(
                job_memory_bytes = self.settings.job_memory_bytes,
                smallest_floor_bytes = SMALLEST_FLOOR,
                "WINDLET_NODE_MEMBER_JOB_MEMORY is under the smallest size's host memory floor: no order the platform sizes fits, so every one is refused; set WINDLET_NODE_MEMBER_JOB_MEMORY=16G or more on a host that has it"
            );
        }
        match &self.settings.busy {
            Some(t) => tracing::info!(
                memory_bytes = t.memory_bytes,
                utilisation_pct = t.utilisation_pct,
                busy_after_s = t.busy_after.as_secs(),
                free_after_s = t.free_after.as_secs(),
                "a card its owner uses takes no new order: busy once processes not the node's hold more than memory_bytes of it or more than utilisation_pct of its compute for busy_after_s, free after free_after_s under both; WINDLET_NODE_MEMBER_BUSY=off turns this off"
            ),
            None => tracing::info!("WINDLET_NODE_MEMBER_BUSY=off: the owner's own use of a card is not watched"),
        }
    }

    pub async fn announce_room(&self) {
        let floor = self.settings.disk_floor_bytes;
        if floor == 0 {
            return tracing::info!(
                "WINDLET_NODE_MEMBER_DISK_FLOOR=0: the room on the engine's disk is not checked before a pull"
            );
        }
        match tokio::time::timeout(self.tuning.call_bound, self.runtime.image_room()).await {
            Ok(Some(free)) if free >= floor => tracing::info!(
                free_bytes = free,
                floor_bytes = floor,
                "the engine's disk has room for images"
            ),
            Ok(Some(free)) => tracing::warn!(
                free_bytes = free,
                floor_bytes = floor,
                "the engine's disk has less free than WINDLET_NODE_MEMBER_DISK_FLOOR: an order is refused unless letting go of what pulls given up left brings it over"
            ),
            Ok(None) | Err(_) => tracing::warn!(
                floor_bytes = floor,
                "the engine did not say how much room its disk has: every order is refused until it does"
            ),
        }
    }

    pub fn link(&self) -> crate::speed::Link {
        self.link.lock().unwrap().clone()
    }

    pub async fn watch_releases(&self) {
        if !self.settings.update_check {
            return tracing::info!(
                "WINDLET_NODE_MEMBER_UPDATE_CHECK=off: the node does not check whether a newer build is released"
            );
        }
        let Some(releases) = self.settings.releases.clone() else {
            return tracing::info!(
                "WINDLET_NODE_MEMBER_RELEASES is not set: the node does not check whether a newer build is released"
            );
        };
        let Some(build) = self.settings.build.clone() else {
            return tracing::info!(
                "the node knows no commit it was built from, so it does not check for a newer build"
            );
        };
        let mut told: Option<String> = None;
        let mut tick = tokio::time::interval_at(
            tokio::time::Instant::now() + self.tuning.update_after,
            self.tuning.update_every,
        );
        loop {
            tick.tick().await;
            if self.upgrades.is_some() && self.upgrading.lock().unwrap().automatic {
                continue;
            }
            match crate::releases::latest(&releases, self.settings.cleartext, self.tuning.call_bound).await {
                Ok(latest) if latest != build && told.as_ref() != Some(&latest) => {
                    tracing::warn!(
                        latest = %latest,
                        build = %build,
                        upgrade = %crate::releases::UPGRADE,
                        "another build of windlet-node-member is the latest released: upgrade it when the node is not rented, since the orders it runs end as stopped"
                    );
                    told = Some(latest);
                }
                Ok(_) => {}
                Err(why) => tracing::debug!(why = %why, "the node could not check whether a newer build is released"),
            }
        }
    }

    pub async fn keep_runtimes(&self) {
        let named = match self.settings.runtimes {
            false => {
                tracing::info!(
                    "WINDLET_NODE_MEMBER_RUNTIMES=off: the node keeps no runtime, and removes those it downloaded to keep"
                );
                Vec::new()
            }
            true => match self.platform.runtimes().await {
                Ok(named) => named,
                Err(why) => {
                    return tracing::warn!(why = %why, "the platform did not say which runtimes to keep: the node keeps what it has")
                }
            },
        };
        *self.undecided.lock().unwrap() = named.iter().map(|(_, image)| image.clone()).collect();
        let mut kept = self.records.kept();
        let before = kept.clone();
        for gone in before.iter().filter(|k| !named.iter().any(|(_, image)| image == *k)) {
            if self.pulled.lock().await.values().any(|i| i == gone) {
                kept.retain(|k| k != gone);
                continue;
            }
            let image = ImageRef(gone.clone());
            match tokio::time::timeout(self.tuning.call_bound, self.runtime.remove_image(&image)).await {
                Ok(Ok(())) => {
                    tracing::info!(image = %gone, "a runtime the node no longer keeps is removed");
                    kept.retain(|k| k != gone);
                }
                failed => {
                    let held = tokio::time::timeout(self.tuning.call_bound, self.runtime.holds(&image)).await;
                    if matches!(held, Ok(Ok(false))) {
                        kept.retain(|k| k != gone);
                        continue;
                    }
                    let why = match failed {
                        Ok(Err(e)) => e.to_string(),
                        _ => format!(
                            "the engine did not answer within {} s",
                            self.tuning.call_bound.as_secs()
                        ),
                    };
                    tracing::warn!(image = %gone, why = %why, "a runtime the node no longer keeps could not be removed: it is tried again at the next start");
                }
            }
        }
        if kept != before {
            if let Err(e) = self.records.keep(&kept) {
                tracing::warn!(error = %e, "the runtimes the node keeps could not be recorded in WINDLET_NODE_MEMBER_DATA");
            }
        }
        for (name, image) in named {
            self.keep_runtime(&name, &image, &mut kept).await;
            self.undecided.lock().unwrap().remove(&image);
        }
    }

    async fn keep_runtime(&self, name: &str, image: &str, kept: &mut Vec<String>) {
        if !image.contains("@sha256:") {
            tracing::warn!(runtime = %name, image = %image, "the platform names a runtime by no digest: it is not kept");
            return;
        }
        if crate::image::admitted(image, self.settings.registries.as_deref()).is_err()
            || !self.resolves_public(image).await
        {
            tracing::warn!(runtime = %name, image = %image, "the platform names a runtime whose registry is not one WINDLET_NODE_MEMBER_REGISTRIES allows, not a public address, or could not be resolved: it is not pulled");
            return;
        }
        let reference = ImageRef(image.to_string());
        let (held, ours) = {
            let pulled = self.pulled.lock().await;
            let held = tokio::time::timeout(self.tuning.call_bound, self.runtime.holds(&reference)).await;
            let ours =
                pulled.values().any(|i| i == image) || self.left.lock().unwrap().iter().any(|i| i.image == image);
            (held, ours)
        };
        match held {
            Ok(Ok(true)) => {
                if !kept.iter().any(|k| k == image) && ours {
                    kept.push(image.to_string());
                    if let Err(e) = self.records.keep(kept) {
                        tracing::warn!(error = %e, "the runtimes the node keeps could not be recorded in WINDLET_NODE_MEMBER_DATA");
                    }
                }
                tracing::info!(runtime = %name, image = %image, "the runtime is on the engine already");
                return;
            }
            Ok(Ok(false)) => {}
            _ => {
                tracing::warn!(runtime = %name, "the engine did not say whether it holds the runtime: it is not pulled");
                return;
            }
        }
        let credential = match self.platform.runtime_credential(name).await {
            Ok(credential) => credential,
            Err(why) => {
                tracing::warn!(runtime = %name, why = %why, "the platform gave no pull of the runtime: it is not pulled");
                return;
            }
        };
        if !kept.iter().any(|k| k == image) {
            kept.push(image.to_string());
            if let Err(e) = self.records.keep(kept) {
                tracing::warn!(runtime = %name, error = %e, "the runtime could not be recorded in WINDLET_NODE_MEMBER_DATA before its pull, so it is not pulled");
                kept.retain(|k| k != image);
                return;
            }
        }
        tracing::info!(runtime = %name, image = %image, "pulling a runtime to keep: images built on it download only their own layers");
        match self.pull_kept(&reference, &credential).await {
            Ok(()) => tracing::info!(runtime = %name, image = %image, "the runtime is pulled and kept"),
            Err(why) => {
                tracing::warn!(runtime = %name, why = %why, "the runtime was not pulled: it is tried again at the next start")
            }
        }
    }

    async fn resolves_public(&self, image: &str) -> bool {
        let name = crate::image::lookup_name(&crate::image::registry(image));
        match tokio::time::timeout(self.tuning.call_bound, self.tuning.resolve.lookup(&name)).await {
            Ok(Ok(addresses)) => !addresses.is_empty() && addresses.into_iter().all(crate::image::public),
            _ => false,
        }
    }

    async fn pull_kept(&self, image: &ImageRef, credential: &RegistryToken) -> Result<(), String> {
        let moved = Arc::new(std::sync::Mutex::new(tokio::time::Instant::now()));
        let running: Progress = {
            let moved = moved.clone();
            Arc::new(move |_| *moved.lock().unwrap() = tokio::time::Instant::now())
        };
        let limits = PullLimits {
            most_bytes: Some(self.settings.image_bound_bytes).filter(|b| *b > 0),
            floor_bytes: Some(self.settings.disk_floor_bytes).filter(|f| *f > 0),
        };
        let _under_way = PullUnderWay::begin(&self.pulls_at_once);
        let pulled = self.runtime.pull_bounded_with(image, running, limits, Some(credential));
        tokio::pin!(pulled);
        let longest = tokio::time::sleep(self.settings.pull_longest);
        tokio::pin!(longest);
        loop {
            let quiet_until = *moved.lock().unwrap() + self.settings.pull_bound;
            tokio::select! {
                done = &mut pulled => return done.map_err(|e| e.to_string()),
                _ = &mut longest => return Err("it was not pulled within WINDLET_NODE_MEMBER_PULL_LONGEST".into()),
                _ = tokio::time::sleep_until(quiet_until) => {
                    if moved.lock().unwrap().elapsed() >= self.settings.pull_bound {
                        return Err("its pull made no progress within WINDLET_NODE_MEMBER_PULL_BOUND".into());
                    }
                }
            }
        }
    }

    pub async fn run(self: Arc<Self>, shutdown: impl Future<Output = ()>) -> Ended {
        let readings = tokio::spawn(self.clone().report_readings_forever());
        let waited = tokio::spawn(self.clone().let_go_of_what_waited_forever());
        let releases = {
            let node = self.clone();
            tokio::spawn(async move { node.watch_releases().await })
        };
        let runtimes = {
            let node = self.clone();
            tokio::spawn(async move {
                node.keep_runtimes().await;
            })
        };
        let platform = self.platform.clone();
        let node = self.clone();
        let stopped = async move {
            tokio::select! {
                _ = shutdown => Ended::Asked,
                _ = platform.until_key_refused() => Ended::KeyRefused,
                _ = node.settings_changed.notified() => Ended::SettingsChanged,
            }
        };
        tokio::pin!(stopped);
        let found = tokio::select! {
            found = self.find_records() => found,
            ended = &mut stopped => {
                readings.abort();
                waited.abort();
                releases.abort();
                runtimes.abort();
                self.finish().await;
                return ended;
            }
        };
        let (orphans, uploads) = match found {
            Some(found) => {
                self.clear_disks(&found).await;
                self.finish_removals(&found).await;
                self.take_up_records(found).await
            }
            None => (Vec::new(), Vec::new()),
        };
        self.resume_uploads(uploads).await;
        let recorded = tokio::spawn(self.clone().end_orphans(orphans));
        let stream = tokio::spawn(self.clone().follow_forever());
        let ended = stopped.await;
        recorded.abort();
        readings.abort();
        waited.abort();
        releases.abort();
        runtimes.abort();
        stream.abort();
        self.finish().await;
        ended
    }

    async fn take_up_records(&self, found: Found) -> (Vec<Record>, Vec<Record>) {
        if found.others > 0 {
            tracing::warn!(
                records = found.others,
                "records of another node or another account in WINDLET_NODE_MEMBER_DATA are left alone"
            );
        }
        let (uploads, mine): (Vec<Record>, Vec<Record>) = found
            .mine
            .into_iter()
            .filter(|r| !r.removing)
            .partition(|r| r.uploading_since.is_some());
        let found = Found { mine, ..found };
        if found.mine.is_empty() {
            return (Vec::new(), uploads);
        }
        tracing::warn!(
            runs = found.mine.len(),
            "ending the runs an earlier run of the node left: their containers are stopped and their orders told JobFailed"
        );
        {
            let mut live = self.live.lock().unwrap();
            for record in &found.mine {
                live.insert(
                    record.order.clone(),
                    Live {
                        device: record.device.clone(),
                        host_memory: record.host_memory_bytes.unwrap_or(self.settings.job_memory_bytes),
                        unstopped: true,
                        stop: None,
                    },
                );
            }
        }
        let mut pulled = self.pulled.lock().await;
        for record in found.mine.iter().filter(|r| r.pulled) {
            match &record.pinned {
                Some(pinned) => {
                    pulled.insert(record.order.clone(), pinned.clone());
                }
                None => tracing::warn!(
                    order = %record.order,
                    "an earlier run recorded its order's image by tag alone: it is left on the engine, since removing a tag could take one its owner holds"
                ),
            }
        }
        (found.mine, uploads)
    }

    async fn finish_removals(&self, found: &Found) {
        for record in found.mine.iter().filter(|r| r.removing) {
            self.forget(&record.order).await;
        }
    }

    async fn clear_disks(self: &Arc<Self>, found: &Found) {
        let known: HashSet<&str> = found
            .mine
            .iter()
            .filter(|r| !r.removing)
            .map(|r| r.order.as_str())
            .collect();
        let runtime = self.runtime.clone();
        let on_disk = tokio::time::timeout(
            self.tuning.call_bound,
            tokio::task::spawn_blocking(move || runtime.disks()),
        )
        .await;
        let Ok(Ok(on_disk)) = on_disk else {
            return tracing::warn!(
                "the disks of earlier runs could not be listed in time: they are not cleared at this start"
            );
        };
        for order in on_disk.iter().filter(|o| !known.contains(o.as_str())) {
            tracing::info!(%order, "the disk of an order this node no longer runs is removed");
            if !self.try_drop(order).await {
                let (me, order) = (self.clone(), order.clone());
                self.runs
                    .lock()
                    .unwrap()
                    .spawn(async move { me.drop_disk(&order).await });
            }
        }
    }

    fn disk_lock(&self, order: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.disk_locks
            .lock()
            .unwrap()
            .entry(order.to_string())
            .or_default()
            .clone()
    }

    async fn try_drop(&self, order: &str) -> bool {
        let lock = self.disk_lock(order);
        let _held = lock.lock().await;
        match tokio::time::timeout(self.tuning.stop_bound, self.runtime.remove_disk(order)).await {
            Ok(Ok(())) => true,
            Ok(Err(e)) => {
                tracing::warn!(%order, error = %e, "the order's disk could not be removed: it is tried again after a wait");
                false
            }
            Err(_) => {
                tracing::warn!(%order, "the order's disk was not removed in time: it is tried again after a wait");
                false
            }
        }
    }

    async fn drop_disk(&self, order: &str) {
        let mut closing = self.closing.subscribe();
        let mut wait = self.tuning.retry_after;
        loop {
            if self.try_drop(order).await {
                self.disk_locks.lock().unwrap().remove(order);
                self.held_disks.lock().unwrap().remove(order);
                return;
            }
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = closing.wait_for(|closing| *closing) => return,
            }
            wait = (wait * 2).min(LONGEST_STOP_WAIT);
        }
    }

    fn tell_restarted(&self, record: &Record) {
        self.tell(
            "JobFailed",
            &record.order,
            json!({ "image": record.image, "reason": NODE_RESTARTED }),
        );
    }

    async fn finish(&self) {
        self.stop_every_run().await;
        if !self.outbox.flush(FLUSH_ALLOWANCE).await {
            tracing::warn!(
                facts = self.outbox.pending(),
                "the platform did not take the last facts before the node stopped"
            );
        }
        if !self.logs.flush(FLUSH_ALLOWANCE).await {
            tracing::warn!(
                pieces = self.logs.pending(),
                "the jobs' last output was not all read and sent before the node stopped"
            );
        }
        tracing::info!("windlet-node-member stopped");
        self.node_logs.flush(OWN_LINES_ALLOWANCE).await;
    }

    async fn find_records(&self) -> Option<Found> {
        let records = self.records.clone();
        let read = tokio::time::timeout(
            self.tuning.call_bound,
            tokio::task::spawn_blocking(move || records.find()),
        );
        let Ok(read) = read.await else {
            tracing::warn!(
                bound_s = self.tuning.call_bound.as_secs(),
                "the records of earlier runs were not read in time: they are not handled at this start, and the start goes on"
            );
            return None;
        };
        let found = match read {
            Ok(Ok(found)) => found,
            Ok(Err(why)) => {
                tracing::warn!(error = %why, "the records of earlier runs cannot be read: they are not handled at this start");
                return None;
            }
            Err(e) => {
                tracing::warn!(error = %e, "the records of earlier runs cannot be read: they are not handled at this start");
                return None;
            }
        };
        if !found.partial.is_empty() || !found.broken.is_empty() {
            let (records, given) = (self.records.clone(), (found.partial.clone(), found.broken.clone()));
            let tidy = tokio::task::spawn_blocking(move || {
                records.tidy(&Found {
                    partial: given.0,
                    broken: given.1,
                    ..Found::default()
                })
            });
            match tokio::time::timeout(self.tuning.call_bound, tidy).await {
                Ok(Ok(tidied)) => {
                    if tidied.removed > 0 {
                        tracing::warn!(
                            records = tidied.removed,
                            "records an earlier run was writing when it stopped were removed"
                        );
                    }
                    if tidied.moved > 0 {
                        tracing::warn!(
                            records = tidied.moved,
                            "records of earlier runs that do not read were moved to runs/broken in WINDLET_NODE_MEMBER_DATA and are not handled"
                        );
                    }
                }
                _ => tracing::warn!(
                    "the records of earlier runs that do not read or were left half-written were not set aside in time"
                ),
            }
        }
        Some(found)
    }

    async fn end_orphans(self: Arc<Self>, orphans: Vec<Record>) {
        let mut ending = JoinSet::new();
        for record in orphans {
            let me = self.clone();
            ending.spawn(async move { me.end_orphan(record).await });
        }
        while ending.join_next().await.is_some() {}
    }

    async fn end_orphan(&self, record: Record) {
        let container = match &record.container {
            Some(container) => Some(ContainerId(container.clone())),
            None => self.find_named(&record).await,
        };
        if let Some(container) = container {
            self.halt_for_good(&record.order, &record.device, &container).await;
            tracing::info!(order = %record.order, "the container an earlier run left is stopped");
        }
        self.live.lock().unwrap().remove(&record.order);
        self.release(&record.order).await;
        if record.network {
            self.close_door(&record.order).await;
        }
        self.tell_restarted(&record);
        if record.disk_bytes.is_some() {
            self.drop_disk(&record.order).await;
        }
    }

    async fn find_named(&self, record: &Record) -> Option<ContainerId> {
        let order = &record.order;
        let mut wait = self.tuning.stop_retry_after;
        let mut told = false;
        let found = loop {
            let why = match tokio::time::timeout(self.tuning.call_bound, self.runtime.named(order)).await {
                Ok(Ok(found)) => break found,
                Ok(Err(e @ RuntimeError::NoName(_))) => {
                    let why = without_device(&e.to_string(), &record.device);
                    tracing::warn!(
                        %order,
                        error = %why,
                        "the runtime finds no container by name, so the run this record names cannot be found: the order is told ended at once"
                    );
                    return None;
                }
                Ok(Err(e)) => without_device(&e.to_string(), &record.device),
                Err(_) => format!("no answer within {} s", self.tuning.call_bound.as_secs_f32()),
            };
            if !told {
                tracing::warn!(
                    %order,
                    error = %why,
                    "the engine could not say whether a container carries the order's name: the order keeps its device and nothing is told until it does; it is asked again after a wait"
                );
                told = true;
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(LONGEST_STOP_WAIT);
        };
        let container = found?;
        tracing::warn!(
            %order,
            "an earlier run started this order's container but did not record it: found by the order's name, it is stopped"
        );
        self.keep(
            Record {
                container: Some(container.0.clone()),
                ..record.clone()
            },
            "it is stopped all the same",
        )
        .await;
        Some(container)
    }

    async fn halt(&self, order: &str, device: &str, container: &ContainerId, then: &str) -> bool {
        match tokio::time::timeout(self.tuning.stop_bound, self.runtime.stop(container)).await {
            Ok(Ok(())) | Ok(Err(RuntimeError::NoSuchContainer(_))) => true,
            Ok(Err(e)) => {
                let why = without_device(&e.to_string(), device);
                tracing::warn!(%order, error = %why, then, "the order's container could not be stopped");
                false
            }
            Err(_) => {
                tracing::warn!(
                    %order,
                    bound_s = self.tuning.stop_bound.as_secs(),
                    then,
                    "the order's container did not stop in time"
                );
                false
            }
        }
    }

    async fn halt_for_good(&self, order: &str, device: &str, container: &ContainerId) {
        let mut wait = self.tuning.stop_retry_after;
        while !self
            .halt(
                order,
                device,
                container,
                "the order keeps its device and nothing is told until a stop works; it is tried again after a wait",
            )
            .await
        {
            if let Some(live) = self.live.lock().unwrap().get_mut(order) {
                live.unstopped = true;
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(LONGEST_STOP_WAIT);
        }
    }

    async fn keep(&self, record: Record, then: &str) -> bool {
        let records = self.records.clone();
        let order = record.order.clone();
        let why = match tokio::task::spawn_blocking(move || records.write(&record)).await {
            Ok(Ok(())) => return true,
            Ok(Err(e)) => e.to_string(),
            Err(e) => e.to_string(),
        };
        tracing::warn!(%order, error = %why, then, "the run could not be recorded in WINDLET_NODE_MEMBER_DATA");
        false
    }

    async fn forget(&self, order: &str) {
        let records = self.records.clone();
        let id = order.to_string();
        if let Ok(Err(e)) = tokio::task::spawn_blocking(move || records.remove(&id)).await {
            tracing::warn!(%order, error = %e, "the record of an ended run could not be removed");
        }
    }

    async fn stop_every_run(&self) {
        self.closing.send_replace(true);
        let asked: Vec<oneshot::Sender<Stop>> = self
            .live
            .lock()
            .unwrap()
            .values_mut()
            .filter_map(|l| l.stop.take())
            .collect();
        if !asked.is_empty() {
            tracing::info!(orders = asked.len(), "stopping the orders this node runs");
        }
        for stop in asked {
            let _ = stop.send(Stop::NodeStopping);
        }
        let mut runs = std::mem::take(&mut *self.runs.lock().unwrap());
        let allowance = self.tuning.stop_bound + STOPPING_GRACE;
        let ended = tokio::time::timeout(allowance, async { while runs.join_next().await.is_some() {} }).await;
        if ended.is_err() {
            tracing::warn!("an order's container did not stop in time; it is left to the container engine");
        }
    }

    async fn engine_room(&self) -> Option<u64> {
        tokio::time::timeout(self.tuning.call_bound, self.runtime.image_room())
            .await
            .ok()
            .flatten()
    }

    async fn engine_room_for_readings(&self) -> Option<u64> {
        let (misses, last) = *self.room_misses.lock().unwrap();
        if misses >= ROOM_MISSES && last.elapsed() < self.tuning.room_unknown_again {
            return None;
        }
        let room = self.engine_room().await;
        let misses = if room.is_some() { 0 } else { misses.saturating_add(1) };
        *self.room_misses.lock().unwrap() = (misses, std::time::Instant::now());
        room
    }

    async fn say_what_a_pull_left(&self, order: &Order, before: Option<u64>) {
        let after = self.engine_room().await;
        if let (Some(before), Some(after)) = (before, after) {
            if before > after {
                tracing::warn!(
                    order = %order.id,
                    less_free_bytes = before - after,
                    free_bytes = after,
                    "the engine's disk has this much less free than before the pull given up, which other pulls and jobs may share: it counts against WINDLET_NODE_MEMBER_DISK_FLOOR until the engine lets it go"
                );
            }
        }
    }

    fn left_room(&self, of: impl Fn(&LeftImage) -> u64) -> u64 {
        if !self.live.lock().unwrap().is_empty() {
            return 0;
        }
        let kept = self.records.kept();
        let stuck = self.left_stuck.lock().unwrap();
        let undecided = self.undecided.lock().unwrap();
        self.left
            .lock()
            .unwrap()
            .iter()
            .filter(|i| !stuck.contains(&i.image) && !undecided.contains(&i.image) && !kept.contains(&i.image))
            .map(of)
            .sum()
    }

    fn makes_disks(&self) -> bool {
        self.disks.load(Ordering::Relaxed)
    }

    async fn free_disk(&self) -> Option<u64> {
        if !self.makes_disks() {
            return Some(0);
        }
        let (runtime, data) = (self.runtime.clone(), self.settings.data.clone());
        let beside = tokio::time::timeout(self.tuning.call_bound, self.runtime.disks_beside_images())
            .await
            .unwrap_or(true);
        let left = if beside { 0 } else { self.left_room(|i| i.disk_bytes) };
        let held: u64 = self.held_disks.lock().unwrap().values().sum::<u64>() + left;
        let slack = self.tuning.disk_slack;
        let read = tokio::time::timeout(
            self.tuning.call_bound,
            tokio::task::spawn_blocking(move || match runtime.disk_room() {
                Some((room, _)) => Some(room.saturating_sub(slack).saturating_add(held)),
                None => crate::disk::free_under(&data).map(|free| free.saturating_sub(slack)),
            }),
        )
        .await;
        match read {
            Ok(Ok(free)) => free,
            _ => {
                tracing::warn!(
                    bound_s = self.tuning.call_bound.as_secs(),
                    "the free disk was not read in time: this reading goes without it"
                );
                None
            }
        }
    }

    async fn report_readings_forever(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.settings.readings_every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let at = tick.tick().await.into_std();
            self.report_readings_at(at).await;
        }
    }

    pub async fn report_readings(&self) {
        self.report_readings_at(std::time::Instant::now()).await;
    }

    async fn report_readings_at(&self, tick: std::time::Instant) {
        if self.platform.key_refused() {
            return;
        }
        if let (Some(until), _) = *self.throttled.lock().unwrap() {
            if tick < until {
                return;
            }
        }
        let gpu = self.gpu.clone();
        let watching = self.watch.is_some();
        let read = tokio::time::timeout(
            self.tuning.call_bound,
            tokio::task::spawn_blocking(move || {
                let host = gpu.snapshot()?;
                let usage = match watching {
                    true => gpu.usage().map_err(|e| e.to_string()),
                    false => Ok(Vec::new()),
                };
                Ok::<(Host, Result<Vec<Usage>, String>), windlet_node_gpu::GpuError>((host, usage))
            }),
        );
        let (mut host, usage) = match read.await {
            Ok(Ok(Ok(read))) => read,
            Ok(Ok(Err(e))) => {
                let e = crate::cards::unread(&e);
                tracing::warn!(error = %e, "the card could not be read: no readings this time");
                return;
            }
            Ok(Err(e)) => {
                let e = crate::cards::unread(&e);
                tracing::warn!(error = %e, "the card could not be read: no readings this time");
                return;
            }
            Err(_) => {
                tracing::warn!(
                    bound_s = self.tuning.call_bound.as_secs(),
                    "the driver did not answer in time: no readings this time"
                );
                return;
            }
        };
        let free_disk = self.free_disk().await;
        let left_room = self.left_room(|i| i.engine_bytes);
        let engine_free = self
            .engine_room_for_readings()
            .await
            .map(|free| free.saturating_add(left_room));
        let image_room = engine_free.map(|free| free.saturating_sub(self.settings.disk_floor_bytes));
        if let Some(watch) = &self.watch {
            let usage = usage.unwrap_or_else(|e| {
                tracing::warn!(error = %crate::cards::unread(&e), "the driver did not say who uses the card: read as unused this time");
                Vec::new()
            });
            let mine = tokio::time::timeout(self.tuning.call_bound, self.runtime.processes())
                .await
                .unwrap_or(None);
            let running: HashSet<DeviceId> = self
                .live
                .lock()
                .unwrap()
                .values()
                .map(|l| DeviceId(l.device.clone()))
                .collect();
            watch.observe(
                std::time::Instant::now(),
                &busy::readings(&usage, mine.as_deref(), &running),
            );
            watch.annotate(&mut host);
        }
        let devices = readings::devices(&host, self.isolation);
        let (draining, failed_build) = {
            let upgrading = self.upgrading.lock().unwrap();
            (upgrading.target.is_some(), upgrading.failed_build.clone())
        };
        let job_port = self.tunnel.lock().unwrap().as_ref().is_some_and(Holding::is_up);
        let fetching = self.inputs_being_fetched();
        let pulling = self.images_being_pulled();
        let starting = self.orders_being_set_up();
        let settings_told = {
            let following = self.following.lock().unwrap();
            settable::report(&self.settings, &following.refused, following.accepted.is_some())
        };
        let (sent, answer) = self
            .platform
            .report_readings(
                host.driver.clone(),
                devices,
                Room {
                    host_memory_bytes: self.confinement.memory_bytes,
                    free_disk_bytes: free_disk,
                    image_room_bytes: image_room,
                    image_bound_bytes: Some(self.settings.image_bound_bytes)
                        .filter(|b| *b > 0 && *b <= MOST_IMAGE_BOUND_TOLD),
                    job_network: self.job_network,
                    job_port,
                    job_land: self.makes_disks(),
                },
                Running {
                    build: self.settings.build.as_deref(),
                    draining,
                    failed_build: failed_build.as_deref(),
                    fetching: &fetching,
                    pulling: &pulling,
                    starting: &starting,
                    settings: Some(&settings_told),
                },
                &self.link(),
            )
            .await;
        let ok = sent == Sent::Accepted;
        let before = self.reporting.lock().unwrap().replace(ok);
        {
            let mut throttled = self.throttled.lock().unwrap();
            *throttled = match &sent {
                Sent::Throttled(after) => {
                    let least = self.settings.readings_every * 2;
                    let wait = after.map_or_else(|| (throttled.1 * 2).max(least), |a| a.max(least));
                    let wait = wait.min(LONGEST_THROTTLE);
                    (Some(tick + wait), wait)
                }
                _ => (None, Duration::ZERO),
            };
        }
        match sent {
            Sent::Accepted => {
                if before != Some(true) {
                    tracing::info!("readings accepted: the platform counts the node up")
                }
                self.follow_tunnel(answer.as_ref());
                self.follow_settings(answer.as_ref(), engine_free).await;
                self.follow_upgrades(answer).await;
            }
            Sent::Refused { .. } if self.platform.key_refused() => {}
            Sent::Refused { status, body } => {
                tracing::warn!(status, %body, "the platform refused the readings; the next go in a moment")
            }
            Sent::Throttled(_) => {
                let wait_ms = self.throttled.lock().unwrap().1.as_millis() as u64;
                tracing::warn!(
                    wait_ms,
                    "the platform asks the node to slow down: no readings until the wait is over"
                )
            }
            Sent::Unanswered(why) => {
                tracing::warn!(error = %why, "the platform did not answer the readings; the next go in a moment")
            }
        }
    }

    fn follow_hold(&self, held: Option<&str>) {
        let held: Option<String> =
            held.map(|why| why.chars().filter(|c| !c.is_control()).take(MOST_HELD_CHARS).collect());
        let mut upgrading = self.upgrading.lock().unwrap();
        if upgrading.held == held {
            return;
        }
        match &held {
            Some(why) => tracing::warn!(
                why = %why,
                "the platform holds the node: it is counted up and no order is placed on it"
            ),
            None => tracing::info!("the platform serves the node again: orders are placed on it"),
        }
        upgrading.held = held;
    }

    fn follow_tunnel(&self, answer: Option<&Value>) {
        let (true, Some(answer)) = (self.job_network, answer) else {
            return;
        };
        let wanted = answer["answer"]["tunnel"].as_str();
        {
            let mut refused = self.tunnel_refused.lock().unwrap();
            if refused.as_deref() != wanted {
                *refused = None;
            }
        }
        let mut tunnel = self.tunnel.lock().unwrap();
        if tunnel.as_ref().map(Holding::url) == wanted {
            return;
        }
        *tunnel = wanted.and_then(|url| self.open_tunnel(url));
    }

    fn open_tunnel(&self, url: &str) -> Option<Holding> {
        if !self.settings.cleartext.allows(url) {
            let mut refused = self.tunnel_refused.lock().unwrap();
            if refused.as_deref() != Some(url) {
                tracing::warn!("the platform named a gateway that is not https, and WINDLET_NODE_MEMBER_CLEARTEXT does not allow http to its host: the node's key does not go there, and orders get no port");
                *refused = Some(url.to_string());
            }
            return None;
        }
        if !self.storage.private() && !crate::storage::literal_public(url) {
            let mut refused = self.tunnel_refused.lock().unwrap();
            if refused.as_deref() != Some(url) {
                tracing::warn!("the platform named a gateway at an address that is not public, and its own is: the node's key does not go there, and orders get no port");
                *refused = Some(url.to_string());
            }
            return None;
        }
        Holding::start(
            url,
            self.settings.key.clone(),
            self.doors.clone(),
            !self.storage.private(),
        )
        .inspect_err(|why| tracing::warn!(%why, "the tunnel to the gateway cannot be opened"))
        .ok()
    }

    async fn follow_settings(&self, answer: Option<&Value>, engine_free: Option<u64>) {
        let Some(wanted) = answer.and_then(|a| a["answer"]["settings"].as_object()) else {
            return;
        };
        let judged = settable::judge(&self.settings, wanted, engine_free);
        let accepted = {
            let mut following = self.following.lock().unwrap();
            if following.applying {
                return;
            }
            for refusal in judged
                .refused
                .iter()
                .filter(|r| following.told.get(&r.name) != Some(&r.value))
            {
                tracing::warn!(
                    setting = %refusal.name,
                    why = %refusal.why,
                    "the platform set a value this node refuses: it keeps running on the one it has"
                );
            }
            following.told = judged
                .refused
                .iter()
                .map(|r| (r.name.clone(), r.value.clone()))
                .collect();
            following.refused = judged.refused;
            if judged.accepted == self.settings.applied {
                following.accepted = None;
                following.held = 0;
                return;
            }
            if following.accepted.as_ref() == Some(&judged.accepted) {
                following.held = following.held.saturating_add(1);
            } else {
                following.accepted = Some(judged.accepted.clone());
                following.held = 1;
                following.unwritten_told = false;
            }
            if following.held < self.tuning.settings_held {
                return;
            }
            judged.accepted
        };
        if !self.idle().await || !self.close_for_restart() {
            return;
        }
        let (data, values) = (self.settings.data.clone(), accepted.clone());
        match tokio::task::spawn_blocking(move || settable::save(&data, &values)).await {
            Ok(Ok(())) => {
                self.following.lock().unwrap().applying = true;
                tracing::info!(
                    settings = %settable::listed(&self.settings.applied, &accepted),
                    "the platform changed this node's settings and the node runs no order: it restarts to run on them"
                );
                tokio::time::sleep(self.tuning.settings_restart_after).await;
                self.settings_changed.notify_one();
            }
            written => {
                self.restarting.store(false, Ordering::SeqCst);
                let mut following = self.following.lock().unwrap();
                if !std::mem::replace(&mut following.unwritten_told, true) {
                    let why = match written {
                        Ok(refused) => refused.err().map(|e| e.to_string()).unwrap_or_default(),
                        Err(e) => e.to_string(),
                    };
                    tracing::warn!(why = %why, "the settings the platform set could not be written to WINDLET_NODE_MEMBER_DATA: the node keeps running as it was and tries again at its next readings");
                }
            }
        }
    }

    async fn follow_upgrades(&self, answer: Option<Value>) {
        let answer = answer.as_ref().map(|a| &a["answer"]);
        if let Some(answer) = answer.filter(|a| a.is_object()) {
            self.follow_hold(answer["held"].as_str());
        }
        let Some(build) = self.settings.build.clone() else {
            return;
        };
        let door_automatic = answer.is_some_and(|a| a["upgrades"] == "automatic");
        let automatic = door_automatic && !self.settings.upgrades_manual;
        if door_automatic && self.settings.upgrades_manual {
            if let Some(wanted) = answer
                .and_then(|a| a["wanted_build"].as_str())
                .filter(|w| *w != build && crate::upgrade::is_build(w))
            {
                let mut upgrading = self.upgrading.lock().unwrap();
                if upgrading.told.as_deref() != Some(wanted) {
                    tracing::warn!(
                        wanted = %wanted,
                        build = %build,
                        "the node's account upgrades its nodes automatically, and this machine's WINDLET_NODE_MEMBER_UPGRADES=manual keeps it on its build: upgrade it by hand, when the node is not rented"
                    );
                    upgrading.told = Some(wanted.to_string());
                }
            }
        }
        let other = answer
            .and_then(|a| a["wanted_build"].as_str())
            .filter(|w| automatic && *w != build && crate::upgrade::is_build(w))
            .map(str::to_string);
        let Some(upgrades) = self.upgrades.clone() else {
            let mut upgrading = self.upgrading.lock().unwrap();
            if let Some(wanted) = other.filter(|w| upgrading.told.as_ref() != Some(w)) {
                tracing::warn!(
                    wanted = %wanted,
                    build = %build,
                    upgrade = %crate::releases::UPGRADE,
                    "the node's account upgrades its nodes automatically, and this node's host set up no upgrades in WINDLET_NODE_MEMBER_DATA: upgrade it by hand, when the node is not rented"
                );
                upgrading.told = Some(wanted);
            }
            return;
        };
        let seen = {
            let (upgrades, wanted) = (upgrades.clone(), other.clone());
            tokio::task::spawn_blocking(move || upgrades.look(wanted.as_deref()))
                .await
                .unwrap_or_default()
        };
        let now = std::time::Instant::now();
        let (confirm, step) = {
            let mut upgrading = self.upgrading.lock().unwrap();
            upgrading.automatic = automatic;
            if let Some((refused, why)) = &seen.refused {
                tracing::warn!(
                    wanted = %refused,
                    why = %why,
                    "the host's installer did not upgrade the node: it takes orders again, and asks again later"
                );
                upgrading
                    .resting
                    .insert(refused.clone(), now + self.tuning.upgrade_bound);
                if upgrading.target.as_ref() == Some(refused) {
                    upgrading.target = None;
                    upgrading.asked = None;
                }
            }
            upgrading.failed_build = seen.last_failed.clone();
            if seen.failed {
                if let Some(wanted) = other.as_ref().filter(|w| upgrading.told.as_ref() != Some(*w)) {
                    tracing::warn!(
                        wanted = %wanted,
                        build = %build,
                        "the wanted build did not come up on this host before, so its installer put the node's build back: the node stays on its build"
                    );
                    upgrading.told = Some(wanted.clone());
                }
            }
            let confirm = !std::mem::replace(&mut upgrading.confirmed, true) && seen.pending.as_ref() == Some(&build);
            upgrading.resting.retain(|_, until| *until > now);
            let wanted = other.filter(|w| !seen.failed && !upgrading.resting.contains_key(w));
            let step = match (upgrading.asked, wanted) {
                (Some(at), _) if now.duration_since(at) >= self.tuning.upgrade_bound => {
                    upgrading.asked = None;
                    match upgrading.target.take() {
                        Some(asked) => {
                            upgrading.resting.insert(asked.clone(), now + self.tuning.upgrade_bound);
                            Step::GiveUp(asked)
                        }
                        None => Step::Wait,
                    }
                }
                (Some(_), _) => Step::Wait,
                (None, Some(wanted)) if upgrading.target.as_ref() != Some(&wanted) => {
                    tracing::info!(
                        wanted = %wanted,
                        build = %build,
                        "the platform wants another build on its nodes, and the account upgrades them automatically: the node drains, so no order is placed on it, and upgrades itself once the orders it runs have ended"
                    );
                    upgrading.target = Some(wanted);
                    upgrading.drained = 0;
                    Step::Wait
                }
                (None, Some(wanted)) => {
                    upgrading.drained += 1;
                    match upgrading.drained >= DRAINED_READINGS {
                        true => Step::Ask(wanted),
                        false => Step::Wait,
                    }
                }
                (None, None) if upgrading.target.take().is_some() => Step::Stop,
                (None, None) => Step::Wait,
            };
            (confirm, step)
        };
        if confirm {
            let (upgrades, accepted) = (upgrades.clone(), build.clone());
            match tokio::task::spawn_blocking(move || upgrades.accept(&accepted)).await {
                Ok(Ok(())) => tracing::info!(
                    build = %build,
                    "the node came up on the build it upgraded itself to, and the platform accepts its readings: the upgrade is kept"
                ),
                _ => tracing::warn!(
                    build = %build,
                    "the node came up on the build it upgraded itself to, and could not tell its installer so in WINDLET_NODE_MEMBER_DATA: the installer puts the build it replaced back"
                ),
            }
        }
        match step {
            Step::Wait => {}
            Step::Ask(wanted) => {
                if !self.idle().await {
                    return;
                }
                let (asking, build) = (upgrades.clone(), wanted.clone());
                match tokio::task::spawn_blocking(move || asking.request(&build)).await {
                    Ok(Ok(())) => {
                        self.upgrading.lock().unwrap().asked = Some(std::time::Instant::now());
                        tracing::info!(
                            wanted = %wanted,
                            "the node runs no order and has nothing left to send: it asks its installer to upgrade it, which restarts it on the wanted build"
                        );
                    }
                    _ => tracing::warn!(
                        wanted = %wanted,
                        "the node could not ask its installer for the upgrade in WINDLET_NODE_MEMBER_DATA: it asks again at its next readings"
                    ),
                }
            }
            Step::GiveUp(wanted) => {
                let _ = tokio::task::spawn_blocking(move || upgrades.withdraw()).await;
                tracing::warn!(
                    wanted = %wanted,
                    bound_s = self.tuning.upgrade_bound.as_secs(),
                    "the node asked its installer for the upgrade and was not restarted within the bound: it takes orders again, and asks again later; the installer's own log says why"
                );
            }
            Step::Stop => {
                let _ = tokio::task::spawn_blocking(move || upgrades.withdraw()).await;
                tracing::info!(
                    "the platform no longer wants another build on this node: it stops draining and takes orders again"
                );
            }
        }
    }

    fn close_for_restart(&self) -> bool {
        let live = self.live.lock().unwrap();
        if !live.is_empty() {
            return false;
        }
        self.restarting.store(true, Ordering::SeqCst);
        true
    }

    async fn idle(&self) -> bool {
        if !self.live.lock().unwrap().is_empty() || self.outbox.pending() > 0 || self.logs.pending() > 0 {
            return false;
        }
        let records = self.records.clone();
        matches!(
            tokio::task::spawn_blocking(move || records.find()).await,
            Ok(Ok(found)) if found.mine.is_empty()
        )
    }

    async fn follow_forever(self: Arc<Self>) {
        let mut last: Option<String> = None;
        let mut trouble: Option<String> = None;
        let mut throttled = self.tuning.reconnect_after;
        loop {
            let (why, wait) = match self.platform.open_stream(last.as_deref()).await {
                Ok(response) => {
                    tracing::info!(resumed = last.is_some(), "the platform's stream is open");
                    trouble = None;
                    throttled = self.tuning.reconnect_after;
                    (self.read_stream(response, &mut last).await, self.tuning.reconnect_after)
                }
                Err(Sent::Throttled(after)) => {
                    let wait = after
                        .map_or(throttled, |a| a.max(self.tuning.reconnect_after))
                        .min(LONGEST_THROTTLE);
                    throttled = (throttled * 2).min(LONGEST_THROTTLE);
                    ("the platform asks the node to slow down (429)".to_string(), wait)
                }
                Err(refused) => (refused.to_string(), self.tuning.reconnect_after),
            };
            if self.platform.key_refused() {
                return;
            }
            if trouble.as_deref() != Some(why.as_str()) {
                tracing::warn!(error = %why, wait_ms = wait.as_millis() as u64, "lost the platform's stream; opening it again after a wait");
                trouble = Some(why);
            }
            tokio::time::sleep(wait).await;
        }
    }

    async fn read_stream(self: &Arc<Self>, response: reqwest::Response, last: &mut Option<String>) -> String {
        let mut body = response.bytes_stream();
        let mut sse = Sse::default();
        loop {
            let chunk = match tokio::time::timeout(self.tuning.stream_idle, body.next()).await {
                Err(_) => {
                    return format!(
                        "the stream was silent for {} s, keepalives included",
                        self.tuning.stream_idle.as_secs()
                    )
                }
                Ok(None) => return "the platform closed the stream".into(),
                Ok(Some(Err(e))) => return e.without_url().to_string(),
                Ok(Some(Ok(chunk))) => chunk,
            };
            let messages = match sse.feed(&chunk) {
                Ok(messages) => messages,
                Err(overflow) => return overflow.to_string(),
            };
            for message in messages {
                if let Some(id) = message.id {
                    *last = Some(id);
                }
                if let Ok(envelope) = serde_json::from_str::<Value>(&message.data) {
                    self.hear(&envelope);
                }
            }
        }
    }

    fn hear(self: &Arc<Self>, envelope: &Value) {
        if envelope["source"].as_str() == Some(self.settings.source().as_str()) {
            return;
        }
        let data = &envelope["data"];
        let Some(order) = envelope["correlationid"]
            .as_str()
            .or_else(|| data["order"].as_str())
            .or_else(|| data["job"].as_str())
        else {
            return;
        };
        match envelope["type"].as_str().unwrap_or_default() {
            "JobPlaced" if data["peer"].as_str() == Some(self.settings.node.as_str()) => self.place(order, data),
            "JobStopping" => {
                let reason = data["reason"].as_str().unwrap_or("stopped by its client").to_string();
                self.signal(order, Stop::Asked(reason));
            }
            "OutputsStored" | "OutputFailed" => {
                self.held_disks.lock().unwrap().remove(order);
            }
            end @ ("JobFinished" | "JobFailed" | "JobStopped") => {
                self.signal(order, Stop::Ended(end.to_string()));
            }
            _ => {}
        }
    }

    fn signal(&self, order: &str, stop: Stop) {
        let sender = self.live.lock().unwrap().get_mut(order).and_then(|l| l.stop.take());
        let Some(sender) = sender else {
            return;
        };
        match &stop {
            Stop::Asked(reason) => tracing::info!(%order, ?reason, "the platform asks this node to stop an order"),
            Stop::Ended(by) => tracing::info!(
                %order,
                ended_by = %by,
                "the platform ended an order this node still runs: its container is stopped"
            ),
            Stop::NodeStopping => {}
        }
        let _ = sender.send(stop);
    }

    fn place(self: &Arc<Self>, order: &str, data: &Value) {
        if self.live.lock().unwrap().contains_key(order) {
            return;
        }
        if !self.heard.lock().unwrap().insert(order) {
            return;
        }
        let image = data["image"].as_str().unwrap_or_default().to_string();
        let device = data["device"].as_str().unwrap_or_default().to_string();
        let args: Vec<String> = data["args"]
            .as_array()
            .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        tracing::info!(%order, ?image, "an order was placed on this node");
        if image.is_empty() {
            return self.fail_unstarted(order, &image, "its placement named no image");
        }
        if !crate::image::readable(&image) {
            return self.fail_unstarted(order, &image, IMAGE_UNREADABLE);
        }
        match crate::image::admitted(&image, self.settings.registries.as_deref()) {
            Ok(()) => {}
            Err(crate::image::Refused::Local) => return self.fail_unstarted(order, &image, REGISTRY_LOCAL),
            Err(crate::image::Refused::Unlisted) => return self.fail_unstarted(order, &image, REGISTRY_UNLISTED),
        }
        if device.is_empty() {
            return self.fail_unstarted(order, &image, "its placement named no device");
        }
        let pool = self.settings.job_memory_bytes;
        let host_memory = data["host_memory_bytes"]
            .as_u64()
            .filter(|b| *b > 0)
            .unwrap_or(DEFAULT_JOB_MEMORY.min(pool));
        let disk_bytes = data["disk_bytes"].as_u64().filter(|b| *b > 0);
        let sites = match data["network"].as_str() {
            None | Some("none") => None,
            Some("sites") if self.job_network => {
                let sites: Vec<String> = data["sites"]
                    .as_array()
                    .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
                    .unwrap_or_default();
                if sites.is_empty() || !sites.iter().all(|s| crate::proxy::is_site(s)) || disk_bytes.is_none() {
                    return self.fail_unstarted(
                        order,
                        &image,
                        "its placement named a network with no sites or no disk",
                    );
                }
                Some(sites)
            }
            Some(_) => return self.fail_unstarted(order, &image, NO_JOB_NETWORK),
        };
        let port = match &data["port"] {
            Value::Null => None,
            _ if !self.job_network => return self.fail_unstarted(order, &image, NO_JOB_NETWORK),
            asked => match asked
                .as_u64()
                .and_then(|p| u16::try_from(p).ok())
                .filter(|p| *p >= crate::proxy::LOWEST_JOB_PORT && disk_bytes.is_some())
            {
                Some(port) => Some(port),
                None => {
                    return self.fail_unstarted(
                        order,
                        &image,
                        "its placement named a port a job cannot answer on, or no disk",
                    )
                }
            },
        };
        let land = data["land"].as_bool().unwrap_or(false);
        if land && (!self.makes_disks() || disk_bytes.is_none()) {
            return self.fail_unstarted(order, &image, NO_JOB_LAND);
        }
        let (tx, rx) = oneshot::channel();
        {
            let mut live = self.live.lock().unwrap();
            if self.restarting.load(Ordering::SeqCst) {
                drop(live);
                return self.fail_unstarted(order, &image, RESTARTING_FOR_SETTINGS);
            }
            if let Some(holder) = live.values().find(|l| l.device == device) {
                let reason = match holder.unstopped {
                    true => HELD_UNSTOPPED,
                    false => "the device it was placed on already runs another order on this node: a device runs one order at a time",
                };
                drop(live);
                return self.fail_unstarted(order, &image, reason);
            }
            if host_memory > pool {
                drop(live);
                return self.fail_unstarted(order, &image, HOST_MEMORY_SHORT);
            }
            let held: u64 = live.values().map(|l| l.host_memory).sum();
            if held.saturating_add(host_memory) > pool {
                drop(live);
                tracing::warn!(
                    %order,
                    host_memory_bytes = host_memory,
                    held_bytes = held,
                    pool_bytes = pool,
                    "an order placed on this node needs more host memory than its running orders leave of WINDLET_NODE_MEMBER_JOB_MEMORY"
                );
                return self.fail_unstarted(order, &image, HOST_MEMORY_HELD);
            }
            live.insert(
                order.to_string(),
                Live {
                    device: device.clone(),
                    host_memory,
                    unstopped: false,
                    stop: Some(tx),
                },
            );
        }
        let order = Order {
            id: order.to_string(),
            device,
            host_memory,
            image,
            args,
            disk_bytes,
            sites,
            port,
            land,
        };
        let me = self.clone();
        let mut runs = self.runs.lock().unwrap();
        while runs.try_join_next().is_some() {}
        runs.spawn(async move {
            me.keep(
                me.record_of(&order, None),
                "it goes on, and its container is recorded when it starts",
            )
            .await;
            let mut tally = Tally::default();
            let end = me.carry(&order, rx, &mut tally).await;
            me.live.lock().unwrap().remove(&order.id);
            me.release(&order.id).await;
            if order.behind_a_door() {
                me.close_door(&order.id).await;
            }
            me.conclude(&order, end, tally).await;
        });
    }

    fn record_of(&self, order: &Order, container: Option<&str>) -> Record {
        Record {
            host_memory_bytes: Some(order.host_memory),
            disk_bytes: order.disk_bytes,
            network: order.behind_a_door(),
            ..self.records.record(&order.id, container, &order.device, &order.image)
        }
    }

    fn fail_unstarted(&self, order: &str, image: &str, reason: &str) {
        tracing::warn!(%order, %reason, "an order placed on this node cannot run");
        self.tell(
            "JobFailed",
            order,
            json!({ "image": image, "reason": reason, "fix": "order it again: the platform places it where it can run" }),
        );
    }

    fn fact_of(&self, r#type: &str, order: &str, mut data: Value) -> Value {
        if let Value::Object(o) = &mut data {
            o.insert("job".into(), json!(order));
            o.insert("order".into(), json!(order));
            o.insert("peer".into(), json!(self.settings.node));
        }
        fact(&self.settings.source(), r#type, order, data)
    }

    fn tell(&self, r#type: &str, order: &str, data: Value) {
        self.outbox.tell(self.fact_of(r#type, order, data));
    }

    async fn carry(self: &Arc<Self>, order: &Order, mut stop: oneshot::Receiver<Stop>, tally: &mut Tally) -> End {
        let failed = |reason: &str| tell("JobFailed", json!({ "image": order.image, "reason": reason }));
        let pulled = tokio::select! {
            pulled = self.ensure(order) => pulled,
            s = &mut stop => return self.stopped_unstarted(order, s.ok()),
        };
        let image = match pulled {
            Ok(image) => image,
            Err(reason) => return failed(reason),
        };
        self.tell("ImagePulled", &order.id, json!({ "image": order.image }));
        if let Ok(s) = stop.try_recv() {
            return self.stopped_unstarted(order, Some(s));
        }
        let setting_up = SettingUp {
            order: order.id.clone(),
            all: self.starting.clone(),
        };
        let mounts = match order.disk_bytes {
            None => vec![],
            Some(bytes) => {
                setting_up.at("disk");
                let prepared = tokio::select! {
                    prepared = self.prepare(order, bytes) => prepared,
                    s = &mut stop => return self.stopped_unstarted(order, s.ok()),
                };
                match prepared {
                    Ok(mounts) => mounts,
                    Err(reason) => return failed(&reason),
                }
            }
        };
        if let Ok(s) = stop.try_recv() {
            return self.stopped_unstarted(order, Some(s));
        }
        let mut relay = None;
        let (network, env) = match order.behind_a_door() {
            false => (self.confinement.network.clone(), vec![]),
            true => {
                setting_up.at("network");
                let opened = tokio::select! {
                    opened = self.open_door(order) => opened,
                    s = &mut stop => return self.stopped_unstarted(order, s.ok()),
                };
                relay = match opened {
                    Ok(relay) => relay,
                    Err(reason) => return failed(reason),
                };
                let env = match order.sites {
                    Some(_) => behind_the_door(),
                    None => vec![("HOME".to_string(), WORK.to_string())],
                };
                (Network::Closed(door_of(&order.id)), env)
            }
        };
        let pinned = image.0.clone();
        let spec = Spec {
            image,
            args: order.args.clone(),
            env,
            devices: vec![DeviceId(order.device.clone())],
            ports: vec![],
            mounts,
            confinement: Confinement {
                memory_bytes: Some(order.host_memory),
                network,
                ..self.confinement.clone()
            },
            name: Some(order.id.clone()),
        };
        let mut events = self.runtime.events();
        setting_up.at("container");
        let container = match self.runtime.start(spec).await {
            Ok(started) => started.id,
            Err(e) => {
                let why = without_device(&e.to_string(), &order.device);
                tracing::warn!(order = %order.id, error = %why, "the order's container did not start");
                return failed(match e {
                    RuntimeError::DeviceUnavailable(_) => DEVICE_UNAVAILABLE,
                    RuntimeError::ImageNotFound(_) => IMAGE_UNPULLED,
                    _ => ENGINE_REFUSED,
                });
            }
        };
        if self.logs.on() {
            match self.runtime.follow(&container).await {
                Ok(following) => self.logs.follow(order.id.clone(), following),
                Err(RuntimeError::NoFollow(_)) => {}
                Err(e) => {
                    let why = without_device(&e.to_string(), &order.device);
                    tracing::warn!(order = %order.id, error = %why, "the order's output cannot be followed: its logs are not sent");
                }
            }
        }
        let downloaded = self.pulled.lock().await.contains_key(&order.id);
        if !self
            .keep(
                Record {
                    pulled: downloaded,
                    pinned: Some(pinned.clone()),
                    ..self.record_of(order, Some(&container.0))
                },
                "its container is stopped, since a run the node cannot find again must not outlive it",
            )
            .await
        {
            self.halt_for_good(&order.id, &order.device, &container).await;
            return failed(UNRECORDED);
        }
        tally.started = true;
        self.tell(
            "JobStarted",
            &order.id,
            json!({ "image": order.image, "boxed": true, "host_memory_bytes": order.host_memory }),
        );
        drop(setting_up);
        tracing::info!(order = %order.id, listed_sites = order.sites.is_some(), port = ?order.port, "the order's container started in the closed box");
        if order.land {
            if let Some(disk) = self.runtime.disk_at(&order.id) {
                tally.lander = Some(self.start_landing(&order.id, Dirs::of(&disk)));
            }
        }
        let door = relay.map(|relay| Door {
            relay,
            job: crate::proxy::short_id(&container.0).to_string(),
        });
        if let Some(door) = &door {
            self.doors.open(&order.id, door.clone());
        }
        let listening = self.until_listening(door);
        tokio::pin!(listening);
        let mut told_listening = false;
        loop {
            tokio::select! {
                () = &mut listening, if !told_listening => {
                    told_listening = true;
                    self.tell("JobListening", &order.id, json!({ "port": order.port }));
                }
                s = &mut stop => {
                    let s = s.ok();
                    tally.platform_ended = matches!(&s, Some(Stop::Ended(by)) if by == "JobFinished" || by == "JobStopped");
                    return self.stop_started(order, &container, s).await;
                }
                e = events.recv() => {
                    if let Some(end) = self.ended(order, &container, e).await {
                        return end;
                    }
                }
            }
        }
    }

    fn inputs_being_fetched(&self) -> Vec<Value> {
        let all = self.fetching.lock().unwrap();
        let mut told: Vec<Value> = all
            .iter()
            .map(|(order, at)| {
                json!({
                    "Order": order,
                    "Objects": at.objects,
                    "ObjectsFetched": at.fetched.load(Ordering::Relaxed),
                    "Bytes": at.bytes.load(Ordering::Relaxed),
                    "TotalBytes": at.total,
                })
            })
            .collect();
        told.sort_by(|a, b| a["Order"].as_str().cmp(&b["Order"].as_str()));
        told
    }

    /// Each order's image being pulled: its phase, its bytes downloaded of those its layers said so far, whether those are
    /// all, its share done and, while it downloads, its rate since the last reading, for the platform to tell its
    /// account live (Windlet.Ui#36, windlet-io/Windlet.Ui#38).
    fn images_being_pulled(&self) -> Vec<Value> {
        let all = self.pulling.lock().unwrap();
        let mut told: Vec<Value> = all
            .iter()
            .map(|(order, at)| (order, at, *at.now.lock().unwrap()))
            .filter(|(_, _, now)| now.total_bytes > 0)
            .map(|(order, at, now)| {
                let unpacking = now.unpacking();
                let mut told = at.told.lock().unwrap();
                let seconds = told.1.elapsed().as_secs_f64().max(1.0);
                let rate = (now.done_bytes.saturating_sub(told.0) as f64 / seconds) as u64;
                *told = (now.done_bytes, std::time::Instant::now());
                json!({
                    "Order": order,
                    "Phase": if unpacking { "unpacking" } else { "downloading" },
                    "Bytes": now.done_bytes,
                    "TotalBytes": now.total_bytes,
                    "TotalFinal": now.total_final,
                    "ProgressPct": now.pct.map(|p| p.min(99)),
                    "BytesPerSecond": (!unpacking).then_some(rate),
                })
            })
            .collect();
        told.sort_by(|a, b| a["Order"].as_str().cmp(&b["Order"].as_str()));
        told
    }

    /// Each order being set up once its image is there, its inputs fetched or none being fetched, with the step it is at
    /// and how long that has taken, so the time up to its start is never silent (windlet-io/Windlet.Ui#38).
    fn orders_being_set_up(&self) -> Vec<Value> {
        let fetching = self.fetching.lock().unwrap();
        let all = self.starting.lock().unwrap();
        let mut told: Vec<Value> = all
            .iter()
            .filter(|(order, _)| !fetching.contains_key(*order))
            .map(|(order, (step, since))| json!({ "Order": order, "Step": step, "Seconds": since.elapsed().as_secs() }))
            .collect();
        told.sort_by(|a, b| a["Order"].as_str().cmp(&b["Order"].as_str()));
        told
    }

    async fn prepare(self: &Arc<Self>, order: &Order, bytes: u64) -> Result<Vec<Mount>, Cow<'static, str>> {
        if !self.makes_disks() {
            tracing::warn!(order = %order.id, "this node makes no disk for an order: the order is not run");
            return Err(NO_DISK.into());
        }
        if self.runtime.most_disk_bytes().is_some_and(|most| bytes > most) {
            tracing::warn!(order = %order.id, disk_bytes = bytes, "the order's disk is larger than the largest the disk helper makes");
            return Err(NO_DISK.into());
        }
        if let Some(most) = self.runtime.most_disks() {
            let runtime = self.runtime.clone();
            let held = tokio::time::timeout(
                self.tuning.call_bound,
                tokio::task::spawn_blocking(move || runtime.disk_ids().len()),
            )
            .await;
            if matches!(held, Ok(Ok(held)) if held >= most) {
                tracing::warn!(order = %order.id, most, "the disk helper keeps as many disks as it allows");
                return Err(NO_DISK.into());
            }
        }
        while let Some(free) = self.disk_room_now().await.filter(|free| bytes > *free) {
            if !self.let_go_of_oldest(u64::MAX).await {
                tracing::warn!(order = %order.id, free_bytes = free, disk_bytes = bytes, "the node has less free than the order's disk");
                return Err(NO_DISK_ROOM.into());
            }
        }
        let held = self.disk_lock(&order.id).lock_owned().await;
        let (maker, id) = (self.runtime.clone(), order.id.clone());
        let made = tokio::spawn(async move {
            let _held = held;
            maker.make_disk(&id, bytes).await
        })
        .await
        .unwrap_or_else(|e| Err(RuntimeError::NoDisk(e.to_string())));
        let disk = match made {
            Ok(disk) if !missing_dirs(&disk).is_empty() => {
                let missing = missing_dirs(&disk).join(", ");
                self.disks.store(false, Ordering::Relaxed);
                tracing::warn!(order = %order.id, missing = %missing, "{HELPER_TOO_OLD}");
                return Err(NO_DISK.into());
            }
            Ok(disk) => {
                self.held_disks.lock().unwrap().insert(order.id.clone(), bytes);
                disk
            }
            Err(e) => {
                tracing::warn!(order = %order.id, error = %without_device(&e.to_string(), &order.device), "the order's disk could not be made");
                return Err(NO_DISK.into());
            }
        };
        let (input, output, work) = (disk.join("in"), disk.join("out"), disk.join("work"));
        let started = std::time::Instant::now();
        let mut inputs = self.inputs_of(order).await.ok_or(INPUTS_NOT_FETCHED)?;
        let total = inputs
            .iter()
            .fold(0u64, |sum, i| sum.saturating_add(i.bytes.unwrap_or(0)));
        if total > bytes {
            tracing::warn!(order = %order.id, inputs_bytes = total, disk_bytes = bytes, "the order's inputs are larger than its disk");
            return Err(INPUTS_NEED_DISK.into());
        }
        let now = time::OffsetDateTime::now_utc();
        for (at, item) in inputs.iter_mut().enumerate() {
            let Some(named) = item.store.clone() else { continue };
            match self
                .settings
                .own_store
                .clone()
                .filter(|s| s.is(&named.url, self.settings.cleartext) && s.holds(&named.key))
            {
                Some(store) => item.url = store.read(&named.key, now),
                None => {
                    tracing::warn!(order = %order.id, store = %named.url, "the door named a store, or a place in it, the node holds no key for: the order's inputs are not fetched");
                    return Err(format!(
                        "{INPUTS_NOT_FETCHED}: input {} of {}: {}",
                        at + 1,
                        inputs.len(),
                        crate::own_store::INPUT_NOT_THIS_STORE
                    )
                    .into());
                }
            }
        }
        let mut room = bytes;
        let mut fetched = 0u64;
        let progress = Arc::new(InputsAt {
            objects: inputs.len(),
            fetched: AtomicUsize::new(0),
            bytes: AtomicU64::new(0),
            total: inputs.iter().all(|i| i.bytes.is_some()).then_some(total),
        });
        self.fetching.lock().unwrap().insert(order.id.clone(), progress.clone());
        let fetching = Fetching {
            order: order.id.clone(),
            all: self.fetching.clone(),
        };
        let (mut at, mut asked_again) = (0, false);
        while at < inputs.len() {
            if let Some(named) = inputs[at].store.clone() {
                if let Some(store) = self.settings.own_store.as_ref() {
                    inputs[at].url = store.read(&named.key, time::OffsetDateTime::now_utc());
                }
            }
            let storage = match inputs[at].store.is_some() && self.settings.own_store.is_some() {
                true => self.storage.owners(),
                false => self.storage.clone(),
            };
            match storage.fetch(&inputs[at], &input, &mut room, &progress.bytes).await {
                Ok(read) => {
                    fetched += read;
                    at += 1;
                    asked_again = false;
                    progress.fetched.store(at, Ordering::Relaxed);
                }
                Err(NotFetched::Refused) if !asked_again && inputs[at].store.is_none() => {
                    asked_again = true;
                    tracing::info!(order = %order.id, fetched = at, "the store refused an input's url: asking for new ones");
                    let fresh = self.inputs_of(order).await.ok_or(INPUTS_NOT_FETCHED)?;
                    for item in &mut inputs {
                        if let Some(new) = fresh.iter().find(|f| f.key == item.key) {
                            item.url.clone_from(&new.url);
                        }
                    }
                }
                Err(why) => {
                    tracing::warn!(order = %order.id, error = %why, "an input of the order could not be fetched");
                    let size = inputs[at]
                        .bytes
                        .map_or_else(|| "in the team's own store".to_string(), |b| format!("{b} bytes"));
                    let told = match (&why, &inputs[at].store) {
                        (NotFetched::Refused, Some(_)) => crate::own_store::INPUT_READ_REFUSED.to_string(),
                        _ => why.told(),
                    };
                    return Err(format!(
                        "{INPUTS_NOT_FETCHED}: input {} of {} ({size}): {told}",
                        at + 1,
                        inputs.len()
                    )
                    .into());
                }
            }
        }
        drop(fetching);
        // The fetch told itself: what is left of the disk's step is counted from here.
        if let Some((_, since)) = self.starting.lock().unwrap().get_mut(&order.id) {
            *since = std::time::Instant::now();
        }
        self.tell(
            "InputsFetched",
            &order.id,
            json!({ "objects": inputs.len(), "bytes": fetched, "seconds": started.elapsed().as_secs_f64().ceil() as u64 }),
        );
        tracing::info!(order = %order.id, objects = inputs.len(), bytes = fetched, "the order's inputs are fetched");
        let mut mounts = vec![
            Mount {
                host: input.to_string_lossy().to_string(),
                container: "/input".into(),
                read_only: true,
            },
            Mount {
                host: output.to_string_lossy().to_string(),
                container: "/output".into(),
                read_only: false,
            },
            Mount {
                host: work.to_string_lossy().to_string(),
                container: WORK.into(),
                read_only: false,
            },
        ];
        if order.land {
            let dirs = Dirs::of(&disk);
            if let Err(e) = dirs.lay_out() {
                tracing::warn!(order = %order.id, error = %e, "the order's /land could not be made");
                return Err(NO_DISK.into());
            }
            mounts.push(Mount {
                host: dirs.land.to_string_lossy().to_string(),
                container: LAND.into(),
                read_only: false,
            });
        }
        Ok(mounts)
    }

    fn start_landing(self: &Arc<Self>, order: &str, dirs: Dirs) -> Lander {
        let (ended, told) = tokio::sync::watch::channel(false);
        let (me, order) = (self.clone(), order.to_string());
        Lander {
            order: order.clone(),
            bound: self.tuning.land_end_bound,
            ended,
            running: tokio::spawn(async move { me.land(&order, &dirs, told).await }),
        }
    }

    async fn land(&self, order: &str, dirs: &Dirs, mut ended: tokio::sync::watch::Receiver<bool>) {
        let mut closing = self.closing.subscribe();
        let mut landed = Landed::default();
        loop {
            tokio::select! {
                _ = self.land_pass(order, dirs, &mut landed, false) => {}
                _ = closing.wait_for(|closing| *closing) => return,
            }
            tokio::select! {
                _ = tokio::time::sleep(self.tuning.land_every) => {}
                _ = ended.wait_for(|ended| *ended) => break,
                _ = closing.wait_for(|closing| *closing) => return,
            }
        }
        tokio::select! {
            _ = self.land_pass(order, dirs, &mut landed, true) => {}
            _ = closing.wait_for(|closing| *closing) => return,
        }
        if !landed.pending.is_empty() {
            tracing::warn!(%order, files = landed.pending.len(), "files of the order's /land were not stored by its end: they go with its disk");
        }
    }

    async fn land_pass(&self, order: &str, dirs: &Dirs, landed: &mut Landed, last: bool) {
        let mut tries = 0;
        loop {
            let (given, names) = (dirs.clone(), landed.names.clone());
            let swept = tokio::task::spawn_blocking(move || crate::landing::sweep(&given, &names)).await;
            let Ok(seen) = swept else { return };
            let held = landed.pending.len();
            let mut took = false;
            for one in seen {
                match one {
                    Seen::Taken(name) => {
                        took = true;
                        landed.names.waiting.insert(name.clone());
                        landed.pending.insert(name, Pending::default());
                    }
                    Seen::Left { name, why } => self.land_note(order, landed, &name, why),
                }
            }
            let now = tokio::time::Instant::now();
            let due: Vec<String> = landed
                .pending
                .iter()
                .filter(|(_, p)| match last {
                    true => tries == 0 || !p.refused,
                    false => p.not_before.is_none_or(|at| at <= now),
                })
                .map(|(name, _)| name.clone())
                .collect();
            for name in due {
                if self.platform.key_refused() {
                    return;
                }
                self.land_one(order, dirs, &name, landed).await;
            }
            if !last {
                return;
            }
            let moved = took || landed.pending.len() < held;
            tries = if moved { 0 } else { tries + 1 };
            if !moved && (tries >= PART_ATTEMPTS || landed.pending.values().all(|p| p.refused)) {
                return;
            }
            if !moved {
                tokio::time::sleep(self.tuning.retry_after).await;
            }
        }
    }

    fn land_note(&self, order: &str, landed: &mut Landed, name: &str, why: &str) {
        if landed.told.len() < MOST_LAND_NOTES && landed.told.insert(format!("{name}: {why}")) {
            tracing::info!(%order, "a file of the order's /land was not taken or not stored: its logs say why");
            self.logs.note(order, &format!("/land/{name}: {why}"));
            if landed.told.len() == MOST_LAND_NOTES {
                self.logs
                    .note(order, "/land: no more lines of this kind are written for this order");
            }
        }
    }

    fn land_later(&self, landed: &mut Landed, name: &str, wait: Duration, refused: bool) {
        if let Some(pending) = landed.pending.get_mut(name) {
            pending.refused = refused;
            pending.not_before = Some(tokio::time::Instant::now() + wait);
        }
    }

    async fn land_one(&self, order: &str, dirs: &Dirs, name: &str, landed: &mut Landed) {
        let path = dirs.taken.join(name);
        let (mut begun, mut sha256) = match landed.pending.get_mut(name) {
            Some(pending) => (pending.begun.take(), pending.sha256.take()),
            None => return,
        };
        if sha256.is_none() {
            let opening = path.clone();
            let opened = tokio::task::spawn_blocking(move || crate::landing::open(&opening)).await;
            let (file, bytes) = match opened {
                Ok(Ok(file)) => file,
                Ok(Err(crate::landing::Unopened::Never)) => {
                    self.land_note(order, landed, name, crate::landing::NOT_OPENED);
                    return self.land_drop(order, &path, name, landed, false).await;
                }
                _ => {
                    tracing::warn!(%order, "a taken file of the order's /land could not be opened: it is tried again after a wait");
                    return self.land_later(landed, name, self.tuning.retry_after, false);
                }
            };
            let landing = match begun.take() {
                Some((landing, begun_bytes)) if begun_bytes == bytes => landing,
                _ => match self.platform.begin_job_landing(order, name, bytes).await {
                    Ok(landing) => landing,
                    Err(Sent::Refused { status, body }) if status < 500 && status != 408 => {
                        self.land_note(order, landed, name, &refusal_of(&body));
                        return self.land_later(landed, name, self.tuning.land_refused_after, true);
                    }
                    Err(why) => {
                        tracing::warn!(%order, %why, "the platform did not open the upload of a file of the order's /land: it is asked again after a wait");
                        return self.land_later(landed, name, self.tuning.retry_after, false);
                    }
                },
            };
            let written = match landing.store.as_ref() {
                None => self.storage.put_file(&landing.url, file, bytes, &[]).await,
                Some(named) => match self
                    .settings
                    .own_store
                    .clone()
                    .filter(|s| s.is(&named.url, self.settings.cleartext) && s.holds(&named.key))
                {
                    Some(store) => {
                        let single = store.single(&named.key, time::OffsetDateTime::now_utc());
                        self.storage
                            .owners()
                            .put_file(&single.url, file, bytes, single.headers)
                            .await
                    }
                    None => {
                        tracing::warn!(%order, store = %named.url, "the door named a store, or a place in it, the node holds no key for: a file of the order's /land is not written");
                        self.land_note(order, landed, name, crate::own_store::LAND_NOT_THIS_STORE);
                        return self.land_later(landed, name, self.tuning.land_refused_after, true);
                    }
                },
            };
            match written {
                Ok(hash) => {
                    sha256 = Some(hash);
                    begun = Some((landing, bytes));
                }
                Err(why) => {
                    tracing::warn!(%order, %why, "a file of the order's /land was not stored: it is tried again after a wait");
                    if let Some(pending) = landed.pending.get_mut(name) {
                        pending.puts += 1;
                        if pending.puts < PART_ATTEMPTS {
                            pending.begun = Some((landing, bytes));
                        } else {
                            pending.puts = 0;
                        }
                    }
                    return self.land_later(landed, name, self.tuning.retry_after, false);
                }
            }
        }
        let (Some((landing, bytes)), Some(hash)) = (begun, sha256) else {
            return;
        };
        match self.platform.complete_job_landing(order, &landing.upload, &hash).await {
            Sent::Accepted => {
                tracing::info!(%order, bytes, "a file of the order's /land is stored");
                self.land_drop(order, &path, name, landed, true).await;
            }
            Sent::Refused { status, body } if status < 500 && status != 408 => {
                self.land_note(order, landed, name, &refusal_of(&body));
                self.land_later(landed, name, self.tuning.land_refused_after, true);
            }
            why => {
                tracing::warn!(%order, %why, "the platform did not take the completion of a file of the order's /land: it is sent again after a wait");
                if let Some(pending) = landed.pending.get_mut(name) {
                    pending.begun = Some((landing, bytes));
                    pending.sha256 = Some(hash);
                }
                self.land_later(landed, name, self.tuning.retry_after, false);
            }
        }
    }

    async fn land_drop(&self, order: &str, path: &std::path::Path, name: &str, landed: &mut Landed, stored: bool) {
        let path = path.to_path_buf();
        if !matches!(
            tokio::task::spawn_blocking(move || std::fs::remove_file(path)).await,
            Ok(Ok(()))
        ) {
            tracing::warn!(%order, "a taken file of the order's /land could not be removed: it goes with its disk");
        }
        landed.pending.remove(name);
        landed.names.waiting.remove(name);
        if stored {
            landed.names.stored.insert(name.to_string());
        }
    }

    async fn until_listening(&self, door: Option<Door>) {
        let Some(door) = door else {
            return std::future::pending().await;
        };
        loop {
            if crate::proxy::ask(door.relay, &door.job, self.tuning.call_bound)
                .await
                .is_some()
            {
                return;
            }
            tokio::time::sleep(self.tuning.listening_every).await;
        }
    }

    async fn open_door(&self, order: &Order) -> Result<Option<SocketAddr>, &'static str> {
        let unavailable = |why: String| {
            tracing::warn!(order = %order.id, error = %without_device(&why, &order.device), "the order's network could not be opened");
            NETWORK_UNOPENED
        };
        let image = ImageRef(PROXY_IMAGE.to_string());
        let held = tokio::time::timeout(self.tuning.call_bound, self.runtime.holds(&image)).await;
        if !matches!(held, Ok(Ok(true))) {
            let _under_way = PullUnderWay::begin(&self.pulls_at_once);
            let pull = self.runtime.pull(&image, Arc::new(|_| {}));
            match tokio::time::timeout(self.settings.pull_bound, pull).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Err(unavailable(e.to_string())),
                Err(_) => return Err(unavailable("the proxy's image was not pulled in time".into())),
            }
        }
        let binary = std::env::current_exe().map_err(|e| unavailable(e.to_string()))?;
        let door = door_of(&order.id);
        self.runtime
            .make_closed_network(&door)
            .await
            .map_err(|e| unavailable(e.to_string()))?;
        let spec = Spec {
            image,
            args: vec![
                PROXY_BINARY.to_string(),
                crate::cli::COMMAND.to_string(),
                crate::proxy::COMMAND.to_string(),
            ],
            env: order
                .sites
                .iter()
                .map(|sites| (crate::proxy::SITES_VARIABLE.to_string(), sites.join(",")))
                .chain(
                    order
                        .port
                        .map(|port| (crate::proxy::JOB_PORT_VARIABLE.to_string(), port.to_string())),
                )
                .collect(),
            devices: vec![],
            ports: order.port.map(|_| crate::proxy::RELAY_PORT).into_iter().collect(),
            mounts: vec![Mount {
                host: binary.to_string_lossy().to_string(),
                container: PROXY_BINARY.into(),
                read_only: true,
            }],
            confinement: Confinement {
                memory_bytes: Some(DOOR_MEMORY),
                cpus: Some(1),
                pids: Some(DOOR_PIDS),
                open_files: Some(DOOR_FILES),
                network: Network::Door {
                    network: door.clone(),
                    alias: crate::proxy::ALIAS.to_string(),
                },
                ..Confinement::default()
            },
            name: Some(door),
        };
        let started = self.runtime.start(spec).await.map_err(|e| unavailable(e.to_string()))?;
        if order.port.is_none() {
            return Ok(None);
        }
        started
            .ports
            .iter()
            .find(|p| p.container == crate::proxy::RELAY_PORT)
            .map(|p| Some(SocketAddr::from((self.tuning.relay_host, p.host))))
            .ok_or_else(|| unavailable("the engine published no port for the door".into()))
    }

    async fn close_door(&self, order: &str) {
        self.doors.close(order);
        let door = door_of(order);
        let found = tokio::time::timeout(self.tuning.call_bound, self.runtime.named(&door)).await;
        if let Ok(Ok(Some(container))) = found {
            if !matches!(
                tokio::time::timeout(self.tuning.stop_bound, self.runtime.stop(&container)).await,
                Ok(Ok(()))
            ) {
                tracing::warn!(%order, "the order's proxy did not stop in time; it is left to the container engine");
            }
        }
        if !matches!(
            tokio::time::timeout(self.tuning.stop_bound, self.runtime.remove_network(&door)).await,
            Ok(Ok(()))
        ) {
            tracing::warn!(%order, "the order's network was not removed; it is left to the container engine");
        }
    }

    async fn inputs_of(&self, order: &Order) -> Option<Vec<Input>> {
        let until = tokio::time::Instant::now() + self.settings.pull_bound;
        loop {
            match self.platform.job_inputs(&order.id).await {
                Ok(inputs) => return Some(inputs),
                Err(why) => {
                    let wait = match &why {
                        Sent::Throttled(Some(after)) => (*after).max(self.tuning.retry_after).min(LONGEST_THROTTLE),
                        _ => self.tuning.retry_after,
                    };
                    if !why.again_later() || tokio::time::Instant::now() + wait > until {
                        tracing::warn!(order = %order.id, why = %why, "the platform gave no inputs for the order");
                        return None;
                    }
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }

    async fn conclude(&self, order: &Order, end: End, tally: Tally) {
        let due = tally.started
            && order.disk_bytes.is_some()
            && match &end {
                End::Tell(r#type, data) => {
                    matches!(*r#type, "JobFinished" | "JobStopped") || data["output_follows"].as_bool() == Some(true)
                }
                End::Quiet => tally.platform_ended,
            };
        if !due {
            let quiet = matches!(end, End::Quiet);
            if let End::Tell(r#type, data) = end {
                self.tell(r#type, &order.id, data);
            }
            Lander::finish(tally.lander).await;
            if quiet {
                self.held_disks.lock().unwrap().remove(&order.id);
            }
            if order.disk_bytes.is_some() {
                self.drop_disk(&order.id).await;
            }
            if quiet {
                self.forget(&order.id).await;
            }
            return;
        }
        let fact = match end {
            End::Tell(r#type, data) => Some(self.fact_of(r#type, &order.id, data)),
            End::Quiet => None,
        };
        let since = now_unix();
        self.keep(
            Record {
                uploading_since: Some(since),
                end_fact: fact.clone(),
                ..self.record_of(order, None)
            },
            "its output is uploaded all the same, and not again if the node restarts",
        )
        .await;
        if let Some(fact) = fact {
            self.outbox.tell(fact);
        }
        Lander::finish(tally.lander).await;
        self.store_output(&order.id, order.disk_bytes.unwrap_or_default(), since)
            .await;
    }

    async fn resume_uploads(self: &Arc<Self>, uploads: Vec<Record>) {
        for record in uploads {
            let (order, since) = (record.order.clone(), record.uploading_since.unwrap_or_default());
            if now_unix().saturating_sub(since) >= DEFAULT_OUTPUT_SECONDS {
                tracing::warn!(%order, "an output an earlier run was uploading is past its time: the platform fails it, and the node removes its disk");
                let me = self.clone();
                self.runs.lock().unwrap().spawn(async move {
                    me.mark_removing(&order).await;
                    me.drop_disk(&order).await;
                    me.forget(&order).await;
                });
                continue;
            }
            tracing::warn!(%order, "an output an earlier run was uploading is uploaded again from its start");
            if let Some(bytes) = record.disk_bytes {
                self.held_disks.lock().unwrap().insert(order.clone(), bytes);
            }
            self.heard.lock().unwrap().insert(&order);
            if let Some(fact) = record.end_fact.clone() {
                self.outbox.tell(fact);
            }
            let (me, disk_bytes) = (self.clone(), record.disk_bytes.unwrap_or_default());
            let mut runs = self.runs.lock().unwrap();
            runs.spawn(async move { me.store_output(&order, disk_bytes, since).await });
        }
    }

    async fn store_output(&self, order: &str, disk_bytes: u64, since: u64) {
        let mut closing = self.closing.subscribe();
        tokio::select! {
            _ = self.upload_output(order, disk_bytes, since) => {}
            _ = closing.wait_for(|closing| *closing) => {
                tracing::info!(%order, "the node stopped while it uploaded an order's output: it is uploaded again at the next start");
                return;
            }
        }
        self.mark_removing(order).await;
        self.drop_disk(order).await;
        self.forget(order).await;
    }

    async fn mark_removing(&self, order: &str) {
        let records = self.records.clone();
        let id = order.to_string();
        if let Ok(Err(e)) = tokio::task::spawn_blocking(move || records.mark_removing(&id)).await {
            tracing::warn!(%order, error = %e, "the record of an order whose disk is removed could not be marked");
        }
    }

    fn left_of(&self, since: u64, window: u64) -> tokio::time::Instant {
        let left = window.saturating_sub(now_unix().saturating_sub(since));
        tokio::time::Instant::now() + Duration::from_secs(left)
    }

    async fn fail_output(&self, order: &str, reason: &str) {
        tracing::warn!(%order, %reason, "the order's output is not stored");
        for _ in 0..PART_ATTEMPTS {
            let sent = self.platform.fail_job_output(order, reason).await;
            if !sent.again_later() {
                return;
            }
            tokio::time::sleep(self.tuning.retry_after).await;
        }
    }

    async fn upload_output(&self, order: &str, disk_bytes: u64, since: u64) {
        let started = std::time::Instant::now();
        let first = self.left_of(since, DEFAULT_OUTPUT_SECONDS);
        let Some(dir) = self.runtime.disk_at(order).map(|d| d.join("out")) else {
            tracing::warn!(%order, "the order's disk is gone, so its output is lost");
            return self.fail_output(order, OUTPUT_LATE).await;
        };
        let begun = tokio::time::timeout_at(first, async {
            let mut wait = self.tuning.retry_after;
            let mut refused_since: Option<std::time::Instant> = None;
            loop {
                match self.platform.begin_job_output(order).await {
                    Ok(begun) => return Ok(Some(begun)),
                    Err(why) => {
                        if self.platform.key_refused() {
                            return Ok(None);
                        }
                        refused_since = match why.again_later() {
                            true => None,
                            false => Some(refused_since.unwrap_or_else(std::time::Instant::now)),
                        };
                        if refused_since.is_some_and(|since| since.elapsed() >= self.settings.pull_bound) {
                            return Err(());
                        }
                        tracing::warn!(%order, %why, "the platform did not give an upload for the order's output: it is asked again after a wait");
                        tokio::time::sleep(wait).await;
                        wait = (wait * 2).min(LONGEST_THROTTLE);
                    }
                }
            }
        })
        .await;
        let begun = match begun {
            Ok(Ok(Some(begun))) => begun,
            Ok(Ok(None)) => return,
            Ok(Err(())) => return self.fail_output(order, OUTPUT_REFUSED).await,
            Err(_) => return self.fail_output(order, OUTPUT_LATE).await,
        };
        let deadline = self.left_of(since, begun.output_seconds.unwrap_or(DEFAULT_OUTPUT_SECONDS));
        if let Some(named) = begun.store.clone() {
            return self
                .upload_to_store(order, &dir, disk_bytes, begun.part_bytes, &named, deadline, started)
                .await;
        }
        let sent = tokio::time::timeout_at(
            deadline,
            self.send_parts(order, &dir, disk_bytes, begun.part_bytes, &Target::Door),
        )
        .await;
        let (parts, listing, _, _) = match sent {
            Ok(Ok(sent)) => sent,
            Ok(Err(reason)) => return self.fail_output(order, reason).await,
            Err(_) => return self.fail_output(order, OUTPUT_LATE).await,
        };
        let seconds = started.elapsed().as_secs_f64().ceil() as u64;
        let mut wait = self.tuning.retry_after;
        loop {
            let sent = self
                .platform
                .complete_job_output(order, &parts, &listing.files, listing.truncated, seconds)
                .await;
            match sent {
                Sent::Accepted => return tracing::info!(%order, parts = parts.len(), "the order's output is stored"),
                other if other.again_later() && tokio::time::Instant::now() + wait < deadline => {
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(LONGEST_THROTTLE);
                }
                other => {
                    return tracing::warn!(%order, why = %other, "the platform did not take the completion of the order's output")
                }
            }
        }
    }

    /// The order's output written to the store its door named, which must be the node's own, under its prefix: the node opens the
    /// multipart upload, signs and sends each part, completes it, and tells the door its size, its SHA-256 and its listing.
    #[allow(clippy::too_many_arguments)]
    async fn upload_to_store(
        &self,
        order: &str,
        dir: &std::path::Path,
        disk_bytes: u64,
        part_bytes: u64,
        named: &crate::platform::DoorStore,
        deadline: tokio::time::Instant,
        started: std::time::Instant,
    ) {
        let Some(store) = self
            .settings
            .own_store
            .clone()
            .filter(|s| s.is(&named.url, self.settings.cleartext) && s.holds(&named.key))
        else {
            tracing::warn!(%order, store = %named.url, "the door named a store, or a place in it, the node holds no key for: the output is not written");
            return self.fail_output(order, crate::own_store::NOT_THIS_STORE).await;
        };
        let part_bytes = part_bytes.max(store.smallest_part());
        let sent = self
            .send_to_store(order, dir, disk_bytes, part_bytes, &store, &named.key, deadline)
            .await;
        let (bytes, sha256, listing) = match sent {
            Ok(sent) => sent,
            Err(reason) => return self.fail_output(order, reason).await,
        };
        let seconds = started.elapsed().as_secs_f64().ceil() as u64;
        let mut wait = self.tuning.retry_after;
        loop {
            let sent = self
                .platform
                .complete_job_output_in_store(order, bytes, &sha256, &listing.files, listing.truncated, seconds)
                .await;
            match sent {
                Sent::Accepted => {
                    return tracing::info!(%order, bytes, "the order's output is written to the node's own store")
                }
                other if other.again_later() && tokio::time::Instant::now() + wait < deadline => {
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(LONGEST_THROTTLE);
                }
                other => {
                    return tracing::warn!(%order, why = %other, "the platform did not take the completion of the order's output")
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_to_store(
        &self,
        order: &str,
        dir: &std::path::Path,
        disk_bytes: u64,
        part_bytes: u64,
        store: &crate::own_store::OwnStore,
        key: &str,
        deadline: tokio::time::Instant,
    ) -> Result<(u64, String, crate::storage::Listing), &'static str> {
        let now = time::OffsetDateTime::now_utc;
        let upload = match store.open(key, now()) {
            None => String::new(),
            Some(url) => match self
                .storage
                .owners()
                .call(reqwest::Method::POST, &url, None, None)
                .await
            {
                Ok((200, body)) => match store.opened(&body) {
                    Some(upload) => upload,
                    None => {
                        tracing::warn!(%order, "the node's own store named no upload for the order's output");
                        return Err(OUTPUT_REFUSED);
                    }
                },
                Ok((status, _)) => {
                    tracing::warn!(%order, status, "the node's own store refused to open an upload for the order's output");
                    return Err(OUTPUT_REFUSED);
                }
                Err(why) => {
                    tracing::warn!(%order, %why, "the node's own store could not be reached for the order's output");
                    return Err(if tokio::time::Instant::now() < deadline {
                        OUTPUT_REFUSED
                    } else {
                        OUTPUT_LATE
                    });
                }
            },
        };
        let target = Target::Store {
            store,
            key,
            upload: &upload,
        };
        let sent = if tokio::time::Instant::now() < deadline {
            tokio::time::timeout_at(deadline, self.send_parts(order, dir, disk_bytes, part_bytes, &target)).await
        } else {
            Ok(Err(OUTPUT_LATE))
        };
        let done = match sent {
            Err(_) => Err(OUTPUT_LATE),
            Ok(Err(reason)) => Err(reason),
            Ok(Ok((parts, listing, bytes, sha256))) => {
                let commit = store.commit(key, &upload, &parts, now());
                let method = reqwest::Method::from_bytes(commit.method.as_bytes()).unwrap_or(reqwest::Method::POST);
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                match self
                    .storage
                    .owners()
                    .call(method, &commit.url, Some(commit.body), Some(left))
                    .await
                {
                    Ok((status, body)) if store.committed(status, &body) => return Ok((bytes, sha256, listing)),
                    Ok((status, _)) => {
                        tracing::warn!(%order, status, "the node's own store did not complete the order's output")
                    }
                    Err(why) => {
                        tracing::warn!(%order, %why, "the node's own store could not be reached to complete the order's output")
                    }
                }
                Err(if tokio::time::Instant::now() < deadline {
                    OUTPUT_REFUSED
                } else {
                    OUTPUT_LATE
                })
            }
        };
        let Some(abort) = store.abort(key, &upload, now()) else {
            return done;
        };
        let aborted = tokio::time::timeout(
            ABORT_WITHIN.min(self.storage.stall()),
            self.storage.owners().call(reqwest::Method::DELETE, &abort, None, None),
        )
        .await;
        let unaborted = match aborted {
            Err(_) => Some("the store did not answer".to_string()),
            Ok(Err(why)) => Some(why),
            Ok(Ok((status, _))) if !(200..300).contains(&status) => Some(format!("the store answered {status}")),
            Ok(Ok(_)) => None,
        };
        if let Some(why) = unaborted {
            tracing::warn!(%order, %why, "the unfinished upload of the order's output could not be aborted in the node's own store");
        }
        done
    }

    async fn send_parts(
        &self,
        order: &str,
        dir: &std::path::Path,
        disk_bytes: u64,
        part_bytes: u64,
        target: &Target<'_>,
    ) -> Result<(Vec<(u32, String)>, crate::storage::Listing, u64, String), &'static str> {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(1);
        let size = usize::try_from(part_bytes).unwrap_or(usize::MAX);
        if let Err(e) = self.runtime.release(order).await {
            tracing::warn!(%order, error = %e, "what the job left could not be released to the node");
            return Err(OUTPUT_REFUSED);
        }
        let packing = {
            let dir = dir.to_path_buf();
            tokio::task::spawn_blocking(move || {
                crate::storage::open_to_the_peer(&dir)?;
                let (listing, parts) = crate::storage::pack(&dir, crate::storage::Parts::new(tx, size))?;
                parts.finish()?;
                Ok::<_, std::io::Error>(listing)
            })
        };
        let mut parts: Vec<(u32, String)> = Vec::new();
        let mut total = 0u64;
        let mut hash = <sha2::Sha256 as sha2::Digest>::new();
        while let Some(part) = rx.recv().await {
            total += part.len() as u64;
            sha2::Digest::update(&mut hash, &part);
            let number = parts.len() as u32 + 1;
            if total > disk_bytes || number > MOST_PARTS {
                drop(rx);
                let _ = packing.await;
                return Err(OUTPUT_LARGER);
            }
            let etag = self.put_part(order, number, bytes::Bytes::from(part), target).await?;
            parts.push((number, etag));
        }
        match packing.await {
            Ok(Ok(listing)) => Ok((
                parts,
                listing,
                total,
                crate::own_store::hex(&sha2::Digest::finalize(hash)),
            )),
            Ok(Err(e)) => {
                tracing::warn!(%order, error = %e, "the order's output could not be packed");
                Err(OUTPUT_REFUSED)
            }
            Err(e) => {
                tracing::warn!(%order, error = %e, "the order's output could not be packed");
                Err(OUTPUT_REFUSED)
            }
        }
    }

    async fn put_part(
        &self,
        order: &str,
        number: u32,
        part: bytes::Bytes,
        target: &Target<'_>,
    ) -> Result<String, &'static str> {
        for attempt in 1..=PART_ATTEMPTS {
            let url = match target {
                Target::Store { store, key, upload } => {
                    store.part(key, upload, number, time::OffsetDateTime::now_utc())
                }
                Target::Door => match self.platform.job_output_part(order, number).await {
                    Ok(url) => url,
                    Err(why) => {
                        tracing::warn!(%order, number, attempt, %why, "the platform gave no url for a part of the order's output");
                        tokio::time::sleep(self.tuning.retry_after).await;
                        continue;
                    }
                },
            };
            let storage = match target {
                Target::Store { .. } => self.storage.owners(),
                Target::Door => self.storage.clone(),
            };
            let stored = storage.put(&url, part.clone()).await.and_then(|etag| {
                let tag = match target {
                    Target::Store { store, .. } => store.part_tag(number, etag.as_deref()),
                    Target::Door => etag,
                };
                tag.ok_or_else(|| "the store gave no ETag for a part".to_string())
            });
            match stored {
                Ok(tag) => return Ok(tag),
                Err(why) => {
                    tracing::warn!(%order, number, attempt, %why, "a part of the order's output was not stored");
                    tokio::time::sleep(self.tuning.retry_after).await;
                }
            }
        }
        Err(OUTPUT_REFUSED)
    }

    async fn registry_public(&self, order: &Order) -> Result<(), &'static str> {
        let name = crate::image::lookup_name(&crate::image::registry(&order.image));
        match tokio::time::timeout(self.tuning.call_bound, self.tuning.resolve.lookup(&name)).await {
            Ok(Ok(addresses)) if !addresses.is_empty() => match addresses.into_iter().all(crate::image::public) {
                true => Ok(()),
                false => {
                    tracing::warn!(order = %order.id, registry = ?name, "the order's registry resolves to a loopback, private or link-local address: nothing is pulled");
                    Err(REGISTRY_LOCAL)
                }
            },
            Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {
                tracing::warn!(order = %order.id, registry = ?name, "the order's registry could not be resolved: nothing is pulled");
                Err(IMAGE_UNPULLED)
            }
        }
    }

    async fn ensure(self: &Arc<Self>, order: &Order) -> Result<ImageRef, &'static str> {
        let failed = |e: RuntimeError, what: &str| {
            let why = without_device(&e.to_string(), &order.device);
            tracing::warn!(order = %order.id, error = %why, "{what}");
        };
        self.registry_public(order).await?;
        let (image, credential) = match self.resolve(order, None).await {
            Ok(pinned) => (pinned, None),
            Err(Some(RuntimeError::ImageNotFound(_))) => match self.credential(order, self.settings.pull_bound).await {
                Some(token) => match self.resolve(order, Some(&token)).await {
                    Ok(pinned) => (pinned, Some(token)),
                    Err(_) => return Err(IMAGE_UNPULLED),
                },
                None => {
                    tracing::warn!(order = %order.id, "the order's registry does not serve its image without a credential and the platform gave none: nothing is pulled");
                    return Err(IMAGE_UNPULLED);
                }
            },
            Err(_) => return Err(IMAGE_UNPULLED),
        };
        let image = &image;
        let downloads = self.downloads(order, image).await?;
        if !downloads {
            self.held_within_the_bound(order, image).await?;
            self.tell("ImagePulling", &order.id, json!({ "image": order.image }));
            tracing::info!(order = %order.id, image = ?order.image, "the engine holds the image the order's registry names: nothing is pulled");
            return Ok(image.clone());
        }
        self.make_room_for_a_pull().await;
        self.room_for(order).await?;
        tracing::info!(order = %order.id, image = ?order.image, "pulling the order's image by its digest");
        let moved = Arc::new(std::sync::Mutex::new(tokio::time::Instant::now()));
        let at = Arc::new(PullAt {
            now: Mutex::new(Pull::default()),
            told: Mutex::new((0, std::time::Instant::now())),
        });
        self.tell("ImagePulling", &order.id, json!({ "image": order.image }));
        self.pulling.lock().unwrap().insert(order.id.clone(), at.clone());
        let _pulling = Pulling {
            order: order.id.clone(),
            all: self.pulling.clone(),
        };
        let running: Progress = {
            let moved = moved.clone();
            Arc::new(move |p: Pull| {
                *moved.lock().unwrap() = tokio::time::Instant::now();
                *at.now.lock().unwrap() = p;
            })
        };
        let limits = PullLimits {
            most_bytes: Some(self.settings.image_bound_bytes).filter(|b| *b > 0),
            floor_bytes: Some(self.settings.disk_floor_bytes).filter(|f| *f > 0),
        };
        let credential = match credential {
            Some(first) => self.credential(order, Duration::ZERO).await.or(Some(first)),
            None => None,
        };
        let under_way = PullUnderWay::begin(&self.pulls_at_once);
        let before = self.engine_room().await;
        let disk_before = self.disk_room_now().await;
        let pulled = self
            .runtime
            .pull_bounded_with(image, running, limits, credential.as_ref());
        tokio::pin!(pulled);
        let longest = tokio::time::sleep(self.settings.pull_longest);
        tokio::pin!(longest);
        let ended = loop {
            let quiet_until = *moved.lock().unwrap() + self.settings.pull_bound;
            tokio::select! {
                done = &mut pulled => break Ok(done),
                _ = &mut longest => break Err(PULL_LATE),
                _ = tokio::time::sleep_until(quiet_until) => {
                    if moved.lock().unwrap().elapsed() >= self.settings.pull_bound {
                        break Err(PULL_STALLED);
                    }
                }
            }
        };
        match ended {
            Ok(Ok(())) => {}
            Ok(Err(RuntimeError::TooLarge(_))) => {
                tracing::warn!(
                    order = %order.id,
                    bound_bytes = self.settings.image_bound_bytes,
                    "the order's image took more of the engine's disk than WINDLET_NODE_MEMBER_IMAGE_BOUND, while pulling or unpacked: the pull is given up and what it made removed"
                );
                self.say_what_a_pull_left(order, before).await;
                return Err(IMAGE_LARGE);
            }
            Ok(Err(RuntimeError::NoRoom(_))) => {
                tracing::warn!(
                    order = %order.id,
                    floor_bytes = self.settings.disk_floor_bytes,
                    "the engine's disk fell under WINDLET_NODE_MEMBER_DISK_FLOOR while the order's image was pulled: the pull is given up and what it made removed"
                );
                self.say_what_a_pull_left(order, before).await;
                return Err(NO_ROOM);
            }
            Ok(Err(RuntimeError::RoomUnknown(_))) => {
                tracing::warn!(
                    order = %order.id,
                    "the room on the engine's disk could not be read, so WINDLET_NODE_MEMBER_DISK_FLOOR cannot be held: the order's image is not pulled"
                );
                return Err(NO_ROOM);
            }
            Ok(Err(e)) => {
                failed(e, "the order's image could not be pulled");
                return Err(IMAGE_UNPULLED);
            }
            Err(PULL_STALLED) => {
                tracing::warn!(
                    order = %order.id,
                    bound_s = self.settings.pull_bound.as_secs(),
                    "the order's image made no progress for WINDLET_NODE_MEMBER_PULL_BOUND: the pull is given up"
                );
                return Err(PULL_STALLED);
            }
            Err(why) => {
                tracing::warn!(
                    order = %order.id,
                    longest_s = self.settings.pull_longest.as_secs(),
                    "the order's image was not pulled within WINDLET_NODE_MEMBER_PULL_LONGEST: the pull is given up"
                );
                return Err(why);
            }
        }
        let on_disk = disk_before
            .zip(self.disk_room_now().await)
            .map_or(0, |(was, is)| was.saturating_sub(is));
        let on_engine = before
            .zip(self.engine_room().await)
            .map_or(0, |(was, is)| was.saturating_sub(is));
        let most = Some(self.settings.image_bound_bytes)
            .filter(|b| *b > 0)
            .unwrap_or(u64::MAX);
        let room = if under_way.alone() && self.live.lock().unwrap().len() <= 1 {
            (on_disk.min(most), on_engine.min(most))
        } else {
            (0, 0)
        };
        self.landed.lock().unwrap().insert(image.0.clone(), room);
        tracing::info!(order = %order.id, image = ?order.image, "the order's image is pulled");
        Ok(image.clone())
    }

    async fn held_within_the_bound(&self, order: &Order, image: &ImageRef) -> Result<(), &'static str> {
        let limits = PullLimits {
            most_bytes: Some(self.settings.image_bound_bytes).filter(|b| *b > 0),
            floor_bytes: None,
        };
        if limits.most_bytes.is_none() {
            return Ok(());
        }
        let unpacked = match tokio::time::timeout(self.tuning.call_bound, self.runtime.unpacked_bytes(image)).await {
            Ok(Ok(unpacked)) => unpacked,
            Ok(Err(e)) => {
                let why = without_device(&e.to_string(), &order.device);
                tracing::warn!(order = %order.id, error = %why, "the engine could not say the size of the order's image it holds");
                return Err(ENGINE_FAILED);
            }
            Err(_) => {
                tracing::warn!(
                    order = %order.id,
                    bound_s = self.tuning.call_bound.as_secs(),
                    "the engine did not say in time the size of the order's image it holds"
                );
                return Err(ENGINE_FAILED);
            }
        };
        match unpacked {
            Some(bytes) if limits.hold_unpacked(image, bytes).is_err() => {
                tracing::warn!(
                    order = %order.id,
                    unpacked_bytes = bytes,
                    bound_bytes = self.settings.image_bound_bytes,
                    "the order's image, which the engine holds, unpacks to more than WINDLET_NODE_MEMBER_IMAGE_BOUND: the order is not run"
                );
                Err(IMAGE_LARGE)
            }
            _ => Ok(()),
        }
    }

    async fn credential(&self, order: &Order, within: Duration) -> Option<RegistryToken> {
        let until = tokio::time::Instant::now() + within;
        loop {
            match self.platform.pull_credential(&order.id).await {
                Credential::Granted(token) => {
                    tracing::info!(order = %order.id, registry = %token.registry(), "the platform gave a pull credential for the order's image");
                    return Some(token);
                }
                Credential::NotNeeded => return None,
                Credential::Unavailable(why) => {
                    let wait = match &why {
                        Sent::Throttled(Some(after)) => (*after).max(self.tuning.retry_after).min(LONGEST_THROTTLE),
                        _ => self.tuning.retry_after,
                    };
                    if !why.again_later() || tokio::time::Instant::now() + wait > until {
                        tracing::warn!(order = %order.id, why = %why, "the platform gave no pull credential for the order's image");
                        return None;
                    }
                    tracing::info!(order = %order.id, why = %why, "the platform could not give the order's pull credential yet: it is asked again");
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }

    async fn resolve(
        &self,
        order: &Order,
        credential: Option<&RegistryToken>,
    ) -> Result<ImageRef, Option<RuntimeError>> {
        let named = ImageRef(order.image.clone());
        let asked = self.runtime.resolve_with(&named, credential);
        match tokio::time::timeout(self.settings.pull_bound, asked).await {
            Ok(Ok(pinned)) => Ok(pinned),
            Ok(Err(e @ RuntimeError::ImageNotFound(_))) if credential.is_none() => {
                let why = without_device(&e.to_string(), &order.device);
                tracing::info!(order = %order.id, error = %why, "the order's registry does not serve its image without a credential: the platform is asked for one");
                Err(Some(e))
            }
            Ok(Err(e)) => {
                let why = without_device(&e.to_string(), &order.device);
                tracing::warn!(order = %order.id, error = %why, "the order's image could not be resolved at its registry: nothing is pulled");
                Err(Some(e))
            }
            Err(_) => {
                tracing::warn!(
                    order = %order.id,
                    bound_s = self.settings.pull_bound.as_secs(),
                    "the order's registry did not answer within WINDLET_NODE_MEMBER_PULL_BOUND: nothing is pulled"
                );
                Err(None)
            }
        }
    }

    async fn downloads(&self, order: &Order, image: &ImageRef) -> Result<bool, &'static str> {
        let mut pulled = self.pulled.lock().await;
        let shared = pulled.values().any(|i| *i == image.0);
        let held = match tokio::time::timeout(self.tuning.call_bound, self.runtime.holds(image)).await {
            Ok(Ok(held)) => held,
            Ok(Err(e)) => {
                let why = without_device(&e.to_string(), &order.device);
                tracing::warn!(order = %order.id, error = %why, "the engine could not say whether it holds the order's image");
                return Err(ENGINE_FAILED);
            }
            Err(_) => {
                tracing::warn!(
                    order = %order.id,
                    bound_s = self.tuning.call_bound.as_secs(),
                    "the engine did not say in time whether it holds the order's image"
                );
                return Err(ENGINE_FAILED);
            }
        };
        tracing::debug!(order = %order.id, held, shared, "whether the engine held the order's image before its pull");
        let left = self.left.lock().unwrap().iter().find(|i| i.image == image.0).cloned();
        if let Some(left) = left.as_ref().filter(|_| held) {
            self.landed
                .lock()
                .unwrap()
                .insert(image.0.clone(), (left.disk_bytes, left.engine_bytes));
        }
        if held && !shared && left.is_none() {
            return Ok(false);
        }
        pulled.insert(order.id.clone(), image.0.clone());
        drop(pulled);
        self.keep(
            Record {
                pulled: true,
                pinned: Some(image.0.clone()),
                ..self.record_of(order, None)
            },
            "it goes on, and its image is left for a next order or removed when its run ends",
        )
        .await;
        if left.is_some() {
            self.take_left(&image.0);
        }
        Ok(!held)
    }

    fn leave(&self, image: LeftImage) {
        {
            let mut left = self.left.lock().unwrap();
            left.retain(|i| i.image != image.image);
            left.push(image);
        }
        self.write_left();
    }

    fn take_left(&self, image: &str) -> Option<LeftImage> {
        let taken = {
            let mut left = self.left.lock().unwrap();
            let at = left.iter().position(|i| i.image == image)?;
            left.remove(at)
        };
        self.left_stuck.lock().unwrap().remove(image);
        self.write_left();
        Some(taken)
    }

    fn write_left(&self) {
        let _one_at_a_time = self.left_writes.lock().unwrap();
        let left = self.left.lock().unwrap().clone();
        if let Err(e) = self.records.leave(&left) {
            tracing::warn!(error = %e, "the images left for a next order could not be written: one left since is not removed after a restart");
        }
    }

    async fn let_go_of_oldest(&self, left_by: u64) -> bool {
        let pulled = self.pulled.lock().await;
        let waiting: Vec<LeftImage> = self
            .left
            .lock()
            .unwrap()
            .iter()
            .filter(|i| i.left_at <= left_by)
            .cloned()
            .collect();
        for oldest in waiting {
            if self.undecided.lock().unwrap().contains(&oldest.image) {
                continue;
            }
            let held_on = self.left_is_held_on(&pulled, &oldest.image);
            if !held_on {
                let gone = ImageRef(oldest.image.clone());
                match tokio::time::timeout(self.tuning.call_bound, self.runtime.remove_image(&gone)).await {
                    Ok(Ok(())) => tracing::info!(image = ?oldest.image, "an image left for a next order is removed"),
                    Ok(Err(_)) => {
                        if self.left_stuck.lock().unwrap().insert(oldest.image.clone()) {
                            tracing::warn!(image = ?oldest.image, "an image left for a next order could not be removed: it is tried again, and the next is tried now");
                        }
                        continue;
                    }
                    Err(_) => {
                        if self.left_stuck.lock().unwrap().insert(oldest.image.clone()) {
                            tracing::warn!(image = ?oldest.image, "the engine did not remove an image left for a next order in time: it is tried again");
                        }
                        return false;
                    }
                }
            }
            self.take_left(&oldest.image);
            if !held_on {
                return true;
            }
        }
        false
    }

    async fn make_room_for_a_pull(&self) {
        let (floor, bound) = (self.settings.disk_floor_bytes, self.settings.image_bound_bytes);
        let wanted = if bound == 0 {
            u64::MAX
        } else {
            floor.saturating_add(bound)
        };
        while self.engine_room().await.is_some_and(|room| room < wanted) {
            if !self.let_go_of_oldest(u64::MAX).await {
                return;
            }
        }
    }

    async fn let_go_of_what_waited_forever(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.settings.readings_every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            self.forget_what_the_engine_lost().await;
            self.try_what_was_stuck_again().await;
            self.let_go_of_what_waited().await;
        }
    }

    fn left_is_held_on(&self, pulled: &HashMap<String, String>, image: &str) -> bool {
        pulled.values().any(|i| i == image)
            || self.undecided.lock().unwrap().contains(image)
            || self.records.kept().iter().any(|i| i == image)
    }

    async fn try_what_was_stuck_again(&self) {
        let pulled = self.pulled.lock().await;
        let stuck: Vec<String> = self.left_stuck.lock().unwrap().iter().cloned().collect();
        for image in stuck {
            if self.left_is_held_on(&pulled, &image) {
                continue;
            }
            let gone = ImageRef(image.clone());
            match tokio::time::timeout(self.tuning.call_bound, self.runtime.remove_image(&gone)).await {
                Ok(Ok(())) => {
                    tracing::info!(?image, "an image left for a next order is removed");
                    self.take_left(&image);
                }
                Ok(Err(_)) => {}
                Err(_) => return,
            }
        }
    }

    async fn forget_what_the_engine_lost(&self) {
        let _pulled = self.pulled.lock().await;
        let left: Vec<String> = self.left.lock().unwrap().iter().map(|i| i.image.clone()).collect();
        for image in left {
            if self.records.kept().contains(&image) {
                tracing::info!(?image, "an image left for a next order is now a runtime the node keeps");
                self.take_left(&image);
                continue;
            }
            let asked = ImageRef(image.clone());
            match tokio::time::timeout(self.tuning.call_bound, self.runtime.holds(&asked)).await {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => {
                    tracing::info!(?image, "an image left for a next order is no longer on the engine");
                    self.take_left(&image);
                }
                Ok(Err(_)) | Err(_) => return,
            }
        }
    }

    async fn let_go_of_what_waited(&self) {
        let left_by = now_unix().saturating_sub(self.settings.images_kept_for.as_secs());
        while self.let_go_of_oldest(left_by).await {}
        let floor = self.settings.disk_floor_bytes;
        while !self.left.lock().unwrap().is_empty() && self.engine_room().await.is_some_and(|room| room < floor) {
            if !self.let_go_of_oldest(u64::MAX).await {
                return;
            }
        }
    }

    async fn disk_room_now(&self) -> Option<u64> {
        let runtime = self.runtime.clone();
        tokio::time::timeout(
            self.tuning.call_bound,
            tokio::task::spawn_blocking(move || runtime.disk_room()),
        )
        .await
        .ok()?
        .ok()?
        .map(|(free, _)| free)
    }

    async fn room_for(&self, order: &Order) -> Result<(), &'static str> {
        let floor = self.settings.disk_floor_bytes;
        if floor == 0 {
            return Ok(());
        }
        match tokio::time::timeout(self.tuning.call_bound, self.runtime.image_room()).await {
            Ok(Some(free)) if free >= floor => Ok(()),
            Ok(Some(_)) => {
                let _ = tokio::time::timeout(self.tuning.call_bound, self.runtime.let_go_of_pulls_given_up()).await;
                match self.engine_room().await {
                    Some(free) if free >= floor => Ok(()),
                    Some(free) => {
                        tracing::warn!(
                            order = %order.id,
                            free_bytes = free,
                            floor_bytes = floor,
                            "the engine's disk has less free than WINDLET_NODE_MEMBER_DISK_FLOOR, with what pulls given up left let go of: the order's image is not pulled"
                        );
                        Err(NO_ROOM)
                    }
                    None => {
                        tracing::warn!(
                            order = %order.id,
                            "the engine did not say in time how much room its disk has: the order's image is not pulled"
                        );
                        Err(NO_ROOM)
                    }
                }
            }
            Ok(None) | Err(_) => {
                tracing::warn!(
                    order = %order.id,
                    "the engine did not say in time how much room its disk has: the order's image is not pulled"
                );
                Err(NO_ROOM)
            }
        }
    }

    async fn release(&self, order: &str) {
        let mut pulled = self.pulled.lock().await;
        let Some(image) = pulled.remove(order) else {
            return;
        };
        if pulled.values().any(|i| *i == image) {
            return;
        }
        if self.records.kept().contains(&image) {
            return tracing::info!(%order, ?image, "the order's image is a runtime the node keeps: it stays on the engine");
        }
        let landed = self.landed.lock().unwrap().remove(&image);
        if let Some((disk_bytes, engine_bytes)) = landed.filter(|_| !self.settings.images_kept_for.is_zero()) {
            self.leave(LeftImage {
                image: image.clone(),
                left_at: now_unix(),
                disk_bytes,
                engine_bytes,
            });
            return tracing::info!(%order, ?image, "the order's image stays on the engine for a next order, until its room is needed or it has waited WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR");
        }
        let gone = ImageRef(image.clone());
        match tokio::time::timeout(self.tuning.call_bound, self.runtime.remove_image(&gone)).await {
            Ok(Ok(())) => tracing::info!(%order, ?image, "the order's image is removed"),
            Ok(Err(e)) => {
                tracing::warn!(%order, ?image, error = %e, "the order's image could not be removed: it is left on the engine")
            }
            Err(_) => tracing::warn!(
                %order,
                ?image,
                bound_s = self.tuning.call_bound.as_secs(),
                "the engine did not remove the order's image in time: it is left on the engine"
            ),
        }
    }

    fn stopped_unstarted(&self, order: &Order, stop: Option<Stop>) -> End {
        match stop {
            Some(Stop::Asked(reason)) => {
                tracing::info!(order = %order.id, "the order was stopped before its container started");
                tell("JobStopped", json!({ "reason": reason }))
            }
            Some(Stop::NodeStopping) => tell("JobFailed", json!({ "image": order.image, "reason": NODE_STOPPED })),
            Some(Stop::Ended(_)) | None => End::Quiet,
        }
    }

    async fn stop_started(&self, order: &Order, container: &ContainerId, stop: Option<Stop>) -> End {
        self.halt_for_good(&order.id, &order.device, container).await;
        tracing::info!(order = %order.id, "the order's container is stopped");
        match stop {
            Some(Stop::Asked(reason)) => tell("JobStopped", json!({ "reason": reason })),
            Some(Stop::NodeStopping) => tell("JobFailed", json!({ "reason": NODE_STOPPED })),
            Some(Stop::Ended(_)) | None => End::Quiet,
        }
    }

    async fn ended(
        &self,
        order: &Order,
        container: &ContainerId,
        event: Result<Event, broadcast::error::RecvError>,
    ) -> Option<End> {
        match event {
            Ok(Event::Exited { id, code, .. }) if id == *container => {
                tracing::info!(order = %order.id, exit_code = code, "the order's container exited");
                Some(tell("JobFinished", json!({ "exit_code": code })))
            }
            Ok(Event::OutOfMemory { id }) if id == *container => {
                tracing::info!(order = %order.id, "the order's container ran out of host memory");
                self.halt_for_good(&order.id, &order.device, container).await;
                let ceiling = order.host_memory;
                Some(failed_with_output(
                    order,
                    json!({
                        "reason": format!("out of host memory: this job holds {} of host memory at most on this node, its size's, device memory apart", gib(ceiling)),
                        "host_memory_bytes": ceiling,
                        "fix": "hold less in host memory (fewer loader workers, smaller batches, weights streamed to the device)",
                    }),
                ))
            }
            Ok(Event::Failed { id, reason }) if id == *container => {
                let reason = without_device(&reason, &order.device);
                tracing::info!(order = %order.id, ?reason, "the order's container failed");
                Some(failed_with_output(order, json!({ "reason": CONTAINER_FAILED })))
            }
            Ok(_) => None,
            Err(broadcast::error::RecvError::Lagged(_)) => match self.runtime.running().await {
                Ok(running) if !running.contains(container) => Some(failed_with_output(
                    order,
                    json!({ "reason": "its container ended while the container engine's events were missed: how it ended is not known" }),
                )),
                _ => None,
            },
            Err(broadcast::error::RecvError::Closed) => {
                self.halt_for_good(&order.id, &order.device, container).await;
                Some(tell(
                    "JobFailed",
                    json!({ "reason": "the container engine stopped telling what its containers do: the job was stopped" }),
                ))
            }
        }
    }
}

fn refusal_of(body: &str) -> String {
    let said = serde_json::from_str::<Value>(body).ok();
    let message = said.as_ref().and_then(|b| b["error"]["message"].as_str());
    format!("not stored yet: {}", message.unwrap_or("the platform refused it"))
        .chars()
        .take(500)
        .collect()
}

fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub fn without_device(text: &str, device: &str) -> String {
    match device.is_empty() {
        true => text.to_string(),
        false => text
            .replace(&format!("device {device}"), "the device")
            .replace(device, "the device"),
    }
}

pub fn boxed(c: &Confinement) -> String {
    let mut parts = vec![match c.network {
        Network::None => "no network".to_string(),
        Network::Default => "the engine's network".to_string(),
        Network::Closed(_) => "a closed network, to its door alone".to_string(),
        Network::Door { .. } => "the engine's network and its order's closed one".to_string(),
    }];
    if c.read_only_root {
        parts.push("a read-only root".into());
    }
    if c.drop_capabilities {
        parts.push("every capability dropped".into());
    }
    if c.no_new_privileges {
        parts.push("no new privileges".into());
    }
    if let Some(p) = c.pids {
        parts.push(format!("{p} processes at most"));
    }
    if let Some(m) = c.memory_bytes {
        parts.push(format!(
            "{} of host memory shared by its jobs, each held to its order's floor",
            gib(m)
        ));
    }
    if let Some(n) = c.cpus {
        parts.push(format!("{n} cores at most"));
    }
    if let Some(n) = c.open_files {
        parts.push(format!("{n} open files at most"));
    }
    if let Some(u) = c.user {
        parts.push(format!("run as uid {}:{} with /tmp as its home", u.uid, u.gid));
    }
    parts.join(", ")
}
