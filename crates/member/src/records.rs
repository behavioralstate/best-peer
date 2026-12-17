use std::fs::File;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeftImage {
    pub image: String,
    pub left_at: u64,
    pub disk_bytes: u64,
    pub engine_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub node: String,
    pub account_sha256: String,
    pub order: String,
    pub container: Option<String>,
    pub device: String,
    pub image: String,
    #[serde(default)]
    pub pulled: bool,
    #[serde(default)]
    pub pinned: Option<String>,
    #[serde(default)]
    pub host_memory_bytes: Option<u64>,
    #[serde(default)]
    pub disk_bytes: Option<u64>,
    #[serde(default)]
    pub uploading_since: Option<u64>,
    #[serde(default)]
    pub end_fact: Option<serde_json::Value>,
    #[serde(default)]
    pub removing: bool,
    #[serde(default)]
    pub network: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Found {
    pub mine: Vec<Record>,
    pub others: usize,
    pub broken: Vec<String>,
    pub partial: Vec<String>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Tidied {
    pub removed: usize,
    pub moved: usize,
}

pub type Hook = std::sync::Arc<dyn Fn() + Send + Sync>;
pub type WriteHook = std::sync::Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>;

pub struct Records {
    dir: PathBuf,
    node: String,
    account_sha256: String,
    before_find: std::sync::Mutex<Option<Hook>>,
    before_tidy: std::sync::Mutex<Option<Hook>>,
    before_rename: std::sync::Mutex<Option<WriteHook>>,
    _lock: File,
}

const NAME_MAX: usize = 255;

pub fn account_sha256(account: &str) -> String {
    sha256_hex(account.as_bytes())
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn plain(order: &str) -> bool {
    !order.is_empty() && order.len() <= 128 && order.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn remove_if_there(path: &Path) -> std::io::Result<bool> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

impl Records {
    pub fn open(data: &Path, node: &str, account: &str) -> Result<Self, String> {
        own_dir(data)?;
        let dir = data.join("runs");
        own_dir(&dir)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(data.join("lock"))
            .map_err(|e| {
                format!(
                    "WINDLET_NODE_MEMBER_DATA: the node cannot make its lock in {}: {e}",
                    data.display()
                )
            })?;
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive).map_err(|_| {
            format!(
                "WINDLET_NODE_MEMBER_DATA: {} is held by another windlet-node-member running on this host: stop it, or give this one a directory of its own",
                data.display()
            )
        })?;
        Ok(Self {
            dir,
            node: node.to_string(),
            account_sha256: account_sha256(account),
            before_find: std::sync::Mutex::new(None),
            before_tidy: std::sync::Mutex::new(None),
            before_rename: std::sync::Mutex::new(None),
            _lock: lock,
        })
    }

    pub fn record(&self, order: &str, container: Option<&str>, device: &str, image: &str) -> Record {
        Record {
            node: self.node.clone(),
            account_sha256: self.account_sha256.clone(),
            order: order.to_string(),
            container: container.map(str::to_string),
            device: device.to_string(),
            image: image.to_string(),
            pulled: false,
            pinned: None,
            host_memory_bytes: None,
            disk_bytes: None,
            uploading_since: None,
            end_fact: None,
            removing: false,
            network: false,
        }
    }

    fn file(&self, order: &str) -> PathBuf {
        let name = match plain(order) {
            true => order.to_string(),
            false => sha256_hex(order.as_bytes()),
        };
        self.dir.join(format!("{name}.json"))
    }

    fn earlier_file(&self, order: &str) -> Option<PathBuf> {
        if plain(order) {
            return None;
        }
        let name = format!("{}.json", hex(order.as_bytes()));
        (name.len() <= NAME_MAX).then(|| self.dir.join(name))
    }

    pub fn write(&self, record: &Record) -> std::io::Result<()> {
        self.write_named(record)?;
        if let Some(earlier) = self.earlier_file(&record.order) {
            remove_if_there(&earlier)?;
        }
        sync_dir(&self.dir)
    }

    fn write_named(&self, record: &Record) -> std::io::Result<()> {
        let file = self.file(&record.order);
        let partial = file.with_extension(format!("json.{}.partial", uuid::Uuid::new_v4().simple()));
        let mut f = File::create(&partial)?;
        let hook = self.before_rename.lock().unwrap().clone();
        let written = (|| {
            f.write_all(serde_json::to_string(record)?.as_bytes())?;
            f.sync_all()?;
            if let Some(hook) = hook {
                hook()?;
            }
            std::fs::rename(&partial, &file)
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&partial);
        }
        written
    }

    fn kept_file(&self) -> PathBuf {
        self.dir.parent().unwrap_or(&self.dir).join("kept.json")
    }

    pub fn kept(&self) -> Vec<String> {
        std::fs::read(self.kept_file())
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }

    pub fn keep(&self, images: &[String]) -> std::io::Result<()> {
        let file = self.kept_file();
        let partial = file.with_extension(format!("json.{}.partial", uuid::Uuid::new_v4().simple()));
        let written = (|| {
            let mut f = File::create(&partial)?;
            f.write_all(serde_json::to_string(images)?.as_bytes())?;
            f.sync_all()?;
            std::fs::rename(&partial, &file)
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&partial);
        }
        written?;
        sync_dir(file.parent().unwrap_or(&self.dir))
    }

    fn left_file(&self) -> PathBuf {
        self.dir.parent().unwrap_or(&self.dir).join("left.json")
    }

    pub fn left(&self) -> Vec<LeftImage> {
        let read = match std::fs::read(self.left_file()) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            read => read.ok().and_then(|bytes| serde_json::from_slice(&bytes).ok()),
        };
        read.unwrap_or_else(|| {
            tracing::warn!(
                "left.json cannot be read: the images it named stay on the engine until its owner removes them"
            );
            Vec::new()
        })
    }

    pub fn leave(&self, images: &[LeftImage]) -> std::io::Result<()> {
        let file = self.left_file();
        let partial = file.with_extension(format!("json.{}.partial", uuid::Uuid::new_v4().simple()));
        let written = (|| {
            let mut f = File::create(&partial)?;
            f.write_all(serde_json::to_string(images)?.as_bytes())?;
            f.sync_all()?;
            std::fs::rename(&partial, &file)
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&partial);
        }
        written?;
        sync_dir(file.parent().unwrap_or(&self.dir))
    }

    pub fn before_rename(&self, hook: WriteHook) {
        *self.before_rename.lock().unwrap() = Some(hook);
    }

    pub fn before_tidy(&self, hook: Hook) {
        *self.before_tidy.lock().unwrap() = Some(hook);
    }

    pub fn remove(&self, order: &str) -> std::io::Result<()> {
        let mut removed = remove_if_there(&self.file(order))?;
        if let Some(earlier) = self.earlier_file(order) {
            removed |= remove_if_there(&earlier)?;
        }
        match removed {
            true => sync_dir(&self.dir),
            false => Ok(()),
        }
    }

    pub fn mark_removing(&self, order: &str) -> std::io::Result<()> {
        match read_record(&self.file(order)) {
            Some(record) => self.write(&Record {
                removing: true,
                ..record
            }),
            None => Ok(()),
        }
    }

    pub fn settle(&self, order: &str) -> std::io::Result<bool> {
        match read_record(&self.file(order)) {
            Some(r) if r.uploading_since.is_some() => Ok(false),
            _ => self.remove(order).map(|()| true),
        }
    }

    pub fn before_find(&self, hook: Hook) {
        *self.before_find.lock().unwrap() = Some(hook);
    }

    pub fn find(&self) -> Result<Found, String> {
        let hook = self.before_find.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
        let entries = std::fs::read_dir(&self.dir).map_err(|e| format!("{}: {e}", self.dir.display()))?;
        let mut found = Found::default();
        let mut mine = std::collections::HashMap::<String, (bool, Record)>::new();
        for entry in entries.flatten() {
            let regular = entry.file_type().is_ok_and(|t| t.is_file());
            let name = entry.file_name().to_string_lossy().to_string();
            if !regular {
                continue;
            }
            if name.ends_with(".partial") {
                found.partial.push(name);
                continue;
            }
            if !name.ends_with(".json") {
                continue;
            }
            match read_record(&entry.path()) {
                Some(r) if r.node == self.node && r.account_sha256 == self.account_sha256 => {
                    let current = entry.path() == self.file(&r.order);
                    match mine.get(&r.order) {
                        Some((true, _)) => {}
                        Some((false, _)) if !current => {}
                        _ => {
                            mine.insert(r.order.clone(), (current, r));
                        }
                    }
                }
                Some(_) => found.others += 1,
                None => found.broken.push(name),
            }
        }
        found.mine = mine.into_values().map(|(_, r)| r).collect();
        found.mine.sort_by(|a, b| a.order.cmp(&b.order));
        found.broken.sort();
        found.partial.sort();
        Ok(found)
    }

    pub fn tidy(&self, found: &Found) -> Tidied {
        let hook = self.before_tidy.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
        let mut tidied = Tidied::default();
        for name in &found.partial {
            if std::fs::remove_file(self.dir.join(name)).is_ok() {
                tidied.removed += 1;
            }
        }
        let broken = self.dir.join("broken");
        for name in &found.broken {
            let path = self.dir.join(name);
            if read_record(&path).is_some() {
                continue;
            }
            let moved = std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&broken)
                .and_then(|()| std::fs::rename(&path, broken.join(name)));
            if moved.is_ok() {
                tidied.moved += 1;
            }
        }
        let _ = sync_dir(&self.dir);
        tidied
    }
}

fn read_record(path: &Path) -> Option<Record> {
    std::fs::read(path)
        .ok()
        .and_then(|b| serde_json::from_slice::<Record>(&b).ok())
}

pub(crate) fn own_dir(dir: &Path) -> Result<(), String> {
    let named = match std::fs::symlink_metadata(dir) {
        Ok(m) if m.file_type().is_symlink() => match std::fs::canonicalize(dir) {
            Ok(target) => format!("{} (a link to {})", dir.display(), target.display()),
            Err(_) => format!("{} (a link)", dir.display()),
        },
        _ => dir.display().to_string(),
    };
    match std::fs::metadata(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(|e| format!("WINDLET_NODE_MEMBER_DATA: the node cannot make {}: {e}", dir.display())),
        Err(e) => Err(format!("WINDLET_NODE_MEMBER_DATA: {named} cannot be read: {e}")),
        Ok(m) if !m.is_dir() => Err(format!(
            "WINDLET_NODE_MEMBER_DATA: {named} is not a directory: name a directory of the node's own"
        )),
        Ok(m) if m.uid() != rustix::process::geteuid().as_raw() => Err(format!(
            "WINDLET_NODE_MEMBER_DATA: {named} belongs to another user: name a directory of the node's own"
        )),
        Ok(m) if m.mode() & 0o777 != 0o700 => Err(format!(
            "WINDLET_NODE_MEMBER_DATA: {named} is mode {:o}, not 0700: others could read or change the node's records; chmod 700 it, or name another",
            m.mode() & 0o777
        )),
        Ok(_) => Ok(()),
    }
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn data() -> PathBuf {
        std::env::temp_dir().join(format!("windlet-node-member-records-{}", uuid::Uuid::new_v4()))
    }

    #[test]
    fn a_record_is_kept_until_removed_in_a_directory_only_the_host_reads() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        for dir in [data.clone(), data.join("runs")] {
            assert_eq!(std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777, 0o700);
        }
        let r = records.record("order-1", Some("c-1"), "GPU-test-0", "busybox");
        assert_eq!(r.account_sha256, account_sha256("account-1"));
        assert_eq!(r.account_sha256.len(), 64);
        records.write(&r).unwrap();
        let kept = std::fs::read_to_string(data.join("runs/order-1.json")).unwrap();
        assert!(
            !kept.contains("account-1"),
            "the account is never written, only its hash"
        );
        assert_eq!(records.find().unwrap().mine, vec![r]);
        records.remove("order-1").unwrap();
        records.remove("order-1").unwrap();
        assert_eq!(records.find().unwrap(), Found::default());
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn a_write_that_fails_after_its_file_was_made_leaves_no_half_written_file() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        records.before_rename(std::sync::Arc::new(|| Err(std::io::Error::other("the disk is full"))));
        for _ in 0..3 {
            let failed = records.write(&records.record("order-1", None, "d", "i"));
            assert_eq!(failed.unwrap_err().to_string(), "the disk is full");
        }
        assert_eq!(
            std::fs::read_dir(data.join("runs")).unwrap().count(),
            0,
            "no .partial is left behind, however many writes fail"
        );
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn an_order_id_never_names_a_file_outside_the_runs_directory() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        let r = records.record("../../escape", None, "d", "i");
        records.write(&r).unwrap();
        assert_eq!(std::fs::read_dir(data.join("runs")).unwrap().count(), 1);
        assert_eq!(records.find().unwrap().mine, vec![r]);
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn any_order_id_up_to_255_bytes_names_a_file_that_fits_and_is_found_and_removed() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        let ids = [
            "ö".repeat(127) + "x",
            "o.".repeat(127) + "o",
            "a".repeat(255),
            "a".repeat(128),
            "a".repeat(129),
        ];
        for id in &ids {
            assert!(id.len() <= 255);
            let r = records.record(id, None, "d", "i");
            records.write(&r).unwrap();
            let names: Vec<String> = std::fs::read_dir(data.join("runs"))
                .unwrap()
                .flatten()
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect();
            assert_eq!(names.len(), 1, "{names:?}");
            assert!(names[0].len() <= NAME_MAX, "{}", names[0]);
            assert_eq!(records.find().unwrap().mine, vec![r]);
            records.remove(id).unwrap();
            assert_eq!(records.find().unwrap(), Found::default());
        }
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn a_record_named_the_earlier_way_is_found_moved_to_its_name_when_written_and_removed() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        let id = "order/1";
        let earlier = data.join(format!("runs/{}.json", hex(id.as_bytes())));
        let r = records.record(id, None, "d", "i");
        std::fs::write(&earlier, serde_json::to_string(&r).unwrap()).unwrap();
        assert_eq!(records.find().unwrap().mine, vec![r.clone()]);
        let given = Record {
            container: Some("c-1".into()),
            ..r.clone()
        };
        records.write(&given).unwrap();
        assert!(!earlier.exists());
        assert_eq!(records.find().unwrap().mine, vec![given.clone()]);
        std::fs::write(&earlier, serde_json::to_string(&r).unwrap()).unwrap();
        assert_eq!(
            records.find().unwrap().mine,
            vec![given],
            "the record under its current name is the one read"
        );
        records.remove(id).unwrap();
        assert!(!earlier.exists());
        assert_eq!(records.find().unwrap(), Found::default());
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn only_this_nodes_records_are_found_and_others_are_counted_and_left() {
        let data = data();
        let mine = Records::open(&data, "lab-a", "account-1").unwrap();
        let theirs = Record {
            node: "lab-b".into(),
            ..mine.record("order-2", None, "d", "i")
        };
        let other_account = Record {
            account_sha256: account_sha256("account-2"),
            ..mine.record("order-3", None, "d", "i")
        };
        mine.write(&theirs).unwrap();
        mine.write(&other_account).unwrap();
        mine.write(&mine.record("order-1", None, "d", "i")).unwrap();
        let found = mine.find().unwrap();
        assert_eq!(
            found.mine.iter().map(|r| r.order.as_str()).collect::<Vec<_>>(),
            ["order-1"]
        );
        assert_eq!(found.others, 2);
        assert!(data.join("runs/order-2.json").is_file() && data.join("runs/order-3.json").is_file());
        drop(mine);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn finding_changes_nothing_and_tidying_moves_aside_what_does_not_read_and_removes_what_was_half_written() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        std::fs::write(data.join("runs/broken-record.json"), "{").unwrap();
        std::fs::write(data.join("runs/order-9.json.1234.partial"), "{\"node\"").unwrap();
        let found = records.find().unwrap();
        assert_eq!(found.broken, vec!["broken-record.json"]);
        assert_eq!(found.partial, vec!["order-9.json.1234.partial"]);
        assert!(data.join("runs/broken-record.json").is_file(), "a read changes nothing");
        assert!(data.join("runs/order-9.json.1234.partial").is_file());
        assert_eq!(records.find().unwrap(), found);
        assert_eq!(records.tidy(&found), Tidied { removed: 1, moved: 1 });
        assert!(data.join("runs/broken/broken-record.json").is_file());
        assert!(!data.join("runs/order-9.json.1234.partial").exists());
        assert_eq!(
            records.find().unwrap(),
            Found::default(),
            "told once, not at every start"
        );
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn tidying_moves_nothing_that_reads_by_then_and_only_the_half_written_files_it_was_given() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        std::fs::write(data.join("runs/order-1.json"), "{").unwrap();
        let found = records.find().unwrap();
        let fresh = records.record("order-1", None, "d", "i");
        records.write(&fresh).unwrap();
        std::fs::write(data.join("runs/order-2.json.later.partial"), "").unwrap();
        assert_eq!(records.tidy(&found), Tidied::default());
        assert_eq!(records.find().unwrap().mine, vec![fresh]);
        assert!(data.join("runs/order-2.json.later.partial").exists());
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn only_regular_files_are_read() {
        let data = data();
        let records = Records::open(&data, "lab-a", "account-1").unwrap();
        let outside = data.join("outside.json");
        std::fs::write(
            &outside,
            serde_json::to_string(&records.record("order-1", None, "d", "i")).unwrap(),
        )
        .unwrap();
        std::os::unix::fs::symlink(&outside, data.join("runs/linked.json")).unwrap();
        std::fs::create_dir(data.join("runs/a-dir.json")).unwrap();
        assert_eq!(records.find().unwrap(), Found::default());
        drop(records);
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn a_directory_another_process_holds_is_refused_naming_member_data() {
        let data = data();
        let first = Records::open(&data, "lab-a", "account-1").unwrap();
        let why = Records::open(&data, "lab-b", "account-1").err().unwrap();
        assert!(
            why.starts_with("WINDLET_NODE_MEMBER_DATA") && why.contains("another windlet-node-member"),
            "{why}"
        );
        drop(first);
        assert!(
            Records::open(&data, "lab-b", "account-1").is_ok(),
            "the lock goes with the process"
        );
        let _ = std::fs::remove_dir_all(data);
    }

    #[test]
    fn a_member_data_that_links_to_a_directory_is_followed_and_its_target_named_when_refused() {
        if rustix::process::geteuid().is_root() {
            eprintln!("skipped: the effective user is root, whom file modes do not hold back");
            return;
        }
        let target = data();
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = data();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(Records::open(&link, "lab-a", "account-1").is_ok());
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let why = Records::open(&link, "lab-a", "account-1").err().unwrap();
        assert!(
            why.contains("a link to") && why.contains(&target.display().to_string()),
            "{why}"
        );
        let _ = std::fs::remove_file(link);
        let _ = std::fs::remove_dir_all(target);
    }

    #[test]
    fn an_existing_directory_is_never_changed_and_must_be_the_nodes_own_and_0700() {
        if rustix::process::geteuid().is_root() {
            eprintln!("skipped: the effective user is root, whom file modes do not hold back");
            return;
        }
        let data = data();
        std::fs::create_dir_all(&data).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755)).unwrap();
        let why = Records::open(&data, "lab-a", "account-1").err().unwrap();
        assert!(
            why.starts_with("WINDLET_NODE_MEMBER_DATA") && why.contains("755"),
            "{why}"
        );
        assert_eq!(
            std::fs::metadata(&data).unwrap().permissions().mode() & 0o777,
            0o755,
            "left as it was"
        );
        let file = data.join("a-file");
        std::fs::write(&file, "").unwrap();
        assert!(Records::open(&file, "lab-a", "account-1")
            .err()
            .unwrap()
            .contains("not a directory"));
        let not_mine = Path::new("/");
        assert!(Records::open(not_mine, "lab-a", "account-1")
            .err()
            .unwrap()
            .contains("another user"));
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(Records::open(&data, "lab-a", "account-1").is_ok());
        let _ = std::fs::remove_dir_all(data);
    }
}
