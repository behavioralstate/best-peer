use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use crate::busy::{parse_duration, thresholds, Thresholds};
use crate::settable::{self, SETTABLE};

pub const DEFAULT_READINGS_SECONDS: u64 = 5;
pub const MOST_READINGS_SECONDS: u64 = 60;
pub const DEFAULT_JOB_MEMORY: u64 = 4 << 30;
pub const DEFAULT_DISK_FLOOR: u64 = 50 << 30;
pub const DEFAULT_IMAGE_BOUND: u64 = 25 << 30;
pub const DEFAULT_JOB_PIDS: u64 = 4096;
pub const DEFAULT_DISK_HELPER: &str = "/run/windlet-node-disk.sock";
pub const DEFAULT_JOB_FILES: u64 = 65536;
pub const LEAST_JOB_MEMORY: u64 = 1 << 30;
pub const SMALLEST_FLOOR: u64 = 16 << 30;
pub const HOST_KEEPS: u64 = 8 << 30;
pub const DEFAULT_PULL_BOUND: Duration = Duration::from_secs(15 * 60);
pub const DEFAULT_PULL_LONGEST: Duration = Duration::from_secs(6 * 3600);
pub const DEFAULT_IMAGES_KEPT_FOR: Duration = Duration::from_secs(7 * 24 * 3600);
const NEVER_KEPT: [&str; 3] = [
    "WINDLET_NODE_MEMBER_NODE_KEY",
    "WINDLET_NODE_MEMBER_ONBOARDING_TOKEN",
    crate::own_store::STORE_SECRET,
];

#[derive(Clone)]
pub struct Key(String);

impl Key {
    pub fn new(key: impl Into<String>) -> Self {
        Key(key.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Key(not shown)")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cleartext {
    Loopback,
    Vpn,
}

impl Cleartext {
    pub fn parse(text: Option<&str>) -> Result<Self, String> {
        match text.map(str::trim) {
            None | Some("") => Ok(Cleartext::Loopback),
            Some("vpn") => Ok(Cleartext::Vpn),
            Some(t) => Err(format!(
                "WINDLET_NODE_MEMBER_CLEARTEXT must be vpn, when a VPN already encrypts every hop to the platform, or unset, not {t:?}"
            )),
        }
    }

    pub fn allows(self, url: &str) -> bool {
        let Ok(parsed) = reqwest::Url::parse(url) else {
            return false;
        };
        match parsed.scheme() {
            "https" => true,
            "http" => self == Cleartext::Vpn || parsed.host_str().is_some_and(is_loopback),
            _ => false,
        }
    }
}

pub fn is_loopback(host: &str) -> bool {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    bare.eq_ignore_ascii_case("localhost")
        || bare
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.to_canonical().is_loopback())
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub url: String,
    pub account: String,
    pub node: String,
    pub key: Key,
    pub onboarding: Option<Key>,
    pub readings_every: Duration,
    pub job_memory_bytes: u64,
    pub job_pids: u64,
    pub job_files: u64,
    pub image_bound_bytes: u64,
    pub job_network: bool,
    pub cpus: u32,
    pub disk_floor_bytes: u64,
    pub pull_bound: Duration,
    pub pull_longest: Duration,
    pub images_kept_for: Duration,
    pub busy: Option<Thresholds>,
    pub log_bound_bytes: u64,
    pub registries: Option<Vec<String>>,
    pub door_registry: Option<String>,
    pub own_store: Option<crate::own_store::OwnStore>,
    store_secret: Option<Key>,
    pub runtimes: bool,
    pub update_check: bool,
    pub upgrades_manual: bool,
    pub releases: Option<String>,
    pub disk_helper: std::path::PathBuf,
    pub data: std::path::PathBuf,
    pub cleartext: Cleartext,
    pub build: Option<String>,
    pub smallest_size_set: bool,
    pub pinned: Vec<String>,
    pub applied: settable::Values,
    machine: BTreeMap<String, String>,
}

impl Settings {
    pub fn from_env() -> Result<Self, String> {
        Self::with_saved(|name| std::env::var(name).ok())
    }

    pub fn with_saved(env: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let machine = Self::read(env)?;
        let saved = match settable::load(&machine.data, |name| machine.platform_sets(name)) {
            Ok(saved) if saved.is_empty() => return Ok(machine),
            Ok(saved) => saved,
            Err(why) => {
                tracing::warn!(why = %why, "settings.json in WINDLET_NODE_MEMBER_DATA cannot be used: the node starts from its env alone");
                return Ok(machine);
            }
        };
        let saved: settable::Values = saved
            .into_iter()
            .filter(|(name, value)| {
                let one = settable::Values::from([(name.clone(), value.clone())]);
                let Ok(read) = machine.overlaid(&one) else {
                    return true;
                };
                match settable::within_the_machine(name, value, &read, &machine, &machine) {
                    Ok(()) => true,
                    Err(why) => {
                        tracing::warn!(setting = %name, why = %why, "a value in settings.json loosens what the machine's env sets: the node starts on the env's");
                        false
                    }
                }
            })
            .collect();
        match machine.overlaid(&saved) {
            Ok(settings) => Ok(settings),
            Err(why) => {
                tracing::warn!(why = %why, "a value in settings.json in WINDLET_NODE_MEMBER_DATA does not read: the node starts from its env alone");
                Ok(machine)
            }
        }
    }

    pub fn read(var: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let machine = std::cell::RefCell::new(BTreeMap::new());
        let mut settings = Self::parse(|name: &str| {
            let value = var(name);
            if let Some(value) = value.as_ref().filter(|_| !NEVER_KEPT.contains(&name)) {
                machine.borrow_mut().insert(name.to_string(), value.clone());
            }
            value
        })?;
        settings.machine = machine.into_inner();
        Ok(settings)
    }

    pub fn machine_sets(&self, name: &str) -> bool {
        self.machine.contains_key(name)
    }

    pub fn platform_sets(&self, name: &str) -> bool {
        SETTABLE.contains(&name) && !self.pinned.iter().any(|pinned| pinned == name)
    }

    pub fn overlaid(&self, over: &settable::Values) -> Result<Self, String> {
        let mut settings = Self::parse(|name: &str| match name {
            "WINDLET_NODE_MEMBER_NODE_KEY" => Some(self.key.expose().to_string()),
            crate::own_store::STORE_SECRET => self.store_secret.as_ref().map(|k| k.expose().to_string()),
            _ => over
                .get(name)
                .filter(|_| self.platform_sets(name))
                .or_else(|| self.machine.get(name))
                .cloned(),
        })?;
        settings.onboarding = self.onboarding.clone();
        settings.machine = self.machine.clone();
        settings.applied = over.clone();
        Ok(settings)
    }

    fn parse(var: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let set = |name: &str| var(name).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let needed = |name: &str, what: &str| set(name).ok_or_else(|| format!("{name} is not set: {what}"));
        let cleartext = Cleartext::parse(var("WINDLET_NODE_MEMBER_CLEARTEXT").as_deref())?;
        let url = needed(
            "WINDLET_NODE_MEMBER_DOOR",
            "the address of the door the node joins, as https://door.example",
        )?
        .trim_end_matches('/')
        .to_string();
        if !url.starts_with("https://") && !url.starts_with("http://") {
            return Err(format!(
                "WINDLET_NODE_MEMBER_DOOR={url:?} is not the platform's address: write it as https://, or http:// on this machine's loopback"
            ));
        }
        if !cleartext.allows(&url) {
            return Err(format!(
                "WINDLET_NODE_MEMBER_DOOR={url:?} is cleartext off loopback, and the node's key would travel unencrypted: name the platform by its https:// address, or set WINDLET_NODE_MEMBER_CLEARTEXT=vpn when a VPN carries it"
            ));
        }
        let account = needed(
            "WINDLET_NODE_MEMBER_ACCOUNT",
            "the id of the account the node was registered on, as the site shows it",
        )?;
        if account.contains(['/', '?', '#']) || account.chars().any(char::is_whitespace) {
            return Err("WINDLET_NODE_MEMBER_ACCOUNT is not an account id: copy it as the site shows it".into());
        }
        let node = needed(
            "WINDLET_NODE_MEMBER_NODE",
            "the node's name as it was registered on the site",
        )?;
        if !node_name(&node) {
            return Err(format!(
                "WINDLET_NODE_MEMBER_NODE={node:?} is not a node's name: lower-case letters, digits and hyphens, starting with a letter or digit, 64 at most, as it was registered"
            ));
        }
        let (given, onboarding) = match (set("WINDLET_NODE_MEMBER_NODE_KEY"), set("WINDLET_NODE_MEMBER_ONBOARDING_TOKEN")) {
            (Some(_), Some(_)) => return Err(
                "WINDLET_NODE_MEMBER_NODE_KEY and WINDLET_NODE_MEMBER_ONBOARDING_TOKEN are both set: a node registered on the site runs on the key the site showed, a node the administrator onboarded on its startup script's token; set one"
                    .into(),
            ),
            (Some(key), None) => {
                if reqwest::header::HeaderValue::from_str(&key).is_err() {
                    return Err(crate::platform::KEY_UNSENDABLE.into());
                }
                (Some(Key::new(key)), None)
            }
            (None, Some(token)) => (None, Some(Key::new(token))),
            (None, None) => return Err(
                "WINDLET_NODE_MEMBER_NODE_KEY is not set: the key the site showed once when the node was registered, or WINDLET_NODE_MEMBER_ONBOARDING_TOKEN, as the administrator's startup script sets it"
                    .into(),
            ),
        };
        let readings_every = match set("WINDLET_NODE_MEMBER_READINGS_SECONDS") {
            None => Duration::from_secs(DEFAULT_READINGS_SECONDS),
            Some(s) => match s.parse::<u64>() {
                Ok(n) if (1..=MOST_READINGS_SECONDS).contains(&n) => Duration::from_secs(n),
                _ => {
                    return Err(format!(
                        "WINDLET_NODE_MEMBER_READINGS_SECONDS={s:?} is not a number of seconds from 1 to {MOST_READINGS_SECONDS}: the platform loses a node silent for 90"
                    ))
                }
            },
        };
        let host_memory = host_memory();
        let job_memory_bytes = match set("WINDLET_NODE_MEMBER_JOB_MEMORY") {
            None => default_job_memory(),
            Some(m) => match parse_memory(&m) {
                Ok(0) => {
                    return Err(
                        "WINDLET_NODE_MEMBER_JOB_MEMORY: a job needs some host memory: write 4G, 512M or more".into(),
                    )
                }
                Ok(b) if host_memory.is_some_and(|total| b > total) => {
                    return Err(job_memory_refused(&m, host_memory.unwrap_or_default()))
                }
                Ok(b) => b,
                Err(why) => return Err(format!("WINDLET_NODE_MEMBER_JOB_MEMORY: {why}")),
            },
        };
        let count = |name: &str, default: u64, what: &str, host: Option<u64>| match set(name) {
            None => Ok(default),
            Some(n) => match n.parse::<u64>() {
                Ok(0) | Err(_) => Err(format!("{name}={n:?} is not a number of {what} above zero")),
                Ok(c) if c > host.unwrap_or(i64::MAX as u64) => Err(format!(
                    "{name}={n:?} is more than this host allows, {}: a job holds the host's {what} at most",
                    host.unwrap_or(i64::MAX as u64)
                )),
                Ok(c) => Ok(c),
            },
        };
        let job_pids = count(
            "WINDLET_NODE_MEMBER_JOB_PIDS",
            DEFAULT_JOB_PIDS,
            "tasks, every thread counted as one",
            host_pids(),
        )?;
        let job_files = count(
            "WINDLET_NODE_MEMBER_JOB_FILES",
            DEFAULT_JOB_FILES,
            "open files",
            host_files(),
        )?;
        let image_bound_bytes = match set("WINDLET_NODE_MEMBER_IMAGE_BOUND") {
            None => DEFAULT_IMAGE_BOUND,
            Some(b) => parse_bytes(&b, "disk").map_err(|why| format!("WINDLET_NODE_MEMBER_IMAGE_BOUND: {why}"))?,
        };
        let job_network = match set("WINDLET_NODE_MEMBER_JOB_NETWORK").as_deref() {
            None | Some("off") => false,
            Some("on") => true,
            Some(other) => {
                return Err(format!(
                    "WINDLET_NODE_MEMBER_JOB_NETWORK={other:?} is neither on nor off: on lets an order that asks for it reach the platform's listed sites through this machine's connection"
                ))
            }
        };
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get() as u32);
        let cpus = match set("WINDLET_NODE_MEMBER_CPUS") {
            None => windlet_node_runtime::Confinement::default().cpus.unwrap_or(1),
            Some(c) => match c.parse::<u32>() {
                Ok(n) if (1..=cores).contains(&n) => n,
                _ => {
                    return Err(format!(
                        "WINDLET_NODE_MEMBER_CPUS={c:?} is not a number of cores from 1 to {cores}, this host's: a job keeps that many busy at most"
                    ))
                }
            },
        };
        let disk_floor_bytes = match set("WINDLET_NODE_MEMBER_DISK_FLOOR") {
            None => DEFAULT_DISK_FLOOR,
            Some(f) => parse_bytes(&f, "disk").map_err(|why| format!("WINDLET_NODE_MEMBER_DISK_FLOOR: {why}"))?,
        };
        let pull_bound = match set("WINDLET_NODE_MEMBER_PULL_BOUND") {
            None => DEFAULT_PULL_BOUND,
            Some(b) => parse_duration(&b).map_err(|why| format!("WINDLET_NODE_MEMBER_PULL_BOUND: {why}"))?,
        };
        let pull_longest = match set("WINDLET_NODE_MEMBER_PULL_LONGEST") {
            None => DEFAULT_PULL_LONGEST,
            Some(b) => parse_duration(&b).map_err(|why| format!("WINDLET_NODE_MEMBER_PULL_LONGEST: {why}"))?,
        };
        let images_kept_for = match set("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR").as_deref() {
            None => DEFAULT_IMAGES_KEPT_FOR,
            Some("0") => Duration::ZERO,
            Some(b) => match parse_duration(b).map_err(|why| format!("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR: {why}"))? {
                kept if kept > DEFAULT_IMAGES_KEPT_FOR => {
                    return Err(format!(
                        "WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR={b:?} is past 7d, the longest renters are told an image stays on a machine"
                    ))
                }
                kept => kept,
            },
        };
        let log_bound_bytes = match set("WINDLET_NODE_MEMBER_LOG_BOUND") {
            None => crate::logs::DEFAULT_LOG_BOUND,
            Some(b) => parse_bytes(&b, "output").map_err(|why| format!("WINDLET_NODE_MEMBER_LOG_BOUND: {why}"))?,
        };
        let door_registry = set("WINDLET_NODE_MEMBER_DOOR_REGISTRY")
            .map(|r| door_registry(&r))
            .transpose()?;
        let store_secret = set(crate::own_store::STORE_SECRET).map(Key::new);
        let own_store = crate::own_store::OwnStore::from_settings(
            set(crate::own_store::STORE).as_deref(),
            set(crate::own_store::STORE_KEY_ID).as_deref(),
            store_secret.as_ref().map(Key::expose),
            cleartext,
        )?;
        let registries = registries(
            &set("WINDLET_NODE_MEMBER_REGISTRIES").unwrap_or_else(|| crate::image::DEFAULT_REGISTRIES.join(",")),
            door_registry.as_deref(),
        )?;
        let busy = thresholds(
            set("WINDLET_NODE_MEMBER_BUSY").as_deref(),
            set("WINDLET_NODE_MEMBER_BUSY_MEMORY").as_deref(),
            set("WINDLET_NODE_MEMBER_BUSY_UTILISATION").as_deref(),
            set("WINDLET_NODE_MEMBER_BUSY_AFTER").as_deref(),
            set("WINDLET_NODE_MEMBER_FREE_AFTER").as_deref(),
        )?;
        let runtimes = match set("WINDLET_NODE_MEMBER_RUNTIMES").as_deref() {
            None | Some("on") => true,
            Some("off") => false,
            Some(s) => {
                return Err(format!(
                    "WINDLET_NODE_MEMBER_RUNTIMES={s:?} is neither on nor off: off stops the node keeping the runtimes the platform names, which images built on them share"
                ))
            }
        };
        let update_check = match set("WINDLET_NODE_MEMBER_UPDATE_CHECK").as_deref() {
            None | Some("on") => true,
            Some("off") => false,
            Some(s) => {
                return Err(format!(
                    "WINDLET_NODE_MEMBER_UPDATE_CHECK={s:?} is neither on nor off: off stops the node checking whether a newer build is released"
                ))
            }
        };
        let upgrades_manual = match set("WINDLET_NODE_MEMBER_UPGRADES").as_deref() {
            None | Some("door") => false,
            Some("manual") => true,
            Some(s) => {
                return Err(format!(
                    "WINDLET_NODE_MEMBER_UPGRADES={s:?} is neither door nor manual: manual keeps the node on its build whatever its door says, door (the default) lets it upgrade itself when its door says its account upgrades automatically"
                ))
            }
        };
        let releases = set("WINDLET_NODE_MEMBER_RELEASES").map(|r| r.trim_end_matches('/').to_string());
        if let (true, Some(releases)) = (update_check, &releases) {
            if (!releases.starts_with("https://") && !releases.starts_with("http://")) || !cleartext.allows(releases) {
                return Err(
                    "WINDLET_NODE_MEMBER_RELEASES is not where the node's builds are released: write it as https://, or http:// on this machine's loopback".into(),
                );
            }
        }
        let disk_helper = std::path::PathBuf::from(
            set("WINDLET_NODE_MEMBER_DISK_HELPER").unwrap_or_else(|| DEFAULT_DISK_HELPER.to_string()),
        );
        if !disk_helper.is_absolute() {
            return Err(format!(
                "WINDLET_NODE_MEMBER_DISK_HELPER={:?} is not the path of the disk helper's socket: write it absolute, as /run/windlet-node-disk.sock",
                disk_helper
            ));
        }
        let data =
            match set("WINDLET_NODE_MEMBER_DATA") {
                Some(d) => std::path::PathBuf::from(d),
                None => match set("HOME") {
                    Some(home) => std::path::PathBuf::from(home).join(".windlet-node-member"),
                    None => return Err(
                        "WINDLET_NODE_MEMBER_DATA is not set and there is no HOME to keep the node's runs under: name a directory"
                            .into(),
                    ),
                },
            };
        let smallest_size_set = set("WINDLET_NODE_MEMBER_SMALLEST_SIZE").is_some();
        let pinned = settable::pinned(set(settable::PINNED).as_deref())?;
        let key = match given {
            Some(key) => key,
            None => crate::onboarding::own_key(&data, &node)?,
        };
        Ok(Settings {
            url,
            account,
            node,
            key,
            onboarding,
            readings_every,
            job_memory_bytes,
            job_pids,
            job_files,
            image_bound_bytes,
            job_network,
            cpus,
            disk_floor_bytes,
            pull_bound,
            pull_longest,
            images_kept_for,
            busy,
            log_bound_bytes,
            registries,
            door_registry,
            own_store,
            store_secret,
            runtimes,
            update_check,
            upgrades_manual,
            releases,
            disk_helper,
            data,
            cleartext,
            build: crate::build().map(str::to_string),
            smallest_size_set,
            pinned,
            applied: settable::Values::new(),
            machine: BTreeMap::new(),
        })
    }

    pub fn onboarding_claim(&self) -> String {
        format!("{}/api/best/auth/node-onboarding", self.url)
    }

    pub fn surface(&self) -> String {
        format!("{}/api/best/tenants/{}", self.url, self.account)
    }

    pub fn source(&self) -> String {
        format!("windlet-node-member/{}", self.node)
    }
}

pub fn registries(text: &str, door: Option<&str>) -> Result<Option<Vec<String>>, String> {
    if text.trim() == "*" {
        return Ok(None);
    }
    let mut named = Vec::new();
    for part in text.split(',').map(str::trim) {
        if part == "*" {
            return Err(format!(
                "WINDLET_NODE_MEMBER_REGISTRIES={text:?} mixes * with registries: * allows any registry and stands alone, or name the registries alone"
            ));
        }
        if part.is_empty() || part.contains('/') || part.chars().any(char::is_whitespace) {
            return Err(format!(
                "WINDLET_NODE_MEMBER_REGISTRIES={text:?} names {part:?}, which is not a registry: write registries such as docker.io,ghcr.io,nvcr.io, split by commas, * for any, or leave it unset for those three; the door's own registry, WINDLET_NODE_MEMBER_DOOR_REGISTRY, is always allowed"
            ));
        }
        let registry = crate::image::canonical_registry(part);
        if crate::image::local(&registry) {
            return Err(format!(
                "WINDLET_NODE_MEMBER_REGISTRIES={text:?} names {part:?}, which is localhost or a loopback, private or link-local address: the node never pulls from one, so name public registries alone"
            ));
        }
        if !named.contains(&registry) {
            named.push(registry);
        }
    }
    if let Some(door) = door.filter(|d| !named.iter().any(|r| r == d)) {
        named.push(door.to_string());
    }
    Ok(Some(named))
}

pub fn door_registry(text: &str) -> Result<String, String> {
    if text == "*" || text.contains(['/', ',']) || text.chars().any(char::is_whitespace) {
        return Err(format!(
            "WINDLET_NODE_MEMBER_DOOR_REGISTRY={text:?} is not a registry: name the door's own registry alone, as registry.door.example"
        ));
    }
    let registry = crate::image::canonical_registry(text);
    if crate::image::local(&registry) {
        return Err(format!(
            "WINDLET_NODE_MEMBER_DOOR_REGISTRY={text:?} is localhost or a loopback, private or link-local address: the node never pulls from one, so name the door's public registry"
        ));
    }
    Ok(registry)
}

pub fn host_memory() -> Option<u64> {
    memory_total(&std::fs::read_to_string("/proc/meminfo").ok()?)
}

pub fn host_pids() -> Option<u64> {
    proc_count("/proc/sys/kernel/pid_max")
}

pub fn host_files() -> Option<u64> {
    proc_count("/proc/sys/fs/nr_open")
}

fn proc_count(path: &str) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

pub fn memory_total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1 << 10)
}

pub fn default_job_memory() -> u64 {
    job_memory_for(host_memory())
}

pub fn job_memory_for(total: Option<u64>) -> u64 {
    let Some(total) = total else {
        return DEFAULT_JOB_MEMORY;
    };
    let half = (total / 2).max(LEAST_JOB_MEMORY);
    match half < SMALLEST_FLOOR && total >= SMALLEST_FLOOR + HOST_KEEPS {
        true => SMALLEST_FLOOR,
        false => half,
    }
}

pub fn job_memory_refused(written: &str, host: u64) -> String {
    let whole = match host >> 30 {
        0 => format!("{}M", host >> 20),
        g => format!("{g}G"),
    };
    format!(
        "WINDLET_NODE_MEMBER_JOB_MEMORY={written:?} is more than this host has, {} MiB at most: write {whole} or less, since a job holds the host's memory at most",
        host >> 20
    )
}

pub fn parse_memory(text: &str) -> Result<u64, String> {
    parse_bytes(text, "memory")
}

pub fn parse_bytes(text: &str, what: &str) -> Result<u64, String> {
    let t = text.trim().to_ascii_uppercase();
    let t = t.strip_suffix('B').unwrap_or(&t);
    let (digits, unit) = match t.chars().last() {
        Some(c) if c.is_ascii_alphabetic() => (&t[..t.len() - 1], Some(c)),
        _ => (t, None),
    };
    let n: u64 = digits
        .parse()
        .map_err(|_| format!("{text:?} is not an amount of {what}: write 40G, 512M, 1T or a number of bytes"))?;
    let factor: u64 = match unit {
        None => 1,
        Some('K') => 1 << 10,
        Some('M') => 1 << 20,
        Some('G') => 1 << 30,
        Some('T') => 1 << 40,
        Some(u) => return Err(format!("{u} is not a unit: K, M, G or T")),
    };
    n.checked_mul(factor)
        .ok_or_else(|| format!("{text:?} is more {what} than exists"))
}

fn node_name(name: &str) -> bool {
    let b = name.as_bytes();
    !b.is_empty()
        && b.len() <= 64
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |name| map.get(name).cloned()
    }

    fn complete() -> Vec<(&'static str, &'static str)> {
        vec![
            ("WINDLET_NODE_MEMBER_DOOR", "http://localhost:5180"),
            ("WINDLET_NODE_MEMBER_ACCOUNT", "account-1"),
            ("WINDLET_NODE_MEMBER_NODE", "lab-a"),
            ("WINDLET_NODE_MEMBER_NODE_KEY", "a-key-for-the-tests"),
            ("HOME", "/home/someone"),
        ]
    }

    #[test]
    fn the_own_store_and_its_secret_outlive_a_platform_setting_and_the_secret_is_never_kept() {
        let mut vars = complete();
        vars.extend([
            (crate::own_store::STORE, "s3:https://s3.example.com/team/runs"),
            (crate::own_store::STORE_KEY_ID, "AKIDTEAM"),
            (crate::own_store::STORE_SECRET, "team-secret-never-kept"),
        ]);
        let read = Settings::read(env(&vars)).unwrap();
        assert!(!read.machine.contains_key(crate::own_store::STORE_SECRET));
        let over = read.overlaid(&settable::Values::new()).unwrap();
        let store = over.own_store.as_ref().expect("the store outlives the overlay");
        assert!(store.is("s3:https://s3.example.com/team/runs", Cleartext::Loopback));
        assert!(over
            .store_secret
            .as_ref()
            .is_some_and(|k| k.expose() == "team-secret-never-kept"));
        assert!(!format!("{store:?}").contains("team-secret-never-kept"));
    }

    #[test]
    fn the_settings_are_read_with_their_defaults() {
        let s = Settings::read(env(&complete())).unwrap();
        assert_eq!(s.url, "http://localhost:5180");
        assert_eq!(s.surface(), "http://localhost:5180/api/best/tenants/account-1");
        assert_eq!(s.source(), "windlet-node-member/lab-a");
        assert_eq!(s.readings_every, Duration::from_secs(5));
        assert_eq!(s.key.expose(), "a-key-for-the-tests");
        assert_eq!(s.job_memory_bytes, default_job_memory());
        assert_eq!(s.log_bound_bytes, 16 * 1024 * 1024);
    }

    #[test]
    fn a_runs_output_bound_is_read_as_bytes_and_zero_sends_none() {
        let mut vars = complete();
        vars.push(("WINDLET_NODE_MEMBER_LOG_BOUND", "1M"));
        assert_eq!(Settings::read(env(&vars)).unwrap().log_bound_bytes, 1024 * 1024);
        vars.push(("WINDLET_NODE_MEMBER_LOG_BOUND", "0"));
        assert_eq!(Settings::read(env(&vars)).unwrap().log_bound_bytes, 0);
        vars.push(("WINDLET_NODE_MEMBER_LOG_BOUND", "lots"));
        assert!(Settings::read(env(&vars))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_LOG_BOUND"));
    }

    #[test]
    fn a_jobs_host_memory_ceiling_is_read_and_one_that_does_not_read_is_refused_by_name() {
        let mut pairs = complete();
        pairs.push(("WINDLET_NODE_MEMBER_JOB_MEMORY", "512M"));
        assert_eq!(Settings::read(env(&pairs)).unwrap().job_memory_bytes, 512 << 20);
        for bad in ["lots", "0", "4Q"] {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_JOB_MEMORY", bad));
            assert!(
                Settings::read(env(&pairs))
                    .unwrap_err()
                    .starts_with("WINDLET_NODE_MEMBER_JOB_MEMORY"),
                "{bad}"
            );
        }
        assert_eq!(parse_memory("512M").unwrap(), 512 << 20);
        assert_eq!(parse_memory("2gb").unwrap(), 2 << 30);
        assert_eq!(parse_memory("1024").unwrap(), 1024);
    }

    #[test]
    fn the_disk_floor_the_pull_bound_and_the_cores_are_read_and_one_that_does_not_read_is_refused_by_name() {
        let s = Settings::read(env(&complete())).unwrap();
        assert_eq!(s.disk_floor_bytes, 50 << 30);
        assert_eq!(s.pull_bound, Duration::from_secs(15 * 60));
        assert_eq!(s.pull_longest, Duration::from_secs(6 * 3600));
        assert_eq!(s.images_kept_for, Duration::from_secs(7 * 24 * 3600));
        assert_eq!(s.cpus, windlet_node_runtime::Confinement::default().cpus.unwrap());
        let mut pairs = complete();
        pairs.extend([
            ("WINDLET_NODE_MEMBER_DISK_FLOOR", "100G"),
            ("WINDLET_NODE_MEMBER_PULL_BOUND", "30m"),
            ("WINDLET_NODE_MEMBER_PULL_LONGEST", "2h"),
            ("WINDLET_NODE_MEMBER_CPUS", "1"),
        ]);
        let s = Settings::read(env(&pairs)).unwrap();
        assert_eq!(s.disk_floor_bytes, 100 << 30);
        assert_eq!(s.pull_bound, Duration::from_secs(30 * 60));
        assert_eq!(s.pull_longest, Duration::from_secs(2 * 3600));
        assert_eq!(s.cpus, 1);
        let cores = std::thread::available_parallelism().unwrap().get().to_string();
        let more = format!("{}", std::thread::available_parallelism().unwrap().get() + 1);
        let mut all = complete();
        all.push(("WINDLET_NODE_MEMBER_CPUS", &cores));
        assert!(Settings::read(env(&all)).is_ok(), "every core is the owner's to give");
        for (name, bad) in [
            ("WINDLET_NODE_MEMBER_DISK_FLOOR", "lots"),
            ("WINDLET_NODE_MEMBER_PULL_BOUND", "0"),
            ("WINDLET_NODE_MEMBER_PULL_BOUND", "soon"),
            ("WINDLET_NODE_MEMBER_PULL_LONGEST", "0"),
            ("WINDLET_NODE_MEMBER_PULL_LONGEST", "forever"),
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "8d"),
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "soon"),
            ("WINDLET_NODE_MEMBER_CPUS", "0"),
            ("WINDLET_NODE_MEMBER_CPUS", "half"),
            ("WINDLET_NODE_MEMBER_CPUS", more.as_str()),
        ] {
            let mut pairs = complete();
            pairs.push((name, bad));
            let why = Settings::read(env(&pairs)).unwrap_err();
            assert!(why.starts_with(name), "{name}={bad}: {why}");
        }
        assert!(parse_bytes("2T", "disk").is_ok());
        assert!(parse_bytes("lots", "disk").unwrap_err().contains("amount of disk"));
    }

    #[test]
    fn the_registries_are_the_default_list_when_unset_or_empty_any_list_as_given_with_the_doors_or_any_for_a_lone_star()
    {
        let default = Some(vec!["docker.io".to_string(), "ghcr.io".into(), "nvcr.io".into()]);
        assert_eq!(Settings::read(env(&complete())).unwrap().registries, default);
        let read = |value: &str| {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_REGISTRIES", value));
            Settings::read(env(&pairs))
        };
        assert_eq!(read("  ").unwrap().registries, default);
        assert_eq!(
            read(" GHCR.io , index.docker.io,ghcr.io,quay.io,registry.example:5000")
                .unwrap()
                .registries,
            Some(vec![
                "ghcr.io".to_string(),
                "docker.io".into(),
                "quay.io".into(),
                "registry.example:5000".into(),
            ])
        );
        let with_door = |value: &str| {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_DOOR_REGISTRY", "Registry.Door.example"));
            pairs.push(("WINDLET_NODE_MEMBER_REGISTRIES", value));
            Settings::read(env(&pairs))
        };
        let s = with_door("").unwrap();
        assert_eq!(s.door_registry.as_deref(), Some("registry.door.example"));
        assert_eq!(
            s.registries,
            Some(vec![
                "docker.io".to_string(),
                "ghcr.io".into(),
                "nvcr.io".into(),
                "registry.door.example".into()
            ])
        );
        assert_eq!(
            with_door("registry.door.example,ghcr.io").unwrap().registries,
            Some(vec!["registry.door.example".to_string(), "ghcr.io".into()])
        );
        assert_eq!(with_door("*").unwrap().registries, None);
        for bad in [
            "registry.door.example/x",
            "a b",
            "*",
            "a.example,b.example",
            "localhost:5000",
            "10.0.0.5:5000",
        ] {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_DOOR_REGISTRY", bad));
            let why = Settings::read(env(&pairs)).unwrap_err();
            assert!(why.starts_with("WINDLET_NODE_MEMBER_DOOR_REGISTRY"), "{bad}: {why}");
        }
        assert_eq!(read(" * ").unwrap().registries, None);
        for bad in ["ghcr.io,", ",", "ghcr.io/x", "a b", "*,ghcr.io", "ghcr.io, *"] {
            let why = read(bad).err().unwrap();
            assert!(why.starts_with("WINDLET_NODE_MEMBER_REGISTRIES"), "{bad}: {why}");
        }
        assert!(read("*,ghcr.io").err().unwrap().contains("stands alone"));
    }

    #[test]
    fn a_registry_entry_on_a_local_address_refuses_the_start_naming_it() {
        for local in [
            "localhost",
            "localhost:5000",
            "LOCALHOST:5000",
            "127.0.0.1",
            "127.0.0.1:5000",
            "[::1]:5000",
            "10.0.0.1",
            "192.168.1.10:5000",
            "169.254.169.254",
        ] {
            let mut pairs = complete();
            let value = format!("ghcr.io,{local}");
            pairs.push(("WINDLET_NODE_MEMBER_REGISTRIES", &value));
            let why = Settings::read(env(&pairs)).err().unwrap();
            assert!(
                why.starts_with("WINDLET_NODE_MEMBER_REGISTRIES") && why.contains(&format!("{local:?}")),
                "{local}: {why}"
            );
        }
    }

    #[test]
    fn a_job_memory_over_the_host_is_refused_with_the_most_it_takes_never_rounded_up() {
        let gib = |n: f64| (n * (1u64 << 30) as f64) as u64;
        let host = gib(30.96);
        let why = job_memory_refused("31G", host);
        assert!(
            why.starts_with("WINDLET_NODE_MEMBER_JOB_MEMORY=\"31G\" is more than this host has"),
            "{why}"
        );
        assert!(why.contains(&format!("{} MiB", host >> 20)), "{why}");
        assert!(why.contains("write 30G"), "{why}");
        assert!(!why.contains("31 GiB") && !why.contains("31.0 GiB"), "{why}");
        assert!(parse_memory("30G").unwrap() <= host);
        let small = job_memory_refused("1G", gib(0.75));
        assert!(small.contains("write 768M"), "{small}");
        assert!(parse_memory("768M").unwrap() <= gib(0.75));
    }

    #[test]
    fn the_default_job_memory_holds_the_smallest_sizes_floor_where_the_host_keeps_enough_beside_it() {
        let gib = |n: f64| (n * (1u64 << 30) as f64) as u64;
        assert_eq!(
            job_memory_for(Some(gib(30.6))),
            SMALLEST_FLOOR,
            "a 32 GB host takes a small order"
        );
        assert_eq!(job_memory_for(Some(gib(24.0))), SMALLEST_FLOOR);
        assert_eq!(job_memory_for(Some(gib(23.9))), gib(23.9) / 2);
        assert_eq!(job_memory_for(Some(gib(15.5))), gib(15.5) / 2);
        assert_eq!(job_memory_for(Some(gib(64.0))), gib(32.0));
        assert_eq!(job_memory_for(Some(gib(1.0))), LEAST_JOB_MEMORY);
        assert_eq!(job_memory_for(None), DEFAULT_JOB_MEMORY);
    }

    #[test]
    fn a_jobs_memory_is_half_the_hosts_by_default_and_never_more_than_the_host_has() {
        assert_eq!(
            memory_total("MemTotal:       65536000 kB\nMemFree: 1 kB\n"),
            Some(65536000 << 10)
        );
        assert_eq!(memory_total("MemFree: 1 kB\n"), None);
        let total = host_memory().unwrap();
        assert_eq!(default_job_memory(), job_memory_for(Some(total)));
        let s = Settings::read(env(&complete())).unwrap();
        assert_eq!(s.job_memory_bytes, default_job_memory());
        let all = total.to_string();
        let more = (total + 1).to_string();
        let mut pairs = complete();
        pairs.push(("WINDLET_NODE_MEMBER_JOB_MEMORY", &all));
        assert_eq!(Settings::read(env(&pairs)).unwrap().job_memory_bytes, total);
        let mut pairs = complete();
        pairs.push(("WINDLET_NODE_MEMBER_JOB_MEMORY", &more));
        let why = Settings::read(env(&pairs)).unwrap_err();
        assert!(
            why.starts_with("WINDLET_NODE_MEMBER_JOB_MEMORY") && why.contains("more than this host"),
            "{why}"
        );
    }

    #[test]
    fn the_job_network_is_off_until_it_is_on_and_anything_else_is_refused() {
        let with = |value: &'static str| {
            let mut vars = complete();
            vars.push(("WINDLET_NODE_MEMBER_JOB_NETWORK", value));
            Settings::read(env(&vars))
        };
        assert!(!Settings::read(env(&complete())).unwrap().job_network);
        assert!(!with("off").unwrap().job_network);
        assert!(with("on").unwrap().job_network);
        let refused = with("yes").unwrap_err();
        assert!(refused.contains("WINDLET_NODE_MEMBER_JOB_NETWORK"), "{refused}");
    }

    #[test]
    fn the_jobs_tasks_files_and_image_bound_are_read_and_one_that_does_not_read_is_refused_by_name() {
        let s = Settings::read(env(&complete())).unwrap();
        assert_eq!(s.job_pids, 4096);
        assert_eq!(s.job_files, 65536);
        assert_eq!(s.image_bound_bytes, 25 << 30);
        let mut pairs = complete();
        pairs.extend([
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "128"),
            ("WINDLET_NODE_MEMBER_JOB_FILES", "1024"),
            ("WINDLET_NODE_MEMBER_IMAGE_BOUND", "10G"),
        ]);
        let s = Settings::read(env(&pairs)).unwrap();
        assert_eq!((s.job_pids, s.job_files, s.image_bound_bytes), (128, 1024, 10 << 30));
        let mut none = complete();
        none.push(("WINDLET_NODE_MEMBER_IMAGE_BOUND", "0"));
        assert_eq!(Settings::read(env(&none)).unwrap().image_bound_bytes, 0);
        let past_pids = (host_pids().unwrap() + 1).to_string();
        let past_files = (host_files().unwrap() + 1).to_string();
        let most = u64::MAX.to_string();
        for (name, bad) in [
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "0"),
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "many"),
            ("WINDLET_NODE_MEMBER_JOB_PIDS", past_pids.as_str()),
            ("WINDLET_NODE_MEMBER_JOB_PIDS", most.as_str()),
            ("WINDLET_NODE_MEMBER_JOB_FILES", "0"),
            ("WINDLET_NODE_MEMBER_JOB_FILES", "-1"),
            ("WINDLET_NODE_MEMBER_JOB_FILES", past_files.as_str()),
            ("WINDLET_NODE_MEMBER_JOB_FILES", most.as_str()),
            ("WINDLET_NODE_MEMBER_IMAGE_BOUND", "big"),
        ] {
            let mut pairs = complete();
            pairs.push((name, bad));
            let why = Settings::read(env(&pairs)).unwrap_err();
            assert!(why.starts_with(name), "{name}={bad}: {why}");
        }
    }

    #[test]
    fn a_missing_setting_refuses_the_start_naming_it() {
        for missing in [
            "WINDLET_NODE_MEMBER_DOOR",
            "WINDLET_NODE_MEMBER_ACCOUNT",
            "WINDLET_NODE_MEMBER_NODE",
            "WINDLET_NODE_MEMBER_NODE_KEY",
        ] {
            let mut pairs = complete();
            pairs.retain(|(k, _)| *k != missing);
            let why = Settings::read(env(&pairs)).unwrap_err();
            assert!(why.starts_with(&format!("{missing} is not set")), "{why}");
            let mut blank = complete();
            blank.retain(|(k, _)| *k != missing);
            blank.push((missing, "  "));
            assert!(Settings::read(env(&blank)).unwrap_err().starts_with(missing));
        }
    }

    #[test]
    fn a_key_a_header_cannot_carry_refuses_the_start_naming_it_without_showing_it() {
        let mut pairs = complete();
        pairs.retain(|(k, _)| *k != "WINDLET_NODE_MEMBER_NODE_KEY");
        pairs.push(("WINDLET_NODE_MEMBER_NODE_KEY", "secret-part\u{7f}rest"));
        let why = Settings::read(env(&pairs)).unwrap_err();
        assert!(why.starts_with("WINDLET_NODE_MEMBER_NODE_KEY"), "{why}");
        assert!(!why.contains("secret-part"), "{why}");
        let mut broken = complete();
        broken.retain(|(k, _)| *k != "WINDLET_NODE_MEMBER_NODE_KEY");
        broken.push(("WINDLET_NODE_MEMBER_NODE_KEY", "two\nlines"));
        assert!(Settings::read(env(&broken))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_NODE_KEY"));
    }

    #[test]
    fn the_key_is_never_in_what_the_settings_print() {
        let s = Settings::read(env(&complete())).unwrap();
        let shown = format!("{s:?}");
        assert!(!shown.contains("a-key-for-the-tests"), "{shown}");
        assert!(shown.contains("not shown"));
    }

    #[test]
    fn a_cleartext_platform_is_accepted_on_loopback_alone_unless_a_vpn_carries_it() {
        for url in [
            "http://localhost:5181",
            "http://127.0.0.1:5180/",
            "http://[::1]:5180",
            "https://door.example",
        ] {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_DOOR", url));
            assert!(Settings::read(env(&pairs)).is_ok(), "{url}");
        }
        let mut off = complete();
        off.push(("WINDLET_NODE_MEMBER_DOOR", "http://platform.example:5180"));
        let why = Settings::read(env(&off)).unwrap_err();
        assert!(why.contains("WINDLET_NODE_MEMBER_CLEARTEXT=vpn"), "{why}");
        off.push(("WINDLET_NODE_MEMBER_CLEARTEXT", "vpn"));
        assert!(Settings::read(env(&off)).is_ok());
        let mut wrong = complete();
        wrong.push(("WINDLET_NODE_MEMBER_CLEARTEXT", "yes"));
        assert!(Settings::read(env(&wrong))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_CLEARTEXT"));
        let mut odd = complete();
        odd.push(("WINDLET_NODE_MEMBER_DOOR", "ftp://platform.example"));
        assert!(Settings::read(env(&odd))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_DOOR"));
    }

    #[test]
    fn cleartext_is_judged_on_the_host_the_http_client_connects_to() {
        for url in [
            "http://gw.example\\@127.0.0.1/tunnel",
            "http://gw.example\\@localhost:8080/",
            "http://gw.example\\@[::1]/",
            "http://",
        ] {
            assert!(!Cleartext::Loopback.allows(url), "{url}");
        }
        for url in [
            "http://127.0.0.1\\@gw.example/",
            "http://someone@localhost:5181/",
            "HTTP://LOCALHOST:5181",
            "http://[::1]:5180",
            "http://[::ffff:127.0.0.1]:5180",
        ] {
            assert!(Cleartext::Loopback.allows(url), "{url}");
        }
        assert!(Cleartext::Vpn.allows("http://gw.example\\@127.0.0.1/tunnel"));
    }

    #[test]
    fn a_name_or_a_period_that_does_not_read_is_refused_by_its_variable() {
        let mut name = complete();
        name.retain(|(k, _)| *k != "WINDLET_NODE_MEMBER_NODE");
        name.push(("WINDLET_NODE_MEMBER_NODE", "Lab A"));
        assert!(Settings::read(env(&name))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_NODE="));
        for bad in ["0", "61", "soon"] {
            let mut every = complete();
            every.push(("WINDLET_NODE_MEMBER_READINGS_SECONDS", bad));
            assert!(Settings::read(env(&every))
                .unwrap_err()
                .starts_with("WINDLET_NODE_MEMBER_READINGS_SECONDS"));
        }
        let mut ten = complete();
        ten.push(("WINDLET_NODE_MEMBER_READINGS_SECONDS", "10"));
        assert_eq!(
            Settings::read(env(&ten)).unwrap().readings_every,
            Duration::from_secs(10)
        );
    }

    #[test]
    fn the_door_lowers_the_machines_own_limits_and_never_raises_them_nor_its_floor() {
        let mut pairs = complete();
        pairs.extend([
            ("WINDLET_NODE_MEMBER_JOB_MEMORY", "1G"),
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "100"),
            ("WINDLET_NODE_MEMBER_JOB_NETWORK", "off"),
            ("WINDLET_NODE_MEMBER_DISK_FLOOR", "40G"),
        ]);
        let s = Settings::read(env(&pairs)).unwrap();
        let door = |name: &str, value: &str| {
            let mut answer = serde_json::Map::new();
            answer.insert(name.to_string(), serde_json::Value::String(value.into()));
            crate::settable::judge(&s, &answer, None)
        };
        for (name, value) in [
            ("WINDLET_NODE_MEMBER_JOB_MEMORY", "512M"),
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "50"),
            ("WINDLET_NODE_MEMBER_DISK_FLOOR", "80G"),
        ] {
            assert!(
                door(name, value).refused.is_empty(),
                "{name}={value} is within the machine's own"
            );
        }
        for (name, value) in [
            ("WINDLET_NODE_MEMBER_JOB_MEMORY", "2G"),
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "200"),
            ("WINDLET_NODE_MEMBER_JOB_NETWORK", "on"),
            ("WINDLET_NODE_MEMBER_DISK_FLOOR", "0"),
        ] {
            let judged = door(name, value);
            assert_eq!(judged.refused.len(), 1, "{name}={value}");
            assert!(
                judged.refused[0].why.contains("machine's own"),
                "{}",
                judged.refused[0].why
            );
        }
        let open = Settings::read(env(&complete())).unwrap();
        let mut answer = serde_json::Map::new();
        answer.insert(
            "WINDLET_NODE_MEMBER_JOB_PIDS".into(),
            serde_json::Value::String("50".into()),
        );
        assert!(
            crate::settable::judge(&open, &answer, None).refused.is_empty(),
            "a limit the machine leaves is the door's"
        );
    }

    #[test]
    fn upgrades_follow_the_door_unless_the_machine_says_manual() {
        assert!(!Settings::read(env(&complete())).unwrap().upgrades_manual);
        let read = |value: &str| {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_UPGRADES", value));
            Settings::read(env(&pairs))
        };
        assert!(!read("door").unwrap().upgrades_manual);
        assert!(read("manual").unwrap().upgrades_manual);
        assert!(read("automatic")
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_UPGRADES"));
    }

    #[test]
    fn the_update_check_is_on_against_the_releases_named_unless_turned_off() {
        let s = Settings::read(env(&complete())).unwrap();
        assert!(s.update_check);
        assert_eq!(s.releases, None);
        let mut off = complete();
        off.push(("WINDLET_NODE_MEMBER_UPDATE_CHECK", "off"));
        assert!(!Settings::read(env(&off)).unwrap().update_check);
        let mut bad = complete();
        bad.push(("WINDLET_NODE_MEMBER_UPDATE_CHECK", "no"));
        assert!(Settings::read(env(&bad))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_UPDATE_CHECK"));
        let mut local = complete();
        local.push((
            "WINDLET_NODE_MEMBER_RELEASES",
            "http://127.0.0.1:8080/windlet-node-member/",
        ));
        assert_eq!(
            Settings::read(env(&local)).unwrap().releases.as_deref(),
            Some("http://127.0.0.1:8080/windlet-node-member")
        );
        for refused in [
            "http://releases.example/windlet-node-member",
            "ftp://releases.example",
            "releases",
        ] {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_RELEASES", refused));
            assert!(
                Settings::read(env(&pairs))
                    .unwrap_err()
                    .starts_with("WINDLET_NODE_MEMBER_RELEASES"),
                "{refused}"
            );
            pairs.push(("WINDLET_NODE_MEMBER_UPDATE_CHECK", "off"));
            assert!(
                Settings::read(env(&pairs)).is_ok(),
                "never read with the check off: {refused}"
            );
        }
    }

    #[test]
    fn the_runtimes_are_kept_unless_it_is_turned_off() {
        assert!(Settings::read(env(&complete())).unwrap().runtimes);
        for (given, on) in [("on", true), ("off", false)] {
            let mut pairs = complete();
            pairs.push(("WINDLET_NODE_MEMBER_RUNTIMES", given));
            assert_eq!(Settings::read(env(&pairs)).unwrap().runtimes, on);
        }
        let mut bad = complete();
        bad.push(("WINDLET_NODE_MEMBER_RUNTIMES", "no"));
        assert!(Settings::read(env(&bad))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_RUNTIMES"));
    }

    #[test]
    fn the_disk_helpers_socket_is_windlet_nodes_unless_the_owner_names_another() {
        assert_eq!(
            Settings::read(env(&complete())).unwrap().disk_helper,
            std::path::PathBuf::from(DEFAULT_DISK_HELPER)
        );
        let mut named = complete();
        named.push(("WINDLET_NODE_MEMBER_DISK_HELPER", "/run/other.sock"));
        assert_eq!(
            Settings::read(env(&named)).unwrap().disk_helper,
            std::path::PathBuf::from("/run/other.sock")
        );
        let mut bad = complete();
        bad.push(("WINDLET_NODE_MEMBER_DISK_HELPER", "relative.sock"));
        assert!(Settings::read(env(&bad))
            .unwrap_err()
            .starts_with("WINDLET_NODE_MEMBER_DISK_HELPER"));
    }
}
