use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use serde_json::{json, Map, Value};

use crate::readings::gib;
use crate::settings::Settings;

pub const SETTABLE: [&str; 18] = [
    "BEST_PEER_MEMBER_JOB_NETWORK",
    "BEST_PEER_MEMBER_DISK_FLOOR",
    "BEST_PEER_MEMBER_IMAGE_BOUND",
    "BEST_PEER_MEMBER_PULL_BOUND",
    "BEST_PEER_MEMBER_PULL_LONGEST",
    "BEST_PEER_MEMBER_IMAGES_KEPT_FOR",
    "BEST_PEER_MEMBER_JOB_MEMORY",
    "BEST_PEER_MEMBER_CPUS",
    "BEST_PEER_MEMBER_JOB_PIDS",
    "BEST_PEER_MEMBER_JOB_FILES",
    "BEST_PEER_MEMBER_LOG_BOUND",
    "BEST_PEER_MEMBER_BUSY",
    "BEST_PEER_MEMBER_BUSY_MEMORY",
    "BEST_PEER_MEMBER_BUSY_UTILISATION",
    "BEST_PEER_MEMBER_BUSY_AFTER",
    "BEST_PEER_MEMBER_FREE_AFTER",
    "BEST_PEER_MEMBER_READINGS_SECONDS",
    "BEST_PEER_MEMBER_UPDATE_CHECK",
];
pub const RETIRED: [&str; 1] = ["BEST_PEER_MEMBER_SPEED_TEST"];
pub const PINNED: &str = "BEST_PEER_MEMBER_PINNED";
pub const FILE: &str = "settings.json";
pub const HELD_READINGS: u32 = 3;
pub const MOST_WHY_CHARS: usize = 500;
const MOST_FILE_BYTES: u64 = 64 * 1024;

pub type Values = BTreeMap<String, String>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub name: String,
    pub value: String,
    pub why: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Judged {
    pub accepted: Values,
    pub refused: Vec<Refusal>,
}

pub fn pinned(text: Option<&str>) -> Result<Vec<String>, String> {
    let mut names: Vec<String> = Vec::new();
    for name in text
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|n| !n.is_empty() && !RETIRED.contains(n))
    {
        if !SETTABLE.contains(&name) {
            return Err(format!(
                "{PINNED} names {name:?}, which is not a setting the platform can set: name settings from {}, split by commas",
                SETTABLE.join(", ")
            ));
        }
        if !names.iter().any(|n| n == name) {
            names.push(name.to_string());
        }
    }
    Ok(names)
}

pub fn load(data: &Path, may_set: impl Fn(&str) -> bool) -> Result<Values, String> {
    let path = data.join(FILE);
    let found = match std::fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Values::new()),
        Err(e) => return Err(format!("it cannot be read: {e}")),
        Ok(found) => found,
    };
    if !found.is_file() {
        return Err("it is not a file the node wrote".into());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(&path)
        .and_then(|file| file.take(MOST_FILE_BYTES + 1).read_to_end(&mut bytes))
        .map_err(|e| format!("it cannot be read: {e}"))?;
    if bytes.len() as u64 > MOST_FILE_BYTES {
        return Err("it is larger than the node ever writes".into());
    }
    let read: BTreeMap<String, Value> =
        serde_json::from_slice(&bytes).map_err(|e| format!("it does not read as the node's settings: {e}"))?;
    read.into_iter()
        .filter(|(name, _)| may_set(name))
        .map(|(name, value)| match value {
            Value::String(text) => Ok((name, text)),
            _ => Err(format!("{name} is not text")),
        })
        .collect()
}

pub fn save(data: &Path, values: &Values) -> std::io::Result<()> {
    let file = data.join(FILE);
    let partial = data.join(format!("{FILE}.{}.partial", uuid::Uuid::new_v4().simple()));
    let written = (|| {
        let mut made = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&partial)?;
        made.write_all(serde_json::to_string_pretty(values)?.as_bytes())?;
        made.sync_all()?;
        std::fs::rename(&partial, &file)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&partial);
    }
    written?;
    std::fs::File::open(data)?.sync_all()
}

pub fn judge(settings: &Settings, answer: &Map<String, Value>, free: Option<u64>) -> Judged {
    let mut accepted = settings.applied.clone();
    let mut refused = Vec::new();
    let own = settings.overlaid(&Values::new()).ok();
    for name in SETTABLE.into_iter().filter(|name| settings.platform_sets(name)) {
        let wanted = match answer.get(name) {
            None => None,
            Some(Value::String(text)) => Some(text.as_str()),
            Some(other) => {
                refused.push(refusal(
                    name,
                    &other.to_string(),
                    format!("{name}: the platform's value is not text"),
                ));
                continue;
            }
        };
        if wanted == settings.applied.get(name).map(String::as_str) {
            continue;
        }
        let mut trial = accepted.clone();
        match wanted {
            Some(text) => trial.insert(name.to_string(), text.to_string()),
            None => trial.remove(name),
        };
        let judged = settings.overlaid(&trial).and_then(|read| {
            wanted.map_or(Ok(()), |text| {
                within_the_disk(name, text, &read, free)?;
                own.as_ref()
                    .map_or(Ok(()), |own| within_the_machine(name, text, &read, own, settings))
            })
        });
        match judged {
            Ok(()) => accepted = trial,
            Err(why) => refused.push(refusal(name, wanted.unwrap_or_default(), why)),
        }
    }
    Judged { accepted, refused }
}

fn refusal(name: &str, value: &str, why: String) -> Refusal {
    Refusal {
        name: name.to_string(),
        value: value.to_string(),
        why: why.chars().filter(|c| !c.is_control()).take(MOST_WHY_CHARS).collect(),
    }
}

/// What the machine's owner wrote in its env holds against the door: the door lowers a limit the owner set and never
/// raises it, opens no network the owner closed, and lowers the disk's floor no further than the owner's.
pub(crate) fn within_the_machine(
    name: &str,
    text: &str,
    read: &Settings,
    own: &Settings,
    settings: &Settings,
) -> Result<(), String> {
    let raised = match name {
        "BEST_PEER_MEMBER_JOB_MEMORY" => read.job_memory_bytes > own.job_memory_bytes,
        "BEST_PEER_MEMBER_CPUS" => read.cpus > own.cpus,
        "BEST_PEER_MEMBER_JOB_PIDS" => read.job_pids > own.job_pids,
        "BEST_PEER_MEMBER_JOB_FILES" => read.job_files > own.job_files,
        "BEST_PEER_MEMBER_JOB_NETWORK" => read.job_network && !own.job_network,
        "BEST_PEER_MEMBER_DISK_FLOOR" => read.disk_floor_bytes < own.disk_floor_bytes,
        _ => false,
    };
    let set_by_owner = settings.machine_sets(name) || name == "BEST_PEER_MEMBER_DISK_FLOOR";
    match raised && set_by_owner {
        true => Err(format!(
            "{name}={text:?} goes past the machine's own value, which the platform may tighten and never loosen: the machine's owner changes it in the node's env"
        )),
        false => Ok(()),
    }
}

fn within_the_disk(name: &str, text: &str, read: &Settings, free: Option<u64>) -> Result<(), String> {
    let Some(free) = free else {
        return Ok(());
    };
    let floor = read.disk_floor_bytes;
    let bound = read.image_bound_bytes;
    match name {
        "BEST_PEER_MEMBER_DISK_FLOOR" if floor > free => Err(format!(
            "BEST_PEER_MEMBER_DISK_FLOOR={text:?} is more than the disk where Docker keeps its images has free, {free} bytes ({}): set it to {free} bytes or less, or free disk on this machine",
            gib(free)
        )),
        "BEST_PEER_MEMBER_IMAGE_BOUND" if bound != 0 && bound > free.saturating_sub(floor) => {
            let most = free.saturating_sub(floor);
            Err(format!(
                "BEST_PEER_MEMBER_IMAGE_BOUND={text:?} is more than the disk where Docker keeps its images can give an image, {most} bytes ({}), being {free} bytes free less the floor of {floor}: set it to {most} bytes or less, or to 0 for no bound, lower BEST_PEER_MEMBER_DISK_FLOOR, or free disk on this machine",
                gib(most)
            ))
        }
        _ => Ok(()),
    }
}

pub fn listed(before: &Values, after: &Values) -> String {
    SETTABLE
        .iter()
        .filter(|name| before.get(**name) != after.get(**name))
        .map(|name| match after.get(*name) {
            Some(value) => format!("{name}={value:?}"),
            None => format!("{name} back to the machine's own"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn report(settings: &Settings, refused: &[Refusal], waiting: bool) -> Value {
    let flag = u64::from;
    let mut values = Map::new();
    let mut put = |name: &str, value: u64| {
        values.insert(name.to_string(), json!(value));
    };
    put("BEST_PEER_MEMBER_JOB_NETWORK", flag(settings.job_network));
    put("BEST_PEER_MEMBER_DISK_FLOOR", settings.disk_floor_bytes);
    put("BEST_PEER_MEMBER_IMAGE_BOUND", settings.image_bound_bytes);
    put("BEST_PEER_MEMBER_PULL_BOUND", settings.pull_bound.as_secs());
    put("BEST_PEER_MEMBER_PULL_LONGEST", settings.pull_longest.as_secs());
    put("BEST_PEER_MEMBER_IMAGES_KEPT_FOR", settings.images_kept_for.as_secs());
    put("BEST_PEER_MEMBER_JOB_MEMORY", settings.job_memory_bytes);
    put("BEST_PEER_MEMBER_CPUS", u64::from(settings.cpus));
    put("BEST_PEER_MEMBER_JOB_PIDS", settings.job_pids);
    put("BEST_PEER_MEMBER_JOB_FILES", settings.job_files);
    put("BEST_PEER_MEMBER_LOG_BOUND", settings.log_bound_bytes);
    put("BEST_PEER_MEMBER_BUSY", flag(settings.busy.is_some()));
    if let Some(busy) = &settings.busy {
        put("BEST_PEER_MEMBER_BUSY_MEMORY", busy.memory_bytes);
        put("BEST_PEER_MEMBER_BUSY_UTILISATION", u64::from(busy.utilisation_pct));
        put("BEST_PEER_MEMBER_BUSY_AFTER", busy.busy_after.as_secs());
        put("BEST_PEER_MEMBER_FREE_AFTER", busy.free_after.as_secs());
    }
    put("BEST_PEER_MEMBER_READINGS_SECONDS", settings.readings_every.as_secs());
    put("BEST_PEER_MEMBER_UPDATE_CHECK", flag(settings.update_check));
    let refused: Vec<Value> = refused
        .iter()
        .map(|r| json!({ "Name": r.name, "Why": r.why }))
        .collect();
    json!({ "Values": values, "Pinned": settings.pinned, "Refused": refused, "Waiting": waiting })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pinned_names_are_read_trimmed_and_once_and_one_the_platform_cannot_set_is_refused_by_name() {
        assert_eq!(pinned(None).unwrap(), Vec::<String>::new());
        assert_eq!(pinned(Some(" , ")).unwrap(), Vec::<String>::new());
        assert_eq!(
            pinned(Some(
                " BEST_PEER_MEMBER_CPUS, BEST_PEER_MEMBER_BUSY ,BEST_PEER_MEMBER_CPUS"
            ))
            .unwrap(),
            vec!["BEST_PEER_MEMBER_CPUS".to_string(), "BEST_PEER_MEMBER_BUSY".to_string()]
        );
        for outside in [
            "BEST_PEER_MEMBER_REGISTRIES",
            "BEST_PEER_MEMBER_DOOR",
            "best_peer_member_cpus",
        ] {
            let why = pinned(Some(outside)).unwrap_err();
            assert!(
                why.starts_with("BEST_PEER_MEMBER_PINNED") && why.contains(outside),
                "{why}"
            );
        }
    }

    #[test]
    fn a_pinned_setting_the_node_no_longer_has_is_passed_over_so_the_machine_still_starts() {
        assert_eq!(
            pinned(Some("BEST_PEER_MEMBER_SPEED_TEST, BEST_PEER_MEMBER_CPUS")).unwrap(),
            vec!["BEST_PEER_MEMBER_CPUS".to_string()]
        );
        assert_eq!(
            pinned(Some("BEST_PEER_MEMBER_SPEED_TEST")).unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn the_disk_floor_is_checked_before_the_image_bound_that_depends_on_it() {
        let at = |name: &str| SETTABLE.iter().position(|n| *n == name).unwrap();
        assert!(at("BEST_PEER_MEMBER_DISK_FLOOR") < at("BEST_PEER_MEMBER_IMAGE_BOUND"));
    }

    #[test]
    fn none_of_what_stays_on_the_machine_is_settable() {
        for kept in [
            "BEST_PEER_MEMBER_DOOR",
            "BEST_PEER_MEMBER_ACCOUNT",
            "BEST_PEER_MEMBER_NODE",
            "BEST_PEER_MEMBER_NODE_KEY",
            "BEST_PEER_MEMBER_ONBOARDING_TOKEN",
            "BEST_PEER_MEMBER_DATA",
            "BEST_PEER_MEMBER_REGISTRIES",
            "BEST_PEER_MEMBER_CLEARTEXT",
            "BEST_PEER_MEMBER_RELEASES",
            "BEST_PEER_MEMBER_RUNTIMES",
            "BEST_PEER_MEMBER_DISK_HELPER",
            "BEST_PEER_MEMBER_PINNED",
        ] {
            assert!(!SETTABLE.contains(&kept), "{kept}");
        }
    }
}
