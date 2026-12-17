use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use windlet_node_gpu::{Availability, DeviceId, Host, Usage};

use crate::settings::parse_memory;

pub const LONGEST: Duration = Duration::from_secs(366 * 24 * 3600);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Thresholds {
    pub memory_bytes: u64,
    pub utilisation_pct: u8,
    pub busy_after: Duration,
    pub free_after: Duration,
}

impl Default for Thresholds {
    fn default() -> Self {
        Self {
            memory_bytes: 2 << 30,
            utilisation_pct: 30,
            busy_after: Duration::from_secs(30),
            free_after: Duration::from_secs(300),
        }
    }
}

pub fn thresholds(
    busy: Option<&str>,
    memory: Option<&str>,
    utilisation: Option<&str>,
    busy_after: Option<&str>,
    free_after: Option<&str>,
) -> Result<Option<Thresholds>, String> {
    let on = match busy.map(str::trim) {
        None | Some("") | Some("on") => true,
        Some("off") => false,
        Some(other) => {
            return Err(format!(
                "WINDLET_NODE_MEMBER_BUSY={other:?} is not a setting: on (the default) finds when the owner uses a card, off never does"
            ))
        }
    };
    let mut t = Thresholds::default();
    if let Some(m) = memory {
        t.memory_bytes = parse_memory(m).map_err(|why| format!("WINDLET_NODE_MEMBER_BUSY_MEMORY: {why}"))?;
    }
    if let Some(u) = utilisation {
        t.utilisation_pct = match u.trim().parse::<u8>() {
            Ok(n) if n <= 100 => n,
            _ => {
                return Err(format!(
                    "WINDLET_NODE_MEMBER_BUSY_UTILISATION={u:?} is not a percentage: write a whole number from 0 to 100"
                ))
            }
        };
    }
    if let Some(a) = busy_after {
        t.busy_after = parse_duration(a).map_err(|why| format!("WINDLET_NODE_MEMBER_BUSY_AFTER: {why}"))?;
    }
    if let Some(f) = free_after {
        t.free_after = parse_duration(f).map_err(|why| format!("WINDLET_NODE_MEMBER_FREE_AFTER: {why}"))?;
    }
    Ok(on.then_some(t))
}

pub fn parse_duration(text: &str) -> Result<Duration, String> {
    let t = text.trim().to_ascii_lowercase();
    let (digits, unit) = match t.chars().last() {
        Some(c) if c.is_ascii_alphabetic() => (&t[..t.len() - 1], Some(c)),
        _ => (t.as_str(), None),
    };
    let n: u64 = digits
        .parse()
        .map_err(|_| format!("{text:?} is not a span of time: write 30s, 5m, 1h or a number of seconds"))?;
    let factor: u64 = match unit {
        None | Some('s') => 1,
        Some('m') => 60,
        Some('h') => 3600,
        Some('d') => 24 * 3600,
        Some(u) => return Err(format!("{u} is not a unit of time: s, m, h or d")),
    };
    match n.checked_mul(factor).map(Duration::from_secs) {
        Some(d) if d.is_zero() => Err(format!("{text:?} is not a span of time above zero")),
        Some(d) if d <= LONGEST => Ok(d),
        _ => Err(format!("{text:?} is longer than a year")),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reading {
    pub device: DeviceId,
    pub memory_bytes: u64,
    pub utilisation_pct: u8,
}

pub fn readings(usage: &[Usage], mine: Option<&[u32]>, running: &HashSet<DeviceId>) -> Vec<Reading> {
    usage
        .iter()
        .filter(|u| mine.is_some() || !running.contains(&u.device))
        .map(|u| {
            let theirs: Vec<_> = u
                .processes
                .iter()
                .filter(|p| !mine.is_some_and(|mine| mine.contains(&p.pid)))
                .collect();
            Reading {
                device: u.device.clone(),
                memory_bytes: theirs.iter().filter_map(|p| p.memory_bytes).sum(),
                utilisation_pct: theirs
                    .iter()
                    .map(|p| u32::from(p.utilisation_pct.unwrap_or(0)))
                    .sum::<u32>()
                    .min(100) as u8,
            }
        })
        .collect()
}

#[derive(Default)]
struct Seen {
    over_since: Option<Instant>,
    under_since: Option<Instant>,
    busy: bool,
}

pub struct Watch {
    pub thresholds: Thresholds,
    seen: Mutex<HashMap<DeviceId, Seen>>,
}

impl Watch {
    pub fn new(thresholds: Thresholds) -> Self {
        Self {
            thresholds,
            seen: Mutex::new(HashMap::new()),
        }
    }

    pub fn observe(&self, now: Instant, readings: &[Reading]) {
        let t = &self.thresholds;
        let mut seen = self.seen.lock().unwrap();
        let read: HashMap<&DeviceId, &Reading> = readings.iter().map(|r| (&r.device, r)).collect();
        for r in readings {
            seen.entry(r.device.clone()).or_default();
        }
        for (device, s) in seen.iter_mut() {
            let over = read
                .get(device)
                .is_some_and(|r| r.memory_bytes > t.memory_bytes || r.utilisation_pct > t.utilisation_pct);
            if over {
                s.under_since = None;
                let since = *s.over_since.get_or_insert(now);
                if !s.busy && now.duration_since(since) >= t.busy_after {
                    s.busy = true;
                }
            } else {
                s.over_since = None;
                let since = *s.under_since.get_or_insert(now);
                if s.busy && now.duration_since(since) >= t.free_after {
                    s.busy = false;
                }
            }
        }
    }

    pub fn in_use(&self, device: &DeviceId) -> bool {
        self.seen.lock().unwrap().get(device).is_some_and(|s| s.busy)
    }

    pub fn annotate(&self, host: &mut Host) {
        for d in &mut host.devices {
            d.availability = if self.in_use(&d.id) {
                Availability::Busy {
                    until: None,
                    reason: None,
                }
            } else {
                Availability::Free
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use windlet_node_gpu::{Fake, Gpu, Process};

    const GB: u64 = 1 << 30;

    fn reading(memory_bytes: u64, utilisation_pct: u8) -> Vec<Reading> {
        vec![Reading {
            device: "gpu-0".into(),
            memory_bytes,
            utilisation_pct,
        }]
    }

    #[test]
    fn a_device_turns_busy_only_after_the_owners_use_lasts_and_free_only_after_a_quiet_period() {
        let w = Watch::new(Thresholds::default());
        let t0 = Instant::now();
        let gpu: DeviceId = "gpu-0".into();
        w.observe(t0, &reading(3 * GB, 0));
        assert!(!w.in_use(&gpu), "over the memory threshold, not yet for long enough");
        w.observe(t0 + Duration::from_secs(29), &reading(3 * GB, 0));
        assert!(!w.in_use(&gpu));
        w.observe(t0 + Duration::from_secs(30), &reading(3 * GB, 0));
        assert!(w.in_use(&gpu), "thirty seconds over: busy");
        w.observe(t0 + Duration::from_secs(31), &reading(0, 0));
        w.observe(t0 + Duration::from_secs(200), &reading(0, 50));
        assert!(w.in_use(&gpu), "a pause shorter than the quiet period keeps it busy");
        w.observe(t0 + Duration::from_secs(201), &reading(0, 0));
        w.observe(t0 + Duration::from_secs(500), &reading(0, 0));
        assert!(w.in_use(&gpu));
        w.observe(t0 + Duration::from_secs(501), &reading(0, 0));
        assert!(!w.in_use(&gpu), "five minutes under both: free");
    }

    #[test]
    fn the_desktop_alone_never_turns_a_device_busy_and_compute_alone_does() {
        let w = Watch::new(Thresholds::default());
        let t0 = Instant::now();
        let gpu: DeviceId = "gpu-0".into();
        for s in 0..120 {
            w.observe(t0 + Duration::from_secs(s), &reading(300 << 20, 2));
        }
        assert!(
            !w.in_use(&gpu),
            "a compositor's few hundred MiB and a trickle of compute"
        );
        w.observe(t0 + Duration::from_secs(200), &reading(GB, 31));
        w.observe(t0 + Duration::from_secs(230), &reading(GB, 31));
        assert!(w.in_use(&gpu), "above 30% of the compute for thirty seconds");
        let at_threshold = Watch::new(Thresholds::default());
        at_threshold.observe(t0, &reading(2 * GB, 30));
        at_threshold.observe(t0 + Duration::from_secs(60), &reading(2 * GB, 30));
        assert!(!at_threshold.in_use(&gpu), "more than the thresholds, not as much");
    }

    #[test]
    fn a_device_no_longer_read_counts_as_quiet() {
        let w = Watch::new(Thresholds::default());
        let t0 = Instant::now();
        w.observe(t0, &reading(3 * GB, 0));
        w.observe(t0 + Duration::from_secs(30), &reading(3 * GB, 0));
        assert!(w.in_use(&"gpu-0".into()));
        w.observe(t0 + Duration::from_secs(31), &[]);
        w.observe(t0 + Duration::from_secs(331), &[]);
        assert!(!w.in_use(&"gpu-0".into()));
    }

    fn usage(pairs: &[(u32, u64, u8)]) -> Vec<Usage> {
        vec![Usage {
            device: "gpu-0".into(),
            processes: pairs
                .iter()
                .map(|&(pid, m, u)| Process {
                    pid,
                    memory_bytes: Some(m),
                    utilisation_pct: Some(u),
                })
                .collect(),
        }]
    }

    #[test]
    fn the_nodes_own_processes_are_never_the_owners_use() {
        let u = usage(&[(100, 300 << 20, 1), (4120, 20 * GB, 90), (7000, 3 * GB, 40)]);
        let r = readings(&u, Some(&[4120]), &HashSet::new());
        assert_eq!(r[0].memory_bytes, (300 << 20) + 3 * GB);
        assert_eq!(r[0].utilisation_pct, 41);
        let busy_game = usage(&[(1, 0, 70), (2, 0, 70)]);
        assert_eq!(readings(&busy_game, Some(&[]), &HashSet::new())[0].utilisation_pct, 100);
    }

    #[test]
    fn an_engine_that_cannot_name_its_processes_leaves_the_devices_the_node_runs_on_unread() {
        let u = usage(&[(4120, 20 * GB, 90)]);
        let running: HashSet<DeviceId> = ["gpu-0".into()].into();
        assert!(
            readings(&u, None, &running).is_empty(),
            "its own container would read as the owner"
        );
        assert_eq!(readings(&u, None, &HashSet::new())[0].memory_bytes, 20 * GB);
    }

    #[test]
    fn a_device_the_owner_uses_is_told_busy_with_no_end_and_the_others_free() {
        let fake = Fake::new()
            .with_device(Fake::cuda_card("gpu-0", "A", 24, "12.4"))
            .with_device(Fake::cuda_card("gpu-1", "B", 24, "12.4"));
        let mut host = fake.snapshot().unwrap();
        let w = Watch::new(Thresholds {
            busy_after: Duration::ZERO,
            ..Thresholds::default()
        });
        w.observe(
            Instant::now(),
            &[Reading {
                device: "gpu-1".into(),
                memory_bytes: 8 * GB,
                utilisation_pct: 0,
            }],
        );
        w.annotate(&mut host);
        let of = |id: &str| host.devices.iter().find(|d| d.id.0 == id).unwrap().availability.clone();
        assert_eq!(of("gpu-0"), Availability::Free);
        assert_eq!(
            of("gpu-1"),
            Availability::Busy {
                until: None,
                reason: None
            }
        );
    }

    #[test]
    fn the_owners_thresholds_are_read_and_a_value_that_does_not_read_is_refused_by_name() {
        assert_eq!(
            thresholds(None, None, None, None, None).unwrap(),
            Some(Thresholds::default())
        );
        assert_eq!(thresholds(Some("off"), Some("4G"), None, None, None).unwrap(), None);
        assert!(
            thresholds(Some("off"), Some("nonsense"), None, None, None)
                .unwrap_err()
                .contains("WINDLET_NODE_MEMBER_BUSY_MEMORY"),
            "a typo is told while owner use is off, not once it is turned on"
        );
        let t = thresholds(Some("on"), Some("4G"), Some("50"), Some("1m"), Some("10m"))
            .unwrap()
            .unwrap();
        assert_eq!(
            t,
            Thresholds {
                memory_bytes: 4 * GB,
                utilisation_pct: 50,
                busy_after: Duration::from_secs(60),
                free_after: Duration::from_secs(600)
            }
        );
        assert!(thresholds(Some("maybe"), None, None, None, None)
            .unwrap_err()
            .contains("WINDLET_NODE_MEMBER_BUSY="));
        assert!(thresholds(None, Some("lots"), None, None, None)
            .unwrap_err()
            .contains("WINDLET_NODE_MEMBER_BUSY_MEMORY"));
        assert!(thresholds(None, None, Some("101"), None, None)
            .unwrap_err()
            .contains("WINDLET_NODE_MEMBER_BUSY_UTILISATION"));
        assert!(thresholds(None, None, None, Some("soon"), None)
            .unwrap_err()
            .contains("WINDLET_NODE_MEMBER_BUSY_AFTER"));
        assert!(thresholds(None, None, None, None, Some("0"))
            .unwrap_err()
            .contains("WINDLET_NODE_MEMBER_FREE_AFTER"));
    }
}
