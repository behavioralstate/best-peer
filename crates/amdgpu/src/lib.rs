//! The [`Gpu`] adapter for AMD cards, through what the amdgpu kernel driver publishes in sysfs: every card it drives
//! is a `card<N>` under `/sys/class/drm`, with its memory, utilisation and, under its hwmon, its temperature, power
//! and, where the driver counts it, its energy.
//! Nothing is loaded: a host without a card driven by amdgpu, or without ROCm installed, is told so and the peer
//! refuses to start, since a GPU host that cannot see its cards is misconfigured, not accelerator-less
//! (`WINDLET_NODE_GPU=none` says the latter). A card's id is `AMD-` and its PCI address, stable across restarts and what
//! the container runtime is handed; its compute API is the host's ROCm release, what a workload's "needs ROCm 6.2"
//! is matched against, and Vulkan. The processes on an AMD card are not listed: [`Gpu::usage`] answers none, so the
//! card is read as unused by its owner. Its reading of sysfs is tested against a recorded tree; the adapter is proven
//! on an AMD host by hand.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use windlet_node_gpu::{Availability, Compute, Device, DeviceId, Gpu, GpuError, Host, Memory, Slicing, Vendor};

/// The prefix of an AMD card's id, before its PCI address.
pub const ID_PREFIX: &str = "AMD-";

pub struct AmdGpu {
    sys: PathBuf,
    rocm: PathBuf,
    pci_ids: Vec<PathBuf>,
}

/// One card the amdgpu driver runs: its directory under `class/drm` and its PCI address.
struct Card {
    dir: PathBuf,
    slot: String,
}

impl AmdGpu {
    /// The host's own sysfs, ROCm at `/opt/rocm`, and the PCI names where the distribution keeps them. `NoDriver`
    /// when no card is driven by amdgpu or ROCm is not installed: the message names which.
    pub fn init() -> Result<Self, GpuError> {
        Self::at(
            Path::new("/sys"),
            Path::new("/opt/rocm"),
            &[
                PathBuf::from("/usr/share/hwdata/pci.ids"),
                PathBuf::from("/usr/share/misc/pci.ids"),
            ],
        )
    }

    /// The adapter over a sysfs at `sys`, a ROCm installed at `rocm`, and the first of `pci_ids` that is there.
    pub fn at(sys: &Path, rocm: &Path, pci_ids: &[PathBuf]) -> Result<Self, GpuError> {
        let gpu = Self {
            sys: sys.to_path_buf(),
            rocm: rocm.to_path_buf(),
            pci_ids: pci_ids.to_vec(),
        };
        if gpu.cards().is_empty() {
            return Err(GpuError::NoDriver(
                "no card on this host is driven by the amdgpu driver".into(),
            ));
        }
        gpu.rocm_release()?;
        Ok(gpu)
    }

    /// The cards the amdgpu driver runs, in the order of their `card<N>`.
    fn cards(&self) -> Vec<Card> {
        let Ok(entries) = fs::read_dir(self.sys.join("class/drm")) else {
            return Vec::new();
        };
        let mut cards: Vec<(u32, Card)> = entries
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                let n: u32 = name.strip_prefix("card")?.parse().ok()?;
                let dir = e.path();
                let uevent = fs::read_to_string(dir.join("device/uevent")).ok()?;
                if field(&uevent, "DRIVER")? != "amdgpu" {
                    return None;
                }
                let slot = field(&uevent, "PCI_SLOT_NAME")?.to_string();
                Some((n, Card { dir, slot }))
            })
            .collect();
        cards.sort_by_key(|(n, _)| *n);
        cards.into_iter().map(|(_, c)| c).collect()
    }

    /// The ROCm release installed, as "major.minor": `.info/version` holds it with a build after a dash.
    fn rocm_release(&self) -> Result<String, GpuError> {
        let file = self.rocm.join(".info/version");
        let text = fs::read_to_string(&file).map_err(|_| {
            GpuError::NoDriver(format!(
                "ROCm is not installed on this host: {} is not there",
                file.display()
            ))
        })?;
        release_of(&text)
            .ok_or_else(|| GpuError::Library(format!("{} says {:?}, not a ROCm release", file.display(), text.trim())))
    }

    /// What a card is called: the name its firmware gives, else the PCI names' for its board, else for its chip,
    /// else its PCI device number.
    fn name_of(&self, device: &Path) -> String {
        if let Some(name) = read(&device.join("product_name")).filter(|n| !n.is_empty()) {
            return name;
        }
        let id = |file: &str| read(&device.join(file)).map(|v| v.trim_start_matches("0x").to_lowercase());
        let chip = id("device").unwrap_or_default();
        let names = self.pci_ids.iter().find_map(|p| fs::read_to_string(p).ok());
        if let Some(names) = names {
            let board = id("subsystem_vendor").zip(id("subsystem_device"));
            if let Some(name) = pci_name(&names, &chip, board) {
                return name;
            }
        }
        format!("AMD GPU 0x{chip}")
    }
}

impl Gpu for AmdGpu {
    fn snapshot(&self) -> Result<Host, GpuError> {
        let rocm = self.rocm_release()?;
        let mut devices = Vec::new();
        for card in self.cards() {
            let device = card.dir.join("device");
            let bytes = |file: &str| {
                read(&device.join(file))
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or_else(|| GpuError::Library(format!("card {}: the driver did not say its {file}", card.slot)))
            };
            let total = bytes("mem_info_vram_total")?;
            let used = bytes("mem_info_vram_used")?;
            let hwmon = hwmon_of(&device);
            let reading = |file: &str| {
                hwmon
                    .as_ref()
                    .and_then(|h| read(&h.join(file)))
                    .and_then(|v| v.parse::<f64>().ok())
            };
            devices.push(Device {
                id: DeviceId(format!("{ID_PREFIX}{}", card.slot)),
                vendor: Vendor::Amd,
                name: self.name_of(&device),
                memory: Memory {
                    total_bytes: total,
                    free_bytes: total.saturating_sub(used),
                },
                compute: vec![Compute::Rocm(rocm.clone()), Compute::Vulkan],
                temperature_c: reading("temp1_input").map(|m| (m / 1000.0) as f32),
                power_w: reading("power1_average")
                    .or_else(|| reading("power1_input"))
                    .map(|uw| (uw / 1_000_000.0) as f32),
                utilisation_pct: read(&device.join("gpu_busy_percent"))
                    .and_then(|v| v.parse::<u32>().ok())
                    .map(|p| p.min(100) as u8),
                energy_j: reading("energy1_input").map(|uj| uj / 1_000_000.0),
                slicing: Slicing::None,
                availability: Availability::Free,
            });
        }
        Ok(Host {
            driver: read(&self.sys.join("module/amdgpu/version")).filter(|v| !v.is_empty()),
            devices,
            observed_at: SystemTime::now(),
        })
    }
}

fn read(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok().map(|v| v.trim().to_string())
}

/// The value of `name` in a uevent file's `NAME=value` lines.
fn field<'a>(uevent: &'a str, name: &str) -> Option<&'a str> {
    uevent
        .lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix('='))
        .map(str::trim)
}

/// The card's hwmon directory, where its temperature and power are.
fn hwmon_of(device: &Path) -> Option<PathBuf> {
    let mut dirs: Vec<PathBuf> = fs::read_dir(device.join("hwmon"))
        .ok()?
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("hwmon"))
        .map(|e| e.path())
        .collect();
    dirs.sort();
    dirs.into_iter().next()
}

/// "6.2.0-66" is release "6.2"; anything that does not start with two dotted numbers is none.
fn release_of(text: &str) -> Option<String> {
    let version = text.trim().split(['-', ' ']).next()?;
    let mut parts = version.split('.');
    let major: u32 = parts.next()?.parse().ok()?;
    let minor: u32 = parts.next()?.parse().ok()?;
    Some(format!("{major}.{minor}"))
}

/// The name the PCI names file gives AMD's (vendor 1002) chip `chip`, the board's own name where `board` (its
/// subsystem vendor and device) is listed under the chip.
fn pci_name(names: &str, chip: &str, board: Option<(String, String)>) -> Option<String> {
    let mut in_amd = false;
    let mut chip_name = None;
    for line in names.lines() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        if !line.starts_with('\t') {
            if chip_name.is_some() {
                break;
            }
            in_amd = line.starts_with("1002 ");
            continue;
        }
        if !in_amd {
            continue;
        }
        if let Some(sub) = line.strip_prefix("\t\t") {
            if chip_name.is_none() {
                continue;
            }
            let mut words = sub.splitn(3, char::is_whitespace).filter(|w| !w.is_empty());
            let (Some(v), Some(d)) = (words.next(), words.next()) else {
                continue;
            };
            if board.as_ref().is_some_and(|(bv, bd)| bv == v && bd == d) {
                return sub.get(v.len() + 1 + d.len()..).map(|n| n.trim().to_string());
            }
        } else if chip_name.is_some() {
            break;
        } else if let Some(rest) = line.strip_prefix('\t').and_then(|l| l.strip_prefix(chip)) {
            if rest.starts_with(char::is_whitespace) {
                chip_name = Some(rest.trim().to_string());
            }
        }
    }
    chip_name
}

#[cfg(test)]
mod tests {
    use super::*;

    const PCI_IDS: &str = "# pci.ids\n\
1000  Broadcom / LSI\n\
\t0001  53c810\n\
1002  Advanced Micro Devices, Inc. [AMD/ATI]\n\
\t1681  Rembrandt [Radeon 680M]\n\
\t744c  Navi 31 [Radeon RX 7900 XT/7900 XTX/7900 GRE/7900M]\n\
\t\t1002 0e3b  Radeon PRO W7900\n\
\t\t1002 0e3c  Radeon RX 7900 XTX\n\
\t7480  Navi 33\n\
10de  NVIDIA Corporation\n\
\t2684  AD102 [GeForce RTX 4090]\n";

    struct Tree(tempfile::TempDir);

    impl Tree {
        fn new() -> Self {
            Tree(tempfile::tempdir().unwrap())
        }
        fn sys(&self) -> PathBuf {
            self.0.path().join("sys")
        }
        fn rocm(&self) -> PathBuf {
            self.0.path().join("rocm")
        }
        fn ids(&self) -> PathBuf {
            self.0.path().join("pci.ids")
        }
        fn put(&self, rel: &str, text: &str) {
            let path = self.0.path().join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, text).unwrap();
        }
        fn card(&self, n: u32, driver: &str, slot: &str, files: &[(&str, &str)]) {
            let device = format!("sys/class/drm/card{n}/device");
            self.put(
                &format!("{device}/uevent"),
                &format!("DRIVER={driver}\nPCI_CLASS=30000\nPCI_SLOT_NAME={slot}\n"),
            );
            for (file, text) in files {
                self.put(&format!("{device}/{file}"), &format!("{text}\n"));
            }
        }
        fn gpu(&self) -> Result<AmdGpu, GpuError> {
            AmdGpu::at(&self.sys(), &self.rocm(), &[self.0.path().join("none"), self.ids()])
        }
    }

    fn w7900(tree: &Tree, n: u32, slot: &str) {
        tree.card(
            n,
            "amdgpu",
            slot,
            &[
                ("mem_info_vram_total", "51522830336"),
                ("mem_info_vram_used", "1522830336"),
                ("gpu_busy_percent", "37"),
                ("device", "0x744c"),
                ("subsystem_vendor", "0x1002"),
                ("subsystem_device", "0x0e3b"),
                ("hwmon/hwmon3/temp1_input", "45000"),
                ("hwmon/hwmon3/power1_average", "87000000"),
                ("hwmon/hwmon3/energy1_input", "1500000000"),
            ],
        );
    }

    #[test]
    fn each_amdgpu_card_is_a_device_with_its_memory_readings_and_the_rocm_release_and_nothing_else_is() {
        let tree = Tree::new();
        tree.put("rocm/.info/version", "6.2.0-66\n");
        tree.put("pci.ids", PCI_IDS);
        tree.put("sys/module/amdgpu/version", "6.8.5\n");
        w7900(&tree, 1, "0000:c3:00.0");
        tree.card(
            0,
            "amdgpu",
            "0000:03:00.0",
            &[
                ("mem_info_vram_total", "25753026560"),
                ("mem_info_vram_used", "25753026560"),
                ("device", "0x7480"),
                ("product_name", "AMD Instinct MI210"),
                ("hwmon/hwmon1/power1_input", "15000000"),
            ],
        );
        tree.card(2, "nvidia", "0000:41:00.0", &[("mem_info_vram_total", "1")]);
        tree.put(
            "sys/class/drm/renderD128/device/uevent",
            "DRIVER=amdgpu\nPCI_SLOT_NAME=0000:03:00.0\n",
        );
        tree.put("sys/class/drm/card1-DP-1/status", "connected\n");

        let host = tree.gpu().unwrap().snapshot().unwrap();
        assert_eq!(host.driver.as_deref(), Some("6.8.5"));
        let ids: Vec<&str> = host.devices.iter().map(|d| d.id.0.as_str()).collect();
        assert_eq!(
            ids,
            ["AMD-0000:03:00.0", "AMD-0000:c3:00.0"],
            "by card number, amdgpu's alone"
        );

        let mi = &host.devices[0];
        assert_eq!(mi.name, "AMD Instinct MI210", "the firmware's own name first");
        assert_eq!(mi.memory.free_bytes, 0);
        assert_eq!(mi.power_w, Some(15.0), "the instant reading where no average is");
        assert_eq!(
            (mi.temperature_c, mi.utilisation_pct),
            (None, None),
            "what the driver does not say stays unsaid"
        );

        let w = &host.devices[1];
        assert_eq!(w.vendor, Vendor::Amd);
        assert_eq!(w.name, "Radeon PRO W7900", "the board's name under its chip");
        assert_eq!(w.memory.total_bytes, 51522830336);
        assert_eq!(w.memory.free_bytes, 50_000_000_000);
        assert_eq!(w.compute, vec![Compute::Rocm("6.2".into()), Compute::Vulkan]);
        assert_eq!(
            (w.temperature_c, w.power_w, w.utilisation_pct),
            (Some(45.0), Some(87.0), Some(37))
        );
        assert_eq!(w.slicing, Slicing::None);
        assert_eq!(
            (w.energy_j, mi.energy_j),
            (Some(1500.0), None),
            "joules where the driver counts them"
        );

        assert_eq!(host.fit(&Compute::Rocm("6.0".into()), 1 << 30).len(), 1);
        assert_eq!(host.fit(&Compute::Rocm("6.3".into()), 1).len(), 0);
        assert!(tree.gpu().unwrap().usage().unwrap().is_empty());
    }

    #[test]
    fn a_card_is_named_by_its_chip_and_else_by_its_number_when_no_name_is_listed() {
        let tree = Tree::new();
        tree.put("rocm/.info/version", "6.4.1\n");
        tree.put("pci.ids", PCI_IDS);
        let card = |n: u32, chip: &str| {
            tree.card(
                n,
                "amdgpu",
                &format!("0000:0{n}:00.0"),
                &[
                    ("mem_info_vram_total", "100"),
                    ("mem_info_vram_used", "1"),
                    ("device", chip),
                    ("subsystem_vendor", "0x1462"),
                    ("subsystem_device", "0x5300"),
                ],
            )
        };
        card(0, "0x744c");
        card(1, "0x1681");
        card(2, "0x9999");
        let names: Vec<String> = tree
            .gpu()
            .unwrap()
            .snapshot()
            .unwrap()
            .devices
            .into_iter()
            .map(|d| d.name)
            .collect();
        assert_eq!(
            names,
            [
                "Navi 31 [Radeon RX 7900 XT/7900 XTX/7900 GRE/7900M]",
                "Rembrandt [Radeon 680M]",
                "AMD GPU 0x9999"
            ]
        );
    }

    #[test]
    fn a_host_without_an_amdgpu_card_or_without_rocm_is_refused_and_told_which() {
        let tree = Tree::new();
        let none = tree.gpu().err().unwrap().to_string();
        assert!(
            none.contains("no card on this host is driven by the amdgpu driver"),
            "{none}"
        );

        tree.card(0, "nvidia", "0000:01:00.0", &[]);
        assert!(tree.gpu().is_err(), "a card of another driver is not one");

        w7900(&tree, 1, "0000:02:00.0");
        let no_rocm = tree.gpu().err().unwrap();
        assert!(matches!(no_rocm, GpuError::NoDriver(_)));
        assert!(no_rocm.to_string().contains("ROCm is not installed"), "{no_rocm}");

        tree.put("rocm/.info/version", "nightly\n");
        assert!(matches!(tree.gpu().err().unwrap(), GpuError::Library(_)));

        tree.put("rocm/.info/version", "7.0.1-12\n");
        assert_eq!(
            tree.gpu().unwrap().snapshot().unwrap().devices[0].compute[0],
            Compute::Rocm("7.0".into())
        );
    }

    #[test]
    fn a_card_that_cannot_say_its_memory_fails_the_snapshot_loudly() {
        let tree = Tree::new();
        tree.put("rocm/.info/version", "6.2.0\n");
        tree.card(0, "amdgpu", "0000:03:00.0", &[("mem_info_vram_total", "100")]);
        let err = tree.gpu().unwrap().snapshot().unwrap_err().to_string();
        assert!(
            err.contains("0000:03:00.0") && err.contains("mem_info_vram_used"),
            "{err}"
        );
    }

    #[test]
    fn a_rocm_release_is_its_major_and_minor() {
        assert_eq!(release_of("6.2.0-66\n").as_deref(), Some("6.2"));
        assert_eq!(release_of("6.4").as_deref(), Some("6.4"));
        assert_eq!(release_of("6"), None);
        assert_eq!(release_of(""), None);
    }
}
