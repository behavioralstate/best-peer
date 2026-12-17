use std::sync::Arc;

use windlet_node_gpu::{Combined, Gpu, GpuError};

pub struct Chosen {
    pub gpu: Arc<dyn Gpu>,
    pub unread: Option<String>,
}

pub fn chosen(nvidia: Result<Box<dyn Gpu>, GpuError>, amd: Result<Box<dyn Gpu>, GpuError>) -> Result<Chosen, String> {
    match (nvidia, amd) {
        (Ok(nvidia), Ok(amd)) => Ok(Chosen {
            gpu: Arc::new(Combined::new(vec![nvidia, amd])),
            unread: None,
        }),
        (Ok(nvidia), Err(amd)) => Ok(Chosen {
            gpu: Arc::from(nvidia),
            unread: Some(format!("no AMD card is read: {}", unaddressed(&amd.to_string()))),
        }),
        (Err(nvidia), Ok(amd)) => Ok(Chosen {
            gpu: Arc::from(amd),
            unread: Some(format!("no NVIDIA card is read: {}", unaddressed(&nvidia.to_string()))),
        }),
        (Err(nvidia), Err(amd)) => Err(format!(
            "the node runs orders on an NVIDIA card, its driver loaded, or on an AMD card the amdgpu driver runs, with ROCm installed; NVIDIA: {}; AMD: {}",
            unaddressed(&nvidia.to_string()),
            unaddressed(&amd.to_string())
        )),
    }
}

pub fn unread(e: impl std::fmt::Display) -> String {
    unaddressed(&e.to_string())
}

pub fn unaddressed(text: &str) -> String {
    let shape = |w: &[char]| {
        w.len() == 12
            && w.iter().enumerate().all(|(i, c)| match i {
                4 | 7 => *c == ':',
                10 => *c == '.',
                _ => c.is_ascii_hexdigit(),
            })
    };
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < chars.len() {
        if i + 12 <= chars.len() && shape(&chars[i..i + 12]) {
            out.push_str("a card");
            i += 12;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use windlet_node_gpu::{Availability, Compute, Device, DeviceId, Fake, Memory, Slicing, Vendor};

    fn nvidia() -> Result<Box<dyn Gpu>, GpuError> {
        Ok(Box::new(
            Fake::new().with_device(Fake::cuda_card("GPU-1", "A", 24, "13.0")),
        ))
    }

    fn amd() -> Result<Box<dyn Gpu>, GpuError> {
        Ok(Box::new(Fake::new().with_device(Device {
            id: DeviceId("AMD-0000:03:00.0".into()),
            vendor: Vendor::Amd,
            name: "Radeon PRO W7900".into(),
            memory: Memory {
                total_bytes: 48 << 30,
                free_bytes: 47 << 30,
            },
            compute: vec![Compute::Rocm("6.4".into()), Compute::Vulkan],
            temperature_c: None,
            power_w: None,
            utilisation_pct: None,
            energy_j: None,
            slicing: Slicing::None,
            availability: Availability::Free,
        })))
    }

    fn missing(what: &str) -> Result<Box<dyn Gpu>, GpuError> {
        Err(GpuError::NoDriver(what.into()))
    }

    fn ids(chosen: &Chosen) -> Vec<String> {
        chosen
            .gpu
            .snapshot()
            .unwrap()
            .devices
            .into_iter()
            .map(|d| d.id.0)
            .collect()
    }

    #[test]
    fn a_host_is_read_through_the_driver_of_the_cards_it_has_and_both_on_a_host_with_both() {
        let one = chosen(nvidia(), missing("ROCm is not installed on this host")).unwrap();
        assert_eq!(ids(&one), ["GPU-1"]);
        assert_eq!(
            one.unread.as_deref(),
            Some("no AMD card is read: no accelerator driver on this host: ROCm is not installed on this host")
        );
        let other = chosen(missing("the NVIDIA driver is not loaded"), amd()).unwrap();
        assert_eq!(ids(&other), ["AMD-0000:03:00.0"]);
        assert!(other.unread.unwrap().starts_with("no NVIDIA card is read: "));
        let both = chosen(nvidia(), amd()).unwrap();
        assert_eq!(ids(&both), ["GPU-1", "AMD-0000:03:00.0"]);
        assert!(both.unread.is_none());
    }

    #[test]
    fn a_card_that_could_not_be_read_is_told_without_its_address() {
        let e = GpuError::Library("card 0000:c3:00.0: the driver did not say its mem_info_vram_used".into());
        assert_eq!(
            unread(&e),
            "the accelerator library failed: card a card: the driver did not say its mem_info_vram_used"
        );
    }

    #[test]
    fn a_card_address_in_a_drivers_words_is_put_as_a_card() {
        assert_eq!(
            unaddressed("card 0000:c3:00.0: the driver did not say its mem_info_vram_used"),
            "card a card: the driver did not say its mem_info_vram_used"
        );
        assert_eq!(
            unaddressed("AMD-0000:03:00.0 and 0000:0a:00.1."),
            "AMD-a card and a card."
        );
        assert_eq!(unaddressed("ROCm 6.2.0 at 12:30:00.5"), "ROCm 6.2.0 at 12:30:00.5");
        assert_eq!(unaddressed("short 0000:03:00"), "short 0000:03:00");
    }

    #[test]
    fn a_host_with_neither_is_refused_naming_what_each_driver_said() {
        let why = chosen(
            missing("the NVIDIA driver is not loaded"),
            missing("ROCm is not installed"),
        )
        .err()
        .unwrap();
        assert!(why.contains("the NVIDIA driver is not loaded"), "{why}");
        assert!(why.contains("ROCm is not installed"), "{why}");
    }
}
