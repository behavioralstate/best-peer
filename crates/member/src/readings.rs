use serde_json::{json, Value};
use windlet_node_gpu::Host;
use windlet_node_runtime::Isolation;

pub fn devices(host: &Host, isolation: Isolation) -> Vec<Value> {
    host.devices
        .iter()
        .filter_map(|d| serde_json::to_value(d).ok())
        .map(|mut d| {
            d["isolation"] = json!(isolation.name());
            d
        })
        .collect()
}

pub fn gib(bytes: u64) -> String {
    let g = bytes as f64 / (1u64 << 30) as f64;
    if g >= 10.0 {
        format!("{g:.0} GiB")
    } else {
        format!("{g:.1} GiB")
    }
}

pub fn described(host: &Host) -> Vec<String> {
    host.devices
        .iter()
        .map(|d| {
            let compute: Vec<String> = d
                .compute
                .iter()
                .filter_map(|c| match serde_json::to_value(c).ok()? {
                    Value::Object(o) => Some(match (o.get("api"), o.get("version")) {
                        (Some(Value::String(a)), Some(Value::String(v))) => format!("{a} {v}"),
                        (Some(Value::String(a)), _) => a.clone(),
                        _ => return None,
                    }),
                    _ => None,
                })
                .collect();
            format!("{} ({}, {})", d.name, gib(d.memory.total_bytes), compute.join(", "))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use windlet_node_gpu::{Fake, Gpu};

    #[test]
    fn a_device_is_the_gpu_crates_shape_with_its_isolation_beside_it() {
        let host = Fake::new()
            .with_driver("580.95")
            .with_device(Fake::cuda_card("gpu-0", "NVIDIA GeForce RTX 5090", 32, "13.0"))
            .snapshot()
            .unwrap();
        let d = &devices(&host, Isolation::UserNamespace)[0];
        assert_eq!(d["id"], "gpu-0");
        assert_eq!(d["vendor"], "nvidia");
        assert_eq!(d["name"], "NVIDIA GeForce RTX 5090");
        assert_eq!(d["memory"]["total_bytes"], 32u64 << 30);
        assert_eq!(d["compute"][0], json!({ "api": "cuda", "version": "13.0" }));
        assert_eq!(d["compute"][1], json!({ "api": "vulkan" }));
        assert_eq!(d["slicing"], "none");
        assert_eq!(d["availability"], json!({ "state": "free" }));
        assert_eq!(d["isolation"], "user-namespace");
        assert_eq!(
            described(&host),
            vec!["NVIDIA GeForce RTX 5090 (32 GiB, cuda 13.0, vulkan)"]
        );
    }
}
