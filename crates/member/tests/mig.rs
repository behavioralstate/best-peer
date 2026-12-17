#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;

use serde_json::{json, Value};
use support::*;
use tokio::sync::oneshot;
use windlet_node_member::Node;
use windlet_node_runtime::ContainerId;

const SMALL: &str = "MIG-test-1g";
const LARGE: &str = "MIG-test-3g";
const A100: &str = "NVIDIA A100-SXM4-80GB";

fn split_card() -> windlet_node_gpu::Fake {
    windlet_node_gpu::Fake::new()
        .with_driver("580.178")
        .with_device(windlet_node_gpu::Fake::mig_instance(SMALL, A100, "1g.10gb", 10, "13.0"))
        .with_device(windlet_node_gpu::Fake::mig_instance(LARGE, A100, "3g.40gb", 40, "13.0"))
}

fn split_engine() -> windlet_node_runtime::Fake {
    windlet_node_runtime::Fake::new(vec![SMALL.into(), LARGE.into()], vec![]).with_open_registry()
}

#[tokio::test]
async fn a_card_split_by_mig_is_reported_as_its_instances_each_a_device_with_its_own_memory() {
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(&fake.url, &[]),
        Arc::new(split_card()),
        Arc::new(split_engine()),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    let sent = fake.received("ReportReadings");
    let devices = sent[0].data()["Devices"].as_array().unwrap().clone();
    assert_eq!(devices.len(), 2, "the instances, and not the card");
    let of = |id: &str| devices.iter().find(|d| d["id"] == id).unwrap().clone();
    for (id, profile, gb) in [(SMALL, "1g.10gb", 10u64), (LARGE, "3g.40gb", 40)] {
        let d = of(id);
        assert_eq!(d["slicing"], "mig");
        assert_eq!(d["name"], format!("{A100} MIG {profile}"));
        assert_eq!(d["memory"]["total_bytes"], gb << 30);
        assert_eq!(d["availability"], json!({ "state": "free" }));
        assert_eq!(d["isolation"], "container");
        assert_eq!(
            d["temperature_c"],
            Value::Null,
            "an instance has no readings of its own"
        );
        assert_eq!(d["utilisation_pct"], Value::Null);
    }
}

#[tokio::test]
async fn orders_on_two_instances_of_one_card_run_side_by_side_each_handed_its_own_instance_alone() {
    let fake = FakePlatform::start().await;
    let engine = Arc::new(split_engine());
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_JOB_MEMORY", "1G")]),
        Arc::new(split_card()),
        engine.clone(),
        quick(),
    )
    .await
    .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(1, placed_with_floor("order-s", SMALL, 256 << 20)).await;
    fake.tell(2, placed_with_floor("order-l", LARGE, 512 << 20)).await;
    let started = |order: &str| {
        fake.facts()
            .into_iter()
            .find(|f| f["correlationid"] == order && f["type"] == "JobStarted")
    };
    assert!(eventually(|| started("order-s").is_some() && started("order-l").is_some()).await);

    let containers: Vec<ContainerId> =
        futures::executor::block_on(windlet_node_runtime::Runtime::running(&*engine)).unwrap();
    assert_eq!(containers.len(), 2, "one order per instance, both at once");
    let mut handed: Vec<(String, Vec<String>)> = containers
        .iter()
        .map(|c| {
            let spec = engine.spec_of(c).unwrap();
            (
                spec.name.unwrap_or_default(),
                spec.devices.iter().map(|d| d.0.clone()).collect(),
            )
        })
        .collect();
    handed.sort();
    assert_eq!(
        handed,
        vec![
            ("order-l".to_string(), vec![LARGE.to_string()]),
            ("order-s".to_string(), vec![SMALL.to_string()]),
        ]
    );

    for c in &containers {
        engine.exit(c, 0, "done").unwrap();
    }
    let finished = |order: &str| {
        fake.facts()
            .iter()
            .any(|f| f["correlationid"] == order && f["type"] == "JobFinished")
    };
    assert!(eventually(|| finished("order-s") && finished("order-l")).await);
    let _ = stop.send(());
    running.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn an_instances_id_reaches_no_log_line_when_the_node_announces_its_devices() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(&fake.url, &[]),
        Arc::new(split_card()),
        Arc::new(split_engine()),
        quick(),
    )
    .await
    .unwrap();
    node.announce(&node.look().unwrap());
    let log = captured.text();
    assert!(log.contains("MIG 1g.10gb") && log.contains("MIG 3g.40gb"), "{log}");
    assert!(!log.contains(SMALL) && !log.contains(LARGE), "{log}");
}
