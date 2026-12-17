#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use support::*;
use tokio::sync::oneshot;
use windlet_node_member::Node;

#[tokio::test(flavor = "current_thread")]
async fn an_engine_error_naming_the_device_reaches_neither_the_log_nor_the_reason_with_its_id() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(
        1,
        placed("order-1", NODE, "GPU-unknown-7", "ghcr.io/example/train:1", &[]),
    )
    .await;
    assert!(eventually(|| fake.fact_types().contains(&"JobFailed".to_string())).await);
    let _ = stop.send(());
    running.await.unwrap();
    let failed = fake.facts().into_iter().find(|f| f["type"] == "JobFailed").unwrap();
    let reason = failed["data"]["reason"].as_str().unwrap();
    assert_eq!(reason, windlet_node_member::node::DEVICE_UNAVAILABLE);
    assert_eq!(reason, "the device is not available to this engine");
    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains("the order's container did not start"), "{log}");
    assert!(!log.contains("GPU-unknown-7"), "{log}");
}

fn own_line(message: &str) -> windlet_node_member::node_logs::Line {
    windlet_node_member::node_logs::Line {
        at: "2026-11-01T09:00:00Z".into(),
        level: "Information",
        target: "windlet_node_member::node".into(),
        message: message.into(),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn the_nodes_own_lines_go_with_its_key_held_while_the_platform_cannot_take_them_and_dropped_when_it_refuses_them()
{
    use windlet_node_member::node_logs::{Lines, NodeLogs};
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    let platform =
        windlet_node_member::platform::Platform::new(&settings(&fake.url, &[]), Duration::from_millis(500)).unwrap();
    let lines = Lines::default();
    let logs = NodeLogs::start(platform, lines.clone(), Duration::from_secs(3600));

    lines.hold(own_line("first"));
    fake.answer_next("ReportNodeLogs", 503, "");
    assert!(!logs.ship_once().await, "a 503 is a try again");
    assert_eq!(lines.pending(), 1, "the line is held");

    assert!(logs.flush(Duration::from_secs(2)).await);
    let sent = fake.received("ReportNodeLogs");
    let taken = sent.last().unwrap();
    assert_eq!(taken.key.as_deref(), Some(KEY));
    assert_eq!(taken.data()["Node"], NODE);
    assert_eq!(taken.data()["Lines"][0]["Message"], "first");
    assert_eq!(taken.data()["Lines"][0]["Level"], "Information");
    assert_eq!(taken.data()["Lines"][0]["Target"], "windlet_node_member::node");
    assert_eq!(lines.pending(), 0);

    lines.hold(own_line("refused"));
    fake.answer_next("ReportNodeLogs", 400, r#"{"error":"Lines: refused"}"#);
    assert!(logs.ship_once().await);
    assert_eq!(lines.pending(), 0, "a refused report is never sent again");
    lines.hold(own_line("refused too"));
    fake.answer_next("ReportNodeLogs", 400, r#"{"error":"Lines: refused"}"#);
    assert!(logs.ship_once().await);
    assert_eq!(
        captured.text().matches("refused the node's log lines").count(),
        1,
        "said once"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn the_key_never_appears_in_any_log_line_whatever_happens() {
    let captured = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let fake = FakePlatform::start().await;
    fake.answer_next(
        "ReportReadings",
        403,
        r#"{"error":"the node's key does not open this account"}"#,
    );
    fake.answer_next("ReportFacts", 503, "");
    fake.answer_next("ReportFacts", 400, r#"{"error":"Facts: refused"}"#);
    let engine = Arc::new(engine());
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), engine.clone(), quick())
        .await
        .unwrap();
    node.announce(&node.look().unwrap());
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(
        1,
        placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &["--once"]),
    )
    .await;
    fake.tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| fake.fact_types().contains(&"JobStarted".to_string())).await);
    fake.tell(
        3,
        platform_event(
            "JobStopping",
            "order-1",
            json!({ "job": "order-1", "peer": NODE, "reason": "stopped by its client" }),
        ),
    )
    .await;
    assert!(eventually(|| fake.fact_types().contains(&"JobStopped".to_string())).await);
    fake.drop_stream();
    assert!(eventually(|| fake.streams_opened().len() >= 2).await);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let _ = stop.send(());
    running.await.unwrap();

    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains("windlet-node-member is on the platform"), "{log}");
    assert!(
        log.contains(&format!("build=\"{}\"", windlet_node_member::build().unwrap())),
        "{log}"
    );
    assert!(log.contains("run as uid 65534:65534 with /tmp as its home"), "{log}");
    assert!(log.contains("an order was placed on this node"), "{log}");
    assert!(log.contains("the platform refused the readings"), "{log}");
    assert!(log.contains("the platform refused the facts"), "{log}");
    assert!(log.contains("lost the platform's stream"), "{log}");
    assert!(!log.contains(KEY), "the key is in the log:\n{log}");
    assert!(!log.contains(ACCOUNT), "the account is in the log:\n{log}");
    assert!(!log.contains(DEVICE), "a device's id is in the log:\n{log}");
}

#[tokio::test(flavor = "current_thread")]
async fn the_room_on_the_engines_disk_is_told_at_start_and_a_node_that_will_refuse_every_order_says_so() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    let engine = Arc::new(engine());
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), engine.clone(), quick())
        .await
        .unwrap();
    engine.set_image_room(Some(50 << 30));
    node.announce_room().await;
    engine.set_image_room(Some((50 << 30) - 1));
    node.announce_room().await;
    engine.set_image_room(None);
    node.announce_room().await;
    let off = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DISK_FLOOR", "0")]),
        Arc::new(card()),
        engine.clone(),
        quick(),
    )
    .await
    .unwrap();
    off.announce_room().await;
    let log = captured.text();
    assert!(log.contains("the engine's disk has room for images"), "{log}");
    assert!(
        log.contains("less free than WINDLET_NODE_MEMBER_DISK_FLOOR: an order is refused unless letting go"),
        "{log}"
    );
    assert!(
        log.contains("did not say how much room its disk has: every order is refused"),
        "{log}"
    );
    assert!(
        log.contains("WINDLET_NODE_MEMBER_DISK_FLOOR=0: the room on the engine's disk is not checked"),
        "{log}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_smallest_size_still_set_is_named_at_start_as_no_longer_read() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    for (pairs, said) in [
        (&[][..], false),
        (&[("WINDLET_NODE_MEMBER_SMALLEST_SIZE", "large")][..], true),
    ] {
        let node = Node::new(
            settings(&fake.url, pairs),
            Arc::new(card()),
            Arc::new(engine()),
            quick(),
        )
        .await
        .unwrap();
        node.announce(&node.look().unwrap());
        let warned = captured
            .text()
            .contains("WINDLET_NODE_MEMBER_SMALLEST_SIZE is no longer read");
        assert_eq!(warned, said, "{pairs:?}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_job_memory_under_the_smallest_sizes_floor_is_named_at_start() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    for memory in [16u64 << 30, (16 << 30) - 1] {
        let mut given = settings(&fake.url, &[]);
        given.job_memory_bytes = memory;
        let node = Node::new(given, Arc::new(card()), Arc::new(engine()), quick())
            .await
            .unwrap();
        node.announce(&node.look().unwrap());
        let warned = captured
            .text()
            .contains("WINDLET_NODE_MEMBER_JOB_MEMORY is under the smallest size's host memory floor");
        assert_eq!(warned, memory < 16 << 30, "{memory}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_lone_star_and_a_registry_named_with_its_default_port_are_warned_at_start() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    for registries in ["ghcr.io:443,docker.io", "*", "docker.io,ghcr.io"] {
        let node = Node::new(
            settings(&fake.url, &[("WINDLET_NODE_MEMBER_REGISTRIES", registries)]),
            Arc::new(card()),
            Arc::new(engine()),
            quick(),
        )
        .await
        .unwrap();
        node.announce(&node.look().unwrap());
    }
    let log = captured.text();
    assert_eq!(log.matches("with its scheme's default port").count(), 1, "{log}");
    assert!(log.contains("registry=ghcr.io:443"), "{log}");
    assert_eq!(
        log.matches("WINDLET_NODE_MEMBER_REGISTRIES=*: any registry is allowed")
            .count(),
        1,
        "{log}"
    );
    assert!(
        log.contains("registries=docker.io,ghcr.io,registry.door.example\n"),
        "{log}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn what_a_client_wrote_reaches_the_log_with_its_control_characters_escaped() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(
        1,
        placed("order-1", NODE, DEVICE, "ghcr.io/x\u{1b}[2J\nINFO forged line", &[]),
    )
    .await;
    assert!(eventually(|| fake.fact_types().contains(&"JobFailed".to_string())).await);
    fake.tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| fake.fact_types().contains(&"JobStarted".to_string())).await);
    fake.tell(
        3,
        platform_event(
            "JobStopping",
            "order-2",
            json!({ "job": "order-2", "peer": NODE, "reason": "stopped\u{1b}[2J\nINFO forged reason" }),
        ),
    )
    .await;
    assert!(eventually(|| fake.fact_types().contains(&"JobStopped".to_string())).await);
    let _ = stop.send(());
    running.await.unwrap();
    let log = captured.text();
    assert!(!log.contains('\u{1b}'), "{log}");
    assert!(!log.contains("\nINFO forged"), "{log}");
    assert!(log.contains("forged line") && log.contains("forged reason"), "{log}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_run_whose_output_is_still_being_read_at_stop_is_said_not_all_sent() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    let engine = Arc::new(engine());
    let wrapped = Arc::new(Wrapped::with_own_follow(engine.clone()));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), wrapped.clone(), quick())
        .await
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| wrapped.follower.lock().unwrap().is_some()).await);
    let _ = stop.send(());
    running.await.unwrap();
    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(
        log.contains("the jobs' last output was not all read and sent before the node stopped"),
        "{log}"
    );
}
