#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use support::*;
use windlet_node_member::{Ended, Node};

#[tokio::test]
async fn readings_carry_the_devices_with_their_availability_and_isolation_under_the_nodes_key() {
    let fake = FakePlatform::start().await;
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    node.report_readings().await;
    let sent = fake.received("ReportReadings");
    assert_eq!(sent.len(), 1);
    let r = &sent[0];
    assert_eq!(r.key.as_deref(), Some(KEY));
    assert_eq!(r.content_type.as_deref(), Some("application/cloudevents+json"));
    assert_eq!(r.envelope["source"], "windlet-node-member/lab-a");
    assert_eq!(
        r.envelope["dataschema"],
        format!("{}/api/best/tenants/{ACCOUNT}/commands/report-readings/1.0", fake.url)
    );
    assert_eq!(r.data()["TenantId"], ACCOUNT);
    assert_eq!(r.data()["Node"], NODE);
    assert_eq!(r.data()["Driver"], "580.95");
    assert_eq!(r.data()["Contract"], 3);
    assert_eq!(r.data().get("FailedBuild"), None);
    let device = &r.data()["Devices"][0];
    assert_eq!(device["id"], DEVICE);
    assert_eq!(device["name"], "NVIDIA GeForce RTX 5090");
    assert_eq!(device["memory"]["total_bytes"], 32u64 << 30);
    assert_eq!(device["compute"][0], json!({ "api": "cuda", "version": "13.0" }));
    assert_eq!(device["availability"], json!({ "state": "free" }));
    assert_eq!(device["isolation"], "container");
    assert_eq!(
        r.data()["HostMemoryBytes"],
        windlet_node_member::settings::default_job_memory()
    );
}

#[tokio::test]
async fn a_node_given_a_smallest_size_in_its_environment_starts_and_its_readings_carry_none() {
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_SMALLEST_SIZE", "large")]),
        Arc::new(card()),
        Arc::new(engine()),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    assert!(fake.received("ReportReadings")[0].data().get("SmallestSize").is_none());
}

#[tokio::test]
async fn readings_say_the_largest_image_the_node_pulls_and_none_when_it_sets_no_bound() {
    for (set, told) in [
        (None, Some(25u64 << 30)),
        (Some("10G"), Some(10u64 << 30)),
        (Some("0"), None),
        (Some("1024T"), Some(1u64 << 50)),
        (Some("1025T"), None),
    ] {
        let fake = FakePlatform::start().await;
        let env: Vec<(&str, &str)> = set
            .map(|b| ("WINDLET_NODE_MEMBER_IMAGE_BOUND", b))
            .into_iter()
            .collect();
        let node = Node::new(settings(&fake.url, &env), Arc::new(card()), Arc::new(engine()), quick())
            .await
            .unwrap();
        node.report_readings().await;
        assert_eq!(
            fake.received("ReportReadings")[0]
                .data()
                .get("ImageBoundBytes")
                .and_then(|b| b.as_u64()),
            told,
            "WINDLET_NODE_MEMBER_IMAGE_BOUND {set:?}"
        );
    }
}

#[tokio::test]
async fn readings_say_the_room_left_for_images_past_the_disk_floor_and_nothing_when_the_engine_does_not_say() {
    let fake = FakePlatform::start().await;
    let runtime = Arc::new(engine());
    runtime.set_image_room(Some(60 << 30));
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DISK_FLOOR", "50G")]),
        Arc::new(card()),
        runtime.clone(),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    runtime.set_image_room(Some(10 << 30));
    node.report_readings().await;
    runtime.set_image_room(None);
    node.report_readings().await;
    let told: Vec<_> = fake
        .received("ReportReadings")
        .iter()
        .map(|r| r.data().get("ImageRoomBytes").and_then(|b| b.as_u64()))
        .collect();
    assert_eq!(told, [Some(10 << 30), Some(0), None]);
}

#[tokio::test]
async fn readings_ask_an_engine_that_keeps_not_saying_its_room_again_only_after_a_while_and_one_miss_costs_one_reading()
{
    let fake = FakePlatform::start().await;
    let runtime = Arc::new(engine());
    runtime.set_image_room(None);
    let mut tuning = quick();
    tuning.room_unknown_again = Duration::from_millis(300);
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DISK_FLOOR", "1G")]),
        Arc::new(card()),
        runtime.clone(),
        tuning,
    )
    .await
    .unwrap();
    node.report_readings().await;
    runtime.set_image_room(Some(5 << 30));
    node.report_readings().await;
    runtime.set_image_room(None);
    for _ in 0..3 {
        node.report_readings().await;
    }
    runtime.set_image_room(Some(5 << 30));
    node.report_readings().await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    node.report_readings().await;
    let told: Vec<_> = fake
        .received("ReportReadings")
        .iter()
        .map(|r| r.data().get("ImageRoomBytes").and_then(|b| b.as_u64()))
        .collect();
    assert_eq!(told, [None, Some(4 << 30), None, None, None, None, Some(4 << 30)]);
}

#[tokio::test]
async fn readings_say_a_job_network_only_when_the_owner_turned_it_on() {
    for (set, told) in [(None, None), (Some("off"), None), (Some("on"), Some(true))] {
        let fake = FakePlatform::start().await;
        let env: Vec<(&str, &str)> = set
            .map(|s| ("WINDLET_NODE_MEMBER_JOB_NETWORK", s))
            .into_iter()
            .collect();
        let node = Node::new(settings(&fake.url, &env), Arc::new(card()), Arc::new(engine()), quick())
            .await
            .unwrap();
        node.report_readings().await;
        assert_eq!(
            fake.received("ReportReadings")[0]
                .data()
                .get("JobNetwork")
                .and_then(|b| b.as_bool()),
            told,
            "WINDLET_NODE_MEMBER_JOB_NETWORK {set:?}"
        );
    }
}

#[tokio::test]
async fn readings_say_the_host_memory_the_node_gives_each_job() {
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_JOB_MEMORY", "512M")]),
        Arc::new(card()),
        Arc::new(engine()),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    assert_eq!(
        fake.received("ReportReadings")[0].data()["HostMemoryBytes"],
        512u64 << 20
    );
}

#[tokio::test]
async fn readings_carry_the_commit_the_node_was_built_from_and_leave_it_out_when_it_knows_none() {
    let fake = FakePlatform::start().await;
    let built = "9a2921af55229be51762db476cc1422b2b3bffb5";
    for build in [Some(built), None] {
        let mut given = settings(&fake.url, &[]);
        given.build = build.map(str::to_string);
        let node = Node::new(given, Arc::new(card()), Arc::new(engine()), quick())
            .await
            .unwrap();
        node.report_readings().await;
    }
    let sent = fake.received("ReportReadings");
    assert_eq!(sent[0].data()["Build"], built);
    assert!(sent[1].data().get("Build").is_none(), "{}", sent[1].data());
}

#[test]
fn the_node_knows_the_commit_it_was_built_from_as_a_full_lowercase_sha() {
    let build = windlet_node_member::build().expect("this build was made from a git checkout");
    assert_eq!(build.len(), 40, "{build}");
    assert!(build.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')), "{build}");
    assert_eq!(settings("http://localhost:1", &[]).build.as_deref(), Some(build));
}

#[tokio::test]
async fn the_readings_go_every_period_and_a_refused_one_does_not_stop_the_next() {
    let fake = FakePlatform::start().await;
    fake.answer_next(
        "ReportReadings",
        400,
        r#"{"error":"Node: no node of this account with this name."}"#,
    );
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(eventually_for(Duration::from_secs(4), || fake.received("ReportReadings").len() >= 3).await);
    running.abort();
}

#[tokio::test]
async fn a_platform_that_does_not_answer_never_stalls_the_readings_past_the_bound() {
    let fake = FakePlatform::start().await;
    fake.delay("ReportReadings", Duration::from_secs(60));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(
        eventually_for(Duration::from_millis(3800), || fake.received("ReportReadings").len()
            >= 3)
        .await,
        "each unanswered report is given up after the bound, and the next goes at its time"
    );
    running.abort();
}

#[tokio::test]
async fn a_redirect_is_never_followed_so_the_key_goes_to_the_platform_alone() {
    let fake = FakePlatform::start().await;
    fake.redirect("ReportReadings", &format!("{}/elsewhere", fake.url));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    node.report_readings().await;
    assert_eq!(fake.received("ReportReadings").len(), 1);
    assert!(fake.elsewhere_keys().is_empty(), "{:?}", fake.elsewhere_keys());
}

#[tokio::test(flavor = "current_thread")]
async fn a_key_the_platform_refuses_ends_the_node_saying_so_once_and_nothing_more_is_sent() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    fake.answer_next("ReportReadings", 401, r#"{"error":"the key is not valid"}"#);
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), node.run(std::future::pending())).await;
    assert_eq!(ended.ok(), Some(Ended::KeyRefused));
    let mut calls = fake.calls();
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let landed = fake.calls();
        if landed == calls {
            break;
        }
        calls = landed;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(fake.calls(), calls, "nothing is sent once the key is refused");
    assert_eq!(fake.received("ReportReadings").len(), 1);
    let log = captured.text();
    assert_eq!(log.matches("register the node again").count(), 1, "{log}");
    assert!(!log.contains(KEY), "{log}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_stream_the_platform_refuses_for_the_key_ends_the_node_too() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    fake.answer_stream_next(401, None);
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), node.run(std::future::pending())).await;
    assert_eq!(ended.ok(), Some(Ended::KeyRefused));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fake.streams_opened().len(), 1);
    assert_eq!(
        captured.text().matches("register the node again").count(),
        1,
        "{}",
        captured.text()
    );
}

#[tokio::test]
async fn readings_answered_too_many_requests_wait_as_long_as_retry_after_says() {
    let fake = FakePlatform::start().await;
    fake.slow_down_next("ReportReadings", Some("3"));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(eventually_for(Duration::from_secs(1), || fake.received("ReportReadings").len() == 1).await);
    tokio::time::sleep(Duration::from_millis(2000)).await;
    assert_eq!(fake.received("ReportReadings").len(), 1, "not before Retry-After");
    assert!(eventually_for(Duration::from_secs(3), || fake.received("ReportReadings").len() >= 2).await);
    running.abort();
}

#[tokio::test]
async fn readings_answered_too_many_requests_without_retry_after_wait_twice_as_long_each_time() {
    let fake = FakePlatform::start().await;
    for _ in 0..3 {
        fake.slow_down_next("ReportReadings", None);
    }
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    tokio::time::sleep(Duration::from_millis(5000)).await;
    let sent = fake.received("ReportReadings").len();
    assert!(
        (2..=3).contains(&sent),
        "{sent} readings in five seconds of one a second"
    );
    running.abort();
}

#[tokio::test]
async fn a_stream_answered_too_many_requests_is_opened_again_no_sooner_than_retry_after_says() {
    let fake = FakePlatform::start().await;
    fake.answer_stream_next(429, Some("2"));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(eventually_for(Duration::from_secs(1), || fake.streams_opened().len() == 1).await);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(fake.streams_opened().len(), 1, "not before Retry-After");
    assert!(eventually_for(Duration::from_secs(3), || fake.streams_opened().len() >= 2).await);
    running.abort();
}

#[tokio::test]
async fn readings_answered_too_many_requests_go_again_at_the_tick_the_wait_ends_on() {
    let fake = FakePlatform::start().await;
    fake.slow_down_next("ReportReadings", None);
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(eventually_for(Duration::from_secs(1), || fake.received("ReportReadings").len() == 1).await);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(fake.received("ReportReadings").len(), 1, "not before twice the period");
    assert!(
        eventually_for(Duration::from_millis(1000), || fake.received("ReportReadings").len()
            >= 2)
        .await,
        "the tick at twice the period goes, not the one after"
    );
    running.abort();
}

#[tokio::test]
async fn readings_answered_too_many_requests_with_a_retry_after_of_zero_still_wait_twice_their_period() {
    let fake = FakePlatform::start().await;
    fake.slow_down_next("ReportReadings", Some("0"));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(eventually_for(Duration::from_secs(1), || fake.received("ReportReadings").len() == 1).await);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(fake.received("ReportReadings").len(), 1, "not before twice the period");
    assert!(
        eventually_for(Duration::from_millis(1000), || fake.received("ReportReadings").len()
            >= 2)
        .await
    );
    running.abort();
}

#[tokio::test]
async fn a_stream_answered_too_many_requests_without_retry_after_waits_the_reconnect_wait_first_and_doubles_it() {
    let fake = FakePlatform::start().await;
    for _ in 0..3 {
        fake.answer_stream_next(429, None);
    }
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(eventually_for(Duration::from_secs(1), || fake.streams_opened().len() == 1).await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let opened = fake.streams_opened().len();
    assert!(
        opened >= 4,
        "{opened} streams opened: waits of 50, 100 and 200 ms end inside half a second"
    );
    running.abort();
}

#[tokio::test]
async fn a_stream_answered_too_many_requests_with_a_retry_after_of_zero_still_waits_the_reconnect_wait() {
    let fake = FakePlatform::start().await;
    for _ in 0..5 {
        fake.answer_stream_next(429, Some("0"));
    }
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    assert!(eventually_for(Duration::from_secs(1), || fake.streams_opened().len() == 1).await);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let opened = fake.streams_opened().len();
    assert!(
        opened <= 3,
        "{opened} streams opened in 100 ms: Retry-After: 0 is no licence to hammer"
    );
    running.abort();
}

fn availability_told(fake: &FakePlatform) -> serde_json::Value {
    fake.received("ReportReadings").last().unwrap().data()["Devices"][0]["availability"].clone()
}

fn owners(pid: u32, memory_bytes: u64) -> Vec<windlet_node_gpu::Process> {
    vec![windlet_node_gpu::Process {
        pid,
        memory_bytes: Some(memory_bytes),
        utilisation_pct: Some(0),
    }]
}

#[tokio::test]
async fn a_card_its_owner_uses_past_the_threshold_for_long_enough_is_told_busy() {
    let fake = FakePlatform::start().await;
    let gpu = card();
    gpu.set_usage(&DEVICE.into(), owners(7000, 3 << 30)).unwrap();
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_BUSY_AFTER", "1s")]),
        Arc::new(gpu),
        Arc::new(engine()),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    assert_eq!(
        availability_told(&fake),
        json!({ "state": "free" }),
        "not yet for long enough"
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    node.report_readings().await;
    assert_eq!(availability_told(&fake), json!({ "state": "busy" }));
    let sent = fake.received("ReportReadings").last().unwrap().envelope.to_string();
    assert!(!sent.contains("7000"), "the owner's process is never told");
}

#[tokio::test]
async fn the_nodes_own_containers_on_the_card_never_make_it_busy() {
    let fake = FakePlatform::start().await;
    let gpu = card();
    gpu.set_usage(&DEVICE.into(), owners(4120, 20 << 30)).unwrap();
    let runtime = engine();
    runtime.set_processes(Some(vec![4120]));
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_BUSY_AFTER", "1s")]),
        Arc::new(gpu),
        Arc::new(runtime),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    node.report_readings().await;
    assert_eq!(availability_told(&fake), json!({ "state": "free" }));
}

#[tokio::test]
async fn with_the_owners_use_turned_off_a_used_card_stays_free() {
    let fake = FakePlatform::start().await;
    let gpu = card();
    gpu.set_usage(&DEVICE.into(), owners(7000, 20 << 30)).unwrap();
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_BUSY", "off"),
                ("WINDLET_NODE_MEMBER_BUSY_AFTER", "1s"),
            ],
        ),
        Arc::new(gpu),
        Arc::new(engine()),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    node.report_readings().await;
    assert_eq!(availability_told(&fake), json!({ "state": "free" }));
}

#[tokio::test]
async fn a_driver_that_does_not_answer_within_the_bound_gives_up_that_reading_and_the_next_goes() {
    let fake = FakePlatform::start().await;
    let gpu = Arc::new(SlowCard {
        inner: card(),
        slow: std::sync::atomic::AtomicBool::new(true),
    });
    let node = Node::new(settings(&fake.url, &[]), gpu.clone(), Arc::new(engine()), quick())
        .await
        .unwrap();
    let began = tokio::time::Instant::now();
    node.report_readings().await;
    assert!(began.elapsed() < Duration::from_millis(1500), "given up at the bound");
    assert!(fake.received("ReportReadings").is_empty());
    gpu.slow.store(false, std::sync::atomic::Ordering::SeqCst);
    node.report_readings().await;
    assert_eq!(fake.received("ReportReadings").len(), 1);
}

#[tokio::test]
async fn an_engine_that_does_not_name_its_processes_within_the_bound_never_holds_the_readings_back() {
    let fake = FakePlatform::start().await;
    let wrapped = Arc::new(Wrapped::with_slow_processes(Arc::new(engine())));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), wrapped, quick())
        .await
        .unwrap();
    let began = tokio::time::Instant::now();
    node.report_readings().await;
    assert!(began.elapsed() < Duration::from_millis(1500));
    assert_eq!(fake.received("ReportReadings").len(), 1);
    assert_eq!(availability_told(&fake), json!({ "state": "free" }));
}

#[tokio::test]
async fn readings_carry_the_nominal_speed_of_the_nodes_link_and_none_when_the_system_does_not_say() {
    let fake = FakePlatform::start().await;
    let tuning = windlet_node_member::Tuning {
        link_speed: || Some(2500),
        ..quick()
    };
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), tuning)
        .await
        .unwrap();
    node.report_readings().await;
    assert_eq!(fake.received("ReportReadings")[0].data()["LinkMbps"], 2500);

    let fake = FakePlatform::start().await;
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    node.report_readings().await;
    assert!(fake.received("ReportReadings")[0].data().get("LinkMbps").is_none());
}

#[tokio::test]
async fn readings_say_the_free_disk_under_the_nodes_data_as_the_file_system_reads_it_where_the_runtime_gives_no_room() {
    let fake = FakePlatform::start().await;
    let data = std::env::temp_dir().join(format!("windlet-node-member-free-{}", uuid::Uuid::new_v4()));
    let engine = engine();
    engine.room_unread(true);
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", data.to_str().unwrap())]),
        Arc::new(card()),
        Arc::new(engine),
        quick(),
    )
    .await
    .unwrap();
    node.report_readings().await;
    let df = |dir: &std::path::Path| -> u64 {
        let out = std::process::Command::new("df")
            .args(["-B1", "--output=avail"])
            .arg(dir)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .nth(1)
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    };
    let told = fake.received("ReportReadings")[0].data()["FreeDiskBytes"]
        .as_u64()
        .expect("FreeDiskBytes is a whole number of bytes");
    let read = df(&data);
    assert!(told > 0);
    assert!(
        told.abs_diff(read) < 1 << 30,
        "told {told}, the file system says {read}"
    );
    node.report_readings().await;
    assert_eq!(fake.received("ReportReadings").len(), 2);
    assert!(fake.received("ReportReadings")[1].data()["FreeDiskBytes"].is_u64());
    drop(node);
    let _ = std::fs::remove_dir_all(data);
}

#[tokio::test]
async fn readings_say_the_room_the_runtime_keeps_for_disks_and_not_the_file_systems_and_never_its_bounds() {
    let fake = FakePlatform::start().await;
    let limited = engine();
    limited.set_disk_room(5 << 30);
    limited.set_most_disk_bytes(Some(2 << 30));
    limited.set_most_disks(Some(3));
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(limited), quick())
        .await
        .unwrap();
    node.report_readings().await;
    let data = fake.received("ReportReadings")[0].data().clone();
    assert_eq!(data["FreeDiskBytes"], 5u64 << 30);
    assert!(data.get("MostDiskBytes").is_none() && data.get("FreeDisks").is_none());
}

#[tokio::test]
async fn the_free_disk_told_is_under_the_room_read_so_a_disk_of_all_of_it_still_fits_once_a_little_more_is_written() {
    let fake = FakePlatform::start().await;
    let roomy = engine();
    roomy.set_disk_room(5 << 30);
    let tuning = windlet_node_member::Tuning {
        disk_slack: windlet_node_member::Tuning::default().disk_slack,
        ..quick()
    };
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), Arc::new(roomy), tuning)
        .await
        .unwrap();
    node.report_readings().await;
    assert_eq!(fake.received("ReportReadings")[0].data()["FreeDiskBytes"], 4u64 << 30);
}

#[tokio::test]
async fn a_file_system_that_answers_slowly_costs_the_reading_its_free_disk_and_never_the_reading() {
    let fake = FakePlatform::start().await;
    let inner = Arc::new(engine());
    let wrapped = Arc::new(Wrapped::over(inner));
    *wrapped.slow_room.lock().unwrap() = Duration::from_secs(2);
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), wrapped, quick())
        .await
        .unwrap();
    node.report_readings().await;
    let sent = fake.received("ReportReadings");
    assert_eq!(sent.len(), 1, "the reading is sent");
    assert!(sent[0].data().get("FreeDiskBytes").is_none());
    assert!(sent[0].data()["Devices"].is_array());
}
