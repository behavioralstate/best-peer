#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use support::*;
use windlet_node_member::Node;
use windlet_node_runtime::{ImageRef, Runtime};

const RUNTIME: &str = "llama.cpp-server-cuda";
const IMAGE: &str =
    "registry.door.example/stacks/llama.cpp-server-cuda@sha256:ae676f2ecfdeb66db48b7c32f1f013c62cdbc3e380b1f6e8b425c981dd34ac99";
const PULL_TOKEN: &str = "runtime-pull-token-that-must-never-be-logged";

async fn node_over(fake: &FakePlatform, engine: Arc<windlet_node_runtime::Fake>, extra: &[(&str, &str)]) -> Arc<Node> {
    Node::new(settings(&fake.url, extra), Arc::new(card()), engine, quick())
        .await
        .unwrap()
}

async fn node_again(fake: &FakePlatform, engine: Arc<windlet_node_runtime::Fake>, extra: &[(&str, &str)]) -> Arc<Node> {
    for _ in 0..100 {
        match Node::new(settings(&fake.url, extra), Arc::new(card()), engine.clone(), quick()).await {
            Ok(node) => return node,
            Err(e) if e.contains("held by another windlet-node-member") => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(e) => panic!("{e}"),
        }
    }
    panic!("the node before never let WINDLET_NODE_MEMBER_DATA go")
}

#[tokio::test]
async fn the_node_pulls_each_runtime_the_platform_names_with_its_own_pull_and_keeps_it() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(engine());
    let (logs, _guard) = capture();
    let node = node_over(&fake, engine.clone(), &[]).await;

    node.keep_runtimes().await;

    assert_eq!(fake.runtimes_asked(), vec![Some(KEY.to_string())]);
    assert_eq!(
        fake.credentials_asked(),
        vec![(format!("runtime:{RUNTIME}"), Some(KEY.to_string()))]
    );
    assert_eq!(engine.pulled(), vec![ImageRef(IMAGE.into())]);
    let (pulled, credential) = engine.credentials().last().cloned().unwrap();
    assert_eq!(pulled, ImageRef(IMAGE.into()));
    assert_eq!(credential.map(|c| c.token().to_string()).as_deref(), Some(PULL_TOKEN));
    assert_eq!(
        node.records().kept(),
        vec![IMAGE.to_string()],
        "recorded as the node's own download"
    );
    assert!(!logs.text().contains(PULL_TOKEN), "the pull never reaches the log");

    node.keep_runtimes().await;
    assert_eq!(engine.pulled().len(), 1, "a runtime on the engine is not pulled again");
    assert!(engine.removed().is_empty(), "nor removed while the platform names it");
}

#[tokio::test]
async fn a_runtime_the_node_downloaded_is_removed_once_the_platform_names_it_no_longer() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(engine());
    let node = node_over(&fake, engine.clone(), &[]).await;
    node.keep_runtimes().await;

    fake.name_runtimes(&[]);
    node.keep_runtimes().await;

    assert_eq!(engine.removed(), vec![ImageRef(IMAGE.into())]);
    assert!(node.records().kept().is_empty());
}

#[tokio::test]
async fn a_runtime_the_host_held_before_is_never_pulled_recorded_or_removed() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![ImageRef(IMAGE.into())]).with_open_registry(),
    );
    let node = node_over(&fake, engine.clone(), &[]).await;

    node.keep_runtimes().await;
    assert!(engine.pulled().is_empty());
    assert!(
        fake.credentials_asked().is_empty(),
        "no pull is asked for what the engine holds"
    );
    assert!(node.records().kept().is_empty());

    fake.name_runtimes(&[]);
    node.keep_runtimes().await;
    assert!(engine.removed().is_empty(), "the owner's image stays");
}

#[tokio::test]
async fn nothing_is_kept_when_it_is_turned_off_unnamed_unpinned_or_given_no_pull() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(engine());
    let node = node_over(&fake, engine.clone(), &[("WINDLET_NODE_MEMBER_RUNTIMES", "off")]).await;
    node.keep_runtimes().await;
    assert!(fake.runtimes_asked().is_empty(), "off asks nothing and pulls nothing");
    assert!(engine.pulled().is_empty());

    let fake = FakePlatform::start().await;
    let node = node_over(&fake, engine.clone(), &[]).await;
    node.keep_runtimes().await;
    assert_eq!(fake.runtimes_asked().len(), 1, "a platform that does not answer");
    assert!(engine.pulled().is_empty());

    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, "registry.door.example/stacks/llama.cpp-server-cuda:1")]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let node = node_over(&fake, engine.clone(), &[]).await;
    node.keep_runtimes().await;
    assert!(engine.pulled().is_empty(), "a tag can move: only a digest is kept");

    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    let node = node_over(&fake, engine.clone(), &[]).await;
    node.keep_runtimes().await;
    assert_eq!(fake.credentials_asked().len(), 1);
    assert!(engine.pulled().is_empty(), "no pull given, nothing pulled");
    assert!(node.records().kept().is_empty());
}

#[tokio::test]
async fn a_platform_that_does_not_answer_or_answers_what_cannot_be_read_removes_nothing_kept() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(engine());
    let node = node_over(&fake, engine.clone(), &[]).await;
    node.keep_runtimes().await;

    fake.forget_runtimes();
    node.keep_runtimes().await;
    fake.answer_next(
        "get-runtimes",
        200,
        r#"{"runtimes":[{"name":"llama.cpp-server-cuda"}]}"#,
    );
    node.keep_runtimes().await;
    fake.answer_next("get-runtimes", 503, "{}");
    node.keep_runtimes().await;

    assert_eq!(fake.runtimes_asked().len(), 4);
    assert!(
        engine.removed().is_empty(),
        "only a list the platform gives in full removes a runtime"
    );
    assert_eq!(node.records().kept(), vec![IMAGE.to_string()]);
}

#[tokio::test]
async fn a_key_the_platform_refuses_for_the_runtimes_ends_the_node_and_asks_nothing_more() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    let engine = Arc::new(engine());
    let node = node_over(&fake, engine.clone(), &[]).await;
    fake.answer_next("get-runtimes", 401, r#"{"error":"the key is not valid"}"#);
    node.keep_runtimes().await;
    node.keep_runtimes().await;
    assert_eq!(fake.runtimes_asked().len(), 1, "a refused key asks nothing more");
    let ended = tokio::time::timeout(Duration::from_secs(5), node.run(std::future::pending())).await;
    assert_eq!(ended.ok(), Some(windlet_node_member::Ended::KeyRefused));
}

#[tokio::test]
async fn turned_off_the_node_asks_nothing_and_removes_the_runtimes_it_downloaded() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(engine());
    let data = data_dir();
    let node = node_over(&fake, engine.clone(), &[("WINDLET_NODE_MEMBER_DATA", &data)]).await;
    node.keep_runtimes().await;
    drop(node);

    let node = node_again(
        &fake,
        engine.clone(),
        &[
            ("WINDLET_NODE_MEMBER_DATA", &data),
            ("WINDLET_NODE_MEMBER_RUNTIMES", "off"),
        ],
    )
    .await;
    node.keep_runtimes().await;

    assert_eq!(fake.runtimes_asked().len(), 1, "off asks nothing");
    assert_eq!(engine.removed(), vec![ImageRef(IMAGE.into())]);
    assert!(node.records().kept().is_empty());
}

#[tokio::test]
async fn a_runtime_whose_pull_fails_stays_recorded_and_is_pulled_at_the_next_start() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(engine());
    engine.sized(ImageRef(IMAGE.into()), 3 << 30);
    let data = data_dir();
    let node = node_over(
        &fake,
        engine.clone(),
        &[
            ("WINDLET_NODE_MEMBER_DATA", &data),
            ("WINDLET_NODE_MEMBER_IMAGE_BOUND", "1G"),
        ],
    )
    .await;
    node.keep_runtimes().await;
    assert!(
        !engine.holds(&ImageRef(IMAGE.into())).await.unwrap(),
        "past the image bound it is given up"
    );
    assert_eq!(
        node.records().kept(),
        vec![IMAGE.to_string()],
        "recorded before its pull, so nothing it made is lost"
    );
    drop(node);

    let node = node_again(&fake, engine.clone(), &[("WINDLET_NODE_MEMBER_DATA", &data)]).await;
    node.keep_runtimes().await;
    assert!(engine.holds(&ImageRef(IMAGE.into())).await.unwrap());
    assert_eq!(engine.pulled().len(), 2);
}

#[tokio::test]
async fn a_runtime_on_a_registry_the_machine_does_not_allow_is_not_pulled() {
    let fake = FakePlatform::start().await;
    let elsewhere =
        "ghcr.io/stacks/llama.cpp-server-cuda@sha256:ae676f2ecfdeb66db48b7c32f1f013c62cdbc3e380b1f6e8b425c981dd34ac99";
    fake.name_runtimes(&[(RUNTIME, elsewhere)]);
    fake.grant_runtime(RUNTIME, "ghcr.io", PULL_TOKEN);
    let engine = Arc::new(engine());
    let node = node_over(
        &fake,
        engine.clone(),
        &[("WINDLET_NODE_MEMBER_REGISTRIES", "docker.io")],
    )
    .await;
    node.keep_runtimes().await;
    assert!(
        engine.pulled().is_empty(),
        "the platform names no runtime past the machine's registries"
    );
}

#[tokio::test]
async fn a_runtime_on_a_registry_that_is_not_a_public_address_is_not_pulled() {
    let fake = FakePlatform::start().await;
    let local = "localhost:5187/stacks/llama.cpp-server-cuda@sha256:ae676f2ecfdeb66db48b7c32f1f013c62cdbc3e380b1f6e8b425c981dd34ac99";
    fake.name_runtimes(&[(RUNTIME, local)]);
    fake.grant_runtime(RUNTIME, "localhost:5187", PULL_TOKEN);
    let engine = Arc::new(engine());
    let node = node_over(&fake, engine.clone(), &[]).await;
    node.keep_runtimes().await;
    assert!(engine.pulled().is_empty());

    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let tuning = windlet_node_member::Tuning {
        resolve: resolving_to(&["10.0.0.7"]),
        ..quick()
    };
    let node = Node::new(settings(&fake.url, &[]), Arc::new(card()), engine.clone(), tuning)
        .await
        .unwrap();
    node.keep_runtimes().await;
    assert!(
        engine.pulled().is_empty(),
        "a name that resolves to a private address is not pulled"
    );
}

#[tokio::test]
async fn an_order_whose_image_is_a_runtime_being_kept_leaves_it_on_the_engine_when_it_ends() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    fake.grant_pull("order-1", "registry.door.example", "order-pull-token");
    let engine = Arc::new(engine());
    let gate = engine.hold_pulls();
    let node = node_over(&fake, engine.clone(), &[]).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    assert!(
        eventually(|| engine.pulled().len() == 1).await,
        "the runtime's pull begins"
    );

    fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(
        eventually(|| engine.pulled().len() == 2).await,
        "the order pulls the same image beside it"
    );
    gate.add_permits(2);
    let started = || {
        fake.facts()
            .iter()
            .any(|f| f["correlationid"] == "order-1" && f["type"] == "JobStarted")
    };
    assert!(eventually(started).await);
    let container = engine.running().await.unwrap().remove(0);
    engine.exit(&container, 0, "").unwrap();
    let finished = || {
        fake.facts()
            .iter()
            .any(|f| f["correlationid"] == "order-1" && f["type"] == "JobFinished")
    };
    assert!(eventually(finished).await);
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert!(
        engine.removed().is_empty(),
        "the runtime the node keeps outlives the order"
    );
    assert!(engine.holds(&ImageRef(IMAGE.into())).await.unwrap());
    let _ = stop.send(());
    let _ = running.await;
}

#[tokio::test]
async fn an_image_left_for_a_next_order_that_becomes_a_runtime_is_no_longer_counted_nor_removed() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(engine());
    let data = data_dir();
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    let left = std::path::Path::new(&data).join("left.json");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let entry =
        serde_json::json!([{ "image": IMAGE, "left_at": now, "disk_bytes": 5u64 << 30, "engine_bytes": 5u64 << 30 }]);
    std::fs::write(&left, entry.to_string()).unwrap();
    let node = node_over(
        &fake,
        engine.clone(),
        &[
            ("WINDLET_NODE_MEMBER_DATA", &data),
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
        ],
    )
    .await;
    node.keep_runtimes().await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    assert!(eventually(|| std::fs::read_to_string(&left).is_ok_and(|text| text == "[]")).await);
    assert!(engine.removed().is_empty());
    let _ = stop.send(());
    let _ = tokio::time::timeout(std::time::Duration::from_secs(10), running).await;
}

#[tokio::test]
async fn a_left_image_the_platform_then_names_a_runtime_is_recorded_and_removed_once_it_names_it_no_longer() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![ImageRef(IMAGE.into())]).with_open_registry(),
    );
    let data = data_dir();
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    let entry = serde_json::json!([{ "image": IMAGE, "left_at": 1, "disk_bytes": 1, "engine_bytes": 1 }]);
    std::fs::write(std::path::Path::new(&data).join("left.json"), entry.to_string()).unwrap();
    let node = node_over(
        &fake,
        engine.clone(),
        &[
            ("WINDLET_NODE_MEMBER_DATA", &data),
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
        ],
    )
    .await;

    node.keep_runtimes().await;
    assert!(engine.pulled().is_empty());
    assert_eq!(node.records().kept(), vec![IMAGE.to_string()]);

    fake.name_runtimes(&[]);
    node.keep_runtimes().await;
    assert_eq!(engine.removed(), vec![ImageRef(IMAGE.into())]);
    assert!(node.records().kept().is_empty());
}

#[tokio::test]
async fn an_order_of_a_runtime_the_node_gave_up_on_leaves_its_image_to_be_removed_in_its_time() {
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE)]);
    fake.grant_pull("order-1", "registry.door.example", "order-pull-token");
    let engine = Arc::new(engine());
    let data = data_dir();
    let node = node_over(
        &fake,
        engine.clone(),
        &[
            ("WINDLET_NODE_MEMBER_DATA", &data),
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "3s"),
        ],
    )
    .await;
    let records = node.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(engine.pulled().is_empty(), "the platform gave no pull of the runtime");

    fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    let started = || {
        fake.facts()
            .iter()
            .any(|f| f["correlationid"] == "order-1" && f["type"] == "JobStarted")
    };
    assert!(eventually(started).await);
    let container = engine.running().await.unwrap().remove(0);
    engine.exit(&container, 0, "").unwrap();
    let left = std::path::Path::new(&data).join("left.json");
    assert!(
        eventually(|| std::fs::read_to_string(&left).is_ok_and(|text| text.contains(IMAGE))).await,
        "it waits for a next order like any other image"
    );
    assert!(engine.removed().is_empty());
    assert!(
        eventually(|| engine.removed().iter().any(|i| i.0 == IMAGE)).await,
        "past its time, with no runtime recorded"
    );
    assert!(records.records().kept().is_empty());
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}

#[tokio::test]
async fn a_left_image_named_a_runtime_the_node_gave_up_on_counts_as_room_and_is_removed_in_its_time() {
    const GIVEN_UP: &str =
        "registry.door.example/stacks/given-up@sha256:ae676f2ecfdeb66db48b7c32f1f013c62cdbc3e380b1f6e8b425c981dd300001";
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[("given-up", GIVEN_UP)]);
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![ImageRef(GIVEN_UP.into())]).with_open_registry(),
    );
    engine.set_disk_room(100 << 30);
    let data = data_dir();
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    let left = std::path::Path::new(&data).join("left.json");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let entry = serde_json::json!([
        { "image": GIVEN_UP, "left_at": now, "disk_bytes": 5u64 << 30, "engine_bytes": 5u64 << 30 }
    ]);
    std::fs::write(&left, entry.to_string()).unwrap();
    let tuning = windlet_node_member::Tuning {
        resolve: resolving_to(&["10.0.0.7"]),
        ..quick()
    };
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_DATA", &data),
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "3s"),
            ],
        ),
        Arc::new(card()),
        engine.clone(),
        tuning,
    )
    .await
    .unwrap();
    let records = node.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    let free = || {
        fake.received("ReportReadings")
            .last()
            .and_then(|r| r.data().get("FreeDiskBytes").and_then(|b| b.as_u64()))
    };
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        free(),
        Some(105u64 << 30),
        "an image eviction can take is room to offer"
    );
    assert!(engine.removed().is_empty(), "it has not waited its time yet");
    assert!(
        eventually(|| engine.removed().iter().any(|i| i.0 == GIVEN_UP)).await,
        "past its time, with no runtime recorded"
    );
    assert!(records.records().kept().is_empty());
    assert!(eventually(|| std::fs::read_to_string(&left).is_ok_and(|text| text == "[]")).await);
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}

#[tokio::test]
async fn a_left_image_named_a_runtime_stays_on_record_while_a_runtime_before_it_is_still_pulling() {
    const SECOND: &str =
        "registry.door.example/stacks/second@sha256:ae676f2ecfdeb66db48b7c32f1f013c62cdbc3e380b1f6e8b425c981dd300000";
    let fake = FakePlatform::start().await;
    fake.name_runtimes(&[(RUNTIME, IMAGE), ("second", SECOND)]);
    fake.grant_runtime(RUNTIME, "registry.door.example", PULL_TOKEN);
    fake.grant_runtime("second", "registry.door.example", PULL_TOKEN);
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![ImageRef(SECOND.into())]).with_open_registry(),
    );
    engine.set_disk_room(100 << 30);
    let gate = engine.hold_pulls();
    let data = data_dir();
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    let left = std::path::Path::new(&data).join("left.json");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let entry =
        serde_json::json!([{ "image": SECOND, "left_at": now, "disk_bytes": 5u64 << 30, "engine_bytes": 5u64 << 30 }]);
    std::fs::write(&left, entry.to_string()).unwrap();
    let node = node_over(
        &fake,
        engine.clone(),
        &[
            ("WINDLET_NODE_MEMBER_DATA", &data),
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
        ],
    )
    .await;
    let records = node.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    assert!(eventually(|| engine.pulled().len() == 1).await);
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(
        std::fs::read_to_string(&left).unwrap().contains(SECOND),
        "dropped before it is recorded as kept"
    );
    let free = fake
        .received("ReportReadings")
        .last()
        .and_then(|r| r.data().get("FreeDiskBytes").and_then(|b| b.as_u64()));
    assert_eq!(free, Some(100u64 << 30), "what is being kept is no room to offer");

    gate.add_permits(10);
    assert!(eventually(|| records.records().kept().iter().any(|k| k == SECOND)).await);
    assert!(eventually(|| std::fs::read_to_string(&left).is_ok_and(|text| text == "[]")).await);
    assert!(engine.removed().is_empty());
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}
