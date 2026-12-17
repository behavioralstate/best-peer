#![cfg(target_os = "linux")]

mod support;

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use support::*;
use tokio::sync::oneshot;
use windlet_node_member::node::NODE_RESTARTED;
use windlet_node_member::Node;
use windlet_node_runtime::{Confinement, ContainerId, ImageRef, Runtime, Spec};

const IMAGE: &str = "ghcr.io/example/train:1";
const THEIRS: &str = "ghcr.io/example/theirs:1";

fn holding() -> Arc<windlet_node_runtime::Fake> {
    Arc::new(windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![ImageRef(THEIRS.into())]).with_open_registry())
}

async fn started_outside(engine: &windlet_node_runtime::Fake) -> ContainerId {
    started_named(engine, None).await
}

async fn started_named(engine: &windlet_node_runtime::Fake, name: Option<&str>) -> ContainerId {
    engine
        .start(Spec {
            image: ImageRef(THEIRS.into()),
            args: vec![],
            env: vec![],
            devices: vec![DEVICE.into()],
            ports: vec![],
            mounts: vec![],
            confinement: Confinement::default(),
            name: name.map(str::to_string),
        })
        .await
        .unwrap()
        .id
}

fn as_root() -> bool {
    let root = rustix::process::geteuid().is_root();
    if root {
        eprintln!("skipped: the effective user is root, whom file modes do not hold back");
    }
    root
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn read_record(data: &str, order: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(Path::new(data).join(format!("runs/{order}.json"))).unwrap()).unwrap()
}

struct Up {
    fake: FakePlatform,
    stop: oneshot::Sender<()>,
    running: tokio::task::JoinHandle<windlet_node_member::Ended>,
}

async fn node(fake: &FakePlatform, data: &str, runtime: Arc<dyn Runtime>) -> Arc<Node> {
    Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", data)]),
        Arc::new(card()),
        runtime,
        quick(),
    )
    .await
    .unwrap()
}

async fn up(data: &str, runtime: Arc<dyn Runtime>) -> Up {
    let fake = FakePlatform::start().await;
    let node = node(&fake, data, runtime).await;
    run(fake, node)
}

fn run(fake: FakePlatform, node: Arc<Node>) -> Up {
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    Up { fake, stop, running }
}

impl Up {
    fn of(&self, order: &str) -> Vec<Value> {
        self.fake
            .facts()
            .into_iter()
            .filter(|f| f["correlationid"] == order)
            .collect()
    }

    fn told(&self, order: &str, r#type: &str) -> bool {
        self.of(order).iter().any(|f| f["type"] == r#type)
    }

    async fn down(self) {
        let _ = self.stop.send(());
        let _ = tokio::time::timeout(Duration::from_secs(10), self.running).await;
    }
}

#[tokio::test]
async fn a_recorded_run_of_an_earlier_start_is_stopped_told_job_failed_and_its_record_removed() {
    let data = data_dir();
    let engine = holding();
    let left = started_outside(&engine).await;
    record(&data, "order-old", Some(&left.0));
    let up = up(&data, engine.clone()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    let failed = &up.of("order-old")[0];
    assert_eq!(failed["data"]["reason"], NODE_RESTARTED);
    assert_eq!(failed["data"]["peer"], NODE);
    assert!(engine.running().await.unwrap().is_empty());
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test]
async fn a_record_whose_container_the_engine_no_longer_has_is_told_job_failed_and_removed() {
    let data = data_dir();
    record(&data, "order-old", Some("fake-gone"));
    let up = up(&data, holding()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test]
async fn a_record_with_no_container_the_engine_knows_by_no_name_is_told_job_failed_with_nothing_to_stop() {
    let data = data_dir();
    record(&data, "order-old", None);
    let engine = holding();
    let unnamed = started_outside(&engine).await;
    let other = started_named(&engine, Some("order-other")).await;
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert_eq!(up.of("order-old")[0]["data"]["reason"], NODE_RESTARTED);
    assert_eq!(*wrapped.asked_named.lock().unwrap(), vec!["order-old".to_string()]);
    assert!(wrapped.stopped.lock().unwrap().is_empty());
    assert_eq!(engine.running().await.unwrap(), vec![unnamed, other]);
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_container_found_by_its_orders_name_is_recorded_stopped_and_its_order_told_job_failed() {
    let (captured, _guard) = capture();
    let data = data_dir();
    record(&data, "order-old", None);
    let engine = holding();
    let left = started_named(&engine, Some("order-old")).await;
    let theirs = started_outside(&engine).await;
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some(left.0.clone());
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually(|| wrapped.stopped.lock().unwrap().len() >= 2).await);
    assert_eq!(
        read_record(&data, "order-old")["container"],
        left.0.as_str(),
        "the record is given the container found by its name"
    );
    assert!(up.of("order-old").is_empty(), "nothing is told while it runs");
    up.fake.tell(1, placed("order-new", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-new", "JobFailed")).await);
    assert_eq!(
        up.of("order-new")[0]["data"]["reason"],
        windlet_node_member::node::HELD_UNSTOPPED
    );
    *wrapped.refused_stop.lock().unwrap() = None;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert_eq!(up.of("order-old")[0]["data"]["reason"], NODE_RESTARTED);
    assert_eq!(engine.named("order-old").await.unwrap(), None);
    assert_eq!(engine.running().await.unwrap(), vec![theirs]);
    let log = captured.text();
    assert!(log.contains("found by the order's name"), "{log}");
    assert!(log.contains("the container an earlier run left is stopped"), "{log}");
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_name_the_engine_cannot_answer_is_asked_again_until_it_does_and_its_container_then_stopped() {
    let (captured, _guard) = capture();
    let data = data_dir();
    record(&data, "order-old", None);
    let engine = holding();
    let left = started_named(&engine, Some("order-old")).await;
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.named_errors.lock().unwrap() =
        std::iter::repeat_n(format!("the engine could not list device {DEVICE}"), 1000).collect();
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually(|| wrapped.asked_named.lock().unwrap().len() >= 2).await);
    up.fake.tell(1, placed("order-new", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-new", "JobFailed")).await);
    assert_eq!(
        up.of("order-new")[0]["data"]["reason"],
        windlet_node_member::node::HELD_UNSTOPPED,
        "the device is held while the engine cannot say"
    );
    assert!(
        up.of("order-old").is_empty(),
        "nothing is told while the engine cannot say"
    );
    wrapped.named_errors.lock().unwrap().clear();
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert_eq!(up.of("order-old")[0]["data"]["reason"], NODE_RESTARTED);
    assert!(wrapped.asked_named.lock().unwrap().len() >= 3);
    assert_eq!(*wrapped.stopped.lock().unwrap(), vec![left.0.clone()]);
    assert!(engine.running().await.unwrap().is_empty());
    let log = captured.text();
    assert_eq!(
        log.matches("could not say whether a container carries the order's name")
            .count(),
        1,
        "{log}"
    );
    assert!(
        log.contains("order-old") && log.contains("could not list the device"),
        "{log}"
    );
    assert!(!log.contains(DEVICE), "{log}");
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.fake.tell(2, placed("order-after", NODE, DEVICE, IMAGE, &[])).await;
    assert!(
        eventually(|| up.told("order-after", "JobStarted")).await,
        "its device is released once its order is ended"
    );
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_name_the_engine_cannot_answer_and_then_does_not_carry_is_told_after_it_is_asked_again() {
    let (captured, _guard) = capture();
    let data = data_dir();
    record(&data, "order-old", None);
    let wrapped = Arc::new(Wrapped::over(holding()));
    wrapped
        .named_errors
        .lock()
        .unwrap()
        .push_back("the engine is restarting".into());
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert_eq!(up.of("order-old")[0]["data"]["reason"], NODE_RESTARTED);
    assert_eq!(wrapped.asked_named.lock().unwrap().len(), 2);
    assert!(wrapped.stopped.lock().unwrap().is_empty());
    assert!(
        captured.text().contains("the engine is restarting"),
        "{}",
        captured.text()
    );
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_name_the_engine_does_not_answer_in_time_holds_back_neither_the_stream_nor_the_next_ask() {
    let (captured, _guard) = capture();
    let data = data_dir();
    record(&data, "order-old", None);
    let engine = holding();
    let left = started_named(&engine, Some("order-old")).await;
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.slow_named.lock().unwrap() = 1000;
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually_for(WITHIN_THE_BOUND, || !up.fake.streams_opened().is_empty()).await);
    up.fake.tell(1, placed("order-new", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually_for(WITHIN_THE_BOUND, || up.told("order-new", "JobFailed")).await);
    assert_eq!(
        up.of("order-new")[0]["data"]["reason"],
        windlet_node_member::node::HELD_UNSTOPPED,
        "the device is held while the engine is silent"
    );
    assert!(up.of("order-old").is_empty());
    *wrapped.slow_named.lock().unwrap() = 0;
    assert!(eventually_for(WITHIN_THE_BOUND, || up.told("order-old", "JobFailed")).await);
    assert!(wrapped.asked_named.lock().unwrap().len() >= 2);
    assert_eq!(*wrapped.stopped.lock().unwrap(), vec![left.0]);
    assert!(captured.text().contains("no answer within"), "{}", captured.text());
    assert!(eventually_for(WITHIN_THE_BOUND, || recorded(&data).is_empty()).await);
    up.fake.tell(2, placed("order-after", NODE, DEVICE, IMAGE, &[])).await;
    assert!(
        eventually(|| up.told("order-after", "JobStarted")).await,
        "its device is released once its order is ended"
    );
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_runtime_that_finds_no_container_by_name_has_the_order_told_at_once_and_its_device_released() {
    let (captured, _guard) = capture();
    let data = data_dir();
    record(&data, "order-old", None);
    let wrapped = Arc::new(Wrapped::over(holding()));
    *wrapped.no_names.lock().unwrap() = true;
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert_eq!(up.of("order-old")[0]["data"]["reason"], NODE_RESTARTED);
    assert_eq!(wrapped.asked_named.lock().unwrap().len(), 1, "never asked again");
    assert!(wrapped.stopped.lock().unwrap().is_empty());
    up.fake.tell(1, placed("order-new", NODE, DEVICE, IMAGE, &[])).await;
    assert!(
        eventually(|| up.told("order-new", "JobStarted")).await,
        "its device is released"
    );
    let log = captured.text();
    assert_eq!(
        log.matches("the runtime finds no container by name").count(),
        1,
        "{log}"
    );
    assert!(log.contains("order-old") && !log.contains(DEVICE), "{log}");
    assert!(eventually(|| !recorded(&data).contains(&"order-old.json".to_string())).await);
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_container_found_by_its_orders_name_whose_id_cannot_be_recorded_is_stopped_all_the_same() {
    let (captured, _guard) = capture();
    let data = data_dir();
    record(&data, "order-old", None);
    let engine = holding();
    let left = started_named(&engine, Some("order-old")).await;
    let fake = FakePlatform::start().await;
    let node = node(&fake, &data, engine.clone()).await;
    node.records()
        .before_rename(Arc::new(|| Err(std::io::Error::other("the disk is full"))));
    let records = node.clone();
    let up = run(fake, node);
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert_eq!(engine.named("order-old").await.unwrap(), None);
    assert!(!engine.running().await.unwrap().contains(&left));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let failed: Vec<Value> = up.of("order-old");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0]["data"]["reason"], NODE_RESTARTED);
    let log = captured.text();
    assert_eq!(
        log.matches("the run could not be recorded in WINDLET_NODE_MEMBER_DATA")
            .count(),
        1,
        "{log}"
    );
    assert!(
        log.contains("it is stopped all the same") && !log.contains(DEVICE),
        "{log}"
    );
    records.records().before_rename(Arc::new(|| Ok(())));
    up.fake.tell(1, placed("order-new", NODE, DEVICE, IMAGE, &[])).await;
    assert!(
        eventually(|| up.told("order-new", "JobStarted")).await,
        "its device is released"
    );
    up.down().await;
}

#[tokio::test]
async fn a_stop_refused_for_one_record_tells_nothing_and_keeps_it_while_the_other_is_ended() {
    let data = data_dir();
    let engine = holding();
    let refused = started_outside(&engine).await;
    let fine = started_outside(&engine).await;
    record(&data, "order-a", Some(&refused.0));
    record(&data, "order-b", Some(&fine.0));
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some(refused.0.clone());
    let up = up(&data, wrapped).await;
    assert!(eventually(|| up.told("order-b", "JobFailed")).await);
    assert!(eventually(|| recorded(&data) == vec!["order-a.json".to_string()]).await);
    assert!(
        up.of("order-a").is_empty(),
        "a container still running is never told ended"
    );
    assert_eq!(engine.running().await.unwrap(), vec![refused]);
    assert!(eventually(|| !up.fake.received("ReportReadings").is_empty()).await);
    assert!(eventually(|| !up.fake.streams_opened().is_empty()).await);
    up.down().await;
}

#[tokio::test]
async fn a_stop_that_does_not_answer_holds_back_neither_the_readings_nor_the_other_record() {
    let data = data_dir();
    let engine = holding();
    let stuck = started_outside(&engine).await;
    let fine = started_outside(&engine).await;
    record(&data, "order-a", Some(&stuck.0));
    record(&data, "order-b", Some(&fine.0));
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.slow_stop.lock().unwrap() = Some(stuck.0.clone());
    let up = up(&data, wrapped).await;
    assert!(eventually_for(WITHIN_THE_BOUND, || !up.fake.received("ReportReadings").is_empty()).await);
    assert!(eventually_for(WITHIN_THE_BOUND, || !up.fake.streams_opened().is_empty()).await);
    assert!(eventually_for(WITHIN_THE_BOUND, || up.told("order-b", "JobFailed")).await);
    assert!(eventually_for(WITHIN_THE_BOUND, || recorded(&data) == vec!["order-a.json".to_string()]).await);
    assert!(up.of("order-a").is_empty());
    up.down().await;
}

#[tokio::test]
async fn a_stop_cut_short_by_the_node_stopping_leaves_the_remaining_records() {
    let data = data_dir();
    let engine = holding();
    let stuck = started_outside(&engine).await;
    let next = started_outside(&engine).await;
    record(&data, "order-a", Some(&stuck.0));
    record(&data, "order-b", Some(&next.0));
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.slow_stop.lock().unwrap() = Some(stuck.0.clone());
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually(|| wrapped.stopped.lock().unwrap().contains(&stuck.0)).await);
    let fake = up.fake.clone();
    up.down().await;
    assert_eq!(recorded(&data), vec!["order-a.json".to_string()]);
    assert!(fake.facts().iter().all(|f| f["correlationid"] != "order-a"));
    assert_eq!(engine.running().await.unwrap(), vec![stuck]);
}

#[tokio::test]
async fn a_run_is_recorded_when_placed_given_its_container_at_start_and_forgotten_once_its_end_is_taken() {
    let data = data_dir();
    let engine = holding();
    let gate = engine.hold_pulls();
    let fresh = "ghcr.io/example/fresh:1";
    let up = up(&data, engine.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, fresh, &[])).await;
    assert!(eventually(|| !engine.pulled().is_empty()).await);
    assert!(eventually(|| recorded(&data) == vec!["order-1.json".to_string()]).await);
    let placed_record = read_record(&data, "order-1");
    assert_eq!(
        placed_record["container"],
        Value::Null,
        "recorded from the placement, before any pull"
    );
    assert_eq!(placed_record["node"], NODE);
    assert_eq!(
        placed_record["account_sha256"],
        windlet_node_member::records::account_sha256(ACCOUNT)
    );
    gate.add_permits(1);
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    let container = engine.running().await.unwrap().remove(0);
    let kept = std::fs::read_to_string(Path::new(&data).join("runs/order-1.json")).unwrap();
    assert!(!kept.contains(KEY) && !kept.contains(ACCOUNT));
    assert_eq!(read_record(&data, "order-1")["container"], container.0.as_str());
    up.fake.delay("ReportFacts", Duration::from_millis(300));
    engine.exit(&container, 0, "").unwrap();
    assert!(eventually(|| up.told("order-1", "JobFinished")).await);
    assert_eq!(
        recorded(&data),
        vec!["order-1.json".to_string()],
        "kept until the platform has taken the end"
    );
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test]
async fn a_record_says_the_node_pulled_its_image_before_the_pull_begins_and_keeps_saying_so_once_it_runs() {
    let data = data_dir();
    let engine = holding();
    let gate = engine.hold_pulls();
    let up = up(&data, engine.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| !engine.pulled().is_empty()).await);
    assert_eq!(read_record(&data, "order-1")["pulled"], true);
    gate.add_permits(1);
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    assert_eq!(read_record(&data, "order-1")["pulled"], true);
    assert_eq!(read_record(&data, "order-1")["container"], "fake-1");
    up.down().await;
}

#[tokio::test]
async fn a_record_of_an_image_the_engine_held_before_its_pull_says_the_node_did_not_download_it() {
    let data = data_dir();
    let engine = holding();
    let up = up(&data, engine.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, THEIRS, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    assert_eq!(read_record(&data, "order-1")["pulled"], false);
    assert_eq!(read_record(&data, "order-1")["container"], "fake-1");
    up.down().await;
}

#[tokio::test]
async fn an_image_a_record_says_the_node_pulled_is_removed_by_its_digest_when_its_order_is_ended_at_the_next_start() {
    let data = data_dir();
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(
            vec![DEVICE.into()],
            vec![ImageRef(IMAGE.into()), ImageRef(THEIRS.into())],
        )
        .with_open_registry(),
    );
    let mine = ImageRef(IMAGE.into()).pinned("sha256:0a0b0c");
    engine.pull(&mine, Arc::new(|_| {})).await.unwrap();
    record_pulled(&data, "order-old", Some("fake-gone"), Some(&mine.0));
    let up = up(&data, engine.clone()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert!(eventually(|| engine.removed() == vec![mine.clone()]).await);
    assert!(!engine.holds(&mine).await.unwrap());
    assert!(
        engine.holds(&ImageRef(IMAGE.into())).await.unwrap(),
        "the owner's tag stays"
    );
    assert!(engine.holds(&ImageRef(THEIRS.into())).await.unwrap());
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test]
async fn an_image_whose_order_ended_while_the_node_was_down_is_removed_though_images_are_kept() {
    let data = data_dir();
    let engine = Arc::new(windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![]).with_open_registry());
    let mine = ImageRef(IMAGE.into()).pinned("sha256:0a0b0c");
    engine.pull(&mine, Arc::new(|_| {})).await.unwrap();
    record_pulled(&data, "order-old", Some("fake-gone"), Some(&mine.0));
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_DATA", &data),
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ],
        ),
        Arc::new(card()),
        engine.clone(),
        quick(),
    )
    .await
    .unwrap();
    let up = run(fake, node);
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert!(eventually(|| engine.removed() == vec![mine.clone()]).await);
    up.down().await;
}

#[tokio::test]
async fn a_crash_between_an_orders_record_and_left_json_removes_the_image_and_forgets_its_entry() {
    let data = data_dir();
    let engine = Arc::new(windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![]).with_open_registry());
    let mine = ImageRef(IMAGE.into()).pinned("sha256:0a0b0c");
    engine.pull(&mine, Arc::new(|_| {})).await.unwrap();
    record_pulled(&data, "order-old", Some("fake-gone"), Some(&mine.0));
    let left = std::path::Path::new(&data).join("left.json");
    let entry = serde_json::json!([{ "image": mine.0, "left_at": 4102444800u64, "disk_bytes": 0, "engine_bytes": 0 }]);
    std::fs::write(&left, entry.to_string()).unwrap();
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_DATA", &data),
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ],
        ),
        Arc::new(card()),
        engine.clone(),
        quick(),
    )
    .await
    .unwrap();
    let up = run(fake, node);
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert!(eventually(|| engine.removed() == vec![mine.clone()]).await);
    assert!(eventually(|| std::fs::read_to_string(&left).is_ok_and(|text| text == "[]")).await);
    up.down().await;
}

#[tokio::test]
async fn an_image_a_record_from_before_digests_names_by_tag_alone_is_left_on_the_engine_and_said_so() {
    let (captured, _guard) = capture();
    let data = data_dir();
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![ImageRef(IMAGE.into())]).with_open_registry(),
    );
    record_pulled(&data, "order-old", Some("fake-gone"), None);
    let up = up(&data, engine.clone()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    assert!(eventually(|| recorded(&data).is_empty()).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(engine.removed().is_empty());
    assert!(engine.holds(&ImageRef(IMAGE.into())).await.unwrap());
    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains("recorded its order's image by tag alone"), "{log}");
    up.down().await;
}

#[tokio::test]
async fn an_image_a_record_does_not_say_the_node_pulled_is_never_removed() {
    let data = data_dir();
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![ImageRef(IMAGE.into())]).with_open_registry(),
    );
    record(&data, "order-old", Some("fake-gone"));
    let up = up(&data, engine.clone()).await;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(engine.removed().is_empty());
    assert!(engine.holds(&ImageRef(IMAGE.into())).await.unwrap());
    up.down().await;
}

#[tokio::test]
async fn a_node_stopping_with_a_stop_that_fails_tells_nothing_and_keeps_the_record() {
    let data = data_dir();
    let engine = holding();
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some("fake-1".into());
    let up = up(&data, wrapped).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    let fake = up.fake.clone();
    up.down().await;
    assert!(!fake.fact_types().contains(&"JobFailed".to_string()));
    assert_eq!(recorded(&data), vec!["order-1.json".to_string()]);
}

#[tokio::test]
async fn a_container_the_node_did_not_record_is_never_stopped() {
    let data = data_dir();
    let engine = holding();
    let theirs = started_outside(&engine).await;
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    let up = up(&data, wrapped.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    up.down().await;
    assert_eq!(engine.running().await.unwrap(), vec![theirs.clone()]);
    assert!(!wrapped.stopped.lock().unwrap().contains(&theirs.0));
}

#[tokio::test(flavor = "current_thread")]
async fn records_of_another_node_or_account_are_left_alone_and_counted() {
    let (captured, _guard) = capture();
    let data = data_dir();
    let engine = holding();
    let theirs = started_outside(&engine).await;
    record_of(&data, "lab-b", ACCOUNT, "order-b", Some(&theirs.0));
    record_of(&data, NODE, "account-2", "order-c", Some(&theirs.0));
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    let up = up(&data, wrapped.clone()).await;
    assert!(eventually(|| captured.text().contains("records of another node or another account")).await);
    assert!(captured.text().contains("records=2"));
    assert!(wrapped.stopped.lock().unwrap().is_empty());
    assert_eq!(
        recorded(&data),
        vec!["order-b.json".to_string(), "order-c.json".to_string()]
    );
    assert!(up.fake.facts().is_empty());
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_record_is_moved_aside_and_told_once_and_a_partial_one_removed() {
    let (captured, _guard) = capture();
    let data = data_dir();
    let runs = runs_dir(&data);
    std::fs::write(runs.join("order-x.json"), "{ not a record").unwrap();
    std::fs::write(runs.join("order-y.json.partial"), "{").unwrap();
    let fake = FakePlatform::start().await;
    let node = patient(&fake, &data).await;
    let slow_disk = quick().call_bound * 2;
    node.records()
        .before_tidy(Arc::new(move || std::thread::sleep(slow_disk)));
    let up = run(fake, node);
    assert!(eventually(|| captured.text().contains("moved to runs/broken")).await);
    assert!(eventually(|| captured.text().contains("was writing when it stopped were removed")).await);
    assert!(Path::new(&data).join("runs/broken/order-x.json").is_file());
    assert!(!runs.join("order-y.json.partial").exists());
    up.down().await;
    let before = captured.text().matches("moved to runs/broken").count();
    let fake = FakePlatform::start().await;
    let node = patient(&fake, &data).await;
    let again = run(fake, node);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        captured.text().matches("moved to runs/broken").count(),
        before,
        "not told at every start"
    );
    again.down().await;
}

async fn patient(fake: &FakePlatform, data: &str) -> Arc<Node> {
    Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", data)]),
        Arc::new(card()),
        holding(),
        windlet_node_member::Tuning {
            call_bound: Duration::from_secs(30),
            ..quick()
        },
    )
    .await
    .unwrap()
}

async fn up_with(data: &str, runtime: Arc<dyn Runtime>) -> Up {
    up(data, runtime).await
}

#[tokio::test(flavor = "current_thread")]
async fn a_runs_directory_that_cannot_be_read_is_warned_and_not_handled() {
    if as_root() {
        return;
    }
    let (captured, _guard) = capture();
    let data = data_dir();
    record(&data, "order-old", None);
    let fake = FakePlatform::start().await;
    let node = node(&fake, &data, holding()).await;
    let runs = Path::new(&data).join("runs");
    mode(&runs, 0o300);
    let up = run(fake, node);
    assert!(eventually(|| captured.text().contains("not handled at this start")).await);
    mode(&runs, 0o700);
    assert!(up.of("order-old").is_empty());
    up.down().await;
}

#[tokio::test]
async fn a_member_data_the_node_cannot_use_refuses_the_node_naming_it() {
    if as_root() {
        return;
    }
    let fake = FakePlatform::start().await;
    let shared = data_dir();
    std::fs::create_dir_all(&shared).unwrap();
    mode(Path::new(&shared), 0o755);
    let why = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &shared)]),
        Arc::new(card()),
        holding(),
        quick(),
    )
    .await
    .err()
    .unwrap();
    assert!(
        why.starts_with("WINDLET_NODE_MEMBER_DATA") && why.contains("0700"),
        "{why}"
    );
    assert_eq!(
        std::fs::metadata(&shared).unwrap().permissions().mode() & 0o777,
        0o755,
        "a directory the node did not make is never changed"
    );

    let data = data_dir();
    let first = node(&fake, &data, holding()).await;
    let why = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &data)]),
        Arc::new(card()),
        holding(),
        quick(),
    )
    .await
    .err()
    .unwrap();
    assert!(
        why.starts_with("WINDLET_NODE_MEMBER_DATA") && why.contains("another windlet-node-member"),
        "{why}"
    );
    drop(first);
}

#[tokio::test]
async fn a_stop_that_fails_keeps_the_order_and_its_device_until_a_stop_works_then_tells_its_end() {
    let data = data_dir();
    let engine = holding();
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some("fake-1".into());
    let up = up(&data, wrapped.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    up.fake
        .tell(
            2,
            platform_event(
                "JobStopping",
                "order-1",
                json!({ "job": "order-1", "peer": NODE, "reason": "stopped by its client" }),
            ),
        )
        .await;
    assert!(
        eventually(|| wrapped.stopped.lock().unwrap().len() >= 2).await,
        "the stop is tried again"
    );
    assert!(!up.told("order-1", "JobStopped"));
    assert_eq!(read_record(&data, "order-1")["container"], "fake-1");
    up.fake.tell(3, placed("order-2", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-2", "JobFailed")).await);
    assert_eq!(
        up.of("order-2")[0]["data"]["reason"],
        windlet_node_member::node::HELD_UNSTOPPED,
        "the device stays held while its container runs"
    );
    assert_eq!(
        engine.running().await.unwrap().len(),
        1,
        "no second container on the device"
    );
    *wrapped.refused_stop.lock().unwrap() = None;
    assert!(eventually(|| up.told("order-1", "JobStopped")).await);
    assert!(engine.running().await.unwrap().is_empty());
    assert!(eventually(|| !recorded(&data).contains(&"order-1.json".to_string())).await);
    up.down().await;
}

#[tokio::test]
async fn out_of_memory_or_a_closed_engine_with_a_stop_that_fails_tells_its_end_only_once_a_stop_works() {
    let data = data_dir();
    let engine = holding();
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some("fake-1".into());
    let up = up(&data, wrapped.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    engine.out_of_memory(&ContainerId("fake-1".into())).unwrap();
    assert!(eventually(|| wrapped.stopped.lock().unwrap().len() >= 2).await);
    assert!(!up.told("order-1", "JobFailed"));
    assert_eq!(recorded(&data), vec!["order-1.json".to_string()]);
    *wrapped.refused_stop.lock().unwrap() = None;
    assert!(eventually(|| up.told("order-1", "JobFailed")).await);
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;

    let data = data_dir();
    let engine = holding();
    let wrapped = Arc::new(Wrapped::with_closable_events(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some("fake-1".into());
    let closed = up_with(&data, wrapped.clone()).await;
    closed.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| closed.told("order-1", "JobStarted")).await);
    wrapped.close_events();
    assert!(eventually(|| wrapped.stopped.lock().unwrap().len() >= 2).await);
    assert!(!closed.told("order-1", "JobFailed"));
    *wrapped.refused_stop.lock().unwrap() = None;
    assert!(eventually(|| closed.told("order-1", "JobFailed")).await);
    assert!(engine.running().await.unwrap().is_empty());
    closed.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_run_whose_container_cannot_be_recorded_is_stopped_and_told_job_failed() {
    if as_root() {
        return;
    }
    let (captured, _guard) = capture();
    let data = data_dir();
    let engine = holding();
    let fake = FakePlatform::start().await;
    let node = node(&fake, &data, engine.clone()).await;
    let runs = Path::new(&data).join("runs");
    mode(&runs, 0o500);
    let up = run(fake, node);
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobFailed")).await);
    let failed = up.of("order-1").into_iter().find(|f| f["type"] == "JobFailed").unwrap();
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::UNRECORDED);
    assert!(
        up.told("order-1", "ImagePulled"),
        "the placement's own record failing did not stop the run"
    );
    assert!(
        !up.told("order-1", "JobStarted"),
        "a container the node cannot record is never told started"
    );
    assert!(
        engine.running().await.unwrap().is_empty(),
        "the unrecorded container is stopped"
    );
    let log = captured.text();
    assert!(
        log.contains("it goes on, and its container is recorded when it starts"),
        "{log}"
    );
    assert!(
        log.contains("its container is stopped, since a run the node cannot find again must not outlive it"),
        "{log}"
    );
    mode(&runs, 0o700);
    up.down().await;
}

#[tokio::test]
async fn a_terminal_fact_refused_as_bad_settles_its_record() {
    let data = data_dir();
    let engine = holding();
    let up = up(&data, engine.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    assert!(eventually(|| up.fake.received("ReportFacts").len() >= 2).await);
    up.fake.answer_next("ReportFacts", 400, r#"{"error":"Facts: refused"}"#);
    engine.exit(&ContainerId("fake-1".into()), 0, "").unwrap();
    assert!(eventually(|| up.told("order-1", "JobFinished")).await);
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test]
async fn a_terminal_fact_refused_for_its_credential_or_its_address_keeps_the_record() {
    for status in [401, 403, 404] {
        let data = data_dir();
        let engine = holding();
        let up = up(&data, engine.clone()).await;
        up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
        assert!(eventually(|| up.told("order-1", "JobStarted")).await);
        assert!(eventually(|| up.fake.received("ReportFacts").len() >= 2).await);
        up.fake.answer_next("ReportFacts", status, "");
        engine.exit(&ContainerId("fake-1".into()), 0, "").unwrap();
        assert!(eventually(|| up.told("order-1", "JobFinished")).await);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(recorded(&data), vec!["order-1.json".to_string()], "{status}");
        up.down().await;
    }
}

#[tokio::test]
async fn a_terminal_fact_answered_503_keeps_its_record_until_it_is_taken() {
    let data = data_dir();
    let engine = holding();
    let up = up(&data, engine.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    assert!(eventually(|| up.fake.received("ReportFacts").len() >= 2).await);
    for _ in 0..3 {
        up.fake.answer_next("ReportFacts", 503, "");
    }
    engine.exit(&ContainerId("fake-1".into()), 0, "").unwrap();
    assert!(eventually(|| up.told("order-1", "JobFinished")).await);
    assert_eq!(recorded(&data), vec!["order-1.json".to_string()]);
    assert!(eventually(|| up.fake.received("ReportFacts").len() >= 5).await);
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.down().await;
}

#[tokio::test]
async fn a_terminal_fact_unanswered_when_the_node_stops_leaves_its_record() {
    let data = data_dir();
    let engine = holding();
    let up = up(&data, engine.clone()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    assert!(eventually(|| up.fake.received("ReportFacts").len() >= 2).await);
    up.fake.delay("ReportFacts", Duration::from_secs(60));
    engine.exit(&ContainerId("fake-1".into()), 0, "").unwrap();
    assert!(eventually(|| up.told("order-1", "JobFinished")).await);
    up.down().await;
    assert_eq!(recorded(&data), vec!["order-1.json".to_string()]);
}

#[tokio::test]
async fn an_earlier_runs_container_holds_its_device_until_its_stop_works() {
    let data = data_dir();
    let engine = holding();
    let orphan = started_outside(&engine).await;
    record(&data, "order-a", Some(&orphan.0));
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some(orphan.0.clone());
    let up = up(&data, wrapped.clone()).await;
    assert!(
        eventually(|| wrapped.stopped.lock().unwrap().len() >= 2).await,
        "its stop is tried again"
    );
    up.fake.tell(1, placed("order-b", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-b", "JobFailed")).await);
    assert_eq!(
        up.of("order-b")[0]["data"]["reason"],
        windlet_node_member::node::HELD_UNSTOPPED
    );
    up.fake.tell(2, placed("order-a", NODE, DEVICE, IMAGE, &[])).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        up.of("order-a").is_empty(),
        "an order the node still holds from its record is not run again"
    );
    assert_eq!(engine.running().await.unwrap(), vec![orphan.clone()]);
    *wrapped.refused_stop.lock().unwrap() = None;
    assert!(eventually(|| up.told("order-a", "JobFailed")).await);
    assert_eq!(up.of("order-a")[0]["data"]["reason"], NODE_RESTARTED);
    assert!(eventually(|| recorded(&data).is_empty()).await);
    up.fake.tell(3, placed("order-c", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-c", "JobStarted")).await);
    up.down().await;
}

fn stalled(node: &Node) -> std::sync::mpsc::Sender<()> {
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = std::sync::Mutex::new(held);
    node.records().before_find(Arc::new(move || {
        let _ = held.lock().unwrap().recv();
    }));
    release
}

#[tokio::test(flavor = "current_thread")]
async fn records_that_cannot_be_read_in_time_hold_back_neither_the_stream_nor_the_start() {
    let (captured, _guard) = capture();
    let data = data_dir();
    let fake = FakePlatform::start().await;
    let node = node(&fake, &data, holding()).await;
    let release = stalled(&node);
    let up = run(fake, node);
    assert!(eventually_for(WITHIN_THE_BOUND, || !up.fake.streams_opened().is_empty()).await);
    assert!(captured.text().contains("were not read in time"), "{}", captured.text());
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    let _ = release.send(());
    up.down().await;
}

#[tokio::test]
async fn a_read_abandoned_at_its_bound_changes_nothing_when_it_ends() {
    let data = data_dir();
    let runs = runs_dir(&data);
    std::fs::write(runs.join("broken-record.json"), "{").unwrap();
    std::fs::write(runs.join("order-9.json.1234.partial"), "").unwrap();
    let fake = FakePlatform::start().await;
    let node = node(&fake, &data, holding()).await;
    let release = stalled(&node);
    let up = run(fake, node);
    assert!(eventually_for(WITHIN_THE_BOUND, || !up.fake.streams_opened().is_empty()).await);
    let _ = release.send(());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(runs.join("broken-record.json").is_file());
    assert!(runs.join("order-9.json.1234.partial").is_file());
    assert!(!runs.join("broken").exists());
    up.down().await;
}

#[tokio::test]
async fn a_stop_asked_while_the_records_are_read_is_heard() {
    let data = data_dir();
    let fake = FakePlatform::start().await;
    let node = patient(&fake, &data).await;
    let release = stalled(&node);
    let up = run(fake, node);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(up.fake.streams_opened().is_empty(), "the records are still being read");
    let began = tokio::time::Instant::now();
    let _ = up.stop.send(());
    let ended = tokio::time::timeout(Duration::from_secs(10), up.running).await;
    assert!(ended.is_ok());
    assert!(
        began.elapsed() < Duration::from_secs(6),
        "the stop did not wait for the records"
    );
    let _ = release.send(());
}

#[test]
fn a_node_stopped_while_its_records_are_read_comes_back_though_the_read_never_ends() {
    let data = data_dir();
    let (keep, kept) = std::sync::mpsc::channel();
    let began = std::time::Instant::now();
    windlet_node_member::run_to_end(
        async move {
            let fake = FakePlatform::start().await;
            let tuning = windlet_node_member::Tuning {
                call_bound: Duration::from_secs(30),
                ..quick()
            };
            let node = Node::new(
                settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &data)]),
                Arc::new(card()),
                holding(),
                tuning,
            )
            .await
            .unwrap();
            keep.send(stalled(&node)).unwrap();
            let up = run(fake, node);
            tokio::time::sleep(Duration::from_millis(200)).await;
            let _ = up.stop.send(());
            let _ = up.running.await;
        },
        Duration::from_secs(1),
    )
    .unwrap();
    assert!(
        began.elapsed() < Duration::from_secs(8),
        "the runtime went without waiting for the read"
    );
    drop(kept);
}

#[tokio::test(flavor = "current_thread")]
async fn setting_aside_that_does_not_end_in_time_holds_back_neither_the_stream_nor_the_start() {
    let (captured, _guard) = capture();
    let data = data_dir();
    let runs = runs_dir(&data);
    std::fs::write(runs.join("broken-record.json"), "{").unwrap();
    let fake = FakePlatform::start().await;
    let node = node(&fake, &data, holding()).await;
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = std::sync::Mutex::new(held);
    node.records().before_tidy(Arc::new(move || {
        let _ = held.lock().unwrap().recv();
    }));
    let up = run(fake, node);
    assert!(eventually_for(WITHIN_THE_BOUND, || !up.fake.streams_opened().is_empty()).await);
    assert!(
        captured.text().contains("were not set aside in time"),
        "{}",
        captured.text()
    );
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(eventually(|| up.told("order-1", "JobStarted")).await);
    let _ = release.send(());
    up.down().await;
}

async fn beside_an_unstopped_order(host_memory: Option<u64>) -> (Up, Arc<Wrapped>, ContainerId) {
    let data = data_dir();
    record(&data, "order-old", None);
    if let Some(bytes) = host_memory {
        let file = runs_dir(&data).join("order-old.json");
        let mut kept: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        kept["host_memory_bytes"] = json!(bytes);
        std::fs::write(file, kept.to_string()).unwrap();
    }
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into(), "GPU-test-1".into()], vec![ImageRef(THEIRS.into())])
            .with_open_registry(),
    );
    let left = started_named(&engine, Some("order-old")).await;
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.refused_stop.lock().unwrap() = Some(left.0.clone());
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_DATA", &data),
                ("WINDLET_NODE_MEMBER_JOB_MEMORY", "1G"),
            ],
        ),
        Arc::new(card().with_device(windlet_node_gpu::Fake::cuda_card(
            "GPU-test-1",
            "NVIDIA GeForce RTX 5090",
            32,
            "13.0",
        ))),
        wrapped.clone(),
        quick(),
    )
    .await
    .unwrap();
    let up = run(fake, node);
    assert!(eventually(|| !wrapped.stopped.lock().unwrap().is_empty()).await);
    (up, wrapped, left)
}

#[tokio::test(flavor = "current_thread")]
async fn an_order_an_earlier_run_left_unstopped_holds_the_host_memory_its_record_says() {
    let (up, wrapped, _) = beside_an_unstopped_order(Some(256 << 20)).await;
    up.fake
        .tell(1, placed_with_floor("order-new", "GPU-test-1", 512 << 20))
        .await;
    assert!(
        eventually(|| up.told("order-new", "JobStarted")).await,
        "{:?}",
        up.of("order-new")
    );
    *wrapped.refused_stop.lock().unwrap() = None;
    up.down().await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_order_left_unstopped_whose_record_names_no_host_memory_holds_all_the_node_shares_until_it_stops() {
    let (up, wrapped, _) = beside_an_unstopped_order(None).await;
    up.fake
        .tell(1, placed_with_floor("order-new", "GPU-test-1", 512 << 20))
        .await;
    assert!(eventually(|| up.told("order-new", "JobFailed")).await);
    assert_eq!(
        up.of("order-new")[0]["data"]["reason"],
        windlet_node_member::node::HOST_MEMORY_HELD,
        "its container was started before each held its order's floor, so it may hold all of it"
    );
    *wrapped.refused_stop.lock().unwrap() = None;
    assert!(eventually(|| up.told("order-old", "JobFailed")).await);
    up.fake
        .tell(2, placed_with_floor("order-next", "GPU-test-1", 512 << 20))
        .await;
    assert!(eventually(|| up.told("order-next", "JobStarted")).await);
    up.down().await;
}
