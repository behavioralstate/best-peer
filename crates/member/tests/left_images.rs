#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use support::*;
use tokio::sync::oneshot;
use windlet_node_member::{Ended, Node};
use windlet_node_runtime::{ImageRef, Runtime};

const TRAIN: &str = "ghcr.io/example/train:1";
const OTHER: &str = "ghcr.io/example/other:1";
const THIRD: &str = "ghcr.io/example/third:1";

struct Up {
    fake: FakePlatform,
    engine: Arc<windlet_node_runtime::Fake>,
    data: String,
    stop: Option<oneshot::Sender<()>>,
    running: tokio::task::JoinHandle<Ended>,
}

impl Up {
    async fn with(engine: windlet_node_runtime::Fake, kept_for: &str) -> Self {
        let data = data_dir();
        Self::start(
            Arc::new(engine),
            card(),
            &[
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", kept_for),
                ("WINDLET_NODE_MEMBER_DATA", &data),
            ],
        )
        .await
    }

    async fn start(engine: Arc<windlet_node_runtime::Fake>, gpu: windlet_node_gpu::Fake, env: &[(&str, &str)]) -> Self {
        let fake = FakePlatform::start().await;
        let data = env
            .iter()
            .find(|(k, _)| *k == "WINDLET_NODE_MEMBER_DATA")
            .unwrap()
            .1
            .to_string();
        let node = Node::new(settings(&fake.url, env), Arc::new(gpu), engine.clone(), quick())
            .await
            .unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(node.run(async {
            let _ = stopped.await;
        }));
        Self {
            fake,
            engine,
            data,
            stop: Some(stop),
            running,
        }
    }

    fn of(&self, order: &str) -> Vec<Value> {
        self.fake
            .facts()
            .into_iter()
            .filter(|f| f["correlationid"] == order)
            .collect()
    }

    async fn until_told(&self, order: &str, r#type: &str) -> Value {
        assert!(
            eventually(|| self.of(order).iter().any(|f| f["type"] == r#type)).await,
            "no {type} for {order}; told {:?}",
            self.of(order)
        );
        self.of(order).into_iter().find(|f| f["type"] == r#type).unwrap()
    }

    async fn run_to_its_end(&self, sequence: u64, order: &str, image: &str) {
        self.fake.tell(sequence, placed(order, NODE, DEVICE, image, &[])).await;
        self.until_told(order, "JobStarted").await;
        let running = self.engine.running().await.unwrap();
        self.engine.exit(&running[0], 0, "").unwrap();
        self.until_told(order, "JobFinished").await;
    }

    fn read(&self, field: &str) -> Option<u64> {
        self.fake
            .received("ReportReadings")
            .last()
            .and_then(|r| r.data().get(field).and_then(|b| b.as_u64()))
    }

    async fn until_read(&self, field: &str) -> u64 {
        assert!(eventually(|| self.read(field).is_some()).await, "no {field} read");
        self.read(field).unwrap()
    }

    fn left(&self) -> Vec<Value> {
        std::fs::read(std::path::Path::new(&self.data).join("left.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        self.running.await.unwrap();
    }
}

fn sharing(order: &str, device: &str, image: &str) -> Value {
    let mut placed = placed(order, NODE, device, image, &[]);
    placed["data"]["host_memory_bytes"] = (256u64 << 20).into();
    placed
}

fn plenty() -> windlet_node_runtime::Fake {
    let engine = engine();
    engine.set_image_room(Some(500 << 30));
    engine
}

#[tokio::test]
async fn a_second_order_of_the_same_image_downloads_nothing_and_the_image_stays_after_it() {
    let up = Up::with(plenty(), "7d").await;
    up.run_to_its_end(1, "order-1", TRAIN).await;
    assert_eq!(up.engine.pulled().len(), 1);
    assert!(up.engine.removed().is_empty(), "left for a next order");
    assert_eq!(up.left().len(), 1);

    up.run_to_its_end(2, "order-2", TRAIN).await;
    assert_eq!(up.engine.pulled().len(), 1, "the second order downloads nothing");
    assert!(up.engine.removed().is_empty());
    assert_eq!(up.left().len(), 1, "the one image, left again");
    up.stop().await;
}

#[tokio::test]
async fn an_image_that_has_waited_its_time_is_removed_by_its_digest() {
    let up = Up::with(plenty(), "1s").await;
    up.run_to_its_end(1, "order-1", TRAIN).await;
    let digest = pinned(&up.engine, TRAIN).await;
    assert!(eventually_for(Duration::from_secs(5), || up.engine.removed() == vec![digest.clone()]).await);
    assert!(eventually(|| up.left().is_empty()).await);
    up.stop().await;
}

#[tokio::test]
async fn a_pull_short_of_room_takes_what_was_left_oldest_first_before_it_is_refused() {
    let up = Up::with(plenty(), "7d").await;
    up.run_to_its_end(1, "order-1", TRAIN).await;
    up.run_to_its_end(2, "order-2", OTHER).await;
    assert!(up.engine.removed().is_empty());
    let (train, other) = (pinned(&up.engine, TRAIN).await, pinned(&up.engine, OTHER).await);

    up.engine.set_image_room(Some(60 << 30));
    up.run_to_its_end(3, "order-3", THIRD).await;
    assert_eq!(
        up.engine.removed(),
        vec![train, other],
        "under the floor and the bound together, room comes before the pull"
    );
    assert_eq!(up.left().len(), 1, "the third, left in its turn");
    up.stop().await;
}

#[tokio::test]
async fn the_owners_disk_falling_under_the_floor_takes_what_was_left() {
    let up = Up::with(plenty(), "7d").await;
    up.run_to_its_end(1, "order-1", TRAIN).await;
    let digest = pinned(&up.engine, TRAIN).await;
    assert!(up.engine.removed().is_empty());

    up.engine.set_image_room(Some(1 << 30));
    assert!(eventually_for(Duration::from_secs(5), || up.engine.removed() == vec![digest.clone()]).await);
    up.stop().await;
}

#[tokio::test]
async fn an_orders_disk_short_of_room_takes_what_was_left_before_it_is_refused() {
    let engine = plenty();
    engine.set_disk_room(100 << 30);
    let up = Up::with(engine, "7d").await;
    up.run_to_its_end(1, "order-1", OTHER).await;
    assert!(up.engine.removed().is_empty());
    let digest = pinned(&up.engine, OTHER).await;

    up.engine.set_disk_room(1 << 30);
    up.fake.tell(2, placed_with_disk("order-2", 2 << 30)).await;
    assert!(eventually(|| up.engine.removed().contains(&digest)).await);
    up.stop().await;
}

#[tokio::test]
async fn a_pull_that_failed_leaves_nothing_behind() {
    let up = Up::with(plenty(), "7d").await;
    let large = ImageRef("ghcr.io/example/large:1".into());
    up.engine.sized(large.clone(), (25 << 30) + 1);
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
    up.until_told("order-1", "JobFailed").await;
    assert!(up.left().is_empty());
    assert_eq!(up.engine.removed(), vec![pinned(&up.engine, &large.0).await]);
    up.stop().await;
}

#[tokio::test]
async fn an_image_the_host_held_before_is_never_left_nor_removed() {
    let cuda = ImageRef("nvidia/cuda:12.8.0-base-ubuntu24.04".into());
    let engine = windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![cuda.clone()]);
    engine.registry_has(cuda.clone());
    engine.set_image_room(Some(1 << 30));
    let up = Up::with(engine, "1s").await;
    up.run_to_its_end(1, "order-1", &cuda.0).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(up.left().is_empty());
    assert!(up.engine.removed().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn an_image_left_by_an_earlier_order_and_past_a_bound_lowered_since_is_given_back_as_a_pulled_one_is() {
    let engine = Arc::new(plenty());
    engine.unpacks(ImageRef(TRAIN.into()), 7 << 30);
    let data = data_dir();
    for (at, bound, told) in [
        (1, "25G", "JobStarted"),
        (2, "5G", "JobFailed"),
        (3, "7G", "JobStarted"),
    ] {
        let up = Up::start(
            engine.clone(),
            card(),
            &[
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
                ("WINDLET_NODE_MEMBER_IMAGE_BOUND", bound),
                ("WINDLET_NODE_MEMBER_DATA", &data),
            ],
        )
        .await;
        let order = format!("order-{at}");
        up.fake.tell(at, placed(&order, NODE, DEVICE, TRAIN, &[])).await;
        let end = up.until_told(&order, told).await;
        if told == "JobFailed" {
            assert_eq!(end["data"]["reason"], windlet_node_member::node::IMAGE_LARGE);
            assert!(!up.of(&order).iter().any(|f| f["type"] == "ImagePulled"));
        } else {
            let running = engine.running().await.unwrap();
            engine.exit(&running[0], 0, "").unwrap();
            up.until_told(&order, "JobFinished").await;
        }
        assert!(
            eventually(|| up.left().len() == 1).await,
            "the image waits for a next order"
        );
        up.stop().await;
    }
    assert_eq!(engine.pulled().len(), 1, "the later orders found it on the engine");
}

#[tokio::test]
async fn an_image_being_pulled_is_told_with_the_readings_by_its_bytes_and_rate_and_not_after() {
    let engine = Arc::new(plenty());
    engine.sized(ImageRef(TRAIN.into()), 8000);
    let midway = engine.hold_pulls_midway();
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_READINGS_SECONDS", "1"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
        ],
    )
    .await;

    up.fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    let pulling = || -> Vec<Vec<Value>> {
        up.fake
            .received("ReportReadings")
            .iter()
            .filter_map(|r| r.data()["Pulling"].as_array().cloned())
            .collect()
    };
    assert!(eventually(|| pulling().len() > 1).await);
    let told = pulling()[0].clone();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0]["Phase"], "downloading");
    assert_eq!(told[0]["TotalFinal"], true);
    assert_eq!(told[0]["ProgressPct"], 50);
    assert_eq!(told[0]["Order"], "order-1");
    assert_eq!(told[0]["TotalBytes"], 8000);
    assert_eq!(told[0]["Bytes"], 4000, "half way, as the engine said it");
    assert!(
        told[0]["BytesPerSecond"].as_u64().is_some_and(|r| r > 0 && r <= 4000),
        "{told:?}"
    );
    assert!(!told[0].to_string().contains("train"), "the order, never its image");
    assert_eq!(
        pulling()[1][0]["BytesPerSecond"],
        0,
        "its rate now, since the last reading: nothing came meanwhile"
    );

    midway.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    let reported = up.fake.received("ReportReadings").len();
    assert!(eventually(|| up.fake.received("ReportReadings").len() > reported + 1).await);
    let last = up.fake.received("ReportReadings").last().unwrap().data().clone();
    assert!(last.get("Pulling").is_none(), "{last}");
    up.stop().await;
}

#[tokio::test]
async fn an_image_downloaded_whole_is_told_unpacking_with_no_rate_until_it_is_made() {
    let engine = Arc::new(plenty().reporting(&[100]));
    engine.sized(ImageRef(TRAIN.into()), 8000);
    let midway = engine.hold_pulls_midway();
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_READINGS_SECONDS", "1"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
        ],
    )
    .await;

    up.fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    let pulling = || {
        up.fake
            .received("ReportReadings")
            .iter()
            .find_map(|r| r.data()["Pulling"].as_array().cloned())
    };
    assert!(eventually(|| pulling().is_some()).await);
    let told = pulling().unwrap()[0].clone();
    assert_eq!(told["Phase"], "unpacking");
    assert_eq!(told["Bytes"], told["TotalBytes"]);
    assert!(
        told.get("BytesPerSecond").is_some_and(Value::is_null),
        "nothing downloads: {told}"
    );
    assert_eq!(told["ProgressPct"], 99, "done only once the image is there");

    midway.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn an_order_being_set_up_is_told_with_the_readings_by_its_step_until_its_job_starts() {
    let engine = Arc::new(plenty());
    let starts = engine.hold_starts();
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_READINGS_SECONDS", "1"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
        ],
    )
    .await;

    up.fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    up.until_told("order-1", "ImagePulled").await;
    let starting = || {
        up.fake
            .received("ReportReadings")
            .iter()
            .rev()
            .find_map(|r| r.data()["Starting"].as_array().cloned())
    };
    assert!(eventually(|| starting().is_some_and(|s| s[0]["Seconds"].as_u64() > Some(0))).await);
    let told = starting().unwrap();
    assert_eq!(told.len(), 1);
    assert_eq!(
        (&told[0]["Order"], &told[0]["Step"]),
        (&json!("order-1"), &json!("container"))
    );

    starts.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    let reported = up.fake.received("ReportReadings").len();
    assert!(eventually(|| up.fake.received("ReportReadings").len() > reported + 1).await);
    let last = up.fake.received("ReportReadings").last().unwrap().data().clone();
    assert!(last.get("Starting").is_none(), "{last}");
    up.stop().await;
}

#[tokio::test]
async fn what_was_left_outlasts_a_restart_and_its_room_as_read_across_its_pull_is_counted_free() {
    let data = data_dir();
    let engine = Arc::new(plenty());
    engine.set_disk_room(100 << 30);
    let gate = engine.hold_pulls();
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ("WINDLET_NODE_MEMBER_DATA", &data),
        ],
    )
    .await;
    let room_before = up.until_read("ImageRoomBytes").await;

    up.fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| engine.pulled().len() == 1).await);
    engine.set_disk_room(95 << 30);
    engine.set_image_room(Some(495 << 30));
    gate.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    let running = engine.running().await.unwrap();
    engine.exit(&running[0], 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    let left = up.left();
    assert_eq!(left[0]["disk_bytes"], 5u64 << 30);
    assert_eq!(left[0]["engine_bytes"], 5u64 << 30);
    up.stop().await;

    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ("WINDLET_NODE_MEMBER_DATA", &data),
        ],
    )
    .await;
    assert!(
        eventually(|| up.read("FreeDiskBytes") == Some(100u64 << 30) && up.read("ImageRoomBytes") == Some(room_before))
            .await,
        "what the room would be with it gone, since it goes when anything needs it"
    );
    assert!(engine.removed().is_empty());
    assert_eq!(up.left().len(), 1);

    up.run_to_its_end(2, "order-2", TRAIN).await;
    assert_eq!(
        engine.pulled().len(),
        1,
        "the order after the restart downloads nothing"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_pull_that_ran_beside_another_counts_no_room_since_neither_can_tell_its_own() {
    let engine = Arc::new(
        windlet_node_runtime::Fake::new(vec![DEVICE.into(), "GPU-test-1".into()], vec![]).with_open_registry(),
    );
    engine.set_image_room(Some(500 << 30));
    engine.set_disk_room(100 << 30);
    let gate = engine.hold_pulls();
    let two = card().with_device(windlet_node_gpu::Fake::cuda_card(
        "GPU-test-1",
        "NVIDIA GeForce RTX 5090",
        32,
        "13.0",
    ));
    let up = Up::start(
        engine.clone(),
        two,
        &[
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
            ("WINDLET_NODE_MEMBER_JOB_MEMORY", "1G"),
        ],
    )
    .await;
    up.fake.tell(1, sharing("order-1", DEVICE, TRAIN)).await;
    up.fake.tell(2, sharing("order-2", "GPU-test-1", OTHER)).await;
    assert!(eventually(|| engine.pulled().len() == 2).await);
    engine.set_disk_room(90 << 30);
    engine.set_image_room(Some(490 << 30));
    gate.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    up.until_told("order-2", "JobStarted").await;
    for running in engine.running().await.unwrap() {
        engine.exit(&running, 0, "").unwrap();
    }
    up.until_told("order-1", "JobFinished").await;
    up.until_told("order-2", "JobFinished").await;
    let left = up.left();
    assert_eq!(left.len(), 2);
    assert!(
        left.iter().all(|i| i["disk_bytes"] == 0 && i["engine_bytes"] == 0),
        "{left:?}"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_image_the_owner_pruned_is_forgotten_and_no_longer_counted() {
    let engine = Arc::new(plenty());
    engine.set_disk_room(100 << 30);
    let gate = engine.hold_pulls();
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
        ],
    )
    .await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| engine.pulled().len() == 1).await);
    engine.set_disk_room(95 << 30);
    gate.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    let running = engine.running().await.unwrap();
    engine.exit(&running[0], 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert!(eventually(|| up.read("FreeDiskBytes") == Some(100u64 << 30)).await);

    let digest = pinned(&engine, TRAIN).await;
    engine.remove_image(&digest).await.unwrap();
    assert!(eventually(|| up.left().is_empty()).await);
    assert!(eventually(|| up.read("FreeDiskBytes") == Some(95u64 << 30)).await);
    up.stop().await;
}

#[tokio::test]
async fn a_private_image_left_on_the_node_still_asks_its_registry_with_each_orders_credential() {
    const PRIVATE: &str = "registry.door.example/account-2/qwen-coder:1";
    const TOKEN: &str = "pull-token-of-the-first-order";
    let engine = Arc::new(plenty());
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
            ("WINDLET_NODE_MEMBER_PULL_BOUND", "1s"),
        ],
    )
    .await;
    engine.guards(&ImageRef(PRIVATE.into()), TOKEN);
    up.fake.grant_pull("order-1", "registry.door.example", TOKEN);
    up.run_to_its_end(1, "order-1", PRIVATE).await;
    assert_eq!(up.left().len(), 1);

    up.fake.tell(2, placed("order-2", NODE, DEVICE, PRIVATE, &[])).await;
    let failed = up.until_told("order-2", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    assert!(up.of("order-2").iter().all(|f| f["type"] != "JobStarted"));
    assert_eq!(
        up.left().len(),
        1,
        "an order that may not pull it takes nothing that was left"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_removal_the_engine_never_answers_holds_up_no_reading() {
    let inner = Arc::new(plenty());
    let wrapped = Arc::new(Wrapped::over(inner.clone()));
    let fake = FakePlatform::start().await;
    let data = data_dir();
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "1s"),
                ("WINDLET_NODE_MEMBER_DATA", &data),
            ],
        ),
        Arc::new(card()),
        wrapped.clone(),
        windlet_node_member::node::Tuning {
            call_bound: Duration::from_secs(60),
            ..quick()
        },
    )
    .await
    .unwrap();
    *wrapped.stuck_removals.lock().unwrap() = true;
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| fake.facts().iter().any(|f| f["type"] == "JobStarted")).await);
    let containers = inner.running().await.unwrap();
    inner.exit(&containers[0], 0, "").unwrap();
    assert!(eventually(|| fake.facts().iter().any(|f| f["type"] == "JobFinished")).await);

    tokio::time::sleep(Duration::from_millis(1500)).await;
    let before = fake.received("ReportReadings").len();
    assert!(eventually(|| fake.received("ReportReadings").len() >= before + 2).await);
    assert!(inner.removed().is_empty(), "its removal is still waiting on the engine");
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}

#[tokio::test]
async fn an_image_that_cannot_be_removed_costs_no_other_its_room_nor_one_not_due_its_time() {
    let inner = Arc::new(plenty());
    let wrapped = Arc::new(Wrapped::over(inner.clone()));
    let fake = FakePlatform::start().await;
    let data = data_dir();
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
                ("WINDLET_NODE_MEMBER_DATA", &data),
            ],
        ),
        Arc::new(card()),
        wrapped.clone(),
        quick(),
    )
    .await
    .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    for (sequence, order, image) in [(1, "order-1", TRAIN), (2, "order-2", OTHER)] {
        fake.tell(sequence, placed(order, NODE, DEVICE, image, &[])).await;
        assert!(
            eventually(|| fake
                .facts()
                .iter()
                .any(|f| f["correlationid"] == order && f["type"] == "JobStarted"))
            .await
        );
        let containers = inner.running().await.unwrap();
        inner.exit(&containers[0], 0, "").unwrap();
        assert!(
            eventually(|| fake
                .facts()
                .iter()
                .any(|f| f["correlationid"] == order && f["type"] == "JobFinished"))
            .await
        );
    }
    let (train, other) = (pinned(&inner, TRAIN).await, pinned(&inner, OTHER).await);
    *wrapped.refused_removal.lock().unwrap() = Some(train);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        inner.removed().is_empty(),
        "nothing has waited its time, and there is room"
    );

    inner.set_image_room(Some(1 << 30));
    assert!(eventually_for(Duration::from_secs(5), || inner.removed() == vec![other.clone()]).await);
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}

#[tokio::test]
async fn what_was_left_counts_as_room_only_while_no_order_runs_whose_image_could_share_its_layers() {
    let engine = Arc::new(plenty());
    engine.set_disk_room(100 << 30);
    let gate = engine.hold_pulls();
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
        ],
    )
    .await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| engine.pulled().len() == 1).await);
    engine.set_disk_room(95 << 30);
    gate.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    let running = engine.running().await.unwrap();
    engine.exit(&running[0], 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert!(eventually(|| up.read("FreeDiskBytes") == Some(100u64 << 30)).await);

    up.fake.tell(2, placed("order-2", NODE, DEVICE, OTHER, &[])).await;
    up.until_told("order-2", "JobStarted").await;
    assert!(eventually(|| up.read("FreeDiskBytes") == Some(95u64 << 30)).await);
    let running = engine.running().await.unwrap();
    engine.exit(&running[0], 0, "").unwrap();
    up.until_told("order-2", "JobFinished").await;
    assert!(eventually(|| up.read("FreeDiskBytes") == Some(100u64 << 30)).await);
    up.stop().await;
}

#[tokio::test]
async fn where_disks_and_images_share_a_file_system_what_was_left_is_the_images_room_and_never_counted_free_disk() {
    let engine = Arc::new(plenty());
    engine.set_disk_room(100 << 30);
    engine.disks_beside_images(true);
    let gate = engine.hold_pulls();
    let up = Up::start(
        engine.clone(),
        card(),
        &[
            ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
            ("WINDLET_NODE_MEMBER_DATA", &data_dir()),
        ],
    )
    .await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| engine.pulled().len() == 1).await);
    engine.set_disk_room(95 << 30);
    gate.add_permits(10);
    up.until_told("order-1", "JobStarted").await;
    let running = engine.running().await.unwrap();
    engine.exit(&running[0], 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert!(eventually(|| up.read("FreeDiskBytes") == Some(95u64 << 30)).await);
    assert!(
        !eventually_for(std::time::Duration::from_secs(3), || up.read("FreeDiskBytes")
            == Some(100u64 << 30))
        .await
    );
    up.stop().await;
}

#[tokio::test]
async fn an_image_that_cannot_be_removed_counts_as_no_room() {
    let inner = Arc::new(plenty());
    inner.set_disk_room(100 << 30);
    let gate = inner.hold_pulls();
    let wrapped = Arc::new(Wrapped::over(inner.clone()));
    let fake = FakePlatform::start().await;
    let data = data_dir();
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
                ("WINDLET_NODE_MEMBER_DATA", &data),
            ],
        ),
        Arc::new(card()),
        wrapped.clone(),
        quick(),
    )
    .await
    .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| inner.pulled().len() == 1).await);
    inner.set_disk_room(95 << 30);
    gate.add_permits(10);
    assert!(eventually(|| fake.facts().iter().any(|f| f["type"] == "JobStarted")).await);
    let containers = inner.running().await.unwrap();
    inner.exit(&containers[0], 0, "").unwrap();
    assert!(eventually(|| fake.facts().iter().any(|f| f["type"] == "JobFinished")).await);
    let free = || {
        fake.received("ReportReadings")
            .last()
            .and_then(|r| r.data().get("FreeDiskBytes").and_then(|b| b.as_u64()))
    };
    assert!(eventually(|| free() == Some(100u64 << 30)).await);

    *wrapped.refused_removal.lock().unwrap() = Some(pinned(&inner, TRAIN).await);
    inner.set_image_room(Some(1 << 30));
    assert!(eventually(|| free() == Some(95u64 << 30)).await);
    assert!(inner.removed().is_empty());

    inner.set_image_room(Some(500 << 30));
    *wrapped.refused_removal.lock().unwrap() = None;
    assert!(
        eventually(|| inner.removed().len() == 1).await,
        "tried again though nothing needs its room now"
    );
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}

#[tokio::test]
async fn a_left_json_that_cannot_be_read_is_said_in_the_log_and_the_node_starts() {
    for unreadable in [false, true] {
        let (logs, _guard) = capture();
        let data = data_dir();
        std::fs::create_dir_all(&data).unwrap();
        std::fs::set_permissions(&data, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
        let left = std::path::Path::new(&data).join("left.json");
        match unreadable {
            true => std::fs::create_dir(&left).unwrap(),
            false => std::fs::write(&left, "not json").unwrap(),
        }
        let fake = FakePlatform::start().await;
        let node = Node::new(
            settings(
                &fake.url,
                &[
                    ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
                    ("WINDLET_NODE_MEMBER_DATA", &data),
                ],
            ),
            Arc::new(card()),
            Arc::new(plenty()),
            quick(),
        )
        .await;
        assert!(node.is_ok());
        assert!(logs.text().contains("left.json cannot be read"), "{}", logs.text());
    }
}

fn an_order_is_being_recorded_as_holding_its_image(dir: &std::path::Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        if path.is_dir() {
            return an_order_is_being_recorded_as_holding_its_image(&path);
        }
        path.extension().is_some_and(|e| e == "partial")
            && std::fs::read_to_string(&path).is_ok_and(|text| text.contains("\"pulled\":true"))
    })
}

#[tokio::test]
async fn a_stuck_image_an_order_has_just_claimed_is_neither_removed_nor_evicted_while_its_record_is_written() {
    let inner = Arc::new(plenty());
    inner.set_disk_room(100 << 30);
    let gate = inner.hold_pulls();
    let wrapped = Arc::new(Wrapped::over(inner.clone()));
    let fake = FakePlatform::start().await;
    let data = data_dir();
    let node = Node::new(
        settings(
            &fake.url,
            &[
                ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "7d"),
                ("WINDLET_NODE_MEMBER_DATA", &data),
            ],
        ),
        Arc::new(card()),
        wrapped.clone(),
        quick(),
    )
    .await
    .unwrap();
    let records = node.clone();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    fake.tell(1, placed("order-1", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| inner.pulled().len() == 1).await);
    inner.set_disk_room(95 << 30);
    gate.add_permits(10);
    assert!(eventually(|| fake.facts().iter().any(|f| f["type"] == "JobStarted")).await);
    let containers = inner.running().await.unwrap();
    inner.exit(&containers[0], 0, "").unwrap();
    assert!(eventually(|| fake.facts().iter().any(|f| f["type"] == "JobFinished")).await);
    let free = || {
        fake.received("ReportReadings")
            .last()
            .and_then(|r| r.data().get("FreeDiskBytes").and_then(|b| b.as_u64()))
    };
    assert!(eventually(|| free() == Some(100u64 << 30)).await);

    *wrapped.refused_removal.lock().unwrap() = Some(pinned(&inner, TRAIN).await);
    inner.set_image_room(Some(1 << 30));
    assert!(eventually(|| free() == Some(95u64 << 30)).await);
    inner.set_image_room(Some(500 << 30));

    let holding = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let reached = Arc::new(std::sync::atomic::AtomicBool::new(false));
    records.records().before_rename(Arc::new({
        let (data, holding, reached) = (data.clone(), holding.clone(), reached.clone());
        move || {
            if an_order_is_being_recorded_as_holding_its_image(std::path::Path::new(&data)) {
                reached.store(true, std::sync::atomic::Ordering::SeqCst);
                let until = std::time::Instant::now() + Duration::from_secs(20);
                while holding.load(std::sync::atomic::Ordering::SeqCst) && std::time::Instant::now() < until {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            Ok(())
        }
    }));
    fake.tell(2, placed("order-2", NODE, DEVICE, TRAIN, &[])).await;
    assert!(eventually(|| reached.load(std::sync::atomic::Ordering::SeqCst)).await);

    *wrapped.refused_removal.lock().unwrap() = None;
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(inner.removed().is_empty(), "tried again while an order held it");

    inner.set_image_room(Some(1 << 30));
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(inner.removed().is_empty(), "evicted while an order held it");

    inner.set_image_room(Some(500 << 30));
    holding.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(
        eventually(|| fake
            .facts()
            .iter()
            .any(|f| f["correlationid"] == "order-2" && f["type"] == "JobStarted"))
        .await
    );
    assert!(inner.removed().is_empty());
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}
