#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use support::*;
use tokio::sync::oneshot;
use windlet_node_member::Node;
use windlet_node_runtime::{Confinement, ContainerId, ImageRef, Runtime};

struct Up {
    fake: FakePlatform,
    engine: Arc<windlet_node_runtime::Fake>,
    stop: Option<oneshot::Sender<()>>,
    running: tokio::task::JoinHandle<windlet_node_member::Ended>,
}

impl Up {
    async fn with(engine: windlet_node_runtime::Fake) -> Self {
        let engine = Arc::new(engine);
        Self::built(engine.clone(), engine, &[], quick()).await
    }

    async fn built(
        engine: Arc<windlet_node_runtime::Fake>,
        runtime: Arc<dyn Runtime>,
        extra: &[(&str, &str)],
        tuning: windlet_node_member::Tuning,
    ) -> Self {
        Self::on(card(), engine, runtime, extra, tuning).await
    }

    async fn on(
        card: windlet_node_gpu::Fake,
        engine: Arc<windlet_node_runtime::Fake>,
        runtime: Arc<dyn Runtime>,
        extra: &[(&str, &str)],
        tuning: windlet_node_member::Tuning,
    ) -> Self {
        let fake = FakePlatform::start().await;
        let node = Node::new(settings(&fake.url, extra), Arc::new(card), runtime, tuning)
            .await
            .unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(node.run(async {
            let _ = stopped.await;
        }));
        Self {
            fake,
            engine,
            stop: Some(stop),
            running,
        }
    }

    async fn new() -> Self {
        Self::with(engine()).await
    }

    fn of(&self, order: &str) -> Vec<Value> {
        self.fake
            .facts()
            .into_iter()
            .filter(|f| f["correlationid"] == order)
            .collect()
    }

    fn types_of(&self, order: &str) -> Vec<String> {
        self.of(order)
            .iter()
            .map(|f| f["type"].as_str().unwrap().to_string())
            .collect()
    }

    async fn until_told(&self, order: &str, r#type: &str) -> Value {
        assert!(
            eventually(|| self.types_of(order).iter().any(|t| t == r#type)).await,
            "no {type} for {order}; told {:?}",
            self.types_of(order)
        );
        self.of(order).into_iter().find(|f| f["type"] == r#type).unwrap()
    }

    async fn container(&self) -> ContainerId {
        assert!(
            eventually(|| !self.engine_running_now().is_empty()).await,
            "no container started"
        );
        self.engine_running_now().remove(0)
    }

    fn engine_running_now(&self) -> Vec<ContainerId> {
        futures::executor::block_on(self.engine.running()).unwrap()
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = tokio::time::timeout(Duration::from_secs(10), &mut self.running).await;
    }
}

#[tokio::test]
async fn a_placement_runs_through_pulling_pulled_started_and_finished_with_the_facts_in_order() {
    let up = Up::new().await;
    up.fake
        .tell(
            1,
            placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &["echo", "hello"]),
        )
        .await;
    let started = up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    let spec = up.engine.spec_of(&container).unwrap();
    assert_eq!(
        spec.image,
        pinned(&up.engine, "ghcr.io/example/train:1").await,
        "run by its digest"
    );
    assert_eq!(spec.args, vec!["echo", "hello"]);
    assert_eq!(spec.devices, vec![DEVICE.into()]);
    assert!(spec.ports.is_empty() && spec.mounts.is_empty() && spec.env.is_empty());
    assert_eq!(
        spec.confinement,
        Confinement {
            memory_bytes: Some(
                windlet_node_member::settings::DEFAULT_JOB_MEMORY
                    .min(windlet_node_member::settings::default_job_memory())
            ),
            ..Confinement::default()
        },
        "the closed box, with the fallback host memory of a placement naming no floor, or half the host's when that is less"
    );
    assert_eq!(started["data"]["boxed"], true);
    assert!(
        started["data"].get("device").is_none(),
        "the platform knows the device from its placement"
    );
    assert_eq!(started["data"]["image"], "ghcr.io/example/train:1");

    up.engine.exit(&container, 3, "hello").unwrap();
    let finished = up.until_told("order-1", "JobFinished").await;
    assert_eq!(
        finished["data"]["exit_code"], 3,
        "a job that ran to its end finished, and the code says how"
    );

    let types = up.types_of("order-1");
    let pulled = types.iter().position(|t| t == "ImagePulled").unwrap();
    assert!(
        types[..pulled].iter().all(|t| t == "ImagePulling") && pulled > 0,
        "{types:?}"
    );
    assert_eq!(types[pulled..], ["ImagePulled", "JobStarted", "JobFinished"]);
    for f in up.of("order-1") {
        assert_eq!(f["specversion"], "1.0");
        assert_eq!(f["source"], "windlet-node-member/lab-a");
        assert_eq!(f["correlationid"], "order-1");
        assert_eq!(f["data"]["job"], "order-1");
        assert_eq!(f["data"]["order"], "order-1");
        assert_eq!(f["data"]["peer"], NODE);
        assert!(f["time"].as_str().is_some_and(|t| t.ends_with('Z')));
    }
    let pulling: Vec<Value> = up
        .of("order-1")
        .into_iter()
        .filter(|f| f["type"] == "ImagePulling")
        .collect();
    assert_eq!(pulling.last().unwrap()["data"]["progress_pct"], 100);
    assert!(pulling.iter().all(|f| f["data"]["image"] == "ghcr.io/example/train:1"));
    for r in up.fake.received("ReportFacts") {
        assert_eq!(r.key.as_deref(), Some(KEY));
        assert_eq!(r.data()["Node"], NODE);
        assert_eq!(r.data()["TenantId"], ACCOUNT);
    }
    up.stop().await;
}

#[tokio::test]
async fn a_placed_orders_container_carries_the_orders_id_as_its_name_while_it_runs() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    assert_eq!(up.engine.spec_of(&container).unwrap().name.as_deref(), Some("order-1"));
    assert_eq!(up.engine.named("order-1").await.unwrap(), Some(container.clone()));
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert_eq!(up.engine.named("order-1").await.unwrap(), None);
    up.stop().await;
}

#[tokio::test]
async fn a_batch_the_platform_did_not_take_goes_again_with_the_same_fact_ids() {
    let up = Up::new().await;
    up.fake.answer_next("ReportFacts", 503, "the platform is restarting");
    up.fake.answer_next("ReportFacts", 502, "");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    assert!(eventually(|| up.fake.received("ReportFacts").len() >= 3).await);
    let batches = up.fake.received("ReportFacts");
    let ids = |i: usize| -> Vec<Value> {
        batches[i].data()["Facts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].clone())
            .collect()
    };
    assert_eq!(ids(0), ids(1), "the same facts, the same ids");
    assert_eq!(ids(1), ids(2));
    let all: Vec<Value> = (2..batches.len()).flat_map(ids).collect();
    let unique: std::collections::HashSet<String> = all.iter().map(|v| v.to_string()).collect();
    assert_eq!(all.len(), unique.len(), "once taken, a fact is not sent again");
    up.stop().await;
}

#[tokio::test]
async fn a_batch_the_platform_refused_is_dropped_and_the_next_facts_still_go() {
    let up = Up::new().await;
    up.fake.answer_next(
        "ReportFacts",
        400,
        r#"{"error":"Facts: names no order placed on node lab-a"}"#,
    );
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let container = up.container().await;
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    let batches = up.fake.received("ReportFacts");
    let first: Vec<&Value> = batches[0].data()["Facts"].as_array().unwrap().iter().collect();
    assert!(
        batches[1..]
            .iter()
            .flat_map(|b| b.data()["Facts"].as_array().unwrap().clone())
            .all(|f| !first.contains(&&f)),
        "a refused batch is not sent again"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_placement_for_another_peer_is_ignored() {
    let up = Up::new().await;
    up.fake
        .tell(
            1,
            placed("order-elsewhere", "lab-b", DEVICE, "ghcr.io/example/other:1", &[]),
        )
        .await;
    up.fake
        .tell(2, placed("order-here", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-here", "JobStarted").await;
    assert!(up.of("order-elsewhere").is_empty());
    assert_eq!(
        up.engine.pulled(),
        vec![pinned(&up.engine, "ghcr.io/example/train:1").await]
    );
    up.stop().await;
}

#[tokio::test]
async fn a_placement_heard_again_runs_once() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let container = up.container().await;
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    up.fake
        .tell(2, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.fake
        .tell(3, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    assert_eq!(up.types_of("order-1").iter().filter(|t| *t == "JobStarted").count(), 1);
    up.stop().await;
}

#[tokio::test]
async fn job_stopping_stops_the_container_and_tells_job_stopped_with_the_reason() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.container().await;
    up.fake
        .tell(
            2,
            platform_event(
                "JobStopping",
                "order-1",
                json!({ "job": "order-1", "order": "order-1", "peer": NODE, "reason": "past its deadline_seconds" }),
            ),
        )
        .await;
    let stopped = up.until_told("order-1", "JobStopped").await;
    assert_eq!(stopped["data"]["reason"], "past its deadline_seconds");
    assert!(up.engine_running_now().is_empty());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        up.types_of("order-1").last().map(String::as_str),
        Some("JobStopped"),
        "the stopped container's exit is not a finish"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_end_the_platform_tells_stops_the_container_and_the_node_tells_nothing_more() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.container().await;
    up.fake
        .tell(
            2,
            platform_event(
                "JobStopped",
                "order-1",
                json!({ "job": "order-1", "order": "order-1", "peer": NODE, "reason": "stopped by its client; the node did not confirm in time" }),
            ),
        )
        .await;
    assert!(eventually(|| up.engine_running_now().is_empty()).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(up.types_of("order-1")[up.types_of("order-1").len() - 1], "JobStarted");
    up.stop().await;
}

#[tokio::test]
async fn the_nodes_own_facts_heard_back_on_the_stream_change_nothing() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let started = up.until_told("order-1", "JobStarted").await;
    up.container().await;
    let mut echo = started.clone();
    echo["type"] = json!("JobFailed");
    up.fake.tell(2, echo).await;
    up.fake
        .tell(3, placed("order-2", NODE, "GPU-test-1", "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobFailed").await;
    assert_eq!(
        up.engine_running_now().len(),
        1,
        "its own word is not the platform's end"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_stop_for_an_order_this_node_never_heard_is_ignored() {
    let up = Up::new().await;
    up.fake
        .tell(
            1,
            platform_event(
                "JobStopping",
                "order-x",
                json!({ "job": "order-x", "peer": NODE, "reason": "x" }),
            ),
        )
        .await;
    up.fake
        .tell(2, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    assert!(up.of("order-x").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_second_placement_on_a_device_this_node_runs_is_refused_with_job_failed() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:2", &[]))
        .await;
    let failed = up.until_told("order-2", "JobFailed").await;
    assert!(failed["data"]["reason"]
        .as_str()
        .unwrap()
        .contains("one order at a time"));
    assert!(
        !failed["data"]["reason"].as_str().unwrap().contains(DEVICE),
        "no hardware id in a reason"
    );
    assert_eq!(up.types_of("order-2"), ["JobFailed"]);
    assert_eq!(up.engine_running_now().len(), 1);
    up.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_pull_that_fails_is_job_failed_with_a_fixed_reason_and_the_engines_words_in_the_log_alone() {
    let (captured, _guard) = capture();
    let up = Up::with(windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![])).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/missing:1", &[]))
        .await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    assert!(!up.types_of("order-1").contains(&"JobStarted".to_string()));
    assert!(captured.text().contains("image not found"), "{}", captured.text());
    up.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_start_the_engine_refuses_is_job_failed_with_a_fixed_reason_and_the_engines_words_in_the_log_alone() {
    let (captured, _guard) = capture();
    let up = Up::new().await;
    up.engine.refuse_starts("no room for the container on host-a");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::ENGINE_REFUSED);
    assert!(
        captured.text().contains("no room for the container on host-a"),
        "{}",
        captured.text()
    );
    assert_eq!(up.types_of("order-1").last().unwrap(), "JobFailed");
    assert!(up.types_of("order-1").contains(&"ImagePulled".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn an_image_the_registry_does_not_serve_is_refused_with_image_unpulled_whether_or_not_the_engine_holds_it() {
    let up = Up::with(windlet_node_runtime::Fake::new(
        vec![DEVICE.into()],
        vec![ImageRef("app:gate".into())],
    ))
    .await;
    up.fake
        .tell(1, placed("order-held", NODE, DEVICE, "app:gate", &[]))
        .await;
    let held = up.until_told("order-held", "JobFailed").await;
    up.fake
        .tell(2, placed("order-missing", NODE, DEVICE, "app:nothing", &[]))
        .await;
    let missing = up.until_told("order-missing", "JobFailed").await;
    assert_eq!(held["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    let told = |f: &Value| {
        let mut data = f["data"].clone();
        for own in ["image", "job", "order"] {
            data.as_object_mut().unwrap().remove(own);
        }
        data
    };
    assert_eq!(
        told(&held),
        told(&missing),
        "an image only the host holds is told as one that does not exist"
    );
    assert_eq!(up.types_of("order-held"), up.types_of("order-missing"));
    assert!(
        !up.engine.removed().contains(&ImageRef("app:gate".into())),
        "an image the node did not download is never removed"
    );
    assert!(up.engine.holds(&ImageRef("app:gate".into())).await.unwrap());
    up.stop().await;
}

#[tokio::test]
async fn an_image_the_engine_holds_at_the_registrys_digest_runs_by_it_with_no_pull_and_is_not_removed_after() {
    let cuda = ImageRef("nvidia/cuda:12.8.0-base-ubuntu24.04".into());
    let engine = windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![cuda.clone()]);
    engine.registry_has(cuda.clone());
    engine.set_image_room(Some(0));
    let up = Up::with(engine).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &cuda.0, &[])).await;
    let pulled = up.until_told("order-1", "ImagePulled").await;
    assert!(
        pulled["data"].get("held").is_none(),
        "ImagePulled carries no word of whether the host held it"
    );
    let container = up.container().await;
    assert!(
        up.engine.pulled().is_empty(),
        "the registry was asked, and nothing pulled"
    );
    assert_eq!(
        up.engine.spec_of(&container).unwrap().image,
        pinned(&up.engine, &cuda.0).await
    );
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(up.engine.removed().is_empty());
    assert!(up.engine.holds(&cuda).await.unwrap());
    up.stop().await;
}

#[tokio::test]
async fn an_order_naming_a_tag_the_owner_holds_at_an_older_image_leaves_that_tag_on_the_owners_image() {
    let tag = ImageRef("pytorch/pytorch:latest".into());
    let engine = windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![tag.clone()]).with_open_registry();
    let owners = engine.image_id(&tag);
    engine.moves_on_pull(tag.clone());
    let up = Up::with(engine).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &tag.0, &[])).await;
    let container = up.container().await;
    let newer = pinned(&up.engine, &tag.0).await;
    assert_eq!(
        up.engine.pulled(),
        vec![newer.clone()],
        "the registry's image, by its digest"
    );
    assert_eq!(up.engine.spec_of(&container).unwrap().image, newer);
    assert_eq!(
        up.engine.image_id(&tag),
        owners,
        "the owner's tag still names the owner's image"
    );
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert!(eventually(|| up.engine.removed() == vec![newer.clone()]).await);
    assert_eq!(up.engine.image_id(&tag), owners);
    let facts = up.of("order-1");
    assert!(facts
        .iter()
        .all(|f| f["data"].get("image").is_none_or(|i| *i == json!(tag.0))));
    up.stop().await;
}

#[tokio::test]
async fn the_owner_pulling_the_orders_tag_while_it_runs_keeps_that_tag_once_the_order_ends() {
    let tag = ImageRef("pytorch/pytorch:latest".into());
    let up = Up::new().await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &tag.0, &[])).await;
    let container = up.container().await;
    up.engine.pull(&tag, Arc::new(|_| {})).await.unwrap();
    let owners = up.engine.image_id(&tag);
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    let digest = pinned(&up.engine, &tag.0).await;
    assert!(eventually(|| up.engine.removed() == vec![digest.clone()]).await);
    assert!(up.engine.holds(&tag).await.unwrap(), "the owner's tag stays");
    assert_eq!(up.engine.image_id(&tag), owners);
    up.stop().await;
}

#[tokio::test]
async fn an_image_only_the_host_holds_is_refused_as_a_name_that_does_not_exist_is_and_nothing_is_pulled() {
    let own = ImageRef("owners/own-build:1".into());
    let engine = windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![own.clone()]);
    engine.registry_has(ImageRef("ghcr.io/example/train:1".into()));
    let up = Up::with(engine).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &own.0, &[])).await;
    let held = up.until_told("order-1", "JobFailed").await;
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "owners/no-such:1", &[]))
        .await;
    let nowhere = up.until_told("order-2", "JobFailed").await;
    assert_eq!(held["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    assert_eq!(held["data"]["reason"], nowhere["data"]["reason"]);
    assert_eq!(
        up.types_of("order-1"),
        up.types_of("order-2"),
        "the same facts, whatever the host holds"
    );
    assert!(up.engine.pulled().is_empty());
    assert!(up.engine_running_now().is_empty());
    assert!(up.engine.holds(&own).await.unwrap());
    up.stop().await;
}

#[tokio::test]
async fn an_image_the_node_pulled_is_removed_once_its_run_ends() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let container = up.container().await;
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert_eq!(
        up.engine.removed(),
        vec![pinned(&up.engine, "ghcr.io/example/train:1").await]
    );
    assert!(!up
        .engine
        .holds(&ImageRef("ghcr.io/example/train:1".into()))
        .await
        .unwrap());
    up.stop().await;
}

#[tokio::test]
async fn an_image_the_node_downloaded_is_shared_by_its_next_order_and_removed_once_the_last_using_it_ends() {
    let up = Up::with(
        windlet_node_runtime::Fake::new(vec![DEVICE.into(), "GPU-test-1".into()], vec![]).with_open_registry(),
    )
    .await;
    let image = ImageRef("ghcr.io/example/train:1".into());
    up.fake.tell(1, placed_with_floor("order-1", DEVICE, 256 << 20)).await;
    up.until_told("order-1", "JobStarted").await;
    let first = up.container().await;
    up.fake
        .tell(2, placed_with_floor("order-2", "GPU-test-1", 256 << 20))
        .await;
    let pulled = up.until_told("order-2", "ImagePulled").await;
    assert!(pulled["data"].get("held").is_none());
    up.until_told("order-2", "JobStarted").await;
    let second = up.engine_running_now().into_iter().find(|c| *c != first).unwrap();
    up.engine.exit(&first, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert!(up.engine.removed().is_empty(), "the second order still runs it");
    assert_eq!(
        up.engine.pulled().len(),
        1,
        "the second order pulls nothing: the engine holds the digest"
    );
    up.engine.exit(&second, 0, "").unwrap();
    up.until_told("order-2", "JobFinished").await;
    assert_eq!(up.engine.removed(), vec![pinned(&up.engine, &image.0).await]);
    assert!(!up.engine.holds(&pinned(&up.engine, &image.0).await).await.unwrap());
    up.stop().await;
}

#[tokio::test]
async fn out_of_memory_and_a_failed_container_are_job_failed_with_a_reason() {
    let engine = Arc::new(engine());
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_JOB_MEMORY", "512M")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let container = up.container().await;
    up.engine.out_of_memory(&container).unwrap();
    let failed = up.until_told("order-1", "JobFailed").await;
    assert!(failed["data"]["reason"]
        .as_str()
        .unwrap()
        .starts_with("out of host memory: this job holds 0.5 GiB"));
    assert_eq!(failed["data"]["host_memory_bytes"], 512u64 << 20);

    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    let container = up.container().await;
    up.engine
        .fail(&container, "the container was killed on /var/lib/docker")
        .unwrap();
    let failed = up.until_told("order-2", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::CONTAINER_FAILED);
    up.stop().await;
}

#[tokio::test]
async fn a_stop_heard_while_the_image_is_pulled_ends_the_order_before_its_container_starts() {
    let engine = engine();
    let gate = engine.hold_pulls();
    let up = Up::with(engine).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| !up.engine.pulled().is_empty()).await);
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
    let stopped = up.until_told("order-1", "JobStopped").await;
    assert_eq!(stopped["data"]["reason"], "stopped by its client");
    gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(up.engine_running_now().is_empty());
    assert!(!up.types_of("order-1").contains(&"JobStarted".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn the_stream_is_opened_again_after_a_drop_with_the_last_event_id() {
    let up = Up::new().await;
    up.fake
        .tell(
            41,
            json!({ "specversion": "1.0", "id": "x", "source": "example.door", "type": "NodeStateChanged", "data": { "node": NODE, "state": "up" } }),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    up.fake.drop_stream();
    assert!(eventually(|| up.fake.streams_opened().len() >= 2).await);
    assert_eq!(up.fake.streams_opened()[..2], [None, Some("41".to_string())]);
    assert!(up.fake.stream_keys().iter().all(|k| k.as_deref() == Some(KEY)));
    up.fake
        .tell(42, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn stopping_the_node_stops_what_it_runs_and_tells_job_failed() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.container().await;
    let engine = up.engine.clone();
    let fake = up.fake.clone();
    up.stop().await;
    assert!(engine.running().await.unwrap().is_empty());
    let last = fake
        .facts()
        .into_iter()
        .rfind(|f| f["correlationid"] == "order-1")
        .unwrap();
    assert_eq!(last["type"], "JobFailed");
    assert_eq!(last["data"]["reason"], windlet_node_member::node::NODE_STOPPED);
}

#[tokio::test]
async fn a_placement_naming_no_image_or_no_device_is_job_failed() {
    let up = Up::new().await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, "", &[])).await;
    up.fake
        .tell(2, placed("order-2", NODE, "", "ghcr.io/example/train:1", &[]))
        .await;
    let no_image = up.until_told("order-1", "JobFailed").await;
    assert_eq!(no_image["data"]["reason"], "its placement named no image");
    let no_device = up.until_told("order-2", "JobFailed").await;
    assert_eq!(no_device["data"]["reason"], "its placement named no device");
    assert!(up.engine.pulled().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_placement_whose_image_is_no_reference_is_job_failed_before_the_engine_sees_it() {
    let up = Up::new().await;
    for (n, image) in ["ghcr.io/X", "busybox:", "a b", "ghcr.io/x\u{1b}[2J"]
        .iter()
        .enumerate()
    {
        let order = format!("order-{n}");
        up.fake
            .tell(n as u64 + 1, placed(&order, NODE, DEVICE, image, &[]))
            .await;
        let failed = up.until_told(&order, "JobFailed").await;
        assert_eq!(
            failed["data"]["reason"],
            windlet_node_member::node::IMAGE_UNREADABLE,
            "{image:?}"
        );
        assert_eq!(up.types_of(&order), ["JobFailed"]);
    }
    assert!(up.engine.pulled().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn the_job_memory_setting_reaches_the_box_and_job_started() {
    let engine = Arc::new(engine());
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_JOB_MEMORY", "768M")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let started = up.until_told("order-1", "JobStarted").await;
    assert_eq!(started["data"]["host_memory_bytes"], 768u64 << 20);
    let spec = up.engine.spec_of(&up.container().await).unwrap();
    assert_eq!(spec.confinement.memory_bytes, Some(768 << 20));
    assert_eq!(
        spec.confinement,
        Confinement {
            memory_bytes: Some(768 << 20),
            ..Confinement::default()
        }
    );
    up.stop().await;
}

fn three_engines() -> windlet_node_runtime::Fake {
    windlet_node_runtime::Fake::new(vec![DEVICE.into(), "GPU-test-1".into(), "GPU-test-2".into()], vec![])
        .with_open_registry()
}

fn three_cards() -> windlet_node_gpu::Fake {
    ["GPU-test-1", "GPU-test-2"].iter().fold(card(), |card, id| {
        card.with_device(windlet_node_gpu::Fake::cuda_card(
            id,
            "NVIDIA GeForce RTX 5090",
            32,
            "13.0",
        ))
    })
}

#[tokio::test]
async fn each_container_is_capped_at_its_orders_host_memory_floor_and_a_placement_past_the_memory_the_jobs_share_is_refused(
) {
    let engine = Arc::new(three_engines());
    let up = Up::on(
        three_cards(),
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_JOB_MEMORY", "1G")],
        quick(),
    )
    .await;
    up.fake.tell(1, placed_with_floor("order-1", DEVICE, 512 << 20)).await;
    up.fake
        .tell(2, placed_with_floor("order-2", "GPU-test-1", 384 << 20))
        .await;
    for order in ["order-1", "order-2"] {
        up.until_told(order, "JobStarted").await;
    }
    let started = up.until_told("order-2", "JobStarted").await;
    assert_eq!(started["data"]["host_memory_bytes"], 384u64 << 20);
    let mut caps: Vec<_> = up
        .engine_running_now()
        .iter()
        .map(|c| up.engine.spec_of(c).unwrap().confinement.memory_bytes)
        .collect();
    caps.sort();
    assert_eq!(caps, [Some(384 << 20), Some(512 << 20)]);

    up.fake
        .tell(3, placed_with_floor("order-3", "GPU-test-2", 256 << 20))
        .await;
    let failed = up.until_told("order-3", "JobFailed").await;
    let reason = failed["data"]["reason"].as_str().unwrap();
    assert!(reason.contains("host memory"), "{reason}");
    assert!(!reason.contains("GPU-test"), "no hardware id in a reason");
    assert_eq!(up.types_of("order-3"), ["JobFailed"]);
    assert_eq!(up.engine_running_now().len(), 2);

    up.fake
        .tell(4, platform_event("JobStopping", "order-1", json!({ "reason": "done" })))
        .await;
    up.until_told("order-1", "JobStopped").await;
    up.fake
        .tell(5, placed_with_floor("order-4", "GPU-test-2", 512 << 20))
        .await;
    up.until_told("order-4", "JobStarted").await;
    up.fake.tell(6, placed_with_floor("order-5", DEVICE, 2 << 30)).await;
    let failed = up.until_told("order-5", "JobFailed").await;
    assert_eq!(
        failed["data"]["reason"],
        windlet_node_member::node::HOST_MEMORY_SHORT,
        "a floor past all the node's jobs share is never free here"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_placement_naming_no_host_memory_floor_gets_the_fallback_or_the_pool_when_smaller_and_holds_it() {
    let engine = Arc::new(three_engines());
    let up = Up::on(
        three_cards(),
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_JOB_MEMORY", "768M")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let started = up.until_told("order-1", "JobStarted").await;
    assert_eq!(started["data"]["host_memory_bytes"], 768u64 << 20);
    up.fake
        .tell(2, placed_with_floor("order-2", "GPU-test-1", 256 << 20))
        .await;
    let failed = up.until_told("order-2", "JobFailed").await;
    assert!(failed["data"]["reason"].as_str().unwrap().contains("host memory"));
    up.stop().await;
}

#[tokio::test]
async fn the_cores_setting_reaches_the_box_and_by_default_it_is_half_the_hosts() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let spec = up.engine.spec_of(&up.container().await).unwrap();
    assert_eq!(spec.confinement.cpus, Confinement::default().cpus);
    up.stop().await;
    let engine = Arc::new(engine());
    let up = Up::built(engine.clone(), engine, &[("WINDLET_NODE_MEMBER_CPUS", "1")], quick()).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let spec = up.engine.spec_of(&up.container().await).unwrap();
    assert_eq!(spec.confinement.cpus, Some(1));
    up.stop().await;
}

#[tokio::test]
async fn a_pull_is_refused_with_job_failed_when_the_engines_disk_is_under_the_floor_or_its_room_unknown() {
    let up = Up::new().await;
    up.engine.set_image_room(Some((50 << 30) - 1));
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_ROOM);
    up.engine.set_image_room(None);
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let failed = up.until_told("order-2", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_ROOM);
    assert!(up.engine.pulled().is_empty());
    up.engine.set_image_room(Some(50 << 30));
    up.fake
        .tell(3, placed("order-3", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-3", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn the_disk_floor_is_the_owners_to_set() {
    let engine = Arc::new(engine());
    engine.set_image_room(Some(2 << 30));
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_DISK_FLOOR", "1G")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
    let unknown = Arc::new(support::engine());
    unknown.set_image_room(None);
    let up = Up::built(
        unknown.clone(),
        unknown,
        &[("WINDLET_NODE_MEMBER_DISK_FLOOR", "0")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_job_runs_as_uid_65534_even_from_an_image_that_names_root() {
    let up = Up::new().await;
    up.engine
        .image_runs_as(ImageRef("ghcr.io/example/train:1".into()), "root");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let container = up.container().await;
    assert_eq!(up.engine.user_of(&container).as_deref(), Some("65534:65534"));
    up.stop().await;
}

#[tokio::test]
async fn the_pids_and_open_files_settings_reach_the_box() {
    let engine = Arc::new(engine());
    let up = Up::built(
        engine.clone(),
        engine,
        &[
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "128"),
            ("WINDLET_NODE_MEMBER_JOB_FILES", "1024"),
        ],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let spec = up.engine.spec_of(&up.container().await).unwrap();
    assert_eq!(spec.confinement.pids, Some(128));
    assert_eq!(spec.confinement.open_files, Some(1024));
    up.stop().await;
}

#[tokio::test]
async fn an_image_that_would_download_past_its_bound_is_job_failed_what_was_kept_removed_and_its_device_free() {
    let up = Up::new().await;
    let large = ImageRef("ghcr.io/example/large:1".into());
    up.engine.sized(large.clone(), (25 << 30) + 1);
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_LARGE);
    assert!(!up.types_of("order-1").contains(&"ImagePulled".to_string()));
    assert_eq!(up.engine.removed(), vec![pinned(&up.engine, &large.0).await]);
    up.engine.sized(ImageRef("ghcr.io/example/train:1".into()), 25 << 30);
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn an_image_that_takes_past_its_bound_on_the_engines_disk_is_job_failed_and_removed() {
    let up = Up::new().await;
    let large = ImageRef("ghcr.io/example/large:1".into());
    up.engine.sized(large.clone(), 5 << 30);
    up.engine.unpacks(large.clone(), (25 << 30) + 1);
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_LARGE);
    assert!(!up.types_of("order-1").contains(&"ImagePulled".to_string()));
    assert!(!up.engine.holds(&pinned(&up.engine, &large.0).await).await.unwrap());
    assert!(up.engine.removed().contains(&pinned(&up.engine, &large.0).await));
    up.stop().await;
}

#[tokio::test]
async fn an_image_that_unpacks_past_its_bound_where_the_room_cannot_be_read_is_job_failed_and_removed() {
    let engine = Arc::new(engine());
    engine.set_image_room(None);
    let large = ImageRef("ghcr.io/example/large:1".into());
    engine.unpacks(large.clone(), 30 << 30);
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_DISK_FLOOR", "0")],
        quick(),
    )
    .await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_LARGE);
    assert!(!up.engine.holds(&large).await.unwrap());
    up.stop().await;
}

#[tokio::test]
async fn a_pull_that_brings_the_engines_disk_under_the_floor_is_job_failed_no_room_and_its_device_free() {
    let up = Up::new().await;
    up.engine.set_image_room(Some(60 << 30));
    let large = ImageRef("ghcr.io/example/large:1".into());
    up.engine.unpacks(large.clone(), 20 << 30);
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_ROOM);
    assert_eq!(
        up.engine.pulled(),
        vec![pinned(&up.engine, &large.0).await],
        "it was pulled, and given up"
    );
    assert!(!up.engine.holds(&large).await.unwrap());
    assert_eq!(up.engine.image_room().await, Some(60 << 30));
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn what_a_pull_given_up_left_under_the_floor_is_let_go_of_so_the_next_image_runs_on_the_same_node() {
    let engine = Arc::new(engine());
    engine.set_image_room(Some(60 << 30));
    let large = ImageRef("ghcr.io/example/large:1".into());
    engine.unpacks(large.clone(), 20 << 30);
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.pull_leaves.lock().unwrap() = 20 << 30;
    let up = Up::built(engine, wrapped.clone(), &[], quick()).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_ROOM);
    assert_eq!(wrapped.image_room().await, Some(40 << 30), "under the floor of 50 GiB");
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    assert_eq!(wrapped.image_room().await, Some(60 << 30), "and the room is back");
    up.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn under_the_floor_the_engine_is_asked_first_and_the_refusal_says_what_it_read_after() {
    for (unread, said) in [
        (false, "with what pulls given up left let go of"),
        (true, "did not say in time how much room its disk has"),
    ] {
        let (captured, _guard) = capture();
        let engine = Arc::new(engine());
        engine.set_image_room(Some((50 << 30) - 1));
        let wrapped = Arc::new(Wrapped::over(engine.clone()));
        *wrapped.room_unread_once_asked.lock().unwrap() = unread;
        let up = Up::built(engine.clone(), wrapped.clone(), &[], quick()).await;
        up.fake
            .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
            .await;
        let failed = up.until_told("order-1", "JobFailed").await;
        assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_ROOM);
        assert_eq!(*wrapped.asked_to_let_go.lock().unwrap(), 1);
        assert!(engine.pulled().is_empty());
        up.stop().await;
        let log = captured.text();
        assert!(log.contains(said), "{said}: {log}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_pull_given_up_says_how_much_less_the_engines_disk_has_free_and_nothing_when_it_has_no_less() {
    for (left, said) in [(3u64 << 30, true), (0, false)] {
        let (captured, _guard) = capture();
        let engine = Arc::new(engine());
        engine.set_image_room(Some(60 << 30));
        let large = ImageRef("ghcr.io/example/large:1".into());
        engine.unpacks(large.clone(), 20 << 30);
        let wrapped = Arc::new(Wrapped::over(engine.clone()));
        *wrapped.pull_leaves.lock().unwrap() = left;
        let up = Up::built(engine, wrapped, &[], quick()).await;
        up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
        let failed = up.until_told("order-1", "JobFailed").await;
        assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_ROOM);
        up.stop().await;
        let log = captured.text();
        assert_eq!(log.contains("less free than before the pull given up"), said, "{left}");
        assert_eq!(log.contains(&format!("less_free_bytes={left}")), said, "{left}");
    }
}

#[tokio::test]
async fn a_pull_whose_room_cannot_be_read_at_its_start_is_job_failed_no_room() {
    let engine = engine();
    let gate = engine.hold_pulls();
    let up = Up::with(engine).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| !up.engine.pulled().is_empty()).await);
    up.engine.set_image_room(None);
    gate.add_permits(1);
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_ROOM);
    up.stop().await;
}

#[tokio::test]
async fn an_order_whose_image_the_host_holds_past_the_image_bound_is_given_back_and_the_image_stays() {
    let cuda = ImageRef("nvidia/cuda:12.8.0-base-ubuntu24.04".into());
    let held = windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![cuda.clone()]).with_open_registry();
    held.unpacks(cuda.clone(), 30 << 30);
    let up = Up::with(held).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &cuda.0, &[])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_LARGE);
    assert!(up.engine.pulled().is_empty());
    assert!(up.engine.removed().is_empty());
    assert!(up.engine.holds(&cuda).await.unwrap());
    up.stop().await;
}

#[tokio::test]
async fn the_image_bound_is_the_owners_to_set_and_counts_only_what_is_downloaded() {
    let engine = Arc::new(engine());
    let large = ImageRef("ghcr.io/example/large:1".into());
    engine.sized(large.clone(), 30 << 30);
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_IMAGE_BOUND", "0")],
        quick(),
    )
    .await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &large.0, &[])).await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
    let cuda = ImageRef("nvidia/cuda:12.8.0-base-ubuntu24.04".into());
    let held = windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![cuda.clone()]).with_open_registry();
    held.sized(cuda.clone(), 30 << 30);
    let up = Up::with(held).await;
    up.fake.tell(1, placed("order-1", NODE, DEVICE, &cuda.0, &[])).await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_pull_that_makes_no_progress_within_its_bound_is_job_failed_its_image_removed_and_its_device_free() {
    let engine = engine();
    let gate = engine.hold_pulls();
    let engine = Arc::new(engine);
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_PULL_BOUND", "1s")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let began = tokio::time::Instant::now();
    let failed = up.until_told("order-1", "JobFailed").await;
    assert!(began.elapsed() < WITHIN_THE_BOUND, "failed after {:?}", began.elapsed());
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::PULL_STALLED);
    assert!(!up.types_of("order-1").contains(&"ImagePulled".to_string()));
    assert_eq!(
        up.engine.removed(),
        vec![pinned(&up.engine, "ghcr.io/example/train:1").await]
    );
    gate.add_permits(10);
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_pull_slower_than_its_bound_in_all_but_moving_all_along_runs_its_order() {
    let engine = Arc::new(engine());
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.trickle.lock().unwrap() = Some((Duration::from_millis(400), 6));
    let up = Up::built(engine, wrapped, &[("WINDLET_NODE_MEMBER_PULL_BOUND", "1s")], quick()).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    assert!(up.types_of("order-1").contains(&"ImagePulled".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn a_pull_still_moving_at_the_longest_pull_the_node_allows_is_job_failed() {
    let engine = Arc::new(engine());
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.trickle.lock().unwrap() = Some((Duration::from_millis(300), 20));
    let up = Up::built(
        engine,
        wrapped,
        &[
            ("WINDLET_NODE_MEMBER_PULL_BOUND", "1s"),
            ("WINDLET_NODE_MEMBER_PULL_LONGEST", "2s"),
        ],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::PULL_LATE);
    assert!(!up.types_of("order-1").contains(&"ImagePulled".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn stopping_the_node_while_an_image_is_pulled_tells_job_failed_and_starts_nothing() {
    let engine = engine();
    let _gate = engine.hold_pulls();
    let up = Up::with(engine).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| !up.engine.pulled().is_empty()).await);
    let engine = up.engine.clone();
    let fake = up.fake.clone();
    up.stop().await;
    let told: Vec<Value> = fake
        .facts()
        .into_iter()
        .filter(|f| f["correlationid"] == "order-1")
        .collect();
    let last = told.last().unwrap();
    assert_eq!(last["type"], "JobFailed");
    assert_eq!(last["data"]["reason"], windlet_node_member::node::NODE_STOPPED);
    assert!(!told.iter().any(|f| f["type"] == "JobStarted"));
    assert!(engine.running().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_stream_silent_past_its_bound_is_opened_again_where_it_left_off() {
    let tuning = windlet_node_member::Tuning {
        stream_idle: Duration::from_millis(300),
        ..quick()
    };
    let engine = Arc::new(engine());
    let up = Up::built(engine.clone(), engine, &[], tuning).await;
    up.fake
        .tell(
            9,
            json!({ "specversion": "1.0", "id": "x", "source": "example.door", "type": "NodeStateChanged", "data": { "node": NODE, "state": "up" } }),
        )
        .await;
    let began = tokio::time::Instant::now();
    assert!(eventually(|| up.fake.streams_opened().len() >= 2).await);
    assert!(
        began.elapsed() < Duration::from_secs(3),
        "opened again after {:?}",
        began.elapsed()
    );
    assert_eq!(up.fake.streams_opened()[1], Some("9".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn a_registry_that_never_says_which_image_an_order_names_ends_it_job_failed_within_the_pull_bound() {
    let engine = Arc::new(engine());
    let wrapped = Arc::new(Wrapped::over(engine.clone()));
    *wrapped.stalled_resolves.lock().unwrap() = 1;
    let up = Up::built(
        engine,
        wrapped.clone(),
        &[("WINDLET_NODE_MEMBER_PULL_BOUND", "1s")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let began = tokio::time::Instant::now();
    let failed = up.until_told("order-1", "JobFailed").await;
    assert!(began.elapsed() < WITHIN_THE_BOUND, "failed after {:?}", began.elapsed());
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    assert!(!up.types_of("order-1").contains(&"ImagePulling".to_string()));
    assert!(up.engine.pulled().is_empty());
    assert!(up.engine_running_now().is_empty());
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn an_engine_that_stops_telling_its_events_ends_the_order_with_job_failed() {
    let engine = Arc::new(engine());
    let wrapped = Arc::new(Wrapped::with_closable_events(engine.clone()));
    let up = Up::built(engine, wrapped.clone(), &[], quick()).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.container().await;
    wrapped.close_events();
    let failed = up.until_told("order-1", "JobFailed").await;
    assert!(failed["data"]["reason"]
        .as_str()
        .unwrap()
        .starts_with("the container engine stopped telling"));
    assert!(up.engine_running_now().is_empty(), "the container is stopped");
    up.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_exit_lost_among_missed_events_is_job_failed_once_the_container_is_gone() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    up.engine.exit(&container, 0, "").unwrap();
    for _ in 0..300 {
        up.engine
            .start(windlet_node_runtime::Spec {
                image: pinned(&up.engine, "ghcr.io/example/train:1").await,
                args: vec![],
                env: vec![],
                devices: vec![DEVICE.into()],
                ports: vec![],
                mounts: vec![],
                confinement: Confinement::default(),
                name: None,
            })
            .await
            .unwrap();
    }
    let failed = up.until_told("order-1", "JobFailed").await;
    assert!(failed["data"]["reason"]
        .as_str()
        .unwrap()
        .contains("events were missed"));
    assert!(!up.types_of("order-1").contains(&"JobFinished".to_string()));
    for c in up.engine_running_now() {
        up.engine.stop(&c).await.unwrap();
    }
    up.stop().await;
}

#[tokio::test]
async fn a_batch_answered_too_many_requests_or_timeout_goes_again_with_the_same_ids() {
    let up = Up::new().await;
    up.fake.answer_next("ReportFacts", 429, "slow down");
    up.fake.answer_next("ReportFacts", 408, "");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    assert!(eventually(|| up.fake.received("ReportFacts").len() >= 3).await);
    let batches = up.fake.received("ReportFacts");
    let ids = |i: usize| -> Vec<Value> {
        batches[i].data()["Facts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].clone())
            .collect()
    };
    assert_eq!(ids(0), ids(1));
    assert_eq!(ids(1), ids(2));
    up.stop().await;
}

#[tokio::test]
async fn a_batch_answered_too_many_requests_goes_again_no_sooner_than_retry_after_says() {
    let up = Up::new().await;
    up.fake.slow_down_next("ReportFacts", Some("1"));
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| up.fake.received("ReportFacts").len() == 1).await);
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(up.fake.received("ReportFacts").len(), 1, "not before Retry-After");
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_batch_answered_too_many_requests_with_a_retry_after_of_zero_still_waits_the_retry_wait() {
    let up = Up::new().await;
    for _ in 0..5 {
        up.fake.slow_down_next("ReportFacts", Some("0"));
    }
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| up.fake.received("ReportFacts").len() == 1).await);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let sent = up.fake.received("ReportFacts").len();
    assert!(
        sent <= 3,
        "{sent} batches in 100 ms: Retry-After: 0 is no licence to hammer"
    );
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_key_refused_while_an_order_runs_stops_its_container_tells_nothing_and_keeps_its_record() {
    let data = data_dir();
    let engine = Arc::new(engine());
    let fake = FakePlatform::start().await;
    let node = Node::new(
        settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &data)]),
        Arc::new(card()),
        engine.clone(),
        quick(),
    )
    .await
    .unwrap();
    let running = tokio::spawn(node.run(std::future::pending()));
    fake.tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    assert!(eventually(|| fake.fact_types().contains(&"JobStarted".to_string())).await);
    fake.answer_next("ReportReadings", 401, "");
    let ended = tokio::time::timeout(Duration::from_secs(10), running).await;
    assert_eq!(
        ended.ok().and_then(Result::ok),
        Some(windlet_node_member::Ended::KeyRefused)
    );
    assert!(engine.running().await.unwrap().is_empty(), "its container is stopped");
    assert!(!fake.fact_types().contains(&"JobFailed".to_string()), "nothing is sent");
    assert_eq!(
        recorded(&data),
        vec!["order-1.json".to_string()],
        "its end is told at the next start"
    );
}

#[tokio::test]
async fn a_batch_refused_with_another_4xx_is_dropped() {
    let up = Up::new().await;
    up.fake.answer_next("ReportFacts", 404, "no such account");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let container = up.container().await;
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    let batches = up.fake.received("ReportFacts");
    let first = batches[0].data()["Facts"].clone();
    assert!(batches[1..].iter().all(|b| b.data()["Facts"] != first));
    up.stop().await;
}

fn sent_logs(fake: &FakePlatform, order: &str) -> Vec<Value> {
    fake.received("ReportLogs")
        .iter()
        .flat_map(|r| r.data()["Logs"].as_array().cloned().unwrap_or_default())
        .filter(|l| l["Order"] == order)
        .flat_map(|l| l["Chunks"].as_array().cloned().unwrap_or_default())
        .collect()
}

#[tokio::test]
async fn what_a_run_writes_reaches_the_platform_in_order_and_ends_with_its_last_piece() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    up.engine
        .write(&container, windlet_node_runtime::Output::Out, "epoch 1\n")
        .unwrap();
    up.engine
        .write(&container, windlet_node_runtime::Output::Err, "a warning\n")
        .unwrap();
    up.engine
        .write(&container, windlet_node_runtime::Output::Out, "50%")
        .unwrap();
    assert!(eventually(|| sent_logs(&up.fake, "order-1").len() >= 3).await);
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert!(eventually(|| sent_logs(&up.fake, "order-1").iter().any(|c| c["Last"] == true)).await);

    let chunks = sent_logs(&up.fake, "order-1");
    let seqs: Vec<u64> = chunks.iter().map(|c| c["Seq"].as_u64().unwrap()).collect();
    assert_eq!(
        seqs,
        (0..chunks.len() as u64).collect::<Vec<_>>(),
        "each piece once, numbered from 0"
    );
    let told: Vec<(&str, &str)> = chunks
        .iter()
        .map(|c| (c["Stream"].as_str().unwrap(), c["Text"].as_str().unwrap()))
        .collect();
    assert_eq!(
        told,
        vec![
            ("out", "epoch 1\n"),
            ("err", "a warning\n"),
            ("out", "50%"),
            ("out", "")
        ]
    );
    assert!(chunks
        .iter()
        .all(|c| c["At"].as_str().is_some_and(|a| a.ends_with('Z'))));
    let report = &up.fake.received("ReportLogs")[0];
    assert_eq!(report.data()["TenantId"], ACCOUNT);
    assert_eq!(report.data()["Node"], NODE);
    up.stop().await;
}

fn reports_with(fake: &FakePlatform, order: &str) -> Vec<Vec<String>> {
    fake.received("ReportLogs")
        .iter()
        .map(|r| {
            r.data()["Logs"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .iter()
                .map(|l| l["Order"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .filter(|orders| orders.iter().any(|o| o == order))
        .collect()
}

#[tokio::test]
async fn output_the_platform_could_not_take_goes_again_with_the_same_numbers() {
    let up = Up::new().await;
    up.fake.answer_next("ReportLogs", 503, "busy");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    up.engine
        .write(&container, windlet_node_runtime::Output::Out, "epoch 1\n")
        .unwrap();
    assert!(eventually(|| up.fake.received("ReportLogs").len() >= 2).await);
    let reports = up.fake.received("ReportLogs");
    assert_eq!(reports[0].data()["Logs"], reports[1].data()["Logs"]);
    assert_eq!(reports[1].data()["Logs"][0]["Chunks"][0]["Seq"], 0);
    assert_eq!(reports[1].data()["Logs"][0]["Chunks"][0]["Text"], "epoch 1\n");
    up.stop().await;
}

#[tokio::test]
async fn a_slow_down_is_honoured_and_an_order_the_platform_refuses_is_dropped_alone() {
    let up = Up::new().await;
    up.fake.slow_down_next("ReportLogs", Some("5"));
    up.fake.refuse_logs_of("order-1");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let first = up.container().await;
    up.engine
        .write(&first, windlet_node_runtime::Output::Out, "one\n")
        .unwrap();
    assert!(eventually(|| up.fake.received("ReportLogs").len() == 1).await);
    let throttled = std::time::Instant::now();
    up.engine.exit(&first, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    let second = up.container().await;
    up.engine
        .write(&second, windlet_node_runtime::Output::Out, "two\n")
        .unwrap();
    assert!(eventually(|| reports_with(&up.fake, "order-2").last() == Some(&vec!["order-2".to_string()])).await);
    assert!(throttled.elapsed() >= Duration::from_millis(4800));
    assert_eq!(
        reports_with(&up.fake, "order-2")[0],
        vec!["order-1".to_string(), "order-2".to_string()]
    );
    let refused = reports_with(&up.fake, "order-1").len();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reports_with(&up.fake, "order-1").len(), refused);
    assert!(sent_logs(&up.fake, "order-2").iter().any(|c| c["Text"] == "two\n"));
    up.stop().await;
}

#[tokio::test]
async fn stopping_the_node_sends_the_last_output_of_what_it_ran() {
    let up = Up::new().await;
    up.fake.delay("ReportLogs", Duration::from_millis(200));
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    up.engine
        .write(&container, windlet_node_runtime::Output::Out, "almost done")
        .unwrap();
    let fake = up.fake.clone();
    up.stop().await;
    let chunks = sent_logs(&fake, "order-1");
    assert!(chunks.iter().any(|c| c["Text"] == "almost done"));
    assert!(chunks.last().is_some_and(|c| c["Last"] == true));
}

#[tokio::test]
async fn an_order_the_platform_refused_sends_no_more_of_its_output() {
    let up = Up::new().await;
    up.fake.refuse_logs_of("order-1");
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    up.engine
        .write(&container, windlet_node_runtime::Output::Out, "first\n")
        .unwrap();
    assert!(eventually(|| reports_with(&up.fake, "order-1").len() == 1).await);
    up.engine
        .write(&container, windlet_node_runtime::Output::Out, "second\n")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reports_with(&up.fake, "order-1").len(), 1);
    up.stop().await;
}

#[tokio::test]
async fn output_that_could_not_be_followed_to_its_end_is_sent_with_no_last_piece() {
    let engine = Arc::new(engine());
    let wrapped = Arc::new(Wrapped::with_own_follow(engine.clone()));
    let up = Up::built(engine, wrapped.clone(), &[], quick()).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    let follower = wrapped.follower.lock().unwrap().clone().unwrap();
    follower
        .send(Ok(windlet_node_runtime::Written {
            output: windlet_node_runtime::Output::Out,
            bytes: b"before the cut".to_vec(),
        }))
        .await
        .unwrap();
    follower
        .send(Err(windlet_node_runtime::RuntimeError::Engine(
            "the feed was cut".into(),
        )))
        .await
        .unwrap();
    assert!(
        eventually(|| sent_logs(&up.fake, "order-1")
            .iter()
            .any(|c| c["Text"] == "before the cut"))
        .await
    );
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(sent_logs(&up.fake, "order-1").iter().all(|c| c["Last"] == false));
    up.stop().await;
}

#[tokio::test]
async fn a_node_whose_owner_bounds_the_output_at_zero_sends_none_of_it() {
    let engine = Arc::new(engine());
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_LOG_BOUND", "0")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    up.engine
        .write(&container, windlet_node_runtime::Output::Out, "secret run\n")
        .unwrap();
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(up.fake.received("ReportLogs").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_32_gb_host_on_the_default_job_memory_takes_a_small_order() {
    let fake = FakePlatform::start().await;
    let mut given = settings(&fake.url, &[]);
    given.job_memory_bytes = windlet_node_member::settings::job_memory_for(Some(30_600 << 20));
    let engine = Arc::new(engine());
    let node = Node::new(given, Arc::new(card()), engine.clone(), quick())
        .await
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    let small = 16u64 << 30;
    assert!(
        eventually(|| fake
            .received("ReportReadings")
            .iter()
            .any(|r| r.data()["HostMemoryBytes"] == small))
        .await
    );
    fake.tell(1, placed_with_floor("order-1", DEVICE, small)).await;
    assert!(eventually(|| fake.fact_types().contains(&"JobStarted".to_string())).await);
    let started = fake.facts().into_iter().find(|f| f["type"] == "JobStarted").unwrap();
    assert_eq!(started["data"]["host_memory_bytes"], small);
    let _ = stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
}

#[tokio::test]
async fn an_image_whose_registry_is_local_or_off_the_default_list_is_job_failed_and_nothing_is_pulled() {
    let up = Up::new().await;
    for (n, (image, reason)) in [
        ("localhost:5000/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("localhost/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("[::1]:5000/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("[::ffff:7f00:1]:5000/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("127.0.0.1:5000/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("10.0.0.1/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("172.16.0.1:5000/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("192.168.1.10/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("169.254.169.254/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("[fd00::1]:5000/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("[fe80::1]/x", windlet_node_member::node::REGISTRY_LOCAL),
        ("quay.io/example/train:1", windlet_node_member::node::REGISTRY_UNLISTED),
        ("registry.example:5000/x", windlet_node_member::node::REGISTRY_UNLISTED),
    ]
    .iter()
    .enumerate()
    {
        let order = format!("order-{n}");
        up.fake
            .tell(n as u64 + 1, placed(&order, NODE, DEVICE, image, &[]))
            .await;
        let failed = up.until_told(&order, "JobFailed").await;
        assert_eq!(failed["data"]["reason"], *reason, "{image}");
        assert_eq!(up.types_of(&order), ["JobFailed"], "{image}");
    }
    assert!(up.engine.pulled().is_empty());
    up.fake
        .tell(
            99,
            placed("order-ok", NODE, DEVICE, "nvidia/cuda:12.8.0-base-ubuntu24.04", &[]),
        )
        .await;
    up.until_told("order-ok", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_wider_list_allows_quay_io() {
    let engine = Arc::new(engine());
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_REGISTRIES", "docker.io,ghcr.io,nvcr.io,quay.io")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "quay.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_lone_star_allows_any_registry_and_still_refuses_a_local_one() {
    let engine = Arc::new(engine());
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_REGISTRIES", "*")],
        quick(),
    )
    .await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "localhost:5000/x", &[]))
        .await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::REGISTRY_LOCAL);
    assert!(up.engine.pulled().is_empty());
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "registry.example/x", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn the_registries_setting_narrows_what_the_node_runs() {
    let engine = Arc::new(engine());
    let up = Up::built(
        engine.clone(),
        engine,
        &[("WINDLET_NODE_MEMBER_REGISTRIES", "ghcr.io")],
        quick(),
    )
    .await;
    for (n, image) in ["nvidia/cuda:12.8.0-base-ubuntu24.04", "quay.io/x"].iter().enumerate() {
        let order = format!("order-off-{n}");
        up.fake
            .tell(10 + n as u64, placed(&order, NODE, DEVICE, image, &[]))
            .await;
        let failed = up.until_told(&order, "JobFailed").await;
        assert_eq!(
            failed["data"]["reason"],
            windlet_node_member::node::REGISTRY_UNLISTED,
            "{image}"
        );
    }
    assert!(up.engine.pulled().is_empty());
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn an_allowed_registry_that_resolves_to_a_local_address_or_not_at_all_is_job_failed_before_anything_is_pulled() {
    let tuning = windlet_node_member::Tuning {
        resolve: windlet_node_member::image::Resolve::new(|host| {
            Box::pin(async move {
                match host.as_str() {
                    "ghcr.io" => Ok(vec!["203.0.113.10".parse().unwrap(), "10.0.0.5".parse().unwrap()]),
                    "nvcr.io" => Err(std::io::Error::other("no such host")),
                    _ => Ok(vec!["::ffff:203.0.113.10".parse().unwrap()]),
                }
            })
        }),
        ..quick()
    };
    let engine = Arc::new(engine());
    let up = Up::built(engine.clone(), engine, &[], tuning).await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::REGISTRY_LOCAL);
    assert_eq!(up.types_of("order-1"), ["JobFailed"]);
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "nvcr.io/nvidia/cuda:12", &[]))
        .await;
    let failed = up.until_told("order-2", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    assert!(up.engine.pulled().is_empty());
    up.fake
        .tell(
            3,
            placed("order-3", NODE, DEVICE, "nvidia/cuda:12.8.0-base-ubuntu24.04", &[]),
        )
        .await;
    up.until_told("order-3", "JobStarted").await;
    up.stop().await;
}
