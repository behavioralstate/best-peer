#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use windlet_node_member::Node;
use windlet_node_runtime::ImageRef;
use serde_json::Value;
use support::*;
use tokio::sync::oneshot;

const PULL_TOKEN: &str = "pull-token-that-must-never-be-logged";
const IMAGE: &str = "registry.door.example/account-2/qwen-coder:1";

struct Up {
    fake: FakePlatform,
    engine: Arc<windlet_node_runtime::Fake>,
    stop: Option<oneshot::Sender<()>>,
    running: tokio::task::JoinHandle<windlet_node_member::Ended>,
}

impl Up {
    async fn new() -> Self {
        Self::with(&[]).await
    }

    async fn with(env: &[(&str, &str)]) -> Self {
        let fake = FakePlatform::start().await;
        let engine = Arc::new(engine());
        let node = Node::new(settings(&fake.url, env), Arc::new(card()), engine.clone(), quick())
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

    fn told(&self, order: &str, r#type: &str) -> Option<Value> {
        self.fake
            .facts()
            .into_iter()
            .find(|f| f["correlationid"] == order && f["type"] == r#type)
    }

    async fn until_told(&self, order: &str, r#type: &str) -> Value {
        assert!(
            eventually(|| self.told(order, r#type).is_some()).await,
            "no {type} for {order}; told {:?}",
            self.fake.fact_types()
        );
        self.told(order, r#type).unwrap()
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = tokio::time::timeout(Duration::from_secs(10), &mut self.running).await;
    }
}

#[tokio::test]
async fn an_image_of_the_doors_registry_is_resolved_and_pulled_with_the_credential_given_for_its_order() {
    let (captured, _guard) = capture();
    let up = Up::new().await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    up.fake.grant_pull("order-1", "registry.door.example", PULL_TOKEN);
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    up.until_told("order-1", "JobStarted").await;

    let carried = up.engine.credentials();
    assert_eq!(
        carried.len(),
        3,
        "a resolve without, then the resolve and the pull with it: {carried:?}"
    );
    assert!(
        carried[0].1.is_none(),
        "asked for only once the registry refused without one"
    );
    for (_, credential) in &carried[1..] {
        let credential = credential.as_ref().expect("each carried the order's credential");
        assert_eq!(
            (credential.registry(), credential.token()),
            ("registry.door.example", PULL_TOKEN)
        );
    }
    assert_eq!(
        up.fake.credentials_asked(),
        vec![("order-1".to_string(), Some(KEY.to_string())); 2],
        "asked again for the pull, with the node's key"
    );
    assert!(captured.text().contains("pull credential"), "{}", captured.text());
    assert!(
        !captured.text().contains(PULL_TOKEN),
        "the credential never reaches the log"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_image_of_the_doors_registry_is_pulled_on_a_node_whose_owner_names_other_registries() {
    let up = Up::with(&[("WINDLET_NODE_MEMBER_REGISTRIES", "ghcr.io")]).await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    up.fake.grant_pull("order-1", "registry.door.example", PULL_TOKEN);
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    up.until_told("order-1", "JobStarted").await;
    assert!(up.told("order-1", "JobFailed").is_none());
    up.stop().await;
}

#[tokio::test]
async fn an_image_its_registry_serves_without_a_credential_is_pulled_without_asking_the_platform_for_one() {
    let up = Up::new().await;
    for _ in 0..10 {
        up.fake.answer_next("get-pull-credential", 503, "unavailable");
    }
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    assert!(up.engine.credentials().iter().all(|(_, c)| c.is_none()));
    assert!(up.fake.credentials_asked().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_credential_the_platform_cannot_give_for_a_moment_is_asked_again_and_the_image_pulled_with_it() {
    let up = Up::new().await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    up.fake.grant_pull("order-1", "registry.door.example", PULL_TOKEN);
    up.fake.answer_next("get-pull-credential", 503, "unavailable");
    up.fake.answer_next("get-pull-credential", 429, "slow down");
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    up.until_told("order-1", "JobStarted").await;
    assert_eq!(
        up.fake.credentials_asked().len(),
        4,
        "twice more for the resolve, once for the pull"
    );
    assert!(up.engine.credentials()[1..].iter().all(|(_, c)| c.is_some()));
    up.stop().await;
}

#[tokio::test]
async fn a_credential_the_platform_cannot_give_again_for_the_pull_leaves_the_pull_with_the_one_the_resolve_was_given() {
    let (captured, _guard) = capture();
    let up = Up::new().await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    let granted = serde_json::json!({ "registry": "registry.door.example", "token": PULL_TOKEN, "expires_in": 900 });
    up.fake.answer_next("get-pull-credential", 200, &granted.to_string());
    for _ in 0..1000 {
        up.fake.answer_next("get-pull-credential", 503, "unavailable");
    }
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    up.until_told("order-1", "JobStarted").await;
    let carried = up.engine.credentials();
    let pulled = carried
        .last()
        .unwrap()
        .1
        .as_ref()
        .expect("the pull carried a credential");
    assert_eq!(pulled.token(), PULL_TOKEN);
    assert_eq!(up.fake.credentials_asked().len(), 2, "asked once more for the pull");
    assert!(
        !captured.text().contains(PULL_TOKEN),
        "the credential never reaches the log"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_platform_that_says_to_ask_again_at_once_is_asked_no_faster_than_the_nodes_retry() {
    let up = Up::with(&[("WINDLET_NODE_MEMBER_PULL_BOUND", "1s")]).await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    for _ in 0..1000 {
        up.fake.slow_down_next("get-pull-credential", Some("0"));
    }
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    up.until_told("order-1", "JobFailed").await;
    let asked = up.fake.credentials_asked().len();
    assert!((2..=25).contains(&asked), "asked {asked} times within the bound");
    up.stop().await;
}

#[tokio::test]
async fn a_private_image_the_platform_could_not_give_a_credential_for_within_the_pull_bound_is_not_pulled() {
    let up = Up::with(&[("WINDLET_NODE_MEMBER_PULL_BOUND", "1s")]).await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    up.fake.grant_pull("order-1", "registry.door.example", PULL_TOKEN);
    for _ in 0..100 {
        up.fake.answer_next("get-pull-credential", 503, "unavailable");
    }
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    let began = tokio::time::Instant::now();
    let failed = up.until_told("order-1", "JobFailed").await;
    assert!(began.elapsed() < WITHIN_THE_BOUND, "failed after {:?}", began.elapsed());
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    assert!(up.fake.credentials_asked().len() > 1, "asked again within the bound");
    assert!(up.engine.pulled().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn an_order_the_platform_says_is_not_on_the_node_is_not_asked_for_again() {
    let up = Up::new().await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    up.fake.grant_pull("order-1", "registry.door.example", PULL_TOKEN);
    up.fake.answer_next(
        "get-pull-credential",
        404,
        r#"{"error":{"code":"ORDER_NOT_FOUND","message":"no live order"}}"#,
    );
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::IMAGE_UNPULLED);
    assert_eq!(up.fake.credentials_asked().len(), 1);
    up.stop().await;
}

#[tokio::test]
async fn a_key_the_platform_refuses_for_the_credential_stops_the_node_as_any_refusal_of_it_does() {
    let up = Up::new().await;
    up.engine.guards(&ImageRef(IMAGE.into()), PULL_TOKEN);
    up.fake.answer_next("get-pull-credential", 401, "no key");
    up.fake.tell(1, placed("order-1", NODE, DEVICE, IMAGE, &[])).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), &mut { up.running })
            .await
            .is_ok(),
        "the node stops once its key is refused"
    );
}
