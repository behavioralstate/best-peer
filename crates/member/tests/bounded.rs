#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use windlet_node_member::platform::{Platform, Sent, REFUSAL_CHARS};
use windlet_node_member::stream::STREAM_CAP;
use windlet_node_member::Node;
use windlet_node_runtime::Runtime;
use serde_json::{json, Value};
use support::*;
use tokio::sync::oneshot;

struct Up {
    fake: FakePlatform,
    engine: Arc<windlet_node_runtime::Fake>,
    data: String,
    stop: Option<oneshot::Sender<()>>,
    running: tokio::task::JoinHandle<windlet_node_member::Ended>,
}

impl Up {
    async fn new() -> Self {
        let fake = FakePlatform::start().await;
        let engine = Arc::new(engine());
        let data = data_dir();
        let node = Node::new(
            settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &data)]),
            Arc::new(card()),
            engine.clone(),
            quick(),
        )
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

    fn types_of(&self, order: &str) -> Vec<String> {
        self.fake
            .facts()
            .iter()
            .filter(|f| f["correlationid"] == order)
            .map(|f| f["type"].as_str().unwrap().to_string())
            .collect()
    }

    async fn until_told(&self, order: &str, r#type: &str) {
        assert!(
            eventually(|| self.types_of(order).iter().any(|t| t == r#type)).await,
            "no {type} for {order}; told {:?}",
            self.types_of(order)
        );
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = tokio::time::timeout(Duration::from_secs(10), &mut self.running).await;
        let _ = std::fs::remove_dir_all(&self.data);
    }
}

fn up_event() -> Value {
    json!({ "specversion": "1.0", "id": "x", "source": "example.door", "type": "NodeStateChanged", "data": { "node": NODE, "state": "up" } })
}

#[tokio::test]
async fn a_stream_line_past_the_cap_drops_the_stream_and_the_node_reconnects_where_it_left_off() {
    let up = Up::new().await;
    up.fake.tell(7, up_event()).await;
    let piece = "a".repeat(64 << 10);
    up.fake.send("data: ".into()).await;
    for _ in 0..(STREAM_CAP / piece.len() + 2) {
        up.fake.send(piece.clone()).await;
    }
    assert!(eventually(|| up.fake.streams_opened().len() >= 2).await);
    assert_eq!(up.fake.streams_opened()[..2], [None, Some("7".to_string())]);
    up.fake
        .tell(8, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_stream_event_past_the_cap_drops_the_stream_and_the_node_reconnects_where_it_left_off() {
    let up = Up::new().await;
    up.fake.tell(7, up_event()).await;
    let line = format!("data: {}\n", "a".repeat(16 << 10));
    for _ in 0..(STREAM_CAP / line.len() + 2) {
        up.fake.send(line.clone()).await;
    }
    assert!(eventually(|| up.fake.streams_opened().len() >= 2).await);
    assert_eq!(up.fake.streams_opened()[..2], [None, Some("7".to_string())]);
    up.fake
        .tell(8, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

async fn endless_refusal() -> String {
    let app = Router::new().route(
        "/api/best/tenants/{account}/commands",
        post(|| async {
            let body = futures::stream::repeat_with(|| Ok::<_, std::convert::Infallible>("x".repeat(64 << 10)));
            Response::builder().status(500).body(Body::from_stream(body)).unwrap()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    url
}

#[tokio::test]
async fn an_error_body_is_read_only_up_to_its_bound() {
    let url = endless_refusal().await;
    let bound = Duration::from_secs(5);
    let platform = Platform::new(&settings(&url, &[]), bound).unwrap();
    let began = Instant::now();
    let sent = platform.report_facts(&[]).await;
    assert!(
        began.elapsed() < Duration::from_secs(2),
        "an endless body is not read to its end: {:?}",
        began.elapsed()
    );
    match sent {
        Sent::Refused { status: 500, body } => assert_eq!(body, "x".repeat(REFUSAL_CHARS)),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_order_id_of_255_bytes_is_recorded_and_reaches_its_terminal_fact() {
    let up = Up::new().await;
    let order = "ö".repeat(127) + "x";
    assert_eq!(order.len(), 255);
    up.fake
        .tell(1, placed(&order, NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told(&order, "JobStarted").await;
    assert_eq!(recorded(&up.data).len(), 1);
    assert!(recorded(&up.data)[0].len() <= 255);
    let running = up.engine.running().await.unwrap();
    up.engine.exit(&running[0], 0, "").unwrap();
    up.until_told(&order, "JobFinished").await;
    assert!(!up.types_of(&order).contains(&"JobFailed".to_string()));
    assert!(eventually(|| recorded(&up.data).is_empty()).await);
    up.stop().await;
}
