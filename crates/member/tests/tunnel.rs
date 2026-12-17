#![cfg(target_os = "linux")]

mod support;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use serde_json::{json, Value};
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_yamux::{Config, Control, Session};
use windlet_node_member::node::door_of;
use windlet_node_member::proxy::{self, RELAY_PORT};
use windlet_node_member::Node;
use windlet_node_runtime::Network;

const DISK: u64 = 1 << 20;
const ORDER: &str = "order-1";
const KEY: &str = "test-node-key";

#[derive(Clone, Default)]
struct FakeGateway {
    keys: Arc<Mutex<Vec<String>>>,
    control: Arc<Mutex<Option<Control>>>,
    refuse: Arc<Mutex<bool>>,
}

impl FakeGateway {
    async fn start() -> (Self, String) {
        let gateway = Self::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let serving = gateway.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serving.clone().hold(socket));
            }
        });
        (gateway, url)
    }

    async fn hold(self, mut socket: TcpStream) {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            if socket.read_exact(&mut byte).await.is_err() {
                return;
            }
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
        let key = head
            .lines()
            .find_map(|l| l.strip_prefix("x-api-key: "))
            .unwrap_or_default()
            .to_string();
        self.keys.lock().unwrap().push(key);
        if *self.refuse.lock().unwrap() {
            let _ = socket
                .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
                .await;
            return;
        }
        assert!(head.contains("upgrade: windlet-node-member-tunnel"), "{head}");
        socket
            .write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: windlet-node-member-tunnel\r\n\r\n",
            )
            .await
            .unwrap();
        let mut session = Session::new_client(socket, Config::default());
        *self.control.lock().unwrap() = Some(session.control());
        while let Some(Ok(_)) = session.next().await {}
        *self.control.lock().unwrap() = None;
    }

    async fn asks(&self, first_line: &str, then: &[u8]) -> Vec<u8> {
        let mut control = self.control.lock().unwrap().clone().expect("no tunnel is held");
        let mut stream = control.open_stream().await.unwrap();
        stream.write_all(format!("{first_line}\n").as_bytes()).await.unwrap();
        stream.write_all(then).await.unwrap();
        let mut answer = vec![0u8; then.len()];
        match tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut answer)).await {
            Ok(Ok(_)) => answer,
            _ => vec![],
        }
    }

    fn holds(&self) -> bool {
        self.control.lock().unwrap().is_some()
    }
}

async fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn echo_job() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let (mut read, mut write) = stream.split();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
    address
}

async fn door_at(host_port: u16, job: SocketAddr) {
    let listener = TcpListener::bind(("127.0.0.1", host_port)).await.unwrap();
    tokio::spawn(async move {
        while let Ok((mut node, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut byte = [0u8; 1];
                while byte[0] != b'\n' {
                    if node.read_exact(&mut byte).await.is_err() {
                        return;
                    }
                }
                let mut job = TcpStream::connect(job).await.unwrap();
                node.write_all(&[proxy::REACHED]).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut node, &mut job).await;
            });
        }
    });
}

fn placed_on_port(order: &str, port: u16) -> Value {
    let mut placed = placed_with_disk(order, DISK);
    placed["data"]["port"] = json!(port);
    placed
}

struct Up {
    fake: FakePlatform,
    engine: Arc<windlet_node_runtime::Fake>,
    node: Arc<Node>,
    stop: Option<oneshot::Sender<()>>,
    running: tokio::task::JoinHandle<windlet_node_member::Ended>,
}

impl Up {
    async fn on(engine: windlet_node_runtime::Fake, tunnel: Option<&str>, network: &str) -> Self {
        let engine = Arc::new(engine);
        let fake = FakePlatform::start().await;
        let answer = json!({ "answer": { "wanted_build": null, "upgrades": "manual", "tunnel": tunnel } }).to_string();
        for _ in 0..2000 {
            fake.answer_next("ReportReadings", 201, &answer);
        }
        let env = [
            ("WINDLET_NODE_MEMBER_JOB_NETWORK", network),
            ("WINDLET_NODE_MEMBER_NODE_KEY", KEY),
        ];
        let node = Node::new(settings(&fake.url, &env), Arc::new(card()), engine.clone(), quick())
            .await
            .unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(node.clone().run(async {
            let _ = stopped.await;
        }));
        Self {
            fake,
            engine,
            node,
            stop: Some(stop),
            running,
        }
    }

    fn now_names(&self, tunnel: Option<&str>) {
        let answer = json!({ "answer": { "wanted_build": null, "upgrades": "manual", "tunnel": tunnel } }).to_string();
        self.fake.forget_answers("ReportReadings");
        for _ in 0..2000 {
            self.fake.answer_next("ReportReadings", 201, &answer);
        }
    }

    fn told(&self, order: &str, r#type: &str) -> Vec<Value> {
        self.fake
            .facts()
            .into_iter()
            .filter(|f| f["correlationid"] == order && f["type"] == r#type)
            .collect()
    }

    async fn until_told(&self, order: &str, r#type: &str) -> Value {
        assert!(
            eventually(|| !self.told(order, r#type).is_empty()).await,
            "{order} was never told {type}: {:?}",
            self.fake.fact_types()
        );
        self.told(order, r#type).remove(0)
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = self.running.await;
    }
}

fn job_port_said(fake: &FakePlatform) -> Vec<Option<bool>> {
    fake.received("ReportReadings")
        .iter()
        .map(|r| r.data().get("JobPort").and_then(Value::as_bool))
        .collect()
}

#[tokio::test]
async fn a_node_offering_a_network_holds_the_tunnel_it_is_told_with_its_key_and_says_so_while_it_does() {
    let (gateway, url) = FakeGateway::start().await;
    let up = Up::on(engine(), Some(&url), "on").await;
    assert!(eventually(|| gateway.holds()).await);
    assert!(eventually(|| job_port_said(&up.fake).last() == Some(&Some(true))).await);
    assert_eq!(gateway.keys.lock().unwrap()[0], KEY);
    assert_eq!(job_port_said(&up.fake)[0], None, "not before it holds one");
    up.stop().await;
}

#[tokio::test]
async fn a_tunnel_follows_the_gateway_the_platform_names_and_ends_when_it_names_none() {
    let (first, first_url) = FakeGateway::start().await;
    let (second, second_url) = FakeGateway::start().await;
    let up = Up::on(engine(), Some(&first_url), "on").await;
    assert!(eventually(|| first.holds()).await);
    assert!(eventually(|| job_port_said(&up.fake).last() == Some(&Some(true))).await);

    up.now_names(Some(&second_url));
    assert!(eventually(|| second.holds()).await, "the new one opens");
    assert!(eventually(|| !first.holds()).await, "the old one closes");
    let before = job_port_said(&up.fake).len();
    assert!(
        eventually(|| job_port_said(&up.fake)
            .iter()
            .skip(before)
            .any(|said| *said == Some(true)))
        .await,
        "and a reading sent after the move offers a port"
    );

    up.now_names(None);
    assert!(eventually(|| !second.holds()).await, "none named, none held");
    assert!(
        eventually(|| job_port_said(&up.fake).last() == Some(&None)).await,
        "and no port is offered"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_gateway_named_in_the_clear_off_loopback_is_never_sent_the_key_and_is_said_once_each_time_it_is_named() {
    const CLEAR: &str = "http://gateway.example:5194";
    let (captured, _guard) = capture();
    let up = Up::on(engine(), Some(CLEAR), "on").await;
    assert!(eventually(|| captured.text().contains("is not https")).await);
    up.node.report_readings().await;
    up.node.report_readings().await;
    assert!(job_port_said(&up.fake).iter().all(Option::is_none));
    assert_eq!(captured.text().matches("is not https").count(), 1);
    assert!(!captured.text().contains("did not open"), "no call was tried");

    let (gateway, url) = FakeGateway::start().await;
    up.now_names(Some(&url));
    assert!(eventually(|| gateway.holds()).await);
    up.now_names(Some(CLEAR));
    assert!(eventually(|| !gateway.holds()).await);
    assert!(eventually(|| captured.text().matches("is not https").count() == 2).await);
    up.stop().await;
}

#[tokio::test]
async fn a_node_that_offers_no_network_opens_no_tunnel_and_offers_no_port() {
    let (gateway, url) = FakeGateway::start().await;
    let up = Up::on(engine(), Some(&url), "off").await;
    up.node.report_readings().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(gateway.keys.lock().unwrap().is_empty());
    assert!(job_port_said(&up.fake).iter().all(Option::is_none));
    up.stop().await;
}

#[tokio::test]
async fn a_platform_that_names_no_gateway_is_no_tunnel_and_no_port() {
    let up = Up::on(engine(), None, "on").await;
    up.node.report_readings().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(job_port_said(&up.fake).iter().all(Option::is_none));
    up.stop().await;
}

#[tokio::test]
async fn a_gateway_that_refuses_the_key_is_no_port_offered() {
    let (gateway, url) = FakeGateway::start().await;
    *gateway.refuse.lock().unwrap() = true;
    let up = Up::on(engine(), Some(&url), "on").await;
    assert!(eventually(|| !gateway.keys.lock().unwrap().is_empty()).await);
    up.node.report_readings().await;
    assert!(job_port_said(&up.fake).iter().all(Option::is_none));
    up.stop().await;
}

#[tokio::test]
async fn an_order_with_a_port_opens_a_door_that_publishes_its_relay_and_a_job_with_no_proxy_and_no_port() {
    let host_port = free_port().await;
    let up = Up::on(engine().publishes(RELAY_PORT, host_port), None, "on").await;
    up.fake.tell(1, placed_on_port(ORDER, 8080)).await;
    up.until_told(ORDER, "JobStarted").await;

    let network = door_of(ORDER);
    let door = futures::executor::block_on(windlet_node_runtime::Runtime::named(up.engine.as_ref(), &network))
        .unwrap()
        .unwrap();
    let door = up.engine.spec_of(&door).unwrap();
    assert_eq!(door.ports, vec![RELAY_PORT]);
    assert_eq!(
        door.env,
        vec![("WINDLET_NODE_MEMBER_JOB_PORT".to_string(), "8080".to_string())],
        "no sites asked for"
    );
    assert!(matches!(door.confinement.network, Network::Door { .. }));

    let job = futures::executor::block_on(windlet_node_runtime::Runtime::named(up.engine.as_ref(), ORDER))
        .unwrap()
        .unwrap();
    let job = up.engine.spec_of(&job).unwrap();
    assert_eq!(job.confinement.network, Network::Closed(network));
    assert!(job.ports.is_empty(), "no port opens on the job, nor on the machine");
    let env: HashMap<&str, &str> = job.env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    assert_eq!(env.get("HOME"), Some(&"/work"));
    assert!(!env.contains_key("HTTPS_PROXY"), "a port is no way out");
    assert!(job.mounts.iter().any(|m| m.container == "/work" && !m.read_only));
    up.stop().await;
}

#[tokio::test]
async fn an_order_with_a_port_and_sites_gets_both_of_the_door() {
    let host_port = free_port().await;
    let up = Up::on(engine().publishes(RELAY_PORT, host_port), None, "on").await;
    let mut placed = placed_on_port(ORDER, 11434);
    placed["data"]["network"] = json!("sites");
    placed["data"]["sites"] = json!(["registry.ollama.ai"]);
    up.fake.tell(1, placed).await;
    up.until_told(ORDER, "JobStarted").await;

    let door = futures::executor::block_on(windlet_node_runtime::Runtime::named(
        up.engine.as_ref(),
        &door_of(ORDER),
    ))
    .unwrap()
    .unwrap();
    let env: HashMap<String, String> = up.engine.spec_of(&door).unwrap().env.into_iter().collect();
    assert_eq!(env["WINDLET_NODE_MEMBER_SITES"], "registry.ollama.ai");
    assert_eq!(env["WINDLET_NODE_MEMBER_JOB_PORT"], "11434");
    let job = futures::executor::block_on(windlet_node_runtime::Runtime::named(up.engine.as_ref(), ORDER))
        .unwrap()
        .unwrap();
    let env: HashMap<String, String> = up.engine.spec_of(&job).unwrap().env.into_iter().collect();
    assert_eq!(env["HTTPS_PROXY"], "http://side:8888");
    up.stop().await;
}

#[tokio::test]
async fn a_port_on_a_node_that_offers_none_or_with_no_disk_or_one_a_job_cannot_bind_runs_nothing() {
    let up = Up::on(engine(), None, "off").await;
    up.fake.tell(1, placed_on_port("order-off", 8080)).await;
    assert!(up.until_told("order-off", "JobFailed").await["data"]["reason"]
        .as_str()
        .unwrap()
        .contains("does not offer"));
    up.stop().await;

    let up = Up::on(engine(), None, "on").await;
    let mut no_disk = placed_on_port("order-no-disk", 8080);
    no_disk["data"].as_object_mut().unwrap().remove("disk_bytes");
    up.fake.tell(1, no_disk).await;
    up.until_told("order-no-disk", "JobFailed").await;
    up.fake.tell(2, placed_on_port("order-low", 80)).await;
    up.until_told("order-low", "JobFailed").await;
    assert!(up.engine.networks().is_empty(), "nothing was opened");
    up.stop().await;
}

#[tokio::test]
async fn the_job_is_told_listening_once_when_its_port_first_answers_and_not_before() {
    let host_port = free_port().await;
    let up = Up::on(engine().publishes(RELAY_PORT, host_port), None, "on").await;
    up.fake.tell(1, placed_on_port(ORDER, 8080)).await;
    up.until_told(ORDER, "JobStarted").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(up.told(ORDER, "JobListening").is_empty(), "nothing answers yet");

    door_at(host_port, echo_job().await).await;
    let told = up.until_told(ORDER, "JobListening").await;
    assert_eq!(told["data"]["port"], 8080);
    assert_eq!(told["data"]["order"], ORDER);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        up.told(ORDER, "JobListening").len(),
        1,
        "one fact; later health is telemetry"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_stream_for_a_running_order_reaches_its_job_and_one_for_any_other_is_closed() {
    let (gateway, url) = FakeGateway::start().await;
    let host_port = free_port().await;
    door_at(host_port, echo_job().await).await;
    let up = Up::on(engine().publishes(RELAY_PORT, host_port), Some(&url), "on").await;
    assert!(eventually(|| gateway.holds()).await);
    up.fake.tell(1, placed_on_port(ORDER, 8080)).await;
    up.until_told(ORDER, "JobListening").await;

    assert_eq!(gateway.asks(ORDER, b"GET / HTTP/1.1").await, b"GET / HTTP/1.1");
    assert_eq!(
        gateway.asks("another-order", b"GET / HTTP/1.1").await,
        b"",
        "it runs no such order"
    );
    assert_eq!(gateway.asks(&door_of(ORDER), b"x").await, b"");
    up.stop().await;
}

#[tokio::test]
async fn a_stream_finds_nothing_once_its_order_ended_and_the_door_is_closed() {
    let (gateway, url) = FakeGateway::start().await;
    let host_port = free_port().await;
    door_at(host_port, echo_job().await).await;
    let up = Up::on(engine().publishes(RELAY_PORT, host_port), Some(&url), "on").await;
    assert!(eventually(|| gateway.holds()).await);
    up.fake.tell(1, placed_on_port(ORDER, 8080)).await;
    up.until_told(ORDER, "JobListening").await;

    up.fake
        .tell(
            2,
            platform_event("JobStopped", ORDER, json!({ "reason": "stopped by its client" })),
        )
        .await;
    assert!(
        eventually(|| up.engine.networks().is_empty()).await,
        "the door went with the order"
    );
    assert_eq!(gateway.asks(ORDER, b"x").await, b"");
    up.stop().await;
}

#[tokio::test]
async fn a_tunnel_that_breaks_opens_again() {
    let (gateway, url) = FakeGateway::start().await;
    let up = Up::on(engine(), Some(&url), "on").await;
    assert!(eventually(|| gateway.holds()).await);
    let mut control = gateway.control.lock().unwrap().take().unwrap();
    let _ = control.close().await;
    assert!(eventually(|| gateway.keys.lock().unwrap().len() >= 2).await);
    assert!(eventually(|| gateway.holds()).await);
    up.stop().await;
}
