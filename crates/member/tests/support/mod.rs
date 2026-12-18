#![cfg(target_os = "linux")]
#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use serde_json::Value;
use tokio::sync::mpsc;

pub const ACCOUNT: &str = "account-1";
pub const NODE: &str = "lab-a";
pub const KEY: &str = "node-key-that-must-never-be-logged";
pub const DEVICE: &str = "GPU-test-0";
pub const ONBOARDING: &str = "NodeOnboarding";
pub const TOKEN: &str = "onboarding-token-that-must-never-be-logged";

#[derive(Clone, Debug)]
pub struct Received {
    pub r#type: String,
    pub key: Option<String>,
    pub content_type: Option<String>,
    pub envelope: Value,
}

impl Received {
    pub fn data(&self) -> &Value {
        &self.envelope["data"]
    }
}

#[derive(Default)]
struct Inner {
    held_gets: Option<String>,
    refused_gets: HashMap<String, usize>,
    received: Vec<Received>,
    answers: HashMap<String, VecDeque<(u16, String, Option<String>)>>,
    stream_answers: VecDeque<(u16, Option<String>)>,
    delays: HashMap<String, Duration>,
    streams: Vec<Option<String>>,
    stream_keys: Vec<Option<String>>,
    feed: Option<mpsc::UnboundedSender<String>>,
    redirects: HashMap<String, String>,
    elsewhere: Vec<Option<String>>,
    refused_logs: Vec<String>,
    credentials: HashMap<String, (String, String)>,
    credentials_asked: Vec<(String, Option<String>)>,
    runtimes: Option<Vec<(String, String)>>,
    runtime_grants: HashMap<String, (String, String)>,
    runtimes_asked: Vec<Option<String>>,
    inputs: HashMap<String, Vec<Value>>,
    objects: HashMap<String, Vec<u8>>,
    inputs_asked: Vec<(String, Option<String>)>,
    part_bytes: u64,
    output_seconds: Option<u64>,
    store_log: Vec<String>,
    parts: std::collections::BTreeMap<u32, Vec<u8>>,
    landed: std::collections::BTreeMap<String, Vec<u8>>,
    put_failures: usize,
    puts_hang: bool,
    store_keys: Vec<Option<String>>,
    own_store: Option<(String, String)>,
    own_log: Vec<String>,
    own_parts: std::collections::BTreeMap<u32, Vec<u8>>,
    own_completed: Option<String>,
    own_landings: Option<(String, String)>,
    own_singles: HashMap<String, Vec<u8>>,
    own_queries: Vec<String>,
    own_put_failures: usize,
    own_reads_refused: bool,
    own_complete_delay: Option<std::time::Duration>,
    own_open_delay: Option<std::time::Duration>,
    own_aborts_hang: bool,
    own_completion_cut: bool,
    own_commit_refused: bool,
    own_puts_hang: bool,
    latest: Option<(u16, String)>,
    latest_asked: usize,
    latest_hangs: bool,
    latest_endless: bool,
    latest_moved_to: Option<String>,
}

#[derive(Clone)]
pub struct FakePlatform {
    pub url: String,
    inner: Arc<Mutex<Inner>>,
}

impl FakePlatform {
    pub async fn start() -> Self {
        let inner = Arc::new(Mutex::new(Inner {
            part_bytes: 64 << 20,
            ..Inner::default()
        }));
        let app = Router::new()
            .route("/api/best/tenants/{account}/commands", post(command))
            .route("/api/best/tenants/{account}/events/stream", get(stream))
            .route(
                "/api/best/tenants/{account}/queries/get-pull-credential",
                get(pull_credential),
            )
            .route("/api/best/tenants/{account}/queries/get-runtimes", get(runtimes))
            .route("/api/best/tenants/{account}/queries/get-job-inputs", get(job_inputs))
            .route(
                "/api/best/tenants/{account}/queries/get-job-output-part",
                get(job_output_part),
            )
            .route("/store/get/{*key}", get(store_get))
            .route("/store/put/{part}", axum::routing::put(store_put))
            .route("/store/land/{upload}", axum::routing::put(store_land))
            .route(
                "/teamacct/{*key}",
                axum::routing::any(own_blob).layer(axum::extract::DefaultBodyLimit::max(64 << 20)),
            )
            .route(
                "/team/{*key}",
                axum::routing::any(own_store).layer(axum::extract::DefaultBodyLimit::max(64 << 20)),
            )
            .route("/api/best/auth/node-onboarding", post(onboarding))
            .route("/elsewhere", post(elsewhere).get(elsewhere))
            .route("/releases/latest", get(releases_latest))
            .route("/releases/moved/latest", get(releases_moved))
            .route("/releases/hop/{n}", get(releases_hop))
            .with_state(inner.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self { url, inner }
    }

    pub fn received(&self, r#type: &str) -> Vec<Received> {
        self.inner
            .lock()
            .unwrap()
            .received
            .iter()
            .filter(|r| r.r#type == r#type)
            .cloned()
            .collect()
    }

    pub fn facts(&self) -> Vec<Value> {
        self.received("ReportFacts")
            .iter()
            .flat_map(|r| r.data()["Facts"].as_array().cloned().unwrap_or_default())
            .collect()
    }

    pub fn fact_types(&self) -> Vec<String> {
        self.facts()
            .iter()
            .map(|f| f["type"].as_str().unwrap_or_default().to_string())
            .collect()
    }

    pub fn answer_next(&self, r#type: &str, status: u16, body: &str) {
        self.inner
            .lock()
            .unwrap()
            .answers
            .entry(r#type.to_string())
            .or_default()
            .push_back((status, body.to_string(), None));
    }

    pub fn forget_answers(&self, r#type: &str) {
        self.inner.lock().unwrap().answers.remove(r#type);
    }

    pub fn slow_down_next(&self, r#type: &str, retry_after: Option<&str>) {
        self.inner
            .lock()
            .unwrap()
            .answers
            .entry(r#type.to_string())
            .or_default()
            .push_back((429, "slow down".into(), retry_after.map(str::to_string)));
    }

    pub fn answer_stream_next(&self, status: u16, retry_after: Option<&str>) {
        self.inner
            .lock()
            .unwrap()
            .stream_answers
            .push_back((status, retry_after.map(str::to_string)));
    }

    pub fn calls(&self) -> usize {
        let i = self.inner.lock().unwrap();
        i.received.len() + i.streams.len()
    }

    pub fn redirect(&self, r#type: &str, to: &str) {
        self.inner
            .lock()
            .unwrap()
            .redirects
            .insert(r#type.to_string(), to.to_string());
    }

    pub fn elsewhere_keys(&self) -> Vec<Option<String>> {
        self.inner.lock().unwrap().elsewhere.clone()
    }

    pub fn grant_pull(&self, order: &str, registry: &str, token: &str) {
        self.inner
            .lock()
            .unwrap()
            .credentials
            .insert(order.into(), (registry.into(), token.into()));
    }

    pub fn name_runtimes(&self, runtimes: &[(&str, &str)]) {
        self.inner.lock().unwrap().runtimes = Some(
            runtimes
                .iter()
                .map(|(name, image)| (name.to_string(), image.to_string()))
                .collect(),
        );
    }

    pub fn forget_runtimes(&self) {
        self.inner.lock().unwrap().runtimes = None;
    }

    pub fn grant_runtime(&self, name: &str, registry: &str, token: &str) {
        self.inner
            .lock()
            .unwrap()
            .runtime_grants
            .insert(name.into(), (registry.into(), token.into()));
    }

    pub fn runtimes_asked(&self) -> Vec<Option<String>> {
        self.inner.lock().unwrap().runtimes_asked.clone()
    }

    pub fn credentials_asked(&self) -> Vec<(String, Option<String>)> {
        self.inner.lock().unwrap().credentials_asked.clone()
    }

    pub fn offer_input(&self, order: &str, key: &str, data: &[u8], unpack: bool, recorded: Option<u64>) {
        let mut i = self.inner.lock().unwrap();
        i.objects.insert(key.to_string(), data.to_vec());
        let entry = serde_json::json!({
            "key": key,
            "bytes": recorded.unwrap_or(data.len() as u64),
            "url": format!("{}/store/get/{key}", self.url),
            "unpack": unpack,
        });
        i.inputs.entry(order.to_string()).or_default().push(entry);
    }

    /// An input of the order in the team's own store, which the door names by its store and key and never serves.
    pub fn offer_own_input(&self, order: &str, store: &str, input: &str, key: &str, data: &[u8], unpack: bool) {
        let mut i = self.inner.lock().unwrap();
        i.own_singles.insert(key.to_string(), data.to_vec());
        let entry = serde_json::json!({
            "key": input,
            "bytes": serde_json::Value::Null,
            "store": { "url": store, "key": key },
            "unpack": unpack,
        });
        i.inputs.entry(order.to_string()).or_default().push(entry);
    }

    pub fn refuse_own_reads(&self) {
        self.inner.lock().unwrap().own_reads_refused = true;
    }

    pub fn hold_gets(&self, key: &str) {
        self.inner.lock().unwrap().held_gets = Some(key.to_string());
    }

    pub fn release_gets(&self) {
        self.inner.lock().unwrap().held_gets = None;
    }

    pub fn refuse_gets(&self, key: &str, times: usize) {
        self.inner.lock().unwrap().refused_gets.insert(key.to_string(), times);
    }

    pub fn forget_object(&self, key: &str) {
        self.inner.lock().unwrap().objects.remove(key);
    }

    pub fn inputs_asked(&self) -> Vec<(String, Option<String>)> {
        self.inner.lock().unwrap().inputs_asked.clone()
    }

    pub fn store_keys(&self) -> Vec<Option<String>> {
        self.inner.lock().unwrap().store_keys.clone()
    }

    pub fn set_part_bytes(&self, bytes: u64) {
        self.inner.lock().unwrap().part_bytes = bytes;
    }

    pub fn set_output_seconds(&self, seconds: u64) {
        self.inner.lock().unwrap().output_seconds = Some(seconds);
    }

    pub fn landed(&self, name: &str) -> Option<Vec<u8>> {
        self.inner.lock().unwrap().landed.get(name).cloned()
    }

    pub fn answer_outputs_in_own_store(&self, store: &str, key: &str) {
        self.inner.lock().unwrap().own_store = Some((store.to_string(), key.to_string()));
    }

    /// Answer each landing with this store and the key the prefix and the file's name make.
    pub fn answer_landings_in_own_store(&self, store: &str, prefix: &str) {
        self.inner.lock().unwrap().own_landings = Some((store.to_string(), prefix.to_string()));
    }

    /// A whole object the node wrote to its own store in one request, by its key in the bucket or container.
    pub fn own_single(&self, key: &str) -> Option<Vec<u8>> {
        self.inner.lock().unwrap().own_singles.get(key).cloned()
    }

    pub fn fail_own_puts(&self, times: usize) {
        self.inner.lock().unwrap().own_put_failures = times;
    }

    pub fn delay_own_completion(&self, by: std::time::Duration) {
        self.inner.lock().unwrap().own_complete_delay = Some(by);
    }

    pub fn delay_own_open(&self, by: std::time::Duration) {
        self.inner.lock().unwrap().own_open_delay = Some(by);
    }

    pub fn refuse_own_commit(&self) {
        self.inner.lock().unwrap().own_commit_refused = true;
    }

    pub fn cut_own_completion(&self) {
        self.inner.lock().unwrap().own_completion_cut = true;
    }

    pub fn hang_own_aborts(&self) {
        self.inner.lock().unwrap().own_aborts_hang = true;
    }

    pub fn own_archive(&self) -> Vec<u8> {
        self.inner
            .lock()
            .unwrap()
            .own_parts
            .values()
            .flatten()
            .copied()
            .collect()
    }

    pub fn own_part_sizes(&self) -> Vec<usize> {
        self.inner.lock().unwrap().own_parts.values().map(Vec::len).collect()
    }

    pub fn hang_own_puts(&self) {
        self.inner.lock().unwrap().own_puts_hang = true;
    }

    pub fn own_log(&self) -> Vec<String> {
        self.inner.lock().unwrap().own_log.clone()
    }

    pub fn own_queries(&self) -> Vec<String> {
        self.inner.lock().unwrap().own_queries.clone()
    }

    pub fn own_uploaded(&self) -> Vec<u8> {
        self.inner
            .lock()
            .unwrap()
            .own_parts
            .values()
            .cloned()
            .collect::<Vec<_>>()
            .concat()
    }

    pub fn own_completed(&self) -> Option<String> {
        self.inner.lock().unwrap().own_completed.clone()
    }

    pub fn store_log(&self) -> Vec<String> {
        self.inner.lock().unwrap().store_log.clone()
    }

    pub fn parts(&self) -> Vec<Vec<u8>> {
        self.inner.lock().unwrap().parts.values().cloned().collect()
    }

    pub fn uploaded(&self) -> Vec<u8> {
        self.parts().concat()
    }

    pub fn fail_puts(&self, times: usize) {
        self.inner.lock().unwrap().put_failures = times;
    }

    pub fn hang_puts(&self) {
        self.inner.lock().unwrap().puts_hang = true;
    }

    pub fn release(&self, status: u16, body: &str) {
        self.inner.lock().unwrap().latest = Some((status, body.to_string()));
    }

    pub fn hang_latest(&self) {
        self.inner.lock().unwrap().latest_hangs = true;
    }

    pub fn endless_latest(&self) {
        self.inner.lock().unwrap().latest_endless = true;
    }

    pub fn move_latest(&self, to: &str) {
        self.inner.lock().unwrap().latest_moved_to = Some(to.to_string());
    }

    pub fn latest_asked(&self) -> usize {
        self.inner.lock().unwrap().latest_asked
    }

    pub fn refuse_logs_of(&self, order: &str) {
        self.inner.lock().unwrap().refused_logs.push(order.to_string());
    }

    pub fn delay(&self, r#type: &str, by: Duration) {
        self.inner.lock().unwrap().delays.insert(r#type.to_string(), by);
    }

    pub fn streams_opened(&self) -> Vec<Option<String>> {
        self.inner.lock().unwrap().streams.clone()
    }

    pub fn stream_keys(&self) -> Vec<Option<String>> {
        self.inner.lock().unwrap().stream_keys.clone()
    }

    pub async fn tell(&self, id: u64, envelope: Value) {
        let line = format!("id: {id}\ndata: {envelope}\n\n");
        assert!(
            eventually(|| self.inner.lock().unwrap().feed.is_some()).await,
            "the node never opened the stream"
        );
        let sent = self.inner.lock().unwrap().feed.as_ref().unwrap().send(line);
        assert!(sent.is_ok(), "the stream was closed");
    }

    pub async fn send(&self, text: String) {
        assert!(
            eventually(|| self.inner.lock().unwrap().feed.is_some()).await,
            "the node never opened the stream"
        );
        let sent = self.inner.lock().unwrap().feed.as_ref().unwrap().send(text);
        assert!(sent.is_ok(), "the stream was closed");
    }

    pub fn drop_stream(&self) {
        self.inner.lock().unwrap().feed = None;
    }
}

pub fn placed(order: &str, peer: &str, device: &str, image: &str, args: &[&str]) -> Value {
    serde_json::json!({
        "specversion": "1.0",
        "id": format!("evt-{order}-placed"),
        "source": "example.door",
        "type": "JobPlaced",
        "correlationid": order,
        "data": {
            "job": order, "order": order, "peer": peer, "device": device, "image": image,
            "args": args, "memory_bytes": 8u64 << 30, "size": "small", "deadline_seconds": 120,
        }
    })
}

pub fn placed_with_disk(order: &str, disk_bytes: u64) -> Value {
    let mut placed = placed(order, NODE, DEVICE, "ghcr.io/example/train:1", &[]);
    placed["data"]["disk_bytes"] = serde_json::json!(disk_bytes);
    placed
}

pub fn placed_with_floor(order: &str, device: &str, floor: u64) -> Value {
    let mut placed = placed(order, NODE, device, "ghcr.io/example/train:1", &[]);
    placed["data"]["host_memory_bytes"] = serde_json::json!(floor);
    placed
}

pub fn platform_event(r#type: &str, order: &str, data: Value) -> Value {
    serde_json::json!({
        "specversion": "1.0",
        "id": format!("evt-{order}-{type}"),
        "source": "example.door",
        "type": r#type,
        "correlationid": order,
        "data": data,
    })
}

pub const PATIENCE: Duration = Duration::from_secs(30);

pub const WITHIN_THE_BOUND: Duration = Duration::from_secs(8);

pub async fn eventually(check: impl FnMut() -> bool) -> bool {
    eventually_for(PATIENCE, check).await
}

pub async fn eventually_for(within: Duration, mut check: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < deadline {
        if check() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    check()
}

async fn command(
    State(inner): State<Arc<Mutex<Inner>>>,
    Path(_account): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let envelope: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let r#type = envelope["type"].as_str().unwrap_or_default().to_string();
    let envelope_id = envelope["id"].as_str().unwrap_or_default().to_string();
    let begun_name = envelope["data"]["Name"].as_str().unwrap_or_default().to_string();
    let (answer, delay) = {
        let mut i = inner.lock().unwrap();
        let refused = envelope["data"]["Logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .any(|l| i.refused_logs.iter().any(|o| l["Order"] == o.as_str()))
        });
        i.received.push(Received {
            r#type: r#type.clone(),
            key: header(&headers, "x-api-key"),
            content_type: header(&headers, "content-type"),
            envelope,
        });
        if let Some(to) = i.redirects.get(&r#type) {
            return (StatusCode::TEMPORARY_REDIRECT, [("location", to.clone())]).into_response();
        }
        let answer = i.answers.get_mut(&r#type).and_then(|q| q.pop_front());
        let answer = answer.or_else(|| refused.then(|| (400, "no such order".into(), None)));
        (answer, i.delays.get(&r#type).copied())
    };
    if let Some(d) = delay {
        tokio::time::sleep(d).await;
    }
    let (status, body, retry_after) = answer.unwrap_or_else(|| match r#type.as_str() {
        "BeginJobOutput" => {
            let i = inner.lock().unwrap();
            let mut said = serde_json::json!({ "upload": "upload-1", "part_bytes": i.part_bytes });
            if let Some((store, key)) = &i.own_store {
                said = serde_json::json!({ "store": { "url": store, "key": key }, "part_bytes": i.part_bytes });
            }
            if let Some(seconds) = i.output_seconds {
                said["output_seconds"] = serde_json::json!(seconds);
            }
            let id = envelope_id.clone();
            (
                201,
                serde_json::json!({ "id": id, "correlationId": id, "answer": said }).to_string(),
                None,
            )
        }
        "BeginJobLanding" => {
            let host = header(&headers, "host").unwrap_or_default();
            let name = begun_name.clone();
            let landings = inner.lock().unwrap().own_landings.clone();
            let said = match landings {
                Some((store, prefix)) => serde_json::json!({ "upload": format!("upload-{name}"), "store": { "url": store, "key": format!("{prefix}{name}") } }),
                None => serde_json::json!({ "upload": format!("upload-{name}"), "url": format!("http://{host}/store/land/{name}") }),
            };
            let id = envelope_id.clone();
            (
                201,
                serde_json::json!({ "id": id, "correlationId": id, "answer": said }).to_string(),
                None,
            )
        }
        _ => (201, "{}".into(), None),
    });
    answered(status, body, retry_after)
}

async fn job_inputs(
    State(inner): State<Arc<Mutex<Inner>>>,
    Path(_account): Path<String>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let order = query.get("order").cloned().unwrap_or_default();
    let mut i = inner.lock().unwrap();
    i.inputs_asked.push((order.clone(), header(&headers, "x-api-key")));
    if let Some((status, body, retry_after)) = i.answers.get_mut("get-job-inputs").and_then(|q| q.pop_front()) {
        return answered(status, body, retry_after);
    }
    let inputs = i.inputs.get(&order).cloned().unwrap_or_default();
    answered(200, serde_json::json!({ "inputs": inputs }).to_string(), None)
}

async fn job_output_part(
    State(inner): State<Arc<Mutex<Inner>>>,
    Path(_account): Path<String>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let part = query.get("part").cloned().unwrap_or_default();
    let mut i = inner.lock().unwrap();
    i.store_log.push(format!("url:{part}"));
    if let Some((status, body, retry_after)) = i.answers.get_mut("get-job-output-part").and_then(|q| q.pop_front()) {
        return answered(status, body, retry_after);
    }
    let host = header(&headers, "host").unwrap_or_default();
    answered(
        200,
        serde_json::json!({ "url": format!("http://{host}/store/put/{part}"), "expires_in": 900 }).to_string(),
        None,
    )
}

async fn store_get(State(inner): State<Arc<Mutex<Inner>>>, Path(key): Path<String>, headers: HeaderMap) -> Response {
    while inner.lock().unwrap().held_gets.as_ref() == Some(&key) {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut i = inner.lock().unwrap();
    i.store_keys.push(header(&headers, "x-api-key"));
    if let Some(left) = i.refused_gets.get_mut(&key).filter(|left| **left > 0) {
        *left -= 1;
        return StatusCode::FORBIDDEN.into_response();
    }
    match i.objects.get(&key) {
        Some(bytes) => Response::new(Body::from(bytes.clone())),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn store_put(
    State(inner): State<Arc<Mutex<Inner>>>,
    Path(part): Path<u32>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let hang = {
        let mut i = inner.lock().unwrap();
        i.store_keys.push(header(&headers, "x-api-key"));
        if i.put_failures > 0 {
            i.put_failures -= 1;
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        i.puts_hang
    };
    if hang {
        std::future::pending::<()>().await;
    }
    let mut i = inner.lock().unwrap();
    i.store_log.push(format!("put:{part}"));
    i.parts.insert(part, body.to_vec());
    ([("etag", format!("\"etag-{part}\""))], StatusCode::OK).into_response()
}

async fn own_blob(
    State(inner): State<Arc<Mutex<Inner>>>,
    method: axum::http::Method,
    Path(key): Path<String>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    use base64::Engine as _;
    let query = query.unwrap_or_default();
    let value = |name: &str| {
        query
            .split('&')
            .find_map(|p| p.strip_prefix(&format!("{name}=")))
            .unwrap_or_default()
            .to_string()
    };
    let hang = method == axum::http::Method::PUT && value("comp") == "block" && inner.lock().unwrap().own_puts_hang;
    if hang {
        std::future::pending::<()>().await;
    }
    let delay = (value("comp") == "blocklist")
        .then(|| inner.lock().unwrap().own_complete_delay)
        .flatten();
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }
    let mut i = inner.lock().unwrap();
    i.own_queries.push(query.clone());
    let reading = method == axum::http::Method::GET;
    if value("sig").is_empty() || value("sp") != if reading { "r" } else { "cw" } || value("sr") != "b" {
        return StatusCode::FORBIDDEN.into_response();
    }
    let key = key.strip_prefix("runs/").map(str::to_string).unwrap_or(key);
    if reading {
        i.own_log.push(format!("read:{key}"));
        if i.own_reads_refused {
            return StatusCode::FORBIDDEN.into_response();
        }
        return match i.own_singles.get(&key) {
            Some(data) => (StatusCode::OK, data.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    match (method.as_str(), value("comp").as_str()) {
        ("PUT", "block") if i.own_put_failures > 0 => {
            i.own_put_failures -= 1;
            i.own_log.push("refused".to_string());
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        ("PUT", "blocklist") if i.own_commit_refused => {
            i.own_log.push(format!("commit refused:{key}"));
            StatusCode::FORBIDDEN.into_response()
        }
        ("PUT", "block") => {
            let id = value("blockid")
                .replace("%3D", "=")
                .replace("%2B", "+")
                .replace("%2F", "/");
            let number: u32 = base64::engine::general_purpose::STANDARD
                .decode(&id)
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            i.own_log.push(format!("block:{number}"));
            i.own_parts.insert(number, body.to_vec());
            StatusCode::CREATED.into_response()
        }
        ("PUT", "blocklist") => {
            i.own_log.push(format!("commit:{key}"));
            i.own_completed = Some(String::from_utf8_lossy(&body).to_string());
            StatusCode::CREATED.into_response()
        }
        ("PUT", "") if i.own_put_failures > 0 => {
            i.own_put_failures -= 1;
            i.own_log.push("refused".to_string());
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        ("PUT", "") if header(&headers, "x-ms-blob-type").as_deref() == Some("BlockBlob") => {
            i.own_log.push(format!("single:{key}"));
            i.own_singles.insert(key, body.to_vec());
            StatusCode::CREATED.into_response()
        }
        (other, _) => {
            i.own_log.push(format!("{} {}", other.to_lowercase(), key));
            StatusCode::BAD_REQUEST.into_response()
        }
    }
}

async fn own_store(
    State(inner): State<Arc<Mutex<Inner>>>,
    method: axum::http::Method,
    Path(key): Path<String>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let query = query.unwrap_or_default();
    let has = |name: &str| {
        query
            .split('&')
            .any(|p| p == name || p.starts_with(&format!("{name}=")))
    };
    let value = |name: &str| {
        query
            .split('&')
            .find_map(|p| p.strip_prefix(&format!("{name}=")))
            .unwrap_or_default()
            .to_string()
    };
    let hang = method == axum::http::Method::PUT && inner.lock().unwrap().own_puts_hang;
    if hang {
        std::future::pending::<()>().await;
    }
    let delay = (method == axum::http::Method::POST && !has("uploads"))
        .then(|| inner.lock().unwrap().own_complete_delay)
        .flatten();
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }
    let open_delay = (method == axum::http::Method::POST && has("uploads"))
        .then(|| inner.lock().unwrap().own_open_delay)
        .flatten();
    if let Some(delay) = open_delay {
        tokio::time::sleep(delay).await;
    }
    let hang_abort = method == axum::http::Method::DELETE && inner.lock().unwrap().own_aborts_hang;
    if hang_abort {
        inner.lock().unwrap().own_log.push("abort hung".to_string());
        std::future::pending::<()>().await;
    }
    let mut i = inner.lock().unwrap();
    i.store_keys.push(header(&headers, "x-api-key"));
    i.own_queries.push(query.clone());
    if !has("X-Amz-Signature") {
        return StatusCode::FORBIDDEN.into_response();
    }
    if method == axum::http::Method::GET {
        i.own_log.push(format!("read:{key}"));
        return match i.own_singles.get(&key) {
            Some(data) => (StatusCode::OK, data.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    match method.as_str() {
        "POST" if has("uploads") => {
            i.own_log.push(format!("open:{key}"));
            (
                StatusCode::OK,
                "<InitiateMultipartUploadResult><Bucket>team</Bucket><Key>k</Key><UploadId>up-1</UploadId></InitiateMultipartUploadResult>",
            )
                .into_response()
        }
        "PUT" if value("uploadId") == "up-1" && i.own_put_failures > 0 => {
            i.own_put_failures -= 1;
            i.own_log.push("refused".to_string());
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        "PUT" if !has("uploadId") && i.own_put_failures > 0 => {
            i.own_put_failures -= 1;
            i.own_log.push("refused".to_string());
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        "PUT" if !has("uploadId") => {
            i.own_log.push(format!("single:{key}"));
            i.own_singles.insert(key, body.to_vec());
            StatusCode::OK.into_response()
        }
        "PUT" if value("uploadId") == "up-1" => {
            let part: u32 = value("partNumber").parse().unwrap_or(0);
            i.own_log.push(format!("put:{part}"));
            i.own_parts.insert(part, body.to_vec());
            ([("etag", format!("\"own-{part}\""))], StatusCode::OK).into_response()
        }
        "POST" if value("uploadId") == "up-1" && i.own_completion_cut => {
            i.own_log.push(format!("cut:{key}"));
            let cut: Vec<Result<bytes::Bytes, std::io::Error>> = vec![
                Ok(bytes::Bytes::from_static(b"<CompleteMultipart")),
                Err(std::io::Error::other("cut")),
            ];
            (
                StatusCode::OK,
                axum::body::Body::from_stream(futures::stream::iter(cut)),
            )
                .into_response()
        }
        "POST" if value("uploadId") == "up-1" => {
            i.own_log.push(format!("complete:{key}"));
            i.own_completed = Some(String::from_utf8_lossy(&body).to_string());
            (
                StatusCode::OK,
                "<CompleteMultipartUploadResult><ETag>\"x\"</ETag></CompleteMultipartUploadResult>",
            )
                .into_response()
        }
        "DELETE" => {
            i.own_log.push(format!("abort:{key}"));
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn store_land(State(inner): State<Arc<Mutex<Inner>>>, Path(name): Path<String>, body: Bytes) -> Response {
    let mut i = inner.lock().unwrap();
    if i.put_failures > 0 {
        i.put_failures -= 1;
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    i.store_log.push(format!("land:{name}"));
    i.landed.insert(name, body.to_vec());
    StatusCode::OK.into_response()
}

fn answered(status: u16, body: String, retry_after: Option<String>) -> Response {
    let mut response = (StatusCode::from_u16(status).unwrap(), body).into_response();
    if let Some(after) = retry_after {
        response.headers_mut().insert("retry-after", after.parse().unwrap());
    }
    response
}

async fn stream(State(inner): State<Arc<Mutex<Inner>>>, Path(_account): Path<String>, headers: HeaderMap) -> Response {
    let (tx, rx) = mpsc::unbounded_channel::<String>();
    {
        let mut i = inner.lock().unwrap();
        i.streams.push(header(&headers, "last-event-id"));
        i.stream_keys.push(header(&headers, "x-api-key"));
        if let Some((status, retry_after)) = i.stream_answers.pop_front() {
            return answered(status, String::new(), retry_after);
        }
        let _ = tx.send(": listening\n\n".into());
        i.feed = Some(tx);
    }
    let body = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|line| (Ok::<_, Infallible>(line), rx))
    });
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from_stream(body))
        .unwrap()
}

async fn pull_credential(
    State(inner): State<Arc<Mutex<Inner>>>,
    Path(_account): Path<String>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let mut i = inner.lock().unwrap();
    if let Some(runtime) = query.get("runtime") {
        i.credentials_asked
            .push((format!("runtime:{runtime}"), header(&headers, "x-api-key")));
        return match i.runtime_grants.get(runtime) {
            Some((registry, token)) => answered(
                200,
                serde_json::json!({ "registry": registry, "token": token, "expires_in": 900 }).to_string(),
                None,
            ),
            None => answered(
                404,
                r#"{"error":{"code":"RUNTIME_NOT_LISTED","message":"read get-runtimes again"}}"#.into(),
                None,
            ),
        };
    }
    let order = query.get("order").cloned().unwrap_or_default();
    i.credentials_asked.push((order.clone(), header(&headers, "x-api-key")));
    if let Some((status, body, retry_after)) = i.answers.get_mut("get-pull-credential").and_then(|q| q.pop_front()) {
        return answered(status, body, retry_after);
    }
    match i.credentials.get(&order) {
        Some((registry, token)) => answered(
            200,
            serde_json::json!({ "registry": registry, "token": token, "expires_in": 900 }).to_string(),
            None,
        ),
        None => answered(
            400,
            r#"{"error":{"code":"NOT_ON_REGISTRY","message":"pull it without a credential"}}"#.into(),
            None,
        ),
    }
}

async fn runtimes(
    State(inner): State<Arc<Mutex<Inner>>>,
    Path(_account): Path<String>,
    headers: HeaderMap,
) -> Response {
    let mut i = inner.lock().unwrap();
    i.runtimes_asked.push(header(&headers, "x-api-key"));
    if let Some((status, body, retry_after)) = i.answers.get_mut("get-runtimes").and_then(|q| q.pop_front()) {
        return answered(status, body, retry_after);
    }
    match &i.runtimes {
        Some(listed) => answered(
            200,
            serde_json::json!({
                "runtimes": listed
                    .iter()
                    .map(|(name, image)| serde_json::json!({ "name": name, "description": "", "from": "", "image": image }))
                    .collect::<Vec<_>>(),
                "layers_at_once": 8,
                "layering": "",
            })
            .to_string(),
            None,
        ),
        None => answered(
            404,
            r#"{"error":{"code":"QUERY_NOT_FOUND","message":"no such query"}}"#.into(),
            None,
        ),
    }
}

async fn releases_latest(State(inner): State<Arc<Mutex<Inner>>>) -> Response {
    let (hangs, moved) = {
        let mut i = inner.lock().unwrap();
        i.latest_asked += 1;
        (i.latest_hangs, i.latest_moved_to.clone())
    };
    if hangs {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
    if let Some(to) = moved {
        let mut response = StatusCode::FOUND.into_response();
        response.headers_mut().insert("location", to.parse().unwrap());
        return response;
    }
    releases_moved(State(inner)).await
}

async fn releases_hop(State(inner): State<Arc<Mutex<Inner>>>, Path(n): Path<u32>) -> Response {
    inner.lock().unwrap().latest_asked += 1;
    if n == 0 {
        return releases_moved(State(inner)).await;
    }
    let mut response = StatusCode::FOUND.into_response();
    response
        .headers_mut()
        .insert("location", format!("/releases/hop/{}", n - 1).parse().unwrap());
    response
}

async fn releases_moved(State(inner): State<Arc<Mutex<Inner>>>) -> Response {
    if inner.lock().unwrap().latest_endless {
        let body = futures::stream::repeat_with(|| Ok::<_, Infallible>("0".repeat(64)));
        return Response::builder().status(200).body(Body::from_stream(body)).unwrap();
    }
    match inner.lock().unwrap().latest.clone() {
        Some((status, body)) => answered(status, body, None),
        None => answered(404, String::new(), None),
    }
}

async fn onboarding(State(inner): State<Arc<Mutex<Inner>>>, headers: HeaderMap, body: Bytes) -> Response {
    let claim: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let answer = {
        let mut i = inner.lock().unwrap();
        i.received.push(Received {
            r#type: ONBOARDING.into(),
            key: header(&headers, "x-api-key"),
            content_type: header(&headers, "content-type"),
            envelope: claim,
        });
        i.answers.get_mut(ONBOARDING).and_then(|q| q.pop_front())
    };
    let (status, body, retry_after) = answer.unwrap_or((200, "{}".into(), None));
    answered(status, body, retry_after)
}

async fn elsewhere(State(inner): State<Arc<Mutex<Inner>>>, headers: HeaderMap) -> Response {
    inner.lock().unwrap().elsewhere.push(header(&headers, "x-api-key"));
    (StatusCode::CREATED, "{}").into_response()
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string)
}

pub fn settings(url: &str, extra: &[(&str, &str)]) -> windlet_node_member::Settings {
    let vars = env_of(url, extra);
    windlet_node_member::Settings::read(|name| vars.get(name).cloned()).unwrap()
}

pub fn env_of(url: &str, extra: &[(&str, &str)]) -> HashMap<String, String> {
    let mut vars: HashMap<String, String> = [
        ("WINDLET_NODE_MEMBER_DOOR", url),
        ("WINDLET_NODE_MEMBER_ACCOUNT", ACCOUNT),
        ("WINDLET_NODE_MEMBER_NODE", NODE),
        ("WINDLET_NODE_MEMBER_NODE_KEY", KEY),
        ("WINDLET_NODE_MEMBER_READINGS_SECONDS", "1"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for (k, v) in extra {
        vars.insert(k.to_string(), v.to_string());
    }
    vars.entry("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR".into())
        .or_insert_with(|| "0".into());
    vars.entry("WINDLET_NODE_MEMBER_DOOR_REGISTRY".into())
        .or_insert_with(|| "registry.door.example".into());
    vars.entry("WINDLET_NODE_MEMBER_RELEASES".into())
        .or_insert_with(|| format!("{url}/releases"));
    vars.entry("WINDLET_NODE_MEMBER_DATA".into()).or_insert_with(|| {
        std::env::temp_dir()
            .join(format!("windlet-node-member-test-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .to_string()
    });
    vars
}

pub fn quick() -> windlet_node_member::Tuning {
    windlet_node_member::Tuning {
        call_bound: Duration::from_millis(500),
        retry_after: Duration::from_millis(50),
        reconnect_after: Duration::from_millis(50),
        stream_idle: Duration::from_secs(5),
        stop_bound: Duration::from_millis(500),
        stop_retry_after: Duration::from_millis(50),
        logs_every: Duration::from_millis(50),
        node_logs_every: Duration::from_millis(50),
        resolve: resolving_to(&["203.0.113.10"]),
        link_speed: || None,
        transfer_stall: Duration::from_secs(2),
        update_after: Duration::from_secs(60),
        update_every: Duration::from_secs(60),
        upgrade_bound: Duration::from_secs(60),
        listening_every: Duration::from_millis(20),
        land_every: Duration::from_millis(20),
        land_refused_after: Duration::from_millis(100),
        land_end_bound: Duration::from_secs(10),
        room_unknown_again: Duration::from_secs(60),
        disk_slack: 0,
        settings_held: windlet_node_member::settable::HELD_READINGS,
        settings_restart_after: Duration::ZERO,
        relay_host: std::net::Ipv4Addr::LOCALHOST,
    }
}

pub fn resolving_to(addresses: &[&str]) -> windlet_node_member::image::Resolve {
    let addresses: Vec<std::net::IpAddr> = addresses.iter().map(|a| a.parse().unwrap()).collect();
    windlet_node_member::image::Resolve::new(move |_| {
        let addresses = addresses.clone();
        Box::pin(async move { Ok(addresses) })
    })
}

pub fn card() -> windlet_node_gpu::Fake {
    windlet_node_gpu::Fake::new()
        .with_driver("580.95")
        .with_device(windlet_node_gpu::Fake::cuda_card(
            DEVICE,
            "NVIDIA GeForce RTX 5090",
            32,
            "13.0",
        ))
}

pub async fn pinned(engine: &windlet_node_runtime::Fake, image: &str) -> windlet_node_runtime::ImageRef {
    windlet_node_runtime::Runtime::resolve(engine, &windlet_node_runtime::ImageRef(image.into()))
        .await
        .unwrap()
}

pub fn engine() -> windlet_node_runtime::Fake {
    windlet_node_runtime::Fake::new(vec![DEVICE.into()], vec![]).with_open_registry()
}

pub struct Wrapped {
    pub inner: Arc<windlet_node_runtime::Fake>,
    events: Mutex<Option<tokio::sync::broadcast::Sender<windlet_node_runtime::Event>>>,
    own_events: bool,
    slow_processes: bool,
    own_follow: bool,
    pub follower: Mutex<
        Option<tokio::sync::mpsc::Sender<Result<windlet_node_runtime::Written, windlet_node_runtime::RuntimeError>>>,
    >,
    pub refused_stop: Mutex<Option<String>>,
    pub slow_stop: Mutex<Option<String>>,
    pub stopped: Mutex<Vec<String>>,
    pub named_errors: Mutex<VecDeque<String>>,
    pub no_names: Mutex<bool>,
    pub slow_named: Mutex<usize>,
    pub asked_named: Mutex<Vec<String>>,
    pub stalled_resolves: Mutex<usize>,
    pub trickle: Mutex<Option<(std::time::Duration, u8)>>,
    pub refused_removals: Mutex<usize>,
    pub slow_make: Mutex<Duration>,
    pub no_work: Mutex<bool>,
    pub slow_room: Mutex<Duration>,
    pub stuck_removals: Mutex<bool>,
    pub refused_removal: Mutex<Option<windlet_node_runtime::ImageRef>>,
    pub pull_leaves: Mutex<u64>,
    pub left: Mutex<u64>,
    pub asked_to_let_go: Mutex<usize>,
    pub room_unread_once_asked: Mutex<bool>,
    pub disk_log: Mutex<Vec<String>>,
}

impl Wrapped {
    pub fn over(inner: Arc<windlet_node_runtime::Fake>) -> Self {
        Self {
            inner,
            events: Mutex::new(None),
            own_events: false,
            slow_processes: false,
            own_follow: false,
            follower: Mutex::new(None),
            refused_stop: Mutex::new(None),
            slow_stop: Mutex::new(None),
            stopped: Mutex::new(Vec::new()),
            named_errors: Mutex::new(VecDeque::new()),
            no_names: Mutex::new(false),
            slow_named: Mutex::new(0),
            asked_named: Mutex::new(Vec::new()),
            stalled_resolves: Mutex::new(0),
            trickle: Mutex::new(None),
            refused_removals: Mutex::new(0),
            slow_make: Mutex::new(Duration::ZERO),
            no_work: Mutex::new(false),
            slow_room: Mutex::new(Duration::ZERO),
            stuck_removals: Mutex::new(false),
            refused_removal: Mutex::new(None),
            pull_leaves: Mutex::new(0),
            left: Mutex::new(0),
            asked_to_let_go: Mutex::new(0),
            room_unread_once_asked: Mutex::new(false),
            disk_log: Mutex::new(Vec::new()),
        }
    }

    pub fn with_closable_events(inner: Arc<windlet_node_runtime::Fake>) -> Self {
        let (tx, _) = tokio::sync::broadcast::channel(16);
        Self {
            events: Mutex::new(Some(tx)),
            own_events: true,
            ..Self::over(inner)
        }
    }

    pub fn with_slow_processes(inner: Arc<windlet_node_runtime::Fake>) -> Self {
        Self {
            slow_processes: true,
            ..Self::over(inner)
        }
    }

    pub fn with_own_follow(inner: Arc<windlet_node_runtime::Fake>) -> Self {
        Self {
            own_follow: true,
            ..Self::over(inner)
        }
    }

    pub fn close_events(&self) {
        self.events.lock().unwrap().take();
    }
}

#[async_trait::async_trait]
impl windlet_node_runtime::Runtime for Wrapped {
    async fn pull(
        &self,
        image: &windlet_node_runtime::ImageRef,
        progress: windlet_node_runtime::Progress,
    ) -> Result<(), windlet_node_runtime::RuntimeError> {
        self.inner.pull(image, progress).await
    }

    async fn pull_bounded(
        &self,
        image: &windlet_node_runtime::ImageRef,
        progress: windlet_node_runtime::Progress,
        limits: windlet_node_runtime::PullLimits,
    ) -> Result<(), windlet_node_runtime::RuntimeError> {
        self.inner.pull_bounded(image, progress, limits).await
    }

    async fn pull_bounded_with(
        &self,
        image: &windlet_node_runtime::ImageRef,
        progress: windlet_node_runtime::Progress,
        limits: windlet_node_runtime::PullLimits,
        credential: Option<&windlet_node_runtime::RegistryToken>,
    ) -> Result<(), windlet_node_runtime::RuntimeError> {
        let trickle = *self.trickle.lock().unwrap();
        if let Some((every, steps)) = trickle {
            for step in 1..=steps {
                tokio::time::sleep(every).await;
                progress(windlet_node_runtime::Pull::share(Some(step)));
            }
        }
        let pulled = self.inner.pull_bounded_with(image, progress, limits, credential).await;
        if pulled.is_err() {
            *self.left.lock().unwrap() = *self.pull_leaves.lock().unwrap();
        }
        pulled
    }

    async fn resolve(
        &self,
        image: &windlet_node_runtime::ImageRef,
    ) -> Result<windlet_node_runtime::ImageRef, windlet_node_runtime::RuntimeError> {
        self.resolve_with(image, None).await
    }

    async fn resolve_with(
        &self,
        image: &windlet_node_runtime::ImageRef,
        credential: Option<&windlet_node_runtime::RegistryToken>,
    ) -> Result<windlet_node_runtime::ImageRef, windlet_node_runtime::RuntimeError> {
        let stalls = {
            let mut left = self.stalled_resolves.lock().unwrap();
            let stalls = *left > 0;
            *left = left.saturating_sub(1);
            stalls
        };
        if stalls {
            std::future::pending::<()>().await;
        }
        self.inner.resolve_with(image, credential).await
    }

    async fn holds(&self, image: &windlet_node_runtime::ImageRef) -> Result<bool, windlet_node_runtime::RuntimeError> {
        self.inner.holds(image).await
    }

    async fn unpacked_bytes(
        &self,
        image: &windlet_node_runtime::ImageRef,
    ) -> Result<Option<u64>, windlet_node_runtime::RuntimeError> {
        self.inner.unpacked_bytes(image).await
    }

    async fn remove_image(
        &self,
        image: &windlet_node_runtime::ImageRef,
    ) -> Result<(), windlet_node_runtime::RuntimeError> {
        if *self.stuck_removals.lock().unwrap() {
            std::future::pending::<()>().await;
        }
        if self.refused_removal.lock().unwrap().as_ref() == Some(image) {
            return Err(windlet_node_runtime::RuntimeError::Engine("a container uses it".into()));
        }
        self.inner.remove_image(image).await
    }

    async fn let_go_of_pulls_given_up(&self) {
        *self.left.lock().unwrap() = 0;
        *self.asked_to_let_go.lock().unwrap() += 1;
    }

    async fn image_room(&self) -> Option<u64> {
        if *self.room_unread_once_asked.lock().unwrap() && *self.asked_to_let_go.lock().unwrap() > 0 {
            return None;
        }
        let left = *self.left.lock().unwrap();
        self.inner.image_room().await.map(|room| room.saturating_sub(left))
    }

    async fn start(
        &self,
        spec: windlet_node_runtime::Spec,
    ) -> Result<windlet_node_runtime::Started, windlet_node_runtime::RuntimeError> {
        self.inner.start(spec).await
    }

    async fn stop(&self, id: &windlet_node_runtime::ContainerId) -> Result<(), windlet_node_runtime::RuntimeError> {
        self.stopped.lock().unwrap().push(id.0.clone());
        if self.refused_stop.lock().unwrap().as_deref() == Some(id.0.as_str()) {
            return Err(windlet_node_runtime::RuntimeError::Engine(
                "the engine would not stop it".into(),
            ));
        }
        if self.slow_stop.lock().unwrap().as_deref() == Some(id.0.as_str()) {
            std::future::pending::<()>().await;
        }
        self.inner.stop(id).await
    }

    async fn running(&self) -> Result<Vec<windlet_node_runtime::ContainerId>, windlet_node_runtime::RuntimeError> {
        self.inner.running().await
    }

    async fn follow(
        &self,
        _id: &windlet_node_runtime::ContainerId,
    ) -> Result<windlet_node_runtime::Following, windlet_node_runtime::RuntimeError> {
        if !self.own_follow {
            return Err(windlet_node_runtime::RuntimeError::NoFollow(
                "this runtime cannot follow what a container writes".into(),
            ));
        }
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        *self.follower.lock().unwrap() = Some(tx);
        Ok(rx)
    }

    async fn named(
        &self,
        name: &str,
    ) -> Result<Option<windlet_node_runtime::ContainerId>, windlet_node_runtime::RuntimeError> {
        self.asked_named.lock().unwrap().push(name.to_string());
        if *self.no_names.lock().unwrap() {
            return Err(windlet_node_runtime::RuntimeError::NoName(format!(
                "this runtime finds no container by name on device {DEVICE}"
            )));
        }
        let refused = self.named_errors.lock().unwrap().pop_front();
        if let Some(why) = refused {
            return Err(windlet_node_runtime::RuntimeError::Engine(why));
        }
        let slow = {
            let mut left = self.slow_named.lock().unwrap();
            let slow = *left > 0;
            *left = left.saturating_sub(1);
            slow
        };
        if slow {
            std::future::pending::<()>().await;
        }
        self.inner.named(name).await
    }

    fn events(&self) -> tokio::sync::broadcast::Receiver<windlet_node_runtime::Event> {
        match self.own_events {
            true => match self.events.lock().unwrap().as_ref() {
                Some(tx) => tx.subscribe(),
                None => tokio::sync::broadcast::channel(1).1,
            },
            false => self.inner.events(),
        }
    }

    async fn processes(&self) -> Option<Vec<u32>> {
        if self.slow_processes {
            std::future::pending::<()>().await;
        }
        self.inner.processes().await
    }

    async fn make_disk(&self, id: &str, bytes: u64) -> Result<std::path::PathBuf, windlet_node_runtime::RuntimeError> {
        self.disk_log.lock().unwrap().push(format!("making:{id}"));
        let slow = *self.slow_make.lock().unwrap();
        tokio::time::sleep(slow).await;
        let made = self.inner.make_disk(id, bytes).await;
        if let Ok(disk) = &made {
            if *self.no_work.lock().unwrap() {
                std::fs::remove_dir(disk.join("work")).unwrap();
            }
        }
        self.disk_log.lock().unwrap().push(format!("made:{id}"));
        made
    }

    async fn remove_disk(&self, id: &str) -> Result<(), windlet_node_runtime::RuntimeError> {
        {
            let mut refused = self.refused_removals.lock().unwrap();
            if *refused > 0 && id != windlet_node_member::node::PROBE_DISK {
                *refused -= 1;
                return Err(windlet_node_runtime::RuntimeError::NoDisk("the helper is busy".into()));
            }
        }
        self.disk_log.lock().unwrap().push(format!("removed:{id}"));
        self.inner.remove_disk(id).await
    }

    async fn release(&self, id: &str) -> Result<(), windlet_node_runtime::RuntimeError> {
        self.inner.release(id).await
    }

    fn most_disk_bytes(&self) -> Option<u64> {
        self.inner.most_disk_bytes()
    }

    fn most_disks(&self) -> Option<usize> {
        self.inner.most_disks()
    }

    fn makes_disks(&self) -> bool {
        self.inner.makes_disks()
    }

    fn disk_room(&self) -> Option<(u64, u64)> {
        std::thread::sleep(*self.slow_room.lock().unwrap());
        self.inner.disk_room()
    }

    fn disks(&self) -> Vec<String> {
        self.inner.disks()
    }

    fn disk_ids(&self) -> Vec<String> {
        self.inner.disk_ids()
    }

    fn disk_at(&self, id: &str) -> Option<std::path::PathBuf> {
        self.inner.disk_at(id)
    }
}

pub struct SlowCard {
    pub inner: windlet_node_gpu::Fake,
    pub slow: std::sync::atomic::AtomicBool,
}

impl windlet_node_gpu::Gpu for SlowCard {
    fn snapshot(&self) -> Result<windlet_node_gpu::Host, windlet_node_gpu::GpuError> {
        if self.slow.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_secs(3));
        }
        self.inner.snapshot()
    }

    fn usage(&self) -> Result<Vec<windlet_node_gpu::Usage>, windlet_node_gpu::GpuError> {
        self.inner.usage()
    }
}

pub fn data_dir() -> String {
    std::env::temp_dir()
        .join(format!("windlet-node-member-test-{}", uuid::Uuid::new_v4()))
        .to_string_lossy()
        .to_string()
}

pub fn runs_dir(data: &str) -> std::path::PathBuf {
    use std::os::unix::fs::DirBuilderExt;
    let runs = std::path::Path::new(data).join("runs");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&runs)
        .unwrap();
    runs
}

pub fn record(data: &str, order: &str, container: Option<&str>) {
    record_of(data, NODE, ACCOUNT, order, container);
}

pub fn record_pulled(data: &str, order: &str, container: Option<&str>, pinned: Option<&str>) {
    record_of(data, NODE, ACCOUNT, order, container);
    let file = runs_dir(data).join(format!("{order}.json"));
    let mut kept: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    kept["pulled"] = serde_json::json!(true);
    if let Some(pinned) = pinned {
        kept["pinned"] = serde_json::json!(pinned);
    }
    std::fs::write(file, kept.to_string()).unwrap();
}

pub fn record_of(data: &str, node: &str, account: &str, order: &str, container: Option<&str>) {
    let runs = runs_dir(data);
    std::fs::write(
        runs.join(format!("{order}.json")),
        serde_json::json!({
            "node": node,
            "account_sha256": windlet_node_member::records::account_sha256(account),
            "order": order,
            "container": container,
            "device": DEVICE,
            "image": "ghcr.io/example/train:1",
        })
        .to_string(),
    )
    .unwrap();
}

pub fn recorded(data: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(std::path::Path::new(data).join("runs"))
        .map(|d| {
            d.flatten()
                .filter(|e| e.path().is_file())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

#[derive(Clone, Default)]
pub struct Captured(pub Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl Captured {
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

struct Undecided;

impl tracing::Subscriber for Undecided {
    fn register_callsite(&self, _: &'static tracing::Metadata<'static>) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::TRACE)
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, _: &tracing::Event<'_>) {}

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

pub fn capture() -> (Captured, tracing::subscriber::DefaultGuard) {
    static UNDECIDED: std::sync::Once = std::sync::Once::new();
    UNDECIDED.call_once(|| {
        let _ = tracing::subscriber::set_global_default(Undecided);
    });
    let captured = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    (captured, guard)
}

pub fn record_with(data: &str, order: &str, fields: serde_json::Value) {
    record_of(data, NODE, ACCOUNT, order, None);
    let file = runs_dir(data).join(format!("{order}.json"));
    let mut kept: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    for (name, value) in fields.as_object().unwrap() {
        kept[name] = value.clone();
    }
    std::fs::write(file, kept.to_string()).unwrap();
}

pub fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
