use std::time::Duration;

use serde_json::{json, Value};

use crate::settings::Settings;

pub const KEY_UNSENDABLE: &str =
    "WINDLET_NODE_MEMBER_NODE_KEY holds a character an HTTP header cannot carry: copy the key again as the site showed it";
pub const LONGEST_THROTTLE: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sent {
    Accepted,
    Refused { status: u16, body: String },
    Throttled(Option<Duration>),
    Unanswered(String),
}

impl Sent {
    pub fn again_later(&self) -> bool {
        match self {
            Sent::Accepted => false,
            Sent::Refused { status, .. } => *status >= 500 || *status == 408,
            Sent::Throttled(_) => true,
            Sent::Unanswered(_) => true,
        }
    }
}

impl std::fmt::Display for Sent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Sent::Accepted => f.write_str("accepted"),
            Sent::Refused { status, body } => write!(f, "{status} {body}"),
            Sent::Throttled(_) => f.write_str("429 too many requests"),
            Sent::Unanswered(why) => f.write_str(why),
        }
    }
}

pub const KEY_REFUSED: &str = "the platform refused the node's key: it is no longer valid, so the node stops and sends nothing more; register the node again on the site for a new key and set it as WINDLET_NODE_MEMBER_NODE_KEY";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Room {
    pub host_memory_bytes: Option<u64>,
    pub free_disk_bytes: Option<u64>,
    pub image_bound_bytes: Option<u64>,
    pub image_room_bytes: Option<u64>,
    pub job_network: bool,
    pub job_port: bool,
    pub job_land: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Running<'a> {
    pub build: Option<&'a str>,
    pub draining: bool,
    pub failed_build: Option<&'a str>,
    pub fetching: &'a [Value],
    pub pulling: &'a [Value],
    pub starting: &'a [Value],
    pub settings: Option<&'a Value>,
}

pub const CONTRACT: u32 = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Begun {
    pub upload: String,
    pub part_bytes: u64,
    pub output_seconds: Option<u64>,
    pub store: Option<DoorStore>,
}

/// The store the door names for an order's output, which the node writes to itself with a key it holds, and where in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DoorStore {
    pub url: String,
    pub key: String,
}

/// Where a file of /land goes: the platform's presigned url, or the node's own store and the key in it, which the node writes itself.
#[derive(Clone)]
pub struct Landing {
    pub upload: String,
    pub url: String,
    pub store: Option<DoorStore>,
}

pub enum Credential {
    Granted(windlet_node_runtime::RegistryToken),
    NotNeeded,
    Unavailable(Sent),
}

#[derive(Default)]
struct Revoked {
    refused: std::sync::atomic::AtomicBool,
    told: tokio::sync::Notify,
}

fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

pub const REFUSAL_BYTES: usize = 8 << 10;
pub const MOST_IMAGE_BOUND_TOLD: u64 = 1 << 50;
pub const REFUSAL_CHARS: usize = 2000;

async fn refusal(mut response: reqwest::Response, bound: Duration) -> String {
    let mut read = Vec::new();
    let _ = tokio::time::timeout(bound, async {
        while read.len() < REFUSAL_BYTES {
            match response.chunk().await {
                Ok(Some(chunk)) => read.extend_from_slice(&chunk[..chunk.len().min(REFUSAL_BYTES - read.len())]),
                _ => break,
            }
        }
    })
    .await;
    String::from_utf8_lossy(&read).chars().take(REFUSAL_CHARS).collect()
}

#[derive(Clone)]
pub struct Platform {
    client: reqwest::Client,
    surface: String,
    onboarding: String,
    account: String,
    node: String,
    source: String,
    key: crate::settings::Key,
    bound: Duration,
    revoked: std::sync::Arc<Revoked>,
}

impl Platform {
    pub fn new(settings: &Settings, bound: Duration) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .connect_timeout(bound)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("windlet-node-member/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| format!("the HTTP client could not be made: {e}"))?;
        Ok(Self {
            client,
            surface: settings.surface(),
            onboarding: settings.onboarding_claim(),
            account: settings.account.clone(),
            node: settings.node.clone(),
            source: settings.source(),
            key: settings.key.clone(),
            bound,
            revoked: std::sync::Arc::new(Revoked::default()),
        })
    }

    pub fn key_refused(&self) -> bool {
        self.revoked.refused.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub async fn until_key_refused(&self) {
        loop {
            let told = self.revoked.told.notified();
            if self.key_refused() {
                return;
            }
            told.await;
        }
    }

    fn refuse_key(&self) {
        if !self.revoked.refused.swap(true, std::sync::atomic::Ordering::SeqCst) {
            tracing::error!("{KEY_REFUSED}");
            self.revoked.told.notify_waiters();
        }
    }

    fn refused(&self, status: u16, body: String, headers: &reqwest::header::HeaderMap) -> Sent {
        match status {
            401 => {
                self.refuse_key();
                Sent::Refused { status, body }
            }
            429 => Sent::Throttled(retry_after(headers)),
            _ => Sent::Refused { status, body },
        }
    }

    pub fn surface(&self) -> &str {
        &self.surface
    }

    fn key_header(&self) -> Result<reqwest::header::HeaderValue, String> {
        let mut value = reqwest::header::HeaderValue::from_str(self.key.expose()).map_err(|_| {
            "WINDLET_NODE_MEMBER_NODE_KEY holds characters a header cannot carry: copy the key again".to_string()
        })?;
        value.set_sensitive(true);
        Ok(value)
    }

    pub async fn command(&self, schema: &str, r#type: &str, data: Value) -> Sent {
        self.command_answered(schema, r#type, data, false).await.0
    }

    async fn command_answered(&self, schema: &str, r#type: &str, data: Value, read: bool) -> (Sent, Option<Value>) {
        let envelope = json!({
            "specversion": "1.0",
            "id": uuid::Uuid::new_v4().to_string(),
            "source": self.source,
            "type": r#type,
            "time": crate::now(),
            "datacontenttype": "application/json",
            "dataschema": format!("{}/commands/{schema}/1.0", self.surface),
            "data": data,
        });
        if self.key_refused() {
            return (
                Sent::Refused {
                    status: 401,
                    body: "not sent: the node's key was refused".into(),
                },
                None,
            );
        }
        let key = match self.key_header() {
            Ok(k) => k,
            Err(why) => return (Sent::Unanswered(why), None),
        };
        let sent = self
            .client
            .post(format!("{}/commands", self.surface))
            .header("X-Api-Key", key)
            .header(reqwest::header::CONTENT_TYPE, "application/cloudevents+json")
            .timeout(self.bound)
            .body(envelope.to_string())
            .send()
            .await;
        let response = match sent {
            Ok(r) => r,
            Err(e) => return (Sent::Unanswered(e.without_url().to_string()), None),
        };
        let status = response.status().as_u16();
        if response.status().is_success() {
            if !read {
                return (Sent::Accepted, None);
            }
            let answer = tokio::time::timeout(self.bound, response.bytes()).await;
            let answer = answer
                .ok()
                .and_then(|b| b.ok())
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok());
            return (Sent::Accepted, answer);
        }
        let headers = response.headers().clone();
        let body = refusal(response, self.bound).await;
        (self.refused(status, body, &headers), None)
    }

    async fn query(&self, name: &str, params: &[(&str, &str)]) -> Result<Value, Sent> {
        if self.key_refused() {
            return Err(Sent::Refused {
                status: 401,
                body: "not asked: the node's key was refused".into(),
            });
        }
        let key = self.key_header().map_err(Sent::Unanswered)?;
        let asked = self
            .client
            .get(format!("{}/queries/{name}", self.surface))
            .query(params)
            .header("X-Api-Key", key)
            .timeout(self.bound)
            .send()
            .await
            .map_err(|e| Sent::Unanswered(e.without_url().to_string()))?;
        let status = asked.status().as_u16();
        if asked.status().is_success() {
            let answer = tokio::time::timeout(self.bound, asked.bytes()).await;
            return answer
                .ok()
                .and_then(|b| b.ok())
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                .ok_or_else(|| Sent::Unanswered(format!("the platform's answer to {name} could not be read")));
        }
        let headers = asked.headers().clone();
        let body = refusal(asked, self.bound).await;
        Err(self.refused(status, body, &headers))
    }

    pub async fn job_inputs(&self, order: &str) -> Result<Vec<crate::storage::Input>, Sent> {
        let answer = self.query("get-job-inputs", &[("order", order)]).await?;
        let listed = match &answer {
            Value::Array(listed) => Some(listed),
            other => other["inputs"].as_array().or_else(|| other["objects"].as_array()),
        };
        let unread = || Sent::Unanswered("the platform's inputs for the order could not be read".into());
        listed
            .ok_or_else(unread)?
            .iter()
            .map(|i| {
                let store = match (i["store"]["url"].as_str(), i["store"]["key"].as_str()) {
                    (Some(url), Some(key)) if !url.is_empty() && !key.is_empty() => Some(DoorStore {
                        url: url.to_string(),
                        key: key.to_string(),
                    }),
                    _ => None,
                };
                match (i["key"].as_str(), i["bytes"].as_u64(), i["url"].as_str(), store) {
                    (Some(key), Some(bytes), Some(url), None) if !key.is_empty() && !url.is_empty() => {
                        Ok(crate::storage::Input {
                            key: key.to_string(),
                            bytes: Some(bytes),
                            url: url.to_string(),
                            unpack: i["unpack"].as_bool().unwrap_or(false),
                            store: None,
                        })
                    }
                    (Some(key), bytes, None, Some(store)) if !key.is_empty() => Ok(crate::storage::Input {
                        key: key.to_string(),
                        bytes,
                        url: String::new(),
                        unpack: i["unpack"].as_bool().unwrap_or(false),
                        store: Some(store),
                    }),
                    _ => Err(unread()),
                }
            })
            .collect()
    }

    pub async fn begin_job_output(&self, order: &str) -> Result<Begun, Sent> {
        let data = json!({ "TenantId": self.account, "Node": self.node, "Order": order, "Archive": "output.tar" });
        match self
            .command_answered("begin-job-output", "BeginJobOutput", data, true)
            .await
        {
            (Sent::Accepted, Some(body)) => {
                let answer = &body["answer"];
                let output_seconds = answer["output_seconds"].as_u64().filter(|s| *s > 0);
                let store = match (answer["store"]["url"].as_str(), answer["store"]["key"].as_str()) {
                    (Some(url), Some(key)) if !url.is_empty() && !key.is_empty() => Some(DoorStore {
                        url: url.to_string(),
                        key: key.to_string(),
                    }),
                    _ => None,
                };
                match (answer["upload"].as_str(), answer["part_bytes"].as_u64()) {
                    (_, Some(part_bytes)) if store.is_some() && part_bytes > 0 => Ok(Begun {
                        upload: String::new(),
                        part_bytes,
                        output_seconds,
                        store,
                    }),
                    (Some(upload), Some(part_bytes)) if !upload.is_empty() && part_bytes > 0 => Ok(Begun {
                        upload: upload.to_string(),
                        part_bytes,
                        output_seconds,
                        store: None,
                    }),
                    _ => Err(Sent::Unanswered(
                        "the platform's upload for the output named no upload or no part size".into(),
                    )),
                }
            }
            (Sent::Accepted, None) => Err(Sent::Unanswered(
                "the platform's upload for the output could not be read".into(),
            )),
            (other, _) => Err(other),
        }
    }

    pub async fn begin_job_landing(&self, order: &str, name: &str, bytes: u64) -> Result<Landing, Sent> {
        let data = json!({ "TenantId": self.account, "Node": self.node, "Order": order, "Name": name, "Bytes": bytes });
        match self
            .command_answered("begin-job-landing", "BeginJobLanding", data, true)
            .await
        {
            (Sent::Accepted, Some(body)) => {
                let answer = &body["answer"];
                let store = match (answer["store"]["url"].as_str(), answer["store"]["key"].as_str()) {
                    (Some(url), Some(key)) if !url.is_empty() && !key.is_empty() => Some(DoorStore {
                        url: url.to_string(),
                        key: key.to_string(),
                    }),
                    _ => None,
                };
                match (answer["upload"].as_str(), answer["url"].as_str()) {
                    (Some(upload), _) if !upload.is_empty() && store.is_some() => Ok(Landing {
                        upload: upload.to_string(),
                        url: String::new(),
                        store,
                    }),
                    (Some(upload), Some(url)) if !upload.is_empty() && !url.is_empty() => Ok(Landing {
                        upload: upload.to_string(),
                        url: url.to_string(),
                        store: None,
                    }),
                    _ => Err(Sent::Unanswered(
                        "the platform's upload for a landed file named no upload, or neither a url nor a store".into(),
                    )),
                }
            }
            (Sent::Accepted, None) => Err(Sent::Unanswered(
                "the platform's upload for a landed file could not be read".into(),
            )),
            (other, _) => Err(other),
        }
    }

    pub async fn complete_job_landing(&self, order: &str, upload: &str, sha256: &str) -> Sent {
        let data =
            json!({ "TenantId": self.account, "Node": self.node, "Order": order, "Upload": upload, "Sha256": sha256 });
        self.command("complete-job-landing", "CompleteJobLanding", data).await
    }

    pub async fn job_output_part(&self, order: &str, part: u32) -> Result<String, Sent> {
        let answer = self
            .query("get-job-output-part", &[("order", order), ("part", &part.to_string())])
            .await?;
        answer["url"]
            .as_str()
            .filter(|u| !u.is_empty())
            .map(str::to_string)
            .ok_or_else(|| Sent::Unanswered("the platform's part named no url".into()))
    }

    pub async fn complete_job_output(
        &self,
        order: &str,
        parts: &[(u32, String)],
        files: &[(String, u64, u64)],
        truncated: bool,
        seconds: u64,
    ) -> Sent {
        let data = json!({
            "TenantId": self.account,
            "Node": self.node,
            "Order": order,
            "Parts": parts.iter().map(|(n, etag)| json!({ "Number": n, "ETag": etag })).collect::<Vec<_>>(),
            "Files": files
                .iter()
                .map(|(p, b, o)| json!({ "Path": p, "Bytes": b, "Offset": o }))
                .collect::<Vec<_>>(),
            "FilesTruncated": truncated,
            "Seconds": seconds,
        });
        self.command("complete-job-output", "CompleteJobOutput", data).await
    }

    /// An output the node wrote to the store its door named, told by its size, its SHA-256 and its listing.
    pub async fn complete_job_output_in_store(
        &self,
        order: &str,
        bytes: u64,
        sha256: &str,
        files: &[(String, u64, u64)],
        truncated: bool,
        seconds: u64,
    ) -> Sent {
        let data = json!({
            "TenantId": self.account,
            "Node": self.node,
            "Order": order,
            "Store": "own",
            "Bytes": bytes,
            "Sha256": sha256,
            "Files": files
                .iter()
                .map(|(p, b, o)| json!({ "Path": p, "Bytes": b, "Offset": o }))
                .collect::<Vec<_>>(),
            "FilesTruncated": truncated,
            "Seconds": seconds,
        });
        self.command("complete-job-output", "CompleteJobOutput", data).await
    }

    pub async fn fail_job_output(&self, order: &str, reason: &str) -> Sent {
        let data = json!({ "TenantId": self.account, "Node": self.node, "Order": order, "Reason": reason });
        self.command("fail-job-output", "FailJobOutput", data).await
    }

    pub async fn pull_credential(&self, order: &str) -> Credential {
        if self.key_refused() {
            return Credential::Unavailable(Sent::Refused {
                status: 401,
                body: "not asked: the node's key was refused".into(),
            });
        }
        let key = match self.key_header() {
            Ok(k) => k,
            Err(why) => return Credential::Unavailable(Sent::Unanswered(why)),
        };
        let asked = self
            .client
            .get(format!("{}/queries/get-pull-credential", self.surface))
            .query(&[("order", order)])
            .header("X-Api-Key", key)
            .timeout(self.bound)
            .send()
            .await;
        let response = match asked {
            Ok(r) => r,
            Err(e) => return Credential::Unavailable(Sent::Unanswered(e.without_url().to_string())),
        };
        let status = response.status().as_u16();
        if response.status().is_success() {
            let answer = tokio::time::timeout(self.bound, response.bytes()).await;
            let answer = answer
                .ok()
                .and_then(|b| b.ok())
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok());
            return match answer {
                Some(v) => match (v["registry"].as_str(), v["token"].as_str()) {
                    (Some(registry), Some(token)) if !registry.is_empty() && !token.is_empty() => {
                        Credential::Granted(windlet_node_runtime::RegistryToken::new(registry, token))
                    }
                    _ => Credential::Unavailable(Sent::Unanswered(
                        "the platform's pull credential named no registry or no token".into(),
                    )),
                },
                _ => Credential::Unavailable(Sent::Unanswered(
                    "the platform's pull credential could not be read".into(),
                )),
            };
        }
        let headers = response.headers().clone();
        let body = refusal(response, self.bound).await;
        match status {
            400 if body.contains("NOT_ON_REGISTRY") => Credential::NotNeeded,
            404 if body.contains("QUERY_NOT_FOUND") => Credential::NotNeeded,
            _ => Credential::Unavailable(self.refused(status, body, &headers)),
        }
    }

    pub async fn runtimes(&self) -> Result<Vec<(String, String)>, String> {
        let answer = self
            .node_query("get-runtimes", &[])
            .await?
            .ok_or("the platform does not answer get-runtimes")?;
        let listed = answer["runtimes"]
            .as_array()
            .ok_or("the platform's answer listed no runtimes")?;
        listed
            .iter()
            .map(|r| match (r["name"].as_str(), r["image"].as_str()) {
                (Some(name), Some(image)) if !name.is_empty() && !image.is_empty() => {
                    Ok((name.to_string(), image.to_string()))
                }
                _ => Err("the platform's answer lists a runtime with no name or no image".to_string()),
            })
            .collect()
    }

    pub async fn runtime_credential(&self, name: &str) -> Result<windlet_node_runtime::RegistryToken, String> {
        let answer = self
            .node_query("get-pull-credential", &[("runtime", name)])
            .await?
            .ok_or("the platform lists that runtime no longer")?;
        match (answer["registry"].as_str(), answer["token"].as_str()) {
            (Some(registry), Some(token)) if !registry.is_empty() && !token.is_empty() => {
                Ok(windlet_node_runtime::RegistryToken::new(registry, token))
            }
            _ => Err("the platform's pull credential named no registry or no token".into()),
        }
    }

    async fn node_query(&self, query: &str, parameters: &[(&str, &str)]) -> Result<Option<Value>, String> {
        if self.key_refused() {
            return Err("not asked: the node's key was refused".into());
        }
        let key = self.key_header()?;
        let asked = self
            .client
            .get(format!("{}/queries/{query}", self.surface))
            .query(parameters)
            .header("X-Api-Key", key)
            .timeout(self.bound)
            .send()
            .await
            .map_err(|e| format!("the platform did not answer: {}", e.without_url()))?;
        let status = asked.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if status == 401 {
            self.refuse_key();
        }
        if !asked.status().is_success() {
            return Err(format!("the platform answered {status}"));
        }
        tokio::time::timeout(self.bound, asked.bytes())
            .await
            .ok()
            .and_then(|b| b.ok())
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .map(Some)
            .ok_or_else(|| "the platform's answer could not be read".to_string())
    }

    pub async fn claim_onboarding(&self, token: &crate::settings::Key) -> Sent {
        let claim = json!({
            "account": self.account,
            "node": self.node,
            "token": token.expose(),
            "key_hash": crate::onboarding::key_sha256(&self.key),
        });
        let sent = self
            .client
            .post(&self.onboarding)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .timeout(self.bound)
            .body(claim.to_string())
            .send()
            .await;
        let response = match sent {
            Ok(r) => r,
            Err(e) => return Sent::Unanswered(e.without_url().to_string()),
        };
        let status = response.status().as_u16();
        if response.status().is_success() {
            return Sent::Accepted;
        }
        let after = retry_after(response.headers());
        let body = refusal(response, self.bound).await;
        match status {
            429 => Sent::Throttled(after),
            _ => Sent::Refused { status, body },
        }
    }

    pub async fn open_stream(&self, last_event_id: Option<&str>) -> Result<reqwest::Response, Sent> {
        if self.key_refused() {
            return Err(Sent::Refused {
                status: 401,
                body: "not opened: the node's key was refused".into(),
            });
        }
        let mut request = self
            .client
            .get(format!("{}/events/stream", self.surface))
            .header("X-Api-Key", self.key_header().map_err(Sent::Unanswered)?)
            .header(reqwest::header::ACCEPT, "text/event-stream");
        if let Some(last) = last_event_id {
            request = request.header("Last-Event-ID", last);
        }
        let response = tokio::time::timeout(self.bound, request.send())
            .await
            .map_err(|_| {
                Sent::Unanswered(format!(
                    "the platform did not open the stream within {} s",
                    self.bound.as_secs()
                ))
            })?
            .map_err(|e| Sent::Unanswered(e.without_url().to_string()))?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let headers = response.headers().clone();
            let body = refusal(response, self.bound).await;
            return Err(self.refused(status, body, &headers));
        }
        Ok(response)
    }

    pub async fn report_readings(
        &self,
        driver: Option<String>,
        devices: Vec<Value>,
        room: Room,
        running: Running<'_>,
        link: &crate::speed::Link,
    ) -> (Sent, Option<Value>) {
        let mut data = json!({ "TenantId": self.account, "Node": self.node, "Contract": CONTRACT, "Devices": devices });
        if let Some(m) = room.host_memory_bytes {
            data["HostMemoryBytes"] = json!(m);
        }
        if let Some(d) = driver {
            data["Driver"] = json!(d);
        }
        if let Some(b) = running.build {
            data["Build"] = json!(b);
        }
        if let Some(settings) = running.settings {
            data["Settings"] = settings.clone();
        }
        if running.draining {
            data["Draining"] = json!(true);
        }
        if let Some(f) = running.failed_build {
            data["FailedBuild"] = json!(f);
        }
        if !running.fetching.is_empty() {
            data["Fetching"] = json!(running.fetching);
        }
        if !running.pulling.is_empty() {
            data["Pulling"] = json!(running.pulling);
        }
        if !running.starting.is_empty() {
            data["Starting"] = json!(running.starting);
        }
        if let Some(mbps) = link.link_mbps {
            data["LinkMbps"] = json!(mbps);
        }
        if let Some(free) = room.free_disk_bytes {
            data["FreeDiskBytes"] = json!(free);
        }
        if let Some(left) = room.image_room_bytes {
            data["ImageRoomBytes"] = json!(left);
        }
        if let Some(bound) = room.image_bound_bytes {
            data["ImageBoundBytes"] = json!(bound);
        }
        if room.job_network {
            data["JobNetwork"] = json!(true);
        }
        if room.job_port {
            data["JobPort"] = json!(true);
        }
        if room.job_land {
            data["JobLand"] = json!(true);
        }
        self.command_answered("report-readings", "ReportReadings", data, true)
            .await
    }

    pub async fn report_logs(&self, logs: Vec<Value>) -> Sent {
        let data = json!({ "TenantId": self.account, "Node": self.node, "Logs": logs });
        self.command("report-logs", "ReportLogs", data).await
    }

    pub async fn report_node_logs(&self, lines: Vec<Value>) -> Sent {
        let data = json!({ "TenantId": self.account, "Node": self.node, "Lines": lines });
        self.command("report-node-logs", "ReportNodeLogs", data).await
    }

    pub async fn report_facts(&self, facts: &[Value]) -> Sent {
        let data = json!({ "TenantId": self.account, "Node": self.node, "Facts": facts });
        self.command("report-facts", "ReportFacts", data).await
    }
}
