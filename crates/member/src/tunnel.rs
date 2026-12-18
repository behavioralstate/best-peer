use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use reqwest::header::{CONNECTION, UPGRADE};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio_yamux::{Config, Session, StreamHandle};

use crate::settings::Key;

const PROTOCOL: &str = "windlet-node-member-tunnel";
const MOST_STREAMS: usize = 1024;
const MOST_FIRST_LINE: u64 = 128;
const FIRST_LINE_BOUND: Duration = Duration::from_secs(10);
const CONNECT_BOUND: Duration = Duration::from_secs(10);
const DOOR_BOUND: Duration = Duration::from_secs(30);
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Door {
    pub relay: SocketAddr,
    pub job: String,
}

#[derive(Clone, Default)]
pub struct Doors(Arc<Mutex<HashMap<String, Door>>>);

impl Doors {
    pub fn open(&self, order: &str, door: Door) {
        self.0.lock().unwrap().insert(order.to_string(), door);
    }

    pub fn close(&self, order: &str) {
        self.0.lock().unwrap().remove(order);
    }

    pub fn of(&self, order: &str) -> Option<Door> {
        self.0.lock().unwrap().get(order).cloned()
    }
}

pub struct Holding {
    url: String,
    up: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl Holding {
    /// Holds the tunnel at `url`; with `public_only`, a name is reached only at a public address it resolves to, as the
    /// stores a door names are.
    pub fn start(url: &str, key: Key, doors: Doors, public_only: bool) -> Result<Self, String> {
        let mut client = reqwest::Client::builder()
            .connect_timeout(CONNECT_BOUND)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("windlet-node-member/", env!("CARGO_PKG_VERSION")));
        if public_only {
            client = client
                .no_proxy()
                .dns_resolver(std::sync::Arc::new(crate::storage::PublicOnly));
        }
        let client = client
            .build()
            .map_err(|e| format!("the HTTP client could not be made: {e}"))?;
        let up = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn(hold(client, url.to_string(), key, doors, up.clone()));
        Ok(Self {
            url: url.to_string(),
            up,
            task,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn is_up(&self) -> bool {
        self.up.load(Ordering::Relaxed)
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn hold(client: reqwest::Client, url: String, key: Key, doors: Doors, up: Arc<AtomicBool>) {
    let mut wait = FIRST_WAIT;
    loop {
        match connect(&client, &url, &key).await {
            Ok(tunnel) => {
                tracing::info!("the tunnel to the gateway is open: orders may answer on a port");
                wait = FIRST_WAIT;
                up.store(true, Ordering::Relaxed);
                carry_streams(tunnel, &doors).await;
                up.store(false, Ordering::Relaxed);
                tracing::warn!("the tunnel to the gateway closed; it opens again in a moment");
            }
            Err(why) => tracing::warn!(%why, "the tunnel to the gateway did not open; it is tried again in a moment"),
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(LONGEST_WAIT);
    }
}

async fn connect(client: &reqwest::Client, url: &str, key: &Key) -> Result<reqwest::Upgraded, String> {
    let answer = client
        .get(url)
        .header("X-Api-Key", key.expose())
        .header(CONNECTION, "upgrade")
        .header(UPGRADE, PROTOCOL)
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    if answer.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
        return Err(format!("the gateway answered {}", answer.status().as_u16()));
    }
    answer.upgrade().await.map_err(|e| e.without_url().to_string())
}

async fn carry_streams(tunnel: reqwest::Upgraded, doors: &Doors) {
    let mut session = Session::new_server(tunnel, Config::default());
    let seats = Arc::new(Semaphore::new(MOST_STREAMS));
    while let Some(Ok(stream)) = session.next().await {
        let Ok(seat) = seats.clone().try_acquire_owned() else {
            continue;
        };
        let doors = doors.clone();
        tokio::spawn(async move {
            let _seat = seat;
            carry_stream(stream, doors).await;
        });
    }
}

async fn carry_stream(stream: StreamHandle, doors: Doors) {
    let mut stream = BufReader::new(stream);
    let mut order = String::new();
    let mut head = (&mut stream).take(MOST_FIRST_LINE);
    let read = tokio::time::timeout(FIRST_LINE_BOUND, head.read_line(&mut order)).await;
    if !matches!(read, Ok(Ok(_))) || !order.ends_with('\n') {
        return;
    }
    let Some(door) = doors.of(order.trim_end()) else {
        return;
    };
    let Some(mut job) = crate::proxy::ask(door.relay, &door.job, DOOR_BOUND).await else {
        return;
    };
    let _ = tokio::io::copy_bidirectional(&mut stream, &mut job).await;
}
