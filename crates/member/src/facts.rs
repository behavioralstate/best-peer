use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::{mpsc, Notify};

use crate::platform::{Platform, Sent, LONGEST_THROTTLE};

pub const MOST_IN_A_BATCH: usize = 100;
pub const LONGEST_WAIT: Duration = Duration::from_secs(30);
pub const ABOUT_THE_FACTS: [u16; 4] = [400, 409, 410, 422];
pub const TERMINAL: [&str; 3] = ["JobFinished", "JobFailed", "JobStopped"];

pub type Settled = Arc<dyn Fn(&[String]) + Send + Sync>;

pub fn fact(source: &str, r#type: &str, order: &str, data: Value) -> Value {
    json!({
        "specversion": "1.0",
        "id": uuid::Uuid::new_v4().to_string(),
        "source": source,
        "type": r#type,
        "time": crate::now(),
        "datacontenttype": "application/json",
        "correlationid": order,
        "data": data,
    })
}

fn order_of(fact: &Value) -> Option<&str> {
    fact["correlationid"].as_str()
}

#[derive(Clone)]
pub struct Outbox {
    tx: mpsc::UnboundedSender<Value>,
    pending: Arc<AtomicUsize>,
    emptied: Arc<Notify>,
}

impl Outbox {
    pub fn start(platform: Platform, retry_after: Duration, settled: Settled) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let pending = Arc::new(AtomicUsize::new(0));
        let emptied = Arc::new(Notify::new());
        tokio::spawn(send_forever(
            platform,
            rx,
            retry_after,
            pending.clone(),
            emptied.clone(),
            settled,
        ));
        Self { tx, pending, emptied }
    }

    pub fn tell(&self, fact: Value) {
        self.pending.fetch_add(1, Ordering::SeqCst);
        if self.tx.send(fact).is_err() {
            self.pending.fetch_sub(1, Ordering::SeqCst);
        }
    }

    pub fn pending(&self) -> usize {
        self.pending.load(Ordering::SeqCst)
    }

    pub async fn flush(&self, within: Duration) -> bool {
        let until = tokio::time::Instant::now() + within;
        loop {
            let emptied = self.emptied.notified();
            if self.pending() == 0 {
                return true;
            }
            if tokio::time::timeout_at(until, emptied).await.is_err() {
                return self.pending() == 0;
            }
        }
    }
}

async fn send_forever(
    platform: Platform,
    mut rx: mpsc::UnboundedReceiver<Value>,
    retry_after: Duration,
    pending: Arc<AtomicUsize>,
    emptied: Arc<Notify>,
    settled: Settled,
) {
    let mut queue: VecDeque<Value> = VecDeque::new();
    loop {
        if queue.is_empty() {
            match rx.recv().await {
                Some(f) => queue.push_back(f),
                None => return,
            }
        }
        while let Ok(f) = rx.try_recv() {
            queue.push_back(f);
        }
        let order = order_of(&queue[0]).map(str::to_string);
        let n = queue
            .iter()
            .take(MOST_IN_A_BATCH)
            .take_while(|f| order_of(f) == order.as_deref())
            .count();
        let batch: Vec<Value> = queue.iter().take(n).cloned().collect();
        let types: Vec<&str> = batch.iter().filter_map(|f| f["type"].as_str()).collect();
        let order = order.unwrap_or_default();
        let mut wait = retry_after;
        let settles = loop {
            if platform.key_refused() {
                break false;
            }
            let sent = platform.report_facts(&batch).await;
            if platform.key_refused() {
                break false;
            }
            let why = match &sent {
                Sent::Accepted => break true,
                other => other.to_string(),
            };
            if !sent.again_later() {
                let about_the_facts = matches!(sent, Sent::Refused { status, .. } if ABOUT_THE_FACTS.contains(&status));
                match about_the_facts {
                    true => {
                        tracing::warn!(%order, facts = ?types, refusal = %why, "the platform refused the facts: they are dropped")
                    }
                    false => {
                        tracing::warn!(%order, facts = ?types, refusal = %why, "the platform refused the facts for a reason that is not theirs: they are dropped, and the order's record is kept for the next start")
                    }
                }
                break about_the_facts;
            }
            let (pause, longest) = match sent {
                Sent::Throttled(after) => (
                    after.map_or(wait, |a| a.max(retry_after)).min(LONGEST_THROTTLE),
                    LONGEST_THROTTLE,
                ),
                _ => (wait, LONGEST_WAIT),
            };
            tracing::warn!(%order, facts = ?types, error = %why, wait_ms = pause.as_millis() as u64, "the platform did not take the facts: they go again, the same facts, after a wait");
            tokio::time::sleep(pause).await;
            wait = (wait * 2).min(longest);
        };
        let ended: Vec<String> = batch
            .iter()
            .filter(|f| f["type"].as_str().is_some_and(|t| TERMINAL.contains(&t)))
            .filter_map(|f| order_of(f).map(str::to_string))
            .collect();
        if settles && !ended.is_empty() {
            let settled = settled.clone();
            let _ = tokio::task::spawn_blocking(move || settled(&ended)).await;
        }
        queue.drain(..n);
        if pending.fetch_sub(n, Ordering::SeqCst) == n {
            emptied.notify_waiters();
        }
    }
}

pub struct Pace {
    inner: Mutex<(Option<u8>, Option<Instant>)>,
}

impl Pace {
    pub const STEP: u8 = 10;
    pub const AT_LEAST_EVERY: Duration = Duration::from_secs(5);

    pub fn due(&self, pct: Option<u8>) -> bool {
        self.due_at(pct, Instant::now())
    }

    pub fn due_at(&self, pct: Option<u8>, now: Instant) -> bool {
        let mut p = self.inner.lock().unwrap();
        let (value, at) = *p;
        let overdue = at.is_none_or(|at| now.duration_since(at) >= Self::AT_LEAST_EVERY);
        let due = match (value, pct) {
            (_, None) => overdue,
            (None, Some(_)) => true,
            (Some(told), Some(v)) => {
                v != told && (v == 100 || v < told || v >= told.saturating_add(Self::STEP) || overdue)
            }
        };
        if due {
            p.1 = Some(now);
            if pct.is_some() {
                p.0 = pct;
            }
        }
        due
    }
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            inner: Mutex::new((None, None)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fact_is_a_cloudevent_of_the_nodes_own_source_under_the_orders_correlation() {
        let f = fact(
            "windlet-node-member/lab-a",
            "JobFinished",
            "order-1",
            json!({ "exit_code": 0 }),
        );
        assert_eq!(f["specversion"], "1.0");
        assert_eq!(f["source"], "windlet-node-member/lab-a");
        assert_eq!(f["type"], "JobFinished");
        assert_eq!(f["correlationid"], "order-1");
        assert_eq!(f["data"]["exit_code"], 0);
        assert!(uuid::Uuid::parse_str(f["id"].as_str().unwrap()).is_ok());
        assert!(f["time"].as_str().unwrap().ends_with('Z'));
        let again = fact("windlet-node-member/lab-a", "JobFinished", "order-1", json!({}));
        assert_ne!(f["id"], again["id"], "each fact has its own id");
    }

    #[test]
    fn progress_is_told_by_steps_of_ten_at_its_end_and_at_least_every_few_seconds() {
        let pace = Pace::default();
        let t0 = Instant::now();
        assert!(pace.due_at(Some(0), t0));
        assert!(!pace.due_at(Some(4), t0));
        assert!(pace.due_at(Some(10), t0));
        assert!(!pace.due_at(Some(15), t0));
        assert!(
            pace.due_at(Some(16), t0 + Duration::from_secs(5)),
            "a slow pull is seen to move"
        );
        assert!(
            pace.due_at(Some(3), t0 + Duration::from_secs(5)),
            "a share that falls back is told"
        );
        assert!(pace.due_at(Some(100), t0 + Duration::from_secs(5)));
        assert!(!pace.due_at(Some(100), t0 + Duration::from_secs(5)));
    }
}
