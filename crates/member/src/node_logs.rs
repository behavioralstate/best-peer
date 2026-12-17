use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::Mutex as AsyncMutex;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

use crate::platform::{Platform, Sent};

pub const MOST_LINES_HELD: usize = 2000;
pub const MOST_IN_A_REPORT: usize = 200;
pub const MOST_BYTES_IN_A_REPORT: usize = 200 * 1024;
pub const MOST_CHARS_IN_A_LINE: usize = 8192;

#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    pub at: String,
    pub level: &'static str,
    pub target: String,
    pub message: String,
}

impl Line {
    fn json(&self) -> Value {
        json!({ "At": self.at, "Level": self.level, "Target": self.target, "Message": self.message })
    }
}

#[derive(Clone, Default)]
pub struct Lines {
    held: Arc<Mutex<VecDeque<Line>>>,
}

impl Lines {
    pub fn shared() -> Lines {
        static SHARED: OnceLock<Lines> = OnceLock::new();
        SHARED.get_or_init(Lines::default).clone()
    }

    pub fn hold(&self, line: Line) {
        let mut held = self.held.lock().unwrap();
        if held.len() == MOST_LINES_HELD {
            held.pop_front();
        }
        held.push_back(line);
    }

    pub fn pending(&self) -> usize {
        self.held.lock().unwrap().len()
    }

    fn report(&self) -> Vec<Line> {
        let held = self.held.lock().unwrap();
        let mut bytes = 0;
        held.iter()
            .take(MOST_IN_A_REPORT)
            .take_while(|l| {
                bytes += l.message.len();
                bytes <= MOST_BYTES_IN_A_REPORT
            })
            .cloned()
            .collect()
    }

    fn settle(&self, sent: &[Line]) {
        let mut held = self.held.lock().unwrap();
        for line in sent {
            if held.front() == Some(line) {
                held.pop_front();
            }
        }
    }
}

pub struct ShippedLayer {
    lines: Lines,
}

pub fn shipped<S>(lines: Lines) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    ShippedLayer::new(lines).with_filter(Targets::new().with_target("windlet_node_member", Level::INFO))
}

impl ShippedLayer {
    pub fn new(lines: Lines) -> Self {
        Self { lines }
    }
}

fn level_name(level: &Level) -> Option<&'static str> {
    match *level {
        Level::ERROR => Some("Error"),
        Level::WARN => Some("Warning"),
        Level::INFO => Some("Information"),
        _ => None,
    }
}

impl<S: Subscriber> Layer<S> for ShippedLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        let Some(level) = level_name(meta.level()) else { return };
        let mut text = Text::default();
        event.record(&mut text);
        let message = text.line();
        if message.is_empty() {
            return;
        }
        self.lines.hold(Line {
            at: crate::now(),
            level,
            target: meta.target().to_string(),
            message,
        });
    }
}

#[derive(Default)]
struct Text {
    message: String,
    fields: String,
}

impl Text {
    fn line(self) -> String {
        let joined = match (self.message.is_empty(), self.fields.is_empty()) {
            (false, false) => format!("{} {}", self.message, self.fields),
            (false, true) => self.message,
            _ => self.fields,
        };
        let kept: String = joined
            .chars()
            .filter(|c| (!c.is_control() || matches!(c, '\t' | '\n')) && *c != '\u{feff}')
            .collect();
        let line = kept.trim();
        match line.char_indices().nth(MOST_CHARS_IN_A_LINE) {
            Some((end, _)) => line[..end].to_string(),
            None => line.to_string(),
        }
    }

    fn field(&mut self, name: &str, value: std::fmt::Arguments<'_>) {
        if !self.fields.is_empty() {
            self.fields.push(' ');
        }
        let _ = write!(self.fields, "{name}={value}");
    }
}

impl Visit for Text {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            self.field(field.name(), format_args!("{value}"));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            self.field(field.name(), format_args!("{value:?}"));
        }
    }
}

pub struct NodeLogs {
    platform: Platform,
    lines: Lines,
    shipping: AsyncMutex<()>,
    told_refused: AtomicBool,
}

impl NodeLogs {
    pub fn start(platform: Platform, lines: Lines, every: Duration) -> Arc<Self> {
        let logs = Arc::new(Self {
            platform,
            lines,
            shipping: AsyncMutex::new(()),
            told_refused: AtomicBool::new(false),
        });
        let shipper = logs.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                while shipper.ship_once().await {}
            }
        });
        logs
    }

    pub fn pending(&self) -> usize {
        self.lines.pending()
    }

    pub async fn ship_once(&self) -> bool {
        let _one = self.shipping.lock().await;
        let report = self.lines.report();
        if report.is_empty() {
            return false;
        }
        let lines: Vec<Value> = report.iter().map(Line::json).collect();
        let sent = self.platform.report_node_logs(lines).await;
        match sent {
            Sent::Accepted => {
                self.lines.settle(&report);
                true
            }
            s if s.again_later() => {
                tracing::debug!(outcome = %s, "the platform did not take the node's log lines yet; the node sends them again");
                false
            }
            s => {
                if !self.told_refused.swap(true, Ordering::Relaxed) {
                    tracing::warn!(outcome = %s, "the platform refused the node's log lines: they are dropped, and this is said once");
                }
                self.lines.settle(&report);
                true
            }
        }
    }

    pub async fn flush(&self, within: Duration) -> bool {
        let sending = async {
            while self.lines.pending() > 0 {
                if !self.ship_once().await {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        };
        let _ = tokio::time::timeout(within, sending).await;
        self.lines.pending() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::layer::SubscriberExt;

    fn written(f: impl FnOnce()) -> Vec<Line> {
        let lines = Lines::default();
        let subscriber = tracing_subscriber::registry().with(ShippedLayer::new(lines.clone()));
        tracing::subscriber::with_default(subscriber, f);
        let held = lines.held.lock().unwrap();
        held.iter().cloned().collect()
    }

    fn line(message: &str) -> Line {
        Line {
            at: "2026-11-01T09:00:00Z".into(),
            level: "Information",
            target: "windlet_node_member::node".into(),
            message: message.into(),
        }
    }

    #[test]
    fn a_line_says_what_the_console_says_with_its_level_and_target() {
        let held = written(|| tracing::error!(order = "order-1", tries = 3, "the container did not start"));
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].level, "Error");
        assert!(held[0].target.starts_with("windlet_node_member"), "{}", held[0].target);
        assert_eq!(held[0].message, "the container did not start order=order-1 tries=3");
    }

    #[test]
    fn warnings_are_named_and_what_is_below_info_stays_on_the_host() {
        let held = written(|| {
            tracing::warn!("slow");
            tracing::info!("started");
            tracing::debug!("detail");
            tracing::trace!("more detail");
        });
        assert_eq!(
            held.iter().map(|l| l.level).collect::<Vec<_>>(),
            ["Warning", "Information"]
        );
    }

    #[test]
    fn a_long_line_is_cut_on_a_character_never_inside_one() {
        let long = "é".repeat(MOST_CHARS_IN_A_LINE + 10);
        let held = written(|| tracing::info!("{long}"));
        assert_eq!(held[0].message.chars().count(), MOST_CHARS_IN_A_LINE);
    }

    #[test]
    fn what_has_no_business_in_a_line_is_gone_and_a_line_of_nothing_is_not_kept() {
        let held = written(|| {
            tracing::info!("{}", "a\u{7}b\u{feff}\tc\nd\u{9b}");
            tracing::error!("{}", " \u{0}\n");
        });
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].message, "ab\tc\nd");
    }

    #[test]
    fn what_ships_is_the_nodes_own_at_info_and_above_whatever_the_console_is_told() {
        let lines = Lines::default();
        let subscriber = tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::sink)
                    .with_filter(tracing_subscriber::EnvFilter::new("off")),
            )
            .with(shipped(lines.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!("started");
            tracing::debug!("detail");
            tracing::info!(target: "hyper::client", "a library's line");
        });
        let held = lines.held.lock().unwrap();
        assert_eq!(held.iter().map(|l| l.message.as_str()).collect::<Vec<_>>(), ["started"]);
    }

    #[test]
    fn the_queue_loses_the_oldest_first() {
        let lines = Lines::default();
        for i in 0..MOST_LINES_HELD + 5 {
            lines.hold(line(&format!("line {i}")));
        }
        assert_eq!(lines.pending(), MOST_LINES_HELD);
        assert_eq!(lines.report()[0].message, "line 5");
    }

    #[test]
    fn a_report_is_bound_by_lines_and_by_bytes() {
        let lines = Lines::default();
        for _ in 0..MOST_IN_A_REPORT + 1 {
            lines.hold(line("x"));
        }
        assert_eq!(lines.report().len(), MOST_IN_A_REPORT);

        let lines = Lines::default();
        let big = "x".repeat(MOST_CHARS_IN_A_LINE);
        for _ in 0..30 {
            lines.hold(line(&big));
        }
        assert_eq!(lines.report().len(), MOST_BYTES_IN_A_REPORT / MOST_CHARS_IN_A_LINE);
    }

    #[test]
    fn settling_takes_only_what_was_sent_and_leaves_what_came_after() {
        let lines = Lines::default();
        lines.hold(line("a"));
        lines.hold(line("b"));
        let report = lines.report();
        lines.hold(line("c"));
        lines.settle(&report);
        assert_eq!(
            lines.report().iter().map(|l| l.message.as_str()).collect::<Vec<_>>(),
            ["c"]
        );
    }
}
