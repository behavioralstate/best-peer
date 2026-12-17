use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use windlet_node_runtime::{Following, Output, Written};

use crate::platform::{Platform, Sent, LONGEST_THROTTLE};

pub const LINE_BOUND: usize = 16 * 1024;
pub const DEFAULT_LOG_BOUND: u64 = 16 * 1024 * 1024;
pub const PIECE_BOUND: usize = 60 * 1024;
pub const REPORT_BYTES: usize = 192 * 1024;
pub const REPORT_ORDERS: usize = 64;
pub const REPORT_PIECES: usize = 512;
pub const QUEUE_BOUND: usize = 64 * 1024 * 1024;
pub const CUT: &str = " [cut: the line passed 16 KiB]\n";
pub const BOUNDED: &str = "[the run's output passed the node's bound: the rest is dropped]\n";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    pub seq: u64,
    pub output: Output,
    pub at: String,
    pub text: String,
    pub dropped: u64,
    pub last: bool,
}

impl Piece {
    fn json(&self) -> Value {
        json!({
            "Seq": self.seq,
            "Stream": match self.output { Output::Out => "out", Output::Err => "err" },
            "At": self.at,
            "Text": self.text,
            "DroppedBytes": self.dropped,
            "Last": self.last,
        })
    }
}

#[derive(Default)]
struct Line {
    bytes: Vec<u8>,
    len: usize,
    cut: bool,
}

pub struct Cutter {
    bound: u64,
    kept: u64,
    dropped: u64,
    seq: u64,
    told_bound: bool,
    open: HashMap<Output, Line>,
}

fn text_of(bytes: &[u8]) -> (String, usize) {
    let mut text = String::new();
    let mut rest = bytes;
    loop {
        match std::str::from_utf8(rest) {
            Ok(t) => {
                text.push_str(t);
                return (text, bytes.len());
            }
            Err(e) => {
                let (valid, after) = rest.split_at(e.valid_up_to());
                text.push_str(&String::from_utf8_lossy(valid));
                match e.error_len() {
                    Some(n) => {
                        text.push(char::REPLACEMENT_CHARACTER);
                        rest = &after[n..];
                    }
                    None => return (text, bytes.len() - after.len()),
                }
            }
        }
    }
}

fn head(text: &str, bytes: usize) -> &str {
    let mut end = bytes.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

impl Cutter {
    pub fn new(bound: u64) -> Self {
        Self {
            bound,
            kept: 0,
            dropped: 0,
            seq: 0,
            told_bound: false,
            open: HashMap::new(),
        }
    }

    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    pub fn write(&mut self, written: Written, at: &str) -> Vec<Piece> {
        let mut ready = String::new();
        let line = self.open.entry(written.output).or_default();
        let mut cut_now = 0u64;
        for &b in &written.bytes {
            if line.cut {
                if b == b'\n' {
                    *line = Line::default();
                } else {
                    cut_now += 1;
                }
                continue;
            }
            line.bytes.push(b);
            line.len += 1;
            if b == b'\n' {
                ready.push_str(&String::from_utf8_lossy(&line.bytes));
                *line = Line::default();
            } else if line.len > LINE_BOUND {
                let (text, _) = text_of(&line.bytes);
                let room = LINE_BOUND.saturating_sub(line.len - line.bytes.len());
                let kept = head(&text, room);
                cut_now += (line.bytes.len() - kept.len()) as u64;
                ready.push_str(kept);
                ready.push_str(CUT);
                line.bytes.clear();
                line.cut = true;
            }
        }
        self.dropped += cut_now;
        self.keep(written.output, ready, at, false)
    }

    pub fn flush(&mut self, at: &str) -> Vec<Piece> {
        let mut pieces = Vec::new();
        for output in [Output::Out, Output::Err] {
            let Some(line) = self.open.get_mut(&output) else {
                continue;
            };
            if line.cut || line.bytes.is_empty() {
                continue;
            }
            let (text, used) = text_of(&line.bytes);
            line.bytes.drain(..used);
            pieces.extend(self.keep(output, text, at, false));
        }
        pieces
    }

    pub fn end(&mut self, at: &str, last: bool) -> Vec<Piece> {
        let mut pieces = Vec::new();
        for output in [Output::Out, Output::Err] {
            let Some(line) = self.open.remove(&output) else {
                continue;
            };
            if !line.cut && !line.bytes.is_empty() {
                pieces.extend(self.keep(output, String::from_utf8_lossy(&line.bytes).into_owned(), at, false));
            }
        }
        if last {
            pieces.push(self.piece(Output::Out, String::new(), at, true));
        }
        pieces
    }

    fn keep(&mut self, output: Output, mut text: String, at: &str, last: bool) -> Vec<Piece> {
        if text.is_empty() {
            return Vec::new();
        }
        let room = self.bound.saturating_sub(self.kept) as usize;
        if text.len() > room {
            let kept = head(&text, room).len();
            self.dropped += (text.len() - kept) as u64;
            text.truncate(kept);
            if !self.told_bound {
                self.told_bound = true;
                text.push_str(BOUNDED);
            }
        }
        self.kept += text.len() as u64;
        let mut pieces = Vec::new();
        let mut rest = text.as_str();
        while !rest.is_empty() {
            let part = head(rest, PIECE_BOUND);
            let part = if part.is_empty() { rest } else { part };
            pieces.push(self.piece(output, part.to_string(), at, last));
            rest = &rest[part.len()..];
        }
        pieces
    }

    fn piece(&mut self, output: Output, text: String, at: &str, last: bool) -> Piece {
        let seq = self.seq;
        self.seq += 1;
        Piece {
            seq,
            output,
            at: at.to_string(),
            text,
            dropped: self.dropped,
            last,
        }
    }
}

#[derive(Default)]
struct Queue {
    orders: BTreeMap<String, Vec<Piece>>,
    lost: HashMap<String, u64>,
    bytes: usize,
}

impl Queue {
    fn add(&mut self, order: &str, pieces: Vec<Piece>) -> bool {
        let mut whole = true;
        for mut p in pieces {
            if self.bytes + p.text.len() > QUEUE_BOUND && !p.last {
                whole = false;
                *self.lost.entry(order.to_string()).or_default() += p.text.len() as u64;
                continue;
            }
            p.dropped += self.lost.get(order).copied().unwrap_or(0);
            if p.last {
                self.lost.remove(order);
            }
            self.bytes += p.text.len();
            self.orders.entry(order.to_string()).or_default().push(p);
        }
        whole
    }

    fn batch(&self) -> Vec<(String, Vec<Piece>)> {
        let mut batch = Vec::new();
        let mut bytes = 0;
        for (order, pieces) in self.orders.iter().take(REPORT_ORDERS) {
            let mut taken = Vec::new();
            for p in pieces.iter().take(REPORT_PIECES) {
                if bytes + p.text.len() > REPORT_BYTES && !(batch.is_empty() && taken.is_empty()) {
                    break;
                }
                bytes += p.text.len();
                taken.push(p.clone());
            }
            if taken.is_empty() {
                break;
            }
            batch.push((order.clone(), taken));
        }
        batch
    }

    fn settle(&mut self, batch: &[(String, Vec<Piece>)]) {
        for (order, sent) in batch {
            if let Some(pieces) = self.orders.get_mut(order) {
                let n = sent.len().min(pieces.len());
                for p in pieces.drain(..n) {
                    self.bytes -= p.text.len();
                }
                if pieces.is_empty() {
                    self.orders.remove(order);
                }
            }
        }
    }

    fn pending(&self) -> usize {
        self.orders.values().map(Vec::len).sum()
    }

    fn forget(&mut self, order: &str) {
        for p in self.orders.remove(order).unwrap_or_default() {
            self.bytes -= p.text.len();
        }
        self.lost.remove(order);
    }
}

pub struct Logs {
    platform: Platform,
    every: Duration,
    bound: u64,
    queue: Mutex<Queue>,
    told_full: AtomicBool,
    shipping: tokio::sync::Mutex<()>,
    not_before: Mutex<Option<tokio::time::Instant>>,
    reading: Mutex<HashMap<String, bool>>,
    notes: Mutex<HashMap<String, tokio::sync::mpsc::UnboundedSender<String>>>,
}

impl Logs {
    pub fn start(platform: Platform, every: Duration, bound: u64) -> Arc<Self> {
        let logs = Arc::new(Self {
            platform,
            every,
            bound,
            queue: Mutex::new(Queue::default()),
            told_full: AtomicBool::new(false),
            shipping: tokio::sync::Mutex::new(()),
            not_before: Mutex::new(None),
            reading: Mutex::new(HashMap::new()),
            notes: Mutex::new(HashMap::new()),
        });
        tokio::spawn(logs.clone().ship_forever());
        logs
    }

    pub fn on(&self) -> bool {
        self.bound > 0
    }

    pub fn follow(self: &Arc<Self>, order: String, following: Following) {
        if !self.on() {
            return;
        }
        self.reading.lock().unwrap().insert(order.clone(), false);
        let (tx, notes) = tokio::sync::mpsc::unbounded_channel();
        self.notes.lock().unwrap().insert(order.clone(), tx);
        tokio::spawn(self.clone().read(order, following, notes));
    }

    pub fn note(&self, order: &str, line: &str) {
        if let Some(notes) = self.notes.lock().unwrap().get(order) {
            let _ = notes.send(format!("[windlet-node] {line}\n"));
        }
    }

    pub fn pending(&self) -> usize {
        self.queue.lock().unwrap().pending()
    }

    async fn read(
        self: Arc<Self>,
        order: String,
        mut following: Following,
        mut notes: tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        let mut cutter = Cutter::new(self.bound);
        let mut tick = tokio::time::interval(self.every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut whole = true;
        loop {
            tokio::select! {
                next = following.recv() => match next {
                    Some(Ok(written)) => {
                        let pieces = cutter.write(written, &crate::now());
                        self.add(&order, pieces);
                    }
                    Some(Err(e)) => {
                        tracing::warn!(%order, error = %e, "the order's output could not be followed to its end: what came is sent, with no last piece");
                        whole = false;
                        break;
                    }
                    None => break,
                },
                Some(note) = notes.recv() => {
                    let written = Written { output: Output::Err, bytes: note.into_bytes() };
                    let pieces = cutter.write(written, &crate::now());
                    self.add(&order, pieces);
                }
                _ = tick.tick() => {
                    let pieces = cutter.flush(&crate::now());
                    self.add(&order, pieces);
                }
            }
        }
        self.notes.lock().unwrap().remove(&order);
        let pieces = cutter.end(&crate::now(), whole);
        self.add(&order, pieces);
        if cutter.dropped() > 0 {
            tracing::info!(%order, dropped_bytes = cutter.dropped(), "the order's output passed the node's bounds: some of it was not sent");
        }
        self.reading.lock().unwrap().remove(&order);
    }

    fn add(&self, order: &str, pieces: Vec<Piece>) {
        if pieces.is_empty() || self.reading.lock().unwrap().get(order) == Some(&true) {
            return;
        }
        let whole = self.queue.lock().unwrap().add(order, pieces);
        if !whole && !self.told_full.swap(true, Ordering::SeqCst) {
            tracing::warn!("the platform has not taken the jobs' output for a while: the node holds 64 MiB of it at most and drops what comes past that");
        }
    }

    async fn ship_forever(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if self.platform.key_refused() {
                return;
            }
            while self.ship_once().await {}
        }
    }

    pub async fn ship_once(&self) -> bool {
        let _one = self.shipping.lock().await;
        if self
            .not_before
            .lock()
            .unwrap()
            .is_some_and(|t| tokio::time::Instant::now() < t)
        {
            return false;
        }
        let batch = self.queue.lock().unwrap().batch();
        if batch.is_empty() {
            return false;
        }
        match self.send(&batch).await {
            Sent::Accepted => {
                self.settle(&batch);
                true
            }
            s if s.again_later() => {
                self.later(&s);
                false
            }
            s if batch.len() == 1 => {
                self.drop_refused(&batch, &s);
                true
            }
            _ => {
                for one in batch.chunks(1) {
                    match self.send(one).await {
                        Sent::Accepted => self.settle(one),
                        s if s.again_later() => {
                            self.later(&s);
                            return false;
                        }
                        s => self.drop_refused(one, &s),
                    }
                }
                true
            }
        }
    }

    async fn send(&self, batch: &[(String, Vec<Piece>)]) -> Sent {
        let logs: Vec<Value> = batch
            .iter()
            .map(|(order, pieces)| json!({ "Order": order, "Chunks": pieces.iter().map(Piece::json).collect::<Vec<_>>() }))
            .collect();
        self.platform.report_logs(logs).await
    }

    fn settle(&self, batch: &[(String, Vec<Piece>)]) {
        self.queue.lock().unwrap().settle(batch);
        self.told_full.store(false, Ordering::SeqCst);
    }

    fn later(&self, sent: &Sent) {
        let wait = match sent {
            Sent::Throttled(Some(after)) => Some((*after).min(LONGEST_THROTTLE)),
            _ => None,
        };
        *self.not_before.lock().unwrap() = wait.map(|w| tokio::time::Instant::now() + w);
        tracing::debug!(outcome = %sent, wait_ms = wait.map(|w| w.as_millis() as u64), "the platform did not take the jobs' output yet; the node sends it again");
    }

    fn drop_refused(&self, batch: &[(String, Vec<Piece>)], sent: &Sent) {
        let orders: Vec<&str> = batch.iter().map(|(o, _)| o.as_str()).collect();
        tracing::warn!(outcome = %sent, ?orders, "the platform refused the order's output: the node drops it and sends no more of it");
        let mut reading = self.reading.lock().unwrap();
        for order in &orders {
            if let Some(refused) = reading.get_mut(*order) {
                *refused = true;
            }
        }
        drop(reading);
        let mut queue = self.queue.lock().unwrap();
        for order in orders {
            queue.forget(order);
        }
    }

    pub async fn flush(&self, within: Duration) -> bool {
        let until = tokio::time::Instant::now() + within;
        while !self.flushed() && tokio::time::Instant::now() < until {
            if !self.ship_once().await {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        self.flushed()
    }

    fn flushed(&self) -> bool {
        let read = self.reading.lock().unwrap().is_empty();
        read && self.pending() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn out(text: &str) -> Written {
        Written {
            output: Output::Out,
            bytes: text.as_bytes().to_vec(),
        }
    }

    fn err(text: &str) -> Written {
        Written {
            output: Output::Err,
            bytes: text.as_bytes().to_vec(),
        }
    }

    fn texts(pieces: &[Piece]) -> Vec<(u64, Output, &str)> {
        pieces.iter().map(|p| (p.seq, p.output, p.text.as_str())).collect()
    }

    #[test]
    fn whole_lines_are_sent_as_written_and_a_line_still_open_waits_for_the_flush() {
        let mut c = Cutter::new(DEFAULT_LOG_BOUND);
        let first = c.write(out("a\nb\npart"), "t");
        assert_eq!(texts(&first), vec![(0, Output::Out, "a\nb\n")]);
        let second = c.write(err("oops\n"), "t");
        assert_eq!(texts(&second), vec![(1, Output::Err, "oops\n")]);
        assert_eq!(texts(&c.flush("t")), vec![(2, Output::Out, "part")]);
        assert!(c.flush("t").is_empty());
        assert_eq!(texts(&c.write(out("ial\n"), "t")), vec![(3, Output::Out, "ial\n")]);
    }

    #[test]
    fn a_character_split_across_two_writes_is_kept_whole() {
        let mut c = Cutter::new(DEFAULT_LOG_BOUND);
        let bytes = "Ã©\n".as_bytes();
        assert!(c
            .write(
                Written {
                    output: Output::Out,
                    bytes: bytes[..1].to_vec()
                },
                "t"
            )
            .is_empty());
        assert!(c.flush("t").is_empty());
        let rest = c.write(
            Written {
                output: Output::Out,
                bytes: bytes[1..].to_vec(),
            },
            "t",
        );
        assert_eq!(rest[0].text, "Ã©\n");
    }

    #[test]
    fn a_line_past_16_kib_is_cut_and_marked_and_what_was_cut_is_counted() {
        let mut c = Cutter::new(DEFAULT_LOG_BOUND);
        let long = "x".repeat(LINE_BOUND + 100);
        let pieces = c.write(out(&format!("{long}\nnext\n")), "t");
        let text: String = pieces.iter().map(|p| p.text.as_str()).collect();
        assert_eq!(text, format!("{}{CUT}next\n", "x".repeat(LINE_BOUND)));
        assert_eq!(c.dropped(), 100);
        assert_eq!(pieces.last().unwrap().dropped, 100);
    }

    #[test]
    fn past_the_runs_bound_the_rest_is_dropped_counted_and_told_once() {
        let mut c = Cutter::new(10);
        let pieces = c.write(out("12345678\nabcdef\n"), "t");
        assert_eq!(pieces[0].text, format!("12345678\na{BOUNDED}"));
        assert!(c.write(out("more\n"), "t").is_empty());
        assert_eq!(c.dropped(), 6 + 5);
        let end = c.end("t", true);
        let last = end.last().unwrap();
        assert!(last.last && last.text.is_empty());
        assert_eq!(last.dropped, 11);
    }

    #[test]
    fn an_invalid_byte_is_replaced_and_a_character_split_after_it_is_still_kept_whole() {
        let mut c = Cutter::new(DEFAULT_LOG_BOUND);
        let raw = |bytes: &[u8]| Written {
            output: Output::Out,
            bytes: bytes.to_vec(),
        };
        assert!(c.write(raw(&[0xFF, 0xC3]), "t").is_empty());
        assert_eq!(c.flush("t")[0].text, "\u{FFFD}");
        assert_eq!(c.write(raw(&[0xA9, b'\n']), "t")[0].text, "é\n");
    }

    #[test]
    fn an_end_not_known_sends_what_is_left_and_no_last_piece() {
        let mut c = Cutter::new(DEFAULT_LOG_BOUND);
        c.write(out("half"), "t");
        let end = c.end("t", false);
        assert_eq!(texts(&end), vec![(0, Output::Out, "half")]);
        assert!(end.iter().all(|p| !p.last));
    }

    #[test]
    fn the_end_sends_what_is_left_and_one_last_piece() {
        let mut c = Cutter::new(DEFAULT_LOG_BOUND);
        c.write(err("no newline"), "t");
        let end = c.end("t", true);
        assert_eq!(texts(&end), vec![(0, Output::Err, "no newline"), (1, Output::Out, "")]);
        assert_eq!(end.iter().filter(|p| p.last).count(), 1);
    }

    #[test]
    fn a_large_write_is_sent_in_pieces_the_platform_takes() {
        let mut c = Cutter::new(DEFAULT_LOG_BOUND);
        let line = format!("{}\n", "y".repeat(1000));
        let pieces = c.write(out(&line.repeat(200)), "t");
        assert!(pieces.len() > 1);
        assert!(pieces.iter().all(|p| p.text.len() <= PIECE_BOUND));
        assert_eq!(pieces.iter().map(|p| p.text.len()).sum::<usize>(), line.len() * 200);
    }

    fn piece(seq: u64, len: usize, last: bool) -> Piece {
        Piece {
            seq,
            output: Output::Out,
            at: "t".into(),
            text: "z".repeat(len),
            dropped: 0,
            last,
        }
    }

    #[test]
    fn a_report_stays_within_what_the_platform_takes_and_settles_only_what_was_sent() {
        let mut q = Queue::default();
        q.add("o-1", (0..600).map(|s| piece(s, 10, false)).collect());
        q.add("o-2", vec![piece(0, 100, false)]);
        let batch = q.batch();
        assert_eq!(batch[0].1.len(), REPORT_PIECES);
        assert_eq!(batch[1].0, "o-2");
        q.settle(&batch);
        assert_eq!(q.pending(), 88);
        assert_eq!(q.orders["o-1"][0].seq, 512);

        let mut q = Queue::default();
        q.add("o-1", (0..10).map(|s| piece(s, 50 * 1024, false)).collect());
        let batch = q.batch();
        assert!(batch[0].1.iter().map(|p| p.text.len()).sum::<usize>() <= REPORT_BYTES);
        assert_eq!(batch[0].1.len(), 3);
    }

    #[test]
    fn a_full_queue_drops_what_comes_but_never_a_runs_last_piece() {
        let mut q = Queue::default();
        assert!(q.add("o-1", vec![piece(0, QUEUE_BOUND, false)]));
        assert!(!q.add("o-1", vec![piece(1, 10, false), piece(2, 0, true)]));
        assert_eq!(q.orders["o-1"].iter().map(|p| p.seq).collect::<Vec<_>>(), vec![0, 2]);
    }

    #[test]
    fn what_a_full_queue_drops_is_counted_in_the_pieces_that_follow() {
        let mut q = Queue::default();
        q.add("o-1", vec![piece(0, QUEUE_BOUND - 5, false)]);
        q.add("o-1", vec![piece(1, 10, false)]);
        q.add("o-2", vec![piece(0, 3, false)]);
        q.add("o-1", vec![piece(2, 2, false), piece(3, 0, true)]);
        let o1: Vec<(u64, u64)> = q.orders["o-1"].iter().map(|p| (p.seq, p.dropped)).collect();
        assert_eq!(o1, vec![(0, 0), (2, 10), (3, 10)]);
        assert_eq!(q.orders["o-2"][0].dropped, 0);
        assert!(q.lost.is_empty());
        q.forget("o-1");
        assert_eq!(q.bytes, 3);
        assert!(!q.orders.contains_key("o-1"));
    }
}
