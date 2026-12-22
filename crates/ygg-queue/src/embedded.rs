//! A durable queue in one process: an append-only log file plus an index in
//! RAM. It needs no server. For tests, dev mode and small single-node setups.
//!
//! Every publish and every acknowledgement is one line in the log. After a
//! crash the log is replayed: every message without an acknowledgement is
//! delivered again. A message is never lost, and it can arrive twice.

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;
use ygg_core::ports::{Delivery, Queue};
use ygg_core::{Error, Result};

/// How many duplicate-check ids the queue remembers.
const DEDUP_WINDOW: usize = 100_000;
/// Rewrite the log when it holds this many acknowledged messages.
const COMPACT_AFTER: usize = 10_000;

#[derive(Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "lowercase")]
enum Record {
    Pub {
        seq: u64,
        subject: String,
        payload: String,
        dedup: Option<String>,
    },
    Ack {
        seq: u64,
    },
}

struct Message {
    subject: String,
    payload: Vec<u8>,
    dedup: Option<String>,
    attempts: u32,
    visible_at: Instant,
}

struct Inner {
    file: Option<File>,
    next_seq: u64,
    pending: BTreeMap<u64, Message>,
    dedup: BTreeSet<String>,
    dedup_order: VecDeque<String>,
    acked_in_log: usize,
}

/// The embedded queue.
pub struct EmbeddedQueue {
    inner: Mutex<Inner>,
    path: Option<PathBuf>,
    visibility: Duration,
    wake: Notify,
}

impl EmbeddedQueue {
    /// A queue without a file. Messages are lost when the process stops.
    pub fn in_memory() -> Self {
        Self::build(None, None, Duration::from_secs(300), Vec::new())
    }

    /// Open (or create) a queue in `dir`. A message that a worker took but
    /// did not acknowledge within `visibility` is delivered again.
    pub fn open(dir: impl AsRef<Path>, visibility: Duration) -> Result<Self> {
        std::fs::create_dir_all(dir.as_ref())?;
        let path = dir.as_ref().join("queue.log");
        let mut records = Vec::new();
        if path.exists() {
            // Replay the log. A line is only valid when it is complete (ends with
            // a line break) and parses. A torn tail after a crash is cut off, so
            // that new records never get glued to a half-written line.
            let bytes = std::fs::read(&path)?;
            let mut valid_len = 0usize;
            let mut pos = 0usize;
            while pos < bytes.len() {
                let Some(end) = bytes[pos..]
                    .iter()
                    .position(|b| *b == b'\n')
                    .map(|i| pos + i)
                else {
                    break;
                };
                let line = &bytes[pos..end];
                if !line.trim_ascii().is_empty() {
                    match serde_json::from_slice::<Record>(line) {
                        Ok(r) => records.push(r),
                        Err(_) => break,
                    }
                }
                pos = end + 1;
                valid_len = pos;
            }
            if valid_len < bytes.len() {
                tracing::warn!(
                    dropped_bytes = bytes.len() - valid_len,
                    "queue log: cutting off a torn tail"
                );
                OpenOptions::new()
                    .write(true)
                    .open(&path)?
                    .set_len(valid_len as u64)?;
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self::build(Some(file), Some(path), visibility, records))
    }

    fn build(
        file: Option<File>,
        path: Option<PathBuf>,
        visibility: Duration,
        records: Vec<Record>,
    ) -> Self {
        let mut inner = Inner {
            file,
            next_seq: 1,
            pending: BTreeMap::new(),
            dedup: BTreeSet::new(),
            dedup_order: VecDeque::new(),
            acked_in_log: 0,
        };
        let now = Instant::now();
        for r in records {
            match r {
                Record::Pub {
                    seq,
                    subject,
                    payload,
                    dedup,
                } => {
                    inner.next_seq = inner.next_seq.max(seq + 1);
                    if let Some(id) = &dedup {
                        inner.remember(id);
                    }
                    let payload = B64.decode(payload).unwrap_or_default();
                    inner.pending.insert(
                        seq,
                        Message {
                            subject,
                            payload,
                            dedup,
                            attempts: 0,
                            visible_at: now,
                        },
                    );
                }
                Record::Ack { seq } => {
                    if inner.pending.remove(&seq).is_some() {
                        inner.acked_in_log += 1;
                    }
                }
            }
        }
        Self {
            inner: Mutex::new(inner),
            path,
            visibility,
            wake: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Rewrite the log so that it holds only the messages still pending.
    fn compact(&self, inner: &mut Inner) -> Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let tmp = path.with_extension("tmp");
        {
            let mut out = File::create(&tmp)?;
            for (seq, m) in &inner.pending {
                let rec = Record::Pub {
                    seq: *seq,
                    subject: m.subject.clone(),
                    payload: B64.encode(&m.payload),
                    dedup: m.dedup.clone(),
                };
                writeln!(out, "{}", serde_json::to_string(&rec)?)?;
            }
            out.sync_all()?;
        }
        std::fs::rename(&tmp, path)?;
        inner.file = Some(OpenOptions::new().append(true).open(path)?);
        inner.acked_in_log = 0;
        Ok(())
    }
}

impl Inner {
    fn remember(&mut self, id: &str) {
        if self.dedup.insert(id.to_string()) {
            self.dedup_order.push_back(id.to_string());
            if self.dedup_order.len() > DEDUP_WINDOW
                && let Some(old) = self.dedup_order.pop_front()
            {
                self.dedup.remove(&old);
            }
        }
    }

    fn append(&mut self, record: &Record) -> Result<()> {
        if let Some(file) = &mut self.file {
            writeln!(file, "{}", serde_json::to_string(record)?)?;
            file.sync_data()?;
        }
        Ok(())
    }
}

fn seq_of(delivery: &Delivery) -> Result<u64> {
    delivery
        .id
        .parse()
        .map_err(|_| Error::invalid(format!("bad delivery id {:?}", delivery.id)))
}

#[async_trait]
impl Queue for EmbeddedQueue {
    async fn publish(&self, subject: &str, payload: &[u8], dedup_id: Option<&str>) -> Result<()> {
        {
            let mut inner = self.lock();
            if let Some(id) = dedup_id {
                if inner.dedup.contains(id) {
                    return Ok(());
                }
                inner.remember(id);
            }
            let seq = inner.next_seq;
            inner.next_seq += 1;
            inner.append(&Record::Pub {
                seq,
                subject: subject.to_string(),
                payload: B64.encode(payload),
                dedup: dedup_id.map(str::to_string),
            })?;
            inner.pending.insert(
                seq,
                Message {
                    subject: subject.to_string(),
                    payload: payload.to_vec(),
                    dedup: dedup_id.map(str::to_string),
                    attempts: 0,
                    visible_at: Instant::now(),
                },
            );
        }
        self.wake.notify_waiters();
        Ok(())
    }

    async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>> {
        let deadline = Instant::now() + wait;
        loop {
            let notified = self.wake.notified();
            let next_visible = {
                let mut inner = self.lock();
                let now = Instant::now();
                let mut out = Vec::new();
                let mut soonest: Option<Instant> = None;
                for (seq, m) in inner.pending.iter_mut() {
                    if m.visible_at <= now {
                        if out.len() < max {
                            m.attempts += 1;
                            m.visible_at = now + self.visibility;
                            out.push(Delivery {
                                id: seq.to_string(),
                                subject: m.subject.clone(),
                                payload: m.payload.clone(),
                                attempt: m.attempts,
                            });
                        }
                    } else {
                        soonest = Some(soonest.map_or(m.visible_at, |s| s.min(m.visible_at)));
                    }
                }
                if !out.is_empty() {
                    return Ok(out);
                }
                soonest
            };
            let now = Instant::now();
            if now >= deadline {
                return Ok(Vec::new());
            }
            let until = next_visible.map_or(deadline, |t| t.min(deadline));
            tokio::select! {
                () = notified => {}
                () = tokio::time::sleep_until(until) => {}
            }
        }
    }

    async fn ack(&self, delivery: &Delivery) -> Result<()> {
        let seq = seq_of(delivery)?;
        let mut inner = self.lock();
        if inner.pending.remove(&seq).is_some() {
            inner.append(&Record::Ack { seq })?;
            inner.acked_in_log += 1;
            if inner.acked_in_log >= COMPACT_AFTER {
                self.compact(&mut inner)?;
            }
        }
        Ok(())
    }

    async fn nack(&self, delivery: &Delivery, delay: Duration) -> Result<()> {
        let seq = seq_of(delivery)?;
        if let Some(m) = self.lock().pending.get_mut(&seq) {
            m.visible_at = Instant::now() + delay;
        }
        self.wake.notify_waiters();
        Ok(())
    }

    async fn extend(&self, delivery: &Delivery) -> Result<()> {
        let seq = seq_of(delivery)?;
        // Another worker can have the message by now. Then it is not ours any more.
        if let Some(m) = self.lock().pending.get_mut(&seq)
            && m.attempts == delivery.attempt
        {
            m.visible_at = Instant::now() + self.visibility;
        }
        Ok(())
    }

    fn redelivery(&self) -> Duration {
        self.visibility
    }

    async fn depth(&self) -> Result<u64> {
        Ok(self.lock().pending.len() as u64)
    }
}
