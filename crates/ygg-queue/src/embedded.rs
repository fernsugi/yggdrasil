//! A durable queue in one process: an append-only log file plus an index in
//! RAM. It needs no server. For tests, dev mode and small single-node setups.
//!
//! Every publish and every acknowledgement is one line in the log. After a
//! crash the log is replayed: every message without an acknowledgement is
//! delivered again. A message is never lost, and it can arrive twice.
//!
//! The messages are raw texts, so the log does not keep them for long: it is
//! emptied when nothing waits, at every start, and after 1,000 acknowledged
//! messages. A restart also forgets the duplicate-check ids of the messages that
//! are done. That is no problem: the engine knows the events that it has read.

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
const COMPACT_AFTER: usize = 1_000;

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
    /// A write failed, and the file can have a part of a line behind this
    /// length.
    torn: Option<u64>,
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
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        // Replay the log. A line without its line break is the torn tail of a
        // crash: it is cut off, so that no new line gets glued to it.
        let bytes = std::fs::read(&path)?;
        let len = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        if len < bytes.len() {
            let dropped_bytes = bytes.len() - len;
            tracing::warn!(dropped_bytes, "queue log: cutting off a torn tail");
            file.set_len(len as u64)?;
        }
        let mut records = Vec::new();
        let mut damaged = false;
        for (i, line) in bytes[..len].split(|b| *b == b'\n').enumerate() {
            if line.trim_ascii().is_empty() {
                continue;
            }
            match serde_json::from_slice(line) {
                Ok(record) => records.push(record),
                Err(e) => {
                    damaged = true;
                    tracing::error!(line = i + 1, error = %e, "queue log: skipping a damaged line");
                }
            }
        }
        let queue = Self::build(Some(file), Some(path), visibility, records);
        {
            let mut inner = queue.lock();
            // A damaged log stays as it is for now: someone can want to repair it.
            if inner.acked_in_log > 0 && !damaged {
                queue.compact(&mut inner)?;
            }
        }
        Ok(queue)
    }

    fn build(
        file: Option<File>,
        path: Option<PathBuf>,
        visibility: Duration,
        records: Vec<Record>,
    ) -> Self {
        let mut inner = Inner {
            file,
            torn: None,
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
        let mut lines = String::new();
        for (seq, m) in &inner.pending {
            lines += &line(&Record::Pub {
                seq: *seq,
                subject: m.subject.clone(),
                payload: B64.encode(&m.payload),
                dedup: m.dedup.clone(),
            })?;
        }
        let tmp = path.with_extension("tmp");
        let _ = std::fs::remove_file(&tmp);
        let mut out = OpenOptions::new().create(true).append(true).open(&tmp)?;
        out.write_all(lines.as_bytes())?;
        out.sync_all()?;
        std::fs::rename(&tmp, path)?;
        // The same open file goes on under the new name.
        inner.file = Some(out);
        inner.torn = None;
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

    /// Write one line, all of it or nothing.
    fn append(&mut self, record: &Record) -> Result<()> {
        let Some(file) = &mut self.file else {
            return Ok(());
        };
        let line = line(record)?;
        if let Some(good) = self.torn {
            file.set_len(good)?;
            self.torn = None;
        }
        let start = file.metadata()?.len();
        let written = file.write_all(line.as_bytes());
        if let Err(e) = written.and_then(|()| file.sync_data()) {
            // For example a full disk. The next line must not get glued to
            // the part that was written.
            self.torn = file.set_len(start).is_err().then_some(start);
            return Err(e.into());
        }
        Ok(())
    }

    /// Nothing waits: empty the log.
    fn clear(&mut self) -> Result<()> {
        if let Some(file) = &mut self.file {
            file.set_len(0)?;
            self.torn = None;
            self.acked_in_log = 0;
            file.sync_data()?;
        }
        Ok(())
    }
}

fn line(record: &Record) -> Result<String> {
    Ok(serde_json::to_string(record)? + "\n")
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
            if dedup_id.is_some_and(|id| inner.dedup.contains(id)) {
                return Ok(());
            }
            let seq = inner.next_seq;
            // First the file. When it fails, the sender tries again with the
            // same id, and that must not count as a repeat.
            inner.append(&Record::Pub {
                seq,
                subject: subject.to_string(),
                payload: B64.encode(payload),
                dedup: dedup_id.map(str::to_string),
            })?;
            inner.next_seq += 1;
            if let Some(id) = dedup_id {
                inner.remember(id);
            }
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
        if !inner.pending.contains_key(&seq) {
            return Ok(());
        }
        // The file first: when it fails, the message is delivered again.
        inner.append(&Record::Ack { seq })?;
        inner.pending.remove(&seq);
        inner.acked_in_log += 1;
        let cleaned = if inner.pending.is_empty() {
            inner.clear()
        } else if inner.acked_in_log >= COMPACT_AFTER {
            self.compact(&mut inner)
        } else {
            Ok(())
        };
        if let Err(e) = cleaned {
            tracing::warn!(error = %e, "queue log: cannot remove the finished messages now");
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

#[cfg(test)]
mod tests {
    use super::*;

    const SOON: Duration = Duration::from_millis(20);

    /// Every write to the log fails, like on a full disk.
    fn break_the_file(q: &EmbeddedQueue) -> File {
        let read_only = File::open(q.path.as_ref().unwrap()).unwrap();
        q.lock().file.replace(read_only).unwrap()
    }

    async fn texts(q: &EmbeddedQueue) -> Vec<String> {
        let got = q.pull(100, Duration::ZERO).await.unwrap();
        got.into_iter()
            .map(|d| String::from_utf8(d.payload).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn a_failed_write_is_not_taken_for_a_repeat() {
        let dir = tempfile::tempdir().unwrap();
        let q = EmbeddedQueue::open(dir.path(), SOON).unwrap();
        q.publish("s", b"one", Some("1")).await.unwrap();
        let good = break_the_file(&q);
        q.publish("s", b"two", Some("2")).await.unwrap_err();
        assert_eq!(q.depth().await.unwrap(), 1, "the sender got an error");

        // The disk has room again. The failed write left half a line.
        let mut file = &good;
        file.write_all(b"{\"t\":\"pub\",\"seq\":2,\"subj").unwrap();
        {
            let mut inner = q.lock();
            assert!(inner.torn.is_some(), "the part could not be cut off");
            inner.file = Some(good);
        }
        q.publish("s", b"two", Some("2")).await.unwrap();
        q.publish("s", b"two", Some("2")).await.unwrap();
        assert_eq!(texts(&q).await, ["one", "two"]);
        drop(q);
        let q = EmbeddedQueue::open(dir.path(), SOON).unwrap();
        assert_eq!(texts(&q).await, ["one", "two"], "both are in the file");
    }

    /// The log was emptied, but the disk did not say so. Then the disk is full.
    #[tokio::test]
    async fn an_emptied_log_gets_no_hole() {
        let dir = tempfile::tempdir().unwrap();
        let q = EmbeddedQueue::open(dir.path(), SOON).unwrap();
        q.publish("s", b"one", None).await.unwrap();
        q.lock().file.as_ref().unwrap().set_len(0).unwrap();
        let good = break_the_file(&q);
        q.publish("s", b"two", None).await.unwrap_err();
        q.lock().file = Some(good);
        q.publish("s", b"two", None).await.unwrap();
        drop(q);
        let q = EmbeddedQueue::open(dir.path(), SOON).unwrap();
        assert_eq!(texts(&q).await, ["two"]);
    }

    #[tokio::test]
    async fn an_acknowledgement_that_is_not_written_gives_the_message_again() {
        let dir = tempfile::tempdir().unwrap();
        let q = EmbeddedQueue::open(dir.path(), SOON).unwrap();
        q.publish("s", b"one", None).await.unwrap();
        let got = q.pull(1, Duration::ZERO).await.unwrap().remove(0);
        let good = break_the_file(&q);
        q.ack(&got).await.unwrap_err();
        q.lock().file = Some(good);
        tokio::time::sleep(SOON * 2).await;
        let again = q.pull(1, Duration::ZERO).await.unwrap().remove(0);
        assert_eq!((again.attempt, again.payload.as_slice()), (2, &b"one"[..]));
        q.ack(&again).await.unwrap();
        assert_eq!(q.depth().await.unwrap(), 0);
    }
}
