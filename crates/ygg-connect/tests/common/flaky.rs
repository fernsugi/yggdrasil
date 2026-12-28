//! A store and a queue with outages that a test switches on.

use chrono::{DateTime, Utc};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::{Barrier, Notify};
use ygg_core::card::{CardContent, CardRecord, CardVersion, Pointer};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::ports::*;
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

type Rule = Box<dyn FnMut(&str) -> Option<Error> + Send>;

/// One call that stands still until the test lets it go.
#[derive(Default)]
pub struct Stopped {
    came: Notify,
    go: Notify,
}

#[allow(dead_code)]
impl Stopped {
    /// Wait until the call is there.
    pub async fn came(&self) {
        let came = tokio::time::timeout(Duration::from_secs(60), self.came.notified());
        came.await.expect("the call that the test waits for");
    }

    pub fn go(&self) {
        self.go.notify_one();
    }
}

/// Decides which calls fail. The rule sees each call as text: the name and
/// the arguments, for example `kv_put "connector.cursor" "acme-chat" ...`.
/// A published event is `publish <source>:<id>`.
#[derive(Clone, Default)]
pub struct Faults {
    rule: Arc<Mutex<Option<Rule>>>,
    unanswered: Arc<Mutex<Option<&'static str>>>,
    meeting: Arc<Mutex<Option<(&'static str, Arc<Barrier>)>>>,
    stop: Arc<Mutex<Option<(String, Arc<Stopped>)>>>,
}

impl Faults {
    /// Calls that start with this text wait for each other, until there are
    /// `count` of them. So work of several callers happens at one moment.
    #[allow(dead_code)]
    pub fn meet(&self, start: &'static str, count: usize) {
        let meeting = (start, Arc::new(Barrier::new(count)));
        *self.meeting.lock().unwrap() = Some(meeting);
    }

    /// The next call that starts with this text stands still. So a test can do
    /// something else at exactly this moment.
    #[allow(dead_code)]
    pub fn stop_at(&self, start: impl Into<String>) -> Arc<Stopped> {
        let stopped = Arc::new(Stopped::default());
        *self.stop.lock().unwrap() = Some((start.into(), stopped.clone()));
        stopped
    }

    async fn wait(&self, call: &str) {
        let here = |stop: &mut (String, _)| call.starts_with(&stop.0);
        let stopped = self.stop.lock().unwrap().take_if(here);
        if let Some((_, stopped)) = stopped {
            stopped.came.notify_one();
            stopped.go.notified().await;
        }
        let meeting = self.meeting.lock().unwrap().clone();
        if let Some((start, all)) = meeting
            && call.starts_with(start)
        {
            all.wait().await;
        }
    }

    /// Use a rule from now on.
    pub fn set(&self, rule: impl FnMut(&str) -> Option<Error> + Send + 'static) {
        *self.rule() = Some(Box::new(rule));
    }

    /// Every call that starts with this text fails, like after a lost connection.
    pub fn lose(&self, start: &'static str) {
        self.set(move |call| {
            call.starts_with(start)
                .then(|| Error::external("connection lost"))
        });
    }

    /// The next call that starts with this text has its effect, but its answer
    /// gets lost.
    #[allow(dead_code)]
    pub fn lose_answer(&self, start: &'static str) {
        *self.unanswered.lock().unwrap() = Some(start);
    }

    /// Everything works again.
    pub fn clear(&self) {
        *self.rule() = None;
        *self.unanswered.lock().unwrap() = None;
    }

    /// A rule can also panic: the next call finds it as it was.
    fn rule(&self) -> std::sync::MutexGuard<'_, Option<Rule>> {
        self.rule.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn answer(&self, call: &str) -> Result<()> {
        let here = |start: &mut &'static str| call.starts_with(*start);
        match self.unanswered.lock().unwrap().take_if(here) {
            Some(_) => Err(Error::external("the answer was lost")),
            None => Ok(()),
        }
    }

    fn check(&self, call: &str) -> Result<()> {
        self.rule()
            .as_mut()
            .and_then(|r| r(call))
            .map_or(Ok(()), Err)
    }
}

/// The embedded queue behind the faults.
pub struct FlakyQueue {
    pub inner: Arc<EmbeddedQueue>,
    pub faults: Faults,
}

#[async_trait]
impl Queue for FlakyQueue {
    async fn publish(&self, subject: &str, payload: &[u8], dedup_id: Option<&str>) -> Result<()> {
        self.faults
            .check(&format!("publish {}", dedup_id.unwrap_or_default()))?;
        self.inner.publish(subject, payload, dedup_id).await
    }
    async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>> {
        self.inner.pull(max, wait).await
    }
    async fn ack(&self, delivery: &Delivery) -> Result<()> {
        self.inner.ack(delivery).await
    }
    async fn nack(&self, delivery: &Delivery, delay: Duration) -> Result<()> {
        self.inner.nack(delivery, delay).await
    }
    async fn extend(&self, delivery: &Delivery) -> Result<()> {
        self.inner.extend(delivery).await
    }
    fn redelivery(&self) -> Duration {
        self.inner.redelivery()
    }
    async fn depth(&self) -> Result<u64> {
        self.inner.depth().await
    }
}

/// The memory store behind the faults.
pub struct FlakyStore {
    pub inner: Arc<MemoryStore>,
    pub faults: Faults,
}

macro_rules! store {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
        #[async_trait]
        impl Store for FlakyStore {
            $(async fn $name(&self, $($arg: $ty),*) -> Result<$ret> {
                #[allow(unused_mut)]
                let mut call = String::from(stringify!($name));
                $(call.push_str(&format!(" {:?}", $arg));)*
                self.faults.wait(&call).await;
                self.faults.check(&call)?;
                let done = self.inner.$name($($arg),*).await;
                self.faults.answer(&call)?;
                done
            })*
        }
    };
}

store! {
    put_version(v: CardVersion) -> ();
    get_version(hash: &ContentHash) -> Option<CardVersion>;
    set_version_pr(hash: &ContentHash, pr: Option<&str>) -> ();
    discard_version(hash: &ContentHash) -> ();
    drop_old_versions(id: &CardId) -> ();
    staged_before(before: chrono::DateTime<chrono::Utc>) -> Vec<(ContentHash, Option<String>)>;
    has_versions() -> bool;
    forget_vectors() -> ();
    without_vector(limit: usize) -> Vec<(ContentHash, CardContent)>;
    count_without_vector() -> u64;
    set_vector(hash: &ContentHash, vector: Vec<f32>) -> ();
    count_zero_vectors() -> u64;
    forget_zero_vectors() -> ();
    apply_pointer(node: &NodeId, pointer: &Pointer) -> Applied;
    remove_card(id: &CardId, at: chrono::DateTime<chrono::Utc>) -> ();
    get_card(id: &CardId) -> Option<CardRecord>;
    get_cards(ids: &[CardId]) -> Vec<CardRecord>;
    deleted_cards(ids: &[CardId]) -> Vec<CardId>;
    cards_in_node(node: &NodeId) -> Vec<CardRecord>;
    replaced_by(id: &CardId) -> Vec<CardRecord>;
    card_count() -> u64;
    set_hidden(id: &CardId, hidden: bool) -> ();
    search_vector(query: &[f32], k: usize, scope: SearchScope) -> Vec<Hit>;
    search_nodes(query: &[f32], nodes: &[NodeId]) -> Vec<Hit>;
    search_cards(query: &[f32], cards: &[CardId]) -> Vec<Hit>;
    search_text(query: &str, k: usize, also: &[CardId], scope: SearchScope) -> Vec<Hit>;
    put_source(doc: SourceDoc) -> ();
    replace_source(doc: SourceDoc, known: Option<&SourceDoc>) -> bool;
    get_source(key: &str) -> Option<SourceDoc>;
    find_source_by_hash(content_hash: &str) -> Option<SourceDoc>;
    delete_source(key: &str) -> ();
    put_node(node: &NodeMeta) -> ();
    remove_node(id: &NodeId) -> ();
    nodes() -> Vec<NodeMeta>;
    put_hold(hold: Hold) -> ();
    get_hold(id: &str) -> Option<Hold>;
    list_holds() -> Vec<Hold>;
    hold_ids(owners: Option<&[String]>) -> Vec<String>;
    holds_about(names: &[String]) -> Vec<Hold>;
    remove_hold(id: &str) -> ();
    put_pr(record: &PrRecord) -> ();
    get_pr(id: &str) -> Option<PrRecord>;
    list_prs(pending: bool) -> Vec<PrRecord>;
    prs_about(names: &[String]) -> Vec<PrRecord>;
    audit(entry: AuditEntry) -> ();
    audit_query(query: &AuditQuery) -> Vec<AuditEntry>;
    drop_reads_before(before: DateTime<Utc>) -> u64;
    kv_get(ns: &str, key: &str) -> Option<Value>;
    kv_put(ns: &str, key: &str, value: Value) -> ();
    kv_delete(ns: &str, key: &str) -> ();
    kv_list(ns: &str) -> Vec<(String, Value)>;
    incr(key: &str, by: u64, ttl: Duration) -> u64;
    try_lease(name: &str, holder: &str, ttl: Duration) -> bool;
}
