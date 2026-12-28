//! Calls that go wrong. [`Slot`] stands in front of the store, the queue and
//! the forge, and [`Faults`] counts the calls.

use super::forge::MemoryForge;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use ygg_core::card::{CardContent, CardRecord, CardVersion, Pointer};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::ports::{
    Applied, AuditEntry, AuditQuery, Delivery, Forge, Hit, Hold, Merged, NewPr, PrInfo, PrRecord,
    Queue, SearchScope, SourceDoc, Store,
};
use ygg_core::repo::FileChange;
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

/// What goes wrong at one call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The process stops right after the call. Only calls that change
    /// something count: a stop before the next change leaves the same behind.
    Stop,
    /// The server does not answer. Nothing happened.
    Down,
    /// The call had its effect, but the answer got lost.
    Lost,
    /// From this call on nothing answers until the pass ends.
    Away,
    /// The process sleeps before the call (its machine is paused). Another
    /// process does all the work. Then the first one goes on.
    Sleep,
}

/// The call that goes wrong.
#[derive(Clone, Copy, Debug)]
pub struct Plan {
    pub fault: Fault,
    /// Its number, from 1.
    pub at: usize,
}

/// Counts the calls of the processes and lets one of them go wrong.
#[derive(Default)]
pub struct Faults {
    pub plan: Mutex<Option<Plan>>,
    /// The calls that can go wrong, as they came.
    pub calls: Mutex<Vec<String>>,
    /// The call that went wrong.
    pub hit: Mutex<Option<String>>,
    pub dead: AtomicBool,
    pub away: AtomicBool,
    /// The process that sleeps, plus one.
    pub asleep: AtomicUsize,
    pub awake: Notify,
    /// A process stopped, or fell asleep.
    pub died: Notify,
    /// The store does not take the record of this event. That is a part of a
    /// story, not trouble.
    pub unrecorded: Mutex<Option<String>>,
}

impl Faults {
    /// Before a call. A process that stopped does nothing any more.
    async fn before(
        &self,
        process: usize,
        name: &str,
        writes: bool,
        args: impl Fn() -> String,
    ) -> Option<Fault> {
        if self.dead.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        while self.asleep.load(Ordering::SeqCst) == process + 1 {
            self.awake.notified().await;
        }
        if self.away.load(Ordering::SeqCst) {
            return Some(Fault::Down);
        }
        let unrecorded = self.unrecorded.lock().unwrap().clone();
        if name == "Store::replace_source"
            && unrecorded.is_some_and(|key| args().contains(&format!("key: {key:?}")))
        {
            return Some(Fault::Down);
        }
        let fault = {
            let mut plan = self.plan.lock().unwrap();
            let now = plan.as_mut()?;
            if !writes && !matches!(now.fault, Fault::Down | Fault::Sleep) {
                return None;
            }
            self.calls.lock().unwrap().push(name.into());
            now.at -= 1;
            if now.at > 0 {
                return None;
            }
            let fault = now.fault;
            *plan = None;
            fault
        };
        let args: String = args().chars().take(160).collect();
        *self.hit.lock().unwrap() = Some(format!("{name}{args}"));
        match fault {
            Fault::Away => {
                self.away.store(true, Ordering::SeqCst);
                Some(Fault::Down)
            }
            Fault::Sleep => {
                self.asleep.store(process + 1, Ordering::SeqCst);
                self.died.notify_one();
                while self.asleep.load(Ordering::SeqCst) == process + 1 {
                    self.awake.notified().await;
                }
                None
            }
            fault => Some(fault),
        }
    }

    /// After a call that had its effect.
    async fn after<T>(&self, fault: Fault) -> Result<T> {
        if fault == Fault::Lost {
            return Err(Error::external("the answer was lost"));
        }
        self.dead.store(true, Ordering::SeqCst);
        self.died.notify_one();
        std::future::pending().await
    }
}

/// A slot of the engine. The test can put another world behind it.
pub struct Slot<T> {
    now: Arc<Mutex<Arc<T>>>,
    faults: Arc<Faults>,
    process: usize,
}

impl<T> Slot<T> {
    pub fn new(faults: &Arc<Faults>, first: T) -> Arc<Self> {
        Arc::new(Self {
            now: Arc::new(Mutex::new(Arc::new(first))),
            faults: faults.clone(),
            process: 0,
        })
    }
    /// The same slot, as another process sees it.
    pub fn of(&self, process: usize) -> Arc<Self> {
        Arc::new(Self {
            now: self.now.clone(),
            faults: self.faults.clone(),
            process,
        })
    }
    pub fn get(&self) -> Arc<T> {
        self.now.lock().unwrap().clone()
    }
    pub fn put(&self, next: T) {
        *self.now.lock().unwrap() = Arc::new(next);
    }
}

/// Every call to a slot goes past the faults. `get` only reads.
macro_rules! faulty {
    (@writes get) => { false };
    (@writes put) => { true };
    ($port:ident for $slot:ident {
        $($kind:ident $name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)*
    } $($rest:tt)*) => {
        #[async_trait]
        impl $port for Slot<$slot> {
            $(async fn $name(&self, $($arg: $ty),*) -> Result<$out> {
                let name = concat!(stringify!($port), "::", stringify!($name));
                let args = || format!("{:?}", ($(&$arg,)*));
                let fault = self.faults.before(self.process, name, faulty!(@writes $kind), args).await;
                if fault == Some(Fault::Down) {
                    return Err(Error::external("no connection"));
                }
                let answer = self.get().$name($($arg),*).await?;
                match fault {
                    Some(fault) => self.faults.after(fault).await,
                    None => Ok(answer),
                }
            })*
            $($rest)*
        }
    };
}

faulty!(Store for MemoryStore {
    put put_version(v: CardVersion) -> ();
    get get_version(hash: &ContentHash) -> Option<CardVersion>;
    put set_version_pr(hash: &ContentHash, pr: Option<&str>) -> ();
    put discard_version(hash: &ContentHash) -> ();
    get staged_before(before: DateTime<Utc>) -> Vec<(ContentHash, Option<String>)>;
    get has_versions() -> bool;
    put forget_vectors() -> ();
    get without_vector(limit: usize) -> Vec<(ContentHash, CardContent)>;
    get count_without_vector() -> u64;
    put set_vector(hash: &ContentHash, vector: Vec<f32>) -> ();
    get count_zero_vectors() -> u64;
    put forget_zero_vectors() -> ();
    put apply_pointer(node: &NodeId, pointer: &Pointer) -> Applied;
    get get_card(id: &CardId) -> Option<CardRecord>;
    get replaced_by(id: &CardId) -> Vec<CardRecord>;
    get get_cards(ids: &[CardId]) -> Vec<CardRecord>;
    get deleted_cards(ids: &[CardId]) -> Vec<CardId>;
    get search_nodes(query: &[f32], nodes: &[NodeId]) -> Vec<Hit>;
    get search_cards(query: &[f32], cards: &[CardId]) -> Vec<Hit>;
    put drop_reads_before(before: DateTime<Utc>) -> u64;
    put drop_old_versions(id: &CardId) -> ();
    put remove_card(id: &CardId, at: DateTime<Utc>) -> ();
    get cards_in_node(node: &NodeId) -> Vec<CardRecord>;
    get card_count() -> u64;
    put set_hidden(id: &CardId, hidden: bool) -> ();
    get search_vector(query: &[f32], k: usize, scope: SearchScope) -> Vec<Hit>;
    get search_text(query: &str, k: usize, also: &[CardId], scope: SearchScope) -> Vec<Hit>;
    put put_source(doc: SourceDoc) -> ();
    put replace_source(doc: SourceDoc, known: Option<&SourceDoc>) -> bool;
    get get_source(key: &str) -> Option<SourceDoc>;
    get find_source_by_hash(hash: &str) -> Option<SourceDoc>;
    put delete_source(key: &str) -> ();
    put put_node(node: &NodeMeta) -> ();
    put remove_node(id: &NodeId) -> ();
    get nodes() -> Vec<NodeMeta>;
    put put_hold(hold: Hold) -> ();
    get get_hold(id: &str) -> Option<Hold>;
    get list_holds() -> Vec<Hold>;
    get hold_ids(owners: Option<&[String]>) -> Vec<String>;
    get holds_about(names: &[String]) -> Vec<Hold>;
    put remove_hold(id: &str) -> ();
    put put_pr(record: &PrRecord) -> ();
    get get_pr(id: &str) -> Option<PrRecord>;
    get list_prs(pending: bool) -> Vec<PrRecord>;
    get prs_about(names: &[String]) -> Vec<PrRecord>;
    get audit_query(query: &AuditQuery) -> Vec<AuditEntry>;
    get kv_get(ns: &str, key: &str) -> Option<serde_json::Value>;
    put kv_put(ns: &str, key: &str, value: serde_json::Value) -> ();
    put kv_delete(ns: &str, key: &str) -> ();
    get kv_list(ns: &str) -> Vec<(String, serde_json::Value)>;
    put incr(key: &str, by: u64, ttl: Duration) -> u64;
    put try_lease(name: &str, holder: &str, ttl: Duration) -> bool;
}
    // The engine never reads its audit log and goes on when it cannot write.
    async fn audit(&self, entry: AuditEntry) -> Result<()> {
        self.get().audit(entry).await
    }
);

faulty!(Queue for EmbeddedQueue {
    put publish(subject: &str, payload: &[u8], dedup_id: Option<&str>) -> ();
    put pull(max: usize, wait: Duration) -> Vec<Delivery>;
    put ack(delivery: &Delivery) -> ();
    put nack(delivery: &Delivery, delay: Duration) -> ();
    put extend(delivery: &Delivery) -> ();
    get depth() -> u64;
}
    fn redelivery(&self) -> Duration {
        self.get().redelivery()
    }
);

faulty!(Forge for MemoryForge {
    get head() -> Option<String>;
    put init(files: Vec<FileChange>, message: &str) -> String;
    get read(rev: &str, path: &str) -> Option<Vec<u8>>;
    get list(rev: &str) -> Vec<(String, String)>;
    put open_pr(new: NewPr) -> PrInfo;
    get find_pr(branch: &str) -> Option<PrInfo>;
    get get_pr(id: &str) -> PrInfo;
    get open_prs() -> Vec<PrInfo>;
    get pr_paths(id: &str) -> Vec<String>;
    put commit_to_pr(id: &str, head: &str, changes: Vec<FileChange>, message: &str) -> String;
    put set_body(id: &str, body: &str) -> ();
    put comment(id: &str, text: &str) -> ();
    put merge(seen: &PrInfo, message: &str) -> Merged;
    put close(id: &str) -> ();
});
