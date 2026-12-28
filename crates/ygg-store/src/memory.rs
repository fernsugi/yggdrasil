//! An in-memory content store with an optional snapshot file.
//!
//! It is for tests and for the zero-setup dev mode. It keeps everything in
//! RAM and searches by scanning, so it does not scale. Use PostgreSQL for
//! real work.

use crate::has_one;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use ygg_core::card::{CardContent, CardRecord, CardVersion, Pointer, VersionState};
use ygg_core::ids::{CardId, ContentHash, NodeId, from_store};
use ygg_core::math::cosine;
use ygg_core::ports::{
    Applied, AuditEntry, AuditQuery, Clock, Hit, Hold, PrRecord, PrState, SearchScope, SourceDoc,
    Store, SystemClock,
};
use ygg_core::text::terms;
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};

const AUDIT_CAP: usize = 200_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Placed {
    pointer: Pointer,
    node: NodeId,
    hidden: bool,
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    versions: BTreeMap<ContentHash, CardVersion>,
    cards: BTreeMap<CardId, Placed>,
    sources: BTreeMap<String, SourceDoc>,
    nodes: BTreeMap<NodeId, NodeMeta>,
    holds: BTreeMap<String, Hold>,
    prs: BTreeMap<String, PrRecord>,
    audit: Vec<AuditEntry>,
    kv: BTreeMap<String, BTreeMap<String, serde_json::Value>>,
    counters: BTreeMap<String, (u64, DateTime<Utc>)>,
    leases: BTreeMap<String, (String, DateTime<Utc>)>,
    /// Word index: term -> hashes of the versions that contain it. Rebuilt on load.
    #[serde(skip)]
    index: HashMap<String, BTreeSet<ContentHash>>,
    #[serde(skip)]
    doc_len: HashMap<ContentHash, usize>,
}

impl State {
    fn index_version(&mut self, v: &CardVersion) {
        let words = terms(&v.content.search_text());
        self.doc_len.insert(v.hash.clone(), words.len());
        for w in words {
            self.index.entry(w).or_default().insert(v.hash.clone());
        }
    }

    fn drop_version(&mut self, hash: &ContentHash) {
        if let Some(v) = self.versions.remove(hash) {
            for w in terms(&v.content.search_text()) {
                if let Some(set) = self.index.get_mut(&w) {
                    set.remove(hash);
                    if set.is_empty() {
                        self.index.remove(&w);
                    }
                }
            }
            self.doc_len.remove(hash);
        }
    }

    /// A merged card with its text. `None` for a deleted card.
    fn record(&self, placed: &Placed) -> Option<CardRecord> {
        let id = &placed.pointer.id;
        let version = self.versions.get(&placed.pointer.hash);
        let text = version.filter(|v| v.content.id == *id);
        (!placed.pointer.deleted).then(|| CardRecord {
            content: text.map_or_else(|| CardContent::missing(id.clone()), |v| v.content.clone()),
            pointer: placed.pointer.clone(),
            node: placed.node.clone(),
            hidden: placed.hidden,
        })
    }

    /// Is this version visible to a search with this scope? Gives the hit fields.
    fn visible(
        &self,
        v: &CardVersion,
        scope: SearchScope,
    ) -> Option<(bool, Option<ygg_core::CardStatus>)> {
        match v.state {
            VersionState::Staged => scope.staged.then_some((true, None)),
            VersionState::Retired => None,
            VersionState::Active => {
                let placed = self.cards.get(&v.content.id)?;
                if placed.pointer.hash != v.hash
                    || placed.pointer.deleted
                    || (placed.hidden && !scope.hidden)
                {
                    return None;
                }
                Some((false, Some(placed.pointer.status)))
            }
        }
    }

    /// Compare these cards with a query, best first.
    fn nearest<'a>(&self, query: &[f32], cards: impl Iterator<Item = &'a Placed>) -> Vec<Hit> {
        let near = |p: &Placed| {
            let v = self.versions.get(&p.pointer.hash)?;
            self.near(query, v, SearchScope::default())
        };
        top_k(cards.filter_map(near).collect(), usize::MAX)
    }

    /// How near a version is to a query. `None` when it is not visible, or when
    /// one of the two has no vector.
    fn near(&self, query: &[f32], v: &CardVersion, scope: SearchScope) -> Option<Hit> {
        if query.is_empty() || v.embedding.is_empty() {
            return None;
        }
        let (staged, status) = self.visible(v, scope)?;
        Some(Hit {
            id: v.content.id.clone(),
            hash: v.hash.clone(),
            score: cosine(query, &v.embedding),
            staged,
            status,
        })
    }
}

/// The in-memory store.
pub struct MemoryStore {
    state: Mutex<State>,
    clock: Arc<dyn Clock>,
    file: Option<PathBuf>,
    /// True when the state has changes that are not in the file. Set and
    /// cleared while `state` is locked, so that no change is missed. A failed
    /// write sets it again.
    dirty: AtomicBool,
    /// Held while the file is written: one writer at a time, and a second
    /// flush returns only when the first one is on disk.
    writing: Mutex<()>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock))
    }
}

impl MemoryStore {
    /// An empty store without a snapshot file.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            state: Mutex::new(State::default()),
            clock,
            file: None,
            dirty: AtomicBool::new(false),
            writing: Mutex::new(()),
        }
    }

    /// Open a store with a snapshot file. Loads the file when it exists.
    pub fn open(file: impl Into<PathBuf>, clock: Arc<dyn Clock>) -> Result<Self> {
        let file = file.into();
        let mut state = State::default();
        if file.exists() {
            let bytes = std::fs::read(&file)?;
            state = from_store(&bytes)
                .map_err(|e| Error::external(format!("snapshot {}: {e}", file.display())))?;
            let versions: Vec<CardVersion> = state.versions.values().cloned().collect();
            for v in &versions {
                state.index_version(v);
            }
            // Only one process uses the file, so whoever held a lease is gone.
            state.leases.clear();
        }
        Ok(Self {
            state: Mutex::new(state),
            clock,
            file: Some(file),
            dirty: AtomicBool::new(false),
            writing: Mutex::new(()),
        })
    }

    /// Write the snapshot file when something changed since the last write.
    /// After a failure the changes still count as not written, so the next
    /// call tries again.
    pub fn flush(&self) -> Result<()> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        let _writing = self
            .writing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let bytes = {
            let state = self.lock();
            if !self.dirty.swap(false, Ordering::SeqCst) {
                return Ok(());
            }
            serde_json::to_vec(&*state)
        };
        let written = bytes
            .map_err(Error::from)
            .and_then(|bytes| write_atomic(file, &bytes));
        if written.is_err() {
            self.dirty.store(true, Ordering::SeqCst);
        }
        written
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write(&self) -> MutexGuard<'_, State> {
        let state = self.lock();
        self.dirty.store(true, Ordering::SeqCst);
        state
    }
}

fn write_atomic(file: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = file.with_extension("tmp");
    {
        // On disk before the rename: a power loss must not leave an empty snapshot.
        let mut out = std::fs::File::create(&tmp)?;
        out.write_all(bytes)?;
        out.sync_all()?;
    }
    std::fs::rename(&tmp, file)?;
    Ok(())
}

fn top_k(mut hits: Vec<Hit>, k: usize) -> Vec<Hit> {
    hits.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.id.cmp(&b.id))
            .then_with(|| a.hash.cmp(&b.hash))
    });
    hits.truncate(k);
    hits
}

fn only_zeros(v: &CardVersion) -> bool {
    !v.embedding.is_empty() && v.embedding.iter().all(|x| *x == 0.0)
}

#[async_trait]
impl Store for MemoryStore {
    async fn put_version(&self, v: CardVersion) -> Result<()> {
        if v.hash != v.content.hash() {
            return Err(Error::invalid("version hash does not match its content"));
        }
        let mut s = self.write();
        let version = match s.versions.get(&v.hash) {
            None => v,
            // The old vector can be of the wrong text.
            Some(old) if old.content != v.content || old.embedding.is_empty() => CardVersion {
                content: v.content,
                embedding: v.embedding,
                ..old.clone()
            },
            Some(_) => return Ok(()),
        };
        s.drop_version(&version.hash);
        s.index_version(&version);
        s.versions.insert(version.hash.clone(), version);
        Ok(())
    }

    async fn get_version(&self, hash: &ContentHash) -> Result<Option<CardVersion>> {
        Ok(self.lock().versions.get(hash).cloned())
    }

    async fn set_version_pr(&self, hash: &ContentHash, pr: Option<&str>) -> Result<()> {
        if let Some(v) = self.write().versions.get_mut(hash)
            && v.state == VersionState::Staged
        {
            v.pr = pr.map(str::to_string);
        }
        Ok(())
    }

    async fn discard_version(&self, hash: &ContentHash) -> Result<()> {
        let mut s = self.write();
        if s.versions
            .get(hash)
            .is_some_and(|v| v.state == VersionState::Staged)
        {
            s.drop_version(hash);
        }
        Ok(())
    }

    async fn drop_old_versions(&self, id: &CardId) -> Result<()> {
        let mut s = self.write();
        let old: Vec<ContentHash> = s
            .versions
            .values()
            .filter(|v| v.state == VersionState::Retired && v.content.id == *id)
            .map(|v| v.hash.clone())
            .collect();
        for hash in old {
            s.drop_version(&hash);
        }
        Ok(())
    }

    async fn staged_before(
        &self,
        before: DateTime<Utc>,
    ) -> Result<Vec<(ContentHash, Option<String>)>> {
        Ok(self
            .lock()
            .versions
            .values()
            .filter(|v| v.state == VersionState::Staged && v.staged_at < before)
            .map(|v| (v.hash.clone(), v.pr.clone()))
            .collect())
    }

    async fn has_versions(&self) -> Result<bool> {
        Ok(!self.lock().versions.is_empty())
    }

    async fn forget_vectors(&self) -> Result<()> {
        for v in self.write().versions.values_mut() {
            v.embedding = Vec::new();
        }
        Ok(())
    }

    async fn without_vector(&self, limit: usize) -> Result<Vec<(ContentHash, CardContent)>> {
        let s = self.lock();
        let without = s.versions.values().filter(|v| v.embedding.is_empty());
        Ok(without
            .take(limit)
            .map(|v| (v.hash.clone(), v.content.clone()))
            .collect())
    }

    async fn count_without_vector(&self) -> Result<u64> {
        let s = self.lock();
        let without = s.versions.values().filter(|v| v.embedding.is_empty());
        Ok(without.count() as u64)
    }

    async fn set_vector(&self, hash: &ContentHash, vector: Vec<f32>) -> Result<()> {
        if let Some(v) = self.write().versions.get_mut(hash)
            && v.embedding.is_empty()
        {
            v.embedding = vector;
        }
        Ok(())
    }

    async fn count_zero_vectors(&self) -> Result<u64> {
        let s = self.lock();
        Ok(s.versions.values().filter(|v| only_zeros(v)).count() as u64)
    }

    async fn forget_zero_vectors(&self) -> Result<()> {
        for v in self.write().versions.values_mut() {
            if only_zeros(v) {
                v.embedding = Vec::new();
            }
        }
        Ok(())
    }

    async fn apply_pointer(&self, node: &NodeId, pointer: &Pointer) -> Result<Applied> {
        let mut s = self.write();
        let hidden = s.cards.get(&pointer.id).is_some_and(|p| p.hidden);
        if pointer.deleted {
            let gone: Vec<ContentHash> = s
                .versions
                .values()
                .filter(|v| v.content.id == pointer.id)
                .map(|v| v.hash.clone())
                .collect();
            for h in gone {
                s.drop_version(&h);
            }
            s.cards.insert(
                pointer.id.clone(),
                Placed {
                    pointer: pointer.clone(),
                    node: node.clone(),
                    hidden,
                },
            );
            return Ok(Applied::Done);
        }
        match s.versions.get(&pointer.hash) {
            None => return Ok(Applied::MissingContent),
            Some(v) if v.content.id != pointer.id => {
                return Err(Error::invalid(format!(
                    "hash {} belongs to card {}, not {}",
                    pointer.hash, v.content.id, pointer.id
                )));
            }
            Some(_) => {}
        }
        if let Some(prev) = s.cards.get(&pointer.id).map(|p| p.pointer.hash.clone())
            && prev != pointer.hash
            && let Some(old) = s.versions.get_mut(&prev)
            // A text of a deleted card can wait for its review again.
            && old.state == VersionState::Active
        {
            old.state = VersionState::Retired;
        }
        let v = s.versions.get_mut(&pointer.hash).expect("checked above");
        v.state = VersionState::Active;
        v.pr = None;
        s.cards.insert(
            pointer.id.clone(),
            Placed {
                pointer: pointer.clone(),
                node: node.clone(),
                hidden,
            },
        );
        Ok(Applied::Done)
    }

    async fn remove_card(&self, id: &CardId, at: DateTime<Utc>) -> Result<()> {
        let mut s = self.write();
        s.cards.remove(id);
        for v in s.versions.values_mut() {
            if &v.content.id == id && v.state != VersionState::Staged {
                v.state = VersionState::Staged;
                v.pr = None;
                v.staged_at = at;
            }
        }
        Ok(())
    }

    async fn get_card(&self, id: &CardId) -> Result<Option<CardRecord>> {
        let s = self.lock();
        Ok(s.cards.get(id).and_then(|placed| s.record(placed)))
    }

    async fn get_cards(&self, ids: &[CardId]) -> Result<Vec<CardRecord>> {
        let s = self.lock();
        let ids: BTreeSet<&CardId> = ids.iter().collect();
        let placed = ids.into_iter().filter_map(|id| s.cards.get(id));
        Ok(placed.filter_map(|p| s.record(p)).collect())
    }

    async fn deleted_cards(&self, ids: &[CardId]) -> Result<Vec<CardId>> {
        let s = self.lock();
        let ids: BTreeSet<&CardId> = ids.iter().collect();
        let deleted = |id: &&CardId| s.cards.get(*id).is_some_and(|p| p.pointer.deleted);
        Ok(ids.into_iter().filter(deleted).cloned().collect())
    }

    async fn cards_in_node(&self, node: &NodeId) -> Result<Vec<CardRecord>> {
        let s = self.lock();
        let here = s.cards.values().filter(|p| p.node == *node);
        Ok(here.filter_map(|p| s.record(p)).collect())
    }

    async fn replaced_by(&self, id: &CardId) -> Result<Vec<CardRecord>> {
        let s = self.lock();
        let by = |p: &&Placed| p.pointer.superseded_by.as_ref() == Some(id);
        let replaced = s.cards.values().filter(by);
        Ok(replaced.filter_map(|p| s.record(p)).collect())
    }

    async fn card_count(&self) -> Result<u64> {
        Ok(self
            .lock()
            .cards
            .values()
            .filter(|p| !p.pointer.deleted)
            .count() as u64)
    }

    async fn set_hidden(&self, id: &CardId, hidden: bool) -> Result<()> {
        match self.write().cards.get_mut(id) {
            Some(p) => {
                p.hidden = hidden;
                Ok(())
            }
            None => Err(Error::not_found(format!("card {id}"))),
        }
    }

    async fn search_vector(&self, query: &[f32], k: usize, scope: SearchScope) -> Result<Vec<Hit>> {
        let s = self.lock();
        let hits = s
            .versions
            .values()
            .filter_map(|v| s.near(query, v, scope))
            .collect();
        Ok(top_k(hits, k))
    }

    async fn search_nodes(&self, query: &[f32], nodes: &[NodeId]) -> Result<Vec<Hit>> {
        let s = self.lock();
        let here = s.cards.values().filter(|p| nodes.contains(&p.node));
        Ok(s.nearest(query, here))
    }

    async fn search_cards(&self, query: &[f32], cards: &[CardId]) -> Result<Vec<Hit>> {
        let s = self.lock();
        let cards: BTreeSet<&CardId> = cards.iter().collect();
        let these = cards.into_iter().filter_map(|id| s.cards.get(id));
        Ok(s.nearest(query, these))
    }

    async fn search_text(
        &self,
        query: &str,
        k: usize,
        also: &[CardId],
        scope: SearchScope,
    ) -> Result<Vec<Hit>> {
        let s = self.lock();
        let given = |(hash, v)| Some((hash, s.visible(v, scope)?));
        let texts: HashMap<&ContentHash, _> = s.versions.iter().filter_map(given).collect();
        let n = texts.len().max(1) as f32;
        let length = |hash: &ContentHash| *s.doc_len.get(hash).unwrap_or(&1);
        let all: usize = texts.keys().map(|hash| length(hash)).sum();
        let avg_len = (all as f32 / n).max(1.0);
        let mut scores: HashMap<&ContentHash, f32> = HashMap::new();
        let mut seen = BTreeSet::new();
        let mut question = 0.0;
        for term in terms(query) {
            if !seen.insert(term.clone()) {
                continue;
            }
            let postings = s.index.get(&term).into_iter().flatten();
            let with: Vec<_> = postings.filter(|hash| texts.contains_key(hash)).collect();
            let df = with.len() as f32;
            // BM25 with one count per document (presence), which is enough for short cards.
            let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
            question += idf;
            for hash in with {
                let len = length(hash) as f32;
                let tf_part = 2.2 / (1.0 + 1.2 * (0.25 + 0.75 * len / avg_len));
                *scores.entry(hash).or_default() += idf * tf_part;
            }
        }
        let hits = scores
            .into_iter()
            .filter_map(|(hash, score)| {
                let v = s.versions.get(hash)?;
                let (staged, status) = *texts.get(hash)?;
                Some(Hit {
                    id: v.content.id.clone(),
                    hash: hash.clone(),
                    score: score / question,
                    staged,
                    status,
                })
            })
            .collect();
        let mut hits = top_k(hits, usize::MAX);
        let mut place = 0;
        hits.retain(|h| {
            place += 1;
            place <= k || (!h.staged && also.contains(&h.id))
        });
        Ok(hits)
    }

    async fn put_source(&self, doc: SourceDoc) -> Result<()> {
        self.write().sources.insert(doc.key.clone(), doc);
        Ok(())
    }

    async fn replace_source(&self, doc: SourceDoc, known: Option<&SourceDoc>) -> Result<bool> {
        let mut inner = self.write();
        let unchanged = inner.sources.get(&doc.key) == known;
        if unchanged {
            inner.sources.insert(doc.key.clone(), doc);
        }
        Ok(unchanged)
    }

    async fn get_source(&self, key: &str) -> Result<Option<SourceDoc>> {
        Ok(self.lock().sources.get(key).cloned())
    }

    async fn find_source_by_hash(&self, content_hash: &str) -> Result<Option<SourceDoc>> {
        Ok(self
            .lock()
            .sources
            .values()
            .find(|d| d.event.is_some() && d.content_hash == content_hash)
            .cloned())
    }

    async fn delete_source(&self, key: &str) -> Result<()> {
        self.write().sources.remove(key);
        Ok(())
    }

    async fn put_node(&self, node: &NodeMeta) -> Result<()> {
        self.write().nodes.insert(node.id.clone(), node.clone());
        Ok(())
    }

    async fn remove_node(&self, id: &NodeId) -> Result<()> {
        self.write().nodes.remove(id);
        Ok(())
    }

    async fn nodes(&self) -> Result<Vec<NodeMeta>> {
        Ok(self.lock().nodes.values().cloned().collect())
    }

    async fn put_hold(&self, hold: Hold) -> Result<()> {
        self.write().holds.insert(hold.id.clone(), hold);
        Ok(())
    }

    async fn get_hold(&self, id: &str) -> Result<Option<Hold>> {
        Ok(self.lock().holds.get(id).cloned())
    }

    async fn list_holds(&self) -> Result<Vec<Hold>> {
        let mut holds: Vec<Hold> = self.lock().holds.values().cloned().collect();
        holds.sort_by(Hold::by_age);
        Ok(holds)
    }

    async fn hold_ids(&self, owners: Option<&[String]>) -> Result<Vec<String>> {
        let s = self.lock();
        let mine = |h: &&Hold| owners.is_none_or(|o| o.contains(&h.owner));
        let mut holds: Vec<&Hold> = s.holds.values().filter(mine).collect();
        holds.sort_by(|a, b| Hold::by_age(a, b));
        Ok(holds.into_iter().map(|h| h.id.clone()).collect())
    }

    async fn holds_about(&self, names: &[String]) -> Result<Vec<Hold>> {
        let s = self.lock();
        let about = s.holds.values().filter(|h| has_one(&h.names(), names));
        let mut holds: Vec<Hold> = about.cloned().collect();
        holds.sort_by(Hold::by_age);
        Ok(holds)
    }

    async fn remove_hold(&self, id: &str) -> Result<()> {
        self.write().holds.remove(id);
        Ok(())
    }

    async fn put_pr(&self, record: &PrRecord) -> Result<()> {
        self.write().prs.insert(record.id.clone(), record.clone());
        Ok(())
    }

    async fn get_pr(&self, id: &str) -> Result<Option<PrRecord>> {
        Ok(self.lock().prs.get(id).cloned())
    }

    async fn list_prs(&self, pending: bool) -> Result<Vec<PrRecord>> {
        let mut prs: Vec<PrRecord> = self
            .lock()
            .prs
            .values()
            .filter(|r| {
                !pending || r.state == PrState::Open || (r.state == PrState::Merged && !r.applied)
            })
            .cloned()
            .collect();
        prs.sort_by(PrRecord::by_age);
        Ok(prs)
    }

    async fn prs_about(&self, names: &[String]) -> Result<Vec<PrRecord>> {
        let s = self.lock();
        let about = s.prs.values().filter(|r| has_one(&r.names(), names));
        let mut prs: Vec<PrRecord> = about.cloned().collect();
        prs.sort_by(PrRecord::by_age);
        Ok(prs)
    }

    async fn audit(&self, entry: AuditEntry) -> Result<()> {
        let mut s = self.write();
        s.audit.push(entry);
        if s.audit.len() > AUDIT_CAP {
            let extra = s.audit.len() - AUDIT_CAP;
            s.audit.drain(..extra);
        }
        Ok(())
    }

    async fn drop_reads_before(&self, before: DateTime<Utc>) -> Result<u64> {
        let old = |e: &AuditEntry| e.at < before && e.action.starts_with("read.");
        // Without a change there is nothing to write to the snapshot.
        let n = self.lock().audit.iter().filter(|e| old(e)).count();
        if n > 0 {
            self.write().audit.retain(|e| !old(e));
        }
        Ok(n as u64)
    }

    async fn audit_query(&self, q: &AuditQuery) -> Result<Vec<AuditEntry>> {
        let s = self.lock();
        Ok(s.audit
            .iter()
            .rev()
            .filter(|e| q.actor.as_ref().is_none_or(|a| &e.actor == a))
            .filter(|e| {
                q.action
                    .as_ref()
                    .is_none_or(|a| e.action.starts_with(a.as_str()))
            })
            .filter(|e| q.target.as_ref().is_none_or(|t| &e.target == t))
            .filter(|e| q.since.is_none_or(|t| e.at >= t))
            .take(q.limit.unwrap_or(100))
            .cloned()
            .collect())
    }

    async fn kv_get(&self, ns: &str, key: &str) -> Result<Option<serde_json::Value>> {
        Ok(self.lock().kv.get(ns).and_then(|m| m.get(key)).cloned())
    }

    async fn kv_put(&self, ns: &str, key: &str, value: serde_json::Value) -> Result<()> {
        self.write()
            .kv
            .entry(ns.to_string())
            .or_default()
            .insert(key.to_string(), value);
        Ok(())
    }

    async fn kv_delete(&self, ns: &str, key: &str) -> Result<()> {
        if let Some(m) = self.write().kv.get_mut(ns) {
            m.remove(key);
        }
        Ok(())
    }

    async fn kv_list(&self, ns: &str) -> Result<Vec<(String, serde_json::Value)>> {
        Ok(self
            .lock()
            .kv
            .get(ns)
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default())
    }

    async fn incr(&self, key: &str, by: u64, ttl: Duration) -> Result<u64> {
        let now = self.clock.now();
        let mut s = self.lock();
        s.counters.retain(|_, (_, expires)| *expires > now);
        let ttl = chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::days(1));
        let entry = s.counters.entry(key.to_string()).or_insert((0, now + ttl));
        entry.0 += by;
        Ok(entry.0)
    }

    async fn try_lease(&self, name: &str, holder: &str, ttl: Duration) -> Result<bool> {
        let now = self.clock.now();
        let until = now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::minutes(1));
        let mut s = self.lock();
        match s.leases.get(name) {
            Some((other, expires)) if other != holder && *expires > now => Ok(false),
            _ => {
                s.leases
                    .insert(name.to_string(), (holder.to_string(), until));
                Ok(true)
            }
        }
    }
}
