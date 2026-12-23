//! The engine: one object that owns the slots and the loaded policy and tree.
//! All workers are methods on it. Each method does one bounded pass, so a
//! scheduler (or a test) decides when they run.

use crate::actor::Actor;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use ygg_core::card::{CardRecord, CardStatus, Pointer};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::policy::{POLICY_FILES, Policy, default_file};
use ygg_core::ports::{
    Applied, AuditEntry, Clock, Decider, Embedder, Forge, Notice, Notifier, PrKind, Queue, Store,
    Usage, Writer,
};
use ygg_core::repo::{CardsFile, FileChange, node_bytes, parse_node};
use ygg_core::scan::Scanner;
use ygg_core::tree::{MARKER_FILE, NodeMeta, RepoPath, Tree, classify, config_file, node_file};
use ygg_core::{Error, Result};

/// One AI reviewer: a named pair of models that approves changes.
#[derive(Clone)]
pub struct Reviewer {
    /// Name used in `levels.yaml`, for example `main` or `judge`.
    pub name: String,
    /// Vendor label. Reviewers of one level should come from different vendors.
    pub vendor: String,
    /// The model that verifies and reviews.
    pub writer: Arc<dyn Writer>,
}

/// The model slots.
#[derive(Clone)]
pub struct Models {
    /// Decision model for choices: tree walk, level, relevance.
    pub decider: Arc<dyn Decider>,
    /// Decision model for the confidential filter. Must be self-hosted:
    /// it reads raw text before any filter has passed.
    pub confidential: Arc<dyn Decider>,
    /// Writer for extraction, comparison and summaries.
    pub writer: Arc<dyn Writer>,
    /// Embedding model.
    pub embedder: Arc<dyn Embedder>,
    /// AI reviewers by name.
    pub reviewers: BTreeMap<String, Reviewer>,
    /// The independent auditor for the sample check. `None` turns the check off.
    pub auditor: Option<Reviewer>,
}

impl Models {
    /// Token use of every slot, for the cost view.
    pub fn usage(&self) -> BTreeMap<String, Usage> {
        let mut out = BTreeMap::new();
        out.insert(
            format!("decider:{}", self.decider.id()),
            self.decider.usage(),
        );
        out.insert(
            format!("confidential:{}", self.confidential.id()),
            self.confidential.usage(),
        );
        out.insert(format!("writer:{}", self.writer.id()), self.writer.usage());
        out.insert(
            format!("embedder:{}", self.embedder.id()),
            self.embedder.usage(),
        );
        for r in self.reviewers.values().chain(self.auditor.iter()) {
            out.insert(
                format!("reviewer:{}:{}", r.name, r.writer.id()),
                r.writer.usage(),
            );
        }
        out
    }
}

/// The policy and the tree of the main branch, as loaded.
pub struct Loaded {
    /// The policy files.
    pub policy: Policy,
    /// The compiled rule checks.
    pub scanner: Scanner,
    /// The tree index.
    pub tree: Tree,
    /// The commit of the main branch this was loaded from.
    pub head: String,
}

/// What a pass over changed files did.
#[derive(Debug, Default)]
pub struct ApplyReport {
    /// Cards whose content the store does not have.
    pub missing: Vec<CardId>,
    /// Cards that the main branch does not name any more.
    pub removed: Vec<CardId>,
    /// Pointers that were applied.
    pub applied: usize,
}

/// The engine.
pub struct Engine {
    /// Content store.
    pub store: Arc<dyn Store>,
    /// Event queue.
    pub queue: Arc<dyn Queue>,
    /// Git forge.
    pub forge: Arc<dyn Forge>,
    /// Model slots.
    pub models: Models,
    /// Where notices go.
    pub notifier: Arc<dyn Notifier>,
    /// Time source.
    pub clock: Arc<dyn Clock>,
    /// Name of this process, for leases.
    pub instance: String,
    /// What the models cost, when the operator says it.
    pub prices: crate::cost::Prices,
    pub(crate) meter: tokio::sync::Mutex<crate::cost::Meter>,
    loaded: RwLock<Arc<Loaded>>,
    /// When an event last went through the pipeline of this process, in
    /// milliseconds since 1970. 0: not yet.
    pub(crate) last_event_ok: AtomicI64,
    /// Pull requests with a branch name of ours that were not on record in
    /// the last pass of the merge bot.
    pub(crate) unknown: Mutex<BTreeSet<String>>,
    /// Pull requests with events that are not on record yet, and since when
    /// the merge bot of this process waits for them.
    pub(crate) recording: Mutex<BTreeMap<String, DateTime<Utc>>>,
}

/// Key-value namespaces in the store.
pub(crate) mod ns {
    pub const FLAGS: &str = "flags";
    pub const SYNC: &str = "sync";
    pub const BLOB: &str = "blob";
    pub const TRUST: &str = "trust";
    pub const STRICT: &str = "strict";
    pub const OTR: &str = "otr";
    pub const CLEARED: &str = "cleared";
    pub const CONFLICT: &str = "idx.conflict";
    pub const QUARANTINED: &str = "idx.quarantined";
    pub const PROPOSED: &str = "idx.proposed";
    pub const NAMED: &str = "idx.named";
    pub const DIRTY: &str = "dirty";
    pub const STATS: &str = "stats";
    pub const FLAGGED: &str = "flagged";
    pub const INJECTION: &str = "injection";
    pub const FAILURES: &str = "failures";
    pub const ASKED: &str = "asked";
    pub const AGAIN: &str = "again";
    pub const VOTES: &str = "votes";
    pub const OTR_ASKED: &str = "otr.asked";
    pub const OTR_TODO: &str = "otr.todo";
    pub const IDEA: &str = "idea";
    pub const WAITS: &str = "waits";
    pub const QUARANTINE: &str = "quarantine";
    pub const ENDED: &str = "quarantine.ended";
    pub const RETURNED: &str = "returned";
}

/// Key-value namespace in the store where connector runners keep the state
/// of each connector, by name. [`Engine::health`] shows it.
pub const CONNECTOR_STATE: &str = "connector.state";

/// The default top level of a new tree. Organizations replace it.
pub fn default_seed() -> Vec<NodeMeta> {
    [
        (
            "business",
            "Business",
            "Strategy, market, each customer and partner, sales, marketing, vendor choice and deals.",
        ),
        (
            "product",
            "Product",
            "What we build: roadmap, each feature, user experience, design, pricing, plans and launch dates.",
        ),
        (
            "engineering",
            "Engineering",
            "How we build and run it: code and API design, each service and database, architecture, infrastructure, deploy and test rules, performance and timeout settings, queue use, incident and outage follow-up, tools.",
        ),
        (
            "people",
            "People",
            "How we work: hiring, each team and role, organization, working rules, meeting rules, remote work and offices.",
        ),
        (
            "finance",
            "Finance",
            "Budget, spending, cost, each invoice and contract, purchasing, payroll, tax and reporting.",
        ),
        (
            "legal",
            "Legal",
            "Compliance, each policy and license, privacy, data protection, security rules and audit duties.",
        ),
    ]
    .into_iter()
    .map(|(id, title, summary)| NodeMeta {
        id: NodeId::parse(id).expect("valid id"),
        parent: None,
        title: title.into(),
        summary: summary.into(),
        owner: None,
        fixed: true,
    })
    .collect()
}

/// The namespace with the cards that name this one.
fn names_of(card: &CardId) -> String {
    format!("{}:{card}", ns::NAMED)
}

impl Engine {
    /// Make an engine. Call [`Engine::start`] before use.
    pub fn new(
        store: Arc<dyn Store>,
        queue: Arc<dyn Queue>,
        forge: Arc<dyn Forge>,
        models: Models,
        notifier: Arc<dyn Notifier>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let policy = Policy::defaults();
        let scanner = Scanner::new(&policy.filters).expect("built-in filters compile");
        Self {
            store,
            queue,
            forge,
            models,
            notifier,
            clock,
            instance: format!("ygg-{}", uuid::Uuid::new_v4().simple()),
            prices: Default::default(),
            meter: Default::default(),
            loaded: RwLock::new(Arc::new(Loaded {
                policy,
                scanner,
                tree: Tree::default(),
                head: String::new(),
            })),
            last_event_ok: AtomicI64::new(0),
            unknown: Mutex::default(),
            recording: Mutex::default(),
        }
    }

    /// The loaded policy and tree.
    pub fn loaded(&self) -> Arc<Loaded> {
        self.loaded
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The current time.
    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    /// Make the first commit of an empty tree repository: the marker file,
    /// the default policy files and the fixed top-level nodes.
    pub async fn init_repo(&self, organization: &str, nodes: Vec<NodeMeta>) -> Result<String> {
        self.init_repo_with(organization, nodes, &BTreeMap::new())
            .await
    }

    /// Like [`Engine::init_repo`], with the organization's own text for some
    /// policy files (`levels`, `filters`, `settings`, `connectors`).
    pub async fn init_repo_with(
        &self,
        organization: &str,
        nodes: Vec<NodeMeta>,
        policy: &BTreeMap<String, String>,
    ) -> Result<String> {
        if self.forge.head().await?.is_some() {
            return Err(Error::Conflict("the tree repository is not empty".into()));
        }
        if let Some(unknown) = policy.keys().find(|k| !POLICY_FILES.contains(&k.as_str())) {
            return Err(Error::invalid(format!("unknown policy file {unknown:?}")));
        }
        let tree = Tree::build(nodes.clone())?;
        let checked = Policy::load(|name| policy.get(name).cloned())?;
        for name in checked.levels.ai_reviewers() {
            if !self.models.reviewers.contains_key(&name) {
                return Err(Error::invalid(format!(
                    "the levels name the reviewer ai:{name}, but this deployment does not configure it"
                )));
            }
        }
        let summary_max = checked.settings.tree.summary_max_tokens;
        let marker =
            serde_yaml_ng::to_string(&json!({ "format": 1, "organization": organization }))
                .map_err(|e| Error::internal(format!("marker: {e}")))?;
        let mut files = vec![FileChange {
            path: MARKER_FILE.into(),
            content: Some(marker.into_bytes()),
        }];
        for name in POLICY_FILES {
            let text = policy
                .get(name)
                .map(String::as_str)
                .unwrap_or_else(|| default_file(name).expect("known policy file"));
            files.push(FileChange {
                path: config_file(name),
                content: Some(text.as_bytes().to_vec()),
            });
        }
        for node in nodes {
            let node = node.normalized(summary_max)?;
            let top = tree.top_of(&node.id).cloned().expect("node is in the tree");
            files.push(FileChange {
                path: node_file(&top, &node.id),
                content: Some(node_bytes(&node)),
            });
        }
        let commit = self
            .forge
            .init(files, "Initialize the Yggdrasil tree")
            .await?;
        self.audit(
            "system",
            "init",
            &commit,
            json!({ "organization": organization }),
        )
        .await;
        self.sync().await?;
        Ok(commit)
    }

    /// Load the policy and the tree. Brings the store in line with the main
    /// branch when they differ.
    pub async fn start(&self) -> Result<()> {
        let head =
            self.forge.head().await?.ok_or_else(|| {
                Error::invalid("the tree repository is empty; initialize it first")
            })?;
        if self.synced().await?.as_deref() == Some(head.as_str()) {
            self.reload(&head, true).await
        } else {
            self.sync().await.map(|_| ())
        }
    }

    /// The commit of the main branch that the store was last in line with.
    /// `None` for a store that has seen no tree yet.
    pub async fn synced(&self) -> Result<Option<String>> {
        let commit = self.store.kv_get(ns::SYNC, "main").await?;
        Ok(commit.and_then(|v| v.as_str().map(str::to_string)))
    }

    /// Load the commit that the store was last brought in line with, when this
    /// process has another one. True when it loaded something.
    ///
    /// Several processes can share one store. Only the one that runs the merge
    /// bot sees each merge. The others call this from time to time, so that new
    /// tree nodes and new policy reach them. It is one small read when nothing
    /// changed.
    pub async fn refresh(&self) -> Result<bool> {
        let Some(commit) = self.synced().await? else {
            return Ok(false);
        };
        if commit == self.loaded().head {
            return Ok(false);
        }
        self.reload(&commit, true).await?;
        tracing::info!(head = %commit, "loaded the tree and the policy that another process merged");
        Ok(true)
    }

    /// Give back the leases of the passes ([`Engine::run_review`],
    /// [`Engine::run_upkeep`]), so that the next process does not wait until
    /// they run out. Call it when no pass runs any more. A lease that another
    /// process holds stays as it is.
    pub async fn release_leases(&self) {
        for name in ["review", "upkeep"] {
            // The holder renews its lease for no time at all.
            if let Err(e) = self
                .store
                .try_lease(name, &self.instance, Duration::ZERO)
                .await
            {
                tracing::warn!(error = %e, lease = name, "cannot give back a lease");
            }
        }
    }

    /// Bring the store in line with the main branch: apply every file whose
    /// blob changed since the last call. Safe to run at any time.
    pub async fn sync(&self) -> Result<ApplyReport> {
        // Another process can have brought in a policy that this one does not
        // have yet. Its files do not count as changed any more.
        let behind = self.synced().await?.as_deref() != Some(self.loaded().head.as_str());
        let head = self
            .forge
            .head()
            .await?
            .ok_or_else(|| Error::invalid("the tree repository is empty"))?;
        let files: BTreeMap<String, String> = self.forge.list(&head).await?.into_iter().collect();
        let known: BTreeMap<String, String> = self
            .store
            .kv_list(ns::BLOB)
            .await?
            .into_iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (k, s.to_string())))
            .collect();
        let mut paths: BTreeSet<String> = files
            .iter()
            .filter(|(p, b)| known.get(*p) != Some(*b))
            .map(|(p, _)| p.clone())
            .collect();
        let removed: Vec<String> = known
            .keys()
            .filter(|p| !files.contains_key(*p))
            .cloned()
            .collect();
        paths.extend(removed.iter().cloned());
        let report = self
            .apply_paths(&head, &paths.iter().cloned().collect::<Vec<_>>())
            .await?;
        for p in &paths {
            match files.get(p) {
                Some(blob) => self.store.kv_put(ns::BLOB, p, json!(blob)).await?,
                None => self.store.kv_delete(ns::BLOB, p).await?,
            }
        }
        self.store.kv_put(ns::SYNC, "main", json!(head)).await?;
        if behind {
            self.reload(&head, true).await?;
        }
        if !paths.is_empty() {
            tracing::info!(head = %head, files = paths.len(), applied = report.applied, "synced the store with the main branch");
        }
        Ok(report)
    }

    /// Apply files of a commit to the store: nodes, pointers and policy.
    pub(crate) async fn apply_paths(&self, commit: &str, paths: &[String]) -> Result<ApplyReport> {
        let mut report = ApplyReport::default();
        let mut policy_changed = false;
        let mut files = Vec::new();
        // Nodes first, so that every node exists before its cards arrive.
        let mut ordered: Vec<&String> = paths.iter().collect();
        ordered.sort_by_key(|p| !matches!(classify(p), RepoPath::Node { .. }));
        for path in ordered {
            let content = self.forge.read(commit, path).await?;
            match classify(path) {
                RepoPath::Node { id, .. } => match content {
                    Some(bytes) => {
                        let node = parse_node(&bytes)?;
                        if let Some(parent) = &node.parent {
                            self.mark_dirty(parent).await;
                        }
                        self.store.put_node(&node).await?;
                    }
                    None => self.store.remove_node(&id).await?,
                },
                RepoPath::Cards { id, .. } => {
                    let file = CardsFile::parse(&content.unwrap_or_default())?;
                    let before = self.store.cards_in_node(&id).await?;
                    for pointer in file.iter() {
                        let old = before.iter().find(|c| c.content.id == pointer.id);
                        let returns = self.returns(old, pointer).await?;
                        match self.store.apply_pointer(&id, pointer).await? {
                            Applied::Done => {
                                report.applied += 1;
                                self.index_pointer(&id, pointer).await?;
                                if returns {
                                    self.compare_later(&pointer.id).await?;
                                }
                            }
                            Applied::MissingContent => report.missing.push(pointer.id.clone()),
                        }
                    }
                    self.mark_dirty(&id).await;
                    files.push((id, file));
                }
                RepoPath::Config(_) => policy_changed = true,
                RepoPath::Marker | RepoPath::Unknown => {}
            }
        }
        // Every card has its new place now. What still is in a node that does
        // not name it was taken out of the main branch.
        for (node, file) in &files {
            for card in self.store.cards_in_node(node).await? {
                let id = card.content.id;
                if file.get(&id).is_none() && !report.missing.contains(&id) {
                    self.store.remove_card(&id, self.now()).await?;
                    for index in [ns::CONFLICT, ns::QUARANTINED, ns::PROPOSED] {
                        self.store.kv_delete(index, id.as_str()).await?;
                    }
                    report.removed.push(id);
                }
            }
        }
        if !report.removed.is_empty() {
            let hours = self.loaded().policy.settings.retention.staged_gc_hours;
            let ids = &report.removed;
            tracing::warn!(cards = ?ids, "cards left the main branch without a deletion");
            self.audit("system", "cards.removed", commit, json!({ "cards": ids }))
                .await;
            self.notifier
                .notify(Notice {
                    kind: "cards_removed".into(),
                    to: "admin".into(),
                    title: format!(
                        "{} cards left the main branch without a deletion. Their text is deleted in {hours} hours, unless they come back",
                        ids.len()
                    ),
                    detail: json!({ "commit": commit, "cards": ids }),
                })
                .await;
        }
        if !report.missing.is_empty() {
            let ids: Vec<&str> = report.missing.iter().map(CardId::as_str).collect();
            tracing::error!(cards = ?ids, "pointers on the main branch have no content in the store");
            self.audit(
                "system",
                "error.missing_content",
                commit,
                json!({ "cards": ids }),
            )
            .await;
            self.notifier
                .notify(Notice {
                    kind: "missing_content".into(),
                    to: "admin".into(),
                    title: format!(
                        "{} cards on the main branch have no content in the store",
                        ids.len()
                    ),
                    detail: json!({ "commit": commit, "cards": ids }),
                })
                .await;
        }
        self.reload(commit, policy_changed).await?;
        Ok(report)
    }

    /// Does this pointer make a card count that did not count before? Then
    /// nobody compared it with the cards that count now. That is also so for a
    /// new card that the pipeline did not bring: an owner released it from a
    /// hold, or a person put the pointer there.
    async fn returns(&self, old: Option<&CardRecord>, new: &Pointer) -> Result<bool> {
        if !new.counts() {
            return Ok(false);
        }
        if let Some(old) = old {
            return Ok(!old.pointer.counts());
        }
        if let Some(moved) = self.store.get_card(&new.id).await? {
            return Ok(!moved.pointer.counts());
        }
        let version = self.store.get_version(&new.hash).await?;
        let from = match version.and_then(|v| v.pr) {
            Some(pr) => self.store.get_pr(&pr).await?,
            None => None,
        };
        Ok(from.is_none_or(|r| r.kind != PrKind::Ingest))
    }

    /// Keep small indexes of cards that need attention.
    async fn index_pointer(&self, node: &NodeId, p: &Pointer) -> Result<()> {
        let live = !p.deleted;
        self.set_index(
            live && p.status == CardStatus::Conflict,
            ns::CONFLICT,
            &p.id,
            json!(node),
        )
        .await?;
        let quarantined = live && p.status == CardStatus::Quarantined;
        if quarantined {
            // It is hidden already, unless a person did this in the forge.
            self.store.set_hidden(&p.id, true).await?;
        } else if live
            && self
                .store
                .kv_get(ns::QUARANTINED, p.id.as_str())
                .await?
                .is_some()
        {
            // The card left quarantine through a merged pull request: show it again.
            self.store.set_hidden(&p.id, false).await?;
        }
        self.set_index(quarantined, ns::QUARANTINED, &p.id, json!(node))
            .await?;
        let proposed = live && p.status == CardStatus::Proposed && p.review_by.is_some();
        self.set_index(proposed, ns::PROPOSED, &p.id, json!(p.review_by))
            .await?;
        // A card does not know which other cards only name it.
        for other in p.see_also.iter().filter(|_| live) {
            self.store
                .kv_put(&names_of(other), p.id.as_str(), json!(true))
                .await?;
        }
        Ok(())
    }

    /// Cards that name this one with `see_also`. Some can have stopped that.
    pub(crate) async fn named_by(&self, card: &CardId) -> Result<Vec<CardId>> {
        let names = self.store.kv_list(&names_of(card)).await?;
        Ok(names
            .iter()
            .filter_map(|(id, _)| CardId::parse(id).ok())
            .collect())
    }

    async fn set_index(&self, on: bool, space: &str, id: &CardId, value: Value) -> Result<()> {
        if on {
            self.store.kv_put(space, id.as_str(), value).await
        } else {
            self.store.kv_delete(space, id.as_str()).await
        }
    }

    /// Count a change below a node, so that its summary gets refreshed.
    async fn mark_dirty(&self, node: &NodeId) {
        let n = self
            .store
            .kv_get(ns::DIRTY, node.as_str())
            .await
            .ok()
            .flatten()
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let _ = self
            .store
            .kv_put(ns::DIRTY, node.as_str(), json!(n + 1))
            .await;
    }

    /// The summaries of a node and of all nodes above it can tell about a card
    /// that is deleted now. The next upkeep writes them again.
    pub(crate) async fn renew_summaries(&self, node: &NodeId) -> Result<()> {
        for above in self.loaded().tree.path(node) {
            self.store
                .kv_put(ns::DIRTY, above.id.as_str(), json!(u32::MAX))
                .await?;
        }
        Ok(())
    }

    /// Rebuild the loaded tree from the store. Reads the policy from the
    /// forge when `policy` is true.
    pub(crate) async fn reload(&self, commit: &str, policy: bool) -> Result<()> {
        let tree = Tree::build(self.store.nodes().await?)?;
        let old = self.loaded();
        let (policy, scanner) = if policy || old.head.is_empty() {
            let mut texts = BTreeMap::new();
            for name in POLICY_FILES {
                if let Some(bytes) = self.forge.read(commit, &config_file(name)).await? {
                    texts.insert(name, String::from_utf8_lossy(&bytes).into_owned());
                }
            }
            match Policy::load(|n| texts.get(n).cloned()) {
                Ok(p) => {
                    let s = Scanner::new(&p.filters)?;
                    (p, s)
                }
                Err(e) => {
                    // A broken policy on the main branch must not stop the system.
                    // Keep the last good policy and tell the admins.
                    tracing::error!(error = %e, "the policy on the main branch is not valid; keeping the last good policy");
                    self.audit(
                        "system",
                        "error.policy",
                        commit,
                        json!({ "error": e.to_string() }),
                    )
                    .await;
                    (old.policy.clone(), old.scanner.clone())
                }
            }
        } else {
            (old.policy.clone(), old.scanner.clone())
        };
        *self.loaded.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(Loaded {
            policy,
            scanner,
            tree,
            head: commit.to_string(),
        });
        Ok(())
    }

    /// Write one line to the audit log. A failure is logged, never raised:
    /// the audit log must not stop the work it records.
    pub async fn audit(&self, actor: &str, action: &str, target: &str, detail: Value) {
        let entry = AuditEntry {
            id: uuid::Uuid::now_v7().to_string(),
            at: self.now(),
            actor: actor.to_string(),
            action: action.to_string(),
            target: target.to_string(),
            detail,
        };
        if let Err(e) = self.store.audit(entry).await {
            tracing::error!(error = %e, action, "cannot write the audit log");
        }
    }

    /// Record an error of a worker in the audit log.
    pub(crate) async fn note_error(&self, context: &str, target: &str, err: &Error) {
        tracing::warn!(context, target, error = %err, "worker error");
        self.audit(
            "system",
            &format!("error.{context}"),
            target,
            json!({ "error": err.to_string(), "code": err.code() }),
        )
        .await;
    }

    /// Read a switch (for example the emergency stop).
    pub async fn flag(&self, name: &str) -> Result<bool> {
        let value = self.store.kv_get(ns::FLAGS, name).await?;
        Ok(value == Some(Value::Bool(true)))
    }

    /// Trust score of a source system: 1.0 = no failed checks so far.
    pub async fn trust(&self, source: &str) -> f32 {
        self.store
            .kv_get(ns::TRUST, source)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.get("score").and_then(Value::as_f64))
            .map_or(1.0, |s| s as f32)
    }

    /// Move the trust score of a source system after a check.
    pub(crate) async fn record_trust(&self, source: &str, good: bool) {
        let old = self.trust(source).await;
        let score = 0.9 * old + if good { 0.1 } else { 0.0 };
        let _ = self
            .store
            .kv_put(
                ns::TRUST,
                source,
                json!({ "score": score, "at": self.now() }),
            )
            .await;
    }

    /// True while a branch is under the stricter level after a failed audit.
    pub(crate) async fn is_strict(&self, top: &NodeId) -> bool {
        self.store
            .kv_get(ns::STRICT, top.as_str())
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_value::<DateTime<Utc>>(v).ok())
            .is_some_and(|until| until > self.now())
    }

    /// Add to a named statistic.
    pub(crate) async fn bump(&self, stat: &str, by: u64) {
        let n = self
            .store
            .kv_get(ns::STATS, stat)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let _ = self.store.kv_put(ns::STATS, stat, json!(n + by)).await;
    }

    /// Check that the actor can do admin work, or owns the item.
    pub(crate) fn owner_or_admin(actor: &Actor, owner: &str) -> Result<()> {
        if actor.is_admin() || actor.id == owner || actor.groups.contains(owner) {
            Ok(())
        } else {
            Err(Error::Denied(format!(
                "only the owner ({owner}) or an admin can do this"
            )))
        }
    }
}
