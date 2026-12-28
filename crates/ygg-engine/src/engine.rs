//! The engine: one object that owns the slots and the loaded policy and tree.
//! All workers are methods on it. Each method does one bounded pass, so a
//! scheduler (or a test) decides when they run.

use crate::actor::Actor;
use crate::astray::NodeFile;
use crate::checked::Checked;
use crate::keep::{Lease, MAIN};
use crate::off_record::{MERGED_DUPLICATE, REMOVED};
use crate::review::Ended;
use crate::turn::{InTurn, still_ours};
use crate::vectors::VECTORS;
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use ygg_core::card::{CardRecord, CardStatus, DraftStatus, Pointer};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::policy::{POLICY_FILES, Policy, default_file};
use ygg_core::ports::{
    Applied, AuditEntry, Clock, Decider, Embedder, Forge, Notice, Notifier, PrKind, Queue, Store,
    Usage, Writer,
};
use ygg_core::repo::{CardsFile, FileChange, is_file, node_bytes, parse_node};
use ygg_core::scan::Scanner;
use ygg_core::text::counted;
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
    /// The policy files. When one of them is broken on the main branch, these
    /// are the last good ones.
    pub policy: Policy,
    /// False until this process has read a good policy. Until then `policy`
    /// is the built-in one. The organization did not choose that one, so no
    /// event is read and nothing merges with it.
    pub has_policy: bool,
    /// What is wrong with the policy on the main branch, if something is.
    pub policy_error: Option<String>,
    /// The policy files that were read last, each with its blob. `None` when
    /// that is not known.
    pub(crate) policy_files: Option<BTreeMap<String, String>>,
    /// The compiled rule checks.
    pub scanner: Scanner,
    /// The tree index.
    pub tree: Tree,
    /// The nodes that somebody left without their parent, by a merge in the
    /// forge, each with the parent that its file names. They are top-level
    /// nodes in `tree`.
    pub lost: BTreeMap<NodeId, NodeId>,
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
    /// The notes about the events of the cards that were deleted.
    freed: BTreeSet<String>,
}

/// A note about events: something that needs them goes now. Each piece of work
/// has its own note. Another one can be about the same event, and end before.
#[derive(Deserialize, Serialize)]
pub(crate) struct Freed {
    #[serde(skip)]
    id: String,
    events: BTreeSet<String>,
    /// The cards that end with it.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    cards: BTreeSet<CardId>,
    at: DateTime<Utc>,
}

/// The engine.
pub struct Engine {
    /// Content store. It gives a card only while its text fits its hash.
    pub store: Arc<dyn Store>,
    /// The same store without this check, for what needs only the pointers of
    /// cards. Never show or review a text from here.
    pub(crate) unchecked: Arc<dyn Store>,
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
    /// Held while this process follows the main branch, so that an older
    /// state never comes back over a newer one. It has the error of the last
    /// [`Engine::refresh`] that failed.
    following: tokio::sync::Mutex<Option<String>>,
    /// How often [`Engine::refresh`] failed.
    follow_failures: AtomicU64,
    /// Held while this process brings the store in line with the main branch,
    /// or waits for another process that does.
    syncing: tokio::sync::Mutex<()>,
    /// When the models last worked for an event in the pipeline of this
    /// process, in milliseconds since 1970. 0: not yet.
    pub(crate) last_event_ok: AtomicI64,
    /// The same for events that the writer had to read.
    pub(crate) last_read_ok: AtomicI64,
    /// The same for the last pull request of the pipeline that was opened.
    pub(crate) last_open_ok: AtomicI64,
    /// Pull requests with a branch name of ours that were not on record in
    /// the last pass of the merge bot.
    pub(crate) unknown: Mutex<BTreeSet<String>>,
    /// Pull requests with events that are not on record yet, and since when
    /// the merge bot of this process waits for them.
    pub(crate) recording: Mutex<BTreeMap<String, DateTime<Utc>>>,
    /// Pull requests whose review stops with an error, and since when.
    pub(crate) failing: Mutex<BTreeMap<String, DateTime<Utc>>>,
    /// This process stops soon, see [`Engine::stop_soon`].
    pub(crate) stopping: AtomicBool,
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
    /// Holds that their owner discarded: when, by hold id.
    pub const TAKEN_BACK: &str = "taken-back";
    /// The same for each card that was held. It goes when the owner knows that
    /// the main branch has the card all the same.
    pub const REFUSED: &str = "refused";
    pub const CONFLICT: &str = "idx.conflict";
    pub const QUARANTINED: &str = "idx.quarantined";
    pub const PROPOSED: &str = "idx.proposed";
    pub const NAMED: &str = "idx.named";
    pub const DIRTY: &str = "dirty";
    pub const STATS: &str = "stats";
    pub const FLAGGED: &str = "flagged";
    pub const FAILURES: &str = "failures";
    pub const ASKED: &str = "asked";
    pub const AGAIN: &str = "again";
    pub const GONE: &str = "gone";
    pub const VOTES: &str = "votes";
    pub const OTR_ASKED: &str = "otr.asked";
    pub const OTR_TODO: &str = "otr.todo";
    pub const IDEA: &str = "idea";
    pub const WAITS: &str = "waits";
    pub const QUARANTINE: &str = "quarantine";
    pub const ENDED: &str = "quarantine.ended";
    pub const RETURNED: &str = "returned";
    pub const SHOWN: &str = "shown";
    pub const OPENING: &str = "opening";
    pub const REMINDED: &str = "reminded";
    /// Holds that need nothing more than a decision, see `Engine::after_hold`.
    pub const TOLD: &str = "told";
    pub const CHANGED: &str = "changed";
    pub const TURN: &str = "turn";
    pub const REDO: &str = "sync.again";
    pub const FREED: &str = "freed";
    pub const LEFT: &str = "left";
    pub const SAMPLE: &str = "sample";
}

/// A node with at least this count in [`ns::DIRTY`] can tell about a card that
/// is deleted now. Its summary is written again in any case.
pub(crate) const MUST_RENEW: u64 = u32::MAX as u64;

/// How long a sync waits for another server that is at it. A big tree can take
/// some minutes when every file is read again.
const PATIENCE: Duration = Duration::from_secs(600);

/// No process needs longer from its note about [`Freed`] events to the end of
/// that work, or from a held item to the notice about it. So something older is
/// from a process that stopped.
pub(crate) const LONGEST_WORK: TimeDelta = TimeDelta::minutes(10);

/// Key-value namespace in the store where connector runners keep the state
/// of each connector, by name. [`Engine::health`] shows it.
pub const CONNECTOR_STATE: &str = "connector.state";

/// Is a file in the folder where we write the files of its node?
fn in_place(tree: &Tree, path: &str) -> bool {
    NodeFile::of(path).is_some_and(|file| tree.top_of(&file.id) == Some(&file.top))
}

/// Somebody must repair this file in the forge.
fn broken(path: &str, e: &Error) -> Error {
    Error::invalid(format!("{path} on the main branch cannot be read: {e}"))
}

/// One line of the audit log.
pub(crate) fn audit_entry(
    at: DateTime<Utc>,
    actor: &str,
    action: &str,
    target: &str,
    detail: Value,
) -> AuditEntry {
    AuditEntry {
        id: uuid::Uuid::now_v7().to_string(),
        at,
        actor: actor.to_string(),
        action: action.to_string(),
        target: target.to_string(),
        detail,
    }
}

/// The default top level of a new tree. Organizations replace it.
pub fn default_seed() -> Vec<NodeMeta> {
    [
        (
            "business",
            "Business",
            "Strategy, market, each customer and partner, sales, marketing, deals, support and refund terms.",
        ),
        (
            "product",
            "Product",
            "What we build: roadmap, each feature, user experience, design, pricing, plans and launch dates.",
        ),
        (
            "engineering",
            "Engineering",
            "How we build and run it: code and API design, each service and database, architecture, infrastructure, deploy and test rules, performance and timeout settings, queue use, on-call duty, incident and outage follow-up, technical tools and their vendors.",
        ),
        (
            "people",
            "People",
            "How we work together: hiring, each team and role, organization, working hours, meeting rules, remote work and offices.",
        ),
        (
            "finance",
            "Finance",
            "Budget, spending, cost, each invoice and payment and who approves it, purchasing, payroll, tax and reporting.",
        ),
        (
            "legal",
            "Legal",
            "What law and contracts ask of us: compliance, each contract and license, privacy, data protection, security and audit duties.",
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
            store: Arc::new(Checked {
                inner: store.clone(),
                clock: clock.clone(),
                embedder: models.embedder.clone(),
            }),
            unchecked: store,
            queue,
            forge: Arc::new(InTurn(forge)),
            models,
            notifier,
            clock,
            instance: format!("ygg-{}", uuid::Uuid::new_v4().simple()),
            prices: Default::default(),
            meter: Default::default(),
            loaded: RwLock::new(Arc::new(Loaded {
                policy,
                has_policy: false,
                policy_error: None,
                policy_files: None,
                scanner,
                tree: Tree::default(),
                lost: BTreeMap::new(),
                head: String::new(),
            })),
            following: tokio::sync::Mutex::default(),
            follow_failures: AtomicU64::new(0),
            syncing: tokio::sync::Mutex::default(),
            last_event_ok: AtomicI64::new(0),
            last_read_ok: AtomicI64::new(0),
            last_open_ok: AtomicI64::new(0),
            unknown: Mutex::default(),
            recording: Mutex::default(),
            failing: Mutex::default(),
            stopping: AtomicBool::new(false),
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
    /// branch when they differ. When another process is at it, this one starts
    /// with what the store has, and gets the rest later ([`Engine::refresh`]).
    pub async fn start(&self) -> Result<()> {
        let head =
            self.forge.head().await?.ok_or_else(|| {
                Error::invalid("the tree repository is empty; initialize it first")
            })?;
        match self.synced().await? {
            Some(commit) if commit == head => self.reload(&head, None).await,
            Some(_) => {
                let _syncing = self.syncing.lock().await;
                if self.try_sync(false).await?.is_none() {
                    self.refresh().await?;
                }
                Ok(())
            }
            // The store is empty.
            None => self.sync().await.map(|_| ()),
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
        let before = self.follow_failures.load(Ordering::SeqCst);
        let mut failed = self.following.lock().await;
        if self.follow_failures.load(Ordering::SeqCst) != before
            && let Some(e) = &*failed
        {
            // Another call tried it while this one waited. A forge that does
            // not answer would hold up all callers, one after the other.
            return Err(Error::External(e.clone()));
        }
        let done = self.load_newest().await;
        *failed = None;
        if let Err(Error::External(e)) = &done {
            *failed = Some(e.clone());
            self.follow_failures.fetch_add(1, Ordering::SeqCst);
        }
        done
    }

    /// The caller holds `following`.
    async fn load_newest(&self) -> Result<bool> {
        let Some(commit) = self.synced().await? else {
            return Ok(false);
        };
        if commit == self.loaded().head {
            return Ok(false);
        }
        self.reload(&commit, None).await?;
        tracing::info!(head = %commit, "loaded the tree and the policy that another process merged");
        Ok(true)
    }

    /// The newest main branch, for a new change. Take it before you read what
    /// the change is made from. When something else merges after that, the
    /// change starts at an older commit, and the merge bot sees both sides.
    pub(crate) async fn newest_main(&self) -> Result<Arc<Loaded>> {
        self.refresh().await?;
        Ok(self.loaded())
    }

    /// The policy and the tree for a decision that must follow the newest
    /// policy, also when another process merged it. An error when this process
    /// has no good policy.
    pub(crate) async fn with_policy(&self) -> Result<Arc<Loaded>> {
        self.refresh().await?;
        let l = self.loaded();
        if l.has_policy {
            return Ok(l);
        }
        Err(Error::Unavailable(format!(
            "the policy on the main branch cannot be used ({}): somebody must repair it in the forge first",
            l.policy_error.as_deref().unwrap_or("not read yet")
        )))
    }

    /// Give back the leases of the passes ([`Engine::run_review`],
    /// [`Engine::run_upkeep`], [`Engine::sync`]) and of the work on the search
    /// vectors, so that the next process does not wait until they run out. Call
    /// it when no pass runs any more. A lease that another process holds stays
    /// as it is.
    pub async fn release_leases(&self) {
        for name in ["review", "upkeep", MAIN, VECTORS] {
            self.give_back(name).await;
        }
    }

    pub(crate) async fn give_back(&self, lease: &str) {
        // The holder renews its lease for no time at all.
        let ended = self.store.try_lease(lease, &self.instance, Duration::ZERO);
        if let Err(e) = ended.await {
            tracing::warn!(error = %e, lease, "cannot give back a lease");
        }
    }

    /// Bring the store in line with the main branch: apply every file whose
    /// blob changed since the last call. Safe to run at any time.
    ///
    /// Only one server does it at a time, and the others wait for it. A server
    /// that stood still, so that another one took over, ends with an error: its
    /// look at the main branch is the older one.
    pub async fn sync(&self) -> Result<ApplyReport> {
        self.sync_files(false).await
    }

    /// The same with every file of the main branch, also those that did not
    /// change. It repairs a store that does not say the same as Git.
    pub async fn sync_all(&self) -> Result<ApplyReport> {
        self.sync_files(true).await
    }

    async fn sync_files(&self, all: bool) -> Result<ApplyReport> {
        let _syncing = self.syncing.lock().await;
        let start = tokio::time::Instant::now();
        loop {
            if let Some(report) = self.try_sync(all).await? {
                return Ok(report);
            }
            if start.elapsed() > PATIENCE {
                return Err(Error::Conflict(
                    "another server is still busy with the main branch; try again later".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// `None` when another server is at it. The caller holds `syncing`.
    async fn try_sync(&self, all: bool) -> Result<Option<ApplyReport>> {
        let lease = Lease::take_main(self.unchecked.clone(), &self.instance).await?;
        let Some(lease) = lease else {
            return Ok(None);
        };
        let done = {
            let mut failed = self.following.lock().await;
            let done = lease.run(Box::pin(self.follow_main(all))).await;
            if done.is_ok() {
                *failed = None;
            }
            done
        };
        let mut noted = Ok(());
        if lease.turn().is_lost().await {
            // The last change of this server can have come too late, and be the
            // older one. Only a look at every file finds that.
            let note = json!(self.now());
            let mark = lease.turn().mark();
            noted = self.unchecked.kv_put(ns::REDO, mark, note).await;
        }
        drop(lease);
        self.give_back(MAIN).await;
        noted?;
        done.map(Some)
    }

    /// Is there work for a sync, although the main branch is the same? Did a
    /// server make a change after its turn ([`Engine::try_sync`]), or did a sync
    /// stop before its end?
    pub(crate) async fn must_sync(&self) -> Result<bool> {
        for notes in [ns::REDO, ns::FREED] {
            if !self.store.kv_list(notes).await?.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn follow_main(&self, all: bool) -> Result<ApplyReport> {
        let late = self.store.kv_list(ns::REDO).await?;
        let all = all || !late.is_empty();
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
        let removed = known.keys().filter(|p| !files.contains_key(*p));
        // The files to read, and if they changed.
        let mut paths: BTreeMap<&str, bool> = files
            .iter()
            .map(|(p, b)| (p.as_str(), known.get(p) != Some(b)))
            .filter(|(_, changed)| all || *changed)
            .chain(removed.map(|p| (p.as_str(), true)))
            .collect();
        // Somebody can move or copy the folder of a node by hand. Then only all
        // files of this node together say what is there.
        let about = |p: &str| NodeFile::of(p).map(|f| (f.cards, f.id));
        let changed: BTreeSet<_> = paths.keys().filter_map(|p| about(p)).collect();
        for path in files.keys() {
            if about(path).is_some_and(|node| changed.contains(&node)) {
                paths.entry(path).or_insert(false);
            }
        }
        // Read as an empty file, it would take the cards out of the store.
        let ours = |p: &str| matches!(classify(p), RepoPath::Node { .. } | RepoPath::Cards { .. });
        let link = paths.keys().find(|p| {
            let id = files.get(**p);
            id.is_some_and(|id| !is_file(id)) && ours(p)
        });
        if let Some(path) = link {
            return Err(Error::invalid(format!(
                "{path} on the main branch is a link or something else without a text: put the file back"
            )));
        }
        let report = Box::pin(self.apply_paths(&head, &paths)).await?;
        for p in paths
            .iter()
            .filter(|(_, changed)| **changed)
            .map(|(p, _)| *p)
        {
            match files.get(p) {
                Some(blob) => self.store.kv_put(ns::BLOB, p, json!(blob)).await?,
                None => self.store.kv_delete(ns::BLOB, p).await?,
            }
        }
        self.store.kv_put(ns::SYNC, "main", json!(head)).await?;
        // Another process can have noted new policy files that this one never
        // read. So the notes about files do not tell if its policy is new.
        let config = |p: &str| matches!(classify(p), RepoPath::Config(_));
        let policy = files.iter().filter(|(p, _)| config(p));
        let policy = policy.map(|(p, b)| (p.clone(), b.clone())).collect();
        self.reload(&head, Some(policy)).await?;
        self.check_places(&head, files.keys()).await?;
        for (key, _) in &late {
            self.store.kv_delete(ns::REDO, key).await?;
        }
        // The events of cards that a sync deleted, and what a stop left here. The
        // merge bot looks at them after its own deletions. But a restored backup
        // can be older than a deletion, and a person can write one by hand.
        let (mut events, mut cards) = (BTreeSet::new(), BTreeSet::new());
        let mut done = Vec::new();
        for (id, note) in self.store.kv_list(ns::FREED).await? {
            let note: Option<Freed> = serde_json::from_value(note).ok();
            // Another process can be in the middle of its work. When it stops
            // after its next step, somebody must look again.
            let goes_on = note
                .as_ref()
                .is_some_and(|n| !report.freed.contains(&id) && self.now() - n.at < LONGEST_WORK);
            if !goes_on {
                done.push(id);
            }
            if let Some(note) = note {
                events.extend(note.events);
                cards.extend(note.cards);
            }
        }
        self.forget_unused(&events, Ended::Cards(&cards)).await?;
        for id in &done {
            self.store.kv_delete(ns::FREED, id).await?;
        }
        if !paths.is_empty() {
            tracing::info!(head = %head, files = paths.len(), applied = report.applied, "synced the store with the main branch");
        }
        Ok(report)
    }

    /// Something that needs these events is about to go, and nothing names them
    /// after that. So they are on record first, with the cards that end. When
    /// this process stops before [`Self::forget_freed`], the next sync does it.
    pub(crate) async fn note_freed(
        &self,
        events: &BTreeSet<String>,
        cards: BTreeSet<CardId>,
    ) -> Result<Freed> {
        let note = Freed {
            id: uuid::Uuid::now_v7().simple().to_string(),
            events: events.clone(),
            cards,
            at: self.now(),
        };
        if !events.is_empty() {
            self.store.kv_put(ns::FREED, &note.id, json!(note)).await?;
        }
        Ok(note)
    }

    /// It is gone. Delete the text of its events, when nothing else needs it.
    pub(crate) async fn forget_freed(&self, note: Freed, ended: Ended<'_>) -> Result<()> {
        if note.events.is_empty() {
            return Ok(());
        }
        self.forget_unused(&note.events, ended).await?;
        self.store.kv_delete(ns::FREED, &note.id).await
    }

    /// Apply files of a commit to the store: nodes and pointers. Each path says
    /// if the file changed. What is right already in a file that did not change
    /// needs no new summary.
    async fn apply_paths(&self, commit: &str, paths: &BTreeMap<&str, bool>) -> Result<ApplyReport> {
        let mut report = ApplyReport::default();
        let nodes = self.store.nodes().await?.into_iter();
        let mut nodes: BTreeMap<NodeId, NodeMeta> = nodes.map(|n| (n.id.clone(), n)).collect();
        // When a node has more than one file, the one in the right folder comes
        // last and counts.
        let mut order: Vec<(&str, bool)> = paths.iter().map(|(p, c)| (*p, *c)).collect();
        let (known, _) = Tree::mended(nodes.values().cloned());
        order.sort_by_key(|(path, _)| in_place(&known, path));
        let mut found: BTreeMap<NodeId, (bool, Option<NodeMeta>)> = BTreeMap::new();
        for (path, changed) in &order {
            if let RepoPath::Node { id, .. } = classify(path) {
                let file = self.forge.read(commit, path).await?;
                let file = file.map(|bytes| parse_node(&bytes)).transpose();
                let file = file.map_err(|e| broken(path, &e))?;
                // Somebody can copy a folder and forget the id in it. That must
                // not change the other node.
                let file = file.filter(|node| node.id == id);
                let (new, node) = found.entry(id).or_default();
                *new |= *changed;
                *node = file.or(node.take());
            }
        }
        let mut put = Vec::new();
        let mut gone = Vec::new();
        for (id, (new, node)) in found {
            match node {
                Some(node) if new || nodes.get(&id) != Some(&node) => put.push(node),
                Some(_) => {}
                None => gone.push(id),
            }
        }
        // Another process can read the tree at any moment, and it must be whole
        // then. So the nodes come from the top down, and all of them before the
        // cards. When the cards have their new place, old nodes go from the
        // bottom up.
        nodes.extend(put.iter().map(|n| (n.id.clone(), n.clone())));
        let (tree, _) = Tree::mended(nodes.into_values());
        put.sort_by_key(|n| tree.depth(&n.id));
        gone.sort_by_key(|id| Reverse(tree.depth(id)));
        for node in put {
            if let Some(parent) = &node.parent {
                self.mark_dirty(parent).await?;
            }
            self.store.put_node(&node).await?;
        }
        let mut files: BTreeMap<NodeId, (bool, CardsFile)> = BTreeMap::new();
        let mut named: BTreeSet<CardId> = BTreeSet::new();
        let mut misplaced: Vec<(NodeId, CardsFile)> = Vec::new();
        for (path, changed) in &order {
            if let RepoPath::Cards { id, .. } = classify(path) {
                let content = self.forge.read(commit, path).await?;
                let file = CardsFile::parse(&content.unwrap_or_default());
                let file = file.map_err(|e| broken(path, &e))?;
                let (new, all) = files.entry(id.clone()).or_default();
                *new |= *changed;
                if !in_place(&tree, path) {
                    misplaced.push((id, file));
                    continue;
                }
                for pointer in file.iter() {
                    named.insert(pointer.id.clone());
                    all.put(pointer.clone());
                }
            }
        }
        // A file in a wrong folder can be an old copy. It counts for a card that
        // no other file names.
        for (node, file) in misplaced {
            for pointer in file.iter().filter(|p| !named.contains(&p.id)) {
                let there = match self.unchecked.get_card(&pointer.id).await? {
                    Some(card) => files.contains_key(&card.node),
                    // Deleted since, or it was never here.
                    None => self.unchecked.get_version(&pointer.hash).await?.is_some(),
                };
                if there && let Some((_, all)) = files.get_mut(&node) {
                    all.put(pointer.clone());
                }
            }
        }
        let mut never_here = BTreeSet::new();
        // Nodes that lost a card here. Their summaries can tell about it.
        let mut lost_in = BTreeSet::new();
        for (id, (changed, file)) in &files {
            let before = self.unchecked.cards_in_node(id).await?;
            let before: BTreeMap<&CardId, &CardRecord> =
                before.iter().map(|c| (&c.pointer.id, c)).collect();
            let live = file.iter().filter(|p| !p.deleted).count();
            let mut new = *changed || before.len() != live;
            for pointer in file.iter() {
                let old = before.get(&pointer.id).copied();
                let elsewhere = match old {
                    Some(_) => None,
                    None => self.unchecked.get_card(&pointer.id).await?,
                };
                let there = old.or(elsewhere.as_ref());
                if let Some(card) = there {
                    self.pass_on(card, Some(pointer), &files).await?;
                } else if pointer.deleted {
                    never_here.insert(&pointer.id);
                }
                if let Some(card) = there.filter(|_| pointer.deleted) {
                    let mut events = self.events_of(card).await?;
                    self.drop_held_cards(&[&pointer.id].into(), Some(&events))
                        .await?;
                    for key in &events {
                        if pointer.note.as_deref() != Some(REMOVED) {
                            self.note_gone(key, &pointer.id).await?;
                        }
                    }
                    events.extend(self.staged_events(&pointer.id).await?);
                    let freed = self.note_freed(&events, BTreeSet::new()).await?;
                    report.freed.insert(freed.id);
                    // First, because the new pointer does not tell it.
                    self.renew_above(&known, &card.node).await?;
                    lost_in.insert(card.node.clone());
                }
                new |= !pointer.deleted && old.is_none_or(|c| c.pointer != *pointer);
                let returns = self.returns(there, pointer).await?;
                if returns {
                    // First, because the new pointer does not tell it.
                    self.compare_later(&pointer.id, true).await?;
                }
                match self.store.apply_pointer(id, pointer).await? {
                    Applied::Done => {
                        report.applied += 1;
                        self.index_pointer(id, pointer).await?;
                        if returns {
                            self.compare_later(&pointer.id, false).await?;
                        }
                    }
                    Applied::MissingContent => report.missing.push(pointer.id.clone()),
                }
            }
            if new {
                self.mark_dirty(id).await?;
            }
        }
        if !never_here.is_empty() {
            // The store can come from a backup that is older than such a card.
            // Then a held item can still have its text.
            self.drop_held_cards(&never_here, None).await?;
        }
        for id in &gone {
            self.store.remove_node(id).await?;
        }
        // Every card has its new place now. What still is in a node that does
        // not name it was taken out of the main branch.
        for (node, (_, file)) in &files {
            for card in self.unchecked.cards_in_node(node).await? {
                let id = card.pointer.id;
                if file.get(&id).is_none() && !report.missing.contains(&id) {
                    report.removed.push(id);
                }
            }
        }
        if !report.removed.is_empty() {
            // An older look at the main branch does not know the newest cards.
            still_ours().await?;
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
                        "{} left the main branch without a deletion. The text of a card is deleted in {hours} hours, unless it comes back",
                        counted(ids.len(), "card")
                    ),
                    detail: json!({ "commit": commit, "cards": ids }),
                })
                .await;
        }
        for id in &report.removed {
            if let Some(card) = self.unchecked.get_card(id).await? {
                self.pass_on(&card, None, &files).await?;
                self.renew_above(&known, &card.node).await?;
                lost_in.insert(card.node);
            }
            self.store.remove_card(id, self.now()).await?;
            for index in [ns::CONFLICT, ns::QUARANTINED, ns::PROPOSED] {
                self.store.kv_delete(index, id.as_str()).await?;
            }
        }
        // Upkeep can have written them while the card was still there.
        for node in &lost_in {
            self.renew_above(&known, node).await?;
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
                        "The store has no content for {} on the main branch",
                        counted(ids.len(), "card")
                    ),
                    detail: json!({ "commit": commit, "cards": ids }),
                })
                .await;
        }
        Ok(report)
    }

    /// The sweep merged this card into an older one, which has the events of
    /// both since then. Now the card goes or counts again (`new`: its line, if
    /// it has one). Then nothing leads from its events to the older one.
    async fn pass_on(
        &self,
        card: &CardRecord,
        new: Option<&Pointer>,
        files: &BTreeMap<NodeId, (bool, CardsFile)>,
    ) -> Result<()> {
        let old = &card.pointer;
        let joined = old.note.as_deref() == Some(MERGED_DUPLICATE);
        let (goes, stays): (Vec<_>, Vec<_>) = new.into_iter().partition(|p| p.deleted);
        let by = match joined {
            true => old.superseded_by.as_ref(),
            // The merge and the deletion can come at the same time.
            false => goes.iter().find_map(|p| p.superseded_by.as_ref()),
        };
        let Some(older) = by.filter(|_| stays.iter().all(|p| p.superseded_by.as_ref() != by))
        else {
            return Ok(());
        };
        let mut lines = files.values().filter_map(|(_, file)| file.get(older));
        let text = match lines.next() {
            Some(line) if line.deleted => None,
            Some(line) => self
                .unchecked
                .get_version(&line.hash)
                .await?
                .map(|v| v.content),
            None => self.unchecked.get_card(older).await?.map(|c| c.content),
        };
        let Some(text) = text else {
            return Ok(());
        };
        // A newer decision replaces a card too. It does not have its sources.
        let mut sources = card.content.links.iter().filter(|l| l.kind == "source");
        if !joined && !sources.all(|l| text.links.contains(l)) {
            return Ok(());
        }
        for key in self.events_of(card).await? {
            self.lead_to(&key, &text, Some(&old.id)).await?;
        }
        Ok(())
    }

    /// Does this pointer make a card count that did not count before? Then
    /// nobody compared it with the cards that count now. That is also so for a
    /// new card, and for a proposal that is a decision now, when the pipeline
    /// did not bring that: an owner released it from a hold, or a person put
    /// the pointer there.
    async fn returns(&self, old: Option<&CardRecord>, new: &Pointer) -> Result<bool> {
        if !new.counts() {
            return Ok(false);
        }
        if let Some(CardRecord { pointer: old, .. }) = old {
            let decided = |p: &Pointer| p.draft_status() == DraftStatus::Decided;
            if !old.counts() || decided(old) || !decided(new) {
                return Ok(!old.counts());
            }
        }
        // A text knows its pull request only until it is merged for the first
        // time.
        let version = self.unchecked.get_version(&new.hash).await?;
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
        let before = self.store.kv_get(ns::QUARANTINED, p.id.as_str()).await?;
        if quarantined {
            // It is hidden already, unless a person did this in the forge.
            self.store.set_hidden(&p.id, true).await?;
            if before.is_none() {
                self.renew_summaries(node).await?;
            }
        } else if live && before.is_some() {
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
    async fn mark_dirty(&self, node: &NodeId) -> Result<()> {
        self.count_change(node, 0).await.map(drop)
    }

    /// The summaries of a node and of all nodes above it can tell about a card
    /// that is deleted or hidden now. The next upkeep writes them again.
    pub(crate) async fn renew_summaries(&self, node: &NodeId) -> Result<()> {
        self.renew_above(&self.loaded().tree, node).await
    }

    async fn renew_above(&self, tree: &Tree, node: &NodeId) -> Result<()> {
        for above in tree.path(node) {
            self.count_change(&above.id, MUST_RENEW).await?;
        }
        Ok(())
    }

    /// Each change gives a new count. So upkeep sees when something came while
    /// it wrote a summary.
    pub(crate) async fn count_change(&self, node: &NodeId, least: u64) -> Result<Value> {
        let count = self.store.kv_get(ns::DIRTY, node.as_str()).await?;
        let count = count.and_then(|v| v.as_u64()).unwrap_or(0).max(least);
        let count = json!(count + 1);
        self.store
            .kv_put(ns::DIRTY, node.as_str(), count.clone())
            .await?;
        Ok(count)
    }

    /// Rebuild the loaded tree from the store. Reads the policy from the
    /// forge, unless this process has read the same `files` already.
    async fn reload(&self, commit: &str, files: Option<BTreeMap<String, String>>) -> Result<()> {
        let (tree, lost) = Tree::mended(self.store.nodes().await?);
        let old = self.loaded();
        let read = files.is_none() || files != old.policy_files;
        let mut new = Loaded {
            policy: old.policy.clone(),
            has_policy: old.has_policy,
            policy_error: old.policy_error.clone(),
            policy_files: files,
            scanner: old.scanner.clone(),
            tree,
            lost,
            head: commit.to_string(),
        };
        if read || !old.has_policy {
            match self.read_policy(commit).await? {
                Ok((policy, scanner)) => {
                    new.policy = policy;
                    new.scanner = scanner;
                    new.has_policy = true;
                    new.policy_error = None;
                }
                Err(e) => {
                    self.tell_broken_policy(commit, &e, old.has_policy).await;
                    new.policy_error = Some(e);
                }
            }
        }
        *self.loaded.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(new);
        Ok(())
    }

    /// The policy at a commit, or what is wrong with it. The outer error is
    /// one of the forge: it says nothing about the policy.
    async fn read_policy(&self, commit: &str) -> Result<Result<(Policy, Scanner), String>> {
        let mut texts = BTreeMap::new();
        for name in POLICY_FILES {
            let path = config_file(name);
            let Some(bytes) = self.forge.read(commit, &path).await? else {
                return Ok(Err(format!("{path} is missing")));
            };
            let text = String::from_utf8_lossy(&bytes).into_owned();
            if let Err(e) = Policy::validate_file(name, &text) {
                return Ok(Err(format!("{path}: {e}")));
            }
            texts.insert(name, text);
        }
        let policy = Policy::load(|name| texts.get(name).cloned())?;
        let scanner = Scanner::new(&policy.filters)?;
        Ok(Ok((policy, scanner)))
    }

    /// A broken policy on the main branch must not stop a system that works,
    /// and must not go unnoticed. The admins hear of it once for each commit.
    async fn tell_broken_policy(&self, commit: &str, e: &str, has_policy: bool) {
        let title = if has_policy {
            "The policy on the main branch is broken. The last good policy stays in use."
        } else {
            "The policy on the main branch is broken. A process that has just started reads no events and merges nothing until somebody repairs it in the forge."
        };
        tracing::error!(error = e, commit, "{title}");
        self.audit("system", "error.policy", commit, json!({ "error": e }))
            .await;
        let once = format!("notice:policy:{has_policy}:{commit}");
        let day = Duration::from_secs(86_400);
        if matches!(self.store.incr(&once, 1, day).await, Ok(1)) {
            self.notifier
                .notify(Notice {
                    kind: "policy_broken".into(),
                    to: "admin".into(),
                    title: title.into(),
                    detail: json!({ "commit": commit, "error": e }),
                })
                .await;
        }
    }

    /// Write one line to the audit log. A failure is logged, never raised:
    /// the audit log must not stop the work it records.
    pub async fn audit(&self, actor: &str, action: &str, target: &str, detail: Value) {
        let entry = audit_entry(self.now(), actor, action, target, detail);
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
