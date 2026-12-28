//! Runs the connectors that the allowlist names.
//!
//! The allowlist is `config/connectors.yaml` of the tree repository. The
//! runner reads it again on every pass, so a merged pull request changes
//! what runs. The package of an entry is found by its sha256 in the
//! packages folder, checked and compiled once.
//!
//! A poll is at-least-once: the new cursor is saved only after the whole
//! batch is submitted, and the queue drops repeats by `source:id`. A lease
//! in the store keeps two processes from polling the same connector. A
//! connector that fails waits longer after each failure and never stops
//! another one.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};

use chrono::{DateTime, Utc};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use ygg_core::ids::sha256_hex;
use ygg_core::policy::ConnectorEntry;
use ygg_core::{Error, Result};
use ygg_engine::{CONNECTOR_STATE, Engine};

use crate::failing::{Failing, News};
use crate::ingest::{Ingest, Submitted};
use crate::limits::secs;
use crate::package::{self, Verified};
use crate::sandbox::{Compiled, Grant, Sandbox, WebhookCall, WebhookReply};

/// Key-value namespace in the store for the cursors, by connector name.
pub const CURSOR: &str = "connector.cursor";

/// The `type` of the state rows that this runner writes.
const WASM: &str = "wasm";

/// What the admins read in front of the name.
const CONNECTOR: &str = "The connector";
const ITS_WEBHOOK: &str = "The webhook of the connector";

/// Largest accepted package file, in bytes.
const MAX_PACKAGE_BYTES: u64 = 256 * 1024 * 1024;

/// Longest error text in the state, in bytes.
const MAX_ERROR_BYTES: usize = 500;

/// The first wait after a failure. It doubles with each further failure.
const FIRST_BACKOFF: Duration = Duration::from_secs(30);

/// Time for the store and the queue on top of the time of one call.
const LEASE_MARGIN: Duration = Duration::from_secs(60);

/// Webhook errors go to the audit log at most this often per connector,
/// because anyone who knows the address can cause them.
const WEBHOOK_ERROR_EVERY: Duration = Duration::from_secs(60);

/// What a webhook error is about. The connector could not handle the call.
const HOOK_CALL: &str = "webhook";
/// The connector answered 400 or more, for example to a bad signature.
const HOOK_ANSWER: &str = "webhook-answer";
/// The store or the queue did not take the events.
const HOOK_SUBMIT: &str = "webhook-submit";
/// The package cannot be loaded now.
const HOOK_LOAD: &str = "webhook-load";
/// Events of a call or a poll were refused.
const EVENTS: &str = "events";

/// Trouble of the server itself. Nobody can cause it with a call.
fn is_ours(what: &str) -> bool {
    [HOOK_SUBMIT, HOOK_LOAD].contains(&what)
}

/// Settings of the runner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RunnerConfig {
    /// The folder with the package files (`*.wasm`). File names do not
    /// matter: a package is found by its sha256. In the config file this is
    /// `packages` of [`ConnectConfig`](crate::ConnectConfig), not a field here.
    #[serde(skip, default = "default_packages")]
    pub packages: PathBuf,
    /// Source names of the webhooks, drop folders and MCP sources of this
    /// deployment. A connector with one of these names is refused: the ids of
    /// its events and its people would mix with those of the other source.
    /// [`Connect`](crate::Connect) sets it.
    #[serde(skip)]
    pub other_sources: BTreeSet<String>,
    /// Time between two looks at the allowlist and the due times, in seconds.
    #[serde(with = "secs")]
    pub tick: Duration,
    /// Most batches of one connector in one run, while it says that more
    /// items wait.
    pub max_batches: u32,
    /// Connectors that run at the same time in this process.
    pub max_parallel: usize,
    /// Longest wait after repeated failures, in seconds.
    #[serde(with = "secs")]
    pub max_backoff: Duration,
    /// How long a running poll can go on after a shutdown request, in
    /// seconds. Then it is stopped, and the next start reads its items again.
    #[serde(with = "secs")]
    pub shutdown_grace: Duration,
    /// Largest webhook request body, in bytes.
    pub webhook_body_bytes: usize,
    /// Webhook calls per minute and connector.
    pub webhook_per_minute: u32,
    /// Webhook calls of one connector that run at the same time.
    pub webhook_parallel: usize,
}

fn default_packages() -> PathBuf {
    PathBuf::from("packages")
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            packages: default_packages(),
            other_sources: BTreeSet::new(),
            tick: Duration::from_secs(2),
            max_batches: 20,
            max_parallel: 4,
            max_backoff: Duration::from_secs(3600),
            shutdown_grace: Duration::from_secs(10),
            webhook_body_bytes: 1024 * 1024,
            webhook_per_minute: 120,
            webhook_parallel: 4,
        }
    }
}

/// How a connector is doing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunState {
    /// Loaded, and the last run worked.
    #[default]
    Ok,
    /// The last run failed. The runner tries again later.
    Error,
    /// The package did not pass the checks. It does not run.
    Refused,
}

/// What operators see about one connector. It lives in the store, and
/// `health` shows it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectorState {
    /// The kind of connector: `wasm`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Version in the allowlist.
    pub version: String,
    /// Pinned sha256.
    pub sha256: String,
    /// State.
    pub state: RunState,
    /// Start of the last poll.
    pub last_run: Option<DateTime<Utc>>,
    /// End of the last poll that worked.
    pub last_success: Option<DateTime<Utc>>,
    /// The last error, or the reason for the refusal. Empty when all is well.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Failed polls in a row.
    pub failures: u32,
    /// Events submitted so far.
    pub events: u64,
    /// Events so far that are too large or have bad fields. They are not submitted.
    pub refused_events: u64,
    /// Events so far of a kind that the allowlist does not grant. They are not
    /// submitted.
    pub left_out_events: u64,
    /// The last webhook call that worked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_webhook: Option<DateTime<Utc>>,
    /// The error of the last failed webhook call since then. A call that
    /// anyone can send does not replace an error of the server.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_webhook_error: Option<String>,
    /// What this error is about: `webhook` (the connector failed),
    /// `webhook-answer` (it answered 400 or more), `webhook-submit` (the store
    /// or the queue), `webhook-load` (the package) or `events`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_webhook_error_in: Option<String>,
    /// Since when it does not run or no poll works, and whether the admins
    /// heard of it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failing: Option<Failing>,
    /// The same for webhook calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub webhook_failing: Option<Failing>,
    /// Differences between the manifest and the grant.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Hash of the allowlist entry that this state belongs to.
    pub entry: String,
}

/// The result of one run of one connector.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct PollReport {
    /// Connector name.
    pub connector: String,
    /// Batches that were submitted.
    pub batches: u32,
    /// Events that were submitted.
    pub events: usize,
    /// Events that are too large or have bad fields.
    pub refused_events: usize,
    /// Events of a kind that the allowlist does not grant.
    pub left_out_events: usize,
    /// Why it failed or was refused.
    pub error: Option<String>,
}

/// Why a webhook call was not answered by a connector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebhookError {
    /// No allowed connector with this name serves webhooks.
    NotFound,
    /// Too many calls. Try again after this time.
    Busy(Duration),
    /// The emergency stop is on, the store or queue does not work now, or this
    /// process does not have the package or the policy yet. The service should
    /// send the call again.
    Unavailable,
    /// The connector failed.
    Failed,
}

/// A connector that passed the checks and is compiled.
struct Ready {
    verified: Verified,
    compiled: Compiled,
    grant: Grant,
    ingest: Ingest,
}

#[derive(Clone)]
struct Refusal {
    reason: String,
    /// True when a later try can work without a change of the entry, for
    /// example when the file is not there yet.
    retry: bool,
}

impl Refusal {
    fn final_(e: impl ToString) -> Self {
        Self {
            reason: e.to_string(),
            retry: false,
        }
    }
    fn for_now(e: impl ToString) -> Self {
        Self {
            reason: e.to_string(),
            retry: true,
        }
    }
}

/// `None`: the package is good, but it serves no webhooks and this process
/// does not poll it. Then it is not compiled.
type Outcome = std::result::Result<Option<Arc<Ready>>, Refusal>;

/// How the load of a package ended.
struct Loaded {
    /// Hash of the allowlist entry.
    entry: String,
    outcome: Outcome,
    /// The state in the store and the audit log say so.
    on_record: bool,
}

/// What the runner keeps in memory about one connector.
struct Slot {
    /// Locked while the package is loaded, so that it is compiled once.
    loaded: tokio::sync::Mutex<Option<Loaded>>,
    /// Held while the state in the store changes.
    state: tokio::sync::Mutex<()>,
    webhooks: Arc<Semaphore>,
    bucket: Mutex<Bucket>,
    webhook_error_at: Mutex<BTreeMap<&'static str, Instant>>,
}

/// A token bucket.
struct Bucket {
    tokens: f64,
    at: Instant,
}

impl Bucket {
    /// Take one token. Gives the wait when there is none.
    fn take(&mut self, per_minute: u32, now: Instant) -> std::result::Result<(), Duration> {
        let max = f64::from(per_minute.max(1));
        let rate = max / 60.0;
        let passed = now.saturating_duration_since(self.at).as_secs_f64();
        self.tokens = (self.tokens + passed * rate).min(max);
        self.at = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            Ok(())
        } else {
            Err(Duration::from_secs_f64((1.0 - self.tokens) / rate))
        }
    }
}

/// Package files by path: size, change time and sha256, so that a file is
/// read again only when it changes.
type FileIndex = BTreeMap<PathBuf, (u64, Option<SystemTime>, String)>;

/// Runs the allowed connectors.
pub struct Runner {
    engine: Arc<Engine>,
    sandbox: Arc<Sandbox>,
    config: RunnerConfig,
    slots: Mutex<BTreeMap<String, Arc<Slot>>>,
    busy: Mutex<BTreeSet<String>>,
    /// Connectors with a running poll. A poll that is cut off stays here.
    polling: Mutex<BTreeSet<String>>,
    parallel: Semaphore,
    files: tokio::sync::Mutex<FileIndex>,
    /// Counts the reads of package files (for tests and debugging).
    file_reads: AtomicU32,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Marks a connector as running. The mark goes away in every case, also
/// when the task is stopped.
struct Busy<'a>(&'a Mutex<BTreeSet<String>>, String);

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        lock(self.0).remove(&self.1);
    }
}

/// How a run ended without an error.
enum Ended {
    /// All batches are submitted.
    Done,
    /// The emergency stop, a shutdown or a change of the allowlist came first.
    Interrupted,
    /// The lease ended before the work did, and another process has it now.
    /// The cursor and the times belong to that process.
    TakenOver,
}

impl Runner {
    /// Make a runner.
    pub fn new(engine: Arc<Engine>, sandbox: Arc<Sandbox>, config: RunnerConfig) -> Arc<Self> {
        Arc::new(Self {
            engine,
            sandbox,
            parallel: Semaphore::new(config.max_parallel.max(1)),
            config,
            slots: Mutex::default(),
            busy: Mutex::default(),
            polling: Mutex::default(),
            files: Default::default(),
            file_reads: AtomicU32::new(0),
        })
    }

    /// The settings.
    pub fn config(&self) -> &RunnerConfig {
        &self.config
    }

    /// How many package files were read so far.
    pub fn file_reads(&self) -> u32 {
        self.file_reads.load(Ordering::Relaxed)
    }

    /// One pass: load what is new, run every connector that is due, and wait
    /// for all of them. Gives a report for each one that ran or was refused.
    pub async fn cycle(self: &Arc<Self>) -> Vec<PollReport> {
        let mut set = JoinSet::new();
        self.start(&mut set, &CancellationToken::new()).await;
        let mut out = Vec::new();
        while let Some(joined) = set.join_next().await {
            out.extend(joined_report(joined));
        }
        out.sort_by(|a, b| a.connector.cmp(&b.connector));
        out
    }

    /// Run until `cancel`. A slow connector does not delay the others. At
    /// shutdown a run ends after its current batch, or is stopped after
    /// `shutdown_grace`.
    pub async fn run(self: Arc<Self>, cancel: CancellationToken) {
        let mut set = JoinSet::new();
        while !cancel.is_cancelled() {
            self.start(&mut set, &cancel).await;
            let pause = tokio::time::sleep(self.config.tick);
            tokio::pin!(pause);
            loop {
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = &mut pause => break,
                    Some(joined) = set.join_next(), if !set.is_empty() => {
                        joined_report(joined);
                    }
                }
            }
        }
        // A run that is cut off here did not save its cursor: the next start
        // gets the same items again.
        let ended = tokio::time::timeout(self.config.shutdown_grace, async {
            while let Some(joined) = set.join_next().await {
                joined_report(joined);
            }
        })
        .await;
        if ended.is_err() {
            let cut_off = lock(&self.busy).clone();
            set.shutdown().await;
            let polling = std::mem::take(&mut *lock(&self.polling));
            // The next start polls at once: it waits neither for the end of
            // the leases nor for the next due times.
            for name in cut_off {
                if polling.contains(&name) {
                    tracing::warn!(connector = %name, "the shutdown stopped a running poll");
                    let slot = self.slot(&name);
                    let saved = self.change_state(&slot, &name, |s| {
                        s.last_run = None;
                        News::Nothing
                    });
                    if let Err(e) = saved.await {
                        tracing::warn!(connector = %name, error = %e, "cannot save the connector state");
                    }
                }
                self.give_back(&name).await;
            }
        }
    }

    /// Keep the connectors with a webhook loaded until `cancel`, in a process
    /// that does not poll: the first call must not wait for the compiler. The
    /// state of the connectors belongs to the processes that poll them, so a
    /// package that is missing here only goes to the log.
    pub async fn serve(self: Arc<Self>, cancel: CancellationToken) {
        while !cancel.is_cancelled() {
            let pass = async {
                if self.has_newest_policy(&cancel).await {
                    let entries = self.entries();
                    self.forget_code(&entries);
                    for entry in &entries {
                        let slot = self.slot(&entry.name);
                        if let Err(e) = self.ready(&slot, entry, false).await {
                            tracing::error!(connector = %entry.name, error = %e, "cannot load the connector");
                        }
                    }
                }
                tokio::time::sleep(self.config.tick).await;
            };
            tokio::select! {
                () = cancel.cancelled() => {}
                () = pass => {}
            }
        }
    }

    /// Load the policy that another process merged. False when this process
    /// has no policy, or when it has an old one and cannot read the new one.
    async fn has_newest_policy(&self, cancel: &CancellationToken) -> bool {
        // It can wait for a sync of the whole tree.
        let refreshed = tokio::select! {
            () = cancel.cancelled() => return false,
            r = self.engine.refresh() => r,
        };
        if let Err(e) = refreshed {
            tracing::warn!(error = %e, "cannot read the newest policy: no connector starts");
            return false;
        }
        self.engine.loaded().has_policy
    }

    /// Start a turn for every allowed connector that does not have one.
    async fn start(
        self: &Arc<Self>,
        set: &mut JoinSet<Option<PollReport>>,
        cancel: &CancellationToken,
    ) {
        if !self.has_newest_policy(cancel).await {
            return;
        }
        let entries = self.entries();
        self.forget_code(&entries);
        if let Err(e) = self.forget_removed(cancel).await {
            tracing::warn!(error = %e, "cannot tidy the connector state");
        }
        for entry in entries {
            if !lock(&self.busy).insert(entry.name.clone()) {
                continue;
            }
            let runner = self.clone();
            let cancel = cancel.clone();
            set.spawn(async move {
                let _busy = Busy(&runner.busy, entry.name.clone());
                runner.turn(&entry, &cancel).await
            });
        }
    }

    /// Drop what is in memory about connectors that left the allowlist.
    fn forget_code(&self, entries: &[ConnectorEntry]) {
        let names: BTreeSet<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        lock(&self.slots).retain(|name, _| names.contains(name.as_str()));
        let hashes = entries
            .iter()
            .map(|e| e.sha256.to_ascii_lowercase())
            .collect();
        self.sandbox.retain(&hashes);
    }

    /// Drop the state of connectors that left the allowlist. The cursor
    /// stays: when the connector comes back, it goes on where it stopped.
    async fn forget_removed(&self, cancel: &CancellationToken) -> Result<()> {
        for (name, row) in self.engine.store.kv_list(CONNECTOR_STATE).await? {
            if self.allowed(&name).is_some() || row.get("type") != Some(&json!(WASM)) {
                continue;
            }
            // All processes share the row. One that has the new policy can have
            // written it after this one looked, and a process that cannot read
            // the policy on the main branch does not know what it allows.
            if !self.has_newest_policy(cancel).await || self.engine.loaded().policy_error.is_some()
            {
                break;
            }
            if self.allowed(&name).is_none() {
                self.engine.store.kv_delete(CONNECTOR_STATE, &name).await?;
                self.engine
                    .audit("system", "connector.removed", &name, json!({}))
                    .await;
            }
        }
        Ok(())
    }

    fn slot(&self, name: &str) -> Arc<Slot> {
        lock(&self.slots)
            .entry(name.to_string())
            .or_insert_with(|| {
                Arc::new(Slot {
                    loaded: Default::default(),
                    state: Default::default(),
                    webhooks: Arc::new(Semaphore::new(self.config.webhook_parallel.max(1))),
                    bucket: Mutex::new(Bucket {
                        tokens: f64::from(self.config.webhook_per_minute.max(1)),
                        at: Instant::now(),
                    }),
                    webhook_error_at: Mutex::default(),
                })
            })
            .clone()
    }

    /// The allowlist that this process has now.
    fn entries(&self) -> Vec<ConnectorEntry> {
        self.engine.loaded().policy.connectors.connectors.clone()
    }

    /// The entry that the allowlist has now for a name.
    fn allowed(&self, name: &str) -> Option<ConnectorEntry> {
        let loaded = self.engine.loaded();
        let list = &loaded.policy.connectors.connectors;
        list.iter().find(|e| e.name == name).cloned()
    }

    // ---------------------------------------------------------------- state

    /// The state of a connector in the store.
    pub async fn state(&self, name: &str) -> Result<Option<ConnectorState>> {
        let row = self.engine.store.kv_get(CONNECTOR_STATE, name).await?;
        Ok(row.and_then(|v| serde_json::from_value(v).ok()))
    }

    async fn change_state(
        &self,
        slot: &Slot,
        name: &str,
        change: impl FnOnce(&mut ConnectorState) -> News,
    ) -> Result<News> {
        let _held = slot.state.lock().await;
        let mut state = self.state(name).await?.unwrap_or_default();
        let news = change(&mut state);
        state.kind = WASM.into();
        let row = serde_json::to_value(state)?;
        self.engine.store.kv_put(CONNECTOR_STATE, name, row).await?;
        Ok(news)
    }

    /// Tell the admins news about a connector or its webhook.
    async fn tell(&self, news: News, what: &str, name: &str) {
        news.tell(&self.engine, what, name, WASM).await;
    }

    // -------------------------------------------------------------- loading

    /// The checked and compiled package of an entry, and whether this call
    /// put the outcome on record. Only a process that `polls` does that. The
    /// load goes on when the caller is gone: a service that waits only some
    /// seconds for its webhook call must not start it from zero each time.
    async fn ready(
        self: &Arc<Self>,
        slot: &Arc<Slot>,
        entry: &ConnectorEntry,
        polls: bool,
    ) -> Result<(Outcome, bool)> {
        let (runner, slot, entry) = (self.clone(), slot.clone(), entry.clone());
        tokio::spawn(async move { runner.load_into(&slot, &entry, polls).await })
            .await
            .map_err(|e| Error::internal(format!("the load of a connector stopped: {e}")))?
    }

    async fn load_into(
        &self,
        slot: &Slot,
        entry: &ConnectorEntry,
        polls: bool,
    ) -> Result<(Outcome, bool)> {
        let print = fingerprint(entry)?;
        let mut held = slot.loaded.lock().await;
        let old = held.as_ref().filter(|l| l.entry == print);
        let holds = |l: &&Loaded| match &l.outcome {
            Ok(ready) => ready.is_some() || !polls,
            Err(r) => !r.retry,
        };
        let (outcome, on_record) = match old.filter(holds) {
            Some(l) => (l.outcome.clone(), l.on_record),
            None => {
                let outcome = self.load(entry, polls).await;
                let same = old.filter(|l| match (&l.outcome, &outcome) {
                    (Err(old), Err(new)) => old.reason == new.reason,
                    _ => false,
                });
                if same.is_none() {
                    log_loaded(entry, &outcome);
                }
                (outcome, same.is_some_and(|l| l.on_record))
            }
        };
        let news = polls && !on_record;
        // In memory first: the work is not lost when the store does not answer.
        let loaded = held.insert(Loaded {
            entry: print.clone(),
            outcome: outcome.clone(),
            on_record,
        });
        if news {
            match &outcome {
                Ok(Some(ready)) => self.record_loaded(slot, entry, &print, ready).await?,
                Ok(None) => {}
                Err(r) => self.record_refused(slot, entry, &print, &r.reason).await?,
            }
            loaded.on_record = true;
        }
        Ok((outcome, news))
    }

    async fn load(&self, entry: &ConnectorEntry, polls: bool) -> Outcome {
        if self.config.other_sources.contains(&entry.name) {
            return Err(Refusal::final_(format!(
                "an MCP source, webhook or drop folder in the deployment config has the source name {:?} too: rename one of them",
                entry.name
            )));
        }
        let ingest = Ingest::new(self.engine.clone(), &entry.name).map_err(Refusal::final_)?;
        let bytes = self.find_package(&entry.sha256).await?;
        let bytes = Arc::new(bytes);
        let (e, b) = (entry.clone(), bytes.clone());
        let verified = tokio::task::spawn_blocking(move || package::verify(&e, &b))
            .await
            .map_err(Refusal::for_now)?
            .map_err(Refusal::final_)?;
        if !polls && !verified.manifest.webhook {
            return Ok(None);
        }
        let compiled = self
            .sandbox
            .compile(&verified.sha256, &bytes)
            .await
            .map_err(Refusal::final_)?;
        let grant = Grant {
            name: entry.name.clone(),
            hosts: entry.hosts.clone(),
            secrets: entry.secrets.clone(),
            config: entry.config.clone(),
            data_types: verified.manifest.data_types.clone(),
            allowed: entry.data_types.clone(),
        };
        Ok(Some(Arc::new(Ready {
            verified,
            compiled,
            grant,
            ingest,
        })))
    }

    /// Read the package file with this sha256.
    async fn find_package(&self, sha256: &str) -> std::result::Result<Vec<u8>, Refusal> {
        let want = sha256.to_ascii_lowercase();
        let mut files = self.files.lock().await;
        let old = std::mem::take(&mut *files);
        let dir = self.config.packages.clone();
        let w = want.clone();
        let (index, found, reads) = tokio::task::spawn_blocking(move || search(&dir, old, &w))
            .await
            .map_err(Refusal::for_now)?;
        self.file_reads.fetch_add(reads, Ordering::Relaxed);
        *files = index;
        found.map_err(Refusal::for_now)?.ok_or_else(|| {
            Refusal::for_now(format!(
                "no file in the packages folder has the pinned sha256 {want}"
            ))
        })
    }

    async fn record_loaded(
        &self,
        slot: &Slot,
        entry: &ConnectorEntry,
        print: &str,
        ready: &Ready,
    ) -> Result<()> {
        let m = &ready.verified.manifest;
        let change = |s: &mut ConnectorState| {
            let refused = s.state == RunState::Refused;
            if s.entry != print {
                // A new entry gets a fresh start: it runs at once.
                s.failures = 0;
                s.last_run = None;
                s.last_error = None;
                s.state = RunState::Ok;
            } else if refused {
                s.last_error = None;
                s.state = RunState::Ok;
            }
            s.version = entry.version.clone();
            s.sha256 = ready.verified.sha256.clone();
            s.warnings = ready.verified.warnings.clone();
            s.entry = print.to_string();
            if refused {
                News::works(&mut s.failing)
            } else {
                News::Nothing
            }
        };
        let news = self.change_state(slot, &entry.name, change).await?;
        self.tell(news, CONNECTOR, &entry.name).await;
        self.engine
            .audit(
                "system",
                "connector.loaded",
                &entry.name,
                json!({
                    "version": entry.version,
                    "sha256": ready.verified.sha256,
                    "tier": entry.tier,
                    "publisher": m.publisher,
                    "license": m.license,
                    "data_types": entry.data_types.as_ref().unwrap_or(&m.data_types),
                    "languages": m.languages,
                    "hosts": entry.hosts,
                    "secrets": entry.secrets,
                    "poll": m.poll,
                    "webhook": m.webhook,
                    "poll_seconds": entry.poll_seconds,
                    "warnings": ready.verified.warnings,
                }),
            )
            .await;
        Ok(())
    }

    async fn record_refused(
        &self,
        slot: &Slot,
        entry: &ConnectorEntry,
        print: &str,
        reason: &str,
    ) -> Result<()> {
        let now = self.engine.now();
        let change = |s: &mut ConnectorState| {
            let reason = Some(short(reason));
            // Another process, or this one before its last start.
            let known = s.state == RunState::Refused && s.entry == print && s.last_error == reason;
            s.version = entry.version.clone();
            s.sha256 = entry.sha256.to_ascii_lowercase();
            s.state = RunState::Refused;
            s.last_error = reason;
            s.warnings = Vec::new();
            s.entry = print.to_string();
            // When the refusal ends, the connector runs at once.
            s.failures = 0;
            s.last_run = None;
            match &s.last_error {
                Some(reason) if !known => News::refused(&mut s.failing, now, reason),
                _ => News::Nothing,
            }
        };
        let news = self.change_state(slot, &entry.name, change).await?;
        self.tell(news, CONNECTOR, &entry.name).await;
        self.engine
            .audit(
                "system",
                "connector.refused",
                &entry.name,
                json!({ "version": entry.version, "sha256": entry.sha256, "reason": short(reason) }),
            )
            .await;
        Ok(())
    }

    // -------------------------------------------------------------- polling

    /// One turn of one connector: load it when needed, poll it when it is due.
    async fn turn(
        self: &Arc<Self>,
        entry: &ConnectorEntry,
        cancel: &CancellationToken,
    ) -> Option<PollReport> {
        let mut report = PollReport {
            connector: entry.name.clone(),
            ..Default::default()
        };
        match self.try_turn(entry, cancel, &mut report).await {
            Ok(true) => Some(report),
            Ok(false) => None,
            Err(e) => {
                // The store does not answer: nothing can be recorded there.
                tracing::error!(connector = %entry.name, error = %e, "connector run failed");
                report.error = Some(e.to_string());
                Some(report)
            }
        }
    }

    /// True when the connector ran or was refused just now.
    async fn try_turn(
        self: &Arc<Self>,
        entry: &ConnectorEntry,
        cancel: &CancellationToken,
        report: &mut PollReport,
    ) -> Result<bool> {
        let slot = self.slot(&entry.name);
        let ready = match self.ready(&slot, entry, true).await? {
            (Ok(Some(ready)), _) => ready,
            (Ok(None), _) => return Ok(false),
            (Err(refusal), new) => {
                report.error = Some(refusal.reason);
                return Ok(new);
            }
        };
        if entry.poll_seconds == 0
            || !ready.verified.manifest.poll
            || !self.is_due(entry).await?
            || self.engine.flag("stop.ingest").await?
        {
            return Ok(false);
        }
        let Ok(_permit) = self.parallel.acquire().await else {
            return Ok(false);
        };
        // It can have waited here for a long time.
        if !self.still_allowed(entry, cancel).await || !self.lease(&entry.name).await? {
            return Ok(false);
        }
        // Another process may have polled while this one waited.
        let ran = if self.is_due(entry).await? {
            lock(&self.polling).insert(entry.name.clone());
            let polled = self.poll(&slot, entry, &ready, cancel, report).await;
            lock(&self.polling).remove(&entry.name);
            polled.map(|()| true)
        } else {
            Ok(false)
        };
        self.give_back(&entry.name).await;
        ran
    }

    /// True while the newest allowlist has this entry.
    async fn still_allowed(&self, entry: &ConnectorEntry, cancel: &CancellationToken) -> bool {
        self.has_newest_policy(cancel).await && self.allowed(&entry.name).as_ref() == Some(entry)
    }

    async fn lease(&self, name: &str) -> Result<bool> {
        let ttl = self.sandbox.config().limits.timeout + LEASE_MARGIN;
        self.engine
            .store
            .try_lease(&lease_name(name), &self.engine.instance, ttl)
            .await
    }

    /// Give the lease of a connector back: it ends now.
    async fn give_back(&self, name: &str) {
        let store = &self.engine.store;
        let _ = store
            .try_lease(&lease_name(name), &self.engine.instance, Duration::ZERO)
            .await;
    }

    async fn is_due(&self, entry: &ConnectorEntry) -> Result<bool> {
        let state = self.state(&entry.name).await?.unwrap_or_default();
        // The time between the starts of two polls.
        let normal = Duration::from_secs(entry.poll_seconds);
        let wait = normal.max(backoff(state.failures, self.config.max_backoff));
        Ok(is_over(wait, state.last_run, self.engine.now()))
    }

    async fn poll(
        &self,
        slot: &Slot,
        entry: &ConnectorEntry,
        ready: &Ready,
        cancel: &CancellationToken,
        report: &mut PollReport,
    ) -> Result<()> {
        let name = &entry.name;
        let started = self.engine.now();
        let start = |s: &mut ConnectorState| {
            s.last_run = Some(started);
            News::Nothing
        };
        self.change_state(slot, name, start).await?;
        let mut last_error = None;
        let batches = self.batches(entry, ready, cancel, report, &mut last_error);
        let result = no_panic(batches).await.and_then(|r| r);
        let now = self.engine.now();
        let error = result.as_ref().err().map(|e| short(&e.to_string()));
        let change = |s: &mut ConnectorState| {
            s.events += report.events as u64;
            s.refused_events += report.refused_events as u64;
            s.left_out_events += report.left_out_events as u64;
            match (&result, &error) {
                (Ok(Ended::Done), _) => {
                    s.state = RunState::Ok;
                    s.failures = 0;
                    s.last_success = Some(now);
                    s.last_error = last_error.take();
                    return News::works(&mut s.failing);
                }
                // Not a failure. The next pass goes on at once.
                (Ok(Ended::Interrupted), _) => s.last_run = None,
                (Ok(Ended::TakenOver), _) => {}
                (Err(_), error) => {
                    s.state = RunState::Error;
                    s.failures = s.failures.saturating_add(1);
                    s.last_error = error.clone();
                    let text = error.as_deref().unwrap_or_default();
                    return News::failed(&mut s.failing, now, text);
                }
            }
            News::Nothing
        };
        let news = self.change_state(slot, name, change).await?;
        self.tell(news, CONNECTOR, name).await;
        if let Err(e) = result {
            self.note_error(name, "poll", &e).await;
            report.error = Some(e.to_string());
        }
        Ok(())
    }

    /// Poll batch after batch while the connector says that more items wait.
    async fn batches(
        &self,
        entry: &ConnectorEntry,
        ready: &Ready,
        cancel: &CancellationToken,
        report: &mut PollReport,
        last_error: &mut Option<String>,
    ) -> Result<Ended> {
        let name = &entry.name;
        let store = &self.engine.store;
        for _ in 0..self.config.max_batches.max(1) {
            if cancel.is_cancelled()
                || !self.still_allowed(entry, cancel).await
                || self.engine.flag("stop.ingest").await?
            {
                return Ok(Ended::Interrupted);
            }
            if !self.lease(name).await? {
                return Ok(Ended::TakenOver);
            }
            let cursor = store
                .kv_get(CURSOR, name)
                .await?
                .and_then(|v| v.as_str().map(str::to_string));
            let batch = self
                .sandbox
                .poll(&ready.compiled, &ready.grant, cursor.as_deref())
                .await?;
            let mut submitted = match ready.ingest.submit_from(batch.events, &batch.secrets).await {
                Ok(s) => s,
                Err(Error::Unavailable(_))
                    if self.engine.flag("stop.ingest").await.unwrap_or(false) =>
                {
                    return Ok(Ended::Interrupted);
                }
                Err(e) => return Err(e),
            };
            submitted.refuse(batch.refused);
            report.batches += 1;
            report.events += submitted.accepted;
            report.refused_events += submitted.refused_count;
            report.left_out_events += batch.left_out;
            let bad = self.note_refused_events(name, &submitted);
            if let Some(text) = bad.await {
                *last_error = Some(text);
            }
            // A slow store can take longer than the lease. Then another
            // process went on, and this cursor would be older than its cursor.
            if !self.lease(name).await? {
                return Ok(Ended::TakenOver);
            }
            let moved = batch.cursor.is_some() && batch.cursor != cursor;
            if let Some(next) = batch.cursor.filter(|_| moved) {
                store.kv_put(CURSOR, name, json!(next)).await?;
            }
            if !batch.more {
                break;
            }
            if !moved {
                // The next call would give the same items again.
                return Err(Error::external(format!(
                    "{name}: the connector says that more items wait, but its cursor did not move"
                )));
            }
        }
        Ok(Ended::Done)
    }

    /// Put refused events on record: one line for each batch.
    async fn note_refused_events(&self, name: &str, submitted: &Submitted) -> Option<String> {
        let (id, reason) = submitted.refused.first()?;
        let text = short(&format!(
            "events that are too large or have bad fields were not submitted ({}); the first is {id:?}: {reason}",
            submitted.refused_count
        ));
        self.note_error(name, EVENTS, &Error::Invalid(text.clone()))
            .await;
        Some(text)
    }

    async fn note_error(&self, name: &str, what: &str, e: &Error) {
        let text = short(&e.to_string());
        tracing::warn!(connector = %name, what, error = %text, "connector error");
        self.engine
            .audit(
                "system",
                "error.connector",
                name,
                json!({ "error": text, "code": e.code(), "in": what }),
            )
            .await;
    }

    // ------------------------------------------------------------- webhooks

    /// Check that a connector can take a webhook call now: the newest policy
    /// allows it, it serves webhooks, the emergency stop is off, and the rate
    /// limit has room. The HTTP route calls this before it reads the request body.
    pub async fn admit_webhook(
        self: &Arc<Self>,
        name: &str,
    ) -> std::result::Result<(), WebhookError> {
        self.allowed_hook(name)?;
        let slot = self.slot(name);
        let taken = lock(&slot.bucket).take(self.config.webhook_per_minute, Instant::now());
        taken.map_err(WebhookError::Busy)?;
        // A policy that cannot be read can have taken the connector away.
        if !self.has_newest_policy(&CancellationToken::new()).await {
            return Err(WebhookError::Unavailable);
        }
        let entry = self.allowed_hook(name)?;
        self.hook(&slot, &entry).await?;
        // Without an answer of the store the stop counts as set.
        if self.engine.flag("stop.ingest").await.unwrap_or(true) {
            return Err(WebhookError::Unavailable);
        }
        Ok(())
    }

    fn allowed_hook(&self, name: &str) -> std::result::Result<ConnectorEntry, WebhookError> {
        self.allowed(name)
            .ok_or_else(|| match self.engine.loaded().has_policy {
                true => WebhookError::NotFound,
                // Nobody knows yet what is allowed.
                false => WebhookError::Unavailable,
            })
    }

    /// The loaded connector for a webhook call.
    async fn hook(
        self: &Arc<Self>,
        slot: &Arc<Slot>,
        entry: &ConnectorEntry,
    ) -> std::result::Result<Arc<Ready>, WebhookError> {
        match self.ready(slot, entry, false).await {
            Ok((Ok(Some(ready)), _)) if ready.verified.manifest.webhook => Ok(ready),
            Ok((Err(refusal), _)) if refusal.retry => {
                let e = Error::Unavailable(refusal.reason);
                self.webhook_failed(slot, &entry.name, HOOK_LOAD, &e).await;
                Err(WebhookError::Unavailable)
            }
            Ok(_) => Err(WebhookError::NotFound),
            Err(e) => {
                tracing::error!(connector = %entry.name, error = %e, "cannot load the connector");
                Err(WebhookError::Unavailable)
            }
        }
    }

    /// Give a webhook call to a connector and submit the events it returns.
    /// Call [`Runner::admit_webhook`] first.
    pub async fn webhook(
        self: &Arc<Self>,
        name: &str,
        call: WebhookCall,
    ) -> std::result::Result<WebhookReply, WebhookError> {
        let entry = self.allowed_hook(name)?;
        let slot = self.slot(name);
        let ready = self.hook(&slot, &entry).await?;
        let Ok(_permit) = slot.webhooks.try_acquire() else {
            return Err(WebhookError::Busy(Duration::from_secs(1)));
        };
        let outcome = async {
            let mut reply = self
                .sandbox
                .webhook(&ready.compiled, &ready.grant, call)
                .await
                .map_err(|e| (WebhookError::Failed, e))?;
            // The service gets its answer only after the events are safe, so
            // it sends the call again when this fails.
            let mut submitted = ready
                .ingest
                .submit_from(std::mem::take(&mut reply.events), &reply.secrets)
                .await
                .map_err(|e| (WebhookError::Unavailable, e))?;
            submitted.refuse(std::mem::take(&mut reply.refused));
            Ok((reply, submitted))
        };
        let outcome = no_panic(outcome)
            .await
            .unwrap_or_else(|e| Err((WebhookError::Failed, e)));
        match outcome {
            Ok((reply, submitted)) => {
                let bad = self.note_refused_events(name, &submitted).await;
                let now = self.engine.now();
                // A refused call is not a call that worked. Anyone can send
                // one, and the real ones look the same when a secret changed.
                let worked = reply.status < 400;
                let change = |s: &mut ConnectorState| {
                    s.events += submitted.accepted as u64;
                    s.refused_events += submitted.refused_count as u64;
                    s.left_out_events += reply.left_out as u64;
                    if !worked {
                        return News::Nothing;
                    }
                    s.last_webhook = Some(now);
                    s.last_webhook_error_in = bad.as_ref().map(|_| EVENTS.into());
                    s.last_webhook_error = bad;
                    News::works(&mut s.webhook_failing)
                };
                let counts = submitted.accepted + submitted.refused_count + reply.left_out;
                if worked || counts > 0 {
                    match self.change_state(&slot, name, change).await {
                        Ok(news) => self.tell(news, ITS_WEBHOOK, name).await,
                        Err(e) => {
                            tracing::warn!(connector = %name, error = %e, "cannot save the connector state");
                        }
                    }
                }
                if !worked {
                    let e = Error::external(format!("the connector answered {}", reply.status));
                    self.webhook_failed(&slot, name, HOOK_ANSWER, &e).await;
                }
                Ok(reply)
            }
            Err((kind, e)) => {
                let what = match kind {
                    WebhookError::Unavailable => HOOK_SUBMIT,
                    _ => HOOK_CALL,
                };
                self.webhook_failed(&slot, name, what, &e).await;
                Err(kind)
            }
        }
    }

    /// Record a failed webhook call. It never changes the poll schedule:
    /// anyone who knows the address can send a bad call.
    async fn webhook_failed(&self, slot: &Slot, name: &str, what: &'static str, e: &Error) {
        tracing::debug!(connector = %name, what, error = %e, "webhook call failed");
        let record = {
            let mut at = lock(&slot.webhook_error_at);
            let last = at.get(what);
            let due = last.is_none_or(|t| t.elapsed() >= WEBHOOK_ERROR_EVERY);
            if due {
                at.insert(what, Instant::now());
            }
            due
        };
        if record {
            self.note_error(name, what, e).await;
            let text = short(&e.to_string());
            let now = self.engine.now();
            let change = |s: &mut ConnectorState| {
                let known = s.last_webhook_error_in.as_deref();
                if is_ours(what) || !known.is_some_and(is_ours) {
                    s.last_webhook_error = Some(text);
                    s.last_webhook_error_in = Some(what.into());
                }
                let text = s.last_webhook_error.as_deref().unwrap_or_default();
                News::failed(&mut s.webhook_failing, now, text)
            };
            if let Ok(news) = self.change_state(slot, name, change).await {
                self.tell(news, ITS_WEBHOOK, name).await;
            }
        }
    }
}

fn joined_report(
    joined: std::result::Result<Option<PollReport>, tokio::task::JoinError>,
) -> Option<PollReport> {
    match joined {
        Ok(report) => report,
        Err(e) => {
            tracing::error!(error = %e, "a connector task stopped");
            None
        }
    }
}

/// Run the work for one source. A panic becomes an error, so
/// that it goes on record like every other failure and the lease comes back.
pub(crate) async fn no_panic<T>(work: impl Future<Output = T>) -> Result<T> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .map_err(|_| Error::internal("the server failed while it worked for this source"))
}

/// The wait after this number of failures in a row.
pub(crate) fn backoff(failures: u32, max: Duration) -> Duration {
    match failures {
        0 => Duration::ZERO,
        n => FIRST_BACKOFF.saturating_mul(1 << (n - 1).min(20)).min(max),
    }
}

/// True when a wait that began at `start` is over. Without a start there is
/// no wait.
pub(crate) fn is_over(wait: Duration, start: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    start.is_none_or(|start| {
        let passed = now - start;
        // A start in the future means that the clock moved back.
        passed < chrono::Duration::zero() || passed.to_std().is_ok_and(|p| p >= wait)
    })
}

/// The store lease that a process holds while it polls a connector.
fn lease_name(connector: &str) -> String {
    format!("connector/{connector}")
}

/// A hash of the whole entry: any change of it loads the connector again.
fn fingerprint(entry: &ConnectorEntry) -> Result<String> {
    Ok(sha256_hex(serde_json::to_vec(entry)?))
}

fn log_loaded(entry: &ConnectorEntry, outcome: &Outcome) {
    let (name, version) = (&entry.name, &entry.version);
    match outcome {
        Ok(Some(ready)) => {
            for warning in &ready.verified.warnings {
                tracing::warn!(connector = %name, "{warning}");
            }
            tracing::info!(connector = %name, %version, "connector loaded");
        }
        Ok(None) => {}
        Err(r) => tracing::error!(connector = %name, reason = %r.reason, "connector refused"),
    }
}

pub(crate) fn short(text: &str) -> String {
    crate::sandbox::cut(text, MAX_ERROR_BYTES)
}

/// Look for the file with a sha256. Gives the new index, the bytes when the
/// file is there, and the number of files read. The bytes are hashed again
/// after the read, so the index can never vouch for a changed file.
fn search(
    dir: &Path,
    old: FileIndex,
    want: &str,
) -> (FileIndex, std::result::Result<Option<Vec<u8>>, String>, u32) {
    let mut index = FileIndex::new();
    let mut found = None;
    let mut reads = 0;
    let list = match std::fs::read_dir(dir) {
        Ok(l) => l,
        Err(e) => {
            let text = format!("cannot read the packages folder: {}", e.kind());
            return (index, Err(text), reads);
        }
    };
    let mut paths: Vec<PathBuf> = list
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "wasm"))
        .collect();
    paths.sort();
    for path in paths {
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        if !meta.is_file() || meta.len() > MAX_PACKAGE_BYTES {
            continue;
        }
        let stamp = (meta.len(), meta.modified().ok());
        let known = old
            .get(&path)
            .filter(|(len, at, _)| (*len, *at) == stamp && at.is_some())
            .map(|(_, _, sha)| sha.clone());
        let sha = match known {
            Some(sha) if sha != want || found.is_some() => sha,
            _ => {
                let Ok(bytes) = std::fs::read(&path) else {
                    continue;
                };
                reads += 1;
                let sha = package::digest(&bytes);
                if sha == want {
                    found = Some(bytes);
                }
                sha
            }
        };
        index.insert(path, (stamp.0, stamp.1, sha));
    }
    (index, Ok(found), reads)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bucket_refills_with_time() {
        let start = Instant::now();
        let mut b = Bucket {
            tokens: 2.0,
            at: start,
        };
        assert!(b.take(60, start).is_ok());
        assert!(b.take(60, start).is_ok());
        let wait = b.take(60, start).unwrap_err();
        assert!(wait <= Duration::from_secs(1) && wait > Duration::from_millis(900));
        assert!(b.take(60, start + Duration::from_millis(1100)).is_ok());
        // It never holds more than one minute of calls.
        let later = start + Duration::from_secs(3600);
        for _ in 0..60 {
            assert!(b.take(60, later).is_ok());
        }
        assert!(b.take(60, later).is_err());
    }

    #[test]
    fn package_files_are_found_by_hash_and_read_once() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.wasm"), b"one").unwrap();
        std::fs::write(dir.path().join("b.wasm"), b"two").unwrap();
        std::fs::write(dir.path().join("notes.txt"), b"three").unwrap();
        let (index, found, reads) = search(dir.path(), FileIndex::new(), &package::digest(b"two"));
        assert_eq!(found.unwrap().unwrap(), b"two");
        assert_eq!((index.len(), reads), (2, 2));
        // Not there: the index answers, no file is read again.
        let (index, found, reads) = search(dir.path(), index, &package::digest(b"three"));
        assert_eq!((found.unwrap(), reads), (None, 0));
        // A file whose content changed behind the index is not trusted.
        let stamp = std::fs::metadata(dir.path().join("a.wasm")).unwrap();
        std::fs::write(dir.path().join("a.wasm"), b"ONE").unwrap();
        std::fs::File::options()
            .write(true)
            .open(dir.path().join("a.wasm"))
            .unwrap()
            .set_modified(stamp.modified().unwrap())
            .unwrap();
        let (_, found, _) = search(dir.path(), index, &package::digest(b"one"));
        assert_eq!(found.unwrap(), None);
        // No folder is an error with a reason.
        let gone = dir.path().join("gone");
        assert!(search(&gone, FileIndex::new(), "x").1.is_err());
    }

    #[test]
    fn config_has_defaults_for_every_field() {
        let c: RunnerConfig = serde_json::from_str(r#"{ "tick": 0.5 }"#).unwrap();
        assert_eq!(c.packages, default_packages());
        assert_eq!(c.tick, Duration::from_millis(500));
        assert_eq!(c.max_batches, RunnerConfig::default().max_batches);
        assert!(serde_json::from_str::<RunnerConfig>(r#"{ "tik": 1 }"#).is_err());
    }
}
