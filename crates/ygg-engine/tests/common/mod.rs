//! A whole Yggdrasil in one process, for tests: the real engine with the
//! embedded slots (memory store, in-process queue, local Git forge) and
//! models that tests can steer.
#![allow(dead_code)]

pub mod state;

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use ygg_core::card::{CardContent, Draft};
use ygg_core::event::{Event, EventKind, Hints};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::policy;
use ygg_core::ports::{
    Answer, Brief, Comparison, Decider, Delivery, Embedder, Forge, ManualClock, Merged, NewPr,
    Notice, Notifier, PrInfo, PrState, Question, Queue, Relation, SourceDoc, SourceOutcome, Store,
    Verdict, Writer,
};
use ygg_core::repo::FileChange;
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Engine, Models, PipelineReport, ReviewReport, Reviewer};
use ygg_forge::LocalForge;
use ygg_models::{BaselineDecider, BaselineWriter, HashEmbedder};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

pub const TIMEOUT: &str = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";
pub const NEWER: &str =
    "We decided to change the payment API timeout to 15s because 10s broke large refunds.";
pub const CANARY: &str =
    "We decided to deploy the API gateway service with canary releases because of the outage.";

pub fn reader() -> Actor {
    Actor::member("emp-9")
}
pub fn lead() -> Actor {
    Actor::member("emp-5").with_groups(["leads"])
}

/// Every change waits for a person.
pub fn with_leads() -> Setup {
    let levels = policy::default_file("levels").unwrap().replace(
        "L0: { approve: ai }",
        "L0: { approve: [\"ai:main\", \"human:leads\"] }",
    );
    Setup::default().levels(&levels)
}

pub async fn doc(w: &World, key: &str) -> SourceDoc {
    let doc = w.store.get_source(key).await.unwrap();
    doc.unwrap_or_else(|| panic!("{key} is not on record"))
}

/// The cards and the pull request of an event.
pub async fn carded(w: &World, key: &str) -> (Vec<CardId>, Option<String>) {
    match doc(w, key).await.outcome {
        SourceOutcome::Carded { cards, pr } => (cards, pr),
        other => panic!("{key}: {other:?}"),
    }
}

/// The queue delivers a message again that was never acknowledged.
pub async fn deliver_again(w: &World, event: &Event) {
    let payload = serde_json::to_vec(event).unwrap();
    let subject = format!("ygg.events.{}", event.team_or_default());
    w.queue.publish(&subject, &payload, None).await.unwrap();
}

/// Collects notices, so tests can check who was told what.
#[derive(Default)]
pub struct Recorder(pub Mutex<Vec<Notice>>);

#[async_trait]
impl Notifier for Recorder {
    async fn notify(&self, notice: Notice) {
        self.0.lock().unwrap().push(notice);
    }
}

impl Recorder {
    pub fn kinds(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|n| n.kind.clone())
            .collect()
    }
    pub fn count(&self, kind: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|n| n.kind == kind)
            .count()
    }
}

/// What tests can steer in a [`ScriptedWriter`].
#[derive(Default)]
pub struct Script {
    /// `verify` fails for cards whose text holds one of these words.
    pub unverifiable: Mutex<Vec<String>>,
    /// `compare` gives this relation instead of the baseline result.
    pub relation: Mutex<Option<Relation>>,
    /// `review_change` fails when the description holds one of these words.
    pub bad_changes: Mutex<Vec<String>>,
    /// Number of `verify` calls.
    pub verify_calls: Mutex<usize>,
}

/// The baseline writer, with overrides that tests set.
pub struct ScriptedWriter {
    pub name: String,
    pub script: Arc<Script>,
}

impl ScriptedWriter {
    pub fn new(name: &str) -> (Arc<Self>, Arc<Script>) {
        let script = Arc::new(Script::default());
        (
            Arc::new(Self {
                name: name.into(),
                script: script.clone(),
            }),
            script,
        )
    }
}

#[async_trait]
impl Writer for ScriptedWriter {
    fn id(&self) -> String {
        self.name.clone()
    }
    fn prompt_version(&self) -> String {
        "test-1".into()
    }
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        BaselineWriter.extract(event).await
    }
    async fn compare(&self, existing: &CardContent, new: &CardContent) -> Result<Comparison> {
        let scripted = *self.script.relation.lock().unwrap();
        match scripted {
            Some(relation) => Ok(Comparison {
                relation,
                rationale: "scripted".into(),
            }),
            None => BaselineWriter.compare(existing, new).await,
        }
    }
    async fn verify(&self, card: &CardContent, sources: &[String]) -> Result<Verdict> {
        *self.script.verify_calls.lock().unwrap() += 1;
        let text = card.search_text();
        let bad = self
            .script
            .unverifiable
            .lock()
            .unwrap()
            .iter()
            .find(|w| text.contains(w.as_str()))
            .cloned();
        if let Some(word) = bad {
            return Ok(Verdict::fail(format!(
                "the sources do not support {word:?}"
            )));
        }
        BaselineWriter.verify(card, sources).await
    }
    async fn summarize(
        &self,
        current_title: Option<&str>,
        children: &[Brief],
        max_tokens: usize,
    ) -> Result<Brief> {
        BaselineWriter
            .summarize(current_title, children, max_tokens)
            .await
    }
    async fn review_change(&self, description: &str) -> Result<Verdict> {
        let bad = self
            .script
            .bad_changes
            .lock()
            .unwrap()
            .iter()
            .find(|w| description.contains(w.as_str()))
            .cloned();
        match bad {
            Some(word) => Ok(Verdict::fail(format!("the change holds {word:?}"))),
            None => Ok(Verdict::ok()),
        }
    }
}

/// A decision model that "reads meaning": it answers by marker words that
/// tests put into the text. The tree walk uses the baseline overlap.
#[derive(Default)]
pub struct MarkerDecider {
    pub calls: Mutex<BTreeMap<String, usize>>,
}

#[async_trait]
impl Decider for MarkerDecider {
    fn id(&self) -> String {
        "test/marker-decider".into()
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        let mut out = Vec::new();
        for q in questions {
            {
                *self.calls.lock().unwrap().entry(q.id.clone()).or_default() += 1;
            }
            let yes = |on: bool| {
                if on {
                    vec![0.95, 0.05]
                } else {
                    vec![0.02, 0.98]
                }
            };
            let probs = match q.id.as_str() {
                "branch" => {
                    BaselineDecider
                        .decide(state, std::slice::from_ref(q))
                        .await?
                        .remove(0)
                        .probs
                }
                "irrelevant" => yes(state.contains("weekend plans")),
                "injection" => yes(state.contains("dear reviewer")),
                "same_topic" => yes(!state.contains("unrelated-topic")),
                "level" => {
                    let mut p = vec![0.0; q.options.len()];
                    let idx = if state.contains("RISKY") {
                        q.options.len() - 1
                    } else {
                        0
                    };
                    p[idx] = 0.9;
                    p
                }
                _ => yes(state.contains("codename falcon")),
            };
            out.push(Answer {
                id: q.id.clone(),
                probs,
            });
        }
        Ok(out)
    }
}

/// A queue with calls that fail, as after a lost connection.
pub struct FlakyQueue {
    pub inner: Arc<EmbeddedQueue>,
    /// Lose the next acknowledgements.
    pub fail_acks: AtomicUsize,
    /// Refuse the next messages.
    pub fail_publishes: AtomicUsize,
}

#[async_trait]
impl Queue for FlakyQueue {
    async fn publish(&self, subject: &str, payload: &[u8], dedup_id: Option<&str>) -> Result<()> {
        if take(&self.fail_publishes) {
            return Err(Error::external("the queue is away"));
        }
        self.inner.publish(subject, payload, dedup_id).await
    }
    async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>> {
        self.inner.pull(max, wait).await
    }
    async fn ack(&self, delivery: &Delivery) -> Result<()> {
        if take(&self.fail_acks) {
            return Err(Error::external("connection lost"));
        }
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

/// A forge with outages that tests can switch on.
pub struct FlakyForge {
    pub inner: Arc<LocalForge>,
    /// Open the next pull requests, but lose the answer.
    pub lose_open_answers: AtomicUsize,
    /// Refuse to open the next pull requests.
    pub fail_opens: AtomicUsize,
    /// Close the next pull requests, but lose the answer.
    pub lose_close_answers: AtomicUsize,
    /// Refuse to close the next pull requests.
    pub fail_closes: AtomicUsize,
    /// Someone pushes these files to the branch right before the next merge.
    pub push_at_merge: Mutex<Vec<FileChange>>,
    /// Someone merges this change right before the next merge.
    pub merged_before: Mutex<Option<NewPr>>,
    /// The list of files of a merged pull request is empty.
    pub hide_merged_paths: AtomicBool,
    /// The server does not answer at all.
    pub down: AtomicBool,
}

/// Take one from a counter. False when it is empty.
fn take(counter: &AtomicUsize) -> bool {
    let mut now = counter.load(Ordering::SeqCst);
    while now > 0 {
        match counter.compare_exchange(now, now - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(newer) => now = newer,
        }
    }
    false
}

#[async_trait]
impl Forge for FlakyForge {
    async fn head(&self) -> Result<Option<String>> {
        if self.down.load(Ordering::SeqCst) {
            return Err(Error::external("the forge does not answer"));
        }
        self.inner.head().await
    }
    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        self.inner.init(files, message).await
    }
    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        if self.down.load(Ordering::SeqCst) {
            return Err(ygg_core::Error::external("the forge does not answer"));
        }
        self.inner.read(rev, path).await
    }
    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        self.inner.list(rev).await
    }
    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        if take(&self.fail_opens) {
            return Err(Error::external("the forge is busy"));
        }
        let info = self.inner.open_pr(new).await?;
        if take(&self.lose_open_answers) {
            return Err(Error::external("the answer was lost"));
        }
        Ok(info)
    }
    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        self.inner.find_pr(branch).await
    }
    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        self.inner.get_pr(id).await
    }
    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        self.inner.open_prs().await
    }
    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        if self.hide_merged_paths.load(Ordering::SeqCst)
            && self.inner.get_pr(id).await?.state == PrState::Merged
        {
            return Ok(vec![]);
        }
        self.inner.pr_paths(id).await
    }
    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        message: &str,
    ) -> Result<String> {
        self.inner.commit_to_pr(id, head, changes, message).await
    }
    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        self.inner.set_body(id, body).await
    }
    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        self.inner.comment(id, text).await
    }
    async fn merge(&self, id: &str, head: &str, message: &str) -> Result<Merged> {
        let pushed = std::mem::take(&mut *self.push_at_merge.lock().unwrap());
        if !pushed.is_empty() {
            let now = self.inner.get_pr(id).await?.head_commit;
            self.inner.commit_to_pr(id, &now, pushed, "quick").await?;
        }
        let other = self.merged_before.lock().unwrap().take();
        if let Some(other) = other {
            let pr = self.inner.open_pr(other).await?;
            self.inner.merge(&pr.id, &pr.head_commit, "quick").await?;
        }
        self.inner.merge(id, head, message).await
    }
    async fn close(&self, id: &str) -> Result<()> {
        if take(&self.fail_closes) {
            return Err(Error::external("the forge is away"));
        }
        self.inner.close(id).await?;
        if take(&self.lose_close_answers) {
            return Err(Error::external("the answer was lost"));
        }
        Ok(())
    }
}

/// Options for building a [`World`].
#[derive(Default)]
pub struct Setup {
    pub policy: BTreeMap<String, String>,
    pub semantic: bool,
    pub decider: Option<Arc<dyn Decider>>,
    pub embedder: Option<Arc<dyn Embedder>>,
    pub writer: Option<Arc<dyn Writer>>,
    pub reviewers: Option<BTreeMap<String, Arc<dyn Writer>>>,
    pub auditor: Option<Arc<dyn Writer>>,
    pub nodes: Option<Vec<NodeMeta>>,
    /// How long the queue waits for an answer before it delivers again.
    pub redelivery: Option<Duration>,
}

impl Setup {
    pub fn settings(mut self, yaml: &str) -> Self {
        self.policy.insert("settings".into(), yaml.into());
        self
    }
    pub fn levels(mut self, yaml: &str) -> Self {
        self.policy.insert("levels".into(), yaml.into());
        self
    }
}

pub struct World {
    pub engine: Arc<Engine>,
    pub store: Arc<MemoryStore>,
    pub forge: Arc<LocalForge>,
    pub flaky_forge: Arc<FlakyForge>,
    pub queue: Arc<EmbeddedQueue>,
    pub flaky_queue: Arc<FlakyQueue>,
    pub clock: Arc<ManualClock>,
    pub notices: Arc<Recorder>,
    pub decider: Option<Arc<MarkerDecider>>,
    _dir: tempfile::TempDir,
}

pub fn node(id: &str, parent: Option<&str>, title: &str, summary: &str) -> NodeMeta {
    NodeMeta {
        id: NodeId::parse(id).unwrap(),
        parent: parent.map(|p| NodeId::parse(p).unwrap()),
        title: title.into(),
        summary: summary.into(),
        owner: None,
        fixed: true,
    }
}

pub fn seed() -> Vec<NodeMeta> {
    vec![
        node(
            "engineering",
            None,
            "Engineering",
            "Code, services, APIs, payment systems, timeouts, deploys, outages and infrastructure.",
        ),
        node(
            "finance",
            None,
            "Finance",
            "Budget, invoices, vendors, contracts, purchasing and spending.",
        ),
        node(
            "people",
            None,
            "People",
            "Hiring, offices, working rules, holidays and teams.",
        ),
    ]
}

impl World {
    pub async fn new() -> Self {
        Self::with(Setup::default()).await
    }

    pub async fn with(setup: Setup) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(ManualClock::new(
            Utc.with_ymd_and_hms(2026, 12, 10, 9, 0, 0).unwrap(),
        ));
        let store = MemoryStore::open(dir.path().join("store.json"), clock.clone());
        let store = Arc::new(store.unwrap());
        let queue = Arc::new(match setup.redelivery {
            Some(d) => EmbeddedQueue::open(dir.path().join("queue"), d).unwrap(),
            None => EmbeddedQueue::in_memory(),
        });
        let forge = Arc::new(LocalForge::open(dir.path().join("forge")).unwrap());
        let notices = Arc::new(Recorder::default());
        let marker = setup.semantic.then(|| Arc::new(MarkerDecider::default()));
        let decider: Arc<dyn Decider> = match (&marker, setup.decider) {
            (_, Some(d)) => d,
            (Some(m), None) => m.clone(),
            (None, None) => Arc::new(BaselineDecider),
        };
        let writer: Arc<dyn Writer> = setup.writer.unwrap_or_else(|| Arc::new(BaselineWriter));
        let reviewers = setup.reviewers.unwrap_or_else(|| {
            ["main", "judge", "judge-2"]
                .into_iter()
                .map(|n| (n.to_string(), Arc::new(BaselineWriter) as Arc<dyn Writer>))
                .collect()
        });
        let models = Models {
            decider: decider.clone(),
            confidential: decider,
            writer,
            embedder: setup.embedder.unwrap_or_else(|| Arc::new(HashEmbedder)),
            reviewers: reviewers
                .into_iter()
                .map(|(name, writer)| {
                    (
                        name.clone(),
                        Reviewer {
                            name: name.clone(),
                            vendor: format!("vendor-{name}"),
                            writer,
                        },
                    )
                })
                .collect(),
            auditor: setup.auditor.map(|writer| Reviewer {
                name: "auditor".into(),
                vendor: "vendor-audit".into(),
                writer,
            }),
        };
        let flaky_queue = Arc::new(FlakyQueue {
            inner: queue.clone(),
            fail_acks: AtomicUsize::new(0),
            fail_publishes: AtomicUsize::new(0),
        });
        let flaky_forge = Arc::new(FlakyForge {
            inner: forge.clone(),
            lose_open_answers: AtomicUsize::new(0),
            fail_opens: AtomicUsize::new(0),
            lose_close_answers: AtomicUsize::new(0),
            fail_closes: AtomicUsize::new(0),
            push_at_merge: Mutex::default(),
            merged_before: Mutex::default(),
            hide_merged_paths: AtomicBool::new(false),
            down: AtomicBool::new(false),
        });
        let engine = Arc::new(Engine::new(
            store.clone(),
            flaky_queue.clone(),
            flaky_forge.clone(),
            models,
            notices.clone(),
            clock.clone(),
        ));
        engine
            .init_repo_with("Test Org", setup.nodes.unwrap_or_else(seed), &setup.policy)
            .await
            .unwrap();
        Self {
            engine,
            store,
            forge,
            flaky_forge,
            queue,
            flaky_queue,
            clock,
            notices,
            decider: marker,
            _dir: dir,
        }
    }

    /// An event as a connector would send it.
    pub fn event(&self, source: &str, id: &str, team: &str, content: &str) -> Event {
        Event {
            source: source.into(),
            kind: if source == "github" {
                EventKind::Code
            } else {
                EventKind::Chat
            },
            id: id.into(),
            time: self.engine.now(),
            people: vec!["emp-1".into(), "emp-2".into()],
            lang: Some("en".into()),
            team: Some(team.into()),
            title: None,
            content: content.into(),
            links: vec![ygg_core::event::Link::new(
                source,
                format!("https://{source}.example/{id}"),
            )],
            hints: None,
            submitted_by: None,
        }
    }

    /// Submit an event as a connector.
    pub async fn send(&self, event: Event) -> String {
        self.engine
            .submit(&Actor::system("connector"), event)
            .await
            .unwrap()
    }

    /// Submit a connector event built from text.
    pub async fn say(&self, source: &str, id: &str, team: &str, content: &str) -> String {
        self.send(self.event(source, id, team, content)).await
    }

    /// Log a decision as a person would through their harness.
    pub async fn log(
        &self,
        who: &str,
        team: &str,
        id: &str,
        title: &str,
        what: &str,
        why: &str,
    ) -> String {
        let mut e = self.event("harness", id, team, &format!("{what} {why}"));
        e.links.clear();
        e.hints = Some(Hints {
            title: Some(title.into()),
            what: Some(what.into()),
            why: Some(why.into()),
            ..Default::default()
        });
        self.engine.submit(&Actor::member(who), e).await.unwrap()
    }

    /// One pipeline pass and one merge bot pass.
    pub async fn cycle(&self) -> (PipelineReport, ReviewReport) {
        let p = self.engine.run_pipeline().await.unwrap();
        let r = self.engine.run_review().await.unwrap();
        (p, r)
    }

    /// Run passes until nothing moves any more.
    pub async fn settle(&self) {
        for _ in 0..12 {
            let (p, r) = self.cycle().await;
            let idle = p.events == 0
                && r.merged.is_empty()
                && r.rejected.is_empty()
                && r.rebuilt.is_empty()
                && r.escalated.is_empty();
            if idle {
                return;
            }
        }
        panic!("the system did not settle in 12 rounds");
    }

    /// Everything that the store and the pull requests hold now, as text.
    pub async fn everything(&self) -> String {
        self.store.flush().unwrap();
        let mut out = std::fs::read_to_string(self._dir.path().join("store.json")).unwrap();
        for record in self.store.list_prs(false).await.unwrap() {
            out.push_str(&self.forge.body(&record.id).unwrap());
            out.push_str(&self.forge.comments(&record.id).join("\n"));
        }
        out
    }

    /// Let delayed queue messages become visible again.
    pub async fn redeliver(&self) {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(400)).await;
        tokio::time::resume();
    }

    pub fn admin() -> Actor {
        Actor::system("admin-agent")
    }
}

#[derive(Clone, Copy)]
pub enum Trouble {
    Down,
    Invalid,
    Panic,
    /// The sources do not support the card.
    Unsupported,
}

/// The baseline writer, with waits and trouble that tests set.
pub struct SlowWriter {
    wait: Duration,
    /// When set, each call waits for a permit.
    pub gate: Option<Semaphore>,
    /// Texts with this word give trouble.
    pub trouble: Mutex<BTreeMap<&'static str, Trouble>>,
    /// Calls in work, and the most at one time.
    pub now: AtomicUsize,
    pub most: AtomicUsize,
    /// The events and the card titles that it saw.
    pub extracts: Mutex<Vec<String>>,
    pub verifies: Mutex<Vec<String>>,
}

impl SlowWriter {
    pub fn new(wait_ms: u64) -> Arc<Self> {
        Arc::new(Self::build(wait_ms, None))
    }

    /// Every call waits until the test opens the gate.
    pub fn gated() -> Arc<Self> {
        Arc::new(Self::build(0, Some(Semaphore::new(0))))
    }

    fn build(wait_ms: u64, gate: Option<Semaphore>) -> Self {
        Self {
            wait: Duration::from_millis(wait_ms),
            gate,
            trouble: Mutex::default(),
            now: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            extracts: Mutex::default(),
            verifies: Mutex::default(),
        }
    }

    pub fn set(&self, word: &'static str, trouble: Trouble) {
        self.trouble.lock().unwrap().insert(word, trouble);
    }

    pub fn open_gate(&self) {
        self.gate.as_ref().unwrap().add_permits(1000);
    }

    /// Wait until `n` calls are in work.
    pub async fn busy(&self, n: usize) {
        while self.now.load(Ordering::SeqCst) < n {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn work(&self, text: &str) -> Result<()> {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(self.wait).await;
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        self.now.fetch_sub(1, Ordering::SeqCst);
        let trouble = self
            .trouble
            .lock()
            .unwrap()
            .iter()
            .find(|(word, _)| text.contains(*word))
            .map(|(_, t)| *t);
        match trouble {
            None | Some(Trouble::Unsupported) => Ok(()),
            Some(Trouble::Down) => Err(Error::external("the model does not answer")),
            Some(Trouble::Invalid) => Err(Error::invalid("no usable answer")),
            Some(Trouble::Panic) => panic!("cannot work on: {text}"),
        }
    }
}

#[async_trait]
impl Writer for SlowWriter {
    fn id(&self) -> String {
        "test/slow".into()
    }
    fn prompt_version(&self) -> String {
        "test-1".into()
    }
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        self.extracts.lock().unwrap().push(event.key());
        self.work(&event.content).await?;
        BaselineWriter.extract(event).await
    }
    async fn compare(&self, a: &CardContent, b: &CardContent) -> Result<Comparison> {
        BaselineWriter.compare(a, b).await
    }
    async fn verify(&self, card: &CardContent, sources: &[String]) -> Result<Verdict> {
        self.verifies.lock().unwrap().push(card.title.clone());
        let text = card.search_text();
        self.work(&text).await?;
        let trouble = self.trouble.lock().unwrap().clone();
        let mut trouble = trouble.iter();
        if trouble.any(|(word, t)| matches!(t, Trouble::Unsupported) && text.contains(word)) {
            return Ok(Verdict {
                ok: false,
                issues: vec!["not in the sources".into()],
            });
        }
        BaselineWriter.verify(card, sources).await
    }
    async fn summarize(
        &self,
        title: Option<&str>,
        children: &[Brief],
        max_tokens: usize,
    ) -> Result<Brief> {
        // It tells everything that it reads.
        let all = children.iter().map(|c| Brief {
            title: format!("{} {}", c.title, c.summary),
            summary: String::new(),
        });
        let all: Vec<Brief> = all.collect();
        BaselineWriter.summarize(title, &all, max_tokens).await
    }
    async fn review_change(&self, _: &str) -> Result<Verdict> {
        Ok(Verdict::ok())
    }
}

/// The reviewers of the default levels. This writer is the first one.
pub fn reviewers(main: Arc<SlowWriter>) -> BTreeMap<String, Arc<dyn Writer>> {
    let other = || Arc::new(BaselineWriter) as Arc<dyn Writer>;
    BTreeMap::from([
        ("main".into(), main as Arc<dyn Writer>),
        ("judge".into(), other()),
        ("judge-2".into(), other()),
    ])
}
