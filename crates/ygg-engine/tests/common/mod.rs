//! A whole Yggdrasil in one process, for tests: the real engine with the
//! embedded slots (memory store, in-process queue, local Git forge) and
//! models that tests can steer.
#![allow(dead_code)]

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use ygg_core::Result;
use ygg_core::card::{CardContent, Draft};
use ygg_core::event::{Event, EventKind, Hints};
use ygg_core::ids::NodeId;
use ygg_core::ports::{
    Answer, Brief, Comparison, Decider, Delivery, Embedder, Forge, ManualClock, Merged, NewPr,
    Notice, Notifier, PrInfo, Question, Queue, Relation, Verdict, Writer,
};
use ygg_core::repo::FileChange;
use ygg_core::tree::NodeMeta;
use ygg_engine::{Actor, Engine, Models, PipelineReport, ReviewReport, Reviewer};
use ygg_forge::LocalForge;
use ygg_models::{BaselineDecider, BaselineWriter, HashEmbedder};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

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

/// A queue whose next acknowledgements fail, as after a lost connection.
pub struct FlakyQueue {
    pub inner: Arc<EmbeddedQueue>,
    pub fail_acks: AtomicUsize,
}

#[async_trait]
impl Queue for FlakyQueue {
    async fn publish(&self, subject: &str, payload: &[u8], dedup_id: Option<&str>) -> Result<()> {
        self.inner.publish(subject, payload, dedup_id).await
    }
    async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>> {
        self.inner.pull(max, wait).await
    }
    async fn ack(&self, delivery: &Delivery) -> Result<()> {
        if take(&self.fail_acks) {
            return Err(ygg_core::Error::external("connection lost"));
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
            return Err(ygg_core::Error::external("the forge does not answer"));
        }
        self.inner.head().await
    }
    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        self.inner.init(files, message).await
    }
    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        self.inner.read(rev, path).await
    }
    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        self.inner.list(rev).await
    }
    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        if take(&self.fail_opens) {
            return Err(ygg_core::Error::external("the forge is busy"));
        }
        let info = self.inner.open_pr(new).await?;
        if take(&self.lose_open_answers) {
            return Err(ygg_core::Error::external("the answer was lost"));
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
        self.inner.merge(id, head, message).await
    }
    async fn close(&self, id: &str) -> Result<()> {
        if take(&self.fail_closes) {
            return Err(ygg_core::Error::external("the forge is away"));
        }
        self.inner.close(id).await?;
        if take(&self.lose_close_answers) {
            return Err(ygg_core::Error::external("the answer was lost"));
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
        let store = Arc::new(MemoryStore::new(clock.clone()));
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
        });
        let flaky_forge = Arc::new(FlakyForge {
            inner: forge.clone(),
            lose_open_answers: AtomicUsize::new(0),
            fail_opens: AtomicUsize::new(0),
            lose_close_answers: AtomicUsize::new(0),
            fail_closes: AtomicUsize::new(0),
            push_at_merge: Mutex::default(),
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
