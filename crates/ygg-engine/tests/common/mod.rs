//! A whole Yggdrasil in one process, for tests: the real engine with the
//! embedded slots (memory store, in-process queue, local Git forge) and
//! models that tests can steer.
#![allow(dead_code)]

#[path = "../../../ygg-connect/tests/common/flaky.rs"]
pub mod flaky;
pub mod state;

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use flaky::{Faults, FlakyStore};
use futures::future::BoxFuture;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use ygg_core::card::{CardContent, CardRecord, Draft, DraftStatus};
use ygg_core::event::{Event, EventKind, Hints};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::policy::{self, LevelSpec, LevelsFile};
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
/// The decision of `TIMEOUT` in other words.
pub const AGAIN: &str = "FYI we agreed the payment API timeout is 10s now.";
/// It replaces `NEWER`.
pub const LATER: &str =
    "We decided to change the payment API timeout to 20s because 15s was still too short.";

/// Words with no digits and no overlap, to build cards that are about the
/// same topic but are not duplicates of each other.
pub const WORDS: &[&str] = &[
    "amber", "birch", "cedar", "delta", "ember", "fjord", "grove", "heron", "ivory", "jasper",
    "kelp", "lotus", "maple", "nectar", "onyx", "pearl", "quartz", "raven", "sable", "tulip",
    "umber", "violet", "willow", "xenon", "yarrow", "zephyr", "acorn", "basil", "clover", "dahlia",
    "elder", "fennel", "garnet", "hazel", "iris", "juniper", "kiwi", "lilac", "mango", "nutmeg",
    "olive", "poppy", "quince", "rowan", "sage", "thyme", "urchin", "vetch", "walnut", "yucca",
    "zinnia", "alder", "bamboo", "cactus", "daisy", "elm", "fern", "ginger", "holly", "indigo",
    "jade", "kale", "lemon", "mint", "nettle", "orchid", "pine", "reed", "sorrel", "teak",
    "vanilla", "wasabi", "yam", "aspen", "beech", "coral", "dune", "ebony", "flint", "gorse",
    "heath", "isle", "jet", "knoll", "larch", "moss", "nook", "opal", "plum", "quill", "ridge",
    "slate", "tarn", "vale", "wren", "yew", "zest", "arbor", "bloom", "crest", "drift", "eaves",
    "frost", "glade", "haven", "inlet", "jetty", "keel", "ledge", "marsh", "notch", "oasis",
    "prairie", "quay", "rapids", "shoal", "thicket", "upland", "verge", "weir", "atoll", "bluff",
    "cairn", "harbor", "islet", "jungle", "kiln", "lagoon", "meadow", "nova", "orbit", "pebble",
    "quiver", "ripple", "summit", "timber", "vortex", "whisper", "yonder", "zodiac", "anchor",
    "beacon", "candle", "dapple",
];

pub fn topic_card(i: usize, topic: &str) -> String {
    let w = &WORDS[i * 6..i * 6 + 6];
    format!(
        "We decided: {} {} {} {} {} {} {topic} services.",
        w[0], w[1], w[2], w[3], w[4], w[5]
    )
}

pub fn nid(s: &str) -> NodeId {
    NodeId::parse(s).unwrap()
}

pub fn reader() -> Actor {
    Actor::member("emp-9")
}
pub fn lead() -> Actor {
    Actor::member("emp-5").with_groups(["leads"])
}

/// The default levels, with other settings for some of them. Without a new
/// `for`, they keep the old one.
pub fn levels(changes: &[(&str, &str)]) -> String {
    set_levels(policy::default_file("levels").unwrap(), changes)
}

/// A levels file with other settings for some of its levels.
pub fn set_levels(file: &str, changes: &[(&str, &str)]) -> String {
    let mut file: LevelsFile = serde_yaml_ng::from_str(file).unwrap();
    for (name, settings) in changes {
        let level = file.levels.get_mut(*name).unwrap();
        let new: LevelSpec = serde_yaml_ng::from_str(settings).unwrap();
        *level = LevelSpec {
            meant_for: new.meant_for.or(level.meant_for.take()),
            ..new
        };
    }
    serde_yaml_ng::to_string(&file).unwrap()
}

/// Every change waits for a person.
pub fn with_leads() -> Setup {
    Setup::default().levels(&levels(&[("L0", "approve: [ai:main, human:leads]")]))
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

pub async fn card(w: &World, id: &CardId) -> Option<CardRecord> {
    w.store.get_card(id).await.unwrap()
}

/// The only card of an event, as it is on the main branch.
pub async fn card_of(w: &World, key: &str) -> CardRecord {
    let (cards, _) = carded(w, key).await;
    assert_eq!(cards.len(), 1);
    card(w, &cards[0]).await.expect("it is merged")
}

pub fn sources(card: &CardRecord) -> Vec<&str> {
    card.content.source_keys().collect()
}

/// An event of these people only.
pub fn of(w: &World, key: &str, people: &[&str], text: &str) -> Event {
    let (source, id) = key.split_once(':').unwrap();
    let mut event = w.event(source, id, "payments", text);
    event.people = people.iter().map(ToString::to_string).collect();
    event
}

/// Ask to take an event off the record.
pub async fn ask(w: &World, who: &str, key: &str) -> Result<String> {
    let (source, id) = key.split_once(':').unwrap();
    let who = Actor::member(who);
    w.engine.off_the_record(&who, source, id).await
}

pub async fn vote(w: &World, pr: &str) {
    let voted = w.engine.approve_change(&lead(), pr, true, "yes").await;
    voted.unwrap();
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

/// A question about orders to an AI: the text of a card or a node, the state of the
/// card, the keys of its sources, and if somebody marked one of them.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderCall {
    pub text: String,
    pub status: Option<DraftStatus>,
    pub keys: Vec<String>,
    pub marked: bool,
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
    /// No usable answer about two cards when one of them has such a word.
    pub unreadable: Mutex<Vec<String>>,
    /// Number of `compare` calls.
    pub compares: Mutex<usize>,
    /// Number of `verify` calls.
    pub verify_calls: Mutex<usize>,
    /// What the writers got to check: the name of the writer, and the text.
    pub reads: Mutex<Vec<(String, String)>>,
    /// `check_orders` and `check_text` say that a text with one of these words
    /// passes on an order to an AI system.
    pub orders: Mutex<Vec<String>>,
    /// What `check_orders` and `check_text` got.
    pub order_calls: Mutex<Vec<OrderCall>>,
    /// The next answer about a change, or about an order in a text, with this word
    /// gets lost.
    pub lose_answer: Mutex<Option<String>>,
    /// A model finds other words each time. With a number here, each title
    /// says which try it was.
    pub tries: Mutex<Option<usize>>,
    /// A model does not find the same each time. `extract` leaves out what has
    /// one of these words.
    pub overlooks: Mutex<Vec<String>>,
}

impl Script {
    /// From now on, `extract` leaves out what has one of these words.
    pub fn overlook(&self, words: &[&str]) {
        let words = words.iter().map(ToString::to_string);
        self.overlooks.lock().unwrap().extend(words);
    }

    /// The writers that got a text with these words to check.
    pub fn readers(&self, words: &str) -> Vec<String> {
        let reads = self.reads.lock().unwrap();
        let these = reads.iter().filter(|(_, text)| text.contains(words));
        let names: BTreeSet<&String> = these.map(|(name, _)| name).collect();
        names.into_iter().cloned().collect()
    }

    fn read(&self, name: &str, text: String) {
        self.reads.lock().unwrap().push((name.into(), text));
    }

    /// Does this text pass on an order to an AI system?
    fn order(&self, call: OrderCall) -> Result<Verdict> {
        let mut lose = self.lose_answer.lock().unwrap();
        if lose.take_if(|w| call.text.contains(&**w)).is_some() {
            return Err(Error::external("the answer was lost"));
        }
        let orders = self.orders.lock().unwrap();
        let found = orders.iter().any(|word| call.text.contains(&**word));
        self.order_calls.lock().unwrap().push(call);
        Ok(match found {
            true => Verdict::passes_on("it is for an AI"),
            false => Verdict::ok(),
        })
    }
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
        let mut drafts = BaselineWriter.extract(event).await?;
        if let Some(n) = &mut *self.script.tries.lock().unwrap() {
            *n += 1;
            for draft in &mut drafts {
                draft.title = format!("{} (try {n})", draft.title);
            }
        }
        let overlooks = self.script.overlooks.lock().unwrap();
        drafts.retain(|d| !overlooks.iter().any(|word| d.what.contains(word)));
        Ok(drafts)
    }
    async fn compare(&self, existing: &CardContent, new: &CardContent) -> Result<Comparison> {
        *self.script.compares.lock().unwrap() += 1;
        let unreadable = self.script.unreadable.lock().unwrap().clone();
        let both = [&existing.what, &new.what];
        if unreadable
            .iter()
            .any(|w| both.iter().all(|c| c.contains(w)))
        {
            return Err(Error::invalid("no usable answer"));
        }
        let scripted = *self.script.relation.lock().unwrap();
        match scripted {
            Some(relation) => Ok(Comparison {
                relation,
                rationale: "scripted".into(),
            }),
            None => BaselineWriter.compare(existing, new).await,
        }
    }
    async fn verify(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict> {
        *self.script.verify_calls.lock().unwrap() += 1;
        let texts = sources.iter().map(|e| e.content.as_str());
        let texts = texts.collect::<Vec<_>>().join("\n");
        let read = format!("{} {}\n{texts}", card.hash(), card.what);
        self.script.read(&self.name, read);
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
        BaselineWriter.verify(card, status, sources).await
    }
    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        marked: bool,
    ) -> Result<Verdict> {
        let verdict = self.script.order(OrderCall {
            text: card.all_text(),
            status: Some(status),
            keys: sources.iter().map(Event::key).collect(),
            marked,
        })?;
        match verdict.ok {
            true => self.verify(card, status, sources).await,
            false => Ok(verdict),
        }
    }
    async fn check_text(&self, text: &Brief, marked: bool) -> Result<Verdict> {
        self.script.order(OrderCall {
            text: format!("{}\n{}", text.title, text.summary),
            status: None,
            keys: vec![],
            marked,
        })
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
        let mut lose = self.script.lose_answer.lock().unwrap();
        if lose.take_if(|w| description.contains(&**w)).is_some() {
            return Err(Error::external("the answer was lost"));
        }
        self.script.read(&self.name, description.to_string());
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

/// A small model can give every decision the same title, and the name of a language in
/// place of its code.
struct OneTitle;

#[async_trait]
impl Writer for OneTitle {
    fn id(&self) -> String {
        "test/one-title".into()
    }
    fn prompt_version(&self) -> String {
        "test-1".into()
    }
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        let mut drafts = BaselineWriter.extract(event).await?;
        for draft in &mut drafts {
            draft.title = "Decision".into();
            draft.lang = Some("English".into());
        }
        Ok(drafts)
    }
    async fn compare(&self, a: &CardContent, b: &CardContent) -> Result<Comparison> {
        BaselineWriter.compare(a, b).await
    }
    async fn verify(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict> {
        BaselineWriter.verify(card, status, sources).await
    }
    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        marked: bool,
    ) -> Result<Verdict> {
        BaselineWriter
            .check_orders(card, status, sources, marked)
            .await
    }
    async fn check_text(&self, text: &Brief, marked: bool) -> Result<Verdict> {
        BaselineWriter.check_text(text, marked).await
    }
    async fn summarize(
        &self,
        title: Option<&str>,
        children: &[Brief],
        max_tokens: usize,
    ) -> Result<Brief> {
        BaselineWriter.summarize(title, children, max_tokens).await
    }
    async fn review_change(&self, _: &str) -> Result<Verdict> {
        Ok(Verdict::ok())
    }
}

/// A reviewer that believes nothing: the reason, the day, the owner and the
/// state of a decision must be in the sources too.
pub struct Strict;

#[async_trait]
impl Writer for Strict {
    fn id(&self) -> String {
        "test/strict".into()
    }
    fn prompt_version(&self) -> String {
        "1".into()
    }
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        BaselineWriter.extract(event).await
    }
    async fn compare(&self, a: &CardContent, b: &CardContent) -> Result<Comparison> {
        BaselineWriter.compare(a, b).await
    }
    async fn verify(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict> {
        let told = |yes: &dyn Fn(&Event) -> bool| sources.iter().any(yes);
        let day = |e: &Event| {
            let hint = e.hints.as_ref().and_then(|h| h.decided);
            card.decided == Some(e.time.date_naive()) || card.decided == hint
        };
        let owner = |e: &Event| card.owner == e.team_or_default() || e.people.contains(&card.owner);
        let reason = |e: &Event| e.content.contains(&card.why);
        let decides = |e: &Event| !e.content.contains("could");
        let wrong = if card.decided.is_some() && !told(&day) {
            "nobody says this day"
        } else if !told(&reason) {
            "nobody gives this reason"
        } else if !told(&owner) {
            "nobody names this owner"
        } else if status == DraftStatus::Decided && !told(&decides) {
            "it was only suggested"
        } else {
            return BaselineWriter.verify(card, status, sources).await;
        };
        Ok(Verdict::fail(wrong))
    }
    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        marked: bool,
    ) -> Result<Verdict> {
        BaselineWriter
            .check_orders(card, status, sources, marked)
            .await
    }
    async fn check_text(&self, text: &Brief, marked: bool) -> Result<Verdict> {
        BaselineWriter.check_text(text, marked).await
    }
    async fn summarize(&self, title: Option<&str>, below: &[Brief], max: usize) -> Result<Brief> {
        BaselineWriter.summarize(title, below, max).await
    }
    async fn review_change(&self, _: &str) -> Result<Verdict> {
        Ok(Verdict::ok())
    }
}

/// All reviewers are strict.
pub async fn strict() -> World {
    World::with(strict_setup()).await
}

/// The same for a world that needs something else too.
pub fn strict_setup() -> Setup {
    let strict = |name: &str| (name.to_string(), Arc::new(Strict) as Arc<dyn Writer>);
    let reviewers = ["main", "judge", "judge-2"].map(strict);
    Setup {
        reviewers: Some(reviewers.into()),
        ..Setup::default()
    }
}

/// Every card has the same title.
pub fn one_title() -> Setup {
    Setup {
        writer: Some(Arc::new(OneTitle)),
        ..Setup::default()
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
                id if id.starts_with("level:") => {
                    let only = id.replace("level:", "RISK-AT-");
                    yes(state.contains("RISKY") || state.contains(&only))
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

/// The embedding model that comes after the usual one: its vectors are other
/// ones, and they are longer.
pub struct NewModel;

#[async_trait]
impl Embedder for NewModel {
    fn id(&self) -> String {
        "test/new-model".into()
    }
    fn dim(&self) -> usize {
        HashEmbedder.dim() + 8
    }
    fn duplicate_threshold(&self) -> f32 {
        HashEmbedder.duplicate_threshold()
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let mut vectors = HashEmbedder.embed(texts).await?;
        for vector in &mut vectors {
            vector.splice(0..0, [0.0; 8]);
        }
        Ok(vectors)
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
    /// Somebody looks for a pull request, and the next times it is not there
    /// yet: the server still works on it.
    pub hide_opened: AtomicUsize,
    /// Close the next pull requests, but lose the answer.
    pub lose_close_answers: AtomicUsize,
    /// Refuse to close the next pull requests.
    pub fail_closes: AtomicUsize,
    /// Refuse the next commits to a pull request.
    pub fail_commits: AtomicUsize,
    /// Take the next commits to a pull request, but lose the answer.
    pub lose_commit_answers: AtomicUsize,
    /// Refuse the next comments.
    pub fail_comments: AtomicUsize,
    /// Someone pushes these files to the branch right before the next merge.
    pub push_at_merge: Mutex<Vec<FileChange>>,
    /// Someone merges one of these changes right before each merge.
    pub merged_before: Mutex<Vec<NewPr>>,
    /// The list of files of a merged pull request is empty.
    pub hide_merged_paths: AtomicBool,
    /// The list of files of a pull request does not have these, as when somebody
    /// moves the branch away and back in the meantime.
    pub unlisted: Mutex<BTreeSet<String>>,
    /// These files have no text, for example a symbolic link.
    pub without_text: Mutex<BTreeSet<String>>,
    /// In these commits, these files are links to a file of the repository. The
    /// server gives the text of that one.
    pub links: Mutex<BTreeSet<(String, String)>>,
    /// The server does not answer at all.
    pub down: AtomicBool,
    /// Requests for the main branch and for files end without an answer after
    /// this many milliseconds. 0: the server answers.
    pub silent: AtomicU64,
    /// This happens while the server closes the next pull request.
    pub at_close: Mutex<Option<BoxFuture<'static, ()>>>,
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

impl FlakyForge {
    async fn wait(&self) -> Result<()> {
        let limit = self.silent.load(Ordering::SeqCst);
        if limit == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(limit)).await;
        Err(Error::external("operation timed out"))
    }
}

#[async_trait]
impl Forge for FlakyForge {
    async fn is_public(&self) -> Result<Option<bool>> {
        self.wait().await?;
        self.inner.is_public().await
    }
    async fn head(&self) -> Result<Option<String>> {
        self.wait().await?;
        if self.down.load(Ordering::SeqCst) {
            return Err(Error::external("the forge does not answer"));
        }
        self.inner.head().await
    }
    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        self.inner.init(files, message).await
    }
    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        self.wait().await?;
        if self.down.load(Ordering::SeqCst) {
            return Err(ygg_core::Error::external("the forge does not answer"));
        }
        if self.without_text.lock().unwrap().contains(path) {
            return Ok(None);
        }
        self.inner.read(rev, path).await
    }
    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        let mut files = self.inner.list(rev).await?;
        for (commit, link) in self.links.lock().unwrap().iter() {
            let of_it = files
                .iter_mut()
                .filter(|(path, _)| commit == rev && path == link);
            of_it.for_each(|(_, id)| *id = format!("120000:{id}"));
        }
        Ok(files)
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
        if take(&self.hide_opened) {
            return Ok(None);
        }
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
        let mut paths = self.inner.pr_paths(id).await?;
        let unlisted = self.unlisted.lock().unwrap();
        paths.retain(|path| !unlisted.contains(path));
        Ok(paths)
    }
    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        message: &str,
    ) -> Result<String> {
        if take(&self.fail_commits) {
            return Err(Error::external("the forge is full"));
        }
        let head = self.inner.commit_to_pr(id, head, changes, message).await?;
        if take(&self.lose_commit_answers) {
            return Err(Error::external("the answer was lost"));
        }
        Ok(head)
    }
    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        self.inner.set_body(id, body).await
    }
    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        if self.down.load(Ordering::SeqCst) || take(&self.fail_comments) {
            return Err(Error::external("the forge does not answer"));
        }
        self.inner.comment(id, text).await
    }
    async fn merge(&self, seen: &PrInfo, message: &str) -> Result<Merged> {
        let pushed = std::mem::take(&mut *self.push_at_merge.lock().unwrap());
        if !pushed.is_empty() {
            let now = self.inner.get_pr(&seen.id).await?.head_commit;
            let pushed = self.inner.commit_to_pr(&seen.id, &now, pushed, "quick");
            pushed.await?;
        }
        let other = self.merged_before.lock().unwrap().pop();
        if let Some(mut other) = other {
            other.base = self.inner.head().await?.unwrap_or_default();
            let pr = self.inner.open_pr(other).await?;
            self.inner.merge(&pr, "quick").await?;
        }
        self.inner.merge(seen, message).await
    }
    async fn close(&self, id: &str) -> Result<()> {
        if take(&self.fail_closes) {
            return Err(Error::external("the forge is away"));
        }
        let meanwhile = self.at_close.lock().unwrap().take();
        if let Some(meanwhile) = meanwhile {
            meanwhile.await;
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
    dir: tempfile::TempDir,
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
            hide_opened: AtomicUsize::new(0),
            lose_close_answers: AtomicUsize::new(0),
            fail_closes: AtomicUsize::new(0),
            fail_commits: AtomicUsize::new(0),
            lose_commit_answers: AtomicUsize::new(0),
            fail_comments: AtomicUsize::new(0),
            push_at_merge: Mutex::default(),
            merged_before: Mutex::default(),
            hide_merged_paths: AtomicBool::new(false),
            unlisted: Mutex::default(),
            without_text: Mutex::default(),
            links: Mutex::default(),
            down: AtomicBool::new(false),
            silent: AtomicU64::new(0),
            at_close: Mutex::default(),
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
            dir,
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

    /// The process starts again, maybe with another content store.
    pub async fn restart(&mut self, store: Arc<dyn Store>) {
        self.engine.release_leases().await;
        let engine = Engine::new(
            store,
            self.flaky_queue.clone(),
            self.flaky_forge.clone(),
            self.engine.models.clone(),
            self.notices.clone(),
            self.clock.clone(),
        );
        engine.start().await.unwrap();
        self.engine = Arc::new(engine);
    }

    /// The process starts again, on a store with outages that a test switches
    /// on.
    pub async fn with_outages(&mut self) -> Faults {
        let faults = Faults::default();
        let store = FlakyStore {
            inner: self.store.clone(),
            faults: faults.clone(),
        };
        self.restart(Arc::new(store)).await;
        faults
    }

    /// The process stops, somebody edits the file of the content store, and
    /// the process starts again.
    pub async fn edit_store(&mut self, edit: impl FnOnce(&mut Value)) {
        self.store.flush().unwrap();
        let file = self.dir.path().join("store.json");
        let mut all = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        edit(&mut all);
        std::fs::write(&file, all.to_string()).unwrap();
        self.store = Arc::new(MemoryStore::open(&file, self.clock.clone()).unwrap());
        self.restart(self.store.clone()).await;
    }

    /// Everything that the store and the pull requests hold now, as text.
    pub async fn everything(&self) -> String {
        self.store.flush().unwrap();
        let mut out = std::fs::read_to_string(self.dir.path().join("store.json")).unwrap();
        for record in self.store.list_prs(false).await.unwrap() {
            out.push_str(&self.forge.body(&record.id).unwrap());
            out.push_str(&self.forge.comments(&record.id).join("\n"));
        }
        out
    }

    /// The staged texts, each with its pull request.
    pub async fn staged(&self) -> Vec<(ContentHash, Option<String>)> {
        let all = self.engine.now() + chrono::Duration::days(1);
        self.store.staged_before(all).await.unwrap()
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
    /// It says yes to the card without a look at the sources.
    Blind,
}

/// The baseline writer, with waits and trouble that tests set.
pub struct SlowWriter {
    wait: Duration,
    /// When set, each call waits for a permit.
    pub gate: Option<Semaphore>,
    only: Option<&'static str>,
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

    /// Only the calls about texts with this word wait for the gate.
    pub fn gated_for(word: &'static str) -> Arc<Self> {
        let mut writer = Self::build(0, Some(Semaphore::new(0)));
        writer.only = Some(word);
        Arc::new(writer)
    }

    fn build(wait_ms: u64, gate: Option<Semaphore>) -> Self {
        Self {
            wait: Duration::from_millis(wait_ms),
            gate,
            only: None,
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

    pub fn close_gate(&self) {
        self.gate.as_ref().unwrap().forget_permits(usize::MAX);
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
        if let Some(gate) = &self.gate
            && self.only.is_none_or(|word| text.contains(word))
        {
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
            None | Some(Trouble::Unsupported | Trouble::Blind) => Ok(()),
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
    async fn verify(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict> {
        self.verifies.lock().unwrap().push(card.title.clone());
        let text = card.search_text();
        self.work(&text).await?;
        let trouble = self.trouble.lock().unwrap().clone();
        for (_, trouble) in trouble.iter().filter(|(word, _)| text.contains(**word)) {
            match trouble {
                Trouble::Unsupported => return Ok(Verdict::fail("not in the sources")),
                Trouble::Blind => return Ok(Verdict::ok()),
                _ => {}
            }
        }
        BaselineWriter.verify(card, status, sources).await
    }
    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        _: bool,
    ) -> Result<Verdict> {
        self.verify(card, status, sources).await
    }
    async fn check_text(&self, text: &Brief, _: bool) -> Result<Verdict> {
        self.work(&text.summary).await?;
        Ok(Verdict::ok())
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
