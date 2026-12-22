//! The write path: events from the queue become cards in a pull request.
//!
//! For each event: filter, extract, check for duplicates, place, stage the
//! text in the content store, and add pointer changes to the batch. One
//! batch of one team becomes one pull request. An event is acknowledged
//! only after its pull request exists, so a crash loses nothing.

use crate::actor::{Actor, Scope};
use crate::ask;
use crate::engine::{Engine, Loaded, ns};
use crate::keep::InWork;
use crate::walk::chunks;
use chrono::Duration as ChronoDuration;
use futures::{FutureExt as _, StreamExt as _};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use ygg_core::card::{
    CardContent, CardRecord, CardStatus, CardVersion, Draft, DraftStatus, Pointer, VersionState,
};
use ygg_core::event::{Event, HintAction, Link};
use ygg_core::ids::{CardId, ContentHash, NodeId, sha256_hex};
use ygg_core::math::{cosine, line_diff};
use ygg_core::policy::AutoF32;
use ygg_core::ports::{
    Delivery, Hold, HoldReason, NewPr, Notice, PrKind, PrRecord, PrState, Relation, SearchScope,
    SourceDoc, SourceOutcome,
};
use ygg_core::repo::{Op, Workspace};
use ygg_core::text::{detect_lang, truncate_chars};
use ygg_core::{Error, Result};

/// Failures of an event itself, after which its owner gets it.
const MOST_OWN_FAILURES: u64 = 3;
/// The same for all failures, also when another system does not work (a model,
/// the store). An outage can last a weekend: with growing waits, 80 failures
/// take about three days.
const MOST_FAILURES: u64 = 80;
/// Failures in a row after which a pass leaves the other events for later.
/// The admins also hear about one event that fails so many times.
const FAILURES_IN_A_ROW: usize = 5;
/// How long an event waits that was put back without a failure.
const PUT_BACK: Duration = Duration::from_secs(30);

/// The start of the branch names of our own pull requests.
pub(crate) const OUR_BRANCHES: &str = "ygg/";

/// The branch of a pull request that we make. The same change gives the same
/// name, so after a crash the pull request is found again.
pub(crate) fn branch_of(kind: PrKind, seed: &str) -> String {
    let hash = sha256_hex(seed.as_bytes());
    format!("{OUR_BRANCHES}{}/{}", kind.as_str(), &hash[..12])
}

/// How long an event waits after its `failures`th failure: 30 seconds, then
/// twice as long each time, up to one hour.
fn retry_wait(failures: u64) -> Duration {
    let doublings = failures.saturating_sub(1).min(7);
    Duration::from_secs((30u64 << doublings).min(3600))
}

/// Run a piece of work so that a panic in it is an error.
async fn contained<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    // The text of a panic can hold a part of the event. It stays in the
    // error output of the process and does not go to the audit log.
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err(Error::internal("a bug: the work on this event panicked")))
}

/// What one pipeline pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PipelineReport {
    /// Events taken from the queue.
    pub events: usize,
    /// Pull requests opened.
    pub prs: Vec<String>,
    /// Events that gave cards.
    pub carded: usize,
    /// Events held for the owner.
    pub held: usize,
    /// Events dropped by the relevance filter.
    pub dropped: usize,
    /// Events seen before, or with the same text as an earlier event.
    pub skipped: usize,
    /// Events with no work information.
    pub empty: usize,
    /// Events put back: they wait for another pull request, or this pass
    /// stopped before their turn.
    pub deferred: usize,
    /// Events that failed and will be tried again.
    pub failed: usize,
}

/// A card as planned in the current batch, before it is merged.
#[derive(Clone)]
struct Planned {
    node: NodeId,
    pointer: Pointer,
    content: CardContent,
}

/// The failures of one event so far.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Failures {
    all: u64,
    /// Failures of the event itself: other events went through since `first`.
    own: u64,
    /// When it failed first, in milliseconds since 1970.
    first: i64,
}

/// The changes one event adds to a batch.
#[derive(Default)]
struct Plan {
    ops: Vec<Op>,
    staged: Vec<ContentHash>,
    planned: BTreeMap<CardId, Planned>,
    sections: Vec<String>,
    cards: Vec<CardId>,
    new: usize,
    updated: usize,
    linked: usize,
    conflicts: usize,
}

impl Plan {
    fn absorb(&mut self, other: Plan) {
        self.ops.extend(other.ops);
        self.staged.extend(other.staged);
        self.planned.extend(other.planned);
        self.sections.extend(other.sections);
        self.new += other.new;
        self.updated += other.updated;
        self.linked += other.linked;
        self.conflicts += other.conflicts;
    }
}

/// An event with its place in the queue.
struct Item {
    delivery: Delivery,
    event: Event,
    /// An earlier event of the same pass has the same text.
    twin: bool,
}

/// What all events of one pass share.
struct Pass {
    loaded: Arc<Loaded>,
    /// Events that are in an open pull request, by key. An event that comes
    /// from the queue and is in here got into it before a crash.
    carried: BTreeMap<String, Arc<PrRecord>>,
    /// The pass stops: leave the rest for later.
    stopped: AtomicBool,
}

/// What the filters and the writer say about one event.
enum Read {
    /// Not read yet: the pass stopped, or an earlier event has the same text.
    Later,
    /// The same event was here before.
    Seen,
    /// It is in this open pull request already, but not on record.
    Carried(Arc<PrRecord>),
    /// It must wait, and why.
    Wait(String),
    /// An event with this key has the same text and gave these cards.
    Twin(String, Vec<CardId>),
    /// A recorded event has the same text.
    SameText(Box<SourceDoc>),
    /// Nothing to keep, and why.
    Drop(String),
    /// The owner must look at it first.
    Hold(HoldReason, String),
    /// A participant confirms this card.
    Confirm(CardId),
    /// The cards that the writer found. Can be empty.
    Drafts(Vec<Draft>),
}

/// The events of one team in one pass. They become one pull request.
struct Batch {
    team: String,
    plan: Plan,
    /// Events that wait for the pull request.
    waiting: Vec<(Item, Outcome)>,
    /// Texts of this batch, by content hash: the key of the event and its cards.
    texts: BTreeMap<String, (String, Vec<CardId>)>,
}

impl Batch {
    fn new(team: &str) -> Self {
        Self {
            team: team.to_string(),
            plan: Plan::default(),
            waiting: Vec::new(),
            texts: BTreeMap::new(),
        }
    }
}

enum Outcome {
    Skipped,
    SameAs(String),
    Dropped(String),
    Held(String),
    Empty,
    Carded(Vec<CardId>),
    /// Its cards are in this pull request already.
    Carried(String, Vec<CardId>),
    Deferred(String),
}

enum Related {
    New,
    Duplicate(CardId),
    Update(CardId),
    Conflict(Vec<CardId>),
    Defer(String),
}

impl Engine {
    /// Accept an event and put it on the queue. This is the only way in.
    pub async fn submit(&self, actor: &Actor, mut event: Event) -> Result<String> {
        if !actor.scopes.contains(&Scope::Ingest) {
            actor.require(Scope::Write)?;
            if event.source != "harness" {
                return Err(Error::Denied(
                    "only connectors can submit events for a source system; use source `harness`"
                        .into(),
                ));
            }
        }
        event.submitted_by = Some(actor.id.clone());
        if event.lang.is_none() {
            event.lang = detect_lang(&event.content);
        }
        event.validate()?;
        // The queue takes events also while the store does not answer.
        if self.flag("stop.ingest").await.unwrap_or(false) {
            return Err(Error::Unavailable(
                "ingestion is stopped by the emergency stop".into(),
            ));
        }
        let key = event.key();
        let subject = format!("ygg.events.{}", event.team_or_default());
        self.queue
            .publish(&subject, &serde_json::to_vec(&event)?, Some(&key))
            .await?;
        self.audit(
            &actor.id,
            "ingest.submit",
            &key,
            json!({ "source": event.source, "type": event.kind, "team": event.team_or_default(), "bytes": event.content.len() }),
        )
        .await;
        Ok(key)
    }

    /// One pass of the pipeline: take the waiting events, process them team
    /// by team, open one pull request per team.
    ///
    /// The filters and the writer read several events at the same time
    /// (`batch.parallel`). The steps that compare an event with other cards
    /// run one after another, in the order of the queue.
    pub async fn run_pipeline(&self) -> Result<PipelineReport> {
        let mut report = PipelineReport::default();
        if self.flag("stop.ingest").await? {
            return Ok(report);
        }
        // Without the forge the work of this pass could not be saved.
        self.forge.head().await?;
        let loaded = self.loaded();
        let settings = &loaded.policy.settings.batch;
        let deliveries = self
            .queue
            .pull(settings.max_events, Duration::from_millis(20))
            .await?;
        if deliveries.is_empty() {
            return Ok(report);
        }
        let work = InWork::new(self.queue.clone(), &deliveries);
        let carried = match self.carried().await {
            Ok(carried) => carried,
            Err(e) => {
                for delivery in &deliveries {
                    work.nack(delivery, PUT_BACK).await;
                }
                return Err(e);
            }
        };
        let pass = Pass {
            loaded: loaded.clone(),
            carried,
            stopped: AtomicBool::new(false),
        };
        let mut items: Vec<Item> = Vec::new();
        for delivery in deliveries {
            match serde_json::from_slice::<Event>(&delivery.payload)
                .map_err(Error::from)
                .and_then(|e| e.validate().map(|()| e))
            {
                Ok(event) => items.push(Item {
                    delivery,
                    event,
                    twin: false,
                }),
                Err(e) => {
                    // A message that is not an event can never succeed. Drop it, on the record.
                    self.note_error("pipeline.bad_message", &delivery.id, &e)
                        .await;
                    work.ack(&delivery).await;
                }
            }
        }
        report.events = items.len();
        items.sort_by(|a, b| a.event.team_or_default().cmp(b.event.team_or_default()));
        let mut texts = BTreeSet::new();
        for item in &mut items {
            item.twin = !texts.insert(item.event.content_hash());
        }

        let stopped = &pass.stopped;
        let (send, mut read_items) = tokio::sync::mpsc::channel(1);
        let reader = async {
            let send = send;
            let mut reads = futures::stream::iter(items)
                .map(|item| self.read_item(&pass, item))
                .buffered(settings.parallel);
            while let Some(read) = reads.next().await {
                if send.send(read).await.is_err() {
                    break;
                }
            }
        };
        let planner = async {
            let mut batch: Option<Batch> = None;
            let mut failures_in_a_row = 0;
            while let Some((item, read)) = read_items.recv().await {
                let team = item.event.team_or_default();
                if let Some(done) = batch.take_if(|b| b.team != team) {
                    self.close_batch(done, &work, &mut report).await;
                }
                if !stopped.load(Ordering::Relaxed)
                    && self.flag("stop.ingest").await.unwrap_or(true)
                {
                    stopped.store(true, Ordering::Relaxed);
                }
                if stopped.load(Ordering::Relaxed) {
                    report.deferred += 1;
                    work.nack(&item.delivery, PUT_BACK).await;
                    continue;
                }
                let batch = batch.get_or_insert_with(|| Batch::new(team));
                match self.plan_item(&pass, batch, &item, read).await {
                    Ok((outcome, plan)) => {
                        failures_in_a_row = 0;
                        self.last_event_ok
                            .store(self.now().timestamp_millis(), Ordering::Relaxed);
                        self.take_outcome(batch, item, outcome, plan, &work, &mut report)
                            .await;
                    }
                    Err(e) => {
                        self.take_failure(&loaded, item, &e, &work, &mut report)
                            .await;
                        failures_in_a_row += 1;
                        if failures_in_a_row == FAILURES_IN_A_ROW {
                            // The problem is not one event. Leave the rest for later.
                            stopped.store(true, Ordering::Relaxed);
                            self.tell_stuck(&e).await;
                        }
                    }
                }
            }
            if let Some(done) = batch {
                self.close_batch(done, &work, &mut report).await;
            }
        };
        tokio::join!(reader, planner);
        Ok(report)
    }

    /// The events of the open pull requests of the pipeline.
    async fn carried(&self) -> Result<BTreeMap<String, Arc<PrRecord>>> {
        let mut out = BTreeMap::new();
        for record in self.store.list_prs(true).await? {
            if record.kind == PrKind::Ingest && record.state == PrState::Open {
                let record = Arc::new(record);
                out.extend(record.sources.iter().map(|k| (k.clone(), record.clone())));
            }
        }
        Ok(out)
    }

    /// Read one event, unless the pass has stopped. A panic is an error of
    /// this event, so one bad event cannot stop all others.
    async fn read_item(&self, pass: &Pass, item: Item) -> (Item, Result<Read>) {
        let read = if pass.stopped.load(Ordering::Relaxed) || item.twin {
            Ok(Read::Later)
        } else {
            contained(self.read_event(pass, &item.event)).await
        };
        (item, read)
    }

    /// The part that does not look at other new events: the filters and the
    /// writer. It changes nothing.
    async fn read_event(&self, pass: &Pass, event: &Event) -> Result<Read> {
        let l = &pass.loaded;
        let key = event.key();

        // Check 1: the same event again (a retry or a resent webhook).
        if let Some(doc) = self.store.get_source(&key).await?
            && !self.comes_again(&doc).await?
        {
            return Ok(Read::Seen);
        }
        if let Some(record) = pass.carried.get(&key) {
            return Ok(Read::Carried(record.clone()));
        }
        if self.store.kv_get(ns::OTR, &key).await?.is_some() {
            return Ok(Read::Drop("off the record".into()));
        }

        // Check 2: the same text from another tool.
        if let Some(orig) = self
            .store
            .find_source_by_hash(&event.content_hash())
            .await?
            .filter(|orig| orig.key != key)
        {
            if self.comes_again(&orig).await? {
                // Its cards are not in the tree. New ones are on the way.
                return Ok(Read::Wait(format!(
                    "the same text, {}, is processed again",
                    orig.key
                )));
            }
            return Ok(Read::SameText(Box::new(orig)));
        }

        let cleared = self.store.kv_get(ns::CLEARED, &key).await?.is_some();
        let text = match &event.title {
            Some(t) => format!("{t}\n{}", event.content),
            None => event.content.clone(),
        };

        // Rules first: credentials are held at once, known noise is dropped.
        if !cleared && l.scanner.has_secret(&text) {
            return Ok(Read::Hold(
                HoldReason::Secret,
                "the text holds something that looks like a credential".into(),
            ));
        }
        if l.scanner
            .should_drop(event.title.as_deref(), &event.content)
        {
            return Ok(Read::Drop("matched a drop pattern".into()));
        }

        // Confidential filter: if not sure, hold and ask the owner.
        if !cleared && let Some(detail) = self.confidential_check(l, &text).await? {
            return Ok(Read::Hold(HoldReason::Confidential, detail));
        }

        // Relevance filter: if not sure, keep. Needs a model that reads meaning.
        if self.models.decider.semantic() && event.hints.is_none() {
            let rel = &l.policy.filters.relevance;
            let q = ask::irrelevant(&l.policy.filters);
            let mut least = 1.0f32;
            for chunk in chunks(&text, 6000) {
                let a = self
                    .models
                    .decider
                    .decide(&chunk, std::slice::from_ref(&q))
                    .await?;
                least = least.min(a.first().map_or(0.0, |a| a.yes()));
                if least < rel.drop_threshold {
                    break;
                }
            }
            if least >= rel.drop_threshold {
                return Ok(Read::Drop(format!(
                    "not work-related (probability {least:.2})"
                )));
            }
        }

        // A participant confirms an existing card.
        if let Some(hints) = &event.hints
            && hints.action == HintAction::Confirm
        {
            let id = hints
                .card
                .clone()
                .ok_or_else(|| Error::invalid("confirm needs a card id"))?;
            return Ok(Read::Confirm(id));
        }

        Ok(Read::Drafts(self.models.writer.extract(event).await?))
    }

    /// The part that looks at other cards: plan what this event changes.
    async fn plan_item(
        &self,
        pass: &Pass,
        batch: &Batch,
        item: &Item,
        read: Result<Read>,
    ) -> Result<(Outcome, Plan)> {
        contained(async {
            let event = &item.event;
            let read = match read? {
                Read::Later => match batch.texts.get(&event.content_hash()) {
                    // Delivered twice. The first one is in this batch.
                    Some((key, _)) if *key == event.key() => Read::Seen,
                    Some((key, cards)) if !pass.carried.contains_key(&event.key()) => {
                        Read::Twin(key.clone(), cards.clone())
                    }
                    // The earlier event gave no card in this batch.
                    _ => self.read_event(pass, event).await?,
                },
                read => read,
            };
            self.plan_event(&pass.loaded, &batch.plan, event, read)
                .await
        })
        .await
    }

    async fn plan_event(
        &self,
        l: &Arc<Loaded>,
        batch: &Plan,
        event: &Event,
        read: Read,
    ) -> Result<(Outcome, Plan)> {
        const SAME_TEXT: &str = "same text from another source";
        let mut plan = Plan::default();
        let outcome = match read {
            Read::Later => return Err(Error::internal("an event was not read")),
            Read::Seen => Outcome::Skipped,
            Read::Carried(record) => {
                Outcome::Carried(record.id.clone(), self.cards_from(&record, event).await?)
            }
            Read::Wait(why) => Outcome::Deferred(why),
            Read::Drop(why) => Outcome::Dropped(why),
            Read::Hold(reason, detail) => {
                Outcome::Held(self.hold_event(l, event, reason, &detail).await?)
            }
            // The same text twice: link the new source, add no card.
            Read::Twin(key, cards) => {
                for id in &cards {
                    if let Some(cur) = self.current(batch, &plan, id).await? {
                        self.plan_link(&mut plan, &cur, event, SAME_TEXT).await?;
                    }
                }
                Outcome::SameAs(key)
            }
            Read::SameText(orig) => {
                if let SourceOutcome::Carded { cards, pr } = &orig.outcome {
                    for id in cards {
                        if let Some(cur) = self.current(batch, &plan, id).await? {
                            self.plan_link(&mut plan, &cur, event, SAME_TEXT).await?;
                        } else if let Some(pr) = pr
                            && self.is_open(pr).await?
                        {
                            // Linked now, the source would get lost.
                            return Ok((
                                Outcome::Deferred(format!(
                                    "a card with the same text waits in pull request {pr}"
                                )),
                                Plan::default(),
                            ));
                        }
                    }
                }
                Outcome::SameAs(orig.key)
            }
            Read::Confirm(id) => {
                let cur = self
                    .current(batch, &plan, &id)
                    .await?
                    .ok_or_else(|| Error::not_found(format!("card {id}")))?;
                self.plan_link(&mut plan, &cur, event, "confirmed by a participant")
                    .await?;
                Outcome::Carded(vec![id])
            }
            Read::Drafts(drafts) if drafts.is_empty() => Outcome::Empty,
            Read::Drafts(drafts) => {
                let mut target = event
                    .hints
                    .as_ref()
                    .filter(|h| h.action == HintAction::Update)
                    .and_then(|h| h.card.clone());
                for draft in drafts {
                    // Only the first draft is the update that a person asked for.
                    if let Some(why) = self
                        .plan_draft(l, batch, &mut plan, event, draft, target.take())
                        .await?
                    {
                        // Text staged for this event so far is orphaned; the cleanup job removes it.
                        return Ok((Outcome::Deferred(why), Plan::default()));
                    }
                }
                Outcome::Carded(plan.cards.clone())
            }
        };
        Ok((outcome, plan))
    }

    /// The cards of a pull request that this event gave or changed.
    async fn cards_from(&self, record: &PrRecord, event: &Event) -> Result<Vec<CardId>> {
        let key = event.key();
        let mut cards = Vec::new();
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && !cards.contains(&pointer.id)
                && let Some(version) = self.store.get_version(&pointer.hash).await?
                && version.content.source_keys().any(|k| k == key)
            {
                cards.push(pointer.id.clone());
            }
        }
        if cards.is_empty() {
            // A confirmation is not a source of its card.
            cards.extend(event.hints.as_ref().and_then(|h| h.card.clone()));
        }
        Ok(cards)
    }

    async fn is_open(&self, pr: &str) -> Result<bool> {
        Ok(self
            .store
            .get_pr(pr)
            .await?
            .is_some_and(|r| r.state == PrState::Open))
    }

    /// An event is planned. A result without a change is final and recorded
    /// at once. The others wait for the pull request of the batch.
    async fn take_outcome(
        &self,
        batch: &mut Batch,
        item: Item,
        outcome: Outcome,
        plan: Plan,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        if item.delivery.attempt > 1 {
            let key = item.event.key();
            if let Err(e) = self.store.kv_delete(ns::FAILURES, &key).await {
                tracing::warn!(key, error = %e, "cannot clear the failure count");
            }
        }
        match &outcome {
            Outcome::Deferred(why) => {
                tracing::debug!(key = %item.event.key(), why, "event waits for another pull request");
                report.deferred += 1;
                work.nack(&item.delivery, PUT_BACK).await;
                return;
            }
            Outcome::Carded(cards) => {
                batch
                    .texts
                    .insert(item.event.content_hash(), (item.event.key(), cards.clone()));
            }
            _ => {}
        }
        if plan.ops.is_empty() {
            self.record(&item, outcome, None, work, report).await;
        } else {
            batch.plan.absorb(plan);
            batch.waiting.push((item, outcome));
        }
    }

    /// An event failed. Try it again later, with growing waits. When only this
    /// event fails, its owner gets it soon. When nothing works, all events
    /// wait, and the admins hear about it.
    async fn take_failure(
        &self,
        l: &Loaded,
        item: Item,
        e: &Error,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        let key = item.event.key();
        self.note_error("pipeline.event", &key, e).await;
        let failures = match self.count_failure(&key, e).await {
            Ok(failures) => failures,
            Err(e) => {
                tracing::warn!(key, error = %e, "cannot count a failure");
                Failures::default()
            }
        };
        if failures.own >= MOST_OWN_FAILURES || failures.all >= MOST_FAILURES {
            let detail = format!("failed {} times: {e}", failures.all);
            match self
                .hold_event(l, &item.event, HoldReason::Failed, &detail)
                .await
            {
                Ok(id) => {
                    let _ = self.store.kv_delete(ns::FAILURES, &key).await;
                    self.record(&item, Outcome::Held(id), None, work, report)
                        .await;
                    return;
                }
                Err(e) => self.note_error("pipeline.hold", &key, &e).await,
            }
        }
        if failures.all == FAILURES_IN_A_ROW as u64 {
            self.tell_stuck(e).await;
        }
        report.failed += 1;
        work.nack(&item.delivery, retry_wait(failures.all)).await;
    }

    async fn count_failure(&self, key: &str, e: &Error) -> Result<Failures> {
        let before = self.store.kv_get(ns::FAILURES, key).await?;
        let mut failures: Failures = before
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        if failures.all == 0 {
            failures.first = self.now().timestamp_millis();
        }
        failures.all += 1;
        // A model that gives no usable answer to anybody is not the fault of
        // the event. The time also counts right after a restart and with
        // several processes.
        let others_work = self.last_event_ok.load(Ordering::Relaxed) >= failures.first;
        if !e.is_retryable() && (failures.all == 1 || others_work) {
            failures.own += 1;
        }
        let value = serde_json::to_value(&failures)?;
        self.store.kv_put(ns::FAILURES, key, value).await?;
        Ok(failures)
    }

    /// Events fail again and again. Tell the admins, once an hour at most.
    async fn tell_stuck(&self, e: &Error) {
        tracing::error!(error = %e, "events fail again and again; the pipeline tries again later");
        let hour = Duration::from_secs(3600);
        if !matches!(
            self.store.incr("notice:pipeline_stuck", 1, hour).await,
            Ok(1)
        ) {
            return;
        }
        self.notifier
            .notify(Notice {
                kind: "pipeline_stuck".into(),
                to: "admin".into(),
                title: "Events fail again and again. They wait in the queue and are tried again."
                    .into(),
                detail: json!({ "error": e.to_string(), "code": e.code() }),
            })
            .await;
    }

    /// Open the pull request of a batch, then record its events.
    async fn close_batch(&self, batch: Batch, work: &InWork, report: &mut PipelineReport) {
        let Batch {
            team,
            plan,
            waiting,
            ..
        } = batch;
        if waiting.is_empty() {
            return;
        }
        // The emergency stop can come while the models read.
        if self.flag("stop.ingest").await.unwrap_or(true) {
            report.deferred += waiting.len();
            for (item, _) in &waiting {
                work.nack(&item.delivery, PUT_BACK).await;
            }
            return;
        }
        let keys: Vec<String> = waiting.iter().map(|(i, _)| i.event.key()).collect();
        let authors: BTreeSet<&str> = waiting
            .iter()
            .filter_map(|(i, _)| i.event.submitted_by.as_deref())
            .collect();
        let author = if authors.len() == 1 {
            authors.into_iter().next().map(str::to_string)
        } else {
            None
        };
        let title = format!(
            "[{team}] {} new, {} updated, {} linked, {} in conflict",
            plan.new, plan.updated, plan.linked, plan.conflicts
        );
        let body = format!(
            "Batch of {} events for team `{team}`.\n\nGit shows only content hashes. The text below comes from the content store.\n\n{}",
            keys.len(),
            plan.sections.join("\n\n")
        );
        let seed = format!("{team}\n{}", keys.join("\n"));
        let opened = self
            .open_change(
                PrKind::Ingest,
                Some(&team),
                author.as_deref(),
                title,
                body,
                plan.ops,
                plan.staged,
                keys,
                &seed,
                BTreeSet::new(),
            )
            .await;
        match opened {
            Ok(record) => {
                report.prs.push(record.id.clone());
                for (item, outcome) in waiting {
                    self.record(&item, outcome, Some(&record.id), work, report)
                        .await;
                }
            }
            Err(e) => {
                // No pull request: nothing is recorded, every event comes back.
                self.note_error("pipeline.open_pr", &team, &e).await;
                report.failed += waiting.len();
                for (item, _) in &waiting {
                    work.nack(&item.delivery, Duration::from_secs(15)).await;
                }
            }
        }
    }

    /// Record what became of an event, then acknowledge it.
    async fn record(
        &self,
        item: &Item,
        outcome: Outcome,
        pr: Option<&str>,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        let event = &item.event;
        let (counter, outcome, keep_text) = match outcome {
            Outcome::Skipped => {
                report.skipped += 1;
                work.ack(&item.delivery).await;
                return;
            }
            Outcome::Deferred(_) => {
                work.nack(&item.delivery, PUT_BACK).await;
                return;
            }
            Outcome::SameAs(key) => (&mut report.skipped, SourceOutcome::SameAs { key }, false),
            Outcome::Dropped(reason) => (
                &mut report.dropped,
                SourceOutcome::Dropped { reason },
                false,
            ),
            Outcome::Held(hold) => (&mut report.held, SourceOutcome::Held { hold }, false),
            Outcome::Empty => (&mut report.empty, SourceOutcome::Empty, false),
            Outcome::Carded(cards) => (
                &mut report.carded,
                SourceOutcome::Carded {
                    cards,
                    pr: pr.map(str::to_string),
                },
                true,
            ),
            Outcome::Carried(pr, cards) => (
                &mut report.carded,
                SourceOutcome::Carded {
                    cards,
                    pr: Some(pr),
                },
                true,
            ),
        };
        let doc = SourceDoc {
            key: event.key(),
            content_hash: event.content_hash(),
            event: keep_text.then(|| event.clone()),
            outcome,
            at: self.now(),
        };
        match self.store.put_source(doc).await {
            Ok(()) => {
                *counter += 1;
                work.ack(&item.delivery).await;
            }
            Err(e) => {
                report.failed += 1;
                self.note_error("pipeline.record_source", &event.key(), &e)
                    .await;
                work.nack(&item.delivery, Duration::from_secs(15)).await;
            }
        }
    }

    /// The confidential filter. Gives a detail text when the event must be held.
    async fn confidential_check(&self, l: &Loaded, text: &str) -> Result<Option<String>> {
        let f = &l.policy.filters.confidential;
        let mut best: BTreeMap<String, f32> = BTreeMap::new();
        for topic in l.scanner.keyword_topics(text) {
            best.insert(topic, f.keyword_floor);
        }
        let questions = ask::confidential(&l.policy.filters);
        // A stand-in model that reads word overlap cannot judge a topic.
        // With it, the keywords and the credential patterns do the work.
        if !questions.is_empty() && self.models.confidential.semantic() {
            for chunk in chunks(text, 6000) {
                for a in self.models.confidential.decide(&chunk, &questions).await? {
                    let p = a.yes();
                    let slot = best.entry(a.id).or_insert(0.0);
                    *slot = slot.max(p);
                }
            }
        }
        let top = best.into_iter().max_by(|a, b| a.1.total_cmp(&b.1));
        Ok(top
            .filter(|(_, p)| *p >= f.hold_threshold)
            .map(|(topic, p)| format!("topic {topic}, probability {p:.2}")))
    }

    /// Hold an event for its owner. The text waits in the hold, nowhere else.
    pub(crate) async fn hold_event(
        &self,
        l: &Loaded,
        event: &Event,
        reason: HoldReason,
        detail: &str,
    ) -> Result<String> {
        let id = format!("hold-{}", uuid::Uuid::now_v7().simple());
        let owner = event.team_or_default().to_string();
        let hold = Hold {
            id: id.clone(),
            reason,
            detail: detail.to_string(),
            owner: owner.clone(),
            team: owner.clone(),
            event: Some(event.clone()),
            cards: vec![],
            created: self.now(),
            expires: self.now()
                + ChronoDuration::hours(i64::from(l.policy.settings.retention.hold_hours)),
        };
        self.store.put_hold(hold).await?;
        self.audit(
            "pipeline",
            "hold.create",
            &id,
            json!({ "reason": reason, "detail": detail, "event": event.key() }),
        )
        .await;
        self.notifier
            .notify(Notice {
                kind: "hold".into(),
                to: owner,
                title: format!("An item waits for your decision ({detail})"),
                detail: json!({ "hold": id, "reason": reason, "event": event.key() }),
            })
            .await;
        Ok(id)
    }

    /// The newest state of a card: planned in this batch, or merged.
    async fn current(&self, batch: &Plan, plan: &Plan, id: &CardId) -> Result<Option<Planned>> {
        if let Some(p) = plan.planned.get(id).or_else(|| batch.planned.get(id)) {
            return Ok(Some(p.clone()));
        }
        Ok(self.store.get_card(id).await?.map(
            |CardRecord {
                 content,
                 pointer,
                 node,
                 ..
             }| Planned {
                node,
                pointer,
                content,
            },
        ))
    }

    /// Stage a content version now, so that later events of the same batch
    /// (and other workers) can see it in the duplicate check.
    async fn stage(
        &self,
        plan: &mut Plan,
        content: &CardContent,
        embedding: Vec<f32>,
    ) -> Result<ContentHash> {
        let version = CardVersion::staged(content.clone(), embedding, self.now());
        let hash = version.hash.clone();
        self.store.put_version(version).await?;
        plan.staged.push(hash.clone());
        Ok(hash)
    }

    /// Add the links and people of an event to an existing card (no new card).
    async fn plan_link(
        &self,
        plan: &mut Plan,
        cur: &Planned,
        event: &Event,
        why: &str,
    ) -> Result<()> {
        let mut content = cur.content.clone();
        content.links.extend(event.links.iter().cloned());
        let confirm = event
            .hints
            .as_ref()
            .is_some_and(|h| h.action == HintAction::Confirm);
        if confirm {
            // A confirmation adds a person, not a source: its text makes no claim.
            let who = event
                .submitted_by
                .clone()
                .unwrap_or_else(|| "unknown".into());
            content.links.push(Link::new("confirmed-by", who.clone()));
            content.people.push(who);
        } else {
            content.links.push(Link::source(&event.key()));
        }
        content.people.extend(event.people.iter().cloned());
        let content = content.normalized()?;
        if content == cur.content {
            plan.cards.push(cur.content.id.clone());
            return Ok(());
        }
        // The search text did not change, so the embedding stays the same.
        let embedding = self
            .store
            .get_version(&cur.pointer.hash)
            .await?
            .map(|v| v.embedding)
            .unwrap_or_default();
        let mut pointer = cur.pointer.clone();
        pointer.hash = self.stage(plan, &content, embedding).await?;
        plan.sections.push(format!(
            "### Linked: `{}` {}\nFrom `{}` ({why}).",
            content.id,
            content.title,
            event.key()
        ));
        plan.ops.push(Op::PutCard {
            node: cur.node.clone(),
            pointer: pointer.clone(),
        });
        plan.planned.insert(
            content.id.clone(),
            Planned {
                node: cur.node.clone(),
                pointer,
                content,
            },
        );
        plan.cards.push(cur.content.id.clone());
        plan.linked += 1;
        Ok(())
    }

    /// Turn one draft into planned changes. Gives a reason when the event must wait.
    async fn plan_draft(
        &self,
        l: &Arc<Loaded>,
        batch: &Plan,
        plan: &mut Plan,
        event: &Event,
        draft: Draft,
        force_update: Option<CardId>,
    ) -> Result<Option<String>> {
        let key = event.key();
        let lang = draft
            .lang
            .clone()
            .or_else(|| event.lang.clone())
            .or_else(|| detect_lang(&draft.what))
            .unwrap_or_else(|| "und".into());
        let mut links = event.links.clone();
        links.push(Link::source(&key));
        let day = event.time.date_naive();
        let mut id = CardContent::id_from(&key, day, &draft.title, None);
        if let Some(other) = plan.planned.get(&id)
            && other.content.what.trim() != draft.what.trim()
        {
            // Two decisions of one event with the same title.
            id = CardContent::id_from(&key, day, &draft.title, Some(&draft.what));
        }
        let content = CardContent {
            id,
            kind: draft.kind,
            title: draft.title.clone(),
            lang,
            what: draft.what.clone(),
            why: draft.why.clone(),
            decided: draft.decided,
            context: draft.context.clone(),
            owner: draft
                .owner
                .clone()
                .unwrap_or_else(|| event.team_or_default().to_string()),
            people: event.people.clone(),
            links,
            created: self.now(),
        }
        .normalized()?;
        let embedding = self
            .models
            .embedder
            .embed(&[content.search_text()])
            .await?
            .pop()
            .unwrap_or_default();

        let related = if self.current(batch, plan, &content.id).await?.is_some() {
            // The event comes again. It gave this card the first time.
            Related::Duplicate(content.id.clone())
        } else {
            match force_update {
                Some(target) => Related::Update(target),
                None => self.relate(l, batch, plan, &content, &embedding).await?,
            }
        };
        let proposed = draft.status == DraftStatus::Proposed;
        let review_by = proposed.then(|| {
            event.time.date_naive()
                + ChronoDuration::days(i64::from(l.policy.settings.proposed.review_days))
        });
        let source_line = |c: &CardContent| {
            c.links
                .iter()
                .map(|l| format!("{}: {}", l.kind, l.target))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let describe = |c: &CardContent, status: CardStatus| {
            format!(
                "- **what:** {}\n- **why:** {}\n- status: {} · kind: {} · owner: {} · lang: {}\n- sources: {}",
                truncate_chars(&c.what, 1500),
                if c.why.is_empty() {
                    "(not given)".to_string()
                } else {
                    truncate_chars(&c.why, 800)
                },
                status.as_str(),
                c.kind.as_str(),
                c.owner,
                c.lang,
                source_line(c)
            )
        };

        match related {
            Related::Defer(why) => return Ok(Some(why)),
            Related::Duplicate(of) => {
                let cur = self
                    .current(batch, plan, &of)
                    .await?
                    .ok_or_else(|| Error::Conflict(format!("card {of} vanished")))?;
                self.plan_link(plan, &cur, event, "the same decision again")
                    .await?;
            }
            Related::New => {
                let node = self.place(&l.tree, &content.search_text()).await?;
                let status = if proposed {
                    CardStatus::Proposed
                } else {
                    CardStatus::Active
                };
                let hash = self.stage(plan, &content, embedding).await?;
                let mut pointer = Pointer::new(content.id.clone(), hash, status);
                pointer.review_by = review_by;
                let path = l.tree.path_titles(&node).join(" / ");
                plan.sections.push(format!(
                    "### New: {} (`{}`) → {path}\n{}",
                    content.title,
                    content.id,
                    describe(&content, status)
                ));
                plan.ops.push(Op::PutCard {
                    node: node.clone(),
                    pointer: pointer.clone(),
                });
                plan.cards.push(content.id.clone());
                plan.planned.insert(
                    content.id.clone(),
                    Planned {
                        node,
                        pointer,
                        content,
                    },
                );
                plan.new += 1;
            }
            Related::Update(of) => {
                let cur = self
                    .current(batch, plan, &of)
                    .await?
                    .ok_or_else(|| Error::not_found(format!("card {of}")))?;
                let hash = self.stage(plan, &content, embedding).await?;
                if proposed {
                    // A proposal to change a decision does not replace it yet.
                    let mut pointer = Pointer::new(content.id.clone(), hash, CardStatus::Proposed);
                    pointer.review_by = review_by;
                    pointer.see_also = vec![of.clone()];
                    plan.sections.push(format!(
                        "### Proposed change: {} (`{}`) to `{of}` {}\n{}",
                        content.title,
                        content.id,
                        cur.content.title,
                        describe(&content, CardStatus::Proposed)
                    ));
                    plan.ops.push(Op::PutCard {
                        node: cur.node.clone(),
                        pointer: pointer.clone(),
                    });
                    plan.planned.insert(
                        content.id.clone(),
                        Planned {
                            node: cur.node.clone(),
                            pointer,
                            content: content.clone(),
                        },
                    );
                    plan.new += 1;
                } else {
                    let mut pointer = Pointer::new(content.id.clone(), hash, CardStatus::Active);
                    pointer.supersedes = vec![of.clone()];
                    let mut old = cur.pointer.clone();
                    old.status = CardStatus::Superseded;
                    old.superseded_by = Some(content.id.clone());
                    plan.sections.push(format!(
                        "### Update: {} (`{}`) supersedes `{of}`\n```diff\n{}```\n{}",
                        content.title,
                        content.id,
                        line_diff(&cur.content.what, &content.what),
                        describe(&content, CardStatus::Active)
                    ));
                    plan.ops.push(Op::PutCard {
                        node: cur.node.clone(),
                        pointer: pointer.clone(),
                    });
                    plan.ops.push(Op::PutCard {
                        node: cur.node.clone(),
                        pointer: old.clone(),
                    });
                    plan.planned.insert(
                        content.id.clone(),
                        Planned {
                            node: cur.node.clone(),
                            pointer,
                            content: content.clone(),
                        },
                    );
                    plan.planned.insert(
                        of.clone(),
                        Planned {
                            node: cur.node.clone(),
                            pointer: old,
                            content: cur.content.clone(),
                        },
                    );
                    plan.updated += 1;
                }
                plan.cards.push(content.id.clone());
            }
            Related::Conflict(with) => {
                let node = self.place(&l.tree, &content.search_text()).await?;
                let hash = self.stage(plan, &content, embedding).await?;
                let status = if proposed {
                    CardStatus::Proposed
                } else {
                    CardStatus::Conflict
                };
                let mut pointer = Pointer::new(content.id.clone(), hash, status);
                pointer.review_by = review_by;
                if proposed {
                    pointer.see_also = with.clone();
                } else {
                    pointer.conflicts_with = with.clone();
                }
                let mut titles = Vec::new();
                for other_id in &with {
                    let Some(other) = self.current(batch, plan, other_id).await? else {
                        continue;
                    };
                    titles.push(format!("`{other_id}` {}", other.content.title));
                    if !proposed {
                        // Never pick a winner. Keep both sides and mark both.
                        let mut p = other.pointer.clone();
                        p.status = CardStatus::Conflict;
                        if !p.conflicts_with.contains(&content.id) {
                            p.conflicts_with.push(content.id.clone());
                        }
                        plan.ops.push(Op::PutCard {
                            node: other.node.clone(),
                            pointer: p.clone(),
                        });
                        plan.planned.insert(
                            other_id.clone(),
                            Planned {
                                node: other.node,
                                pointer: p,
                                content: other.content,
                            },
                        );
                    }
                }
                plan.sections.push(format!(
                    "### Conflict: {} (`{}`) disagrees with {}\nBoth sides are kept.\n{}",
                    content.title,
                    content.id,
                    titles.join(", "),
                    describe(&content, status)
                ));
                plan.ops.push(Op::PutCard {
                    node: node.clone(),
                    pointer: pointer.clone(),
                });
                plan.cards.push(content.id.clone());
                plan.planned.insert(
                    content.id.clone(),
                    Planned {
                        node,
                        pointer,
                        content,
                    },
                );
                if proposed {
                    plan.new += 1;
                } else {
                    plan.conflicts += 1;
                }
            }
        }
        Ok(None)
    }

    /// Checks 3 and 4 of the duplicate detection: find similar cards, then
    /// compare the new card with each of them.
    async fn relate(
        &self,
        l: &Loaded,
        batch: &Plan,
        plan: &Plan,
        content: &CardContent,
        embedding: &[f32],
    ) -> Result<Related> {
        let dedup = &l.policy.settings.dedup;
        let threshold = match dedup.similarity_threshold {
            AutoF32::Auto => self.models.embedder.duplicate_threshold(),
            AutoF32::Value(v) => v,
        };
        let scope = SearchScope {
            staged: true,
            hidden: false,
        };

        // Check 3: similar cards by meaning, widened by a word search.
        let mut hits = self
            .store
            .search_vector(embedding, dedup.max_candidates * 3, scope)
            .await?;
        hits.retain(|h| h.score >= threshold);
        for h in self
            .store
            .search_text(&content.title, dedup.max_candidates, scope)
            .await?
        {
            if hits.iter().any(|x| x.hash == h.hash) {
                continue;
            }
            if let Some(v) = self.store.get_version(&h.hash).await? {
                let score = cosine(embedding, &v.embedding);
                if score >= 0.8 * threshold {
                    hits.push(ygg_core::ports::Hit { score, ..h });
                }
            }
        }
        hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));

        let mut candidates: Vec<CardContent> = Vec::new();
        let mut seen = BTreeSet::new();
        for h in hits {
            let planned = plan.planned.get(&h.id).or_else(|| batch.planned.get(&h.id));
            if h.staged && planned.is_none() {
                // Staged by another open pull request: wait for it, then compare.
                if let Some(pr) = self.staged_in(&h.hash).await? {
                    return Ok(Related::Defer(format!(
                        "a similar card waits in pull request {pr}"
                    )));
                }
                continue;
            }
            if h.id == content.id || !seen.insert(h.id.clone()) {
                continue;
            }
            if h.staged {
                candidates.extend(planned.map(|p| p.content.clone()));
            } else if matches!(
                h.status,
                Some(CardStatus::Active | CardStatus::Proposed | CardStatus::Conflict)
            ) {
                // The planned state wins when this batch already changed the card.
                match self.current(batch, plan, &h.id).await? {
                    Some(p) if p.pointer.status != CardStatus::Superseded => {
                        candidates.push(p.content)
                    }
                    _ => {}
                }
            }
            if candidates.len() >= dedup.max_candidates {
                break;
            }
        }

        // Check 4: compare. The decision model clears the obvious cases, the
        // writer model decides the close ones.
        let mut update = None;
        let mut conflicts = Vec::new();
        for existing in candidates {
            if self.models.decider.semantic() {
                let a = self
                    .models
                    .decider
                    .decide(&ask::pair(&existing, content), &[ask::same_topic()])
                    .await?;
                if a.first().is_some_and(|a| a.yes() < ask::SAME_TOPIC_MIN) {
                    continue;
                }
            }
            match self
                .models
                .writer
                .compare(&existing, content)
                .await?
                .relation
            {
                Relation::Same => return Ok(Related::Duplicate(existing.id)),
                Relation::Update => {
                    update.get_or_insert(existing.id);
                }
                Relation::Conflict => conflicts.push(existing.id),
                Relation::Different => {}
            }
        }
        Ok(match (update, conflicts.is_empty()) {
            (Some(of), _) => Related::Update(of),
            (None, false) => Related::Conflict(conflicts),
            (None, true) => Related::New,
        })
    }

    /// The open pull request that staged this version.
    async fn staged_in(&self, hash: &ContentHash) -> Result<Option<String>> {
        let version = self.store.get_version(hash).await?;
        let staged = version.filter(|v| v.state == VersionState::Staged);
        match staged.and_then(|v| v.pr) {
            Some(pr) if self.is_open(&pr).await? => Ok(Some(pr)),
            _ => Ok(None),
        }
    }

    /// Open a pull request for a list of operations and record it.
    pub(crate) async fn open_change(
        &self,
        kind: PrKind,
        team: Option<&str>,
        author: Option<&str>,
        title: String,
        body: String,
        ops: Vec<Op>,
        staged: Vec<ContentHash>,
        sources: Vec<String>,
        seed: &str,
        flags: BTreeSet<String>,
    ) -> Result<PrRecord> {
        let l = self.loaded();
        let mut ws = Workspace::new(l.tree.clone());
        for path in Workspace::needed_paths(&l.tree, &ops) {
            let content = self.forge.read(&l.head, &path).await?;
            ws.load(path, content);
        }
        ws.apply_all(&ops)?;
        let changes = ws.changes();
        if changes.is_empty() {
            return Err(Error::invalid("the change has no effect"));
        }
        let branch = branch_of(kind, seed);
        let new = |branch: String| NewPr {
            branch,
            base: l.head.clone(),
            title: title.clone(),
            body: body.clone(),
            message: format!("{title}\n\nMade by Yggdrasil ({}).", kind.as_str()),
            author: author.map(str::to_string),
            changes: changes.clone(),
        };
        let info = match self.forge.open_pr(new(branch.clone())).await {
            Ok(info) => info,
            Err(Error::Conflict(_)) => match self.forge.find_pr(&branch).await? {
                // The same batch was opened before a crash. Adopt it.
                Some(info)
                    if info.state == PrState::Open
                        && self.store.get_pr(&info.id).await?.is_none() =>
                {
                    info
                }
                _ => {
                    self.forge
                        .open_pr(new(format!(
                            "{branch}-{}",
                            &uuid::Uuid::new_v4().simple().to_string()[..6]
                        )))
                        .await?
                }
            },
            Err(e) => return Err(e),
        };
        let record = PrRecord {
            id: info.id.clone(),
            branch: info.branch.clone(),
            kind,
            team: team.map(str::to_string),
            author: author.map(str::to_string),
            title,
            state: PrState::Open,
            level: l.policy.levels.lowest().to_string(),
            reasons: vec![],
            ops,
            staged: staged.clone(),
            sources,
            reviews: vec![],
            created: self.now(),
            waiting_since: self.now(),
            merged_commit: None,
            applied: false,
            replaced_by: None,
            rebuilds: 0,
            head: info.head_commit.clone(),
            earlier_heads: vec![],
            flags,
        };
        self.store.put_pr(&record).await?;
        for hash in &staged {
            self.store.set_version_pr(hash, Some(&record.id)).await?;
        }
        self.audit(
            author.unwrap_or("pipeline"),
            "pr.open",
            &record.id,
            json!({ "kind": kind.as_str(), "team": team, "branch": record.branch, "ops": record.ops.len() }),
        )
        .await;
        Ok(record)
    }
}
