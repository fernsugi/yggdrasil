//! The write path: events from the queue become cards in a pull request.
//!
//! For each event: filter, extract, check for duplicates, place, stage the
//! text in the content store, and add pointer changes to the batch. One
//! batch of one team becomes one pull request. An event is acknowledged
//! only after its pull request exists, so a crash loses nothing.

use crate::actor::{Actor, Scope};
use crate::ask;
use crate::asked::lacks_text;
use crate::engine::{Engine, Loaded, ns};
use crate::fit::Change;
use crate::keep::InWork;
use crate::off_record::{MERGED_DUPLICATE, cards_of, mark_of};
use crate::opening::other_name;
use crate::relate::{Compared, Related, Said, said_when, still_newest};
use crate::review::{Ended, INCOMPLETE, REFUSED};
use crate::walk::chunks;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures::stream::FuturesOrdered;
use futures::{FutureExt as _, StreamExt as _};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;
use ygg_core::card::{
    CardContent, CardRecord, CardStatus, CardVersion, Draft, DraftStatus, Pointer,
};
use ygg_core::event::{Event, HintAction, Link, is_slug};
use ygg_core::ids::{CardId, ContentHash, NodeId, from_store, sha256_hex};
use ygg_core::ports::{
    Decider, Delivery, Hold, HoldReason, NewPr, Notice, PrKind, PrRecord, PrState, SourceDoc,
    SourceOutcome,
};
use ygg_core::repo::{Op, PrDiff, Workspace};
use ygg_core::text::{counted, detect_lang, language_code};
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
/// The same when the next try can work at once.
const SOON: Duration = Duration::from_secs(15);

/// The start of the branch names of our own pull requests.
pub(crate) const OUR_BRANCHES: &str = "ygg/";

/// The branch of a pull request that we make. The same change gives the same
/// name, so after a crash the pull request is found again.
fn branch_of(kind: PrKind, seed: &str) -> String {
    let hash = sha256_hex(seed.as_bytes());
    format!("{OUR_BRANCHES}{}/{}", kind.as_str(), &hash[..12])
}

/// How long an event waits after its `failures`th failure: 30 seconds, then
/// twice as long each time, up to one hour.
fn retry_wait(failures: u64) -> Duration {
    let doublings = failures.saturating_sub(1).min(7);
    Duration::from_secs((30u64 << doublings).min(3600))
}

fn failures_of(note: Option<Value>) -> Failures {
    let note = note.and_then(|v| serde_json::from_value(v).ok());
    note.unwrap_or_default()
}

/// There is no pull request for a batch. Can one of its events be the reason,
/// and not the forge?
fn can_be_one_event(e: &Error) -> bool {
    !matches!(
        e,
        Error::External(_) | Error::RateLimited { .. } | Error::Unavailable(_) | Error::Denied(_)
    )
}

/// Run a piece of work so that a panic in it is an error.
pub(crate) async fn contained<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    // The text of a panic can hold a part of an event or a card. It stays in the
    // error output of the process and does not go to the audit log.
    AssertUnwindSafe(Box::pin(work))
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err(Error::internal("a bug: the work on this item panicked")))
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
    /// It took no events, because texts still wait for their search vectors.
    pub waits: bool,
}

/// A card as planned in the current batch, or as it is merged.
#[derive(Clone)]
pub(crate) struct Planned {
    pub node: NodeId,
    pub pointer: Pointer,
    pub content: CardContent,
    /// An emergency quarantine hides it.
    pub hidden: bool,
    /// Its pointer as it was merged when the plan began. `None`: it is new.
    pub merged: Option<Pointer>,
}

impl From<CardRecord> for Planned {
    fn from(card: CardRecord) -> Self {
        Self {
            node: card.node,
            merged: Some(card.pointer.clone()),
            pointer: card.pointer,
            content: card.content,
            hidden: card.hidden,
        }
    }
}

/// The failures of one event so far.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Failures {
    all: u64,
    /// Failures of the event itself: other events went through since `first`.
    own: u64,
    /// When it failed first, in milliseconds since 1970.
    first: i64,
    /// The part of its batch that it comes with, see [`Batch`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    part: String,
}

/// The changes one event adds to a batch.
#[derive(Default)]
pub(crate) struct Plan {
    staged: Vec<ContentHash>,
    /// The cards that change, with their new state.
    pub planned: BTreeMap<CardId, Planned>,
    /// When the events happened, by key.
    pub said: BTreeMap<String, DateTime<Utc>>,
    cards: Vec<CardId>,
    /// The drafts that a person must look at first, when they are new cards.
    doubts: BTreeSet<CardId>,
    /// These new cards.
    asks: Vec<CardContent>,
    /// The held items that end when the event is on record.
    late: BTreeSet<String>,
    /// The cards of it that this change does not bring: one waits for its owner, or it
    /// is merged and has all that the event gives it.
    held: BTreeSet<CardId>,
    new: usize,
    updated: usize,
    linked: usize,
    conflicts: usize,
}

impl Plan {
    /// Plan the new state of a card.
    pub(crate) fn put(&mut self, card: Planned) {
        self.planned.insert(card.content.id.clone(), card);
    }

    /// What the pull request of this plan changes.
    pub(crate) fn into_change(self) -> Change {
        let mut change = Change {
            staged: self.staged,
            ..Change::default()
        };
        for (id, card) in self.planned {
            change.cards.insert(id, card.merged);
            change.ops.push(Op::PutCard {
                node: card.node,
                pointer: card.pointer,
            });
        }
        change
    }

    fn absorb(&mut self, other: Plan) {
        self.staged.extend(other.staged);
        self.planned.extend(other.planned);
        self.said.extend(other.said);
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
    /// It comes again, and people refused what it gave before: the level.
    refused: Option<String>,
    /// The held items that end when it is on record.
    late: BTreeSet<String>,
    /// Its cards that are not in its pull request, see [`Plan::held`].
    held: BTreeSet<CardId>,
    /// Its pull request is the one of an earlier try.
    found: bool,
    /// The part of its batch, see [`Batch`].
    part: String,
}

/// What all events of one pass share.
struct Pass {
    loaded: Arc<Loaded>,
    /// What its new cards are compared with.
    compares: Compared,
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
    /// This person took it off the record.
    OffRecord(String),
    /// This open pull request brings its cards already, but that is not on
    /// record.
    Carried(String, Vec<CardId>),
    /// It must wait, and why.
    Wait(String),
    /// It must wait for these open pull requests.
    WaitFor(BTreeSet<String>),
    /// Another event said the same words before.
    SameWords(First),
    /// Nothing to keep, and why.
    Drop(String),
    /// The owner must look at it first.
    Hold(HoldReason, String),
    /// A participant confirms this card.
    Confirm(CardId),
    /// The cards that the writer found. Can be empty.
    Drafts(Vec<Draft>),
}

/// The first event that said something, and what became of it.
struct First {
    key: String,
    cards: Vec<CardId>,
    pr: Option<String>,
}

/// The same words need no model to read them again. The hash of the text does
/// not cover the title and the hints, and they can change what an event says.
fn same_words(a: &Event, b: &Event) -> bool {
    a.title == b.title && a.hints == b.hints && a.content_hash() == b.content_hash()
}

/// Did the sender write the parts of the card? Then the writer reads nothing.
fn has_parts(event: &Event) -> bool {
    let what = event.hints.as_ref().and_then(|h| h.what.as_ref());
    what.is_some_and(|what| !what.trim().is_empty())
}

/// Two workers finished the same event. The first record stays, and it names
/// the cards of both.
fn both(mut first: SourceDoc, second: SourceDoc) -> SourceDoc {
    if let SourceOutcome::Carded { cards, pr } = &mut first.outcome
        && let SourceOutcome::Carded {
            cards: more,
            pr: its,
        } = second.outcome
    {
        let known = cards.len();
        add(cards, more);
        if cards.len() > known {
            *pr = its;
        }
    }
    first
}

/// An event was read again. Its new record also names the cards from `before`
/// that are still `there`.
fn with_earlier(mut new: SourceDoc, before: &[CardId], there: &BTreeSet<CardId>) -> SourceDoc {
    if let SourceOutcome::Carded { cards, .. } | SourceOutcome::Held { cards, .. } =
        &mut new.outcome
    {
        let earlier = before.iter().filter(|c| there.contains(c));
        add(cards, earlier.cloned().collect());
    }
    new
}

/// Each card once.
fn add(cards: &mut Vec<CardId>, more: Vec<CardId>) {
    cards.extend(more);
    let mut seen = BTreeSet::new();
    cards.retain(|c| seen.insert(c.clone()));
}

/// The events of one team in one pass. They become one pull request.
struct Batch {
    team: String,
    /// The level where people refused what these events gave before.
    refused: Option<String>,
    /// One event can be the reason that there is no pull request for all of
    /// them. So the next try is in two halves, `a` and `b`, then in quarters
    /// like `ab`. In the end only this one waits. Empty: not divided.
    part: String,
    plan: Plan,
    /// Events that wait for the pull request.
    waiting: Vec<(Item, Outcome)>,
    /// Texts of this batch, by content hash: the event and its cards.
    texts: BTreeMap<String, (Event, Vec<CardId>)>,
}

impl Batch {
    fn new(team: &str, item: &Item) -> Self {
        Self {
            team: team.to_string(),
            refused: item.refused.clone(),
            part: item.part.clone(),
            plan: Plan::default(),
            waiting: Vec::new(),
            texts: BTreeMap::new(),
        }
    }

    fn has(&self, event: &Event) -> bool {
        let key = event.key();
        self.waiting.iter().any(|(item, _)| item.event.key() == key)
    }

    /// Does the pull request of this batch bring one of these cards?
    fn brings(&self, outcome: &Outcome) -> bool {
        match outcome {
            Outcome::Carded(cards) | Outcome::Same(cards) => {
                cards.iter().any(|c| self.plan.planned.contains_key(c))
            }
            _ => false,
        }
    }
}

enum Outcome {
    Skipped,
    OffRecord(String),
    Dropped(String),
    Held(String),
    Empty,
    Carded(Vec<CardId>),
    /// It says the same words as an earlier event, so it has the same cards.
    Same(Vec<CardId>),
    /// Its cards are in this pull request already.
    Carried(String, Vec<CardId>),
    Deferred(String),
    /// It waits for these open pull requests.
    WaitsFor(BTreeSet<String>),
}

impl Engine {
    /// Accept an event and put it on the queue. This is the only way in.
    pub async fn submit(&self, actor: &Actor, mut event: Event) -> Result<String> {
        let person = !actor.scopes.contains(&Scope::Ingest);
        if person {
            actor.require(Scope::Write)?;
            if event.source != "harness" {
                return Err(Error::Denied(
                    "only connectors can submit events for a source system; use source `harness`"
                        .into(),
                ));
            }
        }
        event.submitted_by = Some(actor.id.clone());
        let lang = event.lang.as_deref().and_then(language_code);
        event.lang = lang.or_else(|| detect_lang(&event.content));
        event.validate()?;
        // The queue takes events also while the store does not answer.
        let count = async {
            match person {
                true => self.write_call(actor).await,
                false => Ok(()),
            }
        };
        let (counted, stopped) = futures::join!(count, self.flag("stop.ingest"));
        if let Err(e @ Error::RateLimited { .. }) = counted {
            return Err(e);
        }
        if stopped.unwrap_or(false) {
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
    /// run one after another, in the order in which the events happened.
    pub async fn run_pipeline(&self) -> Result<PipelineReport> {
        let mut report = PipelineReport::default();
        if self.flag("stop.ingest").await? {
            return Ok(report);
        }
        // A new decision is compared with all others by their vectors.
        if !self.all_have_vectors().await? {
            report.waits = true;
            return Ok(report);
        }
        // Without the forge the work of this pass could not be saved.
        self.forge.head().await?;
        // The filters are policy: the newest one counts. Another process can have
        // merged since the last pass of this one.
        let loaded = self.with_policy().await?;
        // The models can read for a long time. A card that somebody hides or
        // shows in this time counts as not compared.
        let compares = self.compares_with(&loaded).await?;
        let settings = &loaded.policy.settings.batch;
        let deliveries = self
            .queue
            .pull(settings.max_events, Duration::from_millis(20))
            .await?;
        if deliveries.is_empty() {
            return Ok(report);
        }
        let work = InWork::new(self.queue.clone(), &deliveries);
        let carried = async {
            report.prs.extend(self.find_opened(&deliveries).await?);
            self.carried().await
        };
        let carried = match carried.await {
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
            compares,
            carried,
            stopped: AtomicBool::new(false),
        };
        let mut items: Vec<Item> = Vec::new();
        for delivery in deliveries {
            // What an older version took goes on, also when it is too long for
            // this one.
            match from_store::<Event>(&delivery.payload)
                .map_err(Error::from)
                .map(Event::without_bad_fields)
                .and_then(|e| e.check().map(|()| e))
            {
                Ok(event) => {
                    let mut item = Item {
                        delivery,
                        event,
                        twin: false,
                        refused: None,
                        late: BTreeSet::new(),
                        held: BTreeSet::new(),
                        found: false,
                        part: String::new(),
                    };
                    match self.keep_owner(&mut item.event).await {
                        Ok(()) => items.push(item),
                        Err(e) => {
                            self.take_failure(&loaded, item, &e, &work, &mut report)
                                .await;
                        }
                    }
                }
                Err(e) => {
                    // A message that is not an event can never succeed. Drop it, on the record.
                    self.note_error("pipeline.bad_message", &delivery.id, &e)
                        .await;
                    work.ack(&delivery).await;
                }
            }
        }
        report.events = items.len();
        if !items.is_empty() {
            let refused = self.refused_events().await?;
            for item in &mut items {
                item.refused = refused.get(&item.event.key()).cloned();
            }
        }
        if items.iter().any(|i| i.delivery.attempt > 1) {
            let failures = self.store.kv_list(ns::FAILURES).await?.into_iter();
            let failures: BTreeMap<String, Value> = failures.collect();
            for item in &mut items {
                let failures = failures.get(&item.event.key());
                item.part = failures_of(failures.cloned()).part;
            }
        }
        let now = self.now();
        // The parts of an older batch come before new events.
        items.sort_by_cached_key(|i| {
            let team = i.event.team_or_default().to_string();
            let new = i.part.is_empty();
            let said = said_when(&i.event, now);
            (team, i.refused.clone(), new, i.part.clone(), said)
        });
        let mut texts = BTreeSet::new();
        for item in &mut items {
            item.twin = !texts.insert(item.event.content_hash());
        }

        let stopped = &pass.stopped;
        let (send, mut read_items) = tokio::sync::mpsc::channel(1);
        let parallel = settings.parallel.max(1);
        let reader = async {
            let send = send;
            let mut items = items.into_iter();
            let mut reads = FuturesOrdered::new();
            // What is read, and waits for the planner. The other reads must go
            // on in this time: a request that nobody looks at for a while
            // counts as timed out, although its answer is there.
            let mut ready = VecDeque::new();
            loop {
                while reads.len() + ready.len() < parallel
                    && let Some(item) = items.next()
                {
                    reads.push_back(self.read_item(&pass, item));
                }
                tokio::select! {
                    place = send.reserve(), if !ready.is_empty() => {
                        let (Ok(place), Some(read)) = (place, ready.pop_front()) else {
                            break;
                        };
                        place.send(read);
                    }
                    Some(read) = reads.next() => ready.push_back(read),
                    else => break,
                }
            }
        };
        let planner = async {
            let mut batch: Option<Batch> = None;
            let mut failures_in_a_row = 0;
            while let Some((item, read)) = read_items.recv().await {
                let team = item.event.team_or_default();
                let other = |b: &mut Batch| {
                    b.team != team || b.refused != item.refused || b.part != item.part
                };
                if let Some(done) = batch.take_if(other) {
                    Box::pin(self.close_batch(&pass, done, &work, &mut report)).await;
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
                let batch = batch.get_or_insert_with(|| Batch::new(team, &item));
                // What a filter drops says nothing about the other models.
                let has_drafts = matches!(read, Ok(Read::Drafts(_)));
                match Box::pin(self.plan_item(&pass, batch, &item, read)).await {
                    Ok((outcome, plan)) => {
                        if has_drafts {
                            failures_in_a_row = 0;
                            let now = self.now().timestamp_millis();
                            self.last_event_ok.store(now, Ordering::Relaxed);
                            if !has_parts(&item.event) {
                                self.last_read_ok.store(now, Ordering::Relaxed);
                            }
                        }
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
                Box::pin(self.close_batch(&pass, done, &work, &mut report)).await;
            }
        };
        tokio::join!(reader, planner);
        Ok(report)
    }

    /// A person who changes or confirms a card does not have to know whose it
    /// is. Without a team the event belongs to the owner of the card.
    async fn keep_owner(&self, event: &mut Event) -> Result<()> {
        let Some(hints) = event.hints.as_mut().filter(|_| event.team.is_none()) else {
            return Ok(());
        };
        if let Some(id) = &hints.card
            && let Some(card) = self.store.get_card(id).await?
        {
            let owner = card.content.owner;
            // An owner can be a name that no team can have.
            event.team = Some(owner.clone()).filter(|o| is_slug(o));
            hints.owner.get_or_insert(owner);
        }
        Ok(())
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
        if let Some(by) = self.off_record(event).await? {
            return Ok(Read::OffRecord(by));
        }

        // Check 1: the same event again (a retry or a resent webhook).
        if self.is_done(event).await? {
            return Ok(Read::Seen);
        }
        if let Some(record) = pass.carried.get(&key) {
            let cards = self.cards_from(record, event).await?;
            // Without its cards it only waits for its end.
            if !cards.is_empty() {
                return Ok(Read::Carried(record.id.clone(), cards));
            }
        }

        // An earlier pass read it, and it has to wait for something else.
        let mut waits = self.still_waits(&key).await?;
        if waits.is_empty() {
            waits = self.goes_on_in(event).await?;
        }
        if !waits.is_empty() {
            return Ok(Read::WaitFor(waits));
        }

        // Check 2: the same words from another tool.
        if let Some(orig) = self
            .store
            .find_source_by_hash(&event.content_hash())
            .await?
            .filter(|orig| orig.key != key)
            .filter(|orig| orig.event.as_ref().is_some_and(|e| same_words(e, event)))
        {
            if self.comes_again(&orig).await? {
                // Its cards are not in the tree. New ones are on the way.
                return Ok(Read::Wait(format!(
                    "the same text, {}, is processed again",
                    orig.key
                )));
            }
            if let SourceOutcome::Carded { cards, pr } = orig.outcome {
                // Its cards get what is new: the links and the people.
                if let Some(hold) = self.must_hold(l, event, &event.text_around()).await? {
                    return Ok(hold);
                }
                return Ok(Read::SameWords(First {
                    key: orig.key,
                    cards,
                    pr,
                }));
            }
        }
        self.read_text(l, event).await
    }

    /// The filters and the writer read the text of an event.
    async fn read_text(&self, l: &Loaded, event: &Event) -> Result<Read> {
        // Known noise is dropped. What a person logged is never noise.
        if event.hints.is_none()
            && l.scanner
                .should_drop(event.title.as_deref(), &event.content)
        {
            return Ok(Read::Drop("matched a drop pattern".into()));
        }
        let all = format!("{}\n{}", event.text_around(), event.content);
        if let Some(hold) = self.must_hold(l, event, &all).await? {
            // Nobody has to read the private talk of others. Only this model
            // may see a text that can be confidential.
            let private = match hold {
                Read::Hold(HoldReason::Confidential, _) => {
                    self.irrelevant(l, &*self.models.confidential, event)
                        .await?
                }
                _ => None,
            };
            return Ok(private.unwrap_or(hold));
        }
        if let Some(drop) = self.irrelevant(l, &*self.models.decider, event).await? {
            return Ok(drop);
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
            let mut read = match read? {
                read @ (Read::Seen | Read::OffRecord(_)) => read,
                // Delivered twice, and the first one waits in this batch. Or
                // another worker finished it while the models read.
                _ if batch.has(event) || self.is_done(event).await? => Read::Seen,
                Read::Later => match batch.texts.get(&event.content_hash()) {
                    Some((first, cards))
                        if same_words(first, event) && !pass.carried.contains_key(&event.key()) =>
                    {
                        let around = event.text_around();
                        if let Some(by) = self.off_record(event).await? {
                            Read::OffRecord(by)
                        } else if let Some(hold) =
                            self.must_hold(&pass.loaded, event, &around).await?
                        {
                            hold
                        } else {
                            Read::SameWords(First {
                                key: first.key(),
                                cards: cards.clone(),
                                pr: None,
                            })
                        }
                    }
                    // The earlier event gave no card in this batch.
                    _ => self.read_event(pass, event).await?,
                },
                read => read,
            };
            if let Read::SameWords(first) = &read {
                if let Some(planned) = self.plan_same(&batch.plan, event, first).await? {
                    return Ok(planned);
                }
                read = self.read_text(&pass.loaded, event).await?;
            }
            self.plan_event(
                &pass.loaded,
                &batch.plan,
                event,
                read,
                item.refused.as_deref(),
            )
            .await
        })
        .await
    }

    /// An event gets on record with the open pull request that has its cards.
    /// The models can read for minutes since the pipeline found it. When the pull
    /// request does not have the event any more, the next pass looks again.
    async fn carried_by(&self, pr: String, cards: Vec<CardId>, event: &Event) -> Result<Outcome> {
        let (record, key) = (self.store.get_pr(&pr).await?, event.key());
        let has_it = |r: &PrRecord| r.state != PrState::Closed && r.sources.contains(&key);
        let Some(record) = record.filter(has_it) else {
            let why = format!("pull request {pr} does not have it any more");
            return Ok(Outcome::Deferred(why));
        };
        // The merge bot went on with this pull request before the event was on
        // record, and a card of the event left it: to its owner, or because of
        // another event. Nothing is wrong with what this event said. So it is
        // read again after the end of the pull request.
        if record.flags.contains(INCOMPLETE)
            && (self.is_noted(&key, &record).await? || !self.late_holds(&key).await?.is_empty())
        {
            return Ok(Outcome::WaitsFor([pr].into()));
        }
        Ok(Outcome::Carried(pr, cards))
    }

    /// An event is on record, and nothing asks for it again. The queue gives an
    /// event to another worker when one stands still for too long. So this can
    /// also become true while this worker has it.
    async fn is_done(&self, event: &Event) -> Result<bool> {
        match self.store.get_source(&event.key()).await? {
            Some(doc) => Ok(!self.comes_again(&doc).await?),
            None => Ok(false),
        }
    }

    /// The open pull requests that an event waits for, as an earlier pass
    /// noted them. A rebuilt one goes on under another id.
    pub(crate) async fn still_waits(&self, key: &str) -> Result<BTreeSet<String>> {
        let mut open = BTreeSet::new();
        let Some(note) = self.store.kv_get(ns::WAITS, key).await? else {
            return Ok(open);
        };
        for pr in serde_json::from_value::<Vec<String>>(note).unwrap_or_default() {
            if let Some(last) = self.last_rebuild(&pr).await?
                && self.is_open(&last.id).await?
            {
                open.insert(last.id);
            }
        }
        if open.is_empty() {
            self.store.kv_delete(ns::WAITS, key).await?;
        }
        Ok(open)
    }

    /// An event says the same words as an earlier one: it becomes a source of
    /// the same cards. `None` when it must be read by itself. The words are news
    /// again when something said in between replaced a card, or a card is held,
    /// refused or deleted. Or the event gave cards before it was on record.
    async fn plan_same(
        &self,
        batch: &Plan,
        event: &Event,
        first: &First,
    ) -> Result<Option<(Outcome, Plan)>> {
        let key = event.key();
        if !self.late_holds(&key).await?.is_empty() {
            // The first event can have given less than this one.
            return Ok(None);
        }
        let mut waits = BTreeSet::new();
        let mut cards: BTreeMap<CardId, Planned> = BTreeMap::new();
        let mut plan = Plan::default();
        for id in self.gone_cards(&first.key).await? {
            // The record of the first event does not name this one any more. Or people
            // refused only what the first event gave it.
            let card = self.kept(batch, &plan, &id).await?;
            if card.is_none_or(|card| !first.cards.contains(&card.content.id)) {
                return Ok(None);
            }
        }
        for id in &first.cards {
            let Some(card) = self.kept(batch, &plan, id).await? else {
                match &first.pr {
                    // Linked now, the source would get lost.
                    Some(pr) if self.is_open(pr).await? => waits.insert(pr.clone()),
                    _ => return Ok(None),
                };
                continue;
            };
            if card.pointer.usual_status() == CardStatus::Superseded {
                let news = match &card.pointer.superseded_by {
                    Some(by) => match self.current(batch, &plan, by).await? {
                        Some(by) => {
                            self.said_at(batch, &plan, &by.content).await?
                                < said_when(event, self.now())
                        }
                        // Deleted. Nobody knows what came first.
                        None => false,
                    },
                    None => true,
                };
                if news {
                    return Ok(None);
                }
            }
            if self
                .is_refused_link(batch, &plan, &card.content, &key)
                .await?
            {
                return Ok(None);
            }
            cards.insert(card.content.id.clone(), card);
        }
        // Another pull request can replace one of the cards.
        for record in self.store.list_prs(true).await? {
            let replaces = record.ops.iter().any(|op| {
                matches!(op, Op::PutCard { pointer, .. }
                    if pointer.superseded_by.is_some()
                        && cards.get(&pointer.id).is_some_and(|c| c.pointer.superseded_by.is_none()))
            });
            if replaces && self.is_open(&record.id).await? {
                waits.insert(record.id);
            }
        }
        if !waits.is_empty() {
            return Ok(Some((Outcome::WaitsFor(waits), Plan::default())));
        }
        if cards.is_empty() {
            return Ok(None);
        }
        plan.said.insert(key.clone(), said_when(event, self.now()));
        let mut its = Vec::new();
        for (id, card) in cards {
            let waits = self.plan_link(batch, &mut plan, &card, event).await?;
            let idea = self.is_idea(&id, &first.key).await?;
            self.set_idea(&id, &key, idea).await?;
            its.push(waits.unwrap_or(id));
        }
        Ok(Some((Outcome::Same(its), plan)))
    }

    /// A card, or the older one that the sweep merged it into.
    async fn kept(&self, batch: &Plan, plan: &Plan, id: &CardId) -> Result<Option<Planned>> {
        let mut card = self.current(batch, plan, id).await?;
        let mut seen = BTreeSet::new();
        while let Some(c) = &card
            && c.pointer.note.as_deref() == Some(MERGED_DUPLICATE)
            && let Some(by) = c.pointer.superseded_by.clone()
            && seen.insert(by.clone())
        {
            card = self.current(batch, plan, &by).await?;
        }
        Ok(card)
    }

    async fn plan_event(
        &self,
        l: &Arc<Loaded>,
        batch: &Plan,
        event: &Event,
        read: Read,
        refused: Option<&str>,
    ) -> Result<(Outcome, Plan)> {
        let mut plan = Plan::default();
        plan.said.insert(event.key(), said_when(event, self.now()));
        let outcome = match read {
            Read::Later | Read::SameWords(_) => {
                return Err(Error::internal("an event was not read"));
            }
            Read::Seen => Outcome::Skipped,
            Read::OffRecord(by) => Outcome::OffRecord(by),
            Read::Carried(pr, cards) => self.carried_by(pr, cards, event).await?,
            Read::Wait(why) => Outcome::Deferred(why),
            Read::WaitFor(prs) => Outcome::WaitsFor(prs),
            Read::Drop(why) => Outcome::Dropped(why),
            // Its owner released it while the filters read it. The queue has it
            // once more.
            Read::Hold(..) if self.is_cleared(event).await? => {
                Outcome::Deferred("its owner released it".into())
            }
            Read::Hold(reason, detail) => {
                let hold = self.hold_event(l, event, reason, &detail, refused).await?;
                Outcome::Held(hold)
            }
            Read::Confirm(id) => match self.kept(batch, &plan, &id).await? {
                // People refused it before it was on record.
                Some(cur)
                    if self
                        .is_refused_link(batch, &plan, &cur.content, &event.key())
                        .await? =>
                {
                    Outcome::Empty
                }
                Some(cur) => {
                    let waits = self.plan_link(batch, &mut plan, &cur, event).await?;
                    Outcome::Carded(vec![waits.unwrap_or(cur.content.id)])
                }
                None => Outcome::Dropped(format!("card {id} was deleted")),
            },
            Read::Drafts(drafts) => {
                let given = self.without_gone(event, drafts).await?;
                plan.doubts = given.doubts;
                plan.cards.extend(given.held.iter().cloned());
                plan.held = given.held;
                let mut target = event
                    .hints
                    .as_ref()
                    .filter(|h| h.action == HintAction::Update)
                    .and_then(|h| h.card.clone());
                for draft in given.drafts {
                    // Only the first draft is the update that a person asked for.
                    let update = target.take();
                    let Some(draft) = draft else { continue };
                    let waits = self
                        .plan_draft(l, batch, &mut plan, event, draft, update)
                        .await?;
                    if !waits.is_empty() {
                        // Text staged for this event so far is orphaned; the cleanup job removes it.
                        return Ok((Outcome::WaitsFor(waits), Plan::default()));
                    }
                }
                for card in std::mem::take(&mut plan.asks) {
                    self.hold_new_card(event, card, refused).await?;
                }
                // A merged card is not among the drafts, but the event can
                // back it.
                let backs = |id: &CardId| plan.planned.contains_key(id);
                let late = given.late.into_iter();
                let late = late.filter(|(_, missing)| missing.iter().all(backs));
                plan.late = late.map(|(hold, _)| hold).collect();
                let mut cards = Vec::new();
                add(&mut cards, plan.cards.clone());
                if cards.is_empty() {
                    Outcome::Empty
                } else {
                    Outcome::Carded(cards)
                }
            }
        };
        Ok((outcome, plan))
    }

    /// The cards that this event gave or changed, and that the pull request
    /// still brings. It does not have the text of a held card any more.
    pub(crate) async fn cards_from(&self, record: &PrRecord, event: &Event) -> Result<Vec<CardId>> {
        let key = event.key();
        let named = event.hints.as_ref().and_then(|h| h.card.as_ref());
        let mut cards = Vec::new();
        let mut confirmed = None;
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && !cards.contains(&pointer.id)
                && let Some(version) = self.store.get_version(&pointer.hash).await?
            {
                if version.content.source_keys().any(|k| k == key) {
                    cards.push(pointer.id.clone());
                } else if named == Some(&pointer.id) {
                    // A confirmation is not a source of its card.
                    confirmed = Some(pointer.id.clone());
                }
            }
        }
        if cards.is_empty() {
            cards.extend(confirmed);
        }
        Ok(cards)
    }

    /// An event is planned. A result without a change is final and recorded
    /// at once. The others wait for the pull request of the batch.
    async fn take_outcome(
        &self,
        batch: &mut Batch,
        mut item: Item,
        outcome: Outcome,
        mut plan: Plan,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        let key = item.event.key();
        item.late = std::mem::take(&mut plan.late);
        item.held = std::mem::take(&mut plan.held);
        self.clear_note(ns::WAITS, &item).await;
        match &outcome {
            Outcome::Deferred(why) => {
                tracing::debug!(key, why, "event waits");
                self.clear_note(ns::FAILURES, &item).await;
                report.deferred += 1;
                work.nack(&item.delivery, PUT_BACK).await;
                return;
            }
            Outcome::WaitsFor(prs) => {
                tracing::debug!(key, ?prs, "event waits for other pull requests");
                self.clear_note(ns::FAILURES, &item).await;
                // Without the note the models read the event again in each pass.
                if let Err(e) = self.store.kv_put(ns::WAITS, &key, json!(prs)).await {
                    tracing::warn!(key, error = %e, "cannot note what an event waits for");
                }
                report.deferred += 1;
                work.nack(&item.delivery, PUT_BACK).await;
                return;
            }
            Outcome::Carded(cards) => {
                let text = item.event.content_hash();
                batch
                    .texts
                    .insert(text, (item.event.clone(), cards.clone()));
            }
            _ => {}
        }
        if plan.planned.is_empty() && !batch.brings(&outcome) {
            self.clear_note(ns::FAILURES, &item).await;
            self.record(&item, outcome, None, work, report).await;
        } else {
            batch.plan.absorb(plan);
            batch.waiting.push((item, outcome));
        }
    }

    /// An event came this far, so what an earlier try noted has no use.
    async fn clear_note(&self, notes: &str, item: &Item) {
        if item.delivery.attempt > 1 {
            let key = item.event.key();
            if let Err(e) = self.store.kv_delete(notes, &key).await {
                tracing::warn!(key, notes, error = %e, "cannot clear a note of an event");
            }
        }
    }

    /// The filters or the models failed for this event.
    async fn take_failure(
        &self,
        l: &Loaded,
        item: Item,
        e: &Error,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        self.note_error("pipeline.event", &item.event.key(), e)
            .await;
        let others = if has_parts(&item.event) {
            &self.last_event_ok
        } else {
            &self.last_read_ok
        };
        self.try_later(l, item, e, others, work, report).await;
    }

    /// An event failed. Try it again later, with growing waits. When only this
    /// event fails, its owner gets it soon. When nothing works, all events
    /// wait, and the admins hear about it. `others`: when this step last worked
    /// for any event.
    async fn try_later(
        &self,
        l: &Loaded,
        item: Item,
        e: &Error,
        others: &AtomicI64,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        let key = item.event.key();
        let failures = match self.count_failure(&key, e, others).await {
            Ok(failures) => failures,
            Err(e) => {
                tracing::warn!(key, error = %e, "cannot count a failure");
                Failures::default()
            }
        };
        if failures.own >= MOST_OWN_FAILURES || failures.all >= MOST_FAILURES {
            let detail = format!("failed {} times: {e}", failures.all);
            let refused = item.refused.as_deref();
            match self
                .hold_event(l, &item.event, HoldReason::Failed, &detail, refused)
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

    async fn count_failure(&self, key: &str, e: &Error, others: &AtomicI64) -> Result<Failures> {
        let before = self.store.kv_get(ns::FAILURES, key).await?;
        let mut failures = failures_of(before);
        if failures.all == 0 {
            failures.first = self.now().timestamp_millis();
        }
        failures.all += 1;
        // A model that gives no usable answer to anybody is not the fault of
        // the event. The time also counts right after a restart and with
        // several processes.
        let others_work = others.load(Ordering::Relaxed) >= failures.first;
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
    async fn close_batch(
        &self,
        pass: &Pass,
        batch: Batch,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        let Batch {
            team,
            refused,
            part,
            plan,
            mut waiting,
            ..
        } = batch;
        if waiting.is_empty() {
            return;
        }
        // Before the last look. After it another worker can still put an event on
        // record, and that must not give this reading another name.
        let seed = self.names_of(&team, &waiting).await;
        // The emergency stop can come while the models read. An event can also
        // be taken off the record then, or another worker finished it: plan
        // the others again without it.
        if self.flag("stop.ingest").await.unwrap_or(true)
            || self.any_ended(&waiting).await.unwrap_or(true)
        {
            if let Err(e) = self.discard(&plan.staged, None).await {
                self.note_error("pipeline.discard", &team, &e).await;
            }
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
        let events = counted(keys.len(), "event");
        let mut about = format!("Batch of {events} for team `{team}`.");
        let mut marks = BTreeSet::new();
        pass.compares.mark(&mut marks);
        if let Some(level) = &refused {
            about += &format!(" People refused these events at {level} before.");
            marks.insert(format!("{REFUSED}{level}"));
        }
        let change = plan.into_change();
        let planned = change.staged.clone();
        let opened = async {
            let seed = seed?;
            let record = self
                .open_planned(
                    PrKind::Ingest,
                    Some(&team),
                    author.as_deref(),
                    title,
                    about,
                    change,
                    keys,
                    &seed,
                    marks,
                )
                .await?;
            if record.staged != planned {
                // The forge has an earlier try, and a model found other words
                // for its cards then.
                for (item, outcome) in &mut waiting {
                    item.found = true;
                    item.late.clear();
                    if let Outcome::Carded(cards) | Outcome::Same(cards) = outcome {
                        let found = self.cards_from(&record, &item.event).await?;
                        if !found.is_empty() {
                            *cards = found;
                        }
                    }
                }
            }
            Ok::<_, Error>(record)
        };
        match opened.await {
            Ok(record) => {
                report.prs.push(record.id.clone());
                let now = self.now().timestamp_millis();
                self.last_open_ok.store(now, Ordering::Relaxed);
                for (item, outcome) in waiting {
                    self.clear_note(ns::FAILURES, &item).await;
                    self.record(&item, outcome, Some(&record.id), work, report)
                        .await;
                }
            }
            Err(e) => {
                // No pull request: nothing is recorded, every event comes back.
                self.note_error("pipeline.open_pr", &team, &e).await;
                let all = waiting.len();
                let halves = all > 1 && can_be_one_event(&e);
                for (i, (item, _)) in waiting.into_iter().enumerate() {
                    if !halves {
                        self.try_later(&pass.loaded, item, &e, &self.last_open_ok, work, report)
                            .await;
                        continue;
                    }
                    let half = if 2 * i < all { "a" } else { "b" };
                    let key = item.event.key();
                    if let Err(e) = self.note_part(&key, format!("{part}{half}")).await {
                        tracing::warn!(key, error = %e, "cannot divide a batch");
                    }
                    report.failed += 1;
                    work.nack(&item.delivery, SOON).await;
                }
            }
        }
    }

    /// What stands for the change of a batch. Each reading of an event is a change of
    /// its own, and each try of a reading has the same name.
    async fn names_of(&self, team: &str, waiting: &[(Item, Outcome)]) -> Result<String> {
        let mut names = team.to_string();
        for (item, _) in waiting {
            let key = item.event.key();
            let from = self.comes_from(&key).await?.map(|from| format!(" {from}"));
            names += &format!("\n{key}{}", from.unwrap_or_default());
        }
        Ok(names)
    }

    /// The next try of this event is with this part of its batch.
    async fn note_part(&self, key: &str, part: String) -> Result<()> {
        let before = self.store.kv_get(ns::FAILURES, key).await?;
        let mut failures = failures_of(before);
        failures.part = part;
        let note = serde_json::to_value(failures)?;
        self.store.kv_put(ns::FAILURES, key, note).await
    }

    async fn any_ended(&self, waiting: &[(Item, Outcome)]) -> Result<bool> {
        for (item, _) in waiting {
            let event = &item.event;
            if self.is_done(event).await? || self.off_record(event).await?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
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
        let found = item.found || matches!(outcome, Outcome::Carried(..));
        let pr = match &outcome {
            Outcome::Carried(pr, _) => Some(pr.clone()),
            _ => pr.map(str::to_string),
        };
        let there = match &outcome {
            Outcome::Skipped
            | Outcome::Deferred(_)
            | Outcome::WaitsFor(_)
            | Outcome::OffRecord(_) => Ok(BTreeSet::new()),
            _ => self.given_before(event, pr.as_deref(), &item.late).await,
        };
        let there = match there {
            Ok(there) => there,
            Err(e) => return self.not_recorded(item, &e, work, report).await,
        };
        let carried = match &outcome {
            Outcome::Carried(_, cards) => cards.clone(),
            _ => Vec::new(),
        };
        let (counter, outcome, keep_text) = match outcome {
            Outcome::Skipped => {
                // An earlier try can have stopped right after the record.
                if let Err(e) = self.end_late_holds(event, &item.late).await {
                    return self.not_recorded(item, &e, work, report).await;
                }
                report.skipped += 1;
                work.ack(&item.delivery).await;
                return;
            }
            Outcome::Deferred(_) | Outcome::WaitsFor(_) => {
                work.nack(&item.delivery, PUT_BACK).await;
                return;
            }
            Outcome::OffRecord(by) => {
                match self.take_off_record(&event.key(), &by, Some(event)).await {
                    Ok(_) => {
                        report.dropped += 1;
                        work.ack(&item.delivery).await;
                    }
                    Err(e) => self.not_recorded(item, &e, work, report).await,
                }
                return;
            }
            // The event keeps its own people and links. So each of the two can
            // be taken off the record without the other.
            Outcome::Same(cards) => (
                &mut report.skipped,
                SourceOutcome::Carded {
                    cards,
                    pr: pr.clone(),
                },
                true,
            ),
            // The models find nothing this time. But they did before, and people
            // work with that card.
            Outcome::Dropped(_) | Outcome::Empty if !there.is_empty() => (
                &mut report.carded,
                SourceOutcome::Carded {
                    cards: Vec::new(),
                    pr: None,
                },
                true,
            ),
            Outcome::Dropped(reason) => (
                &mut report.dropped,
                SourceOutcome::Dropped { reason },
                false,
            ),
            Outcome::Held(hold) => (
                &mut report.held,
                SourceOutcome::Held {
                    hold,
                    cards: Vec::new(),
                },
                false,
            ),
            Outcome::Empty => (&mut report.empty, SourceOutcome::Empty, false),
            Outcome::Carded(cards) | Outcome::Carried(_, cards) => (
                &mut report.carded,
                SourceOutcome::Carded {
                    cards,
                    pr: pr.clone(),
                },
                true,
            ),
        };
        // Nobody sees the text again. So the admins can at least count these.
        let gone = match &outcome {
            SourceOutcome::Dropped { reason } => Some(("event.drop", reason.clone())),
            SourceOutcome::Empty => Some(("event.empty", "it gave no card".into())),
            _ => None,
        };
        let doc = SourceDoc {
            key: event.key(),
            content_hash: if keep_text {
                event.content_hash()
            } else {
                String::new()
            },
            event: keep_text.then(|| event.clone()),
            outcome,
            at: self.now(),
        };
        if let Some((action, reason)) = gone {
            let detail = json!({ "reason": reason });
            self.audit("pipeline", action, &event.key(), detail).await;
        }
        let recorded = async {
            // One of these cards can be gone since: an owner decides at any
            // moment, and an open pull request can end. Then nothing leads to
            // the event any more, and its record must not lead to that card.
            let earlier = there.iter().chain(&item.held).chain(&carried);
            let earlier: BTreeSet<CardId> = earlier.cloned().collect();
            let its: BTreeSet<String> = match earlier.is_empty() {
                true => BTreeSet::new(),
                false => [event.key()].into(),
            };
            let freed = self.note_freed(&its, earlier.clone()).await?;
            if let Some(pr) = pr.as_deref().filter(|_| found) {
                self.note_found(event, pr).await?;
            }
            // What another worker found meanwhile counts: people can have seen
            // it. But the record names each card that has the event.
            self.change_record(&event.key(), |before| match before {
                Some((before, false)) => Some(both(before, doc.clone())),
                before => {
                    let before = before.map(|(doc, _)| doc);
                    let first = before.iter().flat_map(cards_of);
                    let all: Vec<CardId> = first.chain(&there).cloned().collect();
                    Some(with_earlier(doc.clone(), &all, &there))
                }
            })
            .await?;
            let elsewhere = &there | &item.held;
            self.again_for_lost(event, &elsewhere, pr.as_deref())
                .await?;
            self.forget_freed(freed, Ended::Cards(&earlier)).await?;
            self.end_late_holds(event, &item.late).await?;
            // The request to take it off the record can have come just now.
            if let Some(by) = self.off_record(event).await? {
                self.take_off_record(&event.key(), &by, Some(event)).await?;
            }
            Ok(())
        };
        match recorded.await {
            Ok(()) => {
                *counter += 1;
                work.ack(&item.delivery).await;
            }
            Err(e) => self.not_recorded(item, &e, work, report).await,
        }
    }

    /// The store did not take the record of an event. It comes again soon.
    async fn not_recorded(
        &self,
        item: &Item,
        e: &Error,
        work: &InWork,
        report: &mut PipelineReport,
    ) {
        report.failed += 1;
        self.note_error("pipeline.record_source", &item.event.key(), e)
            .await;
        work.nack(&item.delivery, SOON).await;
    }

    /// The relevance filter: if not sure, keep. Needs a model that reads
    /// meaning. What a person logged is never dropped.
    async fn irrelevant(
        &self,
        l: &Loaded,
        model: &dyn Decider,
        event: &Event,
    ) -> Result<Option<Read>> {
        if !model.semantic() || event.hints.is_some() {
            return Ok(None);
        }
        let limit = l.policy.filters.relevance.drop_threshold;
        let q = ask::irrelevant(&l.policy.filters);
        let text = match &event.title {
            Some(t) => format!("{t}\n{}", event.content),
            None => event.content.clone(),
        };
        let mut least = 1.0f32;
        for chunk in chunks(&text, 6000) {
            let a = model.decide(&chunk, std::slice::from_ref(&q)).await?;
            least = least.min(a.first().map_or(0.0, |a| a.yes()));
            if least < limit {
                return Ok(None);
            }
        }
        let why = format!("not work-related (probability {least:.2})");
        Ok(Some(Read::Drop(why)))
    }

    /// What the filters say about this text of an event: its owner must look
    /// at it first. An owner who released the event has looked already.
    async fn must_hold(&self, l: &Loaded, event: &Event, text: &str) -> Result<Option<Read>> {
        if self.is_cleared(event).await? {
            return Ok(None);
        }
        let held = self.unfit(l, text).await?;
        Ok(held.map(|(reason, detail)| Read::Hold(reason, detail)))
    }

    /// Did its owner release this event?
    async fn is_cleared(&self, event: &Event) -> Result<bool> {
        let note = self.store.kv_get(ns::CLEARED, &event.key()).await?;
        Ok(note.is_some())
    }

    /// Why a text must not be published as it is. Credentials come first, so
    /// no model sees them.
    pub(crate) async fn unfit(
        &self,
        l: &Loaded,
        text: &str,
    ) -> Result<Option<(HoldReason, String)>> {
        if l.scanner.has_secret(text) {
            let detail = "the text holds something that looks like a credential";
            return Ok(Some((HoldReason::Secret, detail.into())));
        }
        let topic = self.confidential_check(l, text).await?;
        Ok(topic.map(|detail| (HoldReason::Confidential, detail)))
    }

    /// The confidential filter: if not sure, hold and ask the owner. Gives a
    /// detail text when the event must be held.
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
    /// `refused`: the level where people said no to what it gave before.
    pub(crate) async fn hold_event(
        &self,
        l: &Loaded,
        event: &Event,
        reason: HoldReason,
        detail: &str,
        refused: Option<&str>,
    ) -> Result<String> {
        let id = self.event_hold_id(&event.key()).await?;
        let owner = event.team_or_default().to_string();
        let hold = Hold {
            id: id.clone(),
            reason,
            detail: detail.to_string(),
            owner: owner.clone(),
            team: owner,
            event: Some(event.clone()),
            sources: vec![],
            cards: vec![],
            level: refused.map(str::to_string),
            order_read: false,
            joins: false,
            created: self.now(),
            expires: self.now()
                + ChronoDuration::hours(i64::from(l.policy.settings.retention.hold_hours)),
        };
        let about = json!({ "reason": reason, "detail": detail, "event": event.key() });
        self.hold_once(hold, about).await?;
        Ok(id)
    }

    /// The newest state of a card: planned in this batch, or merged.
    pub(crate) async fn current(
        &self,
        batch: &Plan,
        plan: &Plan,
        id: &CardId,
    ) -> Result<Option<Planned>> {
        if let Some(p) = plan.planned.get(id).or_else(|| batch.planned.get(id)) {
            return Ok(Some(p.clone()));
        }
        Ok(self.store.get_card(id).await?.map(Planned::from))
    }

    /// Stage a content version now, so that later events of the same batch
    /// (and other workers) can see it in the duplicate check.
    pub(crate) async fn stage(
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

    /// Did people say no to what this event gives a merged card? They could decide that
    /// before the event was on record. Or they said it about a card that the sweep merged
    /// into this one since.
    pub(crate) async fn is_refused_link(
        &self,
        batch: &Plan,
        plan: &Plan,
        card: &CardContent,
        key: &str,
    ) -> Result<bool> {
        if card.source_keys().any(|k| k == key) {
            return Ok(false);
        }
        for id in self.gone_cards(key).await? {
            let kept = self.kept(batch, plan, &id).await?;
            if kept.is_some_and(|kept| kept.content.id == card.id) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Does what an event gives a merged card wait for its owner? Or did they say yes, and
    /// the pull request with it is still open? Gives the card that waits: the sweep can have
    /// merged it into this one since. `mark`: the link that the event gives. An item that
    /// only lacks its event counts when the event is still `late`.
    pub(crate) async fn waits_with(
        &self,
        batch: &Plan,
        plan: &Plan,
        card: &CardContent,
        key: &str,
        mark: &Link,
        late: bool,
    ) -> Result<Option<CardId>> {
        if card.links.contains(mark) {
            return Ok(None);
        }
        let names = [card.id.to_string(), key.to_string()];
        let mut waiting = Vec::new();
        for hold in self.store.holds_about(&names).await? {
            if late || !lacks_text(&hold) {
                waiting.extend(hold.cards);
            }
        }
        waiting.extend(self.on_their_way(&names).await?);
        for held in waiting.into_iter().filter(|c| c.links.contains(mark)) {
            let kept = self.kept(batch, plan, &held.id).await?;
            if kept.is_some_and(|kept| kept.content.id == card.id) {
                return Ok(Some(held.id));
            }
        }
        Ok(None)
    }

    /// Add the links and people of an event to an existing card (no new card).
    /// Gives a card when the event comes again, and what it gave this card is held or
    /// released: then only its owner decides about that. See [`Engine::waits_with`].
    async fn plan_link(
        &self,
        batch: &Plan,
        plan: &mut Plan,
        cur: &Planned,
        event: &Event,
    ) -> Result<Option<CardId>> {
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
        let id = &cur.content.id;
        if content == cur.content {
            plan.cards.push(id.clone());
            plan.held.insert(id.clone());
            return Ok(None);
        }
        let (key, mark) = (event.key(), mark_of(event));
        let waits = self.waits_with(batch, plan, &cur.content, &key, &mark, false);
        let waits = waits.await?;
        plan.cards.push(waits.as_ref().unwrap_or(id).clone());
        if waits.is_some() {
            plan.held.extend(waits.clone());
            return Ok(waits);
        }
        // The search text did not change, so the embedding stays the same.
        let embedding = self
            .store
            .get_version(&cur.pointer.hash)
            .await?
            .map(|v| v.embedding)
            .unwrap_or_default();
        let mut card = cur.clone();
        card.pointer.hash = self.stage(plan, &content, embedding).await?;
        card.content = content;
        plan.put(card);
        plan.linked += 1;
        Ok(None)
    }

    /// Turn one draft into planned changes. `update_of` is the card that a
    /// person wants to change. Gives the open pull requests that the event must
    /// wait for, if there are any.
    async fn plan_draft(
        &self,
        l: &Loaded,
        batch: &Plan,
        plan: &mut Plan,
        event: &Event,
        (id, draft): (CardId, Draft),
        update_of: Option<CardId>,
    ) -> Result<BTreeSet<String>> {
        let key = event.key();
        let lang = draft.lang.as_deref().and_then(language_code);
        let lang = lang
            .or_else(|| event.lang.clone())
            .or_else(|| detect_lang(&draft.what))
            .unwrap_or_else(|| "und".into());
        let mut links = event.links.clone();
        links.push(Link::source(&key));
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
        if let Some(cur) = self.current(batch, plan, &content.id).await? {
            // The event comes again. It gave this card the first time.
            self.plan_link(batch, plan, &cur, event).await?;
            return Ok(BTreeSet::new());
        }
        let embedding = self.vector_of(&content).await?;
        let proposed = draft.status == DraftStatus::Proposed;
        let said = Said {
            content: &content,
            embedding: &embedding,
            at: said_when(event, self.now()),
            proposed,
            returned: None,
        };
        let related = self
            .relate(l, batch, plan, &said, update_of.as_ref(), true)
            .await?;
        if !related.waits.is_empty() {
            return Ok(related.waits);
        }
        if let Some(same) = &related.same {
            self.plan_same_decision(batch, plan, event, proposed, same, &related)
                .await?;
            return Ok(BTreeSet::new());
        }

        if plan.doubts.contains(&content.id) {
            // It can be a card that a person deleted or refused before.
            self.set_idea(&content.id, &key, proposed).await?;
            plan.cards.push(content.id.clone());
            plan.asks.push(content);
            return Ok(BTreeSet::new());
        }

        // Next to the cards that it is about.
        let near = related.newer.iter().chain(&related.older);
        let node = match near.chain(&related.names).next() {
            Some(id) => self.current(batch, plan, id).await?.map(|c| c.node),
            None => None,
        };
        let node = match node {
            Some(node) => node,
            None => self.place(&l.tree, &content.search_text()).await?,
        };
        let hash = self.stage(plan, &content, embedding.clone()).await?;
        let mut pointer = Pointer::new(content.id.clone(), hash, CardStatus::Active);
        pointer.review_by = proposed.then(|| self.review_day(said.at));
        self.set_idea(&content.id, &key, proposed).await?;
        if !related.older.is_empty() {
            plan.updated += 1;
        } else if !related.conflicts.is_empty() {
            plan.conflicts += 1;
        } else {
            plan.new += 1;
        }
        plan.cards.push(content.id.clone());
        let card = Planned {
            node,
            pointer,
            content,
            hidden: false,
            merged: None,
        };
        let id = card.content.id.clone();
        self.fit_in(batch, plan, card, &related).await?;
        if let Some(mut card) = self.current(batch, plan, &id).await? {
            let others = self.elsewhere(l, batch, plan, &card, &embedding).await?;
            if !others.is_empty() {
                card.pointer.see_also.extend(others);
                plan.put(card);
            }
        }
        Ok(BTreeSet::new())
    }

    /// An event says the same as a card in other words: it becomes a source of
    /// this card. A decision can do more than that. It can decide a proposal,
    /// and it can replace what the card disagreed with.
    async fn plan_same_decision(
        &self,
        batch: &Plan,
        plan: &mut Plan,
        event: &Event,
        proposed: bool,
        same: &CardId,
        related: &Related,
    ) -> Result<()> {
        let missing = || Error::Conflict(format!("card {same} vanished"));
        let card = self.current(batch, plan, same).await?.ok_or_else(missing)?;
        still_newest(&card, same)?;
        let key = event.key();
        if self
            .is_refused_link(batch, plan, &card.content, &key)
            .await?
        {
            return Ok(());
        }
        let waits = self.plan_link(batch, plan, &card, event).await?;
        self.set_idea(same, &event.key(), proposed).await?;
        if waits.is_some() {
            return Ok(());
        }
        let known = &card.pointer.conflicts_with;
        let changes = (!proposed && card.pointer.review_by.is_some())
            || !related.older.is_empty()
            || related.conflicts.iter().any(|c| !known.contains(c));
        if changes {
            let mut card = self.current(batch, plan, same).await?.ok_or_else(missing)?;
            card.pointer.review_by = None;
            self.fit_in(batch, plan, card, related).await?;
            plan.updated += 1;
        }
        Ok(())
    }

    /// Open a pull request for a list of operations and record it. `l` is the
    /// main branch from before the operations were planned, see
    /// [`Engine::newest_main`]. `about` starts the description; the text of the
    /// changed cards follows.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_change(
        &self,
        l: &Loaded,
        kind: PrKind,
        team: Option<&str>,
        author: Option<&str>,
        title: String,
        about: String,
        ops: Vec<Op>,
        staged: Vec<ContentHash>,
        sources: Vec<String>,
        seed: &str,
        flags: BTreeSet<String>,
    ) -> Result<PrRecord> {
        let name = branch_of(kind, seed);
        let texts = staged.clone();
        let opened = async {
            if let Some(record) = self.opened_before(&name).await? {
                return self.keep_opened(record, &staged).await;
            }
            Box::pin(self.open_on(
                l, &name, kind, team, author, title, about, ops, staged, sources, flags,
            ))
            .await
        };
        let opened = opened.await;
        self.or_discard(&texts, opened).await
    }

    /// Like [`Engine::open_change`], for a change that took time to plan. It
    /// starts at the newest commit, so it is fitted to that first.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_planned(
        &self,
        kind: PrKind,
        team: Option<&str>,
        author: Option<&str>,
        title: String,
        about: String,
        change: Change,
        sources: Vec<String>,
        seed: &str,
        flags: BTreeSet<String>,
    ) -> Result<PrRecord> {
        let name = branch_of(kind, seed);
        let texts = change.staged.clone();
        let opened = async {
            if let Some(record) = self.opened_before(&name).await? {
                return self.keep_opened(record, &change.staged).await;
            }
            let l = self.newest_main().await?;
            let staged = change.staged.clone();
            let ops = self.fit_to_main(&l, kind, change).await?;
            Box::pin(self.open_on(
                &l, &name, kind, team, author, title, about, ops, staged, sources, flags,
            ))
            .await
        };
        let opened = opened.await;
        self.or_discard(&texts, opened).await
    }

    /// A change that got no pull request is planned again, with texts of its
    /// own. So the texts of this try go. Only what the forge can have in a pull
    /// request stays: its answer can be lost.
    async fn or_discard(
        &self,
        staged: &[ContentHash],
        opened: Result<PrRecord>,
    ) -> Result<PrRecord> {
        if opened.is_err()
            && let Err(e) = self.discard(staged, None).await
        {
            tracing::warn!(error = %e, "cannot delete the texts of a change that was not opened");
        }
        opened
    }

    /// The change has its pull request already. Texts that only this try staged
    /// go.
    async fn keep_opened(&self, record: PrRecord, staged: &[ContentHash]) -> Result<PrRecord> {
        let other = staged.iter().filter(|h| !record.staged.contains(h));
        self.discard(&other.cloned().collect::<Vec<_>>(), None)
            .await?;
        Ok(record)
    }

    /// Open the pull request on a branch that starts at the commit of `l`.
    #[allow(clippy::too_many_arguments)]
    async fn open_on(
        &self,
        l: &Loaded,
        name: &str,
        kind: PrKind,
        team: Option<&str>,
        author: Option<&str>,
        title: String,
        about: String,
        ops: Vec<Op>,
        staged: Vec<ContentHash>,
        mut sources: Vec<String>,
        flags: BTreeSet<String>,
    ) -> Result<PrRecord> {
        let ops = self.take_along(l, kind, ops).await?;
        let mut ws = Workspace::new(l.tree.clone());
        let mut before = BTreeMap::new();
        let needed = Workspace::needed_paths(&l.tree, &ops);
        for path in &needed {
            let content = self.forge.read(&l.head, path).await?;
            before.extend(content.clone().map(|c| (path.clone(), c)));
            ws.load(path.clone(), content);
        }
        if let Err(e) = ws.apply_all(&ops) {
            let gone = self.gone_with_cards().await?;
            let node = ops.iter().find_map(|op| match op {
                Op::PutCard { node, .. } => gone.get_key_value(node),
                _ => None,
            });
            if let Some((node, top)) = node {
                return Err(Error::Conflict(format!(
                    "node {node} in {top} is gone, but it still has cards. Upkeep brings it back, try again after that"
                )));
            }
            // The cards of a newer commit do not have to fit to this one.
            return Err(match self.loaded().head == l.head {
                true => e,
                false => Error::Conflict(format!("the main branch moved: {e}")),
            });
        }
        let changes = ws.changes();
        if changes.is_empty() {
            return Err(Error::invalid("the change has no effect"));
        }
        self.add_deleted_sources(&mut sources, &ops).await?;
        // The description says what the nodes and policy files were before.
        for path in changes.iter().map(|c| &c.path) {
            if !needed.contains(path)
                && let Some(old) = self.forge.read(&l.head, path).await?
            {
                before.insert(path.clone(), old);
            }
        }
        let mut after = before.clone();
        for change in &changes {
            match &change.content {
                Some(content) => after.insert(change.path.clone(), content.clone()),
                None => after.remove(&change.path),
            };
        }
        let diff = PrDiff::from_files(&before, &after);
        for (_, p) in &diff.cards_added {
            if self.unchecked.get_card(&p.id).await?.is_some() {
                // Taken for a new card, its next state could not be compared
                // with the one of the main branch.
                let why = match self.astray().await?.is_empty() {
                    true => "another process brings in a merge with it at this moment, try again",
                    false => "somebody must first move files on the main branch, see `health`",
                };
                return Err(Error::Conflict(format!("card {}: {why}", p.id)));
            }
        }
        let body = self.body(&about, kind, ws.tree(), &diff).await?;
        let mut record = PrRecord {
            id: String::new(),
            branch: name.to_string(),
            kind,
            team: team.map(str::to_string),
            author: author.map(str::to_string),
            title,
            state: PrState::Open,
            level: l.policy.levels.lowest().to_string(),
            reasons: vec![],
            raised: None,
            // In the form in which the merge bot reads them from the files.
            ops: diff.to_ops(),
            staged,
            sources,
            reviews: vec![],
            created: self.now(),
            waiting_since: self.now(),
            merged_commit: None,
            applied: false,
            replaced_by: None,
            rebuilds: 0,
            misses: 0,
            head: String::new(),
            earlier_heads: vec![],
            flags,
        };
        let new = |record: &PrRecord| NewPr {
            branch: record.branch.clone(),
            base: l.head.clone(),
            title: record.title.clone(),
            body: body.clone(),
            message: format!("{}\n\nMade by Yggdrasil ({}).", record.title, kind.as_str()),
            author: record.author.clone(),
            changes: changes.clone(),
        };
        self.note_opening(name, &record, &changes).await?;
        let mut info = self.forge.open_pr(new(&record)).await;
        if let Err(Error::Conflict(_)) = info {
            // Another worker had the same change and was faster. When that is on
            // record already, there is no note about it any more.
            let known = match self.opened_before(name).await? {
                None => self.on_record_as(name, &record).await?,
                known => known,
            };
            if let Some(known) = known {
                return self.keep_opened(known, &record.staged).await;
            }
            // Somebody has a branch with this name. It is not ours, or it is the one of
            // a change that is over.
            record.branch = other_name(name);
            self.note_opening(name, &record, &changes).await?;
            info = self.forge.open_pr(new(&record)).await;
        }
        match info {
            Ok(info) => self.put_opened(name, record, &info).await,
            Err(e) => {
                if !e.is_retryable() {
                    // The forge said no, so there is no such pull request.
                    self.store.kv_delete(ns::OPENING, name).await?;
                }
                Err(e)
            }
        }
    }
}
