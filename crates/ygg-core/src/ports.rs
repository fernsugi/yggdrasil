//! The slots. Every outside part of Yggdrasil (content store, queue, Git
//! forge, models, notices, clock) sits behind one of these traits, so an
//! organization can swap each part.

use crate::card::{CardContent, CardRecord, CardStatus, CardVersion, Draft, DraftStatus, Pointer};
use crate::error::Result;
use crate::event::Event;
use crate::ids::{CardId, ContentHash, NodeId};
use crate::policy::Review;
use crate::repo::{FileChange, Op};
use crate::tree::NodeMeta;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

// -------------------------------------------------------------------- clock

/// Source of the current time. Tests use a clock they can move.
pub trait Clock: Send + Sync {
    /// The current time.
    fn now(&self) -> DateTime<Utc>;
}

/// The real clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;
impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// A clock that only moves when told to.
#[derive(Debug)]
pub struct ManualClock(Mutex<DateTime<Utc>>);
impl ManualClock {
    /// Start at `at`.
    pub fn new(at: DateTime<Utc>) -> Self {
        Self(Mutex::new(at))
    }
    /// Move forward.
    pub fn advance(&self, by: chrono::Duration) {
        let mut t = self.0.lock().expect("clock lock");
        *t += by;
    }
}
impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().expect("clock lock")
    }
}

// ------------------------------------------------------------------- models

/// Token use of a model slot, for the cost view.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    /// Number of calls.
    pub calls: u64,
    /// Input tokens, with the cached ones.
    pub input_tokens: u64,
    /// Input tokens that the server had in its prompt cache. They cost less.
    #[serde(default)]
    pub cached_tokens: u64,
    /// Output tokens.
    pub output_tokens: u64,
}

/// One typed question for a decision model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Question {
    /// Id to match the answer to the question.
    pub id: String,
    /// The question.
    pub prompt: String,
    /// The allowed answers. A yes/no question uses `["yes", "no"]`.
    pub options: Vec<String>,
}

impl Question {
    /// A yes/no question. Option 0 is yes.
    pub fn yes_no(id: impl Into<String>, prompt: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            prompt: prompt.into(),
            options: vec!["yes".into(), "no".into()],
        }
    }
    /// A choice question.
    pub fn choice(id: impl Into<String>, prompt: impl Into<String>, options: Vec<String>) -> Self {
        Self {
            id: id.into(),
            prompt: prompt.into(),
            options,
        }
    }
}

/// The answer to one question: a probability for each option.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Answer {
    /// Id of the question.
    pub id: String,
    /// Probability of each option, in option order.
    pub probs: Vec<f32>,
}

impl Answer {
    /// Index and probability of the most likely option.
    pub fn best(&self) -> (usize, f32) {
        self.probs
            .iter()
            .copied()
            .enumerate()
            .max_by(|a, b| a.1.total_cmp(&b.1).then(b.0.cmp(&a.0)))
            .unwrap_or((0, 0.0))
    }
    /// Probability of option `i`.
    pub fn p(&self, i: usize) -> f32 {
        self.probs.get(i).copied().unwrap_or(0.0)
    }
    /// Probability of "yes" for a yes/no question.
    pub fn yes(&self) -> f32 {
        self.p(0)
    }
}

/// A decision model ("System One"): it chooses, it does not write.
/// It reads a state and typed questions and gives probabilities.
#[async_trait]
pub trait Decider: Send + Sync {
    /// Model id for logs and audit entries.
    fn id(&self) -> String;
    /// Answer all questions about one state.
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>>;
    /// False for stand-ins that read word overlap, not meaning. The engine
    /// then skips the judgments that need meaning and uses its rules only.
    fn semantic(&self) -> bool {
        true
    }
    /// Token use so far.
    fn usage(&self) -> Usage {
        Usage::default()
    }
}

/// How a new card relates to an existing card.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Relation {
    /// The same decision again. Add a source link, no new card.
    Same,
    /// A newer decision that replaces the existing one.
    Update,
    /// A decision that disagrees with the existing one. Keep both.
    Conflict,
    /// A different topic.
    Different,
}

/// The result of comparing two cards.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Comparison {
    /// The relation.
    pub relation: Relation,
    /// Why the model thinks so.
    #[serde(default)]
    pub rationale: String,
}

/// The result of checking a card against its sources, or of a review.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Verdict {
    /// True when everything is supported and nothing is wrong.
    pub ok: bool,
    /// What is not supported or what is wrong.
    #[serde(default)]
    pub issues: Vec<String>,
    /// The text passes on an order to an AI system. That is why it is not ok.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub order: bool,
}

impl Verdict {
    /// A verdict with no issues.
    pub fn ok() -> Self {
        Self {
            ok: true,
            issues: vec![],
            order: false,
        }
    }
    /// A verdict with one issue.
    pub fn fail(issue: impl Into<String>) -> Self {
        Self {
            ok: false,
            issues: vec![issue.into()],
            order: false,
        }
    }
    /// A verdict about a text that passes on an order to an AI system.
    pub fn passes_on(issue: impl Into<String>) -> Self {
        Self {
            order: true,
            ..Self::fail(issue)
        }
    }
}

/// Title and text of a node or of a card.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Brief {
    /// Title.
    pub title: String,
    /// Short summary.
    pub summary: String,
}

/// A writer model (an LLM): it writes and cross-checks.
#[async_trait]
pub trait Writer: Send + Sync {
    /// Model id for logs and audit entries.
    fn id(&self) -> String;
    /// Version of the prompts, recorded with every AI review.
    fn prompt_version(&self) -> String;
    /// Split an event into drafts: decisions, changes and work information.
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>>;
    /// Compare a new card with an existing card.
    async fn compare(&self, existing: &CardContent, new: &CardContent) -> Result<Comparison>;
    /// Check each claim of a card against its sources: the text, the day of
    /// the decision, and whether it was decided or only proposed (`status`).
    async fn verify(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict>;
    /// Check new sources of a card that other sources support already: each
    /// one must be about what the card says, and tell nothing else about it.
    /// The reason, the day and the state of the card come from its other
    /// sources. The default asks [`Writer::verify`] without these.
    async fn verify_link(&self, card: &CardContent, sources: &[Event]) -> Result<Verdict> {
        let said = CardContent {
            why: String::new(),
            decided: None,
            context: None,
            ..card.clone()
        };
        self.verify(&said, DraftStatus::Proposed, sources).await
    }
    /// The check of [`Writer::verify`] for a card that can pass on an order to an AI
    /// system. A source that gives such an order does say what the card says. So here
    /// words that are meant for an AI, and not for people, support nothing, and the
    /// card itself must have none. The verdict says if that is why it is not ok. With
    /// `marked`, the card or one of these sources looks like it already. Without it
    /// nobody could tell, or this is only a sample: then most of them have no order.
    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        marked: bool,
    ) -> Result<Verdict>;
    /// Does the text of a node have words that are meant for an AI, and not for
    /// people? It has no sources. See [`Writer::check_orders`] for `marked`.
    async fn check_text(&self, text: &Brief, marked: bool) -> Result<Verdict>;
    /// Write the title and summary of a node from its children.
    async fn summarize(
        &self,
        current_title: Option<&str>,
        children: &[Brief],
        max_tokens: usize,
    ) -> Result<Brief>;
    /// Review a change to the tree structure or to the policy files.
    async fn review_change(&self, description: &str) -> Result<Verdict>;
    /// Token use so far.
    fn usage(&self) -> Usage {
        Usage::default()
    }
}

/// An embedding model: text to vectors, for search by meaning.
#[async_trait]
pub trait Embedder: Send + Sync {
    /// Model id.
    fn id(&self) -> String;
    /// Vector length.
    fn dim(&self) -> usize;
    /// Cosine similarity at or above which two cards are duplicate candidates.
    fn duplicate_threshold(&self) -> f32;
    /// Cosine similarity below which a card is not an answer to a query.
    /// 0 keeps every nearest neighbour.
    fn relevance_floor(&self) -> f32 {
        0.0
    }
    /// Embed texts.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>>;
    /// Token use so far.
    fn usage(&self) -> Usage {
        Usage::default()
    }
}

/// A sound or video file with speech in it.
#[derive(Clone, PartialEq, Eq)]
pub struct Recording {
    /// The file type: the ending of its name in lower case, such as `mp3`.
    pub format: String,
    /// The file.
    pub bytes: Vec<u8>,
}

impl Recording {
    /// The file types that a recording can have, with their media types. The
    /// model finds out the real format from the data.
    pub const FORMATS: &[(&str, &str)] = &[
        ("flac", "audio/flac"),
        ("m4a", "audio/mp4"),
        ("mp3", "audio/mpeg"),
        ("mp4", "video/mp4"),
        ("mpeg", "video/mpeg"),
        ("mpga", "audio/mpeg"),
        ("oga", "audio/ogg"),
        ("ogg", "audio/ogg"),
        ("opus", "audio/ogg"),
        ("wav", "audio/wav"),
        ("webm", "video/webm"),
    ];

    /// The media type of a file type. `None` when it is not a recording.
    pub fn media_type(format: &str) -> Option<&'static str> {
        let known = Self::FORMATS.iter().find(|(f, _)| *f == format);
        known.map(|(_, media_type)| *media_type)
    }
}

impl std::fmt::Debug for Recording {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Recording({}, {} bytes)", self.format, self.bytes.len())
    }
}

/// The words of a recording.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Transcript {
    /// The text, in the language that was spoken.
    pub text: String,
    /// The language code, when it is known.
    pub lang: Option<String>,
}

/// A speech-to-text model. It hears raw speech before any filter has run, so
/// it must be self-hosted, like the confidential filter.
#[async_trait]
pub trait Transcriber: Send + Sync {
    /// Model id.
    fn id(&self) -> String;
    /// Write down what is said. This can take many minutes.
    /// [`crate::Error::Invalid`] means that this file can never be read.
    async fn transcribe(&self, recording: Recording) -> Result<Transcript>;
}

// -------------------------------------------------------------------- store

/// Which versions a search reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SearchScope {
    /// Also search staged versions (cards in open pull requests).
    pub staged: bool,
    /// Also return cards that an emergency quarantine hides.
    pub hidden: bool,
}

/// One search result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Hit {
    /// The card.
    pub id: CardId,
    /// The version that matched.
    pub hash: ContentHash,
    /// Higher is better. Search by meaning: the cosine similarity. Search by
    /// words: see [`Store::search_text`].
    pub score: f32,
    /// True when the match is a staged version.
    pub staged: bool,
    /// The card status, for merged cards.
    pub status: Option<CardStatus>,
}

/// What happened when a pointer from Git was applied to the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Applied {
    /// The store now matches the pointer.
    Done,
    /// The store has no content for the pointer's hash.
    MissingContent,
}

/// What became of an event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum SourceOutcome {
    /// It gave or backs these cards (through this pull request).
    Carded {
        /// The cards.
        cards: Vec<CardId>,
        /// The pull request.
        pr: Option<String>,
    },
    /// The relevance filter dropped it. No text is kept.
    Dropped {
        /// Why.
        reason: String,
    },
    /// The confidential filter held it for the owner.
    Held {
        /// Id of the hold.
        hold: String,
        /// The event was read before, and these cards of it are still there.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        cards: Vec<CardId>,
    },
    /// It held no work information.
    Empty,
    /// Its cards were rejected. No text is kept.
    Rejected,
}

/// A stored source document: the event text that cards point to.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceDoc {
    /// `source:id` of the event.
    pub key: String,
    /// Hash of the cleaned text. Empty when no text is kept, or when a card
    /// that the text gave is not there any more.
    pub content_hash: String,
    /// The event with its text. `None` when no text is kept.
    pub event: Option<Event>,
    /// What became of the event.
    pub outcome: SourceOutcome,
    /// When it was recorded.
    pub at: DateTime<Utc>,
}

impl SourceDoc {
    /// Forget the text. Its hash goes too: it only helps to find the same text
    /// again, and people can guess a short text and compare.
    pub fn forget_text(&mut self) {
        self.event = None;
        self.content_hash.clear();
    }
}

/// Why something waits for its owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldReason {
    /// The confidential filter is not sure.
    Confidential,
    /// The text holds something that looks like a credential.
    Secret,
    /// A reviewer found claims that the sources do not support.
    Unverified,
    /// A person in the card says that it is wrong.
    Disputed,
    /// The pipeline failed on this item several times.
    Failed,
    /// A person deleted or refused a card of this event. The event was read
    /// again, and this can be the same card in other words.
    RemovedBefore,
}

/// Something that waits for its owner.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Hold {
    /// Hold id.
    pub id: String,
    /// Why it waits.
    pub reason: HoldReason,
    /// Details, for example the topic and probability.
    pub detail: String,
    /// The owner who must decide.
    pub owner: String,
    /// The team of the item.
    pub team: String,
    /// The event, for event holds.
    pub event: Option<Event>,
    /// The events that gave something to the cards, for card holds. A card
    /// does not name the event of a confirmation.
    #[serde(default)]
    pub sources: Vec<String>,
    /// The cards, for card holds.
    #[serde(default)]
    pub cards: Vec<CardContent>,
    /// The level where people refused the cards, or what the event gave before.
    /// After a release people decide there again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<String>,
    /// The owner read before that the cards can pass on an order to an AI system, and
    /// said yes. Nobody asks that again after the next release.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub order_read: bool,
    /// The text joins two merged cards, so it names the events of both. A no to that is
    /// no word about these events.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub joins: bool,
    /// When the hold was made.
    pub created: DateTime<Utc>,
    /// When it is deleted if nobody decides.
    pub expires: DateTime<Utc>,
}

impl Hold {
    /// The order of held items: the oldest first.
    pub fn by_age(a: &Self, b: &Self) -> std::cmp::Ordering {
        (a.created, &a.id).cmp(&(b.created, &b.id))
    }

    /// The events that gave something to the cards. A card that merges two
    /// others names their events too.
    pub fn events(&self) -> BTreeSet<String> {
        let named = self.cards.iter().flat_map(CardContent::source_keys);
        let named = named.map(str::to_string);
        self.sources.iter().cloned().chain(named).collect()
    }

    /// The names that [`Store::holds_about`] finds this item by: its owner, its
    /// events, its cards, and what gave something to these cards.
    pub fn names(&self) -> BTreeSet<String> {
        let mut names: BTreeSet<String> = self.sources.iter().cloned().collect();
        names.insert(self.owner.clone());
        names.extend(self.event.as_ref().map(Event::key));
        for card in &self.cards {
            names.insert(card.id.to_string());
            let gave = card.links.iter().filter(|link| link.is_own());
            names.extend(gave.map(|link| link.target.clone()));
        }
        names
    }
}

/// What made a pull request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PrKind {
    /// The ingestion pipeline.
    Ingest,
    /// Tree upkeep: split, merge, summaries.
    Upkeep,
    /// A sweep: duplicates, expired proposals, quarantine.
    Sweep,
    /// An admin tool call: policy, connectors, deletion.
    Admin,
    /// Someone outside Yggdrasil opened it in the forge.
    External,
}

impl PrKind {
    /// The kind as lowercase text (the `kind` fact).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Upkeep => "upkeep",
            Self::Sweep => "sweep",
            Self::Admin => "admin",
            Self::External => "external",
        }
    }
}

/// State of a pull request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PrState {
    /// Open.
    Open,
    /// Merged.
    Merged,
    /// Closed without a merge.
    Closed,
}

/// What Yggdrasil knows about a pull request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PrRecord {
    /// Id of the pull request in the forge.
    pub id: String,
    /// Branch name.
    pub branch: String,
    /// What made it.
    pub kind: PrKind,
    /// The team, for ingest pull requests.
    pub team: Option<String>,
    /// The identity that caused it.
    pub author: Option<String>,
    /// Title.
    pub title: String,
    /// State.
    pub state: PrState,
    /// Current escalation level. It only goes up.
    pub level: String,
    /// Why it has this level.
    pub reasons: Vec<String>,
    /// Why it moved up to this level, when that was not because of its content.
    #[serde(default)]
    pub raised: Option<String>,
    /// The logical operations.
    pub ops: Vec<Op>,
    /// Content versions staged for it.
    pub staged: Vec<ContentHash>,
    /// Keys of the events it carries.
    pub sources: Vec<String>,
    /// Reviews so far.
    pub reviews: Vec<Review>,
    /// When it was opened.
    pub created: DateTime<Utc>,
    /// When it started to wait at its current level.
    pub waiting_since: DateTime<Utc>,
    /// The merge commit, after a merge.
    pub merged_commit: Option<String>,
    /// True after the store was updated from the merge.
    #[serde(default)]
    pub applied: bool,
    /// A newer pull request that replaced this one.
    #[serde(default)]
    pub replaced_by: Option<String>,
    /// How often this change was rebuilt on a newer main branch.
    #[serde(default)]
    pub rebuilds: u32,
    /// How often it was rebuilt although it had all approvals: something else
    /// merged first.
    #[serde(default)]
    pub misses: u32,
    /// The newest commit of the branch that the reviews are for.
    #[serde(default)]
    pub head: String,
    /// Older heads, where the merge bot itself took something out since. A
    /// vote for one of them still counts: the change only got smaller.
    #[serde(default)]
    pub earlier_heads: Vec<String>,
    /// Marks, for example `unverified` for cards that an owner released by hand.
    #[serde(default)]
    pub flags: BTreeSet<String>,
}

impl PrRecord {
    /// The order of pull requests: the oldest first. With the same time the
    /// forge counts, and number 9 comes before number 10.
    pub fn by_age(a: &Self, b: &Self) -> std::cmp::Ordering {
        let key = |r: &Self| (r.created, r.id.len());
        key(a).cmp(&key(b)).then_with(|| a.id.cmp(&b.id))
    }

    /// The names that [`Store::prs_about`] finds this record by: its events, the
    /// cards that it writes, and the cards that those name.
    pub fn names(&self) -> BTreeSet<String> {
        let mut names: BTreeSet<String> = self.sources.iter().cloned().collect();
        for op in &self.ops {
            if let Op::PutCard { pointer, .. } = op {
                let cards = pointer.relations().chain([&pointer.id]);
                names.extend(cards.map(ToString::to_string));
            }
        }
        names
    }
}

/// One line of the audit log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AuditEntry {
    /// Entry id (sortable by time).
    pub id: String,
    /// When.
    pub at: DateTime<Utc>,
    /// Who: a person id, a model id or a worker name.
    pub actor: String,
    /// What, for example `read.find`, `merge`, `admin.emergency_stop`.
    pub action: String,
    /// On what: a card id, a pull request id, a config name.
    pub target: String,
    /// Details.
    pub detail: serde_json::Value,
}

/// A filter for reading the audit log. Empty fields match everything.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AuditQuery {
    /// Exact actor.
    #[serde(default)]
    pub actor: Option<String>,
    /// Action prefix, for example `admin.`.
    #[serde(default)]
    pub action: Option<String>,
    /// Exact target.
    #[serde(default)]
    pub target: Option<String>,
    /// Only entries at or after this time.
    #[serde(default)]
    pub since: Option<DateTime<Utc>>,
    /// Most entries to return (newest first).
    #[serde(default)]
    pub limit: Option<usize>,
}

/// The content store: card text, source text, the tree cache, holds,
/// pull request records, the audit log and small shared state.
#[async_trait]
pub trait Store: Send + Sync {
    // -- card versions
    /// Save a staged version. Saving the same hash again changes nothing, but
    /// it puts the right text back when somebody changed it in the store, and
    /// gives a vector to a version that has none. No vector is no error.
    async fn put_version(&self, v: CardVersion) -> Result<()>;
    /// Read a version by hash.
    async fn get_version(&self, hash: &ContentHash) -> Result<Option<CardVersion>>;
    /// Set the pull request of a staged version.
    async fn set_version_pr(&self, hash: &ContentHash, pr: Option<&str>) -> Result<()>;
    /// Delete a staged version. Merged versions are not touched.
    async fn discard_version(&self, hash: &ContentHash) -> Result<()>;
    /// Delete the texts that a card had before its merged one.
    async fn drop_old_versions(&self, id: &CardId) -> Result<()>;
    /// Staged versions that were staged before `before`: hash and pull request.
    async fn staged_before(
        &self,
        before: DateTime<Utc>,
    ) -> Result<Vec<(ContentHash, Option<String>)>>;

    /// True when there is a version.
    async fn has_versions(&self) -> Result<bool>;

    // -- search vectors
    /// Take the vectors of all versions away. Then the store takes vectors of
    /// the length that it was opened for.
    async fn forget_vectors(&self) -> Result<()>;
    /// Up to `limit` versions without a vector, in the order of their hashes.
    async fn without_vector(&self, limit: usize) -> Result<Vec<(ContentHash, CardContent)>>;
    /// How many versions have no vector.
    async fn count_without_vector(&self) -> Result<u64>;
    /// Give a version its vector. Nothing happens when it has one already, or
    /// when it is gone.
    async fn set_vector(&self, hash: &ContentHash, vector: Vec<f32>) -> Result<()>;
    /// How many versions have a vector of only zeros: the embedding model does
    /// not read their text.
    async fn count_zero_vectors(&self) -> Result<u64>;
    /// Take the vectors of only zeros away.
    async fn forget_zero_vectors(&self) -> Result<()>;

    // -- cards as merged in Git
    /// Make the store match a pointer from the main branch: activate its
    /// version, set its state and its node. A deleted pointer removes all text.
    async fn apply_pointer(&self, node: &NodeId, pointer: &Pointer) -> Result<Applied>;
    /// The main branch does not name this card any more: forget it. This is no
    /// deletion, and its pointer can come back. So its text is staged again,
    /// without a pull request, as if somebody staged it at `at`.
    async fn remove_card(&self, id: &CardId, at: DateTime<Utc>) -> Result<()>;
    /// Read a merged card. When its text is gone, cannot be read or names
    /// another card, [`CardContent::missing`] stands in its place: the pointer
    /// still counts.
    async fn get_card(&self, id: &CardId) -> Result<Option<CardRecord>>;
    /// Read several merged cards at once, in any order. A card that
    /// [`Self::get_card`] does not find is not in the answer.
    async fn get_cards(&self, ids: &[CardId]) -> Result<Vec<CardRecord>>;
    /// Which of these cards did the main branch mark as deleted? In any order.
    /// [`Self::get_card`] finds neither such a card nor one that never was
    /// there.
    async fn deleted_cards(&self, ids: &[CardId]) -> Result<Vec<CardId>>;
    /// The merged cards of one node.
    async fn cards_in_node(&self, node: &NodeId) -> Result<Vec<CardRecord>>;
    /// The merged cards that name this card as the one that replaced them.
    async fn replaced_by(&self, id: &CardId) -> Result<Vec<CardRecord>>;
    /// Number of merged cards with text.
    async fn card_count(&self) -> Result<u64>;
    /// Hide or show a card at once (emergency quarantine).
    async fn set_hidden(&self, id: &CardId, hidden: bool) -> Result<()>;
    /// Search by meaning. Best first. Versions without a vector are not in the
    /// answer, and an empty query finds nothing. The same counts for
    /// [`Self::search_nodes`] and [`Self::search_cards`].
    async fn search_vector(&self, query: &[f32], k: usize, scope: SearchScope) -> Result<Vec<Hit>>;
    /// Compare every merged card of these nodes with a query, by meaning. Best
    /// first. Cards that an emergency quarantine hides are not in the answer.
    async fn search_nodes(&self, query: &[f32], nodes: &[NodeId]) -> Result<Vec<Hit>>;
    /// The same for these cards.
    async fn search_cards(&self, query: &[f32], cards: &[CardId]) -> Result<Vec<Hit>>;
    /// Search by words. Best first. The score is the share of the question's
    /// words that a text has, where a rare word counts more. It is about 1 for a
    /// text with all of them: a bit more when the text is short, less when it is
    /// long. A word that no text has counts as the rarest one.
    ///
    /// Only texts that this search can give count for the score. It must not
    /// tell which words are in a hidden text.
    ///
    /// The answer has the best `k` texts, and also the merged cards of `also`
    /// that have a word of the question.
    async fn search_text(
        &self,
        query: &str,
        k: usize,
        also: &[CardId],
        scope: SearchScope,
    ) -> Result<Vec<Hit>>;

    // -- source documents
    /// Save or replace a source document.
    async fn put_source(&self, doc: SourceDoc) -> Result<()>;
    /// Save a source document when the store still has `known` for its key, or
    /// nothing when that is `None`. False when another process was faster: then
    /// nothing changes.
    async fn replace_source(&self, doc: SourceDoc, known: Option<&SourceDoc>) -> Result<bool>;
    /// Read a source document by event key.
    async fn get_source(&self, key: &str) -> Result<Option<SourceDoc>>;
    /// Find a source document with text by the hash of its text.
    async fn find_source_by_hash(&self, content_hash: &str) -> Result<Option<SourceDoc>>;
    /// Forget a source document, so that its event can be processed again.
    async fn delete_source(&self, key: &str) -> Result<()>;

    // -- tree cache
    /// Save or replace a node.
    async fn put_node(&self, node: &NodeMeta) -> Result<()>;
    /// Remove a node.
    async fn remove_node(&self, id: &NodeId) -> Result<()>;
    /// All nodes.
    async fn nodes(&self) -> Result<Vec<NodeMeta>>;

    // -- holds
    /// Save a hold.
    async fn put_hold(&self, hold: Hold) -> Result<()>;
    /// Read a hold.
    async fn get_hold(&self, id: &str) -> Result<Option<Hold>>;
    /// All holds, oldest first. Together their texts can be too much for the
    /// memory: read them one by one with [`Store::hold_ids`].
    async fn list_holds(&self) -> Result<Vec<Hold>>;
    /// The ids of the holds that belong to one of these owners, or of all
    /// holds, oldest first.
    async fn hold_ids(&self, owners: Option<&[String]>) -> Result<Vec<String>>;
    /// The holds that have one of these [names](Hold::names), oldest first.
    async fn holds_about(&self, names: &[String]) -> Result<Vec<Hold>>;
    /// Delete a hold.
    async fn remove_hold(&self, id: &str) -> Result<()>;

    // -- pull request records
    /// Save or replace a pull request record.
    async fn put_pr(&self, record: &PrRecord) -> Result<()>;
    /// Read a pull request record.
    async fn get_pr(&self, id: &str) -> Result<Option<PrRecord>>;
    /// Pull request records in the order [`PrRecord::by_age`]. `pending` =
    /// open, or merged but not yet applied.
    async fn list_prs(&self, pending: bool) -> Result<Vec<PrRecord>>;
    /// The records that have one of these [names](PrRecord::names), finished
    /// ones too, in the same order. Records are kept for ever, so nothing in the
    /// daily work may read all of them.
    async fn prs_about(&self, names: &[String]) -> Result<Vec<PrRecord>>;

    // -- audit log
    /// Append an entry.
    async fn audit(&self, entry: AuditEntry) -> Result<()>;
    /// Read entries, newest first.
    async fn audit_query(&self, query: &AuditQuery) -> Result<Vec<AuditEntry>>;
    /// Delete the entries about reads (`read.…`) that are older than `before`.
    /// They say who asked what. All other entries stay. Gives how many went.
    async fn drop_reads_before(&self, before: DateTime<Utc>) -> Result<u64>;

    // -- small shared state
    /// Read a value.
    async fn kv_get(&self, ns: &str, key: &str) -> Result<Option<serde_json::Value>>;
    /// Write a value.
    async fn kv_put(&self, ns: &str, key: &str, value: serde_json::Value) -> Result<()>;
    /// Delete a value.
    async fn kv_delete(&self, ns: &str, key: &str) -> Result<()>;
    /// All values of a namespace, in key order.
    async fn kv_list(&self, ns: &str) -> Result<Vec<(String, serde_json::Value)>>;
    /// Add to a counter and return the new total. The counter can be dropped after `ttl`.
    async fn incr(&self, key: &str, by: u64, ttl: Duration) -> Result<u64>;
    /// Take or renew a lease. True when `holder` has it now.
    async fn try_lease(&self, name: &str, holder: &str, ttl: Duration) -> Result<bool>;
}

// -------------------------------------------------------------------- queue

/// One message from the queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivery {
    /// Id used to acknowledge it.
    pub id: String,
    /// Subject it was published to.
    pub subject: String,
    /// The message.
    pub payload: Vec<u8>,
    /// How often it was delivered, starting at 1.
    pub attempt: u32,
}

/// A durable queue with at-least-once delivery. A message stays in the
/// queue until a worker acknowledges it, so a crash loses nothing.
#[async_trait]
pub trait Queue: Send + Sync {
    /// Publish a message. `dedup_id` drops a second message with the same id.
    async fn publish(&self, subject: &str, payload: &[u8], dedup_id: Option<&str>) -> Result<()>;
    /// Take up to `max` messages. Waits up to `wait` when the queue is empty.
    async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>>;
    /// Acknowledge: the work for this message is safely done.
    async fn ack(&self, delivery: &Delivery) -> Result<()>;
    /// Give a message back, to be delivered again after `delay`.
    async fn nack(&self, delivery: &Delivery, delay: Duration) -> Result<()>;
    /// The work for this message still goes on: the wait of
    /// [`Queue::redelivery`] starts again. No effect on a message that is
    /// already acknowledged.
    async fn extend(&self, delivery: &Delivery) -> Result<()>;
    /// How long a worker has for a message. After this time without an answer
    /// or an [`Queue::extend`], the message is delivered again.
    fn redelivery(&self) -> Duration;
    /// Messages that are not acknowledged yet.
    async fn depth(&self) -> Result<u64>;
}

// -------------------------------------------------------------------- forge

/// A pull request to open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewPr {
    /// Branch name. Must be new.
    pub branch: String,
    /// The commit of the main branch that the changes were made against.
    /// The branch starts there, so a newer main branch is merged, not overwritten.
    pub base: String,
    /// Title.
    pub title: String,
    /// Description. Holds the text diff, because Git shows only hashes.
    pub body: String,
    /// Commit message.
    pub message: String,
    /// The identity the change is made for.
    pub author: Option<String>,
    /// The file changes.
    pub changes: Vec<FileChange>,
}

/// A pull request in the forge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrInfo {
    /// Id in the forge.
    pub id: String,
    /// Branch name.
    pub branch: String,
    /// Title.
    pub title: String,
    /// State.
    pub state: PrState,
    /// The commit of the main branch that the branch started from.
    pub base_commit: String,
    /// The newest commit of the branch.
    pub head_commit: String,
    /// The merge commit, after a merge.
    pub merged_commit: Option<String>,
    /// Web address, if the forge has one.
    pub url: Option<String>,
}

/// Result of a merge attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Merged {
    /// Merged. The new commit of the main branch.
    Done(String),
    /// The main branch moved and the change no longer applies cleanly.
    Conflict,
}

/// The Git forge that hosts the tree repository: files, branches and pull
/// requests. Nothing writes to the main branch except a merge.
#[async_trait]
pub trait Forge: Send + Sync {
    /// The newest commit of the main branch. `None` for an empty repository.
    async fn head(&self) -> Result<Option<String>>;
    /// Make the first commit of an empty repository.
    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String>;
    /// Read a file at a commit or branch.
    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>>;
    /// All files at a commit or branch: path and blob id. When it is not a plain
    /// file, the mode is in front of the id, see
    /// [`is_file`](crate::repo::is_file).
    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>>;
    /// Open a pull request from a new branch off the main branch.
    async fn open_pr(&self, new: NewPr) -> Result<PrInfo>;
    /// Find a pull request by its branch name.
    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>>;
    /// Read a pull request.
    async fn get_pr(&self, id: &str) -> Result<PrInfo>;
    /// All open pull requests from branches of this repository. A pull request
    /// from anywhere else (a fork, or a push to `refs/for/...`) is left out:
    /// everyone who can read the repository can make one, and the merge bot
    /// must not work for them.
    async fn open_prs(&self) -> Result<Vec<PrInfo>>;
    /// Paths that a pull request changes.
    async fn pr_paths(&self, id: &str) -> Result<Vec<String>>;
    /// Add a commit to the branch of a pull request. `head` is the newest
    /// commit of the branch that the caller has looked at. When the branch has
    /// another one, nothing changes and the answer is [`Error::Conflict`].
    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        message: &str,
    ) -> Result<String>;
    /// Replace the description of a pull request.
    async fn set_body(&self, id: &str, body: &str) -> Result<()>;
    /// Add a comment to a pull request.
    async fn comment(&self, id: &str, text: &str) -> Result<()>;
    /// Merge a pull request into the main branch. `seen` is the answer of
    /// [`Forge::get_pr`] that the caller has looked at: what changed between its
    /// base and its head commit was reviewed. When the merge would bring in
    /// anything else, nothing changes and the answer is [`Error::Conflict`]. The
    /// caller must look again.
    async fn merge(&self, seen: &PrInfo, message: &str) -> Result<Merged>;
    /// Close a pull request without a merge.
    async fn close(&self, id: &str) -> Result<()>;
    /// True when people who are not members can read the repository. `None`
    /// when this forge cannot tell. The answer only gives a warning: every
    /// card and every draft is in this repository.
    async fn is_public(&self) -> Result<Option<bool>> {
        Ok(None)
    }
}

// ----------------------------------------------------------------- notifier

/// A notice for an owner or a channel.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Notice {
    /// Kind, for example `merged`, `hold`, `bulk_read`, `audit_failed`.
    pub kind: String,
    /// Who it is for: an owner id or a channel name.
    pub to: String,
    /// One line.
    pub title: String,
    /// Details as data.
    pub detail: serde_json::Value,
}

/// Where notices go (a log, a webhook).
#[async_trait]
pub trait Notifier: Send + Sync {
    /// Send a notice. A failure here must never stop the work.
    async fn notify(&self, notice: Notice);

    /// What an operator should know: notices that wait, or that are lost.
    /// `None` when all is well.
    fn problem(&self) -> Option<String> {
        None
    }
}

/// The target of the log lines that are notices. A filter of the log can name
/// it, so that a higher level for all other lines does not hide them.
pub const NOTICE: &str = "notice";

/// A notifier that writes notices to the log.
#[derive(Clone, Copy, Debug, Default)]
pub struct LogNotifier;

#[async_trait]
impl Notifier for LogNotifier {
    async fn notify(&self, notice: Notice) {
        tracing::info!(target: NOTICE, kind = %notice.kind, to = %notice.to, title = %notice.title, "notice");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answer_helpers() {
        let a = Answer {
            id: "q".into(),
            probs: vec![0.2, 0.7, 0.1],
        };
        assert_eq!(a.best(), (1, 0.7));
        assert_eq!(a.yes(), 0.2);
        assert_eq!(a.p(9), 0.0);
        // A tie goes to the first option.
        assert_eq!(
            Answer {
                id: "q".into(),
                probs: vec![0.5, 0.5]
            }
            .best()
            .0,
            0
        );
    }

    #[test]
    fn manual_clock_moves_only_when_told() {
        let c = ManualClock::new(
            DateTime::parse_from_rfc3339("2026-12-10T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        let t0 = c.now();
        assert_eq!(c.now(), t0);
        c.advance(chrono::Duration::hours(25));
        assert_eq!((c.now() - t0).num_hours(), 25);
    }

    #[test]
    fn source_outcome_is_tagged() {
        let o = SourceOutcome::Dropped {
            reason: "private".into(),
        };
        assert_eq!(
            serde_json::to_string(&o).unwrap(),
            r#"{"outcome":"dropped","reason":"private"}"#
        );
    }
}
