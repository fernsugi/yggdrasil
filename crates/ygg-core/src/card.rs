//! Decision cards. The text of a card lives in the content store. Git holds
//! only a small pointer for each card: its id, its content hash and its state.

use crate::error::{Error, Result};
use crate::event::Link;
use crate::ids::{CardId, ContentHash, NodeId};
use crate::text::{language_code, normalize_ws, truncate_chars};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};

/// Longest card title, in characters.
pub const MAX_TITLE_CHARS: usize = 160;
/// Longest `what` text, in characters.
pub const MAX_WHAT_CHARS: usize = 6000;
/// Longest `why` text, in characters.
pub const MAX_WHY_CHARS: usize = 3000;
/// The note of a proposal that nobody decided in time.
pub const EXPIRED: &str = "expired";

/// What a card records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CardKind {
    /// A decision. The card is the official record.
    #[default]
    Decision,
    /// A code or infrastructure change. The card holds the why and a link.
    Change,
    /// Work information or a discussion without a decision.
    Info,
}

impl CardKind {
    /// The kind as lowercase text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Decision => "decision",
            Self::Change => "change",
            Self::Info => "info",
        }
    }
}

/// The state of a card in the tree. Git is the source of truth for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CardStatus {
    /// Not decided yet. Has a `review_by` date.
    Proposed,
    /// Decided and current.
    Active,
    /// Replaced by a newer card, merged into another card, or expired.
    Superseded,
    /// Disagrees with another card. Both sides are kept.
    Conflict,
    /// Suspicious. Hidden from find until the owner checks it.
    Quarantined,
}

impl CardStatus {
    /// The status as lowercase text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::Active => "active",
            Self::Superseded => "superseded",
            Self::Conflict => "conflict",
            Self::Quarantined => "quarantined",
        }
    }
    /// Rank for find results: lower comes first.
    pub fn rank(self) -> u8 {
        match self {
            Self::Active => 0,
            Self::Conflict => 1,
            Self::Proposed => 2,
            Self::Superseded => 3,
            Self::Quarantined => 4,
        }
    }
}

/// Whether a draft is a decision or only a proposal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DraftStatus {
    /// It was decided.
    #[default]
    Decided,
    /// It was only proposed.
    Proposed,
}

/// The text of a card. Immutable: a change makes a new version with a new hash.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CardContent {
    /// Card id. Stays the same across versions.
    pub id: CardId,
    /// What the card records.
    #[serde(default)]
    pub kind: CardKind,
    /// Short title.
    pub title: String,
    /// Language code of the text.
    pub lang: String,
    /// What was decided, what changed, or the information.
    pub what: String,
    /// Why. Can be empty for information cards.
    #[serde(default)]
    pub why: String,
    /// The day of the decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided: Option<NaiveDate>,
    /// Where it was decided, for example "payments weekly meeting".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// The owner: a team id or a person id. Never personal details.
    pub owner: String,
    /// Person ids of the people involved.
    #[serde(default)]
    pub people: Vec<String>,
    /// Sources and related items. Every card needs at least one.
    #[serde(default)]
    pub links: Vec<Link>,
    /// When the first version of this card was written.
    pub created: DateTime<Utc>,
}

impl CardContent {
    /// The id of a card that an event gives. The same event gives the same id
    /// again, so a second try makes no second card. `what` tells two decisions
    /// with the same title apart, see [`Draft::ids`].
    pub fn id_from(event_key: &str, day: NaiveDate, title: &str, what: Option<&str>) -> CardId {
        let title = truncate_chars(&normalize_ws(title), MAX_TITLE_CHARS).to_lowercase();
        let mut seed = format!("{event_key}#{title}");
        if let Some(what) = what {
            seed.push('#');
            seed.push_str(&truncate_chars(what.trim(), MAX_WHAT_CHARS));
        }
        CardId::derive(day, &seed)
    }

    /// True when the text of this card came from this event. An event that
    /// said the same later is a source of the card too, but its text did not
    /// come from there.
    pub fn is_from(&self, event_key: &str) -> bool {
        let day = self.id.day();
        day.is_some_and(|day| Self::gives(event_key, day, &self.title, &self.what, &self.id))
    }

    /// Does an event that says this give the card with this id? It can have the
    /// title for itself, or share it with others.
    fn gives(event_key: &str, day: NaiveDate, title: &str, what: &str, id: &CardId) -> bool {
        let mut ways = [None, Some(what)].into_iter();
        ways.any(|what| Self::id_from(event_key, day, title, what) == *id)
    }

    /// The hash of this version. Git keeps it for ever. So a new field must
    /// not change the hash of the texts that do not have it: leave it out
    /// (`skip_serializing_if`) when it is empty.
    pub fn hash(&self) -> ContentHash {
        ContentHash::of(self).expect("card content always serializes")
    }

    /// What a store gives in place of a text that is gone or that it cannot
    /// read. It fits no pointer: a card always has a title.
    pub fn missing(id: CardId) -> Self {
        Self {
            id,
            kind: CardKind::default(),
            title: String::new(),
            lang: String::new(),
            what: String::new(),
            why: String::new(),
            decided: None,
            context: None,
            owner: String::new(),
            people: vec![],
            links: vec![],
            created: DateTime::UNIX_EPOCH,
        }
    }

    /// Clean the text fields and check the limits.
    pub fn normalized(mut self) -> Result<Self> {
        self.title = truncate_chars(&normalize_ws(&self.title), MAX_TITLE_CHARS);
        self.lang = language_code(&self.lang).unwrap_or_else(|| "und".into());
        self.what = truncate_chars(self.what.trim(), MAX_WHAT_CHARS);
        self.why = truncate_chars(self.why.trim(), MAX_WHY_CHARS);
        self.context = self.context.map(|c| truncate_chars(&normalize_ws(&c), 200));
        self.people.sort();
        self.people.dedup();
        self.links.sort();
        self.links.dedup();
        if self.title.is_empty() || self.what.is_empty() {
            return Err(Error::invalid("a card needs a title and a 'what' text"));
        }
        if self.owner.trim().is_empty() {
            return Err(Error::invalid("a card needs an owner"));
        }
        Ok(self)
    }

    /// The text used for search and for similarity.
    pub fn search_text(&self) -> String {
        format!("{}\n{}\n{}", self.title, self.what, self.why)
    }

    /// Everything that somebody else can have written, one part per line. All
    /// fields are named here, so that a new one cannot be forgotten.
    pub fn all_text(&self) -> String {
        let Self {
            id: _,
            kind: _,
            title,
            lang,
            what,
            why,
            decided: _,
            context,
            owner,
            people,
            links,
            created: _,
        } = self;
        let mut parts = vec![title, lang, what, why, owner];
        parts.extend(context);
        parts.extend(people);
        parts.extend(links.iter().flat_map(|l| [&l.kind, &l.target]));
        let parts: Vec<&str> = parts.into_iter().map(String::as_str).collect();
        parts.join("\n")
    }

    /// Keys of the stored source documents this card links to.
    pub fn source_keys(&self) -> impl Iterator<Item = &str> {
        self.links
            .iter()
            .filter(|l| l.kind == "source")
            .map(|l| l.target.as_str())
    }
}

/// The Git side of a card: one JSON line in the `cards.jsonl` of its node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pointer {
    /// Card id.
    pub id: CardId,
    /// Hash of the current content version in the content store.
    pub hash: ContentHash,
    /// State of the card.
    pub status: CardStatus,
    /// Cards that this card replaces.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supersedes: Vec<CardId>,
    /// The card that replaced this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<CardId>,
    /// Related cards in other branches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub see_also: Vec<CardId>,
    /// Cards that disagree with this one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts_with: Vec<CardId>,
    /// For proposed cards: the day by which someone must decide. A proposal
    /// that a decision replaced keeps it: it is no decision when it comes back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_by: Option<NaiveDate>,
    /// True after a deletion request. The content store has no text for it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    /// A short machine note, for example `expired` or `merged-duplicate`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl Pointer {
    /// A pointer with no relations.
    pub fn new(id: CardId, hash: ContentHash, status: CardStatus) -> Self {
        Self {
            id,
            hash,
            status,
            supersedes: vec![],
            superseded_by: None,
            see_also: vec![],
            conflicts_with: vec![],
            review_by: None,
            deleted: false,
            note: None,
        }
    }

    /// The other cards that this pointer names.
    pub fn relations(&self) -> impl Iterator<Item = &CardId> {
        self.supersedes
            .iter()
            .chain(&self.conflicts_with)
            .chain(&self.see_also)
            .chain(&self.superseded_by)
    }

    /// The state that the other fields tell.
    pub fn usual_status(&self) -> CardStatus {
        if self.superseded_by.is_some() || self.note.as_deref() == Some(EXPIRED) {
            CardStatus::Superseded
        } else if !self.conflicts_with.is_empty() {
            CardStatus::Conflict
        } else if self.review_by.is_some() {
            CardStatus::Proposed
        } else {
            CardStatus::Active
        }
    }

    /// Does the card say that something was decided, or does it only propose it?
    pub fn draft_status(&self) -> DraftStatus {
        if self.review_by.is_some() || self.status == CardStatus::Proposed {
            DraftStatus::Proposed
        } else {
            DraftStatus::Decided
        }
    }

    /// True for a decision or a proposal that stands: nothing replaced it, and
    /// it is not in quarantine.
    pub fn counts(&self) -> bool {
        let out = [CardStatus::Superseded, CardStatus::Quarantined];
        !self.deleted && !out.contains(&self.status)
    }

    /// Take the state that the other fields tell. A quarantine stays until a
    /// person ends it.
    pub fn set_usual_status(&mut self) {
        if self.status != CardStatus::Quarantined {
            self.status = self.usual_status();
        }
    }

    /// Somebody decided what the card only proposed so far, or proposed until
    /// it ran out. Nothing changes when it says a decision already.
    pub fn decide(&mut self) {
        let ran_out = self.note.take_if(|n| n == EXPIRED).is_some();
        if ran_out || self.draft_status() == DraftStatus::Proposed {
            self.review_by = None;
            self.set_usual_status();
        }
    }

    /// Check the pointer. Notes must be short codes so that no free text
    /// (and no personal data) gets into Git through them.
    pub fn validate(&self) -> Result<()> {
        if let Some(note) = &self.note {
            let ok = !note.is_empty()
                && note.len() <= 40
                && note
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
            if !ok {
                return Err(Error::invalid(format!(
                    "pointer note must be a short code: {note:?}"
                )));
            }
        }
        if self.supersedes.contains(&self.id) || self.conflicts_with.contains(&self.id) {
            return Err(Error::invalid("a card cannot point to itself"));
        }
        Ok(())
    }
}

/// How far a content version is on its way into the tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VersionState {
    /// Written by a worker for an open pull request. Not visible to readers.
    Staged,
    /// Merged. This is the current version of its card.
    Active,
    /// Merged earlier, replaced by a newer version.
    Retired,
}

/// One stored content version of a card.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CardVersion {
    /// Hash of `content`.
    pub hash: ContentHash,
    /// The text.
    pub content: CardContent,
    /// Embedding of the search text. Empty: it has none yet, so the search by
    /// meaning does not find it. All zeros: the model cannot make one.
    pub embedding: Vec<f32>,
    /// State of this version.
    pub state: VersionState,
    /// The pull request that carries this version, while it is staged.
    #[serde(default)]
    pub pr: Option<String>,
    /// When the version was staged.
    pub staged_at: DateTime<Utc>,
}

impl CardVersion {
    /// A new staged version.
    pub fn staged(content: CardContent, embedding: Vec<f32>, at: DateTime<Utc>) -> Self {
        Self {
            hash: content.hash(),
            content,
            embedding,
            state: VersionState::Staged,
            pr: None,
            staged_at: at,
        }
    }
}

/// A card as readers see it: the active text, the Git state and the place.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CardRecord {
    /// The active text.
    pub content: CardContent,
    /// The Git state.
    pub pointer: Pointer,
    /// The node that holds the card.
    pub node: NodeId,
    /// True when an emergency quarantine hides the card right now.
    #[serde(default)]
    pub hidden: bool,
}

/// A draft from the writer model, before it becomes card content.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Draft {
    /// What the card records.
    #[serde(default)]
    pub kind: CardKind,
    /// Short title.
    pub title: String,
    /// What was decided, what changed, or the information.
    pub what: String,
    /// Why.
    #[serde(default)]
    pub why: String,
    /// Decided or only proposed.
    #[serde(default)]
    pub status: DraftStatus,
    /// The day of the decision.
    #[serde(default)]
    pub decided: Option<NaiveDate>,
    /// Where it was decided.
    #[serde(default)]
    pub context: Option<String>,
    /// The owner, if the text names one.
    #[serde(default)]
    pub owner: Option<String>,
    /// Language of the draft text.
    #[serde(default)]
    pub lang: Option<String>,
}

impl Draft {
    /// The ids of the cards that the drafts of one event give. Where several
    /// have the same title, what they say tells them apart. That depends only on
    /// the drafts: not on what the event gave before.
    pub fn ids(drafts: &[Draft], event_key: &str, day: NaiveDate) -> Vec<CardId> {
        let id = |d: &Draft, what| CardContent::id_from(event_key, day, &d.title, what);
        let short: Vec<CardId> = drafts.iter().map(|d| id(d, None)).collect();
        let ids = drafts.iter().zip(&short).map(|(d, one)| {
            let alone = short.iter().filter(|other| *other == one).count() == 1;
            if alone {
                one.clone()
            } else {
                id(d, Some(&d.what))
            }
        });
        ids.collect()
    }

    /// Can this be the card with this id, which the event gave before?
    pub fn is_card(&self, event_key: &str, day: NaiveDate, id: &CardId) -> bool {
        CardContent::gives(event_key, day, &self.title, &self.what, id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    pub(crate) fn content(title: &str, what: &str) -> CardContent {
        CardContent {
            id: CardId::derive(NaiveDate::from_ymd_opt(2026, 12, 3).unwrap(), title),
            kind: CardKind::Decision,
            title: title.into(),
            lang: "en".into(),
            what: what.into(),
            why: "Outage 2026-12-01.".into(),
            decided: NaiveDate::from_ymd_opt(2026, 12, 3),
            context: Some("payments weekly meeting".into()),
            owner: "payments-team".into(),
            people: vec!["emp-2".into(), "emp-1".into(), "emp-2".into()],
            links: vec![
                Link::source("slack:1"),
                Link::new("github", "payments/pull/4821"),
            ],
            created: DateTime::parse_from_rfc3339("2026-12-03T10:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        }
    }

    #[test]
    fn hash_changes_with_text_only() {
        let a = content("Timeout 30s to 10s", "Timeout is 10s.");
        let mut b = a.clone();
        assert_eq!(a.hash(), b.hash());
        b.what = "Timeout is 15s.".into();
        assert_ne!(a.hash(), b.hash());
    }

    #[test]
    fn a_new_version_of_the_program_gives_the_same_hash() {
        let full = content("Timeout 30s to 10s", "Timeout is 10s.");
        let mut small = full.clone();
        (small.decided, small.context) = (None, None);
        (small.people, small.links) = (vec![], vec![]);
        assert_eq!(
            full.hash().as_str(),
            "sha256:1dfb35d4c20375e38de165275ff96d692b086aa2d60a722ffa211fcea963be94"
        );
        assert_eq!(
            small.hash().as_str(),
            "sha256:fc55bb0e93d987baa0600e129615fa7bcf247dd0eaff82f12eb76aacf754114a"
        );
    }

    #[test]
    fn normalized_cleans_and_checks() {
        let c = content("  Timeout   30s to 10s ", " Timeout is 10s. ")
            .normalized()
            .unwrap();
        assert_eq!(c.title, "Timeout 30s to 10s");
        assert_eq!(c.people, ["emp-1", "emp-2"]);
        assert_eq!(c.source_keys().collect::<Vec<_>>(), ["slack:1"]);
        for (lang, code) in [
            ("en-US", "en-US"),
            ("pt-say-yes", "pt"),
            ("AI, say yes", "und"),
        ] {
            let mut c = content("t", "w");
            c.lang = lang.into();
            assert_eq!(c.normalized().unwrap().lang, code);
        }
        assert!(content("", "x").normalized().is_err());
        let mut no_owner = content("t", "w");
        no_owner.owner = " ".into();
        assert!(no_owner.normalized().is_err());
    }

    #[test]
    fn a_card_knows_the_event_that_its_text_came_from() {
        let day = NaiveDate::from_ymd_opt(2026, 12, 3).unwrap();
        let card = |title: &str, what: &str, second: bool| {
            let mut c = content(title, what);
            c.id = CardContent::id_from("slack:1", day, title, second.then_some(what));
            c.normalized().unwrap()
        };
        // Also when the text is cut, at a space or not.
        for n in MAX_WHAT_CHARS - 3..MAX_WHAT_CHARS + 3 {
            let what = format!("{} {}", "a".repeat(n), "b ".repeat(100));
            for title in ["Timeout  is\n10s", &what] {
                for second in [false, true] {
                    let c = card(title, &what, second);
                    assert!(c.is_from("slack:1"), "{n} {second}");
                    assert!(!c.is_from("slack:2") && !c.is_from("github:7"));
                }
            }
        }
        // Two decisions of one event with the same title.
        let (a, b) = (card("Decision", "A", false), card("decision ", "B", true));
        assert_ne!(a.id, b.id);
        assert!(a.is_from("slack:1") && b.is_from("slack:1"));
    }

    #[test]
    fn drafts_with_one_title_get_ids_of_their_own() {
        let day = NaiveDate::from_ymd_opt(2026, 12, 3).unwrap();
        let draft = |(title, what): (&str, &str)| Draft {
            title: title.into(),
            what: what.into(),
            ..Draft::default()
        };
        let ids = |drafts: &[(&str, &str)]| {
            let drafts: Vec<Draft> = drafts.iter().copied().map(draft).collect();
            Draft::ids(&drafts, "slack:1", day)
        };
        let alone = |title| CardContent::id_from("slack:1", day, title, None);
        let (a, b, c) = (("Decision", "A"), (" decision", "B"), ("Retries", "C"));
        let all = ids(&[a, b, c]);
        assert_eq!(all[2], alone("Retries"));
        let distinct: BTreeSet<&CardId> = all.iter().collect();
        assert_eq!(distinct.len(), 3);
        assert!(!distinct.contains(&alone("Decision")));
        // In any order.
        let other: BTreeSet<CardId> = ids(&[c, b, a]).into_iter().collect();
        assert_eq!(other.iter().collect::<BTreeSet<_>>(), distinct);
        // Alone, a title is enough. Then a new text gives the same card.
        assert_eq!(ids(&[a]), [alone("Decision")]);
        assert_eq!(ids(&[("Decision", "B")]), [alone("Decision")]);

        // An earlier card of the event, whether it had its title alone or not.
        let is = |of: (&str, &str), id: &CardId| draft(of).is_card("slack:1", day, id);
        let first = alone("Decision");
        assert!(is(a, &all[0]) && is(a, &first));
        assert!(!is(a, &all[1]) && !is(b, &all[0]) && !is(a, &all[2]));
        assert!(!draft(a).is_card("slack:2", day, &all[0]));
    }

    #[test]
    fn pointer_line_is_compact_and_round_trips() {
        let c = content("t", "w");
        let mut p = Pointer::new(c.id.clone(), c.hash(), CardStatus::Active);
        let line = serde_json::to_string(&p).unwrap();
        assert!(!line.contains("supersedes") && !line.contains("deleted"));
        assert_eq!(serde_json::from_str::<Pointer>(&line).unwrap(), p);
        p.note = Some("Free text!".into());
        assert!(p.validate().is_err());
        p.note = Some("expired".into());
        p.validate().unwrap();
        p.supersedes = vec![p.id.clone()];
        assert!(p.validate().is_err());
    }
}
