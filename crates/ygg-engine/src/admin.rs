//! Administration. There is no admin screen: these methods are the tools
//! that agents (and people through their agents) call. Every change they
//! make becomes a pull request. The only exception is the emergency stop,
//! which acts at once.

use crate::actor::{Actor, Scope};
use crate::again::{DISCARDED, is_carded, is_processed};
use crate::asked::ORDER;
use crate::checked::is_changed;
use crate::describe::code;
use crate::drafts::Draft;
use crate::engine::{CONNECTOR_STATE, Engine, Loaded, ns};
use crate::find::{PREVIEW_CHARS, Part, shorten_around};
use crate::off_record::{DELETES, cards_of, people_in};
use crate::quarantine::Quarantine;
use crate::review::{JOINS, ORDER_READ, REFUSED, RELEASES, is_described, state_of};
use crate::votes::add_votes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::card::{CardContent, CardRecord, CardStatus, CardVersion, Pointer};
use ygg_core::event::{Event, Link};
use ygg_core::ids::{CardId, NodeId, sha256_hex};
use ygg_core::math::line_diff;
use ygg_core::policy::{
    ApprovalState, Approver, ConnectorEntry, Connectors, Policy, Review, default_file,
};
use ygg_core::ports::{
    AuditEntry, AuditQuery, Hold, HoldReason, Notice, PrKind, PrRecord, PrState, SourceDoc,
    SourceOutcome, Usage,
};
use ygg_core::repo::Op;
use ygg_core::text::{counted, truncate_chars};
use ygg_core::tree::{NodeMeta, config_file};
use ygg_core::{Error, Result};

/// The warning when [`ygg_core::ports::Forge::is_public`] says yes.
pub const PUBLIC_REPOSITORY: &str = "the repository of the tree is public: everyone who reaches the forge can read every card, every draft and all old versions. Make it private";

/// The answer when somebody releases an event for the second time.
const PROCESSED: &str = "released; the event was processed before";
/// The answer to an owner who discards an event too late.
const TOO_LATE: &str = "not discarded: the event was released and processed before. One of its people or an admin can take it out with `off_the_record`";

/// What can be done about a card that was merged after the no. An older card can be
/// right, and only its new source is not.
const TAKE_OUT: &str = "`request_deletion` takes a whole card out. One of the people of an event or an admin can take out all that it gave, with `off_the_record`";

/// A held card that its owner refused.
#[derive(Serialize, Deserialize)]
pub(crate) struct Refused {
    hold: String,
    /// Its sources, and who confirmed it. An older card can have some of them.
    links: Vec<Link>,
    pub(crate) at: DateTime<Utc>,
}

impl Refused {
    fn new(hold: &str, card: &CardContent, at: DateTime<Utc>) -> Self {
        let links = card.links.iter().filter(|link| link.is_own());
        Self {
            hold: hold.to_string(),
            links: links.cloned().collect(),
            at,
        }
    }

    /// Does the card have all that the owner refused? It can have more sources.
    fn is_in(&self, card: &CardContent) -> bool {
        self.links.iter().all(|link| card.links.contains(link))
    }
}

/// A pull request that waits, as shown in the review queue.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Waiting {
    /// Pull request id.
    pub id: String,
    /// Title.
    pub title: String,
    /// The newest commit. A vote names it: [`Engine::approve_commit`].
    #[serde(default)]
    pub head: String,
    /// Level.
    pub level: String,
    /// Why it has this level.
    pub reasons: Vec<String>,
    /// Approvers that have not answered yet.
    pub missing: Vec<String>,
    /// Since when it waits at this level.
    pub waiting_since: chrono::DateTime<chrono::Utc>,
}

/// Everything that needs a decision.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewQueue {
    /// Held items. Of a long text only the start: [`Engine::get_hold`] gives
    /// all of it.
    pub holds: Vec<Hold>,
    /// How many held items come after these.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub more_holds: usize,
    /// Pull requests that wait for an approval.
    pub waiting: Vec<Waiting>,
    /// Pull requests with new cards that name the caller.
    pub drafts: Vec<Draft>,
    /// Cards in conflict.
    pub conflicts: Vec<String>,
    /// Quarantined cards.
    pub quarantined: Vec<String>,
    /// Cards that someone flagged, with the person and the reason. A card is
    /// here once for each person.
    pub flagged: Vec<(String, Value)>,
    /// How many of these reports are not in this answer.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub more_flagged: usize,
}

/// The state of the system, for operators and their agents.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Health {
    /// The commit of the main branch that the store matches.
    pub head: String,
    /// Merged cards.
    pub cards: u64,
    /// Tree nodes.
    pub nodes: usize,
    /// Events that wait in the queue.
    pub queue_depth: u64,
    /// Open pull requests per level.
    pub open_prs: BTreeMap<String, usize>,
    /// Held items.
    pub holds: usize,
    /// Switches that are on.
    pub flags: Vec<String>,
    /// Token use per model slot.
    pub usage: BTreeMap<String, Usage>,
    /// Problems with the setup that an operator should fix.
    pub warnings: Vec<String>,
    /// Counters and the last red-team result.
    pub stats: BTreeMap<String, Value>,
    /// The state of each connector, by name. A connector that the allowlist
    /// names but that no runner has loaded has the state `waiting`.
    pub connectors: BTreeMap<String, Value>,
    /// The newest worker errors.
    pub recent_errors: Vec<AuditEntry>,
}

/// A policy file on the main branch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PolicyFile {
    /// Its name, for example `filters`.
    pub name: String,
    /// The complete text.
    pub yaml: String,
    /// The main branch has no such file, so this is the text that Yggdrasil
    /// brings along.
    pub built_in: bool,
}

/// Held items in one answer of the review queue. Everybody can make many of
/// them, and an AI client takes only so much from one call.
const HOLDS_IN_QUEUE: usize = 30;

/// Reports in one answer of the review queue, for the same reason.
const REPORTS_IN_QUEUE: usize = 50;

/// People of a held item in the review queue, and its links.
const NAMES_IN_QUEUE: usize = 20;

/// How long a look at the setup waits for the forge. It must give its numbers
/// also when the forge is away.
const FORGE_LOOK: std::time::Duration = std::time::Duration::from_secs(2);

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// The start of a held item. [`Engine::get_hold`] gives all of it.
fn preview(mut hold: Hold) -> Hold {
    let few = |people: &mut Vec<String>, links: &mut Vec<Link>| {
        people.truncate(NAMES_IN_QUEUE);
        // Half a link leads nowhere.
        links.retain(|l| l.target.chars().count() <= PREVIEW_CHARS);
        links.truncate(NAMES_IN_QUEUE);
    };
    for card in &mut hold.cards {
        for text in [&mut card.what, &mut card.why] {
            *text = truncate_chars(text, PREVIEW_CHARS);
        }
        few(&mut card.people, &mut card.links);
    }
    if let Some(event) = &mut hold.event {
        shorten_around(event, PREVIEW_CHARS);
        event.content = truncate_chars(&event.content, PREVIEW_CHARS);
        few(&mut event.people, &mut event.links);
    }
    hold
}

/// The key of a note about a card: each person has one report about a card, and each
/// held item one no. The reports of older versions have only the card.
fn note_key(card: &CardId, by: &str) -> String {
    format!("{card}\n{by}")
}

/// The card that such a note is about, from its key.
pub(crate) fn noted_card(key: &str) -> &str {
    key.split('\n').next().unwrap_or_default()
}

/// Nobody can decide about this item any more.
fn not_held(id: &str) -> Error {
    let why = "somebody decided about it, or its time is over";
    Error::not_found(format!("hold {id}: {why}"))
}

/// Why nobody can vote on this pull request any more.
fn not_open(record: &PrRecord) -> Option<Error> {
    let id = &record.id;
    match &record.replaced_by {
        Some(new) => Some(Error::Conflict(format!(
            "pull request {id} continues in pull request {new}"
        ))),
        None if record.state != PrState::Open => {
            Some(Error::Conflict(format!("pull request {id} is not open")))
        }
        None => None,
    }
}

/// Does a policy file hold a credential? It would be in Git for ever.
pub(crate) fn has_credential(l: &Loaded, name: &str, text: &str) -> bool {
    let connectors = match name {
        "connectors" => Connectors::parse(text).unwrap_or_default().connectors,
        _ => vec![],
    };
    let mut config = connectors.iter().flat_map(ConnectorEntry::config_lines);
    l.scanner.has_secret(text) || config.any(|line| l.scanner.has_secret(&line))
}

/// Most characters of the words that a person can give to a tool.
const MOST_WORDS: usize = 10_000;

/// Refuse the words of a person before a model reads them, when they are far
/// too long for a reason or a comment.
fn short(what: &str, text: &str) -> Result<()> {
    match text.chars().nth(MOST_WORDS) {
        None => Ok(()),
        Some(_) => Err(Error::invalid(format!(
            "{what} is too long: write at most {MOST_WORDS} characters"
        ))),
    }
}

/// What to do about a credential in a policy file.
pub(crate) const NO_CREDENTIALS: &str = "holds something that looks like a credential. A policy file must not hold one: name it under `secrets` of the connector, and give yggd its value in the environment";

impl Engine {
    /// Everything that waits for a decision. Admins see all of it, other
    /// actors what they own, and the drafts that name them.
    pub async fn review_queue(&self, actor: &Actor) -> Result<ReviewQueue> {
        self.review_queue_after(actor, 0).await
    }

    /// The review queue without the first `skip` held items: the next ones,
    /// when one answer does not have room for all.
    pub async fn review_queue_after(&self, actor: &Actor, skip: usize) -> Result<ReviewQueue> {
        self.read_call(actor).await?;
        if let Err(e) = self.refresh().await {
            tracing::warn!(error = %e, "the review queue shows an older policy");
        }
        let l = self.loaded();
        let mut q = ReviewQueue::default();
        let me = [&actor.id].into_iter().chain(&actor.groups);
        let me: Vec<String> = me.cloned().collect();
        let me = (!actor.is_admin()).then_some(me.as_slice());
        let ids = self.store.hold_ids(me).await?;
        let ids = ids.get(skip..).unwrap_or_default();
        q.more_holds = ids.len().saturating_sub(HOLDS_IN_QUEUE);
        for id in ids.iter().take(HOLDS_IN_QUEUE) {
            // One after the other: together their texts can be too much. Somebody
            // can decide one in this moment.
            let hold = self.store.get_hold(id).await?;
            let mine = |h: &Hold| me.is_none_or(|me| me.contains(&h.owner));
            q.holds.extend(hold.filter(mine).map(preview));
        }
        let votes = self.votes().await?;
        for mut r in self.store.list_prs(true).await? {
            if r.state != PrState::Open {
                continue;
            }
            add_votes(&mut r, &votes);
            let missing = match state_of(&l.policy.levels, &r) {
                ApprovalState::Pending(missing) => missing,
                // The next pass of the merge bot decides about it.
                _ => vec![],
            };
            let mut groups = missing.iter().filter_map(Approver::group);
            let for_me = actor.is_admin() || groups.any(|g| actor.groups.contains(g));
            if for_me {
                q.waiting.push(Waiting {
                    id: r.id,
                    title: r.title,
                    head: r.head,
                    level: r.level,
                    reasons: r.reasons,
                    missing: missing.iter().map(ToString::to_string).collect(),
                    waiting_since: r.waiting_since,
                });
            }
        }
        q.drafts = self.drafts_about(actor).await?;
        for (card, _) in self.store.kv_list(ns::CONFLICT).await? {
            if self.decides_about(actor, &card).await? {
                q.conflicts.push(card);
            }
        }
        let mut quarantined = self.hidden_cards().await?;
        let merged = self.store.kv_list(ns::QUARANTINED).await?;
        quarantined.extend(merged.into_iter().map(|(k, _)| k));
        for card in quarantined {
            if self.decides_about(actor, &card).await? {
                q.quarantined.push(card);
            }
        }
        for (key, mut note) in self.store.kv_list(ns::FLAGGED).await? {
            let card = noted_card(&key);
            if !self.decides_about(actor, card).await? {
                continue;
            }
            if let Some(Value::String(reason)) = note.get_mut("reason") {
                *reason = truncate_chars(reason, PREVIEW_CHARS);
            }
            match q.flagged.len() < REPORTS_IN_QUEUE {
                true => q.flagged.push((card.to_string(), note)),
                false => q.more_flagged += 1,
            }
        }
        if !q.holds.is_empty() {
            // Such a text can be confidential. So it is on record who saw it.
            let holds: Vec<&str> = q.holds.iter().map(|h| h.id.as_str()).collect();
            self.audit(&actor.id, "read.holds", "", json!({ "holds": holds }))
                .await;
        }
        Ok(q)
    }

    /// Does this person decide about a merged card? Its owner and admins do. A
    /// text that somebody changed names no owner.
    async fn decides_about(&self, actor: &Actor, card: &str) -> Result<bool> {
        if actor.is_admin() {
            return Ok(true);
        }
        let card = self.store.get_card(&CardId::parse(card)?).await?;
        Ok(card.is_some_and(|c| Self::owner_or_admin(actor, &c.content.owner).is_ok()))
    }

    /// Read a held item before the decision about it. Of a long text of an
    /// event it gives a part.
    pub async fn get_hold(&self, actor: &Actor, id: &str, offset: usize) -> Result<Part<Hold>> {
        self.read_call(actor).await?;
        let mut hold = self.held(actor, id).await?;
        let part = Part::cut(hold.event.as_mut(), offset, None);
        self.audit(&actor.id, "read.holds", "", json!({ "holds": [id] }))
            .await;
        Ok(part.of(hold))
    }

    /// A held item that this person decides about.
    async fn held(&self, actor: &Actor, id: &str) -> Result<Hold> {
        let hold = self.store.get_hold(id).await?;
        let hold = hold.ok_or_else(|| not_held(id))?;
        Self::owner_or_admin(actor, &hold.owner)?;
        Ok(hold)
    }

    /// Decide a held item: release it into the pipeline, or discard it.
    pub async fn resolve_hold(
        &self,
        actor: &Actor,
        id: &str,
        release: bool,
        reason: &str,
    ) -> Result<String> {
        self.write_call(actor).await?;
        short("the reason", reason)?;
        let hold = self.held(actor, id).await?;
        if release && hold.event.is_none() {
            return self.release_cards(actor, &hold, reason).await;
        }
        self.note_decision(actor, &hold, release, reason).await;
        let mut result = if release {
            "released".to_string()
        } else {
            "discarded".to_string()
        };
        match (&hold.event, release) {
            (Some(event), true) => {
                let key = event.key();
                let doc = self.record_of(&key).await?;
                if doc.as_ref().is_some_and(is_processed) {
                    // Released once before, and processed since.
                    result = PROCESSED.into();
                } else {
                    // The owner cleared it: skip the confidential filter this one time.
                    self.store
                        .kv_put(
                            ns::CLEARED,
                            &key,
                            json!({ "by": actor.id, "at": self.now(), "reason": reason }),
                        )
                        .await?;
                    if !self.release_event(event, &hold).await? {
                        self.store.kv_delete(ns::CLEARED, &key).await?;
                        result = PROCESSED.into();
                    }
                }
            }
            (Some(event), false) => {
                let key = event.key();
                self.drop_held(event, DISCARDED).await?;
                let doc = self.store.get_source(&key).await?;
                let doc = doc.filter(is_carded);
                if doc.as_ref().is_some_and(|doc| doc.event.is_some()) {
                    result = TOO_LATE.into();
                } else {
                    // The note of a release that went wrong.
                    self.store.kv_delete(ns::CLEARED, &key).await?;
                }
                if let Some(doc) = doc.filter(|doc| doc.event.is_none()) {
                    let cards = cards_of(&doc).iter().map(CardId::as_str);
                    result = format!(
                        "discarded; but the event was read before, and gave {}. One of its people or an admin can take it out with `off_the_record`",
                        cards.collect::<Vec<_>>().join(", ")
                    );
                }
            }
            (None, _) => {
                // The owner can have released them before, and only the answer
                // got lost. The last word counts: with this note the merge bot
                // closes that pull request.
                let now = json!(self.now());
                self.store.kv_put(ns::TAKEN_BACK, id, now).await?;
                let mut merged = Vec::new();
                for card in &hold.cards {
                    // First the note, then the look. A merge that comes later is
                    // for the merge bot.
                    let refused = Refused::new(id, card, self.now());
                    let key = note_key(&card.id, id);
                    self.store.kv_put(ns::REFUSED, &key, json!(refused)).await?;
                    if self.came_through(&card.id, &refused).await?.is_some() {
                        self.store.kv_delete(ns::REFUSED, &key).await?;
                        merged.push(card.id.as_str());
                    }
                }
                if !merged.is_empty() {
                    result = format!(
                        "discarded; but the main branch has {} already. {TAKE_OUT}",
                        merged.join(", ")
                    );
                }
                self.note_refused(&hold).await?;
            }
        }
        if release {
            self.store.remove_hold(id).await?;
        } else {
            self.end_hold(&hold).await?;
        }
        Ok(result)
    }

    /// The card on the main branch, when it has all that its owner refused.
    async fn came_through(&self, id: &CardId, refused: &Refused) -> Result<Option<CardRecord>> {
        let there = self.unchecked.get_card(id).await?;
        Ok(there.filter(|card| refused.is_in(&card.content)))
    }

    /// The owner releases these cards. So their earlier no to the same does not
    /// count any more. What they said about another source of a card stays.
    async fn forget_refused(&self, released: &Hold) -> Result<()> {
        for (key, note) in self.store.kv_list(ns::REFUSED).await? {
            let Ok(refused) = serde_json::from_value::<Refused>(note) else {
                continue;
            };
            let same = |c: &CardContent| c.id.as_str() == noted_card(&key) && refused.is_in(c);
            if released.cards.iter().any(same) {
                self.store.kv_delete(ns::REFUSED, &key).await?;
            }
        }
        Ok(())
    }

    /// The owner of a held card said no, but it got onto the main branch after
    /// that: a person merged it by hand, or in the same moment. The answer to the
    /// owner could not tell that.
    pub(crate) async fn tell_too_late(&self) -> Result<()> {
        for (key, note) in self.store.kv_list(ns::REFUSED).await? {
            let refused = serde_json::from_value(note);
            let (Ok(id), Ok(refused)) = (CardId::parse(noted_card(&key)), refused) else {
                continue;
            };
            let Some(card) = self.came_through(&id, &refused).await? else {
                continue;
            };
            self.notifier
                .notify(Notice {
                    kind: "discard_too_late".into(),
                    to: card.content.owner,
                    title: format!(
                        "The held card {id} was discarded, but it was merged. {TAKE_OUT}"
                    ),
                    detail: json!({ "hold": refused.hold, "card": id }),
                })
                .await;
            self.store.kv_delete(ns::REFUSED, &key).await?;
        }
        Ok(())
    }

    /// Release cards that did not get through their review. The owner vouches
    /// for them, and the change is marked: people who said no decide again, or
    /// the rules pick a higher level.
    async fn release_cards(&self, actor: &Actor, hold: &Hold, reason: &str) -> Result<String> {
        let id = &hold.id;
        // A discard before this one that stopped half way. It leaves the note
        // first, and takes the held item away after that.
        let taken_back = self.store.kv_get(ns::TAKEN_BACK, id).await?;
        // The description of a pull request tells it.
        self.check_words("the reason", reason).await?;
        self.still_held(hold).await?;
        self.note_decision(actor, hold, true, reason).await;
        let l = self.newest_main().await?;
        let mut ops = Vec::new();
        let mut texts = Vec::new();
        let mut sources = hold.sources.clone();
        for held in &hold.cards {
            // Its events can have come again since. Then the card is on the main
            // branch, and it keeps what it has there.
            let merged = self.unchecked.get_card(&held.id).await?;
            let mut content = held.clone();
            if let Some(merged) = merged.as_ref().filter(|m| !is_changed(m)) {
                sources.retain(|key| !merged.content.source_keys().any(|k| k == key));
                content.links.extend(merged.content.links.clone());
                content.people.extend(merged.content.people.clone());
                content = content.normalized()?;
            }
            let embedding = self.vector_of(&content).await?;
            let version = CardVersion::staged(content, embedding, self.now());
            let hash = version.hash.clone();
            let (node, pointer) = match merged {
                Some(m) if m.pointer.hash == hash => continue,
                Some(m) => {
                    // Only the text of a merged card is held, not its state.
                    let mut pointer = Pointer { hash, ..m.pointer };
                    // But that text can say that a proposal is decided.
                    if !self.is_undecided(held).await? {
                        pointer.decide();
                    }
                    (m.node, pointer)
                }
                None => {
                    let mut pointer = Pointer::new(held.id.clone(), hash, CardStatus::Active);
                    if self.is_undecided(held).await? {
                        pointer.review_by = Some(self.review_day(self.now()));
                        pointer.set_usual_status();
                    }
                    (self.place(&l.tree, &held.search_text()).await?, pointer)
                }
            };
            ops.push(Op::PutCard { node, pointer });
            self.store.put_version(version.clone()).await?;
            texts.push(version);
        }
        let staged: Vec<_> = texts.iter().map(|v| v.hash.clone()).collect();
        let (mark, why) = match &hold.level {
            Some(level) => (format!("{REFUSED}{level}"), "that people refused"),
            None => ("unverified".to_string(), "held as not verified"),
        };
        let mut flags = BTreeSet::from([mark, format!("{RELEASES}{id}")]);
        if hold.order_read || hold.detail.contains(ORDER) {
            let read = hold.cards.iter().map(|c| format!("{ORDER_READ}{}", c.id));
            flags.extend(read);
        }
        flags.extend(hold.joins.then(|| JOINS.to_string()));
        let title = format!("Release {} {why}", counted(hold.cards.len(), "card"));
        let about = format!(
            "Released by {}: {}\n\nHeld because: {}",
            code(&actor.id),
            code(reason),
            code(&hold.detail)
        );
        // The models needed some time. Somebody can have said no since, and the
        // last word counts.
        let mut held = Err(not_held(id));
        if self.store.kv_get(ns::TAKEN_BACK, id).await? == taken_back {
            if taken_back.is_some() {
                self.store.kv_delete(ns::TAKEN_BACK, id).await?;
            }
            self.forget_refused(hold).await?;
            held = self.still_held(hold).await;
        }
        if let Err(e) = held {
            self.discard(&staged, None).await?;
            return Err(e);
        }
        self.forget_gone(hold).await?;
        let result = if ops.is_empty() {
            "released; the main branch has these cards already".into()
        } else {
            let pr = self
                .open_change(
                    &l,
                    PrKind::Admin,
                    Some(&hold.team),
                    Some(&actor.id),
                    title,
                    about,
                    ops,
                    staged,
                    sources,
                    &format!("release:{id}"),
                    flags,
                )
                .await?;
            for text in texts {
                // At this moment the card can leave the pull request that it was
                // in, and that one deletes the same text.
                let hash = text.hash.clone();
                self.store.put_version(text).await?;
                self.store.set_version_pr(&hash, Some(&pr.id)).await?;
            }
            self.move_sources(None, &pr).await?;
            format!("released as pull request {}", pr.id)
        };
        self.store.remove_hold(id).await?;
        Ok(result)
    }

    /// Do these cards still wait, as they were read? Somebody else can have
    /// decided about them since. A card that was deleted does not come back.
    async fn still_held(&self, hold: &Hold) -> Result<()> {
        let cards: Vec<CardId> = hold.cards.iter().map(|c| c.id.clone()).collect();
        let deleted = self.store.deleted_cards(&cards).await?;
        if !deleted.is_empty() {
            self.drop_held_cards(&deleted.iter().collect(), None)
                .await?;
        }
        match self.store.get_hold(&hold.id).await? {
            None => Err(not_held(&hold.id)),
            Some(now) if now != *hold => Err(Error::Conflict(format!(
                "hold {} changed in the meantime. Read it again before you decide",
                hold.id
            ))),
            Some(_) => Ok(()),
        }
    }

    async fn note_decision(&self, actor: &Actor, hold: &Hold, release: bool, reason: &str) {
        self.audit(
            &actor.id,
            "admin.resolve_hold",
            &hold.id,
            json!({ "release": release, "reason": reason, "hold_reason": hold.reason }),
        )
        .await;
    }

    /// Record that a held event is dropped. False when it was processed since.
    pub(crate) async fn drop_held(&self, event: &Event, reason: &str) -> Result<bool> {
        let (key, at) = (event.key(), self.now());
        let there = self.given_before(event, None, &BTreeSet::new()).await?;
        self.change_record(&key, |before| {
            // A stop can have come between the held item and the new record of
            // the event. Then this is the one of an earlier reading.
            let old = before.as_ref().is_some_and(|(_, again)| *again);
            let before = before.map(|(doc, _)| doc);
            let held = |d: &SourceDoc| matches!(d.outcome, SourceOutcome::Held { .. });
            let held = old || before.as_ref().is_none_or(held);
            let cards: Vec<CardId> = match &before {
                Some(doc) if !old => cards_of(doc).to_vec(),
                _ => there.iter().cloned().collect(),
            };
            let outcome = if cards.is_empty() {
                SourceOutcome::Dropped {
                    reason: reason.into(),
                }
            } else {
                // They came from an earlier look at the event. They stay.
                SourceOutcome::Carded { cards, pr: None }
            };
            held.then(|| SourceDoc {
                key: key.clone(),
                content_hash: String::new(),
                event: None,
                outcome,
                at,
            })
        })
        .await
    }

    /// Approve or reject a pull request as a member of a group that its
    /// level names. Only needed where an organization added human approvers.
    /// The vote is for the newest commit, whatever the person has read.
    pub async fn approve_change(
        &self,
        actor: &Actor,
        pr: &str,
        approve: bool,
        reason: &str,
    ) -> Result<()> {
        let voted = self.approve_commit(actor, pr, None, approve, reason);
        voted.await.map(|_| ())
    }

    /// Like [`Self::approve_change`], for the commit that the person has read
    /// (`head` of [`Self::get_change`]). When others came after it, the vote is
    /// refused. Gives the commit that the vote counts for.
    pub async fn approve_commit(
        &self,
        actor: &Actor,
        pr: &str,
        head: Option<&str>,
        approve: bool,
        reason: &str,
    ) -> Result<String> {
        self.write_call(actor).await?;
        let record = self
            .store
            .get_pr(pr)
            .await?
            .ok_or_else(|| Error::not_found(format!("pull request {pr}")))?;
        not_open(&record).map_or(Ok(()), Err)?;
        if !is_described(&record) {
            return Err(Error::Conflict(format!(
                "pull request {pr} has new commits, and its description does not tell about them yet. Read it again in a minute"
            )));
        }
        // After an older commit the merge bot itself only took something out.
        let read =
            |head: &str| head == record.head || record.earlier_heads.iter().any(|h| h == head);
        if head.is_some_and(|head| !read(head)) {
            return Err(Error::Conflict(format!(
                "pull request {pr} has new commits that you did not read; the newest one is {}. Read the change again, and vote with its new head",
                record.head
            )));
        }
        // A rebuild that stopped in the middle did not give it its level yet.
        let old = self.rebuilt_from(&record).await?;
        let level = old.map_or_else(|| record.level.clone(), |old| old.level);
        let l = self.with_policy().await?;
        let slots: Vec<Approver> = l
            .policy
            .levels
            .spec(&level)
            .approve
            .iter()
            .filter(|a| matches!(a, Approver::Human(g) if actor.groups.contains(g)))
            .cloned()
            .collect();
        if slots.is_empty() {
            return Err(Error::Denied(format!(
                "pull request {pr} at level {level} does not wait for a group you are in"
            )));
        }
        self.check_words("the reason", reason).await?;
        let reviews = slots.into_iter().map(|approver| Review {
            approver,
            by: actor.id.clone(),
            approve,
            reason: reason.to_string(),
            prompt_version: None,
            at: self.now(),
            level: Some(level.clone()),
        });
        let reviews: Vec<Review> = reviews.collect();
        self.audit(
            &actor.id,
            "admin.approve",
            pr,
            json!({ "approve": approve, "reason": reason, "level": level, "head": record.head }),
        )
        .await;
        for review in &reviews {
            self.put_vote(&record, review.clone()).await?;
        }
        // The pull request can have ended since it was read above, with this
        // vote or without it.
        if let Some(now) = self.store.get_pr(pr).await?
            && let Some(ended) = not_open(&now)
            && !reviews.iter().all(|r| now.reviews.contains(r))
        {
            self.forget_votes(&now).await?;
            return Err(ended);
        }
        Ok(record.head)
    }

    /// Read a policy file. Who writes a new text starts from this one.
    pub async fn get_policy(&self, actor: &Actor, name: &str) -> Result<PolicyFile> {
        actor.require(Scope::Admin)?;
        let built_in = default_file(name)
            .ok_or_else(|| Error::invalid(format!("there is no policy file {name:?}")))?;
        self.refresh().await?;
        let text = self.policy_text(&self.loaded().head, name).await?;
        Ok(PolicyFile {
            name: name.to_string(),
            built_in: text.is_none(),
            yaml: text.unwrap_or_else(|| built_in.to_string()),
        })
    }

    async fn policy_text(&self, head: &str, name: &str) -> Result<Option<String>> {
        let bytes = self.forge.read(head, &config_file(name)).await?;
        Ok(bytes.map(|b| String::from_utf8_lossy(&b).into_owned()))
    }

    /// Propose new text for a policy file. Gives the pull request id.
    pub async fn propose_config(
        &self,
        actor: &Actor,
        name: &str,
        yaml: &str,
        reason: &str,
    ) -> Result<String> {
        actor.require(Scope::Admin)?;
        Policy::validate_file(name, yaml)?;
        let l = self.newest_main().await?;
        let old = self.policy_text(&l.head, name).await?.unwrap_or_default();
        if old == yaml {
            return Err(Error::invalid(
                "the new text is the same as the current text",
            ));
        }
        self.check_words("the reason", reason).await?;
        if has_credential(&l, name, yaml) {
            return Err(Error::invalid(format!("the text {NO_CREDENTIALS}")));
        }
        let diff = line_diff(&old, yaml);
        // The filters name the topics that they look for.
        if name != "filters" {
            let new: Vec<&str> = diff.lines().filter_map(|l| l.strip_prefix("+ ")).collect();
            self.check_text("the text", &new.join("\n")).await?;
        }
        self.audit(
            &actor.id,
            "admin.propose_config",
            name,
            json!({ "reason": reason }),
        )
        .await;
        let title = format!("Change the policy file `{name}`");
        let body = format!("Proposed by {}: {}", code(&actor.id), code(reason));
        let ops = vec![Op::PutConfig {
            name: name.to_string(),
            content: yaml.to_string(),
        }];
        let seed = format!("config:{name}:{}", sha256_hex(yaml.as_bytes()));
        let pr = self
            .open_change(
                &l,
                PrKind::Admin,
                None,
                Some(&actor.id),
                title,
                body,
                ops,
                vec![],
                vec![],
                &seed,
                BTreeSet::new(),
            )
            .await?;
        Ok(pr.id)
    }

    /// Propose changes to tree nodes (for example the fixed top levels).
    pub async fn propose_nodes(
        &self,
        actor: &Actor,
        put: Vec<NodeMeta>,
        remove: Vec<NodeId>,
        reason: &str,
    ) -> Result<String> {
        actor.require(Scope::Admin)?;
        if put.is_empty() && remove.is_empty() {
            return Err(Error::invalid("nothing to change"));
        }
        self.check_words("the reason", reason).await?;
        let l = self.newest_main().await?;
        let mut ops = Vec::new();
        let mut nodes = Vec::new();
        for node in put {
            let node = node.normalized(l.policy.settings.tree.summary_max_tokens)?;
            let old: Vec<&str> = l
                .tree
                .get(&node.id)
                .iter()
                .flat_map(|n| n.words())
                .collect();
            let new: Vec<&str> = node.words().filter(|w| !old.contains(w)).collect();
            self.check_text(&format!("node {}", node.id), &new.join("\n"))
                .await?;
            nodes.push(node.id.clone());
            ops.push(Op::PutNode { node });
        }
        self.audit(
            &actor.id,
            "admin.propose_nodes",
            "",
            json!({ "put": nodes, "remove": remove, "reason": reason }),
        )
        .await;
        ops.extend(remove.into_iter().map(|id| Op::RemoveNode { id }));
        let title = format!("Change {} tree nodes", ops.len());
        let body = format!("Proposed by {}: {}", code(&actor.id), code(reason));
        let seed = format!("nodes:{}", sha256_hex(serde_json::to_vec(&ops)?));
        let pr = self
            .open_change(
                &l,
                PrKind::Admin,
                None,
                Some(&actor.id),
                title,
                body,
                ops,
                vec![],
                vec![],
                &seed,
                BTreeSet::new(),
            )
            .await?;
        Ok(pr.id)
    }

    /// Ask for the deletion of a card (for example for a privacy request).
    /// The text is removed from the content store when the pull request merges.
    /// Duplicates that were merged into the card go with it.
    pub async fn request_deletion(
        &self,
        actor: &Actor,
        card: &CardId,
        reason: &str,
    ) -> Result<String> {
        self.write_call(actor).await?;
        let l = self.newest_main().await?;
        // Who asks needs the right for the card that goes.
        let kept = self.kept_card(card).await?.map(|c| c.pointer.id);
        let card = kept.as_ref().unwrap_or(card);
        match self.store.get_card(card).await? {
            Some(c) => {
                let owner = &c.content.owner;
                if !self.participants(&c.content).await?.contains(&actor.id)
                    && Self::owner_or_admin(actor, owner).is_err()
                {
                    return Err(Error::Denied(format!(
                        "only the people of this decision, its owner ({owner}) and the admins can ask for its deletion. A person who confirmed it, or said the same somewhere else, can take that back with `off_the_record`"
                    )));
                }
            }
            // Nobody gets a right from a text that somebody changed.
            None if actor.is_admin() && self.unchecked.get_card(card).await?.is_some() => {}
            None => return Err(self.no_card(card).await),
        }
        self.check_words("the reason", reason).await?;
        self.audit(
            &actor.id,
            "admin.request_deletion",
            card.as_str(),
            json!({ "reason": reason }),
        )
        .await;
        let title = format!("Delete card `{card}`");
        let about = format!(
            "Deletion asked for by {}: {}\n\nWhen this merges, the content store deletes all text of the card. Git keeps only its id.",
            code(&actor.id),
            code(reason)
        );
        let mark = format!("{DELETES}{card}");
        let pr = self
            .open_change(
                &l,
                PrKind::Admin,
                None,
                Some(&actor.id),
                title,
                about,
                self.plan_deletion(card).await?.ops,
                vec![],
                vec![],
                &mark,
                BTreeSet::from([mark.clone()]),
            )
            .await?;
        Ok(pr.id)
    }

    /// Hide a card at once and open the pull request that quarantines it.
    /// `None`: that did not work yet, for example because the forge is away.
    /// The card is hidden, and the merge bot opens the pull request later.
    pub async fn quarantine(
        &self,
        actor: &Actor,
        card: &CardId,
        reason: &str,
    ) -> Result<Option<String>> {
        if !actor.scopes.contains(&Scope::Emergency) {
            actor.require(Scope::Admin)?;
        }
        let record = self
            .unchecked
            .get_card(card)
            .await?
            .ok_or_else(|| Error::not_found(format!("card {card}")))?;
        if record.pointer.status == CardStatus::Quarantined {
            return Err(Error::invalid("the card is in quarantine already"));
        }
        self.audit(
            &actor.id,
            "admin.quarantine",
            card.as_str(),
            json!({ "reason": reason }),
        )
        .await;
        let new = Quarantine {
            by: Some(actor.id.clone()),
            why: reason.to_string(),
            team: None,
            at: self.now(),
            pr: None,
        };
        self.start_quarantine(card, new).await
    }

    /// The owner checked a quarantined card and it is good: open the pull
    /// request that shows it again. `None`: the quarantine was not merged yet,
    /// so the card is shown again at once.
    pub async fn release_quarantine(
        &self,
        actor: &Actor,
        card: &CardId,
        reason: &str,
    ) -> Result<Option<String>> {
        self.write_call(actor).await?;
        let Some(record) = self.store.get_card(card).await? else {
            return Err(self.no_card(card).await);
        };
        Self::owner_or_admin(actor, &record.content.owner)?;
        self.check_words("the reason", reason).await?;
        self.end_quarantine(record, &actor.id, reason).await
    }

    /// The emergency stop. Acts at once. `scope` is `ingest`, `merge` or `all`.
    pub async fn emergency_stop(
        &self,
        actor: &Actor,
        scope: &str,
        on: bool,
        reason: &str,
    ) -> Result<()> {
        actor.require(Scope::Emergency)?;
        let names: &[&str] = match scope {
            "ingest" => &["stop.ingest"],
            "merge" => &["stop.merge"],
            "all" => &["stop.ingest", "stop.merge"],
            other => {
                return Err(Error::invalid(format!(
                    "unknown scope {other:?}: use ingest, merge or all"
                )));
            }
        };
        self.audit(
            &actor.id,
            "admin.emergency_stop",
            scope,
            json!({ "on": on, "reason": reason }),
        )
        .await;
        for name in names {
            self.store.kv_put(ns::FLAGS, name, json!(on)).await?;
        }
        self.notifier
            .notify(Notice {
                kind: "emergency_stop".into(),
                to: "admin".into(),
                title: format!(
                    "Emergency stop for `{scope}` is {} ({reason})",
                    if on { "ON" } else { "off" }
                ),
                detail: json!({ "by": actor.id, "scope": scope, "on": on }),
            })
            .await;
        Ok(())
    }

    /// Report a problem with a card. It shows up in the review queue of its
    /// owner. A card that is not merged yet leaves its pull request then, when
    /// the report is from a person in it, and waits for its owner. True for
    /// such a draft.
    pub async fn flag_card(&self, actor: &Actor, card: &CardId, reason: &str) -> Result<bool> {
        self.write_call(actor).await?;
        short("the reason", reason)?;
        let merged = self.store.get_card(card).await?.map(|c| c.content);
        let is_draft = merged.is_none();
        let text = match merged {
            Some(text) => text,
            None => {
                let Some(draft) = self.draft_of(actor, card).await? else {
                    return Err(self.no_card(card).await);
                };
                // The merge bot says in the forge why the card left.
                self.check_words("the reason", reason).await?;
                draft
            }
        };
        self.audit(
            &actor.id,
            "write.flag",
            card.as_str(),
            json!({ "reason": reason }),
        )
        .await;
        self.store
            .kv_put(
                ns::FLAGGED,
                &note_key(card, &actor.id),
                json!({ "by": actor.id, "reason": reason, "at": self.now() }),
            )
            .await?;
        self.notifier
            .notify(Notice {
                kind: "flagged".into(),
                to: text.owner,
                title: format!("{} reported a problem with card {card}", actor.id),
                detail: json!({ "card": card, "reason": reason }),
            })
            .await;
        Ok(is_draft)
    }

    /// What people reported about a card.
    pub(crate) async fn reports_about(&self, card: &CardId) -> Result<Vec<(String, Value)>> {
        let mut reports = self.store.kv_list(ns::FLAGGED).await?;
        reports.retain(|(key, _)| noted_card(key) == card.as_str());
        Ok(reports)
    }

    /// Forget what people reported about a card.
    pub(crate) async fn forget_reports(&self, card: &CardId) -> Result<()> {
        for (key, _) in self.reports_about(card).await? {
            self.store.kv_delete(ns::FLAGGED, &key).await?;
        }
        Ok(())
    }

    /// Clear all reports about a card after they were handled.
    pub async fn clear_flag(&self, actor: &Actor, card: &CardId) -> Result<()> {
        self.write_call(actor).await?;
        if !actor.is_admin() {
            let Some(merged) = self.store.get_card(card).await? else {
                return Err(self.no_card(card).await);
            };
            Self::owner_or_admin(actor, &merged.content.owner)?;
        }
        self.audit(&actor.id, "admin.clear_flag", card.as_str(), json!({}))
            .await;
        self.forget_reports(card).await
    }

    /// Everyone who can read the forge can read what a tool writes there. So
    /// the words of a person go through the filters first, like an event.
    pub(crate) async fn check_words(&self, what: &str, text: &str) -> Result<()> {
        short(what, text)?;
        self.check_text(what, text).await
    }

    /// The same for a text that can be long, such as a policy file.
    async fn check_text(&self, what: &str, text: &str) -> Result<()> {
        let to_do = match self.unfit(&self.loaded(), text).await? {
            None => return Ok(()),
            Some((HoldReason::Secret, _)) => {
                "looks like it holds a credential. Write it again without the credential, and replace the credential if it is real".to_string()
            }
            Some((_, detail)) => {
                format!("looks confidential ({detail}). Write it again without the confidential part")
            }
        };
        Err(Error::invalid(format!(
            "everyone who can read the pull requests would see this, and {what} {to_do}"
        )))
    }

    /// The people who were part of what a card says. Somebody who confirmed
    /// it, or who said the same somewhere else, is on the card too, but was
    /// not there.
    async fn participants(&self, card: &CardContent) -> Result<BTreeSet<String>> {
        let mut later = BTreeSet::new();
        for key in card.source_keys() {
            let doc = self.store.get_source(key).await?;
            let Some(event) = doc.and_then(|d| d.event) else {
                continue;
            };
            if card.is_from(key) {
                return Ok(people_in(&event));
            }
            later.extend(people_in(&event));
        }
        // The event that gave the text is not on record. Its people are those
        // whom nothing else explains.
        let confirmed = card.links.iter().filter(|l| l.kind == "confirmed-by");
        later.extend(confirmed.map(|l| l.target.clone()));
        let people = card.people.iter().filter(|p| !later.contains(*p));
        Ok(people.cloned().collect())
    }

    /// Add a comment to a pull request.
    pub async fn comment(&self, actor: &Actor, pr: &str, text: &str) -> Result<()> {
        self.write_call(actor).await?;
        if self.store.get_pr(pr).await?.is_none() {
            return Err(Error::not_found(format!("pull request {pr}")));
        }
        self.check_words("the comment", text).await?;
        // The service account writes for all people. So every line of the text
        // has a mark, and only the first line can name a person.
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        let quoted: Vec<String> = text.lines().map(|line| format!("> {line}")).collect();
        let text = format!("{} wrote:\n\n{}", code(&actor.id), quoted.join("\n"));
        self.audit(&actor.id, "write.comment", pr, json!({})).await;
        self.forge.comment(pr, &text).await
    }

    /// Read a pull request record.
    pub async fn get_change(&self, actor: &Actor, pr: &str) -> Result<PrRecord> {
        self.read_call(actor).await?;
        let mut record = self
            .store
            .get_pr(pr)
            .await?
            .ok_or_else(|| Error::not_found(format!("pull request {pr}")))?;
        add_votes(&mut record, &self.votes().await?);
        self.audit(&actor.id, "read.get_change", pr, json!({}))
            .await;
        Ok(record)
    }

    /// Read the audit log.
    pub async fn audit_log(&self, actor: &Actor, query: &AuditQuery) -> Result<Vec<AuditEntry>> {
        actor.require(Scope::Admin)?;
        let entries = self.store.audit_query(query).await?;
        self.audit(&actor.id, "read.audit_log", "", json!(query))
            .await;
        Ok(entries)
    }

    /// The state of the system.
    pub async fn health(&self, actor: &Actor) -> Result<Health> {
        let mut health = self.numbers(actor).await?;
        let errors = AuditQuery {
            action: Some("error.".into()),
            limit: Some(10),
            ..Default::default()
        };
        health.recent_errors = self.store.audit_query(&errors).await?;
        Ok(health)
    }

    /// The same without the newest errors. Metrics are read every few seconds.
    pub async fn numbers(&self, actor: &Actor) -> Result<Health> {
        actor.require(Scope::Admin)?;
        let l = self.loaded();
        let mut open_prs: BTreeMap<String, usize> = BTreeMap::new();
        for r in self.store.list_prs(true).await? {
            if r.state == PrState::Open {
                *open_prs.entry(r.level).or_default() += 1;
            }
        }
        let mut flags = Vec::new();
        for (k, v) in self.store.kv_list(ns::FLAGS).await? {
            if v == Value::Bool(true) {
                flags.push(k);
            }
        }
        let mut warnings = Vec::new();
        if let Some(e) = &l.policy_error {
            let effect = if l.has_policy {
                "this process keeps the last good policy, but one that starts now reads no events and merges nothing"
            } else {
                "this process reads no events and merges nothing. Somebody must merge the repair in the forge"
            };
            warnings.push(format!(
                "the policy on the main branch is broken ({e}): {effect}"
            ));
        }
        for name in l.policy.levels.ai_reviewers() {
            if !self.models.reviewers.contains_key(&name) {
                warnings.push(format!("the levels name the reviewer ai:{name}, but it is not configured: changes at its level cannot merge"));
            }
        }
        for level in l.policy.levels.order() {
            let ais: Vec<&String> = l
                .policy
                .levels
                .spec(level)
                .approve
                .iter()
                .filter_map(|a| {
                    if let Approver::Ai(n) = a {
                        Some(n)
                    } else {
                        None
                    }
                })
                .collect();
            let models: BTreeSet<String> = ais
                .iter()
                .filter_map(|n| self.models.reviewers.get(*n))
                .map(|r| r.writer.id())
                .collect();
            if ais.len() > 1 && models.len() < ais.len() {
                warnings.push(format!("level {level} names {} AI reviewers, but they are only {} different models: the extra reviews add no independent check", ais.len(), models.len()));
            }
        }
        if !self.models.decider.semantic() {
            warnings.push("the decision model is the offline baseline: it reads word overlap, not meaning. Use a real model for real work".into());
        }
        if !self.models.confidential.semantic() {
            warnings.push("the confidential filter has no real model: it uses only keywords and credential patterns".into());
        }
        let stand_in = |id: String| id.starts_with("baseline/");
        let mut slots: Vec<String> = Vec::new();
        if stand_in(self.models.writer.id()) {
            slots.push("writer".into());
        }
        if stand_in(self.models.embedder.id()) {
            slots.push("embedder".into());
        }
        for (name, r) in &self.models.reviewers {
            if stand_in(r.writer.id()) {
                slots.push(format!("reviewer {name}"));
            }
        }
        // It hides cards that do not have the words of their source.
        let auditor = self.models.auditor.as_ref();
        if auditor.is_some_and(|a| stand_in(a.writer.id())) {
            slots.push("auditor".into());
        }
        if !slots.is_empty() {
            warnings.push(format!("these model slots use an offline stand-in that compares words: {}. Use real models for real work", slots.join(", ")));
        }
        if self.models.auditor.is_none() {
            warnings.push(
                "no auditor model is configured: the sample audit of AI merges is off".into(),
            );
        }
        // Without an answer there is no warning: other parts say that the
        // forge is away.
        let public = tokio::time::timeout(FORGE_LOOK, self.forge.is_public()).await;
        if let Ok(Ok(Some(true))) = public {
            warnings.push(PUBLIC_REPOSITORY.into());
        }
        let mut connectors: BTreeMap<String, Value> = l
            .policy
            .connectors
            .connectors
            .iter()
            .map(|c| {
                let state = json!({ "state": "waiting", "version": c.version });
                (c.name.clone(), state)
            })
            .collect();
        connectors.extend(self.store.kv_list(CONNECTOR_STATE).await?);
        let failing = self.store.kv_list(ns::FAILURES).await?.len();
        if failing > 0 {
            warnings.push(format!("events that failed and wait for another try: {failing}. See the entries error.pipeline.event in the audit log"));
        }
        let without = self.store.count_without_vector().await?;
        if without > 0 {
            warnings.push(format!("texts without a search vector: {without}. The pipeline makes the vectors before it reads new events. Until then, the search finds these texts by words only, and pull requests with new cards wait"));
        }
        let unread = self.store.count_zero_vectors().await?;
        if unread > 0 {
            warnings.push(format!("texts that the embedding model does not read, or that somebody changed in the database: {unread}. No search by meaning finds them. The entries error.embed and error.changed_content in the audit log say why. Often a text is too long: set max_input_chars or timeout_secs of the embedder in the config, and run yggd job reembed"));
        }
        let changed = self.changed_cards().await?;
        if !changed.is_empty() {
            let cards: Vec<&str> = changed.iter().map(CardId::as_str).collect();
            warnings.push(format!("the text of these cards does not fit its hash: {}. Somebody changed it in the database, and nobody can read these cards now. Restore the text from a backup, or delete the cards with request_deletion", cards.join(", ")));
        }
        if !l.lost.is_empty() {
            let nodes = l
                .lost
                .iter()
                .map(|(id, parent)| format!("{id} (in {parent})"));
            let nodes: Vec<String> = nodes.collect();
            warnings.push(format!("these nodes are in a node that does not exist, or in one of their own nodes: {}. They count as top-level nodes until somebody writes another parent into their files in the forge", nodes.join(", ")));
        }
        let gone = self.gone_with_cards().await?;
        if !gone.is_empty() {
            let nodes = gone.iter().map(|(id, top)| format!("{id} (in {top})"));
            let nodes: Vec<String> = nodes.collect();
            warnings.push(format!("these nodes are gone from the main branch, but they still have cards: {}. Upkeep opens a pull request that brings them back. Changes of these cards wait until it is merged", nodes.join(", ")));
        }
        let astray = self.astray_for_people().await?;
        if !astray.is_empty() {
            let files = astray.iter().map(|(path, place)| match place.as_str() {
                "" => format!("{path} (there is no such node)"),
                place => format!("{path} (it belongs to {place})"),
            });
            let files: Vec<String> = files.collect();
            warnings.push(format!("these files of the main branch are in the wrong folder, so changes of their cards wait: {}. Move them in the forge", files.join(", ")));
        }
        warnings.extend(self.notifier.problem());
        Ok(Health {
            head: l.head.clone(),
            cards: self.store.card_count().await?,
            nodes: l.tree.len(),
            queue_depth: self.queue.depth().await?,
            open_prs,
            holds: self.store.hold_ids(None).await?.len(),
            flags,
            usage: self.models.usage(),
            warnings,
            stats: self.store.kv_list(ns::STATS).await?.into_iter().collect(),
            connectors,
            recent_errors: vec![],
        })
    }
}
