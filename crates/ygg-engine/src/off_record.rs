//! Off the record: a person takes an event that they were part of (a meeting,
//! a thread) out of the memory. They can ask before it arrives, while it is
//! processed, and after its cards are merged.
//!
//! The text of the event and what is held go at once. The merge bot does the
//! rest, because only the merge bot changes open pull requests: cards leave an
//! open pull request, and merged cards get a pull request that removes them. A
//! card that other events support too stays, without this event.
//!
//! The request, the pipeline and the merge bot do not wait for each other.
//! Each one first writes what it does and then looks at what the others wrote,
//! so one of them always sees the other.

use crate::actor::Actor;
use crate::again::{TRIES, Undecided, changes};
use crate::checked::is_changed;
use crate::engine::{Engine, Loaded, ns};
use crate::review::{Leave, Loaded2, OUTDATED, cut, follow, forget_reasons};
use chrono::Duration;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::slice;
use ygg_core::card::{CardContent, CardRecord, CardVersion, EXPIRED, Pointer};
use ygg_core::event::{Event, HintAction, Link};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::ports::{Notice, PrKind, PrRecord, PrState, SourceDoc, SourceOutcome};
use ygg_core::repo::{Op, PrDiff};
use ygg_core::text::counted;
use ygg_core::{Error, Result};

/// Why nothing of an event is on record.
const OFF_THE_RECORD: &str = "off the record";
/// The mark of the pull request that takes an event out of merged cards. The
/// key of the event follows.
const REMOVES: &str = "off-the-record:";
/// The mark of the pull request for a deletion request. The id of the card
/// follows.
pub(crate) const DELETES: &str = "deletes:";
/// The note of a card that the sweep merged into an older one.
pub(crate) const MERGED_DUPLICATE: &str = "merged-duplicate";
/// The note of a card that went because its event is off the record.
pub(crate) const REMOVED: &str = "off-the-record";

/// The event that this pull request takes out of merged cards.
fn removes(record: &PrRecord) -> Option<&str> {
    record.flags.iter().find_map(|f| f.strip_prefix(REMOVES))
}

/// The card that this pull request deletes on request.
fn deletes(record: &PrRecord) -> Option<CardId> {
    let id = record.flags.iter().find_map(|f| f.strip_prefix(DELETES))?;
    CardId::parse(id).ok()
}

/// What a pull request that takes text away must change on the main branch,
/// and the new texts that it stages for that.
#[derive(Default)]
pub(crate) struct Cleaning {
    pub ops: Vec<Op>,
    pub staged: Vec<ContentHash>,
}

/// What the merge bot must still take out. It works on this until no card has
/// anything from the event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Removal {
    /// Who asked for it.
    by: String,
    /// The link that this event gave to its cards.
    mark: Link,
    /// Other links and the people that came with it.
    #[serde(default)]
    links: BTreeSet<Link>,
    #[serde(default)]
    people: BTreeSet<String>,
    /// Cards that have something from it, as far as they are known.
    #[serde(default)]
    cards: BTreeSet<CardId>,
    /// The card that this event confirms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    about: Option<CardId>,
    /// The pull request for the merged cards was refused. They stay until a
    /// person asks again.
    #[serde(default)]
    refused: bool,
}

impl Removal {
    fn new(key: &str, by: &str) -> Self {
        Self {
            by: by.to_string(),
            mark: Link::source(key),
            links: BTreeSet::new(),
            people: BTreeSet::new(),
            cards: BTreeSet::new(),
            about: None,
            refused: false,
        }
    }

    /// Remember what the event gave to its cards, before its text goes.
    fn learn(&mut self, event: &Event) {
        self.links.extend(event.links.iter().cloned());
        self.people.extend(people_in(event));
        self.mark = mark_of(event);
        if self.mark.kind != "source" {
            self.about = event.hints.as_ref().and_then(|h| h.card.clone());
        }
    }

    /// Two notes about the same event become one.
    fn join(&mut self, other: Self) {
        if other.mark.kind != "source" {
            self.mark = other.mark;
        }
        self.links.extend(other.links);
        self.people.extend(other.people);
        self.cards.extend(other.cards);
        self.about = self.about.take().or(other.about);
    }

    /// The cards that can have something from this event, when it was in this
    /// pull request.
    fn may_be_in(&self, record: &PrRecord) -> Vec<CardId> {
        if self.mark.kind != "source" {
            // The mark names only the person. The event says which card it is.
            return self.about.iter().cloned().collect();
        }
        let cards = record.ops.iter().filter_map(|op| match op {
            Op::PutCard { pointer, .. } => Some(pointer.id.clone()),
            _ => None,
        });
        cards.collect()
    }

    fn is_in(&self, card: &CardContent) -> bool {
        card.links.contains(&self.mark)
    }

    /// Must this event leave a text that is not merged? The mark of a
    /// confirmation names only the person, who can have confirmed others too.
    fn concerns(&self, card: &CardContent) -> bool {
        let other = |about: &CardId| *about != card.id && !self.cards.contains(&card.id);
        self.is_in(card) && !self.about.as_ref().is_some_and(other)
    }

    /// Does a merged card have something from this event? A text that somebody
    /// changed in the database does not say it. Then the record of the event
    /// counts.
    fn is_in_merged(&self, card: &CardRecord) -> bool {
        self.is_in(&card.content) || (is_changed(card) && self.cards.contains(&card.pointer.id))
    }
}

/// Forget what a finished pull request tells about an event: who sent it, and
/// what the reviewers said. True when there was something.
pub(crate) fn forget_event(record: &mut PrRecord) -> bool {
    let author = record.kind == PrKind::Ingest && record.author.take().is_some();
    forget_reasons(record) || author
}

fn asked_by(key: &str, person: &str) -> String {
    format!("{key}\n{person}")
}

/// The link that an event gives to its cards.
pub(crate) fn mark_of(event: &Event) -> Link {
    let hints = event.hints.as_ref();
    match &event.submitted_by {
        // A confirmation is not a source of its card.
        Some(who) if hints.is_some_and(|h| h.action == HintAction::Confirm) => {
            Link::new("confirmed-by", who)
        }
        _ => Link::source(&event.key()),
    }
}

/// Does this card name the event as what it comes from, or who confirmed it?
pub(crate) fn names_event(card: &CardContent, doc: &SourceDoc) -> bool {
    match &doc.event {
        Some(event) => card.links.contains(&mark_of(event)),
        // Its text is gone, so nothing tells if it was a confirmation.
        None => {
            card.source_keys().any(|key| key == doc.key)
                || card.links.iter().any(|l| l.kind == "confirmed-by")
        }
    }
}

pub(crate) fn people_in(event: &Event) -> BTreeSet<String> {
    event
        .people
        .iter()
        .chain(&event.submitted_by)
        .cloned()
        .collect()
}

impl Engine {
    /// Take an event off the record. Its people and the admins can do this,
    /// also before the event arrives. Gives a text that says what happens.
    pub async fn off_the_record(&self, actor: &Actor, source: &str, id: &str) -> Result<String> {
        self.write_call(actor).await?;
        Event::validate_key(source, id)?;
        let key = format!("{source}:{id}");
        if !actor.is_admin() && !self.takes_part(&key, &actor.id).await? {
            self.audit(
                &actor.id,
                "write.off_the_record",
                &key,
                json!({ "known": false }),
            )
            .await;
            if self.off_record_by(&key).await?.is_none() {
                // The person first: who sees the event asked for looks for them.
                let at = json!({ "at": self.now() });
                let person = asked_by(&key, &actor.id);
                self.store.kv_put(ns::OTR_ASKED, &person, at).await?;
                self.store.kv_put(ns::OTR_ASKED, &key, json!(true)).await?;
            }
            // It can have arrived just now.
            if !self.takes_part(&key, &actor.id).await? {
                // The same words when it is held or off the record already.
                // That is nothing for a stranger to know.
                return Ok(format!(
                    "no event {key} with you as one of its people is on record. If it arrives and names you, nothing of it is kept"
                ));
            }
        }
        let mut removal = Box::pin(self.start_removal(&key, &actor.id, None)).await?;
        if removal.refused {
            // Asked again. So the merged cards get a new pull request.
            removal.refused = false;
            removal.by = actor.id.clone();
            self.audit(
                &actor.id,
                "write.off_the_record",
                &key,
                json!({ "again": true }),
            )
            .await;
            self.store
                .kv_put(ns::OTR_TODO, &key, json!(removal))
                .await?;
        }
        Ok(match removal.cards.len() {
            0 => format!("{key} is off the record. Nothing of it is kept"),
            n => format!(
                "{key} is off the record. Its text is deleted. The merge bot takes what came from it out of {}. For merged cards it opens a pull request",
                counted(n, "card")
            ),
        })
    }

    /// Is this person one of the people of an event, as far as it is known?
    async fn takes_part(&self, key: &str, person: &str) -> Result<bool> {
        let doc = self.store.get_source(key).await?;
        if let Some(event) = doc.as_ref().and_then(|d| d.event.as_ref()) {
            // Everyone can read this event. So a clear no tells nothing new.
            return if people_in(event).contains(person) {
                Ok(true)
            } else {
                Err(Error::Denied(
                    "only a participant of the event or an admin can take it off the record".into(),
                ))
            };
        }
        if let Some(event) = self.held_event(key).await? {
            return Ok(people_in(&event).contains(person));
        }
        // Its text is not on record, for example because the pipeline stopped
        // right after it opened the pull request. Its people are on its cards.
        let mut people = match self.store.kv_get(ns::OTR_TODO, key).await? {
            Some(note) => serde_json::from_value::<Removal>(note)?.people,
            None => BTreeSet::new(),
        };
        let mut cards = Vec::new();
        for id in doc.iter().flat_map(cards_of) {
            cards.extend(self.store.get_card(id).await?.map(|c| c.content));
        }
        for record in self.store.list_prs(true).await? {
            cards.extend(self.contents(&record).await?);
        }
        for hold in self.store.holds_about(&[key.to_string()]).await? {
            cards.extend(hold.cards);
        }
        let mark = Link::source(key);
        for card in cards {
            if card.links.contains(&mark) {
                people.extend(card.people);
            }
        }
        Ok(people.contains(person))
    }

    async fn held_event(&self, key: &str) -> Result<Option<Event>> {
        let holds = self.store.holds_about(&[key.to_string()]).await?;
        Ok(holds
            .into_iter()
            .filter_map(|h| h.event)
            .find(|e| e.key() == key))
    }

    /// The card texts that a pull request brings.
    pub(crate) async fn contents(&self, record: &PrRecord) -> Result<Vec<CardContent>> {
        let mut out = Vec::new();
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && !pointer.deleted
                && let Some(version) = self.store.get_version(&pointer.hash).await?
            {
                out.push(version.content);
            }
        }
        Ok(out)
    }

    /// Who took this event off the record, if somebody did.
    pub(crate) async fn off_record(&self, event: &Event) -> Result<Option<String>> {
        let key = event.key();
        if let Some(by) = self.off_record_by(&key).await? {
            return Ok(Some(by));
        }
        if self.store.kv_get(ns::OTR_ASKED, &key).await?.is_none() {
            return Ok(None);
        }
        // Somebody asked before the event was here. It counts when they are
        // one of its people.
        for person in people_in(event) {
            let asked = asked_by(&key, &person);
            if self.store.kv_get(ns::OTR_ASKED, &asked).await?.is_some() {
                return Ok(Some(person));
            }
        }
        Ok(None)
    }

    pub(crate) async fn off_record_by(&self, key: &str) -> Result<Option<String>> {
        let flag = self.store.kv_get(ns::OTR, key).await?;
        Ok(flag.map(|v| v["by"].as_str().unwrap_or("admin").to_string()))
    }

    /// Take an event off the record: the part that does not need the merge
    /// bot. `event` is known when it arrives just now. Safe to run again.
    /// Gives the number of cards that have something from it.
    pub(crate) async fn take_off_record(
        &self,
        key: &str,
        by: &str,
        event: Option<&Event>,
    ) -> Result<usize> {
        Ok(Box::pin(self.start_removal(key, by, event))
            .await?
            .cards
            .len())
    }

    async fn start_removal(&self, key: &str, by: &str, event: Option<&Event>) -> Result<Removal> {
        // First the note: when this stops half way, the merge bot goes on.
        let mut removal = self.note_removal(key, Removal::new(key, by)).await?;
        if self.off_record_by(key).await?.is_none() {
            self.audit(by, "write.off_the_record", key, json!({ "known": true }))
                .await;
            let flag = json!({ "by": by, "at": self.now() });
            self.store.kv_put(ns::OTR, key, flag).await?;
        }
        // The pipeline writes what became of the event and then looks at the
        // flag. So either its record is here already, or it sees the flag.
        let mut tries = 0..TRIES;
        loop {
            tries.next().ok_or_else(|| changes(key))?;
            let doc = self.store.get_source(key).await?;
            let held = self.held_event(key).await?;
            let kept = doc.as_ref().and_then(|d| d.event.as_ref());
            for event in kept.into_iter().chain(&held).chain(event) {
                removal.learn(event);
            }
            removal.cards.extend(doc.iter().flat_map(cards_of).cloned());
            removal = self.note_removal(key, removal).await?;

            // Everything is noted. Now the text goes. When another process
            // wrote a newer record since, that one counts.
            let without_text = match doc.clone() {
                Some(mut doc) => {
                    let held = matches!(doc.outcome, SourceOutcome::Held { .. });
                    (held || doc.event.is_some()).then(|| {
                        doc.forget_text();
                        if held {
                            doc.outcome = dropped();
                        }
                        // Its cards stay on record until they are clean.
                        doc
                    })
                }
                None => event.map(|_| SourceDoc {
                    key: key.to_string(),
                    content_hash: String::new(),
                    event: None,
                    outcome: dropped(),
                    at: self.now(),
                }),
            };
            let Some(new) = without_text else { break };
            if self.store.replace_source(new, doc.as_ref()).await? {
                break;
            }
        }
        self.store.kv_delete(ns::AGAIN, key).await?;
        self.store.kv_delete(ns::CLEARED, key).await?;
        self.store.kv_delete(ns::GONE, key).await?;
        self.clear_holds(key, &removal).await?;
        self.clear_staged_of(&removal).await?;
        Ok(removal)
    }

    /// Add to what the merge bot must do for this event.
    async fn note_removal(&self, key: &str, new: Removal) -> Result<Removal> {
        let before = self.store.kv_get(ns::OTR_TODO, key).await?;
        let mut removal = match before.clone() {
            Some(v) => serde_json::from_value(v)?,
            None => new.clone(),
        };
        removal.join(new);
        let after = json!(removal);
        if before.as_ref() != Some(&after) {
            self.store.kv_put(ns::OTR_TODO, key, after).await?;
        }
        Ok(removal)
    }

    /// Take an event out of everything that is held.
    async fn clear_holds(&self, key: &str, removal: &Removal) -> Result<()> {
        let names = [key.to_string(), removal.mark.target.clone()];
        for mut hold in self.store.holds_about(&names).await? {
            if hold.event.as_ref().is_some_and(|e| e.key() == key) {
                self.store.remove_hold(&hold.id).await?;
                continue;
            }
            // The held text can join two cards. Then this event confirmed the
            // other one, and only the hold tells that.
            let mine = hold.sources.iter().any(|k| k == key);
            let concerns = |c: &CardContent| removal.concerns(c) || (mine && removal.is_in(c));
            if !hold.cards.iter().any(concerns) {
                continue;
            }
            let events = hold.events();
            hold.sources.retain(|k| k != key);
            let (mut left, mut out) = (Vec::new(), Vec::new());
            for card in std::mem::take(&mut hold.cards) {
                if !concerns(&card) {
                    left.push(card);
                } else if let Some(rest) = self.without(key, removal, &card).await? {
                    left.push(rest);
                } else {
                    // The merge bot looks at the events of the merged card.
                    let known = match self.unchecked.get_card(&card.id).await? {
                        Some(merged) => self.events_of(&merged).await?,
                        None => {
                            self.forget_flag(&card.id).await?;
                            BTreeSet::new()
                        }
                    };
                    out.push(Undecided {
                        card,
                        known,
                        stays: false,
                    });
                }
            }
            hold.cards = left;
            self.put_hold_back(hold, &events, out).await?;
        }
        Ok(())
    }

    /// Delete the staged texts of an event that no open pull request has, for
    /// example because the forge was away. A pull request that opens at this
    /// moment and needs such a text is cleaned when it is on record.
    pub(crate) async fn clear_staged(&self, key: &str) -> Result<()> {
        self.clear_staged_of(&Removal::new(key, "")).await
    }

    /// A new text of a card that is merged with this event stays: the pipeline
    /// made it from the merged one, and opens the pull request at the end of its
    /// batch. It goes when the merged card has nothing of the event any more.
    async fn clear_staged_of(&self, removal: &Removal) -> Result<()> {
        let open = self.store.list_prs(true).await?;
        let until = self.now() + Duration::days(1);
        for (hash, pr) in self.store.staged_before(until).await? {
            if pr.is_some_and(|pr| open.iter().any(|r| r.id == pr)) {
                continue;
            }
            if let Some(version) = self.unchecked.get_version(&hash).await?
                && removal.concerns(&version.content)
                && !self.is_merged_with(removal, &version.content.id).await?
            {
                self.store.discard_version(&hash).await?;
            }
        }
        Ok(())
    }

    /// A card that never merged is gone. So is what a person reported about it.
    async fn forget_flag(&self, card: &CardId) -> Result<()> {
        self.forget_reports(card).await
    }

    /// A held card waits for its owner. Its event can be off the record since,
    /// and a person can have deleted the card on the main branch.
    pub(crate) async fn check_held(&self, card: &CardContent) -> Result<()> {
        self.check_sources(card.source_keys()).await?;
        let id = &card.id;
        if !self
            .store
            .deleted_cards(slice::from_ref(id))
            .await?
            .is_empty()
        {
            self.drop_held_cards(&[id].into(), None).await?;
        }
        Ok(())
    }

    /// Something from these events went on record just now. Somebody can have
    /// taken one of them off the record before, when nobody knew about it.
    pub(crate) async fn check_sources(&self, keys: impl Iterator<Item = &str>) -> Result<()> {
        for key in keys {
            let by = match self.off_record_by(key).await? {
                Some(by) => Some(by),
                None => self.asked_before(key).await?,
            };
            if let Some(by) = by {
                self.take_off_record(key, &by, None).await?;
            }
        }
        Ok(())
    }

    /// Who asked for this event before anything of it was on record, and is one
    /// of its people as far as it is known now.
    async fn asked_before(&self, key: &str) -> Result<Option<String>> {
        if self.store.kv_get(ns::OTR_ASKED, key).await?.is_none() {
            return Ok(None);
        }
        let start = asked_by(key, "");
        for (asked, _) in self.store.kv_list(ns::OTR_ASKED).await? {
            let Some(person) = asked.strip_prefix(&start) else {
                continue;
            };
            match self.takes_part(key, person).await {
                Ok(true) => return Ok(Some(person.to_string())),
                Ok(false) | Err(Error::Denied(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }

    /// The text of a card in a pull request can be older than the main branch. A
    /// confirmation that went off the record since does not come back with it.
    pub(crate) async fn without_old_confirmations(
        &self,
        record: &PrRecord,
        mut card: CardContent,
    ) -> Result<CardContent> {
        let Some(merged) = self.unchecked.get_card(&card.id).await? else {
            return Ok(card);
        };
        let mut links = merged.content.links;
        let mut people = merged.content.people;
        for key in &record.sources {
            if let Some(event) = self.store.get_source(key).await?.and_then(|d| d.event) {
                links.push(mark_of(&event));
                people.extend(people_in(&event));
                links.extend(event.links);
            }
        }
        let old = |l: &Link| l.kind == "confirmed-by" && !links.contains(l);
        if card.links.iter().any(old) {
            card.links
                .retain(|l| l.kind == "source" || links.contains(l));
            card.people.retain(|p| people.contains(p));
        }
        Ok(card)
    }

    /// What is left of a card without this event. `None`: nothing, because its
    /// text came from there or no other event supports it.
    async fn without(
        &self,
        key: &str,
        removal: &Removal,
        card: &CardContent,
    ) -> Result<Option<CardContent>> {
        let only_source =
            card.source_keys().next().is_some() && card.source_keys().all(|k| k == key);
        if card.is_from(key) || only_source {
            return Ok(None);
        }
        let mut links = BTreeSet::new();
        let mut people = BTreeSet::new();
        for other in card.source_keys().filter(|k| *k != key) {
            if let Some(event) = self.store.get_source(other).await?.and_then(|d| d.event) {
                links.extend(event.links);
                people.extend(event.people);
            }
        }
        // What the event gave can be unknown, for example when a card of it is
        // held and its pull request was refused. Then everything goes that no
        // other event explains.
        let unknown = removal.links.is_empty() && removal.people.is_empty();
        let mut card = card.clone();
        card.links.retain(|l| {
            let its_own = unknown || removal.links.contains(l);
            *l != removal.mark && (l.is_own() || !its_own || links.contains(l))
        });
        for link in &card.links {
            if link.kind == "confirmed-by" {
                people.insert(link.target.clone());
            }
        }
        card.people
            .retain(|p| !(unknown || removal.people.contains(p)) || people.contains(p));
        Ok(Some(card.normalized()?))
    }

    /// The merge bot, at the start of each pass: take the events that are off
    /// the record out of the cards.
    pub(crate) async fn clean_off_record(&self) -> Result<()> {
        for (key, note) in self.store.kv_list(ns::OTR_TODO).await? {
            if let Err(e) = Box::pin(self.clean_event(&key, note)).await {
                self.note_error("review.off_the_record", &key, &e).await;
            }
        }
        Ok(())
    }

    async fn clean_event(&self, key: &str, note: serde_json::Value) -> Result<()> {
        let note: Removal = serde_json::from_value(note)?;
        // The request itself can have stopped half way.
        let mut removal = Box::pin(self.start_removal(key, &note.by, None)).await?;
        let mut clean = true;
        let mut waits = false;
        for record in self.store.list_prs(true).await? {
            if removes(&record) == Some(key) {
                waits = true;
                continue;
            }
            let id = record.id.clone();
            clean &= match self.clean_open(record, key, &mut removal).await {
                Ok(clean) => clean,
                Err(e) => {
                    self.note_error("review.off_the_record", &id, &e).await;
                    false
                }
            };
        }
        if waits {
            // The pull request for the merged cards is open.
            return Ok(());
        }
        let l = self.newest_main().await?;
        let cards = self.merged_with(&removal).await?;
        if !cards.is_empty() && !removal.refused {
            self.open_removal(&l, key, &removal, cards).await?;
            return Ok(());
        }
        if !cards.is_empty() || !clean {
            return Ok(());
        }
        let mut finished = self.store.prs_about(&[key.to_string()]).await?;
        finished.retain(|r| r.state != PrState::Open && r.sources.iter().any(|k| k == key));
        // A person can have merged a pull request before we knew that it has
        // something from this event. Then nobody noted its cards.
        let mut more = removal.clone();
        more.cards = finished.iter().flat_map(|r| more.may_be_in(r)).collect();
        let merged = self.merged_with(&more).await?;
        if !merged.is_empty() {
            more.cards = merged.into_iter().map(|c| c.pointer.id).collect();
            self.note_removal(key, more).await?;
            return Ok(());
        }
        for mut record in finished {
            if forget_event(&mut record) {
                self.store.put_pr(&record).await?;
            }
        }
        self.forget_sender(key).await?;
        // More can have come in since. Then the next pass looks again.
        let now = self.store.kv_get(ns::OTR_TODO, key).await?;
        if now == Some(json!(removal)) {
            self.change_record(key, |before| {
                let (mut doc, _) = before?;
                doc.forget_text();
                doc.outcome = dropped();
                Some(doc)
            })
            .await?;
            for (asked, _) in self.store.kv_list(ns::OTR_ASKED).await? {
                if asked.split('\n').next() == Some(key) {
                    self.store.kv_delete(ns::OTR_ASKED, &asked).await?;
                }
            }
            let detail = json!({ "cards": removal.cards });
            self.audit("merge-bot", "off_the_record.done", key, detail)
                .await;
            self.store.kv_delete(ns::OTR_TODO, key).await?;
        }
        Ok(())
    }

    /// Take an event out of a pull request that waits. True when nothing of it
    /// is in there.
    async fn clean_open(
        &self,
        mut record: PrRecord,
        key: &str,
        removal: &mut Removal,
    ) -> Result<bool> {
        let mine = record.sources.iter().any(|k| k == key);
        let mut found = BTreeSet::new();
        // Only a source link names the event. The other mark names a person.
        if mine || removal.mark.kind == "source" {
            for card in self.contents(&record).await? {
                if removal.is_in(&card) && !self.is_merged_with(removal, &card.id).await? {
                    found.insert(card.id);
                }
            }
        }
        if !mine && found.is_empty() {
            return Ok(true);
        }
        // Someone can merge it in the forge. Then these are merged cards.
        removal.cards.extend(found);
        *removal = self.note_removal(key, removal.clone()).await?;
        let info = self.forge.get_pr(&record.id).await?;
        if record.state != PrState::Open
            || record.flags.contains(OUTDATED)
            || info.state != PrState::Open
        {
            // The merge bot has to finish it first.
            return Ok(false);
        }
        follow(&mut record, &info);
        let files = self.load_diff(&info).await?;
        let mut cards = BTreeSet::new();
        for p in brought(&files.diff) {
            // The text can be gone already: it was staged for this event and
            // had no pull request at that moment.
            let version = self.store.get_version(&p.hash).await?;
            let has_it = version.is_none_or(|v| removal.is_in(&v.content));
            if has_it && !self.is_merged_with(removal, &p.id).await? {
                cards.insert(p.id.clone());
            }
        }
        if !cards.is_empty() {
            self.drop_off_record(&mut record, &files, &cards).await?;
        }
        self.keep_events(&mut record, |k| k != key).await?;
        self.send_again().await?;
        Ok(true)
    }

    async fn drop_off_record(
        &self,
        record: &mut PrRecord,
        files: &Loaded2,
        cards: &BTreeSet<CardId>,
    ) -> Result<()> {
        // What other events say in these cards still counts.
        let again = self
            .note_again(record, Some(&cards.iter().collect()))
            .await?;
        let why: Vec<(CardId, String)> = cards
            .iter()
            .map(|c| (c.clone(), format!("its source is {OFF_THE_RECORD}")))
            .collect();
        // The answers of the models can quote the text. They go first: after the
        // cards nothing leads here again.
        self.forget_asked(&record.id).await?;
        self.audit(
            "merge-bot",
            "off_the_record.drop",
            &record.id,
            json!({ "cards": cards, "requeued": again }),
        )
        .await;
        self.drop_cards(record, files, &why, Leave::OffRecord)
            .await?;
        for card in cards {
            if self.unchecked.get_card(card).await?.is_none() {
                self.forget_flag(card).await?;
            }
        }
        Ok(())
    }

    async fn is_merged_with(&self, removal: &Removal, card: &CardId) -> Result<bool> {
        let merged = self.unchecked.get_card(card).await?;
        Ok(merged.is_some_and(|m| removal.is_in_merged(&m)))
    }

    /// The merged cards that have something from this event.
    async fn merged_with(&self, removal: &Removal) -> Result<Vec<CardRecord>> {
        let mut next: Vec<CardId> = removal.cards.iter().cloned().collect();
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        while let Some(id) = next.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            let Some(card) = self.unchecked.get_card(&id).await? else {
                continue;
            };
            // The sweep merges two cards that say the same. Then the older one
            // has the links of both.
            next.extend(card.pointer.superseded_by.clone());
            if removal.is_in_merged(&card) {
                out.push(card);
            }
        }
        Ok(out)
    }

    /// This card has something from an event. The record of the event must lead
    /// to it: it names the card, or one that was merged into it. Who takes the
    /// event off the record means this card too, and the card needs the text of
    /// the event. So the record gets the card when nothing leads there: people
    /// released a text that joins two cards, or the other card goes now
    /// (`without`).
    pub(crate) async fn lead_to(
        &self,
        key: &str,
        card: &CardContent,
        without: Option<&CardId>,
    ) -> Result<()> {
        let Some(doc) = self.store.get_source(key).await? else {
            return Ok(());
        };
        let mark = doc
            .event
            .as_ref()
            .map_or_else(|| Link::source(key), mark_of);
        if !card.links.contains(&mark) {
            return Ok(());
        }
        let mut next = cards_of(&doc).to_vec();
        let mut seen: BTreeSet<CardId> = without.into_iter().cloned().collect();
        while let Some(id) = next.pop() {
            if id == card.id {
                return Ok(());
            }
            if seen.insert(id.clone())
                && let Some(merged) = self.unchecked.get_card(&id).await?
            {
                next.extend(merged.pointer.superseded_by);
            }
        }
        self.change_record(key, |before| {
            let (mut doc, _) = before?;
            match &mut doc.outcome {
                SourceOutcome::Carded { cards, .. } | SourceOutcome::Held { cards, .. }
                    if !cards.contains(&card.id) =>
                {
                    cards.push(card.id.clone());
                }
                _ => return None,
            }
            Some(doc)
        })
        .await?;
        Ok(())
    }

    /// The events that gave something to a merged card. It names its sources,
    /// but not the events that confirm it.
    pub(crate) async fn events_of(&self, card: &CardRecord) -> Result<BTreeSet<String>> {
        // The links of a changed text can be wrong.
        self.events_in(&card.content, is_changed(card)).await
    }

    /// The same for a text that was merged.
    pub(crate) async fn events_in(
        &self,
        card: &CardContent,
        changed: bool,
    ) -> Result<BTreeSet<String>> {
        let (id, links) = (&card.id, &card.links);
        let mut keys: BTreeSet<String> = card.source_keys().map(str::to_string).collect();
        if !changed && !links.iter().any(|l| l.kind == "confirmed-by") {
            return Ok(keys);
        }
        // The events of its pull requests are on record.
        for record in self.store.prs_about(&[id.to_string()]).await? {
            let has_it = |op: &Op| matches!(op, Op::PutCard { pointer, .. } if pointer.id == *id);
            if !record.ops.iter().any(has_it) {
                continue;
            }
            for key in record.sources {
                let Some(doc) = self.store.get_source(&key).await? else {
                    continue;
                };
                let event = doc.event.as_ref();
                let gave = changed || event.is_some_and(|e| links.contains(&mark_of(e)));
                if gave && cards_of(&doc).contains(id) {
                    keys.insert(key);
                }
            }
        }
        Ok(keys)
    }

    /// The events that the texts of a card in open pull requests name. A
    /// deletion takes these texts away too.
    pub(crate) async fn staged_events(&self, id: &CardId) -> Result<BTreeSet<String>> {
        let mut keys = BTreeSet::new();
        for record in self.store.prs_about(&[id.to_string()]).await? {
            if record.state == PrState::Open {
                let texts = self.contents(&record).await?.into_iter();
                for card in texts.filter(|card| card.id == *id) {
                    keys.extend(card.source_keys().map(str::to_string));
                }
            }
        }
        Ok(keys)
    }

    /// Open the pull request that takes an event out of merged cards.
    async fn open_removal(
        &self,
        l: &Loaded,
        key: &str,
        removal: &Removal,
        cards: Vec<CardRecord>,
    ) -> Result<()> {
        let Cleaning { ops, staged } = self.plan_removal(key, removal, cards).await?;
        let about = format!(
            "`{}` took the source `{key}` off the record. Cards whose text came from it are deleted. Cards that other sources support too stay, without this source.\n\nWhen this merges, the content store deletes the text of the deleted cards. Git keeps only their ids.",
            removal.by
        );
        // The branch has the same name after a crash, also when the main branch
        // moved since. So the second try goes on with the first.
        let mark = format!("{REMOVES}{key}");
        self.open_change(
            l,
            PrKind::Admin,
            None,
            Some(&removal.by),
            format!("Take `{key}` off the record"),
            about,
            ops,
            staged,
            vec![],
            &mark,
            BTreeSet::from([mark.clone()]),
        )
        .await?;
        Ok(())
    }

    /// What a removal or a deletion must change now. The main branch moves
    /// while it waits: a duplicate is merged into its card, a newer decision
    /// replaces it, or something disagrees with it. `None` for all other pull
    /// requests.
    pub(crate) async fn plan_cleaning(&self, record: &PrRecord) -> Result<Option<Cleaning>> {
        if let Some(key) = removes(record) {
            let Some(note) = self.store.kv_get(ns::OTR_TODO, key).await? else {
                return Ok(Some(Cleaning::default()));
            };
            let removal: Removal = serde_json::from_value(note)?;
            let cards = self.merged_with(&removal).await?;
            return self.plan_removal(key, &removal, cards).await.map(Some);
        }
        if let Some(card) = deletes(record) {
            return self.plan_deletion(&card).await.map(Some);
        }
        Ok(None)
    }

    async fn plan_removal(
        &self,
        key: &str,
        removal: &Removal,
        cards: Vec<CardRecord>,
    ) -> Result<Cleaning> {
        let mut gone = Vec::new();
        let mut stay = Vec::new();
        for card in cards {
            // Nobody can clean a text that somebody changed. The card goes, and
            // the other events that it had give a new one.
            let left = match is_changed(&card) {
                true => None,
                false => self.without(key, removal, &card.content).await?,
            };
            match left {
                None => gone.push(card),
                Some(content) => stay.push((card, content)),
            }
        }
        // As if the event never came: what its cards replaced counts again.
        let mut tied = self.replaced_by_them(&gone).await?;
        for card in &gone {
            tied.extend(card.pointer.superseded_by.clone());
            tied.extend(card.pointer.conflicts_with.iter().cloned());
        }
        let mut pointers = self.deletions(&gone, tied, REMOVED).await?;
        let mut staged = Vec::new();
        let mut undecided = Vec::new();
        for (card, content) in stay {
            let p = &card.pointer;
            let was_decided = p.review_by.is_none() && p.note.as_deref() != Some(EXPIRED);
            if was_decided && self.is_undecided(&content).await? {
                undecided.push(content.clone());
            }
            // The text stays the same, so the embedding does too.
            let old = self.store.get_version(&card.pointer.hash).await?;
            let embedding = old.map(|v| v.embedding).unwrap_or_default();
            let version = CardVersion::staged(content, embedding, self.now());
            let hash = version.hash.clone();
            self.store.put_version(version).await?;
            staged.push(hash.clone());
            pointers
                .entry(card.content.id)
                .or_insert((card.node, card.pointer))
                .1
                .hash = hash;
        }
        for content in &undecided {
            self.undecide(&mut pointers, content).await?;
        }
        Ok(Cleaning {
            ops: put_all(pointers),
            staged,
        })
    }

    /// What the deletion of a card changes. The duplicates that were merged
    /// into it say the same, so they go too. A decision that it replaced does
    /// not come back: it is old.
    pub(crate) async fn plan_deletion(&self, card: &CardId) -> Result<Cleaning> {
        let Some(card) = self.kept_card(card).await? else {
            return Ok(Cleaning::default());
        };
        let newer = card.pointer.superseded_by.clone();
        let cards = self.with_duplicates(card).await?;
        let mut tied = BTreeSet::new();
        if newer.is_some() {
            // Its neighbors in the chain of updates are joined.
            tied = self.replaced_by_them(&cards).await?;
            tied.extend(newer);
        }
        for card in &cards {
            tied.extend(card.pointer.conflicts_with.iter().cloned());
        }
        let pointers = self.deletions(&cards, tied, "deletion-request").await?;
        Ok(Cleaning {
            ops: put_all(pointers),
            staged: vec![],
        })
    }

    /// The cards that these cards replaced.
    async fn replaced_by_them(&self, cards: &[CardRecord]) -> Result<BTreeSet<CardId>> {
        let mut out = BTreeSet::new();
        for card in cards {
            out.extend(card.pointer.supersedes.iter().cloned());
            let replaced = self.unchecked.replaced_by(&card.pointer.id).await?;
            out.extend(replaced.into_iter().map(|c| c.pointer.id));
        }
        Ok(out)
    }

    /// A card, or the older one that the sweep merged it into. That one says
    /// the same, and it has the links and the people of both.
    pub(crate) async fn kept_card(&self, id: &CardId) -> Result<Option<CardRecord>> {
        let mut card = self.unchecked.get_card(id).await?;
        let mut seen = BTreeSet::new();
        while let Some(c) = &card
            && c.pointer.note.as_deref() == Some(MERGED_DUPLICATE)
            && let Some(by) = c.pointer.superseded_by.clone()
            && seen.insert(by.clone())
            && let Some(older) = self.unchecked.get_card(&by).await?
        {
            card = Some(older);
        }
        Ok(card)
    }

    /// The duplicates that the sweep merged into this card. They say the same.
    pub(crate) async fn duplicates_of(&self, id: &CardId) -> Result<Vec<CardRecord>> {
        let mut replaced = self.unchecked.replaced_by(id).await?;
        replaced.retain(|c| c.pointer.note.as_deref() == Some(MERGED_DUPLICATE));
        Ok(replaced)
    }

    /// A card with its duplicates, and those that were merged into them before.
    async fn with_duplicates(&self, card: CardRecord) -> Result<Vec<CardRecord>> {
        let mut out: Vec<CardRecord> = Vec::new();
        let mut next = vec![card];
        while let Some(card) = next.pop() {
            if out.iter().any(|c| c.pointer.id == card.pointer.id) {
                continue;
            }
            next.extend(self.duplicates_of(&card.pointer.id).await?);
            out.push(card);
        }
        Ok(out)
    }

    /// The pointers for deleting cards. The cards that are `tied` to them get
    /// new pointers too, without them. So do the cards that name them, and the
    /// neighbors in a chain of updates that goes on after them.
    async fn deletions(
        &self,
        cards: &[CardRecord],
        mut tied: BTreeSet<CardId>,
        note: &str,
    ) -> Result<BTreeMap<CardId, (NodeId, Pointer)>> {
        let gone: BTreeMap<CardId, Pointer> = cards
            .iter()
            .map(|c| (c.pointer.id.clone(), c.pointer.clone()))
            .collect();
        let mut out = BTreeMap::new();
        for card in cards {
            let mut p = card.pointer.clone();
            p.deleted = true;
            p.note = Some(note.to_string());
            out.insert(p.id.clone(), (card.node.clone(), p));
            tied.extend(self.named_by(&card.pointer.id).await?);
            let mut newer = card.pointer.superseded_by.as_ref();
            for _ in cards {
                newer = match newer.and_then(|id| gone.get(id)) {
                    Some(next) => next.superseded_by.as_ref(),
                    None => break,
                };
            }
            if let Some(newer) = newer {
                tied.insert(newer.clone());
                tied.extend(card.pointer.supersedes.iter().cloned());
            }
        }
        for id in tied {
            if gone.contains_key(&id) {
                continue;
            }
            if let Some(other) = self.unchecked.get_card(&id).await? {
                let mut p = other.pointer.clone();
                cut(&mut p, None, &gone);
                if p != other.pointer {
                    out.insert(id, (other.node, p));
                }
            }
        }
        Ok(out)
    }

    /// Does a change bring something from an event that is off the record? The
    /// request can come while the models read. Then the next pass cleans it.
    pub(crate) async fn brings_off_record(&self, record: &PrRecord, diff: &PrDiff) -> Result<bool> {
        if removes(record).is_some() {
            return Ok(false);
        }
        let mut keys: BTreeSet<String> = match record.kind {
            PrKind::Ingest | PrKind::Sweep => record.sources.iter().cloned().collect(),
            // The events of what it deletes.
            _ => BTreeSet::new(),
        };
        for p in brought(diff) {
            let Some(version) = self.store.get_version(&p.hash).await? else {
                continue;
            };
            let merged = self.store.get_card(&p.id).await?.map(|c| c.content);
            for key in version.content.source_keys() {
                if !merged
                    .as_ref()
                    .is_some_and(|m| m.source_keys().any(|k| k == key))
                {
                    keys.insert(key.to_string());
                }
            }
        }
        let mut found = false;
        for key in keys {
            if let Some(by) = self.off_record_by(&key).await? {
                self.take_off_record(&key, &by, None).await?;
                found = true;
            }
        }
        Ok(found)
    }

    /// A pull request was refused. If it was to take an event out of merged
    /// cards, these cards stay until a person asks again.
    pub(crate) async fn give_up_removal(&self, record: &PrRecord, why: &str) -> Result<()> {
        let Some(key) = removes(record) else {
            return Ok(());
        };
        let todo = self.store.kv_get(ns::OTR_TODO, key).await?;
        let Some(mut removal) = todo.and_then(|v| serde_json::from_value::<Removal>(v).ok()) else {
            return Ok(());
        };
        removal.refused = true;
        self.store.kv_put(ns::OTR_TODO, key, json!(removal)).await?;
        self.audit(
            "merge-bot",
            "off_the_record.refused",
            key,
            json!({ "pr": record.id, "why": why }),
        )
        .await;
        for to in [removal.by.as_str(), "admin"] {
            self.notifier
                .notify(Notice {
                    kind: "off_the_record_refused".into(),
                    to: to.to_string(),
                    title: format!(
                        "The merged cards with something from {key} stay: pull request {} was refused ({why})",
                        record.id
                    ),
                    detail: json!({ "event": key, "pr": record.id }),
                })
                .await;
        }
        Ok(())
    }

    /// True when this pull request takes an event out of merged cards.
    pub(crate) fn is_removal(record: &PrRecord) -> bool {
        removes(record).is_some()
    }

    /// True for a removal and for a deletion on request.
    pub(crate) fn is_cleaning(record: &PrRecord) -> bool {
        removes(record).is_some() || deletes(record).is_some()
    }
}

/// The cards that an event gave or backs.
pub(crate) fn cards_of(doc: &SourceDoc) -> &[CardId] {
    match &doc.outcome {
        SourceOutcome::Carded { cards, .. } | SourceOutcome::Held { cards, .. } => cards,
        _ => &[],
    }
}

/// The cards whose text a change brings. The others in it only get another
/// state, and their text can be older than the main branch.
pub(crate) fn brought(diff: &PrDiff) -> impl Iterator<Item = &Pointer> {
    let changed = diff.cards_changed.iter().filter(|c| c.content_changed());
    let added = diff.cards_added.iter().map(|(_, p)| p);
    added
        .chain(changed.map(|c| &c.after))
        .filter(|p| !p.deleted)
}

fn dropped() -> SourceOutcome {
    SourceOutcome::Dropped {
        reason: OFF_THE_RECORD.into(),
    }
}

/// The operations that write these pointers.
pub(crate) fn put_all(pointers: BTreeMap<CardId, (NodeId, Pointer)>) -> Vec<Op> {
    pointers
        .into_values()
        .map(|(node, pointer)| Op::PutCard { node, pointer })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A held item keeps no text of its event, and a finished one neither. The
    /// record still says which cards the event gave.
    #[test]
    fn a_card_names_its_events_also_when_their_text_is_gone() {
        let id = "dc-2026-12-10-aaaaaaaaaa";
        let event = |action: &str| -> SourceDoc {
            serde_json::from_value(json!({
                "key": "harness:log-1",
                "content_hash": "",
                "event": {
                    "source": "harness",
                    "type": "note",
                    "id": "log-1",
                    "time": "2026-12-10T09:00:00Z",
                    "content": "I was there.",
                    "hints": { "action": action, "card": id },
                    "submitted_by": "emp-8",
                },
                "outcome": { "outcome": "carded", "cards": [id], "pr": null },
                "at": "2026-12-10T09:00:00Z",
            }))
            .unwrap()
        };
        let card = |links: &[Link]| -> CardContent {
            serde_json::from_value(json!({
                "id": id,
                "title": "API timeout",
                "lang": "en",
                "what": "The timeout is 10 seconds.",
                "owner": "payments",
                "links": links,
                "created": "2026-12-10T09:00:00Z",
            }))
            .unwrap()
        };
        let other = Link::source("slack:t-1");
        let confirmed = |who: &str| card(&[other.clone(), Link::new("confirmed-by", who)]);
        let source = card(&[other.clone(), Link::source("harness:log-1")]);

        let (mut log, mut confirms) = (event("log"), event("confirm"));
        assert!(names_event(&source, &log));
        assert!(!names_event(&confirmed("emp-8"), &log));
        assert!(names_event(&confirmed("emp-8"), &confirms));
        assert!(!names_event(&confirmed("emp-9"), &confirms));

        // Now nothing tells who confirmed it, or if this was a confirmation.
        log.forget_text();
        confirms.forget_text();
        for doc in [&log, &confirms] {
            assert!(names_event(&source, doc));
            assert!(names_event(&confirmed("emp-9"), doc));
            assert!(!names_event(&card(slice::from_ref(&other)), doc));
        }
    }
}
