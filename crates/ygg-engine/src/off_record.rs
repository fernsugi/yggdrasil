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

use crate::actor::{Actor, Scope};
use crate::engine::{Engine, ns};
use crate::review::{Leave, Loaded2, cut, follow};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::card::{CardContent, CardRecord, CardVersion, EXPIRED, Pointer};
use ygg_core::event::{Event, HintAction, Link};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::ports::{Notice, PrKind, PrRecord, PrState, SourceDoc, SourceOutcome};
use ygg_core::repo::{Op, PrDiff};
use ygg_core::{Error, Result};

/// Why nothing of an event is on record.
const OFF_THE_RECORD: &str = "off the record";
/// The mark of the pull request that takes an event out of merged cards. The
/// key of the event follows.
const REMOVES: &str = "off-the-record:";
/// The note of a card that the sweep merged into an older one.
pub(crate) const MERGED_DUPLICATE: &str = "merged-duplicate";

/// The event that this pull request takes out of merged cards.
fn removes(record: &PrRecord) -> Option<&str> {
    record.flags.iter().find_map(|f| f.strip_prefix(REMOVES))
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
            refused: false,
        }
    }

    /// Remember what the event gave to its cards, before its text goes.
    fn learn(&mut self, event: &Event) {
        self.links.extend(event.links.iter().cloned());
        self.people.extend(people_in(event));
        let hints = event.hints.as_ref();
        if hints.is_some_and(|h| h.action == HintAction::Confirm)
            && let Some(who) = &event.submitted_by
        {
            // A confirmation is not a source of its card.
            self.mark = Link::new("confirmed-by", who);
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
    }

    fn is_in(&self, card: &CardContent) -> bool {
        card.links.contains(&self.mark)
    }
}

fn asked_by(key: &str, person: &str) -> String {
    format!("{key}\n{person}")
}

fn people_in(event: &Event) -> BTreeSet<String> {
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
        actor.require(Scope::Write)?;
        Event::validate_key(source, id)?;
        let key = format!("{source}:{id}");
        if !actor.is_admin() {
            let mut people = self.people_of(&key).await?;
            if people.is_none() {
                // The person first: who sees the event asked for looks for them.
                let at = json!({ "at": self.now() });
                let person = asked_by(&key, &actor.id);
                self.store.kv_put(ns::OTR_ASKED, &person, at).await?;
                self.store.kv_put(ns::OTR_ASKED, &key, json!(true)).await?;
                // It can have arrived just now.
                people = self.people_of(&key).await?;
            }
            match people {
                None => {
                    self.audit(
                        &actor.id,
                        "write.off_the_record",
                        &key,
                        json!({ "known": false }),
                    )
                    .await;
                    return Ok(format!(
                        "nothing from {key} is on record. When it arrives and you are one of its people, nothing of it is kept"
                    ));
                }
                Some(people) if !people.contains(&actor.id) => {
                    return Err(Error::Denied(
                        "only a participant of the event or an admin can take it off the record"
                            .into(),
                    ));
                }
                Some(_) => {}
            }
        }
        let mut removal = self.start_removal(&key, &actor.id, None).await?;
        if removal.refused {
            // Asked again. So the merged cards get a new pull request.
            removal.refused = false;
            removal.by = actor.id.clone();
            self.store
                .kv_put(ns::OTR_TODO, &key, json!(removal))
                .await?;
            self.audit(
                &actor.id,
                "write.off_the_record",
                &key,
                json!({ "again": true }),
            )
            .await;
        }
        Ok(match removal.cards.len() {
            0 => format!("{key} is off the record. Nothing of it is kept"),
            n => format!(
                "{key} is off the record. Its text is deleted. {n} cards have something from it: the merge bot takes it out of them. For merged cards it opens a pull request"
            ),
        })
    }

    /// The people of an event, as far as they are known. `None`: nothing of
    /// it is on record.
    async fn people_of(&self, key: &str) -> Result<Option<BTreeSet<String>>> {
        let doc = self.store.get_source(key).await?;
        if let Some(event) = doc.as_ref().and_then(|d| d.event.as_ref()) {
            return Ok(Some(people_in(event)));
        }
        if let Some(event) = self.held_event(key).await? {
            return Ok(Some(people_in(&event)));
        }
        // Its text is not kept, for example because the same text came before.
        // Its people are on its cards.
        let mut people = match self.store.kv_get(ns::OTR_TODO, key).await? {
            Some(note) => serde_json::from_value::<Removal>(note)?.people,
            None => BTreeSet::new(),
        };
        let mut cards = Vec::new();
        if let Some(doc) = &doc {
            for id in self.cards_of(doc).await? {
                cards.extend(self.store.get_card(&id).await?.map(|c| c.content));
            }
        }
        for record in self.store.list_prs(true).await? {
            cards.extend(self.contents(&record).await?);
        }
        for hold in self.store.list_holds().await? {
            cards.extend(hold.cards);
        }
        let mark = Link::source(key);
        for card in cards {
            if card.links.contains(&mark) {
                people.extend(card.people);
            }
        }
        Ok((!people.is_empty()).then_some(people))
    }

    async fn held_event(&self, key: &str) -> Result<Option<Event>> {
        let holds = self.store.list_holds().await?;
        Ok(holds
            .into_iter()
            .filter_map(|h| h.event)
            .find(|e| e.key() == key))
    }

    /// The cards that an event gave or changed.
    async fn cards_of(&self, doc: &SourceDoc) -> Result<BTreeSet<CardId>> {
        let first = match &doc.outcome {
            SourceOutcome::SameAs { key } => self.store.get_source(key).await?,
            _ => None,
        };
        Ok(match &first.as_ref().unwrap_or(doc).outcome {
            SourceOutcome::Carded { cards, .. } => cards.iter().cloned().collect(),
            _ => BTreeSet::new(),
        })
    }

    /// The card texts that a pull request brings.
    async fn contents(&self, record: &PrRecord) -> Result<Vec<CardContent>> {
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

    async fn off_record_by(&self, key: &str) -> Result<Option<String>> {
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
        Ok(self.start_removal(key, by, event).await?.cards.len())
    }

    async fn start_removal(&self, key: &str, by: &str, event: Option<&Event>) -> Result<Removal> {
        // First the note: when this stops half way, the merge bot goes on.
        let mut removal = self.note_removal(key, Removal::new(key, by)).await?;
        let new = self.off_record_by(key).await?.is_none();
        if new {
            let flag = json!({ "by": by, "at": self.now() });
            self.store.kv_put(ns::OTR, key, flag).await?;
        }
        // The pipeline writes what became of the event and then looks at the
        // flag. So either its record is here already, or it sees the flag.
        let doc = self.store.get_source(key).await?;
        let held = self.held_event(key).await?;
        let kept = doc.as_ref().and_then(|d| d.event.as_ref());
        for event in kept.into_iter().chain(&held).chain(event) {
            removal.learn(event);
        }
        if let Some(doc) = &doc {
            removal.cards.extend(self.cards_of(doc).await?);
        }
        let removal = self.note_removal(key, removal).await?;

        // Everything is noted. Now the text goes.
        let is_held = |doc: &SourceDoc| matches!(doc.outcome, SourceOutcome::Held { .. });
        let without_text = match doc {
            // Its cards stay on record until they are clean.
            Some(doc) if doc.event.is_some() && !is_held(&doc) => {
                Some(SourceDoc { event: None, ..doc })
            }
            Some(doc) if is_held(&doc) => Some(SourceDoc {
                event: None,
                outcome: dropped(),
                ..doc
            }),
            Some(_) => None,
            None => event.map(|event| SourceDoc {
                key: key.to_string(),
                content_hash: event.content_hash(),
                event: None,
                outcome: dropped(),
                at: self.now(),
            }),
        };
        if let Some(doc) = without_text {
            self.store.put_source(doc).await?;
        }
        self.store.kv_delete(ns::AGAIN, key).await?;
        self.clear_holds(key, &removal).await?;
        if new {
            self.audit(
                by,
                "write.off_the_record",
                key,
                json!({ "known": true, "cards": removal.cards }),
            )
            .await;
        }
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
        for mut hold in self.store.list_holds().await? {
            if hold.event.as_ref().is_some_and(|e| e.key() == key) {
                self.store.remove_hold(&hold.id).await?;
                continue;
            }
            if !hold.cards.iter().any(|c| removal.is_in(c)) {
                continue;
            }
            let mut left = Vec::new();
            for card in hold.cards {
                if removal.is_in(&card) {
                    left.extend(self.without(key, removal, &card).await?);
                } else {
                    left.push(card);
                }
            }
            if left.is_empty() {
                self.store.remove_hold(&hold.id).await?;
            } else {
                hold.cards = left;
                self.store.put_hold(hold).await?;
            }
        }
        Ok(())
    }

    /// A held card waits for its owner. Its event can be off the record since.
    pub(crate) async fn check_held(&self, card: &CardContent) -> Result<()> {
        for key in card.source_keys() {
            if let Some(by) = self.off_record_by(key).await? {
                self.take_off_record(key, &by, None).await?;
            }
        }
        Ok(())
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
        // Its links can be unknown, when the same text came before from another
        // tool. A link of its own system is one of them then.
        let system = key.split(':').next().unwrap_or_default();
        let its_own = |l: &Link| removal.links.contains(l) || l.kind == system;
        let mut card = card.clone();
        card.links.retain(|l| {
            *l != removal.mark && (l.kind == "source" || !its_own(l) || links.contains(l))
        });
        for link in &card.links {
            if link.kind == "confirmed-by" {
                people.insert(link.target.clone());
            }
        }
        card.people
            .retain(|p| !removal.people.contains(p) || people.contains(p));
        Ok(Some(card.normalized()?))
    }

    /// The merge bot, at the start of each pass: take the events that are off
    /// the record out of the cards.
    pub(crate) async fn clean_off_record(&self) -> Result<()> {
        for (key, note) in self.store.kv_list(ns::OTR_TODO).await? {
            if let Err(e) = self.clean_event(&key, note).await {
                self.note_error("review.off_the_record", &key, &e).await;
            }
        }
        Ok(())
    }

    async fn clean_event(&self, key: &str, note: serde_json::Value) -> Result<()> {
        let note: Removal = serde_json::from_value(note)?;
        // The request itself can have stopped half way.
        let mut removal = self.start_removal(key, &note.by, None).await?;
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
        let cards = self.merged_with(&removal).await?;
        if !cards.is_empty() && !removal.refused {
            self.open_removal(key, &removal, cards).await?;
            return Ok(());
        }
        if !cards.is_empty() || !clean {
            return Ok(());
        }
        // More can have come in since. Then the next pass looks again.
        let now = self.store.kv_get(ns::OTR_TODO, key).await?;
        if now == Some(json!(removal)) {
            if let Some(mut doc) = self.store.get_source(key).await? {
                doc.event = None;
                doc.outcome = dropped();
                self.store.put_source(doc).await?;
            }
            self.store.kv_delete(ns::OTR_TODO, key).await?;
            self.audit("merge-bot", "off_the_record.done", key, json!({}))
                .await;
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
            || record.replaced_by.is_some()
            || info.state != PrState::Open
        {
            // The merge bot has to finish it first.
            return Ok(false);
        }
        follow(&mut record, &info);
        let files = self.load_diff(&info).await?;
        let mut cards = BTreeSet::new();
        for (_, p) in files.diff.pointers_after().filter(|(_, p)| !p.deleted) {
            if let Some(version) = self.store.get_version(&p.hash).await?
                && removal.is_in(&version.content)
                && !self.is_merged_with(removal, &p.id).await?
            {
                cards.insert(p.id.clone());
            }
        }
        if !cards.is_empty() {
            self.drop_off_record(&mut record, &files, &cards).await?;
        }
        record.sources.retain(|k| k != key);
        self.store.put_pr(&record).await?;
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
        self.drop_cards(record, files, &why, Leave::OffRecord)
            .await?;
        // The answers of the models can quote the text.
        self.forget_asked(&record.id).await?;
        self.audit(
            "merge-bot",
            "off_the_record.drop",
            &record.id,
            json!({ "cards": cards, "requeued": again }),
        )
        .await;
        Ok(())
    }

    async fn is_merged_with(&self, removal: &Removal, card: &CardId) -> Result<bool> {
        let merged = self.store.get_card(card).await?;
        Ok(merged.is_some_and(|m| removal.is_in(&m.content)))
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
            let Some(card) = self.store.get_card(&id).await? else {
                continue;
            };
            // The sweep merges two cards that say the same. Then the older one
            // has the links of both.
            next.extend(card.pointer.superseded_by.clone());
            if removal.is_in(&card.content) {
                out.push(card);
            }
        }
        Ok(out)
    }

    /// Open the pull request that takes an event out of merged cards.
    async fn open_removal(
        &self,
        key: &str,
        removal: &Removal,
        cards: Vec<CardRecord>,
    ) -> Result<()> {
        let mut gone = Vec::new();
        let mut stay = Vec::new();
        for card in cards {
            match self.without(key, removal, &card.content).await? {
                None => gone.push(card),
                Some(content) => stay.push((card, content)),
            }
        }
        // As if the event never came: what its cards replaced counts again.
        let mut tied = BTreeSet::new();
        for card in &gone {
            tied.extend(card.pointer.supersedes.iter().cloned());
            tied.extend(card.pointer.superseded_by.clone());
            tied.extend(card.pointer.conflicts_with.iter().cloned());
            tied.extend(self.cards_from_sources(&card.content).await?);
        }
        let mut pointers = self.deletions(&gone, tied, "off-the-record").await?;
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
        let about = format!(
            "`{}` took the source `{key}` off the record. Cards whose text came from it are deleted. Cards that other sources support too stay, without this source.\n\nWhen this merges, the content store deletes the text of the deleted cards. Git keeps only their ids.",
            removal.by
        );
        let seed = format!("{REMOVES}{key}:{}", self.loaded().head);
        self.open_change(
            PrKind::Admin,
            None,
            Some(&removal.by),
            format!("Take `{key}` off the record"),
            about,
            put_all(pointers),
            staged,
            vec![],
            &seed,
            BTreeSet::from([format!("{REMOVES}{key}")]),
        )
        .await?;
        Ok(())
    }

    /// The cards that the sources of a card gave. Duplicates that the sweep
    /// merged into the card are among them.
    async fn cards_from_sources(&self, card: &CardContent) -> Result<BTreeSet<CardId>> {
        let mut out = BTreeSet::new();
        for key in card.source_keys() {
            if let Some(doc) = self.store.get_source(key).await? {
                out.extend(self.cards_of(&doc).await?);
            }
        }
        Ok(out)
    }

    /// Duplicates that the sweep merged into this card. They say the same.
    pub(crate) async fn duplicates_in(&self, card: &CardContent) -> Result<Vec<CardRecord>> {
        let mut out = Vec::new();
        for id in self.cards_from_sources(card).await? {
            if let Some(other) = self.store.get_card(&id).await?
                && other.pointer.superseded_by.as_ref() == Some(&card.id)
                && other.pointer.note.as_deref() == Some(MERGED_DUPLICATE)
            {
                out.push(other);
            }
        }
        Ok(out)
    }

    /// The pointers for deleting cards. The cards that are `tied` to them get
    /// new pointers too, without them. So do the cards that name them, and the
    /// neighbors in a chain of updates that goes on after them.
    pub(crate) async fn deletions(
        &self,
        cards: &[CardRecord],
        mut tied: BTreeSet<CardId>,
        note: &str,
    ) -> Result<BTreeMap<CardId, (NodeId, Pointer)>> {
        let gone: BTreeMap<CardId, Pointer> = cards
            .iter()
            .map(|c| (c.content.id.clone(), c.pointer.clone()))
            .collect();
        let mut out = BTreeMap::new();
        for card in cards {
            let mut p = card.pointer.clone();
            p.deleted = true;
            p.note = Some(note.to_string());
            out.insert(p.id.clone(), (card.node.clone(), p));
            tied.extend(self.named_by(&card.content.id).await?);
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
            if let Some(other) = self.store.get_card(&id).await? {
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
            PrKind::Ingest => record.sources.iter().cloned().collect(),
            _ => BTreeSet::new(),
        };
        for (_, p) in diff.pointers_after().filter(|(_, p)| !p.deleted) {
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
