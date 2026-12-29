//! Events that go through the pipeline once more: their pull request does not
//! fit any more, or their owner released them from a hold.
//!
//! The source document stays until the pipeline replaces it. So an event is
//! always on record or on the queue, also when the store, the queue or this
//! process stops half way.

use crate::asked::lacks_text;
use crate::checked::is_changed;
use crate::engine::{Engine, ns};
use crate::off_record::{cards_of, mark_of, names_event};
use crate::review::{
    INCOMPLETE, OUTDATED, brought_by, forget_reasons, is_pending, joins, rebuilds, refused,
    released,
};
use chrono::Duration;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::slice;
use ygg_core::card::{CardContent, CardRecord, Draft};
use ygg_core::event::Event;
use ygg_core::ids::{CardId, sha256_hex};
use ygg_core::ports::{Hold, HoldReason, PrKind, PrRecord, SourceDoc, SourceOutcome};
use ygg_core::repo::Op;
use ygg_core::{Error, Result};

/// The note that an event must go through the pipeline once more. It counts
/// as long as the source document names one of these pull requests and holds.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Again {
    /// The pull requests and the holds that the event comes from.
    from: BTreeSet<String>,
    /// The one of them for which it is on the queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sent: Option<String>,
    /// The level where people refused what this event gave. The new pull
    /// request must know it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refused: Option<String>,
}

/// What an event gives when it is read again.
pub(crate) struct Given {
    /// Its drafts, each with the id of its card. `None`: a person deleted or
    /// refused this card, or it waits for its owner.
    pub drafts: Vec<Option<(CardId, Draft)>>,
    /// The cards that wait for their owner, or that the owner released into
    /// another pull request. They still need the event.
    pub held: BTreeSet<CardId>,
    /// Held items with something of this event, only because the event was not
    /// on record. Now it is here. Each with the cards that are not among the
    /// drafts. See [`Engine::end_late_holds`].
    pub late: Vec<(String, BTreeSet<CardId>)>,
    /// A card that a person decided about, or still has to, is not among the
    /// drafts. A model can have written it in other words: as one of these.
    pub doubts: BTreeSet<CardId>,
}

/// A card leaves a held item, but nobody decided about it.
pub(crate) struct Undecided {
    pub card: CardContent,
    /// Nobody has to process these events again: they do that already, or the item
    /// was not about them.
    pub known: BTreeSet<String>,
    /// It is a merged card, and it stays on the main branch.
    pub stays: bool,
}

impl Again {
    fn fits(&self, doc: &SourceDoc) -> bool {
        origin(doc).is_some_and(|from| self.from.contains(from))
    }

    fn is_sent(&self, doc: &SourceDoc) -> bool {
        self.sent.as_deref() == origin(doc)
    }
}

/// The pull request with the cards of an event, or the hold that it is in.
fn origin(doc: &SourceDoc) -> Option<&str> {
    match &doc.outcome {
        SourceOutcome::Carded { pr, .. } => pr.as_deref(),
        SourceOutcome::Held { hold, .. } => Some(hold),
        _ => None,
    }
}

impl Engine {
    /// True when the pipeline must process this event again, although it is
    /// on record.
    pub(crate) async fn comes_again(&self, doc: &SourceDoc) -> Result<bool> {
        let note = self.again(&doc.key).await?;
        Ok(note.is_some_and(|note| note.fits(doc)))
    }

    async fn again(&self, key: &str) -> Result<Option<Again>> {
        let note = self.store.kv_get(ns::AGAIN, key).await?;
        Ok(note.and_then(|v| serde_json::from_value(v).ok()))
    }

    /// Is there a note that this event comes again from this pull request, or
    /// from one that it replaces? The merge bot can still not have noted that on
    /// the old one.
    pub(crate) async fn is_noted(&self, key: &str, record: &PrRecord) -> Result<bool> {
        let note = self.again(key).await?.unwrap_or_default();
        for from in &note.from {
            let last = self.last_rebuild(from).await?;
            if last.is_some_and(|r| r.id == record.id || record.flags.contains(&rebuilds(&r))) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Note that this event comes again, also from here. An earlier note can still
    /// wait for the event, and it counts too: the queue can have the only text of the
    /// event, and nobody overruled what people said.
    async fn note(&self, key: &str, from: Option<&str>, refused: Option<&str>) -> Result<()> {
        let mut note = self.again(key).await?.unwrap_or_default();
        let said = note.refused.into_iter().chain(refused.map(str::to_string));
        let levels = &self.loaded().policy.levels;
        note.refused = said.max_by_key(|level| levels.rank(level));
        if let Some(from) = from {
            // The pipeline can have read it since it was sent for this one.
            note.sent.take_if(|sent| sent == from);
            note.from.insert(from.to_string());
        }
        self.store.kv_put(ns::AGAIN, key, json!(note)).await
    }

    /// The pull request of this event is the one of an earlier try, which can have
    /// left a card out that waited for its owner. That card can be gone since, with a
    /// note. So the event comes once more after this pull request too.
    ///
    /// Not when another worker was faster: that one has looked after its cards. And not
    /// for a confirmation that the pull request has. It is about one card only, and its
    /// link does not say which event it is from. So this one must keep the event.
    pub(crate) async fn note_found(&self, event: &Event, pr: &str) -> Result<()> {
        let key = event.key();
        if self.again(&key).await?.is_none() || !self.is_late(&key).await? {
            return Ok(());
        }
        let about = event.hints.as_ref().and_then(|h| h.card.as_ref());
        if let Some(card) = about.filter(|_| mark_of(event).kind != "source") {
            let open = self.still_open(event, slice::from_ref(card)).await?;
            if open.iter().any(|(record, _)| record.id == pr) {
                return Ok(());
            }
        }
        self.note(&key, Some(pr), None).await
    }

    /// The id for a hold of this event. The same id again when an earlier try
    /// stopped half way, so its owner sees one item. When the event comes back
    /// from there, the next hold is another one.
    pub(crate) async fn event_hold_id(&self, key: &str) -> Result<String> {
        let doc = self.record_of(key).await?;
        let from = doc.as_ref().and_then(|(doc, _)| origin(doc));
        Ok(match (&doc, from) {
            (Some((_, true)), Some(from)) => hold_id(key, from),
            // Another worker held it a moment ago.
            (Some((doc, false)), Some(hold)) if !is_carded(doc) => hold.into(),
            _ => hold_id(key, ""),
        })
    }

    /// The pull request or the hold that this event comes again from.
    pub(crate) async fn comes_from(&self, key: &str) -> Result<Option<String>> {
        let doc = self.record_of(key).await?.filter(|(_, again)| *again);
        Ok(doc.and_then(|(doc, _)| origin(&doc).map(str::to_string)))
    }

    /// Is what this event gives now not on record? It is new, its owner released it
    /// from a hold, or the record tells what it gave before.
    pub(crate) async fn is_late(&self, key: &str) -> Result<bool> {
        Ok(!matches!(self.record_of(key).await?, Some((_, false))))
    }

    /// Is the text of this event still on its way? It is new, or its owner released it
    /// from a hold. A held event waits there, and not on the queue.
    pub(crate) async fn lacks_event(&self, key: &str) -> Result<bool> {
        Ok(match self.record_of(key).await? {
            Some((doc, again)) => doc.event.is_none() && again,
            None => true,
        })
    }

    /// The record of an event, and if the pipeline must process the event again.
    /// Both are from the same moment.
    pub(crate) async fn record_of(&self, key: &str) -> Result<Option<(SourceDoc, bool)>> {
        let mut doc = self.store.get_source(key).await?;
        while let Some(known) = doc {
            let again = self.comes_again(&known).await?;
            doc = self.store.get_source(key).await?;
            if doc.as_ref() == Some(&known) {
                return Ok(Some((known, again)));
            }
        }
        Ok(None)
    }

    /// Change the record of an event. `change` gets what is there now (see
    /// [`Engine::record_of`]) and gives what must be there. `None`: nothing has
    /// to change. When another process writes in this moment, `change` is asked
    /// again about the newer record. True when `change` wanted something.
    pub(crate) async fn change_record(
        &self,
        key: &str,
        change: impl Fn(Option<(SourceDoc, bool)>) -> Option<SourceDoc>,
    ) -> Result<bool> {
        for _ in 0..TRIES {
            let before = self.record_of(key).await?;
            let Some(new) = change(before.clone()) else {
                return Ok(false);
            };
            let known = before.as_ref().map(|(doc, _)| doc);
            if self.store.replace_source(new, known).await? {
                return Ok(true);
            }
        }
        Err(changes(key))
    }

    /// Note that the events of a pull request must be processed again: all of
    /// them, or those of some cards. They leave its record, so what becomes of
    /// it no longer concerns them. [`Engine::send_again`] puts them on the
    /// queue. Gives their number.
    pub(crate) async fn note_again(
        &self,
        record: &mut PrRecord,
        only_cards: Option<&BTreeSet<&CardId>>,
    ) -> Result<usize> {
        if joins(record) {
            // Their events have given these cards already.
            return Ok(0);
        }
        // The last word of the people comes along.
        self.take_votes(record).await?;
        let refused = refused(&self.loaded().policy.levels, record);
        let (mut noted, mut late) = (BTreeSet::new(), BTreeSet::new());
        for key in &record.sources {
            let Some((doc, false)) = self.record_of(key).await? else {
                let (goes, stays) = match only_cards {
                    Some(out) => self.parts_of(record, key, out).await?,
                    None => (true, false),
                };
                if goes && self.note_late(key, refused.as_deref()).await? {
                    late.insert(key.clone());
                    if !stays {
                        noted.insert(key.clone());
                    }
                }
                continue;
            };
            if !self.loses(record, &doc, only_cards).await? {
                continue;
            }
            let same = |now: &SourceDoc| *now == doc;
            let refused = refused.as_deref();
            if !self.again_after(key, &record.id, refused, same).await? {
                // Another process works on this event. The next pass looks.
                return Err(changes(key));
            }
            noted.insert(key.clone());
        }
        // The others come again already. But they must know the level too.
        let left = self.have_left(record, only_cards).await?;
        for key in left.iter().filter(|_| refused.is_some()) {
            self.note_late(key, refused.as_deref()).await?;
        }
        if !noted.is_empty() {
            self.keep_events(record, |key| !noted.contains(key)).await?;
        }
        for key in &late {
            // The pipeline can have put it on record in this moment, before the note
            // was there.
            if let Some((doc, false)) = self.record_of(key).await?
                && self.loses(record, &doc, only_cards).await?
            {
                self.again_after(key, &record.id, refused.as_deref(), |_| true)
                    .await?;
            }
        }
        Ok(noted.union(&late).count() + left.len())
    }

    /// The events that left a change because they come again, while it goes on with
    /// what they gave: to one of its cards, or to one of these.
    pub(crate) async fn have_left(
        &self,
        record: &PrRecord,
        only_cards: Option<&BTreeSet<&CardId>>,
    ) -> Result<BTreeSet<String>> {
        let brings = |card: &CardId| {
            let mut ops = record.ops.iter();
            ops.any(|op| matches!(op, Op::PutCard { pointer, .. } if pointer.id == *card))
                && only_cards.is_none_or(|out| out.contains(card))
        };
        let texts = self.contents(record).await?;
        let mut left = BTreeSet::new();
        for (key, _) in self.store.kv_list(ns::AGAIN).await? {
            if record.sources.contains(&key) {
                continue;
            }
            let Some((doc, true)) = self.record_of(&key).await? else {
                continue;
            };
            let has_it = |card: &CardContent| card.source_keys().any(|k| k == key);
            for card in cards_of(&doc).iter().filter(|card| brings(card)) {
                let gave = match self.unchecked.get_card(card).await? {
                    // Only its own events give a new card. So this works also when the
                    // store lost its text.
                    None => true,
                    // The main branch can have it since long ago. Or it is in another
                    // change of the same card.
                    Some(merged) => {
                        let mut texts = texts.iter().filter(|text| text.id == *card);
                        !has_it(&merged.content) && texts.any(has_it)
                    }
                };
                if gave {
                    left.insert(key.clone());
                }
            }
        }
        Ok(left)
    }

    /// An event is on record. Does it lose something with this pull request, or with
    /// some cards of it?
    async fn loses(
        &self,
        record: &PrRecord,
        doc: &SourceDoc,
        only_cards: Option<&BTreeSet<&CardId>>,
    ) -> Result<bool> {
        let (Some(event), SourceOutcome::Carded { cards, pr }) = (&doc.event, &doc.outcome) else {
            return Ok(false);
        };
        if only_cards.is_some_and(|only| !cards.iter().any(|c| only.contains(c))) {
            return Ok(false);
        }
        // Another pull request can have the event since, for example the
        // release of a held card. What is still in this one counts too.
        Ok(pr.as_ref() == Some(&record.id) || self.still_brings(record, event, cards).await?)
    }

    /// Does a pull request still have something of this event, whose record names
    /// `cards`? The text of one of them can be gone, because another event of it is off
    /// the record.
    async fn still_brings(
        &self,
        record: &PrRecord,
        event: &Event,
        cards: &[CardId],
    ) -> Result<bool> {
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && cards.contains(&pointer.id)
                && self.store.get_version(&pointer.hash).await?.is_none()
            {
                return Ok(true);
            }
        }
        Ok(!self.cards_from(record, event).await?.is_empty())
    }

    /// A card goes, or its whole pull request, before its event is on record.
    /// The event can still get there with what is left of the pull request, and
    /// that is less than it said. So it comes again after that. Or it is read as
    /// a new one: then the note only tells the level where people refused what it
    /// gave. False when the event is off the record: nothing comes any more.
    pub(crate) async fn note_late(&self, key: &str, refused: Option<&str>) -> Result<bool> {
        if self.off_record_by(key).await?.is_some() {
            return Ok(false);
        }
        let mut its = self.store.prs_about(&[key.to_string()]).await?;
        its.retain(|r| r.kind == PrKind::Ingest && r.sources.iter().any(|k| k == key));
        // The pipeline can have found it a moment before it ended. An open one
        // counts first, and the last of them.
        let last = its.iter().max_by_key(|r| is_pending(r));
        let from = last.map(|record| record.id.as_str());
        self.note(key, from, refused).await?;
        Ok(true)
    }

    /// These cards leave a pull request. Does one of them have this event as a
    /// source? And does another card of the event stay?
    async fn parts_of(
        &self,
        record: &PrRecord,
        key: &str,
        out: &BTreeSet<&CardId>,
    ) -> Result<(bool, bool)> {
        let has_it = |card: &CardContent| card.source_keys().any(|k| k == key);
        let texts = self.contents(record).await?.into_iter();
        let (go, stay): (Vec<_>, Vec<_>) = texts.partition(|card| out.contains(&card.id));
        // The text of a card can be gone already. Then each event can have given it.
        let goes = go.len() < out.len() || go.iter().any(has_it);
        Ok((goes, stay.iter().any(has_it)))
    }

    /// The other events leave a pull request. Nothing leads from them to its
    /// record any more, so it does not keep who sent them, and what the
    /// reviewers said. A vote that still waits can quote them too.
    pub(crate) async fn keep_events(
        &self,
        record: &mut PrRecord,
        keep: impl Fn(&str) -> bool,
    ) -> Result<()> {
        self.take_votes(record).await?;
        forget_reasons(record);
        record.sources.retain(|key| keep(key));
        if record.kind == PrKind::Ingest && record.sources.is_empty() {
            record.author = None;
        }
        self.store.put_pr(record).await
    }

    /// A pull request or a hold took cards of another event away. This event
    /// supported them too: note that it must be processed again, so that it
    /// gives its own. `refused`: the level where people said no to them. False
    /// when that is not so any more (`still`).
    pub(crate) async fn again_after(
        &self,
        key: &str,
        from: &str,
        refused: Option<&str>,
        still: impl Fn(&SourceDoc) -> bool,
    ) -> Result<bool> {
        let change = |before: Option<(SourceDoc, bool)>| {
            let (mut doc, _) = before.filter(|(doc, _)| doc.event.is_some() && still(doc))?;
            let SourceOutcome::Carded { pr, .. } = &mut doc.outcome else {
                return None;
            };
            *pr = Some(from.to_string());
            Some(doc)
        };
        if !self.change_record(key, change).await? {
            return Ok(false);
        }
        self.note(key, Some(from), refused).await?;
        Ok(true)
    }

    /// The events that come again although people refused what they gave, each
    /// with the level where they did.
    pub(crate) async fn refused_events(&self) -> Result<BTreeMap<String, String>> {
        let notes = self.store.kv_list(ns::AGAIN).await?.into_iter();
        let notes = notes.filter_map(|(key, note)| {
            let note = serde_json::from_value::<Again>(note).ok()?;
            Some((key, note.refused?))
        });
        Ok(notes.collect())
    }

    /// The events of an undecided card are processed again. So they give their own
    /// cards, or give a merged card once more what was held. When the merged card
    /// goes too, a confirmation has nothing left that it confirms. True when one of them
    /// is late: the pipeline can read it at this moment, and see the card still here.
    pub(crate) async fn again_without(&self, hold: &Hold, out: &Undecided) -> Result<bool> {
        let Undecided { card, known, stays } = out;
        let mut late = false;
        if hold.joins {
            // Its events have given the merged cards already.
            return Ok(late);
        }
        // An event can have left the pull request before the card was held.
        let its = hold.sources.iter().map(String::as_str);
        let its: BTreeSet<&str> = its.chain(card.source_keys()).collect();
        for key in its.into_iter().filter(|key| !known.contains(*key)) {
            let refused = hold.level.as_deref();
            if self.is_late(key).await? {
                late |= self.note_late(key, refused).await?;
                continue;
            }
            let has_it = |doc: &SourceDoc| cards_of(doc).contains(&card.id);
            let is_source = |e: &Event| mark_of(e).kind == "source";
            let counts = |e: &Event| *stays || is_source(e);
            let gives = |doc: &SourceDoc| has_it(doc) && doc.event.as_ref().is_some_and(counts);
            if !self.again_after(key, &hold.id, refused, gives).await? {
                self.change_record(key, |before| {
                    let (mut doc, _) = before?;
                    let confirms = doc.event.as_ref().is_some_and(|e| !is_source(e));
                    (confirms && has_it(&doc)).then(|| {
                        doc.forget_text();
                        doc
                    })
                })
                .await?;
            }
        }
        Ok(late)
    }

    /// The pipeline put this event on record. These cards of it were elsewhere when it
    /// looked: merged, held, or in another pull request. Did one of them go since, and
    /// nobody decided about it? Then the event comes once more. `pr`: what this reading
    /// gave.
    pub(crate) async fn again_for_lost(
        &self,
        event: &Event,
        elsewhere: &BTreeSet<CardId>,
        pr: Option<&str>,
    ) -> Result<()> {
        if elsewhere.is_empty() {
            return Ok(());
        }
        let key = event.key();
        let cards: Vec<CardId> = elsewhere.iter().cloned().collect();
        let names: Vec<String> = cards.iter().map(ToString::to_string).collect();
        // One that no longer fits brings nothing, also when the forge still has it open.
        let mut over = self.store.prs_about(&names).await?;
        over.retain(|record| record.flags.contains(OUTDATED));
        let over = over.into_iter().map(|record| record.id).collect();
        let mut there = self.still_there(event, &cards, &over).await?;
        // In this order: whoever decides leaves the note first.
        there.extend(self.gone_cards(&key).await?);
        if let Some(lost) = elsewhere.difference(&there).next() {
            let from = pr.map_or_else(|| hold_id(&key, lost.as_str()), str::to_string);
            self.again_after(&key, &from, None, |_| true).await?;
        }
        Ok(())
    }

    /// A person deleted or refused this card. Something else can make the
    /// pipeline read its event again. Then the card must not come back.
    pub(crate) async fn note_gone(&self, key: &str, card: &CardId) -> Result<()> {
        let doc = self.store.get_source(key).await?;
        if doc.is_some_and(|doc| !can_come_again(&doc)) {
            // An event that is not on record yet still comes.
            return Ok(());
        }
        let mut gone = self.gone_cards(key).await?;
        if gone.insert(card.clone()) {
            self.store.kv_put(ns::GONE, key, json!(gone)).await?;
        }
        Ok(())
    }

    /// The same for the cards of a hold. A merged card stays as it is. Only what a new
    /// event wanted to give it is refused.
    pub(crate) async fn note_refused(&self, hold: &Hold) -> Result<()> {
        for card in hold.cards.iter().filter(|_| !hold.joins) {
            let its: BTreeSet<&str> = card.source_keys().collect();
            self.note_refused_card(&card.id, its).await?;
        }
        Ok(())
    }

    /// The same for one card and these events.
    pub(crate) async fn note_refused_card(
        &self,
        card: &CardId,
        events: BTreeSet<&str>,
    ) -> Result<()> {
        let there = self.unchecked.get_card(card).await?;
        for key in events {
            if let Some(there) = &there {
                // An event can have given only other cards of the same change.
                let is_other = match self.record_of(key).await? {
                    Some((doc, false)) => !cards_of(&doc).contains(card),
                    _ => false,
                };
                if is_other || there.content.source_keys().any(|k| k == key) {
                    continue;
                }
            }
            self.note_gone(key, card).await?;
        }
        Ok(())
    }

    /// The owner wants these cards now, and the last word counts.
    pub(crate) async fn forget_gone(&self, hold: &Hold) -> Result<()> {
        for key in hold.events() {
            let mut gone = self.gone_cards(&key).await?;
            let all = gone.len();
            gone.retain(|id| !hold.cards.iter().any(|card| card.id == *id));
            if gone.is_empty() && all > 0 {
                self.store.kv_delete(ns::GONE, &key).await?;
            } else if gone.len() < all {
                self.store.kv_put(ns::GONE, &key, json!(gone)).await?;
            }
        }
        Ok(())
    }

    /// The cards of this event that a person deleted or refused.
    pub(crate) async fn gone_cards(&self, key: &str) -> Result<BTreeSet<CardId>> {
        let note = self.store.kv_get(ns::GONE, key).await?;
        Ok(note
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default())
    }

    /// What an event gives when it is read again, without the cards that a
    /// person decided about, or still has to.
    pub(crate) async fn without_gone(&self, event: &Event, drafts: Vec<Draft>) -> Result<Given> {
        let (key, day) = (event.key(), event.time.date_naive());
        let ids = Draft::ids(&drafts, &key, day);
        let deleted = self.store.deleted_cards(&ids).await?;
        let mut given = Given {
            drafts: ids.into_iter().zip(drafts).map(Some).collect(),
            held: BTreeSet::new(),
            late: Vec::new(),
            doubts: BTreeSet::new(),
        };
        let holds = self.store.holds_about(slice::from_ref(&key)).await?;
        let (late, held): (Vec<_>, Vec<_>) = holds.into_iter().partition(lacks_text);
        let mut waiting: Vec<CardContent> = held.into_iter().flat_map(|h| h.cards).collect();
        let (mut returned, mut unsure) = (BTreeSet::new(), false);
        for hold in late {
            let is_back = |d: &Draft| hold.cards.iter().any(|c| d.is_card(&key, day, &c.id));
            let back = given.drafts.iter().flatten().filter(|(_, d)| is_back(d));
            returned.extend(back.map(|(id, _)| id.clone()));
            let found = |id: &CardId| {
                let mut drafts = given.drafts.iter().flatten();
                drafts.any(|(_, d)| d.is_card(&key, day, id))
            };
            let missing = hold.cards.iter().filter(|c| !found(&c.id));
            let missing: Vec<CardContent> = missing.cloned().collect();
            // The event does not give them now. So their owner decides.
            let ids = missing.iter().map(|c| c.id.clone()).collect();
            waiting.extend(missing);
            given.late.push((hold.id, ids));
        }
        waiting.extend(self.on_their_way(slice::from_ref(&key)).await?);
        let its = waiting.into_iter().filter(|c| c.is_from(&key));
        given.held.extend(its.map(|c| c.id));
        let gone = self.gone_cards(&key).await?;
        for id in gone.into_iter().chain(given.held.clone()) {
            if self.store.get_card(&id).await?.is_some() {
                // A person released it since, or only a change of it is held.
                continue;
            }
            let is_it = |d: &&mut Option<(CardId, Draft)>| {
                d.as_ref().is_some_and(|(_, d)| d.is_card(&key, day, &id))
            };
            let mut found: Vec<_> = given.drafts.iter_mut().filter(is_it).collect();
            match found.as_mut_slice() {
                [draft] => **draft = None,
                _ => unsure = true,
            }
        }
        // When the store is from a backup, only the main branch tells about a
        // deletion.
        for draft in &mut given.drafts {
            draft.take_if(|(id, _)| deleted.contains(id));
        }
        if unsure {
            let ids = given.drafts.iter().flatten().map(|(id, _)| id);
            given.doubts = ids.filter(|id| !returned.contains(id)).cloned().collect();
        }
        Ok(given)
    }

    /// The held items with something of this event, only because the event was
    /// not on record. The held text of a merged card names its older sources too, but
    /// such an item is only about the new ones.
    pub(crate) async fn late_holds(&self, key: &str) -> Result<Vec<Hold>> {
        let key = key.to_string();
        let mut late = self.store.holds_about(slice::from_ref(&key)).await?;
        late.retain(lacks_text);
        let mut others = BTreeSet::new();
        for hold in late.iter().filter(|hold| !hold.sources.contains(&key)) {
            for card in &hold.cards {
                if self.unchecked.get_card(&card.id).await?.is_some() {
                    others.insert(hold.id.clone());
                }
            }
        }
        late.retain(|hold| !others.contains(&hold.id));
        Ok(late)
    }

    /// An event was not on record when the merge bot looked at its cards, so
    /// they went to their owner. Now it is on record. So nobody has to decide any
    /// more about the items that this reading `found`. The same for cards that go
    /// on with the event: an earlier try can have stopped after the record.
    ///
    /// The merge bot can hold such a card at this moment. It notes that it goes
    /// on without the event, and then it looks for the record once more. Here
    /// the record comes first. So an item never ends while its card leaves the
    /// pull request.
    pub(crate) async fn end_late_holds(
        &self,
        event: &Event,
        found: &BTreeSet<String>,
    ) -> Result<()> {
        let key = event.key();
        let late = self.late_holds(&key).await?;
        if late.is_empty() {
            return Ok(());
        }
        let mut go_on = Vec::new();
        for record in self.store.prs_about(slice::from_ref(&key)).await? {
            if is_pending(&record) && !record.flags.contains(INCOMPLETE) {
                go_on.extend(self.contents(&record).await?);
            }
        }
        for mut hold in late {
            if !found.contains(&hold.id) && !self.all_go_on(&hold, &key, &go_on).await? {
                continue;
            }
            let named = hold.events();
            let mut out = Vec::new();
            for card in std::mem::take(&mut hold.cards) {
                let mut known = BTreeSet::from([key.clone()]);
                let merged = self.unchecked.get_card(&card.id).await?;
                if let Some(merged) = &merged {
                    known.extend(self.events_of(merged).await?);
                }
                let stays = merged.is_some();
                out.push(Undecided { card, known, stays });
            }
            let why = json!({ "why": "its event came", "event": key });
            self.audit("pipeline", "hold.end", &hold.id, why).await;
            self.put_hold_back(hold, &named, out).await?;
        }
        Ok(())
    }

    /// Is each card of this item among these or merged, with this event as a
    /// source?
    async fn all_go_on(&self, hold: &Hold, key: &str, go_on: &[CardContent]) -> Result<bool> {
        let has_it = |card: &CardContent| card.source_keys().any(|k| k == key);
        for held in &hold.cards {
            if go_on.iter().any(|card| card.id == held.id && has_it(card)) {
                continue;
            }
            let merged = self.unchecked.get_card(&held.id).await?;
            if !merged.is_some_and(|card| has_it(&card.content)) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The pull requests with cards that this event gave when it was read
    /// before, and these cards. Only those that are open, or whose cards are not
    /// in the store yet.
    async fn still_open(
        &self,
        event: &Event,
        cards: &[CardId],
    ) -> Result<Vec<(PrRecord, BTreeSet<CardId>)>> {
        let mark = mark_of(event);
        let names: Vec<String> = cards.iter().map(ToString::to_string).collect();
        let mut out = Vec::new();
        for record in self.store.prs_about(&names).await? {
            if is_pending(&record) {
                let texts = self.contents(&record).await?.into_iter();
                let its = texts.filter(|c| c.links.contains(&mark)).map(|c| c.id);
                let its: BTreeSet<CardId> = its.filter(|id| cards.contains(id)).collect();
                if !its.is_empty() {
                    out.push((record, its));
                }
            }
        }
        Ok(out)
    }

    /// The cards that these names lead to, and that their owners released into a pull
    /// request that still waits. One that no longer fits brings nothing, also when the
    /// forge still has it open. Its events come again.
    pub(crate) async fn on_their_way(&self, names: &[String]) -> Result<Vec<CardContent>> {
        let mut cards = Vec::new();
        for record in self.store.prs_about(names).await? {
            let waits = is_pending(&record) && !record.flags.contains(OUTDATED);
            if waits && released(&record).is_some() {
                cards.extend(self.contents(&record).await?);
            }
        }
        Ok(cards)
    }

    /// The sources that this text of a card has, and the main branch does not.
    pub(crate) async fn new_sources(&self, card: &CardContent) -> Result<BTreeSet<String>> {
        let merged = self.store.get_card(&card.id).await?;
        let known: BTreeSet<&str> = merged
            .iter()
            .flat_map(|m| m.content.source_keys())
            .collect();
        let new = card.source_keys().filter(|key| !known.contains(key));
        Ok(new.map(str::to_string).collect())
    }

    /// An event comes again, but another card of it goes on in an open pull
    /// request. A model may not find this card a second time. So the event
    /// waits for the end of these pull requests: then the card is merged, or
    /// this reading is the one that counts.
    pub(crate) async fn goes_on_in(&self, event: &Event) -> Result<BTreeSet<String>> {
        let Some((doc, true)) = self.record_of(&event.key()).await? else {
            return Ok(BTreeSet::new());
        };
        let open = self.still_open(event, cards_of(&doc)).await?.into_iter();
        let open = open.filter(|(record, _)| record.kind == PrKind::Ingest);
        Ok(open.map(|(record, _)| record.id).collect())
    }

    /// An event was read before. These cards of it are still there: on the main
    /// branch, in an open pull request, or held for their owner. A model does
    /// not find the same each time, and a filter can hold the event now. But its
    /// record must lead to each card that says what the event said. `pr`: the
    /// pull request with what it gives now. `ended`: the held items that this
    /// reading ends.
    pub(crate) async fn given_before(
        &self,
        event: &Event,
        pr: Option<&str>,
        ended: &BTreeSet<String>,
    ) -> Result<BTreeSet<CardId>> {
        let mut there = BTreeSet::new();
        let mut cards: BTreeSet<CardId> = match self.record_of(&event.key()).await? {
            Some((_, false)) => return Ok(there),
            Some((doc, true)) => cards_of(&doc).iter().cloned().collect(),
            None => BTreeSet::new(),
        };
        cards.extend(self.given_without_record(event, pr).await?);
        if !cards.is_empty() {
            let cards: Vec<CardId> = cards.into_iter().collect();
            there = self.still_there(event, &cards, ended).await?;
        }
        Ok(there)
    }

    /// Those of these cards that have what an event gave them: on the main branch, in an
    /// open pull request, or held. The items and the pull requests that `ended` do not
    /// count.
    async fn still_there(
        &self,
        event: &Event,
        cards: &[CardId],
        ended: &BTreeSet<String>,
    ) -> Result<BTreeSet<CardId>> {
        let mut there = BTreeSet::new();
        let mark = mark_of(event);
        // In this order: an owner can release a card, and a pull request can
        // merge, while this looks.
        let names: Vec<String> = cards.iter().map(ToString::to_string).collect();
        let holds = self.store.holds_about(&names).await?.into_iter();
        for hold in holds.filter(|h| !ended.contains(&h.id)) {
            let its = hold.cards.into_iter().filter(|c| c.links.contains(&mark));
            there.extend(its.map(|c| c.id).filter(|id| cards.contains(id)));
        }
        for (record, its) in self.still_open(event, cards).await? {
            if !ended.contains(&record.id) {
                there.extend(its);
            }
        }
        for id in cards {
            let card = self.unchecked.get_card(id).await?;
            if card.is_some_and(|c| c.content.links.contains(&mark)) {
                there.insert(id.clone());
            }
        }
        Ok(there)
    }

    /// The cards that can be of an event, and that its record does not name. It is new, or
    /// it comes late: then its pull request, or the owner of a held card, went on without it.
    async fn given_without_record(&self, event: &Event, now: Option<&str>) -> Result<Vec<CardId>> {
        let names = [event.key()];
        let mut cards = Vec::new();
        for hold in self.store.holds_about(&names).await? {
            cards.extend(hold.cards.into_iter().map(|c| c.id));
        }
        for record in self.store.prs_about(&names).await? {
            if now != Some(record.id.as_str()) {
                cards.extend(brought_by(&record));
            }
        }
        if mark_of(event).kind != "source" {
            // The mark names only the person, who can have confirmed others too. The
            // event says which card it is.
            let about = event.hints.as_ref().and_then(|h| h.card.as_ref());
            cards.retain(|card| about == Some(card));
        }
        Ok(cards)
    }

    /// A person decided that these cards go, or that a merged one does not get
    /// what the event gave it. The event gave others too, so its record stays, and
    /// names only what is there.
    pub(crate) async fn unname(&self, key: &str, gone: &BTreeSet<&CardId>) -> Result<()> {
        let mut merged = Vec::new();
        for id in gone {
            merged.extend(self.unchecked.get_card(id).await?);
        }
        self.change_record(key, |before| {
            let (mut doc, _) = before?;
            let has_it = |c: &CardRecord| is_changed(c) || names_event(&c.content, &doc);
            let stay: BTreeSet<&CardId> = merged
                .iter()
                .filter(|c| has_it(c))
                .map(|c| &c.content.id)
                .collect();
            let SourceOutcome::Carded { cards, .. } = &mut doc.outcome else {
                return None;
            };
            let all = cards.len();
            cards.retain(|card| !gone.contains(card) || stay.contains(card));
            if cards.len() == all {
                return None;
            }
            // The text says more than what is left. So the same words from
            // another tool are news.
            doc.content_hash.clear();
            Some(doc)
        })
        .await?;
        Ok(())
    }

    /// Hold one new card of an event. The event and its other cards go on.
    /// `refused`: the level where people said no to what the event gave before.
    pub(crate) async fn hold_new_card(
        &self,
        event: &Event,
        card: CardContent,
        refused: Option<&str>,
    ) -> Result<()> {
        let (key, owner) = (event.key(), card.owner.clone());
        let id = hold_id(&key, card.id.as_str());
        let hours = self.loaded().policy.settings.retention.hold_hours;
        let reason = HoldReason::RemovedBefore;
        let about = json!({ "reason": reason, "card": card.id, "event": key });
        let hold = Hold {
            id,
            reason,
            detail: "a card of the same event waits for its owner, or a person deleted or refused it. This can be that card in other words".into(),
            owner,
            team: event.team_or_default().to_string(),
            event: None,
            sources: vec![key],
            cards: vec![card],
            level: refused.map(str::to_string),
            order_read: false,
            joins: false,
            created: self.now(),
            expires: self.now() + Duration::hours(i64::from(hours)),
        };
        self.hold_once(hold, about).await
    }

    /// Keep an item for its owner, and tell them. A worker can have done that, and stopped
    /// before the event got on record. Then the item stays as it is, and its owner hears
    /// about it once.
    pub(crate) async fn hold_once(&self, hold: Hold, about: serde_json::Value) -> Result<()> {
        let there = self.store.get_hold(&hold.id).await?;
        // An event can come with another text under the same key.
        let there = there.filter(|there| there.event == hold.event);
        if let Some(there) = there {
            let told = self.store.kv_get(ns::TOLD, &there.id).await?;
            return match told {
                Some(_) => Ok(()),
                None => self.after_hold(&there).await,
            };
        }
        self.audit("pipeline", "hold.create", &hold.id, about).await;
        self.store.put_hold(hold.clone()).await?;
        self.after_hold(&hold).await
    }

    /// Put the noted events on the queue. The merge bot also calls this at the
    /// start of a pass, for the notes of a pass that stopped half way.
    pub(crate) async fn send_again(&self) -> Result<()> {
        for (key, note) in self.store.kv_list(ns::AGAIN).await? {
            // Others can note more while this works. Then the next pass sees it.
            let Ok(note) = serde_json::from_value::<Again>(note) else {
                continue;
            };
            let Some(doc) = self.store.get_source(&key).await? else {
                // The pipeline still has to put it on record. Until then the
                // note counts, also when its pull request ends before that.
                continue;
            };
            let from = origin(&doc);
            for id in note.from.iter().filter(|id| Some(id.as_str()) != from) {
                // The pipeline processed it. So a hold that the event was released
                // from has done its work.
                if self.held_text(id, &key).await?.is_some() {
                    self.store.remove_hold(id).await?;
                }
            }
            let Some(from) = from.filter(|_| note.fits(&doc)) else {
                self.forget_note(&key, &note).await?;
                continue;
            };
            if note.is_sent(&doc) {
                continue;
            }
            if let Some(event) = &doc.event {
                self.leave_open(&key).await?;
                self.publish_again(event, from).await?;
            } else if let Some(event) = self.held_text(from, &key).await? {
                // Its owner released it, and the queue did not take it.
                self.publish_again(&event, from).await?;
            } else {
                self.forget_note(&key, &note).await?;
            }
        }
        Ok(())
    }

    /// Nothing waits for this note any more, unless somebody noted more since.
    async fn forget_note(&self, key: &str, note: &Again) -> Result<()> {
        if self.again(key).await?.as_ref() == Some(note) {
            self.store.kv_delete(ns::AGAIN, key).await?;
        }
        Ok(())
    }

    /// The text of an event that is in this hold as a whole.
    async fn held_text(&self, hold: &str, key: &str) -> Result<Option<Event>> {
        let hold = self.store.get_hold(hold).await?;
        Ok(hold.and_then(|h| h.event).filter(|e| e.key() == key))
    }

    /// An event that comes again leaves the pull requests that still have it.
    /// They can bring another card of it, but not all that it says.
    async fn leave_open(&self, key: &str) -> Result<()> {
        for mut record in self.store.list_prs(true).await? {
            if record.kind == PrKind::Ingest && record.sources.iter().any(|k| k == key) {
                self.keep_events(&mut record, |k| k != key).await?;
            }
        }
        Ok(())
    }

    /// The owner released this event from a hold: process it. False when that
    /// was done before.
    pub(crate) async fn release_event(&self, event: &Event, hold: &Hold) -> Result<bool> {
        let (key, at) = (event.key(), self.now());
        // The document can name another hold of the same event, or be missing
        // after a crash. Or it is from an earlier reading.
        let change = |before: Option<(SourceDoc, bool)>| {
            let done = before.as_ref().is_some_and(is_processed);
            let before = before.map(|(doc, _)| doc);
            (!done).then(|| SourceDoc {
                key: key.clone(),
                content_hash: String::new(),
                event: None,
                outcome: SourceOutcome::Held {
                    hold: hold.id.clone(),
                    cards: before.iter().flat_map(cards_of).cloned().collect(),
                },
                at,
            })
        };
        let new = self.change_record(&key, change).await?;
        if new {
            let (from, refused) = (hold.id.as_str(), hold.level.as_deref());
            self.note(&key, Some(from), refused).await?;
            self.publish_again(event, from).await?;
        }
        Ok(new)
    }

    /// Put an event on the queue that comes again from here. Its note is there already.
    async fn publish_again(&self, event: &Event, from: &str) -> Result<()> {
        let key = event.key();
        let note = self.again(&key).await?;
        let subject = format!("ygg.events.{}", event.team_or_default());
        self.queue
            .publish(&subject, &serde_json::to_vec(event)?, None)
            .await?;
        // Twice on the queue is fine: the second one is skipped. Never on the
        // queue would be a lost event. So the mark comes last, and only when nobody
        // noted more since.
        if let Some(mut note) = note
            && self.again(&key).await?.as_ref() == Some(&note)
        {
            note.sent = Some(from.to_string());
            self.store.kv_put(ns::AGAIN, &key, json!(note)).await?;
        }
        Ok(())
    }

    /// The events of a pull request follow to the one that replaced it. `None`:
    /// their cards were held, and this pull request brings them. An event that
    /// comes again stays: the pipeline must still process it.
    pub(crate) async fn move_sources(&self, old: Option<&str>, new: &PrRecord) -> Result<()> {
        let brings = |card: &CardId| {
            let mut ops = new.ops.iter();
            ops.any(|op| matches!(op, Op::PutCard { pointer, .. } if pointer.id == *card))
        };
        for key in &new.sources {
            self.change_record(key, |before| {
                let (mut doc, _) = before.filter(|(_, again)| !again)?;
                let SourceOutcome::Carded { pr, cards } = &mut doc.outcome else {
                    return None;
                };
                // The held text can join two cards. The event of the other one
                // came with an earlier pull request.
                let its = match old {
                    Some(old) => pr.as_deref() == Some(old),
                    None => cards.iter().any(brings),
                };
                if !its {
                    return None;
                }
                *pr = Some(new.id.clone());
                Some(doc)
            })
            .await?;
        }
        Ok(())
    }
}

/// How often a change of a record is tried while others write it.
pub(crate) const TRIES: usize = 10;

/// The error after all these tries.
pub(crate) fn changes(key: &str) -> Error {
    Error::Conflict(format!("others change the record of {key}"))
}

/// The id of a hold. It comes from what is held and from where, so another try
/// gives the same one.
pub(crate) fn hold_id(from: &str, what: &str) -> String {
    format!("hold-{}", &sha256_hex(format!("{from}#{what}"))[..32])
}

pub(crate) fn is_carded(doc: &SourceDoc) -> bool {
    matches!(doc.outcome, SourceOutcome::Carded { .. })
}

/// Did this event give its cards, and does it not come again? Takes the answer
/// of [`Engine::record_of`]. A record without the text can be from a discard that
/// stopped half way: then only the held item has the text.
pub(crate) fn is_processed((doc, again): &(SourceDoc, bool)) -> bool {
    is_carded(doc) && doc.event.is_some() && !again
}

/// Why an event is dropped that its owner said no to.
pub(crate) const DISCARDED: &str = "discarded by the owner";

/// Did the owner discard this event? A filter can drop one too, but that is no
/// decision about a card that it gave.
pub(crate) fn is_discarded(doc: &SourceDoc) -> bool {
    matches!(&doc.outcome, SourceOutcome::Dropped { reason } if reason == DISCARDED)
}

/// Can the pipeline read this event once more? Its text is on record, or it
/// waits with the event for its owner.
pub(crate) fn can_come_again(doc: &SourceDoc) -> bool {
    doc.event.is_some() || matches!(doc.outcome, SourceOutcome::Held { .. })
}
