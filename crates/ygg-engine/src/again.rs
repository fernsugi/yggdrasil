//! Events that go through the pipeline once more: their pull request does not
//! fit any more, or their owner released them from a hold.
//!
//! The source document stays until the pipeline replaces it. So an event is
//! always on record or on the queue, also when the store, the queue or this
//! process stops half way.

use crate::engine::{Engine, ns};
use crate::off_record::{cards_of, mark_of};
use crate::review::{forget_reasons, refused};
use chrono::Duration;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::card::{CardContent, Draft};
use ygg_core::event::Event;
use ygg_core::ids::{CardId, sha256_hex};
use ygg_core::ports::{Hold, HoldReason, Notice, PrKind, PrRecord, SourceDoc, SourceOutcome};
use ygg_core::{Error, Result};

/// The note that an event must go through the pipeline once more. It counts
/// as long as the source document names the same pull request or hold.
#[derive(Serialize, Deserialize)]
struct Again {
    /// The pull request or the hold that the event comes from.
    from: String,
    /// True when it is on the queue.
    sent: bool,
    /// The level where people refused what this event gave. The new pull
    /// request must know it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refused: Option<String>,
}

impl Again {
    fn fits(&self, doc: &SourceDoc) -> bool {
        match &doc.outcome {
            SourceOutcome::Carded { pr: Some(pr), .. } => *pr == self.from,
            SourceOutcome::Held { hold } => *hold == self.from,
            _ => false,
        }
    }
}

impl Engine {
    /// True when the pipeline must process this event again, although it is
    /// on record.
    pub(crate) async fn comes_again(&self, doc: &SourceDoc) -> Result<bool> {
        let note = self.store.kv_get(ns::AGAIN, &doc.key).await?;
        Ok(note
            .and_then(|v| serde_json::from_value::<Again>(v).ok())
            .is_some_and(|note| note.fits(doc)))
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
        // The last word of the people comes along.
        self.take_votes(record).await?;
        let refused = refused(&self.loaded().policy.levels, record);
        let mut noted = BTreeSet::new();
        for key in &record.sources {
            let Some(doc) = self.store.get_source(key).await? else {
                continue;
            };
            let (Some(event), SourceOutcome::Carded { cards, pr }) = (&doc.event, &doc.outcome)
            else {
                continue;
            };
            if only_cards.is_some_and(|only| !cards.iter().any(|c| only.contains(c))) {
                continue;
            }
            // Another pull request can have the event since, for example the
            // release of a held card. What is still in this one counts too.
            if pr.as_ref() != Some(&record.id) && self.cards_from(record, event).await?.is_empty() {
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
        if !noted.is_empty() {
            self.keep_events(record, |key| !noted.contains(key)).await?;
        }
        Ok(noted.len())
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
        let note = Again {
            from: from.to_string(),
            sent: false,
            refused: refused.map(str::to_string),
        };
        self.store.kv_put(ns::AGAIN, key, json!(note)).await?;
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

    /// A held card goes, but nobody decided about it. So its events give their
    /// own cards. The `known` ones do that already. A confirmation has nothing
    /// left that it confirms.
    pub(crate) async fn again_without(
        &self,
        hold: &Hold,
        card: &CardContent,
        known: &BTreeSet<String>,
    ) -> Result<()> {
        for key in hold.sources.iter().filter(|key| !known.contains(*key)) {
            let has_it = |doc: &SourceDoc| cards_of(doc).contains(&card.id);
            let is_source = |e: &Event| mark_of(e).kind == "source";
            let gives = |doc: &SourceDoc| has_it(doc) && doc.event.as_ref().is_some_and(is_source);
            let refused = hold.level.as_deref();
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
        Ok(())
    }

    /// A person deleted or refused this card. Something else can make the
    /// pipeline read its event again. Then the card must not come back.
    pub(crate) async fn note_gone(&self, key: &str, card: &CardId) -> Result<()> {
        let doc = self.store.get_source(key).await?;
        if doc.is_some_and(|doc| doc.event.is_none()) {
            // Without its text it cannot come again. An event that is not on
            // record yet still comes.
            return Ok(());
        }
        let mut gone = self.gone_cards(key).await?;
        if gone.insert(card.clone()) {
            self.store.kv_put(ns::GONE, key, json!(gone)).await?;
        }
        Ok(())
    }

    /// The same for the cards of a pull request or of a hold.
    pub(crate) async fn note_refused(&self, cards: &[CardContent]) -> Result<()> {
        for card in cards {
            for key in card.source_keys() {
                self.note_gone(key, &card.id).await?;
            }
        }
        Ok(())
    }

    async fn gone_cards(&self, key: &str) -> Result<BTreeSet<CardId>> {
        let note = self.store.kv_get(ns::GONE, key).await?;
        Ok(note
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default())
    }

    /// The drafts of an event. `None`: a person deleted or refused this card.
    /// True when such a card is not among the drafts: a model can have written
    /// it in other words. So a person must look at each new card.
    pub(crate) async fn without_gone(
        &self,
        event: &Event,
        drafts: Vec<Draft>,
    ) -> Result<(Vec<Option<Draft>>, bool)> {
        let (key, day) = (event.key(), event.time.date_naive());
        let mut drafts: Vec<Option<Draft>> = drafts.into_iter().map(Some).collect();
        let mut unsure = false;
        for id in self.gone_cards(&key).await? {
            if self.store.get_card(&id).await?.is_some() {
                // A person released it since.
                continue;
            }
            let is_it = |d: &&mut Option<Draft>| {
                let title = d.as_ref().map(|d| &d.title);
                title.is_some_and(|t| CardContent::id_from(&key, day, t, None) == id)
            };
            let mut found: Vec<_> = drafts.iter_mut().filter(is_it).collect();
            match found.as_mut_slice() {
                [draft] => **draft = None,
                _ => unsure = true,
            }
        }
        Ok((drafts, unsure))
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
        // The same id again when the event is tried again.
        let id = format!("hold-{}", &sha256_hex(format!("{key}#{}", card.id))[..32]);
        let hours = self.loaded().policy.settings.retention.hold_hours;
        let reason = HoldReason::RemovedBefore;
        self.store
            .put_hold(Hold {
                id: id.clone(),
                reason,
                detail: "a person deleted or refused a card of the same event. This can be that card in other words".into(),
                owner: owner.clone(),
                team: event.team_or_default().to_string(),
                event: None,
                sources: vec![key.clone()],
                cards: vec![card.clone()],
                level: refused.map(str::to_string),
                created: self.now(),
                expires: self.now() + Duration::hours(i64::from(hours)),
            })
            .await?;
        self.audit(
            "pipeline",
            "hold.create",
            &id,
            json!({ "reason": reason, "card": card.id, "event": key }),
        )
        .await;
        self.notifier
            .notify(Notice {
                kind: "hold".into(),
                to: owner,
                title: "A card can be one that was removed before, and waits for your decision"
                    .into(),
                detail: json!({ "hold": id, "reason": reason, "card": card.id }),
            })
            .await;
        self.check_held(&card).await
    }

    /// Put the noted events on the queue. The merge bot also calls this at the
    /// start of a pass, for the notes of a pass that stopped half way.
    pub(crate) async fn send_again(&self) -> Result<()> {
        for (key, value) in self.store.kv_list(ns::AGAIN).await? {
            let doc = self.store.get_source(&key).await?;
            let note = serde_json::from_value::<Again>(value).ok();
            let (Some(doc), Some(note)) = (doc, note) else {
                self.store.kv_delete(ns::AGAIN, &key).await?;
                continue;
            };
            if !note.fits(&doc) {
                // The pipeline processed it. The note has done its work.
                self.store.kv_delete(ns::AGAIN, &key).await?;
            } else if let Some(event) = doc.event.filter(|_| !note.sent) {
                self.leave_open(&key).await?;
                self.publish_again(&event, note).await?;
            }
        }
        Ok(())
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
        // after a crash.
        let change = |before: Option<(SourceDoc, bool)>| {
            let done = matches!(before, Some((doc, _)) if is_carded(&doc));
            (!done).then(|| SourceDoc {
                key: key.clone(),
                content_hash: String::new(),
                event: None,
                outcome: SourceOutcome::Held {
                    hold: hold.id.clone(),
                },
                at,
            })
        };
        let new = self.change_record(&key, change).await?;
        if new {
            let note = Again {
                from: hold.id.clone(),
                sent: false,
                refused: hold.level.clone(),
            };
            self.publish_again(event, note).await?;
        }
        Ok(new)
    }

    async fn publish_again(&self, event: &Event, mut note: Again) -> Result<()> {
        // Twice on the queue is fine: the second one is skipped. Never on the
        // queue would be a lost event. So the mark comes last.
        let key = event.key();
        self.store.kv_put(ns::AGAIN, &key, json!(note)).await?;
        let subject = format!("ygg.events.{}", event.team_or_default());
        self.queue
            .publish(&subject, &serde_json::to_vec(event)?, None)
            .await?;
        note.sent = true;
        self.store.kv_put(ns::AGAIN, &key, json!(note)).await
    }

    /// The events of a pull request follow to the one that replaced it. `None`:
    /// their cards were held, and this pull request brings them. An event that
    /// comes again stays: the pipeline must still process it.
    pub(crate) async fn move_sources(&self, old: Option<&str>, new: &PrRecord) -> Result<()> {
        for key in &new.sources {
            self.change_record(key, |before| {
                let (mut doc, _) = before.filter(|(_, again)| !again)?;
                let SourceOutcome::Carded { pr, .. } = &mut doc.outcome else {
                    return None;
                };
                if old.is_some() && pr.as_deref() != old {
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

pub(crate) fn is_carded(doc: &SourceDoc) -> bool {
    matches!(doc.outcome, SourceOutcome::Carded { .. })
}
