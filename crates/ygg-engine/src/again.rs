//! Events that go through the pipeline once more: their pull request does not
//! fit any more, or their owner released them from a hold.
//!
//! The source document stays until the pipeline replaces it. So an event is
//! always on record or on the queue, also when the store, the queue or this
//! process stops half way.

use crate::engine::{Engine, ns};
use crate::off_record::{cards_of, mark_of};
use crate::review::forget_reasons;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;
use ygg_core::Result;
use ygg_core::card::CardContent;
use ygg_core::event::Event;
use ygg_core::ids::CardId;
use ygg_core::ports::{Hold, PrKind, PrRecord, SourceDoc, SourceOutcome};

/// The note that an event must go through the pipeline once more. It counts
/// as long as the source document names the same pull request or hold.
#[derive(Serialize, Deserialize)]
struct Again {
    /// The pull request or the hold that the event comes from.
    from: String,
    /// True when it is on the queue.
    sent: bool,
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
    /// Both are from the same moment. Use this before you change the record:
    /// another worker can write a new one at any time, and that one counts.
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

    /// Note that the events of a pull request must be processed again: all of
    /// them, or those of some cards. They leave its record, so what becomes of
    /// it no longer concerns them. [`Engine::send_again`] puts them on the
    /// queue. Gives their number.
    pub(crate) async fn note_again(
        &self,
        record: &mut PrRecord,
        only_cards: Option<&BTreeSet<&CardId>>,
    ) -> Result<usize> {
        let mut noted = BTreeSet::new();
        for key in &record.sources {
            let Some(doc) = self.store.get_source(key).await? else {
                continue;
            };
            let SourceOutcome::Carded { cards, pr } = &doc.outcome else {
                continue;
            };
            // It can have moved on since, for example when this pass is a
            // second try.
            if pr.as_ref() != Some(&record.id)
                || doc.event.is_none()
                || only_cards.is_some_and(|only| !cards.iter().any(|c| only.contains(c)))
            {
                continue;
            }
            let note = Again {
                from: record.id.clone(),
                sent: false,
            };
            self.store.kv_put(ns::AGAIN, key, json!(note)).await?;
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
    /// gives its own.
    pub(crate) async fn again_after(&self, mut doc: SourceDoc, from: &str) -> Result<()> {
        if let SourceOutcome::Carded { pr, .. } = &mut doc.outcome {
            *pr = Some(from.to_string());
        }
        let key = doc.key.clone();
        self.store.put_source(doc).await?;
        let note = Again {
            from: from.to_string(),
            sent: false,
        };
        self.store.kv_put(ns::AGAIN, &key, json!(note)).await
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
            let Some(mut doc) = self.store.get_source(key).await? else {
                continue;
            };
            let event = doc.event.as_ref();
            let Some(event) = event.filter(|_| cards_of(&doc).contains(&card.id)) else {
                continue;
            };
            if mark_of(event).kind == "source" {
                self.again_after(doc, &hold.id).await?;
            } else {
                doc.forget_text();
                self.store.put_source(doc).await?;
            }
        }
        Ok(())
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
                self.publish_again(&event, note.from).await?;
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

    /// The owner released this event from a hold: process it.
    pub(crate) async fn release_event(&self, event: &Event, hold: &str) -> Result<()> {
        // The document can name another hold of the same event, or be missing
        // after a crash.
        self.store
            .put_source(SourceDoc {
                key: event.key(),
                content_hash: String::new(),
                event: None,
                outcome: SourceOutcome::Held { hold: hold.into() },
                at: self.now(),
            })
            .await?;
        self.publish_again(event, hold.into()).await
    }

    async fn publish_again(&self, event: &Event, from: String) -> Result<()> {
        // Twice on the queue is fine: the second one is skipped. Never on the
        // queue would be a lost event. So the mark comes last.
        let key = event.key();
        let mut note = Again { from, sent: false };
        self.store.kv_put(ns::AGAIN, &key, json!(note)).await?;
        let subject = format!("ygg.events.{}", event.team_or_default());
        self.queue
            .publish(&subject, &serde_json::to_vec(event)?, None)
            .await?;
        note.sent = true;
        self.store.kv_put(ns::AGAIN, &key, json!(note)).await
    }

    /// The events of a pull request follow to the one that replaced it. `None`:
    /// their cards were held, and this pull request brings them.
    pub(crate) async fn move_sources(&self, old: Option<&str>, new: &PrRecord) -> Result<()> {
        for key in &new.sources {
            if let Some(mut doc) = self.store.get_source(key).await?
                && let SourceOutcome::Carded { pr, .. } = &mut doc.outcome
                && (old.is_none() || pr.as_deref() == old)
            {
                *pr = Some(new.id.clone());
                self.store.put_source(doc).await?;
            }
        }
        Ok(())
    }
}
