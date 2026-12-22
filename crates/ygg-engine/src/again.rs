//! Events that go through the pipeline once more: their pull request does not
//! fit any more, or their owner released them from a hold.
//!
//! The source document stays until the pipeline replaces it. So an event is
//! always on record or on the queue, also when the store, the queue or this
//! process stops half way.

use crate::engine::{Engine, ns};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;
use ygg_core::Result;
use ygg_core::event::Event;
use ygg_core::ids::CardId;
use ygg_core::ports::{PrRecord, SourceDoc, SourceOutcome};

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
            record.sources.retain(|key| !noted.contains(key));
            self.store.put_pr(record).await?;
        }
        Ok(noted.len())
    }

    /// A pull request deleted cards of another event. This event supported them
    /// too: note that it must be processed again, so that it gives its own.
    pub(crate) async fn again_after(&self, mut doc: SourceDoc, merged: &str) -> Result<()> {
        if let SourceOutcome::Carded { pr, .. } = &mut doc.outcome {
            *pr = Some(merged.to_string());
        }
        let key = doc.key.clone();
        self.store.put_source(doc).await?;
        let note = Again {
            from: merged.to_string(),
            sent: false,
        };
        self.store.kv_put(ns::AGAIN, &key, json!(note)).await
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
                self.publish_again(&event, note.from).await?;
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
                content_hash: event.content_hash(),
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

    /// The events of a pull request follow to the one that replaced it.
    pub(crate) async fn move_sources(&self, old: &str, new: &PrRecord) -> Result<()> {
        for key in &new.sources {
            if let Some(mut doc) = self.store.get_source(key).await?
                && let SourceOutcome::Carded { pr, .. } = &mut doc.outcome
                && pr.as_deref() == Some(old)
            {
                *pr = Some(new.id.clone());
                self.store.put_source(doc).await?;
            }
        }
        Ok(())
    }
}
