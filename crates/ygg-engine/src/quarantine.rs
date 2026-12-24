//! The emergency quarantine. It hides a card at once, and a pull request makes
//! that lasting.
//!
//! Until this pull request is merged, a note in the store says who asked and
//! why. So neither a forge that is away nor a restart loses a quarantine. The
//! merge bot looks at the notes at the start of each pass. The main branch
//! takes over from there, and the note goes.

use crate::describe::code;
use crate::engine::{Engine, ns};
use crate::off_record::put_all;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::card::{CardRecord, CardStatus};
use ygg_core::ids::CardId;
use ygg_core::ports::{Notice, PrKind, PrRecord, PrState};
use ygg_core::repo::Op;
use ygg_core::{Error, Result};

/// The note of a card that a person put into quarantine.
pub(crate) const QUARANTINED: &str = "quarantined";
/// The note of a card that failed a sample check after its merge.
pub(crate) const AUDIT_FAILED: &str = "audit-failed";
/// The request opens the pull request itself. After this time the merge bot
/// does it.
const OPENS_ITSELF: ChronoDuration = ChronoDuration::minutes(1);

/// A quarantine that is not on the main branch yet.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Quarantine {
    /// Who asked for it. `None`: a sample check of merged cards.
    pub by: Option<String>,
    pub why: String,
    /// The team whose merge was checked.
    pub team: Option<String>,
    pub at: DateTime<Utc>,
    /// Its pull request, as soon as it is open.
    #[serde(default)]
    pub pr: Option<String>,
}

/// Somebody ended a quarantine before it was on the main branch.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Ended {
    by: String,
    why: String,
}

impl Engine {
    /// Hide a card now and open the pull request that makes it lasting. When
    /// that fails, the merge bot opens it later. Gives the pull request.
    pub(crate) async fn start_quarantine(
        &self,
        card: &CardId,
        mut new: Quarantine,
    ) -> Result<Option<String>> {
        let key = card.as_str();
        let before = self.store.kv_get(ns::QUARANTINE, key).await?;
        if let Some(before) = before.and_then(|v| serde_json::from_value::<Quarantine>(v).ok()) {
            new.pr = before.pr;
        }
        self.store.kv_put(ns::QUARANTINE, key, json!(new)).await?;
        self.store.kv_delete(ns::ENDED, key).await?;
        self.store.set_hidden(card, true).await?;
        let opened = self.open_quarantine(card, new.clone()).await;
        if self.quarantined_since(key).await? < Some(new.at) {
            // The merge bot finished an earlier release at this moment, and
            // took this quarantine for the one that ended.
            new.pr = opened.as_ref().ok().cloned();
            self.store.kv_put(ns::QUARANTINE, key, json!(new)).await?;
            self.store.set_hidden(card, true).await?;
        }
        match opened {
            Ok(pr) => Ok(Some(pr)),
            Err(e) => {
                self.note_error("quarantine", key, &e).await;
                Ok(None)
            }
        }
    }

    /// When the newest quarantine of a card began that is not on the main
    /// branch yet.
    async fn quarantined_since(&self, key: &str) -> Result<Option<DateTime<Utc>>> {
        let note = self.store.kv_get(ns::QUARANTINE, key).await?;
        let note = note.and_then(|v| serde_json::from_value::<Quarantine>(v).ok());
        Ok(note.map(|note| note.at))
    }

    /// The pull request of a quarantine: the one that is open, or a new one.
    async fn open_quarantine(&self, id: &CardId, mut new: Quarantine) -> Result<String> {
        if let Some(pr) = &new.pr
            && let Some(last) = self.last_rebuild(pr).await?
            && last.state == PrState::Open
        {
            return Ok(last.id);
        }
        let l = self.newest_main().await?;
        let card = self.unchecked.get_card(id).await?;
        let CardRecord {
            node, mut pointer, ..
        } = card.ok_or_else(|| Error::not_found(format!("card {id}")))?;
        pointer.status = CardStatus::Quarantined;
        let (kind, note, about) = match &new.by {
            Some(by) => {
                // An emergency does not wait for other words. Often the card is
                // hidden because of the same words.
                let why = match self.check_words("the reason", &new.why).await {
                    Ok(()) => new.why.as_str(),
                    Err(_) => "the reason is in the audit log",
                };
                let about = format!("Quarantined by {}: {}", code(by), code(why));
                (PrKind::Admin, QUARANTINED, about)
            }
            None => (
                PrKind::Sweep,
                AUDIT_FAILED,
                format!(
                    "An independent model checked this card after its merge. Its sources do not support it: {}",
                    code(&new.why)
                ),
            ),
        };
        // An older note says what became of the card. That does not change.
        pointer.note.get_or_insert_with(|| note.into());
        let seed = format!("quarantine:{id}:{}", new.at.timestamp_micros());
        let pr = self
            .open_change(
                &l,
                kind,
                new.team.as_deref(),
                new.by.as_deref(),
                format!("Quarantine card `{id}`"),
                format!("{about}\n\nThe card is already hidden from find."),
                vec![Op::PutCard { node, pointer }],
                vec![],
                vec![],
                &seed,
                BTreeSet::new(),
            )
            .await?;
        new.pr = Some(pr.id.clone());
        self.store
            .kv_put(ns::QUARANTINE, id.as_str(), json!(new))
            .await?;
        Ok(pr.id)
    }

    /// Open the pull request that ends a quarantine of the main branch. The
    /// card gets the state that the rest of its pointer tells.
    async fn open_release(&self, id: &CardId, by: &str, why: &str) -> Result<String> {
        let l = self.newest_main().await?;
        let card = self.unchecked.get_card(id).await?;
        let CardRecord {
            node, mut pointer, ..
        } = card.ok_or_else(|| Error::not_found(format!("card {id}")))?;
        pointer
            .note
            .take_if(|n| [QUARANTINED, AUDIT_FAILED].contains(&n.as_str()));
        pointer.status = pointer.usual_status();
        let ops = put_all(BTreeMap::from([(id.clone(), (node, pointer))]));
        let pr = self
            .open_change(
                &l,
                PrKind::Admin,
                None,
                Some(by),
                format!("Release card `{id}` from quarantine"),
                format!("Checked and released by {}: {}", code(by), code(why)),
                ops,
                vec![],
                vec![],
                &format!("release:{id}:{}", l.head),
                BTreeSet::new(),
            )
            .await?;
        Ok(pr.id)
    }

    /// A person checked the card and it is good. Gives the pull request that
    /// releases it. `None`: its quarantine was not merged yet, so the card is
    /// shown again now.
    pub(crate) async fn end_quarantine(
        &self,
        card: CardRecord,
        by: &str,
        why: &str,
    ) -> Result<Option<String>> {
        let id = card.pointer.id.clone();
        let merged = card.pointer.status == CardStatus::Quarantined;
        let note = self.store.kv_get(ns::QUARANTINE, id.as_str()).await?;
        if !merged && note.is_none() {
            return Err(Error::invalid(format!("card {id} is not in quarantine")));
        }
        let detail = json!({ "reason": why });
        self.audit(by, "admin.release_quarantine", id.as_str(), detail)
            .await;
        if merged {
            return Ok(Some(self.open_release(&id, by, why).await?));
        }
        self.show_again(&id, by, why).await?;
        Ok(None)
    }

    /// Show a card again. The merge bot does the rest, because only the merge
    /// bot changes open pull requests.
    async fn show_again(&self, card: &CardId, by: &str, why: &str) -> Result<()> {
        let ended = Ended {
            by: by.into(),
            why: why.into(),
        };
        self.store
            .kv_put(ns::ENDED, card.as_str(), json!(ended))
            .await?;
        self.store.set_hidden(card, false).await
    }

    /// Cards that somebody hid and whose quarantine is not merged yet.
    pub(crate) async fn hidden_cards(&self) -> Result<BTreeSet<String>> {
        let mut hidden: BTreeSet<String> = BTreeSet::new();
        for (card, _) in self.store.kv_list(ns::QUARANTINE).await? {
            if self.store.kv_get(ns::ENDED, &card).await?.is_none() {
                hidden.insert(card);
            }
        }
        Ok(hidden)
    }

    /// A pull request was refused. If it was a quarantine, the card is shown
    /// again, and the person who asked for it knows.
    pub(crate) async fn refuse_quarantine(&self, record: &PrRecord, why: &str) -> Result<()> {
        for (key, value) in self.store.kv_list(ns::QUARANTINE).await? {
            let note: Quarantine = serde_json::from_value(value)?;
            let last = match &note.pr {
                Some(pr) => self.last_rebuild(pr).await?,
                None => None,
            };
            if last.is_none_or(|last| last.id != record.id) {
                continue;
            }
            for to in BTreeSet::from([note.by.as_deref().unwrap_or("admin"), "admin"]) {
                self.notifier
                    .notify(Notice {
                        kind: "quarantine_refused".into(),
                        to: to.to_string(),
                        title: format!(
                            "Card {key} is shown again: its quarantine, pull request {}, was refused ({why})",
                            record.id
                        ),
                        detail: json!({ "card": key, "pr": record.id }),
                    })
                    .await;
            }
            let id = CardId::parse(&key)?;
            if self.unchecked.get_card(&id).await?.is_some() {
                self.show_again(&id, "merge-bot", why).await?;
            }
        }
        Ok(())
    }

    /// The merge bot, at the start of each pass: see to the quarantines that
    /// are not on the main branch yet.
    pub(crate) async fn see_to_quarantines(&self) -> Result<()> {
        for (key, value) in self.store.kv_list(ns::QUARANTINE).await? {
            if let Err(e) = self.see_to_quarantine(&key, value).await {
                self.note_error("review.quarantine", &key, &e).await;
            }
        }
        Ok(())
    }

    async fn see_to_quarantine(&self, key: &str, value: Value) -> Result<()> {
        let note: Quarantine = serde_json::from_value(value)?;
        let ended = self.store.kv_get(ns::ENDED, key).await?;
        let last = match &note.pr {
            Some(pr) => self.last_rebuild(pr).await?,
            None => None,
        };
        let state = last.as_ref().map(|r| (r.state, r.applied));
        if state == Some((PrState::Merged, false)) {
            // This pass finishes it.
            return Ok(());
        }
        let id = CardId::parse(key)?;
        if let Some(card) = self.unchecked.get_card(&id).await? {
            let on_main = card.pointer.status == CardStatus::Quarantined;
            match ended {
                Some(ended) if on_main => {
                    // It was merged at the same moment.
                    let ended: Ended = serde_json::from_value(ended)?;
                    self.open_release(&id, &ended.by, &ended.why).await?;
                }
                Some(_) => {
                    if let Some(mut open) = last.filter(|r| r.state == PrState::Open) {
                        self.close(&open, "The card was released.").await?;
                        self.on_closed(&mut open, "the card was released", false)
                            .await?;
                    }
                    // The forge took its time. Somebody can have hidden the
                    // card again since: the next pass sees to that.
                    if self.quarantined_since(key).await? != Some(note.at) {
                        return Ok(());
                    }
                    self.store.set_hidden(&id, false).await?;
                    self.compare_later(&id, false).await?;
                    if self.quarantined_since(key).await? != Some(note.at) {
                        return self.store.set_hidden(&id, true).await;
                    }
                }
                // The main branch tells from now on.
                None if on_main || state == Some((PrState::Merged, true)) => {}
                None => {
                    if !card.hidden {
                        self.store.set_hidden(&id, true).await?;
                    }
                    if note.pr.is_some() || self.now() - note.at >= OPENS_ITSELF {
                        self.open_quarantine(&id, note).await?;
                    }
                    return Ok(());
                }
            }
        }
        // Done, or the card was deleted.
        self.store.kv_delete(ns::QUARANTINE, key).await?;
        self.store.kv_delete(ns::ENDED, key).await
    }
}
