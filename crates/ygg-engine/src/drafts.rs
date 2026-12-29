//! Drafts: new card texts that wait in an open pull request. The people who
//! were part of what a card says can read it before the merge, and stop it when
//! it is wrong. Then it waits for its owner. The settings can make each new
//! card wait for some hours, so that there is time for this.

use crate::actor::Actor;
use crate::engine::Engine;
use crate::off_record::{cards_of, mark_of, people_in};
use crate::people::is_opaque;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use ygg_core::Result;
use ygg_core::card::{CardContent, CardStatus};
use ygg_core::ids::CardId;
use ygg_core::policy::Approver;
use ygg_core::ports::{Notice, PrKind, PrRecord, PrState, SourceDoc};
use ygg_core::repo::{Op, PrDiff};

/// The mark of a pull request whose people know that they can read it.
const PEOPLE_KNOW: &str = "people-know";

/// A card in a draft.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DraftCard {
    /// Card id.
    pub id: CardId,
    /// Title.
    pub title: String,
}

/// An open pull request with cards that name the caller.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Draft {
    /// Pull request id.
    pub change: String,
    /// Level.
    pub level: String,
    /// It does not merge before this time, so that people can read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before: Option<DateTime<Utc>>,
    /// The cards that name the caller.
    pub cards: Vec<DraftCard>,
}

/// Can this person read a text before the merge? People in it and its owner.
fn concerns(actor: &Actor, card: &CardContent) -> bool {
    card.people.contains(&actor.id) || Engine::owner_or_admin(actor, &card.owner).is_ok()
}

impl Engine {
    /// The time before which a change with new cards does not merge.
    pub(crate) async fn not_before(&self, record: &PrRecord) -> Result<Option<DateTime<Utc>>> {
        let hours = self.loaded().policy.settings.drafts.wait_hours;
        if hours == 0 || record.kind != PrKind::Ingest {
            return Ok(None);
        }
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && self.is_new(&pointer.id).await?
            {
                let wait = ChronoDuration::hours(i64::from(hours));
                return Ok(Some(record.created + wait));
            }
        }
        // It only adds something to merged cards.
        Ok(None)
    }

    async fn is_new(&self, card: &CardId) -> Result<bool> {
        Ok(self.unchecked.get_card(card).await?.is_none())
    }

    /// The open changes that others did not replace.
    async fn open_changes(&self) -> Result<Vec<PrRecord>> {
        let mut open = self.store.list_prs(true).await?;
        open.retain(|r| r.state == PrState::Open && r.replaced_by.is_none());
        Ok(open)
    }

    /// The new card texts of a change.
    async fn drafts(&self, record: &PrRecord) -> Result<Vec<CardContent>> {
        let mut out = Vec::new();
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && record.staged.contains(&pointer.hash)
            {
                out.extend(self.text_of(pointer).await?);
            }
        }
        Ok(out)
    }

    /// The open changes with cards that name this person.
    pub(crate) async fn drafts_about(&self, actor: &Actor) -> Result<Vec<Draft>> {
        let mut out = Vec::new();
        for record in self.open_changes().await? {
            let mut cards = self.drafts(&record).await?;
            cards.retain(|c| c.people.contains(&actor.id));
            let cards = cards.into_iter().map(|c| DraftCard {
                id: c.id,
                title: c.title,
            });
            let cards: Vec<DraftCard> = cards.collect();
            if !cards.is_empty() {
                out.push(Draft {
                    not_before: self.not_before(&record).await?,
                    change: record.id,
                    level: record.level,
                    cards,
                });
            }
        }
        Ok(out)
    }

    /// The new card texts of an open change that this person can read before
    /// the merge: a person in the card, its owner, who decides about the
    /// change, and admins.
    pub async fn read_drafts(&self, actor: &Actor, record: &PrRecord) -> Result<Vec<CardContent>> {
        let cards = self.drafts_for(actor, record).await?;
        if !cards.is_empty() {
            self.read_count(actor, cards.len() as u64).await?;
            let ids: Vec<&CardId> = cards.iter().map(|c| &c.id).collect();
            self.audit(
                &actor.id,
                "read.drafts",
                &record.id,
                json!({ "cards": ids }),
            )
            .await;
        }
        Ok(cards)
    }

    async fn drafts_for(&self, actor: &Actor, record: &PrRecord) -> Result<Vec<CardContent>> {
        if record.state != PrState::Open {
            return Ok(vec![]);
        }
        let groups = self.loaded().policy.levels.groups(&record.level);
        let mut groups = groups.iter().filter_map(Approver::group);
        let decides = groups.any(|g| actor.groups.contains(g));
        let mut cards = self.drafts(record).await?;
        cards.retain(|c| decides || concerns(actor, c));
        Ok(cards)
    }

    /// Can this person read the text of a source? Everybody can when a card on
    /// the main branch comes from it and is not hidden. Before that, the text
    /// says what the draft or the held card says. So only those can read it who
    /// can read that, and the people of the event.
    pub(crate) async fn reads_source(&self, actor: &Actor, doc: &SourceDoc) -> Result<bool> {
        let Some(event) = &doc.event else {
            return Ok(false);
        };
        if actor.is_admin() || people_in(event).contains(&actor.id) {
            return Ok(true);
        }
        // The change of a team brings the cards of many events. And an event can
        // name a merged card that gets its link only when that change merges.
        let mark = mark_of(event);
        let from_it = |card: &CardContent| card.links.contains(&mark);
        for id in cards_of(doc) {
            if let Some(card) = self.store.get_card(id).await?
                && from_it(&card.content)
            {
                let hidden = card.hidden || card.pointer.status == CardStatus::Quarantined;
                if !hidden || Self::owner_or_admin(actor, &card.content.owner).is_ok() {
                    return Ok(true);
                }
            }
        }
        for record in self.open_changes().await? {
            // A sweep only joins cards of the main branch. One of them can be
            // hidden by now.
            if record.kind == PrKind::Sweep {
                continue;
            }
            // An event that comes again has left the change, but the card is from it.
            let came = record.sources.contains(&doc.key);
            for card in self.drafts_for(actor, &record).await? {
                if from_it(&card) && (came || self.new_sources(&card).await?.contains(&doc.key)) {
                    return Ok(true);
                }
            }
        }
        let key = std::slice::from_ref(&doc.key);
        let holds = self.store.holds_about(key).await?;
        Ok(holds.iter().any(|hold| {
            hold.sources.contains(&doc.key) && Self::owner_or_admin(actor, &hold.owner).is_ok()
        }))
    }

    /// The new card with this id in an open change, when it concerns this
    /// person.
    pub(crate) async fn draft_of(&self, actor: &Actor, id: &CardId) -> Result<Option<CardContent>> {
        for record in self.open_changes().await? {
            let brings = record.kind == PrKind::Ingest
                && record.ops.iter().any(|op| match op {
                    Op::PutCard { pointer, .. } => pointer.id == *id,
                    _ => false,
                });
            if brings {
                let mut cards = self.drafts(&record).await?.into_iter();
                let card = cards.find(|c| c.id == *id && concerns(actor, c));
                if card.is_some() {
                    return Ok(card);
                }
            }
        }
        Ok(None)
    }

    /// Tell the people in new cards that they can read them before the merge.
    /// Once for each change, and only when the change waits for them.
    pub(crate) async fn tell_people(&self, record: &mut PrRecord) -> Result<()> {
        let at = self.not_before(record).await?;
        let Some(at) = at.filter(|at| *at > self.now()) else {
            return Ok(());
        };
        if record.flags.contains(PEOPLE_KNOW) {
            return Ok(());
        }
        let mut people: BTreeMap<String, Vec<CardId>> = BTreeMap::new();
        for card in self.drafts(record).await? {
            if !self.is_new(&card.id).await? {
                continue;
            }
            for person in card.people.into_iter().filter(|p| !is_opaque(p)) {
                people.entry(person).or_default().push(card.id.clone());
            }
        }
        for (to, cards) in people {
            let n = cards.len();
            let title = format!(
                "{n} new {} you. You can read {} before the merge, which comes after {}",
                if n == 1 { "card names" } else { "cards name" },
                if n == 1 { "it" } else { "them" },
                at.format("%Y-%m-%d %H:%M UTC"),
            );
            self.notifier
                .notify(Notice {
                    kind: "draft".into(),
                    to,
                    title,
                    detail: json!({ "pr": record.id, "cards": cards, "not_before": at }),
                })
                .await;
        }
        record.flags.insert(PEOPLE_KNOW.into());
        self.store.put_pr(record).await
    }

    /// The new cards of a change that a person in them reported as wrong, with
    /// what they said.
    pub(crate) async fn disputed(
        &self,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<Vec<(CardId, String)>> {
        let mut out = Vec::new();
        if record.kind != PrKind::Ingest {
            // The owner released the card: that is the answer.
            return Ok(out);
        }
        for (_, p) in &diff.cards_added {
            let reports = self.reports_about(&p.id).await?;
            let said = reports.iter().map(|(_, note)| {
                let text = |field: &str| note[field].as_str().unwrap_or_default();
                format!("{} reported a problem: {}", text("by"), text("reason"))
            });
            if !reports.is_empty() {
                out.push((p.id.clone(), said.collect::<Vec<_>>().join("; ")));
            }
        }
        Ok(out)
    }
}
