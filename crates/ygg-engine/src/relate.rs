//! How a card fits in with the others: which one says the same, which ones it
//! replaces, and which ones disagree with it.
//!
//! What counts is when something was said, not when it arrived. So a decision
//! that arrives late can be replaced already. Nobody picks a winner when two
//! decisions disagree: both stay, and each one names the other. A proposal
//! decides nothing. It names the cards that it is about.

use crate::ask;
use crate::engine::{Engine, Loaded, ns};
use crate::left::longer;
use crate::pipeline::{Plan, Planned};
use crate::review::is_pending;
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;
use ygg_core::card::{CardContent, CardStatus, Pointer, VersionState};
use ygg_core::event::Event;
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::math::cosine;
use ygg_core::policy::AutoF32;
use ygg_core::ports::{Hit, PrKind, Relation, SearchScope};
use ygg_core::{Error, Result};

/// A card names at most this many cards of other branches.
const ELSEWHERE: usize = 3;

/// From this part of the threshold on, two cards can have to do with each other.
const NEAR: f32 = 0.8;

/// The mark of the pull request that relates cards that count again. The id of
/// such a card follows.
pub(crate) const COMPARES: &str = "compares:";

/// The mark of a pull request of the pipeline, see [`Compared`].
const COMPARED_WITH: &str = "compared-with:";

/// The counter of the cards that count again. It lives as long as the store.
const SHOWN: &str = "shown";
const FOR_EVER: Duration = Duration::from_secs(100 * 365 * 86_400);

/// What the new cards of a pull request were compared with: all cards that
/// counted when the comparison began.
pub(crate) struct Compared {
    /// The newest commit of the main branch at that time.
    pub commit: String,
    /// The number of the last card that counted again before that, see
    /// [`Shown`].
    shown: u64,
}

impl Compared {
    /// What the pull request with these marks was compared with.
    pub fn of(flags: &BTreeSet<String>) -> Option<Self> {
        let mark = flags.iter().find_map(|f| f.strip_prefix(COMPARED_WITH))?;
        let (commit, shown) = mark.split_once('#').unwrap_or((mark, ""));
        Some(Self {
            commit: commit.to_string(),
            shown: shown.parse().unwrap_or(0),
        })
    }

    /// The mark for this. It takes the place of an older one.
    pub fn mark(&self, flags: &mut BTreeSet<String>) {
        flags.retain(|f| !f.starts_with(COMPARED_WITH));
        flags.insert(format!("{COMPARED_WITH}{}#{}", self.commit, self.shown));
    }
}

/// The note about a card that counts again, for the pull requests that are open
/// then: nobody compared their cards with this one. It stays until they end.
#[derive(Serialize, Deserialize)]
struct Shown {
    /// These cards have numbers, because two machines can have two clocks.
    number: u64,
    at: DateTime<Utc>,
}

/// The note about a card that counts again, for the cards that are merged.
#[derive(Serialize, Deserialize)]
struct Returned {
    at: DateTime<Utc>,
    /// The store does not have its new pointer yet.
    soon: bool,
    /// How often the comparison failed.
    #[serde(default)]
    failed: u32,
    /// The next try is not before this.
    #[serde(default)]
    until: Option<DateTime<Utc>>,
}

/// What a card says, for the comparison with other cards.
pub(crate) struct Said<'a> {
    pub content: &'a CardContent,
    pub embedding: &'a [f32],
    /// When it was said.
    pub at: DateTime<Utc>,
    /// It was only proposed.
    pub proposed: bool,
    /// It was here before and counts again. These are the cards that it has to
    /// do with already. Others with the same time came after it.
    pub returned: Option<BTreeSet<CardId>>,
}

/// When the text of an event was said. `came` is when it came in: nothing is
/// said later than that. A source can have a wrong clock, and with its time
/// the text would win against every later decision.
pub(crate) fn said_when(event: &Event, came: DateTime<Utc>) -> DateTime<Utc> {
    event.time.min(came)
}

/// The cards that a card has to do with.
#[derive(Debug, Default)]
pub(crate) struct Related {
    /// It says the same.
    pub same: Option<CardId>,
    /// Said earlier. The card replaces them.
    pub older: Vec<CardId>,
    /// Decided later. They replaced the card before it came. The first of them
    /// comes first.
    pub newer: Vec<CardId>,
    /// They disagree with it.
    pub conflicts: Vec<CardId>,
    /// Cards that it names, because one of the two is only a proposal.
    pub names: Vec<CardId>,
    /// Proposals that name it.
    pub named_by: Vec<CardId>,
    /// Open pull requests with a similar card. The answer depends on them, so
    /// nothing was compared.
    pub waits: BTreeSet<String>,
}

/// The models compared this card while it was the newest one. Another merge can
/// have replaced it since. Then the comparison is worth nothing.
pub(crate) fn still_newest(card: &Planned, new: &CardId) -> Result<()> {
    match &card.pointer.superseded_by {
        Some(by) if by != new => Err(Error::Conflict(format!(
            "card {} was replaced while it was compared",
            card.content.id
        ))),
        _ => Ok(()),
    }
}

fn add(list: &mut Vec<CardId>, id: &CardId) {
    if !list.contains(id) {
        list.push(id.clone());
    }
}

impl Engine {
    fn duplicate_threshold(&self, l: &Loaded) -> f32 {
        match l.policy.settings.dedup.similarity_threshold {
            AutoF32::Auto => self.models.embedder.duplicate_threshold(),
            AutoF32::Value(v) => v,
        }
    }

    /// Cards that are similar by meaning, widened by a word search. The most
    /// similar one comes first. With `staged`, also the ones that other pull
    /// requests bring.
    ///
    /// A general rule and the case that breaks it can have little in common but
    /// a few words. So a decision model that reads meaning gets merged cards that
    /// are only nearly similar too, and all that the word search finds. A card of
    /// another pull request must be similar: the event waits for it.
    pub(crate) async fn similar(
        &self,
        l: &Loaded,
        content: &CardContent,
        embedding: &[f32],
        staged: bool,
    ) -> Result<Vec<Hit>> {
        let search = |staged| self.similar_in(l, content, embedding, staged);
        let mut hits = search(false).await?;
        if staged {
            // A search of its own. Texts of changes that never got their pull
            // request stay for a while, and they must not hide merged cards.
            hits.extend(search(true).await?.into_iter().filter(|h| h.staged));
        }
        hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
        Ok(hits)
    }

    async fn similar_in(
        &self,
        l: &Loaded,
        content: &CardContent,
        embedding: &[f32],
        staged: bool,
    ) -> Result<Vec<Hit>> {
        let dedup = &l.policy.settings.dedup;
        let threshold = self.duplicate_threshold(l);
        let near = NEAR * threshold;
        let reads = !staged && self.models.decider.semantic();
        let scope = SearchScope {
            staged,
            hidden: false,
        };
        let mut hits = self
            .store
            .search_vector(embedding, dedup.max_candidates * 3, scope)
            .await?;
        hits.retain(|h| h.score >= if reads { near } else { threshold });
        for h in self
            .store
            .search_text(&content.title, dedup.max_candidates, &[], scope)
            .await?
        {
            if hits.iter().any(|x| x.hash == h.hash) {
                continue;
            }
            if let Some(v) = self.store.get_version(&h.hash).await? {
                let score = cosine(embedding, &v.embedding);
                if reads || score >= near {
                    hits.push(Hit { score, ..h });
                }
            }
        }
        Ok(hits)
    }

    /// Merged cards about the same topic in other top-level branches. The new
    /// card names them, because who reads one branch does not see the others.
    pub(crate) async fn elsewhere(
        &self,
        l: &Loaded,
        batch: &Plan,
        plan: &Plan,
        card: &Planned,
        embedding: &[f32],
    ) -> Result<Vec<CardId>> {
        let max = l.policy.settings.dedup.max_candidates;
        let near = NEAR * self.duplicate_threshold(l);
        let hits = self
            .store
            .search_vector(embedding, max * 3, SearchScope::default())
            .await?;
        let top = l.tree.top_of(&card.node);
        let mut out = Vec::new();
        let mut asked = 0;
        for hit in hits.iter().filter(|h| h.score >= near) {
            if out.len() == ELSEWHERE || asked == max {
                break;
            }
            if hit.id == card.content.id || card.pointer.relations().any(|id| *id == hit.id) {
                continue;
            }
            let Some(other) = self.current(batch, plan, &hit.id).await? else {
                continue;
            };
            let counts = matches!(
                other.pointer.status,
                CardStatus::Active | CardStatus::Conflict
            );
            if !counts || other.hidden || l.tree.top_of(&other.node) == top {
                continue;
            }
            asked += 1;
            if self.same_topic(&other.content, &card.content).await? >= ask::ELSEWHERE_MIN {
                out.push(hit.id.clone());
            }
        }
        Ok(out)
    }

    /// Find what a new card has to do with the cards that are there. With
    /// `update_of`, a person said which card it changes. With `staged`, it
    /// waits for cards that other pull requests bring.
    pub(crate) async fn relate(
        &self,
        l: &Loaded,
        batch: &Plan,
        plan: &Plan,
        new: &Said<'_>,
        update_of: Option<&CardId>,
        staged: bool,
    ) -> Result<Related> {
        let mut out = Related::default();
        let mut newer = Vec::new();
        let mut seen = new.returned.clone().unwrap_or_default();
        seen.insert(new.content.id.clone());
        // What a replaced card disagreed with is compared with the new card too.
        let mut others: VecDeque<Planned> = VecDeque::new();
        if let Some(target) = update_of
            && let Some(card) = self.newest(batch, plan, target, &mut seen).await?
        {
            let at = self.said_at(batch, plan, &card.content).await?;
            if new.proposed {
                out.names.push(card.content.id);
            } else if at > new.at && card.pointer.status != CardStatus::Proposed {
                newer.push((at, card.content.id));
            } else {
                self.open_sides(batch, plan, &card, &mut seen, &mut others)
                    .await?;
                out.older.push(card.content.id);
            }
        }

        let mut similar: VecDeque<Planned> = VecDeque::new();
        for h in self.similar(l, new.content, new.embedding, staged).await? {
            if similar.len() >= l.policy.settings.dedup.max_candidates {
                break;
            }
            let planned = plan.planned.contains_key(&h.id) || batch.planned.contains_key(&h.id);
            if h.staged && !planned {
                out.waits.extend(self.staged_in(&h.hash).await?);
                continue;
            }
            // A card that was replaced leads to the one that counts now.
            similar.extend(self.newest(batch, plan, &h.id, &mut seen).await?);
        }
        if !out.waits.is_empty() {
            return Ok(out);
        }

        // A proposal that says the same, and when.
        let mut idea: Option<(DateTime<Utc>, CardId)> = None;
        while let Some(card) = others.pop_front().or_else(|| similar.pop_front()) {
            let id = &card.content.id;
            let decided = match card.pointer.status {
                _ if card.hidden => continue,
                CardStatus::Active | CardStatus::Conflict => true,
                CardStatus::Proposed => false,
                CardStatus::Superseded | CardStatus::Quarantined => continue,
            };
            let at = self.said_at(batch, plan, &card.content).await?;
            let late = at > new.at || (at == new.at && new.returned.is_some());
            let relation = if late {
                self.compare(new.content, &card.content).await?
            } else {
                self.compare(&card.content, new.content).await?
            };
            match (relation, new.proposed) {
                (Relation::Different, _) => {}
                (Relation::Same, true) => {
                    // The same idea again, or something that is decided already.
                    return Ok(Related {
                        same: Some(id.clone()),
                        ..Related::default()
                    });
                }
                (Relation::Same, false) if decided => {
                    if out.same.is_none() {
                        out.same = Some(id.clone());
                        // When this card came, it was compared with all others.
                        // Only what it disagrees with can be decided now.
                        similar.clear();
                        self.open_sides(batch, plan, &card, &mut seen, &mut others)
                            .await?;
                    }
                }
                (Relation::Same, false) if idea.is_none() => idea = Some((at, id.clone())),
                (Relation::Same, false) => out.older.push(id.clone()),
                (Relation::Update, false) if !late => {
                    self.open_sides(batch, plan, &card, &mut seen, &mut others)
                        .await?;
                    out.older.push(id.clone());
                }
                (Relation::Update, _) if late && decided => newer.push((at, id.clone())),
                (Relation::Conflict, false) if decided => out.conflicts.push(id.clone()),
                // One of the two is only a proposal: it names the other one.
                (_, true) if decided || !late => out.names.push(id.clone()),
                _ => out.named_by.push(id.clone()),
            }
        }
        newer.sort();
        if out.same.is_some() {
            // It is decided. The proposal has done its work.
            out.older.extend(idea.map(|(_, id)| id));
            newer.clear();
        } else if let Some((at, id)) = idea
            // Decided, then replaced, then proposed again: still a proposal.
            && newer.first().is_none_or(|(by, _)| *by >= at)
        {
            out.same = Some(id);
        }
        out.newer = newer.into_iter().map(|(_, id)| id).collect();
        Ok(out)
    }

    /// The cards that a card disagrees with, for a comparison.
    async fn open_sides(
        &self,
        batch: &Plan,
        plan: &Plan,
        card: &Planned,
        seen: &mut BTreeSet<CardId>,
        others: &mut VecDeque<Planned>,
    ) -> Result<()> {
        for id in &card.pointer.conflicts_with {
            others.extend(self.newest(batch, plan, id, seen).await?);
        }
        Ok(())
    }

    /// This card counts again: its quarantine ended, or what replaced it is
    /// gone. The cards that came in the meantime did not look at it, so the
    /// merge bot compares them in its next pass. The cards of open pull requests
    /// come later: each is compared right before its merge. `soon`: the store
    /// does not have its new pointer yet.
    pub(crate) async fn compare_later(&self, card: &CardId, soon: bool) -> Result<()> {
        if !soon {
            // First. Without the other note nobody comes back to this one.
            let note = json!(Shown {
                number: self.store.incr(SHOWN, 1, FOR_EVER).await?,
                at: self.now(),
            });
            self.store.kv_put(ns::SHOWN, card.as_str(), note).await?;
        }
        let note = Returned {
            at: self.now(),
            soon,
            failed: 0,
            until: None,
        };
        let note = json!(note);
        self.store.kv_put(ns::RETURNED, card.as_str(), note).await
    }

    /// What a comparison looks at that begins now, with this main branch.
    pub(crate) async fn compares_with(&self, l: &Loaded) -> Result<Compared> {
        Ok(Compared {
            commit: l.head.clone(),
            shown: self.store.incr(SHOWN, 0, FOR_EVER).await?,
        })
    }

    /// The cards that count again since a comparison began. It can have missed
    /// them. `None`: there was no comparison.
    pub(crate) async fn shown_since(
        &self,
        compared: Option<&Compared>,
    ) -> Result<BTreeSet<CardId>> {
        let mut out = BTreeSet::new();
        for (card, note) in self.store.kv_list(ns::SHOWN).await? {
            let note: Shown = serde_json::from_value(note)?;
            if compared.is_none_or(|c| c.shown < note.number) {
                out.insert(CardId::parse(&card)?);
            }
        }
        Ok(out)
    }

    /// Forget which cards count again, when each open pull request was compared
    /// after that. One that comes now began its comparison after `before`.
    pub(crate) async fn forget_shown(&self, before: DateTime<Utc>) -> Result<()> {
        let notes = self.store.kv_list(ns::SHOWN).await?;
        if notes.is_empty() {
            return Ok(());
        }
        let open = self.store.list_prs(true).await?.into_iter();
        let open = open.filter(|r| r.kind == PrKind::Ingest);
        let seen = open.map(|r| Compared::of(&r.flags).map_or(0, |c| c.shown));
        let seen = seen.min().unwrap_or(u64::MAX);
        for (card, note) in notes {
            let note: Shown = serde_json::from_value(note)?;
            if note.number <= seen && note.at < before {
                self.store.kv_delete(ns::SHOWN, &card).await?;
            }
        }
        Ok(())
    }

    /// A card could not be compared. The next pass tries it once more. After
    /// that it waits, longer each time.
    async fn compare_failed(&self, card: &str, mut note: Returned) -> Result<()> {
        note.until = (note.failed > 0).then(|| self.now() + longer(note.failed));
        note.failed = note.failed.saturating_add(1);
        self.store.kv_put(ns::RETURNED, card, json!(note)).await
    }

    /// Compare the cards that count again. What has to change comes with one
    /// pull request. The notes stay until a comparison finds nothing new.
    pub(crate) async fn compare_returned(&self) -> Result<()> {
        let returned = self.store.kv_list(ns::RETURNED).await?;
        // The comparison would miss a card that has no vector yet.
        if returned.is_empty() || self.vectors_missing().await? {
            return Ok(());
        }
        let mut open = self.store.list_prs(true).await?.into_iter();
        if open.any(|r| r.flags.iter().any(|f| f.starts_with(COMPARES))) {
            return Ok(());
        }
        let l = self.loaded();
        let nothing = Plan::default();
        let mut plan = Plan::default();
        let mut compared = Vec::new();
        for (key, note) in returned {
            let id = CardId::parse(&key)?;
            let note: Returned = serde_json::from_value(note)?;
            if note.until.is_some_and(|until| self.now() < until) {
                continue;
            }
            if note.soon {
                let new = self.now() - note.at < ChronoDuration::hours(1);
                let card = self.unchecked.get_card(&id).await?;
                if card.is_some_and(|c| c.pointer.counts()) {
                    self.compare_later(&id, false).await?;
                } else if new {
                    // A sync applies its new pointer at this moment, or does it
                    // when it goes on.
                    continue;
                }
            }
            let before = plan.planned.clone();
            match self.compare_card(&l, &nothing, &mut plan, &id).await {
                Ok(true) => compared.push((key, note)),
                Ok(false) => self.store.kv_delete(ns::RETURNED, &key).await?,
                // The models can fail for one card only. The others go on.
                Err(e) => {
                    plan.planned = before;
                    self.note_error("review.compare", &key, &e).await;
                    self.compare_failed(&key, note).await?;
                    if e.is_retryable() {
                        // They can be away. The next pass begins with others.
                        break;
                    }
                }
            }
        }
        let change = plan.into_change();
        if change.ops.is_empty() {
            return Ok(());
        }
        let seed = format!("returned:{}:{}", l.head, change.ops.len());
        let marks = compared.iter().map(|(card, _)| format!("{COMPARES}{card}"));
        let opened = self.open_planned(
            PrKind::Sweep,
            None,
            None,
            "Compare cards that count again".into(),
            "These cards count again, because a quarantine ended or because the card that replaced them is gone. Other cards came in the meantime.".into(),
            change,
            vec![],
            &seed,
            marks.collect(),
        );
        if let Err(e) = opened.await {
            for (card, note) in compared {
                self.compare_failed(&card, note).await?;
            }
            return Err(e);
        }
        Ok(())
    }

    /// Compare a merged card with the others. True when a pointer changes.
    async fn compare_card(
        &self,
        l: &Loaded,
        nothing: &Plan,
        plan: &mut Plan,
        id: &CardId,
    ) -> Result<bool> {
        let card = self.current(nothing, plan, id).await?;
        let Some(card) = card.filter(|c| c.pointer.counts() && !c.hidden) else {
            return Ok(false);
        };
        let Some(version) = self.store.get_version(&card.pointer.hash).await? else {
            return Ok(false);
        };
        let proposed = card.pointer.status == CardStatus::Proposed;
        let said = Said {
            content: &card.content,
            embedding: &version.embedding,
            at: self.said_at(nothing, plan, &card.content).await?,
            proposed,
            // Cards that it only names (`see_also`) are not among them: one of
            // the two can have been a proposal at that time.
            returned: Some(
                (card.pointer.supersedes.iter())
                    .chain(&card.pointer.conflicts_with)
                    .chain(&card.pointer.superseded_by)
                    .cloned()
                    .collect(),
            ),
        };
        let mut related = self.relate(l, nothing, plan, &said, None, false).await?;
        // The sweep merges two decisions that say the same. A proposal that is
        // decided by now has done its work.
        if let Some(same) = related.same.take().filter(|_| proposed)
            && let Some(same) = self.current(nothing, plan, &same).await?
            && same.pointer.status != CardStatus::Proposed
        {
            related.newer = vec![same.content.id];
        }
        let before = plan.planned.clone();
        self.fit_in(nothing, plan, card, &related).await?;
        let mut changed = false;
        for (id, now) in std::mem::take(&mut plan.planned) {
            let old = match before.get(&id) {
                Some(old) => Some(old.pointer.clone()),
                None => self.unchecked.get_card(&id).await?.map(|c| c.pointer),
            };
            let same = old.as_ref() == Some(&now.pointer);
            changed |= !same;
            if !same || before.contains_key(&id) {
                plan.put(now);
            }
        }
        Ok(changed)
    }

    /// Compare two cards. The decision model clears the obvious cases, the
    /// writer model decides the close ones.
    pub(crate) async fn compare(
        &self,
        first: &CardContent,
        second: &CardContent,
    ) -> Result<Relation> {
        if self.same_topic(first, second).await? < ask::SAME_TOPIC_MIN
            && !self.nearly_equal(first, second).await?
        {
            return Ok(Relation::Different);
        }
        Ok(self.models.writer.compare(first, second).await?.relation)
    }

    /// Are the vectors of two cards much closer than they must be for a
    /// comparison? Then it is no obvious case. A small decision model can be
    /// very sure and wrong: it takes "after 10 seconds" and "after 30 seconds"
    /// for two topics, and a conflict would stay unseen.
    async fn nearly_equal(&self, first: &CardContent, second: &CardContent) -> Result<bool> {
        let texts = [first.search_text(), second.search_text()];
        let similar = match self.models.embedder.embed(&texts).await.as_deref() {
            Ok([a, b]) => cosine(a, b),
            // It can be that the model never reads one of them. Then nobody
            // knows, and the writer model compares.
            _ => return Ok(true),
        };
        let threshold = self.duplicate_threshold(&self.loaded());
        Ok(similar >= threshold + (1.0 - threshold) / 2.0)
    }

    /// How sure is the decision model that two cards are about the same topic?
    /// Without a real model nobody can say no.
    async fn same_topic(&self, first: &CardContent, second: &CardContent) -> Result<f32> {
        if !self.models.decider.semantic() {
            return Ok(1.0);
        }
        let text = ask::pair(first, second);
        let answers = self
            .models
            .decider
            .decide(&text, &[ask::same_topic()])
            .await?;
        Ok(answers.first().map_or(1.0, |a| a.yes()))
    }

    /// When a card was last said to be so: the time of its newest source that
    /// decided it. While it is only a proposal, all its sources count.
    pub(crate) async fn said_at(
        &self,
        batch: &Plan,
        plan: &Plan,
        card: &CardContent,
    ) -> Result<DateTime<Utc>> {
        let mut times = Vec::new();
        for key in card.source_keys() {
            let time = match plan.said.get(key).or_else(|| batch.said.get(key)) {
                Some(time) => Some(*time),
                None => {
                    let doc = self.store.get_source(key).await?;
                    doc.and_then(|d| Some(said_when(d.event.as_ref()?, d.at)))
                }
            };
            times.extend(time.map(|t| (t, key)));
        }
        times.sort_by(|a, b| b.cmp(a));
        for (time, key) in &times {
            if !self.is_idea(&card.id, key).await? {
                return Ok(*time);
            }
        }
        Ok(times.first().map_or(card.created, |(time, _)| *time))
    }

    /// True when this event only proposed what the card says.
    pub(crate) async fn is_idea(&self, card: &CardId, event: &str) -> Result<bool> {
        let key = format!("{card}\n{event}");
        Ok(self.store.kv_get(ns::IDEA, &key).await?.is_some())
    }

    /// Remember whether an event only proposed what the card says.
    pub(crate) async fn set_idea(&self, card: &CardId, event: &str, idea: bool) -> Result<()> {
        let key = format!("{card}\n{event}");
        if idea {
            self.store.kv_put(ns::IDEA, &key, json!(true)).await
        } else {
            self.store.kv_delete(ns::IDEA, &key).await
        }
    }

    /// True when nobody decided what a card says: its sources only proposed it.
    pub(crate) async fn is_undecided(&self, card: &CardContent) -> Result<bool> {
        for key in card.source_keys() {
            if !self.is_idea(&card.id, key).await? {
                return Ok(false);
            }
        }
        Ok(card.source_keys().next().is_some())
    }

    /// The day by which somebody must decide a proposal.
    pub(crate) fn review_day(&self, proposed: DateTime<Utc>) -> NaiveDate {
        let days = self.loaded().policy.settings.proposed.review_days;
        proposed.date_naive() + chrono::Duration::days(i64::from(days))
    }

    /// The event that decided a proposal is gone, as if it never came. So the
    /// card is a proposal again. It replaces nothing and disagrees with
    /// nothing. It only names the cards that it is about.
    pub(crate) async fn undecide(
        &self,
        pointers: &mut BTreeMap<CardId, (NodeId, Pointer)>,
        card: &CardContent,
    ) -> Result<()> {
        let review_by = self.review_day(
            self.said_at(&Plan::default(), &Plan::default(), card)
                .await?,
        );
        let Some((_, p)) = pointers.get_mut(&card.id) else {
            return Ok(());
        };
        p.review_by = Some(review_by);
        let newer = p.superseded_by.clone();
        let replaced = std::mem::take(&mut p.supersedes);
        let disagreed = std::mem::take(&mut p.conflicts_with);
        for other in replaced.iter().chain(&disagreed) {
            add(&mut p.see_also, other);
        }
        p.set_usual_status();
        for id in replaced.iter().chain(&disagreed).chain(&newer) {
            if !pointers.contains_key(id) {
                let Some(other) = self.unchecked.get_card(id).await? else {
                    continue;
                };
                pointers.insert(id.clone(), (other.node, other.pointer));
            }
            let Some((_, other)) = pointers.get_mut(id).filter(|(_, p)| !p.deleted) else {
                continue;
            };
            if newer.as_ref() == Some(id) {
                // It replaced the proposal, and now also what that replaced.
                for old in &replaced {
                    add(&mut other.supersedes, old);
                }
            } else {
                other.superseded_by = match &other.superseded_by {
                    Some(by) if *by == card.id => newer.clone(),
                    by => by.clone(),
                };
                other.conflicts_with.retain(|c| *c != card.id);
                other.set_usual_status();
            }
        }
        Ok(())
    }

    /// The end of the chain of updates that this card is in. `None` when a
    /// deletion ends the chain, or when one of its cards was `seen` before.
    pub(crate) async fn newest(
        &self,
        batch: &Plan,
        plan: &Plan,
        id: &CardId,
        seen: &mut BTreeSet<CardId>,
    ) -> Result<Option<Planned>> {
        let mut next = Some(id.clone());
        while let Some(id) = next {
            if !seen.insert(id.clone()) {
                return Ok(None);
            }
            let Some(card) = self.current(batch, plan, &id).await? else {
                return Ok(None);
            };
            if card.pointer.superseded_by.is_none() {
                return Ok(Some(card));
            }
            next = card.pointer.superseded_by;
        }
        Ok(None)
    }

    /// The open pull request that staged this version.
    async fn staged_in(&self, hash: &ContentHash) -> Result<Option<String>> {
        let version = self.unchecked.get_version(hash).await?;
        let staged = version.filter(|v| v.state == VersionState::Staged);
        match staged.and_then(|v| v.pr) {
            Some(pr) if self.is_open(&pr).await? => Ok(Some(pr)),
            _ => Ok(None),
        }
    }

    /// True until a pull request is closed, or merged and in the store.
    pub(crate) async fn is_open(&self, pr: &str) -> Result<bool> {
        let record = self.store.get_pr(pr).await?;
        Ok(record.is_some_and(|r| is_pending(&r)))
    }

    /// Put a card into the plan, with everything that it has to do with.
    pub(crate) async fn fit_in(
        &self,
        batch: &Plan,
        plan: &mut Plan,
        mut card: Planned,
        related: &Related,
    ) -> Result<()> {
        let id = card.content.id.clone();
        for old in &related.older {
            self.replace(batch, plan, &mut card, old).await?;
        }
        if let Some(by) = related.newer.first() {
            // It comes late.
            if let Some(mut by) = self.current(batch, plan, by).await? {
                add(&mut by.pointer.supersedes, &id);
                card.pointer.superseded_by = Some(by.content.id.clone());
                plan.put(by);
            }
        } else {
            for other in &related.conflicts {
                if let Some(mut other) = self.current(batch, plan, other).await? {
                    still_newest(&other, &id)?;
                    add(&mut other.pointer.conflicts_with, &id);
                    other.pointer.set_usual_status();
                    add(&mut card.pointer.conflicts_with, &other.content.id);
                    plan.put(other);
                }
            }
            for other in &related.names {
                add(&mut card.pointer.see_also, other);
            }
            for idea in &related.named_by {
                if let Some(mut idea) = self.current(batch, plan, idea).await? {
                    add(&mut idea.pointer.see_also, &id);
                    plan.put(idea);
                }
            }
        }
        card.pointer.set_usual_status();
        plan.put(card);
        Ok(())
    }

    /// `card` replaces an old one. What the old one disagreed with does not
    /// disagree with it any more: [`Engine::relate`] compared that with `card`.
    async fn replace(
        &self,
        batch: &Plan,
        plan: &mut Plan,
        card: &mut Planned,
        old: &CardId,
    ) -> Result<()> {
        let Some(mut old) = self.current(batch, plan, old).await? else {
            return Ok(());
        };
        still_newest(&old, &card.content.id)?;
        let id = &old.content.id;
        card.pointer.conflicts_with.retain(|c| c != id);
        for other in std::mem::take(&mut old.pointer.conflicts_with) {
            if other != card.content.id
                && let Some(mut other) = self.current(batch, plan, &other).await?
            {
                other.pointer.conflicts_with.retain(|c| c != id);
                other.pointer.set_usual_status();
                plan.put(other);
            }
        }
        add(&mut card.pointer.supersedes, id);
        old.pointer.superseded_by = Some(card.content.id.clone());
        old.pointer.set_usual_status();
        plan.put(old);
        Ok(())
    }
}
