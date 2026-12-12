//! The write path: events from the queue become cards in a pull request.
//!
//! For each event: filter, extract, check for duplicates, place, stage the
//! text in the content store, and add pointer changes to the batch. One
//! batch of one team becomes one pull request. An event is acknowledged
//! only after its pull request exists, so a crash loses nothing.

use crate::actor::{Actor, Scope};
use crate::engine::{Engine, Loaded, ns};
use crate::walk::chunks;
use chrono::Duration as ChronoDuration;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{
    CardContent, CardRecord, CardStatus, CardVersion, Draft, DraftStatus, Pointer, VersionState,
};
use ygg_core::event::{Event, HintAction, Link};
use ygg_core::ids::{CardId, ContentHash, NodeId, sha256_hex};
use ygg_core::math::{cosine, line_diff};
use ygg_core::policy::AutoF32;
use ygg_core::ports::{
    Delivery, Hold, HoldReason, NewPr, Notice, PrKind, PrRecord, PrState, Question, Relation,
    SearchScope, SourceDoc, SourceOutcome,
};
use ygg_core::repo::{Op, Workspace};
use ygg_core::text::{detect_lang, normalize_ws, truncate_chars};
use ygg_core::{Error, Result};

/// How often an event is tried before it goes to the owner as a failed item.
const MAX_ATTEMPTS: u32 = 5;

/// What one pipeline pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PipelineReport {
    /// Events taken from the queue.
    pub events: usize,
    /// Pull requests opened.
    pub prs: Vec<String>,
    /// Events that gave cards.
    pub carded: usize,
    /// Events held for the owner.
    pub held: usize,
    /// Events dropped by the relevance filter.
    pub dropped: usize,
    /// Events seen before, or with the same text as an earlier event.
    pub skipped: usize,
    /// Events with no work information.
    pub empty: usize,
    /// Events put back to wait for another pull request.
    pub deferred: usize,
    /// Events that failed and will be tried again.
    pub failed: usize,
}

/// A card as planned in the current batch, before it is merged.
#[derive(Clone)]
struct Planned {
    node: NodeId,
    pointer: Pointer,
    content: CardContent,
}

/// The changes one event adds to a batch.
#[derive(Default)]
struct Plan {
    ops: Vec<Op>,
    staged: Vec<ContentHash>,
    planned: BTreeMap<CardId, Planned>,
    sections: Vec<String>,
    cards: Vec<CardId>,
    new: usize,
    updated: usize,
    linked: usize,
    conflicts: usize,
}

impl Plan {
    fn absorb(&mut self, other: Plan) {
        self.ops.extend(other.ops);
        self.staged.extend(other.staged);
        self.planned.extend(other.planned);
        self.sections.extend(other.sections);
        self.new += other.new;
        self.updated += other.updated;
        self.linked += other.linked;
        self.conflicts += other.conflicts;
    }
}

enum Outcome {
    Skipped,
    SameAs(String),
    Dropped(String),
    Held(String),
    Empty,
    Carded(Vec<CardId>),
    Deferred(String),
}

enum Related {
    New,
    Duplicate(CardId),
    Update(CardId),
    Conflict(Vec<CardId>),
    Defer(String),
}

impl Engine {
    /// Accept an event and put it on the queue. This is the only way in.
    pub async fn submit(&self, actor: &Actor, mut event: Event) -> Result<String> {
        if !actor.scopes.contains(&Scope::Ingest) {
            actor.require(Scope::Write)?;
            if event.source != "harness" {
                return Err(Error::Denied(
                    "only connectors can submit events for a source system; use source `harness`"
                        .into(),
                ));
            }
        }
        event.submitted_by = Some(actor.id.clone());
        if event.lang.is_none() {
            event.lang = detect_lang(&event.content);
        }
        event.validate()?;
        if self.flag("stop.ingest").await {
            return Err(Error::Unavailable(
                "ingestion is stopped by the emergency stop".into(),
            ));
        }
        let key = event.key();
        let subject = format!("ygg.events.{}", event.team_or_default());
        self.queue
            .publish(&subject, &serde_json::to_vec(&event)?, Some(&key))
            .await?;
        self.audit(
            &actor.id,
            "ingest.submit",
            &key,
            json!({ "source": event.source, "type": event.kind, "team": event.team_or_default(), "bytes": event.content.len() }),
        )
        .await;
        Ok(key)
    }

    /// One pass of the pipeline: take the waiting events, process them team
    /// by team, open one pull request per team.
    pub async fn run_pipeline(&self) -> Result<PipelineReport> {
        let mut report = PipelineReport::default();
        if self.flag("stop.ingest").await {
            return Ok(report);
        }
        let loaded = self.loaded();
        let deliveries = self
            .queue
            .pull(
                loaded.policy.settings.batch.max_events,
                Duration::from_millis(20),
            )
            .await?;
        let mut teams: BTreeMap<String, Vec<(Delivery, Event)>> = BTreeMap::new();
        for d in deliveries {
            match serde_json::from_slice::<Event>(&d.payload)
                .map_err(Error::from)
                .and_then(|e| e.validate().map(|()| e))
            {
                Ok(event) => teams
                    .entry(event.team_or_default().to_string())
                    .or_default()
                    .push((d, event)),
                Err(e) => {
                    // A message that is not an event can never succeed. Drop it, on the record.
                    self.note_error("pipeline.bad_message", &d.id, &e).await;
                    self.queue.ack(&d).await?;
                }
            }
        }
        for (team, items) in teams {
            report.events += items.len();
            self.process_batch(&loaded, &team, items, &mut report).await;
        }
        Ok(report)
    }

    async fn process_batch(
        &self,
        loaded: &Arc<Loaded>,
        team: &str,
        items: Vec<(Delivery, Event)>,
        report: &mut PipelineReport,
    ) {
        let mut batch = Plan::default();
        let mut done: Vec<(Delivery, Event, Outcome)> = Vec::new();
        for (delivery, event) in items {
            match self.process_event(loaded, &batch, &event).await {
                Ok((Outcome::Deferred(why), _)) => {
                    tracing::debug!(key = %event.key(), why, "event waits for another pull request");
                    report.deferred += 1;
                    let _ = self.queue.nack(&delivery, Duration::from_secs(30)).await;
                }
                Ok((outcome, plan)) => {
                    batch.absorb(plan);
                    done.push((delivery, event, outcome));
                }
                Err(e) if delivery.attempt < MAX_ATTEMPTS => {
                    self.note_error("pipeline.event", &event.key(), &e).await;
                    report.failed += 1;
                    let _ = self
                        .queue
                        .nack(
                            &delivery,
                            Duration::from_secs(10 * u64::from(delivery.attempt)),
                        )
                        .await;
                }
                Err(e) => {
                    // Tried enough. Give it to the owner; do not lose it.
                    self.note_error("pipeline.event_gave_up", &event.key(), &e)
                        .await;
                    match self
                        .hold_event(
                            loaded,
                            &event,
                            HoldReason::Failed,
                            &format!("failed {MAX_ATTEMPTS} times: {e}"),
                        )
                        .await
                    {
                        Ok(id) => done.push((delivery, event, Outcome::Held(id))),
                        Err(_) => {
                            let _ = self.queue.nack(&delivery, Duration::from_secs(300)).await;
                        }
                    }
                }
            }
        }

        // One pull request for the batch.
        let mut pr_id = None;
        if !batch.ops.is_empty() {
            let keys: Vec<String> = done.iter().map(|(_, e, _)| e.key()).collect();
            let authors: BTreeSet<&str> = done
                .iter()
                .filter_map(|(_, e, _)| e.submitted_by.as_deref())
                .collect();
            let author = if authors.len() == 1 {
                authors.into_iter().next().map(str::to_string)
            } else {
                None
            };
            let title = format!(
                "[{team}] {} new, {} updated, {} linked, {} in conflict",
                batch.new, batch.updated, batch.linked, batch.conflicts
            );
            let body = format!(
                "Batch of {} events for team `{team}`.\n\nGit shows only content hashes. The text below comes from the content store.\n\n{}",
                keys.len(),
                batch.sections.join("\n\n")
            );
            let seed = format!("{team}\n{}", keys.join("\n"));
            match self
                .open_change(
                    PrKind::Ingest,
                    Some(team),
                    author.as_deref(),
                    title,
                    body,
                    batch.ops,
                    batch.staged,
                    keys,
                    &seed,
                    BTreeSet::new(),
                )
                .await
            {
                Ok(record) => {
                    report.prs.push(record.id.clone());
                    pr_id = Some(record.id);
                }
                Err(e) => {
                    // No pull request: nothing is recorded, every event comes back.
                    self.note_error("pipeline.open_pr", team, &e).await;
                    report.failed += done.len();
                    for (delivery, _, _) in &done {
                        let _ = self.queue.nack(delivery, Duration::from_secs(15)).await;
                    }
                    return;
                }
            }
        }

        for (delivery, event, outcome) in done {
            let (source_outcome, keep_text) = match outcome {
                Outcome::Skipped => {
                    report.skipped += 1;
                    let _ = self.queue.ack(&delivery).await;
                    continue;
                }
                Outcome::SameAs(key) => {
                    report.skipped += 1;
                    (SourceOutcome::SameAs { key }, false)
                }
                Outcome::Dropped(reason) => {
                    report.dropped += 1;
                    (SourceOutcome::Dropped { reason }, false)
                }
                Outcome::Held(hold) => {
                    report.held += 1;
                    (SourceOutcome::Held { hold }, false)
                }
                Outcome::Empty => {
                    report.empty += 1;
                    (SourceOutcome::Empty, false)
                }
                Outcome::Carded(cards) => {
                    report.carded += 1;
                    (
                        SourceOutcome::Carded {
                            cards,
                            pr: pr_id.clone(),
                        },
                        true,
                    )
                }
                Outcome::Deferred(_) => continue,
            };
            let doc = SourceDoc {
                key: event.key(),
                content_hash: event.content_hash(),
                event: keep_text.then(|| event.clone()),
                outcome: source_outcome,
                at: self.now(),
            };
            match self.store.put_source(doc).await {
                Ok(()) => {
                    let _ = self.queue.ack(&delivery).await;
                }
                Err(e) => {
                    self.note_error("pipeline.record_source", &event.key(), &e)
                        .await;
                    let _ = self.queue.nack(&delivery, Duration::from_secs(15)).await;
                }
            }
        }
    }

    /// Run one event through the filters and plan its cards.
    async fn process_event(
        &self,
        l: &Arc<Loaded>,
        batch: &Plan,
        event: &Event,
    ) -> Result<(Outcome, Plan)> {
        let key = event.key();
        let none = Plan::default;

        // Check 1: the same event again (a retry or a resent webhook).
        if self.store.get_source(&key).await?.is_some() {
            return Ok((Outcome::Skipped, none()));
        }
        if self.store.kv_get(ns::OTR, &key).await?.is_some() {
            return Ok((Outcome::Dropped("off the record".into()), none()));
        }

        // Check 2: the same text from another tool. Link the new source, add no card.
        if let Some(orig) = self
            .store
            .find_source_by_hash(&event.content_hash())
            .await?
        {
            let mut plan = Plan::default();
            if let SourceOutcome::Carded { cards, .. } = &orig.outcome {
                for id in cards {
                    if let Some(cur) = self.current(batch, &plan, id).await? {
                        self.plan_link(&mut plan, &cur, event, "same text from another source")
                            .await?;
                    }
                }
            }
            return Ok((Outcome::SameAs(orig.key), plan));
        }

        let cleared = self.store.kv_get(ns::CLEARED, &key).await?.is_some();
        let text = match &event.title {
            Some(t) => format!("{t}\n{}", event.content),
            None => event.content.clone(),
        };

        // Rules first: credentials are held at once, known noise is dropped.
        if !cleared && l.scanner.has_secret(&text) {
            let id = self
                .hold_event(
                    l,
                    event,
                    HoldReason::Secret,
                    "the text holds something that looks like a credential",
                )
                .await?;
            return Ok((Outcome::Held(id), none()));
        }
        if l.scanner
            .should_drop(event.title.as_deref(), &event.content)
        {
            return Ok((Outcome::Dropped("matched a drop pattern".into()), none()));
        }

        // Confidential filter: if not sure, hold and ask the owner.
        if !cleared && let Some(detail) = self.confidential_check(l, &text).await? {
            let id = self
                .hold_event(l, event, HoldReason::Confidential, &detail)
                .await?;
            return Ok((Outcome::Held(id), none()));
        }

        // Relevance filter: if not sure, keep. Needs a model that reads meaning.
        if self.models.decider.semantic() && event.hints.is_none() {
            let rel = &l.policy.filters.relevance;
            let q = Question::yes_no("irrelevant", &rel.prompt);
            let mut least = 1.0f32;
            for chunk in chunks(&text, 6000) {
                let a = self
                    .models
                    .decider
                    .decide(&chunk, std::slice::from_ref(&q))
                    .await?;
                least = least.min(a.first().map_or(0.0, |a| a.yes()));
                if least < rel.drop_threshold {
                    break;
                }
            }
            if least >= rel.drop_threshold {
                return Ok((
                    Outcome::Dropped(format!("not work-related (probability {least:.2})")),
                    none(),
                ));
            }
        }

        let mut plan = Plan::default();
        let hints = event.hints.clone().unwrap_or_default();

        // A participant confirms an existing card.
        if hints.action == HintAction::Confirm {
            let id = hints
                .card
                .clone()
                .ok_or_else(|| Error::invalid("confirm needs a card id"))?;
            let cur = self
                .current(batch, &plan, &id)
                .await?
                .ok_or_else(|| Error::not_found(format!("card {id}")))?;
            self.plan_link(&mut plan, &cur, event, "confirmed by a participant")
                .await?;
            return Ok((Outcome::Carded(vec![id]), plan));
        }

        let drafts = self.models.writer.extract(event).await?;
        if drafts.is_empty() {
            return Ok((Outcome::Empty, none()));
        }
        let force_update = (hints.action == HintAction::Update)
            .then(|| hints.card.clone())
            .flatten();
        for (i, draft) in drafts.into_iter().enumerate() {
            let target = if i == 0 { force_update.clone() } else { None };
            match self
                .plan_draft(l, batch, &mut plan, event, draft, target)
                .await?
            {
                None => {}
                Some(why) => {
                    // Text staged for this event so far is orphaned; the cleanup job removes it.
                    return Ok((Outcome::Deferred(why), none()));
                }
            }
        }
        let cards = plan.cards.clone();
        Ok((Outcome::Carded(cards), plan))
    }

    /// The confidential filter. Gives a detail text when the event must be held.
    async fn confidential_check(&self, l: &Loaded, text: &str) -> Result<Option<String>> {
        let f = &l.policy.filters.confidential;
        let mut best: BTreeMap<String, f32> = BTreeMap::new();
        for topic in l.scanner.keyword_topics(text) {
            best.insert(topic, f.keyword_floor);
        }
        let questions: Vec<Question> = f
            .topics
            .iter()
            .map(|t| Question::yes_no(&t.id, &t.prompt))
            .collect();
        // A stand-in model that reads word overlap cannot judge a topic.
        // With it, the keywords and the credential patterns do the work.
        if !questions.is_empty() && self.models.confidential.semantic() {
            for chunk in chunks(text, 6000) {
                for a in self.models.confidential.decide(&chunk, &questions).await? {
                    let p = a.yes();
                    let slot = best.entry(a.id).or_insert(0.0);
                    *slot = slot.max(p);
                }
            }
        }
        let top = best.into_iter().max_by(|a, b| a.1.total_cmp(&b.1));
        Ok(top
            .filter(|(_, p)| *p >= f.hold_threshold)
            .map(|(topic, p)| format!("topic {topic}, probability {p:.2}")))
    }

    /// Hold an event for its owner. The text waits in the hold, nowhere else.
    pub(crate) async fn hold_event(
        &self,
        l: &Loaded,
        event: &Event,
        reason: HoldReason,
        detail: &str,
    ) -> Result<String> {
        let id = format!("hold-{}", uuid::Uuid::now_v7().simple());
        let owner = event.team_or_default().to_string();
        let hold = Hold {
            id: id.clone(),
            reason,
            detail: detail.to_string(),
            owner: owner.clone(),
            team: owner.clone(),
            event: Some(event.clone()),
            cards: vec![],
            created: self.now(),
            expires: self.now()
                + ChronoDuration::hours(i64::from(l.policy.settings.retention.hold_hours)),
        };
        self.store.put_hold(hold).await?;
        self.audit(
            "pipeline",
            "hold.create",
            &id,
            json!({ "reason": reason, "detail": detail, "event": event.key() }),
        )
        .await;
        self.notifier
            .notify(Notice {
                kind: "hold".into(),
                to: owner,
                title: format!("An item waits for your decision ({detail})"),
                detail: json!({ "hold": id, "reason": reason, "event": event.key() }),
            })
            .await;
        Ok(id)
    }

    /// The newest state of a card: planned in this batch, or merged.
    async fn current(&self, batch: &Plan, plan: &Plan, id: &CardId) -> Result<Option<Planned>> {
        if let Some(p) = plan.planned.get(id).or_else(|| batch.planned.get(id)) {
            return Ok(Some(p.clone()));
        }
        Ok(self.store.get_card(id).await?.map(
            |CardRecord {
                 content,
                 pointer,
                 node,
                 ..
             }| Planned {
                node,
                pointer,
                content,
            },
        ))
    }

    /// Stage a content version now, so that later events of the same batch
    /// (and other workers) can see it in the duplicate check.
    async fn stage(
        &self,
        plan: &mut Plan,
        content: &CardContent,
        embedding: Vec<f32>,
    ) -> Result<ContentHash> {
        let version = CardVersion::staged(content.clone(), embedding, self.now());
        let hash = version.hash.clone();
        self.store.put_version(version).await?;
        plan.staged.push(hash.clone());
        Ok(hash)
    }

    /// Add the links and people of an event to an existing card (no new card).
    async fn plan_link(
        &self,
        plan: &mut Plan,
        cur: &Planned,
        event: &Event,
        why: &str,
    ) -> Result<()> {
        let mut content = cur.content.clone();
        content.links.extend(event.links.iter().cloned());
        let confirm = event
            .hints
            .as_ref()
            .is_some_and(|h| h.action == HintAction::Confirm);
        if confirm {
            // A confirmation adds a person, not a source: its text makes no claim.
            let who = event
                .submitted_by
                .clone()
                .unwrap_or_else(|| "unknown".into());
            content.links.push(Link::new("confirmed-by", who.clone()));
            content.people.push(who);
        } else {
            content.links.push(Link::source(&event.key()));
        }
        content.people.extend(event.people.iter().cloned());
        let content = content.normalized()?;
        if content == cur.content {
            plan.cards.push(cur.content.id.clone());
            return Ok(());
        }
        // The search text did not change, so the embedding stays the same.
        let embedding = self
            .store
            .get_version(&cur.pointer.hash)
            .await?
            .map(|v| v.embedding)
            .unwrap_or_default();
        let mut pointer = cur.pointer.clone();
        pointer.hash = self.stage(plan, &content, embedding).await?;
        plan.sections.push(format!(
            "### Linked: `{}` {}\nFrom `{}` ({why}).",
            content.id,
            content.title,
            event.key()
        ));
        plan.ops.push(Op::PutCard {
            node: cur.node.clone(),
            pointer: pointer.clone(),
        });
        plan.planned.insert(
            content.id.clone(),
            Planned {
                node: cur.node.clone(),
                pointer,
                content,
            },
        );
        plan.cards.push(cur.content.id.clone());
        plan.linked += 1;
        Ok(())
    }

    /// Turn one draft into planned changes. Gives a reason when the event must wait.
    async fn plan_draft(
        &self,
        l: &Arc<Loaded>,
        batch: &Plan,
        plan: &mut Plan,
        event: &Event,
        draft: Draft,
        force_update: Option<CardId>,
    ) -> Result<Option<String>> {
        let key = event.key();
        let lang = draft
            .lang
            .clone()
            .or_else(|| event.lang.clone())
            .or_else(|| detect_lang(&draft.what))
            .unwrap_or_else(|| "und".into());
        let mut links = event.links.clone();
        links.push(Link::source(&key));
        let content = CardContent {
            id: CardId::derive(
                event.time.date_naive(),
                &format!("{key}#{}", normalize_ws(&draft.title).to_lowercase()),
            ),
            kind: draft.kind,
            title: draft.title.clone(),
            lang,
            what: draft.what.clone(),
            why: draft.why.clone(),
            decided: draft.decided,
            context: draft.context.clone(),
            owner: draft
                .owner
                .clone()
                .unwrap_or_else(|| event.team_or_default().to_string()),
            people: event.people.clone(),
            links,
            created: self.now(),
        }
        .normalized()?;
        let embedding = self
            .models
            .embedder
            .embed(&[content.search_text()])
            .await?
            .pop()
            .unwrap_or_default();

        let related = match force_update {
            Some(target) => Related::Update(target),
            None => self.relate(l, batch, plan, &content, &embedding).await?,
        };
        let proposed = draft.status == DraftStatus::Proposed;
        let review_by = proposed.then(|| {
            event.time.date_naive()
                + ChronoDuration::days(i64::from(l.policy.settings.proposed.review_days))
        });
        let source_line = |c: &CardContent| {
            c.links
                .iter()
                .map(|l| format!("{}: {}", l.kind, l.target))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let describe = |c: &CardContent, status: CardStatus| {
            format!(
                "- **what:** {}\n- **why:** {}\n- status: {} · kind: {} · owner: {} · lang: {}\n- sources: {}",
                truncate_chars(&c.what, 1500),
                if c.why.is_empty() {
                    "(not given)".to_string()
                } else {
                    truncate_chars(&c.why, 800)
                },
                status.as_str(),
                c.kind.as_str(),
                c.owner,
                c.lang,
                source_line(c)
            )
        };

        match related {
            Related::Defer(why) => return Ok(Some(why)),
            Related::Duplicate(of) => {
                let cur = self
                    .current(batch, plan, &of)
                    .await?
                    .ok_or_else(|| Error::Conflict(format!("card {of} vanished")))?;
                self.plan_link(plan, &cur, event, "the same decision again")
                    .await?;
            }
            Related::New => {
                let node = self.place(&l.tree, &content.search_text()).await?;
                let status = if proposed {
                    CardStatus::Proposed
                } else {
                    CardStatus::Active
                };
                let hash = self.stage(plan, &content, embedding).await?;
                let mut pointer = Pointer::new(content.id.clone(), hash, status);
                pointer.review_by = review_by;
                let path = l.tree.path_titles(&node).join(" / ");
                plan.sections.push(format!(
                    "### New: {} (`{}`) → {path}\n{}",
                    content.title,
                    content.id,
                    describe(&content, status)
                ));
                plan.ops.push(Op::PutCard {
                    node: node.clone(),
                    pointer: pointer.clone(),
                });
                plan.cards.push(content.id.clone());
                plan.planned.insert(
                    content.id.clone(),
                    Planned {
                        node,
                        pointer,
                        content,
                    },
                );
                plan.new += 1;
            }
            Related::Update(of) => {
                let cur = self
                    .current(batch, plan, &of)
                    .await?
                    .ok_or_else(|| Error::not_found(format!("card {of}")))?;
                let hash = self.stage(plan, &content, embedding).await?;
                if proposed {
                    // A proposal to change a decision does not replace it yet.
                    let mut pointer = Pointer::new(content.id.clone(), hash, CardStatus::Proposed);
                    pointer.review_by = review_by;
                    pointer.see_also = vec![of.clone()];
                    plan.sections.push(format!(
                        "### Proposed change: {} (`{}`) to `{of}` {}\n{}",
                        content.title,
                        content.id,
                        cur.content.title,
                        describe(&content, CardStatus::Proposed)
                    ));
                    plan.ops.push(Op::PutCard {
                        node: cur.node.clone(),
                        pointer: pointer.clone(),
                    });
                    plan.planned.insert(
                        content.id.clone(),
                        Planned {
                            node: cur.node.clone(),
                            pointer,
                            content: content.clone(),
                        },
                    );
                    plan.new += 1;
                } else {
                    let mut pointer = Pointer::new(content.id.clone(), hash, CardStatus::Active);
                    pointer.supersedes = vec![of.clone()];
                    let mut old = cur.pointer.clone();
                    old.status = CardStatus::Superseded;
                    old.superseded_by = Some(content.id.clone());
                    plan.sections.push(format!(
                        "### Update: {} (`{}`) supersedes `{of}`\n```diff\n{}```\n{}",
                        content.title,
                        content.id,
                        line_diff(&cur.content.what, &content.what),
                        describe(&content, CardStatus::Active)
                    ));
                    plan.ops.push(Op::PutCard {
                        node: cur.node.clone(),
                        pointer: pointer.clone(),
                    });
                    plan.ops.push(Op::PutCard {
                        node: cur.node.clone(),
                        pointer: old.clone(),
                    });
                    plan.planned.insert(
                        content.id.clone(),
                        Planned {
                            node: cur.node.clone(),
                            pointer,
                            content: content.clone(),
                        },
                    );
                    plan.planned.insert(
                        of.clone(),
                        Planned {
                            node: cur.node.clone(),
                            pointer: old,
                            content: cur.content.clone(),
                        },
                    );
                    plan.updated += 1;
                }
                plan.cards.push(content.id.clone());
            }
            Related::Conflict(with) => {
                let node = self.place(&l.tree, &content.search_text()).await?;
                let hash = self.stage(plan, &content, embedding).await?;
                let status = if proposed {
                    CardStatus::Proposed
                } else {
                    CardStatus::Conflict
                };
                let mut pointer = Pointer::new(content.id.clone(), hash, status);
                pointer.review_by = review_by;
                if proposed {
                    pointer.see_also = with.clone();
                } else {
                    pointer.conflicts_with = with.clone();
                }
                let mut titles = Vec::new();
                for other_id in &with {
                    let Some(other) = self.current(batch, plan, other_id).await? else {
                        continue;
                    };
                    titles.push(format!("`{other_id}` {}", other.content.title));
                    if !proposed {
                        // Never pick a winner. Keep both sides and mark both.
                        let mut p = other.pointer.clone();
                        p.status = CardStatus::Conflict;
                        if !p.conflicts_with.contains(&content.id) {
                            p.conflicts_with.push(content.id.clone());
                        }
                        plan.ops.push(Op::PutCard {
                            node: other.node.clone(),
                            pointer: p.clone(),
                        });
                        plan.planned.insert(
                            other_id.clone(),
                            Planned {
                                node: other.node,
                                pointer: p,
                                content: other.content,
                            },
                        );
                    }
                }
                plan.sections.push(format!(
                    "### Conflict: {} (`{}`) disagrees with {}\nBoth sides are kept.\n{}",
                    content.title,
                    content.id,
                    titles.join(", "),
                    describe(&content, status)
                ));
                plan.ops.push(Op::PutCard {
                    node: node.clone(),
                    pointer: pointer.clone(),
                });
                plan.cards.push(content.id.clone());
                plan.planned.insert(
                    content.id.clone(),
                    Planned {
                        node,
                        pointer,
                        content,
                    },
                );
                if proposed {
                    plan.new += 1;
                } else {
                    plan.conflicts += 1;
                }
            }
        }
        Ok(None)
    }

    /// Checks 3 and 4 of the duplicate detection: find similar cards, then
    /// compare the new card with each of them.
    async fn relate(
        &self,
        l: &Loaded,
        batch: &Plan,
        plan: &Plan,
        content: &CardContent,
        embedding: &[f32],
    ) -> Result<Related> {
        let dedup = &l.policy.settings.dedup;
        let threshold = match dedup.similarity_threshold {
            AutoF32::Auto => self.models.embedder.duplicate_threshold(),
            AutoF32::Value(v) => v,
        };
        let scope = SearchScope {
            staged: true,
            hidden: false,
        };

        // Check 3: similar cards by meaning, widened by a word search.
        let mut hits = self
            .store
            .search_vector(embedding, dedup.max_candidates * 3, scope)
            .await?;
        hits.retain(|h| h.score >= threshold);
        for h in self
            .store
            .search_text(&content.title, dedup.max_candidates, scope)
            .await?
        {
            if hits.iter().any(|x| x.hash == h.hash) {
                continue;
            }
            if let Some(v) = self.store.get_version(&h.hash).await? {
                let score = cosine(embedding, &v.embedding);
                if score >= 0.8 * threshold {
                    hits.push(ygg_core::ports::Hit { score, ..h });
                }
            }
        }
        hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));

        let mut candidates: Vec<CardContent> = Vec::new();
        let mut seen = BTreeSet::new();
        for h in hits {
            if h.id == content.id || !seen.insert(h.id.clone()) {
                continue;
            }
            if h.staged {
                let planned = plan.planned.get(&h.id).or_else(|| batch.planned.get(&h.id));
                match planned {
                    Some(p) => candidates.push(p.content.clone()),
                    None => {
                        // Staged by another open pull request: wait for it, then compare.
                        let version = self.store.get_version(&h.hash).await?;
                        if let Some(pr) = version
                            .filter(|v| v.state == VersionState::Staged)
                            .and_then(|v| v.pr)
                        {
                            let open = self
                                .store
                                .get_pr(&pr)
                                .await?
                                .is_some_and(|r| r.state == PrState::Open);
                            if open {
                                return Ok(Related::Defer(format!(
                                    "a similar card waits in pull request {pr}"
                                )));
                            }
                        }
                    }
                }
            } else if matches!(
                h.status,
                Some(CardStatus::Active | CardStatus::Proposed | CardStatus::Conflict)
            ) {
                // The planned state wins when this batch already changed the card.
                match self.current(batch, plan, &h.id).await? {
                    Some(p) if p.pointer.status != CardStatus::Superseded => {
                        candidates.push(p.content)
                    }
                    _ => {}
                }
            }
            if candidates.len() >= dedup.max_candidates {
                break;
            }
        }

        // Check 4: compare. The decision model clears the obvious cases, the
        // writer model decides the close ones.
        let mut update = None;
        let mut conflicts = Vec::new();
        for existing in candidates {
            if self.models.decider.semantic() {
                let state = format!(
                    "A: {}\n{}\n\nB: {}\n{}",
                    existing.title, existing.what, content.title, content.what
                );
                let q = Question::yes_no(
                    "same_topic",
                    "Are text A and text B about the same decision or the same topic?",
                );
                let a = self
                    .models
                    .decider
                    .decide(&state, std::slice::from_ref(&q))
                    .await?;
                if a.first().is_some_and(|a| a.yes() < 0.15) {
                    continue;
                }
            }
            match self
                .models
                .writer
                .compare(&existing, content)
                .await?
                .relation
            {
                Relation::Same => return Ok(Related::Duplicate(existing.id)),
                Relation::Update => {
                    update.get_or_insert(existing.id);
                }
                Relation::Conflict => conflicts.push(existing.id),
                Relation::Different => {}
            }
        }
        Ok(match (update, conflicts.is_empty()) {
            (Some(of), _) => Related::Update(of),
            (None, false) => Related::Conflict(conflicts),
            (None, true) => Related::New,
        })
    }

    /// Open a pull request for a list of operations and record it.
    pub(crate) async fn open_change(
        &self,
        kind: PrKind,
        team: Option<&str>,
        author: Option<&str>,
        title: String,
        body: String,
        ops: Vec<Op>,
        staged: Vec<ContentHash>,
        sources: Vec<String>,
        seed: &str,
        flags: BTreeSet<String>,
    ) -> Result<PrRecord> {
        let l = self.loaded();
        let mut ws = Workspace::new(l.tree.clone());
        for path in Workspace::needed_paths(&l.tree, &ops) {
            let content = self.forge.read(&l.head, &path).await?;
            ws.load(path, content);
        }
        ws.apply_all(&ops)?;
        let changes = ws.changes();
        if changes.is_empty() {
            return Err(Error::invalid("the change has no effect"));
        }
        let branch = format!(
            "ygg/{}/{}",
            kind.as_str(),
            &sha256_hex(seed.as_bytes())[..12]
        );
        let new = |branch: String| NewPr {
            branch,
            base: l.head.clone(),
            title: title.clone(),
            body: body.clone(),
            message: format!("{title}\n\nMade by Yggdrasil ({}).", kind.as_str()),
            author: author.map(str::to_string),
            changes: changes.clone(),
        };
        let info = match self.forge.open_pr(new(branch.clone())).await {
            Ok(info) => info,
            Err(Error::Conflict(_)) => match self.forge.find_pr(&branch).await? {
                // The same batch was opened before a crash. Adopt it.
                Some(info)
                    if info.state == PrState::Open
                        && self.store.get_pr(&info.id).await?.is_none() =>
                {
                    info
                }
                _ => {
                    self.forge
                        .open_pr(new(format!(
                            "{branch}-{}",
                            &uuid::Uuid::new_v4().simple().to_string()[..6]
                        )))
                        .await?
                }
            },
            Err(e) => return Err(e),
        };
        let record = PrRecord {
            id: info.id.clone(),
            branch: info.branch.clone(),
            kind,
            team: team.map(str::to_string),
            author: author.map(str::to_string),
            title,
            state: PrState::Open,
            level: l.policy.levels.lowest().to_string(),
            reasons: vec![],
            ops,
            staged: staged.clone(),
            sources,
            reviews: vec![],
            created: self.now(),
            waiting_since: self.now(),
            merged_commit: None,
            applied: false,
            replaced_by: None,
            rebuilds: 0,
            head: info.head_commit.clone(),
            flags,
        };
        self.store.put_pr(&record).await?;
        for hash in &staged {
            self.store.set_version_pr(hash, Some(&record.id)).await?;
        }
        self.audit(
            author.unwrap_or("pipeline"),
            "pr.open",
            &record.id,
            json!({ "kind": kind.as_str(), "team": team, "branch": record.branch, "ops": record.ops.len() }),
        )
        .await;
        Ok(record)
    }
}
