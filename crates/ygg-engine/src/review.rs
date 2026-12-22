//! The merge bot. It reads what a pull request really changes, checks the
//! structure, sets the escalation level, collects the approvals that the
//! level needs, and merges. It never trusts a pull request description.

use crate::ask;
use crate::asked::{Asked, Check};
use crate::engine::{Engine, Loaded, Reviewer, ns};
use crate::keep::Lease;
use crate::pipeline::{OUR_BRANCHES, branch_of};
use chrono::Duration as ChronoDuration;
use futures::StreamExt as _;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{CardContent, CardStatus, Pointer};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::math::line_diff;
use ygg_core::policy::{ApprovalState, Approver, AutoF32, Policy, Review, approval_state};
use ygg_core::ports::{
    Hold, HoldReason, Merged, Notice, PrInfo, PrKind, PrRecord, PrState, Relation, SearchScope,
    SourceOutcome,
};
use ygg_core::repo::{CardsFile, FileChange, Op, PrDiff};
use ygg_core::rules::{Facts, known_facts};
use ygg_core::text::truncate_chars;
use ygg_core::tree::{RepoPath, Tree, classify};
use ygg_core::{Error, Result};

/// How long the merge bot waits until the events of a pull request are on
/// record. Normally this takes less than a second. After a crash the queue
/// delivers them again, after five minutes at most.
const RECORDING_MINUTES: i64 = 10;
/// The mark of a pull request whose events are all on record.
const ON_RECORD: &str = "on-record";

/// What one pass of the merge bot did.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReviewReport {
    /// Pull requests merged in this pass.
    pub merged: Vec<String>,
    /// Pull requests closed without a merge.
    pub rejected: Vec<String>,
    /// Pull requests that still wait (for a person, a model or a later pass).
    pub waiting: Vec<String>,
    /// Pull requests that moved one level up.
    pub escalated: Vec<String>,
    /// Pull requests replaced by a rebuilt one: (old, new).
    pub rebuilt: Vec<(String, String)>,
}

/// The files of a pull request before and after, and the diff.
pub(crate) struct Loaded2 {
    pub diff: PrDiff,
    pub before: BTreeMap<String, Vec<u8>>,
    pub after: BTreeMap<String, Vec<u8>>,
}

/// Why cards leave a pull request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Leave {
    /// The sources do not support them. Their owner decides.
    Held,
    /// Their events are processed again.
    Again,
}

/// The two contents differ only in links and people.
fn source_only(before: &CardContent, after: &CardContent) -> bool {
    let strip = |c: &CardContent| {
        let mut c = c.clone();
        c.links.clear();
        c.people.clear();
        c
    };
    strip(before) == strip(after)
}

/// The cards that a pointer names.
fn relations(p: &Pointer) -> impl Iterator<Item = &CardId> {
    p.supersedes
        .iter()
        .chain(&p.conflicts_with)
        .chain(&p.see_also)
        .chain(&p.superseded_by)
}

/// Three-way merge of one pointer: `main` moved while the pull request
/// changed `before` into `after`. `None` means both changed the same field.
fn merge_pointer(before: &Pointer, after: &Pointer, main: &Pointer) -> Option<Pointer> {
    if main == before {
        return Some(after.clone());
    }
    if main == after {
        return Some(main.clone());
    }
    let mut out = main.clone();
    macro_rules! field {
        ($f:ident) => {
            if after.$f != before.$f {
                if main.$f != before.$f && main.$f != after.$f {
                    return None;
                }
                out.$f = after.$f.clone();
            }
        };
    }
    field!(hash);
    field!(status);
    field!(supersedes);
    field!(superseded_by);
    field!(see_also);
    field!(conflicts_with);
    field!(review_by);
    field!(deleted);
    field!(note);
    Some(out)
}

impl Engine {
    /// One pass of the merge bot over all pending pull requests.
    pub async fn run_review(&self) -> Result<ReviewReport> {
        let mut report = ReviewReport::default();
        let Some(lease) = Lease::take(self.store.clone(), "review", &self.instance).await? else {
            return Ok(report);
        };
        // Someone merged in the forge, or pushed: bring the store in line first.
        let head = self.forge.head().await?;
        let synced = self
            .store
            .kv_get(ns::SYNC, "main")
            .await?
            .and_then(|v| v.as_str().map(str::to_string));
        if head.is_some() && head != synced {
            self.sync().await?;
        }
        self.adopt_unknown().await?;
        // An earlier pass can have stopped before it sent them.
        if let Err(e) = self.send_again().await {
            self.note_error("review.send_again", "", &e).await;
        }
        for record in self.store.list_prs(true).await? {
            if lease.lost() {
                break;
            }
            if let Err(e) = self.review_pr(&record.id, &mut report).await {
                self.note_error("review", &record.id, &e).await;
                report.waiting.push(record.id);
            }
        }
        Ok(report)
    }

    /// Pull requests that someone opened in the forge directly.
    async fn adopt_unknown(&self) -> Result<()> {
        let mut unknown = BTreeSet::new();
        for info in self.forge.open_prs().await? {
            if self.store.get_pr(&info.id).await?.is_some() {
                continue;
            }
            if info.branch.starts_with(OUR_BRANCHES) && !self.was_unknown(&info.id) {
                // One of ours. We open it in the forge first and put it on
                // record after that. If the next pass does not know it either,
                // a process stopped in between.
                unknown.insert(info.id);
                continue;
            }
            self.adopt_external(&info).await?;
        }
        *self.unknown.lock().unwrap_or_else(|p| p.into_inner()) = unknown;
        Ok(())
    }

    fn was_unknown(&self, pr: &str) -> bool {
        self.unknown
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(pr)
    }

    async fn adopt_external(&self, info: &PrInfo) -> Result<()> {
        let l = self.loaded();
        let record = PrRecord {
            id: info.id.clone(),
            branch: info.branch.clone(),
            kind: PrKind::External,
            team: None,
            author: None,
            title: info.title.clone(),
            state: PrState::Open,
            level: l.policy.levels.lowest().to_string(),
            reasons: vec![],
            ops: vec![],
            staged: vec![],
            sources: vec![],
            reviews: vec![],
            created: self.now(),
            waiting_since: self.now(),
            merged_commit: None,
            applied: false,
            replaced_by: None,
            rebuilds: 0,
            head: info.head_commit.clone(),
            earlier_heads: vec![],
            flags: BTreeSet::new(),
        };
        self.store.put_pr(&record).await?;
        self.audit(
            "merge-bot",
            "pr.adopt",
            &record.id,
            json!({ "branch": record.branch }),
        )
        .await;
        Ok(())
    }

    async fn review_pr(&self, id: &str, report: &mut ReviewReport) -> Result<()> {
        // The list of this pass can be old by now.
        let Some(mut record) = self.store.get_pr(id).await? else {
            return Ok(());
        };
        if record.applied || record.state == PrState::Closed {
            return Ok(());
        }
        if self.in_recording(&mut record).await? {
            report.waiting.push(record.id);
            return Ok(());
        }
        let info = self.forge.get_pr(&record.id).await?;
        match info.state {
            PrState::Merged => {
                // Merged by us before a crash, or by a person in the forge.
                record.state = PrState::Merged;
                record.merged_commit = info.merged_commit.clone();
                self.finish_merge(&mut record).await?;
                report.merged.push(record.id.clone());
            }
            // A rebuild that stopped half way: this one only has to close.
            _ if record.replaced_by.is_some() => {
                self.hand_over(&record).await?;
                if info.state == PrState::Open {
                    self.forge.close(&record.id).await?;
                }
                record.state = PrState::Closed;
                self.store.put_pr(&record).await?;
            }
            PrState::Closed => {
                self.on_closed(&mut record, "closed in the forge").await?;
                report.rejected.push(record.id.clone());
            }
            PrState::Open => self.review_open(record, info, report).await?,
        }
        Ok(())
    }

    /// The pipeline opens a pull request, then it records the events. Until
    /// all of them are on record, their outcome could get lost.
    async fn in_recording(&self, record: &mut PrRecord) -> Result<bool> {
        if record.kind != PrKind::Ingest || record.flags.contains(ON_RECORD) {
            return Ok(false);
        }
        let mut complete = true;
        for key in &record.sources {
            complete = match self.store.get_source(key).await? {
                Some(doc) => !self.comes_again(&doc).await?,
                None => false,
            };
            if !complete {
                break;
            }
        }
        let mut waits = self.recording.lock().unwrap_or_else(|p| p.into_inner());
        if !complete {
            let now = self.now();
            let since = *waits.entry(record.id.clone()).or_insert(now);
            if now - since < ChronoDuration::minutes(RECORDING_MINUTES) {
                return Ok(true);
            }
            tracing::warn!(pr = %record.id, "some events of this pull request never got on record");
        }
        waits.remove(&record.id);
        record.flags.insert(ON_RECORD.into());
        Ok(false)
    }

    /// What belongs to a replaced pull request goes to the new one.
    async fn hand_over(&self, old: &PrRecord) -> Result<()> {
        if let Some(new) = &old.replaced_by
            && let Some(new) = self.store.get_pr(new).await?
        {
            self.move_sources(&old.id, &new).await?;
            self.move_votes(old, &new).await?;
        }
        Ok(())
    }

    /// Read the changed files of a pull request, before and after.
    pub(crate) async fn load_diff(&self, info: &PrInfo) -> Result<Loaded2> {
        let mut before = BTreeMap::new();
        let mut after = BTreeMap::new();
        for path in self.forge.pr_paths(&info.id).await? {
            if let Some(b) = self.forge.read(&info.base_commit, &path).await? {
                before.insert(path.clone(), b);
            }
            if let Some(a) = self.forge.read(&info.head_commit, &path).await? {
                after.insert(path, a);
            }
        }
        Ok(Loaded2 {
            diff: PrDiff::from_files(&before, &after),
            before,
            after,
        })
    }

    async fn review_open(
        &self,
        mut record: PrRecord,
        info: PrInfo,
        report: &mut ReviewReport,
    ) -> Result<()> {
        if self.flag("stop.merge").await? {
            report.waiting.push(record.id);
            return Ok(());
        }
        let l = self.loaded();
        if info.head_commit != record.head {
            // New commits that we did not make: earlier approvals no longer count.
            record.reviews.clear();
            record.earlier_heads.clear();
            record.head = info.head_commit.clone();
        }
        self.take_votes(&mut record).await?;
        let files = self.load_diff(&info).await?;
        let diff = &files.diff;
        if diff.is_empty() {
            self.forge
                .comment(&record.id, "Nothing is left to merge. Closing.")
                .await?;
            self.forge.close(&record.id).await?;
            self.on_closed(&mut record, "no changes left").await?;
            report.rejected.push(record.id);
            return Ok(());
        }

        // 1. Structure.
        let violations = self.validate(&l, diff).await?;
        if !violations.is_empty() {
            let text = format!(
                "This change is not valid and cannot merge:\n\n- {}",
                violations.join("\n- ")
            );
            self.forge.comment(&record.id, &text).await?;
            self.forge.close(&record.id).await?;
            self.audit(
                "merge-bot",
                "pr.reject",
                &record.id,
                json!({ "violations": violations }),
            )
            .await;
            self.on_closed(&mut record, "structure check failed")
                .await?;
            report.rejected.push(record.id);
            return Ok(());
        }
        record.ops = diff.to_ops();

        // 2. Level: the highest of the rules, the AI and the level so far.
        let mut asked = self.asked(&record.id).await?;
        let assessed = self.assess(&l, &record, diff, &mut asked).await;
        self.keep_asked(&record.id, &mut asked).await?;
        let (facts, notes, ai_level) = assessed?;
        let decision = l.policy.levels.evaluate(&facts)?;
        let mut level = l
            .policy
            .levels
            .max(&record.level, &decision.level)
            .to_string();
        let mut reasons = decision.reasons;
        reasons.extend(notes);
        if let Some(ai) = ai_level
            && l.policy.levels.rank(&ai) > l.policy.levels.rank(&level)
        {
            reasons.push(format!("the decision model raised the level to {ai}"));
            level = ai;
        }
        if level != record.level {
            record.level = level;
            record.waiting_since = self.now();
        }
        record.reasons = reasons;

        // 3. Reviews by the AI reviewers of this level.
        let spec = l.policy.levels.spec(&record.level).clone();
        for approver in &spec.approve {
            let Approver::Ai(name) = approver else {
                continue;
            };
            if record.reviews.iter().any(|r| &r.approver == approver) {
                continue;
            }
            let Some(reviewer) = self.models.reviewers.get(name) else {
                let note = format!("reviewer ai:{name} is not configured");
                if !record.reasons.contains(&note) {
                    record.reasons.push(note);
                }
                continue;
            };
            let (review, card_issues) = self
                .ai_review(reviewer, approver, &record.id, diff, &mut asked)
                .await?;
            if !card_issues.is_empty() {
                // Merge what is verified. Hold the rest for the owner.
                self.drop_cards(&mut record, &files, &card_issues, Leave::Held)
                    .await?;
                self.store.put_pr(&record).await?;
                report.waiting.push(record.id);
                return Ok(());
            }
            record.reviews.push(review);
            // The next reviewer can fail. This review stays.
            self.store.put_pr(&record).await?;
        }

        // 4. Decide. People can have voted while the models read.
        self.take_votes(&mut record).await?;
        match approval_state(&spec, &record.reviews) {
            ApprovalState::Approved => return self.try_merge(record, info, files, report).await,
            ApprovalState::Rejected => {
                let top = l.policy.levels.top().to_string();
                if record.level == top {
                    let why: Vec<String> = record
                        .reviews
                        .iter()
                        .filter(|r| !r.approve)
                        .map(|r| format!("{} ({}): {}", r.approver, r.by, r.reason))
                        .collect();
                    self.hold_cards(
                        &record,
                        diff,
                        &format!("rejected at {top}: {}", why.join("; ")),
                    )
                    .await?;
                    self.forge
                        .comment(
                            &record.id,
                            &format!("Rejected at the top level:\n\n- {}", why.join("\n- ")),
                        )
                        .await?;
                    self.forge.close(&record.id).await?;
                    self.audit(
                        "merge-bot",
                        "pr.reject",
                        &record.id,
                        json!({ "level": record.level, "reviews": record.reviews }),
                    )
                    .await;
                    self.on_closed(&mut record, "rejected at the top level")
                        .await?;
                    report.rejected.push(record.id);
                    return Ok(());
                }
                self.escalate(&l.policy, &mut record, "a reviewer rejected the change")
                    .await;
                report.escalated.push(record.id.clone());
            }
            ApprovalState::Pending(missing) => {
                let waited = self.now() - record.waiting_since;
                if waited
                    >= ChronoDuration::hours(i64::from(l.policy.levels.escalate_after_hours()))
                {
                    let who: Vec<String> = missing.iter().map(ToString::to_string).collect();
                    self.escalate(
                        &l.policy,
                        &mut record,
                        &format!("no answer from {}", who.join(", ")),
                    )
                    .await;
                    report.escalated.push(record.id.clone());
                } else {
                    report.waiting.push(record.id.clone());
                }
            }
        }
        self.store.put_pr(&record).await
    }

    /// Move a pull request one level up, or remind the admins at the top.
    async fn escalate(&self, policy: &Policy, record: &mut PrRecord, why: &str) {
        let next = policy.levels.raised(&record.level, 1).to_string();
        let moved = next != record.level;
        if moved {
            record.level = next;
        }
        record.waiting_since = self.now();
        self.audit(
            "merge-bot",
            "pr.escalate",
            &record.id,
            json!({ "level": record.level, "why": why, "moved": moved }),
        )
        .await;
        self.notifier
            .notify(Notice {
                kind: "escalation".into(),
                to: record.team.clone().unwrap_or_else(|| "admin".into()),
                title: format!(
                    "Pull request {} needs attention at {} ({why})",
                    record.id, record.level
                ),
                detail: json!({ "pr": record.id, "level": record.level, "why": why }),
            })
            .await;
    }

    /// Check the structure of a change. Gives every problem found.
    async fn validate(&self, l: &Loaded, diff: &PrDiff) -> Result<Vec<String>> {
        let mut bad = diff.violations.clone();
        let max_tokens = l.policy.settings.tree.summary_max_tokens;
        let mut tree: Tree = l.tree.clone();
        for op in diff.to_ops() {
            match op {
                Op::PutNode { node } => {
                    let old_top = l.tree.top_of(&node.id).cloned();
                    if let Err(e) = node.clone().normalized(max_tokens) {
                        bad.push(e.to_string());
                    }
                    match tree.upsert(node.clone()) {
                        Err(e) => bad.push(e.to_string()),
                        Ok(()) => {
                            if old_top.is_some() && tree.top_of(&node.id) != old_top.as_ref() {
                                bad.push(format!(
                                    "node {}: a move between top-level branches is not supported",
                                    node.id
                                ));
                            }
                        }
                    }
                }
                Op::RemoveNode { id } => {
                    if let Err(e) = tree.remove(&id) {
                        bad.push(e.to_string());
                    }
                }
                _ => {}
            }
        }
        let moved_out: BTreeSet<&CardId> = diff.cards_moved.iter().map(|(c, ..)| c).collect();
        let in_pr: BTreeSet<&CardId> = diff.pointers_after().map(|(_, p)| &p.id).collect();
        // A node that gets child nodes must not keep cards.
        for node in diff
            .nodes_added
            .iter()
            .chain(diff.nodes_changed.iter().map(|(_, n)| n))
        {
            let Some(parent) = &node.parent else { continue };
            if l.tree.get(parent).is_some() && l.tree.is_leaf(parent) {
                let left: Vec<String> = self
                    .store
                    .cards_in_node(parent)
                    .await?
                    .into_iter()
                    .filter(|c| !moved_out.contains(&c.content.id))
                    .map(|c| c.content.id.to_string())
                    .collect();
                if !left.is_empty() {
                    bad.push(format!(
                        "node {parent} gets child nodes but still holds cards: {}",
                        left.join(", ")
                    ));
                }
            }
        }
        for node in &diff.nodes_removed {
            if !self
                .store
                .cards_in_node(&node.id)
                .await?
                .iter()
                .all(|c| moved_out.contains(&c.content.id))
            {
                bad.push(format!("node {} is removed but still holds cards", node.id));
            }
        }
        for (node, p) in diff.pointers_after() {
            if tree.get(node).is_none() {
                bad.push(format!("card {}: node {node} does not exist", p.id));
            } else if !tree.is_leaf(node) {
                bad.push(format!(
                    "card {}: node {node} has child nodes, so it cannot hold cards",
                    p.id
                ));
            }
            if let Err(e) = p.validate() {
                bad.push(format!("card {}: {e}", p.id));
            }
            if !p.deleted {
                match self.store.get_version(&p.hash).await? {
                    None => bad.push(format!(
                        "card {}: the content store has no text for {}",
                        p.id, p.hash
                    )),
                    Some(v) if v.content.id != p.id => bad.push(format!(
                        "card {}: hash {} belongs to card {}",
                        p.id, p.hash, v.content.id
                    )),
                    Some(_) => {}
                }
            }
            // A relation that was there before can point to a card that was
            // deleted since. A new one must point to a card that exists.
            let main = self.store.get_card(&p.id).await?.map(|c| c.pointer);
            let known: BTreeSet<&CardId> = main.iter().flat_map(relations).collect();
            for target in relations(p) {
                if !known.contains(target)
                    && !in_pr.contains(target)
                    && self.store.get_card(target).await?.is_none()
                {
                    bad.push(format!(
                        "card {}: it points to card {target}, which does not exist",
                        p.id
                    ));
                }
            }
        }
        for (name, text) in &diff.config_changed {
            match text {
                None => bad.push(format!("policy file {name} cannot be deleted")),
                Some(t) => {
                    if let Err(e) = Policy::validate_file(name, t) {
                        bad.push(format!("policy file {name}: {e}"));
                    } else if name == "levels" {
                        // A level that names a missing reviewer could never be approved.
                        let levels = ygg_core::policy::Levels::parse(t)?;
                        for r in levels.ai_reviewers() {
                            if !self.models.reviewers.contains_key(&r) {
                                bad.push(format!("policy file levels: reviewer ai:{r} is not configured in this deployment"));
                            }
                        }
                    }
                }
            }
        }
        Ok(bad)
    }

    /// The facts of a change, for the rules. Also gives notes for people.
    /// Everything that sets the level: the facts for the rules, notes for
    /// people, and the level that the decision model picks when it is sure.
    async fn assess(
        &self,
        l: &Loaded,
        record: &PrRecord,
        diff: &PrDiff,
        asked: &mut Asked,
    ) -> Result<(Facts, Vec<String>, Option<String>)> {
        let (facts, notes) = self.facts(l, record, diff, asked).await?;
        let mut level = None;
        if self.models.decider.semantic() {
            let order = l.policy.levels.order();
            let state = truncate_chars(&self.describe(diff).await?, 6000);
            let (idx, p) = self
                .decide_once(asked, &state, &ask::risk(order))
                .await?
                .best();
            level = order.get(idx).filter(|_| p >= ask::RISK_MIN).cloned();
        }
        Ok((facts, notes, level))
    }

    async fn facts(
        &self,
        l: &Loaded,
        record: &PrRecord,
        diff: &PrDiff,
        asked: &mut Asked,
    ) -> Result<(Facts, Vec<String>)> {
        let mut f = known_facts();
        let mut notes = Vec::new();
        let (
            mut updates,
            mut duplicates,
            mut status_changes,
            mut conflicts,
            mut deletions,
            mut quarantines,
        ) = (0usize, 0, 0, 0, 0, 0);
        let mut injection = false;
        let mut new_texts: Vec<CardContent> = Vec::new();

        for (_, p) in &diff.cards_added {
            if !p.supersedes.is_empty() {
                updates += 1;
            }
            conflicts += usize::from(p.status == CardStatus::Conflict);
            quarantines += usize::from(p.status == CardStatus::Quarantined);
            deletions += usize::from(p.deleted);
            if let Some(v) = self.store.get_version(&p.hash).await? {
                new_texts.push(v.content);
            }
        }
        for c in &diff.cards_changed {
            if c.content_changed() && !c.after.deleted {
                let before = self.store.get_version(&c.before.hash).await?;
                let after = self.store.get_version(&c.after.hash).await?;
                match (before, after) {
                    (Some(b), Some(a)) if source_only(&b.content, &a.content) => duplicates += 1,
                    (_, Some(a)) => {
                        updates += 1;
                        new_texts.push(a.content);
                    }
                    _ => updates += 1,
                }
            }
            if c.status_changed() {
                status_changes += 1;
                conflicts += usize::from(c.after.status == CardStatus::Conflict);
                quarantines += usize::from(c.after.status == CardStatus::Quarantined);
            }
            deletions += usize::from(c.after.deleted && !c.before.deleted);
        }
        // Reviewer models read the sources too, so the sources are scanned as well.
        let mut scanned = BTreeSet::new();
        for text in &new_texts {
            for key in text.source_keys() {
                if scanned.insert(key.to_string()) && self.source_injection(l, key).await? {
                    injection = true;
                    notes.push(format!(
                        "the source {key} has text that looks like an instruction to an AI system"
                    ));
                }
            }
        }
        for text in &new_texts {
            let hits = l.scanner.injection_hits(&text.search_text());
            if !hits.is_empty() {
                injection = true;
                notes.push(format!(
                    "card {} has text that looks like an instruction to an AI system: {:?}",
                    text.id, hits
                ));
            } else if self.models.decider.semantic() {
                let a = self
                    .decide_once(asked, &text.search_text(), &ask::injection())
                    .await?;
                if a.yes() >= ask::INJECTION_MIN {
                    injection = true;
                    notes.push(format!("the decision model marked card {} as a possible instruction to an AI system", text.id));
                }
            }
        }

        let touched: BTreeSet<&CardId> = diff.pointers_after().map(|(_, p)| &p.id).collect();
        let mut tops: BTreeSet<NodeId> = BTreeSet::new();
        for (node, _) in diff.pointers_after() {
            tops.extend(l.tree.top_of(node).cloned());
        }
        let nodes = diff
            .nodes_added
            .iter()
            .chain(diff.nodes_changed.iter().flat_map(|(a, b)| [a, b]))
            .chain(&diff.nodes_removed);
        let mut top_level_changed = false;
        for n in nodes {
            top_level_changed |= n.fixed;
            tops.extend(
                l.tree
                    .top_of(&n.id)
                    .cloned()
                    .or_else(|| n.parent.as_ref().and_then(|p| l.tree.top_of(p).cloned())),
            );
        }
        let mut strict = false;
        for top in &tops {
            strict |= self.is_strict(top).await;
        }
        let mut trust = 1.0f32;
        let systems: BTreeSet<&str> = record
            .sources
            .iter()
            .filter_map(|k| k.split(':').next())
            .collect();
        for s in systems {
            trust = trust.min(self.trust(s).await);
        }
        let author = record.author.clone().unwrap_or_default();
        let mut author_cards = 0u64;
        if !author.is_empty() {
            for back in 0..7 {
                let day = (self.now() - ChronoDuration::days(back)).format("%Y%m%d");
                author_cards += self
                    .store
                    .incr(
                        &format!("authorcards:{author}:{day}"),
                        0,
                        Duration::from_secs(8 * 86_400),
                    )
                    .await?;
            }
        }

        let mut set = |k: &str, v: ygg_core::rules::Value| {
            f.insert(k.to_string(), v);
        };
        set("cards_added", diff.cards_added.len().into());
        set("cards_changed", touched.len().into());
        set("updates", updates.into());
        set("duplicates", duplicates.into());
        set("status_changes", status_changes.into());
        set("conflicts", conflicts.into());
        set("deletions", deletions.into());
        set("quarantines", quarantines.into());
        set("cards_moved", diff.cards_moved.len().into());
        set("nodes_added", diff.nodes_added.len().into());
        set("nodes_changed", diff.nodes_changed.len().into());
        set("nodes_removed", diff.nodes_removed.len().into());
        set("config_changed", (!diff.config_changed.is_empty()).into());
        set("top_level_changed", top_level_changed.into());
        set("injection_suspected", injection.into());
        set("strict", strict.into());
        set("unverified", record.flags.contains("unverified").into());
        set("source_trust", f64::from(trust).into());
        set("author_cards_7d", (author_cards as usize).into());
        set(
            "branch",
            if tops.len() == 1 {
                tops.iter().next().expect("one").to_string()
            } else {
                String::new()
            }
            .into(),
        );
        set("author", author.into());
        set("kind", record.kind.as_str().into());
        set("team", record.team.clone().unwrap_or_default().into());
        Ok((f, notes))
    }

    /// Does a stored source hold text that tries to steer an AI system? The
    /// answer is kept, so each source is read once.
    async fn source_injection(&self, l: &Loaded, key: &str) -> Result<bool> {
        if let Some(v) = self.store.kv_get(ns::INJECTION, key).await? {
            return Ok(v == serde_json::Value::Bool(true));
        }
        let texts = self.source_texts(std::iter::once(key)).await?;
        let mut found = false;
        for text in &texts {
            if !l.scanner.injection_hits(text).is_empty() {
                found = true;
                break;
            }
            if self.models.decider.semantic() {
                let q = ask::injection();
                for chunk in crate::walk::chunks(text, 6000) {
                    let a = self
                        .models
                        .decider
                        .decide(&chunk, std::slice::from_ref(&q))
                        .await?;
                    if a.first().is_some_and(|a| a.yes() >= ask::INJECTION_MIN) {
                        found = true;
                        break;
                    }
                }
            }
        }
        if !texts.is_empty() {
            self.store.kv_put(ns::INJECTION, key, json!(found)).await?;
        }
        Ok(found)
    }

    /// A text description of a change, built from the content store.
    pub(crate) async fn describe(&self, diff: &PrDiff) -> Result<String> {
        let mut out = String::new();
        for (node, p) in &diff.cards_added {
            if let Some(v) = self.store.get_version(&p.hash).await? {
                out.push_str(&format!(
                    "NEW CARD {} in node {node} [{}]\n{}\n{}\n\n",
                    p.id,
                    p.status.as_str(),
                    v.content.title,
                    v.content.what
                ));
            }
        }
        for c in &diff.cards_changed {
            out.push_str(&format!("CHANGED CARD {} in node {}: ", c.after.id, c.node));
            if c.after.deleted && !c.before.deleted {
                out.push_str("deleted (text removed after a deletion request)\n");
            }
            if c.status_changed() {
                out.push_str(&format!(
                    "status {} -> {}\n",
                    c.before.status.as_str(),
                    c.after.status.as_str()
                ));
            }
            if c.content_changed() && !c.after.deleted {
                let (b, a) = (
                    self.store.get_version(&c.before.hash).await?,
                    self.store.get_version(&c.after.hash).await?,
                );
                if let (Some(b), Some(a)) = (b, a) {
                    if source_only(&b.content, &a.content) {
                        out.push_str("new source links only\n");
                    } else {
                        out.push_str(&format!(
                            "text changed:\n{}",
                            line_diff(&b.content.what, &a.content.what)
                        ));
                    }
                }
            }
            out.push('\n');
        }
        for (card, from, to, _) in &diff.cards_moved {
            out.push_str(&format!(
                "MOVED CARD {card} from node {from} to node {to}\n"
            ));
        }
        for n in &diff.nodes_added {
            out.push_str(&format!(
                "NEW NODE {} under {:?}: {} - {}\n",
                n.id,
                n.parent.as_ref().map(NodeId::as_str),
                n.title,
                n.summary
            ));
        }
        for (b, a) in &diff.nodes_changed {
            out.push_str(&format!(
                "CHANGED NODE {}: title {:?} -> {:?}; summary {:?} -> {:?}; parent {:?} -> {:?}\n",
                a.id, b.title, a.title, b.summary, a.summary, b.parent, a.parent
            ));
        }
        for n in &diff.nodes_removed {
            out.push_str(&format!("REMOVED NODE {} ({})\n", n.id, n.title));
        }
        for (name, text) in &diff.config_changed {
            out.push_str(&format!(
                "POLICY FILE {name} changed. New text:\n{}\n",
                text.as_deref().unwrap_or("(deleted)")
            ));
        }
        Ok(out)
    }

    /// The source texts that back a card.
    async fn source_texts(&self, keys: impl Iterator<Item = &str>) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for key in keys {
            let Some(mut doc) = self.store.get_source(key).await? else {
                continue;
            };
            if let SourceOutcome::SameAs { key: orig } = &doc.outcome
                && let Some(o) = self.store.get_source(orig).await?
            {
                doc = o;
            }
            if let Some(e) = doc.event {
                out.push(match e.title {
                    Some(t) => format!("{t}\n{}", e.content),
                    None => e.content,
                });
            }
        }
        Ok(out)
    }

    /// One AI reviewer checks a change. Gives its review and, per card, what
    /// the sources do not support.
    async fn ai_review(
        &self,
        reviewer: &Reviewer,
        approver: &Approver,
        pr: &str,
        diff: &PrDiff,
        asked: &mut Asked,
    ) -> Result<(Review, Vec<(CardId, String)>)> {
        // What to check: each card with the sources that must support it.
        let mut checks: Vec<(CardId, CardContent, Vec<String>)> = Vec::new();
        // New cards: every claim against all sources. No source, no merge.
        for (_, p) in &diff.cards_added {
            if p.deleted {
                continue;
            }
            let Some(v) = self.store.get_version(&p.hash).await? else {
                continue;
            };
            let keys = v.content.source_keys().map(str::to_string).collect();
            checks.push((p.id.clone(), v.content, keys));
        }
        // Changed text: against all sources. New source links only: the new
        // sources must support the card.
        for c in diff
            .cards_changed
            .iter()
            .filter(|c| c.content_changed() && !c.after.deleted)
        {
            let (Some(b), Some(a)) = (
                self.store.get_version(&c.before.hash).await?,
                self.store.get_version(&c.after.hash).await?,
            ) else {
                continue;
            };
            let old: BTreeSet<&str> = if source_only(&b.content, &a.content) {
                b.content.source_keys().collect()
            } else {
                BTreeSet::new()
            };
            let keys: Vec<String> = a
                .content
                .source_keys()
                .filter(|k| !old.contains(k))
                .map(str::to_string)
                .collect();
            if keys.is_empty() && source_only(&b.content, &a.content) {
                continue;
            }
            checks.push((c.after.id.clone(), a.content, keys));
        }
        let checked = checks.len();
        let (issues, new, failed) = {
            let known = &*asked;
            let mut verdicts = futures::stream::iter(checks)
                .map(|(id, card, keys)| async move {
                    let texts = self.source_texts(keys.iter().map(String::as_str)).await?;
                    let (verdict, key) = Check::new(reviewer, &card, &texts).run(known).await?;
                    Ok::<_, Error>((id, verdict, key))
                })
                .buffered(self.loaded().policy.settings.batch.parallel);
            let mut issues: Vec<(CardId, String)> = Vec::new();
            let mut new = Vec::new();
            let mut failed = None;
            while let Some(done) = verdicts.next().await {
                match done {
                    Ok((id, verdict, key)) => {
                        if !verdict.ok {
                            issues.push((id, verdict.issues.join("; ")));
                        }
                        new.extend(key.map(|key| (key, verdict)));
                    }
                    Err(e) => {
                        failed = Some(e);
                        break;
                    }
                }
            }
            (issues, new, failed)
        };
        // A pass that stops half way goes on from here next time.
        for (key, verdict) in new {
            asked.add_verdict(key, verdict);
        }
        self.keep_asked(pr, asked).await?;
        if let Some(e) = failed {
            return Err(e);
        }
        // Everything else (structure, status, policy): one review of the description.
        let structural = !diff.nodes_added.is_empty()
            || !diff.nodes_changed.is_empty()
            || !diff.nodes_removed.is_empty()
            || !diff.config_changed.is_empty()
            || !diff.cards_moved.is_empty()
            || diff
                .cards_changed
                .iter()
                .any(|c| c.status_changed() || c.after.deleted);
        let mut change_ok = true;
        let mut reason = format!("{checked} cards checked against their sources");
        if structural {
            let verdict = reviewer
                .writer
                .review_change(&truncate_chars(&self.describe(diff).await?, 24_000))
                .await?;
            change_ok = verdict.ok;
            if !verdict.ok {
                reason = format!("the change is not sound: {}", verdict.issues.join("; "));
            }
        }
        let review = Review {
            approver: approver.clone(),
            by: reviewer.writer.id(),
            approve: issues.is_empty() && change_ok,
            reason,
            prompt_version: Some(reviewer.writer.prompt_version()),
            at: self.now(),
        };
        Ok((review, issues))
    }

    /// Take cards out of a pull request with a fix-up commit. The text of
    /// held cards goes to their owner.
    pub(crate) async fn drop_cards(
        &self,
        record: &mut PrRecord,
        files: &Loaded2,
        cards: &[(CardId, String)],
        why: Leave,
    ) -> Result<()> {
        let out: BTreeSet<&CardId> = cards.iter().map(|(c, _)| c).collect();
        let mut changes = Vec::new();
        for (path, bytes) in &files.after {
            if !matches!(classify(path), RepoPath::Cards { .. }) {
                continue;
            }
            let before = match files.before.get(path) {
                Some(b) => CardsFile::parse(b)?,
                None => CardsFile::default(),
            };
            let mut file = CardsFile::parse(bytes)?;
            let mut touched = false;
            for p in file.iter().cloned().collect::<Vec<_>>() {
                let old = before.get(&p.id);
                if out.contains(&p.id) {
                    match old {
                        Some(o) => file.put(o.clone()),
                        None => {
                            file.take(&p.id);
                        }
                    }
                    touched = true;
                    continue;
                }
                // Another card that points to a dropped card: undo only that link.
                let mut q = p.clone();
                if q.superseded_by.as_ref().is_some_and(|s| out.contains(s)) {
                    q.superseded_by = old.and_then(|o| o.superseded_by.clone());
                    q.status = old.map_or(CardStatus::Active, |o| o.status);
                }
                if q.conflicts_with.iter().any(|c| out.contains(c)) {
                    q.conflicts_with.retain(|c| !out.contains(c));
                    if q.conflicts_with.is_empty() && q.status == CardStatus::Conflict {
                        q.status = old.map_or(CardStatus::Active, |o| o.status);
                    }
                }
                q.supersedes.retain(|c| !out.contains(c));
                q.see_also.retain(|c| !out.contains(c));
                if q != p {
                    file.put(q);
                    touched = true;
                }
            }
            if touched {
                let content = if file.is_empty() && !files.before.contains_key(path) {
                    None
                } else {
                    Some(file.to_bytes())
                };
                changes.push(FileChange {
                    path: path.clone(),
                    content,
                });
            }
        }
        if changes.is_empty() {
            return Ok(());
        }
        // The dropped text: versions that this pull request staged for these cards.
        let mut dropped_hashes: Vec<ContentHash> = Vec::new();
        for (_, p) in files.diff.pointers_after() {
            if out.contains(&p.id) {
                dropped_hashes.push(p.hash.clone());
            }
        }
        for (card, issue) in cards {
            let Some(hash) = files
                .diff
                .pointers_after()
                .find(|(_, p)| &p.id == card)
                .map(|(_, p)| p.hash.clone())
            else {
                continue;
            };
            let Some(v) = self.store.get_version(&hash).await? else {
                continue;
            };
            if why == Leave::Held {
                let id = format!("hold-{}", uuid::Uuid::now_v7().simple());
                let l = self.loaded();
                self.store
                    .put_hold(Hold {
                        id: id.clone(),
                        reason: HoldReason::Unverified,
                        detail: issue.clone(),
                        owner: v.content.owner.clone(),
                        team: record
                            .team
                            .clone()
                            .unwrap_or_else(|| v.content.owner.clone()),
                        event: None,
                        cards: vec![v.content.clone()],
                        created: self.now(),
                        expires: self.now()
                            + ChronoDuration::hours(i64::from(
                                l.policy.settings.retention.hold_hours,
                            )),
                    })
                    .await?;
                self.audit("merge-bot", "hold.create", &id, json!({ "reason": "unverified", "card": card, "detail": issue, "pr": record.id })).await;
                self.notifier
                    .notify(Notice {
                        kind: "hold".into(),
                        to: v.content.owner.clone(),
                        title: format!(
                            "A card was not verified and waits for your decision: {}",
                            v.content.title
                        ),
                        detail: json!({ "hold": id, "card": card, "issue": issue }),
                    })
                    .await;
            }
        }
        let names: Vec<String> = cards
            .iter()
            .map(|(c, why)| format!("`{c}`: {why}"))
            .collect();
        let note = match why {
            Leave::Held => "The sources do not support them. They wait for their owner.",
            Leave::Again => "They are processed again.",
        };
        self.forge
            .comment(
                &record.id,
                &format!(
                    "Removed from this change:\n\n- {}\n\n{note}",
                    names.join("\n- ")
                ),
            )
            .await?;
        let head = self
            .forge
            .commit_to_pr(
                &record.id,
                &record.head,
                changes,
                "Remove cards from this change",
            )
            .await?;
        // The reviews and votes so far cover what is left.
        let before = std::mem::replace(&mut record.head, head);
        record.earlier_heads.push(before);
        for hash in dropped_hashes {
            // Only text that this pull request staged. Merged text stays.
            self.store.discard_version(&hash).await?;
            record.staged.retain(|h| h != &hash);
        }
        Ok(())
    }

    /// Give the card text of a rejected change to the owners as held items.
    async fn hold_cards(&self, record: &PrRecord, diff: &PrDiff, detail: &str) -> Result<()> {
        let l = self.loaded();
        for (_, p) in diff.pointers_after() {
            let Some(v) = self.store.get_version(&p.hash).await? else {
                continue;
            };
            if !record.staged.contains(&p.hash) {
                continue;
            }
            let id = format!("hold-{}", uuid::Uuid::now_v7().simple());
            self.store
                .put_hold(Hold {
                    id: id.clone(),
                    reason: HoldReason::Unverified,
                    detail: detail.to_string(),
                    owner: v.content.owner.clone(),
                    team: record
                        .team
                        .clone()
                        .unwrap_or_else(|| v.content.owner.clone()),
                    event: None,
                    cards: vec![v.content.clone()],
                    created: self.now(),
                    expires: self.now()
                        + ChronoDuration::hours(i64::from(l.policy.settings.retention.hold_hours)),
                })
                .await?;
            self.audit(
                "merge-bot",
                "hold.create",
                &id,
                json!({ "reason": "unverified", "card": p.id, "pr": record.id }),
            )
            .await;
        }
        Ok(())
    }

    /// The last check before a merge: did the same decision get merged by
    /// another pull request while this one waited? Gives (new card, existing card).
    async fn recheck(
        &self,
        l: &Loaded,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<Vec<(CardId, CardId)>> {
        let threshold = match l.policy.settings.dedup.similarity_threshold {
            AutoF32::Auto => self.models.embedder.duplicate_threshold(),
            AutoF32::Value(v) => v,
        };
        let since = record.created - ChronoDuration::hours(2);
        let mut out = Vec::new();
        for (_, p) in &diff.cards_added {
            if !p.supersedes.is_empty() || !p.conflicts_with.is_empty() || p.deleted {
                continue;
            }
            let Some(v) = self.store.get_version(&p.hash).await? else {
                continue;
            };
            for h in self
                .store
                .search_vector(&v.embedding, 4, SearchScope::default())
                .await?
            {
                if h.score < threshold
                    || h.id == p.id
                    || !matches!(h.status, Some(CardStatus::Active | CardStatus::Proposed))
                {
                    continue;
                }
                let Some(existing) = self.store.get_card(&h.id).await? else {
                    continue;
                };
                // Only cards that could not be seen when this change was planned.
                if existing.content.created < since {
                    continue;
                }
                if self
                    .models
                    .writer
                    .compare(&existing.content, &v.content)
                    .await?
                    .relation
                    == Relation::Same
                {
                    out.push((p.id.clone(), h.id));
                    break;
                }
            }
        }
        Ok(out)
    }

    async fn try_merge(
        &self,
        mut record: PrRecord,
        info: PrInfo,
        files: Loaded2,
        report: &mut ReviewReport,
    ) -> Result<()> {
        let l = self.loaded();
        if record.kind == PrKind::Ingest {
            let twins = self.recheck(&l, &record, &files.diff).await?;
            if !twins.is_empty() {
                let cards: Vec<(CardId, String)> = twins
                    .iter()
                    .map(|(new, old)| {
                        (
                            new.clone(),
                            format!("the same decision was merged as `{old}` in the meantime"),
                        )
                    })
                    .collect();
                let set: BTreeSet<&CardId> = twins.iter().map(|(n, _)| n).collect();
                let n = self.note_again(&mut record, Some(&set)).await?;
                self.drop_cards(&mut record, &files, &cards, Leave::Again)
                    .await?;
                self.store.put_pr(&record).await?;
                self.send_again().await?;
                self.audit(
                    "merge-bot",
                    "pr.recheck",
                    &record.id,
                    json!({ "twins": twins, "requeued": n }),
                )
                .await;
                report.waiting.push(record.id);
                return Ok(());
            }
        }
        let reviewers: Vec<String> = record
            .reviews
            .iter()
            .filter(|r| r.approve)
            .map(|r| format!("{} ({})", r.approver, r.by))
            .collect();
        let message = format!(
            "Merge {}: {}\n\nLevel {}. Approved by: {}.",
            record.id,
            record.title,
            record.level,
            reviewers.join(", ")
        );
        // The reviews can take a long time. The emergency stop counts now.
        if self.flag("stop.merge").await? {
            self.store.put_pr(&record).await?;
            report.waiting.push(record.id);
            return Ok(());
        }
        let merged = match self.forge.merge(&record.id, &record.head, &message).await {
            // Someone pushed to it, merged or closed it since this pass read it.
            // The next pass looks again.
            Err(Error::Conflict(why)) => {
                tracing::info!(pr = %record.id, why, "the pull request changed during the review");
                self.store.put_pr(&record).await?;
                report.waiting.push(record.id);
                return Ok(());
            }
            merged => merged?,
        };
        match merged {
            Merged::Done(commit) => {
                record.state = PrState::Merged;
                record.merged_commit = Some(commit);
                self.store.put_pr(&record).await?;
                self.finish_merge(&mut record).await?;
                report.merged.push(record.id);
                Ok(())
            }
            Merged::Conflict => self.rebuild(record, info, files, report).await,
        }
    }

    /// The main branch moved and the change no longer applies. Build it again
    /// on the new main branch, field by field. If both sides changed the same
    /// thing, process the events again instead of guessing.
    async fn rebuild(
        &self,
        mut record: PrRecord,
        info: PrInfo,
        files: Loaded2,
        report: &mut ReviewReport,
    ) -> Result<()> {
        let seed = format!("{}#rebuild{}", record.branch, record.rebuilds + 1);
        // An earlier try can have stopped right after it opened the new one.
        let branch = branch_of(record.kind, &seed);
        let mut replacement = self
            .store
            .list_prs(true)
            .await?
            .into_iter()
            .find(|r| r.branch == branch && r.state == PrState::Open);
        let mut clash = None;
        if replacement.is_none() {
            let (ops, why) = self.plan_rebuild(&record, &files).await?;
            clash = why;
            if clash.is_none() && !ops.is_empty() {
                let opened = self
                    .open_change(
                        record.kind,
                        record.team.as_deref(),
                        record.author.as_deref(),
                        record.title.clone(),
                        format!(
                            "Rebuilt from pull request {} on the newer main branch.",
                            record.id
                        ),
                        ops,
                        record.staged.clone(),
                        record.sources.clone(),
                        &seed,
                        record.flags.clone(),
                    )
                    .await;
                match opened {
                    Ok(new) => replacement = Some(new),
                    // Not an answer about the change. Try again in the next pass.
                    Err(e) if e.is_retryable() => return Err(e),
                    Err(e) => clash = Some(format!("the rebuilt change does not apply: {e}")),
                }
            }
        }

        // First on record, then closed in the forge: when the work stops in
        // between, a closed pull request must not look like a rejection.
        let mut again = false;
        let note = if let Some(new) = &mut replacement {
            if new.rebuilds <= record.rebuilds {
                new.reviews = record.reviews.clone();
                new.level = record.level.clone();
                new.reasons = record.reasons.clone();
                new.created = record.created;
                new.rebuilds = record.rebuilds + 1;
                self.store.put_pr(new).await?;
            }
            record.replaced_by = Some(new.id.clone());
            self.store.put_pr(&record).await?;
            self.hand_over(&record).await?;
            format!(
                "The main branch moved. This change continues in pull request {}.",
                new.id
            )
        } else if let Some(why) = &clash {
            again = self.note_again(&mut record, None).await? > 0;
            let events = if again {
                " Its events are processed again."
            } else {
                ""
            };
            format!("The main branch moved and this change no longer fits ({why}).{events}")
        } else {
            "The main branch already holds everything in this change.".to_string()
        };
        self.forge.comment(&record.id, &note).await?;
        self.forge.close(&record.id).await?;
        record.state = PrState::Closed;
        self.audit(
            "merge-bot",
            "pr.rebuild",
            &record.id,
            json!({ "replaced_by": record.replaced_by, "clash": clash, "base": info.base_commit }),
        )
        .await;
        if let Some(new) = replacement {
            // The staged text now belongs to the new pull request.
            self.store.put_pr(&record).await?;
            report.rebuilt.push((record.id, new.id));
            return Ok(());
        }
        // Nobody rejected these events: they come again, or their cards are
        // on the main branch.
        self.on_closed_inner(&mut record, "replaced", false).await?;
        report.rejected.push(record.id);
        if again {
            self.send_again().await?;
        }
        Ok(())
    }

    /// What a change still does on the newer main branch: the operations, or
    /// why it does not fit any more.
    async fn plan_rebuild(
        &self,
        record: &PrRecord,
        files: &Loaded2,
    ) -> Result<(Vec<Op>, Option<String>)> {
        self.sync().await?;
        let l = self.loaded();
        let diff = &files.diff;
        let mut ops: Vec<Op> = Vec::new();
        let mut clash: Option<String> = None;
        let main_card = |id: CardId| async move { self.store.get_card(&id).await };

        for n in &diff.nodes_added {
            match l.tree.get(&n.id) {
                None => ops.push(Op::PutNode { node: n.clone() }),
                Some(m) if m == n => {}
                Some(_) => {
                    clash = Some(format!(
                        "node {} was added on the main branch with other content",
                        n.id
                    ))
                }
            }
        }
        for (b, a) in &diff.nodes_changed {
            match l.tree.get(&a.id) {
                Some(m) if m == b => ops.push(Op::PutNode { node: a.clone() }),
                Some(m) if m == a => {}
                _ => clash = Some(format!("node {} changed on the main branch too", a.id)),
            }
        }
        for (card, from, to, after) in &diff.cards_moved {
            match main_card(card.clone()).await? {
                Some(m) if &m.node == from => {
                    ops.push(Op::MoveCard {
                        card: card.clone(),
                        from: from.clone(),
                        to: to.clone(),
                    });
                    if &m.pointer != after
                        && !diff.cards_changed.iter().any(|c| &c.after.id == card)
                    {
                        ops.push(Op::PutCard {
                            node: to.clone(),
                            pointer: m.pointer.clone(),
                        });
                    }
                }
                Some(m) if &m.node == to => {}
                _ => clash = Some(format!("card {card} moved on the main branch too")),
            }
        }
        for (node, p) in &diff.cards_added {
            match main_card(p.id.clone()).await? {
                None => ops.push(Op::PutCard {
                    node: node.clone(),
                    pointer: p.clone(),
                }),
                Some(m) if &m.pointer == p => {}
                Some(_) => {
                    clash = Some(format!(
                        "card {} was added on the main branch with other content",
                        p.id
                    ))
                }
            }
        }
        for c in &diff.cards_changed {
            match main_card(c.after.id.clone()).await? {
                Some(m) => match merge_pointer(&c.before, &c.after, &m.pointer) {
                    Some(p) if p == m.pointer => {}
                    Some(p) => ops.push(Op::PutCard {
                        node: m.node.clone(),
                        pointer: p,
                    }),
                    None => {
                        clash = Some(format!(
                            "card {} changed on the main branch too",
                            c.after.id
                        ))
                    }
                },
                None => clash = Some(format!("card {} is gone from the main branch", c.after.id)),
            }
        }
        for n in &diff.nodes_removed {
            match l.tree.get(&n.id) {
                Some(m) if m == n => ops.push(Op::RemoveNode { id: n.id.clone() }),
                None => {}
                Some(_) => clash = Some(format!("node {} changed on the main branch", n.id)),
            }
        }
        for (name, text) in &diff.config_changed {
            let path = ygg_core::tree::config_file(name);
            let main = self.forge.read(&l.head, &path).await?;
            if main.as_ref() == files.before.get(&path) {
                if let Some(t) = text {
                    ops.push(Op::PutConfig {
                        name: name.clone(),
                        content: t.clone(),
                    });
                }
            } else if main.as_ref() != files.after.get(&path) {
                clash = Some(format!("policy file {name} changed on the main branch too"));
            }
        }
        if record.rebuilds >= 3 {
            clash.get_or_insert_with(|| {
                "the change was rebuilt three times and still does not merge".into()
            });
        }

        Ok((ops, clash))
    }

    /// After a merge: bring the store in line, clean up, record, notify.
    pub(crate) async fn finish_merge(&self, record: &mut PrRecord) -> Result<()> {
        let commit = record
            .merged_commit
            .clone()
            .ok_or_else(|| Error::internal("merged without a commit"))?;
        // Text of cards that this merge deletes: needed to clean their sources.
        let mut doomed: Vec<CardContent> = Vec::new();
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && pointer.deleted
                && let Some(card) = self.store.get_card(&pointer.id).await?
            {
                doomed.push(card.content);
            }
        }
        let paths = self.forge.pr_paths(&record.id).await?;
        self.apply_paths(&commit, &paths).await?;
        if self.forge.head().await?.as_deref() == Some(commit.as_str()) {
            self.store.kv_put(ns::SYNC, "main", json!(commit)).await?;
        }
        for hash in &record.staged {
            // Staged text that did not make it into the merge.
            self.store.discard_version(hash).await?;
        }
        record.state = PrState::Merged;
        record.applied = true;
        self.store.put_pr(record).await?;
        self.forget_asked(&record.id).await?;
        self.forget_votes(record).await?;
        for content in doomed {
            self.after_delete(&content).await?;
        }

        let l = self.loaded();
        let added = record
            .ops
            .iter()
            .filter(|op| matches!(op, Op::PutCard { .. }))
            .count() as u64;
        if let Some(author) = &record.author {
            let day = self.now().format("%Y%m%d");
            self.store
                .incr(
                    &format!("authorcards:{author}:{day}"),
                    added,
                    Duration::from_secs(8 * 86_400),
                )
                .await?;
        }
        self.bump("merged", 1).await;
        let ai_only = record
            .reviews
            .iter()
            .all(|r| matches!(r.approver, Approver::Ai(_)));
        self.audit(
            "merge-bot",
            "merge",
            &record.id,
            json!({
                "commit": commit,
                "kind": record.kind.as_str(),
                "level": record.level,
                "reasons": record.reasons,
                "reviews": record.reviews,
                "sources": record.sources,
            }),
        )
        .await;
        if let Some(to) = &l.policy.levels.spec(&record.level).notify {
            let to = if to == "owner" {
                record.team.clone().unwrap_or_else(|| "admin".into())
            } else {
                to.clone()
            };
            self.notifier
                .notify(Notice {
                    kind: "merged".into(),
                    to,
                    title: format!("Merged at {}: {}", record.level, record.title),
                    detail: json!({ "pr": record.id, "commit": commit, "level": record.level }),
                })
                .await;
        }
        if ai_only && record.kind == PrKind::Ingest {
            self.audit_sample(record).await?;
        }
        Ok(())
    }

    /// After a deletion: remove source text that no card needs any more, and
    /// the text in old pull request descriptions.
    async fn after_delete(&self, content: &CardContent) -> Result<()> {
        for key in content.source_keys() {
            let Some(mut doc) = self.store.get_source(key).await? else {
                continue;
            };
            if let SourceOutcome::Carded { cards, .. } = &doc.outcome {
                let mut alive = false;
                for c in cards {
                    alive |= self.store.get_card(c).await?.is_some();
                }
                if !alive && doc.event.is_some() {
                    doc.event = None;
                    self.store.put_source(doc).await?;
                }
            }
        }
        for record in self.store.list_prs(false).await? {
            let mentions = record
                .ops
                .iter()
                .any(|op| matches!(op, Op::PutCard { pointer, .. } if pointer.id == content.id));
            if mentions && record.state != PrState::Open {
                let _ = self
                    .forge
                    .set_body(
                        &record.id,
                        "The text of this pull request was removed after a deletion request.",
                    )
                    .await;
            }
        }
        Ok(())
    }

    /// A pull request ended without a merge: delete its staged text.
    pub(crate) async fn on_closed(&self, record: &mut PrRecord, why: &str) -> Result<()> {
        self.on_closed_inner(record, why, true).await
    }

    async fn on_closed_inner(
        &self,
        record: &mut PrRecord,
        why: &str,
        mark_sources: bool,
    ) -> Result<()> {
        for hash in &record.staged {
            // The same text can belong to another pull request by now.
            let version = self.store.get_version(hash).await?;
            let owner = version.and_then(|v| v.pr);
            if owner.is_none_or(|pr| pr == record.id) {
                self.store.discard_version(hash).await?;
            }
        }
        if mark_sources {
            for key in &record.sources {
                if let Some(mut doc) = self.store.get_source(key).await?
                    && matches!(&doc.outcome, SourceOutcome::Carded { pr, .. } if pr.as_deref() == Some(record.id.as_str()))
                {
                    doc.event = None;
                    doc.outcome = SourceOutcome::Rejected;
                    self.store.put_source(doc).await?;
                }
            }
        }
        record.state = PrState::Closed;
        record.applied = true;
        self.store.put_pr(record).await?;
        self.forget_asked(&record.id).await?;
        self.forget_votes(record).await?;
        self.audit("merge-bot", "pr.close", &record.id, json!({ "why": why }))
            .await;
        Ok(())
    }
}

/// The engine as a shared handle.
pub type SharedEngine = Arc<Engine>;

#[cfg(test)]
mod tests {
    use super::*;
    use ygg_core::ids::ContentHash;

    fn p(hash: u8, status: CardStatus) -> Pointer {
        Pointer::new(
            CardId::parse("dc-2026-12-10-aaaaaaaaaa").unwrap(),
            ContentHash::of(&hash).unwrap(),
            status,
        )
    }

    #[test]
    fn pointer_merge_takes_both_sides_when_fields_differ() {
        let before = p(1, CardStatus::Active);
        // The pull request adds a source (new hash). Main marks a conflict.
        let after = p(2, CardStatus::Active);
        let mut main = p(1, CardStatus::Conflict);
        main.conflicts_with = vec![CardId::parse("dc-2026-12-10-bbbbbbbbbb").unwrap()];
        let merged = merge_pointer(&before, &after, &main).unwrap();
        assert_eq!(merged.hash, after.hash);
        assert_eq!(merged.status, CardStatus::Conflict);
        assert_eq!(merged.conflicts_with, main.conflicts_with);
    }

    #[test]
    fn pointer_merge_refuses_when_both_change_the_same_field() {
        let before = p(1, CardStatus::Active);
        assert!(
            merge_pointer(
                &before,
                &p(2, CardStatus::Active),
                &p(3, CardStatus::Active)
            )
            .is_none()
        );
        assert_eq!(
            merge_pointer(&before, &p(2, CardStatus::Active), &before),
            Some(p(2, CardStatus::Active))
        );
        assert_eq!(
            merge_pointer(
                &before,
                &p(2, CardStatus::Active),
                &p(2, CardStatus::Active)
            ),
            Some(p(2, CardStatus::Active))
        );
    }
}
