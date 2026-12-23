//! The merge bot. It reads what a pull request really changes, checks the
//! structure, sets the escalation level, collects the approvals that the
//! level needs, and merges. It never trusts a pull request description.

use crate::ask;
use crate::asked::{Asked, Check};
use crate::describe::source_only;
use crate::engine::{Engine, Loaded, Reviewer, ns};
use crate::keep::Lease;
use crate::off_record::MERGED_DUPLICATE;
use crate::pipeline::{COMPARED_WITH, OUR_BRANCHES, Plan, branch_of};
use crate::quarantine::{AUDIT_FAILED, QUARANTINED};
use crate::relate::COMPARES;
use chrono::Duration as ChronoDuration;
use futures::StreamExt as _;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{CardContent, CardRecord, CardStatus, Pointer, VersionState};
use ygg_core::event::HintAction;
use ygg_core::ids::{CardId, ContentHash, NodeId, sha256_hex};
use ygg_core::policy::{ApprovalState, Approver, Policy, Review, approval_state};
use ygg_core::ports::{
    Hold, HoldReason, Merged, Notice, PrInfo, PrKind, PrRecord, PrState, Relation, SourceOutcome,
};
use ygg_core::repo::{CardsFile, FileChange, Op, PrDiff};
use ygg_core::rules::{Facts, known_facts};
use ygg_core::text::truncate_chars;
use ygg_core::tree::{RepoPath, Tree, cards_file, classify};
use ygg_core::{Error, Result};

/// How long the merge bot waits until the events of a pull request are on
/// record. Normally this takes less than a second. After a crash the queue
/// delivers them again, after five minutes at most.
const RECORDING_MINUTES: i64 = 10;
/// The mark of a pull request whose events are all on record.
const ON_RECORD: &str = "on-record";
/// The description of a pull request that ended without a merge.
const CLOSED: &str = "This pull request is closed. The text of its cards was removed.";
/// The description of a merged pull request after a deletion.
const DELETED: &str = "The text of this pull request was removed after a deletion request.";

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
    /// A source of them was taken off the record.
    OffRecord,
}

/// New commits that we did not make: earlier approvals no longer count.
pub(crate) fn follow(record: &mut PrRecord, info: &PrInfo) {
    if info.head_commit != record.head {
        record.reviews.clear();
        record.earlier_heads.clear();
        record.head = info.head_commit.clone();
    }
}

/// The cards that these operations delete.
fn deleted(ops: &[Op]) -> BTreeSet<&CardId> {
    let pointers = ops.iter().filter_map(|op| match op {
        Op::PutCard { pointer, .. } => Some(pointer),
        _ => None,
    });
    pointers.filter(|p| p.deleted).map(|p| &p.id).collect()
}

/// The cards that a pointer names.
pub(crate) fn relations(p: &Pointer) -> impl Iterator<Item = &CardId> {
    p.supersedes
        .iter()
        .chain(&p.conflicts_with)
        .chain(&p.see_also)
        .chain(&p.superseded_by)
}

/// Cut cards that are gone out of the relations of another card. In a chain of
/// updates the neighbors of a gone card are joined. A card that nothing
/// replaces any more gets back the state that it had `before`, or the state
/// that its other fields tell.
pub(crate) fn cut(p: &mut Pointer, before: Option<&Pointer>, gone: &BTreeMap<CardId, Pointer>) {
    if !relations(p).any(|c| gone.contains_key(c)) {
        return;
    }
    // Someone can write a circle by hand, so each gone card counts once.
    let mut seen = BTreeSet::new();
    let mut by = p.superseded_by.take();
    while let Some(next) = by.as_ref().and_then(|id| gone.get(id)) {
        let again = !seen.insert(next.id.clone());
        by = next.superseded_by.clone().filter(|_| !again);
        if by.is_none() {
            by = before.and_then(|b| b.superseded_by.clone());
            match before {
                Some(before) => {
                    p.status = before.status;
                    p.note = before.note.clone();
                }
                None => p.note = p.note.take().filter(|n| n != MERGED_DUPLICATE),
            }
            break;
        }
    }
    p.superseded_by = by;

    let mut replaced = Vec::new();
    let mut next: Vec<CardId> = p.supersedes.iter().rev().cloned().collect();
    let mut seen = BTreeSet::from([p.id.clone()]);
    while let Some(id) = next.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        match gone.get(&id) {
            Some(g) => next.extend(g.supersedes.iter().rev().cloned()),
            None => replaced.push(id),
        }
    }
    p.supersedes = replaced;

    p.see_also.retain(|c| !gone.contains_key(c));
    p.conflicts_with.retain(|c| !gone.contains_key(c));
    p.set_usual_status();
}

/// Take cards out of a change: the pointers of its cards `before` and `after`
/// it, and what is left of it. New cards leave it. Merged cards go back to
/// what they were, but what the cards that stay do to them still counts.
fn leave_out(
    before: &BTreeMap<CardId, Pointer>,
    after: &BTreeMap<CardId, Pointer>,
    out: &BTreeSet<&CardId>,
) -> BTreeMap<CardId, Pointer> {
    let is_gone = |id: &CardId| out.contains(id) && !before.contains_key(id);
    let goes_back = |id: &CardId| out.contains(id) && before.contains_key(id);
    let was_idea = |id: &CardId| before[id].status == CardStatus::Proposed;
    let gone: BTreeMap<CardId, Pointer> = after
        .iter()
        .filter(|(id, _)| is_gone(id))
        .map(|(id, p)| (id.clone(), p.clone()))
        .collect();
    let mut left = BTreeMap::new();
    let mut revived = Vec::new();
    for (id, p) in after.iter().filter(|(id, _)| !is_gone(id)) {
        let old = before.get(id);
        // What this change let a merged card replace is not replaced by it. An
        // idea that goes back to being one disagrees with nothing.
        let mut lost = gone.clone();
        for other in relations(p).filter(|c| goes_back(c)) {
            let known = old.is_some_and(|old| relations(old).any(|c| c == other));
            let stands = p.supersedes.contains(other)
                || p.see_also.contains(other)
                || (p.conflicts_with.contains(other) && !was_idea(other));
            if !known && (goes_back(id) || !stands) {
                lost.insert(other.clone(), after[other].clone());
            }
        }
        let mut q = p.clone();
        cut(&mut q, old, &lost);
        if let Some(old) = old {
            if goes_back(id) {
                let join = |known: &[CardId], new: &[CardId]| -> Vec<CardId> {
                    let new = new.iter().filter(|c| !known.contains(c));
                    known.iter().chain(new).cloned().collect()
                };
                let disagrees = match was_idea(id) {
                    true => vec![],
                    false => q.conflicts_with,
                };
                q = Pointer {
                    superseded_by: q.superseded_by,
                    see_also: join(&old.see_also, &q.see_also),
                    conflicts_with: join(&old.conflicts_with, &disagrees),
                    ..old.clone()
                };
                if q != *old {
                    q.set_usual_status();
                }
            }
            if p.superseded_by != old.superseded_by && q.superseded_by == old.superseded_by {
                revived.push(id.clone());
            }
        }
        left.insert(id.clone(), q);
    }
    // What replaced these cards is not there. So they disagree again with the
    // cards that they disagreed with.
    for id in revived {
        for other in &before[&id].conflicts_with {
            let counts = |c: &CardId| left.get(c).is_some_and(|p| p.superseded_by.is_none());
            if !(counts(&id) && counts(other)) {
                continue;
            }
            for (a, b) in [(&id, other), (other, &id)] {
                if let Some(p) = left.get_mut(a)
                    && !p.conflicts_with.contains(b)
                {
                    p.conflicts_with.push(b.clone());
                    p.set_usual_status();
                }
            }
        }
    }
    left
}

/// One side replaced a card, and the other side found one more source that
/// says the same. Only the events tell what came first, so they are planned
/// again. Pull requests of persons change what these persons name.
fn crossed(kind: PrKind, before: &Pointer, after: &Pointer, main: &Pointer) -> bool {
    let replaced = |p: &Pointer| p.superseded_by != before.superseded_by;
    let new_text = |p: &Pointer| p.hash != before.hash;
    matches!(kind, PrKind::Ingest | PrKind::Sweep)
        && ((replaced(after) && new_text(main)) || (new_text(after) && replaced(main)))
}

/// Three-way merge of a list: what one side added or took away counts.
fn merge_list(before: &[CardId], after: &[CardId], main: &[CardId]) -> Vec<CardId> {
    let kept = main
        .iter()
        .filter(|c| after.contains(c) || !before.contains(c));
    let added = after
        .iter()
        .filter(|c| !main.contains(c) && !before.contains(c));
    kept.chain(added).cloned().collect()
}

/// Three-way merge of one value. `None`: both sides changed it, to different
/// values.
fn merge_value<T: PartialEq + Clone>(before: &T, after: &T, main: &T) -> Option<T> {
    match (after == before, main == before) {
        (true, _) => Some(main.clone()),
        (false, true) => Some(after.clone()),
        (false, false) => (after == main).then(|| main.clone()),
    }
}

/// Three-way merge of one pointer: `main` moved while the pull request
/// changed `before` into `after`. `None`: both changed the same thing, or the
/// two changes do not fit together.
fn merge_pointer(before: &Pointer, after: &Pointer, main: &Pointer) -> Option<Pointer> {
    if main == before {
        return Some(after.clone());
    }
    if main == after {
        return Some(main.clone());
    }
    let list = |of: fn(&Pointer) -> &Vec<CardId>| merge_list(of(before), of(after), of(main));
    let mut out = Pointer {
        supersedes: list(|p| &p.supersedes),
        see_also: list(|p| &p.see_also),
        conflicts_with: list(|p| &p.conflicts_with),
        ..main.clone()
    };
    if after.deleted || main.deleted {
        // Whatever else happened to it: the card goes.
        if after.deleted {
            (out.deleted, out.note) = (true, after.note.clone());
        }
        return Some(out);
    }
    let hidden = |p: &Pointer| p.status == CardStatus::Quarantined;
    let state = |p: &Pointer| match hidden(p) {
        true => p.usual_status(),
        false => p.status,
    };
    out.hash = merge_value(&before.hash, &after.hash, &main.hash)?;
    out.superseded_by = merge_value(
        &before.superseded_by,
        &after.superseded_by,
        &main.superseded_by,
    )?;
    out.review_by = merge_value(&before.review_by, &after.review_by, &main.review_by)?;
    out.status = merge_value(&state(before), &state(after), &state(main))?;
    // The note of a quarantine can go. The others say what became of the card.
    let of_quarantine =
        |n: &Option<String>| matches!(n.as_deref(), Some(QUARANTINED | AUDIT_FAILED));
    out.note = match merge_value(&before.note, &after.note, &main.note) {
        Some(note) => note,
        None if of_quarantine(&main.note) => after.note.clone(),
        None => main.note.clone(),
    };
    if out.superseded_by.is_some() && !out.conflicts_with.is_empty() {
        // One side replaced it, the other side found a card that disagrees.
        return None;
    }
    // A person can have set another state in the forge.
    if state(main) == main.usual_status() {
        out.status = out.usual_status();
    }
    // An update does not end a quarantine.
    if merge_value(&hidden(before), &hidden(after), &hidden(main)) == Some(true) {
        out.status = CardStatus::Quarantined;
    }
    Some(out)
}

impl Engine {
    /// One pass of the merge bot over all pending pull requests.
    pub async fn run_review(&self) -> Result<ReviewReport> {
        let mut report = ReviewReport::default();
        let Some(lease) = Lease::take(self.store.clone(), "review", &self.instance).await? else {
            // Another process merges. This one follows it.
            self.refresh().await?;
            return Ok(report);
        };
        // Someone merged in the forge, or pushed: bring the store in line first.
        let head = self.forge.head().await?;
        if head.is_some() && head != self.synced().await? {
            self.sync().await?;
        }
        // Another process can have merged since the last pass of this one.
        self.refresh().await?;
        self.adopt_unknown().await?;
        self.clean_off_record().await?;
        self.see_to_quarantines().await?;
        if let Err(e) = self.compare_returned().await {
            self.note_error("review.compare", "", &e).await;
        }
        // An earlier pass can have stopped before it sent them.
        self.try_send_again().await;
        let open = self.store.list_prs(true).await?;
        let mut open: VecDeque<String> = open.into_iter().map(|r| r.id).collect();
        while let Some(id) = open.pop_front() {
            if lease.lost() {
                return Ok(report);
            }
            let rebuilt = report.rebuilt.len();
            if let Err(e) = self.review_pr(&id, &mut report).await {
                self.note_error("review", &id, &e).await;
                report.waiting.push(id);
            }
            // The rebuilt one is next, before another merge moves the main
            // branch again. Behind many others it would never fit.
            for (_, new) in &report.rebuilt[rebuilt..] {
                open.push_front(new.clone());
            }
        }
        if !report.merged.is_empty() {
            self.try_send_again().await;
        }
        Ok(report)
    }

    async fn try_send_again(&self) {
        if let Err(e) = self.send_again().await {
            self.note_error("review.send_again", "", &e).await;
        }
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
                self.wipe(&record, CLOSED).await?;
                if info.state == PrState::Open {
                    self.forge.close(&record.id).await?;
                }
                record.state = PrState::Closed;
                self.store.put_pr(&record).await?;
            }
            PrState::Closed => {
                self.wipe(&record, CLOSED).await?;
                self.on_refused(&mut record, "closed in the forge").await?;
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
        follow(&mut record, &info);
        self.take_votes(&mut record).await?;
        let files = self.load_diff(&info).await?;
        let diff = &files.diff;
        if diff.is_empty() {
            self.close(&record, "Nothing is left to merge. Closing.")
                .await?;
            self.on_closed(&mut record, "no changes left", true).await?;
            report.rejected.push(record.id);
            return Ok(());
        }

        // 1. Structure.
        let violations = self.validate(&l, diff).await?;
        let ours = !matches!(record.kind, PrKind::External | PrKind::Upkeep);
        if !violations.is_empty()
            && ours
            && diff.violations.is_empty()
            && info.base_commit != l.head
        {
            // It was valid once. The main branch moved, for example because
            // the node of a card was split.
            return self.rebuild(record, info, files, report).await;
        }
        if !violations.is_empty() {
            let text = format!(
                "This change is not valid and cannot merge:\n\n- {}",
                violations.join("\n- ")
            );
            self.close(&record, &text).await?;
            self.audit(
                "merge-bot",
                "pr.reject",
                &record.id,
                json!({ "violations": violations }),
            )
            .await;
            self.on_refused(&mut record, "structure check failed")
                .await?;
            report.rejected.push(record.id);
            return Ok(());
        }
        record.ops = diff.to_ops();
        self.add_deleted_sources(&mut record.sources, &record.ops)
            .await?;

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
                if self.brings_off_record(&record, diff).await? {
                    // The text of a source went away while the model read.
                    self.store.put_pr(&record).await?;
                    report.waiting.push(record.id);
                    return Ok(());
                }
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
                    let note = format!("Rejected at the top level:\n\n- {}", why.join("\n- "));
                    self.close(&record, &note).await?;
                    self.audit(
                        "merge-bot",
                        "pr.reject",
                        &record.id,
                        json!({ "level": record.level, "reviews": record.reviews }),
                    )
                    .await;
                    self.on_refused(&mut record, "rejected at the top level")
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
        for (_, p) in &diff.cards_added {
            if let Some(card) = self.store.get_card(&p.id).await? {
                bad.push(format!(
                    "card {}: it is in node {} already",
                    p.id, card.node
                ));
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

    /// The source texts that back a card.
    pub(crate) async fn source_texts(
        &self,
        keys: impl Iterator<Item = &str>,
    ) -> Result<Vec<String>> {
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

    /// Take cards out of a pull request with a fix-up commit. New cards leave
    /// it. Merged cards go back to what they are on the main branch. The text
    /// of held cards goes to their owner.
    pub(crate) async fn drop_cards(
        &self,
        record: &mut PrRecord,
        files: &Loaded2,
        cards: &[(CardId, String)],
        why: Leave,
    ) -> Result<()> {
        let out: BTreeSet<&CardId> = cards.iter().map(|(c, _)| c).collect();
        let pointers = |files: &BTreeMap<String, Vec<u8>>| -> Result<BTreeMap<CardId, Pointer>> {
            let mut all = BTreeMap::new();
            for (path, bytes) in files {
                if matches!(classify(path), RepoPath::Cards { .. }) {
                    let file = CardsFile::parse(bytes)?;
                    all.extend(file.iter().map(|p| (p.id.clone(), p.clone())));
                }
            }
            Ok(all)
        };
        let left = leave_out(&pointers(&files.before)?, &pointers(&files.after)?, &out);
        let mut changes = Vec::new();
        for (path, bytes) in &files.after {
            if !matches!(classify(path), RepoPath::Cards { .. }) {
                continue;
            }
            let mut file = CardsFile::parse(bytes)?;
            let mut touched = false;
            for p in file.iter().cloned().collect::<Vec<_>>() {
                match left.get(&p.id) {
                    None => {
                        file.take(&p.id);
                    }
                    Some(q) if *q != p => file.put(q.clone()),
                    Some(_) => continue,
                }
                touched = true;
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
        let mut dropped = Vec::new();
        for (_, p) in files.diff.pointers_after() {
            let Some((_, issue)) = cards.iter().find(|(c, _)| c == &p.id) else {
                continue;
            };
            dropped.push(p.hash.clone());
            if why == Leave::Held
                && let Some(v) = self.store.get_version(&p.hash).await?
            {
                self.hold_card(record, &v.content, issue).await?;
            }
        }
        // The description shows only what is left.
        let mut after = files.after.clone();
        for change in &changes {
            match &change.content {
                Some(bytes) => after.insert(change.path.clone(), bytes.clone()),
                None => after.remove(&change.path),
            };
        }
        let left = PrDiff::from_files(&files.before, &after);
        let about = format!(
            "{}\n\nSome cards left this pull request after it was opened.",
            record.title
        );
        let body = self.body(&about, &self.loaded().tree, &left).await?;
        self.forge.set_body(&record.id, &body).await?;
        let names: Vec<String> = cards
            .iter()
            .map(|(c, why)| format!("`{c}`: {why}"))
            .collect();
        let note = match why {
            Leave::Held => "The sources do not support them. They wait for their owner.",
            Leave::Again => "They are processed again.",
            Leave::OffRecord => "What other sources say about it is processed again.",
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
        for hash in dropped {
            // Only text that this pull request staged. Merged text stays.
            self.store.discard_version(&hash).await?;
            record.staged.retain(|h| h != &hash);
        }
        Ok(())
    }

    /// Give the text of a card that did not get through to its owner.
    async fn hold_card(&self, record: &PrRecord, card: &CardContent, detail: &str) -> Result<()> {
        // The same id again when an earlier try stopped half way.
        let hash = sha256_hex(format!("{}#{}", record.id, card.id));
        let id = format!("hold-{}", &hash[..32]);
        let hours = self.loaded().policy.settings.retention.hold_hours;
        self.store
            .put_hold(Hold {
                id: id.clone(),
                reason: HoldReason::Unverified,
                detail: detail.to_string(),
                owner: card.owner.clone(),
                team: record.team.clone().unwrap_or_else(|| card.owner.clone()),
                event: None,
                cards: vec![card.clone()],
                created: self.now(),
                expires: self.now() + ChronoDuration::hours(i64::from(hours)),
            })
            .await?;
        self.audit(
            "merge-bot",
            "hold.create",
            &id,
            json!({ "reason": "unverified", "card": card.id, "detail": detail, "pr": record.id }),
        )
        .await;
        self.notifier
            .notify(Notice {
                kind: "hold".into(),
                to: card.owner.clone(),
                title: format!(
                    "A card was not verified and waits for your decision: {}",
                    card.title
                ),
                detail: json!({ "hold": id, "card": card.id, "issue": detail }),
            })
            .await;
        self.check_held(card).await
    }

    /// Give the card text of a rejected change to the owners as held items.
    async fn hold_cards(&self, record: &PrRecord, diff: &PrDiff, detail: &str) -> Result<()> {
        for (_, p) in diff.pointers_after() {
            if record.staged.contains(&p.hash)
                && let Some(v) = self.store.get_version(&p.hash).await?
            {
                self.hold_card(record, &v.content, detail).await?;
            }
        }
        Ok(())
    }

    /// The record of a pull request. When it was rebuilt: of the last one.
    pub(crate) async fn last_rebuild(&self, pr: &str) -> Result<Option<PrRecord>> {
        let mut last = self.store.get_pr(pr).await?;
        while let Some(next) = last.as_ref().and_then(|r| r.replaced_by.clone()) {
            last = self.store.get_pr(&next).await?;
        }
        Ok(last)
    }

    /// Close a pull request, with a comment that says why.
    pub(crate) async fn close(&self, record: &PrRecord, note: &str) -> Result<()> {
        self.forge.comment(&record.id, note).await?;
        self.wipe(record, CLOSED).await?;
        self.forge.close(&record.id).await
    }

    /// Remove the text of the cards from the description of a pull request
    /// that we made.
    async fn wipe(&self, record: &PrRecord, note: &str) -> Result<()> {
        let mut ops = record.ops.iter();
        if record.kind == PrKind::External || !ops.any(|op| matches!(op, Op::PutCard { .. })) {
            return Ok(());
        }
        match self.forge.set_body(&record.id, note).await {
            // Trying again does not help, for example when it is gone.
            Err(e @ (Error::NotFound(_) | Error::Invalid(_) | Error::Denied(_))) => {
                self.note_error("review.wipe", &record.id, &e).await;
                Ok(())
            }
            done => done,
        }
    }

    /// The last check before a merge: what reached the main branch since the
    /// cards of this change were compared with it? Gives each card that has to
    /// do with something new there, and what it is. It must be planned again.
    async fn recheck(
        &self,
        l: &Loaded,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<Vec<(CardId, CardId, Relation)>> {
        let mut out = Vec::new();
        let compared = record
            .flags
            .iter()
            .find_map(|f| f.strip_prefix(COMPARED_WITH));
        if compared == Some(l.head.as_str()) {
            return Ok(out);
        }
        let nothing = Plan::default();
        let mut files = BTreeMap::new();
        // New cards, and proposals that become decisions.
        let decided = diff.cards_changed.iter().filter(|c| {
            c.before.status == CardStatus::Proposed && c.after.status != CardStatus::Proposed
        });
        let new = diff.cards_added.iter().map(|(_, p)| p);
        for p in new.chain(decided.map(|c| &c.after)) {
            if p.deleted || p.usual_status() == CardStatus::Superseded {
                continue;
            }
            let Some(v) = self.store.get_version(&p.hash).await? else {
                continue;
            };
            let at = self.said_at(&nothing, &nothing, &v.content).await?;
            let mut seen: BTreeSet<CardId> = relations(p).cloned().collect();
            seen.insert(p.id.clone());
            for h in self.similar(l, &v.content, &v.embedding, false).await? {
                let Some(other) = self.newest(&nothing, &nothing, &h.id, &mut seen).await? else {
                    continue;
                };
                if other.hidden || !other.pointer.counts() {
                    continue;
                }
                let idea = |p: &Pointer| p.status == CardStatus::Proposed;
                let earlier = match compared {
                    Some(commit) => {
                        self.pointer_at(l, commit, &other.node, &other.content.id, &mut files)
                            .await?
                    }
                    None => None,
                };
                if earlier.is_some_and(|e| e.counts() && idea(&e) == idea(&other.pointer)) {
                    // It was there when this change was planned.
                    continue;
                }
                let late = self.said_at(&nothing, &nothing, &other.content).await? > at;
                let relation = if late {
                    self.compare(&v.content, &other.content).await?
                } else {
                    self.compare(&other.content, &v.content).await?
                };
                if relation != Relation::Different {
                    out.push((p.id.clone(), other.content.id, relation));
                    break;
                }
            }
        }
        Ok(out)
    }

    /// The pointer of a card at an older commit of the main branch, when it
    /// was in the same node there.
    async fn pointer_at(
        &self,
        l: &Loaded,
        commit: &str,
        node: &NodeId,
        card: &CardId,
        files: &mut BTreeMap<NodeId, CardsFile>,
    ) -> Result<Option<Pointer>> {
        let Some(top) = l.tree.top_of(node) else {
            return Ok(None);
        };
        if !files.contains_key(node) {
            let bytes = self.forge.read(commit, &cards_file(top, node)).await?;
            let file = bytes.map(|b| CardsFile::parse(&b)).transpose()?;
            files.insert(node.clone(), file.unwrap_or_default());
        }
        Ok(files[node].get(card).cloned())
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
            let related = self.recheck(&l, &record, &files.diff).await?;
            if !related.is_empty() {
                let cards: Vec<(CardId, String)> = related
                    .iter()
                    .map(|(new, other, relation)| {
                        let what = match relation {
                            Relation::Same => "the same decision was merged as",
                            _ => "a decision about the same thing was merged as",
                        };
                        (new.clone(), format!("{what} `{other}` in the meantime"))
                    })
                    .collect();
                let set: BTreeSet<&CardId> = related.iter().map(|(n, ..)| n).collect();
                let n = self.note_again(&mut record, Some(&set)).await?;
                self.drop_cards(&mut record, &files, &cards, Leave::Again)
                    .await?;
                self.store.put_pr(&record).await?;
                self.send_again().await?;
                self.audit(
                    "merge-bot",
                    "pr.recheck",
                    &record.id,
                    json!({ "related": related, "requeued": n }),
                )
                .await;
                report.waiting.push(record.id);
                return Ok(());
            }
            record.flags.retain(|f| !f.starts_with(COMPARED_WITH));
            record.flags.insert(format!("{COMPARED_WITH}{}", l.head));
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
        // The reviews can take a long time. The emergency stop counts now, and
        // so does an event that was taken off the record.
        if self.flag("stop.merge").await? || self.brings_off_record(&record, &files.diff).await? {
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
        self.close(&record, &note).await?;
        record.state = PrState::Closed;
        if let Some(why) = clash
            .as_ref()
            .filter(|_| record.kind == PrKind::Admin && !again)
        {
            self.tell_dropped(&record, why).await;
        }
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
        self.on_closed(&mut record, "replaced", false).await?;
        report.rejected.push(record.id);
        if again {
            self.send_again().await?;
        }
        Ok(())
    }

    /// A change that a person asked for does not fit any more, and nobody
    /// makes it again.
    async fn tell_dropped(&self, record: &PrRecord, why: &str) {
        let author = record.author.as_deref().unwrap_or("admin");
        for to in BTreeSet::from([author, "admin"]) {
            self.notifier
                .notify(Notice {
                    kind: "change_dropped".into(),
                    to: to.to_string(),
                    title: format!(
                        "Pull request {} was closed, because the main branch moved. Ask for it again if it is still needed: {}",
                        record.id, record.title
                    ),
                    detail: json!({ "pr": record.id, "why": why }),
                })
                .await;
        }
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
        let added: BTreeSet<&CardId> = diff.cards_added.iter().map(|(_, p)| &p.id).collect();
        for (node, p) in &diff.cards_added {
            let mut p = p.clone();
            if let Some(gone) = self.names_gone(&mut p, None, &added).await? {
                clash = Some(format!("card {gone} is gone from the main branch"));
            }
            match main_card(p.id.clone()).await? {
                None => ops.push(Op::PutCard {
                    node: self.leaf_for(&l, node, &p).await?,
                    pointer: p,
                }),
                Some(m) if m.pointer == p => {}
                Some(_) => {
                    clash = Some(format!(
                        "card {} was added on the main branch with other content",
                        p.id
                    ))
                }
            }
        }
        // The main branch can have new cards that name a deleted one. So the
        // relations are cut again, and only the texts are merged.
        let mut cleaned = self.clean_again(record, diff).await?;
        let deletes = !cleaned.is_empty();
        for c in &diff.cards_changed {
            match main_card(c.after.id.clone()).await? {
                Some(m) if deletes => {
                    let hash = merge_value(&c.before.hash, &c.after.hash, &m.pointer.hash);
                    let (_, p) = cleaned
                        .entry(c.after.id.clone())
                        .or_insert((m.node, m.pointer));
                    match hash {
                        Some(hash) => p.hash = hash,
                        None => clash = Some(format!("card {} has another text now", c.after.id)),
                    }
                }
                Some(m) if crossed(record.kind, &c.before, &c.after, &m.pointer) => {
                    clash = Some(format!(
                        "card {} was replaced, and at the same time it got a new source",
                        c.after.id
                    ));
                }
                Some(m) => match merge_pointer(&c.before, &c.after, &m.pointer) {
                    Some(mut p) => {
                        let known = Some(&m.pointer);
                        if let Some(gone) = self.names_gone(&mut p, known, &added).await? {
                            clash = Some(format!("card {gone} is gone from the main branch"));
                        }
                        if p != m.pointer {
                            ops.push(Op::PutCard {
                                node: m.node,
                                pointer: p,
                            });
                        }
                    }
                    None => {
                        clash = Some(format!(
                            "card {} changed on the main branch too",
                            c.after.id
                        ))
                    }
                },
                None if c.after.deleted || c.after.status == CardStatus::Quarantined => {}
                None => clash = Some(format!("card {} is gone from the main branch", c.after.id)),
            }
        }
        for (id, (node, pointer)) in cleaned {
            if main_card(id).await?.is_none_or(|m| m.pointer != pointer) {
                ops.push(Op::PutCard { node, pointer });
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

    /// A rebuilt change can name cards that left the main branch since. A
    /// `see_also` just goes. For all other relations: gives the first one. What
    /// the card named before, as `known`, stays.
    async fn names_gone(
        &self,
        p: &mut Pointer,
        known: Option<&Pointer>,
        added: &BTreeSet<&CardId>,
    ) -> Result<Option<CardId>> {
        let known: BTreeSet<&CardId> = known.into_iter().flat_map(relations).collect();
        let new = relations(p).filter(|c| !known.contains(c) && !added.contains(c));
        for other in new.cloned().collect::<Vec<_>>() {
            if self.store.get_card(&other).await?.is_some() {
                continue;
            }
            if !p.see_also.contains(&other) {
                return Ok(Some(other));
            }
            p.see_also.retain(|c| c != &other);
        }
        Ok(None)
    }

    /// The pointers of a rebuilt change that deletes cards: the deleted ones,
    /// and what has to do with them on the main branch now. Empty for all other
    /// changes.
    async fn clean_again(
        &self,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<BTreeMap<CardId, (NodeId, Pointer)>> {
        let mut gone = Vec::new();
        let mut note = "deleted";
        let mut tied = BTreeSet::new();
        for c in diff.cards_changed.iter().filter(|c| c.after.deleted) {
            let Some(card) = self.store.get_card(&c.after.id).await? else {
                continue;
            };
            note = c.after.note.as_deref().unwrap_or(note);
            tied.extend(card.pointer.conflicts_with.iter().cloned());
            if Self::is_removal(record) {
                // As if the event never came: what its cards replaced counts.
                tied.extend(card.pointer.supersedes.iter().cloned());
                tied.extend(card.pointer.superseded_by.clone());
            }
            gone.push(card);
        }
        self.deletions(&gone, tied, note).await
    }

    /// The node for a new card of a rebuilt change: the one it was planned
    /// for, unless that one was split or merged in the meantime.
    async fn leaf_for(&self, l: &Loaded, node: &NodeId, p: &Pointer) -> Result<NodeId> {
        if l.tree.get(node).is_some() && l.tree.is_leaf(node) {
            return Ok(node.clone());
        }
        for other in relations(p) {
            if let Some(card) = self.store.get_card(other).await?
                && l.tree.is_leaf(&card.node)
            {
                return Ok(card.node);
            }
        }
        let version = self.store.get_version(&p.hash).await?;
        let text = version.map(|v| v.content.search_text());
        self.place(&l.tree, &text.unwrap_or_default()).await
    }

    /// The store has the newest state of the main branch. A merge that others
    /// followed can have brought texts that are in the history only. Keep them.
    async fn keep_history(&self, commit: &str, record: &PrRecord) -> Result<()> {
        let mut again = false;
        for path in self.forge.pr_paths(&record.id).await? {
            let RepoPath::Cards { id: node, .. } = classify(&path) else {
                continue;
            };
            let Some(bytes) = self.forge.read(commit, &path).await? else {
                continue;
            };
            for p in CardsFile::parse(&bytes)?.iter() {
                let version = self.store.get_version(&p.hash).await?;
                let staged = version.is_some_and(|v| v.state == VersionState::Staged);
                let Some(CardRecord { node: now, .. }) =
                    self.store.get_card(&p.id).await?.filter(|_| staged)
                else {
                    continue;
                };
                // First forget that this file is known. So the card gets its
                // newest state back, also when this process stops right here.
                if let Some(top) = self.loaded().tree.top_of(&now) {
                    let path = cards_file(top, &now);
                    self.store.kv_delete(ns::BLOB, &path).await?;
                }
                self.store.apply_pointer(&node, p).await?;
                again = true;
            }
        }
        if again {
            self.sync().await?;
        }
        Ok(())
    }

    /// After a merge: bring the store in line, clean up, record, notify.
    pub(crate) async fn finish_merge(&self, record: &mut PrRecord) -> Result<()> {
        let commit = record
            .merged_commit
            .clone()
            .ok_or_else(|| Error::internal("merged without a commit"))?;
        // Not only the files of this pull request: a person can have merged
        // something else since the last look at the main branch.
        self.sync().await?;
        if self.loaded().head != commit {
            self.keep_history(&commit, record).await?;
        }
        for hash in &record.staged {
            // Staged text that did not make it into the merge.
            self.store.discard_version(hash).await?;
        }
        self.after_delete(record).await?;
        record.state = PrState::Merged;
        record.applied = true;
        self.store.put_pr(record).await?;
        self.forget_asked(&record.id).await?;
        self.forget_votes(record).await?;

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

    /// Add the sources of the cards that a change deletes. After the merge
    /// they are looked at again, and then the cards do not name them any more.
    pub(crate) async fn add_deleted_sources(
        &self,
        sources: &mut Vec<String>,
        ops: &[Op],
    ) -> Result<()> {
        for id in deleted(ops) {
            if let Some(card) = self.store.get_card(id).await? {
                for key in card.content.source_keys() {
                    if !sources.iter().any(|k| k == key) {
                        sources.push(key.to_string());
                    }
                }
            }
        }
        Ok(())
    }

    /// After a deletion: remove source text that no card needs any more, and
    /// the text in the descriptions of merged pull requests. The summaries of
    /// the tree are written again. Safe to run again when it stopped half way.
    async fn after_delete(&self, record: &PrRecord) -> Result<()> {
        let gone = deleted(&record.ops);
        if gone.is_empty() {
            return Ok(());
        }
        for op in &record.ops {
            if let Op::PutCard { node, pointer } = op
                && pointer.deleted
            {
                self.renew_summaries(node).await?;
            }
        }
        for key in &record.sources {
            let Some(mut doc) = self.store.get_source(key).await? else {
                continue;
            };
            let (Some(event), SourceOutcome::Carded { cards, .. }) = (&doc.event, &doc.outcome)
            else {
                continue;
            };
            if !cards.iter().any(|c| gone.contains(c)) {
                continue;
            }
            let confirms = event
                .hints
                .as_ref()
                .is_some_and(|h| h.action == HintAction::Confirm);
            if Self::is_removal(record) && !confirms {
                // These cards went because of another event. What this one
                // says still counts, so it gives its own card.
                self.again_after(doc, &record.id).await?;
                continue;
            }
            let mut alive = false;
            for c in cards {
                alive |= self.store.get_card(c).await?.is_some();
            }
            if !alive {
                doc.event = None;
                self.store.put_source(doc).await?;
            }
        }
        for old in self.store.list_prs(false).await? {
            let mentions = old
                .ops
                .iter()
                .any(|op| matches!(op, Op::PutCard { pointer, .. } if gone.contains(&pointer.id)));
            if mentions && old.state == PrState::Merged {
                self.wipe(&old, DELETED).await?;
            }
        }
        Ok(())
    }

    /// A pull request was refused.
    async fn on_refused(&self, record: &mut PrRecord, why: &str) -> Result<()> {
        self.give_up_removal(record, why).await?;
        self.refuse_quarantine(record, why).await?;
        if record.flags.contains(COMPARES) {
            // A reviewer wants these cards as they are.
            for op in &record.ops {
                if let Op::PutCard { pointer, .. } = op {
                    let card = pointer.id.as_str();
                    self.store.kv_delete(ns::RETURNED, card).await?;
                }
            }
        }
        self.on_closed(record, why, true).await
    }

    /// Delete staged text, unless the same text belongs to another pull
    /// request by now.
    pub(crate) async fn discard(&self, staged: &[ContentHash], pr: Option<&str>) -> Result<()> {
        for hash in staged {
            let version = self.store.get_version(hash).await?;
            let owner = version.and_then(|v| v.pr);
            if owner.is_none() || owner.as_deref() == pr {
                self.store.discard_version(hash).await?;
            }
        }
        Ok(())
    }

    /// A pull request ended without a merge: delete its staged text. With
    /// `mark_sources`, its events are on record as rejected.
    pub(crate) async fn on_closed(
        &self,
        record: &mut PrRecord,
        why: &str,
        mark_sources: bool,
    ) -> Result<()> {
        self.discard(&record.staged, Some(&record.id)).await?;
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
    fn a_gone_card_leaves_no_hole_in_a_chain_of_updates() {
        let id = |c: char| CardId::parse(&format!("dc-2026-12-10-{}", String::from(c).repeat(10)));
        let card = |c: char, status: CardStatus| Pointer {
            id: id(c).unwrap(),
            ..p(1, status)
        };
        // b replaced a, then c replaced b.
        let mut a = card('a', CardStatus::Superseded);
        let mut b = card('b', CardStatus::Superseded);
        let mut c = card('c', CardStatus::Active);
        (a.superseded_by, b.supersedes) = (Some(b.id.clone()), vec![a.id.clone()]);
        (b.superseded_by, c.supersedes) = (Some(c.id.clone()), vec![b.id.clone()]);
        let gone = |cards: &[&Pointer]| -> BTreeMap<CardId, Pointer> {
            let pairs = cards.iter().map(|p| (p.id.clone(), (*p).clone()));
            pairs.collect()
        };

        let (mut a1, mut c1) = (a.clone(), c.clone());
        cut(&mut a1, None, &gone(&[&b]));
        cut(&mut c1, None, &gone(&[&b]));
        assert_eq!(a1.superseded_by, Some(c.id.clone()));
        assert_eq!(a1.status, CardStatus::Superseded);
        assert_eq!(c1.supersedes, vec![a.id.clone()]);

        // Without both newer cards the first one counts again.
        let mut a2 = a.clone();
        cut(&mut a2, None, &gone(&[&b, &c]));
        assert_eq!((a2.status, a2.superseded_by), (CardStatus::Active, None));
        // It gets back what it was before.
        let before = card('a', CardStatus::Quarantined);
        let mut a3 = a.clone();
        cut(&mut a3, Some(&before), &gone(&[&b, &c]));
        assert_eq!(a3, before);

        // Relations to other cards stay. A circle does not stop the work.
        let mut a4 = a.clone();
        cut(&mut a4, None, &gone(&[&c]));
        assert_eq!(a4, a);
        c.superseded_by = Some(b.id.clone());
        let mut a5 = a.clone();
        cut(&mut a5, None, &gone(&[&b, &c]));
        assert_eq!(a5.superseded_by, None);
    }

    #[test]
    fn a_conflict_ends_with_the_last_other_side() {
        let other = |c: &str| CardId::parse(&format!("dc-2026-12-10-{}", c.repeat(10))).unwrap();
        let mut a = p(1, CardStatus::Conflict);
        a.conflicts_with = vec![other("b"), other("c")];
        let gone = |c: &str| {
            let mut g = p(2, CardStatus::Conflict);
            g.id = other(c);
            BTreeMap::from([(g.id.clone(), g)])
        };
        cut(&mut a, None, &gone("b"));
        assert_eq!(a.status, CardStatus::Conflict);
        cut(&mut a, None, &gone("c"));
        assert_eq!((a.status, a.conflicts_with.len()), (CardStatus::Active, 0));
    }

    fn id(c: char) -> CardId {
        CardId::parse(&format!("dc-2026-12-10-{}", String::from(c).repeat(10))).unwrap()
    }

    /// Cards by one letter, each with what `change` does to it.
    fn cards(list: &[(char, fn(&mut Pointer))]) -> BTreeMap<CardId, Pointer> {
        let cards = list.iter().map(|(c, change)| {
            let mut card = Pointer {
                id: id(*c),
                ..p(1, CardStatus::Active)
            };
            change(&mut card);
            card.set_usual_status();
            (card.id.clone(), card)
        });
        cards.collect()
    }

    #[test]
    fn cards_disagree_again_when_the_update_of_one_side_leaves() {
        let before = cards(&[
            ('a', |a| a.conflicts_with = vec![id('b')]),
            ('b', |b| b.conflicts_with = vec![id('a')]),
        ]);
        // c replaces a, and d replaces c.
        let after = cards(&[
            ('a', |a| a.superseded_by = Some(id('c'))),
            ('b', |_| {}),
            ('c', |c| {
                c.supersedes = vec![id('a')];
                c.superseded_by = Some(id('d'));
            }),
            ('d', |d| d.supersedes = vec![id('c')]),
        ]);
        let (c, d) = (id('c'), id('d'));
        assert_eq!(
            leave_out(&before, &after, &BTreeSet::from([&c, &d])),
            before
        );
        let left = leave_out(&before, &after, &BTreeSet::from([&c]));
        assert_eq!(left[&id('a')].superseded_by, Some(id('d')));
        assert_eq!(left[&d].supersedes, [id('a')]);
        assert_eq!(left[&id('b')].status, CardStatus::Active);
    }

    #[test]
    fn a_proposal_that_was_decided_goes_back_to_what_it_was() {
        let before = cards(&[
            ('a', |_| {}),
            ('b', |b| {
                b.review_by = chrono::NaiveDate::from_ymd_opt(2026, 12, 24)
            }),
        ]);
        // b is decided and replaces a. The new card c disagrees with b.
        let after = cards(&[
            ('a', |a| a.superseded_by = Some(id('b'))),
            ('b', |b| {
                b.supersedes = vec![id('a')];
                b.conflicts_with = vec![id('c')];
            }),
            ('c', |c| c.conflicts_with = vec![id('b')]),
        ]);
        let b = id('b');
        let left = leave_out(&before, &after, &BTreeSet::from([&b]));
        assert_eq!(left[&id('a')], before[&id('a')]);
        assert_eq!(left[&b], before[&b]);
        assert_eq!(left[&id('c')].status, CardStatus::Active);
    }

    #[test]
    fn an_update_and_a_quarantine_of_the_same_card_both_count() {
        let before = p(1, CardStatus::Active);
        let mut replaced = p(1, CardStatus::Superseded);
        replaced.superseded_by = Some(id('b'));
        let mut hidden = p(1, CardStatus::Quarantined);
        hidden.note = Some(QUARANTINED.into());
        for (after, main) in [(&replaced, &hidden), (&hidden, &replaced)] {
            let both = merge_pointer(&before, after, main).unwrap();
            assert_eq!(both.status, CardStatus::Quarantined);
            assert_eq!(both.superseded_by, Some(id('b')));
        }
        // The release gives it the state that is left.
        let both = merge_pointer(&before, &replaced, &hidden).unwrap();
        let released = merge_pointer(&hidden, &before, &both).unwrap();
        assert_eq!(released, replaced);
        // A deletion takes it, whatever the note says.
        let mut deleted = p(1, CardStatus::Active);
        (deleted.deleted, deleted.note) = (true, Some("deletion-request".into()));
        for (after, main) in [(&deleted, &hidden), (&hidden, &deleted)] {
            let gone = merge_pointer(&before, after, main).unwrap();
            assert!(gone.deleted);
            assert_eq!(gone.note, deleted.note);
        }
    }

    #[test]
    fn a_card_cannot_be_replaced_and_disagree_at_the_same_time() {
        let before = p(1, CardStatus::Active);
        let mut replaced = p(1, CardStatus::Superseded);
        replaced.superseded_by = Some(id('b'));
        let mut disagrees = p(1, CardStatus::Conflict);
        disagrees.conflicts_with = vec![id('c')];
        assert_eq!(merge_pointer(&before, &replaced, &disagrees), None);
        assert_eq!(merge_pointer(&before, &disagrees, &replaced), None);
        // A disagreement with two cards that came at the same time.
        let mut other = p(1, CardStatus::Conflict);
        other.conflicts_with = vec![id('d')];
        let both = merge_pointer(&before, &disagrees, &other).unwrap();
        assert_eq!(both.conflicts_with, [id('d'), id('c')]);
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
