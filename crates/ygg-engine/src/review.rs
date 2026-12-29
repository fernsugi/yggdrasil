//! The merge bot. It reads what a pull request really changes, checks the
//! structure, sets the escalation level, collects the approvals that the
//! level needs, and merges. It never trusts a pull request description.

use crate::admin::{NO_CREDENTIALS, has_credential};
use crate::again::{TRIES, Undecided, changes, hold_id, is_discarded};
use crate::asked::{Ask, Asked, Check, NOT_ALL, NoReview, ORDER, UNREADABLE, lacks_text, wrong};
use crate::checked::is_changed;
use crate::describe::{Reader, code, parts, source_only};
use crate::engine::{Engine, Loaded, Reviewer, ns};
use crate::facts::{Suspects, TextOf};
use crate::fit::{LAST_NODE, is_told};
use crate::keep::Lease;
use crate::off_record::{MERGED_DUPLICATE, brought, cards_of, mark_of, names_event};
use crate::pipeline::{OUR_BRANCHES, Plan, contained};
use crate::quarantine::{AUDIT_FAILED, QUARANTINED};
use crate::relate::{COMPARES, Compared};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures::StreamExt as _;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::slice;
use std::sync::Arc;
use std::time::Duration;
use ygg_core::card::{CardContent, CardRecord, CardStatus, EXPIRED, Pointer, VersionState};
use ygg_core::event::{Event, HintAction, Link};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::policy::{ApprovalState, Approver, Levels, Policy, Review, votes};
use ygg_core::ports::{
    Hold, HoldReason, Merged, Notice, PrInfo, PrKind, PrRecord, PrState, Relation, SourceDoc,
    SourceOutcome,
};
use ygg_core::repo::{CardsFile, FileChange, Op, PrDiff, is_file, only_moved};
use ygg_core::text::counted;
use ygg_core::tree::{RepoPath, Tree, cards_file, classify};
use ygg_core::{Error, Result};

/// How long the merge bot waits until the events of a pull request are on
/// record, after the pipeline had to see them again. Normally they are on
/// record in less than a second.
const RECORDING_MINUTES: i64 = 10;
/// The admins hear about a model that gave no answer so often in a row.
const SILENT: u32 = 5;
/// The name of the decision model in the notes about missing answers.
const DECIDER: &str = "the decision model";
/// The mark of a pull request that does not wait for the records of its events
/// any more.
const ON_RECORD: &str = "on-record";
/// One of these events was not on record then, and the merge bot went on.
pub(crate) const INCOMPLETE: &str = "incomplete";
/// The mark of a pull request that gave cards to their owners. A pass can stop
/// before these cards are out of it. Then the next one looks what became of them.
pub(crate) const GAVE: &str = "gave-cards";
/// The mark of a pull request that was rejected at the last level. A pass can stop
/// before it is closed. Then the next one ends it.
pub(crate) const REJECTED: &str = "rejected";
/// The mark of a pull request with an event that its owner discarded, while the
/// pipeline opened it.
const UNWANTED: &str = "unwanted";
/// The mark of a rebuilt pull request, with the id of the one that it replaces.
const REBUILDS: &str = "rebuilds:";
/// The mark of a pull request of ours that got commits of somebody else.
const PUSHED: &str = "pushed";
/// The mark of a pull request with a description of ours, with the commit that
/// the description tells about.
const DESCRIBED: &str = "described:";
/// The mark of an open pull request whose description told about a card that is
/// deleted since. So it must be written again.
const TOLD_DELETED: &str = "told-deleted";
/// The mark of cards that their owner released after people refused them, with
/// the level where they did.
pub(crate) const REFUSED: &str = "refused:";
/// The mark of a change with the cards of a hold that its owner released: the
/// id of the hold.
pub(crate) const RELEASES: &str = "releases:";
/// Prefix of the flag for a released card. Its owner has read that it can pass on
/// an order to an AI, and wants it all the same.
pub(crate) const ORDER_READ: &str = "order-read:";
/// The mark of a released change that joins merged cards. A sweep only does that.
pub(crate) const JOINS: &str = "joins";
/// Why a card with the same words as before can pass on such an order.
const NEW_LINK: &str = "a new link or a new name looks like one";
/// How many characters of a change a reviewer reads at once.
const REVIEW_CHARS: usize = 24_000;
/// The mark of a pull request that no longer fits to the main branch, or that
/// has nothing left. The merge bot closes it. That is not a refusal.
pub(crate) const OUTDATED: &str = "outdated";
/// The mark of a change of the upkeep with the id of a card that it moves, and
/// that its new texts can tell about.
pub(crate) const TELLS: &str = "tells:";
/// The mark of a merged pull request that its owners heard about.
const TOLD: &str = "told";
/// The description of a pull request that ended without a merge.
pub(crate) const CLOSED: &str = "This pull request is closed. The text of its cards was removed.";
/// How often a change with all approvals is built again, because something else
/// merged first.
const MISSES: u32 = 3;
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

/// What an AI reviewer says about a change.
struct Reviewed {
    review: Review,
    /// Per card, what the sources do not support.
    issues: Vec<(CardId, String)>,
    /// The sources that were not on record.
    missing: BTreeSet<String>,
}

/// Why cards leave a pull request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Leave {
    /// A reviewer said no to them. Their owner decides.
    Held,
    /// A person in them says that they are wrong. Their owner decides.
    Disputed,
    /// The pipeline read their event before a person decided about them.
    Decided,
    /// Their events are processed again.
    Again,
    /// A source of them was taken off the record.
    OffRecord,
}

/// What a person says about a card that a pull request still has.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Decided {
    /// It was deleted or refused.
    No,
    /// It is held, so its owner decides.
    Later,
    /// It was held, and its owner released it.
    Released,
    /// That is so only for what one of its events gives. What the others say still
    /// counts.
    Again,
}

impl Decided {
    fn why(self) -> &'static str {
        match self {
            Self::No => "a person deleted or refused it",
            Self::Later => "it waits for its owner",
            Self::Released => "its owner released it, and it comes with another pull request",
            Self::Again => "a person refused one of its sources, or still decides about it",
        }
    }
}

/// The owner of the branch that a node is in: its own, or the nearest above.
fn branch_owner<'a>(tree: &'a Tree, node: &NodeId) -> Option<&'a str> {
    let path = tree.path(node).into_iter();
    path.rev().find_map(|n| n.owner.as_deref())
}

/// The people who say no. That counts until somebody overrules it.
fn noes(reviews: &[Review]) -> Vec<Review> {
    votes(reviews).filter(|r| !r.approve).cloned().collect()
}

/// New commits that we did not make: earlier approvals no longer count. The no
/// of a person still does.
pub(crate) fn follow(record: &mut PrRecord, info: &PrInfo) {
    if info.head_commit != record.head {
        record.reviews = noes(&record.reviews);
        record.earlier_heads.clear();
        record.head = info.head_commit.clone();
        record.flags.insert(PUSHED.into());
    }
}

/// Did somebody make this in the forge: all of it, or with a push?
pub(crate) fn by_hand(record: &PrRecord) -> bool {
    record.kind == PrKind::External || record.flags.contains(PUSHED)
}

/// The description tells about the newest commit now.
pub(crate) fn described(record: &mut PrRecord) {
    record.flags.retain(|f| !f.starts_with(DESCRIBED));
    record.flags.insert(format!("{DESCRIBED}{}", record.head));
}

/// Does the description tell about the newest commit?
pub(crate) fn is_described(record: &PrRecord) -> bool {
    record
        .flags
        .contains(&format!("{DESCRIBED}{}", record.head))
}

/// The title for the description. Somebody who opened a pull request in the
/// forge can have written anything there.
fn title_of(record: &PrRecord) -> String {
    match record.kind {
        PrKind::External => code(&record.title),
        _ => record.title.clone(),
    }
}

/// The level where people refused this in an earlier pull request.
fn refused_before(record: &PrRecord) -> Option<&str> {
    let mut marks = record.flags.iter();
    marks.find_map(|f| f.strip_prefix(REFUSED))
}

/// The hold whose cards this change brings.
pub(crate) fn released(record: &PrRecord) -> Option<&str> {
    record.flags.iter().find_map(|f| f.strip_prefix(RELEASES))
}

/// The flag of a pull request that replaces this one.
pub(crate) fn rebuilds(record: &PrRecord) -> String {
    format!("{REBUILDS}{}", record.id)
}

/// Does this change only join merged cards? A no to that is no word about their events.
pub(crate) fn joins(record: &PrRecord) -> bool {
    record.kind == PrKind::Sweep || record.flags.contains(JOINS)
}

/// Did the owner of this card read that it can pass on an order to an AI, and say yes?
fn is_order_read(record: &PrRecord, card: &CardId) -> bool {
    record.flags.contains(&format!("{ORDER_READ}{card}"))
}

/// The level where people refused this, as long as nobody overruled them.
pub(crate) fn refused(levels: &Levels, record: &PrRecord) -> Option<String> {
    let at = levels.refused(&record.level, refused_before(record), &record.reviews);
    at.map(str::to_string)
}

/// Are the reviews so far enough for the level of this change?
pub(crate) fn state_of(levels: &Levels, record: &PrRecord) -> ApprovalState {
    levels.state(&record.level, refused_before(record), &record.reviews)
}

/// Give a change a higher level, for a reason that is not in its content.
fn raise(record: &mut PrRecord, level: &str, why: &str, now: DateTime<Utc>) {
    let why = format!("it moved up from {} to {level}: {why}", record.level);
    record.level = level.to_string();
    record.reasons.push(why.clone());
    record.raised = Some(why);
    record.waiting_since = now;
}

/// Do these operations change the same? The order does not matter.
fn same_ops(a: &[Op], b: &[Op]) -> bool {
    a.len() == b.len() && a.iter().all(|op| b.contains(op))
}

/// Can the new texts of this change of the upkeep tell about a card that it
/// moves? When the card is deleted or hidden since then, nobody may read them.
fn tells_about(record: &PrRecord, card: &CardId) -> bool {
    record.flags.contains(&format!("{TELLS}{card}"))
}

/// The same without the nodes of the cards. A card can move to another node
/// while a change of it waits. What happens to the card stays the same.
fn same_cards(a: &[Op], b: &[Op]) -> bool {
    let same = |a: &Op, b: &Op| match (a, b) {
        (Op::PutCard { pointer: a, .. }, Op::PutCard { pointer: b, .. }) => a == b,
        _ => a == b,
    };
    a.len() == b.len() && a.iter().all(|op| b.iter().any(|other| same(op, other)))
}

/// Reviewers can quote the text of a card in their reasons, and everyone can
/// read the record of a pull request. True when there was something.
pub(crate) fn forget_reasons(record: &mut PrRecord) -> bool {
    let mut found = !record.reasons.is_empty();
    record.reasons.clear();
    for review in &mut record.reviews {
        found |= !review.reason.is_empty();
        review.reason.clear();
    }
    found
}

/// A model wrote the text of a node in this change. It can have the words of a
/// card that is deleted later, and a reviewer can quote it. The file of the node
/// gets a new text then, so the record of a finished change must not keep it.
fn forget_nodes(record: &mut PrRecord) {
    let mut found = false;
    for op in &mut record.ops {
        if let Op::PutNode { node } = op
            && !node.fixed
        {
            node.title.clear();
            node.summary.clear();
            found = true;
        }
    }
    if found {
        forget_reasons(record);
    }
}

/// What is done now, so it does not need its events any more.
#[derive(Clone, Copy)]
pub(crate) enum Ended<'a> {
    /// This pull request merged.
    Merged(&'a PrRecord),
    /// This pull request ended without a merge.
    Closed(&'a PrRecord),
    /// This held item.
    Hold(&'a Hold),
    /// Something that had these cards. They can be somewhere else still.
    Cards(&'a BTreeSet<CardId>),
    /// A card, or something else that says nothing about its events.
    Other,
}

/// What a look at an event found, after something that needed it ended.
#[derive(Clone, Copy, PartialEq)]
enum Look {
    /// Something else needs its text.
    Kept,
    /// It has no text, or it comes again.
    Forgotten,
    /// Its record changed while this looked.
    Changed,
}

/// The cards that these operations delete. The line of a card that is deleted
/// already can move to another node: that deletes nothing.
fn deleted(ops: &[Op]) -> BTreeSet<&CardId> {
    let moved = only_moved(ops);
    let pointers = ops.iter().filter_map(|op| match op {
        Op::PutCard { pointer, .. } => Some(pointer),
        _ => None,
    });
    let gone = pointers.filter(|p| p.deleted).map(|p| &p.id);
    gone.filter(|id| !moved.contains(id)).collect()
}

/// The cards that these operations move to another node.
fn moved(ops: &[Op]) -> BTreeSet<&CardId> {
    let cards = ops.iter().filter_map(|op| match op {
        Op::MoveCard { card, .. } => Some(card),
        _ => None,
    });
    cards.collect()
}

/// The cards that this pull request puts on the main branch.
pub(crate) fn brought_by(record: &PrRecord) -> BTreeSet<CardId> {
    let pointers = record.ops.iter().filter_map(|op| match op {
        Op::PutCard { pointer, .. } => Some(pointer),
        _ => None,
    });
    pointers
        .filter(|p| !p.deleted)
        .map(|p| p.id.clone())
        .collect()
}

/// Can this pull request still bring something to the store? It is open, or it
/// merged and the store does not have it yet.
pub(crate) fn is_pending(record: &PrRecord) -> bool {
    record.state != PrState::Closed && !record.applied
}

/// A new card that is a decision or a proposal, and nothing else.
fn is_plain(p: &Pointer) -> bool {
    let mut usual = Pointer::new(p.id.clone(), p.hash.clone(), p.status);
    usual.review_by = p.review_by;
    *p == usual && matches!(p.status, CardStatus::Active | CardStatus::Proposed)
}

/// Cut cards that are gone out of the relations of another card. In a chain of
/// updates the neighbors of a gone card are joined. A card that nothing
/// replaces any more gets back the state that it had `before`, or the state
/// that its other fields tell.
pub(crate) fn cut(p: &mut Pointer, before: Option<&Pointer>, gone: &BTreeMap<CardId, Pointer>) {
    if !p.relations().any(|c| gone.contains_key(c)) {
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
        for other in p.relations().filter(|c| goes_back(c)) {
            let known = old.is_some_and(|old| old.relations().any(|c| c == other));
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
pub(crate) fn crossed(kind: PrKind, before: &Pointer, after: &Pointer, main: &Pointer) -> bool {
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
pub(crate) fn merge_pointer(before: &Pointer, after: &Pointer, main: &Pointer) -> Option<Pointer> {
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
        let lease = Lease::take(self.unchecked.clone(), "review", &self.instance).await?;
        let Some(lease) = lease else {
            // Another process merges. This one follows it.
            self.refresh().await?;
            return Ok(report);
        };
        match lease
            .run(Box::pin(self.review_all(&lease, &mut report)))
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                // Nobody knows who must approve. A process that still has the
                // last good policy can go on.
                drop(lease);
                self.give_back("review").await;
            }
            // Another process goes on with the rest.
            Err(_) if lease.lost() => {}
            Err(e) => return Err(e),
        }
        Ok(report)
    }

    /// The work of one pass. False when this process has no good policy.
    async fn review_all(&self, lease: &Lease, report: &mut ReviewReport) -> Result<bool> {
        // It does not wait for the forge.
        if let Err(e) = self.tell_changed().await {
            self.note_error("review.changed_content", "", &e).await;
        }
        // Someone merged in the forge, or pushed: bring the store in line first.
        let head = self.forge.head().await?;
        if head.is_some() && (head != self.synced().await? || self.must_sync().await?) {
            self.sync().await?;
        }
        // Another process can have merged since the last pass of this one.
        self.refresh().await?;
        if !self.loaded().has_policy {
            return Ok(false);
        }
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
        while let Some(id) = open.pop_front().filter(|_| !lease.lost()) {
            let rebuilt = report.rebuilt.len();
            // One pull request must not stop the reviews of the others.
            match contained(self.review_pr(&id, report)).await {
                Ok(()) => drop(self.failing().remove(&id)),
                Err(_) if lease.lost() => break,
                Err(e) => {
                    self.review_failed(&id, &e).await;
                    report.waiting.push(id);
                }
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
        if let Err(e) = self.tell_too_late().await {
            self.note_error("review.discard_too_late", "", &e).await;
        }
        if !lease.lost()
            && let Err(e) = self.check_samples().await
        {
            self.note_error("review.sample", "", &e).await;
        }
        Ok(true)
    }

    fn failing(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, DateTime<Utc>>> {
        self.failing.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The review of a pull request stopped with an error. The next pass tries
    /// again. When that goes on for a day, the admins hear about it.
    async fn review_failed(&self, id: &str, e: &Error) {
        self.note_error("review", id, e).await;
        let now = self.now();
        let after = self.loaded().policy.levels.escalate_after_hours();
        let since = *self.failing().entry(id.to_string()).or_insert(now);
        if now - since < ChronoDuration::hours(i64::from(after)) {
            return;
        }
        self.failing().insert(id.to_string(), now);
        self.notifier
            .notify(Notice {
                kind: "escalation".into(),
                to: "admin".into(),
                title: format!("Pull request {id} cannot be reviewed ({})", e.code()),
                detail: json!({ "pr": id, "error": e.to_string(), "code": e.code() }),
            })
            .await;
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
            if self.is_opening(&info).await? {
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
            raised: None,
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
            misses: 0,
            head: info.head_commit.clone(),
            earlier_heads: vec![],
            flags: BTreeSet::new(),
        };
        self.audit(
            "merge-bot",
            "pr.adopt",
            &record.id,
            json!({ "branch": record.branch }),
        )
        .await;
        self.store.put_pr(&record).await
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
        if info.state != PrState::Merged
            && let Some(old) = self.rebuilt_from(&record).await?
        {
            let other = || old.replaced_by.as_ref() != Some(&record.id);
            if !old.applied && !(old.flags.contains(OUTDATED) && other()) {
                return self.continue_in(old, &record, report).await;
            }
            if info.state == PrState::Open {
                self.close(
                    &record,
                    "The change that this one continues has ended. Closing.",
                )
                .await?;
                self.on_closed(&mut record, "the change before it ended", false)
                    .await?;
                report.rejected.push(record.id);
                return Ok(());
            }
        }
        match info.state {
            PrState::Merged => {
                // Merged by us before a crash, or by a person in the forge.
                if info.head_commit != record.head {
                    self.read_unseen(&mut record, &info).await?;
                }
                record.state = PrState::Merged;
                record.merged_commit = info.merged_commit.clone();
                Box::pin(self.finish_merge(&mut record)).await?;
                report.merged.push(record.id.clone());
            }
            // A rebuild that stopped half way: this one only has to close.
            _ if record.flags.contains(OUTDATED) => {
                self.hand_over(&record).await?;
                self.wipe(&record, CLOSED).await?;
                if info.state == PrState::Open {
                    self.forge.close(&record.id).await?;
                }
                self.on_closed(&mut record, "replaced", false).await?;
                match record.replaced_by {
                    Some(new) => report.rebuilt.push((record.id, new)),
                    None => report.rejected.push(record.id),
                }
            }
            PrState::Closed => {
                self.wipe(&record, CLOSED).await?;
                self.leave_alone(&record).await?;
                self.on_refused(&mut record, "closed in the forge").await?;
                report.rejected.push(record.id.clone());
            }
            PrState::Open => Box::pin(self.review_open(record, info, report)).await?,
        }
        Ok(())
    }

    /// The pipeline opens a pull request, then it records the events. Until
    /// all of them are on record, their outcome could get lost. The owner of a
    /// held card can release it before its event is on record.
    async fn in_recording(&self, record: &mut PrRecord) -> Result<bool> {
        let ingest = record.kind == PrKind::Ingest;
        if !ingest && released(record).is_none() || record.flags.contains(ON_RECORD) {
            return Ok(false);
        }
        let (mut complete, mut discarded) = (true, false);
        for key in &record.sources {
            complete &= match self.record_of(key).await? {
                Some((doc, again)) => {
                    discarded |= is_discarded(&doc);
                    // A release needs only the text.
                    !again || !ingest && doc.event.is_some()
                }
                None => false,
            };
        }
        {
            let mut waits = self.recording.lock().unwrap_or_else(|p| p.into_inner());
            if !complete {
                let now = self.now();
                let since = *waits.entry(record.id.clone()).or_insert(now);
                if now - since < self.recording_time() {
                    return Ok(true);
                }
            }
            waits.remove(&record.id);
        }
        record.flags.insert(ON_RECORD.into());
        if ingest && discarded {
            record.flags.insert(UNWANTED.into());
        }
        if !complete {
            tracing::warn!(pr = %record.id, "some events of this pull request never got on record");
            // Before a card goes to its owner. The event can come at this
            // moment, see [`Engine::end_late_holds`].
            record.flags.insert(INCOMPLETE.into());
            self.store.put_pr(record).await?;
        }
        Ok(false)
    }

    /// When the pipeline stopped in between, the queue gives the events back
    /// after a while. Then the next pass of the pipeline records them.
    fn recording_time(&self) -> ChronoDuration {
        let window = self.loaded().policy.settings.batch.window_minutes;
        let minutes = ChronoDuration::minutes(i64::from(window) + RECORDING_MINUTES);
        minutes + ChronoDuration::from_std(self.queue.redelivery()).unwrap_or_default()
    }

    /// What belongs to a replaced pull request goes to the new one: what people
    /// and models said, how long it waits, and its events.
    async fn hand_over(&self, old: &PrRecord) -> Result<()> {
        let Some(new) = &old.replaced_by else {
            return Ok(());
        };
        let Some(mut new) = self.store.get_pr(new).await? else {
            return Ok(());
        };
        let approvals = Self::approvals_stay(old, &new);
        if new.rebuilds <= old.rebuilds && !new.applied {
            new.reviews = match approvals {
                true => old.reviews.clone(),
                false => noes(&old.reviews),
            };
            new.level.clone_from(&old.level);
            new.reasons.clone_from(&old.reasons);
            new.raised.clone_from(&old.raised);
            // Its people know about it since then.
            new.created = old.created;
            new.waiting_since = old.waiting_since;
            new.rebuilds = old.rebuilds + 1;
            new.misses = old.misses;
            let mut asked = self.asked(&new.id).await?;
            asked.take_over(self.asked(&old.id).await?);
            self.keep_asked(&new.id, &mut asked).await?;
            self.store.put_pr(&new).await?;
        }
        self.move_sources(Some(&old.id), &new).await?;
        self.move_votes(old, &new, approvals).await
    }

    /// The new pull request goes on with the change, and the old one closes.
    async fn continue_in(
        &self,
        mut old: PrRecord,
        new: &PrRecord,
        report: &mut ReviewReport,
    ) -> Result<()> {
        // First on record, then the rest. When the work stops in between, a
        // closed pull request must not look like a rejection. And nobody can
        // vote on the old one any more when the new one has its votes.
        old.flags.insert(OUTDATED.into());
        old.replaced_by = Some(new.id.clone());
        self.store.put_pr(&old).await?;
        self.hand_over(&old).await?;
        let new_votes = match Self::approvals_stay(&old, new) {
            true => "",
            false => " It changes other cards now, so it needs new approvals.",
        };
        let note = format!(
            "The main branch moved. This change continues in pull request {}.{new_votes}",
            new.id
        );
        self.close(&old, &note).await?;
        self.on_closed(&mut old, "replaced", false).await?;
        report.rebuilt.push((old.id, new.id.clone()));
        Ok(())
    }

    /// The pull request that this one replaces, when the rebuild stopped before
    /// that was on record. The old one still took votes since, or it ended.
    pub(crate) async fn rebuilt_from(&self, record: &PrRecord) -> Result<Option<PrRecord>> {
        let old = record.flags.iter().find_map(|f| f.strip_prefix(REBUILDS));
        let Some(old) = old.filter(|_| record.rebuilds == 0) else {
            return Ok(None);
        };
        let old = self.store.get_pr(old).await?;
        Ok(old.filter(|old| old.state != PrState::Merged))
    }

    /// Do the approvals of a replaced pull request count for the new one? A
    /// removal or a deletion can change other cards now. And a division moves
    /// the cards that came into its node since. Nobody has approved that. A no
    /// counts in any case.
    fn approvals_stay(old: &PrRecord, new: &PrRecord) -> bool {
        match Self::is_cleaning(old) {
            true => same_cards(&old.ops, &new.ops),
            false => moved(&new.ops).is_subset(&moved(&old.ops)),
        }
    }

    /// Read the changed files of a pull request, before and after.
    pub(crate) async fn load_diff(&self, info: &PrInfo) -> Result<Loaded2> {
        let mut before = BTreeMap::new();
        let mut after = BTreeMap::new();
        let mut unreadable = Vec::new();
        for path in self.forge.pr_paths(&info.id).await? {
            if let Some(b) = self.forge.read(&info.base_commit, &path).await? {
                before.insert(path.clone(), b);
            }
            if let Some(a) = self.forge.read(&info.head_commit, &path).await? {
                after.insert(path.clone(), a);
            }
            if !before.contains_key(&path) && !after.contains_key(&path) {
                unreadable.push(format!("{path}: this is not a file with a text"));
            }
        }
        let mut diff = PrDiff::from_files(&before, &after);
        diff.violations.extend(unreadable);
        Ok(Loaded2 {
            diff,
            before,
            after,
        })
    }

    /// Somebody merged a commit that no pass has looked at: a person pushed
    /// right before, or a pass ended after its own commit. The record tells
    /// what this commit has.
    async fn read_unseen(&self, record: &mut PrRecord, info: &PrInfo) -> Result<()> {
        let ops = async {
            let files = self.load_diff(info).await?;
            let unread = self.unread(info, &files).await?;
            Ok::<_, Error>(unread.is_empty().then(|| files.diff.to_ops()))
        };
        match ops.await {
            Ok(Some(ops)) => record.ops = ops,
            // A forge can list no files after a merge, or have lost the commit.
            Ok(None) => {}
            Err(e) if !e.is_retryable() => self.note_error("review.merged", &record.id, &e).await,
            Err(e) => return Err(e),
        }
        follow(record, info);
        Ok(())
    }

    /// The files that a pull request changes and that this pass has not read.
    /// The forge lists its files by the branch, and a branch can move away and
    /// back in the meantime. The two commits themselves always tell the truth.
    /// Nobody can read a link: its text is the one of another file, and that
    /// one can change later.
    async fn unread(&self, info: &PrInfo, files: &Loaded2) -> Result<Vec<String>> {
        let old = self.forge.list(&info.base_commit).await?;
        let new = self.forge.list(&info.head_commit).await?;
        let [old, new] = [old, new].map(|l| l.into_iter().collect::<BTreeMap<_, _>>());
        let paths: BTreeSet<&String> = old.keys().chain(new.keys()).collect();
        let read = |path: &String| {
            old.contains_key(path) == files.before.contains_key(path)
                && new.contains_key(path) == files.after.contains_key(path)
                && new.get(path).is_none_or(|id| is_file(id))
        };
        let changed = paths.into_iter().filter(|p| old.get(*p) != new.get(*p));
        Ok(changed.filter(|p| !read(p)).cloned().collect())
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
        if self.taken_back(&record).await? {
            self.close(&record, "The owner of these cards discarded them. Closing.")
                .await?;
            self.on_refused(&mut record, "the owner discarded the cards")
                .await?;
            report.rejected.push(record.id);
            return Ok(());
        }
        let files = self.load_diff(&info).await?;
        let diff = &files.diff;
        if diff.is_empty() {
            record.flags.insert(OUTDATED.into());
            self.store.put_pr(&record).await?;
            self.close(&record, "Nothing is left to merge. Closing.")
                .await?;
            self.on_closed(&mut record, "no changes left", false)
                .await?;
            report.rejected.push(record.id);
            return Ok(());
        }

        record.ops = diff.to_ops();
        if record.flags.contains(REJECTED) {
            return self.reject(record, diff, report).await;
        }

        // 1. Structure.
        let moved = info.base_commit != l.head;
        if moved
            && let Some(now) = self.plan_cleaning(&record).await?
            && !same_ops(&now.ops, &record.ops)
        {
            // Before a person approves something that is not all of it.
            return Box::pin(self.rebuild(record, info, files, report)).await;
        }
        if diff.violations.is_empty() && self.drop_decided(&mut record, &files).await? {
            report.waiting.push(record.id);
            return Ok(());
        }
        let mut violations = self.validate(&l, diff).await?;
        violations.extend(self.hidden_since(&record, diff).await?);
        if !violations.is_empty()
            && record.kind != PrKind::External
            && diff.violations.is_empty()
            && (moved || self.lost_text(diff).await?.is_some())
        {
            // It was valid once. The main branch moved, for example because
            // the node of a card was split, or a new card came into a node that
            // the upkeep divides. Or the store lost a text.
            return Box::pin(self.rebuild(record, info, files, report)).await;
        }
        if !violations.is_empty() {
            let text = format!(
                "This change is not valid and cannot merge:\n\n- {}",
                violations.join("\n- ")
            );
            self.audit(
                "merge-bot",
                "pr.reject",
                &record.id,
                json!({ "violations": violations }),
            )
            .await;
            self.close(&record, &text).await?;
            if refused(&l.policy.levels, &record).is_some() {
                // Upkeep would make it again on the newer main branch, and
                // nobody would know about the no.
                self.leave_alone(&record).await?;
            }
            self.on_refused(&mut record, "structure check failed")
                .await?;
            report.rejected.push(record.id);
            return Ok(());
        }
        self.add_deleted_sources(&mut record.sources, &record.ops)
            .await?;
        self.describe_again(&mut record, &l.tree, diff).await?;
        self.tell_people(&mut record).await?;
        let disputed = self.disputed(&record, diff).await?;
        if !disputed.is_empty() {
            self.drop_cards(&mut record, &files, &disputed, Leave::Disputed)
                .await?;
            self.store.put_pr(&record).await?;
            report.waiting.push(record.id);
            return Ok(());
        }

        // 2. Level: the highest of the rules, the AI and the level so far.
        let levels = &l.policy.levels;
        if !levels.knows(&record.level) {
            let why = format!("the policy has no level {} any more", record.level);
            raise(&mut record, levels.top(), &why, self.now());
        }
        let mut asked = self.asked(&record.id).await?;
        let assessed = if asked.is_silent(DECIDER, &record.head, self.now()) {
            None
        } else {
            let assessed = self.assess(&l, &record, diff, &mut asked).await;
            self.keep_asked(&record.id, &mut asked).await?;
            match assessed {
                Ok(assessed) => Some(assessed),
                Err(NoReview::Broken(e)) => return Err(e),
                Err(NoReview::Silent(e)) => {
                    self.no_answer(&mut asked, &record, DECIDER, &e).await?;
                    None
                }
            }
        };
        let unreadable = asked.cannot_read(DECIDER, &record.head);
        let at_top = levels.rank(&record.level) == levels.rank(levels.top());
        let (mut level, mut reasons, suspects) = match assessed {
            Some((decision, suspects)) => (decision.level, decision.reasons, suspects),
            // No answer can move it higher.
            None if unreadable && at_top => {
                let why = format!("{DECIDER} cannot read it, so it has the highest level");
                let suspects = self.suspects(&l, &record, diff).await?;
                (record.level.clone(), vec![why], suspects)
            }
            // Nobody knows who must approve. So the level stays, unless the
            // model is there all the time and only cannot read this change.
            None => {
                let (why, next) = match unreadable {
                    true => (format!("{DECIDER} cannot read it"), Some(levels.top())),
                    false => (format!("no answer from {DECIDER}"), None),
                };
                if !record.reasons.contains(&why) {
                    record.reasons.push(why.clone());
                }
                self.wait_or_escalate(levels, &mut record, next, &why, report)
                    .await;
                return self.store.put_pr(&record).await;
            }
        };
        if let Some(before) = refused_before(&record) {
            level = levels.max(&level, before).to_string();
            reasons.push(format!("people refused it at {before} before"));
        }
        if levels.rank(&record.level) > levels.rank(&level) {
            level.clone_from(&record.level);
            reasons.push(record.raised.clone().unwrap_or_else(|| {
                format!("it had the level {level} before, and a level never goes down")
            }));
        }
        if level != record.level {
            record.level = level;
            record.raised = None;
            record.waiting_since = self.now();
        }
        record.reasons = reasons;

        // 3. Reviews by the AI reviewers of this level.
        for approver in &levels.spec(&record.level).approve {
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
            // Without an answer it has approved nothing. The others go on, and
            // after the waiting time the change moves up.
            let who = approver.to_string();
            let silent = format!("reviewer {who} gives no answer");
            if asked.is_silent(&who, &record.head, self.now()) {
                record.reasons.push(silent);
                continue;
            }
            let reviewed = self
                .ai_review(reviewer, approver, &record, diff, &suspects, &mut asked)
                .await;
            let Reviewed {
                review,
                issues,
                missing,
            } = match reviewed {
                Ok(reviewed) => reviewed,
                Err(NoReview::Broken(e)) => return Err(e),
                Err(NoReview::Silent(e)) => {
                    self.no_answer(&mut asked, &record, &who, &e).await?;
                    record.reasons.push(silent);
                    continue;
                }
            };
            if !issues.is_empty() {
                if self.brings_off_record(&record, diff).await?
                    || self.lost_text(diff).await?.is_some()
                    || self.one_on_record(&missing).await?
                {
                    // The text of a source went away while the model read, or
                    // it came. Or a person deleted one of the cards. So the next
                    // pass looks at what is there.
                    self.store.put_pr(&record).await?;
                    report.waiting.push(record.id);
                    return Ok(());
                }
                // Merge what is verified. Hold the rest for the owner.
                self.drop_cards(&mut record, &files, &issues, Leave::Held)
                    .await?;
                asked.forget_failed();
                self.keep_asked(&record.id, &mut asked).await?;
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
        // Models and time never overrule a person. So a change that people
        // refused only moves to a level where people decide.
        let people = refused(levels, &record).is_some();
        let next = levels.next(&record.level, people);
        match state_of(levels, &record) {
            ApprovalState::Approved => {
                return Box::pin(self.try_merge(record, info, files, report)).await;
            }
            ApprovalState::Rejected => {
                let Some(next) = next else {
                    if self.lost_text(diff).await?.is_some() {
                        // The same. The no counts for what its events give now.
                        self.store.put_pr(&record).await?;
                        report.waiting.push(record.id);
                        return Ok(());
                    }
                    return self.reject(record, diff, report).await;
                };
                let why = if people {
                    "a person rejected the change"
                } else {
                    "a reviewer rejected the change"
                };
                self.escalate(levels, &mut record, Some(next), why).await;
                report.escalated.push(record.id.clone());
            }
            ApprovalState::Pending(missing) => {
                let who: Vec<String> = missing.iter().map(ToString::to_string).collect();
                let why = format!("no answer from {}", who.join(", "));
                self.wait_or_escalate(levels, &mut record, next, &why, report)
                    .await;
            }
        }
        self.store.put_pr(&record).await
    }

    /// The last level said no. The owners get what the change brings, and the
    /// pull request closes.
    async fn reject(
        &self,
        mut record: PrRecord,
        diff: &PrDiff,
        report: &mut ReviewReport,
    ) -> Result<()> {
        // First on record. When this stops half way, the next pass goes on here.
        // An owner can have decided about a card by then.
        record.flags.insert(REJECTED.into());
        self.store.put_pr(&record).await?;
        let level = record.level.clone();
        let noes = record.reviews.iter().filter(|r| !r.approve);
        let why = noes.map(|r| {
            let [by, reason] = [&r.by, &r.reason].map(|text| code(text));
            format!("{} ({by}): {reason}", r.approver)
        });
        let before = refused_before(&record);
        let why: Vec<String> = why
            .chain(before.map(|at| format!("people refused it at {at} before")))
            .collect();
        // The reasons can quote another card of this change. They stay in its
        // record only, and go when that card goes.
        let detail = format!(
            "pull request {} was rejected at {level}. `get_change` tells why",
            record.id
        );
        // A removal brings nothing. Its cards stay as they are, and who asked for
        // it hears that.
        if !Self::is_removal(&record) {
            self.hold_cards(&record, diff, &detail).await?;
        }
        let mut note = format!("Rejected at {level}:\n\n- {}", why.join("\n- "));
        if self.loaded().policy.levels.next(&level, false).is_some() {
            note.push_str(
                "\n\nOnly people of a higher level can overrule this. No higher level names a group.",
            );
        }
        self.audit(
            "merge-bot",
            "pr.reject",
            &record.id,
            json!({ "level": record.level, "reviews": record.reviews }),
        )
        .await;
        self.close(&record, &note).await?;
        self.leave_alone(&record).await?;
        self.on_refused(&mut record, &format!("rejected at {level}"))
            .await?;
        report.rejected.push(record.id);
        Ok(())
    }

    /// An answer is missing. After the waiting time the change moves up.
    async fn wait_or_escalate(
        &self,
        levels: &Levels,
        record: &mut PrRecord,
        next: Option<&str>,
        why: &str,
        report: &mut ReviewReport,
    ) {
        let waited = self.now() - record.waiting_since;
        if waited >= ChronoDuration::hours(i64::from(levels.escalate_after_hours())) {
            self.escalate(levels, record, next, why).await;
            report.escalated.push(record.id.clone());
        } else {
            report.waiting.push(record.id.clone());
        }
    }

    /// A model gave no usable answer about a change. It is asked again later,
    /// with growing waits. The admins hear about it when that goes on.
    async fn no_answer(
        &self,
        asked: &mut Asked,
        record: &PrRecord,
        name: &str,
        e: &Error,
    ) -> Result<()> {
        let times = asked.no_answer(name, &record.head, self.now(), e);
        self.keep_asked(&record.id, asked).await?;
        self.tell_silent(name, &record.id, times, e).await;
        Ok(())
    }

    /// A model gave no usable answer about a pull request, `times` in a row.
    /// The admins hear about it, once an hour at most.
    pub(crate) async fn tell_silent(&self, name: &str, pr: &str, times: u32, e: &Error) {
        self.note_error("review.answer", &format!("{pr} ({name})"), e)
            .await;
        let hour = Duration::from_secs(3600);
        let told = format!("notice:model_silent:{name}");
        if times < SILENT || !matches!(self.store.incr(&told, 1, hour).await, Ok(1)) {
            return;
        }
        self.notifier
            .notify(Notice {
                kind: "model_silent".into(),
                to: "admin".into(),
                title: format!(
                    "{name} gives no answer about pull request {pr}. It is asked again later."
                ),
                detail: json!({
                    "pr": pr, "model": name, "error": e.to_string(), "code": e.code(),
                }),
            })
            .await;
    }

    /// Move a pull request up to the next level. When there is none, this is a
    /// reminder. The team hears about it, and the people who decide now.
    async fn escalate(
        &self,
        levels: &Levels,
        record: &mut PrRecord,
        next: Option<&str>,
        why: &str,
    ) {
        let moved = next.is_some();
        match next {
            Some(next) => raise(record, next, why, self.now()),
            None => record.waiting_since = self.now(),
        }
        self.audit(
            "merge-bot",
            "pr.escalate",
            &record.id,
            json!({ "level": record.level, "why": why, "moved": moved }),
        )
        .await;
        let groups = levels.groups(&record.level);
        let mut to: BTreeSet<&str> = groups.iter().filter_map(Approver::group).collect();
        to.insert(record.team.as_deref().unwrap_or("admin"));
        for to in to {
            self.notifier
                .notify(Notice {
                    kind: "escalation".into(),
                    to: to.to_string(),
                    title: format!(
                        "Pull request {} needs attention at {} ({why})",
                        record.id, record.level
                    ),
                    detail: json!({ "pr": record.id, "level": record.level, "why": why }),
                })
                .await;
        }
    }

    /// People vote about what the description says. So it is written again
    /// after commits that we did not make, for a pull request that somebody
    /// opened in the forge, and when a card that it tells about is deleted.
    async fn describe_again(
        &self,
        record: &mut PrRecord,
        tree: &Tree,
        diff: &PrDiff,
    ) -> Result<()> {
        let gone = record.flags.remove(TOLD_DELETED);
        if is_described(record) && !gone {
            return Ok(());
        }
        let external = record.kind == PrKind::External;
        let first = !record.flags.iter().any(|f| f.starts_with(DESCRIBED));
        // The forge itself shows nodes and policy files. So without a card the
        // words of the person who opened it stay.
        if !external || !first || diff.pointers_after().next().is_some() {
            let why = if gone {
                "A card that was named here before is deleted now."
            } else if external {
                "Somebody opened this pull request in the forge. Their own words are in the history of this description."
            } else {
                "New commits came after it was opened."
            };
            let about = format!("{}\n\n{why}", title_of(record));
            let body = self.body(&about, record.kind, tree, diff).await?;
            self.forge.set_body(&record.id, &body).await?;
        }
        described(record);
        Ok(())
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
                    if node.words().any(|w| l.scanner.has_secret(w)) {
                        bad.push(format!(
                            "node {} holds something that looks like a credential",
                            node.id
                        ));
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
        if tree.is_empty() && !l.tree.is_empty() {
            bad.push(LAST_NODE.into());
        }
        // The folder of a file must be the one of its node: in another one it
        // would be a second file for the same node.
        for (top, node) in &diff.folders {
            let place = tree.top_of(node).or_else(|| l.tree.top_of(node));
            if place.is_some_and(|p| p != top) {
                bad.push(format!("node {node} has no files in the folder of {top}"));
            }
        }
        for (_, p) in &diff.cards_added {
            if p.deleted {
                bad.push(format!("card {} is new, so it cannot be deleted", p.id));
            }
            // A second line for a card would change the card, and look like a
            // new one to the reviewers.
            if let Some(main) = self.unchecked.get_card(&p.id).await? {
                bad.push(format!("card {} is in node {} already", p.id, main.node));
            }
        }
        // The text of a deleted card can be there again: from a held copy, or
        // from an event that came again.
        let new = diff.cards_added.iter().filter(|(_, p)| !p.deleted);
        let new: Vec<CardId> = new.map(|(_, p)| p.id.clone()).collect();
        let mut back = self.store.deleted_cards(&new).await?;
        let changed = diff.cards_changed.iter();
        let changed = changed.filter(|c| c.before.deleted && !c.after.deleted);
        back.extend(changed.map(|c| c.after.id.clone()));
        let in_pr: BTreeSet<&CardId> = diff.pointers_after().map(|(_, p)| &p.id).collect();
        // Git sees no conflict when two changes move a card to two nodes: both
        // take the same line away. The card would be there twice.
        let mut files: BTreeMap<&NodeId, CardsFile> = BTreeMap::new();
        for (card, from, _, after) in &diff.cards_moved {
            if !files.contains_key(from) {
                files.insert(from, self.pointers_of(l, from).await?);
            }
            match files[from].get(card) {
                None => bad.push(format!("card {card} is not in node {from} any more")),
                Some(before) if before.deleted && !after.deleted => back.push(card.clone()),
                Some(_) => {}
            }
        }
        let back = back.iter();
        bad.extend(back.map(|id| format!("card {id} was deleted, so it cannot come back")));
        // A node that gets child nodes, or goes, must not keep cards. Also not
        // the pointer of a deleted card: nobody would find it there.
        let changed = diff.nodes_changed.iter().map(|(_, n)| n);
        let parents = diff.nodes_added.iter().chain(changed);
        let parents: BTreeSet<&NodeId> = parents.filter_map(|n| n.parent.as_ref()).collect();
        for node in parents {
            if l.tree.get(node).is_some() && l.tree.is_leaf(node) {
                let left = self.stay_in(l, node, diff).await?;
                if !left.is_empty() {
                    bad.push(format!(
                        "node {node} gets child nodes but still holds cards: {left}"
                    ));
                }
            }
        }
        for node in &diff.nodes_removed {
            let left = self.stay_in(l, &node.id, diff).await?;
            if !left.is_empty() {
                bad.push(format!(
                    "node {} is removed but still holds cards: {left}",
                    node.id
                ));
            }
        }
        let goes = diff.cards_changed.iter().filter(|c| c.after.deleted);
        let newer: BTreeSet<&CardId> = goes.flat_map(|c| &c.before.superseded_by).collect();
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
            // A relation that was there before can point to a card that was
            // deleted since. A new one must point to a card that exists, or to
            // the one that replaced a card that goes now.
            let main = match self.unchecked.get_card(&p.id).await? {
                Some(card) => Some(card.pointer),
                // The store does not have a deleted card. Its line is in Git.
                None if p.deleted => {
                    let mut moved = diff.cards_moved.iter();
                    let from = moved.find_map(|(card, from, ..)| (*card == p.id).then_some(from));
                    let node = from.unwrap_or(node);
                    if !files.contains_key(node) {
                        files.insert(node, self.pointers_of(l, node).await?);
                    }
                    files[node].get(&p.id).cloned()
                }
                None => None,
            };
            let known: BTreeSet<&CardId> = main.iter().flat_map(Pointer::relations).collect();
            for target in p.relations() {
                let joined = p.superseded_by.as_ref() == Some(target) && newer.contains(target);
                if !joined
                    && !known.contains(target)
                    && !in_pr.contains(target)
                    && self.unchecked.get_card(target).await?.is_none()
                {
                    bad.push(format!(
                        "card {}: it points to card {target}, which does not exist",
                        p.id
                    ));
                }
            }
        }
        for p in brought(diff) {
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
        for (name, text) in &diff.config_changed {
            match text {
                None => bad.push(format!("policy file {name} cannot be deleted")),
                Some(t) => {
                    if has_credential(l, name, t) {
                        bad.push(format!("policy file {name} {NO_CREDENTIALS}"));
                    }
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

    /// The pointers of a node that this change does not move somewhere else.
    async fn stay_in(&self, l: &Loaded, node: &NodeId, diff: &PrDiff) -> Result<String> {
        let moves = |id: &CardId| diff.cards_moved.iter().any(|(card, ..)| card == id);
        let file = self.pointers_of(l, node).await?;
        let left = file.iter().filter(|p| !moves(&p.id));
        Ok(left.map(|p| p.id.as_str()).collect::<Vec<_>>().join(", "))
    }

    /// A card whose new text is not in the content store any more, because
    /// somebody changed or deleted it there.
    async fn lost_text(&self, diff: &PrDiff) -> Result<Option<CardId>> {
        for p in brought(diff) {
            if self.store.get_version(&p.hash).await?.is_none() {
                return Ok(Some(p.id.clone()));
            }
        }
        Ok(None)
    }

    /// Is one of these events on record now?
    async fn one_on_record(&self, keys: &BTreeSet<String>) -> Result<bool> {
        for key in keys {
            if !self.lacks_event(key).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The sources that back a card, as far as they are on record.
    pub(crate) async fn sources_of(&self, keys: impl Iterator<Item = &str>) -> Result<Vec<Event>> {
        let mut out = Vec::new();
        for key in keys {
            out.extend(self.store.get_source(key).await?.and_then(|d| d.event));
        }
        Ok(out)
    }

    /// The text that a change brings. Without it there is nothing to approve.
    async fn new_text(&self, p: &Pointer) -> Result<CardContent> {
        let version = self.store.get_version(&p.hash).await?;
        version.map(|v| v.content).ok_or_else(|| {
            Error::Conflict(format!("the content store lost the text of card {}", p.id))
        })
    }

    /// One AI reviewer checks a change. The suspects are the texts that can have an
    /// order to an AI system.
    async fn ai_review(
        &self,
        reviewer: &Reviewer,
        approver: &Approver,
        record: &PrRecord,
        diff: &PrDiff,
        suspects: &Suspects,
        asked: &mut Asked,
    ) -> std::result::Result<Reviewed, NoReview> {
        // What to check: each card with the sources that must support it.
        let mut checks: Vec<(CardContent, Ask, Vec<String>)> = Vec::new();
        // Merged cards that only get links or people.
        let mut linked: Vec<CardId> = Vec::new();
        // The sources say nothing about the rest: the state and the relations
        // of a card, what goes away, nodes and policy files. So the reviewer
        // reads the change itself, unless it only has new decisions and new
        // sources that we made from events.
        let mut rest = by_hand(record)
            || !diff.cards_moved.is_empty()
            || !diff.nodes_added.is_empty()
            || !diff.nodes_changed.is_empty()
            || !diff.nodes_removed.is_empty()
            || !diff.config_changed.is_empty();
        // New cards: every claim against all sources. No source, no merge.
        for (_, p) in &diff.cards_added {
            rest |= !is_plain(p);
            let text = self.new_text(p).await?;
            let keys = text.source_keys().map(str::to_string).collect();
            checks.push((text, Ask::Claims(p.draft_status()), keys));
        }
        for c in &diff.cards_changed {
            let mut same = c.before.clone();
            same.hash.clone_from(&c.after.hash);
            rest |= same != c.after;
            if !c.content_changed() || c.after.deleted {
                continue;
            }
            let card = self.new_text(&c.after).await?;
            let before = self.store.get_version(&c.before.hash).await?;
            let before = before.map(|v| v.content).filter(|b| source_only(b, &card));
            let status = c.after.draft_status();
            let mut keys: Vec<String> = card.source_keys().map(str::to_string).collect();
            let Some(old) = before else {
                // Changed text: against all sources.
                rest = true;
                checks.push((card, Ask::Claims(status), keys));
                continue;
            };
            let is_new = |key: &String| !old.source_keys().any(|o| o == key);
            let new: Vec<String> = keys.iter().filter(|k| is_new(k)).cloned().collect();
            rest |= new.is_empty()
                || !old.links.iter().all(|l| card.links.contains(l))
                || !old.people.iter().all(|p| card.people.contains(p));
            // New source links only: the card has its other claims from the
            // sources before. When the new ones decide a proposal, all of them
            // together must support the decision.
            let decides = status != c.before.draft_status();
            if !decides {
                keys.clone_from(&new);
                linked.push(card.id.clone());
            }
            if !new.is_empty() {
                let ask = if decides {
                    Ask::Claims(status)
                } else {
                    Ask::Links
                };
                checks.push((card, ask, keys));
            }
        }
        let checked = checks.len();
        let mut issues: Vec<(CardId, String)> = Vec::new();
        let mut add_issue =
            |id: CardId, issue: String| match issues.iter_mut().find(|(known, _)| *known == id) {
                None => issues.push((id, issue)),
                Some((_, why)) if *why == issue => {}
                Some((_, why)) => *why = format!("{why}; {issue}"),
            };
        // A source that gives an order to an AI system does say what the card
        // says. So the question is another one for each card that can pass it on,
        // as long as its owner did not read that and say yes.
        let mut orders = 0;
        for (card, ask, keys) in &mut checks {
            let Ask::Claims(status) = *ask else {
                continue;
            };
            let sources = keys.iter().map(|key| TextOf::Source(key.clone()));
            let text = [TextOf::Card(card.id.clone())].into_iter();
            let marked = suspects.marked(text.chain(sources));
            if suspects.asks(marked) && !is_order_read(record, &card.id) {
                *ask = Ask::Orders { status, marked };
                orders += 1;
            }
        }
        for id in linked {
            // No question is about new links and people, so a mark is enough.
            if suspects.marked([TextOf::Card(id.clone())]) && !is_order_read(record, &id) {
                add_issue(id, format!("{ORDER}: {NEW_LINK}"));
            }
        }
        // Before the models read. This can take a while.
        let mut missing = BTreeSet::new();
        for key in checks.iter().flat_map(|(.., keys)| keys) {
            if !missing.contains(key) && self.lacks_event(key).await? {
                missing.insert(key.clone());
            }
        }
        let mut new = Vec::new();
        let mut unreadable: BTreeMap<CardId, Error> = BTreeMap::new();
        let mut stopped = None;
        {
            let (known, missing) = (&*asked, &missing);
            let mut verdicts = futures::stream::iter(checks)
                .map(|(card, ask, keys)| async move {
                    let incomplete = keys.iter().any(|key| missing.contains(key));
                    let keys = keys.iter().map(String::as_str);
                    let sources = match self.sources_of(keys).await {
                        Ok(sources) => sources,
                        Err(e) => return (card.id, false, Err(NoReview::Broken(e))),
                    };
                    let check = Check {
                        reviewer,
                        card: &card,
                        ask,
                        sources: &sources,
                    };
                    let checked = check.run(known).await;
                    (card.id, incomplete && !sources.is_empty(), checked)
                })
                .buffered(self.loaded().policy.settings.batch.parallel);
            while let Some((id, not_all, checked)) = verdicts.next().await {
                match checked {
                    Ok((verdict, key)) => {
                        // A missing source can say what the others do not. But an
                        // order in one of them does not go away with it.
                        if !verdict.ok {
                            let why = match not_all && !verdict.order {
                                true => NOT_ALL.into(),
                                false => wrong(&verdict),
                            };
                            add_issue(id, why);
                        }
                        new.extend(key.map(|key| (key, verdict)));
                    }
                    // The model works, but not with this card. Go on with the
                    // others.
                    Err(NoReview::Silent(e)) if !e.is_retryable() => {
                        unreadable.insert(id, e);
                    }
                    Err(e) => {
                        stopped = Some(e);
                        break;
                    }
                }
            }
        }
        // A pass that stops half way goes on from here next time.
        for (key, verdict) in new {
            asked.add_verdict(key, verdict);
        }
        self.keep_asked(&record.id, asked).await?;
        if let Some(e) = stopped {
            return Err(e);
        }
        if !unreadable.is_empty() {
            let tries = asked.failures(&approver.to_string(), &record.head) + 1;
            let all = unreadable.len() == checked;
            for (id, e) in unreadable {
                if all || tries < UNREADABLE {
                    return Err(NoReview::Silent(e));
                }
                // It reads the others. So their change does not wait for this card.
                let issue = format!("{approver} gives no usable answer about it: {e}");
                add_issue(id, issue);
            }
        }
        let mut change_ok = true;
        let mut reason = format!("{} checked against the sources", counted(checked, "card"));
        if orders > 0 {
            reason = format!("{reason}, {orders} also for orders to an AI system");
        }
        if rest {
            let l = self.loaded();
            let sections = self.sections(&l.tree, diff, Reader::Reviewer).await?;
            for part in parts(&sections, REVIEW_CHARS) {
                let verdict = self.review_once(asked, reviewer, &part).await;
                self.keep_asked(&record.id, asked).await?;
                let verdict = verdict?;
                if !verdict.ok {
                    change_ok = false;
                    reason = format!("the change is not sound: {}", verdict.issues.join("; "));
                    break;
                }
            }
        }
        let nodes = diff.nodes_changed.iter().map(|(_, new)| new);
        for node in nodes.chain(&diff.nodes_added) {
            let marked = suspects.marked([TextOf::Node(node.id.clone())]);
            if !change_ok || !suspects.asks(marked) {
                continue;
            }
            let verdict = self.check_node_once(asked, reviewer, node, marked).await;
            self.keep_asked(&record.id, asked).await?;
            let verdict = verdict?;
            if !verdict.ok {
                change_ok = false;
                let why = verdict.issues.join("; ");
                reason = format!("the change is not sound: node {}: {why}", node.id);
            }
        }
        let review = Review {
            approver: approver.clone(),
            by: reviewer.writer.id(),
            approve: issues.is_empty() && change_ok,
            reason,
            prompt_version: Some(reviewer.writer.prompt_version()),
            at: self.now(),
            level: Some(record.level.clone()),
        };
        Ok(Reviewed {
            review,
            issues,
            missing,
        })
    }

    /// The cards that are hidden now, and that the new texts of this change can
    /// tell about.
    async fn hidden_since(&self, record: &PrRecord, diff: &PrDiff) -> Result<Vec<String>> {
        let mut bad = Vec::new();
        for (card, ..) in &diff.cards_moved {
            if tells_about(record, card)
                && let Some(main) = self.unchecked.get_card(card).await?
                && !is_told(&main)
            {
                bad.push(format!("card {card} is hidden now"));
            }
        }
        Ok(bad)
    }

    /// The cards that a person decided about, or still has to. A pass gave them
    /// to their owners and stopped before they were out. Or the decision came
    /// while the pipeline read their events.
    async fn decided(&self, record: &PrRecord, diff: &PrDiff) -> Result<BTreeMap<CardId, Decided>> {
        let mut decided = BTreeMap::new();
        if record.flags.contains(GAVE) {
            // A merged card whose text is out already can still be replaced by a new one.
            for p in brought(diff) {
                let hold = hold_id(&record.id, p.id.as_str());
                if let Some(says) = self.owner_says(&hold, &p.id).await? {
                    decided.insert(p.id.clone(), says);
                }
            }
        }
        if record.kind == PrKind::Ingest {
            // In this order: the owner of a held card decides about all of it.
            let before = self.decided_before(record, diff).await?;
            let unwanted = self.unwanted(record, diff).await?;
            for (card, says) in before.into_iter().chain(unwanted) {
                decided.entry(card).or_insert(says);
            }
        }
        Ok(decided)
    }

    /// New cards of events that were read before. Such a card was deleted or
    /// refused, or it is held. The pipeline does not give it, but it can have read
    /// the event before that.
    async fn decided_before(
        &self,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<BTreeMap<CardId, Decided>> {
        let mut decided = self.decided_links(record, diff).await?;
        if diff.cards_added.is_empty() {
            return Ok(decided);
        }
        let new: Vec<CardId> = diff.cards_added.iter().map(|(_, p)| p.id.clone()).collect();
        let mut events: BTreeSet<String> = record.sources.iter().cloned().collect();
        for (_, p) in &diff.cards_added {
            // An event that comes again has left the change, but the card is from it.
            if let Some(version) = self.unchecked.get_version(&p.hash).await? {
                events.extend(version.content.source_keys().map(str::to_string));
            }
        }
        let mut gone: BTreeSet<CardId> = BTreeSet::new();
        for key in &events {
            gone.extend(self.gone_cards(key).await?);
        }
        let names: Vec<String> = new.iter().map(ToString::to_string).collect();
        let mut holds = self.store.holds_about(&names).await?;
        if !record.flags.contains(INCOMPLETE) {
            // The events are all on record, and gave these cards. So an item that
            // only lacks its event ends now.
            holds.retain(|h| !lacks_text(h));
        }
        let held: BTreeSet<&CardId> = holds.iter().flat_map(|h| &h.cards).map(|c| &c.id).collect();
        for (_, p) in &diff.cards_added {
            let says = match held.contains(&p.id) {
                true => Decided::Later,
                false if gone.contains(&p.id) => Decided::No,
                false => continue,
            };
            decided.insert(p.id.clone(), says);
        }
        Ok(decided)
    }

    /// The same for what these events give to merged cards.
    async fn decided_links(
        &self,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<BTreeMap<CardId, Decided>> {
        let mut decided = BTreeMap::new();
        let changed = diff.cards_changed.iter().filter(|c| c.content_changed());
        let changed: Vec<_> = changed.collect();
        let mut confirmed = BTreeMap::new();
        for key in record.sources.iter().filter(|_| !changed.is_empty()) {
            let doc = self.store.get_source(key).await?;
            let mark = doc.and_then(|doc| doc.event).map(|event| mark_of(&event));
            confirmed.extend(mark.filter(|m| m.kind != "source").map(|m| (key, m)));
        }
        let (nothing, late) = (Plan::default(), record.flags.contains(INCOMPLETE));
        for change in changed {
            let before = self.unchecked.get_version(&change.before.hash).await?;
            let after = self.unchecked.get_version(&change.after.hash).await?;
            let (Some(before), Some(after)) = (before, after) else {
                continue;
            };
            let (before, after) = (before.content, after.content);
            let sources = after.source_keys().map(|key| (key, Link::source(key)));
            let people = confirmed.iter().map(|(key, m)| (key.as_str(), m.clone()));
            let (mut refused, mut waits, mut others) = (false, false, false);
            for (key, mark) in sources.chain(people) {
                if before.links.contains(&mark) || !after.links.contains(&mark) {
                    continue;
                }
                let no = self.is_refused_link(&nothing, &nothing, &before, key);
                let later = self.waits_with(&nothing, &nothing, &before, key, &mark, late);
                if no.await? {
                    refused = true;
                } else if later.await?.is_some() {
                    waits = true;
                } else {
                    others = true;
                }
            }
            let says = match (refused, waits, others) {
                (false, false, _) => continue,
                (true, false, false) => Decided::No,
                (false, true, false) => Decided::Later,
                _ => Decided::Again,
            };
            decided.insert(change.after.id.clone(), says);
        }
        Ok(decided)
    }

    /// The cards that get something from an event that its owner discarded, while
    /// the pipeline opened the pull request.
    async fn unwanted(
        &self,
        record: &PrRecord,
        diff: &PrDiff,
    ) -> Result<BTreeMap<CardId, Decided>> {
        let mut unwanted = BTreeMap::new();
        if !record.flags.contains(UNWANTED) {
            return Ok(unwanted);
        }
        for p in brought(diff) {
            let Some(version) = self.unchecked.get_version(&p.hash).await? else {
                continue;
            };
            let (mut discarded, mut others) = (false, false);
            for key in version.content.source_keys() {
                let doc = self.store.get_source(key).await?;
                match doc.is_some_and(|doc| is_discarded(&doc)) {
                    true => discarded = true,
                    false => others = true,
                }
            }
            if discarded {
                let says = if others { Decided::Again } else { Decided::No };
                unwanted.insert(p.id.clone(), says);
            }
        }
        Ok(unwanted)
    }

    /// What the owner of a card said about this held item. `None`: there is no
    /// such item. In this order: a discard leaves its note first, and a release
    /// its pull request. After that the item goes.
    async fn owner_says(&self, hold: &str, card: &CardId) -> Result<Option<Decided>> {
        let waits = self.store.get_hold(hold).await?.is_some();
        if self.store.kv_get(ns::TAKEN_BACK, hold).await?.is_some() {
            return Ok(Some(Decided::No));
        }
        if waits {
            return Ok(Some(Decided::Later));
        }
        let about = self.store.prs_about(&[card.to_string()]).await?;
        let is_out = about.iter().any(|r| released(r) == Some(hold));
        Ok(is_out.then_some(Decided::Released))
    }

    /// Take these cards out of the pull request. True when there were some.
    async fn drop_decided(&self, record: &mut PrRecord, files: &Loaded2) -> Result<bool> {
        let decided = self.decided(record, &files.diff).await?;
        if decided.is_empty() {
            return Ok(false);
        }
        let no = decided.iter().filter(|(_, says)| **says == Decided::No);
        let no: BTreeSet<&CardId> = no.map(|(id, _)| id).collect();
        for key in &record.sources {
            self.unname(key, &no).await?;
        }
        let again = decided.iter().filter(|(_, says)| **says == Decided::Again);
        let again: BTreeSet<&CardId> = again.map(|(id, _)| id).collect();
        if !again.is_empty() {
            self.note_again(record, Some(&again)).await?;
        }
        let cards = decided.iter().map(|(id, d)| (id.clone(), d.why().into()));
        let cards: Vec<(CardId, String)> = cards.collect();
        self.drop_cards(record, files, &cards, Leave::Decided)
            .await?;
        self.store.put_pr(record).await?;
        if !again.is_empty() {
            self.send_again().await?;
        }
        Ok(true)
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
        let reason = match why {
            Leave::Held => Some(HoldReason::Unverified),
            Leave::Disputed => Some(HoldReason::Disputed),
            Leave::Decided | Leave::Again | Leave::OffRecord => None,
        };
        // The description shows only what is left.
        let mut after = files.after.clone();
        for change in &changes {
            match &change.content {
                Some(bytes) => after.insert(change.path.clone(), bytes.clone()),
                None => after.remove(&change.path),
            };
        }
        let left = PrDiff::from_files(&files.before, &after);
        let stays = left.to_ops();
        if why == Leave::Held {
            // Upkeep would join the same two cards again, before the owner decides.
            let mut leaves = files.diff.to_ops();
            leaves.retain(|op| !stays.contains(op));
            self.leave_part_alone(record, &leaves).await?;
        }
        if reason.is_some() && record.flags.insert(GAVE.into()) {
            // First on record: the forge can refuse the commit, and an owner can
            // decide before the next pass.
            self.store.put_pr(record).await?;
        }
        // The dropped text: versions that this pull request staged for these cards.
        let mut dropped = Vec::new();
        for (_, p) in files.diff.pointers_after() {
            let Some((_, issue)) = cards.iter().find(|(c, _)| c == &p.id) else {
                continue;
            };
            dropped.push(p.hash.clone());
            if let Some(reason) = reason
                && let Some(v) = self.store.get_version(&p.hash).await?
            {
                self.hold_card(record, v.content, reason, issue).await?;
            }
            if why == Leave::Disputed {
                // The held item tells what they said.
                self.forget_reports(&p.id).await?;
            }
        }
        // Each event of a batch that changed the card gave it a new text.
        for hash in &record.staged {
            let version = self.unchecked.get_version(hash).await?;
            if version.is_some_and(|v| out.contains(&v.content.id)) {
                dropped.push(hash.clone());
            }
        }
        let about = format!(
            "{}\n\nSome cards left this pull request after it was opened.",
            title_of(record)
        );
        let tree = &self.loaded().tree;
        let body = self.body(&about, record.kind, tree, &left).await?;
        self.forge.set_body(&record.id, &body).await?;
        let names: Vec<String> = cards
            .iter()
            .map(|(c, why)| format!("`{c}`: {}", code(why)))
            .collect();
        let note = match why {
            Leave::Held | Leave::Disputed => "They wait for their owner.",
            Leave::Decided => "A person decided about them, or still has to.",
            Leave::Again => "They are processed again.",
            Leave::OffRecord => "What other sources say about it is processed again.",
        };
        let note = format!(
            "Removed from this change:\n\n- {}\n\n{note}",
            names.join("\n- ")
        );
        let head = self
            .forge
            .commit_to_pr(
                &record.id,
                &record.head,
                changes,
                "Remove cards from this change",
            )
            .await?;
        record.ops = stays;
        // The reviews and votes so far cover what is left.
        let before = std::mem::replace(&mut record.head, head);
        record.earlier_heads.push(before);
        described(record);
        if matches!(why, Leave::Held | Leave::Disputed | Leave::Decided) {
            // All that went to the owners is out now.
            record.flags.remove(GAVE);
        }
        // Only text that this pull request staged. Merged text stays.
        self.discard(&dropped, Some(&record.id)).await?;
        record.staged.retain(|hash| !dropped.contains(hash));
        // Last, because the forge can refuse the commit in each pass. The cards
        // are out, so a comment that gets lost must not stop the rest.
        if let Err(e) = self.forge.comment(&record.id, &note).await {
            self.note_error("review.comment", &record.id, &e).await;
        }
        Ok(())
    }

    /// Give the text of a card that did not get through to its owner.
    async fn hold_card(
        &self,
        record: &PrRecord,
        card: CardContent,
        reason: HoldReason,
        detail: &str,
    ) -> Result<()> {
        let id = hold_id(&record.id, card.id.as_str());
        if self.owner_says(&id, &card.id).await?.is_some() {
            // An earlier pass stopped after this.
            return Ok(());
        }
        let card = self.without_old_confirmations(record, card).await?;
        let merged = self.unchecked.get_card(&card.id).await?;
        if merged.is_some_and(|merged| merged.content == card) {
            // The main branch has all of it, so there is nothing to decide.
            return Ok(());
        }
        let l = self.loaded();
        let hours = l.policy.settings.retention.hold_hours;
        let mut sources = Vec::new();
        for key in &record.sources {
            let doc = self.store.get_source(key).await?;
            let event = doc.and_then(|d| d.event);
            // A confirmation is not a source of the card. And a source can be
            // too late to be on record.
            if card.source_keys().any(|k| k == key)
                || event.is_some_and(|e| card.links.contains(&mark_of(&e)))
            {
                sources.push(key.clone());
            }
        }
        // An event that comes again has left the change, but the card is from it.
        let new = self.new_sources(&card).await?.into_iter();
        sources.extend(new.filter(|key| !record.sources.contains(key)));
        self.audit(
            "merge-bot",
            "hold.create",
            &id,
            json!({ "reason": reason, "card": card.id, "detail": detail, "pr": record.id }),
        )
        .await;
        let order_read = is_order_read(record, &card.id);
        let hold = Hold {
            id,
            reason,
            detail: detail.to_string(),
            owner: card.owner.clone(),
            team: record.team.clone().unwrap_or_else(|| card.owner.clone()),
            event: None,
            sources,
            cards: vec![card],
            level: refused(&l.policy.levels, record),
            order_read,
            joins: joins(record),
            created: self.now(),
            expires: self.now() + ChronoDuration::hours(i64::from(hours)),
        };
        self.store.put_hold(hold.clone()).await?;
        self.after_hold(&hold).await
    }

    /// Give the card text of a rejected change to the owners as held items.
    async fn hold_cards(&self, record: &PrRecord, diff: &PrDiff, detail: &str) -> Result<()> {
        for (_, p) in diff.pointers_after() {
            if record.staged.contains(&p.hash)
                && let Some(v) = self.store.get_version(&p.hash).await?
            {
                self.hold_card(record, v.content, HoldReason::Unverified, detail)
                    .await?;
            }
        }
        Ok(())
    }

    /// Did the owner discard these cards after the release? That can be when the
    /// owner did not hear that the release worked.
    async fn taken_back(&self, record: &PrRecord) -> Result<bool> {
        match released(record) {
            Some(hold) => Ok(self.store.kv_get(ns::TAKEN_BACK, hold).await?.is_some()),
            None => Ok(false),
        }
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
    /// that we wrote. After a crash it can be on record as one that somebody
    /// opened by hand, but its branch has a name of ours.
    async fn wipe(&self, record: &PrRecord, note: &str) -> Result<()> {
        let ours = record.kind != PrKind::External
            || record.flags.iter().any(|f| f.starts_with(DESCRIBED))
            || record.branch.starts_with(OUR_BRANCHES);
        let mut ops = record.ops.iter();
        if !ours || !ops.any(|op| matches!(op, Op::PutCard { .. })) {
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
    /// cards of this change were `compared` with it, or counts again since then
    /// (`shown`)? Gives each card that has to do with something new there, and
    /// what it is. It must be planned again.
    async fn recheck(
        &self,
        l: &Loaded,
        compared: Option<&Compared>,
        shown: &BTreeSet<CardId>,
        diff: &PrDiff,
    ) -> Result<Vec<(CardId, CardId, Relation)>> {
        let mut out = Vec::new();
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
            let mut seen: BTreeSet<CardId> = p.relations().cloned().collect();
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
                    Some(c) => {
                        self.pointer_at(l, &c.commit, &other.node, &other.content.id, &mut files)
                            .await?
                    }
                    None => None,
                };
                if earlier.is_some_and(|e| e.counts() && idea(&e) == idea(&other.pointer))
                    && !shown.contains(&other.content.id)
                {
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

    /// Compare the new cards of a change with what the main branch has now, as
    /// far as nobody did that. False when it cannot merge in this pass: the
    /// comparison must wait, or cards left because they are planned again.
    async fn compare_new(
        &self,
        l: &Loaded,
        record: &mut PrRecord,
        files: &Loaded2,
    ) -> Result<bool> {
        let now = self.compares_with(l).await?;
        let before = Compared::of(&record.flags);
        let before = before.as_ref();
        let shown = self.shown_since(before).await?;
        if shown.is_empty() && before.is_some_and(|c| c.commit == now.commit) {
            return Ok(true);
        }
        if self.vectors_missing().await? {
            // The comparison would miss cards.
            self.store.put_pr(record).await?;
            return Ok(false);
        }
        let related = self.recheck(l, before, &shown, &files.diff).await?;
        if related.is_empty() {
            now.mark(&mut record.flags);
            return Ok(true);
        }
        let cards = related.iter().map(|(new, other, relation)| {
            let what = match relation {
                Relation::Same => "the same decision was merged as",
                _ => "a decision about the same thing was merged as",
            };
            (new.clone(), format!("{what} `{other}` in the meantime"))
        });
        let cards: Vec<(CardId, String)> = cards.collect();
        let set: BTreeSet<&CardId> = related.iter().map(|(n, ..)| n).collect();
        let n = self.note_again(record, Some(&set)).await?;
        let detail = json!({ "related": related, "requeued": n });
        self.audit("merge-bot", "pr.recheck", &record.id, detail)
            .await;
        self.drop_cards(record, files, &cards, Leave::Again).await?;
        self.store.put_pr(record).await?;
        self.send_again().await?;
        Ok(false)
    }

    async fn try_merge(
        &self,
        mut record: PrRecord,
        info: PrInfo,
        files: Loaded2,
        report: &mut ReviewReport,
    ) -> Result<()> {
        let l = self.loaded();
        let not_before = self.not_before(&record).await?;
        if not_before.is_some_and(|at| self.now() < at) {
            // The people in the new cards have time to read them.
            self.store.put_pr(&record).await?;
            report.waiting.push(record.id);
            return Ok(());
        }
        if record.kind == PrKind::Ingest && !self.compare_new(&l, &mut record, &files).await? {
            report.waiting.push(record.id);
            return Ok(());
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
        // The reviews can take a long time. The emergency stop counts now. So
        // does an event that was taken off the record, a card that is held now
        // or that its owner discarded, and what a person in a new card reported
        // about it.
        if self.flag("stop.merge").await?
            || self.taken_back(&record).await?
            || !self.decided(&record, &files.diff).await?.is_empty()
            || self.brings_off_record(&record, &files.diff).await?
            || !self.disputed(&record, &files.diff).await?.is_empty()
        {
            self.store.put_pr(&record).await?;
            report.waiting.push(record.id);
            return Ok(());
        }
        let unread = self.unread(&info, &files).await?;
        if !unread.is_empty() {
            let now = self.forge.get_pr(&record.id).await?;
            if now.head_commit != info.head_commit {
                self.store.put_pr(&record).await?;
                report.waiting.push(record.id);
                return Ok(());
            }
            let text = format!(
                "This change cannot merge. These files changed, and nobody has read them:\n\n- {}",
                unread.join("\n- ")
            );
            let detail = json!({ "unread": unread });
            self.audit("merge-bot", "pr.reject", &record.id, detail)
                .await;
            self.close(&record, &text).await?;
            self.on_refused(&mut record, "it has files that nobody has read")
                .await?;
            report.rejected.push(record.id);
            return Ok(());
        }
        let merged = match self.forge.merge(&info, &message).await {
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
                Box::pin(self.finish_merge(&mut record)).await?;
                report.merged.push(record.id);
                Ok(())
            }
            Merged::Conflict => Box::pin(self.rebuild(record, info, files, report)).await,
        }
    }

    /// The main branch moved and the change no longer applies. Build it again
    /// on the new main branch, field by field. If both sides changed the same
    /// thing, process the events again instead of guessing. Removals and
    /// deletions have no events: they are planned again.
    async fn rebuild(
        &self,
        mut record: PrRecord,
        info: PrInfo,
        files: Loaded2,
        report: &mut ReviewReport,
    ) -> Result<()> {
        self.sync().await?;
        let l = self.loaded();
        // While it waits for its people, others can merge as often as they like.
        let approved = state_of(&l.policy.levels, &record) == ApprovalState::Approved;
        let misses = record.misses + u32::from(approved);
        let seed = format!("{}#rebuild{}", record.branch, record.rebuilds + 1);
        // An earlier try can have stopped right after it opened the new one.
        let mark = rebuilds(&record);
        let mut replacement = self
            .store
            .list_prs(true)
            .await?
            .into_iter()
            .find(|r| r.flags.contains(&mark) && r.state == PrState::Open);
        let mut clash = None;
        if replacement.is_none() {
            let (ops, staged) = match self.plan_cleaning(&record).await? {
                Some(plan) => (plan.ops, plan.staged),
                None => {
                    let (ops, why) = self.plan_rebuild(&record, &files).await?;
                    clash = why;
                    if clash.is_none() && misses > MISSES {
                        clash = Some(
                            "the main branch moved each time when it had all approvals".into(),
                        );
                    }
                    if clash.is_none()
                        && let Some(card) = self.lost_text(&files.diff).await?
                    {
                        clash = Some(format!("the content store lost the text of card {card}"));
                    }
                    let staged = self.own_texts(&record.staged, Some(&record.id));
                    (ops, staged.await?)
                }
            };
            if clash.is_none() && !ops.is_empty() {
                let mut flags = record.flags.clone();
                flags.retain(|f| !f.starts_with(REBUILDS) && f != GAVE);
                flags.insert(mark);
                let opened = self
                    .open_change(
                        &l,
                        record.kind,
                        record.team.as_deref(),
                        record.author.as_deref(),
                        record.title.clone(),
                        format!(
                            "Rebuilt from pull request {} on the newer main branch.",
                            record.id
                        ),
                        ops,
                        staged,
                        record.sources.clone(),
                        &seed,
                        flags,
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

        self.audit(
            "merge-bot",
            "pr.rebuild",
            &record.id,
            json!({ "replaced_by": replacement.as_ref().map(|r| &r.id), "clash": clash, "base": info.base_commit }),
        )
        .await;
        if let Some(new) = replacement {
            record.misses = misses;
            return self.continue_in(record, &new, report).await;
        }
        // First on record, as in `continue_in`.
        record.flags.insert(OUTDATED.into());
        let mut again = false;
        let note = if let Some(why) = &clash {
            again = self.note_again(&mut record, None).await? > 0;
            let events = if again {
                " Its events are processed again."
            } else {
                ""
            };
            format!("This change does not fit any more: {why}.{events}")
        } else {
            "The main branch already holds everything in this change.".to_string()
        };
        if let Some(why) = clash
            .as_ref()
            .filter(|_| record.kind == PrKind::Admin && !again)
        {
            self.tell_dropped(&record, why).await;
        }
        if refused(&l.policy.levels, &record).is_some() {
            // Before the mark is on record: after that the next pass only closes.
            self.leave_alone(&record).await?;
        }
        self.store.put_pr(&record).await?;
        self.close(&record, &note).await?;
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
        let l = self.loaded();
        let diff = &files.diff;
        let mut ops: Vec<Op> = Vec::new();
        let mut clash: Option<String> = None;
        let main_card = |id: CardId| async move { self.unchecked.get_card(&id).await };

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
        let told = |card: &CardId| tells_about(record, card);
        for (card, from, to, after) in &diff.cards_moved {
            match main_card(card.clone()).await? {
                Some(m) if told(card) && !is_told(&m) => {
                    clash = Some(format!("card {card} is hidden now"));
                }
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
                // The pointer of a deleted card.
                None if after.deleted || !told(card) => {
                    // It can have gone along with another change already. Or its
                    // new place is gone since: then it goes along to another
                    // one, see `take_along`.
                    let there = self.pointers_of(&l, from).await?.get(card).is_some();
                    let new = diff.nodes_added.iter().any(|n| &n.id == to);
                    if there && (new || (l.tree.get(to).is_some() && l.tree.is_leaf(to))) {
                        ops.push(Op::MoveCard {
                            card: card.clone(),
                            from: from.clone(),
                            to: to.clone(),
                        });
                    }
                }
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
        for c in &diff.cards_changed {
            match main_card(c.after.id.clone()).await? {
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
                            // It can move with the same change.
                            let moves = diff.cards_moved.iter().any(|(id, ..)| *id == p.id);
                            let node = if moves { c.node.clone() } else { m.node };
                            ops.push(Op::PutCard { node, pointer: p });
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
        Ok((ops, clash))
    }

    /// A rebuilt change can name cards that left the main branch since. A
    /// `see_also` just goes. For all other relations: gives the first one. What
    /// the card named before, as `known`, stays.
    pub(crate) async fn names_gone(
        &self,
        p: &mut Pointer,
        known: Option<&Pointer>,
        added: &BTreeSet<&CardId>,
    ) -> Result<Option<CardId>> {
        let known: BTreeSet<&CardId> = known.into_iter().flat_map(Pointer::relations).collect();
        let new = p
            .relations()
            .filter(|c| !known.contains(c) && !added.contains(c));
        for other in new.cloned().collect::<Vec<_>>() {
            if self.unchecked.get_card(&other).await?.is_some() {
                continue;
            }
            if !p.see_also.contains(&other) {
                return Ok(Some(other));
            }
            p.see_also.retain(|c| c != &other);
        }
        Ok(None)
    }

    /// The node for a new card of a rebuilt change: the one it was planned
    /// for, unless that one was split or merged in the meantime.
    pub(crate) async fn leaf_for(&self, l: &Loaded, node: &NodeId, p: &Pointer) -> Result<NodeId> {
        let is_leaf = |id: &NodeId| l.tree.get(id).is_some() && l.tree.is_leaf(id);
        if is_leaf(node) {
            return Ok(node.clone());
        }
        // Those that it only names (`see_also`) are in other branches.
        for other in p.relations().filter(|id| !p.see_also.contains(id)) {
            if let Some(card) = self.unchecked.get_card(other).await?
                && is_leaf(&card.node)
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
                    self.unchecked.get_card(&p.id).await?.filter(|_| staged)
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
        // Before the store follows, because a deletion takes the names of the
        // owners away. A pass that stops half way starts here again.
        if record.flags.insert(TOLD.into()) {
            self.tell_merged(record, &commit).await?;
            self.store.put_pr(record).await?;
        }
        // Not only the files of this pull request: a person can have merged
        // something else since the last look at the main branch.
        self.sync().await?;
        if self.loaded().head != commit {
            self.keep_history(&commit, record).await?;
        }
        // Staged text that did not make it into the merge.
        self.discard(&record.staged, Some(&record.id)).await?;
        if record.kind != PrKind::Ingest {
            self.take_sources(record).await?;
        }
        self.end_release(record).await?;
        self.after_delete(record).await?;
        if self.loaded().head != commit && self.tells_deleted(record).await? {
            self.wipe(record, DELETED).await?;
            forget_reasons(record);
        }
        let events = record.sources.iter().cloned().collect();
        let left = self.forget_unused(&events, Ended::Merged(record)).await?;
        forget_nodes(record);
        self.forget_asked(&record.id).await?;
        self.note_sample(record, &commit).await?;
        // As long as this one is open, others leave its events alone.
        let left = self.note_freed(&left, brought_by(record)).await?;
        record.state = PrState::Merged;
        record.applied = true;
        self.store.put_pr(record).await?;
        self.forget_freed(left, Ended::Merged(record)).await?;
        // Last, because a vote can come at any time before.
        self.forget_votes(record).await?;
        self.count_cards(record).await
    }

    /// The audit log and the owners hear about a merge.
    async fn tell_merged(&self, record: &PrRecord, commit: &str) -> Result<()> {
        let mut notices = Vec::new();
        for to in self.who_hears(record).await? {
            notices.push(Notice {
                kind: "merged".into(),
                to,
                title: format!("Merged at {}: {}", record.level, record.title),
                detail: json!({ "pr": record.id, "commit": commit, "level": record.level }),
            });
        }
        for op in record.ops.iter().filter(|_| record.kind == PrKind::Sweep) {
            if let Op::PutCard { pointer: p, .. } = op
                && p.note.as_deref() == Some(EXPIRED)
                && let Some(card) = self.store.get_card(&p.id).await?
            {
                notices.push(Notice {
                    kind: "proposal_expired".into(),
                    to: card.content.owner,
                    // No text: its event can be off the record since.
                    title: format!("Proposal {} ran out without a decision", p.id),
                    detail: json!({ "card": p.id, "review_by": card.pointer.review_by }),
                });
            }
        }
        // Every reader can see the record. The audit log keeps all of it.
        let merged = json!({
            "commit": commit,
            "kind": record.kind.as_str(),
            "level": record.level,
            "reasons": record.reasons,
            "reviews": record.reviews,
            "sources": record.sources,
        });
        self.audit("merge-bot", "merge", &record.id, merged).await;
        self.bump("merged", 1).await;
        for notice in notices {
            self.notifier.notify(notice).await;
        }
        Ok(())
    }

    /// Who hears about a merge. `owner` stands for the team of the change, for
    /// the owner of each card that it touches, before and after, and for the
    /// owner of each branch where it changes the tree.
    async fn who_hears(&self, record: &PrRecord) -> Result<BTreeSet<String>> {
        let l = self.loaded();
        let names = l.policy.levels.notify(&record.level);
        let mut names: BTreeSet<String> = names.into_iter().map(str::to_string).collect();
        if !names.remove("owner") {
            return Ok(names);
        }
        let mut owners: BTreeSet<String> = record.team.iter().cloned().collect();
        for op in &record.ops {
            let (id, new) = match op {
                Op::PutCard { pointer, .. } => (&pointer.id, self.text_of(pointer).await?),
                Op::MoveCard { card, .. } => (card, None),
                Op::PutNode { node } => {
                    let old = branch_owner(&l.tree, &node.id);
                    let above = || node.parent.as_ref().and_then(|p| branch_owner(&l.tree, p));
                    owners.extend(old.map(str::to_string));
                    owners.extend(node.owner.clone().or_else(|| above().map(str::to_string)));
                    continue;
                }
                Op::RemoveNode { id } => {
                    owners.extend(branch_owner(&l.tree, id).map(str::to_string));
                    continue;
                }
                _ => continue,
            };
            let old = self.store.get_card(id).await?.map(|c| c.content);
            owners.extend(old.into_iter().chain(new).map(|card| card.owner));
        }
        // A card without its text has no owner.
        owners.remove("");
        if owners.is_empty() {
            owners.insert("admin".into());
        }
        names.extend(owners);
        Ok(names)
    }

    /// Add the sources of the cards that a change deletes. After the merge
    /// they are looked at again, and then the cards do not name them any more.
    pub(crate) async fn add_deleted_sources(
        &self,
        sources: &mut Vec<String>,
        ops: &[Op],
    ) -> Result<()> {
        for id in deleted(ops) {
            if let Some(card) = self.unchecked.get_card(id).await? {
                for key in self.events_of(&card).await? {
                    if !sources.contains(&key) {
                        sources.push(key);
                    }
                }
            }
        }
        Ok(())
    }

    /// The text of a merged card can name the event of another card: the sweep
    /// joined the two, and people decided about that later. The other card can
    /// be there still, or it is deleted since.
    async fn take_sources(&self, record: &PrRecord) -> Result<()> {
        for hash in &record.staged {
            let Some(version) = self.unchecked.get_version(hash).await? else {
                continue;
            };
            // What the main branch has now counts.
            let Some(card) = self.unchecked.get_card(&version.content.id).await? else {
                continue;
            };
            // The card names its sources, but not the events that confirm it.
            let named = card.content.source_keys();
            let keys: BTreeSet<&str> = named
                .chain(record.sources.iter().map(String::as_str))
                .collect();
            for key in keys {
                self.lead_to(key, &card.content, None).await?;
            }
        }
        Ok(())
    }

    /// A person can merge a change, and a deletion after it, before the merge
    /// bot sees that. Then its description tells a text that is gone.
    async fn tells_deleted(&self, record: &PrRecord) -> Result<bool> {
        for op in &record.ops {
            if let Op::PutCard { pointer, .. } = op
                && !pointer.deleted
                && self.unchecked.get_version(&pointer.hash).await?.is_none()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// After a merge that took text away: remove what else has it. That is
    /// the old texts of cards that lost only a link or a person, held cards,
    /// and what pull requests say. The summaries of the tree are written again.
    /// Safe to run again when it stopped half way.
    async fn after_delete(&self, record: &mut PrRecord) -> Result<()> {
        let gone = deleted(&record.ops);
        let mut changed = gone.clone();
        for op in &record.ops {
            match op {
                Op::PutCard { node, pointer } if gone.contains(&pointer.id) => {
                    self.renew_summaries(node).await?;
                    self.forget_reports(&pointer.id).await?;
                }
                Op::PutCard { pointer, .. }
                    if Self::is_removal(record) && record.staged.contains(&pointer.hash) =>
                {
                    self.store.drop_old_versions(&pointer.id).await?;
                    changed.insert(&pointer.id);
                }
                _ => {}
            }
        }
        if changed.is_empty() {
            return Ok(());
        }
        for key in record.sources.iter().filter(|_| Self::is_removal(record)) {
            // Its cards went because of another event. What this one says still
            // counts, so it gives its own card.
            let gives = |doc: &SourceDoc| {
                let hints = doc.event.as_ref().and_then(|e| e.hints.as_ref());
                let confirms = hints.is_some_and(|h| h.action == HintAction::Confirm);
                !confirms && cards_of(doc).iter().any(|c| gone.contains(c))
            };
            self.again_after(key, &record.id, None, gives).await?;
        }
        let names: Vec<String> = changed.iter().map(ToString::to_string).collect();
        for mut old in self.store.prs_about(&names).await? {
            // The description of a card names the cards that it is related to.
            let mentions = old.ops.iter().any(|op| match op {
                Op::PutCard { pointer: p, .. } => {
                    changed.contains(&p.id) || p.relations().any(|id| gone.contains(id))
                }
                _ => false,
            });
            if !mentions {
                continue;
            }
            if old.state != PrState::Closed {
                self.wipe(&old, DELETED).await?;
            }
            if old.state == PrState::Open && old.id != record.id {
                // It goes on. The next look at it writes what is left.
                old.flags.insert(TOLD_DELETED.into());
                self.forget_asked(&old.id).await?;
                forget_reasons(&mut old);
                self.store.put_pr(&old).await?;
            } else if old.id != record.id && forget_reasons(&mut old) {
                self.store.put_pr(&old).await?;
            }
        }
        forget_reasons(record);
        Ok(())
    }

    /// Something is done. The text of its events goes when nothing needs it any
    /// more. A held card needs it, an open pull request, and a card on the main
    /// branch. Gives the events that keep their text.
    pub(crate) async fn forget_unused(
        &self,
        events: &BTreeSet<String>,
        ended: Ended<'_>,
    ) -> Result<BTreeSet<String>> {
        let mut left = events.clone();
        let mut look = events.clone();
        for _ in 0..TRIES {
            for (key, seen) in self.look_at_events(&look, ended).await? {
                if seen != Look::Changed {
                    look.remove(&key);
                }
                if seen == Look::Forgotten {
                    left.remove(&key);
                }
            }
            if look.is_empty() {
                return Ok(left);
            }
        }
        Err(changes(look.first().map_or("", String::as_str)))
    }

    /// One look at these events. Another process can change a record in this
    /// moment, because something else ended. Then this look can be too old.
    async fn look_at_events(
        &self,
        events: &BTreeSet<String>,
        ended: Ended<'_>,
    ) -> Result<BTreeMap<String, Look>> {
        let (pr, held) = match ended {
            Ended::Merged(record) | Ended::Closed(record) => (Some(record), None),
            Ended::Hold(hold) => (None, Some(hold)),
            Ended::Cards(_) | Ended::Other => (None, None),
        };
        let ended_pr = pr.map(|record| record.id.as_str());
        // Some of the cards that a merge brought can be deleted already. That is
        // no refusal.
        let brought = match ended {
            Ended::Merged(record) => brought_by(record),
            _ => BTreeSet::new(),
        };
        let mut seen: BTreeMap<String, Look> = BTreeMap::new();
        let mut records = Vec::new();
        // Their text is gone, or it waits with the event for its owner. But they
        // can name a card that nobody has any more.
        let mut names_only = Vec::new();
        for key in events {
            seen.insert(key.clone(), Look::Forgotten);
            let doc = match self.record_of(key).await? {
                Some((doc, false)) => doc,
                Some((_, true)) => {
                    // The pipeline can write its record at this moment.
                    seen.insert(key.clone(), Look::Kept);
                    continue;
                }
                None => continue,
            };
            match (&doc.event, &doc.outcome) {
                (Some(event), SourceOutcome::Carded { .. }) => records.push((mark_of(event), doc)),
                (None, _) if !cards_of(&doc).is_empty() => names_only.push(doc),
                _ => {}
            }
        }
        if records.is_empty() && names_only.is_empty() {
            return Ok(seen);
        }
        // In this order: a released card moves the same way while this looks.
        let marks = records.iter().map(|(m, _)| m.target.clone());
        let named = names_only.iter().flat_map(cards_of);
        let names: BTreeSet<String> = marks.chain(named.map(ToString::to_string)).collect();
        let names: Vec<String> = names.into_iter().collect();
        let holds = self.store.holds_about(&names).await?;
        let open = self.store.list_prs(true).await?;
        // A pull request that was replaced only has to close. What it had
        // belongs to the new one.
        let replaced = |pr: &str| {
            let by = open.iter().find(|r| r.id == pr);
            by.is_some_and(|r| ended_pr.is_some() && r.replaced_by.as_deref() == ended_pr)
        };
        let others = open.iter().filter(|r| r.replaced_by.is_none());
        let others: Vec<&PrRecord> = others.filter(|r| Some(&*r.id) != ended_pr).collect();
        let over: BTreeSet<CardId> = match ended {
            Ended::Merged(record) | Ended::Closed(record) => brought_by(record),
            Ended::Hold(hold) => hold.cards.iter().map(|c| c.id.clone()).collect(),
            Ended::Cards(cards) => cards.clone(),
            Ended::Other => BTreeSet::new(),
        };
        // A card that was refused leaves the records of its events. So does a
        // merged card that does not get what an event gave it.
        let there = async |doc: &SourceDoc| -> Result<Vec<CardId>> {
            let mut left = Vec::new();
            for id in cards_of(doc) {
                if !over.contains(id) || self.has_event(id, doc, &holds, &others).await? {
                    left.push(id.clone());
                }
            }
            Ok(left)
        };
        for mut doc in names_only {
            let left = there(&doc).await?;
            if left.iter().any(|id| over.contains(id)) {
                // Something else has it still, and can end at this moment too.
                seen.insert(doc.key.clone(), Look::Kept);
            }
            if left == cards_of(&doc) {
                continue;
            }
            let before = doc.clone();
            match &mut doc.outcome {
                SourceOutcome::Carded { .. } if left.is_empty() => {
                    doc.outcome = SourceOutcome::Rejected;
                }
                SourceOutcome::Carded { cards, .. } | SourceOutcome::Held { cards, .. } => {
                    *cards = left;
                }
                _ => {}
            }
            let key = doc.key.clone();
            if !self.store.replace_source(doc, Some(&before)).await? {
                seen.insert(key, Look::Changed);
            }
        }
        let mut texts: Option<Vec<CardContent>> = None;
        for (mark, mut doc) in records {
            let before = doc.clone();
            let SourceOutcome::Carded { cards, pr } = &doc.outcome else {
                continue;
            };
            // A deletion did not bring the events of its cards. And a hold can
            // name the events of cards that were merged before.
            let its = pr
                .as_deref()
                .is_some_and(|pr| Some(pr) == ended_pr || replaced(pr))
                || held.is_some_and(|h| h.cards.iter().any(|c| cards.contains(&c.id)));
            let rejected = cards.is_empty() || its && !cards.iter().any(|c| brought.contains(c));
            // The mark of a confirmation names only a person, who can have
            // confirmed other cards too.
            let has_it = |c: &CardContent| {
                c.links.contains(&mark) && (mark.kind == "source" || cards.contains(&c.id))
            };
            let mut needed = holds.iter().flat_map(|h| &h.cards).any(has_it);
            for id in cards {
                let card = self.unchecked.get_card(id).await?;
                needed |= card.is_some_and(|c| is_changed(&c) || has_it(&c.content));
            }
            let next = others.iter().find(|r| r.sources.contains(&doc.key));
            if !needed && next.is_none() {
                // The text that a person released can join two cards. Then it
                // names the event of the other one too.
                if texts.is_none() {
                    let mut all = Vec::new();
                    for record in &others {
                        all.extend(self.contents(record).await?);
                    }
                    texts = Some(all);
                }
                needed = texts.iter().flatten().any(has_it);
            }
            let left = there(&doc).await?;
            if !needed && next.is_none() {
                doc.outcome = match rejected || left.is_empty() {
                    true => SourceOutcome::Rejected,
                    false => SourceOutcome::Carded {
                        cards: left,
                        pr: pr.clone(),
                    },
                };
                // The mark of a confirmation names only a person.
                if mark.kind == "source" {
                    self.clear_staged(&doc.key).await?;
                }
                self.store.kv_delete(ns::GONE, &doc.key).await?;
                doc.forget_text();
            } else {
                // It gave something else too.
                if left.len() < cards.len() {
                    // The text says more than what is left. So the same words
                    // from another tool are news.
                    doc.content_hash.clear();
                }
                let pr = match next {
                    // The end of this one decides about the event.
                    Some(next) if rejected && !needed => Some(next.id.clone()),
                    _ => pr.clone(),
                };
                doc.outcome = SourceOutcome::Carded { cards: left, pr };
            }
            let (key, keeps) = (doc.key.clone(), doc.event.is_some());
            let done = doc == before || self.store.replace_source(doc, Some(&before)).await?;
            seen.insert(
                key,
                match (done, keeps) {
                    (false, _) => Look::Changed,
                    (true, true) => Look::Kept,
                    (true, false) => Look::Forgotten,
                },
            );
        }
        Ok(seen)
    }

    /// Does something have this card with this event: a held item, an open pull
    /// request, or the main branch? A deleted card had it.
    async fn has_event(
        &self,
        id: &CardId,
        doc: &SourceDoc,
        holds: &[Hold],
        open: &[&PrRecord],
    ) -> Result<bool> {
        let has_it = |card: &CardContent| card.id == *id && names_event(card, doc);
        if holds.iter().flat_map(|h| &h.cards).any(has_it) {
            return Ok(true);
        }
        for record in open.iter().filter(|r| brought_by(r).contains(id)) {
            if self.contents(record).await?.iter().any(has_it) {
                return Ok(true);
            }
        }
        if let Some(card) = self.unchecked.get_card(id).await? {
            // The links of a changed text can be wrong.
            return Ok(is_changed(&card) || has_it(&card.content));
        }
        let deleted = self.store.deleted_cards(slice::from_ref(id)).await?;
        Ok(!deleted.is_empty())
    }

    /// Take deleted cards out of what is held. The `known` events said what was
    /// deleted. The held text can name others, and what they say still counts.
    /// `None`: the store does not have the merged card any more, or never had
    /// it.
    pub(crate) async fn drop_held_cards(
        &self,
        gone: &BTreeSet<&CardId>,
        known: Option<&BTreeSet<String>>,
    ) -> Result<()> {
        let names: Vec<String> = gone.iter().map(ToString::to_string).collect();
        for mut hold in self.store.holds_about(&names).await? {
            let named = hold.events();
            let cards = std::mem::take(&mut hold.cards).into_iter();
            let (out, left): (Vec<_>, _) = cards.partition(|c| gone.contains(&c.id));
            if out.is_empty() {
                continue;
            }
            // The owner can say no to them at this moment. Then their events do not
            // give them once more.
            let refused = self.store.kv_get(ns::TAKEN_BACK, &hold.id).await?;
            let mut undecided = Vec::new();
            for card in out.into_iter().filter(|_| refused.is_none()) {
                let mut its = known.cloned().unwrap_or_default();
                for key in named.iter().filter(|_| known.is_none()) {
                    if card.is_from(key) || self.gone_cards(key).await?.contains(&card.id) {
                        its.insert(key.clone());
                    }
                }
                undecided.push(Undecided {
                    card,
                    known: its,
                    stays: false,
                });
            }
            hold.cards = left;
            self.put_hold_back(hold, &named, undecided).await?;
        }
        Ok(())
    }

    /// Some cards left a hold with these events. Nobody decided about the cards
    /// `out`, so their events are processed again. Nobody has to decide about an
    /// empty hold.
    pub(crate) async fn put_hold_back(
        &self,
        hold: Hold,
        events: &BTreeSet<String>,
        out: Vec<Undecided>,
    ) -> Result<()> {
        let mut late = false;
        for card in &out {
            late |= self.again_without(&hold, card).await?;
        }
        let freed = self.note_freed(events, BTreeSet::new()).await?;
        if hold.cards.is_empty() {
            self.store.remove_hold(&hold.id).await?;
        } else {
            self.store.put_hold(hold.clone()).await?;
        }
        for card in out.iter().filter(|_| late) {
            // The pipeline can have read one of them until now, and left the card out.
            self.again_without(&hold, card).await?;
        }
        self.forget_freed(freed, Ended::Other).await
    }

    /// A held item is done, and nothing of it goes on. Two items with one event
    /// can end at the same moment, so the look at the event comes last: then the
    /// second one sees that the first one is gone.
    pub(crate) async fn end_hold(&self, hold: &Hold) -> Result<()> {
        let cards = hold.cards.iter().map(|c| c.id.clone()).collect();
        let freed = self.note_freed(&hold.events(), cards).await?;
        self.store.remove_hold(&hold.id).await?;
        self.forget_freed(freed, Ended::Hold(hold)).await
    }

    /// A pull request was refused.
    async fn on_refused(&self, record: &mut PrRecord, why: &str) -> Result<()> {
        self.give_up_removal(record, why).await?;
        self.refuse_quarantine(record, why).await?;
        // A reviewer wants these cards as they are. The change can be about other
        // cards only, which name the one that counts again.
        let cards = record.flags.iter().filter_map(|f| f.strip_prefix(COMPARES));
        for card in cards {
            self.store.kv_delete(ns::RETURNED, card).await?;
        }
        let cards = match joins(record) {
            true => Vec::new(),
            false => self.contents(record).await?,
        };
        for card in cards {
            let mut its: BTreeSet<&str> = card.source_keys().collect();
            if self.unchecked.get_card(&card.id).await?.is_some() {
                if record.flags.contains(REJECTED) {
                    // Its owner still decides about what these events give to it.
                    continue;
                }
                // A confirmation is not a source. And what a merged card gets can
                // still be on its way, so nobody knows what it is.
                its.extend(record.sources.iter().map(String::as_str));
            }
            self.note_refused_card(&card.id, its).await?;
        }
        self.note_level(record).await?;
        self.end_release(record).await?;
        self.on_closed(record, why, true).await
    }

    /// People refused this change, and an event of it is still not on record, or it
    /// comes again. Then it is read later, and what it gives needs the same people.
    async fn note_level(&self, record: &PrRecord) -> Result<()> {
        let brings = record.kind == PrKind::Ingest || released(record).is_some();
        let brings = brings && !joins(record);
        let Some(level) = refused(&self.loaded().policy.levels, record).filter(|_| brings) else {
            return Ok(());
        };
        let left = self.have_left(record, None).await?;
        for key in record.sources.iter().chain(&left) {
            if self.is_late(key).await? {
                self.note_late(key, Some(&level)).await?;
            }
        }
        Ok(())
    }

    /// The process can have stopped right after the release of a held item.
    /// Then the item is still there, but people decided about its cards.
    async fn end_release(&self, record: &PrRecord) -> Result<()> {
        match released(record) {
            Some(hold) => self.store.remove_hold(hold).await,
            None => Ok(()),
        }
    }

    /// Delete staged text, unless the same text belongs to another pull
    /// request by now, or to one that the forge can have and that is not on
    /// record yet.
    pub(crate) async fn discard(&self, staged: &[ContentHash], pr: Option<&str>) -> Result<()> {
        let own = self.own_texts(staged, pr).await?;
        // Also without a text: when this pull request ends, so does the note about it.
        let asked = self.asked_for().await?;
        for hash in own.iter().filter(|hash| !asked.contains(*hash)) {
            self.store.discard_version(hash).await?;
        }
        Ok(())
    }

    /// These texts without the ones that belong to another pull request by now:
    /// a held card can come with the same words.
    async fn own_texts(
        &self,
        staged: &[ContentHash],
        pr: Option<&str>,
    ) -> Result<Vec<ContentHash>> {
        let mut own = Vec::new();
        for hash in staged {
            let version = self.unchecked.get_version(hash).await?;
            let owner = version.and_then(|v| v.pr);
            if owner.is_none() || owner.as_deref() == pr {
                own.push(hash.clone());
            }
        }
        Ok(own)
    }

    /// A pull request ended without a merge: delete its staged text, and the
    /// text of its events when nothing else needs it. When nobody `refused` it,
    /// the words of its reviewers have no use any more. They can quote a card
    /// that was deleted in the meantime.
    pub(crate) async fn on_closed(
        &self,
        record: &mut PrRecord,
        why: &str,
        refused: bool,
    ) -> Result<()> {
        // Its cards can name events that did not come with it.
        let mut events: BTreeSet<String> = record.sources.iter().cloned().collect();
        for hash in &record.staged {
            if let Some(version) = self.unchecked.get_version(hash).await? {
                let named = version.content.source_keys();
                events.extend(named.map(str::to_string));
            }
        }
        let left = self.forget_unused(&events, Ended::Closed(record)).await?;
        self.discard(&record.staged, Some(&record.id)).await?;
        forget_nodes(record);
        if !refused {
            forget_reasons(record);
        }
        if record.replaced_by.is_none() {
            self.renew_again(record).await?;
        }
        self.forget_asked(&record.id).await?;
        self.audit("merge-bot", "pr.close", &record.id, json!({ "why": why }))
            .await;
        // As long as this one is open, others leave its events alone.
        let left = self.note_freed(&left, brought_by(record)).await?;
        record.state = PrState::Closed;
        record.applied = true;
        self.store.put_pr(record).await?;
        self.forget_freed(left, Ended::Closed(record)).await?;
        // Last, because a vote can come at any time before.
        self.forget_votes(record).await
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
