//! A plan takes time: the models read and compare. Others merge meanwhile,
//! or this server stood still for a while. So a plan remembers what it began
//! with, and before its pull request is opened, it is fitted to what the main
//! branch has now. Without that it would take back what others merged.

use crate::engine::{Engine, Loaded};
use crate::review::{crossed, merge_pointer};
use futures::{StreamExt as _, TryStreamExt as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use ygg_core::card::{CardRecord, CardStatus, Pointer};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::ports::PrKind;
use ygg_core::repo::Op;
use ygg_core::tree::Tree;
use ygg_core::{Error, Result};

/// A planned change, and what the main branch was like when the plan began.
#[derive(Default)]
pub(crate) struct Change {
    pub ops: Vec<Op>,
    /// The texts that it stages.
    pub staged: Vec<ContentHash>,
    /// The merged pointers of its cards. `None`: a new card. A card that is not
    /// in here was read a moment ago.
    pub cards: BTreeMap<CardId, Option<Pointer>>,
    /// The tree, when the plan is about nodes.
    pub tree: Option<Arc<Loaded>>,
    /// The cards that its new nodes tell about.
    pub told: BTreeSet<CardId>,
}

fn moved(what: impl std::fmt::Display) -> Error {
    Error::Conflict(format!(
        "{what} changed on the main branch while this change was planned"
    ))
}

/// Can the text of a node tell about this card?
pub(crate) fn is_told(card: &CardRecord) -> bool {
    !card.hidden && card.pointer.status != CardStatus::Quarantined
}

/// Without any node there is no place for a card.
pub(crate) const LAST_NODE: &str = "the tree must keep at least one node";

impl Engine {
    /// Only leaves hold cards. So when a leaf gets child nodes, its cards go
    /// along, each to the child that fits best. The upkeep plans that itself,
    /// but more cards can come into the leaf while its change waits. The
    /// pointers of deleted cards have no text, so nobody sees them and nobody
    /// can move them. They always go along, also when their node goes.
    ///
    /// A card can be above the leaves already: somebody merged it by hand after
    /// its node got child nodes. Each change of such a card takes it to a leaf.
    pub(crate) async fn take_along(
        &self,
        l: &Loaded,
        kind: PrKind,
        ops: Vec<Op>,
    ) -> Result<Vec<Op>> {
        let mut after = l.tree.clone();
        // With the new nodes, and still with those that go.
        let mut both = l.tree.clone();
        let mut nodes: BTreeSet<NodeId> = BTreeSet::new();
        let mut taken: BTreeSet<CardId> = BTreeSet::new();
        for op in &ops {
            let applied = match op {
                Op::PutNode { node } => {
                    nodes.extend(node.parent.clone());
                    let new = both.upsert(node.clone());
                    new.and_then(|()| after.upsert(node.clone()))
                }
                Op::RemoveNode { id } => {
                    nodes.insert(id.clone());
                    after.remove(id).map(|_| ())
                }
                Op::MoveCard { card, .. } => {
                    taken.insert(card.clone());
                    Ok(())
                }
                _ => Ok(()),
            };
            if applied.is_err() {
                // Whoever applies all of it says what is wrong.
                return Ok(ops);
            }
        }
        if after.is_empty() && !l.tree.is_empty() {
            return Err(Error::invalid(LAST_NODE));
        }
        let is_leaf = |tree: &Tree, id: &NodeId| tree.get(id).is_some() && tree.is_leaf(id);
        nodes.retain(|id| is_leaf(&l.tree, id) && !is_leaf(&after, id));
        let mut moves = Vec::new();
        for from in &nodes {
            let stay = self.pointers_of(l, from).await?;
            let stay = stay.iter().filter(|p| !taken.contains(&p.id)).cloned();
            let (deleted, cards): (Vec<Pointer>, Vec<Pointer>) = stay.partition(|p| p.deleted);
            // Close by, if possible. It must hold cards before the old node goes.
            let above = both.path(from).into_iter().rev().map(|n| &n.id);
            let near = above.chain(after.children(None));
            let mut leaves = near.flat_map(|id| after.leaves_under(id));
            let first = leaves.find(|id| after.get(id).is_some() && both.is_leaf(id));
            let mut places: Vec<(CardId, NodeId)> = Vec::new();
            if let Some(first) = first {
                places.extend(deleted.into_iter().map(|p| (p.id, first.clone())));
            }
            if matches!(kind, PrKind::Admin | PrKind::Upkeep) && after.get(from).is_some() {
                places.extend(self.leaves_below(l, &after, from, cards).await?);
            }
            moves.extend(places.into_iter().map(|(card, to)| Op::MoveCard {
                card,
                from: from.clone(),
                to,
            }));
        }
        let above = |tree: &Tree, id: &NodeId| tree.get(id).is_some() && !tree.is_leaf(id);
        let mut others = Vec::with_capacity(ops.len());
        for op in ops {
            let (node, pointer) = match op {
                Op::PutCard { node, pointer } if above(&l.tree, &node) && above(&after, &node) => {
                    (node, pointer)
                }
                op => {
                    others.push(op);
                    continue;
                }
            };
            let to = self.leaf_below(&after, &node, &pointer).await?;
            moves.push(Op::MoveCard {
                card: pointer.id.clone(),
                from: node,
                to: to.clone(),
            });
            moves.push(Op::PutCard { node: to, pointer });
        }
        let mut ops = others;
        let goes = |op: &Op| matches!(op, Op::RemoveNode { .. });
        let at = ops.iter().position(goes).unwrap_or(ops.len());
        ops.splice(at..at, moves);
        Ok(ops)
    }

    /// The leaf below this node where a card belongs. The pointer of a deleted
    /// card has no text. It goes to the first one.
    async fn leaf_below(&self, tree: &Tree, node: &NodeId, p: &Pointer) -> Result<NodeId> {
        let version = match p.deleted {
            true => None,
            false => self.store.get_version(&p.hash).await?,
        };
        if let Some(version) = version {
            let text = version.content.search_text();
            return self.place_below(tree, node, &text).await;
        }
        let first = tree.leaves_under(node).into_iter().next();
        first.ok_or_else(|| Error::internal(format!("no leaf below {node}")))
    }

    /// [`Engine::leaf_below`] for each of these cards.
    pub(crate) async fn leaves_below(
        &self,
        l: &Loaded,
        tree: &Tree,
        node: &NodeId,
        cards: Vec<Pointer>,
    ) -> Result<Vec<(CardId, NodeId)>> {
        let each = cards.into_iter().map(|p| async move {
            let to = self.leaf_below(tree, node, &p).await?;
            Ok::<_, Error>((p.id, to))
        });
        let each: Vec<_> = each.collect();
        let each = futures::stream::iter(each);
        let each = each.buffered(l.policy.settings.batch.parallel);
        each.try_collect().await
    }

    /// Fit a planned change to the newest main branch, card by card, as a
    /// rebuild does. An error when both changed the same thing: then it must be
    /// planned again.
    pub(crate) async fn fit_to_main(
        &self,
        l: &Loaded,
        kind: PrKind,
        change: Change,
    ) -> Result<Vec<Op>> {
        let new = change.cards.iter().filter(|(_, merged)| merged.is_none());
        let new: BTreeSet<&CardId> = new.map(|(id, _)| id).collect();
        let mut left: BTreeSet<NodeId> = BTreeSet::new();
        let mut taken: BTreeSet<CardId> = BTreeSet::new();
        let mut ops = Vec::with_capacity(change.ops.len());
        for op in change.ops {
            let node = match &op {
                Op::PutNode { node } => Some(&node.id),
                Op::RemoveNode { id } => Some(id),
                _ => None,
            };
            if let (Some(node), Some(old)) = (node, &change.tree)
                && old.tree.get(node) != l.tree.get(node)
            {
                return Err(moved(format!("node {node}")));
            }
            if let Op::MoveCard { card, from, .. } = &op {
                left.insert(from.clone());
                taken.insert(card.clone());
            }
            ops.push(match op {
                Op::PutCard { node, pointer } => match change.cards.get(&pointer.id) {
                    Some(old) => {
                        self.fit_card(l, kind, &new, old.as_ref(), node, pointer)
                            .await?
                    }
                    None => Op::PutCard { node, pointer },
                },
                op => op,
            });
        }
        for id in &change.told {
            // It can be deleted or hidden since. Then nobody may read it there.
            let card = self.unchecked.get_card(id).await?;
            if !card.is_some_and(|c| is_told(&c)) {
                return Err(moved(format!("card {id}")));
            }
        }
        if change.tree.is_some() {
            // The upkeep empties a node completely.
            for node in &left {
                let cards = self.unchecked.cards_in_node(node).await?;
                if !cards.iter().all(|c| taken.contains(&c.pointer.id)) {
                    return Err(moved(format!("node {node}")));
                }
            }
        }
        Ok(ops)
    }

    /// `old` is the merged pointer when the plan began.
    async fn fit_card(
        &self,
        l: &Loaded,
        kind: PrKind,
        new: &BTreeSet<&CardId>,
        old: Option<&Pointer>,
        node: NodeId,
        pointer: Pointer,
    ) -> Result<Op> {
        let id = pointer.id.clone();
        let changed = || moved(format!("card {id}"));
        let main = self.unchecked.get_card(&id).await?;
        let (node, mut pointer) = match (old, main) {
            (None, None) => (self.leaf_for(l, &node, &pointer).await?, pointer),
            (Some(old), Some(main)) if main.pointer == *old => (main.node, pointer),
            (Some(old), Some(main)) if !crossed(kind, old, &pointer, &main.pointer) => {
                let both = merge_pointer(old, &pointer, &main.pointer);
                (main.node, both.ok_or_else(changed)?)
            }
            // Another server brought the same card, or it is gone.
            _ => return Err(changed()),
        };
        if let Some(gone) = self.names_gone(&mut pointer, old, new).await? {
            return Err(moved(format!("card {gone}")));
        }
        Ok(Op::PutCard { node, pointer })
    }
}
