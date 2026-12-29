//! What upkeep leaves alone for a while.
//!
//! Upkeep looks at the same cards and nodes every hour. When its change was
//! refused, it would make the same one again: at the lowest level, and without
//! the no of the people. So a note says what the refused change was about, and
//! upkeep comes back to it when that is not the same any more. Other notes are
//! about what the models could not do, so that one text that no model can read
//! does not stop the work on all others.

use crate::engine::{Engine, Loaded, ns};
use crate::off_record::MERGED_DUPLICATE;
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::card::{CardContent, CardStatus, EXPIRED};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::ports::{PrKind, PrRecord};
use ygg_core::repo::Op;
use ygg_core::{Error, Result};

/// The mark of an upkeep pull request that writes the summary of a node again
/// because it can tell about a card that is gone. The id of the node follows.
pub(crate) const RENEWS: &str = "renews:";
/// The longest time until upkeep tries again what the models could not do, and
/// until it writes a refused summary again that has to go.
const DAY: ChronoDuration = ChronoDuration::hours(24);

/// The models could not do this.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Failed {
    times: u32,
    /// Upkeep does not try before this time.
    until: DateTime<Utc>,
}

/// The notes, by what they are about.
#[derive(Default)]
pub(crate) struct Left(BTreeMap<String, Value>);

fn node_key(id: &NodeId) -> String {
    format!("node:{id}")
}
fn text_key(id: &NodeId) -> String {
    format!("text:{id}")
}
fn proposal_key(id: &CardId) -> String {
    format!("proposal:{id}")
}
fn pair_key(a: &CardId, b: &CardId) -> String {
    let (a, b) = if a <= b { (a, b) } else { (b, a) };
    format!("pair:{a}:{b}")
}
fn failed_key(what: &str) -> String {
    format!("failed:{what}")
}

/// How long something waits after so many failures: half an hour, then twice as
/// long each time, up to a day.
pub(crate) fn longer(times: u32) -> ChronoDuration {
    ChronoDuration::minutes(15 << times.min(7)).min(DAY)
}

/// Two cards that must not become one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Pair {
    /// What the two say, without the links and people that others add to them.
    says: [ContentHash; 2],
    /// The links and people that the join gives to the card that stays. Empty in a note
    /// that does not tell them.
    #[serde(default)]
    gives: Vec<ContentHash>,
}

/// The links and people of a card. Only hashes, because a note has no text.
fn extras(c: &CardContent) -> Result<Vec<ContentHash>> {
    let links = c.links.iter().map(ContentHash::of);
    links.chain(c.people.iter().map(ContentHash::of)).collect()
}

impl Pair {
    fn new(kept: &CardContent, joined: &CardContent) -> Result<Self> {
        let says = |c: &CardContent| {
            let mut c = c.clone();
            c.links.clear();
            c.people.clear();
            ContentHash::of(&c)
        };
        let has = extras(kept)?;
        let mut gives = extras(joined)?;
        gives.retain(|hash| !has.contains(hash));
        Ok(Self {
            says: [says(kept)?, says(joined)?],
            gives,
        })
    }

    /// Does this no still count? The two say something else now, or the card that stays
    /// has all that the join gives: then a person said yes to the held text. What came to
    /// the other card later does not change that.
    fn counts(&self, kept: &CardContent, joined: &CardContent) -> Result<bool> {
        let has = extras(kept)?;
        let yes = !self.gives.is_empty() && self.gives.iter().all(|hash| has.contains(hash));
        Ok(!yes && self.says == Self::new(kept, joined)?.says)
    }
}

impl Left {
    fn time(&self, key: &str) -> Option<DateTime<Utc>> {
        let note = self.0.get(key)?;
        serde_json::from_value(note.clone()).ok()
    }

    /// The structure of this node was refused, and it has about the same size.
    pub(crate) fn node(&self, id: &NodeId, size: usize) -> bool {
        let then = self.0.get(&node_key(id)).and_then(Value::as_u64);
        then.is_some_and(|then| (size as u64).abs_diff(then) * 4 <= then)
    }

    /// A new summary of this node was refused a short time ago.
    pub(crate) fn text(&self, id: &NodeId, now: DateTime<Utc>) -> bool {
        self.time(&text_key(id)).is_some_and(|at| now - at < DAY)
    }

    /// Somebody wants to keep this proposal, although its day has passed.
    pub(crate) fn proposal(&self, id: &CardId, due: NaiveDate) -> bool {
        self.0.get(&proposal_key(id)) == Some(&json!(due))
    }

    /// Somebody said that these two are not the same, and this still counts.
    pub(crate) fn pair(&self, kept: &CardContent, joined: &CardContent) -> bool {
        let note = self.0.get(&pair_key(&kept.id, &joined.id)).cloned();
        let then = note.and_then(|note| serde_json::from_value::<Pair>(note).ok());
        then.is_some_and(|then| then.counts(kept, joined).unwrap_or(false))
    }

    /// The models could not do this a short time ago.
    pub(crate) fn failed(&self, what: &str, now: DateTime<Utc>) -> bool {
        let note = self.0.get(&failed_key(what)).cloned();
        let note = note.and_then(|v| serde_json::from_value::<Failed>(v).ok());
        note.is_some_and(|f| now < f.until)
    }
}

impl Engine {
    /// The notes about what upkeep must leave alone.
    pub(crate) async fn left(&self) -> Result<Left> {
        Ok(Left(
            self.store.kv_list(ns::LEFT).await?.into_iter().collect(),
        ))
    }

    /// The size of a node: its cards, or its child nodes.
    pub(crate) async fn size_of(&self, l: &Loaded, node: &NodeId) -> Result<usize> {
        if l.tree.is_leaf(node) {
            return Ok(self.unchecked.cards_in_node(node).await?.len());
        }
        Ok(l.tree.children(Some(node)).count())
    }

    /// Reviewers or people refused a change of upkeep: note what it was about.
    pub(crate) async fn leave_alone(&self, record: &PrRecord) -> Result<()> {
        self.leave_part_alone(record, &record.ops).await?;
        for node in record.flags.iter().filter_map(|f| f.strip_prefix(RENEWS)) {
            let key = text_key(&NodeId::parse(node)?);
            let now = json!(self.now());
            self.store.kv_put(ns::LEFT, &key, now).await?;
        }
        Ok(())
    }

    /// The same for a part of a change.
    pub(crate) async fn leave_part_alone(&self, record: &PrRecord, part: &[Op]) -> Result<()> {
        if !matches!(record.kind, PrKind::Sweep | PrKind::Upkeep) {
            return Ok(());
        }
        let l = self.loaded();
        let mut notes: BTreeMap<String, Value> = BTreeMap::new();
        let mut nodes: BTreeSet<&NodeId> = BTreeSet::new();
        for op in part {
            match op {
                Op::PutCard { pointer, .. } => {
                    let Some(card) = self.store.get_card(&pointer.id).await? else {
                        continue;
                    };
                    match (pointer.note.as_deref(), &pointer.superseded_by) {
                        (Some(MERGED_DUPLICATE), Some(kept)) => {
                            if let Some(kept) = self.store.get_card(kept).await? {
                                let key = pair_key(&pointer.id, &kept.content.id);
                                let pair = Pair::new(&kept.content, &card.content)?;
                                notes.insert(key, json!(pair));
                            }
                        }
                        (Some(EXPIRED), _) => {
                            let due = card.pointer.review_by;
                            notes.insert(proposal_key(&pointer.id), json!(due));
                        }
                        _ => {}
                    }
                }
                Op::MoveCard { from, .. } => {
                    nodes.insert(from);
                }
                Op::RemoveNode { id } => {
                    nodes.insert(id);
                }
                Op::PutNode { node } if l.tree.get(&node.id).is_none() => {
                    nodes.extend(&node.parent);
                }
                _ => {}
            }
        }
        for node in nodes {
            notes.insert(node_key(node), json!(self.size_of(&l, node).await?));
        }
        for (key, note) in notes {
            self.store.kv_put(ns::LEFT, &key, note).await?;
        }
        Ok(())
    }

    /// The models could not do something for one node or pair of cards. Note
    /// it, so that the next pass begins with others: each time it waits longer.
    /// An error when the models can be away. Then others would fail too.
    pub(crate) async fn models_failed(&self, what: &str, e: Error) -> Result<()> {
        let key = failed_key(what);
        let before = self.store.kv_get(ns::LEFT, &key).await?;
        let before = before.and_then(|v| serde_json::from_value::<Failed>(v).ok());
        let times = before.map_or(0, |f| f.times).saturating_add(1);
        let until = self.now() + longer(times);
        let note = json!(Failed { times, until });
        self.store.kv_put(ns::LEFT, &key, note).await?;
        self.note_error("upkeep.models", what, &e).await;
        if e.is_retryable() { Err(e) } else { Ok(()) }
    }

    /// The models did it this time.
    pub(crate) async fn models_answered(&self, left: &Left, what: &str) -> Result<()> {
        let key = failed_key(what);
        if left.0.contains_key(&key) {
            self.store.kv_delete(ns::LEFT, &key).await?;
        }
        Ok(())
    }

    /// Notes about what is not there any more go.
    pub(crate) async fn forget_left(&self) -> Result<()> {
        let l = self.loaded();
        for (key, value) in self.store.kv_list(ns::LEFT).await? {
            let (kind, what) = key.split_once(':').unwrap_or_default();
            let old = match kind {
                "node" | "text" => NodeId::parse(what).map_or(true, |id| l.tree.get(&id).is_none()),
                "failed" => serde_json::from_value::<Failed>(value)
                    .map_or(true, |f| self.now() - f.until > DAY),
                _ => {
                    let mut old = false;
                    for id in what.split(':') {
                        let card = match CardId::parse(id) {
                            Ok(id) => self.unchecked.get_card(&id).await?,
                            Err(_) => None,
                        };
                        let status = card.map(|c| c.pointer.usual_status());
                        old |= match status {
                            None | Some(CardStatus::Superseded) => true,
                            Some(status) => kind == "proposal" && status != CardStatus::Proposed,
                        };
                    }
                    old
                }
            };
            if old {
                self.store.kv_delete(ns::LEFT, &key).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ygg_core::event::Link;

    /// A no to a join counts, until the card that stays has all that the other one has. That
    /// can only be a yes to the held text, when something was missing before.
    #[test]
    fn a_no_to_a_join_counts_as_long_as_it_gives_something() {
        let link = |target: &str| Link::new("source", target);
        let card = |tag: &str, links: &[&str], people: &[&str]| {
            let mut card = ygg_store::testkit::content(tag, tag, "The timeout is 10s.");
            card.links = links.iter().map(|target| link(target)).collect();
            card.people = people.iter().map(ToString::to_string).collect();
            card
        };
        let kept = card("a", &["slack:t-1"], &["emp-1"]);
        let mut all = kept.clone();
        all.links.push(link("slack:t-2"));
        all.people.push("emp-2".into());
        for joined in [
            card("b", &["slack:t-2"], &["emp-1"]),
            card("b", &["slack:t-1"], &["emp-2"]),
        ] {
            let pair = Pair::new(&kept, &joined).unwrap();
            assert_eq!(pair.gives.len(), 1);
            let key = pair_key(&joined.id, &kept.id);
            let left = Left([(key.clone(), json!(pair))].into());
            assert!(left.pair(&kept, &joined));
            assert!(!left.pair(&all, &joined), "it has everything now");
            // New sources and people are no news about what they say. The yes counts too.
            let mut more = joined.clone();
            more.links.push(link("slack:t-3"));
            assert!(left.pair(&kept, &more) && !left.pair(&all, &more));
            let mut other = kept.clone();
            other.links.push(link("slack:t-3"));
            assert!(left.pair(&other, &more), "only the later source is there");
            more.what = "The timeout is 20s.".into();
            assert!(!left.pair(&kept, &more));

            // The join gave nothing but the state of the other card.
            let pair = Pair::new(&all, &joined).unwrap();
            assert!(pair.gives.is_empty());
            let left = Left([(key, json!(pair))].into());
            assert!(left.pair(&all, &joined));
            let mut more = joined.clone();
            more.people.push("emp-3".into());
            assert!(left.pair(&all, &more));
        }
        // Another event can bring one part of it.
        let joined = card("b", &["slack:t-2"], &["emp-2"]);
        let pair = Pair::new(&kept, &joined).unwrap();
        let left = Left([(pair_key(&joined.id, &kept.id), json!(pair))].into());
        let mut other = kept.clone();
        other.people.push("emp-2".into());
        assert!(left.pair(&other, &joined) && !left.pair(&all, &joined));

        // A note that does not tell what the join gives.
        let old = json!({ "says": pair.says, "adds": true });
        let left = Left([(pair_key(&joined.id, &kept.id), old)].into());
        assert!(left.pair(&kept, &joined) && left.pair(&all, &joined));
    }
}
