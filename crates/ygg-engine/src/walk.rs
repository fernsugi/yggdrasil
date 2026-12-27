//! The tree walk: a decision model picks a child at each node, from the top
//! level down to a leaf. Find and placement both use it.

use crate::ask;
use crate::engine::Engine;
use ygg_core::ids::NodeId;
use ygg_core::text::truncate_chars;
use ygg_core::tree::{NodeMeta, Tree};
use ygg_core::{Error, Result};

/// Most characters of a question or a text that the search and the walk look at.
/// The start of a longer one says what it is about.
pub(crate) const LONGEST_QUERY: usize = 2_000;

/// The most options of one question. Many decision models answer with one
/// letter, and there are 26.
const MOST_OPTIONS: usize = 26;

/// A leaf that the walk reached, with the probability of its path.
#[derive(Clone, Debug, PartialEq)]
pub struct Reached {
    /// The leaf.
    pub node: NodeId,
    /// Product of the choice probabilities on the way down.
    pub prob: f32,
    /// Number of choices on the way down.
    pub hops: usize,
}

/// Cut text into pieces of at most `max_chars` characters, at sentence ends
/// where possible. Models with a small context read long text in pieces.
pub fn chunks(text: &str, max_chars: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut cur_len = 0usize;
    for sentence in ygg_core::text::sentences(text) {
        let len = sentence.chars().count();
        if cur_len + len + 1 > max_chars && !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
            cur_len = 0;
        }
        if len > max_chars {
            // One very long sentence: cut it hard.
            let chars: Vec<char> = sentence.chars().collect();
            out.extend(
                chars
                    .chunks(max_chars)
                    .map(|c| c.iter().collect::<String>()),
            );
            continue;
        }
        if !cur.is_empty() {
            cur.push(' ');
            cur_len += 1;
        }
        cur.push_str(sentence);
        cur_len += len;
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

impl Engine {
    /// Walk from the top level to leaves. Follows up to `beam` paths, so one
    /// wrong choice near the top does not lose the answer.
    pub async fn walk(&self, tree: &Tree, state: &str, beam: usize) -> Result<Vec<Reached>> {
        self.walk_from(tree, None, state, beam).await
    }

    /// Like [`Engine::walk`], from this node (`None`: from above the top level).
    async fn walk_from(
        &self,
        tree: &Tree,
        start: Option<&NodeId>,
        state: &str,
        beam: usize,
    ) -> Result<Vec<Reached>> {
        if tree.is_empty() {
            return Err(Error::invalid("the tree has no nodes"));
        }
        let state = truncate_chars(state, LONGEST_QUERY);
        let beam = beam.max(1);
        // A path: the node reached so far (None = above the top level).
        let mut open: Vec<(Option<NodeId>, f32, usize)> = vec![(start.cloned(), 1.0, 0)];
        let mut leaves: Vec<Reached> = Vec::new();
        while !open.is_empty() {
            // One question for each open path of this level, all at the same time.
            let steps = open.into_iter().map(|(at, prob, hops)| {
                let state = &state;
                async move {
                    let children = tree.child_nodes(at.as_ref());
                    let probs = match children.len() {
                        0 | 1 => vec![1.0; children.len()],
                        _ => self.pick(state, &children).await?,
                    };
                    let hops = hops + usize::from(children.len() > 1);
                    let next: Vec<_> = children
                        .iter()
                        .enumerate()
                        .map(|(i, child)| {
                            let p = probs.get(i).copied().unwrap_or(0.0);
                            (Some(child.id.clone()), prob * p, hops)
                        })
                        .collect();
                    let leaf =
                        at.filter(|_| next.is_empty())
                            .map(|node| Reached { node, prob, hops });
                    Ok::<_, Error>((next, leaf))
                }
            });
            let mut next = Vec::new();
            for (children, leaf) in futures::future::try_join_all(steps).await? {
                next.extend(children);
                leaves.extend(leaf);
            }
            next.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            next.truncate(beam);
            open = next;
        }
        leaves.sort_by(|a, b| b.prob.total_cmp(&a.prob).then_with(|| a.node.cmp(&b.node)));
        leaves.truncate(beam);
        if leaves.is_empty() {
            return Err(Error::internal("the tree walk reached no leaf"));
        }
        Ok(leaves)
    }

    /// Which of these nodes fits? Gives one probability for each node. Many
    /// nodes are asked in rounds: the best ones of each part go on. The others
    /// get 0.
    async fn pick(&self, state: &str, nodes: &[&NodeMeta]) -> Result<Vec<f32>> {
        let mut left: Vec<usize> = (0..nodes.len()).collect();
        while left.len() > MOST_OPTIONS {
            let parts = left.len().div_ceil(MOST_OPTIONS);
            let best = (MOST_OPTIONS / parts).max(1);
            let rounds = left
                .chunks(left.len().div_ceil(parts))
                .map(|part| async move {
                    let these: Vec<_> = part.iter().map(|&i| nodes[i]).collect();
                    let probs = self.ask_which(state, &these).await?;
                    let prob = |at: usize| probs.get(at).copied().unwrap_or(0.0);
                    let mut order: Vec<usize> = (0..part.len()).collect();
                    order.sort_by(|&a, &b| prob(b).total_cmp(&prob(a)));
                    order.truncate(best);
                    Ok::<_, Error>(order.into_iter().map(|at| part[at]).collect::<Vec<_>>())
                });
            left = futures::future::try_join_all(rounds).await?.concat();
            left.sort_unstable();
        }
        let these: Vec<_> = left.iter().map(|&i| nodes[i]).collect();
        let mut probs = vec![0.0; nodes.len()];
        for (i, prob) in left.into_iter().zip(self.ask_which(state, &these).await?) {
            probs[i] = prob;
        }
        Ok(probs)
    }

    /// Ask the decision model which of these nodes fits.
    async fn ask_which(&self, state: &str, nodes: &[&NodeMeta]) -> Result<Vec<f32>> {
        let q = ask::branch(nodes.iter().copied());
        let answers = self
            .models
            .decider
            .decide(state, std::slice::from_ref(&q))
            .await?;
        Ok(answers
            .into_iter()
            .next()
            .map(|a| a.probs)
            .unwrap_or_default())
    }

    /// The leaf where new information with this text belongs.
    pub async fn place(&self, tree: &Tree, text: &str) -> Result<NodeId> {
        Ok(self.walk(tree, text, 1).await?.remove(0).node)
    }

    /// The leaf below this node where a card with this text belongs.
    pub(crate) async fn place_below(
        &self,
        tree: &Tree,
        node: &NodeId,
        text: &str,
    ) -> Result<NodeId> {
        let mut leaves = self.walk_from(tree, Some(node), text, 1).await?;
        Ok(leaves.remove(0).node)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_keep_sentences_together() {
        let text = "One two three. Four five six. Seven eight nine.";
        assert_eq!(chunks(text, 100), [text]);
        assert_eq!(
            chunks(text, 30),
            ["One two three. Four five six.", "Seven eight nine."]
        );
        let long = "x".repeat(250);
        let parts = chunks(&long, 100);
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [100, 100, 50]
        );
        assert!(chunks("", 10).is_empty());
    }
}
