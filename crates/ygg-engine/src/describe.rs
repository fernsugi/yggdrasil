//! What a change does, as text. Git shows only content hashes, so the text
//! comes from the content store: for the models that review a change, and for
//! people in the description of its pull request.

use crate::engine::Engine;
use std::collections::BTreeSet;
use ygg_core::Result;
use ygg_core::card::{CardContent, CardStatus};
use ygg_core::ids::{CardId, ContentHash, NodeId};
use ygg_core::math::line_diff;
use ygg_core::repo::PrDiff;
use ygg_core::text::truncate_chars;
use ygg_core::tree::Tree;

/// The two contents differ only in links and people.
pub(crate) fn source_only(before: &CardContent, after: &CardContent) -> bool {
    let strip = |c: &CardContent| {
        let mut c = c.clone();
        c.links.clear();
        c.people.clear();
        c
    };
    strip(before) == strip(after)
}

/// The links that `a` has and `b` has not.
fn more_links(a: &CardContent, b: &CardContent) -> String {
    let more = a.links.iter().filter(|l| !b.links.contains(l));
    let more: Vec<String> = more.map(|l| format!("{}: {}", l.kind, l.target)).collect();
    more.join(", ")
}

fn details(c: &CardContent, status: CardStatus) -> String {
    let links = c.links.iter().map(|l| format!("{}: {}", l.kind, l.target));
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
        links.collect::<Vec<_>>().join(", ")
    )
}

impl Engine {
    /// The description of a pull request: what it is about, then the text of
    /// the cards that it changes.
    pub(crate) async fn body(&self, about: &str, tree: &Tree, diff: &PrDiff) -> Result<String> {
        let cards = self.sections(tree, diff).await?;
        if cards.is_empty() {
            return Ok(about.to_string());
        }
        Ok(format!(
            "{about}\n\nGit shows only content hashes. The text below comes from the content store.\n\n{}",
            cards.join("\n\n")
        ))
    }

    /// One section for each changed card.
    async fn sections(&self, tree: &Tree, diff: &PrDiff) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for (node, p) in &diff.cards_added {
            let Some(c) = self.content(&p.hash).await? else {
                continue;
            };
            let name = format!("{} (`{}`)", c.title, c.id);
            let head = if let Some(of) = p.supersedes.first() {
                let old = self.text_of(diff, of).await?;
                format!(
                    "### Update: {name} supersedes `{of}`\n```diff\n{}```",
                    line_diff(&old.map_or_else(String::new, |old| old.what), &c.what)
                )
            } else if !p.conflicts_with.is_empty() {
                let mut with = Vec::new();
                for id in &p.conflicts_with {
                    let title = self.text_of(diff, id).await?.map(|c| c.title);
                    with.push(format!("`{id}` {}", title.unwrap_or_default()));
                }
                format!(
                    "### Conflict: {name} disagrees with {}\nBoth sides are kept.",
                    with.join(", ")
                )
            } else if let Some(of) = p.see_also.first()
                && p.status == CardStatus::Proposed
            {
                let title = self.text_of(diff, of).await?.map(|c| c.title);
                format!(
                    "### Proposed change: {name} to `{of}` {}",
                    title.unwrap_or_default()
                )
            } else {
                let mut path = tree.path_titles(node).join(" / ");
                if path.is_empty() {
                    path = node.to_string();
                }
                format!("### New: {name} → {path}")
            };
            out.push(format!("{head}\n{}", details(&c, p.status)));
        }

        let new: BTreeSet<&CardId> = diff.cards_added.iter().map(|(_, p)| &p.id).collect();
        for change in &diff.cards_changed {
            let (before, after) = (&change.before, &change.after);
            let id = &after.id;
            if after.deleted {
                if !before.deleted {
                    out.push(format!("### Deleted: `{id}`"));
                }
                continue;
            }
            let Some(c) = self.content(&after.hash).await? else {
                continue;
            };
            let title = &c.title;
            if let Some(old) = self.content(&before.hash).await?
                && change.content_changed()
            {
                if source_only(&old, &c) {
                    let mut text = format!("### Links: `{id}` {title}");
                    for (what, links) in [
                        ("new", more_links(&c, &old)),
                        ("gone", more_links(&old, &c)),
                    ] {
                        if !links.is_empty() {
                            text.push_str(&format!("\n- {what}: {links}"));
                        }
                    }
                    out.push(text);
                } else {
                    out.push(format!(
                        "### Changed: `{id}` {title}\n```diff\n{}```\n{}",
                        line_diff(&old.what, &c.what),
                        details(&c, after.status)
                    ));
                }
            }
            // The section of the new card already tells about its other side.
            let told = after.superseded_by.iter().chain(&after.conflicts_with);
            if change.status_changed() && !told.into_iter().any(|id| new.contains(id)) {
                let mut text = format!(
                    "### Status: `{id}` {title}: {} → {}",
                    before.status.as_str(),
                    after.status.as_str()
                );
                if let Some(by) = &after.superseded_by {
                    text.push_str(&format!(" by `{by}`"));
                }
                out.push(text);
            }
        }
        if !diff.cards_moved.is_empty() {
            let mut text = "### Moved".to_string();
            for (card, from, to, _) in &diff.cards_moved {
                text.push_str(&format!("\n- `{card}` from {from} to {to}"));
            }
            out.push(text);
        }
        Ok(out)
    }

    async fn content(&self, hash: &ContentHash) -> Result<Option<CardContent>> {
        Ok(self.store.get_version(hash).await?.map(|v| v.content))
    }

    /// The text of a card: as this change makes it, or as merged.
    async fn text_of(&self, diff: &PrDiff, id: &CardId) -> Result<Option<CardContent>> {
        if let Some((_, p)) = diff.pointers_after().find(|(_, p)| &p.id == id) {
            return self.content(&p.hash).await;
        }
        Ok(self.store.get_card(id).await?.map(|c| c.content))
    }

    /// A text description of a change for a model.
    pub(crate) async fn describe(&self, diff: &PrDiff) -> Result<String> {
        let mut out = String::new();
        for (node, p) in &diff.cards_added {
            if let Some(c) = self.content(&p.hash).await? {
                out.push_str(&format!(
                    "NEW CARD {} in node {node} [{}]\n{}\n{}\n\n",
                    p.id,
                    p.status.as_str(),
                    c.title,
                    c.what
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
                    self.content(&c.before.hash).await?,
                    self.content(&c.after.hash).await?,
                );
                if let (Some(b), Some(a)) = (b, a) {
                    if source_only(&b, &a) {
                        out.push_str("only the source links or the people changed\n");
                    } else {
                        out.push_str(&format!("text changed:\n{}", line_diff(&b.what, &a.what)));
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
}
