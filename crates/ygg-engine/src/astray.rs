//! Files that a person put into the wrong folder.
//!
//! The files of a node are in the folder of the top-level node above it, and
//! Yggdrasil writes them only there. The merge bot refuses a change that puts
//! them elsewhere. But a person can move a folder and merge that in the forge.
//! The store still takes over what these files say, and new cards go into the
//! right folder. But a change of the other cards waits until the files are back.
//! So the admins hear where they belong.
//!
//! A person can also merge two changes that do not fit together: one takes a node
//! away, and the other one brings a card into it. Then the node of the card is gone,
//! and a change of this card waits too. But upkeep brings the node back.

use crate::engine::{Engine, ns};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use ygg_core::Result;
use ygg_core::ids::NodeId;
use ygg_core::ports::Notice;
use ygg_core::tree::{RepoPath, Tree, cards_file, classify, node_file};

/// The key of the note about these files in [`ns::SYNC`].
const ASTRAY: &str = "astray";

/// The node that a file is about.
pub(crate) struct NodeFile {
    /// It holds the cards of the node, not the node itself.
    pub cards: bool,
    /// The top-level node whose folder it is in.
    pub top: NodeId,
    pub id: NodeId,
}

impl NodeFile {
    pub(crate) fn of(path: &str) -> Option<Self> {
        let (cards, top, id) = match classify(path) {
            RepoPath::Node { top, id } => (false, top, id),
            RepoPath::Cards { top, id } => (true, top, id),
            _ => return None,
        };
        Some(Self { cards, top, id })
    }
}

/// The top-level nodes that nodes without a parent were in. The folder of a file
/// still tells it.
#[derive(Default)]
pub(crate) struct OldBranches(BTreeSet<(NodeId, NodeId)>);

impl OldBranches {
    /// The branches whose rules count for what is below `top`: this one, and
    /// those that it was in before it lost its parent.
    pub(crate) fn with<'a>(&'a self, top: &'a NodeId) -> impl Iterator<Item = &'a NodeId> {
        let old = self.0.iter().filter(move |(lost, _)| lost == top);
        std::iter::once(top).chain(old.map(|(_, branch)| branch))
    }
}

/// The files that are not where they belong, each with its right place. That is
/// empty when there is no such node.
fn misplaced<'a>(
    tree: &Tree,
    files: impl IntoIterator<Item = &'a String>,
) -> BTreeMap<String, String> {
    let wrong = |path: &'a String| {
        let file = NodeFile::of(path)?;
        let place = match tree.top_of(&file.id) {
            Some(top) if *top == file.top => return None,
            Some(top) if file.cards => cards_file(top, &file.id),
            Some(top) => node_file(top, &file.id),
            None => String::new(),
        };
        Some((path.clone(), place))
    };
    files.into_iter().filter_map(wrong).collect()
}

/// The nodes that are gone, but still have cards in one of these files, each with the
/// top-level node of the folder.
fn gone_with_cards(tree: &Tree, files: &BTreeMap<String, String>) -> BTreeMap<NodeId, NodeId> {
    let files = files.keys().filter_map(|path| NodeFile::of(path));
    let is_top = |id: &NodeId| tree.get(id).is_some_and(|n| n.parent.is_none());
    let gone = files.filter(|f| f.cards && tree.get(&f.id).is_none() && is_top(&f.top));
    gone.map(|f| (f.id, f.top)).collect()
}

/// Those of these files that only a person can put right.
fn for_people(tree: &Tree, mut files: BTreeMap<String, String>) -> BTreeMap<String, String> {
    let gone = gone_with_cards(tree, &files);
    files.retain(|path, _| NodeFile::of(path).is_none_or(|f| !gone.contains_key(&f.id)));
    files
}

impl Engine {
    /// Look where the files of the main branch are. The admins hear about each
    /// one once.
    pub(crate) async fn check_places(
        &self,
        commit: &str,
        files: impl IntoIterator<Item = &String>,
    ) -> Result<()> {
        let l = self.loaded();
        let now = misplaced(&l.tree, files);
        let before = self.astray().await?;
        if now == before {
            return Ok(());
        }
        let mut new = now.clone();
        new.retain(|path, _| !before.contains_key(path));
        if !new.is_empty() {
            tracing::warn!(files = ?new, "files of the main branch are in the wrong folder");
            let detail = json!({ "commit": commit, "files": new });
            self.audit("system", "error.misplaced_files", commit, detail)
                .await;
        }
        let new = for_people(&l.tree, new);
        if !new.is_empty() {
            self.notifier
                .notify(Notice {
                    kind: "misplaced_files".into(),
                    to: "admin".into(),
                    title: format!(
                        "Files in a wrong folder on the main branch: {}. Changes of their cards wait. The tool health says where they belong. Move them there in the forge",
                        new.len()
                    ),
                    detail: json!({ "commit": commit, "files": new }),
                })
                .await;
        }
        match now.is_empty() {
            true => self.store.kv_delete(ns::SYNC, ASTRAY).await,
            false => self.store.kv_put(ns::SYNC, ASTRAY, json!(now)).await,
        }
    }

    /// The files of the main branch that are in the wrong folder, each with its
    /// right place.
    pub(crate) async fn astray(&self) -> Result<BTreeMap<String, String>> {
        let note = self.store.kv_get(ns::SYNC, ASTRAY).await?;
        let note = note.and_then(|v| serde_json::from_value(v).ok());
        Ok(note.unwrap_or_default())
    }

    /// Those that only a person can put right.
    pub(crate) async fn astray_for_people(&self) -> Result<BTreeMap<String, String>> {
        let files = self.astray().await?;
        Ok(for_people(&self.loaded().tree, files))
    }

    /// The nodes that are gone while they still have cards, each with the top-level node
    /// that it was in. Upkeep brings them back. A change of these cards waits until then.
    pub(crate) async fn gone_with_cards(&self) -> Result<BTreeMap<NodeId, NodeId>> {
        let files = self.astray().await?;
        Ok(gone_with_cards(&self.loaded().tree, &files))
    }

    /// The branches of the nodes that lost their parent.
    pub(crate) async fn old_branches(&self) -> Result<OldBranches> {
        let l = self.loaded();
        if l.lost.is_empty() {
            return Ok(OldBranches::default());
        }
        let files = self.astray().await?;
        let files = files.keys().filter_map(|path| NodeFile::of(path));
        let lost = files.filter(|file| l.lost.contains_key(&file.id));
        Ok(OldBranches(lost.map(|file| (file.id, file.top)).collect()))
    }

    /// The nodes of these files. Upkeep leaves them alone: a change of their
    /// cards waits, and so would everything else in the same pull request.
    pub(crate) async fn nodes_astray(&self) -> Result<BTreeSet<NodeId>> {
        let files = self.astray().await?;
        let nodes = files.keys().filter_map(|path| NodeFile::of(path));
        Ok(nodes.map(|file| file.id).collect())
    }
}
