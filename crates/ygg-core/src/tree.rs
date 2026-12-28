//! The tree of nodes. Each node has a fixed id, a title and a short summary.
//! A node is either a leaf (it holds cards) or an inner node (it holds nodes).

use crate::error::{Error, Result};
use crate::ids::NodeId;
use crate::text::{estimate_tokens, normalize_ws};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Longest node title, in characters.
pub const MAX_NODE_TITLE_CHARS: usize = 120;
/// Deepest allowed node, counted from the top level (top level = 1).
pub const MAX_DEPTH: usize = 12;

/// One node of the tree, as stored in its `node.yaml`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeMeta {
    /// Fixed id. Never changes, so a rename does not move files.
    pub id: NodeId,
    /// Parent node. `None` for top-level nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<NodeId>,
    /// Title: what this branch is about.
    pub title: String,
    /// Short summary of everything below this node. No personal data.
    #[serde(default)]
    pub summary: String,
    /// Owner of this branch: an agent id or a team id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// True for the top levels that the organization fixes in config.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fixed: bool,
}

impl NodeMeta {
    /// Everything in this node that somebody wrote.
    pub fn words(&self) -> impl Iterator<Item = &str> {
        let owner = self.owner.as_deref();
        [self.title.as_str(), &self.summary]
            .into_iter()
            .chain(owner)
    }

    /// Clean the text and check the limits.
    pub fn normalized(mut self, summary_max_tokens: usize) -> Result<Self> {
        self.title = normalize_ws(&self.title);
        self.summary = normalize_ws(&self.summary);
        if self.title.is_empty() || self.title.chars().count() > MAX_NODE_TITLE_CHARS {
            return Err(Error::invalid(format!(
                "node {}: title must have 1 to {MAX_NODE_TITLE_CHARS} characters",
                self.id
            )));
        }
        if estimate_tokens(&self.summary) > summary_max_tokens {
            return Err(Error::invalid(format!(
                "node {}: summary is longer than {summary_max_tokens} tokens",
                self.id
            )));
        }
        if self.parent.as_ref() == Some(&self.id) {
            return Err(Error::invalid(format!(
                "node {} is its own parent",
                self.id
            )));
        }
        Ok(self)
    }
}

/// An in-memory index of all nodes.
#[derive(Clone, Debug, Default)]
pub struct Tree {
    nodes: BTreeMap<NodeId, NodeMeta>,
    children: BTreeMap<Option<NodeId>, BTreeSet<NodeId>>,
}

impl Tree {
    /// Build the index and check it: parents exist, no cycles, depth limit.
    pub fn build(nodes: impl IntoIterator<Item = NodeMeta>) -> Result<Self> {
        let mut tree = Self::default();
        for n in nodes {
            if tree.nodes.contains_key(&n.id) {
                return Err(Error::invalid(format!("duplicate node id {}", n.id)));
            }
            tree.children
                .entry(n.parent.clone())
                .or_default()
                .insert(n.id.clone());
            tree.nodes.insert(n.id.clone(), n);
        }
        tree.check()?;
        Ok(tree)
    }

    /// The index of nodes that a person can have changed by hand. A node whose
    /// parent does not exist, or is below the node itself, counts as a
    /// top-level node: one wrong file must not stop the whole tree. Gives these
    /// nodes too, each with the parent that its file names.
    pub fn mended(nodes: impl IntoIterator<Item = NodeMeta>) -> (Self, BTreeMap<NodeId, NodeId>) {
        let mut nodes: BTreeMap<NodeId, NodeMeta> =
            nodes.into_iter().map(|n| (n.id.clone(), n)).collect();
        let mut cut = BTreeMap::new();
        for id in nodes.keys().cloned().collect::<Vec<_>>() {
            let Some(parent) = nodes[&id].parent.clone() else {
                continue;
            };
            let up = |id: &NodeId| nodes.get(id)?.parent.clone();
            let mut above = std::iter::successors(Some(parent.clone()), up).take(nodes.len());
            if !nodes.contains_key(&parent) || above.any(|n| n == id) {
                cut.insert(id.clone(), parent);
                nodes.entry(id).and_modify(|n| n.parent = None);
            }
        }
        let mut tree = Self::default();
        for (id, node) in nodes {
            let below = tree.children.entry(node.parent.clone()).or_default();
            below.insert(id.clone());
            tree.nodes.insert(id, node);
        }
        (tree, cut)
    }

    fn check(&self) -> Result<()> {
        for n in self.nodes.values() {
            if let Some(p) = &n.parent
                && !self.nodes.contains_key(p)
            {
                return Err(Error::invalid(format!(
                    "node {}: parent {p} does not exist",
                    n.id
                )));
            }
            if self.depth_checked(&n.id)? > MAX_DEPTH {
                return Err(Error::invalid(format!(
                    "node {} is deeper than {MAX_DEPTH} levels",
                    n.id
                )));
            }
        }
        Ok(())
    }

    fn depth_checked(&self, id: &NodeId) -> Result<usize> {
        let mut depth = 1;
        let mut cur = self.nodes.get(id).and_then(|n| n.parent.as_ref());
        while let Some(p) = cur {
            depth += 1;
            if depth > self.nodes.len() + 1 {
                return Err(Error::invalid(format!("node {id} is in a parent cycle")));
            }
            cur = self.nodes.get(p).and_then(|n| n.parent.as_ref());
        }
        Ok(depth)
    }

    /// Add or replace a node. Fails if the result is not a valid tree.
    pub fn upsert(&mut self, node: NodeMeta) -> Result<()> {
        let old = self.nodes.get(&node.id).cloned();
        if let Some(o) = &old
            && let Some(set) = self.children.get_mut(&o.parent)
        {
            set.remove(&o.id);
        }
        self.children
            .entry(node.parent.clone())
            .or_default()
            .insert(node.id.clone());
        let id = node.id.clone();
        self.nodes.insert(id.clone(), node);
        let result = self.check_node(&id);
        if result.is_err() {
            // Roll back so that a failed upsert leaves the tree unchanged.
            let bad = self.nodes.remove(&id).expect("just inserted");
            if let Some(set) = self.children.get_mut(&bad.parent) {
                set.remove(&id);
            }
            if let Some(o) = old {
                self.children
                    .entry(o.parent.clone())
                    .or_default()
                    .insert(o.id.clone());
                self.nodes.insert(o.id.clone(), o);
            }
        }
        result
    }

    fn check_node(&self, id: &NodeId) -> Result<()> {
        let n = &self.nodes[id];
        if let Some(p) = &n.parent
            && !self.nodes.contains_key(p)
        {
            return Err(Error::invalid(format!(
                "node {id}: parent {p} does not exist"
            )));
        }
        // A new parent can make this node or its descendants too deep or cyclic.
        let mut stack = vec![id.clone()];
        let mut seen = 0usize;
        while let Some(cur) = stack.pop() {
            seen += 1;
            if seen > self.nodes.len() + 1 {
                return Err(Error::invalid(format!("node {id} is in a parent cycle")));
            }
            if self.depth_checked(&cur)? > MAX_DEPTH {
                return Err(Error::invalid(format!(
                    "node {cur} is deeper than {MAX_DEPTH} levels"
                )));
            }
            stack.extend(self.children(Some(&cur)).cloned());
        }
        Ok(())
    }

    /// Remove a node. Fails if it still has child nodes.
    pub fn remove(&mut self, id: &NodeId) -> Result<NodeMeta> {
        if !self.is_leaf(id) {
            return Err(Error::invalid(format!("node {id} still has child nodes")));
        }
        let node = self
            .nodes
            .remove(id)
            .ok_or_else(|| Error::not_found(format!("node {id}")))?;
        if let Some(set) = self.children.get_mut(&node.parent) {
            set.remove(id);
        }
        self.children.remove(&Some(id.clone()));
        Ok(node)
    }

    /// The node with this id.
    pub fn get(&self, id: &NodeId) -> Option<&NodeMeta> {
        self.nodes.get(id)
    }

    /// Child node ids of `parent`, in id order. `None` lists the top level.
    pub fn children(&self, parent: Option<&NodeId>) -> impl Iterator<Item = &NodeId> {
        self.children.get(&parent.cloned()).into_iter().flatten()
    }

    /// Child nodes of `parent`.
    pub fn child_nodes(&self, parent: Option<&NodeId>) -> Vec<&NodeMeta> {
        self.children(parent)
            .filter_map(|id| self.nodes.get(id))
            .collect()
    }

    /// True when the node has no child nodes (so it can hold cards).
    pub fn is_leaf(&self, id: &NodeId) -> bool {
        self.children(Some(id)).next().is_none()
    }

    /// The nodes from the top level down to `id`.
    pub fn path(&self, id: &NodeId) -> Vec<&NodeMeta> {
        let mut out = Vec::new();
        let mut cur = self.nodes.get(id);
        while let Some(n) = cur {
            out.push(n);
            if out.len() > self.nodes.len() {
                break;
            }
            cur = n.parent.as_ref().and_then(|p| self.nodes.get(p));
        }
        out.reverse();
        out
    }

    /// Titles from the top level down to `id`.
    pub fn path_titles(&self, id: &NodeId) -> Vec<String> {
        self.path(id).into_iter().map(|n| n.title.clone()).collect()
    }

    /// The top-level node above `id` (or `id` itself).
    pub fn top_of(&self, id: &NodeId) -> Option<&NodeId> {
        self.path(id).first().map(|n| &n.id)
    }

    /// Depth of the node. Top-level nodes have depth 1.
    pub fn depth(&self, id: &NodeId) -> usize {
        self.path(id).len()
    }

    /// All leaves at or below `id`.
    pub fn leaves_under(&self, id: &NodeId) -> Vec<NodeId> {
        let mut out = Vec::new();
        let mut stack = vec![id.clone()];
        while let Some(cur) = stack.pop() {
            if self.is_leaf(&cur) {
                out.push(cur);
            } else {
                stack.extend(self.children(Some(&cur)).cloned());
            }
        }
        out.sort();
        out
    }

    /// All nodes, in id order.
    pub fn iter(&self) -> impl Iterator<Item = &NodeMeta> {
        self.nodes.values()
    }

    /// Number of nodes.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// True when the tree has no nodes.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }
}

/// Where a path of the tree repository points.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepoPath {
    /// A `node.yaml`.
    Node {
        /// Top-level node.
        top: NodeId,
        /// The node.
        id: NodeId,
    },
    /// A `cards.jsonl`.
    Cards {
        /// Top-level node.
        top: NodeId,
        /// The node.
        id: NodeId,
    },
    /// A policy file `config/<name>.yaml`.
    Config(String),
    /// The repository marker `ygg.yaml`.
    Marker,
    /// Anything else. A pull request that touches such a path is not valid.
    Unknown,
}

/// Folder of a node: `tree/<top>` for a top-level node,
/// `tree/<top>/<bucket>/<id>` for all others.
pub fn node_dir(top: &NodeId, id: &NodeId) -> String {
    if top == id {
        format!("tree/{top}")
    } else {
        format!("tree/{top}/{}/{id}", id.bucket())
    }
}

/// Path of the `node.yaml` of a node.
pub fn node_file(top: &NodeId, id: &NodeId) -> String {
    format!("{}/node.yaml", node_dir(top, id))
}

/// Path of the `cards.jsonl` of a node.
pub fn cards_file(top: &NodeId, id: &NodeId) -> String {
    format!("{}/cards.jsonl", node_dir(top, id))
}

/// Path of a policy file.
pub fn config_file(name: &str) -> String {
    format!("config/{name}.yaml")
}

/// The repository marker file.
pub const MARKER_FILE: &str = "ygg.yaml";

/// Classify a repository path.
pub fn classify(path: &str) -> RepoPath {
    if path == MARKER_FILE {
        return RepoPath::Marker;
    }
    let parts: Vec<&str> = path.split('/').collect();
    match parts.as_slice() {
        ["config", file] => match file.strip_suffix(".yaml") {
            Some(name) if NodeId::parse(name).is_ok() => RepoPath::Config(name.to_string()),
            _ => RepoPath::Unknown,
        },
        ["tree", top, file] => match (NodeId::parse(top), *file) {
            (Ok(top), "node.yaml") => RepoPath::Node {
                id: top.clone(),
                top,
            },
            (Ok(top), "cards.jsonl") => RepoPath::Cards {
                id: top.clone(),
                top,
            },
            _ => RepoPath::Unknown,
        },
        ["tree", top, bucket, id, file] => match (NodeId::parse(top), NodeId::parse(id)) {
            (Ok(top), Ok(id)) if id.bucket() == *bucket && id != top => match *file {
                "node.yaml" => RepoPath::Node { top, id },
                "cards.jsonl" => RepoPath::Cards { top, id },
                _ => RepoPath::Unknown,
            },
            _ => RepoPath::Unknown,
        },
        _ => RepoPath::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, parent: Option<&str>) -> NodeMeta {
        NodeMeta {
            id: NodeId::parse(id).unwrap(),
            parent: parent.map(|p| NodeId::parse(p).unwrap()),
            title: id.to_uppercase(),
            summary: String::new(),
            owner: None,
            fixed: parent.is_none(),
        }
    }
    fn id(s: &str) -> NodeId {
        NodeId::parse(s).unwrap()
    }

    #[test]
    fn build_and_navigate() {
        let t = Tree::build([
            node("eng", None),
            node("pay", Some("eng")),
            node("api", Some("pay")),
            node("fin", None),
        ])
        .unwrap();
        assert_eq!(
            t.children(None).map(|n| n.as_str()).collect::<Vec<_>>(),
            ["eng", "fin"]
        );
        assert_eq!(t.path_titles(&id("api")), ["ENG", "PAY", "API"]);
        assert_eq!(t.top_of(&id("api")), Some(&id("eng")));
        assert_eq!(t.depth(&id("api")), 3);
        assert!(t.is_leaf(&id("api")) && !t.is_leaf(&id("eng")));
        assert_eq!(t.leaves_under(&id("eng")), [id("api")]);
        assert_eq!(t.len(), 4);
    }

    #[test]
    fn rejects_broken_trees() {
        assert!(Tree::build([node("a", Some("missing"))]).is_err());
        assert!(Tree::build([node("a", None), node("a", None)]).is_err());
        assert!(Tree::build([node("a", Some("b")), node("b", Some("a"))]).is_err());
    }

    #[test]
    fn a_wrong_parent_makes_a_top_level_node() {
        let (t, cut) = Tree::mended([
            node("a", None),
            node("b", Some("gone")),
            node("c", Some("b")),
            node("own", Some("own")),
            // Below a circle, and the circle.
            node("sub", Some("y")),
            node("x", Some("z")),
            node("y", Some("x")),
            node("z", Some("y")),
        ]);
        let named = [("b", "gone"), ("own", "own"), ("x", "z")];
        assert_eq!(cut, named.map(|(n, p)| (id(n), id(p))).into());
        let top: Vec<_> = t.children(None).map(NodeId::as_str).collect();
        assert_eq!(top, ["a", "b", "own", "x"]);
        assert_eq!(t.path_titles(&id("c")), ["B", "C"]);
        assert_eq!(t.path_titles(&id("sub")), ["X", "Y", "SUB"]);
        assert_eq!(t.path_titles(&id("z")), ["X", "Y", "Z"]);
        assert_eq!(t.get(&id("b")).unwrap().parent, None);
        assert_eq!(t.len(), 8);
        t.check().unwrap();

        // Nothing changes in a tree that is right.
        let right = [node("a", None), node("b", Some("a")), node("c", Some("b"))];
        let (t, cut) = Tree::mended(right.clone());
        assert!(cut.is_empty());
        assert!(t.iter().eq(Tree::build(right).unwrap().iter()));
        assert_eq!(t.path_titles(&id("c")), ["A", "B", "C"]);
    }

    #[test]
    fn upsert_rolls_back_on_cycle() {
        let mut t =
            Tree::build([node("a", None), node("b", Some("a")), node("c", Some("b"))]).unwrap();
        assert!(t.upsert(node("a", Some("c"))).is_err());
        assert_eq!(t.get(&id("a")).unwrap().parent, None);
        assert_eq!(t.path_titles(&id("c")), ["A", "B", "C"]);
        t.upsert(node("c", Some("a"))).unwrap();
        assert_eq!(t.path_titles(&id("c")), ["A", "C"]);
        assert!(t.remove(&id("a")).is_err());
        t.remove(&id("c")).unwrap();
        assert!(t.get(&id("c")).is_none());
    }

    #[test]
    fn paths_round_trip() {
        let (top, n) = (id("eng"), id("n-0a1b2c3d4e"));
        assert_eq!(node_file(&top, &top), "tree/eng/node.yaml");
        let f = cards_file(&top, &n);
        assert_eq!(
            f,
            format!("tree/eng/{}/n-0a1b2c3d4e/cards.jsonl", n.bucket())
        );
        assert_eq!(
            classify(&f),
            RepoPath::Cards {
                top: top.clone(),
                id: n.clone()
            }
        );
        assert_eq!(
            classify(&node_file(&top, &n)),
            RepoPath::Node {
                top: top.clone(),
                id: n
            }
        );
        assert_eq!(
            classify("tree/eng/node.yaml"),
            RepoPath::Node {
                top: top.clone(),
                id: top
            }
        );
        assert_eq!(
            classify("config/levels.yaml"),
            RepoPath::Config("levels".into())
        );
        assert_eq!(classify("ygg.yaml"), RepoPath::Marker);
        assert_eq!(
            classify("tree/eng/zz/n-0a1b2c3d4e/node.yaml"),
            RepoPath::Unknown
        );
        assert_eq!(classify("README.md"), RepoPath::Unknown);
        assert_eq!(classify("config/../x.yaml"), RepoPath::Unknown);
    }

    #[test]
    fn node_limits() {
        assert!(node("a", None).normalized(100).is_ok());
        let mut long = node("a", None);
        long.summary = "word ".repeat(200);
        assert!(long.normalized(100).is_err());
        let mut own = node("a", Some("a"));
        own.fixed = false;
        assert!(own.normalized(100).is_err());
    }
}
