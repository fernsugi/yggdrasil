//! The file formats of the tree repository, the logical operations on it,
//! and the reverse step: reading a pull request diff back into operations.
//!
//! The merge bot never trusts a pull request description. It reads the files
//! that changed and works out here what the change really does.

use crate::card::Pointer;
use crate::error::{Error, Result};
use crate::ids::{CardId, NodeId};
use crate::tree::{NodeMeta, RepoPath, Tree, cards_file, classify, config_file, node_file};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// A change to one file. `content: None` deletes the file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChange {
    /// Path in the repository.
    pub path: String,
    /// New content, or `None` to delete.
    pub content: Option<Vec<u8>>,
}

/// Is this the id of a file with a text of its own? A forge puts the mode of
/// everything else in front of the id, for example `120000:` for a link: a file
/// can become a link and keep its id.
pub fn is_file(id: &str) -> bool {
    // A program is a file too.
    id.split_once(':')
        .is_none_or(|(mode, _)| matches!(mode, "100644" | "100755"))
}

/// The pointers of one node: the content of a `cards.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CardsFile {
    pointers: BTreeMap<CardId, Pointer>,
}

impl CardsFile {
    /// Parse a `cards.jsonl`. Empty lines are skipped.
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let text =
            std::str::from_utf8(bytes).map_err(|_| Error::invalid("cards.jsonl is not UTF-8"))?;
        let mut pointers = BTreeMap::new();
        for (i, line) in text.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let p: Pointer = serde_json::from_str(line)
                .map_err(|e| Error::invalid(format!("cards.jsonl line {}: {e}", i + 1)))?;
            p.validate()?;
            if pointers.insert(p.id.clone(), p).is_some() {
                return Err(Error::invalid(format!(
                    "cards.jsonl line {}: duplicate card id",
                    i + 1
                )));
            }
        }
        Ok(Self { pointers })
    }

    /// Serialize: one pointer per line, sorted by id, so diffs stay small.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = String::new();
        for p in self.pointers.values() {
            out.push_str(&serde_json::to_string(p).expect("pointer serializes"));
            out.push('\n');
        }
        out.into_bytes()
    }

    /// Add or replace a pointer.
    pub fn put(&mut self, p: Pointer) {
        self.pointers.insert(p.id.clone(), p);
    }
    /// Remove a pointer.
    pub fn take(&mut self, id: &CardId) -> Option<Pointer> {
        self.pointers.remove(id)
    }
    /// The pointer of a card.
    pub fn get(&self, id: &CardId) -> Option<&Pointer> {
        self.pointers.get(id)
    }
    /// All pointers, in id order.
    pub fn iter(&self) -> impl Iterator<Item = &Pointer> {
        self.pointers.values()
    }
    /// Number of pointers.
    pub fn len(&self) -> usize {
        self.pointers.len()
    }
    /// True when there are no pointers.
    pub fn is_empty(&self) -> bool {
        self.pointers.is_empty()
    }
}

/// Parse a `node.yaml`.
pub fn parse_node(bytes: &[u8]) -> Result<NodeMeta> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| Error::invalid(format!("the file of a tree node is not UTF-8: {e}")))?;
    crate::yaml::from_str(text)
}

/// Serialize a `node.yaml`.
pub fn node_bytes(node: &NodeMeta) -> Vec<u8> {
    serde_yaml_ng::to_string(node)
        .expect("node serializes")
        .into_bytes()
}

/// One logical change to the tree repository.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    /// Add a card to a node, or replace its pointer there.
    PutCard {
        /// The node that holds the card.
        node: NodeId,
        /// The new pointer.
        pointer: Pointer,
    },
    /// Move a card from one node to another.
    MoveCard {
        /// The card.
        card: CardId,
        /// Where it is now.
        from: NodeId,
        /// Where it goes.
        to: NodeId,
    },
    /// Create a node or change its title, summary, owner or parent.
    PutNode {
        /// The new node data.
        node: NodeMeta,
    },
    /// Remove an empty node.
    RemoveNode {
        /// The node.
        id: NodeId,
    },
    /// Replace a policy file.
    PutConfig {
        /// File name without `.yaml`, for example `levels`.
        name: String,
        /// New YAML text.
        content: String,
    },
}

/// A working copy that turns operations into file changes.
///
/// Load the files that [`Workspace::needed_paths`] lists, apply the
/// operations in order, then take the changed files.
#[derive(Clone, Debug)]
pub struct Workspace {
    tree: Tree,
    files: BTreeMap<String, Option<Vec<u8>>>,
    dirty: BTreeSet<String>,
}

impl Workspace {
    /// Start from the tree of the main branch.
    pub fn new(tree: Tree) -> Self {
        Self {
            tree,
            files: BTreeMap::new(),
            dirty: BTreeSet::new(),
        }
    }

    /// The tree with all applied operations.
    pub fn tree(&self) -> &Tree {
        &self.tree
    }

    /// Paths of files that the operations will read. A node that comes back can have
    /// cards already.
    pub fn needed_paths(tree: &Tree, ops: &[Op]) -> Vec<String> {
        let mut out = BTreeSet::new();
        let mut new: BTreeMap<&NodeId, &NodeId> = BTreeMap::new();
        for op in ops {
            let nodes = match op {
                Op::PutCard { node, .. } => vec![node],
                Op::MoveCard { from, to, .. } => vec![from, to],
                Op::RemoveNode { id } => vec![id],
                Op::PutNode { node } if tree.get(&node.id).is_none() => {
                    let top_of = |id| tree.top_of(id).or_else(|| new.get(id).copied());
                    if let Some(top) = node.parent.as_ref().map_or(Some(&node.id), top_of) {
                        new.insert(&node.id, top);
                    }
                    vec![&node.id]
                }
                Op::PutNode { .. } | Op::PutConfig { .. } => vec![],
            };
            for id in nodes {
                if let Some(top) = tree.top_of(id).or_else(|| new.get(id).copied()) {
                    out.insert(cards_file(top, id));
                }
            }
        }
        out.into_iter().collect()
    }

    /// Give the workspace the current content of a file (`None` = no such file).
    pub fn load(&mut self, path: impl Into<String>, content: Option<Vec<u8>>) {
        self.files.entry(path.into()).or_insert(content);
    }

    fn cards_path(&self, node: &NodeId) -> Result<String> {
        let top = self
            .tree
            .top_of(node)
            .ok_or_else(|| Error::invalid(format!("node {node} does not exist")))?;
        Ok(cards_file(top, node))
    }

    fn read_cards(&self, path: &str) -> Result<CardsFile> {
        match self.files.get(path) {
            Some(Some(bytes)) => CardsFile::parse(bytes),
            Some(None) => Ok(CardsFile::default()),
            None => Err(Error::internal(format!(
                "file {path} was not loaded into the workspace"
            ))),
        }
    }

    fn write(&mut self, path: String, content: Option<Vec<u8>>) {
        self.files.insert(path.clone(), content);
        self.dirty.insert(path);
    }

    /// Apply one operation.
    pub fn apply(&mut self, op: &Op) -> Result<()> {
        match op {
            Op::PutCard { node, pointer } => {
                pointer.validate()?;
                if !self.tree.is_leaf(node) {
                    return Err(Error::invalid(format!(
                        "node {node} has child nodes, so it cannot hold cards"
                    )));
                }
                let path = self.cards_path(node)?;
                let mut file = self.read_cards(&path)?;
                file.put(pointer.clone());
                self.write(path, Some(file.to_bytes()));
            }
            Op::MoveCard { card, from, to } => {
                if !self.tree.is_leaf(to) {
                    return Err(Error::invalid(format!(
                        "node {to} has child nodes, so it cannot hold cards"
                    )));
                }
                let from_path = self.cards_path(from)?;
                let to_path = self.cards_path(to)?;
                let mut src = self.read_cards(&from_path)?;
                let pointer = src
                    .take(card)
                    .ok_or_else(|| Error::Conflict(format!("card {card} is not in node {from}")))?;
                self.write(
                    from_path,
                    if src.is_empty() {
                        None
                    } else {
                        Some(src.to_bytes())
                    },
                );
                let mut dst = self.read_cards(&to_path)?;
                dst.put(pointer);
                self.write(to_path, Some(dst.to_bytes()));
            }
            Op::PutNode { node } => {
                let old_top = self.tree.top_of(&node.id).cloned();
                self.tree.upsert(node.clone())?;
                let top = self
                    .tree
                    .top_of(&node.id)
                    .cloned()
                    .expect("node was just inserted");
                if old_top.as_ref().is_some_and(|t| *t != top) {
                    return Err(Error::invalid(format!(
                        "node {}: a move between top-level branches is not supported; make new nodes and move the cards",
                        node.id
                    )));
                }
                self.write(node_file(&top, &node.id), Some(node_bytes(node)));
            }
            Op::RemoveNode { id } => {
                let cards = self.cards_path(id)?;
                if !self.read_cards(&cards)?.is_empty() {
                    return Err(Error::invalid(format!("node {id} still holds cards")));
                }
                let top = self
                    .tree
                    .top_of(id)
                    .cloned()
                    .expect("checked by cards_path");
                self.tree.remove(id)?;
                self.write(node_file(&top, id), None);
                if self.files.get(&cards).is_some_and(Option::is_some) {
                    self.write(cards, None);
                }
            }
            Op::PutConfig { name, content } => {
                if NodeId::parse(name).is_err() {
                    return Err(Error::invalid(format!("bad config name {name:?}")));
                }
                self.write(config_file(name), Some(content.clone().into_bytes()));
            }
        }
        Ok(())
    }

    /// Apply operations in order.
    pub fn apply_all(&mut self, ops: &[Op]) -> Result<()> {
        ops.iter().try_for_each(|op| self.apply(op))
    }

    /// The files that changed, in path order.
    pub fn changes(&self) -> Vec<FileChange> {
        self.dirty
            .iter()
            .map(|p| FileChange {
                path: p.clone(),
                content: self.files.get(p).cloned().flatten(),
            })
            .collect()
    }
}

/// A pointer that changed inside one node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PointerChange {
    /// The node.
    pub node: NodeId,
    /// Before the change.
    pub before: Pointer,
    /// After the change.
    pub after: Pointer,
}

impl PointerChange {
    /// True when the text changed (new content version).
    pub fn content_changed(&self) -> bool {
        self.before.hash != self.after.hash
    }
    /// True when the status changed.
    pub fn status_changed(&self) -> bool {
        self.before.status != self.after.status
    }
}

/// What a pull request really does, worked out from its changed files.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrDiff {
    /// New cards.
    pub cards_added: Vec<(NodeId, Pointer)>,
    /// Cards whose pointer changed in place.
    pub cards_changed: Vec<PointerChange>,
    /// Cards that moved to another node: card, from, to, pointer after the move.
    pub cards_moved: Vec<(CardId, NodeId, NodeId, Pointer)>,
    /// Cards whose pointer vanished. This is never valid: cards are not removed.
    pub cards_removed: Vec<(NodeId, Pointer)>,
    /// New nodes.
    pub nodes_added: Vec<NodeMeta>,
    /// Changed nodes: before, after.
    pub nodes_changed: Vec<(NodeMeta, NodeMeta)>,
    /// Removed nodes.
    pub nodes_removed: Vec<NodeMeta>,
    /// Changed policy files (name, new text or `None` when deleted).
    pub config_changed: Vec<(String, Option<String>)>,
    /// The text that these policy files had before.
    pub config_before: BTreeMap<String, String>,
    /// Where the changed files of the tree are: top-level folder and node.
    pub folders: BTreeSet<(NodeId, NodeId)>,
    /// Problems with the files themselves.
    pub violations: Vec<String>,
}

/// The cards that these operations move, and nothing else: their lines stay as
/// they are. When the line of a card changes too, it is there twice.
pub fn only_moved(ops: &[Op]) -> BTreeSet<&CardId> {
    let mut lines: BTreeMap<&CardId, usize> = BTreeMap::new();
    let mut moved = BTreeSet::new();
    for op in ops {
        match op {
            Op::MoveCard { card, .. } => drop(moved.insert(card)),
            Op::PutCard { pointer, .. } => *lines.entry(&pointer.id).or_default() += 1,
            _ => {}
        }
    }
    moved.retain(|card| lines.get(card).is_none_or(|n| *n < 2));
    moved
}

impl PrDiff {
    /// Read the before and after content of every changed path.
    /// A path that is missing on one side was added or deleted.
    pub fn from_files(
        before: &BTreeMap<String, Vec<u8>>,
        after: &BTreeMap<String, Vec<u8>>,
    ) -> Self {
        let mut d = Self::default();
        let paths: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
        // Card id -> (node, pointer) for pointers that left or entered a node.
        let mut gone: BTreeMap<CardId, (NodeId, Pointer)> = BTreeMap::new();
        let mut came: BTreeMap<CardId, (NodeId, Pointer)> = BTreeMap::new();

        for path in paths {
            let (b, a) = (before.get(path), after.get(path));
            if b == a {
                continue;
            }
            let place = classify(path);
            if let RepoPath::Cards { top, id } | RepoPath::Node { top, id } = &place {
                d.folders.insert((top.clone(), id.clone()));
            }
            match place {
                RepoPath::Cards { id, .. } => {
                    let parse = |bytes: Option<&Vec<u8>>| match bytes {
                        Some(x) => CardsFile::parse(x),
                        None => Ok(CardsFile::default()),
                    };
                    let (old, new) = match (parse(b), parse(a)) {
                        (Ok(o), Ok(n)) => (o, n),
                        (Err(e), _) | (_, Err(e)) => {
                            d.violations.push(format!("{path}: {e}"));
                            continue;
                        }
                    };
                    d.check_form(path, a, || new.to_bytes());
                    for p in new.iter() {
                        match old.get(&p.id) {
                            None => {
                                if came.insert(p.id.clone(), (id.clone(), p.clone())).is_some() {
                                    d.violations
                                        .push(format!("card {} appears in two nodes", p.id));
                                }
                            }
                            Some(o) if o != p => d.cards_changed.push(PointerChange {
                                node: id.clone(),
                                before: o.clone(),
                                after: p.clone(),
                            }),
                            Some(_) => {}
                        }
                    }
                    for o in old.iter().filter(|o| new.get(&o.id).is_none()) {
                        gone.insert(o.id.clone(), (id.clone(), o.clone()));
                    }
                }
                RepoPath::Node { top, id } => {
                    let parse = |bytes: Option<&Vec<u8>>| bytes.map(|x| parse_node(x)).transpose();
                    match (parse(b), parse(a)) {
                        (Ok(old), Ok(new)) => {
                            if let Some(n) = &new {
                                if n.id != id {
                                    d.violations.push(format!(
                                        "{path}: holds node id {}, expected {id}",
                                        n.id
                                    ));
                                }
                                if (n.parent.is_none()) != (top == id) {
                                    d.violations.push(format!(
                                        "{path}: only a top-level node can be without a parent"
                                    ));
                                }
                                d.check_form(path, a, || node_bytes(n));
                            }
                            match (old, new) {
                                (None, Some(n)) => d.nodes_added.push(n),
                                (Some(o), Some(n)) => d.nodes_changed.push((o, n)),
                                (Some(o), None) => d.nodes_removed.push(o),
                                (None, None) => {}
                            }
                        }
                        (Err(e), _) | (_, Err(e)) => d.violations.push(format!("{path}: {e}")),
                    }
                }
                RepoPath::Config(name) => {
                    if a.is_some_and(|x| std::str::from_utf8(x).is_err()) {
                        d.violations.push(format!("{path}: the file is not UTF-8"));
                    }
                    let [old, new] =
                        [b, a].map(|x| x.map(|x| String::from_utf8_lossy(x).into_owned()));
                    d.config_before.extend(old.map(|old| (name.clone(), old)));
                    d.config_changed.push((name, new));
                }
                RepoPath::Marker => d
                    .violations
                    .push(format!("{path}: the repository marker cannot change")),
                RepoPath::Unknown => d.violations.push(format!("{path}: unknown path")),
            }
        }

        for (card, (to, pointer)) in came {
            match gone.remove(&card) {
                Some((from, before)) => {
                    // A move that also changes the pointer is both a move and a change.
                    if before != pointer {
                        d.cards_changed.push(PointerChange {
                            node: to.clone(),
                            before,
                            after: pointer.clone(),
                        });
                    }
                    d.cards_moved.push((card, from, to, pointer));
                }
                None => d.cards_added.push((to, pointer)),
            }
        }
        d.cards_removed = gone.into_values().collect();
        for (node, p) in &d.cards_removed {
            d.violations.push(format!(
                "card {} was removed from node {node}; cards are never removed",
                p.id
            ));
        }
        d
    }

    /// Reviewers read what this diff says, and Git keeps the file. So the file
    /// must be exactly what Yggdrasil writes for the same data: a comment or an
    /// unknown field would get into Git unseen.
    fn check_form(&mut self, path: &str, file: Option<&Vec<u8>>, right: impl Fn() -> Vec<u8>) {
        if let Some(why) = file.and_then(|f| other_form(f, &right())) {
            self.violations
                .push(format!("{path} is not in the standard form: {why}"));
        }
    }

    /// The operations that give the same result as this diff. A card that moves
    /// gets its line in the new node too, see [`only_moved`].
    pub fn to_ops(&self) -> Vec<Op> {
        let mut ops = Vec::new();
        // Nodes first (parents before children), then cards, then removals.
        let mut new_nodes: Vec<&NodeMeta> = self.nodes_added.iter().collect();
        let added: BTreeSet<&NodeId> = new_nodes.iter().map(|n| &n.id).collect();
        let mut placed: BTreeSet<NodeId> = BTreeSet::new();
        while !new_nodes.is_empty() {
            let before = new_nodes.len();
            new_nodes.retain(|n| {
                let ready = n
                    .parent
                    .as_ref()
                    .is_none_or(|p| !added.contains(p) || placed.contains(p));
                if ready {
                    placed.insert(n.id.clone());
                    ops.push(Op::PutNode { node: (*n).clone() });
                }
                !ready
            });
            if new_nodes.len() == before {
                // A parent cycle among new nodes. Emit the rest; apply will reject it.
                ops.extend(new_nodes.drain(..).map(|n| Op::PutNode { node: n.clone() }));
            }
        }
        ops.extend(
            self.nodes_changed
                .iter()
                .map(|(_, n)| Op::PutNode { node: n.clone() }),
        );
        for (card, from, to, pointer) in &self.cards_moved {
            ops.push(Op::MoveCard {
                card: card.clone(),
                from: from.clone(),
                to: to.clone(),
            });
            ops.push(Op::PutCard {
                node: to.clone(),
                pointer: pointer.clone(),
            });
        }
        ops.extend(self.cards_added.iter().map(|(n, p)| Op::PutCard {
            node: n.clone(),
            pointer: p.clone(),
        }));
        ops.extend(self.cards_changed.iter().map(|c| Op::PutCard {
            node: c.node.clone(),
            pointer: c.after.clone(),
        }));
        ops.extend(
            self.nodes_removed
                .iter()
                .map(|n| Op::RemoveNode { id: n.id.clone() }),
        );
        for (name, text) in &self.config_changed {
            if let Some(content) = text {
                ops.push(Op::PutConfig {
                    name: name.clone(),
                    content: content.clone(),
                });
            }
        }
        ops
    }

    /// Every pointer that this change adds or sets, with its node.
    pub fn pointers_after(&self) -> impl Iterator<Item = (&NodeId, &Pointer)> {
        self.cards_added
            .iter()
            .map(|(n, p)| (n, p))
            .chain(self.cards_changed.iter().map(|c| (&c.node, &c.after)))
            .chain(self.cards_moved.iter().map(|(_, _, to, p)| (to, p)))
    }

    /// True when the diff changes nothing. A file with the same data in another
    /// form is no change.
    pub fn is_empty(&self) -> bool {
        let nothing = Self {
            folders: self.folders.clone(),
            ..Self::default()
        };
        *self == nothing
    }
}

/// Where a file is not what it must be. This never shows the text of the file.
fn other_form(file: &[u8], right: &[u8]) -> Option<String> {
    if file == right {
        return None;
    }
    let [file, right] = [file, right].map(String::from_utf8_lossy);
    let (mut file, mut right) = (file.lines(), right.lines());
    let mut n = 0;
    Some(loop {
        n += 1;
        match (file.next(), right.next()) {
            (a, b) if a.is_some() && a == b => {}
            (_, Some(line)) => break format!("line {n} must be `{line}`"),
            (Some(_), None) => break format!("line {n} must go"),
            (None, None) => break "each line must end with one line feed".into(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::card::CardStatus;
    use crate::ids::ContentHash;

    fn nid(s: &str) -> NodeId {
        NodeId::parse(s).unwrap()
    }
    fn node(id: &str, parent: Option<&str>) -> NodeMeta {
        NodeMeta {
            id: nid(id),
            parent: parent.map(nid),
            title: id.into(),
            summary: String::new(),
            owner: None,
            fixed: false,
        }
    }
    fn pointer(n: u32) -> Pointer {
        Pointer::new(
            CardId::parse(&format!("dc-2026-12-03-{n:010}")).unwrap(),
            ContentHash::of(&n).unwrap(),
            CardStatus::Active,
        )
    }
    fn tree() -> Tree {
        Tree::build([
            node("eng", None),
            node("pay", Some("eng")),
            node("ops", Some("eng")),
        ])
        .unwrap()
    }
    fn files(ws: &Workspace) -> BTreeMap<String, Vec<u8>> {
        ws.changes()
            .into_iter()
            .filter_map(|c| c.content.map(|x| (c.path, x)))
            .collect()
    }

    #[test]
    fn cards_file_sorts_and_rejects_duplicates() {
        let mut f = CardsFile::default();
        f.put(pointer(2));
        f.put(pointer(1));
        let bytes = f.to_bytes();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert!(text.find("0000000001").unwrap() < text.find("0000000002").unwrap());
        assert_eq!(CardsFile::parse(&bytes).unwrap(), f);
        let dup = [bytes.clone(), bytes].concat();
        assert!(CardsFile::parse(&dup).is_err());
        assert!(CardsFile::parse(b"not json\n").is_err());
    }

    #[test]
    fn ops_become_files_and_files_become_ops() {
        let t = tree();
        let ops = vec![
            Op::PutNode {
                node: node("n-new", Some("pay")),
            },
            Op::PutCard {
                node: nid("n-new"),
                pointer: pointer(1),
            },
            Op::PutCard {
                node: nid("ops"),
                pointer: pointer(2),
            },
            Op::PutConfig {
                name: "levels".into(),
                content: "order: [L0]\n".into(),
            },
        ];
        let mut ws = Workspace::new(t.clone());
        for p in Workspace::needed_paths(&t, &ops) {
            ws.load(p, None);
        }
        ws.apply_all(&ops).unwrap();
        let after = files(&ws);
        assert_eq!(after.len(), 4);

        let d = PrDiff::from_files(&BTreeMap::new(), &after);
        assert!(d.violations.is_empty(), "{:?}", d.violations);
        assert_eq!(d.cards_added.len(), 2);
        assert_eq!(d.nodes_added.len(), 1);
        assert_eq!(d.config_changed[0].0, "levels");

        // Replaying the derived ops on a fresh workspace gives the same files.
        let mut ws2 = Workspace::new(t.clone());
        let derived = d.to_ops();
        for p in Workspace::needed_paths(&t, &derived) {
            ws2.load(p, None);
        }
        ws2.apply_all(&derived).unwrap();
        assert_eq!(files(&ws2), after);
    }

    #[test]
    fn move_and_change_are_detected() {
        let t = tree();
        let pay = cards_file(&nid("eng"), &nid("pay"));
        let ops_path = cards_file(&nid("eng"), &nid("ops"));
        let mut before_pay = CardsFile::default();
        before_pay.put(pointer(1));
        before_pay.put(pointer(2));
        let before: BTreeMap<String, Vec<u8>> = [(pay.clone(), before_pay.to_bytes())].into();

        let mut changed = pointer(2);
        changed.status = CardStatus::Superseded;
        let ops = vec![
            Op::MoveCard {
                card: pointer(1).id,
                from: nid("pay"),
                to: nid("ops"),
            },
            Op::PutCard {
                node: nid("pay"),
                pointer: changed.clone(),
            },
        ];
        let mut ws = Workspace::new(t.clone());
        ws.load(pay.clone(), before.get(&pay).cloned());
        ws.load(ops_path.clone(), None);
        ws.apply_all(&ops).unwrap();
        let after = files(&ws);

        let d = PrDiff::from_files(&before, &after);
        assert!(d.violations.is_empty(), "{:?}", d.violations);
        assert_eq!(d.cards_moved.len(), 1);
        assert_eq!(d.cards_moved[0].1, nid("pay"));
        assert_eq!(d.cards_moved[0].2, nid("ops"));
        assert_eq!(d.cards_changed.len(), 1);
        assert!(d.cards_changed[0].status_changed() && !d.cards_changed[0].content_changed());
        assert!(d.cards_added.is_empty());
    }

    /// A node that comes back can have cards already. They stay when another one comes
    /// into it. The same for a new node below a new one, and for a top-level node.
    #[test]
    fn a_new_node_keeps_the_cards_that_are_there() {
        let t = tree();
        let new = [("n-1", Some("eng")), ("n-2", Some("n-1")), ("top", None)];
        let mut ops: Vec<Op> = new
            .iter()
            .map(|(id, parent)| Op::PutNode {
                node: node(id, *parent),
            })
            .collect();
        for (id, n) in [("n-2", 10), ("top", 11)] {
            ops.push(Op::PutCard {
                node: nid(id),
                pointer: pointer(n),
            });
        }
        let files = [("eng", "n-1"), ("eng", "n-2"), ("top", "top")];
        let files = files.map(|(top, id)| cards_file(&nid(top), &nid(id)));
        assert_eq!(Workspace::needed_paths(&t, &ops), files);
        let mut old = CardsFile::default();
        old.put(pointer(1));
        let mut ws = Workspace::new(t.clone());
        for path in &files {
            ws.load(path.clone(), Some(old.to_bytes()));
        }
        ws.apply_all(&ops).unwrap();
        for change in ws.changes() {
            if files.contains(&change.path) {
                let file = CardsFile::parse(&change.content.unwrap()).unwrap();
                assert!(file.get(&pointer(1).id).is_some(), "{}", change.path);
            }
        }
        // The text of a node that is there needs no cards.
        let known = node("pay", Some("eng"));
        let known = [Op::PutNode { node: known }];
        assert!(Workspace::needed_paths(&t, &known).is_empty());
    }

    /// A card that moves has its line in the operations too. It says that the
    /// card changed only when it did.
    #[test]
    fn a_card_that_only_moves_has_no_new_line() {
        let t = tree();
        let [pay, ops_path] = ["pay", "ops"].map(|n| cards_file(&nid("eng"), &nid(n)));
        let mut lines = CardsFile::default();
        let mut gone = pointer(1);
        gone.deleted = true;
        for p in [gone.clone(), pointer(2), pointer(3), pointer(4)] {
            lines.put(p);
        }
        let before: BTreeMap<String, Vec<u8>> = [(pay.clone(), lines.to_bytes())].into();
        let mut ws = Workspace::new(t.clone());
        ws.load(pay.clone(), before.get(&pay).cloned());
        ws.load(ops_path, None);
        let to_ops = |n| Op::MoveCard {
            card: pointer(n).id,
            from: nid("pay"),
            to: nid("ops"),
        };
        // The second card gets another line in its new node, the third one is
        // deleted there, and the fourth one stays.
        let put = |node: &str, n, change: fn(&mut Pointer)| {
            let mut pointer = pointer(n);
            change(&mut pointer);
            let node = nid(node);
            Op::PutCard { node, pointer }
        };
        let changes = [
            to_ops(1),
            to_ops(2),
            to_ops(3),
            put("ops", 2, |p| p.status = CardStatus::Superseded),
            put("ops", 3, |p| p.deleted = true),
            put("pay", 4, |p| p.deleted = true),
        ];
        ws.apply_all(&changes).unwrap();
        let ops = PrDiff::from_files(&before, &files(&ws)).to_ops();
        assert_eq!(only_moved(&ops), [&gone.id].into());
        assert_eq!(only_moved(&changes[..3]).len(), 3);
        assert!(only_moved(&changes[3..]).is_empty());
    }

    #[test]
    fn violations_are_reported() {
        let pay = cards_file(&nid("eng"), &nid("pay"));
        let mut f = CardsFile::default();
        f.put(pointer(1));
        let before: BTreeMap<String, Vec<u8>> = [(pay.clone(), f.to_bytes())].into();
        let after: BTreeMap<String, Vec<u8>> = [
            ("README.md".to_string(), b"hi".to_vec()),
            ("ygg.yaml".to_string(), b"x".to_vec()),
            (
                node_file(&nid("eng"), &nid("ops")),
                node_bytes(&node("other", Some("eng"))),
            ),
        ]
        .into();
        let d = PrDiff::from_files(&before, &after);
        let all = d.violations.join("\n");
        assert!(all.contains("unknown path"));
        assert!(all.contains("marker"));
        assert!(all.contains("expected ops"));
        assert!(all.contains("never removed"));
    }

    /// Git gets the files, and people read the operations. So nothing may be in
    /// a file that the operations do not have.
    #[test]
    fn a_file_holds_nothing_but_its_data() {
        let cards = cards_file(&nid("eng"), &nid("pay"));
        let meta = node_file(&nid("eng"), &nid("pay"));
        let mut file = CardsFile::default();
        file.put(pointer(1));
        file.put(pointer(2));
        let lines = String::from_utf8(file.to_bytes()).unwrap();
        let pay = String::from_utf8(node_bytes(&node("pay", Some("eng")))).unwrap();
        let text = "find: { results: 3 } # a remark stays, reviewers read it\n";
        let problems = |path: &str, bytes: &[u8]| {
            let after = [(path.to_string(), bytes.to_vec())].into();
            PrDiff::from_files(&BTreeMap::new(), &after).violations
        };
        assert!(problems(&cards, lines.as_bytes()).is_empty());
        assert!(problems(&meta, pay.as_bytes()).is_empty());
        assert!(problems("config/settings.yaml", text.as_bytes()).is_empty());

        let (first, second) = lines.split_once('\n').unwrap();
        let more = lines.replacen('{', "{\"remark\":\"private\",", 1);
        let cases = [
            (&cards, more, format!("line 1 must be `{first}`")),
            (
                &cards,
                format!("{second}{first}\n"),
                format!("line 1 must be `{first}`"),
            ),
            (
                &cards,
                lines.replacen('\n', "\n\n", 1),
                format!("line 2 must be `{}`", second.trim()),
            ),
            (&cards, lines.trim_end().into(), "one line feed".into()),
            (&cards, lines.replace('\n', "\r\n"), "one line feed".into()),
            (&meta, format!("{pay}# private\n"), "line 5 must go".into()),
            (
                &meta,
                pay.replace("title: pay", "title: \"pay\""),
                "line 3 must be `title: pay`".into(),
            ),
            (
                &meta,
                pay.replace("summary: ''\n", ""),
                "line 4 must be `summary: ''`".into(),
            ),
        ];
        for (path, text, why) in cases {
            let found = problems(path, text.as_bytes()).join(" ");
            assert!(
                found.contains(&why),
                "{text:?} gives {found:?}, not {why:?}"
            );
            assert!(!found.contains("private"), "{found}");
        }
        assert_eq!(
            problems("config/settings.yaml", b"find: {}\n# \xff").len(),
            1
        );
    }

    #[test]
    fn a_new_form_is_no_change() {
        let path = cards_file(&nid("eng"), &nid("pay"));
        let mut file = CardsFile::default();
        file.put(pointer(1));
        let right = file.to_bytes();
        let by_hand = [b"\n", right.as_slice()].concat();
        let d = PrDiff::from_files(&[(path.clone(), by_hand)].into(), &[(path, right)].into());
        assert!(d.is_empty(), "{d:?}");
        assert_eq!(d.folders, [(nid("eng"), nid("pay"))].into());
    }

    #[test]
    fn workspace_guards() {
        let t = tree();
        let mut ws = Workspace::new(t.clone());
        // Cards cannot go into a node with child nodes.
        ws.load(cards_file(&nid("eng"), &nid("eng")), None);
        assert!(
            ws.apply(&Op::PutCard {
                node: nid("eng"),
                pointer: pointer(1)
            })
            .is_err()
        );
        // A file that was not loaded is a bug, not an empty file.
        assert!(matches!(
            ws.apply(&Op::PutCard {
                node: nid("pay"),
                pointer: pointer(1)
            }),
            Err(Error::Internal(_))
        ));
        // A node with cards cannot be removed.
        let mut f = CardsFile::default();
        f.put(pointer(1));
        ws.load(cards_file(&nid("eng"), &nid("pay")), Some(f.to_bytes()));
        assert!(ws.apply(&Op::RemoveNode { id: nid("pay") }).is_err());
        // An empty leaf can be removed.
        ws.load(cards_file(&nid("eng"), &nid("ops")), None);
        ws.apply(&Op::RemoveNode { id: nid("ops") }).unwrap();
        assert_eq!(
            ws.changes(),
            [FileChange {
                path: node_file(&nid("eng"), &nid("ops")),
                content: None
            }]
        );
    }
}
