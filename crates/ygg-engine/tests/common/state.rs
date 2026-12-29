//! What must be true after any history, as soon as no work waits: the
//! relations of the cards fit together in both directions, the store and the
//! main branch say the same, and readers see the cards that count.

use super::World;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use ygg_core::CardId;
use ygg_core::card::{CardContent, CardRecord, CardStatus, Pointer};
use ygg_core::event::{Event, HintAction, Hints};
use ygg_core::ids::NodeId;
use ygg_core::ports::{AuditEntry, AuditQuery, Forge, Merged, NewPr, Queue, SourceOutcome, Store};
use ygg_core::repo::{CardsFile, FileChange, node_bytes, parse_node};
use ygg_core::tree::{NodeMeta, RepoPath, Tree, cards_file, classify, node_file};
use ygg_engine::{Actor, Engine, FindOptions};
use ygg_store::MemoryStore;

/// What the main branch says.
pub struct Main {
    pub head: String,
    pub nodes: BTreeMap<NodeId, NodeMeta>,
    /// The file of each node.
    pub files: BTreeMap<NodeId, String>,
    /// Every pointer with the node that holds it.
    pub cards: Vec<(NodeId, Pointer)>,
}

pub async fn main_branch(w: &World) -> Main {
    let head = w.forge.head().await.unwrap().unwrap();
    let mut nodes = BTreeMap::new();
    let mut files = BTreeMap::new();
    let mut cards = Vec::new();
    for (path, _) in w.forge.list(&head).await.unwrap() {
        let bytes = w.forge.read(&head, &path).await.unwrap().unwrap();
        match classify(&path) {
            RepoPath::Node { id, .. } => {
                nodes.insert(id.clone(), parse_node(&bytes).unwrap());
                files.insert(id, path);
            }
            RepoPath::Cards { id, .. } => {
                let file = CardsFile::parse(&bytes).unwrap();
                cards.extend(file.iter().map(|p| (id.clone(), p.clone())));
            }
            _ => {}
        }
    }
    Main {
        head,
        nodes,
        files,
        cards,
    }
}

/// A person does what `health` asks for after a merge by hand: each file goes
/// where it belongs, and a node without its parent is a top-level node now.
/// False when everything is in its place.
pub async fn tidy(w: &World) -> bool {
    let main = main_branch(w).await;
    let (tree, _) = Tree::mended(main.nodes.into_values());
    let mut gone = Vec::new();
    let mut nodes = BTreeMap::new();
    let mut cards: BTreeMap<String, CardsFile> = BTreeMap::new();
    let mut files = w.forge.list(&main.head).await.unwrap();
    // What is in the right place already counts, so it comes last.
    let place = |path: &str| match classify(path) {
        RepoPath::Node { id, .. } => Some(node_file(tree.top_of(&id)?, &id)),
        RepoPath::Cards { id, .. } => Some(cards_file(tree.top_of(&id)?, &id)),
        _ => None,
    };
    files.sort_by_key(|(path, _)| place(path).as_ref() == Some(path));
    for (path, _) in files {
        let Some(place) = place(&path) else {
            continue;
        };
        let old = w.forge.read(&main.head, &path).await.unwrap().unwrap();
        if let RepoPath::Node { id, .. } = classify(&path) {
            let new = node_bytes(tree.get(&id).unwrap());
            if place != path || new != old {
                nodes.insert(place.clone(), new);
            }
        } else {
            let lines = CardsFile::parse(&old).unwrap();
            let all = cards.entry(place.clone()).or_default();
            lines.iter().for_each(|p| all.put(p.clone()));
        }
        if place != path {
            gone.push(path);
        }
    }
    if gone.is_empty() && nodes.is_empty() {
        return false;
    }
    let new = cards.into_iter().map(|(path, all)| (path, all.to_bytes()));
    let new = nodes.into_iter().chain(new);
    let put = new.map(|(path, text)| (path, Some(text)));
    let drop = gone.into_iter().map(|path| (path, None));
    let changes = drop.chain(put);
    let changes = changes.map(|(path, content)| FileChange { path, content });
    let name = format!("tidy-{}", main.head);
    let pr = open_by_hand(w, &name, changes.collect()).await;
    merge_by_hand(w, &pr).await;
    true
}

/// Everything that was done, for a person who looks for the reason of a
/// failure: the audit log, and each pull request with its changes.
pub async fn done(w: &World) -> Vec<String> {
    let all = AuditQuery {
        limit: Some(1_000),
        ..Default::default()
    };
    let mut audit = w.store.audit_query(&all).await.unwrap();
    audit.reverse();
    let line = |e: &AuditEntry| {
        format!(
            "{} {} {} {} {}",
            e.at, e.actor, e.action, e.target, e.detail
        )
    };
    let mut lines: Vec<String> = audit.iter().map(line).collect();
    for r in w.store.list_prs(false).await.unwrap() {
        let ops = serde_json::to_string(&r.ops).unwrap();
        let flags = r.flags.iter().cloned().collect::<Vec<_>>().join(", ");
        let comments = w.forge.comments(&r.id).join(" / ");
        lines.push(format!(
            "pull request {} {:?} {:?} {}: {:?}, sources {:?}, marks [{flags}], {ops}, {comments:?}",
            r.id, r.kind, r.state, r.level, r.title, r.sources
        ));
    }
    lines
}

/// Everything that is wrong now.
pub async fn problems(w: &World) -> Vec<String> {
    let main = main_branch(w).await;
    let mut bad = Vec::new();
    // People can say no to a change of a node. Then upkeep leaves it alone.
    let left = w.store.kv_list("left").await.unwrap();
    let left = left.into_iter().map(|(key, _)| key).collect();
    shape(&main, &left, &mut bad);
    relations(&main, &mut bad);
    store_and_main(w, &main, &mut bad).await;
    sources(w, &main, &mut bad).await;
    readers(w, &main, &mut bad).await;
    new_process(w, &main, &mut bad).await;
    notes(w, &mut bad).await;
    bad
}

pub async fn assert_whole(w: &World) {
    let bad = problems(w).await;
    assert!(bad.is_empty(), "{bad:#?}");
}

/// One node for each card, cards only in leaves, a parent for each node.
fn shape(main: &Main, left: &BTreeSet<String>, bad: &mut Vec<String>) {
    let tree = match Tree::build(main.nodes.values().cloned()) {
        Ok(tree) => tree,
        Err(e) => {
            bad.push(format!("tree: {e}"));
            return;
        }
    };
    let mut seen = BTreeMap::new();
    for (node, p) in &main.cards {
        if let Some(other) = seen.insert(&p.id, node) {
            bad.push(format!("shape: {} is in {other} and in {node}", p.id));
        }
        if tree.get(node).is_none() {
            bad.push(format!("shape: {} is in {node}, which is gone", p.id));
        } else if !tree.is_leaf(node) && !left.contains(&format!("node:{node}")) {
            bad.push(format!("shape: {} is in {node}, which has nodes", p.id));
        }
    }
}

/// Relations fit together in both directions.
fn relations(main: &Main, bad: &mut Vec<String>) {
    let all: BTreeMap<&CardId, &Pointer> = main.cards.iter().map(|(_, p)| (&p.id, p)).collect();
    for p in all.values().filter(|p| !p.deleted) {
        let id = &p.id;
        let named = p.supersedes.iter().chain(&p.superseded_by);
        for other in named.chain(&p.conflicts_with).chain(&p.see_also) {
            if !all.contains_key(other) {
                bad.push(format!("relation: {id} names {other}, which is unknown"));
            }
        }
        for old in p.supersedes.iter().filter_map(|c| all.get(c)) {
            if !old.deleted && old.superseded_by.as_ref() != Some(id) {
                let by = &old.superseded_by;
                bad.push(format!("replaced: {id} says {}, that says {by:?}", old.id));
            }
        }
        let note = p.note.as_deref();
        match (&p.superseded_by, p.status) {
            (Some(new), CardStatus::Superseded | CardStatus::Quarantined) => {
                let new = all.get(new);
                let knows = new.is_none_or(|n| n.deleted || n.supersedes.contains(id));
                if !knows && note != Some("merged-duplicate") {
                    bad.push(format!("replaced: the new card of {id} does not know it"));
                }
            }
            (Some(_), status) => bad.push(format!("replaced: {id} is, but it is {status:?}")),
            (None, CardStatus::Superseded) if note != Some("expired") => {
                bad.push(format!("replaced: {id} is, but nothing says by what"));
            }
            (None, _) => {}
        }
        chain(p, &all, bad);
        match p.status {
            CardStatus::Conflict if p.conflicts_with.is_empty() => {
                bad.push(format!("conflict: {id} disagrees with nothing"));
            }
            CardStatus::Conflict | CardStatus::Quarantined => {}
            status if !p.conflicts_with.is_empty() => {
                bad.push(format!("conflict: {id} disagrees, but it is {status:?}"));
            }
            _ => {}
        }
        for other in p.conflicts_with.iter().filter_map(|c| all.get(c)) {
            if other.deleted || !other.conflicts_with.contains(id) {
                bad.push(format!("conflict: {id} with {} is one-sided", other.id));
            }
        }
        for other in p.see_also.iter().filter_map(|c| all.get(c)) {
            if other.deleted {
                bad.push(format!("see_also: {id} names the deleted {}", other.id));
            }
        }
    }
}

/// An old card leads to the newest one, without a circle. A deleted card is
/// not on the way.
fn chain(old: &Pointer, all: &BTreeMap<&CardId, &Pointer>, bad: &mut Vec<String>) {
    let mut path = BTreeSet::from([&old.id]);
    let mut deleted = None;
    let mut at = old;
    while let Some(next) = at.superseded_by.as_ref().and_then(|c| all.get(c)) {
        if !path.insert(&next.id) {
            bad.push(format!("circle: {} leads to {} again", old.id, next.id));
            return;
        }
        if next.deleted {
            deleted = Some(&next.id);
        } else if let Some(gone) = deleted {
            bad.push(format!("chain: {} leads over the deleted {gone}", old.id));
            return;
        }
        at = next;
    }
}

/// The store and the main branch say the same, and each text has its hash.
async fn store_and_main(w: &World, main: &Main, bad: &mut Vec<String>) {
    let mut living = 0;
    for (node, p) in &main.cards {
        let card = w.store.get_card(&p.id).await.unwrap();
        if p.deleted {
            let text = w.store.get_version(&p.hash).await.unwrap();
            if card.is_some() || text.is_some() {
                bad.push(format!("store: the text of the deleted {} is there", p.id));
            }
            continue;
        }
        living += 1;
        let Some(card) = card else {
            bad.push(format!("store: {} is missing", p.id));
            continue;
        };
        if &card.pointer != p {
            let now = &card.pointer;
            bad.push(format!("store: {} is {now:?}, on main {p:?}", p.id));
        }
        if &card.node != node {
            let now = &card.node;
            bad.push(format!("store: {} is in {now}, on main in {node}", p.id));
        }
        if card.content.hash() != p.hash || card.content.id != p.id {
            bad.push(format!("store: {} has another text than its hash", p.id));
        }
        if card.hidden != (p.status == CardStatus::Quarantined) {
            bad.push(format!(
                "store: {} is {:?}, but hidden: {}",
                p.id, p.status, card.hidden
            ));
        }
    }
    let count = w.store.card_count().await.unwrap();
    if count != living {
        bad.push(format!("store: {count} cards, on main {living}"));
    }
    let nodes = w.store.nodes().await.unwrap().into_iter();
    if main.nodes != nodes.map(|n| (n.id.clone(), n)).collect() {
        bad.push("store: other nodes than the main branch".into());
    }
    let loaded = w.engine.loaded();
    if loaded.head != main.head || !loaded.tree.iter().eq(main.nodes.values()) {
        bad.push("engine: it did not load the newest commit".into());
    }
}

/// Each source of a card is on record and names the card, and the other way
/// round. No event got lost.
async fn sources(w: &World, main: &Main, bad: &mut Vec<String>) {
    for (_, p) in main.cards.iter().filter(|(_, p)| !p.deleted) {
        let Some(card) = w.store.get_card(&p.id).await.unwrap() else {
            continue;
        };
        for key in card.content.source_keys() {
            let doc = w.store.get_source(key).await.unwrap();
            let Some(
                SourceOutcome::Carded { cards, .. }
                // It was read again, and is held now.
                | SourceOutcome::Held { cards, .. },
            ) = doc.as_ref().map(|d| &d.outcome)
            else {
                let now = doc.map(|d| d.outcome);
                bad.push(format!("source: {} has {key}, which is {now:?}", p.id));
                continue;
            };
            let mut names = cards.contains(&p.id);
            // A merged duplicate gave its sources to the older card.
            for c in cards {
                let dup = w.store.get_card(c).await.unwrap();
                names |= dup.is_some_and(|d| d.pointer.note.as_deref() == Some("merged-duplicate"));
            }
            if !names {
                bad.push(format!("source: {key} names {cards:?}, not {}", p.id));
            }
        }
    }
    // Somebody took these out of Git. They can come back.
    let taken_out = w.audited("cards.removed").await;
    let taken_out: Vec<&str> = taken_out
        .iter()
        .flat_map(|e| e.detail["cards"].as_array().unwrap())
        .map(|c| c.as_str().unwrap())
        .collect();
    let holds = w.store.list_holds().await.unwrap();
    let held: Vec<_> = holds.iter().flat_map(|h| &h.cards).collect();
    let submitted = w.audited("ingest.submit").await;
    for key in submitted
        .into_iter()
        .map(|e| e.target)
        .collect::<BTreeSet<_>>()
    {
        let Some(doc) = w.store.get_source(&key).await.unwrap() else {
            bad.push(format!("source: {key} got lost"));
            continue;
        };
        let (SourceOutcome::Carded { cards, .. } | SourceOutcome::Held { cards, .. }) =
            &doc.outcome
        else {
            continue;
        };
        if cards.iter().collect::<BTreeSet<_>>().len() < cards.len() {
            bad.push(format!("source: {key} names a card twice: {cards:?}"));
        }
        let hints = doc.event.as_ref().and_then(|e| e.hints.as_ref());
        let confirms = hints.is_some_and(|h| h.action == HintAction::Confirm);
        for c in cards {
            let mut waits = held.iter().filter(|h| h.id == *c).peekable();
            let known = main.cards.iter().any(|(_, p)| &p.id == c) || waits.peek().is_some();
            let has_it = |card: &CardContent| card.source_keys().any(|k| k == key);
            match w.store.get_card(c).await.unwrap() {
                None if !known && !taken_out.contains(&c.as_str()) => {
                    bad.push(format!("source: {key} names {c}, which is unknown"));
                }
                Some(card) if !confirms && !has_it(&card.content) && !waits.any(|h| has_it(h)) => {
                    bad.push(format!("source: {key} names {c}, that does not name it"));
                }
                _ => {}
            }
        }
    }
}

/// Readers get the cards that count, and they find every one of them.
async fn readers(w: &World, main: &Main, bad: &mut Vec<String>) {
    let living = || main.cards.iter().map(|(_, p)| p).filter(|p| !p.deleted);
    let all: BTreeMap<&CardId, &Pointer> = living().map(|p| (&p.id, p)).collect();
    let options = FindOptions {
        limit: Some(50),
        max_tokens: Some(1_000_000),
        ..Default::default()
    };
    for (i, (_, p)) in main.cards.iter().enumerate() {
        // Each reader can read some cards a day only.
        let reader = Actor::member(format!("reader-{i}"));
        let seen = w.engine.get_card(&reader, &p.id).await.is_ok();
        if seen == (p.deleted || p.status == CardStatus::Quarantined) {
            bad.push(format!("read: get_card of {} gives {seen}", p.id));
        }
        let Some(card) = w.store.get_card(&p.id).await.unwrap() else {
            continue;
        };
        let found = w.engine.find(&reader, &card.content.what, &options).await;
        let found = found.unwrap().results;
        for f in &found {
            let now = all.get(&f.id).filter(|p| p.counts()).map(|p| p.status);
            if now != Some(f.status) {
                bad.push(format!("read: find gives {} as {:?}", f.id, f.status));
            }
        }
        // The words of a card lead to it, or to what replaced it.
        let mut newest = all[&p.id];
        for _ in 0..main.cards.len() {
            let next = newest.superseded_by.as_ref().and_then(|c| all.get(c));
            newest = next.unwrap_or(&newest);
        }
        if newest.counts() && !found.iter().any(|f| f.id == newest.id) {
            bad.push(format!("read: the words of {} miss {}", p.id, newest.id));
        }
    }
}

/// A new process with an empty store reads the same from the main branch.
async fn new_process(w: &World, main: &Main, bad: &mut Vec<String>) {
    let store = Arc::new(MemoryStore::new(w.clock.clone()));
    for (_, p) in &main.cards {
        if let Some(text) = w.store.get_version(&p.hash).await.unwrap() {
            store.put_version(text).await.unwrap();
        }
    }
    let engine = Engine::new(
        store.clone(),
        w.queue.clone(),
        w.forge.clone(),
        w.engine.models.clone(),
        w.notices.clone(),
        w.clock.clone(),
    );
    engine.start().await.unwrap();
    let (old, new) = (w.engine.loaded(), engine.loaded());
    if !new.tree.iter().eq(old.tree.iter()) {
        bad.push("new process: another tree".into());
    }
    if format!("{:?}", new.policy) != format!("{:?}", old.policy) {
        bad.push("new process: another policy".into());
    }
    for (_, p) in &main.cards {
        if store.get_card(&p.id).await.unwrap() != w.store.get_card(&p.id).await.unwrap() {
            bad.push(format!("new process: another {}", p.id));
        }
    }
}

/// The merge bot and the pipeline leave no notes behind.
async fn notes(w: &World, bad: &mut Vec<String>) {
    for space in [
        "again",
        "waits",
        "quarantine",
        "quarantine.ended",
        "returned",
    ] {
        for (key, note) in w.store.kv_list(space).await.unwrap() {
            bad.push(format!("note: {space} {key:?} is left: {note}"));
        }
    }
}

impl World {
    /// The audit entries of one kind.
    pub async fn audited(&self, action: &str) -> Vec<AuditEntry> {
        let query = AuditQuery {
            action: Some(action.into()),
            limit: Some(10_000),
            ..Default::default()
        };
        self.store.audit_query(&query).await.unwrap()
    }
}

/// Run passes until no event waits for another one either.
pub async fn finish(w: &World) {
    for _ in 0..8 {
        w.settle().await;
        if w.queue.depth().await.unwrap() == 0 {
            return;
        }
        w.redeliver().await;
    }
    panic!("some events never get done");
}

// ---- looking at cards

pub async fn all_cards(w: &World) -> Vec<CardRecord> {
    let mut out = Vec::new();
    for node in w.store.nodes().await.unwrap() {
        out.extend(w.store.cards_in_node(&node.id).await.unwrap());
    }
    out
}

pub async fn on_main(w: &World, id: &CardId) -> CardRecord {
    let card = w.store.get_card(id).await.unwrap();
    card.unwrap_or_else(|| panic!("{id} is not merged"))
}

// ---- changing cards

/// An event of a person who names a card.
pub fn hinted(w: &World, id: &str, action: HintAction, target: &CardId, what: &str) -> Event {
    let mut event = w.event("harness", id, "payments", what);
    event.links.clear();
    event.hints = Some(Hints {
        action,
        card: Some(target.clone()),
        what: Some(what.into()),
        ..Default::default()
    });
    event
}

/// The cards file of a node after a change to it.
pub async fn edit_cards(
    w: &World,
    node: &NodeId,
    change: impl FnOnce(&mut CardsFile),
) -> FileChange {
    let main = main_branch(w).await;
    let tree = Tree::build(main.nodes.into_values()).unwrap();
    let path = cards_file(tree.top_of(node).unwrap(), node);
    let bytes = w.forge.read(&main.head, &path).await.unwrap();
    let mut file = CardsFile::parse(&bytes.unwrap_or_default()).unwrap();
    change(&mut file);
    FileChange {
        path,
        content: Some(file.to_bytes()),
    }
}

/// A person opens a pull request in the forge.
pub async fn open_by_hand(w: &World, name: &str, changes: Vec<FileChange>) -> String {
    let new = NewPr {
        branch: format!("by-hand/{name}"),
        base: w.forge.head().await.unwrap().unwrap(),
        title: name.into(),
        body: String::new(),
        message: name.into(),
        author: None,
        changes,
    };
    w.forge.open_pr(new).await.unwrap().id
}

/// A person merges a pull request in the forge.
pub async fn merge_by_hand(w: &World, pr: &str) {
    let pr = w.forge.get_pr(pr).await.unwrap();
    let merged = w.forge.merge(&pr, "Merged by hand").await.unwrap();
    assert!(matches!(merged, Merged::Done(_)), "{merged:?}");
}
