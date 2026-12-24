//! What a person does to the files of the tree in the forge, without the merge
//! bot. No card may get lost by that.

mod common;

use common::state::{assert_whole, main_branch, merge_by_hand, open_by_hand};
use common::{CANARY, NEWER, Setup, TIMEOUT, World, card_of, carded, node, seed};
use ygg_core::NodeId;
use ygg_core::card::CardStatus;
use ygg_core::ports::{Forge, Store};
use ygg_core::repo::{CardsFile, FileChange, node_bytes, parse_node};
use ygg_core::tree::node_dir;

const FILES: [&str; 2] = ["node.yaml", "cards.jsonl"];

fn nid(id: &str) -> NodeId {
    NodeId::parse(id).unwrap()
}

/// Everything about APIs is in one node below `engineering`.
async fn with_apis() -> World {
    let mut nodes = seed();
    let summary = "APIs, services, payment timeouts, gateways and deploys.";
    nodes.push(node("eng-apis", Some("engineering"), "APIs", summary));
    let w = World::with(Setup {
        nodes: Some(nodes),
        ..Default::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    assert_eq!(card_of(&w, "slack:t-1").await.node, nid("eng-apis"));
    w
}

/// The path of a file of `id`, in the folder of a top-level node.
fn path(top: &str, id: &str, file: &str) -> String {
    format!("{}/{file}", node_dir(&nid(top), &nid(id)))
}

async fn read(w: &World, path: &str) -> Vec<u8> {
    let head = w.forge.head().await.unwrap().unwrap();
    w.forge.read(&head, path).await.unwrap().unwrap()
}

/// `eng-apis` has its files in another folder now.
async fn moved(w: &World, from: &str, to: &str) -> Vec<FileChange> {
    let mut changes = Vec::new();
    for file in FILES {
        let content = read(w, &path(from, "eng-apis", file)).await;
        changes.push(FileChange {
            path: path(from, "eng-apis", file),
            content: None,
        });
        changes.push(FileChange {
            path: path(to, "eng-apis", file),
            content: Some(content),
        });
    }
    changes
}

async fn merge(w: &World, name: &str, changes: Vec<FileChange>) {
    let pr = open_by_hand(w, name, changes).await;
    merge_by_hand(w, &pr).await;
    w.settle().await;
}

/// The warnings of `health` about files in a wrong folder.
async fn warned(w: &World) -> String {
    let health = w.engine.health(&World::admin()).await.unwrap();
    let mut warnings = health.warnings.into_iter();
    let about_files = |w: &String| w.contains("in the wrong folder");
    warnings.find(about_files).unwrap_or_default()
}

/// Somebody believes that the folders are the tree, and moves one. The cards are
/// still on the main branch, only elsewhere.
#[tokio::test]
async fn a_folder_that_somebody_moves_keeps_its_cards() {
    // The new folder comes before the old one, or after it.
    for other in ["archive", "finance"] {
        let w = with_apis().await;
        let card = card_of(&w, "slack:t-1").await;
        merge(&w, "move", moved(&w, "engineering", other).await).await;
        assert_eq!(card_of(&w, "slack:t-1").await, card, "{other}");
        let l = w.engine.loaded();
        assert_eq!(
            l.tree.top_of(&nid("eng-apis")),
            Some(&nid("engineering")),
            "{other}: the parent counts, not the folder"
        );
        assert_eq!(w.notices.count("cards_removed"), 0, "{other}");

        // The admins hear about it once, and `health` says it all the time.
        assert_eq!(w.notices.count("misplaced_files"), 1, "{other}");
        w.engine.sync_all().await.unwrap();
        assert_eq!(w.notices.count("misplaced_files"), 1, "{other}");
        let warning = warned(&w).await;
        for file in FILES {
            let (is, right) = (
                path(other, "eng-apis", file),
                path("engineering", "eng-apis", file),
            );
            let line = format!("{is} (it belongs to {right})");
            assert!(warning.contains(&line), "{warning}");
        }

        // A new card goes where it belongs. Both files count.
        w.say("slack", "t-2", "payments", CANARY).await;
        w.settle().await;
        let new = card_of(&w, "slack:t-2").await;
        assert_eq!(new.node, nid("eng-apis"), "{other}");
        assert_eq!(card_of(&w, "slack:t-1").await, card, "{other}");
        assert_eq!(w.notices.count("cards_removed"), 0, "{other}");

        // A change of the old card waits, and says why.
        let admin = World::admin();
        let ask = w.engine.request_deletion(&admin, &card.content.id, "old");
        let why = ask.await.unwrap_err().to_string();
        assert!(why.contains("must first move files"), "{why}");
        w.clock.advance(chrono::Duration::minutes(5));
        w.say("slack", "t-3", "payments", NEWER).await;
        assert_eq!(w.cycle().await.0.failed, 1, "{other}");

        // Somebody puts everything back.
        let mut cards = CardsFile::default();
        for top in [other, "engineering"] {
            let file = read(&w, &path(top, "eng-apis", FILES[1])).await;
            for pointer in CardsFile::parse(&file).unwrap().iter() {
                cards.put(pointer.clone());
            }
        }
        let mut back = moved(&w, other, "engineering").await;
        back[3].content = Some(cards.to_bytes());
        merge(&w, "back", back).await;
        assert_eq!(card_of(&w, "slack:t-1").await, card, "{other}");
        assert_eq!(card_of(&w, "slack:t-2").await, new, "{other}");
        assert_eq!(warned(&w).await, "", "{other}");
        w.redeliver().await;
        w.settle().await;
        let newer = card_of(&w, "slack:t-3").await.content.id;
        let old = card_of(&w, "slack:t-1").await.pointer;
        assert_eq!(old.superseded_by, Some(newer), "{other}");
        assert_eq!(w.notices.count("misplaced_files"), 1, "{other}");
        assert_whole(&w).await;
    }
}

/// The right way to move a node to another top-level node by hand: the files
/// and the parent.
#[tokio::test]
async fn a_node_can_move_to_another_top_level_node_by_hand() {
    let w = with_apis().await;
    let card = card_of(&w, "slack:t-1").await;
    let mut changes = moved(&w, "engineering", "finance").await;
    let mut apis = parse_node(changes[1].content.as_ref().unwrap()).unwrap();
    apis.parent = Some(nid("finance"));
    changes[1].content = Some(node_bytes(&apis));
    merge(&w, "move", changes).await;
    assert_eq!(card_of(&w, "slack:t-1").await, card);
    let l = w.engine.loaded();
    assert_eq!(l.tree.top_of(&nid("eng-apis")), Some(&nid("finance")));
    assert_eq!(w.notices.count("misplaced_files"), 0);
    assert_eq!(w.notices.count("cards_removed"), 0);
    assert_eq!(warned(&w).await, "");
    assert_whole(&w).await;
}

/// Somebody copies a folder. The file that Yggdrasil writes is the one that
/// counts.
#[tokio::test]
async fn a_copy_of_a_folder_does_not_bring_old_things_back() {
    for other in ["archive", "finance"] {
        let w = with_apis().await;
        let old = card_of(&w, "slack:t-1").await.content.id;
        let mut copy = moved(&w, "engineering", other).await;
        copy.retain(|c| c.content.is_some());
        merge(&w, "copy", copy).await;
        assert_eq!(w.notices.count("misplaced_files"), 1, "{other}");

        w.say("slack", "t-2", "payments", NEWER).await;
        w.settle().await;
        for all in [false, true] {
            if all {
                w.engine.sync_all().await.unwrap();
            }
            let new = carded(&w, "slack:t-2").await.0;
            assert_ne!(new, [old.clone()], "{other}");
            let before = w.store.get_card(&old).await.unwrap().unwrap().pointer;
            assert_eq!(before.status, CardStatus::Superseded, "{other} {all}");
            assert_eq!(before.superseded_by.as_ref(), Some(&new[0]));
        }
        assert_eq!(w.notices.count("cards_removed"), 0, "{other}");
    }
}

/// Somebody copies a folder to make a new node, and forgets the id in the file.
#[tokio::test]
async fn a_copy_with_the_old_id_changes_nothing() {
    let w = with_apis().await;
    let before = main_branch(&w).await.nodes[&nid("eng-apis")].clone();
    let mut wrong = before.clone();
    wrong.title = "Partners".into();
    wrong.parent = Some(nid("finance"));
    let place = path("finance", "partners", FILES[0]);
    let copy = FileChange {
        path: place.clone(),
        content: Some(node_bytes(&wrong)),
    };
    merge(&w, "copy", vec![copy]).await;
    assert_eq!(
        w.engine.loaded().tree.get(&nid("eng-apis")),
        Some(&before),
        "the real one stays"
    );
    assert_eq!(w.notices.count("misplaced_files"), 1);
    let line = format!("{place} (there is no such node)");
    let warning = warned(&w).await;
    assert!(warning.contains(&line), "{warning}");
}
