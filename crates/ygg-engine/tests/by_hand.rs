//! What a person does to the files of the tree in the forge, without the merge
//! bot. No card may get lost by that.

mod common;

use common::state::{assert_whole, main_branch, merge_by_hand, open_by_hand};
use common::{
    CANARY, NEWER, ScriptedWriter, Setup, SlowWriter, TIMEOUT, World, ask, card_of, carded, lead,
    levels, node, seed, vote, with_leads,
};
use std::collections::BTreeSet;
use ygg_core::card::{CardRecord, CardStatus, Pointer};
use ygg_core::ports::{Forge, PrState, Store};
use ygg_core::repo::{CardsFile, FileChange, Op, node_bytes, parse_node};
use ygg_core::tree::{NodeMeta, node_dir};
use ygg_core::{CardId, NodeId};

const FILES: [&str; 2] = ["node.yaml", "cards.jsonl"];

fn nid(id: &str) -> NodeId {
    NodeId::parse(id).unwrap()
}

/// Everything about APIs is in one node below `engineering`.
async fn with_apis() -> World {
    apis(true, Setup::default()).await
}

/// The same. When the node is not `fixed`, upkeep can split and remove it.
async fn apis(fixed: bool, setup: Setup) -> World {
    named("eng-apis", fixed, setup).await
}

async fn named(id: &str, fixed: bool, setup: Setup) -> World {
    let mut nodes = setup.nodes.unwrap_or_else(seed);
    let summary = "APIs, services, payment timeouts, gateways and deploys.";
    let mut apis = node(id, Some("engineering"), "APIs", summary);
    apis.fixed = fixed;
    nodes.push(apis);
    let w = World::with(Setup {
        nodes: Some(nodes),
        ..setup
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    assert_eq!(card_of(&w, "slack:t-1").await.node, nid(id));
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

/// The files of this node, once more in the folder of another top-level node.
async fn copied(w: &World, id: &str, to: &str) -> Vec<FileChange> {
    let mut changes = Vec::new();
    for file in FILES {
        let content = read(w, &path("engineering", id, file)).await;
        changes.push(FileChange {
            path: path(to, id, file),
            content: Some(content),
        });
    }
    changes
}

fn put(path: &str, text: Vec<u8>) -> FileChange {
    FileChange {
        path: path.to_string(),
        content: Some(text),
    }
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

/// The cards of a node cannot change while its files are in a wrong folder.
/// That is a problem of the events about these cards, and of no others.
#[tokio::test]
async fn an_event_that_must_wait_does_not_stop_the_others_of_its_team() {
    let writer = SlowWriter::new(0);
    let setup = Setup {
        writer: Some(writer.clone()),
        ..Setup::default()
    };
    let w = apis(true, setup).await;
    merge(&w, "move", moved(&w, "engineering", "archive").await).await;
    let others = [
        CANARY,
        "We decided to rotate the service certificates every quarter.",
        "We decided to keep the outage log in the incident channel.",
        "We decided to run the nightly database backup on two servers.",
        "We decided to write all infrastructure code in modules.",
    ];
    for (i, text) in others.iter().enumerate() {
        w.say("slack", &format!("o-{i}"), "payments", text).await;
        if i == 2 {
            w.clock.advance(chrono::Duration::minutes(5));
            w.say("slack", "t-3", "payments", NEWER).await;
        }
    }
    let waits = async || w.store.get_source("slack:t-3").await.unwrap().is_none();
    for _ in 0..12 {
        w.cycle().await;
        w.redeliver().await;
    }
    for i in 0..others.len() {
        let card = card_of(&w, &format!("slack:o-{i}")).await;
        assert_eq!(card.pointer.status, CardStatus::Active, "{i}");
    }
    assert!(waits().await);
    // The models do not read it in every pass.
    let reads = || {
        let extracts = writer.extracts.lock().unwrap();
        extracts.iter().filter(|key| *key == "slack:t-3").count()
    };
    let before = reads();
    for _ in 0..18 {
        w.cycle().await;
        w.redeliver().await;
    }
    assert!(reads() - before <= 3, "{} more", reads() - before);
    assert!(waits().await);
    assert_eq!(w.store.list_holds().await.unwrap(), []);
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

/// Two changes fit the main branch, but not each other: one takes a node away,
/// the other one adds a node to it. Git sees no conflict, and a person merges
/// both in the forge.
#[tokio::test]
async fn a_node_that_lost_its_parent_does_not_stop_the_rest() {
    let mut w = with_apis().await;
    let about = "Hiring: interviews, offers and the first week.";
    let hiring = node("people-hiring", Some("people"), "Hiring", about);
    let file = path("people", "people-hiring", FILES[0]);
    let new = open_by_hand(&w, "hiring", vec![put(&file, node_bytes(&hiring))]).await;
    let parent = FileChange {
        path: path("people", "people", FILES[0]),
        content: None,
    };
    let gone = open_by_hand(&w, "no-people", vec![parent]).await;
    merge_by_hand(&w, &gone).await;
    merge_by_hand(&w, &new).await;
    w.settle().await;

    // It counts as a top-level node, also in a process that starts now.
    for restarted in [false, true] {
        let l = w.engine.loaded();
        let lost = [(hiring.id.clone(), nid("people"))].into();
        assert_eq!(l.lost, lost, "{restarted}");
        assert_eq!(l.tree.top_of(&hiring.id), Some(&hiring.id), "{restarted}");
        assert!(l.tree.get(&nid("people")).is_none(), "{restarted}");
        let health = w.engine.health(&World::admin()).await.unwrap();
        let said = |text: &str| health.warnings.iter().any(|w| w.contains(text));
        assert!(said(
            "not exist, or in one of their own nodes: people-hiring (in people)"
        ));
        let right = path("people-hiring", "people-hiring", FILES[0]);
        assert!(said(&format!("{file} (it belongs to {right})")));
        if !restarted {
            w.restart(w.store.clone()).await;
        }
    }
    assert_eq!(w.notices.count("misplaced_files"), 1);

    // The work goes on, also in this node.
    w.say("slack", "t-2", "payments", NEWER).await;
    let offer = "We decided to send a job offer within two days after the last interview.";
    w.say("slack", "t-4", "people-ops", offer).await;
    w.settle().await;
    let old = card_of(&w, "slack:t-1").await.pointer;
    let newer = card_of(&w, "slack:t-2").await.content.id;
    assert_eq!(old.superseded_by, Some(newer));
    let card = card_of(&w, "slack:t-4").await;
    assert_eq!(card.node, hiring.id);

    // A person repairs it: the node gets another parent.
    let other = NodeMeta {
        parent: Some(nid("finance")),
        ..hiring.clone()
    };
    let cards = path("people-hiring", "people-hiring", FILES[1]);
    let changes = vec![
        put(
            &path("finance", "people-hiring", FILES[0]),
            node_bytes(&other),
        ),
        put(
            &path("finance", "people-hiring", FILES[1]),
            read(&w, &cards).await,
        ),
        FileChange {
            path: file,
            content: None,
        },
        FileChange {
            path: cards,
            content: None,
        },
    ];
    merge(&w, "repair", changes).await;
    let l = w.engine.loaded();
    assert!(l.lost.is_empty());
    assert_eq!(l.tree.top_of(&hiring.id), Some(&nid("finance")));
    assert_eq!(card_of(&w, "slack:t-4").await, card);
    assert_eq!(warned(&w).await, "");
    assert_whole(&w).await;
}

/// A node without its parent counts as a top-level node. But its cards are still
/// cards of the branch that it was in.
#[tokio::test]
async fn the_rules_of_a_branch_count_for_a_node_that_lost_its_parent() {
    let (auditor, script) = ScriptedWriter::new("test/auditor");
    script.unverifiable.lock().unwrap().push("canary".into());
    let rule = "rules:\n  - { if: 'branch == \"engineering\"', then: L2 }\n";
    let levels = ygg_core::policy::default_file("levels").unwrap();
    let setup = Setup {
        auditor: Some(auditor),
        ..Setup::default()
    }
    .settings("audit: { sample_rate: 1.0, penalty_days: 14 }\n")
    .levels(&levels.replacen("rules:\n", rule, 1));
    let w = apis(true, setup).await;
    let level = async |key: &str| {
        let pr = carded(&w, key).await.1.unwrap();
        w.store.get_pr(&pr).await.unwrap().unwrap().level
    };
    assert_eq!(level("slack:t-1").await, "L2");

    let parent = path("engineering", "engineering", FILES[0]);
    let gone = FileChange {
        path: parent,
        content: None,
    };
    merge(&w, "gone", vec![gone]).await;
    assert!(w.engine.loaded().lost.contains_key(&nid("eng-apis")));
    w.say("slack", "t-2", "payments", CANARY).await;
    w.settle().await;
    assert_eq!(card_of(&w, "slack:t-2").await.node, nid("eng-apis"));
    assert_eq!(level("slack:t-2").await, "L2");

    // The auditor did not agree with this card. The branch is still under the
    // stricter level when the node has its parent again.
    for branch in ["eng-apis", "engineering"] {
        let strict = w.store.kv_get("strict", branch).await.unwrap();
        assert!(strict.is_some(), "{branch}");
    }
    let quarter = "We decided to rotate the API certificates every quarter.";
    w.say("slack", "t-4", "payments", quarter).await;
    w.settle().await;
    assert_eq!(level("slack:t-4").await, "L3");
}

/// Somebody takes a node away after the deletion of a card, and brings it back
/// with its old text. Until then, the node below it has no parent.
#[tokio::test]
async fn a_node_that_comes_back_does_not_tell_about_a_deleted_card() {
    let ids = ["eng-apis-live", "eng-apis"].map(nid);
    let mut nodes = seed();
    for (id, parent) in [("eng-apis", "engineering"), ("eng-apis-live", "eng-apis")] {
        let summary = "APIs, services, payment timeouts, gateways and deploys.";
        let mut n = node(id, Some(parent), "APIs", summary);
        n.fixed = false;
        nodes.push(n);
    }
    let w = World::with(Setup {
        nodes: Some(nodes),
        writer: Some(SlowWriter::new(0)),
        ..Setup::default().settings("tree: { min_children: 1 }\n")
    })
    .await;
    let summaries = || {
        let l = w.engine.loaded();
        ids.clone()
            .map(|id| l.tree.get(&id).unwrap().summary.clone())
    };
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.settle().await;
    for _ in 0..2 {
        // Something changes below, so upkeep writes the summaries again.
        for id in &ids {
            let count = serde_json::json!(9);
            w.store.kv_put("dirty", id.as_str(), count).await.unwrap();
        }
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
    }
    let before = summaries();
    assert!(before.iter().all(|s| s.contains("canary")), "{before:?}");

    let card = card_of(&w, "slack:t-2").await.content.id;
    let admin = World::admin();
    let ask = w.engine.request_deletion(&admin, &card, "wrong");
    ask.await.unwrap();
    w.settle().await;
    let file = path("engineering", "eng-apis", FILES[0]);
    let old = read(&w, &file).await;
    let gone = FileChange {
        path: file.clone(),
        content: None,
    };
    merge(&w, "gone", vec![gone]).await;
    assert!(w.engine.loaded().lost.contains_key(&ids[0]));
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    merge(&w, "back", vec![put(&file, old)]).await;
    assert_eq!(summaries(), before);

    // One pass is enough for both.
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let after = summaries();
    assert!(after.iter().all(|s| s.contains("timeout")), "{after:?}");
    assert!(after.iter().all(|s| !s.contains("canary")), "{after:?}");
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

        // The node gets another title, and the copy still has the old one. A
        // new title in the copy does nothing.
        for (top, title) in [("engineering", "Interfaces"), (other, "Outdated")] {
            let file = path(top, "eng-apis", FILES[0]);
            let mut apis = parse_node(&read(&w, &file).await).unwrap();
            assert_eq!(apis.title, "APIs", "{top}");
            apis.title = title.into();
            merge(&w, title, vec![put(&file, node_bytes(&apis))]).await;
            for all in [false, true] {
                if all {
                    w.engine.sync_all().await.unwrap();
                }
                let l = w.engine.loaded();
                let apis = l.tree.get(&nid("eng-apis")).unwrap();
                assert_eq!(apis.title, "Interfaces", "{top} {other} {all}");
            }
        }
    }
}

/// Somebody copies a folder while upkeep splits the node. After that only the
/// copy names its cards at the old place.
#[tokio::test]
async fn a_copy_of_a_folder_takes_no_cards_back() {
    // New nodes have ids like `n-1a2b`. One comes before them, one after them.
    for id in ["eng-apis", "web-apis"] {
        let setup = Setup::default().settings("tree: { max_children: 4, min_children: 1 }");
        let w = named(id, false, setup).await;
        let topics = [
            "We decided to deploy the API gateway service with canary releases.",
            "We decided to rotate the API service certificates every quarter.",
            "We decided to run the API backup service on two servers.",
        ];
        for (i, text) in topics.iter().enumerate() {
            w.say("slack", &format!("o-{i}"), "payments", text).await;
        }
        w.settle().await;
        let copy = copied(&w, id, "finance").await;
        let paths: Vec<String> = copy.iter().map(|c| c.path.clone()).collect();
        w.clock.advance(chrono::Duration::minutes(5));
        w.say("slack", "t-2", "payments", NEWER).await;
        w.settle().await;
        let cards = async || {
            let mut cards = common::state::all_cards(&w).await;
            cards.sort_by(|a, b| a.content.id.cmp(&b.content.id));
            cards
        };
        let before = cards().await;
        assert_eq!(before.len(), 5);
        assert!(before.iter().all(|c| c.node == nid(id)), "{id}");

        // The node gets child nodes. Its own cards file goes.
        let made = w.engine.run_upkeep().await.unwrap().prs;
        assert_eq!(made.len(), 1, "{id}");
        merge(&w, "copy", copy).await;
        w.settle().await;
        w.engine.sync_all().await.unwrap();
        let split = cards().await;
        let pointers = |cards: &[CardRecord]| -> Vec<Pointer> {
            cards.iter().map(|c| c.pointer.clone()).collect()
        };
        assert_eq!(pointers(&split), pointers(&before), "{id}");
        assert!(split.iter().all(|c| c.node != nid(id)), "{id}");

        // An admin deletes the copy, as `health` asks for.
        assert_ne!(warned(&w).await, "", "{id}");
        let delete = paths.into_iter().map(|path| FileChange {
            path,
            content: None,
        });
        merge(&w, "delete", delete.collect()).await;
        assert_eq!(warned(&w).await, "", "{id}");
        assert_eq!(cards().await, split, "{id}");
        assert_eq!(w.notices.count("cards_removed"), 0, "{id}");
        assert_whole(&w).await;
    }
}

/// The files of one node are in a wrong folder. Upkeep leaves this node alone
/// and does the rest.
#[tokio::test]
async fn upkeep_leaves_a_node_with_misplaced_files_alone() {
    // The whole folder, or only the cards.
    for files in [&FILES[..], &FILES[1..]] {
        let mut nodes = seed();
        let summary = "The incident channel and the log.";
        nodes.push(node("eng-ops", Some("engineering"), "Operations", summary));
        nodes[3].fixed = false;
        let setup = Setup {
            nodes: Some(nodes),
            ..Setup::default()
        };
        let setup = setup.settings("tree: { min_children: 2 }");
        let w = apis(false, setup).await;
        let topics = [
            "We decided to deploy the API gateway service twice.",
            "We decided to deploy the API backup service twice.",
            "We decided to keep the incident log in the incident channel.",
            "We decided to read the incident channel every morning.",
        ];
        for (i, text) in topics.iter().enumerate() {
            w.say("slack", &format!("o-{i}"), "payments", text).await;
        }
        w.settle().await;
        assert_eq!(card_of(&w, "slack:o-3").await.node, nid("eng-ops"));
        let mut move_it = moved(&w, "engineering", "archive").await;
        move_it.retain(|c| files.iter().any(|f| c.path.ends_with(f)));
        merge(&w, "move", move_it).await;
        // A new card is in the right place.
        let text = "We decided to watch the API payment services at night.";
        w.say("slack", "t-2", "payments", text).await;
        w.settle().await;
        assert_eq!(card_of(&w, "slack:t-2").await.node, nid("eng-apis"));
        // Many things changed in another node.
        let count = serde_json::json!(9);
        for node in ["eng-apis", "eng-ops"] {
            w.store.kv_put("dirty", node, count.clone()).await.unwrap();
        }
        for _ in 0..3 {
            let made = w.engine.run_upkeep().await.unwrap().prs;
            for pr in &made {
                let ops = w.store.get_pr(pr).await.unwrap().unwrap().ops;
                let about = serde_json::json!(ops).to_string();
                assert!(!about.contains("eng-apis"), "{about}");
            }
            w.settle().await;
            w.clock.advance(chrono::Duration::hours(1));
        }
        let l = w.engine.loaded();
        assert!(l.tree.get(&nid("eng-apis")).is_some());
        let other = l.tree.get(&nid("eng-ops")).unwrap();
        assert_ne!(other.summary, summary, "the rest of the work goes on");
        assert_eq!(w.notices.count("cards_removed"), 0);
        assert_whole(&w).await;
    }
}

/// A new card waits for people. Meanwhile its node gets child nodes, and then
/// somebody merges the card in the forge. Git sees no conflict. But whoever
/// walks down the tree does not come to it there.
async fn a_card_above_the_leaves(setup: Setup) -> (World, CardId) {
    let w = World::with(setup).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let (cards, pr) = carded(&w, "slack:t-1").await;
    let web = "Pages, browsers, styles and pictures.";
    let apis = "APIs, services, payment timeouts, gateways and deploys.";
    let below = nid("engineering");
    let put = vec![
        node("eng-web", Some(below.as_str()), "Web", web),
        node("eng-apis", Some(below.as_str()), "APIs", apis),
    ];
    let admin = World::admin();
    let more = w.engine.propose_nodes(&admin, put, vec![], "more room");
    merge_by_hand(&w, &more.await.unwrap()).await;
    // The next pass of the merge bot would build this one again.
    merge_by_hand(&w, &pr.unwrap()).await;
    w.settle().await;
    assert_eq!(card_of(&w, "slack:t-1").await.node, below);
    (w, cards[0].clone())
}

#[tokio::test]
async fn upkeep_moves_a_card_out_of_a_node_with_child_nodes() {
    let (w, id) = a_card_above_the_leaves(with_leads()).await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let card = w.store.get_card(&id).await.unwrap().unwrap();
    assert_eq!(card.node, nid("eng-apis"));
    assert_whole(&w).await;
}

/// When people want to keep it there, upkeep does not ask them each hour.
#[tokio::test]
async fn people_can_keep_a_card_in_a_node_with_child_nodes() {
    let people = "approve: [ai:main, human:leads]";
    let setup = Setup::default().levels(&levels(&[("L0", people), ("L1", people)]));
    let (w, id) = a_card_above_the_leaves(setup).await;
    let prs = w.engine.run_upkeep().await.unwrap().prs;
    assert_eq!(prs.len(), 1);
    w.engine.run_review().await.unwrap();
    let lead = lead();
    let no = w.engine.approve_change(&lead, &prs[0], false, "keep it");
    no.await.unwrap();
    w.settle().await;
    for _ in 0..3 {
        w.clock.advance(chrono::Duration::hours(30));
        assert_eq!(w.engine.run_upkeep().await.unwrap().prs, [""; 0]);
    }
    assert_eq!(line_of(&w, &id).await.0, nid("engineering"));
    assert_whole(&w).await;
}

/// What comes in before the upkeep does not fail at that place.
#[tokio::test]
async fn a_change_takes_a_card_out_of_a_node_with_child_nodes() {
    let (w, old) = a_card_above_the_leaves(with_leads()).await;
    w.say("slack", "t-2", "payments", NEWER).await;
    w.settle().await;
    let (cards, pr) = carded(&w, "slack:t-2").await;
    let record = w.store.get_pr(&pr.unwrap()).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Merged, "{record:#?}");
    for id in [&old, &cards[0]] {
        let card = w.store.get_card(id).await.unwrap().unwrap();
        assert_eq!(card.node, nid("eng-apis"), "{}", card.content.what);
    }
    assert_whole(&w).await;
}

/// Where the line of this card is on the main branch, and what it says.
async fn line_of(w: &World, id: &CardId) -> (NodeId, Pointer) {
    let mut cards = main_branch(w).await.cards.into_iter();
    cards.find(|(_, p)| p.id == *id).unwrap()
}

/// Everything about APIs, and a text for this node.
const APIS: [&str; 3] = [
    "eng-apis",
    "APIs, services, payment timeouts, gateways and deploys.",
    TIMEOUT,
];

/// A new card waits for people. Meanwhile its empty node is removed, and then somebody
/// merges both in the forge. Git sees no conflict. But the node of the card is gone.
async fn a_card_without_its_node(setup: Setup) -> (World, CardId) {
    let (w, mut cards) = cards_without_nodes(setup, &[APIS]).await;
    (w, cards.remove(0))
}

/// The same for each of these: the node, its summary, and the text for it.
async fn cards_without_nodes(setup: Setup, all: &[[&str; 3]]) -> (World, Vec<CardId>) {
    let mut nodes = setup.nodes.unwrap_or_else(seed);
    let below = Some("engineering");
    nodes.extend(all.iter().map(|[id, about, _]| node(id, below, id, about)));
    let nodes = Some(nodes);
    let w = World::with(Setup { nodes, ..setup }).await;
    for (i, [.., text]) in all.iter().enumerate() {
        w.say("slack", &format!("t-{}", i + 1), "payments", text)
            .await;
    }
    w.settle().await;
    let mut waiting = Vec::new();
    for i in 1..=all.len() {
        waiting.push(carded(&w, &format!("slack:t-{i}")).await);
    }
    let (admin, gone) = (World::admin(), all.iter().map(|[id, ..]| nid(id)));
    let gone: Vec<NodeId> = gone.collect();
    let remove = w
        .engine
        .propose_nodes(&admin, vec![], gone.clone(), "empty");
    merge_by_hand(&w, &remove.await.unwrap()).await;
    // The next pass of the merge bot would build these again.
    let prs: BTreeSet<String> = waiting.iter().flat_map(|(_, pr)| pr.clone()).collect();
    for pr in &prs {
        merge_by_hand(&w, pr).await;
    }
    w.settle().await;
    let mut cards = Vec::new();
    for ((mut card, _), node) in waiting.into_iter().zip(&gone) {
        assert_eq!(line_of(&w, &card[0]).await.0, *node);
        assert!(w.engine.loaded().tree.get(node).is_none());
        cards.push(card.remove(0));
    }
    (w, cards)
}

/// What `health` says about nodes that are gone while they still have cards.
async fn gone(w: &World) -> Option<String> {
    let health = w.engine.health(&World::admin()).await.unwrap();
    let mut warnings = health.warnings.into_iter();
    warnings.find(|w| w.contains("gone from the main branch"))
}

#[tokio::test]
async fn a_node_comes_back_when_it_still_has_a_card() {
    let (w, id) = a_card_without_its_node(with_leads()).await;
    // People find the card. Nobody has to do something, so nobody is told.
    let found = w.engine.get_card(&lead(), &id).await.unwrap();
    assert!(found.what.contains("timeout"), "{}", found.what);
    assert_eq!(w.notices.count("misplaced_files"), 0);
    assert_eq!(warned(&w).await, "");
    let says = gone(&w).await.unwrap();
    assert!(says.contains(": eng-apis (in engineering)."), "{says}");

    // A change of the card waits, and says why.
    let admin = World::admin();
    let ask = w.engine.request_deletion(&admin, &id, "old").await;
    let why = ask.unwrap_err();
    assert!(why.is_retryable());
    assert!(why.to_string().contains("Upkeep brings it back"), "{why}");
    w.clock.advance(chrono::Duration::minutes(5));
    w.say("slack", "t-2", "payments", NEWER).await;
    assert_eq!(w.cycle().await.0.failed, 1);

    let prs = w.engine.run_upkeep().await.unwrap().prs;
    assert_eq!(prs.len(), 1);
    w.settle().await;
    let l = w.engine.loaded();
    let back = l.tree.get(&nid("eng-apis")).unwrap();
    assert_eq!(back.parent, Some(nid("engineering")));
    assert!(back.summary.contains("timeout"), "{back:?}");
    assert_eq!(gone(&w).await, None);
    w.redeliver().await;
    w.settle().await;
    let new = card_of(&w, "slack:t-2").await;
    assert_eq!(new.pointer.supersedes, [id]);
    assert_eq!(new.node, nid("eng-apis"));
    assert_whole(&w).await;
}

/// A person takes a top-level node away, and it still has a card. Only people decide about these
/// nodes. So upkeep does not bring it back, and the admins hear that its card waits.
#[tokio::test]
async fn a_top_level_node_comes_back_only_by_hand() {
    let w = World::new().await;
    let text = "We agreed to pay vendor invoices within 30 days.";
    w.say("slack", "t-1", "payments", text).await;
    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(card.node, nid("finance"));
    let path = path("finance", "finance", FILES[0]);
    let before = put(&path, read(&w, &path).await);
    let content = None;
    merge(&w, "gone", vec![FileChange { path, content }]).await;
    assert_eq!(gone(&w).await, None);
    assert_eq!(w.notices.count("misplaced_files"), 1);
    assert!(warned(&w).await.contains("finance"));
    assert_eq!(w.engine.run_upkeep().await.unwrap().prs, [""; 0]);
    merge(&w, "back", vec![before]).await;
    assert_eq!(warned(&w).await, "");
    assert_eq!(card_of(&w, "slack:t-1").await, card);
    assert_whole(&w).await;
}

/// The people do not want the node back. Upkeep does not ask them each hour. So they move the
/// card to another node by hand.
#[tokio::test]
async fn people_can_refuse_that_a_node_comes_back() {
    let people = "approve: [ai:main, human:leads]";
    let setup = Setup::default().levels(&levels(&[("L0", people), ("L1", people)]));
    let (w, id) = a_card_without_its_node(setup).await;
    let prs = w.engine.run_upkeep().await.unwrap().prs;
    assert_eq!(prs.len(), 1);
    w.engine.run_review().await.unwrap();
    let lead = lead();
    let no = w
        .engine
        .approve_change(&lead, &prs[0], false, "not this one");
    no.await.unwrap();
    w.settle().await;
    for _ in 0..3 {
        w.clock.advance(chrono::Duration::hours(30));
        assert_eq!(w.engine.run_upkeep().await.unwrap().prs, [""; 0]);
    }
    assert!(gone(&w).await.is_some());
    let (node, line) = line_of(&w, &id).await;
    assert_eq!(node, nid("eng-apis"));

    let mut file = CardsFile::default();
    file.put(line);
    let old = FileChange {
        path: path("engineering", "eng-apis", FILES[1]),
        content: None,
    };
    let new = path("engineering", "engineering", FILES[1]);
    merge(&w, "move", vec![old, put(&new, file.to_bytes())]).await;
    assert_eq!(gone(&w).await, None);
    let card = w.store.get_card(&id).await.unwrap().unwrap();
    assert_eq!(card.node, nid("engineering"));
    assert_whole(&w).await;
}

/// The node above it has cards of its own by now. They go along, and the text of the
/// node that comes back tells about them too.
#[tokio::test]
async fn cards_go_along_with_a_node_that_comes_back() {
    let (w, id) = a_card_without_its_node(with_leads()).await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    let (other, pr) = carded(&w, "google-meet:rec-1").await;
    vote(&w, &pr.unwrap()).await;
    w.settle().await;
    assert_eq!(line_of(&w, &other[0]).await.0, nid("engineering"));

    let prs = w.engine.run_upkeep().await.unwrap().prs;
    w.settle().await;
    let record = w.store.get_pr(&prs[0]).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Merged);
    for card in [&id, &other[0]] {
        assert_eq!(line_of(&w, card).await.0, nid("eng-apis"));
        let tells = format!("tells:{card}");
        assert!(record.flags.contains(&tells), "{:?}", record.flags);
    }
    let l = w.engine.loaded();
    let text = &l.tree.get(&nid("eng-apis")).unwrap().summary;
    for word in ["timeout", "canary"] {
        assert!(text.contains(word), "{text}");
    }
    assert_whole(&w).await;
}

/// Two nodes below the same leaf are gone. Its cards go along with the first one that
/// comes back, so only the text of that one may tell about them.
#[tokio::test]
async fn cards_go_along_with_one_node_only() {
    let log = "We decided to keep the incident log in the incident channel.";
    let ops = ["eng-ops", "The incident channel and the log.", log];
    let (w, _) = cards_without_nodes(with_leads(), &[APIS, ops]).await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    let (other, pr) = carded(&w, "google-meet:rec-1").await;
    vote(&w, &pr.unwrap()).await;
    w.settle().await;
    assert_eq!(line_of(&w, &other[0]).await.0, nid("engineering"));

    let mut back = Vec::new();
    for _ in 0..2 {
        let prs = w.engine.run_upkeep().await.unwrap().prs;
        w.settle().await;
        let record = w.store.get_pr(&prs[0]).await.unwrap().unwrap();
        let new = record.ops.iter().filter_map(|op| match op {
            Op::PutNode { node } => Some(node.id.clone()),
            _ => None,
        });
        let new: Vec<NodeId> = new.collect();
        assert_eq!(new.len(), 1, "{:#?}", record.ops);
        for card in record.flags.iter().filter_map(|f| f.strip_prefix("tells:")) {
            let card = CardId::parse(card).unwrap();
            assert_eq!(line_of(&w, &card).await.0, new[0]);
        }
        back.extend(new);
    }
    assert_eq!(back, [nid("eng-apis"), nid("eng-ops")]);
    assert_eq!(gone(&w).await, None);
    assert_whole(&w).await;
}

/// Such a card can be hidden and deleted like all others.
#[tokio::test]
async fn a_card_in_a_node_with_child_nodes_can_go() {
    for way in ["hidden", "deleted", "off the record"] {
        let (w, id) = a_card_above_the_leaves(with_leads()).await;
        let hash = line_of(&w, &id).await.1.hash;
        let admin = World::admin();
        match way {
            "hidden" => drop(w.engine.quarantine(&admin, &id, "wrong").await.unwrap()),
            "deleted" => drop(w.engine.request_deletion(&admin, &id, "old").await.unwrap()),
            _ => drop(ask(&w, "emp-1", "slack:t-1").await.unwrap()),
        }
        w.settle().await;
        let (node, line) = line_of(&w, &id).await;
        assert_eq!(node, nid("eng-apis"), "{way}");
        assert_eq!(line.deleted, way != "hidden", "{way}");
        let text = w.store.get_version(&hash).await.unwrap();
        assert_eq!(text.is_some(), way == "hidden", "{way}");
        assert_whole(&w).await;
    }
}

/// People said yes to a deletion, and then something else merged first. They
/// need not say it again, also when the card moves with it.
#[tokio::test]
async fn a_yes_to_a_deletion_counts_when_the_card_moves_with_it() {
    let people = "approve: [ai:main, human:leads]";
    let setup = Setup::default().levels(&levels(&[("L0", people), ("L1", people)]));
    let (w, id) = a_card_above_the_leaves(setup).await;
    let admin = World::admin();
    let ask = w.engine.request_deletion(&admin, &id, "old").await;
    let ask = ask.unwrap();
    w.engine.run_review().await.unwrap();
    vote(&w, &ask).await;
    let summary = "Money, invoices and taxes.";
    let other = node("finance", None, "Finance", summary);
    let place = path("finance", "finance", FILES[0]);
    let change = vec![put(&place, node_bytes(&other))];
    merge_by_hand(&w, &open_by_hand(&w, "other", change).await).await;
    w.settle().await;
    let record = w.store.get_pr(&ask).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Closed, "it goes on in another one");
    assert!(line_of(&w, &id).await.1.deleted);
    assert_whole(&w).await;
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

/// The error says which file it is, and the store keeps everything.
#[tokio::test]
async fn a_broken_file_on_the_main_branch_changes_nothing() {
    let w = with_apis().await;
    let card = card_of(&w, "slack:t-1").await;
    let cards = path("engineering", "eng-apis", "cards.jsonl");
    let node = path("engineering", "eng-apis", "node.yaml");
    let good = String::from_utf8(read(&w, &cards).await).unwrap();
    let id = card.pointer.id.as_str();
    let bad_id = good.replace(id, "Our timeout");
    for (i, (file, text)) in [
        (&cards, bad_id),
        (&cards, "<<<<<<< ours\n".to_string() + &good),
        (&node, "title: [".into()),
    ]
    .into_iter()
    .enumerate()
    {
        let before = read(&w, file).await;
        let change = put(file, text.into_bytes());
        let pr = open_by_hand(&w, &format!("broken-{i}"), vec![change]).await;
        merge_by_hand(&w, &pr).await;
        let failed = w.engine.sync().await.unwrap_err().to_string();
        assert!(failed.contains(file.as_str()), "{failed}");
        assert_eq!(card_of(&w, "slack:t-1").await, card);
        // The person puts the file back.
        let change = put(file, before);
        let pr = open_by_hand(&w, &format!("repaired-{i}"), vec![change]).await;
        merge_by_hand(&w, &pr).await;
        w.engine.sync().await.unwrap();
    }
    w.settle().await;
    assert_eq!(card_of(&w, "slack:t-1").await.pointer, card.pointer);
    assert_whole(&w).await;
}

/// A link has no text of its own. Read as an empty file, it would take all
/// cards of the node out of the store.
#[tokio::test]
async fn a_link_on_the_main_branch_takes_no_card_out() {
    let w = with_apis().await;
    let cards = path("engineering", "eng-apis", "cards.jsonl");
    let before = w.forge.head().await.unwrap().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .arg("--git-dir")
            .arg(w.forge.git_dir())
            .args(["-c", "user.name=A Person"])
            .args(["-c", "user.email=person@example.com"])
            .args(args)
            .env("GIT_INDEX_FILE", dir.path().join("index"))
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    let files = w.forge.list(&before).await.unwrap();
    let id = files.into_iter().find(|f| f.0 == cards).unwrap().1;
    git(&["read-tree", &before]);
    git(&[
        "update-index",
        "--cacheinfo",
        &format!("120000,{id},{cards}"),
    ]);
    let tree = git(&["write-tree"]);
    let link = git(&["commit-tree", &tree, "-p", &before, "-m", "a link"]);
    git(&["update-ref", "refs/heads/main", &link]);

    let failed = w.engine.sync().await.unwrap_err().to_string();
    assert!(failed.contains(&cards), "{failed}");
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(card.node, nid("eng-apis"));

    // The person puts the file back.
    let tree = git(&["rev-parse", &format!("{before}^{{tree}}")]);
    let back = git(&["commit-tree", &tree, "-p", &link, "-m", "a file again"]);
    git(&["update-ref", "refs/heads/main", &back]);
    w.engine.sync().await.unwrap();
    assert_eq!(card_of(&w, "slack:t-1").await.pointer, card.pointer);
    assert_whole(&w).await;
}
