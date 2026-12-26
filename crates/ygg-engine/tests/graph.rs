//! How the cards fit together: which one replaces another one, which ones
//! disagree, and what stays true when the tree, the main branch or a
//! quarantine changes in the meantime.

mod common;

use chrono::Duration;
use common::state::*;
use common::*;
use futures::FutureExt as _;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use ygg_core::CardId;
use ygg_core::card::CardStatus;
use ygg_core::event::HintAction;
use ygg_core::ids::NodeId;
use ygg_core::ports::{Forge as _, PrKind, PrState, Relation, SourceOutcome, Store};
use ygg_core::repo::Op;
use ygg_engine::{Actor, FindOptions};

const TOPICS: &[&str] = &[
    "We decided to deploy the API gateway service with canary releases.",
    "We decided to rotate the service certificates every quarter.",
    "We decided to keep the outage log in the incident channel.",
    "We decided to run the nightly database backup on two servers.",
    "We decided to write all infrastructure code in modules.",
];
/// Another team says something else on the same topic, and does not know it.
const OTHER_TEAM: &str = "We decided the payment API timeout is 60s.";

fn timeout(value: &str) -> String {
    format!("We decided to set the payment API timeout to {value}.")
}

fn changed(value: &str) -> String {
    format!("We decided to change the payment API timeout to {value}.")
}

/// What readers get for a question on the timeout: the values, best hit first.
async fn answers(w: &World) -> Vec<String> {
    find(w, "payment API timeout").await
}

/// The last word of each hit, best hit first.
async fn find(w: &World, question: &str) -> Vec<String> {
    let options = FindOptions::default();
    let found = w.engine.find(&reader(), question, &options).await.unwrap();
    let what = found.results.iter().map(|f| f.what.trim_end_matches('.'));
    what.filter_map(|w| w.rsplit(' ').next().map(String::from))
        .collect()
}

async fn id_of(w: &World, key: &str) -> CardId {
    card_of(w, key).await.content.id
}

async fn status_of(w: &World, key: &str) -> CardStatus {
    card_of(w, key).await.pointer.status
}

/// Say it, and let the change merge.
async fn decide(w: &World, id: &str, team: &str, text: &str) -> CardId {
    let key = w.say("slack", id, team, text).await;
    w.settle().await;
    id_of(w, &key).await
}

async fn off_the_record(w: &World, id: &str) {
    let person = Actor::member("emp-1");
    w.engine.off_the_record(&person, "slack", id).await.unwrap();
    w.settle().await;
}

async fn delete(w: &World, card: &CardId) {
    let admin = World::admin();
    w.engine
        .request_deletion(&admin, card, "privacy")
        .await
        .unwrap();
    w.settle().await;
}

/// Run upkeep for some days.
async fn days_of_upkeep(w: &World, days: usize) {
    for _ in 0..days {
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
        w.clock.advance(Duration::hours(24));
    }
}

// ---- one decision after the other

#[tokio::test]
async fn decisions_in_one_batch_replace_each_other_in_order() {
    let w = World::new().await;
    for (i, value) in ["10s", "15s", "20s"].iter().enumerate() {
        w.say("slack", &format!("t-{i}"), "payments", &timeout(value))
            .await;
    }
    w.settle().await;
    let mut ids = Vec::new();
    for i in 0..3 {
        ids.push(id_of(&w, &format!("slack:t-{i}")).await);
    }
    for (old, new) in [(0, 1), (1, 2)] {
        assert_eq!(
            on_main(&w, &ids[old]).await.pointer.superseded_by.as_ref(),
            Some(&ids[new])
        );
    }
    assert_eq!(answers(&w).await, ["20s"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn the_first_value_counts_again_when_it_is_decided_again() {
    let w = World::new().await;
    w.say("slack", "t-0", "payments", &timeout("10s")).await;
    w.say("slack", "t-1", "payments", &timeout("15s")).await;
    let again = "We changed our mind and agreed to set the payment API timeout to 10s.";
    w.say("slack", "t-2", "payments", again).await;
    w.settle().await;
    assert_eq!(answers(&w).await, ["10s"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn the_same_words_after_a_change_are_a_new_decision() {
    let w = World::new().await;
    let on = "The deploy freeze of the payment API is active.";
    let off = "The deploy freeze of the payment API is no longer active today.";
    for (i, text) in [on, off, on].iter().enumerate() {
        decide(&w, &format!("t-{i}"), "payments", text).await;
        w.clock.advance(Duration::days(3));
    }
    assert_eq!(
        find(&w, "deploy freeze of the payment API").await,
        ["active"]
    );
    assert_whole(&w).await;
}

#[tokio::test]
async fn teams_that_decide_in_one_pass_see_each_other() {
    let w = World::new().await;
    w.say("slack", "t-1", "platform", &changed("15s")).await;
    w.clock.advance(Duration::minutes(10));
    w.say("slack", "t-2", "payments", &changed("20s")).await;
    finish(&w).await;
    assert_eq!(answers(&w).await, ["20s"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_transcript_that_comes_late_does_not_win() {
    let w = World::new().await;
    let meeting = w.event("google-meet", "rec-1", "payments", &changed("15s"));
    w.clock.advance(Duration::days(1));
    let newer = decide(&w, "t-2", "payments", &changed("20s")).await;
    let key = w.send(meeting).await;
    w.settle().await;
    // It is on record as a decision that was replaced a day later.
    let late = card_of(&w, &key).await;
    assert_eq!(late.pointer.superseded_by, Some(newer));
    assert_eq!(answers(&w).await, ["20s"]);
    assert_whole(&w).await;
}

/// A source with a wrong clock. Its event counts from the moment when it came.
#[tokio::test]
async fn a_date_in_the_future_does_not_win_against_later_decisions() {
    // In the same pass, and when the first decision is on record already.
    for passes in [1, 2] {
        let w = World::new().await;
        let mut first = w.event("slack", "t-1", "payments", &timeout("10s"));
        first.time += Duration::days(30_000);
        let first = w.send(first).await;
        if passes == 2 {
            w.settle().await;
        }
        w.clock.advance(Duration::hours(1));
        let second = w.say("slack", "t-2", "payments", &changed("15s")).await;
        w.settle().await;
        let old = id_of(&w, &first).await;
        let new = card_of(&w, &second).await;
        assert_eq!(new.pointer.supersedes, [old], "{passes}");
        assert_eq!(answers(&w).await, ["15s"], "{passes}");
        // The update of a person.
        w.clock.advance(Duration::hours(1));
        let what = "The payment API timeout is 20s.";
        let update = hinted(&w, "log-3", HintAction::Update, &new.content.id, what);
        let person = Actor::member("emp-7");
        let update = w.engine.submit(&person, update).await.unwrap();
        w.settle().await;
        let last = card_of(&w, &update).await;
        assert_eq!(last.pointer.supersedes, [new.content.id], "{passes}");
        assert_eq!(answers(&w).await, ["20s"], "{passes}");
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn an_update_of_an_old_card_replaces_the_one_that_counts() {
    let w = World::new().await;
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let middle = decide(&w, "t-2", "payments", &timeout("15s")).await;
    let what = "The payment API timeout is 20s.";
    let event = hinted(&w, "log-3", HintAction::Update, &old, what);
    let person = Actor::member("emp-7");
    let key = w.engine.submit(&person, event).await.unwrap();
    w.settle().await;
    let new = card_of(&w, &key).await;
    assert_eq!(new.pointer.supersedes, [middle]);
    assert_eq!(answers(&w).await, ["20s"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn two_processes_that_plan_at_the_same_moment_agree_in_the_end() {
    let ends = [
        ("platform", OTHER_TEAM, CardStatus::Conflict),
        ("payments", &changed("15s"), CardStatus::Superseded),
    ];
    for (team, text, first) in ends {
        let w = World::new().await;
        w.say("slack", "t-1", "payments", &timeout("10s")).await;
        let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        // The second process does not see yet what the first one staged.
        let staged = w.store.get_pr(&pr).await.unwrap().unwrap().staged.remove(0);
        w.store.set_version_pr(&staged, None).await.unwrap();
        w.say("google-meet", "rec-1", team, text).await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
        w.store.set_version_pr(&staged, Some(&pr)).await.unwrap();
        finish(&w).await;
        assert_eq!(status_of(&w, "slack:t-1").await, first);
        assert_whole(&w).await;
    }
}

// ---- decisions that disagree

#[tokio::test]
async fn a_decision_can_replace_two_cards_and_disagree_with_a_third_one() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let w = World::with(Setup {
        writer: Some(writer),
        ..Default::default()
    })
    .await;
    // Two cards on one topic, because the writer did not see it.
    *script.relation.lock().unwrap() = Some(Relation::Different);
    let mut old = vec![decide(&w, "t-1", "payments", &timeout("10s")).await];
    old.push(decide(&w, "t-2", "payments", &timeout("12s")).await);
    *script.relation.lock().unwrap() = None;
    let other = decide(&w, "t-3", "platform", OTHER_TEAM).await;
    let new = decide(&w, "t-4", "payments", &timeout("15s")).await;
    let mut now = on_main(&w, &new).await.pointer;
    now.supersedes.sort();
    old.sort();
    assert_eq!(now.supersedes, old);
    assert_eq!(now.conflicts_with, [other.clone()]);
    assert_eq!(on_main(&w, &other).await.pointer.conflicts_with, [new]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn an_update_of_one_side_does_not_end_a_disagreement() {
    let w = World::new().await;
    let first = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let other = decide(&w, "t-2", "platform", OTHER_TEAM).await;
    assert_eq!(
        on_main(&w, &first).await.pointer.status,
        CardStatus::Conflict
    );
    let update = decide(&w, "t-3", "payments", &timeout("15s")).await;
    let sides = async |id| on_main(&w, id).await.pointer.conflicts_with;
    assert_eq!(sides(&other).await, [update.clone()]);
    assert_eq!(sides(&update).await, [other.clone()]);
    assert_whole(&w).await;

    // Without the update the first card is one side again.
    off_the_record(&w, "t-3").await;
    assert_eq!(sides(&first).await, [other.clone()]);
    assert_eq!(sides(&other).await, [first]);
    assert_whole(&w).await;
}

// ---- proposals

#[tokio::test]
async fn a_proposal_replaces_nothing_until_it_is_decided() {
    let w = World::new().await;
    let now = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let idea = "Maybe we should change the payment API timeout to 20s.";
    let idea = decide(&w, "t-2", "payments", idea).await;
    let pointer = on_main(&w, &idea).await.pointer;
    assert_eq!(pointer.status, CardStatus::Proposed);
    assert_eq!(pointer.see_also, [now.clone()]);
    assert_eq!(on_main(&w, &now).await.pointer.status, CardStatus::Active);

    decide(&w, "t-3", "payments", &changed("20s")).await;
    assert_eq!(answers(&w).await, ["20s"]);
    assert_eq!(status_of(&w, "slack:t-1").await, CardStatus::Superseded);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_proposal_becomes_a_decision_with_the_same_words() {
    let w = World::new().await;
    let idea = "Maybe we should move the payment API deploys to Tuesday.";
    let idea = decide(&w, "t-1", "payments", idea).await;
    w.clock.advance(Duration::days(2));
    let yes = "We decided to move the payment API deploys to Tuesday.";
    decide(&w, "t-2", "payments", yes).await;
    assert_eq!(on_main(&w, &idea).await.pointer.status, CardStatus::Active);
    // It does not expire like a proposal.
    w.clock.advance(Duration::days(40));
    days_of_upkeep(&w, 1).await;
    assert_eq!(on_main(&w, &idea).await.pointer.status, CardStatus::Active);
    assert_whole(&w).await;

    // As if nobody had decided it.
    off_the_record(&w, "t-2").await;
    assert_eq!(
        on_main(&w, &idea).await.pointer.status,
        CardStatus::Proposed
    );
    assert_whole(&w).await;
}

// ---- cards that are deleted

#[tokio::test]
async fn a_chain_closes_over_a_deleted_card() {
    let w = World::new().await;
    let first = decide(&w, "t-0", "payments", &timeout("10s")).await;
    let middle = decide(&w, "t-1", "payments", &timeout("15s")).await;
    let last = decide(&w, "t-2", "payments", &timeout("20s")).await;
    delete(&w, &middle).await;
    assert_eq!(on_main(&w, &first).await.pointer.superseded_by, Some(last));
    assert_eq!(answers(&w).await, ["20s"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn no_card_names_a_deleted_one() {
    let idea = "Maybe we should change the payment API timeout to 20s.";
    for text in [idea, &changed("15s")] {
        // The other card is deleted after this one is merged, or while it waits.
        for merged in [true, false] {
            let w = World::new().await;
            let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
            w.say("slack", "t-2", "payments", text).await;
            if merged {
                w.settle().await;
            } else {
                w.engine.run_pipeline().await.unwrap();
            }
            delete(&w, &old).await;
            let new = card_of(&w, "slack:t-2").await.pointer;
            assert!(new.see_also.is_empty(), "{new:?}");
            assert!(new.counts());
            assert_whole(&w).await;
        }
    }
}

#[tokio::test]
async fn an_update_of_a_deleted_card_stands_for_itself() {
    let w = World::new().await;
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let person = Actor::member("emp-7");
    let what = "The payment API timeout is 20s.";
    let update = hinted(&w, "log-1", HintAction::Update, &old, what);
    let yes = hinted(&w, "log-2", HintAction::Confirm, &old, "It is still so.");
    // Both wait in the queue while the card goes.
    let update = w.engine.submit(&person, update).await.unwrap();
    let yes = w.engine.submit(&person, yes).await.unwrap();
    let admin = World::admin();
    w.engine
        .request_deletion(&admin, &old, "privacy")
        .await
        .unwrap();
    w.engine.run_review().await.unwrap();
    finish(&w).await;
    assert!(card_of(&w, &update).await.pointer.counts());
    // There is nothing left to confirm.
    let yes = doc(&w, &yes).await;
    assert!(matches!(yes.outcome, SourceOutcome::Dropped { .. }));
    assert!(yes.event.is_none());
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_deletion_does_not_starve_behind_other_changes() {
    let w = World::new().await;
    let old = decide(&w, "t-0", "payments", &timeout("10s")).await;
    for (i, text) in TOPICS.iter().enumerate() {
        w.say("slack", &format!("u-{i}"), &format!("team-{i}"), text)
            .await;
    }
    assert!(w.engine.run_pipeline().await.unwrap().prs.len() > 1);
    let admin = World::admin();
    w.engine
        .request_deletion(&admin, &old, "privacy")
        .await
        .unwrap();
    for _ in 0..3 {
        w.engine.run_review().await.unwrap();
    }
    assert!(w.store.get_card(&old).await.unwrap().is_none());
    w.settle().await;
    assert_whole(&w).await;
}

// ---- the tree changes

/// Five cards, and a pull request that gives them new nodes.
async fn the_tree_will_split() -> (World, Vec<CardId>) {
    let small = "tree: { max_children: 4, min_children: 1 }\n";
    let w = World::with(Setup::default().settings(small)).await;
    let mut ids = Vec::new();
    for (i, text) in TOPICS.iter().enumerate() {
        ids.push(decide(&w, &format!("t-{i}"), "payments", text).await);
    }
    assert_eq!(w.engine.run_upkeep().await.unwrap().prs.len(), 1);
    (w, ids)
}

#[tokio::test]
async fn the_record_of_a_split_does_not_keep_what_a_model_wrote_about_the_nodes() {
    let (w, _) = the_tree_will_split().await;
    let texts = async || {
        let records = w.store.list_prs(false).await.unwrap();
        let split = records.into_iter().find(|r| r.kind == PrKind::Upkeep);
        let ops = split.unwrap().ops.into_iter();
        let nodes = ops.filter_map(|op| match op {
            Op::PutNode { node } if !node.fixed => Some((node.id, node.summary)),
            _ => None,
        });
        nodes.collect::<BTreeMap<_, _>>()
    };
    let open = texts().await;
    assert!(!open.is_empty() && open.values().all(|s| !s.is_empty()));
    w.settle().await;
    let merged = texts().await;
    assert!(merged.keys().eq(open.keys()));
    assert!(merged.values().all(String::is_empty), "{merged:?}");
    // The tree has it.
    let nodes = w.store.nodes().await.unwrap();
    let nodes: BTreeMap<_, _> = nodes.into_iter().map(|n| (n.id, n.summary)).collect();
    assert!(open.iter().all(|(id, s)| nodes[id] == *s));
}

#[tokio::test]
async fn a_card_finds_its_place_after_its_node_was_split() {
    let (w, _) = the_tree_will_split().await;
    w.say("slack", "new", "payments", &timeout("10s")).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
    w.settle().await;
    assert!(card_of(&w, "slack:new").await.pointer.counts());
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_deletion_finds_its_card_after_its_node_was_split() {
    let (w, ids) = the_tree_will_split().await;
    delete(&w, &ids[0]).await;
    assert!(w.store.get_card(&ids[0]).await.unwrap().is_none());
    assert_whole(&w).await;
}

#[tokio::test]
async fn off_the_record_finds_its_card_after_its_node_was_split() {
    let (w, ids) = the_tree_will_split().await;
    off_the_record(&w, "t-0").await;
    assert!(w.store.get_card(&ids[0]).await.unwrap().is_none());
    days_of_upkeep(&w, 2).await;
    let everything = w.everything().await;
    assert!(!everything.contains("canary"));
    assert_whole(&w).await;
}

#[tokio::test]
async fn duplicates_become_one_card_with_all_sources() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    *script.relation.lock().unwrap() = Some(Relation::Different);
    let w = World::with(Setup {
        writer: Some(writer),
        ..Default::default()
    })
    .await;
    let texts = [
        "We decided to set the payment API timeout to 10s.",
        "FYI we agreed the payment API timeout is 10s now.",
        "The payment API timeout is set to 10s, we agreed.",
        "Agreed: the payment API timeout is 10s.",
    ];
    for (i, text) in texts.iter().enumerate() {
        decide(&w, &format!("t-{i}"), "payments", text).await;
        w.clock.advance(Duration::hours(3));
    }
    assert_eq!(w.store.card_count().await.unwrap(), 4);
    assert_whole(&w).await;

    *script.relation.lock().unwrap() = None;
    days_of_upkeep(&w, 4).await;
    let first = card_of(&w, "slack:t-0").await;
    assert_eq!(first.content.source_keys().count(), 4);
    let mut current = all_cards(&w).await;
    current.retain(|c| c.pointer.counts());
    assert_eq!(current.len(), 1);
    assert_whole(&w).await;
}

// ---- people change the main branch

#[tokio::test]
async fn two_merges_by_hand_between_two_passes_both_count() {
    let w = World::new().await;
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let node = on_main(&w, &old).await.node;
    w.say("slack", "t-2", "payments", CANARY).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    merge_by_hand(&w, &pr).await;
    let hide = edit_cards(&w, &node, |file| {
        let mut pointer = file.get(&old).unwrap().clone();
        pointer.status = CardStatus::Quarantined;
        file.put(pointer);
    });
    let pr = open_by_hand(&w, "hide", vec![hide.await]).await;
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    assert_eq!(status_of(&w, "slack:t-1").await, CardStatus::Quarantined);
    assert_eq!(status_of(&w, "slack:t-2").await, CardStatus::Active);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_card_cannot_be_in_two_nodes() {
    let w = World::new().await;
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let pointer = on_main(&w, &id).await.pointer;
    let finance = NodeId::parse("finance").unwrap();
    let copy = edit_cards(&w, &finance, |file| file.put(pointer)).await;
    let pr = open_by_hand(&w, "copy", vec![copy]).await;
    assert_eq!(w.engine.run_review().await.unwrap().rejected, [pr]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_card_that_a_person_takes_out_of_git_leaves_the_store() {
    let w = World::new().await;
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    decide(&w, "t-2", "payments", CANARY).await;
    let there = on_main(&w, &id).await;
    let take = edit_cards(&w, &there.node, |file| {
        file.take(&id);
    });
    let pr = open_by_hand(&w, "take-out", vec![take.await]).await;
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    assert!(w.store.get_card(&id).await.unwrap().is_none());
    assert!(!answers(&w).await.contains(&"10s".to_string()));
    assert_whole(&w).await;

    // The person can put it back.
    let put = edit_cards(&w, &there.node, |file| file.put(there.pointer.clone())).await;
    let pr = open_by_hand(&w, "put-back", vec![put]).await;
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    assert_eq!(on_main(&w, &id).await, there);
    assert_whole(&w).await;

    // When it stays away, its text goes. Nothing needs that of its source.
    let take = edit_cards(&w, &there.node, |file| {
        file.take(&id);
    });
    let pr = open_by_hand(&w, "take-out-again", vec![take.await]).await;
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    days_of_upkeep(&w, 40).await;
    let text = w.store.get_version(&there.pointer.hash).await.unwrap();
    assert!(text.is_none());
    assert!(doc(&w, "slack:t-1").await.event.is_none());
    assert_whole(&w).await;
}

// ---- quarantine

#[tokio::test]
async fn a_released_card_has_the_state_that_it_had() {
    let idea = "Maybe we should set the payment API timeout to 10s.";
    let cases = [
        (idea, None, CardStatus::Proposed),
        (&timeout("10s"), None, CardStatus::Active),
        (
            &timeout("10s"),
            Some(("platform", OTHER_TEAM)),
            CardStatus::Conflict,
        ),
        (
            &timeout("10s"),
            Some(("payments", &timeout("15s"))),
            CardStatus::Superseded,
        ),
    ];
    for (text, then, status) in cases {
        let w = World::new().await;
        let id = decide(&w, "t-1", "payments", text).await;
        if let Some((team, text)) = then {
            decide(&w, "t-2", team, text).await;
        }
        let before = on_main(&w, &id).await;
        assert_eq!(before.pointer.status, status);
        let admin = World::admin();
        w.engine.quarantine(&admin, &id, "check it").await.unwrap();
        w.settle().await;
        assert_eq!(
            on_main(&w, &id).await.pointer.status,
            CardStatus::Quarantined
        );
        assert_whole(&w).await;
        w.engine
            .release_quarantine(&admin, &id, "fine")
            .await
            .unwrap();
        w.settle().await;
        assert_eq!(on_main(&w, &id).await, before);
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn a_refused_quarantine_shows_the_card_again() {
    let w = World::new().await;
    let person = Actor::member("emp-3").with_scopes([ygg_engine::Scope::Emergency]);
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let pr = w.engine.quarantine(&person, &id, "looks wrong").await;
    let pr = pr.unwrap().unwrap();
    assert!(answers(&w).await.is_empty());
    ygg_core::ports::Forge::close(&*w.forge, &pr).await.unwrap();
    w.settle().await;
    assert_eq!(answers(&w).await, ["10s"]);
    // The person who asked for it hears about it, and the admins too.
    let notices = w.notices.0.lock().unwrap().clone();
    let refused = notices.iter().filter(|n| n.kind == "quarantine_refused");
    let mut to: Vec<&str> = refused.map(|n| n.to.as_str()).collect();
    to.sort();
    assert_eq!(to, ["admin", "emp-3"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_forge_that_is_away_does_not_lose_a_quarantine() {
    let w = World::new().await;
    let admin = World::admin();
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.flaky_forge.down.store(true, Ordering::SeqCst);
    assert_eq!(
        w.engine.quarantine(&admin, &id, "check it").await.unwrap(),
        None
    );
    assert!(answers(&w).await.is_empty());
    w.flaky_forge.down.store(false, Ordering::SeqCst);
    w.clock.advance(Duration::minutes(2));
    w.settle().await;
    assert_eq!(
        on_main(&w, &id).await.pointer.status,
        CardStatus::Quarantined
    );
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_quarantine_can_end_before_it_is_merged() {
    let w = World::new().await;
    let admin = World::admin();
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let pr = w.engine.quarantine(&admin, &id, "check it").await.unwrap();
    assert!(answers(&w).await.is_empty());
    let end = w.engine.release_quarantine(&admin, &id, "fine").await;
    assert_eq!(end.unwrap(), None, "no pull request is needed");
    assert_eq!(answers(&w).await, ["10s"]);
    w.settle().await;
    let record = w.store.get_pr(&pr.unwrap()).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Closed);
    assert_eq!(on_main(&w, &id).await.pointer.status, CardStatus::Active);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_released_card_is_compared_with_what_came_in_the_meantime() {
    let w = World::new().await;
    let admin = World::admin();
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.engine.quarantine(&admin, &old, "check it").await.unwrap();
    w.settle().await;
    let new = decide(&w, "t-2", "payments", &timeout("15s")).await;
    w.engine
        .release_quarantine(&admin, &old, "fine")
        .await
        .unwrap();
    w.settle().await;
    assert_eq!(on_main(&w, &old).await.pointer.superseded_by, Some(new));
    assert_eq!(answers(&w).await, ["15s"]);
    assert_whole(&w).await;
}

/// The store goes away right after it got the new pointer of a card.
#[tokio::test]
async fn a_card_that_counts_again_is_compared_also_after_a_stop() {
    let mut w = World::new().await;
    let faults = w.with_outages().await;
    let admin = World::admin();
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.engine.quarantine(&admin, &old, "check it").await.unwrap();
    w.settle().await;
    let new = decide(&w, "t-2", "payments", &timeout("15s")).await;
    let end = w.engine.release_quarantine(&admin, &old, "fine").await;
    end.unwrap();
    let (mut applied, id) = (false, old.to_string());
    faults.set(move |call| {
        let away = std::mem::take(&mut applied);
        applied = call.starts_with("apply_pointer") && call.contains(&id);
        away.then(|| ygg_core::Error::external("connection lost"))
    });
    let _ = w.engine.run_review().await;
    faults.clear();
    let status = on_main(&w, &old).await.pointer.status;
    assert_eq!(status, CardStatus::Active, "it counts again");
    w.settle().await;
    assert_eq!(on_main(&w, &old).await.pointer.superseded_by, Some(new));
    assert_whole(&w).await;
}

/// No model can read one of the two. The other one is compared, and the models
/// are not asked in every pass.
#[tokio::test]
async fn a_card_that_no_model_can_compare_does_not_stop_the_others() {
    // Which of the two comes first depends on the names of the cards.
    for bad in ["timeout", "logs"] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let w = World::with(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        let admin = World::admin();
        let logs = |days: u32| format!("We decided to keep the service logs for {days} days.");
        let old = [
            decide(&w, "t-1", "payments", &timeout("10s")).await,
            decide(&w, "l-1", "payments", &logs(30)).await,
        ];
        for id in &old {
            w.engine.quarantine(&admin, id, "check it").await.unwrap();
        }
        w.settle().await;
        let new = [
            decide(&w, "t-2", "payments", &timeout("15s")).await,
            decide(&w, "l-2", "payments", &logs(60)).await,
        ];
        script.unreadable.lock().unwrap().push(bad.into());
        for id in &old {
            let release = w.engine.release_quarantine(&admin, id, "fine");
            release.await.unwrap();
        }
        w.settle().await;
        let replaced = async |i: usize| {
            let by = on_main(&w, &old[i]).await.pointer.superseded_by;
            by == Some(new[i].clone())
        };
        let (fails, works) = if bad == "timeout" { (0, 1) } else { (1, 0) };
        assert!(replaced(works).await, "{bad}: the other one is compared");
        assert!(!replaced(fails).await);
        let asked = *script.compares.lock().unwrap();
        for _ in 0..20 {
            w.clock.advance(Duration::seconds(30));
            w.engine.run_review().await.unwrap();
        }
        let more = *script.compares.lock().unwrap() - asked;
        assert!(more <= 1, "{bad}: asked {more} times in ten minutes");
        // The model can read it later.
        script.unreadable.lock().unwrap().clear();
        w.clock.advance(Duration::days(1));
        w.settle().await;
        assert!(replaced(fails).await, "{bad}");
        assert!(w.store.kv_list("returned").await.unwrap().is_empty());
        assert_whole(&w).await;
    }
}

/// Only the other card would change. Who refuses that has answered the
/// question about the card that counts again.
#[tokio::test]
async fn a_refused_comparison_does_not_come_again() {
    const TITLE: &str = "Compare cards that count again";
    for in_the_forge in [true, false] {
        let w = World::with(with_leads()).await;
        let admin = World::admin();
        let compares = async || {
            let mut prs = w.store.list_prs(false).await.unwrap();
            prs.retain(|r| r.title == TITLE);
            prs
        };
        // A person says yes to everything else.
        let settle = async || {
            for _ in 0..4 {
                w.cycle().await;
                for pr in w.engine.run_review().await.unwrap().waiting {
                    if w.store.get_pr(&pr).await.unwrap().unwrap().title != TITLE {
                        vote(&w, &pr).await;
                    }
                }
            }
        };
        w.say("slack", "t-1", "payments", &timeout("10s")).await;
        settle().await;
        let old = id_of(&w, "slack:t-1").await;
        w.engine.quarantine(&admin, &old, "check it").await.unwrap();
        settle().await;
        let idea = "Maybe we should set the payment API timeout to 20s.";
        w.say("slack", "t-2", "payments", idea).await;
        settle().await;
        assert_eq!(status_of(&w, "slack:t-2").await, CardStatus::Proposed);
        let end = w.engine.release_quarantine(&admin, &old, "fine").await;
        end.unwrap();
        settle().await;
        let [pr] = compares().await.try_into().unwrap();
        assert_eq!(pr.state, PrState::Open);
        if in_the_forge {
            w.forge.close(&pr.id).await.unwrap();
        } else {
            let who = lead();
            let no = w.engine.approve_change(&who, &pr.id, false, "leave it");
            no.await.unwrap();
        }
        settle().await;
        assert_eq!(compares().await.len(), 1, "in the forge: {in_the_forge}");
        assert!(w.store.kv_list("returned").await.unwrap().is_empty());
        assert_whole(&w).await;
    }
}

/// The forge takes no pull request for a long time. Each try leaves the text of
/// the new card in the store, and that must not hide the merged one.
#[tokio::test]
async fn many_failed_tries_do_not_make_an_update_a_new_card() {
    let w = World::new().await;
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.clock.advance(Duration::hours(1));
    w.say("slack", "t-2", "payments", &timeout("15s")).await;
    w.flaky_forge.fail_opens.store(20, Ordering::SeqCst);
    for _ in 0..400 {
        // The time is a part of the card, so each try has a text of its own.
        w.clock.advance(Duration::minutes(6));
        w.engine.run_pipeline().await.unwrap();
        w.redeliver().await;
        if w.flaky_forge.fail_opens.load(Ordering::SeqCst) == 0 {
            break;
        }
    }
    assert_eq!(w.flaky_forge.fail_opens.load(Ordering::SeqCst), 0);
    for _ in 0..12 {
        w.redeliver().await;
        w.settle().await;
    }
    let new = id_of(&w, "slack:t-2").await;
    assert_eq!(on_main(&w, &old).await.pointer.superseded_by, Some(new));
    assert_eq!(answers(&w).await, ["15s"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_held_card_is_compared_when_its_owner_releases_it() {
    let main = SlowWriter::new(0);
    main.set("10s", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    // A reviewer does not find the decision in its source.
    w.say("slack", "t-1", "payments", &timeout("10s")).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let old = hold.cards[0].id.clone();
    let new = decide(&w, "t-2", "payments", &timeout("15s")).await;
    let admin = World::admin();
    let release = w.engine.resolve_hold(&admin, &hold.id, true, "I was there");
    release.await.unwrap();
    w.settle().await;
    assert_eq!(on_main(&w, &old).await.pointer.superseded_by, Some(new));
    assert_eq!(answers(&w).await, ["15s"]);
    assert_whole(&w).await;
}

/// The card is shown again, and the merge bot closes the pull request of its
/// quarantine. In this moment somebody hides the card again.
#[tokio::test]
async fn a_quarantine_counts_while_the_one_before_it_ends() {
    let w = World::new().await;
    let admin = World::admin();
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.engine.quarantine(&admin, &id, "check it").await.unwrap();
    let end = w.engine.release_quarantine(&admin, &id, "fine").await;
    assert_eq!(end.unwrap(), None);
    w.clock.advance(Duration::seconds(5));
    let (engine, card) = (w.engine.clone(), id.clone());
    let again = async move {
        let admin = World::admin();
        let done = engine.quarantine(&admin, &card, "it is wrong after all");
        done.await.unwrap();
    };
    *w.flaky_forge.at_close.lock().unwrap() = Some(Box::pin(again));
    w.engine.run_review().await.unwrap();
    assert!(w.flaky_forge.at_close.lock().unwrap().is_none());
    assert!(answers(&w).await.is_empty(), "it is hidden");
    let queue = w.engine.review_queue(&admin).await.unwrap();
    assert_eq!(queue.quarantined, [id.to_string()]);

    w.clock.advance(Duration::minutes(2));
    w.settle().await;
    let status = on_main(&w, &id).await.pointer.status;
    assert_eq!(status, CardStatus::Quarantined);
    assert!(answers(&w).await.is_empty());
    assert_whole(&w).await;
}

/// The same, but another process hides the card right after this one showed it.
#[tokio::test]
async fn a_quarantine_counts_right_after_the_one_before_it_ended() {
    let mut w = World::new().await;
    let faults = w.with_outages().await;
    let admin = World::admin();
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.engine.quarantine(&admin, &id, "check it").await.unwrap();
    let note = w.store.kv_get("quarantine", id.as_str()).await.unwrap();
    let mut note = note.unwrap();
    let end = w.engine.release_quarantine(&admin, &id, "fine").await;
    assert_eq!(end.unwrap(), None);
    w.clock.advance(Duration::seconds(5));
    note["at"] = json!(w.engine.now());
    note["pr"] = Value::Null;
    let (store, card) = (w.store.clone(), id.clone());
    let mut ended = false;
    faults.set(move |call| {
        // The other process has not opened its pull request yet.
        if !std::mem::replace(&mut ended, call.starts_with("set_hidden")) {
            return None;
        }
        let key = card.as_str();
        let steps = async {
            store.kv_put("quarantine", key, note.clone()).await.unwrap();
            store.kv_delete("quarantine.ended", key).await.unwrap();
            store.set_hidden(&card, true).await.unwrap();
        };
        steps.now_or_never().unwrap();
        None
    });
    w.engine.run_review().await.unwrap();
    faults.clear();
    assert!(answers(&w).await.is_empty(), "it is hidden");
    w.clock.advance(Duration::minutes(2));
    w.settle().await;
    let status = on_main(&w, &id).await.pointer.status;
    assert_eq!(status, CardStatus::Quarantined);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_quarantine_holds_while_another_change_of_the_card_merges() {
    let w = World::new().await;
    let admin = World::admin();
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.say("slack", "t-2", "platform", OTHER_TEAM).await;
    w.engine.run_pipeline().await.unwrap();
    w.engine.quarantine(&admin, &id, "check it").await.unwrap();
    w.settle().await;
    let queue = w.engine.review_queue(&admin).await.unwrap();
    assert_eq!(queue.quarantined, [id.to_string()]);
    assert_eq!(answers(&w).await, ["60s"]);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_card_in_quarantine_can_be_deleted() {
    let w = World::new().await;
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    w.engine
        .quarantine(&World::admin(), &id, "check it")
        .await
        .unwrap();
    delete(&w, &id).await;
    assert!(w.store.get_card(&id).await.unwrap().is_none());
    assert_whole(&w).await;
}

// ---- which cards are compared

/// A writer that sees a conflict between any two cards that it gets.
fn always_a_conflict() -> Setup {
    let (writer, script) = ScriptedWriter::new("test/writer");
    *script.relation.lock().unwrap() = Some(Relation::Conflict);
    Setup {
        writer: Some(writer),
        ..Setup::default()
    }
}

/// Two similar cards are about different things, and the decision model says
/// so. Then nobody asks the larger model. But a small model can be wrong and
/// sure: it does not decide alone about two cards that are nearly equal.
#[tokio::test]
async fn the_decision_model_clears_similar_cards_about_other_things() {
    let other = "We decided to set the unrelated-topic API timeout to 60s.";
    let nearly_equal = "We decided to set the payment API timeout to 60s (unrelated-topic).";
    for (text, status) in [
        (timeout("60s").as_str(), CardStatus::Conflict),
        (other, CardStatus::Active),
        (nearly_equal, CardStatus::Conflict),
    ] {
        let w = World::with(Setup {
            semantic: true,
            ..always_a_conflict().settings("dedup: { similarity_threshold: 0.3 }")
        })
        .await;
        decide(&w, "t-1", "payments", &timeout("10s")).await;
        decide(&w, "t-2", "payments", text).await;
        let decider = w.decider.as_ref().unwrap();
        assert!(decider.calls.lock().unwrap()["same_topic"] > 0, "{text}");
        for key in ["slack:t-1", "slack:t-2"] {
            assert_eq!(status_of(&w, key).await, status, "{text}");
        }
        assert_whole(&w).await;
    }
}

/// A general rule and a decision that breaks it look different, but they share
/// a word. A decision model that reads meaning can say if they have to do with
/// each other. Without one, only similar cards are compared.
#[tokio::test]
async fn a_general_rule_is_compared_with_the_cards_that_break_it() {
    let rule = "Every outgoing call of every service has a timeout of 5 seconds. No exceptions.";
    let cleared = "Every outgoing unrelated-topic call has a timeout of 5 seconds. No exceptions.";
    for (semantic, rule, status) in [
        (true, rule, CardStatus::Conflict),
        (true, cleared, CardStatus::Active),
        (false, rule, CardStatus::Active),
    ] {
        let w = World::with(Setup {
            semantic,
            ..always_a_conflict()
        })
        .await;
        decide(&w, "t-1", "payments", &timeout("10s")).await;
        decide(&w, "t-2", "platform", rule).await;
        for key in ["slack:t-1", "slack:t-2"] {
            assert_eq!(status_of(&w, key).await, status, "{semantic} {rule}");
        }
        assert_whole(&w).await;
    }
}

/// How similar two cards must be to be compared is a setting.
#[tokio::test]
async fn the_threshold_says_which_cards_are_compared() {
    for (threshold, status) in [("0.3", CardStatus::Conflict), ("1.0", CardStatus::Active)] {
        let settings = format!("dedup: {{ similarity_threshold: {threshold} }}");
        let w = World::with(always_a_conflict().settings(&settings)).await;
        decide(&w, "t-1", "payments", &timeout("10s")).await;
        decide(&w, "t-2", "payments", OTHER_TEAM).await;
        for key in ["slack:t-1", "slack:t-2"] {
            assert_eq!(status_of(&w, key).await, status, "{threshold}");
        }
        assert_whole(&w).await;
    }
}
