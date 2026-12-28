//! How the cards fit together: which one replaces another one, which ones
//! disagree, and what stays true when the tree, the main branch or a
//! quarantine changes in the meantime.

mod common;

use async_trait::async_trait;
use chrono::Duration;
use common::state::*;
use common::*;
use futures::FutureExt as _;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use ygg_core::card::{CardStatus, Pointer};
use ygg_core::event::HintAction;
use ygg_core::ids::NodeId;
use ygg_core::math::cosine;
use ygg_core::ports::{
    Answer, Clock as _, Decider, Embedder as _, Forge as _, NewPr, PrKind, PrRecord, PrState,
    Question, Relation, SourceOutcome, Store, Writer,
};
use ygg_core::repo::{CardsFile, FileChange, Op, node_bytes};
use ygg_core::tree::{NodeMeta, cards_file, config_file, node_file};
use ygg_core::{CardId, Result};
use ygg_engine::{Actor, FindOptions};
use ygg_models::HashEmbedder;

const TOPICS: &[&str] = &[
    "We decided to deploy the API gateway service with canary releases.",
    "We decided to rotate the service certificates every quarter.",
    "We decided to keep the outage log in the incident channel.",
    "We decided to run the nightly database backup on two servers.",
    "We decided to write all infrastructure code in modules.",
];
/// It has some words in common with the decisions about the timeout.
const RETRY: &str = "We decided to retry a payment API call once.";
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

/// People say yes to each change that waits, but not yet to one with this event.
async fn say_yes(w: &World, but: Option<&str>) {
    for _ in 0..6 {
        w.settle().await;
        for pr in w.engine.run_review().await.unwrap().waiting {
            let record = w.store.get_pr(&pr).await.unwrap().unwrap();
            if !record.sources.iter().any(|key| Some(key.as_str()) == but) {
                vote(w, &pr).await;
            }
        }
    }
}

/// A person must look at each change, also when nobody does for days.
fn people_look() -> Setup {
    let ask = "approve: [ai:main, human:leads]";
    Setup::default().levels(&levels(&["L0", "L1", "L2", "L3"].map(|level| (level, ask))))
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

/// Nobody knows a card by its id. So the description of a change names the other
/// cards by their titles too, until one of them is deleted.
#[tokio::test]
async fn a_description_names_other_cards_by_their_titles() {
    let w = World::new().await;
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let idea = "Maybe we should change the payment API timeout to 20s.";
    decide(&w, "t-2", "payments", idea).await;
    let new = decide(&w, "t-3", "payments", &timeout("15s")).await;
    decide(&w, "t-4", "ops", &timeout("30s")).await;
    let title = async |id| on_main(&w, id).await.content.title;
    let (first, second) = (title(&old).await, title(&new).await);
    let text = async |key| w.forge.body(&carded(&w, key).await.1.unwrap()).unwrap();
    for (key, line) in [
        ("slack:t-2", format!("+ see also: {first} ({old})\n")),
        ("slack:t-3", format!("+ replaces: {first} ({old})\n")),
        ("slack:t-3", format!("+ replaced by: {second} ({new})\n")),
        (
            "slack:t-4",
            format!("+ in conflict with: {second} ({new})\n"),
        ),
    ] {
        let text = text(key).await;
        assert!(text.contains(&line), "{line}{text}");
    }

    delete(&w, &old).await;
    for pr in w.store.list_prs(false).await.unwrap() {
        let text = w.forge.body(&pr.id).unwrap();
        assert!(!text.contains(&first), "{} {text}", pr.id);
    }
    assert_whole(&w).await;
}

/// Notes what the decision model reads.
#[derive(Default)]
struct Reads {
    inner: MarkerDecider,
    all: Mutex<Vec<String>>,
}

#[async_trait]
impl Decider for Reads {
    fn id(&self) -> String {
        self.inner.id()
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        self.all.lock().unwrap().push(state.into());
        self.inner.decide(state, questions).await
    }
}

/// Upkeep moves cards to other nodes. A reviewer has to judge if they belong
/// there, so the description has their titles, until one of them is deleted. The
/// question for the level does not have them: such a move is no new rule.
#[tokio::test]
async fn a_description_names_the_cards_that_move_by_their_titles() {
    let decider = Arc::new(Reads::default());
    let (reviewer, script) = ScriptedWriter::new("test/reviewer");
    let reviewer: Arc<dyn Writer> = reviewer;
    let all = ["main", "judge", "judge-2"].map(|name| (name.into(), reviewer.clone()));
    let setup = Setup {
        decider: Some(decider.clone()),
        reviewers: Some(all.into()),
        ..Setup::default()
    };
    let w = World::with(setup.settings("tree: { max_children: 4, min_children: 1 }")).await;
    for (i, text) in TOPICS.iter().enumerate() {
        decide(&w, &format!("t-{i}"), "platform", text).await;
    }
    let pr = w.engine.run_upkeep().await.unwrap().prs.remove(0);
    script.reads.lock().unwrap().clear();
    decider.all.lock().unwrap().clear();
    w.settle().await;
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!((record.state, &*record.level), (PrState::Merged, "L1"));
    let mut lines = Vec::new();
    for op in &record.ops {
        if let Op::MoveCard { card, from, to } = op {
            let title = on_main(&w, card).await.content.title;
            let short = format!("\n  {card}: {from} -> {to}\n");
            lines.push((format!("\n  {title} ({card}): {from} -> {to}\n"), short));
        }
    }
    assert_eq!(lines.len(), TOPICS.len());
    let body = w.forge.body(&pr).unwrap();
    let reviewed = script.reads.lock().unwrap().remove(0).1;
    let leveled = decider.all.lock().unwrap().clone();
    let leveled = leveled.iter().find(|t| t.contains("### Moved cards"));
    for (long, short) in &lines {
        assert!(body.contains(long), "{long}{body}");
        assert!(reviewed.contains(long), "{long}{reviewed}");
        assert!(leveled.unwrap().contains(short), "{short}{leveled:?}");
    }

    let gone = id_of(&w, "slack:t-1").await;
    let title = on_main(&w, &gone).await.content.title;
    delete(&w, &gone).await;
    assert!(!w.forge.body(&pr).unwrap().contains(&title));
    assert_whole(&w).await;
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

/// Git sees no conflict here: both changes take the same line out of the same
/// file.
#[tokio::test]
async fn a_card_cannot_move_to_two_nodes() {
    let w = World::new().await;
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let there = on_main(&w, &id).await;
    let mut prs = Vec::new();
    for node in ["finance", "people"] {
        let to = nid(node);
        let take = edit_cards(&w, &there.node, |file| {
            file.take(&id);
        });
        let put = edit_cards(&w, &to, |file| file.put(there.pointer.clone()));
        let changes = vec![take.await, put.await];
        prs.push(open_by_hand(&w, node, changes).await);
    }
    w.settle().await;
    assert_eq!(on_main(&w, &id).await.node, nid("finance"));
    let mut states = Vec::new();
    for pr in &prs {
        states.push(w.store.get_pr(pr).await.unwrap().unwrap().state);
    }
    assert_eq!(states, [PrState::Merged, PrState::Closed]);
    let why = w.forge.comments(&prs[1]).join("\n");
    let gone = format!("card {id} is not in node {} any more", there.node);
    assert!(why.contains(&gone), "{why}");
    assert_whole(&w).await;
}

/// Where the main branch has this card, also when it is deleted.
async fn node_in_git(w: &World, id: &CardId) -> NodeId {
    let main = main_branch(w).await;
    let mut cards = main.cards.into_iter();
    cards.find(|(_, p)| p.id == *id).expect("it is there").0
}

/// People decide about the tree.
fn people_divide() -> Setup {
    let people = "approve: [ai:main, human:leads]";
    Setup::default().levels(&levels(&[("L1", people), ("L3", people)]))
}

/// The pull request that goes on with this change.
async fn newest(w: &World, pr: &str) -> PrRecord {
    let mut record = w.store.get_pr(pr).await.unwrap().unwrap();
    while let Some(next) = &record.replaced_by {
        record = w.store.get_pr(next).await.unwrap().unwrap();
    }
    record
}

/// An admin adds the second level of the tree when there are cards already.
#[tokio::test]
async fn cards_go_along_when_their_node_gets_child_nodes() {
    let w = World::with(people_divide()).await;
    let yes = async |pr: &str| {
        w.engine.run_review().await.unwrap();
        let lead = lead();
        let vote = w.engine.approve_change(&lead, pr, true, "fine");
        vote.await.unwrap();
        w.settle().await;
    };
    let storage = |i| topic_card(i, "database storage");
    let browser = |i| topic_card(i, "frontend browser");
    let mut cards = Vec::new();
    for i in 0..3 {
        let db = decide(&w, &format!("db-{i}"), "platform", &storage(i)).await;
        cards.push((db, "eng-db"));
        let fe = decide(&w, &format!("fe-{i}"), "platform", &browser(i + 3)).await;
        cards.push((fe, "eng-web"));
    }
    let admin = World::admin();
    let (gone, _) = cards.remove(1);
    let delete = w.engine.request_deletion(&admin, &gone, "privacy").await;
    yes(&delete.unwrap()).await;
    for (id, _) in &cards {
        assert_eq!(node_in_git(&w, id).await, nid("engineering"));
    }

    let children = vec![
        node("eng-db", Some("engineering"), "Databases", &storage(0)),
        node("eng-web", Some("engineering"), "Browsers", &browser(3)),
    ];
    let first = w
        .engine
        .propose_nodes(&admin, children, vec![], "two parts");
    let first = first.await.unwrap();
    // It waits for a person. One more card comes into the old node, and
    // another one goes.
    w.settle().await;
    let late = decide(&w, "late", "platform", &browser(6)).await;
    assert_eq!(node_in_git(&w, &late).await, nid("engineering"));
    cards.push((late, "eng-web"));
    let (gone_late, _) = cards.remove(1);
    let delete = w.engine.request_deletion(&admin, &gone_late, "privacy");
    yes(&delete.await.unwrap()).await;
    yes(&newest(&w, &first).await.id).await;
    let record = newest(&w, &first).await;
    let last = record.id.clone();
    assert_ne!(last, first, "it was built again");

    for (id, node) in &cards {
        assert_eq!(node_in_git(&w, id).await, nid(node), "{id}");
        assert_eq!(on_main(&w, id).await.node, nid(node), "{id}");
    }
    // Nobody can read the deleted cards. They are somewhere below.
    assert_eq!(node_in_git(&w, &gone).await, nid("eng-db"));
    let below = [nid("eng-db"), nid("eng-web")];
    assert!(below.contains(&node_in_git(&w, &gone_late).await));
    assert_eq!(record.state, PrState::Merged);
    let moves = |op: &&Op| matches!(op, Op::MoveCard { .. });
    assert_eq!(record.ops.iter().filter(moves).count(), 7);
    assert_whole(&w).await;

    // The lines of the deleted cards moved too. That deletes nothing: the
    // change still says what it did, and the admin wrote no cards.
    let text = w.forge.body(&last).unwrap();
    assert!(
        text.contains("eng-db") && text.contains("Browsers"),
        "{text}"
    );
    let day = w.clock.now().format("%Y%m%d");
    let day = format!("authorcards:{}:{day}", admin.id);
    let hour = std::time::Duration::from_secs(3600);
    let written = w.store.incr(&day, 0, hour).await.unwrap();
    assert_eq!(written, 2, "the two deletions");
}

/// The line of a deleted card comes along when its node is divided. The texts of
/// the new nodes never had a word of that card, so nobody writes them again.
#[tokio::test]
async fn new_nodes_keep_their_titles_when_a_deleted_card_comes_along() {
    let w = World::with(people_divide()).await;
    let topics = ["database storage", "frontend browser"];
    let mut cards = Vec::new();
    for i in 0..8 {
        let text = topic_card(i, topics[i % 2]);
        cards.push(decide(&w, &format!("t-{i}"), "platform", &text).await);
    }
    let gone = cards.remove(2);
    delete(&w, &gone).await;
    for deletion in w.forge.open_prs().await.unwrap() {
        vote(&w, &deletion.id).await;
    }
    w.settle().await;
    // The deletion itself counts for the old node.
    days_of_upkeep(&w, 1).await;

    let new = [("eng-db", "Databases"), ("eng-web", "Browsers")];
    let children = [0, 1].map(|i| NodeMeta {
        fixed: false,
        ..node(
            new[i].0,
            Some("engineering"),
            new[i].1,
            &topic_card(i, topics[i]),
        )
    });
    let admin = World::admin();
    let new = w
        .engine
        .propose_nodes(&admin, children.into(), vec![], "two parts");
    let pr = new.await.unwrap();
    // The merge bot reads it and waits. Then a lead merges it by hand, and
    // something else.
    w.settle().await;
    assert_eq!(newest(&w, &pr).await.state, PrState::Open);
    merge_by_hand(&w, &pr).await;
    let settings = FileChange {
        path: config_file("settings"),
        content: Some(b"find: { results: 2 }\n".to_vec()),
    };
    let other = open_by_hand(&w, "settings", vec![settings]).await;
    merge_by_hand(&w, &other).await;
    w.settle().await;
    let place = node_in_git(&w, &gone).await;
    assert_ne!(place, nid("engineering"));
    // This deleted no text, so the change still says what it did.
    let text = w.forge.body(&pr).unwrap();
    assert!(
        text.contains("two parts") && text.contains("eng-web"),
        "{text}"
    );
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    for change in w.forge.open_prs().await.unwrap() {
        vote(&w, &change.id).await;
    }
    w.settle().await;
    let tree = &w.engine.loaded().tree;
    let titles = ["eng-db", "eng-web"].map(|id| tree.get(&nid(id)).unwrap().title.clone());
    assert_eq!(titles, ["Databases", "Browsers"], "the card is in {place}");
}

/// A change has all approvals, but each time something else changes the same
/// file right before it merges.
#[tokio::test]
async fn a_change_that_always_comes_second_ends() {
    for times in [3, 4] {
        let w = World::new().await;
        let card = decide(&w, "t-1", "platform", TOPICS[0]).await;
        let first = nid("engineering");
        for n in 0..times {
            let file = edit_cards(&w, &first, |file| {
                let mut pointer = file.get(&card).unwrap().clone();
                pointer.note = Some(format!("checked-{n}"));
                file.put(pointer);
            });
            let other = NewPr {
                branch: format!("by-hand/note-{n}"),
                base: String::new(),
                title: "A note".into(),
                body: String::new(),
                message: "A note".into(),
                author: None,
                changes: vec![file.await],
            };
            w.flaky_forge.merged_before.lock().unwrap().push(other);
        }
        let child = node("eng-api", Some("engineering"), "APIs", TOPICS[0]);
        let admin = World::admin();
        let pr = w
            .engine
            .propose_nodes(&admin, vec![child], vec![], "more detail");
        let pr = pr.await.unwrap();
        w.settle().await;
        let last = newest(&w, &pr).await;
        assert!(w.flaky_forge.merged_before.lock().unwrap().is_empty());
        let place = node_in_git(&w, &card).await;
        if times == 3 {
            assert_eq!((last.state, last.misses), (PrState::Merged, 3));
            assert_eq!(place, nid("eng-api"));
            continue;
        }
        assert_eq!((last.state, last.misses), (PrState::Closed, 3));
        assert_eq!(place, first);
        // Its author hears of it, and the admins.
        assert_eq!(w.notices.count("change_dropped"), 2);
        assert!(w.forge.open_prs().await.unwrap().is_empty());
    }
}

/// A node with two topics, and a person divides it. A lead must look at that.
async fn a_division_waits() -> (World, String) {
    let w = World::with(people_divide()).await;
    let topics = ["database storage", "frontend browser"];
    for i in 0..4 {
        let text = topic_card(i, topics[i % 2]);
        decide(&w, &format!("t-{i}"), "platform", &text).await;
    }
    let child = |id, title, i: usize| {
        let text = topic_card(i, topics[i]);
        node(id, Some("engineering"), title, &text)
    };
    let children = vec![
        child("eng-db", "Databases", 0),
        child("eng-web", "Browsers", 1),
    ];
    let admin = World::admin();
    let pr = w
        .engine
        .propose_nodes(&admin, children, vec![], "two parts");
    let pr = pr.await.unwrap();
    w.settle().await;
    (w, pr)
}

/// A yes is for what the person has seen. When one more card came into the
/// node, the division moves that one too.
#[tokio::test]
async fn a_division_that_moves_more_cards_needs_a_new_yes() {
    let (w, first) = a_division_waits().await;
    let text = topic_card(6, "frontend browser");
    let late = w.say("slack", "late", "platform", &text).await;
    w.engine.run_pipeline().await.unwrap();
    // It merges the card after its look at the division. Now the lead votes.
    w.engine.run_review().await.unwrap();
    let late = id_of(&w, &late).await;
    vote(&w, &first).await;
    w.settle().await;
    let second = newest(&w, &first).await;
    assert_ne!(second.id, first);
    assert_eq!(second.state, PrState::Open, "nobody approved the new card");
    let why = w.forge.comments(&first).join("\n");
    assert!(why.contains("it needs new approvals"), "{why}");

    // Another line of the file changes after the second yes. The division is
    // built again, and it does what the lead has seen.
    vote(&w, &second.id).await;
    let other = id_of(&w, "slack:t-0").await;
    let line = on_main(&w, &late).await.pointer;
    let old_node = nid("engineering");
    let edit = edit_cards(&w, &old_node, |file| {
        let see_also = vec![other];
        file.put(Pointer { see_also, ..line });
    });
    let edit = open_by_hand(&w, "see-also", vec![edit.await]).await;
    merge_by_hand(&w, &edit).await;
    w.settle().await;
    let third = newest(&w, &first).await;
    assert_ne!(third.id, second.id);
    assert_eq!(third.state, PrState::Merged);
    let why = w.forge.comments(&second.id).join("\n");
    assert!(
        why.contains("continues in") && !why.contains("approvals"),
        "{why}"
    );
    assert_eq!(node_in_git(&w, &late).await, nid("eng-web"));
    assert_whole(&w).await;
}

/// A lead can need some days. Each card that comes into the node builds the
/// division again. That is no reason to drop it, and its time goes on.
#[tokio::test]
async fn a_division_waits_while_cards_come_into_its_node() {
    let (w, first) = a_division_waits().await;
    let more = async |i: usize| {
        let text = topic_card(i, "database storage");
        decide(&w, &format!("late-{i}"), "platform", &text).await;
    };
    for i in 4..9 {
        more(i).await;
    }
    let last = newest(&w, &first).await;
    assert_eq!((last.state, last.rebuilds), (PrState::Open, 5));
    assert_eq!(w.notices.count("change_dropped"), 0);

    w.clock.advance(Duration::hours(20));
    more(9).await;
    w.clock.advance(Duration::hours(5));
    let report = w.engine.run_review().await.unwrap();
    let last = newest(&w, &first).await;
    assert_eq!(last.rebuilds, 6);
    assert_eq!(report.escalated, [last.id]);
}

/// A lead says yes to a division and to the deletion of one of its cards. The
/// division merges first, so the card is in another node then. The same card
/// still goes, and that is what the lead has seen.
#[tokio::test]
async fn a_yes_to_a_deletion_counts_when_its_card_moved() {
    let (w, division) = a_division_waits().await;
    let id = id_of(&w, "slack:t-0").await;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &id, "privacy request");
    let gone = gone.await.unwrap();
    w.settle().await;
    vote(&w, &division).await;
    vote(&w, &gone).await;
    w.settle().await;
    let last = newest(&w, &gone).await;
    assert_ne!(last.id, gone, "it was built again");
    assert_eq!(last.state, PrState::Merged);
    assert!(card(&w, &id).await.is_none());
    let why = w.forge.comments(&gone).join("\n");
    assert!(!why.contains("new approvals"), "{why}");
    assert_whole(&w).await;
}

/// Two people add a child to the same node, and it only holds the line of a
/// deleted card. The line goes along with the first change. That is no reason
/// to drop the second one.
#[tokio::test]
async fn two_changes_can_both_take_a_deleted_card_along() {
    let w = World::new().await;
    let id = decide(&w, "t-1", "platform", TOPICS[0]).await;
    delete(&w, &id).await;
    let admin = World::admin();
    let mut prs = Vec::new();
    for (id, title) in [("eng-db", "Databases"), ("eng-web", "Browsers")] {
        let child = node(id, Some("engineering"), title, title);
        let pr = w
            .engine
            .propose_nodes(&admin, vec![child], vec![], "more detail");
        prs.push(pr.await.unwrap());
    }
    w.settle().await;
    for pr in &prs {
        assert_eq!(newest(&w, pr).await.state, PrState::Merged);
    }
    assert_eq!(w.notices.count("change_dropped"), 0);
    assert_eq!(node_in_git(&w, &id).await, nid("eng-db"));
    assert_whole(&w).await;
}

/// A card moves to another node, and its line changes too. The other node gets
/// a new card before that merges.
#[tokio::test]
async fn a_card_that_moves_and_changes_is_built_again() {
    let w = World::new().await;
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let other = decide(&w, "t-2", "platform", TOPICS[0]).await;
    let (from, to) = (nid("engineering"), nid("finance"));
    let invoices = "We agreed to pay vendor invoices within 30 days.";
    let invoices = w.say("slack", "t-3", "payments", invoices).await;
    w.engine.run_pipeline().await.unwrap();

    let mut line = on_main(&w, &id).await.pointer;
    line.see_also = vec![other];
    let take = edit_cards(&w, &from, |file| drop(file.take(&id)));
    let put = edit_cards(&w, &to, |file| file.put(line.clone()));
    let changes = vec![take.await, put.await];
    let first = open_by_hand(&w, "move-and-change", changes).await;
    w.settle().await;
    assert_eq!(node_in_git(&w, &id_of(&w, &invoices).await).await, to);
    let last = newest(&w, &first).await;
    let why = w.forge.comments(&first);
    assert_ne!(last.id, first, "it was built again: {why:?}");
    assert_eq!(last.state, PrState::Merged);
    let now = on_main(&w, &id).await;
    assert_eq!((now.node, now.pointer), (to, line));
    assert_whole(&w).await;
}

/// Without any node there is no place for a card, and all work would wait.
#[tokio::test]
async fn the_tree_keeps_its_last_node() {
    let people = levels(&[("L3", "approve: [ai:main, human:leads]")]);
    let w = World::with(Setup::default().levels(&people)).await;
    let admin = World::admin();
    let remove = async |ids: &[&str]| {
        let ids = ids.iter().map(|id| nid(id)).collect();
        w.engine.propose_nodes(&admin, vec![], ids, "tidy up").await
    };
    let last = "the tree must keep at least one node";
    let all = remove(&["engineering", "finance", "people"]).await;
    let error = all.unwrap_err().to_string();
    assert!(error.contains(last), "{error}");

    // Each of these two is fine without the other one.
    let mut prs = Vec::new();
    for ids in [&["engineering", "finance"][..], &["people"]] {
        prs.push(remove(ids).await.unwrap());
    }
    w.engine.run_review().await.unwrap();
    for pr in &prs {
        let lead = lead();
        let yes = w.engine.approve_change(&lead, pr, true, "fine").await;
        yes.unwrap();
    }
    w.settle().await;
    // A person tries it in the forge.
    let path = node_file(&nid("people"), &nid("people"));
    let content = None;
    prs.push(open_by_hand(&w, "last", vec![FileChange { path, content }]).await);
    w.settle().await;
    let mut states = Vec::new();
    for pr in &prs {
        states.push(w.store.get_pr(pr).await.unwrap().unwrap().state);
    }
    let closed = PrState::Closed;
    assert_eq!(states, [PrState::Merged, closed, closed]);
    for pr in &prs[1..] {
        let why = w.forge.comments(pr).join("\n");
        assert!(why.contains(last), "{why}");
    }
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    assert_eq!(node_in_git(&w, &id).await, nid("people"));
    assert_whole(&w).await;
}

/// A person changes the tree in the forge. The line of a deleted card counts
/// too: in a node with child nodes nobody would find it.
#[tokio::test]
async fn a_change_by_hand_takes_deleted_cards_along() {
    let w = World::new().await;
    let id = decide(&w, "t-1", "payments", &timeout("10s")).await;
    delete(&w, &id).await;
    let (from, to) = (nid("engineering"), nid("eng-web"));
    let child = node("eng-web", Some("engineering"), "Browsers", "Web pages.");
    let add = FileChange {
        path: node_file(&from, &to),
        content: Some(node_bytes(&child)),
    };
    let first = open_by_hand(&w, "left-behind", vec![add.clone()]).await;
    assert_eq!(w.engine.run_review().await.unwrap().rejected, [&*first]);
    let why = w.forge.comments(&first).join("\n");
    let left = format!("node engineering gets child nodes but still holds cards: {id}");
    assert!(why.contains(&left), "{why}");

    let mut line = None;
    let take = edit_cards(&w, &from, |file| line = file.take(&id)).await;
    let mut file = CardsFile::default();
    file.put(line.unwrap());
    let put = FileChange {
        path: cards_file(&from, &to),
        content: Some(file.to_bytes()),
    };
    let second = open_by_hand(&w, "taken-along", vec![add, take, put]).await;
    assert_eq!(w.engine.run_review().await.unwrap().merged, [&*second]);
    assert_eq!(node_in_git(&w, &id).await, to);
    assert_whole(&w).await;
}

/// Nobody sees a deleted card. So a node with nothing else counts as empty.
#[tokio::test]
async fn a_node_can_go_when_its_last_card_is_deleted() {
    let mut nodes = seed();
    let apis = node("eng-apis", Some("engineering"), "APIs", "The payment API.");
    let legal = node("legal", None, "Legal", "Contracts and licenses.");
    nodes.extend([apis.clone(), legal.clone()]);
    let w = World::with(Setup {
        nodes: Some(nodes),
        ..Setup::default()
    })
    .await;
    let admin = World::admin();
    let change = async |put: Vec<_>, remove: Vec<_>| {
        let pr = w.engine.propose_nodes(&admin, put, remove, "tidy up");
        let pr = pr.await?;
        w.settle().await;
        let record = w.store.get_pr(&pr).await?.unwrap();
        assert_eq!(record.state, PrState::Merged, "{:?}", w.forge.comments(&pr));
        assert_whole(&w).await;
        Ok::<_, ygg_core::Error>(())
    };
    let api = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let text = "We decided to renew the contracts and licenses in March.";
    let contract = decide(&w, "t-2", "legal", text).await;
    assert_eq!(node_in_git(&w, &api).await, nid("eng-apis"));
    assert_eq!(node_in_git(&w, &contract).await, nid("legal"));
    for id in ["eng-apis", "legal"] {
        let error = change(vec![], vec![nid(id)]).await.unwrap_err().to_string();
        assert!(
            error.contains(&format!("node {id} still holds cards")),
            "{error}"
        );
    }

    delete(&w, &api).await;
    delete(&w, &contract).await;
    // They go to another leaf. The parent is none as long as the node is there.
    change(vec![], vec![nid("eng-apis")]).await.unwrap();
    assert_eq!(node_in_git(&w, &api).await, nid("finance"));
    let taxes = node("fin-taxes", Some("finance"), "Taxes", "Taxes and customs.");
    change(vec![taxes], vec![]).await.unwrap();
    assert_eq!(node_in_git(&w, &api).await, nid("fin-taxes"));
    change(vec![], vec![nid("legal")]).await.unwrap();
    assert_eq!(node_in_git(&w, &contract).await, nid("engineering"));
}

/// Two nodes go at the same time. The line of a deleted card goes from each of
/// them to the other one, because that is the nearest place.
#[tokio::test]
async fn two_nodes_with_deleted_cards_can_go_at_the_same_time() {
    let mut nodes = seed();
    let apis = node("eng-apis", Some("engineering"), "APIs", "The payment API.");
    let gate = "Deploy the gateway service, canary releases.";
    let deploys = node("eng-deploys", Some("engineering"), "Deploys", gate);
    nodes.extend([apis, deploys]);
    let w = World::with(Setup {
        nodes: Some(nodes),
        ..Setup::default()
    })
    .await;
    let api = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let deploy = decide(&w, "t-2", "platform", TOPICS[0]).await;
    let places = [(&api, "eng-apis"), (&deploy, "eng-deploys")];
    for (card, node) in places {
        assert_eq!(node_in_git(&w, card).await, nid(node));
        delete(&w, card).await;
    }
    let admin = World::admin();
    let mut prs = Vec::new();
    for (_, id) in places {
        let gone = vec![nid(id)];
        let pr = w.engine.propose_nodes(&admin, vec![], gone, "tidy up");
        prs.push(pr.await.unwrap());
    }
    w.settle().await;
    for pr in &prs {
        let why = w.forge.comments(pr);
        assert_eq!(newest(&w, pr).await.state, PrState::Merged, "{why:?}");
    }
    assert_eq!(w.notices.count("change_dropped"), 0);
    let tree = main_branch(&w).await.nodes;
    assert_eq!(tree.len(), seed().len());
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

/// What a person changes in Git was compared with nothing: a card that comes
/// back after a newer decision, and a proposal that is decided there.
#[tokio::test]
async fn what_a_person_makes_count_in_git_is_compared() {
    let w = World::new().await;
    let old = decide(&w, "t-1", "payments", &timeout("10s")).await;
    let there = on_main(&w, &old).await;
    let take = edit_cards(&w, &there.node, |file| {
        file.take(&old);
    });
    let pr = open_by_hand(&w, "take-out", vec![take.await]).await;
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    w.clock.advance(Duration::hours(1));
    let new = decide(&w, "t-2", "payments", &timeout("15s")).await;
    let put = edit_cards(&w, &there.node, |file| file.put(there.pointer.clone()));
    let pr = open_by_hand(&w, "put-back", vec![put.await]).await;
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    let by = on_main(&w, &old).await.pointer.superseded_by;
    assert_eq!(by.as_ref(), Some(&new));
    assert_eq!(answers(&w).await, ["15s"]);

    w.clock.advance(Duration::hours(1));
    let idea = "We propose to set the payment API timeout to 20s.";
    let idea = decide(&w, "t-3", "payments", idea).await;
    let there = on_main(&w, &idea).await;
    assert_eq!(there.pointer.status, CardStatus::Proposed);
    let yes = edit_cards(&w, &there.node, |file| {
        file.put(Pointer {
            review_by: None,
            status: CardStatus::Active,
            ..there.pointer.clone()
        });
    });
    let pr = open_by_hand(&w, "decided", vec![yes.await]).await;
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    assert_eq!(on_main(&w, &new).await.pointer.superseded_by, Some(idea));
    assert_eq!(answers(&w).await, ["20s"]);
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

/// A card does not count for a moment, and a newer decision is read at this
/// time. The older card counts again before the newer one is merged: nobody
/// compared the two yet.
#[tokio::test]
async fn a_card_from_an_open_pull_request_is_compared_with_one_that_came_back() {
    for back in ["at once", "with a pull request", "off the record"] {
        let w = World::with(people_look()).await;
        let admin = World::admin();
        w.say("slack", "t-1", "payments", &timeout("10s")).await;
        say_yes(&w, None).await;
        let old = id_of(&w, "slack:t-1").await;
        if back == "off the record" {
            w.say("slack", "t-2", "payments", &changed("12s")).await;
            say_yes(&w, None).await;
            let by = on_main(&w, &old).await.pointer.superseded_by;
            assert_eq!(by, Some(id_of(&w, "slack:t-2").await));
        } else {
            w.engine.quarantine(&admin, &old, "check it").await.unwrap();
        }
        if back == "with a pull request" {
            say_yes(&w, None).await;
        }
        w.say("slack", "t-9", "payments", &changed("15s")).await;
        w.engine.run_pipeline().await.unwrap();
        w.clock.advance(Duration::minutes(1));
        if back == "off the record" {
            let person = Actor::member("emp-1");
            let gone = w.engine.off_the_record(&person, "slack", "t-2").await;
            gone.unwrap();
        } else {
            let end = w.engine.release_quarantine(&admin, &old, "fine").await;
            assert_eq!(end.unwrap().is_some(), back == "with a pull request");
        }
        the_newest_waits_and_then_replaces(&w, &old, back).await;
    }
}

/// The values of the timeout that count, without the card about [`RETRY`].
async fn timeouts(w: &World) -> Vec<String> {
    let mut values = answers(w).await;
    values.retain(|value| value != "once");
    values
}

/// The older decision counts, and the newest event `t-9` waits for people. When
/// they say yes, only the newest one counts.
async fn the_newest_waits_and_then_replaces(w: &World, old: &CardId, case: &str) {
    say_yes(w, Some("slack:t-9")).await;
    assert_eq!(timeouts(w).await, ["10s"], "{case}: the older one counts");
    let waits = carded(w, "slack:t-9").await.1.unwrap();
    let waits = w.store.get_pr(&waits).await.unwrap().unwrap();
    assert_eq!(waits.state, PrState::Open, "{case}");
    say_yes(w, None).await;
    let new = id_of(w, "slack:t-9").await;
    let by = on_main(w, old).await.pointer.superseded_by;
    assert_eq!(by, Some(new), "{case}");
    assert_eq!(timeouts(w).await, ["15s"], "{case}");
    assert_whole(w).await;
}

/// The same when the card is hidden or shown in the middle of a pass. The
/// models can read for a long time.
#[tokio::test]
async fn a_card_that_was_hidden_in_the_middle_of_a_pass_is_compared_later() {
    for hidden in ["with a pull request", "before the pass"] {
        let mut w = World::with(people_look()).await;
        let faults = w.with_outages().await;
        let admin = World::admin();
        w.say("slack", "t-0", "payments", RETRY).await;
        w.say("slack", "t-1", "payments", &timeout("10s")).await;
        say_yes(&w, None).await;
        let (old, similar) = (id_of(&w, "slack:t-1").await, id_of(&w, "slack:t-0").await);
        let merges = hidden == "with a pull request";
        // Before the search for similar cards, or right after that.
        let stopped = if merges {
            faults.stop_at("find_source_by_hash")
        } else {
            w.engine.quarantine(&admin, &old, "check it").await.unwrap();
            faults.stop_at(format!("get_card {similar:?}"))
        };
        w.say("slack", "t-9", "payments", &changed("15s")).await;
        let engine = w.engine.clone();
        let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
        stopped.came().await;
        if merges {
            w.engine.quarantine(&admin, &old, "check it").await.unwrap();
            for _ in 0..3 {
                for pr in w.engine.run_review().await.unwrap().waiting {
                    vote(&w, &pr).await;
                }
            }
            let status = on_main(&w, &old).await.pointer.status;
            assert_eq!(status, CardStatus::Quarantined);
        } else {
            let end = w.engine.release_quarantine(&admin, &old, "fine").await;
            assert_eq!(end.unwrap(), None);
            w.engine.run_review().await.unwrap();
            // It does not know that a pass works at this moment.
            w.engine.run_upkeep().await.unwrap();
        }
        assert!(w.store.kv_list("quarantine").await.unwrap().is_empty());
        stopped.go();
        assert_eq!(pass.await.unwrap().prs.len(), 1);
        if merges {
            let end = w.engine.release_quarantine(&admin, &old, "fine").await;
            assert!(end.unwrap().is_some());
        }
        the_newest_waits_and_then_replaces(&w, &old, hidden).await;
    }
}

/// The last comparison before a merge does not see a card that is hidden then.
/// The change does not merge after that: somebody pulls the emergency stop. So
/// this comparison does not count for the card when it is shown again.
#[tokio::test]
async fn a_card_that_is_hidden_at_the_last_look_is_compared_later() {
    let main = SlowWriter::new(0);
    main.set("10s", Trouble::Unsupported);
    let mut w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..people_look()
    })
    .await;
    let faults = w.with_outages().await;
    let admin = World::admin();
    w.say("slack", "t-1", "payments", &timeout("10s")).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let old = hold.cards[0].id.clone();
    w.clock.advance(Duration::hours(1));
    w.say("slack", "t-9", "payments", &changed("15s")).await;
    w.engine.run_pipeline().await.unwrap();
    // The older one comes after the newer one was compared.
    let release = w.engine.resolve_hold(&admin, &hold.id, true, "I was there");
    release.await.unwrap();
    say_yes(&w, Some("slack:t-9")).await;
    assert_eq!(answers(&w).await, ["10s"]);
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    let hidden = w.engine.quarantine(&admin, &old, "check it").await;
    assert_eq!(hidden.unwrap(), None, "for now only a note");

    let pr = carded(&w, "slack:t-9").await.1.unwrap();
    vote(&w, &pr).await;
    let compares = faults.stop_at("search_vector");
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await.unwrap() });
    compares.came().await;
    let stop = async |on: bool| {
        let stop = w.engine.emergency_stop(&admin, "merge", on, "a test");
        stop.await.unwrap();
    };
    stop(true).await;
    compares.go();
    assert_eq!(pass.await.unwrap().waiting, [pr]);
    stop(false).await;
    let end = w.engine.release_quarantine(&admin, &old, "fine").await;
    assert_eq!(end.unwrap(), None);
    say_yes(&w, None).await;
    let new = id_of(&w, "slack:t-9").await;
    assert_eq!(on_main(&w, &old).await.pointer.superseded_by, Some(new));
    assert_eq!(answers(&w).await, ["15s"]);
    assert_whole(&w).await;
}

/// The quarantine of a card ends while the last comparison before a merge goes
/// on. This comparison began without the card, so it does not count for it.
#[tokio::test]
async fn a_card_that_is_shown_during_the_last_look_is_compared_later() {
    let mut w = World::with(people_look()).await;
    let faults = w.with_outages().await;
    let admin = World::admin();
    w.say("slack", "t-1", "payments", &timeout("10s")).await;
    say_yes(&w, None).await;
    let old = id_of(&w, "slack:t-1").await;
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    let hidden = w.engine.quarantine(&admin, &old, "check it").await;
    assert_eq!(hidden.unwrap(), None, "for now only a note");
    w.say("slack", "t-9", "payments", &changed("15s")).await;
    w.engine.run_pipeline().await.unwrap();
    let pr = carded(&w, "slack:t-9").await.1.unwrap();
    // Another change merges, so this one is compared once more at the end.
    let other = "We decided to close the office on Fridays.";
    w.say("slack", "t-5", "people", other).await;
    w.engine.run_pipeline().await.unwrap();
    vote(&w, &carded(&w, "slack:t-5").await.1.unwrap()).await;
    assert_eq!(w.engine.run_review().await.unwrap().merged.len(), 1);

    vote(&w, &pr).await;
    let compares = faults.stop_at("search_vector");
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await.unwrap() });
    compares.came().await;
    let stop = async |on: bool| {
        let stop = w.engine.emergency_stop(&admin, "merge", on, "a test");
        stop.await.unwrap();
    };
    stop(true).await;
    let end = w.engine.release_quarantine(&admin, &old, "fine").await;
    assert_eq!(end.unwrap(), None);
    compares.go();
    assert!(pass.await.unwrap().waiting.contains(&pr));
    stop(false).await;
    say_yes(&w, None).await;
    let new = id_of(&w, "slack:t-9").await;
    assert_eq!(on_main(&w, &old).await.pointer.superseded_by, Some(new));
    assert_eq!(timeouts(&w).await, ["15s"]);
    assert_whole(&w).await;
}

/// The card counts again, but it has no vector at this moment. A comparison
/// would miss it, so the change waits.
#[tokio::test]
async fn a_change_waits_for_the_vector_of_a_card_that_came_back() {
    let mut w = World::with(people_look()).await;
    let admin = World::admin();
    w.say("slack", "t-1", "payments", &timeout("10s")).await;
    say_yes(&w, None).await;
    let old = id_of(&w, "slack:t-1").await;
    w.engine.quarantine(&admin, &old, "check it").await.unwrap();
    w.say("slack", "t-9", "payments", &changed("15s")).await;
    w.engine.run_pipeline().await.unwrap();
    let end = w.engine.release_quarantine(&admin, &old, "fine").await;
    assert_eq!(end.unwrap(), None);
    say_yes(&w, Some("slack:t-9")).await;
    let text = on_main(&w, &old).await.pointer.hash;
    w.edit_store(|all| all["versions"][text.as_str()]["embedding"] = json!([]))
        .await;
    let pr = carded(&w, "slack:t-9").await.1.unwrap();
    vote(&w, &pr).await;
    assert_eq!(w.engine.run_review().await.unwrap().waiting, [pr]);
    say_yes(&w, None).await;
    let new = id_of(&w, "slack:t-9").await;
    assert_eq!(on_main(&w, &old).await.pointer.superseded_by, Some(new));
    assert_whole(&w).await;
}

/// A change can wait for days. So long nobody forgets which cards came back in
/// the meantime.
#[tokio::test]
async fn a_card_that_came_back_is_noted_until_all_older_changes_end() {
    let w = World::with(people_look()).await;
    let admin = World::admin();
    w.say("slack", "t-1", "payments", &timeout("10s")).await;
    say_yes(&w, None).await;
    let old = id_of(&w, "slack:t-1").await;
    w.engine.quarantine(&admin, &old, "check it").await.unwrap();
    w.say("slack", "t-9", "payments", &changed("15s")).await;
    w.engine.run_pipeline().await.unwrap();
    let end = w.engine.release_quarantine(&admin, &old, "fine").await;
    assert_eq!(end.unwrap(), None);
    days_of_upkeep(&w, 6).await;
    let noted = async || w.store.kv_list("shown").await.unwrap().len();
    assert_eq!(noted().await, 1);
    the_newest_waits_and_then_replaces(&w, &old, "after days").await;
    assert_eq!(noted().await, 1, "a pass can have begun before that");
    days_of_upkeep(&w, 6).await;
    assert_eq!(noted().await, 0);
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

/// Somebody decides a proposal, the reviewer finds no proof for that, and the
/// owner says that it is right. So the proposal is a decision now, also when it
/// ran out in the meantime. As a proposal it only named the other decisions.
/// Now one of them is the newest.
#[tokio::test]
async fn a_proposal_is_decided_when_its_owner_releases_the_decision() {
    for (newer, ran_out) in [(false, false), (true, false), (false, true), (true, true)] {
        let main = SlowWriter::new(0);
        let short = "proposed: { review_days: 3 }";
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default().settings(short)
        })
        .await;
        let first = decide(&w, "t-1", "payments", &timeout("8s")).await;
        let idea = "We propose to set the payment API timeout to 10s.";
        let idea = decide(&w, "t-2", "payments", idea).await;
        assert_eq!(
            on_main(&w, &idea).await.pointer.status,
            CardStatus::Proposed
        );
        main.set("10s", Trouble::Unsupported);
        w.clock.advance(Duration::hours(1));
        w.say("slack", "t-3", "payments", &timeout("10s")).await;
        w.settle().await;
        main.trouble.lock().unwrap().clear();
        let hold = w.store.list_holds().await.unwrap().remove(0);
        assert_eq!(hold.cards[0].id, idea);
        w.clock.advance(Duration::hours(1));
        let last = match newer {
            true => Some(decide(&w, "t-4", "payments", &changed("15s")).await),
            false => None,
        };
        if ran_out {
            days_of_upkeep(&w, 5).await;
            let out = on_main(&w, &idea).await.pointer.status;
            assert_eq!(out, CardStatus::Superseded);
        }
        let admin = World::admin();
        let release = w.engine.resolve_hold(&admin, &hold.id, true, "I was there");
        release.await.unwrap();
        w.settle().await;
        let case = format!("newer: {newer}, ran out: {ran_out}");
        let decided = on_main(&w, &idea).await;
        assert_eq!(sources(&decided), ["slack:t-2", "slack:t-3"], "{case}");
        assert_eq!(decided.pointer.review_by, None, "{case}");
        assert_eq!(decided.pointer.note, None, "{case}");
        assert_eq!(decided.pointer.superseded_by, last, "{case}");
        let replaced = on_main(&w, &first).await.pointer.superseded_by;
        assert_eq!(replaced, Some(last.unwrap_or(idea)), "{case}");
        let counts = if newer { "15s" } else { "10s" };
        assert_eq!(answers(&w).await, [counts], "{case}");
        assert_whole(&w).await;
    }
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

/// The title of a rule does not tell all that it is about. So a decision model that
/// reads meaning also gets a card that is only nearly similar to it.
#[tokio::test]
async fn a_rule_is_compared_with_a_card_that_is_nearly_similar() {
    let rule = |topic: &str| format!("Each {topic} has a payment API timeout of 5s.");
    for (semantic, topic, status) in [
        (true, "call", CardStatus::Conflict),
        (true, "unrelated-topic", CardStatus::Active),
        (false, "call", CardStatus::Active),
    ] {
        let w = World::with(Setup {
            semantic,
            ..always_a_conflict()
        })
        .await;
        decide(&w, "t-1", "payments", &timeout("10s")).await;
        let old = card_of(&w, "slack:t-1").await.content;
        let title = "Rule for everybody";
        let why = "Long waits.";
        w.log("emp-1", "platform", "d-1", title, &rule(topic), why)
            .await;
        w.settle().await;
        let new = card_of(&w, "harness:d-1").await.content;
        let texts = [old.search_text(), new.search_text()];
        let vectors = HashEmbedder.embed(&texts).await.unwrap();
        let similar = cosine(&vectors[0], &vectors[1]);
        let threshold = HashEmbedder.duplicate_threshold();
        assert!((0.8 * threshold..threshold).contains(&similar), "{similar}");
        for key in ["slack:t-1", "harness:d-1"] {
            assert_eq!(status_of(&w, key).await, status, "{semantic} {topic}");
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
