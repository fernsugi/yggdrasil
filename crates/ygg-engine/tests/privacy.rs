//! Text that must be gone. After an event is taken off the record, and after a
//! card is deleted, nothing of it is left: not in the store, not in a pull
//! request, not in a notice that goes out later. What other events said stays.

mod common;

use async_trait::async_trait;
use common::flaky::{Faults, FlakyStore, Stopped};
use common::*;
use futures::future::{BoxFuture, join_all};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use ygg_core::card::{CardContent, CardRecord, CardStatus, Draft, DraftStatus, Pointer};
use ygg_core::event::{Event, HintAction, Hints, Link};
use ygg_core::ids::NodeId;
use ygg_core::ports::{
    Answer, AuditQuery, Brief, Clock, Comparison, Decider, Embedder, Forge, Hold, HoldReason,
    Merged, NewPr, Notice, PrInfo, PrKind, PrRecord, PrState, Question, Queue, Relation,
    SourceOutcome, Store, Verdict, Writer,
};
use ygg_core::repo::{CardsFile, FileChange, node_bytes};
use ygg_core::tree::{cards_file, node_file};
use ygg_core::{CardId, Error, Result};
use ygg_engine::Actor;
use ygg_store::MemoryStore;

const KEY: &str = "google-meet:rec-1";
/// A second decision next to the one of `TIMEOUT`.
const INVOICES: &str = "We agreed to pay vendor invoices within 30 days.";

/// A person must approve what changes a merged card.
fn people_decide() -> Setup {
    Setup::default().levels(&levels(&[("L1", "approve: [ai:main, human:leads]")]))
}

/// A person approves everything that waits, until nothing does.
async fn approve_all(w: &World) {
    for _ in 0..6 {
        w.settle().await;
        let waiting = w.engine.run_review().await.unwrap().waiting;
        if waiting.is_empty() {
            return;
        }
        for pr in waiting {
            vote(w, &pr).await;
        }
    }
    panic!("something always waits");
}

/// The writer does not see that two cards say the same until it is told so.
/// The sweep of upkeep finds them after that.
async fn blind(setup: Setup) -> (World, Arc<Script>) {
    let (writer, script) = ScriptedWriter::new("test/writer");
    *script.relation.lock().unwrap() = Some(Relation::Different);
    let writer = Some(writer as Arc<dyn Writer>);
    (World::with(Setup { writer, ..setup }).await, script)
}

fn see_again(script: &Script) {
    *script.relation.lock().unwrap() = None;
}

/// Two merged cards that say the same.
async fn two_equal_cards(setup: Setup) -> World {
    let (w, script) = blind(setup).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    w.clock.advance(chrono::Duration::hours(5));
    w.say("slack", "t-9", "payments", AGAIN).await;
    approve_all(&w).await;
    see_again(&script);
    w
}

/// Somebody confirms a card.
fn confirmation(w: &World, key: &str, card: &CardId) -> Event {
    let mut event = of(w, key, &["emp-1"], &format!("I confirm {card}."));
    event.links.clear();
    event.hints = Some(Hints {
        action: HintAction::Confirm,
        card: Some(card.clone()),
        ..Default::default()
    });
    event
}

/// Nothing merges while this is on.
async fn stop_merges(w: &World, on: bool) {
    let admin = World::admin();
    let done = w.engine.emergency_stop(&admin, "merge", on, "test").await;
    done.unwrap();
}

/// Every place that holds this word, by name.
async fn traces(w: &World, word: &str) -> Vec<String> {
    let mut out = Vec::new();
    let all = w.everything().await;
    let mut json = serde_json::Deserializer::from_str(&all).into_iter::<Value>();
    look("store", &json.next().unwrap().unwrap(), word, &mut out);
    let mut id = 1;
    while let Ok(info) = w.forge.get_pr(&id.to_string()).await {
        let comments = w.forge.comments(&info.id).join("\n");
        let body = w.forge.body(&info.id).unwrap();
        for (what, text) in [
            ("title", info.title),
            ("text", body),
            ("comments", comments),
        ] {
            if text.contains(word) {
                out.push(format!("pull request {id}, {what}: {text}"));
            }
        }
        id += 1;
    }
    out
}

fn look(at: &str, value: &Value, word: &str, out: &mut Vec<String>) {
    match value {
        Value::String(s) if s.contains(word) => out.push(format!("{at}: {s}")),
        Value::Array(list) => {
            for (i, v) in list.iter().enumerate() {
                look(&format!("{at}[{i}]"), v, word, out);
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                if k.contains(word) {
                    out.push(format!("{at}: the key {k}"));
                }
                look(&format!("{at}.{k}"), v, word, out);
            }
        }
        _ => {}
    }
}

async fn assert_nowhere(w: &World, word: &str) {
    let left = traces(w, word).await;
    assert!(left.is_empty(), "{word:?} is still there: {left:#?}");
}

// What other events said stays.

#[tokio::test]
async fn a_source_that_waits_gives_its_own_card_when_the_card_goes() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    stop_merges(&w, true).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.cycle().await;
    // Two events in one pull request. Only the first one is about this card.
    w.say("slack", "t-1", "payments", AGAIN).await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.cycle().await;
    stop_merges(&w, false).await;
    w.settle().await;
    assert_eq!(sources(&card_of(&w, "slack:t-1").await), ["slack:t-1"]);
    assert_eq!(sources(&card_of(&w, "slack:t-2").await), ["slack:t-2"]);
}

#[tokio::test]
async fn an_update_that_waits_survives_the_deletion_of_the_old_card() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let old = card_of(&w, "slack:t-1").await.content.id;
    stop_merges(&w, true).await;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &old, "privacy request");
    gone.await.unwrap();
    w.say("slack", "t-2", "payments", NEWER).await;
    w.cycle().await;
    stop_merges(&w, false).await;
    w.settle().await;
    assert!(card(&w, &old).await.is_none());
    let new = card_of(&w, "slack:t-2").await;
    assert_eq!(new.pointer.status, CardStatus::Active);
}

/// The change that replaces a card shows the old text next to the new one. The
/// old card goes, and the change still waits for a person.
#[tokio::test]
async fn an_open_change_does_not_show_a_card_that_is_deleted_since() {
    for whole in [true, false] {
        let w = World::with(people_decide()).await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        let old = card_of(&w, KEY).await.content.id;
        w.say("slack", "t-2", "payments", NEWER).await;
        w.settle().await;
        let waits = carded(&w, "slack:t-2").await.1.unwrap();
        let body = || w.forge.body(&waits).unwrap();
        assert!(body().contains("slow calls blocked"), "{}", body());

        if whole {
            let admin = World::admin();
            let gone = w.engine.request_deletion(&admin, &old, "privacy request");
            gone.await.unwrap();
        } else {
            ask(&w, "emp-1", KEY).await.unwrap();
        }
        let waiting = w.engine.run_review().await.unwrap().waiting;
        let gone = waiting.iter().find(|pr| **pr != waits).unwrap();
        vote(&w, gone).await;
        w.engine.run_review().await.unwrap();
        assert!(card(&w, &old).await.is_none());
        w.engine.run_review().await.unwrap();
        assert_nowhere(&w, "slow calls blocked").await;
        let record = w.store.get_pr(&waits).await.unwrap().unwrap();
        assert_eq!(record.state, PrState::Open);
        let told = "A card that was named here before is deleted now.";
        assert!(body().contains(told), "{}", body());
        assert!(body().contains("15s"), "{}", body());
        approve_all(&w).await;
        let new = card_of(&w, "slack:t-2").await;
        assert_eq!(new.pointer.status, CardStatus::Active);
    }
}

/// The answers of the reviewers are kept for the next look at a change. They
/// can quote what a merged card said before.
#[tokio::test]
async fn what_a_reviewer_quoted_from_a_deleted_card_goes_too() {
    let levels = levels(&[("L2", "approve: [human:leads]")]);
    let (strict, script) = ScriptedWriter::new("test/strict");
    let names = ["main", "judge", "judge-2"];
    let reviewers = names.map(|n| (n.to_string(), strict.clone() as Arc<dyn Writer>));
    let w = World::with(Setup {
        reviewers: Some(reviewers.into()),
        ..Setup::default().levels(&levels)
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let old = card_of(&w, KEY).await.content.id;
    // It reads what the decision was before, and does not like it.
    let quote = "slow calls blocked";
    script.bad_changes.lock().unwrap().push(quote.into());
    w.say("slack", "t-2", "payments", NEWER).await;
    w.settle().await;
    let waits = carded(&w, "slack:t-2").await.1.unwrap();
    let record = w.store.get_pr(&waits).await.unwrap().unwrap();
    assert_eq!((record.state, record.level.as_str()), (PrState::Open, "L2"));
    assert!(
        traces(&w, quote)
            .await
            .iter()
            .any(|at| at.contains("asked"))
    );

    script.bad_changes.lock().unwrap().clear();
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &old, "privacy request");
    gone.await.unwrap();
    w.settle().await;
    assert!(card(&w, &old).await.is_none());
    let record = w.store.get_pr(&waits).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Open, "it still waits for the leads");
    assert_nowhere(&w, quote).await;
    approve_all(&w).await;
    let new = card_of(&w, "slack:t-2").await;
    assert_eq!(new.pointer.status, CardStatus::Active);
}

#[tokio::test]
async fn two_decisions_on_one_topic_can_go_at_the_same_time() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("google-meet", "rec-1", "payments", NEWER).await;
    w.settle().await;
    ask(&w, "emp-1", "slack:t-1").await.unwrap();
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert_eq!(w.notices.count("off_the_record_refused"), 0);
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "payment API timeout").await;
}

#[tokio::test]
async fn the_same_text_from_two_tools_can_go_at_the_same_time() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("zoom", "z-9", "payments", TIMEOUT).await;
    w.settle().await;
    ask(&w, "emp-1", KEY).await.unwrap();
    ask(&w, "emp-1", "zoom:z-9").await.unwrap();
    w.settle().await;
    assert_nowhere(&w, "payment API timeout").await;
    // Nobody refused anything.
    assert_eq!(w.notices.count("off_the_record_refused"), 0);
}

#[tokio::test]
async fn a_duplicate_that_was_merged_while_the_removal_waits_counts_again() {
    let w = two_equal_cards(people_decide()).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    let removal = w.engine.run_review().await.unwrap().waiting.remove(0);
    let sweep = w.engine.run_upkeep().await.unwrap().prs.remove(0);
    w.settle().await;
    vote(&w, &sweep).await;
    w.settle().await;
    let old = card_of(&w, KEY).await;
    assert_eq!(sources(&old), [KEY, "slack:t-9"]);
    // The removal has to change the other card too by now. Nobody has seen
    // that, so it is another pull request.
    let now = w.engine.run_review().await.unwrap().waiting;
    assert_eq!(now.len(), 1);
    assert_ne!(now[0], removal);
    approve_all(&w).await;
    assert!(card(&w, &old.content.id).await.is_none());
    let new = card_of(&w, "slack:t-9").await;
    assert_eq!(new.pointer.status, CardStatus::Active);
    assert_eq!(new.pointer.superseded_by, None);
}

#[tokio::test]
async fn a_newer_decision_that_came_while_the_removal_waits_stays_the_newest() {
    let w = World::with(people_decide()).await;
    for (key, text) in [("slack:t-1", TIMEOUT), (KEY, NEWER)] {
        w.send(of(&w, key, &["emp-1"], text)).await;
        approve_all(&w).await;
    }
    ask(&w, "emp-1", KEY).await.unwrap();
    w.engine.run_review().await.unwrap();
    w.send(of(&w, "slack:t-3", &["emp-1"], LATER)).await;
    let update = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.settle().await;
    vote(&w, &update).await;
    approve_all(&w).await;
    let (first, last) = (
        card_of(&w, "slack:t-1").await,
        card_of(&w, "slack:t-3").await,
    );
    assert_eq!(last.pointer.status, CardStatus::Active);
    assert_eq!(first.pointer.status, CardStatus::Superseded);
    assert_eq!(first.pointer.superseded_by, Some(last.content.id));
}

#[tokio::test]
async fn a_conflict_that_came_while_the_removal_waits_ends_with_it() {
    let w = World::with(people_decide()).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.engine.run_review().await.unwrap();
    let other = "We decided the payment API timeout is 60s for all services.";
    w.say("slack", "t-1", "platform", other).await;
    w.settle().await;
    let conflict = card_of(&w, "slack:t-1").await.pointer;
    assert_eq!(conflict.status, CardStatus::Conflict);
    approve_all(&w).await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    let left = card_of(&w, "slack:t-1").await.pointer;
    assert_eq!(left.status, CardStatus::Active);
    assert!(left.conflicts_with.is_empty());
}

#[tokio::test]
async fn the_second_of_two_equal_texts_keeps_its_decision() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("zoom", "z-9", "payments", TIMEOUT).await;
    w.settle().await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    // Nobody took the second event off the record.
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_eq!(sources(&card_of(&w, "zoom:z-9").await), ["zoom:z-9"]);
}

#[tokio::test]
async fn the_same_text_counts_right_after_its_first_card_was_deleted() {
    let mut w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let old = card_of(&w, KEY).await.content.id;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &old, "wrong").await;
    let pr = w.forge.get_pr(&gone.unwrap()).await.unwrap();
    let done = w.forge.merge(&pr, "by hand").await;
    assert!(matches!(done.unwrap(), Merged::Done(_)));
    // The store follows at the start. The merge bot has not cleaned up yet.
    w.restart(w.store.clone()).await;
    w.say("zoom", "z-9", "payments", TIMEOUT).await;
    w.engine.run_pipeline().await.unwrap();
    w.settle().await;
    assert_eq!(sources(&card_of(&w, "zoom:z-9").await), ["zoom:z-9"]);
}

/// The card is deleted, or its event goes, or an event that said the same.
#[tokio::test]
async fn a_change_that_a_person_merged_does_not_tell_what_was_deleted_since() {
    for goes in [None, Some(KEY), Some("slack:t-9")] {
        let mut w = World::new().await;
        w.say("google-meet", "rec-1", "payments", CANARY).await;
        w.settle().await;
        let id = card_of(&w, KEY).await.content.id;
        if goes == Some("slack:t-9") {
            w.say("slack", "t-9", "payments", CANARY).await;
            w.settle().await;
        }
        let faults = w.with_outages().await;
        // The merge bot waits, because the event of this change is not on
        // record. A person does not wait.
        confirm(&w, &id).await;
        faults.lose("replace_source");
        w.engine.run_pipeline().await.unwrap();
        faults.clear();
        let pr = w.forge.open_prs().await.unwrap().remove(0);
        let mut record = w.store.get_pr(&pr.id).await.unwrap().unwrap();
        let note = "about canary releases, see https://slack.example/t-9";
        record.reasons.push(note.into());
        w.store.put_pr(&record).await.unwrap();
        let done = w.forge.merge(&pr, "by hand").await;
        assert!(matches!(done.unwrap(), Merged::Done(_)));

        if let Some(key) = goes {
            ask(&w, "emp-1", key).await.unwrap();
        } else {
            let admin = World::admin();
            let gone = w.engine.request_deletion(&admin, &id, "wrong");
            gone.await.unwrap();
        }
        for _ in 0..3 {
            w.engine.run_review().await.unwrap();
        }
        w.clock.advance(chrono::Duration::hours(2));
        w.settle().await;
        match card(&w, &id).await {
            Some(left) => {
                assert_eq!(sources(&left), [KEY]);
                assert_only_quoted(&w, "slack.example/t-9").await;
            }
            None => assert_only_quoted(&w, "canary").await,
        }
    }
}

#[tokio::test]
async fn two_requests_to_delete_one_card_leave_no_text() {
    let w = World::with(people_decide()).await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    let cards = carded(&w, KEY).await.0;
    let admin = World::admin();
    let mut prs = vec![];
    for why in ["a privacy request", "wrong"] {
        let asked = w.engine.request_deletion(&admin, &cards[0], why);
        prs.push(asked.await.unwrap());
    }
    w.settle().await;
    for pr in prs {
        let yes = "Yes, the canary must go.";
        let voted = w.engine.approve_change(&lead(), &pr, true, yes).await;
        voted.unwrap();
    }
    // The first one merges. Then the second one has nothing left to do.
    w.settle().await;
    assert_only_quoted(&w, "canary").await;
    // The card was deleted, not rejected.
    assert_eq!(carded(&w, KEY).await.0, cards);
}

#[tokio::test]
async fn an_update_that_waits_still_merges_after_a_link_is_gone() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("google-meet", "rec-1", "payments", AGAIN).await;
    w.settle().await;
    stop_merges(&w, true).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.cycle().await;
    w.say("slack", "t-2", "payments", NEWER).await;
    w.cycle().await;
    stop_merges(&w, false).await;
    for _ in 0..6 {
        w.cycle().await;
    }
    let waiting = w.forge.open_prs().await.unwrap();
    let comments: Vec<_> = waiting.iter().map(|pr| w.forge.comments(&pr.id)).collect();
    assert!(waiting.is_empty(), "{waiting:?}: {comments:#?}");
    let new = card_of(&w, "slack:t-2").await;
    assert_eq!(new.pointer.status, CardStatus::Active);
}

/// Someone changes pointers on the main branch by hand.
async fn by_hand(w: &World, change: impl Fn(&mut Pointer)) {
    let head = w.forge.head().await.unwrap().unwrap();
    let mut changes = Vec::new();
    for (path, _) in w.forge.list(&head).await.unwrap() {
        if !path.ends_with("cards.jsonl") {
            continue;
        }
        let file = w.forge.read(&head, &path).await.unwrap().unwrap();
        let mut file = CardsFile::parse(&file).unwrap();
        for mut p in file.iter().cloned().collect::<Vec<_>>() {
            change(&mut p);
            file.put(p);
        }
        changes.push(FileChange {
            path,
            content: Some(file.to_bytes()),
        });
    }
    let new = NewPr {
        branch: "by-hand/pointers".into(),
        base: head,
        title: "Pointers".into(),
        body: String::new(),
        message: "Pointers".into(),
        author: None,
        changes,
    };
    let pr = w.forge.open_pr(new).await.unwrap();
    w.forge.merge(&pr, "").await.unwrap();
    w.settle().await;
}

#[tokio::test]
async fn the_duplicates_of_a_duplicate_are_deleted_with_the_card() {
    let (w, _) = blind(Setup::default()).await;
    let texts = [
        TIMEOUT,
        AGAIN,
        "FYI the payment API timeout is 10s, as agreed.",
    ];
    let mut ids = Vec::new();
    for (n, text) in texts.iter().enumerate() {
        let id = format!("t-{n}");
        w.say("slack", &id, "payments", text).await;
        w.settle().await;
        ids.push(card_of(&w, &format!("slack:{id}")).await.content.id);
    }
    // The sweep found one after the other.
    by_hand(&w, |p| {
        let at = ids.iter().position(|id| *id == p.id).unwrap();
        if at > 0 {
            p.status = CardStatus::Superseded;
            p.superseded_by = Some(ids[at - 1].clone());
            p.note = Some("merged-duplicate".into());
        }
    })
    .await;

    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &ids[0], "wrong").await;
    gone.unwrap();
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "payment API timeout").await;
}

#[tokio::test]
async fn a_card_goes_with_the_older_one_that_it_was_merged_into() {
    let (w, script) = blind(Setup::default()).await;
    let mut ids = Vec::new();
    for (id, team, text) in [("t-1", "payments", TIMEOUT), ("t-2", "platform", AGAIN)] {
        w.say("slack", id, team, text).await;
        w.settle().await;
        w.clock.advance(chrono::Duration::hours(5));
        ids.push(card_of(&w, &format!("slack:{id}")).await.content.id);
    }
    see_again(&script);
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let merged = card(&w, &ids[1]).await.unwrap().pointer;
    assert_eq!(merged.superseded_by.as_ref(), Some(&ids[0]));

    // The older card has the links and the people of both, so it has to go
    // too. Who asks needs the right for that.
    for (team, may) in [("platform", false), ("payments", true)] {
        let owner = Actor::member("emp-5").with_groups([team]);
        let gone = w.engine.request_deletion(&owner, &ids[1], "wrong").await;
        assert_eq!(gone.is_ok(), may, "{team}: {gone:?}");
    }
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "payment API timeout").await;
}

// Nothing of the event is left.

#[tokio::test]
async fn the_same_text_from_another_tool_takes_its_people_and_links_along() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let mut second = of(&w, "zoom:z-9", &["emp-2", "emp-33"], TIMEOUT);
    second.links = vec![Link::new("recording", "https://files.example/z-9")];
    w.send(second).await;
    w.settle().await;
    ask(&w, "emp-33", "zoom:z-9").await.unwrap();
    w.settle().await;
    let card = card_of(&w, KEY).await;
    assert_eq!(sources(&card), [KEY]);
    assert_eq!(card.content.people, ["emp-1", "emp-2"]);
    let kinds: Vec<&str> = card.content.links.iter().map(|l| l.kind.as_str()).collect();
    assert_eq!(kinds, ["google-meet", "source"]);
}

#[tokio::test]
async fn the_second_of_two_equal_texts_can_go_after_the_first() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("google-meet", "rec-1", "payments", AGAIN).await;
    w.settle().await;
    w.send(of(&w, "zoom:z-9", &["emp-33"], AGAIN)).await;
    w.settle().await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert_eq!(
        sources(&card_of(&w, "slack:t-1").await),
        ["slack:t-1", "zoom:z-9"]
    );
    let answer = ask(&w, "emp-33", "zoom:z-9").await.unwrap();
    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&card), ["slack:t-1"], "the answer was: {answer}");
    assert_eq!(card.content.people, ["emp-1", "emp-2"]);
}

/// The card stays, because another event gave it. This event only added a
/// link and a person.
async fn only_a_link_goes() -> World {
    let w = World::new().await;
    w.send(of(&w, "slack:t-1", &["emp-1"], TIMEOUT)).await;
    w.settle().await;
    let mut event = of(&w, KEY, &["emp-2", "emp-33"], AGAIN);
    event.links = vec![Link::new("meeting", "https://meet.example/budget-cuts")];
    w.send(event).await;
    w.settle().await;
    ask(&w, "emp-2", KEY).await.unwrap();
    w.settle().await;
    assert_eq!(sources(&card_of(&w, "slack:t-1").await), ["slack:t-1"]);
    w
}

#[tokio::test]
async fn old_versions_of_a_card_do_not_keep_a_removed_link_or_person() {
    let w = only_a_link_goes().await;
    let mut left = traces(&w, "budget-cuts").await;
    left.extend(traces(&w, "emp-33").await);
    left.retain(|place| place.starts_with("store"));
    assert!(left.is_empty(), "{left:#?}");
}

#[tokio::test]
async fn descriptions_do_not_keep_a_removed_link() {
    let w = only_a_link_goes().await;
    let mut left = traces(&w, "budget-cuts").await;
    left.retain(|place| place.starts_with("pull request"));
    assert!(left.is_empty(), "{left:#?}");
}

#[tokio::test]
async fn a_proposal_does_not_show_the_title_of_a_deleted_card() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let idea = "We propose to change the payment API timeout to 15s for large refunds.";
    w.say("slack", "t-1", "payments", idea).await;
    w.settle().await;
    let proposal = card_of(&w, "slack:t-1").await.pointer;
    assert_eq!(proposal.status, CardStatus::Proposed);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert!(card_of(&w, "slack:t-1").await.content.what.contains("15s"));
    assert_nowhere(&w, "timeout to 10s").await;
}

#[tokio::test]
async fn text_without_a_pull_request_goes_too() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.redeliver().await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().dropped, 1);
    w.settle().await;
    assert_nowhere(&w, "canary").await;
}

#[tokio::test]
async fn text_without_a_pull_request_goes_with_the_card_of_its_event() {
    let (w, script) = blind(Setup::default()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    // The event gives its own card, but the forge is away. The next pass sees
    // that there is a card already.
    w.say("google-meet", "rec-1", "payments", AGAIN).await;
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
    see_again(&script);
    w.redeliver().await;
    w.settle().await;
    assert_eq!(carded(&w, KEY).await.0, [id.clone()]);
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &id, "privacy request");
    gone.await.unwrap();
    w.settle().await;
    assert_nowhere(&w, "FYI we agreed").await;
}

#[tokio::test]
async fn a_pull_request_that_is_not_on_record_goes_too() {
    let w = World::with(with_leads()).await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.redeliver().await;
    for _ in 0..4 {
        w.cycle().await;
    }
    assert_nowhere(&w, "canary").await;
}

/// The pipeline has the new text of a merged card, and still reads the other
/// events of its batch. Meanwhile the merge bot sees to an event of the same
/// card. Its removal waits for a person, or a person refused it.
#[tokio::test]
async fn a_removal_that_waits_leaves_the_texts_that_the_pipeline_works_on() {
    for refused in [false, true] {
        let main = SlowWriter::gated_for("invoices");
        let w = World::with(Setup {
            writer: Some(main.clone()),
            ..people_decide()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        ask(&w, "emp-1", KEY).await.unwrap();
        let removal = w.engine.run_review().await.unwrap().waiting.remove(0);
        if refused {
            let lead = lead();
            let no = w.engine.approve_change(&lead, &removal, false, "keep it");
            no.await.unwrap();
        }
        w.engine.run_review().await.unwrap();

        w.say("slack", "t-9", "payments", AGAIN).await;
        w.say("slack", "t-2", "payments", INVOICES).await;
        let engine = w.engine.clone();
        let work = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
        while w.staged().await.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        w.engine.run_review().await.unwrap();
        main.open_gate();
        let pr = work.await.unwrap().prs.remove(0);
        w.engine.run_review().await.unwrap();
        let record = w.store.get_pr(&pr).await.unwrap().unwrap();
        assert_eq!(record.state, PrState::Merged, "refused: {refused}");
        assert_eq!(sources(&card_of(&w, KEY).await), [KEY, "slack:t-9"]);
    }
}

/// emp-8 confirms two cards, and takes one of the confirmations back while the
/// pipeline still works on the other one.
#[tokio::test]
async fn one_confirmation_goes_while_the_pipeline_works_on_another_one() {
    let main = SlowWriter::gated_for("canary");
    let w = World::with(Setup {
        writer: Some(main.clone()),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    w.settle().await;
    let [first, second] = [KEY, "slack:t-2"].map(|key| card_of(&w, key));
    let (first, second) = (first.await.content.id, second.await.content.id);
    confirm_as(&w, "log-1", &first).await;
    w.settle().await;
    confirm_as(&w, "log-2", &second).await;
    w.say("slack", "t-3", "payments", CANARY).await;
    let engine = w.engine.clone();
    let work = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    while w.staged().await.is_empty() {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    ask(&w, "emp-8", "harness:log-1").await.unwrap();
    w.engine.run_review().await.unwrap();
    main.open_gate();
    let pr = work.await.unwrap().prs.remove(0);
    w.settle().await;
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Merged);
    let knows = |card: CardRecord| card.content.people.contains(&"emp-8".to_string());
    assert!(!knows(card(&w, &first).await.unwrap()));
    assert!(knows(card(&w, &second).await.unwrap()));
}

#[tokio::test]
async fn every_text_of_a_card_leaves_a_pull_request_that_waits() {
    let w = World::new().await;
    stop_merges(&w, true).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.clock.advance(chrono::Duration::minutes(1));
    // The same card again, with one more source: its second text.
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.cycle().await;
    let record = w.store.list_prs(true).await.unwrap().remove(0);
    assert_eq!((record.ops.len(), record.staged.len()), (2, 3));
    ask(&w, "emp-1", KEY).await.unwrap();
    w.engine.run_review().await.unwrap();
    let record = w.store.get_pr(&record.id).await.unwrap().unwrap();
    assert_eq!((record.state, record.staged.len()), (PrState::Open, 1));
    assert_nowhere(&w, "google-meet.example").await;
}

/// The next pull request is opened, but we do not hear about it.
async fn open_and_lose_the_answer(w: &World) -> PrInfo {
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    assert_ne!(w.engine.run_pipeline().await.unwrap().failed, 0);
    w.forge.open_prs().await.unwrap().remove(0)
}

/// Somebody merges it with the button of the forge.
async fn merge_by_hand(w: &World, pr: &PrInfo) {
    let merged = w.forge.merge(pr, "by hand").await;
    assert!(matches!(merged.unwrap(), Merged::Done(_)));
}

#[tokio::test]
async fn a_lost_pull_request_that_a_person_merged_goes_too() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    let pr = open_and_lose_the_answer(&w).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1, "it is on main");
    w.redeliver().await;
    for _ in 0..6 {
        w.cycle().await;
    }
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "canary").await;
}

#[tokio::test]
async fn a_lost_confirmation_that_a_person_merged_goes_too() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    let key = format!("harness:confirm-{id}");
    let event = confirmation(&w, &key, &id);
    w.engine
        .submit(&Actor::member("emp-5"), event)
        .await
        .unwrap();
    let pr = open_and_lose_the_answer(&w).await;
    ask(&w, "emp-5", &key).await.unwrap();
    merge_by_hand(&w, &pr).await;
    w.settle().await;
    let people = async || card_of(&w, KEY).await.content.people;
    assert!(people().await.contains(&"emp-5".to_string()));
    w.redeliver().await;
    for _ in 0..6 {
        w.cycle().await;
    }
    assert!(!people().await.contains(&"emp-5".to_string()));
}

#[tokio::test]
async fn a_pull_request_that_is_found_late_is_checked_for_what_people_asked() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    let pr = open_and_lose_the_answer(&w).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    // The merge bot finds it before the event comes again.
    for _ in 0..4 {
        w.engine.run_review().await.unwrap();
        assert_eq!(w.store.card_count().await.unwrap(), 0);
    }
    let state = w.forge.get_pr(&pr.id).await.unwrap().state;
    assert_eq!(state, PrState::Closed);
    assert_nowhere(&w, "canary").await;
}

#[tokio::test]
async fn a_note_about_a_lost_pull_request_does_not_name_the_sender() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    let key = format!("harness:confirm-{id}");
    let event = confirmation(&w, &key, &id);
    w.engine
        .submit(&Actor::member("emp-5"), event)
        .await
        .unwrap();
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
    let notes = async || json!(w.store.kv_list("opening").await.unwrap()).to_string();
    assert!(notes().await.contains("emp-5"));
    ask(&w, "emp-5", &key).await.unwrap();
    w.redeliver().await;
    w.settle().await;
    assert!(!notes().await.contains("emp-5"), "{}", notes().await);
}

/// The store goes away right after a pull request is on record. So the note stays that we
/// asked the forge for it. It must not keep a text of an event that goes off the record,
/// also when the pull request was built again meanwhile.
#[tokio::test]
async fn a_note_about_a_pull_request_on_record_keeps_no_text() {
    for rebuilt in [false, true] {
        let mut w = World::with(only_people()).await;
        w.say("google-meet", "rec-1", "payments", CANARY).await;
        w.say("slack", "t-2", "ops", TIMEOUT).await;
        let faults = w.with_outages().await;
        faults.lose("kv_delete \"opening\"");
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 2);
        faults.clear();
        let notes = async || w.store.kv_list("opening").await.unwrap().len();
        assert_eq!(notes().await, 2, "{rebuilt}");
        let mut prs = w.store.list_prs(true).await.unwrap();
        prs.sort_by_key(|r| r.sources != [KEY]);
        assert_eq!(prs.len(), 2, "{rebuilt}");
        if rebuilt {
            goes_on_without(&w, &prs[0].id).await;
            // Its node gets a child, so the card moves there.
            let about = "Releases, services and the API gateway.";
            let child = node("eng-ops", Some("engineering"), "Operations", about);
            let admin = World::admin();
            let nodes = w.engine.propose_nodes(&admin, vec![child], vec![], "more");
            nodes.await.unwrap();
            for _ in 0..2 {
                w.engine.run_review().await.unwrap();
            }
            let first = w.store.get_pr(&prs[0].id).await.unwrap().unwrap();
            assert!(first.replaced_by.is_some(), "it is built again");
        }

        ask(&w, "emp-1", KEY).await.unwrap();
        w.engine.run_review().await.unwrap();
        assert_nowhere(&w, "canary").await;
        // The other event is still there, and all ends as usual.
        w.redeliver().await;
        approve_all(&w).await;
        assert_eq!(sources(&card_of(&w, "slack:t-2").await), ["slack:t-2"]);
        assert_eq!(w.store.card_count().await.unwrap(), 1, "{rebuilt}");
        assert_eq!(notes().await, 0, "{rebuilt}");
        assert_nowhere(&w, "canary").await;
    }
}

#[tokio::test]
async fn a_deletion_cleans_a_pull_request_that_was_adopted_after_a_crash() {
    let w = two_equal_cards(Setup::default()).await;
    // The sweep opens its pull request and stops before it is on record.
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    w.engine.run_upkeep().await.unwrap_err();
    for _ in 0..3 {
        w.cycle().await;
    }
    let keep = card_of(&w, KEY).await;
    assert_eq!(sources(&keep), [KEY, "slack:t-9"]);
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &keep.content.id, "wrong");
    gone.await.unwrap();
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "payment API timeout").await;
}

#[tokio::test]
async fn a_duplicate_that_was_merged_while_the_deletion_waits_is_deleted_too() {
    let w = two_equal_cards(people_decide()).await;
    let id = card_of(&w, KEY).await.content.id;
    let gone = Actor::member("emp-1");
    let gone = w.engine.request_deletion(&gone, &id, "privacy request");
    gone.await.unwrap();
    let sweep = w.engine.run_upkeep().await.unwrap().prs.remove(0);
    w.settle().await;
    vote(&w, &sweep).await;
    approve_all(&w).await;
    assert!(card(&w, &id).await.is_none());
    assert_nowhere(&w, "payment API timeout").await;
}

#[tokio::test]
async fn a_restored_backup_does_not_bring_a_deleted_text_back() {
    let mut w = World::new().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    let mut backup = Value::Null;
    w.edit_store(|all| backup = all.clone()).await;
    let id = card_of(&w, KEY).await.content.id;
    let admin = World::admin();
    let asked = w.engine.request_deletion(&admin, &id, "a privacy request");
    asked.await.unwrap();
    w.settle().await;
    assert_nowhere(&w, "canary").await;
    w.edit_store(|all| *all = backup).await;
    w.settle().await;
    assert_nowhere(&w, "canary").await;
}

/// A person marks two cards as deleted in Git. The store goes away after it
/// has done the first one.
#[tokio::test]
async fn a_sync_that_stops_half_way_forgets_no_text() {
    let mut w = World::new().await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    w.settle().await;
    let mut changes = Vec::new();
    for key in [KEY, "slack:t-2"] {
        let card = card_of(&w, key).await;
        let delete = |file: &mut CardsFile| {
            file.put(Pointer {
                deleted: true,
                ..card.pointer.clone()
            });
        };
        changes.push(state::edit_cards(&w, &card.node, delete).await);
    }
    assert_ne!(changes[0].path, changes[1].path);
    let pr = state::open_by_hand(&w, "delete", changes).await;
    state::merge_by_hand(&w, &pr).await;
    let mut applied = 0;
    faults.set(move |call| {
        applied += usize::from(call.starts_with("apply_pointer"));
        (applied > 1).then(|| Error::external("connection lost"))
    });
    w.engine.sync().await.unwrap_err();
    faults.clear();
    assert_eq!(w.store.card_count().await.unwrap(), 1, "half way");
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    for key in [KEY, "slack:t-2"] {
        assert!(doc(&w, key).await.event.is_none(), "the text of {key}");
    }
    no_note_stays(&w).await;
}

/// The reviewer does not see that the second source of a merged card says the
/// same. So the card with the new link waits for its owner.
async fn a_new_link_is_held() -> (World, Hold, CardId) {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    main.set("timeout", Trouble::Unsupported);
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    assert_eq!(hold.cards[0].id, id);
    (w, hold, id)
}

#[tokio::test]
async fn a_deleted_card_does_not_stay_in_a_hold() {
    for by_tool in [true, false] {
        let (w, hold, id) = a_new_link_is_held().await;
        if by_tool {
            let who = Actor::member("emp-1");
            let gone = w.engine.request_deletion(&who, &id, "privacy request");
            gone.await.unwrap();
        } else {
            let card = card(&w, &id).await.unwrap();
            let delete = |file: &mut CardsFile| {
                file.put(Pointer {
                    deleted: true,
                    ..card.pointer
                });
            };
            edit_by_hand(&w, &card.node, delete).await;
        }
        w.settle().await;
        assert!(card(&w, &id).await.is_none());
        let nowhere = async || {
            let mut left = traces(&w, "slow calls blocked").await;
            // By hand nobody writes the old descriptions in the forge again.
            left.retain(|place| by_tool || place.starts_with("store"));
            assert!(left.is_empty(), "{left:#?}");
        };
        nowhere().await;
        // What the other event said counts.
        let own = card_of(&w, "slack:t-9").await;
        assert_eq!(sources(&own), ["slack:t-9"]);
        assert!(w.store.list_holds().await.unwrap().is_empty());
        common::state::assert_whole(&w).await;

        // Somebody read the held card right before. It does not come back.
        w.store.put_hold(hold.clone()).await.unwrap();
        let admin = World::admin();
        let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
        assert!(yes.await.is_err(), "by the tool: {by_tool}");
        w.settle().await;
        assert!(card(&w, &id).await.is_none());
        assert!(w.store.list_holds().await.unwrap().is_empty());
        nowhere().await;
    }
}

/// A reviewer finds no proof for the new source of a merged card. A person
/// deletes this card right before its new text goes into a hold. So the look for
/// held copies comes too early.
#[tokio::test]
async fn a_card_that_goes_right_before_its_new_text_is_held_leaves_nothing() {
    a_card_goes_right_before_its_new_text_is_held(false).await;
}

/// The same, and the merge bot stops there. Then the upkeep looks.
#[tokio::test]
async fn a_card_that_goes_leaves_nothing_also_when_the_merge_bot_stops() {
    a_card_goes_right_before_its_new_text_is_held(true).await;
}

async fn a_card_goes_right_before_its_new_text_is_held(stops: bool) {
    let main = SlowWriter::new(0);
    let mut w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let gone = card_of(&w, KEY).await;
    main.set("timeout", Trouble::Unsupported);
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = faults.stop_at("put_hold");
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await });
    hold.came().await;
    main.trouble.lock().unwrap().clear();
    let delete = |file: &mut CardsFile| {
        file.put(Pointer {
            deleted: true,
            ..gone.pointer
        });
    };
    let change = state::edit_cards(&w, &gone.node, delete).await;
    let pr = state::open_by_hand(&w, "by-hand", vec![change]).await;
    state::merge_by_hand(&w, &pr).await;
    w.engine.sync_all().await.unwrap();
    if stops {
        faults.lose_answer("put_hold");
    }
    hold.go();
    pass.await.unwrap().unwrap();
    if stops {
        w.settle().await;
        w.clock.advance(chrono::Duration::hours(1));
        w.engine.run_upkeep().await.unwrap();
    }
    assert!(w.store.list_holds().await.unwrap().is_empty());
    let mut left = traces(&w, "slow calls blocked").await;
    left.retain(|place| place.starts_with("store"));
    assert!(left.is_empty(), "{left:#?}");
    // What the other event said counts.
    w.settle().await;
    let own = card_of(&w, "slack:t-9").await;
    assert_ne!(own.content.id, gone.content.id);
    assert_eq!(sources(&own), ["slack:t-9"]);
    state::assert_whole(&w).await;
}

/// A reviewer reads the new source of a merged card. Meanwhile a person deletes
/// this card. Then the reviewer finds no proof, or a person says no. The new
/// text is gone too, so there is nothing to hold. But what the other event said
/// still counts.
#[tokio::test]
async fn an_event_is_read_again_when_its_card_goes_before_a_no() {
    for people in [false, true] {
        let main = SlowWriter::gated_for("timeout");
        main.open_gate();
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..if people {
                with_leads()
            } else {
                Setup::default()
            }
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        let merged = card_of(&w, KEY).await;
        w.say("slack", "t-9", "payments", AGAIN).await;
        let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        if !people {
            main.set("timeout", Trouble::Unsupported);
        }
        main.close_gate();
        let engine = w.engine.clone();
        let review = tokio::spawn(async move { engine.run_review().await });
        main.busy(1).await;
        let delete = |file: &mut CardsFile| {
            file.put(Pointer {
                deleted: true,
                ..merged.pointer.clone()
            });
        };
        let change = state::edit_cards(&w, &merged.node, delete).await;
        let by_hand = state::open_by_hand(&w, "delete", vec![change]).await;
        state::merge_by_hand(&w, &by_hand).await;
        w.engine.sync().await.unwrap();
        if people {
            let leads = lead();
            let no = w.engine.approve_change(&leads, &pr, false, "wrong");
            no.await.unwrap();
        }
        main.open_gate();
        review.await.unwrap().unwrap();
        assert_eq!(w.store.list_holds().await.unwrap(), []);
        main.trouble.lock().unwrap().clear();
        w.settle().await;
        // People said no to it, so they decide about the new card too.
        let cards = w.store.card_count().await.unwrap();
        assert_eq!(cards, u64::from(!people));
        approve_all(&w).await;
        let own = card_of(&w, "slack:t-9").await;
        assert_eq!(sources(&own), ["slack:t-9"]);
        common::state::assert_whole(&w).await;
    }
}

/// Somebody decides a proposal, but the reviewer finds no proof for that. So the
/// decision waits for its owner. It still does when the event is read again
/// because of something else that it said.
#[tokio::test]
async fn a_held_decision_waits_when_its_event_is_read_again() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", INVOICES).await;
    let idea = "We propose to set the payment API timeout to 10s.";
    w.say("slack", "t-1", "payments", idea).await;
    w.settle().await;
    let idea = card_of(&w, "slack:t-1").await;
    assert_eq!(idea.pointer.status, CardStatus::Proposed);
    let idea = idea.content.id;
    main.set("timeout", Trouble::Unsupported);
    let both = format!("{TIMEOUT} FYI {}", INVOICES.replace("We", "we"));
    w.say("slack", "t-2", "payments", &both).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!(holds[0].cards[0].id, idea);

    // The other source of its second decision goes, so this one gets a card.
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    let (cards, pr) = carded(&w, "slack:t-2").await;
    assert_eq!(cards.len(), 2);
    let record = w.store.get_pr(&pr.unwrap()).await.unwrap().unwrap();
    assert!(!record.names().contains(idea.as_str()), "{record:#?}");
    let waits = card(&w, &idea).await.unwrap().pointer;
    assert_eq!(waits.status, CardStatus::Proposed);
    assert_eq!(w.store.list_holds().await.unwrap(), holds);
    let admin = World::admin();
    let yes = w.engine.resolve_hold(&admin, &holds[0].id, true, "checked");
    yes.await.unwrap();
    w.settle().await;
    let decided = card(&w, &idea).await.unwrap();
    assert_eq!(sources(&decided), ["slack:t-1", "slack:t-2"]);
    assert_eq!(decided.pointer.status, CardStatus::Active);
    assert_eq!(decided.pointer.review_by, None);
    common::state::assert_whole(&w).await;
}

/// The backup is from a time when a card was held. After that its owner
/// released it, and a person deleted it.
#[tokio::test]
async fn a_restored_backup_does_not_bring_a_held_copy_back() {
    let main = SlowWriter::new(0);
    for merged in [true, false] {
        let (mut w, hold) = if merged {
            let (w, hold, _) = a_new_link_is_held().await;
            (w, hold)
        } else {
            a_card_is_held(&main).await
        };
        let mut backup = Value::Null;
        w.edit_store(|all| backup = all.clone()).await;
        let admin = World::admin();
        let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
        yes.await.unwrap();
        w.settle().await;
        let id = &hold.cards[0].id;
        let gone = w.engine.request_deletion(&admin, id, "privacy request");
        gone.await.unwrap();
        w.settle().await;
        assert_nowhere(&w, "slow calls blocked").await;

        w.edit_store(|all| *all = backup).await;
        w.settle().await;
        assert!(w.store.list_holds().await.unwrap().is_empty());
        assert_nowhere(&w, "slow calls blocked").await;
        // Its event comes a second time, because a connector starts again at
        // the time of the backup.
        w.store.delete_source(KEY).await.unwrap();
        let event = w.event("google-meet", "rec-1", "payments", TIMEOUT);
        deliver_again(&w, &event).await;
        let report = w.engine.run_pipeline().await.unwrap();
        assert!(report.events > 0 && report.failed == 0, "{report:?}");
        // No pull request shows it, not even one that is closed at once.
        for pr in report.prs {
            let record = w.store.get_pr(&pr).await.unwrap().unwrap();
            assert!(!record.names().contains(id.as_str()), "{record:#?}");
        }
        w.settle().await;
        assert!(card(&w, id).await.is_none(), "{merged}: it is back");
        assert_nowhere(&w, "slow calls blocked").await;
    }
}

/// The backup is older than the card, or there is none. So only the main branch
/// tells that a person deleted it.
#[tokio::test]
async fn an_event_that_a_new_store_does_not_know_brings_no_deleted_card() {
    let mut w = World::new().await;
    let mut backup = Value::Null;
    w.edit_store(|all| backup = all.clone()).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    let admin = World::admin();
    let deletion = w.engine.request_deletion(&admin, &id, "privacy request");
    deletion.await.unwrap();
    w.settle().await;

    w.edit_store(|all| *all = backup).await;
    w.settle().await;
    let event = w.event("google-meet", "rec-1", "payments", TIMEOUT);
    deliver_again(&w, &event).await;
    let report = w.engine.run_pipeline().await.unwrap();
    assert_eq!((report.events, report.failed, report.held), (1, 0, 0));
    assert!(report.prs.is_empty(), "{report:?}");
    w.settle().await;
    assert!(card(&w, &id).await.is_none());
    assert_nowhere(&w, "slow calls blocked").await;
}

/// A person writes the line of a deleted card in Git again: in its old file, or
/// in the file of another node. The answer says why that does not work.
#[tokio::test]
async fn nobody_brings_a_deleted_card_back_by_hand() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    w.settle().await;
    let gone = card_of(&w, KEY).await;
    let other = card_of(&w, "slack:t-2").await.node;
    assert_ne!(gone.node, other);
    let admin = World::admin();
    let id = &gone.pointer.id;
    let asked = w.engine.request_deletion(&admin, id, "privacy request");
    asked.await.unwrap();
    w.settle().await;
    for (name, node) in [("same-file", &gone.node), ("other-file", &other)] {
        let back = |file: &mut CardsFile| file.put(gone.pointer.clone());
        let change = state::edit_cards(&w, node, back).await;
        let pr = state::open_by_hand(&w, name, vec![change]).await;
        w.settle().await;
        let said = w.forge.comments(&pr).join("\n");
        let why = format!("card {id} was deleted, so it cannot come back");
        assert!(said.contains(&why), "{name}: {said}");
        assert!(w.forge.open_prs().await.unwrap().is_empty());
        assert!(card(&w, id).await.is_none());
    }
}

/// People refuse a new card, so it waits for its owner. The record of its event
/// names it until the owner decided.
#[tokio::test]
async fn the_record_of_an_event_names_a_card_that_waits_for_its_owner() {
    let w = World::with(with_leads()).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
    let leads = lead();
    let no = w.engine.approve_change(&leads, &pr, false, "wrong");
    no.await.unwrap();
    w.settle().await;
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let (cards, _) = carded(&w, KEY).await;
    assert_eq!(cards, [hold.cards[0].id.clone()]);
    let admin = World::admin();
    let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
    no.await.unwrap();
    let left = doc(&w, KEY).await;
    assert_eq!((left.outcome, left.event), (SourceOutcome::Rejected, None));
    common::state::assert_whole(&w).await;
}

/// A sweep waits for people. Then somebody says the same again, and one of its
/// cards gets a new link. So the sweep does not fit any more, and the next one
/// joins the cards. Nobody has to read their events again for that.
#[tokio::test]
async fn a_sweep_that_does_not_fit_any_more_sends_no_event_again() {
    let w = two_equal_cards(people_decide()).await;
    w.engine.run_upkeep().await.unwrap();
    let sweep = w.engine.run_review().await.unwrap().waiting.remove(0);
    w.say("github", "7", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
    vote(&w, &sweep).await;
    w.engine.run_review().await.unwrap();
    let old = w.store.get_pr(&sweep).await.unwrap().unwrap();
    assert_eq!((old.kind, old.state), (PrKind::Sweep, PrState::Closed));
    let said = w.forge.comments(&sweep).join("\n");
    assert!(said.contains("does not fit any more"), "{said}");
    assert!(!said.contains("again"), "{said}");
    assert_eq!(w.store.kv_list("again").await.unwrap(), []);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    w.engine.run_upkeep().await.unwrap();
    approve_all(&w).await;
    let mut live = common::state::all_cards(&w).await;
    live.retain(|c| c.pointer.status == CardStatus::Active);
    assert_eq!(live.len(), 1, "{live:#?}");
    assert_eq!(sources(&live[0]), ["github:7", KEY, "slack:t-9"]);
    common::state::assert_whole(&w).await;
}

/// The same after people refused the sweep, and the owner said yes to what it joins. No sweep
/// asks again. So the owner hears that nothing comes of that.
#[tokio::test]
async fn a_released_join_that_does_not_fit_any_more_is_told() {
    let w = two_equal_cards(people_decide()).await;
    w.engine.sweep_duplicates().await.unwrap().unwrap();
    let hold = a_lead_refuses(&w).await;
    assert!(hold.joins);
    let release = released(&w, &hold).await;
    w.say("github", "7", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
    vote(&w, &release).await;
    w.engine.run_review().await.unwrap();
    let old = w.store.get_pr(&release).await.unwrap().unwrap();
    assert_eq!((old.kind, old.state), (PrKind::Admin, PrState::Closed));
    let said = w.forge.comments(&release).join("\n");
    assert!(said.contains("does not fit any more"), "{said}");
    assert!(!said.contains("again"), "{said}");
    assert_eq!(w.store.kv_list("again").await.unwrap(), []);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    // To the person who released it, and to the admins.
    assert_eq!(w.notices.count("change_dropped"), 2);
    assert_eq!(common::state::all_cards(&w).await.len(), 2);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

#[tokio::test]
async fn an_event_can_come_again_before_its_old_pull_request_is_closed() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", CANARY).await;
    w.say("google-meet", "rec-1", "platform", TIMEOUT).await;
    w.say("slack", "t-2", "platform", AGAIN).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    // The second pull request goes on in a new one. The forge does not close
    // the old one yet.
    w.flaky_forge.fail_closes.store(2, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    ask(&w, "emp-1", KEY).await.unwrap();
    w.engine.run_review().await.unwrap();
    let old = w.store.get_pr(&prs[1]).await.unwrap().unwrap();
    assert!(old.replaced_by.is_some() && old.state == PrState::Open);
    w.settle().await;
    assert_eq!(sources(&card_of(&w, "slack:t-2").await), ["slack:t-2"]);
}

#[tokio::test]
async fn an_event_can_come_again_while_its_empty_pull_request_waits() {
    for twice in [false, true] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Default::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        main.set("timeout", Trouble::Unsupported);
        let lost = usize::from(twice);
        w.flaky_queue.fail_acks.store(lost, Ordering::SeqCst);
        w.say("slack", "t-9", "payments", AGAIN).await;
        w.cycle().await;
        main.trouble.lock().unwrap().clear();
        // The only card of the pull request is held. It goes, so the event
        // comes again. The merge bot can close nothing at this moment.
        assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
        stop_merges(&w, true).await;
        ask(&w, "emp-1", KEY).await.unwrap();
        if twice {
            // The queue still has the first message too.
            w.redeliver().await;
            w.engine.run_pipeline().await.unwrap();
        }
        w.engine.run_review().await.unwrap();
        w.engine.run_pipeline().await.unwrap();
        stop_merges(&w, false).await;
        // It is no refusal either when the answer of the forge gets lost.
        w.flaky_forge.lose_close_answers.store(1, Ordering::SeqCst);
        w.settle().await;
        assert_eq!(sources(&card_of(&w, "slack:t-9").await), ["slack:t-9"]);
        assert!(!w.everything().await.contains("closed in the forge"));
    }
}

#[tokio::test]
async fn the_same_text_counts_also_for_a_card_that_is_held() {
    let main = SlowWriter::new(0);
    main.set("invoices", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    // One of the two decisions merges, a reviewer refuses the other one.
    let both = format!("{TIMEOUT} {INVOICES}");
    w.say("google-meet", "rec-1", "payments", &both).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    w.say("zoom", "z-9", "payments", &both).await;
    w.settle().await;
    let (cards, _) = carded(&w, "zoom:z-9").await;
    assert_eq!(cards.len(), 2);
    assert_eq!(w.store.card_count().await.unwrap(), 2);
}

/// The files with cards that a pull request changes.
async fn card_files(w: &World, pr: &PrInfo) -> Vec<String> {
    let mut paths = w.forge.pr_paths(&pr.id).await.unwrap();
    paths.retain(|path| path.ends_with("cards.jsonl"));
    paths
}

#[tokio::test]
async fn a_card_that_left_a_change_is_not_merged_with_it() {
    for by_hand in [false, true] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Default::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", INVOICES).await;
        let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        let (cards, _) = carded(&w, KEY).await;
        if by_hand {
            // A person takes it out with a push that no pass sees.
            let info = w.forge.get_pr(&pr).await.unwrap();
            let gone = |path| FileChange {
                path,
                content: None,
            };
            let files = card_files(&w, &info).await.into_iter().map(gone);
            let (head, note) = (&info.head_commit, "Not this one");
            let pushed = w.forge.commit_to_pr(&pr, head, files.collect(), note);
            pushed.await.unwrap();
        } else {
            // A reviewer refuses it, and so does its owner.
            main.set("invoices", Trouble::Unsupported);
            w.engine.run_review().await.unwrap();
            let hold = w.store.list_holds().await.unwrap().remove(0);
            let admin = World::admin();
            let done = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
            done.await.unwrap();
        }
        // The merge bot has not closed the empty change yet.
        merge_by_hand(&w, &w.forge.get_pr(&pr).await.unwrap()).await;
        w.settle().await;

        assert!(card(&w, &cards[0]).await.is_none());
        let event = doc(&w, KEY).await;
        assert_eq!(event.outcome, SourceOutcome::Rejected, "by hand: {by_hand}");
        assert!(event.event.is_none(), "nothing needs its text");
        let record = w.store.get_pr(&pr).await.unwrap().unwrap();
        assert_eq!((record.state, record.ops), (PrState::Merged, vec![]));
    }
}

#[tokio::test]
async fn what_a_person_deletes_with_a_push_and_a_merge_is_gone_too() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let old = card_of(&w, KEY).await;
    // A person adds the deletion of this card to another change, and merges it
    // before the next pass.
    w.say("slack", "t-1", "platform", INVOICES).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let info = w.forge.get_pr(&pr).await.unwrap();
    let head = &info.head_commit;
    let of_node = format!("/{}/cards.jsonl", old.node);
    let mut files = w.forge.list(head).await.unwrap().into_iter();
    let (path, _) = files.find(|(path, _)| path.ends_with(&of_node)).unwrap();
    let bytes = w.forge.read(head, &path).await.unwrap().unwrap();
    let mut file = CardsFile::parse(&bytes).unwrap();
    file.put(Pointer {
        deleted: true,
        ..old.pointer
    });
    let change = FileChange {
        path,
        content: Some(file.to_bytes()),
    };
    let pushed = w.forge.commit_to_pr(&pr, head, vec![change], "Gone");
    pushed.await.unwrap();
    merge_by_hand(&w, &w.forge.get_pr(&pr).await.unwrap()).await;
    w.settle().await;
    assert!(card(&w, &old.content.id).await.is_none());
    assert_nowhere(&w, "slow calls blocked").await;
    let new = card_of(&w, "slack:t-1").await;
    assert!(new.content.what.contains("30 days"));
}

#[tokio::test]
async fn an_event_comes_again_also_when_its_other_card_is_released() {
    for before in [true, false] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..people_decide()
        })
        .await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        let old = card_of(&w, "slack:t-1").await.content.id;
        // A reviewer refuses one decision. The other one waits for a person.
        main.set("invoices", Trouble::Unsupported);
        let both = format!("{NEWER} {INVOICES}");
        w.say("slack", "t-2", "payments", &both).await;
        w.cycle().await;
        main.trouble.lock().unwrap().clear();
        let waits = carded(&w, "slack:t-2").await.1.unwrap();
        let admin = World::admin();
        let hold = w.store.list_holds().await.unwrap().remove(0);
        let release = || w.engine.resolve_hold(&admin, &hold.id, true, "right");
        if before {
            release().await.unwrap();
        }
        // Now the one that waits does not fit any more.
        let gone = w.engine.request_deletion(&admin, &old, "privacy request");
        let gone = gone.await.unwrap();
        w.engine.run_review().await.unwrap();
        for pr in [gone, waits] {
            vote(&w, &pr).await;
            w.engine.run_review().await.unwrap();
        }
        assert_eq!(w.queue.depth().await.unwrap(), 1, "it comes again");
        if !before {
            release().await.unwrap();
        }
        approve_all(&w).await;
        // The event can have waited for the released card.
        w.redeliver().await;
        approve_all(&w).await;
        let (cards, _) = carded(&w, "slack:t-2").await;
        assert_eq!(cards.len(), 2);
        for id in &cards {
            assert!(card(&w, id).await.is_some(), "{before}: {id} is lost");
        }
    }
}

/// Two events are in one pull request. A reviewer refuses the card of one of them, and its
/// owner releases it into another one. Then the first one does not fit any more. Only the
/// event that still has something in it comes again.
#[tokio::test]
async fn an_event_does_not_come_again_with_a_pull_request_that_its_card_left() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..people_decide()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    let old = card_of(&w, "slack:t-1").await.content.id;
    main.set("invoices", Trouble::Unsupported);
    w.say("slack", "t-2", "payments", NEWER).await;
    w.say("slack", "t-3", "payments", INVOICES).await;
    w.cycle().await;
    main.trouble.lock().unwrap().clear();
    let waits = carded(&w, "slack:t-2").await.1.unwrap();
    assert_eq!(carded(&w, "slack:t-3").await.1.as_ref(), Some(&waits));
    let hold = held(&w).await.remove(0);
    let release = released(&w, &hold).await;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &old, "privacy request");
    let gone = gone.await.unwrap();
    w.engine.run_review().await.unwrap();
    for pr in [gone, waits] {
        vote(&w, &pr).await;
        w.engine.run_review().await.unwrap();
    }
    let noted = w.store.kv_list("again").await.unwrap().into_iter();
    let noted: Vec<String> = noted.map(|(key, _)| key).collect();
    assert_eq!(noted, ["slack:t-2"]);
    assert_eq!(carded(&w, "slack:t-3").await.1, Some(release));
    comes_again(&w).await;
    approve_all(&w).await;
    assert_eq!(texts(&w).await.len(), 2);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// slack:t-2 says two things. The first one replaces a card, and that card is
/// deleted while a person looks at the change. So the event is read again. The
/// second one is held: a reviewer refused it, or a person reported it as wrong.
/// Gives this hold, and the reviewer. The event is on the queue.
async fn a_card_is_held_and_its_event_comes_again(
    reported: bool,
    setup: Setup,
) -> (World, Hold, Arc<SlowWriter>) {
    let main = SlowWriter::gated_for("vendor invoices");
    main.open_gate();
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..setup
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    let old = card_of(&w, "slack:t-1").await.content.id;
    if !reported {
        main.set("invoices", Trouble::Unsupported);
    }
    let both = format!("{NEWER} {INVOICES}");
    w.say("slack", "t-2", "payments", &both).await;
    w.cycle().await;
    main.trouble.lock().unwrap().clear();
    let (cards, waits) = carded(&w, "slack:t-2").await;
    let waits = waits.unwrap();
    if reported {
        let record = w.store.get_pr(&waits).await.unwrap().unwrap();
        let wrong = &cards[1];
        assert!(record.names().contains(wrong.as_str()));
        let who = Actor::member("emp-1");
        let said = w.engine.flag_card(&who, wrong, "it was 60 days");
        assert!(said.await.unwrap());
        w.engine.run_review().await.unwrap();
    }
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let reason = match reported {
        true => HoldReason::Disputed,
        false => HoldReason::Unverified,
    };
    assert_eq!(hold.reason, reason);
    assert!(hold.cards[0].what.contains("invoices"));
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &old, "privacy request");
    let gone = gone.await.unwrap();
    w.engine.run_review().await.unwrap();
    for pr in [gone, waits] {
        vote(&w, &pr).await;
        w.engine.run_review().await.unwrap();
    }
    assert_eq!(w.queue.depth().await.unwrap(), 1, "it comes again");
    w.clock.advance(chrono::Duration::hours(1));
    (w, hold, main)
}

/// The event has the text of all its cards. Nothing else has this one.
async fn assert_only_in_event(w: &World, word: &str, key: &str) {
    let mut left = traces(w, word).await;
    left.retain(|place| !place.starts_with(&format!("store.sources.{key}.event.")));
    assert!(left.is_empty(), "{word:?} is still there: {left:#?}");
}

/// Only its owner decides about a held card, also when its event is read again.
#[tokio::test]
async fn a_held_card_waits_for_its_owner_when_its_event_comes_again() {
    for reported in [false, true] {
        for wanted in [true, false] {
            let (w, hold, _) =
                a_card_is_held_and_its_event_comes_again(reported, people_decide()).await;
            let id = &hold.cards[0].id;
            approve_all(&w).await;
            // The event gave its other card.
            assert_eq!(w.store.card_count().await.unwrap(), 1);
            assert!(card(&w, id).await.is_none(), "nobody decided");
            let holds = w.store.list_holds().await.unwrap();
            assert_eq!(holds, std::slice::from_ref(&hold));
            assert!(doc(&w, "slack:t-2").await.event.is_some());
            common::state::assert_whole(&w).await;

            let admin = World::admin();
            let done = w.engine.resolve_hold(&admin, &hold.id, wanted, "checked");
            done.await.unwrap();
            approve_all(&w).await;
            assert_eq!(card(&w, id).await.is_some(), wanted);
            let left = 1 + u64::from(wanted);
            assert_eq!(w.store.card_count().await.unwrap(), left);
            assert!(w.store.list_holds().await.unwrap().is_empty());
            common::state::assert_whole(&w).await;
        }
    }
}

/// The new pull request of the event waits for a person. Then the owner of the
/// held card says no.
#[tokio::test]
async fn a_discarded_card_is_not_in_the_new_pull_request_of_its_event() {
    let (w, hold, _) = a_card_is_held_and_its_event_comes_again(false, people_decide()).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
    let admin = World::admin();
    let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
    assert_eq!(no.await.unwrap(), "discarded");
    approve_all(&w).await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert!(card(&w, &hold.cards[0].id).await.is_none());
    assert_only_in_event(&w, "vendor invoices", "slack:t-2").await;
    common::state::assert_whole(&w).await;
}

/// The pipeline read the event before the card was held. So the pull request
/// has the card too, and it leaves when it is held, or when a person said no.
#[tokio::test]
async fn a_card_that_is_held_meanwhile_leaves_the_pull_request() {
    for decided in [false, true] {
        for late in [false, true] {
            let (w, hold, main) =
                a_card_is_held_and_its_event_comes_again(false, people_decide()).await;
            let id = &hold.cards[0].id;
            w.store.remove_hold(&hold.id).await.unwrap();
            let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
            let body = w.forge.body(&pr).unwrap();
            assert!(body.contains("vendor invoices"));
            let mut review = None;
            if late {
                // The last reviewer reads it, and then it can merge.
                main.close_gate();
                let engine = w.engine.clone();
                review = Some(tokio::spawn(async move { engine.run_review().await }));
                main.busy(1).await;
            }
            w.store.put_hold(hold.clone()).await.unwrap();
            if decided {
                let admin = World::admin();
                let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
                no.await.unwrap();
            }
            main.open_gate();
            if let Some(review) = review {
                assert!(review.await.unwrap().unwrap().merged.is_empty());
            }
            approve_all(&w).await;
            assert!(card(&w, id).await.is_none(), "{decided}, {late}");
            assert_eq!(w.store.card_count().await.unwrap(), 1);
            let holds = w.store.list_holds().await.unwrap();
            assert_eq!(holds.len(), usize::from(!decided));
            let said = w.forge.comments(&pr).join("\n");
            assert!(said.contains(id.as_str()), "{said}");
            common::state::assert_whole(&w).await;
            if decided {
                assert_only_in_event(&w, "vendor invoices", "slack:t-2").await;
            }
        }
    }
}

/// The new pull request merged the card before its owner said no to the held
/// copy. The owner hears that, also when the copy was read an hour earlier.
#[tokio::test]
async fn the_owner_hears_that_a_discarded_card_is_there() {
    let (w, hold, _) = a_card_is_held_and_its_event_comes_again(false, people_decide()).await;
    let id = &hold.cards[0].id;
    w.store.remove_hold(&hold.id).await.unwrap();
    approve_all(&w).await;
    assert_ne!(card(&w, id).await.unwrap().content, hold.cards[0]);
    w.store.put_hold(hold.clone()).await.unwrap();
    let admin = World::admin();
    let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
    let said = no.await.unwrap();
    assert!(said.contains(id.as_str()), "{said}");
}

/// The owner releases the held card, and that waits for a person. Then the event
/// is read again. This time the model finds nothing, or the event is dropped or
/// held. The released card still says what the event said.
#[tokio::test]
async fn an_event_leads_to_its_released_card_when_it_gives_nothing_more() {
    for second in ["nothing", "irrelevant", "insider"] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let decider = Arc::new(Later {
            id: second,
            now: AtomicBool::new(false),
            inner: MarkerDecider::default(),
        });
        let setup = Setup {
            writer: Some(writer),
            decider: Some(decider.clone()),
            ..people_decide()
        };
        let (w, hold, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
        let id = hold.cards[0].id.clone();
        let admin = World::admin();
        let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
        yes.await.unwrap();
        script.overlook(&["invoices", "timeout"]);
        decider.now.store(true, Ordering::SeqCst);
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.events, report.prs.len()), (1, 0));
        let (SourceOutcome::Carded { cards, .. } | SourceOutcome::Held { cards, .. }) =
            doc(&w, "slack:t-2").await.outcome
        else {
            panic!("{second}: {:?}", doc(&w, "slack:t-2").await);
        };
        assert_eq!(cards, std::slice::from_ref(&id), "{second}");
        assert!(w.store.kv_list("freed").await.unwrap().is_empty());
        approve_all(&w).await;
        if second == "insider" {
            // Nobody may read this text before its owner says yes. So the card
            // is back with the owner too, and goes on after the event.
            assert!(card(&w, &id).await.is_none());
            // This model says it about every text, also about the reason.
            decider.now.store(false, Ordering::SeqCst);
            for event in [true, false] {
                let mut holds = w.store.list_holds().await.unwrap();
                holds.retain(|h| h.event.is_some() == event);
                let yes = w.engine.resolve_hold(&admin, &holds[0].id, true, "checked");
                yes.await.unwrap();
                approve_all(&w).await;
            }
        }
        assert!(card(&w, &id).await.is_some(), "{second}");
        assert!(w.store.list_holds().await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// A decider that says yes to question `id` when the test says so.
fn later(id: &'static str) -> Arc<Later> {
    Arc::new(Later {
        id,
        now: AtomicBool::new(false),
        inner: MarkerDecider::default(),
    })
}

/// Where the event is, and the cards that its record names.
async fn names(w: &World, key: &str) -> (&'static str, Vec<CardId>) {
    match doc(w, key).await.outcome {
        SourceOutcome::Carded { cards, .. } => ("carded", cards),
        SourceOutcome::Held { cards, .. } => ("held", cards),
        SourceOutcome::Dropped { .. } => ("dropped", vec![]),
        SourceOutcome::Rejected => ("rejected", vec![]),
        SourceOutcome::Empty => ("empty", vec![]),
    }
}

/// The item that holds a whole event.
async fn event_hold(w: &World) -> Hold {
    let holds = w.store.list_holds().await.unwrap().into_iter();
    let mut holds: Vec<Hold> = holds.filter(|h| h.event.is_some()).collect();
    assert_eq!(holds.len(), 1, "{holds:#?}");
    holds.remove(0)
}

/// An event comes again, and now it is held itself. Its text waits with its
/// owner, so it can come a third time. A person says no to its other card in the
/// meantime. Then the event does not bring this card back.
#[tokio::test]
async fn a_no_to_a_card_counts_also_while_its_event_is_held() {
    let times = [
        "before",
        "while it is held",
        "while it is held, in the forge",
        "after its release",
    ];
    for when in times {
        let decider = later("insider");
        let setup = Setup {
            decider: Some(decider.clone()),
            ..people_decide()
        };
        let (w, hold, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
        let id = &hold.cards[0].id;
        let admin = World::admin();
        let no = async || {
            let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
            assert_eq!(no.await.unwrap(), "discarded");
        };
        if when == "before" {
            no().await;
        }
        decider.now.store(true, Ordering::SeqCst);
        w.engine.run_pipeline().await.unwrap();
        decider.now.store(false, Ordering::SeqCst);
        let named = match when {
            "before" => vec![],
            _ => vec![id.clone()],
        };
        assert_eq!(names(&w, "slack:t-2").await, ("held", named), "{when}");
        if when.starts_with("while it is held") {
            if when.ends_with("in the forge") {
                // Its owner says yes first, and then somebody closes the pull
                // request.
                let yes = w.engine.resolve_hold(&admin, &hold.id, true, "right");
                let said = yes.await.unwrap();
                let pr = said.strip_prefix("released as pull request ").unwrap();
                w.forge.close(pr).await.unwrap();
                w.engine.run_review().await.unwrap();
            } else {
                no().await;
            }
            assert_eq!(names(&w, "slack:t-2").await, ("held", vec![]), "{when}");
        }
        // The clean-up leaves what is noted about this event alone.
        w.clock.advance(chrono::Duration::hours(1));
        w.engine.run_upkeep().await.unwrap();
        let event = event_hold(&w).await;
        let yes = w.engine.resolve_hold(&admin, &event.id, true, "checked");
        assert_eq!(yes.await.unwrap(), "released");
        if when == "after its release" {
            no().await;
        }
        approve_all(&w).await;
        assert!(card(&w, id).await.is_none(), "{when}");
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        assert!(w.store.list_holds().await.unwrap().is_empty());
        assert_only_in_event(&w, "vendor invoices", "slack:t-2").await;
        common::state::assert_whole(&w).await;
    }
}

/// The same when the card is merged, and a person deletes it while its event is
/// held. Then the model writes in other words, so a person looks at each new
/// card.
#[tokio::test]
async fn a_deletion_counts_also_while_the_event_is_held() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let decider = later("insider");
    let (w, first) = one_card_is_the_same_as_a_merged_one(Setup {
        writer: Some(writer),
        decider: Some(decider.clone()),
        ..Setup::default()
    })
    .await;
    assert_eq!(w.engine.run_review().await.unwrap().merged, [first]);
    decider.now.store(true, Ordering::SeqCst);
    w.engine.run_pipeline().await.unwrap();
    decider.now.store(false, Ordering::SeqCst);
    let live = common::state::all_cards(&w).await;
    let invoices = live.iter().find(|c| c.content.what == INVOICES);
    let invoices = invoices.unwrap().content.id.clone();
    let named = vec![invoices.clone()];
    assert_eq!(names(&w, KEY).await, ("held", named));

    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &invoices, "wrong");
    gone.await.unwrap();
    w.settle().await;
    assert!(card(&w, &invoices).await.is_none());
    w.clock.advance(chrono::Duration::hours(1));
    w.engine.run_upkeep().await.unwrap();
    *script.tries.lock().unwrap() = Some(0);
    let event = event_hold(&w).await;
    let yes = w.engine.resolve_hold(&admin, &event.id, true, "checked");
    yes.await.unwrap();
    w.settle().await;
    let live = common::state::all_cards(&w).await;
    assert!(live.iter().all(|c| !c.content.what.contains("invoices")));
    let holds = w.store.list_holds().await.unwrap();
    let mut held = holds.iter().flat_map(|h| &h.cards);
    assert!(held.any(|c| c.what.contains("invoices")), "{holds:#?}");
    assert!(holds.iter().all(|h| h.reason == HoldReason::RemovedBefore));
    common::state::assert_whole(&w).await;
}

/// The owner says no to a held card, and to its event too. Then nothing says
/// that the event gave something.
#[tokio::test]
async fn nothing_names_a_discarded_card_when_its_event_goes_too() {
    for card_first in [true, false] {
        let decider = later("insider");
        let setup = Setup {
            decider: Some(decider.clone()),
            ..people_decide()
        };
        let (w, hold, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
        decider.now.store(true, Ordering::SeqCst);
        w.engine.run_pipeline().await.unwrap();
        decider.now.store(false, Ordering::SeqCst);
        let event = event_hold(&w).await;
        let mut said = Vec::new();
        for id in match card_first {
            true => [&hold.id, &event.id],
            false => [&event.id, &hold.id],
        } {
            let admin = World::admin();
            let no = w.engine.resolve_hold(&admin, id, false, "wrong").await;
            said.push(no.unwrap());
        }
        assert_eq!(said[1], "discarded");
        // The card still waits when only the event is gone.
        let id = hold.cards[0].id.as_str();
        assert_eq!(said[0].contains(id), !card_first, "{said:?}");
        approve_all(&w).await;
        let end = if card_first { "dropped" } else { "rejected" };
        assert_eq!(names(&w, "slack:t-2").await, (end, vec![]));
        assert_eq!(w.store.card_count().await.unwrap(), 0);
        assert_nowhere(&w, "vendor invoices").await;
        common::state::assert_whole(&w).await;
    }
}

/// A pull request merged, but its cards are not in the store yet. In this moment
/// the event comes again that gave one of them, and the model does not find it
/// any more.
#[tokio::test]
async fn an_event_waits_until_a_merged_card_is_in_the_store() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let (mut w, first) = one_card_is_the_same_as_a_merged_one(Setup {
        writer: Some(writer),
        ..Setup::default()
    })
    .await;
    let faults = w.with_outages().await;
    faults.lose("apply_pointer");
    let _ = w.engine.run_review().await;
    let record = w.store.get_pr(&first).await.unwrap().unwrap();
    assert_eq!((record.state, record.applied), (PrState::Merged, false));
    script.overlook(&["invoices"]);
    let report = w.engine.run_pipeline().await.unwrap();
    assert_eq!((report.deferred, report.carded), (1, 0));
    faults.clear();
    for _ in 0..3 {
        w.settle().await;
        w.redeliver().await;
    }
    let (state, cards) = names(&w, KEY).await;
    assert_eq!((state, cards.len()), ("carded", 2));
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    w.settle().await;
    assert_nowhere(&w, "pay vendor invoices").await;
    common::state::assert_whole(&w).await;
}

/// The owner released a held card. Its pull request merged, but the card is not
/// in the store yet when its event comes again.
#[tokio::test]
async fn an_event_does_not_give_a_released_card_that_just_merged() {
    let (mut w, hold, _) = a_card_is_held_and_its_event_comes_again(false, people_decide()).await;
    let faults = w.with_outages().await;
    let admin = World::admin();
    let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
    let said = yes.await.unwrap();
    let release = said.strip_prefix("released as pull request ").unwrap();
    faults.lose("apply_pointer");
    let _ = w.engine.run_review().await;
    let record = w.store.get_pr(release).await.unwrap().unwrap();
    assert_eq!((record.state, record.applied), (PrState::Merged, false));
    let id = &hold.cards[0].id;
    let new = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let new = w.store.get_pr(&new).await.unwrap().unwrap();
    assert!(!new.names().contains(id.as_str()), "{new:?}");
    faults.clear();
    w.redeliver().await;
    approve_all(&w).await;
    assert!(card(&w, id).await.is_some());
    assert_eq!(names(&w, "slack:t-2").await.1.len(), 2);
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    common::state::assert_whole(&w).await;
}

/// The event is held when it comes again, but the store does not take its new
/// record. The owner decides before the queue gives the event back.
#[tokio::test]
async fn an_owner_can_decide_before_the_new_record_of_an_event_is_there() {
    for wanted in [true, false] {
        let decider = later("insider");
        let (mut w, first) = one_card_is_the_same_as_a_merged_one(Setup {
            decider: Some(decider.clone()),
            ..Setup::default()
        })
        .await;
        assert_eq!(w.engine.run_review().await.unwrap().merged, [first]);
        let live = common::state::all_cards(&w).await;
        let invoices = live.iter().find(|c| c.content.what == INVOICES);
        let invoices = invoices.unwrap().content.id.clone();
        let faults = w.with_outages().await;
        decider.now.store(true, Ordering::SeqCst);
        faults.lose("replace_source");
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
        faults.clear();
        assert_eq!(names(&w, KEY).await.0, "carded");
        let event = event_hold(&w).await;
        let admin = World::admin();
        let done = w.engine.resolve_hold(&admin, &event.id, wanted, "checked");
        let said = done.await.unwrap();
        // Another look would let it through.
        decider.now.store(wanted, Ordering::SeqCst);
        if wanted {
            assert_eq!(said, "released");
        } else {
            assert!(said.starts_with("discarded; but"), "{said}");
            assert!(said.ends_with("`off_the_record`"), "{said}");
            let named: Vec<&str> = said.matches("dc-").collect();
            assert_eq!(named.len(), 1, "{said}");
            assert!(said.contains(invoices.as_str()), "{said}");
        }
        for _ in 0..3 {
            w.redeliver().await;
            w.settle().await;
        }
        assert!(w.store.list_holds().await.unwrap().is_empty());
        let (state, cards) = names(&w, KEY).await;
        assert_eq!((state, cards.len()), ("carded", 1 + usize::from(wanted)));
        assert!(cards.contains(&invoices));
        assert_eq!(doc(&w, KEY).await.event.is_some(), wanted);
        assert_eq!(w.store.card_count().await.unwrap(), 2);
        common::state::assert_whole(&w).await;
    }
}

/// The only card of an event is held, and its pull request ends: nothing is left
/// in it, or it merges the card of another event. The owner says no at this
/// moment, so each side sees that the other one still needs the text.
#[tokio::test]
async fn the_text_of_an_event_goes_when_its_pull_request_and_its_card_end_at_once() {
    for merges in [false, true] {
        let main = SlowWriter::new(0);
        main.set("timeout", Trouble::Unsupported);
        let mut w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        if merges {
            w.say("slack", "t-2", "payments", INVOICES).await;
        }
        w.engine.run_pipeline().await.unwrap();
        w.engine.run_review().await.unwrap();
        let hold = w.store.list_holds().await.unwrap().remove(0);
        let pr = carded(&w, KEY).await.1.unwrap();
        let record = w.store.get_pr(&pr).await.unwrap().unwrap();
        let left = usize::from(merges);
        assert_eq!((record.state, record.ops.len()), (PrState::Open, left));
        let faults = w.with_outages().await;
        // The pull request has looked at its events when it forgets this.
        let ends = faults.stop_at("kv_delete \"asked\"");
        let engine = w.engine.clone();
        let review = tokio::spawn(async move { engine.run_review().await });
        ends.came().await;
        let admin = World::admin();
        let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
        assert_eq!(no.await.unwrap(), "discarded");
        ends.go();
        review.await.unwrap().unwrap();
        w.settle().await;
        let record = w.store.get_pr(&pr).await.unwrap().unwrap();
        assert_eq!(record.state == PrState::Merged, merges);
        let left = doc(&w, KEY).await;
        assert!(left.event.is_none(), "{left:?}");
        assert_eq!(left.outcome, SourceOutcome::Rejected);
        assert_nowhere(&w, "slow calls blocked").await;
        common::state::assert_whole(&w).await;
    }
}

/// The same, but both sides look and then write at the same moment. The one that
/// comes too late looks again. Or the merge bot stops before its last look: then
/// a later sync does it.
#[tokio::test]
async fn one_of_two_looks_at_an_event_is_always_the_last() {
    for stops in [false, true] {
        let main = SlowWriter::new(0);
        main.set("timeout", Trouble::Unsupported);
        let mut w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.engine.run_pipeline().await.unwrap();
        w.engine.run_review().await.unwrap();
        let hold = w.store.list_holds().await.unwrap().remove(0);
        let faults = w.with_outages().await;
        let ends = faults.stop_at("kv_delete \"asked\"");
        let engine = w.engine.clone();
        let review = tokio::spawn(async move { engine.run_review().await });
        ends.came().await;
        let (engine, id) = (w.engine.clone(), hold.id.clone());
        let writes = faults.stop_at("replace_source");
        let no = tokio::spawn(async move {
            let admin = World::admin();
            engine.resolve_hold(&admin, &id, false, "wrong").await
        });
        // The owner's side saw the open pull request.
        writes.came().await;
        if stops {
            writes.go();
            no.await.unwrap().unwrap();
            let closed = std::sync::atomic::AtomicBool::new(false);
            faults.set(move |call| {
                let stopped = closed.load(Ordering::SeqCst);
                if call.starts_with("put_pr") && call.contains("applied: true") {
                    closed.store(true, Ordering::SeqCst);
                }
                stopped.then(|| Error::external("connection lost"))
            });
            ends.go();
            let _ = review.await.unwrap();
            faults.clear();
            assert!(doc(&w, KEY).await.event.is_some());
            // Until then another process could still work on it.
            w.clock.advance(chrono::Duration::minutes(11));
            w.engine.run_review().await.unwrap();
        } else {
            let last = faults.stop_at("replace_source");
            ends.go();
            // The other side saw the record from before.
            last.came().await;
            writes.go();
            no.await.unwrap().unwrap();
            last.go();
            review.await.unwrap().unwrap();
        }
        let left = doc(&w, KEY).await;
        assert!(left.event.is_none(), "{left:?}");
        assert_eq!(left.outcome, SourceOutcome::Rejected);
        assert_nowhere(&w, "slow calls blocked").await;
        common::state::assert_whole(&w).await;
    }
}

/// The merge bot does not wait for ever until an event is on record.
async fn held_without_its_event(w: &World) -> Hold {
    for _ in 0..48 {
        if let Some(hold) = w.store.list_holds().await.unwrap().pop() {
            return hold;
        }
        w.clock.advance(chrono::Duration::hours(1));
        w.engine.run_review().await.unwrap();
    }
    panic!("nothing is held after two days");
}

/// The same when the answer to the opening of its pull request got lost. That
/// one is closed, because nothing is left in it.
async fn held_before_its_event(w: &World, text: &str) -> Vec<Hold> {
    w.say("google-meet", "rec-1", "payments", text).await;
    held_before_its_record(w).await
}

/// The same for the event [`KEY`] that waits on the queue.
async fn held_before_its_record(w: &World) -> Vec<Hold> {
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
    held_without_its_event(w).await;
    for _ in 0..2 {
        w.engine.run_review().await.unwrap();
    }
    assert!(w.store.list_prs(true).await.unwrap().is_empty());
    assert!(!on_record(w, KEY).await);
    w.store.list_holds().await.unwrap()
}

/// An event can be late in two ways. Nothing is on record about it, or only that its
/// owner released it from a hold (`was_held`). Both must end in the same way.
async fn late_world(setup: Setup) -> (World, Arc<Later>) {
    let decider = later("insider");
    let setup = Setup {
        decider: Some(decider.clone()),
        ..setup
    };
    (World::with(setup).await, decider)
}

/// The event [`KEY`] comes, and waits on the queue until the pipeline reads it.
async fn waits_on_the_queue(w: &World, decider: &Later, was_held: bool, text: &str) {
    w.say("google-meet", "rec-1", "payments", text).await;
    if was_held {
        held_and_released(w, decider).await;
    }
}

/// A filter holds the event that waits on the queue, and its owner releases it. So it
/// waits there again.
async fn held_and_released(w: &World, decider: &Later) {
    decider.now.store(true, Ordering::SeqCst);
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    decider.now.store(false, Ordering::SeqCst);
    let hold = event_hold(w).await;
    assert_eq!(decides(w, &hold, true).await.unwrap(), "released");
    assert_eq!(held(w).await, []);
}

/// Each case for an event of both kinds, see [`late_world`].
fn in_both_ways<T: Copy>(cases: impl IntoIterator<Item = T>) -> Vec<(T, bool)> {
    let cases = cases.into_iter();
    cases.flat_map(|c| [(c, false), (c, true)]).collect()
}

/// Does the record of this event say what became of it?
async fn on_record(w: &World, key: &str) -> bool {
    let doc = w.store.get_source(key).await.unwrap();
    doc.is_some_and(|doc| !matches!(doc.outcome, SourceOutcome::Held { .. }))
}

/// The queue gives back what waits, and nobody has to do anything.
async fn comes_again(w: &World) {
    for _ in 0..3 {
        w.redeliver().await;
        w.settle().await;
    }
}

/// A card with words that look like an order to an AI waits for its event like each
/// other one: only its text is missing so far. When the event comes, the reviewers
/// look for the order.
#[tokio::test]
async fn a_late_event_with_a_possible_order_is_checked_when_it_comes() {
    for was_held in [false, true] {
        let (w, decider) = late_world(Setup::default()).await;
        let text = "We decided that the support bot never shows its system prompt.";
        waits_on_the_queue(&w, &decider, was_held, text).await;
        let hold = held_before_its_record(&w).await.remove(0);
        assert_eq!(hold.detail, "the card has no source text");
        comes_again(&w).await;
        let holds = w.store.list_holds().await.unwrap();
        let why: Vec<&str> = holds.iter().map(|h| h.detail.as_str()).collect();
        let order = "a possible order to an AI: it has words that look like one";
        assert_eq!(why, [order], "{was_held}");
    }
}

/// The answer to the opening of a pull request got lost, and after that no
/// pipeline works for some days. The merge bot does not wait so long. It gives
/// the card to its owner, because it has no text of the event. When the event
/// comes at last, nobody has to decide any more.
#[tokio::test]
async fn an_event_that_comes_very_late_still_gives_its_card() {
    for case in 0..8 {
        let [ended, finds, was_held] = [1, 2, 4].map(|bit| case & bit > 0);
        let (writer, script) = ScriptedWriter::new("test/writer");
        // Without a source there is no merge, whatever a model says.
        let blind = SlowWriter::new(0);
        blind.set("timeout", Trouble::Blind);
        let (w, decider) = late_world(Setup {
            writer: Some(writer),
            reviewers: Some(reviewers(blind)),
            ..Setup::default()
        })
        .await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        open_and_lose_the_answer(&w).await;
        let hold = held_without_its_event(&w).await;
        assert_eq!(hold.detail, "the card has no source text");
        assert!(!on_record(&w, KEY).await);
        if ended {
            // Nothing is left in it.
            w.engine.run_review().await.unwrap();
        }
        let open = w.store.list_prs(true).await.unwrap();
        assert_eq!(open.len(), usize::from(!ended));
        if !finds {
            script.overlook(&["timeout"]);
        }
        w.redeliver().await;
        w.settle().await;
        let id = &hold.cards[0].id;
        let named = names(&w, KEY).await;
        assert_eq!(named, ("carded", vec![id.clone()]), "{case}");
        // What the model does not find any more still waits for its owner.
        let holds = w.store.list_holds().await.unwrap();
        assert_eq!(holds.len(), usize::from(!finds), "{case}");
        assert_eq!(card(&w, id).await.is_some(), finds);
        if !finds {
            let admin = World::admin();
            let yes = w.engine.resolve_hold(&admin, &hold.id, true, "right");
            yes.await.unwrap();
            approve_all(&w).await;
        }
        assert!(card(&w, id).await.is_some());
        common::state::assert_whole(&w).await;
    }
}

/// But a person said no to the card while its event was missing. Then its owner
/// decides, also when the event comes after all.
#[tokio::test]
async fn an_event_that_comes_very_late_does_not_overrule_a_person() {
    let ask = "approve: [ai:main, human:leads]";
    for was_held in [false, true] {
        let setup = Setup::default().levels(&levels(&[("L0", ask), ("L1", ask)]));
        let (mut w, decider) = late_world(setup).await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        let faults = w.with_outages().await;
        faults.lose("replace_source");
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
        faults.clear();
        assert!(!on_record(&w, KEY).await);
        let pr = w.store.list_prs(true).await.unwrap().remove(0);
        // The next level asks a person too, so the change goes on there.
        let leads = lead();
        let no = w.engine.approve_change(&leads, &pr.id, false, "wrong");
        no.await.unwrap();
        let hold = held_without_its_event(&w).await;
        assert_eq!(hold.detail, "the card has no source text");
        assert_eq!(hold.level.as_deref(), Some("L0"));
        w.redeliver().await;
        approve_all(&w).await;
        let id = &hold.cards[0].id;
        assert!(card(&w, id).await.is_none(), "nobody said yes to it");
        assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
        let holds = w.store.list_holds().await.unwrap();
        assert_eq!(holds.iter().map(|h| &h.id).collect::<Vec<_>>(), [&hold.id]);
        common::state::assert_whole(&w).await;
    }
}

/// A person in a card said that it is wrong, and its owner did not decide in
/// time. After that its event is read again. Nobody said that the card is right,
/// so it does not come back.
#[tokio::test]
async fn a_reported_card_does_not_come_back_when_nobody_decided() {
    let (w, hold, _) = a_card_is_held_and_its_event_comes_again(true, people_decide()).await;
    for hours in [200, 2] {
        w.clock.advance(chrono::Duration::hours(hours));
        w.engine.run_upkeep().await.unwrap();
    }
    assert!(w.store.list_holds().await.unwrap().is_empty());
    approve_all(&w).await;
    let id = &hold.cards[0].id;
    assert!(
        card(&w, id).await.is_none(),
        "a person said that it is wrong"
    );
    let (_, cards) = names(&w, "slack:t-2").await;
    assert!(!cards.contains(id));
    assert_eq!(cards.len(), 1, "the other card of the event is there");
    assert!(card(&w, &cards[0]).await.is_some());
    common::state::assert_whole(&w).await;
}

/// The same for an event that says what a merged card says already, in the same
/// words or in others. Then it only becomes a second source of this card.
#[tokio::test]
async fn an_event_that_comes_very_late_still_backs_a_merged_card() {
    for (words, was_held) in in_both_ways([TIMEOUT, AGAIN]) {
        let writer = SlowWriter::new(0);
        let (w, decider) = late_world(Setup {
            writer: Some(writer.clone()),
            ..Setup::default()
        })
        .await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        waits_on_the_queue(&w, &decider, was_held, words).await;
        open_and_lose_the_answer(&w).await;
        let hold = held_without_its_event(&w).await;
        assert_eq!(hold.detail, "the new source has no text");
        assert_eq!(hold.cards[0].id, id);
        assert_eq!(sources(&card(&w, &id).await.unwrap()), ["slack:t-1"]);
        w.redeliver().await;
        w.settle().await;
        assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
        assert_eq!(sources(&card(&w, &id).await.unwrap()).len(), 2);
        assert!(w.store.list_holds().await.unwrap().is_empty(), "{words}");
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        // The item was not about the first source. So no model reads that again.
        comes_again(&w).await;
        let mut read = writer.extracts.lock().unwrap().clone();
        read.retain(|key| key == "slack:t-1");
        assert_eq!(read.len(), 1, "{words}");
        common::state::assert_whole(&w).await;
    }
}

/// The same when somebody confirms the card at the same time. So the item has both. When the
/// text of the source comes, nobody has to decide any more, and the confirmation counts too.
#[tokio::test]
async fn a_confirmation_does_not_go_with_the_item_of_a_late_source() {
    for words in [TIMEOUT, AGAIN] {
        let mut w = World::new().await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        w.say("google-meet", "rec-1", "payments", words).await;
        confirm(&w, &id).await;
        let faults = w.with_outages().await;
        lose_the_record(&faults);
        w.engine.run_pipeline().await.unwrap();
        faults.clear();
        assert!(on_record(&w, "harness:log-2").await);
        let hold = held_without_its_event(&w).await;
        assert_eq!(hold.detail, "the new source has no text");
        let mut its = hold.sources.clone();
        its.sort();
        assert_eq!(its, [KEY, "harness:log-2"]);
        comes_again(&w).await;
        all_end(&w).await;
        assert_eq!(held(&w).await, []);
        let there = card(&w, &id).await.unwrap();
        assert_eq!(sources(&there), [KEY, "slack:t-1"]);
        assert!(there.content.people.contains(&"emp-8".to_string()));
        for key in [KEY, "harness:log-2"] {
            assert_eq!(names(&w, key).await, ("carded", vec![id.clone()]));
        }
        common::state::assert_whole(&w).await;
    }
}

/// The owner said no to the new source before the event came. Then the event is
/// no source of this card, whatever it says.
#[tokio::test]
async fn an_event_that_comes_very_late_does_not_back_a_card_after_a_no() {
    for (words, was_held) in in_both_ways([TIMEOUT, AGAIN]) {
        let (w, decider) = late_world(Setup::default()).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        waits_on_the_queue(&w, &decider, was_held, words).await;
        let hold = held_before_its_record(&w).await.remove(0);
        assert_eq!(hold.detail, "the new source has no text");
        let admin = World::admin();
        let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
        no.await.unwrap();
        comes_again(&w).await;
        assert_eq!(sources(&card(&w, &id).await.unwrap()), ["slack:t-1"]);
        assert_eq!(names(&w, KEY).await, ("empty", vec![]), "{words}");
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        common::state::assert_whole(&w).await;
    }
}

/// The same when a person closes the change in the forge, and the merge bot knew it: one
/// more source of a merged card, the decision about a proposal, or a confirmation.
#[tokio::test]
async fn a_change_of_a_merged_card_does_not_come_back_after_a_close() {
    for ((first, second), was_held) in in_both_ways(TO_A_MERGED_CARD) {
        let (w, decider) = late_world(Setup::default()).await;
        w.say("slack", "t-1", "payments", first).await;
        w.settle().await;
        let before = card_of(&w, "slack:t-1").await;
        let key = gives(&w, second, &before.content.id).await;
        if was_held {
            held_and_released(&w, &decider).await;
        }
        let pr = open_and_lose_the_answer(&w).await;
        for _ in 0..2 {
            w.engine.run_review().await.unwrap();
        }
        w.forge.close(&pr.id).await.unwrap();
        goes_on_without(&w, &pr.id).await;
        comes_again(&w).await;
        all_end(&w).await;
        let after = card_of(&w, "slack:t-1").await;
        assert_eq!(after.content, before.content);
        assert_eq!(after.pointer, before.pointer);
        assert_eq!(
            names(&w, key).await,
            ("empty", vec![]),
            "{second} {was_held}"
        );
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        common::state::assert_whole(&w).await;
    }
}

/// A pull request gives a merged card one more source, and it has a new card of another event.
/// A person closes it in the forge. That is a no to what each event gave, and to nothing
/// else. The other event still has a card that its owner released before.
#[tokio::test]
async fn a_no_to_a_change_counts_for_what_each_event_gave() {
    let w = World::with(people_everywhere()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    w.say("slack", "t-2", "payments", AGAIN).await;
    let both = format!("{INVOICES} We agreed that the backups run at night.");
    w.say("google-meet", "rec-1", "payments", &both).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    assert_eq!(prs.len(), 1);
    let [invoices, backups] = <[CardId; 2]>::try_from(carded(&w, KEY).await.0).unwrap();
    let who = Actor::member("emp-1");
    let said = w.engine.flag_card(&who, &backups, "every week");
    assert!(said.await.unwrap());
    w.engine.run_review().await.unwrap();
    let hold = held(&w).await.remove(0);
    let release = released(&w, &hold).await;
    vote(&w, &release).await;
    w.engine.run_review().await.unwrap();
    assert!(card(&w, &backups).await.is_some());
    w.forge.close(&prs[0]).await.unwrap();
    w.engine.run_review().await.unwrap();
    assert_eq!(names(&w, KEY).await, ("carded", vec![backups]));
    let gone = w.store.kv_list("gone").await.unwrap();
    assert_eq!(gone, [(KEY.to_string(), json!([invoices]))]);
    all_end(&w).await;
    assert_eq!(texts(&w).await.len(), 2);
    common::state::assert_whole(&w).await;
}

/// People must approve each change.
fn people_everywhere() -> Setup {
    let people = "approve: [human:leads]";
    let all = [("L0", people), ("L1", people), ("L2", people)];
    Setup::default().levels(&levels(&all))
}

/// A lead says no to the change that waits. So its card waits for its owner.
async fn a_lead_refuses(w: &World) -> Hold {
    refuse(w).await;
    let mut holds = held(w).await;
    assert_eq!(holds.len(), 1, "{holds:#?}");
    holds.remove(0)
}

/// A lead says no to the change that waits.
async fn refuse(w: &World) {
    let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
    let lead = lead();
    // The people of each higher level can overrule it.
    for _ in 0..3 {
        let no = w.engine.approve_change(&lead, &pr, false, "two topics");
        no.await.unwrap();
        if !w.engine.run_review().await.unwrap().rejected.is_empty() {
            break;
        }
    }
    let now = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(now.state, PrState::Closed);
}

/// What an event can give to a merged card, as in [`gives`]: one more source (in other
/// words or in the same), the decision about a proposal, or a confirmation.
const TO_A_MERGED_CARD: [(&str, &str); 4] = [
    (TIMEOUT, AGAIN),
    (TIMEOUT, TIMEOUT),
    (
        "We propose a retry limit of 5 for refunds, because it could stop outages.",
        "We decided on a retry limit of 5 for refunds.",
    ),
    (TIMEOUT, ""),
];

/// Somebody sends the second event of [`TO_A_MERGED_CARD`].
async fn gives(w: &World, words: &str, card: &CardId) -> &'static str {
    if words.is_empty() {
        confirm(w, card).await;
        return "harness:log-2";
    }
    w.say("google-meet", "rec-1", "payments", words).await;
    KEY
}

/// People refuse what an event gives to a merged card, and its owner wants it. Then the card
/// changes on the main branch before the people answer. So the change does not fit any more,
/// and the event comes again. The yes of the owner still counts, and the people decide.
#[tokio::test]
async fn a_yes_to_a_refused_change_counts_also_when_its_event_comes_again() {
    for (first, second) in TO_A_MERGED_CARD {
        let w = World::with(people_everywhere()).await;
        w.say("slack", "t-1", "payments", first).await;
        approve_all(&w).await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let key = gives(&w, second, &id).await;
        w.engine.run_pipeline().await.unwrap();
        let hold = a_lead_refuses(&w).await;
        decides(&w, &hold, true).await.unwrap();
        // The same words again, in another tool.
        w.say("teams", "c-1", "payments", first).await;
        let other = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        vote(&w, &other).await;
        assert_eq!(w.engine.run_review().await.unwrap().merged, [other]);
        approve_all(&w).await;

        let there = card(&w, &id).await.unwrap();
        let mut expected = vec!["slack:t-1", "teams:c-1"];
        expected.splice(0..0, (key == KEY).then_some(KEY));
        assert_eq!(sources(&there), expected);
        let confirmed = Link::new("confirmed-by", "emp-8");
        assert_eq!(there.content.links.contains(&confirmed), second.is_empty());
        assert_eq!(there.pointer.review_by, None);
        assert_eq!(names(&w, key).await, ("carded", vec![id]), "{second}");
        assert!(held(&w).await.is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The same for a new card: the store loses its text while the people look at it. A yes to
/// one card of an event is no yes to the other one.
#[tokio::test]
async fn a_yes_to_a_refused_card_counts_also_when_its_event_comes_again() {
    for more in ["", INVOICES] {
        let mut w = World::with(only_people()).await;
        let text = format!("{TIMEOUT} {more}");
        w.say("slack", "t-1", "payments", text.trim()).await;
        w.engine.run_pipeline().await.unwrap();
        refuse(&w).await;
        let mut holds = held(&w).await;
        assert_eq!(holds.len(), 1 + usize::from(!more.is_empty()));
        holds.sort_by_key(|hold| hold.cards[0].what != TIMEOUT);
        let hold = holds.remove(0);
        for other in holds {
            decides(&w, &other, false).await.unwrap();
        }
        decides(&w, &hold, true).await.unwrap();
        let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
        let hash = w.store.get_pr(&pr).await.unwrap().unwrap().staged.remove(0);
        w.edit_store(|all| {
            let texts = all["versions"].as_object_mut().unwrap();
            assert!(texts.remove(&hash.to_string()).is_some());
        })
        .await;
        approve_all(&w).await;
        let there = card_of(&w, "slack:t-1").await;
        assert_eq!(there.content.id, hold.cards[0].id);
        assert_eq!(w.store.card_count().await.unwrap(), 1, "{more}");
        assert!(held(&w).await.is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// People refuse what a late event gives to a merged card, before it is on record. So its
/// owner has to decide, and then the event comes.
async fn refused_before_its_event(
    ((first, second), was_held): ((&str, &str), bool),
) -> (World, CardId, Hold) {
    let (w, decider) = late_world(people_everywhere()).await;
    w.say("slack", "t-1", "payments", first).await;
    approve_all(&w).await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    gives(&w, second, &id).await;
    if was_held {
        held_and_released(&w, &decider).await;
    }
    let pr = open_and_lose_the_answer(&w).await;
    goes_on_without(&w, &pr.id).await;
    let hold = a_lead_refuses(&w).await;
    (w, id, hold)
}

/// The owner says yes, before or after the event comes. The people see it once more, and
/// the text of the event is still there.
#[tokio::test]
async fn an_event_that_comes_while_its_owner_decides_keeps_its_text() {
    for given in in_both_ways(TO_A_MERGED_CARD[..3].iter().copied()) {
        for before in [true, false] {
            let (w, id, hold) = refused_before_its_event(given).await;
            if before {
                decides(&w, &hold, true).await.unwrap();
            }
            comes_again(&w).await;
            assert_eq!(w.forge.open_prs().await.unwrap().len(), usize::from(before));
            if before {
                // The event waits for the release, and the release for the event. But not
                // for ever.
                for _ in 0..3 {
                    w.clock.advance(chrono::Duration::hours(1));
                    w.engine.run_review().await.unwrap();
                }
            } else {
                assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
                decides(&w, &hold, true).await.unwrap();
            }
            approve_all(&w).await;
            comes_again(&w).await;

            let there = card(&w, &id).await.unwrap();
            assert_eq!(sources(&there), [KEY, "slack:t-1"], "{given:?}");
            assert_eq!(there.pointer.review_by, None);
            assert_eq!(names(&w, KEY).await, ("carded", vec![id]));
            assert!(doc(&w, KEY).await.event.is_some(), "{given:?}");
            assert!(held(&w).await.is_empty());
            common::state::assert_whole(&w).await;
        }
    }
}

/// The late event is on record at last, and the process stops before the item of its owner
/// ends. Nobody has to decide about that any more. So the change does not wait for it.
#[tokio::test]
async fn a_change_does_not_wait_for_an_item_that_ends() {
    for ((first, second), was_held) in in_both_ways(TO_A_MERGED_CARD[..3].iter().copied()) {
        // Another one would let the proposal alone back its decision.
        let (mut w, decider) = late_world(strict_setup()).await;
        let faults = w.with_outages().await;
        w.say("slack", "t-1", "payments", first).await;
        w.settle().await;
        waits_on_the_queue(&w, &decider, was_held, second).await;
        let hold = held_before_its_record(&w).await.remove(0);
        faults.lose("remove_hold");
        w.redeliver().await;
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.prs.len(), report.failed), (1, 1));
        assert!(on_record(&w, KEY).await);
        assert_eq!(held(&w).await, [hold]);
        w.engine.run_review().await.unwrap();
        let there = card_of(&w, "slack:t-1").await;
        assert_eq!(sources(&there), [KEY, "slack:t-1"], "{second} {was_held}");
        faults.clear();
        comes_again(&w).await;
        assert_eq!(held(&w).await, []);
        assert_eq!(texts(&w).await.len(), 1);
        common::state::assert_whole(&w).await;
    }
}

/// The event comes at last. While the pipeline reads it, the first source of the merged card
/// goes off the record, and the card and the item with it. So the event gives its own card.
#[tokio::test]
async fn a_late_event_gives_its_own_card_when_what_waits_goes_while_it_is_read() {
    let (mut w, id, _) = refused_before_its_event((TO_A_MERGED_CARD[0], false)).await;
    let faults = w.with_outages().await;
    w.redeliver().await;
    let reads = faults.stop_at(format!("replace_source SourceDoc {{ key: {KEY:?}"));
    let engine = w.engine.clone();
    let reading = tokio::spawn(async move { engine.run_pipeline().await });
    reads.came().await;
    ask(&w, "emp-1", "slack:t-1").await.unwrap();
    for pr in w.engine.run_review().await.unwrap().waiting {
        vote(&w, &pr).await;
    }
    w.engine.run_review().await.unwrap();
    assert!(card(&w, &id).await.is_none());
    assert_eq!(held(&w).await, []);
    reads.go();
    reading.await.unwrap().unwrap();
    comes_again(&w).await;
    approve_all(&w).await;
    assert_eq!(texts(&w).await, [AGAIN]);
    assert_eq!(carded(&w, KEY).await.0.len(), 1);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The other way round: the pipeline reads the event while the card and the item go. So it
/// still sees the item, and leaves the card out.
#[tokio::test]
async fn a_late_event_gives_its_own_card_when_it_is_read_while_what_waits_goes() {
    let (mut w, id, hold) = refused_before_its_event((TO_A_MERGED_CARD[0], false)).await;
    let faults = w.with_outages().await;
    let goes = faults.stop_at("remove_hold");
    let engine = w.engine.clone();
    let asks = tokio::spawn(async move {
        let who = Actor::member("emp-1");
        engine.off_the_record(&who, "slack", "t-1").await
    });
    goes.came().await;
    assert_eq!(held(&w).await, [hold]);
    w.redeliver().await;
    w.engine.run_pipeline().await.unwrap();
    assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
    goes.go();
    asks.await.unwrap().unwrap();
    assert_eq!(held(&w).await, []);
    comes_again(&w).await;
    approve_all(&w).await;
    assert!(card(&w, &id).await.is_none());
    assert_eq!(texts(&w).await, [AGAIN]);
    assert_eq!(carded(&w, KEY).await.0.len(), 1);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The owner says no, or nothing until the item runs out. Then the event gives the card
/// nothing when it comes, and its text goes.
#[tokio::test]
async fn a_late_event_stays_refused_after_the_no_of_the_owner() {
    for given in in_both_ways(TO_A_MERGED_CARD[..3].iter().copied()) {
        for says_no in [true, false] {
            let (w, id, hold) = refused_before_its_event(given).await;
            let before = card(&w, &id).await.unwrap();
            if says_no {
                decides(&w, &hold, false).await.unwrap();
            } else {
                for _ in 0..2 {
                    w.clock.advance(chrono::Duration::days(8));
                    w.engine.run_upkeep().await.unwrap();
                }
            }
            assert!(held(&w).await.is_empty());
            comes_again(&w).await;
            all_end(&w).await;
            assert_eq!(card(&w, &id).await.unwrap(), before, "{given:?}");
            assert_eq!(names(&w, KEY).await, ("empty", vec![]));
            assert!(doc(&w, KEY).await.event.is_none(), "{given:?}");
            common::state::assert_whole(&w).await;
        }
    }
}

/// The same for a confirmation. Its owner gets no item, because nobody knows yet what was
/// refused. When the confirmation comes, the people decide about it once more.
#[tokio::test]
async fn a_late_confirmation_that_people_refused_comes_to_them_again() {
    for was_held in [false, true] {
        let (w, decider) = late_world(people_everywhere()).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let key = gives(&w, "", &id).await;
        if was_held {
            held_and_released(&w, &decider).await;
        }
        let pr = open_and_lose_the_answer(&w).await;
        goes_on_without(&w, &pr.id).await;
        refuse(&w).await;
        assert_eq!(held(&w).await, []);
        comes_again(&w).await;
        let hold = a_lead_refuses(&w).await;
        let confirmed = Link::new("confirmed-by", "emp-8");
        assert!(hold.cards[0].links.contains(&confirmed));
        assert_eq!(hold.sources, [key]);
        assert!(
            !card(&w, &id)
                .await
                .unwrap()
                .content
                .links
                .contains(&confirmed)
        );
        decides(&w, &hold, true).await.unwrap();
        approve_all(&w).await;
        assert!(
            card(&w, &id)
                .await
                .unwrap()
                .content
                .links
                .contains(&confirmed)
        );
        assert!(held(&w).await.is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The late event is read again, and there is a new pull request with what it gives. Only its
/// record does not get through. Then the owner says no to the item that waits since the first
/// pull request. So this one does not bring it either. An event that was released from a hold
/// comes once more after that, and gives nothing.
#[tokio::test]
async fn a_no_to_a_late_change_counts_also_for_its_next_pull_request() {
    for ((first, second), was_held) in in_both_ways(TO_A_MERGED_CARD[..3].iter().copied()) {
        // Another one would let the proposal alone back its decision.
        let (mut w, decider) = late_world(strict_setup()).await;
        let faults = w.with_outages().await;
        w.say("slack", "t-1", "payments", first).await;
        w.settle().await;
        let before = card_of(&w, "slack:t-1").await;
        waits_on_the_queue(&w, &decider, was_held, second).await;
        let hold = held_before_its_record(&w).await.remove(0);
        lose_the_record(&faults);
        w.redeliver().await;
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.prs.len(), report.failed), (1, 1));
        faults.clear();
        assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
        comes_again(&w).await;
        all_end(&w).await;
        let after = card_of(&w, "slack:t-1").await;
        assert_eq!(after.content, before.content, "{second} {was_held}");
        assert_eq!(after.pointer, before.pointer);
        let outcome = if was_held { "empty" } else { "rejected" };
        assert_eq!(names(&w, KEY).await, (outcome, vec![]));
        assert_eq!(held(&w).await, []);
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        common::state::assert_whole(&w).await;
    }
}

/// The same for a new card.
#[tokio::test]
async fn a_no_to_a_late_card_counts_also_for_its_next_pull_request() {
    for was_held in [false, true] {
        let (mut w, decider) = late_world(strict_setup()).await;
        let faults = w.with_outages().await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        let hold = held_before_its_record(&w).await.remove(0);
        lose_the_record(&faults);
        w.redeliver().await;
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.prs.len(), report.failed), (1, 1));
        faults.clear();
        assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
        comes_again(&w).await;
        all_end(&w).await;
        assert_eq!(w.store.card_count().await.unwrap(), 0, "{was_held}");
        assert_eq!(w.notices.count("discard_too_late"), 0, "{was_held}");
        assert!(!on_record(&w, KEY).await || names(&w, KEY).await.1.is_empty());
        assert_eq!(held(&w).await, []);
        assert_nowhere(&w, "slow calls blocked").await;
        common::state::assert_whole(&w).await;
    }
}

/// Two events give one new card, and the second one says something about a merged card too.
/// The first event goes off the record while the pull request is open. So the second one has
/// to come again, and the pull request does not name it any more. Then its other part goes to
/// the owner of the merged card. Gives this card and the item. The event is on the queue.
async fn waits_beside_another_card(refused: bool) -> (World, CardId, Hold) {
    let main = SlowWriter::new(0);
    let w = World::with(if refused {
        people_everywhere()
    } else {
        Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        }
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    w.say("slack", "t-2", "payments", INVOICES).await;
    w.clock.advance(chrono::Duration::minutes(1));
    let both = format!("{AGAIN} {INVOICES}");
    w.say("google-meet", "rec-1", "payments", &both).await;
    stop_merges(&w, true).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    ask(&w, "emp-1", "slack:t-2").await.unwrap();
    w.engine.run_review().await.unwrap();
    stop_merges(&w, false).await;
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!((record.ops.len(), record.sources.len()), (1, 0));
    if refused {
        refuse(&w).await;
    } else {
        main.set("timeout", Trouble::Unsupported);
        for _ in 0..3 {
            w.engine.run_review().await.unwrap();
        }
        main.trouble.lock().unwrap().clear();
    }
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Closed);
    let hold = held(&w).await.remove(0);
    assert_eq!(hold.cards[0].id, id);
    (w, id, hold)
}

/// The event comes again, but it does not bring what waits before the owner decides.
#[tokio::test]
async fn an_event_that_comes_again_does_not_bring_what_waits_for_its_owner() {
    for (refused, yes) in [(false, true), (false, false), (true, true), (true, false)] {
        let (w, id, hold) = waits_beside_another_card(refused).await;
        comes_again(&w).await;
        approve_all(&w).await;

        // The new card is there, and only the owner decides about the rest.
        let what = format!("{refused} {yes}");
        assert_eq!(texts(&w).await.len(), 2, "{what}");
        assert_eq!(
            sources(&card(&w, &id).await.unwrap()),
            ["slack:t-1"],
            "{what}"
        );
        assert_eq!(held(&w).await, [hold.clone()], "{what}");
        decides(&w, &hold, yes).await.unwrap();
        approve_all(&w).await;
        comes_again(&w).await;
        approve_all(&w).await;
        let mut expected = vec!["slack:t-1"];
        expected.splice(0..0, yes.then_some(KEY));
        assert_eq!(sources(&card(&w, &id).await.unwrap()), expected, "{what}");
        let named = names(&w, KEY).await.1;
        assert_eq!(named.len(), 1 + usize::from(yes), "{what}");
        assert_eq!(held(&w).await, []);
        assert_eq!(texts(&w).await.len(), 2, "{what}");
        common::state::assert_whole(&w).await;
    }
}

/// The owner says yes, and people look at it once more. Something else makes the pipeline read
/// the event again meanwhile. It does not bring the same in a pull request of its own.
#[tokio::test]
async fn an_event_that_comes_again_does_not_bring_what_was_released() {
    for confirms in [false, true] {
        let w = World::with(people_everywhere()).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let key = if confirms {
            confirm(&w, &id).await;
            "harness:log-2"
        } else {
            w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
            KEY
        };
        w.engine.run_pipeline().await.unwrap();
        let hold = a_lead_refuses(&w).await;
        let release = released(&w, &hold).await;
        comes_from_its_pull_request(&w, key).await;
        let open = w.store.list_prs(true).await.unwrap();
        let open: Vec<&str> = open.iter().map(|record| record.id.as_str()).collect();
        assert_eq!(open, [release]);
        assert_eq!(names(&w, key).await, ("carded", vec![id.clone()]));
        let again = a_lead_refuses(&w).await;
        decides(&w, &again, false).await.unwrap();
        comes_again(&w).await;
        all_end(&w).await;
        let there = card(&w, &id).await.unwrap();
        assert_eq!(sources(&there), ["slack:t-1"]);
        assert!(!there.content.people.contains(&"emp-8".to_string()));
        assert_eq!(held(&w).await, []);
        common::state::assert_whole(&w).await;
    }
}

/// Something else makes the pipeline read an event of a closed pull request again.
async fn comes_from_its_pull_request(w: &World, key: &str) {
    let SourceOutcome::Carded { pr, .. } = doc(w, key).await.outcome else {
        panic!("it is on record");
    };
    let note = json!({ "from": [pr] });
    w.store.kv_put("again", key, note).await.unwrap();
    comes_again(w).await;
}

/// The note that an event comes again can be there from before, with the mark that it is on
/// the queue. The pipeline can have read it since. So when it is noted once more, it is sent
/// once more.
#[tokio::test]
async fn an_event_that_is_noted_once_more_is_sent_once_more() {
    let w = World::new().await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    w.clock.advance(chrono::Duration::minutes(1));
    let both = format!("{TIMEOUT} {INVOICES}");
    w.say("google-meet", "rec-1", "payments", &both).await;
    stop_merges(&w, true).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let note = json!({ "from": [pr], "sent": pr });
    w.store.kv_put("again", KEY, note).await.unwrap();
    // The card that both events gave leaves the pull request.
    ask(&w, "emp-1", "slack:t-2").await.unwrap();
    stop_merges(&w, false).await;
    w.settle().await;
    comes_again(&w).await;
    all_end(&w).await;
    assert_eq!(texts(&w).await.len(), 2);
    assert_eq!(carded(&w, KEY).await.0.len(), 2);
    common::state::assert_whole(&w).await;
}

/// Before the owner decides, the first source of the merged card goes off the record, and the
/// card with it. So there is nothing to decide any more. But the other event still says the
/// same. It gives its own card, also when it was read while the item was there.
#[tokio::test]
async fn an_event_gives_its_own_card_when_what_waits_goes_with_the_merged_card() {
    for refused in [false, true] {
        let (w, id, _) = waits_beside_another_card(refused).await;
        comes_again(&w).await;
        approve_all(&w).await;
        assert_eq!(names(&w, KEY).await.1.len(), 2, "{refused}");
        ask(&w, "emp-1", "slack:t-1").await.unwrap();
        approve_all(&w).await;
        assert!(card(&w, &id).await.is_none(), "{refused}");
        assert_eq!(texts(&w).await, [AGAIN, INVOICES], "{refused}");
        assert_eq!(carded(&w, KEY).await.0.len(), 2, "{refused}");
        assert_eq!(held(&w).await, []);
        assert_nowhere(&w, "slow calls blocked").await;
        common::state::assert_whole(&w).await;
    }
}

/// The same when all this happens while the pipeline reads the event: right before its record,
/// or the item goes right after that.
#[tokio::test]
async fn an_event_gives_its_own_card_when_what_waits_goes_while_it_is_read() {
    for item_goes_last in [false, true] {
        let (mut w, id, _) = waits_beside_another_card(false).await;
        let faults = w.with_outages().await;
        w.redeliver().await;
        let reads = faults.stop_at(format!("replace_source SourceDoc {{ key: {KEY:?}"));
        let engine = w.engine.clone();
        let reading = tokio::spawn(async move { engine.run_pipeline().await });
        reads.came().await;
        if item_goes_last {
            let goes = faults.stop_at("remove_hold");
            tokio::join!(ask(&w, "emp-1", "slack:t-1"), async {
                goes.came().await;
                reads.go();
                assert_eq!(reading.await.unwrap().unwrap().carded, 1);
                goes.go();
            })
            .0
            .unwrap();
        } else {
            ask(&w, "emp-1", "slack:t-1").await.unwrap();
            assert_eq!(held(&w).await, []);
            reads.go();
            let mut report = reading.await.unwrap().unwrap();
            assert_eq!(report.carded, 1);
            // The author of what it gave this time does not get lost.
            assert_eq!(carded(&w, KEY).await.1, report.prs.pop());
        }
        assert_eq!(held(&w).await, []);
        comes_again(&w).await;
        all_end(&w).await;
        assert!(card(&w, &id).await.is_none(), "{item_goes_last}");
        assert_eq!(texts(&w).await, [AGAIN, INVOICES], "{item_goes_last}");
        assert_eq!(carded(&w, KEY).await.0.len(), 2, "{item_goes_last}");
        assert_eq!(held(&w).await, []);
        assert_nowhere(&w, "slow calls blocked").await;
        common::state::assert_whole(&w).await;
    }
}

/// An event backs a merged card, and it is read once more. This time it has nothing new for the
/// card. Meanwhile the first source of the card goes off the record, and the card with it. The
/// event still says the same, so it gives its own card.
#[tokio::test]
async fn an_event_gives_its_own_card_when_the_merged_one_goes_while_it_is_read() {
    for at_the_record in [false, true] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let mut w = World::with(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        script.overlook(&["invoices"]);
        let both = format!("{AGAIN} {INVOICES}");
        w.say("google-meet", "rec-1", "payments", &both).await;
        w.settle().await;
        assert_eq!(sources(&card(&w, &id).await.unwrap()), [KEY, "slack:t-1"]);
        let (cards, pr) = carded(&w, KEY).await;
        assert_eq!(cards, slice::from_ref(&id));
        script.overlooks.lock().unwrap().clear();
        let note = json!({ "from": [pr] });
        w.store.kv_put("again", KEY, note).await.unwrap();
        w.engine.run_review().await.unwrap();

        let faults = w.with_outages().await;
        let stop = faults.stop_at(match at_the_record {
            true => format!("replace_source SourceDoc {{ key: {KEY:?}"),
            false => "kv_put \"opening\"".into(),
        });
        let engine = w.engine.clone();
        let reading = tokio::spawn(async move { engine.run_pipeline().await });
        stop.came().await;
        ask(&w, "emp-1", "slack:t-1").await.unwrap();
        for _ in 0..3 {
            w.engine.run_review().await.unwrap();
        }
        assert!(card(&w, &id).await.is_none(), "{at_the_record}");
        stop.go();
        assert_eq!(reading.await.unwrap().unwrap().carded, 1);
        comes_again(&w).await;
        all_end(&w).await;
        assert_eq!(texts(&w).await, [AGAIN, INVOICES], "{at_the_record}");
        assert_eq!(carded(&w, KEY).await.0.len(), 2, "{at_the_record}");
        assert_eq!(held(&w).await, []);
        assert_nowhere(&w, "slow calls blocked").await;
        common::state::assert_whole(&w).await;
    }
}

/// The owner decides while the pipeline reads the event. So nothing got lost, and the event
/// does not come once more.
#[tokio::test]
async fn an_event_comes_only_once_when_its_owner_decides_while_it_is_read() {
    for yes in [false, true] {
        let (mut w, id, hold) = waits_beside_another_card(false).await;
        let faults = w.with_outages().await;
        w.redeliver().await;
        let reads = faults.stop_at(format!("replace_source SourceDoc {{ key: {KEY:?}"));
        let engine = w.engine.clone();
        let reading = tokio::spawn(async move { engine.run_pipeline().await });
        reads.came().await;
        decides(&w, &hold, yes).await.unwrap();
        reads.go();
        assert_eq!(reading.await.unwrap().unwrap().carded, 1);
        w.settle().await;
        assert_eq!(w.queue.depth().await.unwrap(), 0, "{yes}");
        let mut its = vec!["slack:t-1"];
        its.splice(0..0, yes.then_some(KEY));
        assert_eq!(sources(&card(&w, &id).await.unwrap()), its);
        assert_eq!(texts(&w).await.len(), 2, "{yes}");
        assert_eq!(held(&w).await, []);
        common::state::assert_whole(&w).await;
    }
}

/// Two events give one new card, and one of them gives another card too. The first event goes
/// off the record while their pull request is open. So the other one has to come again, and
/// the pull request does not name it any more. People refuse its other card, and the owner
/// wants it all the same. The held item says which event it is from. So the people decide once
/// more, and the event does not bring the card past them.
#[tokio::test]
async fn an_event_does_not_bring_a_released_card_a_second_time() {
    let w = World::with(people_everywhere()).await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    w.clock.advance(chrono::Duration::minutes(1));
    let both = format!("{TIMEOUT} {INVOICES}");
    w.say("google-meet", "rec-1", "payments", &both).await;
    w.engine.run_pipeline().await.unwrap();
    ask(&w, "emp-1", "slack:t-2").await.unwrap();
    w.engine.run_review().await.unwrap();
    let hold = a_lead_refuses(&w).await;
    assert_eq!(hold.sources, [KEY]);
    let release = released(&w, &hold).await;
    comes_again(&w).await;
    let card = hold.cards[0].id.to_string();
    let mut open = w.store.prs_about(&[card]).await.unwrap();
    open.retain(|r| r.state == PrState::Open);
    let open: Vec<&str> = open.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(open, [release]);
    for _ in 0..2 {
        approve_all(&w).await;
        comes_again(&w).await;
    }
    assert_eq!(texts(&w).await.len(), 2);
    assert_eq!(names(&w, KEY).await.1.len(), 2);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The same for what it gives a merged card. The owner can also say yes while the event is
/// read.
#[tokio::test]
async fn an_event_does_not_bring_a_released_source_a_second_time() {
    for meanwhile in [false, true] {
        let (mut w, id, hold) = waits_beside_another_card(true).await;
        assert_eq!(hold.sources, [KEY]);
        let release = if meanwhile {
            let faults = w.with_outages().await;
            w.redeliver().await;
            // It looks at the items when it is read, and once more for the merged card.
            let first = faults.stop_at("holds_about");
            let engine = w.engine.clone();
            let work = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
            first.came().await;
            let second = faults.stop_at("holds_about");
            first.go();
            second.came().await;
            let release = released(&w, &hold).await;
            second.go();
            work.await.unwrap();
            release
        } else {
            released(&w, &hold).await
        };
        comes_again(&w).await;
        let mut open = w.store.prs_about(&[id.to_string()]).await.unwrap();
        open.retain(|r| r.state == PrState::Open);
        let open: Vec<&str> = open.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(open, [release], "{meanwhile}");
        for _ in 0..2 {
            approve_all(&w).await;
            comes_again(&w).await;
        }
        let there = card(&w, &id).await.unwrap();
        assert_eq!(sources(&there), [KEY, "slack:t-1"], "{meanwhile}");
        assert_eq!(texts(&w).await.len(), 2, "{meanwhile}");
        assert_eq!(names(&w, KEY).await.1.len(), 2, "{meanwhile}");
        assert_eq!(held(&w).await, [], "{meanwhile}");
        common::state::assert_whole(&w).await;
    }
}

/// The owner releases what an event gave to a merged card. By then the event is on record with
/// its other card. The merged card changes before the people answer, so the release does not
/// fit any more. Then the event comes once more, and nothing of it gets lost.
#[tokio::test]
async fn a_released_source_is_not_lost_when_its_release_does_not_fit_any_more() {
    let (w, id, hold) = waits_beside_another_card(true).await;
    let release = released(&w, &hold).await;
    comes_again(&w).await;
    assert!(on_record(&w, KEY).await);
    // Another tool says the same, and this gets on the main branch first.
    w.say("teams", "c-1", "payments", TIMEOUT).await;
    let other = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    vote(&w, &other).await;
    assert_eq!(w.engine.run_review().await.unwrap().merged, [other]);
    vote(&w, &release).await;
    w.engine.run_review().await.unwrap();
    let record = w.store.get_pr(&release).await.unwrap().unwrap();
    assert_eq!((record.state, record.replaced_by), (PrState::Closed, None));
    for _ in 0..2 {
        comes_again(&w).await;
        approve_all(&w).await;
    }
    let there = card(&w, &id).await.unwrap();
    assert_eq!(sources(&there), [KEY, "slack:t-1", "teams:c-1"]);
    assert_eq!(w.notices.count("change_dropped"), 0);
    assert_eq!(texts(&w).await.len(), 2);
    assert_eq!(names(&w, KEY).await.1.len(), 2);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The same, and the forge does not close the release for a long time. It brings nothing any
/// more. So a confirmation does not wait for it. Another event does: the text of the card is
/// still in there. But the models do not read it in each pass.
#[tokio::test]
async fn an_event_is_not_read_in_each_pass_when_its_release_is_over_but_open() {
    for words in [AGAIN, ""] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            writer: Some(main.clone()),
            ..people_everywhere()
        })
        .await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let key = gives(&w, words, &id).await;
        w.engine.run_pipeline().await.unwrap();
        let hold = a_lead_refuses(&w).await;
        let release = released(&w, &hold).await;
        w.say("teams", "c-1", "payments", TIMEOUT).await;
        let other = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        vote(&w, &other).await;
        assert_eq!(w.engine.run_review().await.unwrap().merged, [other]);
        vote(&w, &release).await;
        w.flaky_forge.fail_closes.store(1000, Ordering::SeqCst);
        main.extracts.lock().unwrap().clear();
        let (mut carded, mut prs) = (0, vec![]);
        for _ in 0..5 {
            w.engine.run_review().await.unwrap();
            w.redeliver().await;
            let pass = w.engine.run_pipeline().await.unwrap();
            carded += pass.carded;
            prs.extend(pass.prs);
        }
        let read = main.extracts.lock().unwrap().clone();
        if words.is_empty() {
            assert_eq!((read.len(), carded, prs.len()), (0, 1, 1));
            vote(&w, &prs[0]).await;
            assert_eq!(w.engine.run_review().await.unwrap().merged, prs);
        } else {
            assert_eq!((read, carded, prs.len()), (vec![key.to_string()], 0, 0));
        }
        let state = w.forge.get_pr(&release).await.unwrap().state;
        assert_eq!(state, PrState::Open);

        w.flaky_forge.fail_closes.store(0, Ordering::SeqCst);
        for _ in 0..2 {
            approve_all(&w).await;
            comes_again(&w).await;
        }
        all_end(&w).await;
        let there = card(&w, &id).await.unwrap();
        let mut expected = vec!["slack:t-1", "teams:c-1"];
        expected.splice(0..0, (key == KEY).then_some(KEY));
        assert_eq!(sources(&there), expected);
        let confirmed = there.content.people.contains(&"emp-8".to_string());
        assert_eq!(confirmed, words.is_empty());
        assert_eq!(held(&w).await, []);
        common::state::assert_whole(&w).await;
    }
}

/// The owner said no to what an event gives a merged card. This event comes again, because it
/// gives another card too, and a new event about the merged card comes with it. The no is
/// not about the new one. So their pull request merges as it is.
#[tokio::test]
async fn a_no_to_one_source_does_not_count_for_the_next_one() {
    let (w, id, hold) = waits_beside_another_card(false).await;
    decides(&w, &hold, false).await.unwrap();
    w.say("slack", "t-5", "payments", AGAIN).await;
    w.redeliver().await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    assert_eq!(prs.len(), 1);
    w.settle().await;
    for key in [KEY, "slack:t-5"] {
        assert_eq!(carded(&w, key).await.1.as_ref(), prs.first(), "{key}");
    }
    let there = card(&w, &id).await.unwrap();
    assert_eq!(sources(&there), ["slack:t-1", "slack:t-5"]);
    assert_eq!(texts(&w).await.len(), 2);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// emp-8 confirms a card, a lead says no, and this waits for the owner of the card. Then emp-8
/// confirms another card, and emp-7 the first one. That is not what waits. So their pull
/// request merges as it is.
#[tokio::test]
async fn a_confirmation_that_waits_does_not_hold_up_the_next_one() {
    let w = World::with(people_everywhere()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    approve_all(&w).await;
    let [first, second] = ["slack:t-1", "slack:t-2"].map(|key| card_of(&w, key));
    let (first, second) = (first.await.content.id, second.await.content.id);
    confirm_as(&w, "log-1", &first).await;
    w.settle().await;
    let hold = a_lead_refuses(&w).await;

    confirm_as(&w, "log-2", &second).await;
    confirm_by(&w, "emp-7", "log-3", &first).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    assert_eq!(prs.len(), 1);
    approve_all(&w).await;
    for (key, id, who) in [
        ("harness:log-2", &second, "emp-8"),
        ("harness:log-3", &first, "emp-7"),
    ] {
        assert_eq!(carded(&w, key).await.1.as_ref(), prs.first(), "{key}");
        let links = card(&w, id).await.unwrap().content.links;
        let its = links.iter().filter(|link| link.kind == "confirmed-by");
        assert_eq!(its.map(|link| &link.target).collect::<Vec<_>>(), [who]);
    }
    assert_eq!(held(&w).await, [hold]);
    common::state::assert_whole(&w).await;
}

/// The same, but then the card goes off the record. Until it is gone, only the pull request
/// that removes it is about the card. The confirmation does not make another one.
#[tokio::test]
async fn a_confirmation_that_waits_makes_no_pull_request_for_a_card_that_goes() {
    let w = World::with(people_everywhere()).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    let id = card_of(&w, KEY).await.content.id;
    confirm(&w, &id).await;
    w.settle().await;
    a_lead_refuses(&w).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    comes_again(&w).await;
    let mut open = w.store.prs_about(&[id.to_string()]).await.unwrap();
    open.retain(|r| r.state == PrState::Open);
    let open: Vec<PrKind> = open.iter().map(|r| r.kind).collect();
    assert_eq!(open, [PrKind::Admin]);
    approve_all(&w).await;
    assert!(card(&w, &id).await.is_none());
    assert_eq!(held(&w).await, []);
    assert_eq!(texts(&w).await, Vec::<String>::new());
    common::state::assert_whole(&w).await;
}

/// People refuse that two merged cards become one. In the same moment one of their events has
/// to come again, for another reason. The no is no word about what this event gives. So its
/// next reading gives the same, and needs nobody else.
#[tokio::test]
async fn a_no_to_a_join_does_not_change_what_its_events_give() {
    for ends in [
        "refused",
        "discarded",
        "refused twice",
        "its other event goes",
        "closed by hand",
    ] {
        let w = two_equal_cards(people_decide()).await;
        let event = doc(&w, "slack:t-9").await;
        let SourceOutcome::Carded { pr: from, .. } = event.outcome else {
            panic!("{event:#?}");
        };
        let note = json!({ "from": [from], "sent": from });
        w.store
            .kv_put("again", "slack:t-9", note.clone())
            .await
            .unwrap();
        let join = w.engine.sweep_duplicates().await.unwrap().unwrap();
        w.engine.run_review().await.unwrap();
        if ends == "closed by hand" {
            w.forge.close(&join).await.unwrap();
            w.engine.run_review().await.unwrap();
        } else {
            let hold = a_lead_refuses(&w).await;
            match ends {
                "refused" => {}
                "discarded" => _ = decides(&w, &hold, false).await.unwrap(),
                "refused twice" => {
                    released(&w, &hold).await;
                    assert_ne!(a_lead_refuses(&w).await.id, hold.id);
                }
                _ => {
                    ask(&w, "emp-1", KEY).await.unwrap();
                    assert_eq!(held(&w).await, []);
                }
            }
        }
        let now = w.store.kv_get("again", "slack:t-9").await.unwrap();
        assert_eq!(now, Some(note), "{ends}");
        assert_eq!(w.store.kv_list("gone").await.unwrap(), [], "{ends}");
        deliver_again(&w, &event.event.unwrap()).await;
        approve_all(&w).await;
        // A join that still waits has this event too.
        let its = 1 + held(&w).await.len();
        assert_eq!(carded(&w, "slack:t-9").await.0.len(), its, "{ends}");
        common::state::assert_whole(&w).await;
    }
}

/// What an event gives a merged card waits for its owner. Then the upkeep joins this card into
/// an older one that says the same. The event comes again, and is no source of that one
/// either before the owner decides.
#[tokio::test]
async fn what_waits_for_a_card_waits_also_when_it_is_joined() {
    for refused in [false, true] {
        let main = SlowWriter::new(0);
        let w = two_equal_cards(if refused {
            people_everywhere()
        } else {
            Setup {
                reviewers: Some(reviewers(main.clone())),
                ..Setup::default()
            }
        })
        .await;
        let [first, second] = [card_of(&w, KEY).await, card_of(&w, "slack:t-9").await];
        let [first, second] = [first.content.id, second.content.id];
        w.say("slack", "t-2", "payments", INVOICES).await;
        w.clock.advance(chrono::Duration::minutes(1));
        let both = format!("{AGAIN} {INVOICES}");
        w.say("zoom", "z-1", "payments", &both).await;
        stop_merges(&w, true).await;
        w.engine.run_pipeline().await.unwrap();
        ask(&w, "emp-1", "slack:t-2").await.unwrap();
        w.engine.run_review().await.unwrap();
        stop_merges(&w, false).await;
        if refused {
            refuse(&w).await;
        } else {
            main.set("timeout", Trouble::Unsupported);
            for _ in 0..3 {
                w.engine.run_review().await.unwrap();
            }
            main.trouble.lock().unwrap().clear();
        }
        let hold = held(&w).await.remove(0);
        assert_eq!(hold.cards[0].id, second);

        let join = w.engine.sweep_duplicates().await.unwrap().unwrap();
        w.engine.run_review().await.unwrap();
        if refused {
            vote(&w, &join).await;
            w.engine.run_review().await.unwrap();
        }
        let status = card(&w, &second).await.unwrap().pointer.status;
        assert_eq!(status, CardStatus::Superseded);
        for decided in [false, true] {
            comes_again(&w).await;
            approve_all(&w).await;
            let there = card(&w, &first).await.unwrap();
            assert_eq!(sources(&there), [KEY, "slack:t-9"], "{refused} {decided}");
            let its = names(&w, "zoom:z-1").await.1;
            assert_eq!(its.contains(&second), !decided, "{refused} {decided}");
            assert_eq!(held(&w).await.len(), usize::from(!decided));
            if !decided {
                decides(&w, &hold, false).await.unwrap();
            }
        }
        assert_eq!(texts(&w).await.len(), 3);
        common::state::assert_whole(&w).await;
    }
}

/// The same for an event that says the same words as the first one, and for a confirmation.
/// Something else makes the pipeline read it again.
#[tokio::test]
async fn what_waits_for_a_joined_card_waits_in_each_way_to_say_it() {
    for confirms in [false, true] {
        let w = two_equal_cards(people_everywhere()).await;
        let [first, second] = [card_of(&w, KEY).await, card_of(&w, "slack:t-9").await];
        let [first, second] = [first.content.id, second.content.id];
        let key = if confirms {
            confirm(&w, &second).await;
            "harness:log-2"
        } else {
            w.say("zoom", "z-1", "payments", AGAIN).await;
            "zoom:z-1"
        };
        w.engine.run_pipeline().await.unwrap();
        let hold = a_lead_refuses(&w).await;
        assert_eq!(hold.cards[0].id, second);
        let join = w.engine.sweep_duplicates().await.unwrap().unwrap();
        w.engine.run_review().await.unwrap();
        vote(&w, &join).await;
        w.engine.run_review().await.unwrap();
        let status = card(&w, &second).await.unwrap().pointer.status;
        assert_eq!(status, CardStatus::Superseded);
        comes_from_its_pull_request(&w, key).await;
        all_end(&w).await;
        assert_eq!(names(&w, key).await, ("carded", vec![second]));
        assert_eq!(held(&w).await, [hold]);
        let there = card(&w, &first).await.unwrap();
        assert_eq!(sources(&there), [KEY, "slack:t-9"]);
        assert!(!there.content.people.contains(&"emp-8".to_string()));
        common::state::assert_whole(&w).await;
    }
}

/// A filter holds an event, and the process stops before that is on record. Then its tool
/// sends other words for the same event. The owner reads these, and hears that they came.
#[tokio::test]
async fn an_item_has_the_newest_words_of_an_event_that_is_not_on_record() {
    let mut w = World::new().await;
    let faults = w.with_outages().await;
    lose_the_record(&faults);
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    w.engine.run_pipeline().await.unwrap();
    let first = held(&w).await.remove(0);
    faults.clear();
    let newer = format!("{MERGER} It starts in May.");
    let event = w.event("google-meet", "rec-1", "payments", &newer);
    deliver_again(&w, &event).await;
    w.engine.run_pipeline().await.unwrap();
    for _ in 0..2 {
        let hold = held(&w).await.remove(0);
        assert_eq!(hold.id, first.id);
        assert_eq!(hold.event.unwrap().content, newer);
        assert_eq!(w.notices.count("hold"), 2);
        // The first words wait on the queue too. But the event is on record now.
        comes_again(&w).await;
    }
    common::state::assert_whole(&w).await;
}

/// What this event gives a merged card waits for the owner of the card.
fn waits_by_hand(w: &World, card: &CardContent, mark: Link, key: &str, why: &str) -> Hold {
    let mut card = card.clone();
    card.links.push(mark);
    Hold {
        id: "hold-by-hand".into(),
        reason: HoldReason::Unverified,
        detail: why.into(),
        owner: card.owner.clone(),
        team: "payments".into(),
        event: None,
        sources: vec![key.into()],
        cards: vec![card],
        level: None,
        order_read: false,
        joins: false,
        created: w.clock.now(),
        expires: w.clock.now() + chrono::Duration::days(7),
    }
}

/// A pull request gives a merged card something from one event, and sometimes from another one
/// too. Meanwhile people refused what the first one gives, or its owner still has to decide.
/// The other one still counts.
#[tokio::test]
async fn a_change_can_be_decided_in_part() {
    for (words, mark) in [
        (AGAIN, Link::source(KEY)),
        ("", Link::new("confirmed-by", "emp-8")),
    ] {
        for (waits, with_other) in [(false, false), (false, true), (true, false), (true, true)] {
            let case = (words, waits, with_other);
            let w = World::new().await;
            w.say("slack", "t-1", "payments", TIMEOUT).await;
            w.settle().await;
            let there = card_of(&w, "slack:t-1").await.content;
            let key = gives(&w, words, &there.id).await;
            if with_other {
                let other = "By the way, the payment API timeout is 10s now, we agreed.";
                w.say("teams", "c-1", "payments", other).await;
            }
            assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
            let why = "it says more than its source";
            let hold = waits_by_hand(&w, &there, mark.clone(), key, why);
            if waits {
                w.store.put_hold(hold.clone()).await.unwrap();
            } else {
                let gone = json!([there.id]);
                w.store.kv_put("gone", key, gone).await.unwrap();
            }
            all_end(&w).await;
            comes_again(&w).await;
            let now = card(&w, &there.id).await.unwrap().content;
            assert!(!now.links.contains(&mark), "{case:?}");
            let other = now.source_keys().any(|key| key == "teams:c-1");
            assert_eq!(other, with_other, "{case:?}");
            if waits {
                assert_eq!(names(&w, key).await, ("carded", vec![there.id.clone()]));
                assert_eq!(held(&w).await, std::slice::from_ref(&hold), "{case:?}");
                decides(&w, &hold, true).await.unwrap();
                all_end(&w).await;
                let now = card(&w, &there.id).await.unwrap().content;
                assert!(now.links.contains(&mark), "{case:?}");
            } else {
                assert_eq!(names(&w, key).await.1, [], "{case:?}");
            }
            assert_eq!(held(&w).await, [], "{case:?}");
            common::state::assert_whole(&w).await;
        }
    }
}

/// The merge bot goes on without an event, and what this gives a merged card waits for its
/// owner, because the text is missing. A pull request with the same change does not bring it
/// past them.
#[tokio::test]
async fn a_change_without_its_event_does_not_merge_while_its_owner_decides() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let there = card_of(&w, "slack:t-1").await.content;
    w.say("google-meet", "rec-1", "payments", AGAIN).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let mut record = w.store.get_pr(&pr).await.unwrap().unwrap();
    record.flags.insert("incomplete".into());
    w.store.put_pr(&record).await.unwrap();
    let hold = waits_by_hand(
        &w,
        &there,
        Link::source(KEY),
        KEY,
        "the new source has no text",
    );
    w.store.put_hold(hold.clone()).await.unwrap();
    all_end(&w).await;
    assert_eq!(card(&w, &there.id).await.unwrap().content, there);
    assert_eq!(held(&w).await, std::slice::from_ref(&hold));
    decides(&w, &hold, true).await.unwrap();
    all_end(&w).await;
    let now = card(&w, &there.id).await.unwrap();
    assert_eq!(sources(&now), [KEY, "slack:t-1"]);
    common::state::assert_whole(&w).await;
}

/// This work puts an event on the queue, and stands still before it notes that.
async fn stops_after_the_queue<T: Send + 'static>(
    w: &World,
    faults: &Faults,
    key: &str,
    work: impl Future<Output = T> + Send + 'static,
) -> (Arc<Stopped>, tokio::task::JoinHandle<T>) {
    let before = w.queue.depth().await.unwrap();
    let look = format!("kv_get \"again\" {key:?}");
    let mut looks = faults.stop_at(&look);
    let work = tokio::spawn(work);
    loop {
        looks.came().await;
        if w.queue.depth().await.unwrap() > before {
            return (looks, work);
        }
        let next = faults.stop_at(&look);
        looks.go();
        looks = next;
    }
}

/// An owner releases an event. In the same moment the merge bot looks at the notes: the event
/// is not sent yet, and when it looks for the text, this is only on the queue. The event is
/// read all the same.
#[tokio::test]
async fn a_release_counts_when_the_merge_bot_looks_at_it_in_the_same_moment() {
    let mut w = World::new().await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = held(&w).await.remove(0).id;
    let (engine, id) = (w.engine.clone(), hold.clone());
    let release = async move {
        let admin = World::admin();
        engine.resolve_hold(&admin, &id, true, "checked").await
    };
    let (marks, release) = stops_after_the_queue(&w, &faults, KEY, release).await;
    let looks = faults.stop_at(format!("get_hold {hold:?}"));
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await });
    looks.came().await;
    marks.go();
    assert_eq!(release.await.unwrap().unwrap(), "released");
    looks.go();
    pass.await.unwrap().unwrap();
    all_end(&w).await;
    assert!(card_of(&w, KEY).await.content.what.contains("merger"));
    common::state::assert_whole(&w).await;
}

/// Two events have to come again, and the merge bot puts them on the queue. While it does
/// that, people refuse what both gave. So what they give next needs these people.
#[tokio::test]
async fn a_no_counts_that_comes_while_events_are_sent_again() {
    let mut w = World::with(people_decide()).await;
    for key in ["t-2", "t-3", "t-4"] {
        w.say("slack", key, "payments", INVOICES).await;
        w.clock.advance(chrono::Duration::minutes(1));
    }
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.flaky_queue.fail_publishes.store(100, Ordering::SeqCst);
    ask(&w, "emp-1", "slack:t-2").await.unwrap();
    let _ = w.engine.run_review().await;
    w.flaky_queue.fail_publishes.store(0, Ordering::SeqCst);
    let keys: Vec<String> = w
        .store
        .kv_list("again")
        .await
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(keys, ["slack:t-3", "slack:t-4"]);

    let faults = w.with_outages().await;
    let engine = w.engine.clone();
    let sends = async move { engine.run_review().await };
    let (marks, sends) = stops_after_the_queue(&w, &faults, &keys[0], sends).await;
    let more = json!({ "from": [pr, "later"], "refused": "L1" });
    for key in &keys {
        w.store.kv_put("again", key, more.clone()).await.unwrap();
    }
    marks.go();
    sends.await.unwrap().unwrap();
    for key in &keys {
        let now = w.store.kv_get("again", key).await.unwrap().unwrap();
        assert_eq!(
            (&now["from"], &now["refused"]),
            (&more["from"], &more["refused"]),
            "{key}"
        );
    }
    w.settle().await;
    let waiting = w.engine.run_review().await.unwrap().waiting;
    assert_eq!(waiting.len(), 1, "people decide");
    approve_all(&w).await;
    assert_eq!(texts(&w).await, [INVOICES]);
    common::state::assert_whole(&w).await;
}

/// A person closes the change that gives a merged card one more source. Then the upkeep joins
/// this card into an older one that says the same. The late event is no source of that one
/// either.
#[tokio::test]
async fn a_refused_source_does_not_come_back_through_a_joined_card() {
    for words in [
        AGAIN,
        "By the way, the payment API timeout is 10s now, we agreed.",
    ] {
        let w = two_equal_cards(Setup::default()).await;
        let [first, second] = [card_of(&w, KEY).await, card_of(&w, "slack:t-9").await];
        w.say("zoom", "z-1", "payments", words).await;
        let pr = open_and_lose_the_answer(&w).await;
        for _ in 0..2 {
            w.engine.run_review().await.unwrap();
        }
        w.forge.close(&pr.id).await.unwrap();
        goes_on_without(&w, &pr.id).await;
        w.engine.run_upkeep().await.unwrap();
        for _ in 0..3 {
            w.engine.run_review().await.unwrap();
        }
        let joined = card(&w, &second.content.id).await.unwrap();
        assert_eq!(joined.pointer.status, CardStatus::Superseded);
        comes_again(&w).await;
        all_end(&w).await;
        assert_eq!(names(&w, "zoom:z-1").await, ("empty", vec![]), "{words}");
        let there = card(&w, &first.content.id).await.unwrap();
        assert_eq!(sources(&there), [KEY, "slack:t-9"], "{words}");
        assert_eq!(texts(&w).await.len(), 2);
        assert_eq!(held(&w).await, []);
        common::state::assert_whole(&w).await;
    }
}

/// What a late event gives to a merged card waits for its owner. When the event comes, the
/// model does not find it any more. The text stays all the same, because the item needs it.
#[tokio::test]
async fn a_late_event_keeps_its_text_for_what_waits_for_a_merged_card() {
    for was_held in [false, true] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (w, decider) = late_world(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        waits_on_the_queue(&w, &decider, was_held, AGAIN).await;
        let hold = held_before_its_record(&w).await.remove(0);
        assert_eq!(hold.detail, "the new source has no text");
        script.overlook(&["timeout"]);
        comes_again(&w).await;
        assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
        assert!(doc(&w, KEY).await.event.is_some(), "{was_held}");
        assert_eq!(held(&w).await, [hold.clone()]);
        // The first source of the card comes once more, and something makes the pipeline
        // read it again. The item is not about that.
        script.overlook(&["invoices"]);
        deliver_again(&w, &doc(&w, "slack:t-1").await.event.unwrap()).await;
        comes_again(&w).await;
        assert_eq!(held(&w).await, [hold.clone()]);
        comes_from_its_pull_request(&w, "slack:t-1").await;
        assert_eq!(names(&w, "slack:t-1").await, ("carded", vec![id.clone()]));
        assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
        assert!(doc(&w, KEY).await.event.is_some(), "{was_held}");
        assert_eq!(held(&w).await, [hold.clone()]);
        decides(&w, &hold, true).await.unwrap();
        approve_all(&w).await;
        let there = card(&w, &id).await.unwrap();
        assert_eq!(sources(&there), [KEY, "slack:t-1"], "{was_held}");
        assert_eq!(held(&w).await, []);
        common::state::assert_whole(&w).await;
    }
}

/// The owner of a merged card says no to what a late event gives it. Then another tool gives
/// the same words. Nobody said no to that event, so it is read as a whole.
#[tokio::test]
async fn the_same_words_from_another_tool_count_after_a_no_to_one_part() {
    for was_held in [false, true] {
        let (w, decider) = late_world(Setup::default()).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let both = format!("{AGAIN} {INVOICES}");
        waits_on_the_queue(&w, &decider, was_held, &both).await;
        let holds = held_before_its_record(&w).await;
        assert_eq!(holds.len(), 2);
        let hold = holds.iter().find(|h| h.cards[0].id == id).unwrap();
        assert_eq!(decides(&w, hold, false).await.unwrap(), "discarded");
        comes_again(&w).await;
        all_end(&w).await;
        let (named, _) = carded(&w, KEY).await;
        assert_eq!(named.len(), 1);
        w.say("teams", "c-1", "payments", &both).await;
        w.settle().await;
        let there = card(&w, &id).await.unwrap();
        assert_eq!(sources(&there), ["slack:t-1", "teams:c-1"], "{was_held}");
        let there = card(&w, &named[0]).await.unwrap();
        assert_eq!(sources(&there), [KEY, "teams:c-1"], "{was_held}");
        assert_eq!(texts(&w).await.len(), 2);
        assert_eq!(held(&w).await, []);
        common::state::assert_whole(&w).await;
    }
}

/// An event gives a new card, and one more source for a merged card. The new card goes to its
/// owner, who releases it. So the record of the event names this release. In the same moment
/// the first event goes off the record, and the merged card with it. The second event still
/// says the decision, so it gives its own card.
#[tokio::test]
async fn an_event_gives_its_own_card_also_when_its_other_card_was_released() {
    let main = SlowWriter::new(0);
    main.set("invoices", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.clock.advance(chrono::Duration::minutes(1));
    let both = format!("{AGAIN} {INVOICES}");
    w.say("google-meet", "rec-1", "payments", &both).await;
    w.engine.run_pipeline().await.unwrap();
    ask(&w, "emp-1", "slack:t-1").await.unwrap();
    w.engine.run_review().await.unwrap();
    main.trouble.lock().unwrap().clear();
    let hold = held(&w).await.remove(0);
    assert_eq!(hold.cards[0].what, INVOICES);
    released(&w, &hold).await;
    comes_again(&w).await;
    all_end(&w).await;
    assert_eq!(texts(&w).await, [AGAIN, INVOICES]);
    assert_eq!(carded(&w, KEY).await.0.len(), 2);
    assert_eq!(held(&w).await, []);
    assert_nowhere(&w, "slow calls blocked").await;
    common::state::assert_whole(&w).await;
}

/// The store does not take the record of an event that is held, or that has a held card. So the
/// event comes once more. Its owner hears about it once, and the item stays as it is.
#[tokio::test]
async fn the_owner_hears_once_about_what_is_held_twice() {
    for whole in [true, false] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (mut w, key) = if whole {
            let w = World::new().await;
            w.say("google-meet", "rec-1", "payments", MERGER).await;
            (w, KEY)
        } else {
            // Its event comes again, and now the model writes other words.
            *script.tries.lock().unwrap() = Some(0);
            let setup = Setup {
                writer: Some(writer),
                ..people_decide()
            };
            let (w, _, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
            (w, "slack:t-2")
        };
        let before = held(&w).await.len();
        let words = *script.tries.lock().unwrap();
        let faults = w.with_outages().await;
        let late = format!("key: {key:?}");
        faults.set(move |call| {
            let lost = call.starts_with("replace_source") && call.contains(&late);
            lost.then(|| Error::external("connection lost"))
        });
        w.engine.run_pipeline().await.unwrap();
        faults.clear();
        let holds = held(&w).await;
        assert!(holds.len() > before, "{whole}");
        let told = w.notices.count("hold");
        assert_eq!(told, holds.len(), "{whole}");
        let created = async || {
            let query = AuditQuery {
                action: Some("hold.create".into()),
                ..AuditQuery::default()
            };
            w.store.audit_query(&query).await.unwrap().len()
        };
        assert_eq!(created().await, holds.len(), "{whole}");
        w.clock.advance(chrono::Duration::hours(1));
        *script.tries.lock().unwrap() = words;
        comes_again(&w).await;
        assert_eq!(held(&w).await, holds, "{whole}");
        assert_eq!(w.notices.count("hold"), told, "{whole}");
        assert_eq!(created().await, holds.len(), "{whole}");
        common::state::assert_whole(&w).await;
    }
}

/// People refuse one more source of a merged card. Before its owner decides, the first source
/// goes off the record, and the card with it. Nobody decided about the other one. So it gives
/// its own card, and the people look at it again.
#[tokio::test]
async fn a_refused_source_gives_its_own_card_when_the_first_one_goes() {
    let w = World::with(people_everywhere()).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.engine.run_pipeline().await.unwrap();
    a_lead_refuses(&w).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    // The merge bot opens the removal, and it sends the other event again. The removal waits
    // for the people, so the card is still there when the pipeline reads this event.
    w.settle().await;
    assert_eq!(sources(&card_of(&w, KEY).await), [KEY]);
    approve_all(&w).await;
    let own = card_of(&w, "slack:t-9").await;
    assert_eq!(
        (texts(&w).await, sources(&own)),
        (vec![AGAIN.into()], vec!["slack:t-9"])
    );
    assert!(held(&w).await.is_empty());
    common::state::assert_whole(&w).await;
}

/// A person refuses a third source of a merged card. That is no word about the two that it
/// has. So when the first one goes off the record, the second one gives its own card.
#[tokio::test]
async fn a_no_to_one_source_is_no_word_about_the_others() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.settle().await;
    assert_eq!(sources(&card_of(&w, KEY).await), [KEY, "slack:t-9"]);
    w.say("teams", "c-1", "payments", AGAIN).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.forge.close(&pr).await.unwrap();
    w.settle().await;
    assert_eq!(names(&w, "teams:c-1").await, ("rejected", vec![]));
    assert_eq!(sources(&card_of(&w, KEY).await), [KEY, "slack:t-9"]);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert!(held(&w).await.is_empty());
    assert_eq!(texts(&w).await, [AGAIN]);
    assert_eq!(sources(&card_of(&w, "slack:t-9").await), ["slack:t-9"]);
    common::state::assert_whole(&w).await;
}

/// People say that two merged cards are two decisions. That is no word about the events of
/// the newer one. When its first event goes off the record, the other one still counts.
#[tokio::test]
async fn a_no_to_a_join_of_two_cards_is_no_word_about_their_events() {
    for ends in [
        "closed in the forge",
        "refused",
        "discarded",
        "released and closed",
    ] {
        let w = two_equal_cards(people_decide()).await;
        w.say("zoom", "z-1", "payments", AGAIN).await;
        w.settle().await;
        let newer = card_of(&w, "slack:t-9").await;
        assert_eq!(sources(&newer), ["slack:t-9", "zoom:z-1"]);
        let join = w.engine.sweep_duplicates().await.unwrap().unwrap();
        w.engine.run_review().await.unwrap();
        if ends == "closed in the forge" {
            w.forge.close(&join).await.unwrap();
        } else {
            let hold = a_lead_refuses(&w).await;
            match ends {
                "refused" => {}
                "discarded" => _ = decides(&w, &hold, false).await.unwrap(),
                _ => {
                    decides(&w, &hold, true).await.unwrap();
                    let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
                    w.forge.close(&pr).await.unwrap();
                }
            }
        }
        w.settle().await;
        ask(&w, "emp-1", "slack:t-9").await.unwrap();
        approve_all(&w).await;
        if ends == "refused" {
            // The join still waits for its owner, now only with the other event.
            let hold = held(&w).await.remove(0);
            assert_eq!(hold.sources, ["zoom:z-1"]);
            decides(&w, &hold, true).await.unwrap();
            approve_all(&w).await;
        }
        assert!(card(&w, &newer.content.id).await.is_none(), "{ends}");
        let there = card_of(&w, "zoom:z-1").await;
        assert!(sources(&there).contains(&"zoom:z-1"), "{ends}");
        assert!(doc(&w, "zoom:z-1").await.event.is_some(), "{ends}");
        assert!(held(&w).await.is_empty(), "{ends}");
        common::state::assert_whole(&w).await;
    }
}

/// emp-8 confirms a card that upkeep merges into an older one, before or after that. The
/// confirmation is late, and a person closes its change. Then it does not come back.
#[tokio::test]
async fn a_refused_confirmation_of_a_merged_duplicate_does_not_come_back() {
    for first in [true, false] {
        let w = two_equal_cards(Setup::default()).await;
        let newer = card_of(&w, "slack:t-9").await.content.id;
        let join = async || {
            w.engine.run_upkeep().await.unwrap();
            for _ in 0..3 {
                w.engine.run_review().await.unwrap();
            }
            let joined = card(&w, &newer).await.unwrap();
            assert!(joined.pointer.superseded_by.is_some(), "{first}");
        };
        if first {
            join().await;
        }
        let key = gives(&w, "", &newer).await;
        let pr = open_and_lose_the_answer(&w).await;
        for _ in 0..2 {
            w.engine.run_review().await.unwrap();
        }
        w.forge.close(&pr.id).await.unwrap();
        goes_on_without(&w, &pr.id).await;
        if !first {
            join().await;
        }
        let before = card_of(&w, KEY).await;
        comes_again(&w).await;
        all_end(&w).await;
        assert_eq!(card_of(&w, KEY).await, before, "{first}");
        assert_eq!(names(&w, key).await, ("empty", vec![]), "{first}");
        common::state::assert_whole(&w).await;
    }
}

/// emp-8 confirms a merged card, and the change does not fit any more. So the confirmation
/// comes again, and its next pull request is found only after the answer got lost. The link in
/// the card names only the person. So this pull request keeps the confirmation, and what
/// happens to one of them reaches the other.
#[tokio::test]
async fn a_confirmation_stays_with_the_pull_request_that_brings_it() {
    for ends in ["refused", "closed", "off the record", "deleted"] {
        let w = World::with(people_everywhere()).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        let before = card_of(&w, "slack:t-1").await;
        let id = before.content.id.clone();
        let key = gives(&w, "", &id).await;
        let first = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        it_ends(&w, &first, "clash").await;
        let pr = open_and_lose_the_answer(&w).await.id;
        w.redeliver().await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().carded, 1);
        for _ in 0..2 {
            w.engine.run_review().await.unwrap();
        }
        let record = w.store.get_pr(&pr).await.unwrap().unwrap();
        assert_eq!(
            (record.state, record.sources),
            (PrState::Open, vec![key.into()])
        );

        match ends {
            "refused" => {
                let hold = a_lead_refuses(&w).await;
                decides(&w, &hold, false).await.unwrap();
            }
            "closed" => w.forge.close(&pr).await.unwrap(),
            "off the record" => drop(ask(&w, "emp-8", key).await.unwrap()),
            _ => {
                approve_all(&w).await;
                let there = card(&w, &id).await.unwrap();
                let link = Link::new("confirmed-by", "emp-8");
                assert!(there.content.links.contains(&link));
                let admin = World::admin();
                let gone = w.engine.request_deletion(&admin, &id, "old");
                gone.await.unwrap();
            }
        }
        approve_all(&w).await;
        comes_again(&w).await;
        all_end(&w).await;
        match ends {
            "deleted" => assert!(card(&w, &id).await.is_none()),
            _ => assert_eq!(card(&w, &id).await.unwrap(), before, "{ends}"),
        }
        assert!(held(&w).await.is_empty(), "{ends}");
        assert_nowhere(&w, "I was there").await;
        common::state::assert_whole(&w).await;
    }
}

/// Two events back one card, and only one of them gets on record. So the merge
/// bot leaves this card alone, and another one goes to its owner. The late event
/// waits for the end of the pull request, and then it gives the other one too.
#[tokio::test]
async fn a_late_event_gives_the_card_that_was_held_without_it() {
    for (case, was_held) in in_both_ways(["finds both", "finds one", "waits for weeks"]) {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let ask = "approve: [ai:main, human:leads]";
        let all = ["L0", "L1", "L2", "L3"].map(|level| (level, ask));
        let setup = Setup {
            writer: Some(writer),
            ..Setup::default()
        };
        let (mut w, decider) = late_world(setup.levels(&levels(&all))).await;
        let faults = w.with_outages().await;
        let both = format!("{INVOICES} {TIMEOUT}");
        waits_on_the_queue(&w, &decider, was_held, &both).await;
        w.say("slack", "t-2", "payments", TIMEOUT).await;
        lose_the_record(&faults);
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.prs.len(), report.failed), (1, 1));
        faults.clear();
        let (timeout, pr) = carded(&w, "slack:t-2").await;
        let hold = held_without_its_event(&w).await;
        assert!(hold.cards[0].what.contains("invoices"), "{hold:?}");
        let waits = w.engine.run_review().await.unwrap().waiting;
        assert_eq!(waits, [pr.unwrap()]);
        w.redeliver().await;
        w.settle().await;
        assert!(!on_record(&w, KEY).await);
        if case == "waits for weeks" {
            for _ in 0..3 {
                w.clock.advance(chrono::Duration::days(8));
                w.engine.run_upkeep().await.unwrap();
            }
        }
        if case == "finds one" {
            script.overlook(&["timeout"]);
        }
        vote(&w, &waits[0]).await;
        for _ in 0..3 {
            w.redeliver().await;
            approve_all(&w).await;
        }
        let mut cards = vec![timeout[0].clone(), hold.cards[0].id.clone()];
        cards.sort();
        for id in &cards {
            let found = card(&w, id).await;
            let found = found.unwrap_or_else(|| panic!("{case} {was_held}: {id} is lost"));
            assert!(sources(&found).contains(&KEY), "{case} {was_held}");
        }
        let (_, mut named) = names(&w, KEY).await;
        named.sort();
        assert_eq!(named, cards, "{case} {was_held}");
        assert!(w.store.list_holds().await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The store does not take the record of the event [`KEY`].
fn lose_the_record(faults: &Faults) {
    let late = format!("key: {KEY:?}");
    faults.set(move |call| {
        let lost = call.starts_with("replace_source") && call.contains(&late);
        lost.then(|| Error::external("connection lost"))
    });
}

/// The late event is read, but there is no pull request for what it gives: the
/// forge is busy. The next time the model does not find the card any more. Then
/// the card still waits for its owner. So nobody loses it.
#[tokio::test]
async fn a_card_stays_held_until_its_late_event_is_on_record() {
    for was_held in [false, true] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (w, decider) = late_world(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        let holds = held_before_its_record(&w).await;
        w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
        w.redeliver().await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
        assert_eq!(w.store.list_holds().await.unwrap(), holds);
        script.overlook(&["timeout"]);
        comes_again(&w).await;
        assert_eq!(w.store.list_holds().await.unwrap(), holds);
        let id = holds[0].cards[0].id.clone();
        assert_eq!(names(&w, KEY).await, ("carded", vec![id]));
        common::state::assert_whole(&w).await;
    }
}

/// A filter says now that the late event is not about work. Its card still waits
/// for its owner. When they release it, somebody can still check it, because the
/// text of the event is there.
#[tokio::test]
async fn a_late_event_that_is_dropped_leaves_its_text_for_the_held_card() {
    let decider = later("irrelevant");
    let w = World::with(Setup {
        decider: Some(decider.clone()),
        ..Setup::default()
    })
    .await;
    let hold = held_before_its_event(&w, TIMEOUT).await.remove(0);
    decider.now.store(true, Ordering::SeqCst);
    comes_again(&w).await;
    let id = hold.cards[0].id.clone();
    assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
    let admin = World::admin();
    let yes = w.engine.resolve_hold(&admin, &hold.id, true, "right");
    yes.await.unwrap();
    approve_all(&w).await;
    assert!(card(&w, &id).await.is_some());
    assert!(w.store.list_holds().await.unwrap().is_empty());
    common::state::assert_whole(&w).await;
}

/// The merge bot gives the card of a late event to its owner. The forge fails at
/// this moment, so the card is still in the pull request. Then the event comes.
/// It does not wait for the pull request while that one waits for the event.
#[tokio::test]
async fn a_late_event_and_its_pull_request_do_not_wait_for_each_other() {
    for was_held in [false, true] {
        let (w, decider) = late_world(Setup::default()).await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        open_and_lose_the_answer(&w).await;
        w.flaky_forge.fail_commits.store(1, Ordering::SeqCst);
        let hold = held_without_its_event(&w).await;
        let id = &hold.cards[0].id;
        let open = w.store.list_prs(true).await.unwrap();
        assert_eq!(open.len(), 1);
        assert!(!open[0].ops.is_empty(), "the card is still in it");
        comes_again(&w).await;
        assert!(card(&w, id).await.is_some());
        assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
        assert!(w.store.list_holds().await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The late event gives only one of its two cards again, and the other one still
/// waits for its owner. The store does not take its record. So the event comes
/// once more, and its new pull request waits for that and for nothing else.
#[tokio::test]
async fn a_late_event_gets_on_record_also_when_a_card_of_it_is_still_held() {
    for was_held in [false, true] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (mut w, decider) = late_world(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        let faults = w.with_outages().await;
        let both = format!("{INVOICES} {TIMEOUT}");
        waits_on_the_queue(&w, &decider, was_held, &both).await;
        let holds = held_before_its_record(&w).await;
        let holds: BTreeMap<bool, Hold> = holds
            .into_iter()
            .map(|h| (h.cards[0].what.contains("invoices"), h))
            .collect();
        let [timeout, invoices] = [&holds[&false], &holds[&true]];
        script.overlook(&["invoices"]);
        lose_the_record(&faults);
        w.redeliver().await;
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.prs.len(), report.failed), (1, 1));
        faults.clear();
        comes_again(&w).await;
        assert!(card(&w, &timeout.cards[0].id).await.is_some());
        assert_eq!(
            w.store.list_holds().await.unwrap(),
            [invoices.clone()],
            "only its owner decides about the other card"
        );
        let (_, mut named) = names(&w, KEY).await;
        named.sort();
        let mut both = [timeout, invoices].map(|h| h.cards[0].id.clone());
        both.sort();
        assert_eq!(named, both);
        common::state::assert_whole(&w).await;
    }
}

/// The event comes at the moment when the merge bot has given its card to the
/// owner, and before it takes the card out of the pull request. The event does
/// not end this item then, because the card does not go on.
#[tokio::test]
async fn an_event_can_come_while_its_card_leaves_the_pull_request() {
    for was_held in [false, true] {
        let (mut w, decider) = late_world(Setup::default()).await;
        let faults = w.with_outages().await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        open_and_lose_the_answer(&w).await;
        let holds = faults.stop_at("put_hold");
        let (engine, clock) = (w.engine.clone(), w.clock.clone());
        let reviews = tokio::spawn(async move {
            for _ in 0..4 {
                clock.advance(chrono::Duration::hours(1));
                engine.run_review().await.unwrap();
            }
        });
        holds.came().await;
        let takes_it_out = faults.stop_at("get_version");
        holds.go();
        takes_it_out.came().await;
        assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
        w.redeliver().await;
        w.engine.run_pipeline().await.unwrap();
        takes_it_out.go();
        reviews.await.unwrap();
        comes_again(&w).await;
        let (kind, cards) = names(&w, KEY).await;
        assert_eq!((kind, cards.len()), ("carded", 1));
        assert!(card(&w, &cards[0]).await.is_some());
        assert!(w.store.list_holds().await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The late event is on record, and the held item is still there for a moment.
/// The merge bot works at this moment, or the store does not take the item away.
/// The card goes on, and the item ends.
#[tokio::test]
async fn a_late_event_ends_its_held_item_after_the_record() {
    for (store_fails, was_held) in in_both_ways([false, true]) {
        let (mut w, decider) = late_world(Setup::default()).await;
        let faults = w.with_outages().await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        let hold = held_before_its_record(&w).await.remove(0);
        w.redeliver().await;
        if store_fails {
            faults.lose("remove_hold");
            let report = w.engine.run_pipeline().await.unwrap();
            assert_eq!((report.prs.len(), report.failed), (1, 1));
            faults.clear();
        } else {
            let ends = faults.stop_at("remove_hold");
            let engine = w.engine.clone();
            let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
            ends.came().await;
            assert_eq!(w.engine.run_review().await.unwrap().merged.len(), 1);
            ends.go();
            pass.await.unwrap();
        }
        assert_eq!(w.store.list_holds().await.unwrap().is_empty(), !store_fails);
        comes_again(&w).await;
        let id = &hold.cards[0].id;
        assert!(card(&w, id).await.is_some());
        assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
        assert!(w.store.list_holds().await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The event never comes. Then the held card runs out like every other one.
#[tokio::test]
async fn a_card_without_its_event_runs_out() {
    let w = World::new().await;
    let hold = held_before_its_event(&w, TIMEOUT).await.remove(0);
    for _ in 0..2 {
        w.clock.advance(chrono::Duration::days(8));
        w.engine.run_upkeep().await.unwrap();
    }
    assert!(w.store.list_holds().await.unwrap().is_empty());
    assert!(card(&w, &hold.cards[0].id).await.is_none());
    assert_nowhere(&w, "payment API timeout").await;
}

/// The late event gives one of its two cards again, and the answer of the forge
/// gets lost. At the next try the model finds both, and only then the forge
/// shows the pull request with the first one. So the other one still waits for
/// its owner. An event that was released from a hold comes once more after that,
/// and gives this one too.
#[tokio::test]
async fn a_card_stays_held_when_the_pull_request_does_not_have_it() {
    for was_held in [false, true] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (w, decider) = late_world(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        let both = format!("{INVOICES} {TIMEOUT}");
        waits_on_the_queue(&w, &decider, was_held, &both).await;
        let holds = held_before_its_record(&w).await;
        let invoices = |h: &&Hold| h.cards[0].what.contains("invoices");
        let invoices = holds.iter().find(invoices).unwrap();
        script.overlook(&["invoices"]);
        w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
        w.redeliver().await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
        script.overlooks.lock().unwrap().clear();
        w.flaky_forge.hide_opened.store(1, Ordering::SeqCst);
        w.redeliver().await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().carded, 1);
        assert_eq!(held(&w).await, slice::from_ref(invoices));
        comes_again(&w).await;
        let (left, merged) = match was_held {
            true => (&[][..], 2),
            false => (slice::from_ref(invoices), 1),
        };
        assert_eq!(held(&w).await, left);
        assert_eq!(w.store.card_count().await.unwrap(), merged);
        let ids = holds.iter().map(|h| h.cards[0].id.clone()).collect();
        let (_, named) = names(&w, KEY).await;
        assert_eq!(BTreeSet::from_iter(named), ids);
        common::state::assert_whole(&w).await;
    }
}

/// The answer of the forge gets lost, and the next try does not see the pull request. The
/// merge bot finds it while this try goes on. So there is only one, also for an event that
/// its owner released from a hold, and for one that comes again.
#[tokio::test]
async fn an_event_has_one_pull_request_when_the_merge_bot_finds_it() {
    for (was_held, was_read) in [(false, false), (true, false), (false, true)] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (mut w, decider) = late_world(Setup {
            writer: Some(writer),
            ..people_everywhere()
        })
        .await;
        let both = format!("{INVOICES} {TIMEOUT}");
        script.overlook(&["invoices"]);
        waits_on_the_queue(&w, &decider, was_held, &both).await;
        if was_read {
            approve_all(&w).await;
            let (_, pr) = carded(&w, KEY).await;
            let note = json!({ "from": [pr] });
            w.store.kv_put("again", KEY, note).await.unwrap();
            w.engine.run_review().await.unwrap();
        }
        script.overlooks.lock().unwrap().clear();
        let pr = open_and_lose_the_answer(&w).await.id;
        let faults = w.with_outages().await;
        // At the start of the pass, and before it opens one.
        w.flaky_forge.hide_opened.store(2, Ordering::SeqCst);
        w.redeliver().await;
        let note = faults.stop_at("kv_put \"opening\"");
        let engine = w.engine.clone();
        let pass = tokio::spawn(async move { engine.run_pipeline().await });
        note.came().await;
        for _ in 0..2 {
            // At the second look, it takes one that nobody has put on record.
            w.engine.run_review().await.unwrap();
        }
        assert!(w.store.get_pr(&pr).await.unwrap().is_some());
        note.go();
        assert_eq!(pass.await.unwrap().unwrap().prs, [pr.clone()], "{was_read}");
        let open = w.forge.open_prs().await.unwrap().into_iter();
        assert_eq!(open.map(|pr| pr.id).collect::<Vec<_>>(), [pr]);
        comes_again(&w).await;
        approve_all(&w).await;
        assert_eq!(names(&w, KEY).await.1.len(), 2);
        assert_eq!(w.store.card_count().await.unwrap(), 2);
        common::state::assert_whole(&w).await;
    }
}

/// One of the two cards of an event is in an open release. The event is late in one of two
/// ways, or it comes again. It waits on the queue. Gives its key, the released card and the
/// release.
async fn a_released_card_and_its_event(how: &str) -> (World, &'static str, CardId, String) {
    let (w, key, hold) = if how == "comes again" {
        let world = a_card_is_held_and_its_event_comes_again(true, people_everywhere());
        let (w, hold, _) = world.await;
        (w, "slack:t-2", hold)
    } else {
        // A person decides about a card that its owner released.
        let people = levels(&[("L2", "approve: [human:leads]")]);
        let (w, decider) = late_world(Setup::default().levels(&people)).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let both = format!("{INVOICES} {NEWER}");
        waits_on_the_queue(&w, &decider, how == "was held", &both).await;
        let mut holds = held_before_its_record(&w).await;
        holds.retain(|hold| hold.cards[0].what != INVOICES);
        (w, KEY, holds.remove(0))
    };
    let release = released(&w, &hold).await;
    if key == KEY {
        // It waits for the event, but not for ever.
        goes_on_without(&w, &release).await;
        w.redeliver().await;
    }
    (w, key, hold.cards[0].id.clone(), release)
}

/// The pull request with the other card is only in the forge: its answer gets lost.
async fn the_other_card_is_in_the_forge(w: &World) {
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
    assert_eq!(w.store.list_prs(true).await.unwrap().len(), 1);
}

/// The store loses the text of a release, so this one does not fit any more.
async fn it_loses_its_text(w: &World, release: &str) {
    let record = w.store.get_pr(release).await.unwrap().unwrap();
    for text in &record.staged {
        w.store.discard_version(text).await.unwrap();
    }
}

/// A person approves a release, but somebody else changes the same file right before it merges,
/// and that each time. So it ends in the next pass of the merge bot. The store has its text.
async fn it_always_comes_second(w: &World, release: &str) {
    let old = card_of(w, "slack:t-1").await;
    for n in 0..4 {
        let mut line = old.pointer.clone();
        line.note = Some(format!("checked-{n}"));
        let file = common::state::edit_cards(w, &old.node, |file| file.put(line)).await;
        let other = NewPr {
            branch: format!("by-hand/note-{n}"),
            base: String::new(),
            title: "A note".into(),
            body: String::new(),
            message: "A note".into(),
            author: None,
            changes: vec![file],
        };
        w.flaky_forge.merged_before.lock().unwrap().push(other);
    }
    vote(w, release).await;
}

/// The event gives its released card after all, and nobody has to decide about it. So nobody
/// hears that they must ask for it again.
async fn it_gives_both(w: &World, key: &str, released: &CardId) {
    for _ in 0..3 {
        comes_again(w).await;
        approve_all(w).await;
    }
    all_end(w).await;
    assert!(card(w, released).await.is_some());
    assert_eq!(names(w, key).await.1.len(), 2);
    assert_eq!(held(w).await, []);
    assert_eq!(w.notices.count("change_dropped"), 0);
    assert!(w.store.kv_list("again").await.unwrap().is_empty());
    common::state::assert_whole(w).await;
}

/// One of two decisions of an event is in an open release. So the event does not give it, and
/// the answer of the forge about its pull request gets lost. Then the release does not fit any
/// more, and the pull request is found: by the next pass before a model reads the event, by
/// the same pass after that, or by the merge bot while the models read. It has only the other
/// decision. The released one does not get lost: the event gives it after that.
#[tokio::test]
async fn a_released_card_is_not_lost_when_its_event_has_a_pull_request_already() {
    for event in ["is new", "was held", "comes again"] {
        for found in ["before", "after", "by the merge bot"] {
            println!("the event {event}, found {found}");
            let (mut w, key, card, release) = a_released_card_and_its_event(event).await;
            the_other_card_is_in_the_forge(&w).await;
            it_loses_its_text(&w, &release).await;
            w.engine.run_review().await.unwrap();
            assert!(w.store.list_prs(true).await.unwrap().is_empty());
            let faults = w.with_outages().await;
            let note = (found == "by the merge bot").then(|| {
                // At the start of the pass, and before it opens one.
                w.flaky_forge.hide_opened.store(2, Ordering::SeqCst);
                faults.stop_at("kv_put \"opening\"")
            });
            if found == "after" {
                w.flaky_forge.hide_opened.store(1, Ordering::SeqCst);
            }
            w.redeliver().await;
            let engine = w.engine.clone();
            let pass = tokio::spawn(async move { engine.run_pipeline().await });
            if let Some(note) = note {
                note.came().await;
                // It takes an unknown one at its second look.
                for open in [0, 1] {
                    w.engine.run_review().await.unwrap();
                    assert_eq!(w.store.list_prs(true).await.unwrap().len(), open);
                }
                note.go();
            }
            assert_eq!(pass.await.unwrap().unwrap().carded, 1);
            assert_eq!(w.flaky_forge.hide_opened.load(Ordering::SeqCst), 0);
            assert_eq!(w.store.list_prs(true).await.unwrap().len(), 1);
            it_gives_both(&w, key, &card).await;
        }
    }
}

/// The same when the release ends while the pipeline finds the pull request and puts the
/// event on record. The merge bot looks first, and does not see it yet. So its note does not
/// name it. Then the one that is slower sees what the other one did. The forge can be the
/// slowest one: the release is over, and it is still open there.
#[tokio::test]
async fn a_release_can_end_while_its_event_gets_on_record() {
    for (slower, was_held) in in_both_ways(["the merge bot", "the pipeline", "the forge"]) {
        println!("{slower} is slower, {was_held}");
        let event = if was_held { "was held" } else { "is new" };
        let (mut w, key, card, release) = a_released_card_and_its_event(event).await;
        it_always_comes_second(&w, &release).await;
        the_other_card_is_in_the_forge(&w).await;
        let faults = w.with_outages().await;
        w.redeliver().await;
        let note = faults.stop_at(format!("kv_put \"again\" {key:?}"));
        let engine = w.engine.clone();
        let bot = tokio::spawn(async move { engine.run_review().await });
        note.came().await;
        if slower == "the merge bot" {
            assert_eq!(w.engine.run_pipeline().await.unwrap().carded, 1);
            note.go();
            bot.await.unwrap().unwrap();
        } else {
            let record = faults.stop_at(format!("replace_source SourceDoc {{ key: {key:?}"));
            let engine = w.engine.clone();
            let pass = tokio::spawn(async move { engine.run_pipeline().await });
            record.came().await;
            let fails = usize::from(slower == "the forge");
            w.flaky_forge.fail_closes.store(fails, Ordering::SeqCst);
            note.go();
            bot.await.unwrap().unwrap();
            let open = w.store.list_prs(true).await.unwrap();
            assert_eq!(open.len(), 1 + fails, "{open:#?}");
            record.go();
            assert_eq!(pass.await.unwrap().unwrap().carded, 1);
        }
        it_gives_both(&w, key, &card).await;
    }
}

/// Another tool gave the same words, and the model found only one of the two
/// decisions there. The late event had given both. So the other one does not
/// get lost: the event gives it again, or its owner decides.
#[tokio::test]
async fn a_late_event_does_not_lose_what_the_same_words_did_not_give() {
    for (finds, was_held) in in_both_ways([true, false]) {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (w, decider) = late_world(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        let both = format!("{INVOICES} {TIMEOUT}");
        waits_on_the_queue(&w, &decider, was_held, &both).await;
        let holds = held_before_its_record(&w).await;
        assert_eq!(holds.len(), 2);
        script.overlook(&["invoices"]);
        w.say("slack", "t-2", "payments", &both).await;
        w.settle().await;
        let twin = card_of(&w, "slack:t-2").await.content;
        assert!(twin.what.contains("timeout"));
        if finds {
            script.overlooks.lock().unwrap().clear();
        }
        comes_again(&w).await;
        let twin = card(&w, &twin.id).await.unwrap();
        assert_eq!(sources(&twin), [KEY, "slack:t-2"], "{finds}");
        let has_it = |h: &&Hold| h.cards[0].what.contains("invoices");
        let invoices = holds.iter().find(has_it).unwrap();
        let id = &invoices.cards[0].id;
        assert_eq!(card(&w, id).await.is_some(), finds);
        let left = w.store.list_holds().await.unwrap();
        assert_eq!(left.iter().any(|h| h.id == invoices.id), !finds);
        assert_eq!(left.len(), usize::from(!finds));
        let (_, named) = names(&w, KEY).await;
        let both = [id.clone(), twin.content.id].into();
        assert_eq!(BTreeSet::from_iter(named), both);
        common::state::assert_whole(&w).await;
    }
}

/// The late event decides a proposal. Its other source alone does not say that
/// somebody decided. So the change went to its owner. When the event comes,
/// nobody has to look at it any more. The same when the forge failed at this
/// moment, and the merge bot did it once more.
#[tokio::test]
async fn a_card_goes_on_when_the_last_of_its_sources_comes() {
    for forge_fails in [false, true] {
        let w = strict().await;
        let idea = "We propose a retry limit of 5 for refunds, because it could stop outages.";
        w.say("slack", "t-1", "payments", idea).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        let status = |c: CardRecord| c.pointer.status;
        let before = card(&w, &id).await.unwrap();
        assert_eq!(status(before), CardStatus::Proposed);
        let fails = &w.flaky_forge.fail_commits;
        fails.store(usize::from(forge_fails), Ordering::SeqCst);
        let decided = "We decided on a retry limit of 5 for refunds.";
        let hold = held_before_its_event(&w, decided).await.remove(0);
        assert_eq!(hold.cards[0].id, id);
        assert_eq!(hold.detail, "one of its sources is not on record");
        let still = card(&w, &id).await.unwrap();
        assert_eq!(status(still), CardStatus::Proposed);
        comes_again(&w).await;
        assert!(w.store.list_holds().await.unwrap().is_empty());
        let found = card(&w, &id).await.unwrap();
        assert_eq!(sources(&found), [KEY, "slack:t-1"]);
        assert_eq!(status(found), CardStatus::Active);
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        common::state::assert_whole(&w).await;
    }
}

/// The same, but a filter holds the event when it comes. So it is not on its way any more: its
/// owner has it. When the change gets a yes before that, the reviewers say what is wrong
/// with it, and its owner decides once more.
#[tokio::test]
async fn a_source_that_waits_for_its_owner_is_not_on_its_way() {
    let (w, decider) = late_world(strict_setup()).await;
    let (idea, decided) = TO_A_MERGED_CARD[2];
    w.say("slack", "t-1", "payments", idea).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    let first = held_before_its_event(&w, decided).await.remove(0);
    assert_eq!(first.detail, "one of its sources is not on record");
    decider.now.store(true, Ordering::SeqCst);
    w.redeliver().await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    decider.now.store(false, Ordering::SeqCst);
    released(&w, &first).await;
    w.settle().await;
    let mut holds = held(&w).await;
    holds.sort_by_key(|hold| hold.event.is_some());
    let [again, event] = holds.as_slice() else {
        panic!("{holds:#?}");
    };
    assert_eq!(again.detail, "it was only suggested");
    decides(&w, event, true).await.unwrap();
    comes_again(&w).await;
    assert_eq!(held(&w).await, std::slice::from_ref(again));
    released(&w, again).await;
    w.settle().await;
    let there = card(&w, &id).await.unwrap();
    assert_eq!(sources(&there), [KEY, "slack:t-1"]);
    assert_eq!(there.pointer.review_by, None);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The merge bot goes on without a late event, and the event comes while the
/// models read the other card of the pull request. Then its card has a text. So
/// it does not go to its owner.
#[tokio::test]
async fn an_event_can_come_while_the_models_read_another_card() {
    for was_held in [false, true] {
        let main = SlowWriter::gated_for("invoices");
        let (mut w, decider) = late_world(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        let faults = w.with_outages().await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        w.say("slack", "t-2", "payments", INVOICES).await;
        lose_the_record(&faults);
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.prs.len(), report.failed), (1, 1));
        faults.clear();
        w.engine.run_review().await.unwrap();
        w.clock.advance(chrono::Duration::hours(2));
        let engine = w.engine.clone();
        let review = tokio::spawn(async move { engine.run_review().await.unwrap() });
        main.busy(1).await;
        w.redeliver().await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().carded, 1);
        main.open_gate();
        review.await.unwrap();
        assert!(w.store.list_holds().await.unwrap().is_empty());
        w.settle().await;
        assert_eq!(w.store.card_count().await.unwrap(), 2);
        assert_eq!(names(&w, KEY).await.1.len(), 1);
        common::state::assert_whole(&w).await;
    }
}

/// The log tells about a held item before it is there. So none is missing when
/// the process stops in this moment.
#[tokio::test]
async fn the_log_tells_first_that_something_is_held() {
    for what in ["an event", "a card", "a card in other words"] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (mut w, before) = match what {
            "a card in other words" => {
                *script.tries.lock().unwrap() = Some(0);
                let setup = Setup {
                    writer: Some(writer),
                    ..people_decide()
                };
                (
                    a_card_is_held_and_its_event_comes_again(false, setup)
                        .await
                        .0,
                    1,
                )
            }
            _ => {
                let main = SlowWriter::new(0);
                main.set("timeout", Trouble::Unsupported);
                let reviewers = Some(reviewers(main));
                (
                    World::with(Setup {
                        reviewers,
                        ..Setup::default()
                    })
                    .await,
                    0,
                )
            }
        };
        let faults = w.with_outages().await;
        faults.lose("put_hold");
        match what {
            "an event" => {
                let text = "We agreed the merger with Northwind closes in March.";
                w.say("google-meet", "rec-1", "payments", text).await;
            }
            "a card" => drop(w.say("google-meet", "rec-1", "payments", TIMEOUT).await),
            _ => {}
        }
        w.engine.run_pipeline().await.unwrap();
        let _ = w.engine.run_review().await;
        assert_eq!(w.store.list_holds().await.unwrap().len(), before, "{what}");
        let query = AuditQuery {
            action: Some("hold.create".into()),
            ..AuditQuery::default()
        };
        let log = w.store.audit_query(&query).await.unwrap();
        let known: BTreeSet<&str> = log.iter().map(|e| e.target.as_str()).collect();
        assert_eq!(known.len(), before + 1, "{what}: {log:#?}");
    }
}

/// The model reads the event again and writes its decisions in other words. So
/// nothing tells which of them is the held one, and its owner looks at each.
#[tokio::test]
async fn a_held_card_does_not_come_in_other_words_past_its_owner() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    *script.tries.lock().unwrap() = Some(0);
    let setup = Setup {
        writer: Some(writer),
        ..people_decide()
    };
    let (w, hold, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
    approve_all(&w).await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!(holds.len(), 3, "{holds:#?}");
    assert!(holds.contains(&hold));
    let admin = World::admin();
    for held in &holds {
        // The owner takes one of the two.
        let yes = held.id == hold.id || held.cards[0].what.contains("timeout");
        let done = w.engine.resolve_hold(&admin, &held.id, yes, "checked");
        done.await.unwrap();
    }
    approve_all(&w).await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    common::state::assert_whole(&w).await;
}

#[tokio::test]
async fn a_card_that_a_person_removed_does_not_come_back_with_its_event() {
    for how in ["deleted", "discarded", "refused"] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..people_decide()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        approve_all(&w).await;
        // Two decisions: one that is there already, and a new one.
        if how != "deleted" {
            main.set("invoices", Trouble::Unsupported);
        }
        let both = format!("{AGAIN} {INVOICES}");
        w.say("slack", "t-9", "payments", &both).await;
        approve_all(&w).await;
        main.trouble.lock().unwrap().clear();
        let admin = World::admin();
        if how == "deleted" {
            let shared = card_of(&w, KEY).await.content.id;
            let (cards, _) = carded(&w, "slack:t-9").await;
            let own = cards.iter().find(|id| **id != shared).unwrap();
            let pr = w.engine.request_deletion(&admin, own, "privacy request");
            pr.await.unwrap();
        } else {
            let hold = w.store.list_holds().await.unwrap().remove(0);
            let release = how == "refused";
            let done = w.engine.resolve_hold(&admin, &hold.id, release, "test");
            done.await.unwrap();
            for pr in w.forge.open_prs().await.unwrap() {
                w.forge.close(&pr.id).await.unwrap();
            }
        }
        approve_all(&w).await;
        assert_eq!(w.store.card_count().await.unwrap(), 1, "{how}");

        // The other decision needs its own card now.
        ask(&w, "emp-1", KEY).await.unwrap();
        approve_all(&w).await;
        assert_eq!(w.store.card_count().await.unwrap(), 1, "{how}");
        let own = card_of(&w, "slack:t-9").await;
        assert_eq!(sources(&own), ["slack:t-9"]);
        assert!(own.content.what.contains("timeout"), "{how}");
        // The words are the same as before, so nobody has to be asked.
        assert!(w.store.list_holds().await.unwrap().is_empty(), "{how}");
    }
}

#[tokio::test]
async fn another_decision_of_an_event_does_not_take_the_place_of_a_removed_one() {
    let w = World::with(line_by_line(&Arc::default(), Setup::default())).await;
    w.say("slack", "t-1", "payments", "We decided topic1 value1.")
        .await;
    w.say("slack", "t-2", "payments", "We decided topic2 value2.")
        .await;
    w.settle().await;
    let old = card_of(&w, "slack:t-1").await.content.id;
    // It changes the first card, and it repeats the second one.
    let both = "We decided topic1 value3.\nWe agreed topic2 value2.";
    let mut event = w.event("google-meet", "rec-1", "payments", both);
    event.hints = Some(Hints {
        action: HintAction::Update,
        card: Some(old.clone()),
        ..Default::default()
    });
    w.send(event).await;
    w.settle().await;
    let newer = card(&w, &old).await.unwrap().pointer.superseded_by.unwrap();
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &newer, "wrong");
    gone.await.unwrap();
    w.settle().await;

    // Now the event needs its own card for the second decision.
    ask(&w, "emp-1", "slack:t-2").await.unwrap();
    w.settle().await;
    let own = card_of(&w, KEY).await;
    assert_eq!(own.content.what, "We agreed topic2 value2.");
    assert!(own.pointer.supersedes.is_empty());
}

#[tokio::test]
async fn the_owner_decides_about_a_card_before_its_event_is_on_record() {
    for (release, was_held) in in_both_ways([true, false]) {
        let (mut w, decider) = late_world(Setup::default()).await;
        let faults = w.with_outages().await;
        // The pull request is there. Then the database goes away for longer
        // than the merge bot waits for the event.
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        faults.lose("replace_source");
        w.engine.run_pipeline().await.unwrap();
        faults.clear();
        for _ in 0..2 {
            w.engine.run_review().await.unwrap();
            w.clock.advance(chrono::Duration::hours(2));
        }
        let hold = w.store.list_holds().await.unwrap().remove(0);
        assert_eq!(hold.sources, [KEY]);
        let admin = World::admin();
        let done = w.engine.resolve_hold(&admin, &hold.id, release, "test");
        done.await.unwrap();
        // Without the text of the event nobody can check the card. So the
        // release waits for it.
        let waits = w.engine.run_review().await.unwrap().waiting.len();
        assert_eq!(waits, usize::from(release), "{was_held}");
        assert!(w.store.list_holds().await.unwrap().is_empty());

        // Now the event comes again.
        for _ in 0..3 {
            w.redeliver().await;
            w.settle().await;
        }
        if release {
            assert_eq!(card_of(&w, KEY).await.content.id, hold.cards[0].id);
            assert!(doc(&w, KEY).await.event.is_some());
        } else {
            assert_eq!(w.store.card_count().await.unwrap(), 0);
        }
    }
}

#[tokio::test]
async fn a_person_looks_when_a_new_card_can_be_the_removed_one() {
    // With one title for both, only what they say tells the two cards apart.
    for setup in [Setup::default(), one_title()] {
        looks_at_both_new_cards(World::with(setup).await).await;
    }
}

/// An event gives its cards again. The one that was deleted stays away, and
/// nobody has to look at the others.
#[tokio::test]
async fn a_deleted_card_is_known_when_its_event_is_read_again() {
    for setup in [Setup::default(), one_title()] {
        let w = World::with(setup).await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        let all = format!("{AGAIN} {INVOICES} {CANARY}");
        w.say("slack", "t-9", "payments", &all).await;
        w.settle().await;
        assert_eq!(w.store.card_count().await.unwrap(), 3);
        let (cards, _) = carded(&w, "slack:t-9").await;
        let cards = join_all(cards.iter().map(|id| card(&w, id))).await;
        let mut cards = cards.into_iter().flatten().map(|c| c.content);
        let invoices = cards.find(|c| c.what.contains("invoices")).unwrap();
        assert!(invoices.is_from("slack:t-9"));
        let admin = World::admin();
        let gone = w.engine.request_deletion(&admin, &invoices.id, "wrong");
        gone.await.unwrap();
        w.settle().await;

        // Its first part was only another source. Now it needs a card.
        ask(&w, "emp-1", KEY).await.unwrap();
        for _ in 0..3 {
            w.settle().await;
            w.redeliver().await;
        }
        assert!(w.store.list_holds().await.unwrap().is_empty());
        let live = common::state::all_cards(&w).await;
        let mut live: Vec<_> = live.iter().map(sources).collect();
        live.sort();
        assert_eq!(live, [["slack:t-9"], ["slack:t-9"]]);
        assert!(card(&w, &invoices.id).await.is_none());
    }
}

async fn looks_at_both_new_cards(w: World) {
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.say("slack", "t-1", "payments", INVOICES).await;
    w.settle().await;
    let removed = card_of(&w, "slack:t-1").await.content.id;
    // Somebody says both again. A card of the other event goes.
    let both = format!("{AGAIN} {INVOICES}");
    w.say("slack", "t-9", "payments", &both).await;
    w.settle().await;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &removed, "wrong");
    gone.await.unwrap();
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);

    // Now the event must give its own cards. Nothing tells which one of them
    // is the card that was deleted.
    ask(&w, "emp-1", KEY).await.unwrap();
    for _ in 0..3 {
        w.settle().await;
        w.redeliver().await;
    }
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert!(w.forge.open_prs().await.unwrap().is_empty());
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!(holds.len(), 2);
    for hold in holds {
        assert_eq!(hold.reason, HoldReason::RemovedBefore);
        let wanted = hold.cards[0].what.contains("timeout");
        let done = w.engine.resolve_hold(&admin, &hold.id, wanted, "test");
        done.await.unwrap();
    }
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    let (cards, _) = carded(&w, "slack:t-9").await;
    let live = join_all(cards.iter().map(|id| card(&w, id))).await;
    let live: Vec<_> = live.into_iter().flatten().collect();
    assert_eq!(live.len(), 1);
    assert_eq!(sources(&live[0]), ["slack:t-9"]);

    // The note about the cards goes with the event.
    assert!(!w.store.kv_list("gone").await.unwrap().is_empty());
    ask(&w, "emp-1", "slack:t-9").await.unwrap();
    assert!(w.store.kv_list("gone").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_proposal_stays_one_when_a_person_had_to_look_at_it() {
    let w = World::with(line_by_line(&Arc::default(), Setup::default())).await;
    w.say(
        "google-meet",
        "rec-1",
        "payments",
        "We decided topic1 value1.",
    )
    .await;
    w.say("slack", "t-1", "payments", "We propose topic2 value2.")
        .await;
    w.settle().await;
    let both = "We agreed topic1 value1.\nWe also propose topic2 value2.";
    w.say("slack", "t-9", "payments", both).await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    let removed = card_of(&w, KEY).await.content.id;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &removed, "wrong");
    gone.await.unwrap();
    w.settle().await;

    // The event must give its own cards now.
    ask(&w, "emp-1", "slack:t-1").await.unwrap();
    w.settle().await;
    let holds = w.store.list_holds().await.unwrap();
    let mut held = holds.iter().map(|h| (&h.id, &h.cards[0]));
    let (hold, idea) = held.find(|(_, c)| c.what.contains("propose")).unwrap();
    let done = w.engine.resolve_hold(&admin, hold, true, "it is new");
    done.await.unwrap();
    w.settle().await;
    let idea = card(&w, &idea.id).await.unwrap();
    assert_eq!(idea.pointer.status, CardStatus::Proposed);
}

#[tokio::test]
async fn an_event_comes_again_also_when_its_other_card_waits() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    // A reviewer refuses the first decision. The second one is in the pull
    // request that waits.
    main.set("timeout", Trouble::Unsupported);
    let both = format!("{AGAIN} {INVOICES}");
    w.say("slack", "t-9", "payments", &both).await;
    w.cycle().await;
    main.trouble.lock().unwrap().clear();
    stop_merges(&w, true).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.cycle().await;
    w.cycle().await;
    stop_merges(&w, false).await;
    for _ in 0..3 {
        w.settle().await;
        w.redeliver().await;
    }
    let (cards, _) = carded(&w, "slack:t-9").await;
    assert_eq!(cards.len(), 2);
    for id in &cards {
        let card = card(&w, id).await.unwrap();
        assert_eq!(sources(&card), ["slack:t-9"]);
    }
}

#[tokio::test]
async fn an_event_that_only_a_held_card_names_gives_its_own_card() {
    for (merged, deletion) in [(false, false), (true, false), (true, true)] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Default::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        if merged {
            w.settle().await;
        }
        // The card has the text of the first event and a link to the second.
        main.set("timeout", Trouble::Unsupported);
        w.say("slack", "t-9", "payments", AGAIN).await;
        w.settle().await;
        main.trouble.lock().unwrap().clear();
        let held = w.store.list_holds().await.unwrap().remove(0).cards;
        assert_eq!(held[0].source_keys().count(), 2);
        if deletion {
            let admin = World::admin();
            let gone = w.engine.request_deletion(&admin, &held[0].id, "wrong");
            gone.await.unwrap();
        } else {
            ask(&w, "emp-1", KEY).await.unwrap();
        }
        // The merge bot puts the other event on the queue.
        w.cycle().await;
        w.settle().await;
        assert!(w.store.list_holds().await.unwrap().is_empty());
        assert_eq!(sources(&card_of(&w, "slack:t-9").await), ["slack:t-9"]);
    }
}

#[tokio::test]
async fn a_card_that_is_refused_twice_is_rejected() {
    let main = SlowWriter::new(0);
    main.set("timeout", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main)),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.cycle().await;
    let admin = World::admin();
    // The first pull request is empty, but the forge does not close it before
    // the second one.
    w.flaky_forge.fail_closes.store(2, Ordering::SeqCst);
    for release in [true, false] {
        let hold = w.store.list_holds().await.unwrap().remove(0).id;
        let done = w.engine.resolve_hold(&admin, &hold, release, "checked");
        done.await.unwrap();
        w.engine.run_review().await.unwrap();
    }
    w.settle().await;
    assert_eq!(doc(&w, KEY).await.outcome, SourceOutcome::Rejected);
    assert_nowhere(&w, "slow calls blocked").await;
}

#[tokio::test]
async fn a_released_card_keeps_what_the_main_branch_got_since() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    main.set("timeout", Trouble::Unsupported);
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    w.say("zoom", "z-9", "payments", TIMEOUT).await;
    w.settle().await;
    let before = card_of(&w, KEY).await;
    assert_eq!(sources(&before), [KEY, "zoom:z-9"]);

    let admin = World::admin();
    let release = || w.engine.resolve_hold(&admin, &hold.id, true, "it is right");
    release().await.unwrap();
    w.settle().await;
    let after = card_of(&w, KEY).await;
    assert_eq!(sources(&after), [KEY, "slack:t-9", "zoom:z-9"]);
    // Released once more, because the first answer got lost.
    w.store.put_hold(hold.clone()).await.unwrap();
    release().await.unwrap();
    w.settle().await;
    assert!(w.store.list_holds().await.unwrap().is_empty());
    assert_eq!(card_of(&w, KEY).await.pointer, after.pointer);
}

/// emp-8 confirms this card.
async fn confirm(w: &World, id: &CardId) {
    confirm_as(w, "log-2", id).await;
}

async fn confirm_as(w: &World, event: &str, id: &CardId) {
    confirm_by(w, "emp-8", event, id).await;
}

async fn confirm_by(w: &World, who: &str, event: &str, id: &CardId) {
    let key = format!("harness:{event}");
    let mut event = of(w, &key, &[], "I confirm this, I was there.");
    event.links.clear();
    event.hints = Some(Hints {
        action: HintAction::Confirm,
        card: Some(id.clone()),
        ..Default::default()
    });
    let who = Actor::member(who);
    w.engine.submit(&who, event).await.unwrap();
}

/// emp-8 confirms two decisions in one change, and it merges before the confirmations are on
/// record. The link in a card names only the person. But each of the two is about one card. So
/// when one goes off the record, the other card keeps its confirmation.
#[tokio::test]
async fn a_late_confirmation_is_only_about_its_own_card() {
    let w = World::with(people_everywhere()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    approve_all(&w).await;
    let first = card_of(&w, "slack:t-1").await.content.id;
    let second = card_of(&w, "slack:t-2").await.content.id;
    confirm_as(&w, "log-2", &first).await;
    confirm_as(&w, "log-3", &second).await;
    let pr = open_and_lose_the_answer(&w).await.id;
    goes_on_without(&w, &pr).await;
    vote(&w, &pr).await;
    w.engine.run_review().await.unwrap();
    let confirmed = Link::new("confirmed-by", "emp-8");
    let has_it = async |id: &CardId| {
        let card = card(&w, id).await.unwrap();
        card.content.links.contains(&confirmed)
    };
    assert!(has_it(&first).await && has_it(&second).await);
    comes_again(&w).await;
    assert_eq!(carded(&w, "harness:log-2").await.0, slice::from_ref(&first));
    assert_eq!(
        carded(&w, "harness:log-3").await.0,
        slice::from_ref(&second)
    );
    ask(&w, "emp-8", "harness:log-2").await.unwrap();
    approve_all(&w).await;
    assert!(!has_it(&first).await && has_it(&second).await);
    common::state::assert_whole(&w).await;
}

/// emp-8 confirms a card that gets another source at the same time. When a
/// reviewer refuses that, it is held, and the empty pull request stays open.
async fn a_confirmed_card(held: bool) -> (World, CardId) {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    let id = confirm_and_say_again(&w, &main, held).await;
    (w, id)
}

async fn confirm_and_say_again(w: &World, main: &SlowWriter, held: bool) -> CardId {
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(w, KEY).await.content.id;
    if held {
        main.set("timeout", Trouble::Unsupported);
    }
    w.say("slack", "t-9", "payments", AGAIN).await;
    confirm(w, &id).await;
    w.cycle().await;
    main.trouble.lock().unwrap().clear();
    assert_eq!(w.store.list_holds().await.unwrap().is_empty(), !held);
    id
}

/// emp-8 confirmed the card before. So an item with another source of it has the
/// confirmation too. When emp-8 confirms once more, now with a ticket, that has
/// nothing to do with the item.
#[tokio::test]
async fn a_second_confirmation_does_not_wait_with_another_source() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    confirm(&w, &id).await;
    w.settle().await;
    main.set("timeout", Trouble::Unsupported);
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = held(&w).await.remove(0);
    let confirmed = Link::new("confirmed-by", "emp-8");
    assert!(hold.cards[0].links.contains(&confirmed), "{hold:#?}");

    let ticket = Link::new("ticket", "PAY-1");
    let mut event = confirmation(&w, "harness:log-3", &id);
    event.links = vec![ticket.clone()];
    let who = Actor::member("emp-8");
    w.engine.submit(&who, event).await.unwrap();
    w.settle().await;
    let links = card(&w, &id).await.unwrap().content.links;
    assert!(links.contains(&ticket), "{links:#?}");
    assert_eq!(held(&w).await, [hold]);
    common::state::assert_whole(&w).await;
}

/// emp-8 confirmed two cards. One confirmation is merged and goes, the other
/// one is in a held card and stays.
#[tokio::test]
async fn a_confirmation_that_is_held_stays_when_another_one_goes() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("slack", "t-2", "payments", INVOICES).await;
    w.settle().await;
    let other = card_of(&w, "slack:t-2").await.content.id;
    confirm_as(&w, "log-1", &other).await;
    w.settle().await;
    let id = confirm_and_say_again(&w, &main, true).await;
    let knows = async |id: &CardId| {
        let people = card(&w, id).await.unwrap().content.people;
        people.contains(&"emp-8".to_string())
    };
    assert_eq!((knows(&other).await, knows(&id).await), (true, false));

    ask(&w, "emp-8", "harness:log-1").await.unwrap();
    w.settle().await;
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let admin = World::admin();
    let release = w.engine.resolve_hold(&admin, &hold.id, true, "right");
    release.await.unwrap();
    w.settle().await;
    assert_eq!((knows(&other).await, knows(&id).await), (false, true));
}

#[tokio::test]
async fn a_confirmation_can_go_before_and_after_its_held_card_is_released() {
    for before in [true, false] {
        let (w, id) = a_confirmed_card(true).await;
        if before {
            ask(&w, "emp-8", "harness:log-2").await.unwrap();
        }
        let hold = w.store.list_holds().await.unwrap().remove(0);
        assert_eq!(hold.sources.len(), if before { 1 } else { 2 });
        let admin = World::admin();
        let release = w.engine.resolve_hold(&admin, &hold.id, true, "right");
        release.await.unwrap();
        w.settle().await;
        if !before {
            let people = card(&w, &id).await.unwrap().content.people;
            assert!(people.contains(&"emp-8".to_string()));
            ask(&w, "emp-8", "harness:log-2").await.unwrap();
            w.settle().await;
        }
        let card = card(&w, &id).await.unwrap();
        assert_eq!(sources(&card), [KEY, "slack:t-9"]);
        assert_eq!(card.content.people, ["emp-1", "emp-2"]);
        assert_nowhere(&w, "I was there").await;
    }
}

#[tokio::test]
async fn a_confirmation_does_not_come_back_with_an_old_text_of_its_card() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    confirm(&w, &id).await;
    w.settle().await;
    // An event gives the card another source. It also gives a new card that a
    // reviewer refuses, so its pull request waits for the next pass.
    main.set("invoices", Trouble::Unsupported);
    let both = format!("{AGAIN} {INVOICES}");
    w.send(of(&w, "slack:t-9", &["emp-5"], &both)).await;
    w.engine.run_pipeline().await.unwrap();
    ask(&w, "emp-8", "harness:log-2").await.unwrap();
    w.engine.run_review().await.unwrap();
    let people = || async { card(&w, &id).await.unwrap().content.people };
    assert_eq!(people().await, ["emp-1", "emp-2"]);

    // Then the reviewer refuses the other source too.
    main.set("timeout", Trouble::Unsupported);
    w.engine.run_review().await.unwrap();
    main.trouble.lock().unwrap().clear();
    let admin = World::admin();
    for hold in w.store.list_holds().await.unwrap() {
        let release = w.engine.resolve_hold(&admin, &hold.id, true, "right");
        release.await.unwrap();
    }
    w.settle().await;
    assert_eq!(people().await, ["emp-1", "emp-2", "emp-5"]);
    let card = card(&w, &id).await.unwrap();
    assert_eq!(sources(&card), [KEY, "slack:t-9"]);
    assert!(card.content.links.iter().any(|l| l.kind == "slack"));
    assert_eq!(w.store.card_count().await.unwrap(), 2);
}

#[tokio::test]
async fn the_text_of_a_confirmation_goes_with_its_card() {
    for (held, discard) in [(true, true), (true, false), (false, false)] {
        let (w, id) = a_confirmed_card(held).await;
        assert!(doc(&w, "harness:log-2").await.event.is_some());
        let admin = World::admin();
        if discard {
            let hold = w.store.list_holds().await.unwrap().remove(0).id;
            let done = w.engine.resolve_hold(&admin, &hold, false, "wrong");
            done.await.unwrap();
        } else {
            let done = w.engine.request_deletion(&admin, &id, "wrong");
            done.await.unwrap();
        }
        w.settle().await;
        assert!(w.store.list_holds().await.unwrap().is_empty());
        assert_nowhere(&w, "I was there").await;
    }
}

/// emp-8 confirmed two cards. The first one is deleted while the second
/// confirmation waits: its card is held, or its pull request is open. Both have
/// the same mark on their cards, the name of the person.
#[tokio::test]
async fn the_text_of_a_confirmation_goes_while_another_one_waits() {
    for held in [true, false] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Default::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.say("slack", "t-2", "payments", INVOICES).await;
        w.settle().await;
        let [first, second] = ["slack:t-2", KEY].map(|key| card_of(&w, key));
        let (first, second) = (first.await.content.id, second.await.content.id);
        confirm_as(&w, "log-1", &first).await;
        w.settle().await;
        let why = if held {
            Trouble::Unsupported
        } else {
            Trouble::Down
        };
        main.set("timeout", why);
        w.say("slack", "t-9", "payments", AGAIN).await;
        confirm_as(&w, "log-2", &second).await;
        w.cycle().await;
        assert_eq!(w.store.list_holds().await.unwrap().is_empty(), !held);
        let open = w.store.list_prs(true).await.unwrap();
        assert_eq!(open[0].staged.is_empty(), held);

        let admin = World::admin();
        let gone = w.engine.request_deletion(&admin, &first, "wrong");
        gone.await.unwrap();
        w.settle().await;
        assert!(card(&w, &first).await.is_none());
        let texts = ["harness:log-1", "harness:log-2"].map(|key| doc(&w, key));
        let texts = join_all(texts).await;
        let there: Vec<bool> = texts.iter().map(|d| d.event.is_some()).collect();
        assert_eq!(there, [false, true], "held: {held}");
    }
}

/// Discarded by its owner, or out of time. Its pull request had another card,
/// so it merged, or it had none.
#[tokio::test]
async fn the_text_of_an_event_goes_when_its_held_card_goes() {
    for (discard, alone) in [(true, true), (true, false), (false, true), (false, false)] {
        let main = SlowWriter::new(0);
        main.set("timeout", Trouble::Unsupported);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main)),
            ..Default::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        if !alone {
            w.say("slack", "t-2", "payments", CANARY).await;
        }
        w.settle().await;
        let hold = w.store.list_holds().await.unwrap().remove(0);
        // The reviewers need the text when the owner releases the card.
        assert!(doc(&w, KEY).await.event.is_some());
        if discard {
            let admin = World::admin();
            let done = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
            done.await.unwrap();
        } else {
            for hours in [168, 2] {
                w.clock.advance(chrono::Duration::hours(hours));
                w.engine.run_upkeep().await.unwrap();
            }
        }
        assert!(w.store.list_holds().await.unwrap().is_empty());
        assert_nowhere(&w, "slow calls blocked").await;
        assert_eq!(doc(&w, KEY).await.outcome, SourceOutcome::Rejected);
        assert_eq!(w.store.card_count().await.unwrap(), u64::from(!alone));
    }
}

/// A reviewer refused a card, so its owner must decide about it.
async fn a_card_is_held(main: &Arc<SlowWriter>) -> (World, Hold) {
    main.set("timeout", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    (w, hold)
}

/// The owner hears that a release went wrong, but the pull request is there.
/// Then the owner says no. The merge bot finds the pull request after that. Or
/// it is on record already, and only the hold stayed.
#[tokio::test]
async fn a_discarded_card_does_not_come_back_with_an_earlier_release() {
    for on_record in [false, true] {
        let (w, hold) = a_card_is_held(&SlowWriter::new(0)).await;
        let admin = World::admin();
        let decide = |yes| w.engine.resolve_hold(&admin, &hold.id, yes, "checked");
        if on_record {
            decide(true).await.unwrap();
            w.store.put_hold(hold.clone()).await.unwrap();
        } else {
            w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
            decide(true).await.unwrap_err();
        }
        let pr = w.forge.open_prs().await.unwrap().remove(0).id;
        assert_eq!(decide(false).await.unwrap(), "discarded");
        let days_later = async || {
            w.clock.advance(chrono::Duration::hours(73));
            w.engine.run_upkeep().await.unwrap();
            w.store.kv_list("taken-back").await.unwrap().len()
        };
        if on_record {
            // Nobody merges or closes anything for days.
            stop_merges(&w, true).await;
            w.settle().await;
            assert_eq!(days_later().await, 1);
            stop_merges(&w, false).await;
        }
        for _ in 0..2 {
            w.settle().await;
        }
        assert_eq!(w.store.card_count().await.unwrap(), 0);
        let state = w.forge.get_pr(&pr).await.unwrap().state;
        assert_eq!(state, PrState::Closed);
        assert_nowhere(&w, "slow calls blocked").await;
        assert_eq!(doc(&w, KEY).await.outcome, SourceOutcome::Rejected);
        // Nothing can bring the card any more, so the note goes.
        assert_eq!(days_later().await, 0);
    }
}

/// The owner says no while the merge bot reads the released card.
#[tokio::test]
async fn a_card_that_is_discarded_during_its_review_does_not_merge() {
    let main = SlowWriter::gated_for("slow calls");
    main.open_gate();
    let (w, hold) = a_card_is_held(&main).await;
    main.close_gate();
    let admin = World::admin();
    let decide = |yes| w.engine.resolve_hold(&admin, &hold.id, yes, "checked");
    decide(true).await.unwrap();
    w.store.put_hold(hold.clone()).await.unwrap();
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await.unwrap() });
    main.busy(1).await;
    decide(false).await.unwrap();
    main.open_gate();
    assert!(pass.await.unwrap().merged.is_empty());
    assert_eq!(w.engine.run_review().await.unwrap().rejected.len(), 1);
    assert_eq!(w.store.card_count().await.unwrap(), 0);
}

/// A decision model that stands still at one question, when it is told to.
struct Gate {
    at: &'static str,
    word: &'static str,
    closed: AtomicBool,
    came: tokio::sync::Notify,
    go: tokio::sync::Notify,
    inner: MarkerDecider,
}

#[async_trait]
impl Decider for Gate {
    fn id(&self) -> String {
        "test/gate".into()
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        let here = state.contains(self.word) && questions.iter().any(|q| q.id == self.at);
        if here && self.closed.swap(false, Ordering::SeqCst) {
            self.came.notify_one();
            self.go.notified().await;
        }
        self.inner.decide(state, questions).await
    }
}

impl Gate {
    /// The first question `at` about a text with this word waits.
    fn new(at: &'static str, word: &'static str) -> Arc<Self> {
        Arc::new(Gate {
            at,
            word,
            closed: AtomicBool::new(false),
            came: Default::default(),
            go: Default::default(),
            inner: MarkerDecider::default(),
        })
    }
}

/// The owner says yes, and the models read for some seconds. In that time the
/// owner says no, or the time of the held item is over, or the card is deleted.
#[tokio::test]
async fn a_release_does_not_undo_what_happened_while_the_models_read() {
    let cases = [
        ("discarded", "insider", "right after all"),
        ("discarded", "branch", "slow calls"),
        ("too late", "insider", "right after all"),
        ("too late", "branch", "slow calls"),
        ("deleted", "insider", "right after all"),
    ];
    for (what, at, word) in cases {
        let gate = Gate::new(at, word);
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            decider: Some(gate.clone()),
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        let merged = what == "deleted";
        if !merged {
            main.set("timeout", Trouble::Unsupported);
        }
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        if merged {
            main.set("timeout", Trouble::Unsupported);
            w.say("slack", "t-9", "payments", AGAIN).await;
            w.settle().await;
        }
        main.trouble.lock().unwrap().clear();
        let hold = w.store.list_holds().await.unwrap().remove(0);
        assert_eq!(card(&w, &hold.cards[0].id).await.is_some(), merged);

        gate.closed.store(true, Ordering::SeqCst);
        let (engine, id) = (w.engine.clone(), hold.id.clone());
        let yes = tokio::spawn(async move {
            let admin = World::admin();
            let yes = engine.resolve_hold(&admin, &id, true, "right after all");
            yes.await
        });
        gate.came.notified().await;
        let admin = World::admin();
        match what {
            "discarded" => {
                let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
                assert_eq!(no.await.unwrap(), "discarded");
            }
            "too late" => {
                for hours in [168, 2] {
                    w.clock.advance(chrono::Duration::hours(hours));
                    w.engine.run_upkeep().await.unwrap();
                }
            }
            _ => {
                let gone = &hold.cards[0].id;
                let pr = w.engine.request_deletion(&admin, gone, "privacy request");
                pr.await.unwrap();
                w.settle().await;
            }
        }
        assert!(w.store.list_holds().await.unwrap().is_empty());
        gate.go.notify_one();
        let said = yes.await.unwrap();
        assert!(
            matches!(said, Err(Error::NotFound(_))),
            "{what} at {at}: {said:?}"
        );
        assert!(w.forge.open_prs().await.unwrap().is_empty());
        w.settle().await;
        assert!(card(&w, &hold.cards[0].id).await.is_none());
        assert!(w.store.list_holds().await.unwrap().is_empty());
        assert_nowhere(&w, "slow calls blocked").await;
    }
}

/// The same with a no that stops half way: the item is still held then. The
/// release knows about a first one like that. The second one comes later.
#[tokio::test]
async fn a_release_does_not_undo_a_no_that_stopped_half_way() {
    // While the filter reads the reason, and while a model looks for a place.
    for (at, word) in [("insider", "right after all"), ("branch", "slow calls")] {
        no_after_a_no(Gate::new(at, word)).await;
    }
}

async fn no_after_a_no(gate: Arc<Gate>) {
    let main = SlowWriter::new(0);
    main.set("timeout", Trouble::Unsupported);
    let mut w = World::with(Setup {
        decider: Some(gate.clone()),
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    })
    .await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let admin = World::admin();
    let no = async || {
        w.clock.advance(chrono::Duration::minutes(1));
        faults.set(|call| {
            let ends = call.starts_with("remove_hold");
            ends.then(|| Error::external("connection lost"))
        });
        let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
        no.await.unwrap_err();
        faults.clear();
    };
    no().await;
    gate.closed.store(true, Ordering::SeqCst);
    let (engine, id) = (w.engine.clone(), hold.id.clone());
    let yes = tokio::spawn(async move {
        let admin = World::admin();
        let yes = engine.resolve_hold(&admin, &id, true, "right after all");
        yes.await
    });
    gate.came.notified().await;
    no().await;
    gate.go.notify_one();
    let said = yes.await.unwrap();
    assert!(matches!(said, Err(Error::NotFound(_))), "{said:?}");
    w.settle().await;
    assert_eq!(w.store.list_prs(false).await.unwrap().len(), 1);
    assert!(card(&w, &hold.cards[0].id).await.is_none());
    // The one who said yes sees it still waiting, and can say it again.
    let yes = w.engine.resolve_hold(&admin, &hold.id, true, "it is right");
    yes.await.unwrap();
    w.settle().await;
    assert!(card(&w, &hold.cards[0].id).await.is_some());
    // This was the last word. So nobody hears that the card is merged although
    // somebody refused it.
    assert_eq!(w.notices.count("discard_too_late"), 0);
    assert!(w.store.kv_list("refused").await.unwrap().is_empty());
    common::state::assert_whole(&w).await;
}

/// A release worked, but the process stopped before it took the held item away.
/// Then people refuse the card. The old item must not lead past them.
#[tokio::test]
async fn an_old_hold_does_not_lead_past_the_people_who_said_no() {
    let levels = levels(&[("L3", "approve: [human:leads]")]);
    let main = SlowWriter::new(0);
    main.set("timeout", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default().levels(&levels)
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    assert_eq!(hold.level, None);
    let admin = World::admin();
    let release = || w.engine.resolve_hold(&admin, &hold.id, true, "checked");
    release().await.unwrap();
    w.store.put_hold(hold.clone()).await.unwrap();
    // No reviewer answers, so after a day the leads decide.
    main.set("timeout", Trouble::Down);
    let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
    w.clock.advance(chrono::Duration::hours(25));
    w.engine.run_review().await.unwrap();
    let leads = lead();
    let no = w.engine.approve_change(&leads, &pr, false, "wrong");
    no.await.unwrap();
    w.engine.run_review().await.unwrap();
    main.trouble.lock().unwrap().clear();
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!(holds.len(), 1, "{holds:#?}");
    assert_eq!(holds[0].level.as_deref(), Some("L3"));

    // The models alone cannot bring it, whatever its owner releases.
    assert!(matches!(release().await, Err(Error::NotFound(_))));
    let again = w.engine.resolve_hold(&admin, &holds[0].id, true, "checked");
    again.await.unwrap();
    // The process stops here a second time. People say yes now.
    w.store.put_hold(holds[0].clone()).await.unwrap();
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    approve_all(&w).await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert!(w.store.list_holds().await.unwrap().is_empty());
}

/// The last word counts also in the other order: the store went away right after
/// the first step of a discard, and then the owner says yes.
#[tokio::test]
async fn a_card_can_be_released_after_a_discard_that_went_wrong() {
    let (w, hold) = a_card_is_held(&SlowWriter::new(0)).await;
    let now = json!(w.clock.now());
    w.store.kv_put("taken-back", &hold.id, now).await.unwrap();
    let admin = World::admin();
    let release = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
    release.await.unwrap();
    w.settle().await;
    let (cards, _) = carded(&w, KEY).await;
    assert!(card(&w, &cards[0]).await.is_some());
}

/// The release worked, but its owner heard of an error.
#[tokio::test]
async fn nobody_decides_about_a_card_that_was_released() {
    let (w, hold) = a_card_is_held(&SlowWriter::new(0)).await;
    let admin = World::admin();
    let decide = |yes| w.engine.resolve_hold(&admin, &hold.id, yes, "checked");
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    decide(true).await.unwrap_err();
    let pr = w.forge.open_prs().await.unwrap().remove(0).id;
    for _ in 0..2 {
        w.settle().await;
    }
    assert!(w.store.list_holds().await.unwrap().is_empty());
    let (cards, from) = carded(&w, KEY).await;
    assert!(card(&w, &cards[0]).await.is_some());
    assert_eq!(from, Some(pr));
    assert!(matches!(decide(false).await, Err(Error::NotFound(_))));

    // Only the hold stayed. The owner must hear that the card is there.
    w.store.put_hold(hold.clone()).await.unwrap();
    let said = decide(false).await.unwrap();
    assert!(said.contains(cards[0].as_str()), "{said}");
}

/// The same for an event that waits for its owner before anybody reads it.
#[tokio::test]
async fn nobody_decides_about_an_event_that_was_released() {
    let w = World::new().await;
    let text = "We decided that the merger closes in March because the banks are slow.";
    w.say("google-meet", "rec-1", "payments", text).await;
    w.settle().await;
    let hold = w.store.list_holds().await.unwrap().remove(0);
    assert!(hold.event.is_some());
    let admin = World::admin();
    let decide = |yes| w.engine.resolve_hold(&admin, &hold.id, yes, "checked");

    // It waits in the queue: the last word counts.
    decide(true).await.unwrap();
    w.store.put_hold(hold.clone()).await.unwrap();
    assert_eq!(decide(false).await.unwrap(), "discarded");
    assert!(w.store.kv_list("cleared").await.unwrap().is_empty());
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "merger").await;

    // It was processed, and only the hold stayed.
    w.store.put_hold(hold.clone()).await.unwrap();
    decide(true).await.unwrap();
    w.store.put_hold(hold.clone()).await.unwrap();
    w.engine.run_pipeline().await.unwrap();
    let said = decide(false).await.unwrap();
    assert!(said.contains("off_the_record"), "{said}");
    w.store.put_hold(hold.clone()).await.unwrap();
    w.settle().await;
    assert!(w.store.list_holds().await.unwrap().is_empty());
    assert_eq!(w.store.card_count().await.unwrap(), 1);
}

/// The sweep merges two cards, and a reviewer refuses the new text, which names
/// the events of both. So it is held. Then one of the two cards is deleted.
async fn a_merge_is_held() -> (World, Hold, CardId) {
    a_merge_is_held_with(None).await
}

async fn a_merge_is_held_with(decider: Option<Arc<dyn Decider>>) -> (World, Hold, CardId) {
    let people = "approve: [ai:main, human:leads]";
    let people = levels(&[("L1", people), ("L2", people), ("L3", people)]);
    let main = SlowWriter::new(0);
    let setup = Setup {
        decider,
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    };
    let w = two_equal_cards(setup.levels(&people)).await;
    let id = card_of(&w, "slack:t-9").await.content.id;
    main.set("timeout", Trouble::Unsupported);
    w.engine.run_upkeep().await.unwrap();
    w.engine.run_review().await.unwrap();
    main.trouble.lock().unwrap().clear();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let mut events: Vec<&str> = hold.cards[0].source_keys().collect();
    events.sort_unstable();
    assert_eq!(events, [KEY, "slack:t-9"]);
    (w, hold, id)
}

/// The owner says yes to this text. While the models read, a person takes one of
/// the two events off the record. The owner did not see what is left.
#[tokio::test]
async fn a_release_stops_when_the_held_text_changes_in_the_meantime() {
    let gate = Gate::new("insider", "it says the same");
    let (w, hold, id) = a_merge_is_held_with(Some(gate.clone())).await;
    gate.closed.store(true, Ordering::SeqCst);
    let (engine, held) = (w.engine.clone(), hold.id.clone());
    let yes = tokio::spawn(async move {
        let admin = World::admin();
        let yes = engine.resolve_hold(&admin, &held, true, "it says the same");
        yes.await
    });
    gate.came.notified().await;
    let admin = World::admin();
    let gone = w.engine.off_the_record(&admin, "slack", "t-9").await;
    gone.unwrap();
    let left = w.store.get_hold(&hold.id).await.unwrap().unwrap();
    let left: Vec<&str> = left.cards[0].source_keys().collect();
    assert_eq!(left, [KEY]);
    gate.go.notify_one();
    let said = yes.await.unwrap();
    assert!(matches!(said, Err(Error::Conflict(_))), "{said:?}");
    approve_all(&w).await;
    assert!(card(&w, &id).await.is_none());
    assert_eq!(sources(&card_of(&w, KEY).await), [KEY]);
    assert_nowhere(&w, "FYI we agreed").await;
    common::state::assert_whole(&w).await;
}

/// A model that says yes to this question from some moment on: it is not sure,
/// or the policy changed.
struct Later {
    id: &'static str,
    now: AtomicBool,
    inner: MarkerDecider,
}

#[async_trait]
impl Decider for Later {
    fn id(&self) -> String {
        "test/later".into()
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        let mut answers = self.inner.decide(state, questions).await?;
        for answer in answers.iter_mut().filter(|a| a.id == self.id) {
            if self.now.load(Ordering::SeqCst) {
                answer.probs = vec![0.95, 0.05];
            }
        }
        Ok(answers)
    }
}

/// An event gives two cards. Another event says one of them too, and its card is
/// merged first. The other card goes on in the first pull request.
async fn one_card_is_the_same_as_a_merged_one(setup: Setup) -> (World, String) {
    let w = World::with(setup).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let merges = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let merges = w.store.get_pr(&merges).await.unwrap().unwrap();
    // Two processes work at the same moment: they cannot see each other.
    let staged = &merges.staged[0];
    w.store.set_version_pr(staged, None).await.unwrap();
    let both = format!("{INVOICES} {TIMEOUT}");
    w.say("google-meet", "rec-1", "payments", &both).await;
    let first = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let owner = Some(merges.id.as_str());
    w.store.set_version_pr(staged, owner).await.unwrap();
    assert_eq!(carded(&w, KEY).await.0.len(), 2);
    let merged = w.engine.run_review().await.unwrap().merged;
    assert_eq!(merged, [merges.id]);
    (w, first)
}

/// So the event is read again. This time the model does not find the other card,
/// or nothing at all, or the event is held or dropped. But the other card is
/// merged, and it says what the event said.
#[tokio::test]
async fn an_event_that_is_read_again_leads_to_each_card_that_it_gave() {
    let cases = [
        ("one card", None, false),
        ("nothing", None, false),
        ("irrelevant", None, false),
        // It is held now, and the owner says nothing, no or yes. After a yes it
        // is read a third time: the model finds both cards or only one.
        ("insider", None, false),
        ("insider", Some(false), false),
        ("insider", Some(true), false),
        ("insider", Some(true), true),
    ];
    for (second, says, overlooks) in cases {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let decider = Arc::new(Later {
            id: second,
            now: AtomicBool::new(false),
            inner: MarkerDecider::default(),
        });
        let (w, _) = one_card_is_the_same_as_a_merged_one(Setup {
            writer: Some(writer),
            decider: Some(decider.clone()),
            ..Setup::default()
        })
        .await;
        match second {
            "one card" => script.overlook(&["invoices"]),
            "nothing" => script.overlook(&["invoices", "timeout"]),
            _ => decider.now.store(true, Ordering::SeqCst),
        }
        for _ in 0..4 {
            w.settle().await;
            w.redeliver().await;
        }
        let live = common::state::all_cards(&w).await;
        let invoices = live.iter().find(|c| c.content.what == INVOICES);
        let invoices = invoices.unwrap().content.id.clone();
        let holds = w.store.list_holds().await.unwrap();
        assert_eq!(holds.len(), usize::from(second == "insider"));
        if overlooks {
            script.overlook(&["invoices"]);
        }
        if let Some(yes) = says {
            let admin = World::admin();
            let done = w.engine.resolve_hold(&admin, &holds[0].id, yes, "checked");
            let said = done.await.unwrap();
            assert_eq!(said.contains(invoices.as_str()), !yes, "{said}");
            // The same again: only the answer got lost.
            w.store.put_hold(holds[0].clone()).await.unwrap();
            let done = w.engine.resolve_hold(&admin, &holds[0].id, yes, "checked");
            assert_eq!(done.await.unwrap(), said);
            w.settle().await;
        }
        let (SourceOutcome::Carded { cards, .. } | SourceOutcome::Held { cards, .. }) =
            doc(&w, KEY).await.outcome
        else {
            panic!("{second}: {:?}", doc(&w, KEY).await);
        };
        let gives_all = second == "insider" && says == Some(true);
        assert!(cards.contains(&invoices), "{second}: {cards:?}");
        assert_eq!(
            cards.len(),
            if gives_all || second == "one card" {
                2
            } else {
                1
            }
        );

        ask(&w, "emp-1", KEY).await.unwrap();
        w.settle().await;
        w.settle().await;
        assert!(card(&w, &invoices).await.is_none(), "{second}");
        assert_nowhere(&w, "pay vendor invoices").await;
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        common::state::assert_whole(&w).await;
    }
}

/// The event comes again while its other card still waits in the first pull
/// request. A model may not find this card a second time. So the event waits:
/// when the pull request ends without a merge, the event still gives the card.
#[tokio::test]
async fn an_event_waits_for_a_card_of_its_first_reading() {
    for merges in [true, false] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (w, first) = one_card_is_the_same_as_a_merged_one(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        let record = w.store.get_pr(&first).await.unwrap().unwrap();
        assert_eq!((record.state, record.sources.len()), (PrState::Open, 0));
        script.overlook(&["invoices"]);
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.deferred, report.prs.len()), (1, 0));
        if !merges {
            // It does not fit any more, because the store lost its text.
            script.overlooks.lock().unwrap().clear();
            for hash in &record.staged {
                w.store.discard_version(hash).await.unwrap();
            }
        }
        for _ in 0..3 {
            w.settle().await;
            w.redeliver().await;
        }
        let ended = w.store.get_pr(&first).await.unwrap().unwrap().state;
        assert_eq!(ended == PrState::Merged, merges);
        let live = common::state::all_cards(&w).await;
        assert_eq!(live.len(), 2, "{merges}");
        assert_eq!(carded(&w, KEY).await.0.len(), 2);
        common::state::assert_whole(&w).await;
    }
}

/// An event only repeats a merged card, and its link does not merge. When it is
/// read again, the model finds nothing. Others also have something about this
/// card: the link of one is held, and an update waits for people. But none of
/// these texts comes from this event, so its record names no card.
#[tokio::test]
async fn an_event_does_not_lead_to_a_card_that_it_did_not_give() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        writer: Some(writer),
        reviewers: Some(reviewers(main.clone())),
        ..people_decide()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    main.set("timeout", Trouble::Unsupported);
    w.say("slack", "t-2", "payments", AGAIN).await;
    w.settle().await;
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    main.trouble.lock().unwrap().clear();

    w.say("google-meet", "rec-1", "payments", AGAIN).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let link = w.store.get_pr(&pr).await.unwrap().unwrap().staged.remove(0);
    // The two pull requests do not see each other, as in two processes.
    w.store.set_version_pr(&link, None).await.unwrap();
    w.say("slack", "t-3", "payments", NEWER).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
    w.store.discard_version(&link).await.unwrap();
    script.overlook(&["timeout"]);
    for _ in 0..3 {
        w.settle().await;
        w.redeliver().await;
    }
    assert_eq!(doc(&w, KEY).await.outcome, SourceOutcome::Empty);
    assert_eq!(w.store.list_prs(true).await.unwrap().len(), 1);
    let hold = w.store.list_holds().await.unwrap().remove(0);

    let admin = World::admin();
    let no = w.engine.resolve_hold(&admin, &hold.id, false, "checked");
    no.await.unwrap();
    approve_all(&w).await;
    common::state::assert_whole(&w).await;
}

/// A person changes the merged card of an event in the forge, and that waits
/// for others. The event does not wait for them when it is read again.
#[tokio::test]
async fn an_event_waits_only_for_what_it_gave_itself() {
    let (w, first) = one_card_is_the_same_as_a_merged_one(people_decide()).await;
    let merged = w.engine.run_review().await.unwrap().merged;
    assert_eq!(merged, [first]);
    let live = common::state::all_cards(&w).await;
    let invoices = live.iter().find(|c| c.content.what == INVOICES).unwrap();
    let old = |file: &mut CardsFile| {
        file.put(Pointer {
            status: CardStatus::Superseded,
            ..invoices.pointer.clone()
        });
    };
    let change = state::edit_cards(&w, &invoices.node, old).await;
    let by_hand = state::open_by_hand(&w, "by-hand", vec![change]).await;
    let waiting = w.engine.run_review().await.unwrap().waiting;
    assert_eq!(waiting, [by_hand.clone()]);
    let report = w.engine.run_pipeline().await.unwrap();
    assert_eq!((report.deferred, report.prs.len()), (0, 1), "{report:?}");
    w.settle().await;
    assert_eq!(carded(&w, KEY).await.0.len(), 2);
    let open = w.store.list_prs(true).await.unwrap();
    assert_eq!(open.iter().map(|r| &r.id).collect::<Vec<_>>(), [&by_hand]);
    common::state::assert_whole(&w).await;
}

/// An event is read again, and the model finds nothing this time. Its card is
/// still there, so the event stays on record. But the card goes right before
/// that is written. So the text of the event goes too, also when the database
/// goes away right after that.
#[tokio::test]
async fn an_event_goes_when_its_card_goes_during_the_second_reading() {
    for stops in [false, true] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let (mut w, first) = one_card_is_the_same_as_a_merged_one(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        let merged = w.engine.run_review().await.unwrap().merged;
        assert_eq!(merged, [first]);
        let live = common::state::all_cards(&w).await;
        let invoices = live.iter().find(|c| c.content.what == INVOICES).unwrap();
        script.overlook(&["invoices", "timeout"]);

        let faults = w.with_outages().await;
        let record = faults.stop_at("replace_source");
        let engine = w.engine.clone();
        let pass = tokio::spawn(async move { engine.run_pipeline().await });
        record.came().await;
        let who = Actor::member("emp-1");
        let deletion = w.engine.request_deletion(&who, &invoices.content.id, "old");
        let deletion = deletion.await.unwrap();
        let merged = w.engine.run_review().await.unwrap().merged;
        assert_eq!(merged, [deletion]);
        if stops {
            // The new record is there, and nothing after it.
            let mut written = false;
            faults.set(move |call| {
                let away = written.then(|| Error::external("connection lost"));
                written |= call.starts_with("replace_source");
                away
            });
        }
        record.go();
        let report = pass.await.unwrap();
        assert_eq!(report.is_ok_and(|r| r.failed == 0), !stops);
        faults.clear();
        // The next pass of the merge bot finishes it, also when no file changed.
        w.engine.run_review().await.unwrap();
        let left = traces(&w, "pay vendor invoices").await;
        let left: Vec<_> = left.iter().filter(|p| p.starts_with("store")).collect();
        assert!(left.is_empty(), "{stops}: {left:#?}");
        no_note_stays(&w).await;
        w.redeliver().await;
        w.settle().await;
        assert_nowhere(&w, "pay vendor invoices").await;
        common::state::assert_whole(&w).await;
    }
}

/// The other card waits for its owner. This time the model finds nothing in the
/// event, or a filter drops it. But when the owner says yes, somebody has to
/// check the card against what the event said.
#[tokio::test]
async fn a_held_card_keeps_its_event_at_the_second_reading() {
    for second in ["nothing", "irrelevant"] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let decider = Arc::new(Later {
            id: second,
            now: AtomicBool::new(false),
            inner: MarkerDecider::default(),
        });
        let main = SlowWriter::new(0);
        main.set("invoices", Trouble::Unsupported);
        let (w, _) = one_card_is_the_same_as_a_merged_one(Setup {
            writer: Some(writer),
            decider: Some(decider.clone()),
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        main.trouble.lock().unwrap().clear();
        let hold = w.store.list_holds().await.unwrap().remove(0);
        assert!(hold.cards[0].what.contains("invoices"));
        if second == "nothing" {
            script.overlook(&["invoices", "timeout"]);
        } else {
            decider.now.store(true, Ordering::SeqCst);
        }
        for _ in 0..3 {
            w.settle().await;
            w.redeliver().await;
        }
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        let id = hold.cards[0].id.clone();
        assert_eq!(carded(&w, KEY).await.0, [id.clone()], "{second}");
        let admin = World::admin();
        let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
        yes.await.unwrap();
        w.settle().await;
        assert_eq!(sources(&card(&w, &id).await.unwrap()), [KEY]);
        common::state::assert_whole(&w).await;
    }
}

/// A person asks for the deletion of a card. Another one approves that, and
/// nothing else.
async fn delete_card(w: &World, id: &CardId) {
    let admin = World::admin();
    let pr = w.engine.request_deletion(&admin, id, "privacy request");
    let pr = pr.await.unwrap();
    w.engine.run_review().await.unwrap();
    vote(w, &pr).await;
    w.settle().await;
    assert!(card(w, id).await.is_none());
}

/// After that the owner says no to the held text, or nobody decides in time, or
/// the owner says yes and a person closes the pull request. Or the other card
/// is deleted as well, before the owner said yes, or after that.
#[tokio::test]
async fn a_held_merge_of_two_cards_does_not_keep_the_event_of_a_deleted_one() {
    let ends = [
        "no",
        "too late",
        "yes and closed",
        "both go",
        "yes, both go",
        "off the record",
    ];
    for end in ends {
        let (w, hold, id) = a_merge_is_held().await;
        let admin = World::admin();
        delete_card(&w, &id).await;
        // The reviewers need it when the owner releases the card.
        assert!(doc(&w, "slack:t-9").await.event.is_some());
        if end == "too late" {
            for hours in [168, 2] {
                w.clock.advance(chrono::Duration::hours(hours));
                w.engine.run_upkeep().await.unwrap();
            }
        } else if end == "off the record" {
            // The event of the other card takes the held text with it.
            ask(&w, "emp-1", KEY).await.unwrap();
            approve_all(&w).await;
        } else if end != "both go" {
            let yes = end != "no";
            let done = w.engine.resolve_hold(&admin, &hold.id, yes, "checked");
            done.await.unwrap();
        }
        if end == "yes and closed" {
            assert!(doc(&w, "slack:t-9").await.event.is_some());
            let open = w.store.list_prs(true).await.unwrap().remove(0);
            w.forge.close(&open.id).await.unwrap();
            assert_eq!(w.engine.run_review().await.unwrap().rejected, [open.id]);
        }
        let both = end.ends_with("both go");
        if both {
            assert!(doc(&w, "slack:t-9").await.event.is_some());
            let other = card_of(&w, KEY).await.content.id;
            delete_card(&w, &other).await;
            assert!(w.store.list_prs(true).await.unwrap().is_empty());
        }
        assert!(w.store.list_holds().await.unwrap().is_empty());
        let left = doc(&w, "slack:t-9").await;
        assert!(left.event.is_none(), "{end}: {left:?}");
        assert!(matches!(left.outcome, SourceOutcome::Carded { .. }));
        // The other card is there, or gone with its event.
        let gone = both || end == "off the record";
        assert_eq!(doc(&w, KEY).await.event.is_none(), gone, "{end}");
        assert!(w.store.kv_list("freed").await.unwrap().is_empty());
    }
}

/// The note of a process that stopped goes too. With it, each pass of the merge
/// bot would read the main branch again.
async fn no_note_stays(w: &World) {
    w.clock.advance(chrono::Duration::minutes(11));
    w.engine.run_review().await.unwrap();
    assert_eq!(w.store.kv_list("freed").await.unwrap(), []);
}

/// The process stops right after the end of a held text, before it looks at the
/// events. From then on nothing else names them.
#[tokio::test]
async fn the_text_of_an_event_goes_also_after_a_stop() {
    for discard in [true, false] {
        let (mut w, hold, id) = a_merge_is_held().await;
        delete_card(&w, &id).await;
        let store = FlakyStore {
            inner: w.store.clone(),
            faults: Faults::default(),
        };
        let faults = store.faults.clone();
        w.restart(Arc::new(store)).await;
        let mut ended = false;
        faults.set(move |call| {
            ended |= call.starts_with("remove_hold");
            let stops = ended && call.starts_with("list_prs");
            stops.then(|| Error::external("stopped"))
        });
        let admin = World::admin();
        if discard {
            let no = w.engine.resolve_hold(&admin, &hold.id, false, "wrong");
            no.await.unwrap_err();
        } else {
            // The other card is deleted too, so nothing is left of the text.
            let other = card_of(&w, KEY).await.content.id;
            let pr = w.engine.request_deletion(&admin, &other, "wrong");
            let pr = pr.await.unwrap();
            w.engine.run_review().await.unwrap();
            vote(&w, &pr).await;
            w.engine.run_review().await.ok();
        }
        assert!(w.store.list_holds().await.unwrap().is_empty());
        assert!(doc(&w, "slack:t-9").await.event.is_some());
        faults.clear();
        w.settle().await;
        assert!(doc(&w, "slack:t-9").await.event.is_none());
        no_note_stays(&w).await;
    }
}

/// The owner releases the merged text of two cards, and both cards are there.
/// Now the older one has the event of the other one too. It loses that with the
/// event, and it keeps it when only the other card goes.
#[tokio::test]
async fn a_released_merge_is_on_record_with_the_event_of_the_other_card() {
    for end in ["off the record", "deleted"] {
        let (w, hold, id) = a_merge_is_held().await;
        let admin = World::admin();
        let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
        yes.await.unwrap();
        approve_all(&w).await;
        let kept = card_of(&w, KEY).await.content.id;
        assert_ne!(kept, id);
        let has = async || {
            let card = card(&w, &kept).await.unwrap().content;
            let mut keys: Vec<String> = card.source_keys().map(str::to_string).collect();
            keys.sort();
            keys
        };
        assert_eq!(has().await, [KEY, "slack:t-9"]);
        assert!(card(&w, &id).await.is_some());
        common::state::assert_whole(&w).await;

        if end == "deleted" {
            delete_card(&w, &id).await;
            assert_eq!(has().await, [KEY, "slack:t-9"]);
            assert!(doc(&w, "slack:t-9").await.event.is_some(), "still needed");
            common::state::assert_whole(&w).await;
            delete_card(&w, &kept).await;
            assert!(doc(&w, "slack:t-9").await.event.is_none());
        } else {
            ask(&w, "emp-1", "slack:t-9").await.unwrap();
            approve_all(&w).await;
            assert!(card(&w, &id).await.is_none());
            assert_eq!(has().await, [KEY]);
        }
        common::state::assert_whole(&w).await;
    }
}

/// emp-8 confirmed the newer one of two cards that say the same. The older one
/// gets that with the merge, also when its owner has to release the text first.
/// emp-8 can take it back, whatever became of the other card.
#[tokio::test]
async fn a_confirmation_of_a_merged_duplicate_can_be_taken_back() {
    for held in [false, true] {
        for first in ["nothing", "off the record", "taken out"] {
            let people = levels(&[("L2", "approve: [ai:main]")]);
            let main = SlowWriter::new(0);
            let setup = Setup {
                reviewers: Some(reviewers(main.clone())),
                ..Setup::default()
            };
            let w = two_equal_cards(setup.levels(&people)).await;
            let kept = card_of(&w, KEY).await.content.id;
            let id = card_of(&w, "slack:t-9").await.content.id;
            confirm(&w, &id).await;
            w.settle().await;
            if held {
                main.set("timeout", Trouble::Unsupported);
            }
            w.engine.run_upkeep().await.unwrap();
            w.settle().await;
            main.trouble.lock().unwrap().clear();
            let admin = World::admin();
            for hold in w.store.list_holds().await.unwrap() {
                assert!(held);
                let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
                yes.await.unwrap();
                w.settle().await;
            }
            let confirmed = async || {
                let card = card(&w, &kept).await.unwrap().content;
                let mark = Link::new("confirmed-by", "emp-8");
                let person = card.people.contains(&"emp-8".to_string());
                assert_eq!(card.links.contains(&mark), person);
                person
            };
            let what = format!("held: {held}, {first}");
            assert!(confirmed().await, "{what}");
            if first == "off the record" {
                ask(&w, "emp-1", "slack:t-9").await.unwrap();
                w.settle().await;
                assert!(card(&w, &id).await.is_none());
            } else if first == "taken out" {
                let node = card(&w, &id).await.unwrap().node;
                let out = |file: &mut CardsFile| drop(file.take(&id));
                edit_by_hand(&w, &node, out).await;
                w.clock.advance(chrono::Duration::hours(73));
                w.engine.run_upkeep().await.unwrap();
                w.settle().await;
            }
            assert!(confirmed().await, "{what}");
            let text = doc(&w, "harness:log-2").await.event;
            assert!(text.is_some(), "{what}: the card still has it");
            common::state::assert_whole(&w).await;

            ask(&w, "emp-8", "harness:log-2").await.unwrap();
            w.settle().await;
            assert!(!confirmed().await, "{what}");
            assert_nowhere(&w, "I was there").await;
        }
    }
}

/// emp-8 takes a confirmation back while the sweep waits that would give it to
/// another card. The people can look at the two changes in any order.
#[tokio::test]
async fn a_confirmation_that_goes_does_not_come_with_a_sweep_that_waits() {
    for removal_first in [false, true] {
        let w = two_equal_cards(people_decide()).await;
        let kept = card_of(&w, KEY).await.content.id;
        let id = card_of(&w, "slack:t-9").await.content.id;
        confirm(&w, &id).await;
        approve_all(&w).await;
        w.engine.run_upkeep().await.unwrap();
        w.engine.run_review().await.unwrap();
        let sweep = w.forge.open_prs().await.unwrap().remove(0).id;
        ask(&w, "emp-8", "harness:log-2").await.unwrap();
        if removal_first {
            for _ in 0..3 {
                for pr in w.engine.run_review().await.unwrap().waiting {
                    if pr != sweep {
                        vote(&w, &pr).await;
                    }
                }
            }
            let left = card(&w, &id).await.unwrap().content;
            assert!(!left.people.contains(&"emp-8".to_string()));
        }
        approve_all(&w).await;
        for id in [&kept, &id] {
            let card = card(&w, id).await.unwrap().content;
            assert!(!card.people.contains(&"emp-8".to_string()), "{card:?}");
            assert!(!card.links.iter().any(|l| l.kind == "confirmed-by"));
        }
        // The next sweep joins them without it.
        w.engine.run_upkeep().await.unwrap();
        approve_all(&w).await;
        assert_eq!(
            card(&w, &id).await.unwrap().pointer.superseded_by,
            Some(kept.clone())
        );
        assert_nowhere(&w, "I was there").await;
        common::state::assert_whole(&w).await;
    }
}

/// The same, but the last reviewer reads the sweep at this moment.
#[tokio::test]
async fn a_confirmation_that_goes_stops_a_sweep_that_a_model_reads() {
    let main = SlowWriter::gated_for("timeout");
    main.open_gate();
    let w = two_equal_cards(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    })
    .await;
    let id = card_of(&w, "slack:t-9").await.content.id;
    confirm(&w, &id).await;
    w.settle().await;
    w.engine.run_upkeep().await.unwrap();
    main.close_gate();
    let engine = w.engine.clone();
    let review = tokio::spawn(async move { engine.run_review().await });
    main.busy(1).await;
    ask(&w, "emp-8", "harness:log-2").await.unwrap();
    main.open_gate();
    let merged = review.await.unwrap().unwrap().merged;
    assert!(merged.is_empty(), "{merged:?}");
    w.settle().await;
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let joined = card(&w, &id).await.unwrap().pointer.superseded_by;
    let text = card(&w, &joined.unwrap()).await.unwrap().content;
    assert!(!text.people.contains(&"emp-8".to_string()));
    assert_nowhere(&w, "I was there").await;
    common::state::assert_whole(&w).await;
}

/// One sweep joins two pairs of cards. Each event leads to the card that it
/// supports, and not to the other one.
#[tokio::test]
async fn a_sweep_of_two_pairs_keeps_their_events_apart() {
    let (w, script) = blind(Setup::default()).await;
    let invoices = format!("FYI {}", INVOICES.replace("We", "we"));
    let all = [TIMEOUT, INVOICES, AGAIN, &invoices];
    for (n, text) in all.into_iter().enumerate() {
        w.say("slack", &format!("t-{n}"), "payments", text).await;
        w.settle().await;
        w.clock.advance(chrono::Duration::hours(5));
    }
    assert_eq!(w.store.card_count().await.unwrap(), 4);
    see_again(&script);
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    let mut live = common::state::all_cards(&w).await;
    live.retain(|c| c.pointer.status == CardStatus::Active);
    let mut live: Vec<_> = live.iter().map(sources).collect();
    live.sort();
    assert_eq!(
        live,
        [["slack:t-0", "slack:t-2"], ["slack:t-1", "slack:t-3"]]
    );
    common::state::assert_whole(&w).await;
}

/// The merged text of two cards waits for its owner. It has a confirmation of
/// one of them, and emp-8 takes that back before the owner says yes.
#[tokio::test]
async fn a_confirmation_that_goes_leaves_the_held_text_of_two_cards() {
    let main = SlowWriter::new(0);
    let setup = Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    };
    let w = two_equal_cards(setup.levels(&levels(&[("L2", "approve: [ai:main]")]))).await;
    let kept = card_of(&w, KEY).await.content.id;
    let id = card_of(&w, "slack:t-9").await.content.id;
    confirm(&w, &id).await;
    w.settle().await;
    main.set("timeout", Trouble::Unsupported);
    w.engine.run_upkeep().await.unwrap();
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let mark = Link::new("confirmed-by", "emp-8");
    let held = async || w.store.list_holds().await.unwrap().remove(0);
    let hold = held().await;
    assert_eq!(hold.cards[0].id, kept);
    assert!(hold.cards[0].links.contains(&mark));
    ask(&w, "emp-8", "harness:log-2").await.unwrap();
    w.settle().await;
    let hold = held().await;
    assert!(!hold.cards[0].links.contains(&mark));
    let admin = World::admin();
    let yes = w.engine.resolve_hold(&admin, &hold.id, true, "checked");
    yes.await.unwrap();
    w.settle().await;
    let text = card(&w, &kept).await.unwrap().content;
    assert!(text.source_keys().any(|k| k == "slack:t-9"));
    assert!(!text.links.contains(&mark));
    assert!(!text.people.contains(&"emp-8".to_string()));
    assert_nowhere(&w, "I was there").await;
}

/// A sweep brings no new text. So who decides about it cannot read the source of
/// a card that is hidden in the meantime.
#[tokio::test]
async fn a_sweep_does_not_open_the_source_of_a_hidden_card() {
    let w = two_equal_cards(people_decide()).await;
    let sweep = w.engine.sweep_duplicates().await.unwrap().unwrap();
    let waits = w.engine.run_review().await.unwrap().waiting;
    assert_eq!(waits, [sweep.clone()]);
    let sweep = w.store.get_pr(&sweep).await.unwrap().unwrap();
    assert!(sweep.sources.contains(&"slack:t-9".to_string()));
    let lead = lead();
    let drafts = w.engine.read_drafts(&lead, &sweep).await.unwrap();
    assert!(!drafts.is_empty());
    let read = async || w.engine.get_source(&lead, "slack:t-9", 0, None).await;
    assert_eq!(read().await.unwrap().item.content, AGAIN);
    let id = card_of(&w, "slack:t-9").await.content.id;
    let hidden = w.engine.quarantine(&World::admin(), &id, "check it").await;
    hidden.unwrap();
    let sweep = w.store.get_pr(&sweep.id).await.unwrap().unwrap();
    assert_eq!(sweep.state, PrState::Open);
    let read = read().await;
    assert!(matches!(read, Err(Error::NotFound(_))), "{read:?}");
}

/// A lead says yes to the deletion of one card. A duplicate is merged into it
/// before that. The deletion takes both cards now, and the lead did not see that.
#[tokio::test]
async fn a_yes_to_a_deletion_does_not_count_for_another_card() {
    let w = two_equal_cards(people_decide()).await;
    let kept = card_of(&w, KEY).await.content.id;
    let sweep = w.engine.sweep_duplicates().await.unwrap().unwrap();
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &kept, "privacy request");
    let gone = gone.await.unwrap();
    w.engine.run_review().await.unwrap();
    stop_merges(&w, true).await;
    for pr in [&sweep, &gone] {
        vote(&w, pr).await;
    }
    stop_merges(&w, false).await;
    w.settle().await;
    let record = async |pr: &str| w.store.get_pr(pr).await.unwrap().unwrap();
    assert_eq!(record(&sweep).await.state, PrState::Merged);
    let new = record(&gone).await.replaced_by.unwrap();
    assert_eq!(record(&new).await.state, PrState::Open);
    let why = w.forge.comments(&gone).join("\n");
    assert!(why.contains("new approvals"), "{why}");
    vote(&w, &new).await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "payment API timeout").await;
}

/// A person changes the file of a node in Git.
async fn edit_by_hand(w: &World, node: &NodeId, change: impl FnOnce(&mut CardsFile)) {
    let change = state::edit_cards(w, node, change).await;
    let pr = state::open_by_hand(w, "by-hand", vec![change]).await;
    state::merge_by_hand(w, &pr).await;
    w.settle().await;
}

/// The sweep merged two cards. A person marks the duplicate as deleted in Git,
/// takes its line out, or makes it a card of its own again. The other card has
/// its event, and nothing but the duplicate led there.
#[tokio::test]
async fn a_merged_card_keeps_the_event_when_the_duplicate_goes_by_hand() {
    for how in ["deleted", "deleted at once", "taken out", "on its own"] {
        let w = two_equal_cards(Setup::default()).await;
        let kept = card_of(&w, KEY).await.content.id;
        let dup = card_of(&w, "slack:t-9").await;
        w.engine.run_upkeep().await.unwrap();
        if how == "deleted at once" {
            // The person also merged the sweep, a moment ago.
            let sweep = w.forge.open_prs().await.unwrap().remove(0).id;
            state::merge_by_hand(&w, &sweep).await;
        } else {
            w.settle().await;
        }
        let id = dup.content.id.clone();
        edit_by_hand(&w, &dup.node, |file| {
            let now = file.get(&id).unwrap().clone();
            assert_eq!(now.superseded_by.as_ref(), Some(&kept));
            match how {
                "taken out" => drop(file.take(&id)),
                "on its own" => file.put(dup.pointer.clone()),
                _ => file.put(Pointer {
                    deleted: true,
                    ..now
                }),
            }
        })
        .await;
        assert_eq!(card(&w, &id).await.is_some(), how == "on its own");
        w.clock.advance(chrono::Duration::hours(73));
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
        assert!(doc(&w, "slack:t-9").await.event.is_some(), "{how}");
        common::state::assert_whole(&w).await;
        ask(&w, "emp-1", "slack:t-9").await.unwrap();
        w.settle().await;
        assert_eq!(sources(&card(&w, &kept).await.unwrap()), [KEY], "{how}");
        common::state::assert_whole(&w).await;
    }
}

/// emp-8 confirmed a decision and the newer one that replaced it. When the old
/// one goes, what emp-8 said about it goes too. It never was about the newer one.
#[tokio::test]
async fn the_confirmation_of_an_old_decision_goes_with_its_card() {
    for by_tool in [true, false] {
        let w = World::new().await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        w.say("slack", "t-2", "payments", NEWER).await;
        w.settle().await;
        let old = card_of(&w, KEY).await;
        let new = card_of(&w, "slack:t-2").await.content.id;
        assert_eq!(old.pointer.superseded_by.as_ref(), Some(&new));
        confirm_as(&w, "log-1", &old.content.id).await;
        confirm_as(&w, "log-2", &new).await;
        w.settle().await;
        if by_tool {
            let admin = World::admin();
            let gone = &old.content.id;
            let pr = w.engine.request_deletion(&admin, gone, "privacy request");
            pr.await.unwrap();
            w.settle().await;
        } else {
            let delete = |file: &mut CardsFile| {
                let line = file.get(&old.content.id).unwrap().clone();
                file.put(Pointer {
                    deleted: true,
                    ..line
                });
            };
            edit_by_hand(&w, &old.node, delete).await;
        }
        assert!(card(&w, &old.content.id).await.is_none());
        assert!(doc(&w, "harness:log-1").await.event.is_none(), "{by_tool}");
        assert!(doc(&w, "harness:log-2").await.event.is_some());
        common::state::assert_whole(&w).await;
    }
}

/// A person takes a card out of Git that somebody confirmed. After some days
/// its text goes, and what was said about it goes too.
#[tokio::test]
async fn the_confirmation_of_a_card_that_was_taken_out_goes_too() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let taken = card_of(&w, KEY).await;
    let id = taken.content.id;
    confirm(&w, &id).await;
    w.settle().await;
    edit_by_hand(&w, &taken.node, |file| drop(file.take(&id))).await;
    assert!(doc(&w, "harness:log-2").await.event.is_some());
    w.clock.advance(chrono::Duration::hours(73));
    w.engine.run_upkeep().await.unwrap();
    assert!(doc(&w, KEY).await.event.is_none());
    assert!(doc(&w, "harness:log-2").await.event.is_none());
    assert_nowhere(&w, "I was there").await;
}

/// The process stops somewhere in this work. The next try does the rest.
#[tokio::test]
async fn a_stop_while_the_text_of_a_taken_card_goes_leaves_nothing() {
    for good in 0.. {
        let mut w = World::new().await;
        let faults = w.with_outages().await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        let taken = card_of(&w, KEY).await;
        let id = taken.content.id;
        confirm(&w, &id).await;
        w.settle().await;
        edit_by_hand(&w, &taken.node, |file| drop(file.take(&id))).await;
        w.clock.advance(chrono::Duration::hours(73));
        // This many writes work. Then the store is away.
        let writes = Arc::new(AtomicUsize::new(0));
        let count = writes.clone();
        faults.set(move |call| {
            let work = ["replace_source", "discard_version", "kv_delete:freed"];
            let writes = work.iter().any(|w| call.starts_with(w));
            let before = count.fetch_add(usize::from(writes), Ordering::SeqCst);
            (before + usize::from(writes) > good).then(|| Error::external("connection lost"))
        });
        let _ = w.engine.run_upkeep().await;
        faults.clear();
        let all = writes.load(Ordering::SeqCst) <= good;
        w.settle().await;
        w.engine.run_upkeep().await.unwrap();
        for key in [KEY, "harness:log-2"] {
            assert!(doc(&w, key).await.event.is_none(), "{key} after {good}");
        }
        assert_nowhere(&w, "I was there").await;
        if all {
            assert!(good > 3, "{good}");
            break;
        }
    }
}

/// The owner releases the merged text of two cards. While it waits for a
/// person, one of the cards is deleted. The reviewers need the event of that
/// one, and after the merge the other card does.
#[tokio::test]
async fn a_released_merge_keeps_the_event_of_a_card_that_goes_meanwhile() {
    let (w, hold, id) = a_merge_is_held().await;
    let admin = World::admin();
    let decide = |hold: String, yes| {
        let (w, admin) = (&w, &admin);
        async move { w.engine.resolve_hold(admin, &hold, yes, "checked").await }
    };
    decide(hold.id.clone(), true).await.unwrap();
    delete_card(&w, &id).await;
    assert!(doc(&w, "slack:t-9").await.event.is_some());
    approve_all(&w).await;
    let kept = card_of(&w, KEY).await.content;
    assert!(kept.source_keys().any(|key| key == "slack:t-9"));
    assert!(doc(&w, "slack:t-9").await.event.is_some());
    common::state::assert_whole(&w).await;

    // Something else with this event ends. The card still needs it.
    let mut other = hold;
    other.id = "hold-other".into();
    other.cards[0].id = CardId::parse("dc-another-card").unwrap();
    other.cards[0].title = "Something else".into();
    w.store.put_hold(other).await.unwrap();
    decide("hold-other".into(), false).await.unwrap();
    assert!(doc(&w, "slack:t-9").await.event.is_some());

    // The card goes at last, and nothing needs the event any more.
    delete_card(&w, &kept.id).await;
    assert!(doc(&w, "slack:t-9").await.event.is_none());
    assert_nowhere(&w, "slow calls blocked").await;
}

/// Each of two held cards needs the text of their event. Two people discard
/// them at the same moment, so each one still sees the card of the other.
#[tokio::test]
async fn the_text_of_an_event_goes_when_two_held_cards_go_at_once() {
    let main = SlowWriter::new(0);
    let (mut w, first) = a_card_is_held(&main).await;
    let mut second = first.clone();
    second.id = "hold-second".into();
    second.cards[0].id = CardId::parse("dc-another-card").unwrap();
    w.store.put_hold(second.clone()).await.unwrap();
    let store = FlakyStore {
        inner: w.store.clone(),
        faults: Faults::default(),
    };
    let faults = store.faults.clone();
    w.restart(Arc::new(store)).await;
    faults.meet("remove_hold", 2);
    let admin = World::admin();
    let no = |id| w.engine.resolve_hold(&admin, id, false, "wrong");
    let (a, b) = futures::join!(no(&first.id), no(&second.id));
    a.unwrap();
    b.unwrap();
    assert!(w.store.list_holds().await.unwrap().is_empty());
    let left = doc(&w, KEY).await;
    assert!(left.event.is_none(), "{left:?}");
    assert_eq!(left.outcome, SourceOutcome::Rejected);
    assert_nowhere(&w, "slow calls blocked").await;
}

/// Two pull requests for the same node wait for a person. A reviewer said no
/// to the canary card of the second one and quoted it. So the card is held.
async fn a_quoted_card_is_held() -> (World, Vec<String>) {
    let (main, script) = ScriptedWriter::new("test/main");
    script.unverifiable.lock().unwrap().push("canary".into());
    let mut reviewers = reviewers(SlowWriter::new(0));
    reviewers.insert("main".into(), main);
    let w = World::with(Setup {
        reviewers: Some(reviewers),
        ..with_leads()
    })
    .await;
    let first = "We agreed to stop hiring in the platform teams until spring.";
    w.say("slack", "t-1", "people", first).await;
    w.say("google-meet", "rec-1", "platform", CANARY).await;
    let more = "We decided that the offices close at six on Fridays.";
    w.say("slack", "t-2", "platform", more).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    assert_eq!(prs.len(), 2);
    w.settle().await;
    let hold = w.store.list_holds().await.unwrap().remove(0);
    assert!(hold.detail.contains("canary"), "{}", hold.detail);
    (w, prs)
}

/// A reviewer can quote a few words. They stay in a comment and in the audit
/// log, and in no other place.
async fn assert_only_quoted(w: &World, word: &str) {
    let mut left = traces(w, word).await;
    left.retain(|place| !place.contains("comments") && !place.starts_with("store.audit"));
    assert!(left.is_empty(), "{left:#?}");
}

#[tokio::test]
async fn the_answers_of_the_reviewers_go_with_the_card() {
    let (w, prs) = a_quoted_card_is_held().await;
    // Nobody can take back a notice, so it has no quote from the start.
    assert_eq!(w.notices.count("hold"), 1);
    let notices = json!(*w.notices.0.lock().unwrap()).to_string();
    assert!(!notices.contains("canary"), "{notices}");
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert_only_quoted(&w, "canary").await;
    // The other card of this pull request still waits for a person.
    assert_eq!(w.engine.run_review().await.unwrap().waiting, prs);
}

#[tokio::test]
async fn the_answers_of_the_reviewers_go_with_a_rebuilt_pull_request() {
    let (w, prs) = a_quoted_card_is_held().await;
    for pr in &prs {
        vote(&w, pr).await;
    }
    let rebuilt = w.engine.run_review().await.unwrap().rebuilt;
    assert_eq!(rebuilt.len(), 1);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert_only_quoted(&w, "canary").await;
}

#[tokio::test]
async fn a_vote_that_waits_does_not_bring_a_quote_back() {
    let (w, prs) = a_quoted_card_is_held().await;
    // The merge bot counts it in its next pass.
    let yes = "Yes, and the canary is right too.";
    let voted = w.engine.approve_change(&lead(), &prs[1], true, yes).await;
    voted.unwrap();
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert_only_quoted(&w, "canary").await;
    let record = w.store.get_pr(&prs[1]).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Merged);
}

#[tokio::test]
async fn the_record_of_a_pull_request_does_not_quote_the_text() {
    let w = World::new().await;
    let text = "We decided to never let the Northwind vendor review invoices.";
    w.say("google-meet", "rec-1", "payments", text).await;
    w.settle().await;
    let (_, pr) = carded(&w, KEY).await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    // Every reader can see this record.
    let record = w.engine.get_change(&reader(), &pr.unwrap()).await.unwrap();
    let record = json!(record).to_string();
    assert!(!record.contains("Northwind"), "{record}");
}

#[tokio::test]
async fn the_record_of_a_pull_request_does_not_tell_who_sent_the_event() {
    let w = World::new().await;
    for (key, merged) in [("harness:n-1", true), ("harness:n-2", false)] {
        stop_merges(&w, !merged).await;
        let event = of(&w, key, &["emp-1"], TIMEOUT);
        let sent = w.engine.submit(&Actor::member("emp-44"), event).await;
        sent.unwrap();
        w.settle().await;
        let pr = carded(&w, key).await.1.unwrap();
        let author = || async { w.store.get_pr(&pr).await.unwrap().unwrap().author };
        assert_eq!(author().await.as_deref(), Some("emp-44"));
        ask(&w, "emp-1", key).await.unwrap();
        w.settle().await;
        assert_eq!(author().await, None);
    }
}

#[tokio::test]
async fn an_admin_can_take_an_event_off_the_record_after_it_was_refused() {
    let w = World::new().await;
    stop_merges(&w, true).await;
    let event = of(&w, "harness:n-1", &["emp-1"], TIMEOUT);
    let sent = w.engine.submit(&Actor::member("emp-44"), event).await;
    sent.unwrap();
    w.settle().await;
    let pr = carded(&w, "harness:n-1").await.1.unwrap();
    w.forge.close(&pr).await.unwrap();
    w.settle().await;
    // Its people are forgotten with its text.
    let answer = ask(&w, "emp-1", "harness:n-1").await.unwrap();
    assert!(answer.starts_with("no event"), "{answer}");
    let author = || async { w.store.get_pr(&pr).await.unwrap().unwrap().author };
    assert_eq!(author().await.as_deref(), Some("emp-44"));
    let admin = World::admin();
    let gone = w.engine.off_the_record(&admin, "harness", "n-1").await;
    gone.unwrap();
    w.settle().await;
    assert_eq!(author().await, None);
}

#[tokio::test]
async fn a_pull_request_that_does_not_fit_any_more_does_not_tell_it_either() {
    let w = World::with(with_leads()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    vote(&w, &carded(&w, "slack:t-1").await.1.unwrap()).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    stop_merges(&w, true).await;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &id, "wrong");
    gone.await.unwrap();
    // The same decision, for a card that is gone when this is merged.
    let event = of(&w, "harness:n-1", &["emp-1"], AGAIN);
    let sent = w.engine.submit(&Actor::member("emp-44"), event).await;
    sent.unwrap();
    w.engine.run_pipeline().await.unwrap();
    let first = carded(&w, "harness:n-1").await.1.unwrap();
    // Who votes can quote the text.
    let quote = "Yes, the Northwind vendor needs it.";
    let voted = w.engine.approve_change(&lead(), &first, true, quote).await;
    voted.unwrap();
    stop_merges(&w, false).await;
    w.settle().await;
    assert_ne!(carded(&w, "harness:n-1").await.1, Some(first));
    ask(&w, "emp-1", "harness:n-1").await.unwrap();
    w.settle().await;
    for record in w.store.list_prs(false).await.unwrap() {
        let record = json!(record).to_string();
        assert!(!record.contains("emp-44"), "{record}");
        assert!(!record.contains("Northwind"), "{record}");
    }
}

#[tokio::test]
async fn a_held_card_does_not_quote_the_other_cards_of_its_change() {
    let (strict, script) = ScriptedWriter::new("test/strict");
    let names = ["main", "judge", "judge-2"];
    let reviewers = names.map(|n| (n.to_string(), strict.clone() as Arc<dyn Writer>));
    let w = World::with(Setup {
        reviewers: Some(reviewers.into()),
        ..Default::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    // The reviewers refuse the change because of the first card, and quote it.
    script.bad_changes.lock().unwrap().push("15s".into());
    w.say("google-meet", "rec-1", "payments", NEWER).await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.settle().await;
    assert_eq!(w.store.list_holds().await.unwrap().len(), 2);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    assert_only_quoted(&w, "15s").await;
}

/// Somebody who has the hash of a short text can guess the text.
#[tokio::test]
async fn the_hash_of_a_text_goes_with_the_text() {
    let w = World::new().await;
    let merger = "We decided to talk about the merger in spring.";
    let events = [(KEY, TIMEOUT), ("slack:t-1", CANARY), ("slack:t-2", merger)];
    let events = events.map(|(key, text)| of(&w, key, &["emp-1"], text));
    for event in &events {
        w.send(event.clone()).await;
    }
    w.settle().await;
    assert!(!traces(&w, &events[0].content_hash()).await.is_empty());
    ask(&w, "emp-1", KEY).await.unwrap();
    let (admin, card) = (World::admin(), card_of(&w, "slack:t-1").await.content.id);
    let gone = w.engine.request_deletion(&admin, &card, "wrong");
    gone.await.unwrap();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let gone = w.engine.resolve_hold(&admin, &hold.id, false, "private");
    gone.await.unwrap();
    w.settle().await;
    for event in events {
        assert_nowhere(&w, &event.content_hash()).await;
    }
}

#[tokio::test]
async fn it_is_on_record_who_saw_a_held_text() {
    let w = World::new().await;
    let merger = "We decided to talk about the merger in spring.";
    w.say("slack", "t-1", "payments", merger).await;
    w.settle().await;
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let owner = Actor::member("emp-5").with_groups(["payments"]);
    for (who, sees) in [(reader(), 0), (owner, 1)] {
        let queue = w.engine.review_queue(&who).await.unwrap();
        assert_eq!(queue.holds.len(), sees);
    }
    let seen = AuditQuery {
        action: Some("read.holds".into()),
        ..Default::default()
    };
    let seen = w.store.audit_query(&seen).await.unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].actor, "emp-5");
    assert_eq!(seen[0].detail, json!({ "holds": [hold.id] }));
}

/// A tree where one leaf that is not fixed gets all cards of these tests.
async fn small_tree() -> (World, [NodeId; 2]) {
    small_tree_with(Setup::default()).await
}

async fn small_tree_with(setup: Setup) -> (World, [NodeId; 2]) {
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
        ..setup
    })
    .await;
    let ids = ["eng-apis-live", "eng-apis"].map(|id| NodeId::parse(id).unwrap());
    (w, ids)
}

/// Something changed below these nodes, so upkeep writes their summaries.
async fn write_summaries(w: &World, nodes: &[NodeId]) {
    for _ in nodes {
        for id in nodes {
            let count = json!(9);
            w.store.kv_put("dirty", id.as_str(), count).await.unwrap();
        }
        w.engine.run_upkeep().await.unwrap();
        approve_all(w).await;
    }
}

/// Upkeep after a deletion.
async fn renew(w: &World) {
    for _ in 0..2 {
        w.engine.run_upkeep().await.unwrap();
        w.settle().await;
    }
}

fn summaries(w: &World, nodes: &[NodeId]) -> Vec<String> {
    let tree = &w.engine.loaded().tree;
    let all = nodes.iter().filter_map(|id| tree.get(id));
    all.map(|n| format!("{}: {}", n.title, n.summary)).collect()
}

#[tokio::test]
async fn the_summary_of_an_empty_node_does_not_tell_about_the_last_card() {
    let (w, nodes) = small_tree().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    write_summaries(&w, &nodes).await;
    assert!(summaries(&w, &nodes)[0].contains("canary"));
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    renew(&w).await;
    assert_eq!(
        summaries(&w, &nodes),
        ["eng-apis-live: ", "eng-apis: "],
        "nothing is left to tell about"
    );
    // The next card finds the node, and the node gets a name again.
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    assert_eq!(card_of(&w, "slack:t-1").await.node, nodes[0]);
    renew(&w).await;
    let after = summaries(&w, &nodes);
    assert!(after.iter().all(|s| s.contains("timeout")), "{after:?}");
}

/// A name can have the words of a card that goes later. Upkeep changes the
/// name then, but nobody writes the old descriptions again.
#[tokio::test]
async fn a_description_does_not_have_the_name_that_a_model_gave_to_a_node() {
    let (w, nodes) = small_tree().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    write_summaries(&w, &nodes).await;
    assert!(summaries(&w, &nodes)[0].contains("canary"));
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let pr = carded(&w, "slack:t-1").await.1.unwrap();
    let text = w.forge.body(&pr).unwrap();
    let place = "in `Engineering / eng-apis / eng-apis-live`";
    assert!(text.contains(place), "{text}");
}

/// A leaf with two cards, and its summary tells about both.
async fn a_summary_about_two_cards() -> (World, [NodeId; 2]) {
    let (w, nodes) = small_tree().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    write_summaries(&w, &nodes).await;
    assert!(summaries(&w, &nodes).iter().all(|s| s.contains("canary")));
    (w, nodes)
}

/// The same, and then one of the cards goes.
async fn a_summary_has_to_change() -> (World, [NodeId; 2]) {
    let (w, nodes) = a_summary_about_two_cards().await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    (w, nodes)
}

fn assert_no_canary(w: &World, nodes: &[NodeId]) {
    let after = summaries(w, nodes);
    assert!(after.iter().all(|s| !s.contains("canary")), "{after:?}");
}

/// A person marks a card as deleted in Git, or takes its line out. The summaries
/// change, as after a deletion with the tool. That is also so when the process
/// stops right after it took this in, and when upkeep looks at the cards a moment
/// before. Its text then tells about a card that is gone, or it is the text that
/// is there already.
#[tokio::test]
async fn the_summaries_change_when_a_card_goes_by_hand() {
    for taken_out in [false, true] {
        for when in ["calm", "a stop", "a new text", "the same text"] {
            let (mut w, nodes) = a_summary_about_two_cards().await;
            if when == "the same text" {
                for id in &nodes {
                    let must = json!(u32::MAX);
                    w.store.kv_put("dirty", id.as_str(), must).await.unwrap();
                }
                renew(&w).await;
                assert!(summaries(&w, &nodes)[0].contains("canary"));
            }
            let faults = w.with_outages().await;
            let id = card_of(&w, KEY).await.content.id;
            let mut call = format!("remove_card {id:?}");
            let change = state::edit_cards(&w, &nodes[0], |file| {
                let mut line = file.take(&id).unwrap();
                if !taken_out {
                    line.deleted = true;
                    call = format!("apply_pointer {:?} {line:?}", nodes[0]);
                    file.put(line);
                }
            })
            .await;
            let pr = state::open_by_hand(&w, "by-hand", vec![change]).await;
            let merge = state::merge_by_hand(&w, &pr);
            match when {
                "a stop" => {
                    merge.await;
                    let mut gone = false;
                    faults.set(move |now| {
                        let stops = gone;
                        gone |= now.starts_with(&call);
                        stops.then(|| Error::external("stopped"))
                    });
                    w.engine.run_review().await.unwrap_err();
                    faults.clear();
                }
                "calm" => merge.await,
                _ => {
                    let looks = faults.stop_at("kv_list \"dirty\"");
                    let engine = w.engine.clone();
                    let upkeep = tokio::spawn(async move { engine.run_upkeep().await });
                    looks.came().await;
                    merge.await;
                    let goes = faults.stop_at(call);
                    let engine = w.engine.clone();
                    let sync = tokio::spawn(async move { engine.run_review().await });
                    goes.came().await;
                    let reads = faults.stop_at(format!("cards_in_node {:?}", nodes[0]));
                    looks.go();
                    reads.came().await;
                    // Upkeep goes first, and still reads the old card.
                    reads.go();
                    goes.go();
                    let done = upkeep.await.unwrap();
                    assert_eq!(done.is_ok(), when == "the same text", "{done:?}");
                    sync.await.unwrap().unwrap();
                }
            }
            w.settle().await;
            assert!(card(&w, &id).await.is_none());
            renew(&w).await;
            assert_no_canary(&w, &nodes);
        }
    }
}

/// A person takes a whole node out of Git, or deletes a card and moves its node
/// in one change. The summary of the node that was above it told about the card.
#[tokio::test]
async fn the_summary_above_changes_when_a_node_goes_by_hand() {
    for moved in [false, true] {
        let (w, [leaf, above]) = a_summary_about_two_cards().await;
        let id = card_of(&w, KEY).await.content.id;
        let top = NodeId::parse("engineering").unwrap();
        // Another child, so that the node above stays.
        let other = node("eng-apis-old", Some(above.as_str()), "Old", "Old APIs.");
        let other = FileChange {
            path: node_file(&top, &other.id),
            content: Some(node_bytes(&other)),
        };
        let mut change = if moved {
            let mut node = w.engine.loaded().tree.get(&leaf).unwrap().clone();
            node.parent = Some(top.clone());
            let node = FileChange {
                path: node_file(&top, &leaf),
                content: Some(node_bytes(&node)),
            };
            let cards = state::edit_cards(&w, &leaf, |file| {
                let mut line = file.take(&id).unwrap();
                line.deleted = true;
                file.put(line);
            });
            vec![node, cards.await]
        } else {
            let gone = [node_file(&top, &leaf), cards_file(&top, &leaf)];
            let gone = gone.map(|path| FileChange {
                path,
                content: None,
            });
            Vec::from(gone)
        };
        change.push(other);
        let pr = state::open_by_hand(&w, "by-hand", change).await;
        state::merge_by_hand(&w, &pr).await;
        w.settle().await;
        assert_eq!(w.engine.loaded().tree.get(&leaf).is_some(), moved);
        assert!(card(&w, &id).await.is_none());
        let above = [above];
        assert!(summaries(&w, &above)[0].contains("canary"), "not at once");
        renew(&w).await;
        assert_eq!(summaries(&w, &above).len(), 1);
        assert_no_canary(&w, &above);
    }
}

#[tokio::test]
async fn a_new_summary_is_not_forgotten_when_the_forge_is_away() {
    let (w, nodes) = a_summary_has_to_change().await;
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    w.engine.run_upkeep().await.unwrap_err();
    renew(&w).await;
    assert_no_canary(&w, &nodes);
}

#[tokio::test]
async fn a_new_summary_is_not_forgotten_when_its_pull_request_is_closed() {
    let (w, nodes) = a_summary_has_to_change().await;
    let pr = w.engine.run_upkeep().await.unwrap().prs.remove(0);
    w.forge.close(&pr).await.unwrap();
    w.settle().await;
    renew(&w).await;
    assert!(summaries(&w, &nodes)[0].contains("canary"), "not at once");
    w.clock.advance(chrono::Duration::hours(24));
    renew(&w).await;
    assert_no_canary(&w, &nodes);
}

/// The pull request that takes the words of a deleted card out of a summary
/// changes text with these words. Its description and its record do not keep
/// them, and no description shows what a model wrote about a node.
#[tokio::test]
async fn a_new_summary_does_not_bring_the_old_one_back() {
    let (w, nodes) = small_tree_with(people_decide()).await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    write_summaries(&w, &nodes).await;
    assert!(summaries(&w, &nodes)[0].contains("canary"));
    ask(&w, "emp-1", KEY).await.unwrap();
    approve_all(&w).await;

    let pr = w.engine.run_upkeep().await.unwrap().prs.remove(0);
    w.engine.run_review().await.unwrap();
    let body = w.forge.body(&pr).unwrap();
    assert!(
        body.contains("- title: (the old text, see the file)"),
        "{body}"
    );
    assert!(
        body.contains("+ summary: (a new text, see the file)"),
        "{body}"
    );
    assert!(
        !body.contains("canary") && !body.contains("timeout"),
        "{body}"
    );
    let why = "canary goes, that is right";
    let vote = w.engine.approve_change(&lead(), &pr, true, why).await;
    vote.unwrap();
    w.settle().await;
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Merged);
    assert!(!json!(record.reviews).to_string().contains("canary"));
    let merge = &w.audited("merge").await[0];
    assert_eq!(merge.target, pr);
    assert!(merge.detail.to_string().contains(why), "that is on record");
}

// What an owner says about a held item counts, also when a pass stops half way.

/// The held items, as their owners see them.
async fn held(w: &World) -> Vec<Hold> {
    w.store.list_holds().await.unwrap()
}

/// An admin decides about this item.
async fn decides(w: &World, hold: &Hold, yes: bool) -> Result<String> {
    let admin = World::admin();
    w.engine
        .resolve_hold(&admin, &hold.id, yes, "checked")
        .await
}

/// Everybody works until nothing is open. A pass that only takes a card out moves
/// nothing, and the one after it closes the empty pull request.
async fn all_end(w: &World) {
    for _ in 0..2 {
        w.settle().await;
    }
    let open = w.store.list_prs(true).await.unwrap();
    assert!(open.is_empty(), "{open:#?}");
}

/// The merge bot gives a card to its owner, and the forge does not let it out of
/// the pull request. A person merges that by hand. After this the owner says no.
/// The merge came first, so the card stays, and the owner hears it: from the
/// answer, or with a notice when the merge bot did not see the merge yet. The same
/// for a release that the owner did not hear of.
#[tokio::test]
async fn an_owner_hears_that_the_no_came_after_the_merge() {
    for (release, seen) in [(false, true), (false, false), (true, false)] {
        let (w, hold, pr) = if release {
            let (w, hold) = a_card_is_held(&SlowWriter::new(0)).await;
            let pr = released(&w, &hold).await;
            // The process stopped before the held item went.
            w.store.put_hold(hold.clone()).await.unwrap();
            (w, hold, pr)
        } else {
            let w = World::new().await;
            let both = format!("{TIMEOUT} {INVOICES}");
            w.say("google-meet", "rec-1", "payments", &both).await;
            let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
            // Nobody has anything against the other card.
            let id = carded(&w, KEY).await.0.remove(0);
            let who = Actor::member("emp-1");
            assert!(w.engine.flag_card(&who, &id, "wrong").await.unwrap());
            w.flaky_forge.fail_commits.store(1, Ordering::SeqCst);
            assert_eq!(w.engine.run_review().await.unwrap().waiting, [pr.clone()]);
            let hold = held(&w).await.remove(0);
            (w, hold, pr)
        };
        let id = hold.cards[0].id.clone();
        merge_by_hand(&w, &w.forge.get_pr(&pr).await.unwrap()).await;
        if seen {
            assert_eq!(w.engine.run_review().await.unwrap().merged, [pr.clone()]);
        }
        let said = decides(&w, &hold, false).await.unwrap();
        let knows = said.starts_with("discarded; but the main branch has dc-");
        assert_eq!(knows, seen, "{said}");
        w.settle().await;
        let notices = w.notices.0.lock().unwrap().clone();
        let late: Vec<_> = notices
            .iter()
            .filter(|n| n.kind == "discard_too_late")
            .map(|n| (n.to.as_str(), n.detail.clone()))
            .collect();
        let detail = json!({ "hold": hold.id, "card": id });
        let expected = [("payments", detail)];
        assert_eq!(late, expected[usize::from(seen)..]);
        let stays = card(&w, &id).await.unwrap().pointer;
        assert_eq!(stays.status, CardStatus::Active);
        common::state::assert_whole(&w).await;
    }
}

/// The notices that a refused card is merged.
fn too_late(w: &World) -> Vec<Notice> {
    let notices = w.notices.0.lock().unwrap();
    let late = notices.iter().filter(|n| n.kind == "discard_too_late");
    late.cloned().collect()
}

/// A card waits for its owner because its event was late. Then the event comes,
/// and a new pull request brings the same card. The owner does not know that and
/// says no, right after a person merged this one by hand.
#[tokio::test]
async fn an_owner_hears_of_the_merge_whoever_brought_the_card() {
    for was_held in [false, true] {
        let (mut w, decider) = late_world(Setup::default()).await;
        let faults = w.with_outages().await;
        waits_on_the_queue(&w, &decider, was_held, TIMEOUT).await;
        let hold = held_before_its_record(&w).await.remove(0);
        lose_the_record(&faults);
        w.redeliver().await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
        faults.clear();
        let pr = w.forge.open_prs().await.unwrap().remove(0);
        merge_by_hand(&w, &pr).await;
        assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
        assert_eq!(too_late(&w), []);
        comes_again(&w).await;
        all_end(&w).await;

        let id = &hold.cards[0].id;
        assert!(card(&w, id).await.is_some());
        let late = too_late(&w);
        assert_eq!(late.len(), 1, "{late:#?}");
        assert_eq!(late[0].to, "payments");
        assert_eq!(late[0].detail, json!({ "hold": hold.id, "card": id }));
        assert_eq!(names(&w, KEY).await, ("carded", vec![id.clone()]));
        assert!(held(&w).await.is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The owner refuses only the new source of an older card, and a person merges
/// this change by hand. The card is right. So the notice also tells how the
/// source goes without the card. Other sources that the card gets do not matter.
#[tokio::test]
async fn an_owner_hears_that_a_refused_source_is_merged() {
    for by_hand in [true, false] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, KEY).await.content.id;
        main.set("timeout", Trouble::Unsupported);
        w.say("slack", "t-9", "payments", AGAIN).await;
        let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        w.flaky_forge.fail_commits.store(1, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        main.trouble.lock().unwrap().clear();
        let hold = held(&w).await.remove(0);
        assert_eq!(hold.cards[0].id, id);
        if by_hand {
            merge_by_hand(&w, &w.forge.get_pr(&pr).await.unwrap()).await;
        }
        // The main branch has the card, but not with this source.
        assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
        all_end(&w).await;
        w.clock.advance(chrono::Duration::hours(1));
        w.say("slack", "t-10", "payments", AGAIN).await;
        all_end(&w).await;

        let late = too_late(&w);
        assert_eq!(late.len(), usize::from(by_hand), "{late:#?}");
        let mut expected = vec![KEY, "slack:t-10"];
        if by_hand {
            expected.push("slack:t-9");
            assert_eq!(late[0].detail["card"], json!(id));
            for told in [
                "`request_deletion`",
                "One of the people of an event or an admin",
                "`off_the_record`",
            ] {
                assert!(late[0].title.contains(told), "{}", late[0].title);
            }
            // The owner is not one of the people of the new event.
            let owner = Actor::member("emp-7").with_groups(["payments"]);
            let no = w.engine.off_the_record(&owner, "slack", "t-9").await;
            assert!(matches!(no, Err(Error::Denied(_))), "{no:?}");
        }
        let there = card(&w, &id).await.unwrap();
        let mut has = sources(&there);
        has.sort_unstable();
        assert_eq!(has, expected);
        assert!(held(&w).await.is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// Two events back one merged card in two changes, and its owner gets both. Each of
/// their answers counts for its own source: a person merges the first change by hand,
/// and the owner hears that their no to it came too late.
#[tokio::test]
async fn an_owner_decides_about_each_new_source_of_a_card() {
    for second in [false, true] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, KEY).await.content.id;
        main.set("timeout", Trouble::Unsupported);
        let mut changes = Vec::new();
        for (event, words) in [("t-9", AGAIN), ("t-10", TIMEOUT)] {
            w.say("slack", event, "payments", words).await;
            changes.push(w.engine.run_pipeline().await.unwrap().prs.remove(0));
        }
        w.flaky_forge.fail_commits.store(2, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        main.trouble.lock().unwrap().clear();
        let holds = held(&w).await;
        assert_eq!(holds.len(), 2);
        let about = |event: &str| {
            let has_it = |h: &&Hold| h.cards[0].source_keys().any(|key| key == event);
            holds.iter().find(has_it).unwrap()
        };
        let (first, other) = (about("slack:t-9"), about("slack:t-10"));
        assert_eq!(decides(&w, first, false).await.unwrap(), "discarded");
        decides(&w, other, second).await.unwrap();
        merge_by_hand(&w, &w.forge.get_pr(&changes[0]).await.unwrap()).await;
        all_end(&w).await;

        let late = too_late(&w);
        assert_eq!(late.len(), 1, "{late:#?}");
        assert_eq!(late[0].detail, json!({ "hold": first.id, "card": id }));
        let there = card(&w, &id).await.unwrap();
        let mut expected = vec![KEY, "slack:t-9"];
        expected.splice(1..1, second.then_some("slack:t-10"));
        assert_eq!(sources(&there), expected);
        assert!(held(&w).await.is_empty());
        // The no to the other one still waits for a merge by hand.
        let notes = w.store.kv_list("refused").await.unwrap();
        let notes: Vec<String> = notes.into_iter().map(|(key, _)| key).collect();
        let waits = (!second).then(|| format!("{id}\n{}", other.id));
        assert_eq!(notes, Vec::from_iter(waits));
        common::state::assert_whole(&w).await;
    }
}

/// The same card can wait in two items. The owner says no to one of them, and yes to
/// the other one after that. So it is merged because they want it.
#[tokio::test]
async fn a_yes_takes_an_earlier_no_to_the_same_card_back() {
    let (w, hold) = a_card_is_held(&SlowWriter::new(0)).await;
    let id = hold.cards[0].id.clone();
    let again = Hold {
        id: "hold-again".into(),
        ..hold.clone()
    };
    w.store.put_hold(again.clone()).await.unwrap();
    decides(&w, &hold, false).await.unwrap();
    assert_eq!(w.store.kv_list("refused").await.unwrap().len(), 1);
    decides(&w, &again, true).await.unwrap();
    approve_all(&w).await;
    assert!(card(&w, &id).await.is_some());
    assert_eq!(too_late(&w), []);
    assert!(w.store.kv_list("refused").await.unwrap().is_empty());
}

/// Two events of a batch say the same, and one of them says something else too.
/// The answer to the opening of the pull request got lost, so none of them is on
/// record. Then somebody takes the first event off the record, and the card that
/// both gave leaves the pull request, with its text or when that is gone already.
/// What the other event said about it still counts, whatever becomes of this pull
/// request.
#[tokio::test]
async fn an_event_gives_its_own_card_also_when_it_was_not_on_record() {
    let ends = [
        ("merged", false),
        ("merged", true),
        ("merged by hand", false),
        ("closed", false),
    ];
    for ((then, no_text), was_held) in in_both_ways(ends) {
        let (w, decider) = late_world(Setup::default()).await;
        // The first event is the older one, also when the second one waits for its
        // owner first.
        let first = w.event("slack", "t-1", "payments", TIMEOUT);
        w.clock.advance(chrono::Duration::minutes(1));
        let both = format!("{AGAIN} {INVOICES}");
        waits_on_the_queue(&w, &decider, was_held, &both).await;
        w.send(first).await;
        let pr = open_and_lose_the_answer(&w).await;
        if no_text {
            // Nobody knows yet that the forge has it. So the text goes at once.
            let notes = w.store.kv_list("opening").await.unwrap();
            let (name, note) = notes.into_iter().next().unwrap();
            w.store.kv_delete("opening", &name).await.unwrap();
            let admin = World::admin();
            let asked = w.engine.off_the_record(&admin, "slack", "t-1").await;
            asked.unwrap();
            w.store.kv_put("opening", &name, note).await.unwrap();
            // Only the other card still has its text.
            let tomorrow = w.clock.now() + chrono::Duration::days(1);
            assert_eq!(w.store.staged_before(tomorrow).await.unwrap().len(), 1);
        }
        // The second pass takes the pull request, and waits for its events.
        assert_eq!(w.engine.run_review().await.unwrap().waiting, [""; 0]);
        assert_eq!(
            w.engine.run_review().await.unwrap().waiting,
            [pr.id.clone()]
        );
        if !no_text {
            let mut first = w.store.get_pr(&pr.id).await.unwrap().unwrap();
            first.sources.sort();
            assert_eq!(first.sources, [KEY, "slack:t-1"]);
            assert_eq!(first.ops.len(), 2);
        }
        ask(&w, "emp-1", "slack:t-1").await.unwrap();
        w.engine.run_review().await.unwrap();
        let left = w.store.get_pr(&pr.id).await.unwrap().unwrap();
        assert_eq!(left.sources, [KEY]);
        assert_eq!(left.ops.len(), 1);
        assert!(!on_record(&w, KEY).await);
        let notes = w.store.kv_list("again").await.unwrap();
        let notes: Vec<&str> = notes.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(notes, [KEY]);
        if then == "merged by hand" {
            merge_by_hand(&w, &w.forge.get_pr(&pr.id).await.unwrap()).await;
        } else if then == "closed" {
            w.forge.close(&pr.id).await.unwrap();
            for _ in 0..4 {
                w.engine.run_review().await.unwrap();
                w.clock.advance(chrono::Duration::hours(1));
            }
        }
        // The note stays until the event is on record.
        assert_eq!(w.store.kv_list("again").await.unwrap().len(), 1);
        comes_again(&w).await;
        all_end(&w).await;

        let texts = common::state::all_cards(&w).await;
        let mut texts: Vec<&str> = texts.iter().map(|c| c.content.what.as_str()).collect();
        texts.sort_unstable();
        // A person said no to what was left of the first pull request.
        let invoices = (then != "closed").then_some(INVOICES);
        let expected: Vec<&str> = [AGAIN].into_iter().chain(invoices).collect();
        assert_eq!(texts, expected, "{then}");
        let (cards, _) = carded(&w, KEY).await;
        assert_eq!(cards.len(), expected.len(), "{then}: {cards:?}");
        assert_nowhere(&w, "slow calls blocked").await;
        assert!(w.store.kv_list("again").await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The same when the card that goes was all that the second event gave. Then the
/// pull request with the card of a third event does not wait for the second one,
/// and that one does not wait for the pull request.
#[tokio::test]
async fn an_event_that_loses_its_only_card_is_read_at_once() {
    for was_held in [false, true] {
        let (w, decider) = late_world(Setup::default()).await;
        let first = w.event("slack", "t-1", "payments", TIMEOUT);
        w.clock.advance(chrono::Duration::minutes(1));
        waits_on_the_queue(&w, &decider, was_held, AGAIN).await;
        w.send(first).await;
        w.say("slack", "t-2", "payments", INVOICES).await;
        let pr = open_and_lose_the_answer(&w).await;
        for _ in 0..2 {
            w.engine.run_review().await.unwrap();
        }
        ask(&w, "emp-1", "slack:t-1").await.unwrap();
        w.engine.run_review().await.unwrap();
        let left = w.store.get_pr(&pr.id).await.unwrap().unwrap();
        assert_eq!(left.sources, ["slack:t-2"]);
        // The third event lost nothing. So nobody reads it a second time.
        let notes = w.store.kv_list("again").await.unwrap();
        let notes: Vec<&str> = notes.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(notes, [KEY]);
        let before = w.clock.now();
        comes_again(&w).await;
        all_end(&w).await;
        assert_eq!(w.clock.now(), before);
        assert_eq!(sources(&card_of(&w, KEY).await), [KEY]);
        assert_eq!(sources(&card_of(&w, "slack:t-2").await), ["slack:t-2"]);
        assert_eq!(w.store.card_count().await.unwrap(), 2);
        assert_nowhere(&w, "slow calls blocked").await;
        assert!(w.store.kv_list("again").await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// A filter holds a late event, and its record does not get through. Before the
/// next try something ends that had the event: its pull request, or the item with
/// the card that it shared. The owner sees one item with this event, not two.
#[tokio::test]
async fn a_late_event_that_is_held_in_two_tries_is_one_item() {
    for card_waits in [false, true] {
        let decider = later("insider");
        let mut w = World::with(Setup {
            decider: Some(decider.clone()),
            ..Setup::default()
        })
        .await;
        let faults = w.with_outages().await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.clock.advance(chrono::Duration::minutes(1));
        let late = w.event("google-meet", "rec-1", "payments", AGAIN);
        w.send(late.clone()).await;
        w.say("slack", "t-2", "payments", INVOICES).await;
        let pr = open_and_lose_the_answer(&w).await;
        let off = async || {
            ask(&w, "emp-1", "slack:t-1").await.unwrap();
            w.engine.run_review().await.unwrap();
        };
        if card_waits {
            held_without_its_event(&w).await;
            w.engine.run_review().await.unwrap();
        } else {
            w.engine.run_review().await.unwrap();
            off().await;
        }
        let tries = async || {
            // The filter would hold the others too. In an open pull request they
            // only get their records.
            if card_waits {
                deliver_again(&w, &late).await;
            } else {
                w.redeliver().await;
            }
            decider.now.store(true, Ordering::SeqCst);
            w.engine.run_pipeline().await.unwrap();
            decider.now.store(false, Ordering::SeqCst);
        };
        lose_the_record(&faults);
        tries().await;
        assert!(w.store.get_source(KEY).await.unwrap().is_none());
        let first = event_hold(&w).await;
        faults.clear();
        if card_waits {
            off().await;
        } else {
            for _ in 0..2 {
                w.engine.run_review().await.unwrap();
            }
            let ended = w.store.get_pr(&pr.id).await.unwrap().unwrap();
            assert_eq!(ended.state, PrState::Merged, "{ended:#?}");
        }
        tries().await;
        assert_eq!(event_hold(&w).await.id, first.id, "{card_waits}");
        assert_eq!(names(&w, KEY).await, ("held", vec![]), "{card_waits}");

        // A no is enough for all of its text.
        let said = decides(&w, &first, false).await.unwrap();
        assert_eq!(said, "discarded", "{card_waits}");
        assert_nowhere(&w, "FYI we agreed").await;
        assert_nowhere(&w, "slow calls blocked").await;
    }
}

/// Leads decide about every new card, and no model reads it. So no card goes to
/// its owner because its event is missing.
fn only_people() -> Setup {
    Setup::default().levels(&levels(&[("L0", "approve: [human:leads]")]))
}

/// Two events say the same, and the second one says something else too. The answer
/// to the opening of their pull request got lost, and the merge bot did not wait
/// any more for the two. Gives this pull request.
async fn went_on_without_its_events(w: &World, was_held: Option<&Later>) -> String {
    let first = w.event("slack", "t-1", "payments", TIMEOUT);
    w.clock.advance(chrono::Duration::minutes(1));
    let both = format!("{AGAIN} {INVOICES}");
    w.say("google-meet", "rec-1", "payments", &both).await;
    if let Some(decider) = was_held {
        held_and_released(w, decider).await;
    }
    w.send(first).await;
    let pr = open_and_lose_the_answer(w).await.id;
    goes_on_without(w, &pr).await;
    pr
}

async fn goes_on_without(w: &World, pr: &str) {
    for _ in 0..4 {
        w.engine.run_review().await.unwrap();
        w.clock.advance(chrono::Duration::hours(1));
    }
    let record = w.store.get_pr(pr).await.unwrap().unwrap();
    assert!(record.flags.contains("incomplete"), "{record:#?}");
}

/// The texts of all cards on the main branch.
async fn texts(w: &World) -> Vec<String> {
    let cards = common::state::all_cards(w).await.into_iter();
    let mut texts: Vec<String> = cards.map(|c| c.content.what).collect();
    texts.sort_unstable();
    texts
}

/// The same when the merge bot did not wait any more for the second event, and
/// its pull request is built again. People decide here, so no card goes to its
/// owner because its event is missing. But a person can say that the first card
/// is wrong. Then this one leaves the held item, and not the pull request.
#[tokio::test]
async fn an_event_gives_its_own_card_also_when_it_comes_very_late() {
    let cases = [(false, false), (true, false), (false, true)];
    for ((reported, lost), was_held) in in_both_ways(cases) {
        let (w, decider) = late_world(only_people()).await;
        let pr = went_on_without_its_events(&w, was_held.then_some(&decider)).await;
        let record = async |id: &str| w.store.get_pr(id).await.unwrap().unwrap();
        let first = record(&pr).await;
        if reported {
            let both_gave = |c: &CardContent| c.source_keys().any(|k| k == "slack:t-1");
            let shared = brought(&w, &first).await.into_iter().find(both_gave);
            let (who, id) = (Actor::member("emp-1"), shared.unwrap().id);
            assert!(w.engine.flag_card(&who, &id, "wrong").await.unwrap());
            w.engine.run_review().await.unwrap();
            assert_eq!(held(&w).await[0].cards[0].id, id);
        }
        ask(&w, "emp-1", "slack:t-1").await.unwrap();
        w.engine.run_review().await.unwrap();
        assert_eq!(held(&w).await, []);

        // The node of the other card gets a child, so this one moves there.
        let child = node("fin-invoices", Some("finance"), "Invoices", INVOICES);
        let admin = World::admin();
        let nodes = w.engine.propose_nodes(&admin, vec![child], vec![], "more");
        let nodes = nodes.await.unwrap();
        w.engine.run_review().await.unwrap();
        assert!(
            !w.store
                .list_prs(true)
                .await
                .unwrap()
                .iter()
                .any(|r| r.id == nodes)
        );
        if lost {
            // The forge opens the new pull request, and the answer gets lost. So the
            // pipeline finds it before the old one names it.
            w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
            w.engine.run_review().await.unwrap();
            assert_eq!(w.flaky_forge.lose_open_answers.load(Ordering::SeqCst), 0);
            assert_eq!(record(&pr).await.replaced_by, None);
            w.redeliver().await;
            w.engine.run_pipeline().await.unwrap();
        }
        for _ in 0..2 {
            w.engine.run_review().await.unwrap();
        }
        let next = record(&pr).await.replaced_by.unwrap();
        assert_eq!(record(&next).await.sources, [KEY]);
        comes_again(&w).await;
        assert!(!on_record(&w, KEY).await);
        for _ in 0..2 {
            approve_all(&w).await;
            comes_again(&w).await;
        }
        all_end(&w).await;

        let case = format!("{reported} {lost} {was_held}");
        assert_eq!(texts(&w).await, [AGAIN, INVOICES], "{case}");
        assert_eq!(carded(&w, KEY).await.0.len(), 2);
        assert_nowhere(&w, "slow calls blocked").await;
        assert!(w.store.kv_list("again").await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// A pull request ends: it merges, a person closes it, or it does not fit any
/// more, because the store lost its texts.
async fn it_ends(w: &World, pr: &str, how: &str) {
    match how {
        "merged" => vote(w, pr).await,
        "closed" => w.forge.close(pr).await.unwrap(),
        _ => {
            for (hash, _) in w.staged().await {
                w.store.discard_version(&hash).await.unwrap();
            }
        }
    }
    for _ in 0..2 {
        w.engine.run_review().await.unwrap();
    }
    assert!(w.store.list_prs(true).await.unwrap().is_empty(), "{how}");
}

/// The pull request of two late events ends while the pipeline works on another
/// event. The pipeline found it open at the start of its pass. All that the late
/// events gave is still there. Or the first one is off the record since, so the card
/// that both gave left it.
#[tokio::test]
async fn a_pull_request_can_end_while_the_pipeline_has_its_late_events() {
    for how in ["merged", "closed", "clash"] {
        for left in [false, true] {
            let gate = Gate::new("insider", "canary");
            let w = World::with(Setup {
                decider: Some(gate.clone()),
                ..only_people()
            })
            .await;
            let pr = went_on_without_its_events(&w, None).await;
            if left {
                ask(&w, "emp-1", "slack:t-1").await.unwrap();
                w.engine.run_review().await.unwrap();
            }
            // The events of this team come first.
            w.say("slack", "t-2", "ops", CANARY).await;
            w.redeliver().await;
            gate.closed.store(true, Ordering::SeqCst);
            let engine = w.engine.clone();
            let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
            gate.came.notified().await;
            it_ends(&w, &pr, how).await;
            gate.go.notify_one();
            pass.await.unwrap();
            for _ in 0..2 {
                approve_all(&w).await;
                comes_again(&w).await;
            }
            all_end(&w).await;

            // A person said no to what was in the closed one.
            let shared = if left { AGAIN } else { TIMEOUT };
            let expected: Vec<&str> = match (how, left) {
                ("closed", false) => vec![CANARY],
                ("closed", true) => vec![AGAIN, CANARY],
                _ => vec![shared, INVOICES, CANARY],
            };
            let what = format!("{how}, {left}");
            let found = texts(&w).await;
            assert_eq!(found.len(), expected.len(), "{what}: {found:?}");
            for text in &expected {
                // The writer puts the reason into its own field.
                let has_it = |t: &String| text.starts_with(t.trim_end_matches('.'));
                assert!(found.iter().any(has_it), "{what}: {found:?}");
            }
            if expected.len() == 1 {
                the_owner_refuses_the_rest(&w).await;
            } else {
                let (kind, cards) = names(&w, KEY).await;
                assert_eq!(
                    (kind, cards.len()),
                    ("carded", expected.len() - 1),
                    "{what}"
                );
                assert!(held(&w).await.is_empty(), "{what}");
            }
            assert!(w.store.kv_list("again").await.unwrap().is_empty());
            common::state::assert_whole(&w).await;
        }
    }
}

/// A person said no to a card of two events, and to the other card of the second
/// one. This event comes later and says the first decision in its own words. So
/// the owner is asked about this one, and about nothing else. A no takes the text
/// of the event away too.
async fn the_owner_refuses_the_rest(w: &World) {
    let holds = held(w).await;
    let [hold] = holds.as_slice() else {
        panic!("{holds:#?}");
    };
    let cards: Vec<_> = hold.cards.iter().map(|c| c.what.as_str()).collect();
    assert_eq!(cards, [AGAIN]);
    let (kind, cards) = names(w, KEY).await;
    assert_eq!((kind, cards), ("carded", vec![hold.cards[0].id.clone()]));
    assert_eq!(decides(w, hold, false).await.unwrap(), "discarded");
    for key in ["slack:t-1", KEY] {
        let (kind, cards) = names(w, key).await;
        assert!(["rejected", "empty"].contains(&kind), "{key}: {kind}");
        assert!(cards.is_empty(), "{key}: {cards:?}");
        assert!(doc(w, key).await.event.is_none(), "{key}");
    }
    for text in ["vendor invoices", "slow calls blocked", "FYI we agreed"] {
        assert_nowhere(w, text).await;
    }
}

/// The same at the last moment: the pipeline writes the record of the first event.
#[tokio::test]
async fn a_pull_request_can_end_while_the_record_of_its_late_event_is_written() {
    for (how, was_held) in in_both_ways(["merged", "closed", "clash"]) {
        let (mut w, decider) = late_world(only_people()).await;
        let faults = w.with_outages().await;
        let pr = went_on_without_its_events(&w, was_held.then_some(&decider)).await;
        w.redeliver().await;
        let writes = faults.stop_at("replace_source");
        let engine = w.engine.clone();
        let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
        writes.came().await;
        it_ends(&w, &pr, how).await;
        writes.go();
        pass.await.unwrap();
        for _ in 0..2 {
            approve_all(&w).await;
            comes_again(&w).await;
        }
        all_end(&w).await;

        if how == "closed" {
            assert!(texts(&w).await.is_empty());
            the_owner_refuses_the_rest(&w).await;
        } else {
            let found = texts(&w).await;
            assert_eq!(found.len(), 2, "{how}: {found:?}");
            assert_eq!(found[0], INVOICES, "{how}");
            assert!(TIMEOUT.starts_with(&found[1]), "{how}: {found:?}");
            assert_eq!(names(&w, "slack:t-1").await.1.len(), 1, "{how}");
            assert_eq!(names(&w, KEY).await.1.len(), 2, "{how}");
            assert!(held(&w).await.is_empty(), "{how}");
        }
        assert!(w.store.kv_list("again").await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// People said no to a change, and one of its events is still not on record. What
/// this event gives later is no news: the same people decide, or those of a higher
/// level.
#[tokio::test]
async fn a_no_counts_also_for_an_event_that_comes_later() {
    let cases = ["merged", "two cards left", "clash", "refused", "held"];
    // The third one was held too. But its pull request is found before the merge bot
    // goes on without it. So it has to come once more, and left this pull request.
    let events = ["late", "was held", "has left"];
    for (how, event) in cases
        .iter()
        .flat_map(|how| events.map(|event| (*how, event)))
    {
        let was_held = event != "late";
        let ask_leads = "approve: [human:leads]";
        let people = levels(&[("L0", ask_leads), ("L1", ask_leads)]);
        let (w, decider) = late_world(Setup::default().levels(&people)).await;
        let mut others = vec![w.event("slack", "t-1", "payments", TIMEOUT)];
        if how == "two cards left" {
            others.push(w.event("slack", "t-2", "payments", CANARY));
        }
        w.clock.advance(chrono::Duration::minutes(1));
        let all = match how {
            "two cards left" => format!("{AGAIN} {CANARY} {INVOICES}"),
            _ => format!("{AGAIN} {INVOICES}"),
        };
        waits_on_the_queue(&w, &decider, was_held, &all).await;
        for other in others {
            w.send(other).await;
        }
        let pr = open_and_lose_the_answer(&w).await.id;
        if event == "has left" {
            w.redeliver().await;
            w.engine.run_pipeline().await.unwrap();
            w.engine.run_review().await.unwrap();
            let record = w.store.get_pr(&pr).await.unwrap().unwrap();
            assert!(!record.sources.is_empty() && !record.sources.contains(&KEY.into()));
        } else {
            goes_on_without(&w, &pr).await;
        }
        let person = lead();
        let says = async |yes| {
            let said = w.engine.approve_change(&person, &pr, yes, "my vote");
            said.await.unwrap();
        };
        let off = async |key: &str| {
            ask(&w, "emp-1", key).await.unwrap();
            w.engine.run_review().await.unwrap();
        };
        says(false).await;
        w.engine.run_review().await.unwrap();
        let record = w.store.get_pr(&pr).await.unwrap().unwrap();
        assert_eq!((record.state, record.level.as_str()), (PrState::Open, "L1"));
        let mut level = "L0";
        match how {
            "merged" => {
                off("slack:t-1").await;
                it_ends(&w, &pr, "merged").await;
            }
            "two cards left" => {
                off("slack:t-1").await;
                // The people of the next level say yes to what is left. Then
                // another card goes, and the last one merges.
                says(true).await;
                off("slack:t-2").await;
                let open = w.store.list_prs(true).await.unwrap();
                assert!(open.is_empty(), "{open:#?}");
            }
            "clash" => it_ends(&w, &pr, "clash").await,
            _ => {
                level = "L1";
                says(false).await;
                for _ in 0..2 {
                    w.engine.run_review().await.unwrap();
                }
                assert_eq!(held(&w).await.len(), 2);
                if how == "held" {
                    off("slack:t-1").await;
                    assert_eq!(held(&w).await.len(), 1);
                }
            }
        }
        comes_again(&w).await;
        let mark = format!("refused:{level}");
        if level == "L1" {
            // It can be the refused card in other words. So its owner decides
            // first.
            let holds = held(&w).await;
            let own = |h: &&Hold| h.cards[0].what == AGAIN;
            let hold = holds
                .iter()
                .find(own)
                .unwrap_or_else(|| panic!("{how} {event}: {holds:#?}"));
            assert_eq!(hold.level.as_deref(), Some(level), "{how} {event}");
            let pr = released(&w, hold).await;
            let record = w.store.get_pr(&pr).await.unwrap().unwrap();
            assert!(record.flags.contains(&mark), "{how}: {record:#?}");
        } else {
            let (cards, pr) = carded(&w, KEY).await;
            let all = if how == "two cards left" { 3 } else { 2 };
            assert_eq!(cards.len(), all, "{how} {event}");
            let record = w.store.get_pr(&pr.unwrap()).await.unwrap().unwrap();
            assert_eq!(record.state, PrState::Open, "{how}");
            assert!(record.flags.contains(&mark), "{how} {event}: {record:#?}");
        }
        assert!(w.store.kv_list("again").await.unwrap().is_empty(), "{how}");
    }
}

/// The same when people refuse what an owner released of the pull request. It is
/// closed for a long time. Or its other card is still open, and people of a lower
/// level say no to that one later. The higher level counts.
#[tokio::test]
async fn a_no_to_a_release_counts_also_for_an_event_that_comes_later() {
    for (open, was_held) in in_both_ways([false, true]) {
        let ask_leads = "approve: [human:leads]";
        let mut people = vec![("L2", ask_leads), ("L3", ask_leads)];
        if open {
            // No model reads the cards, so they do not go to their owners.
            people.extend([("L0", ask_leads), ("L1", ask_leads)]);
        }
        let (w, decider) = late_world(Setup::default().levels(&levels(&people))).await;
        let record = async |id: &str| w.store.get_pr(id).await.unwrap().unwrap();
        let person = lead();
        let says_no = async |id: &str, level: &str| {
            let now = record(id).await;
            assert_eq!((now.state, now.level.as_str()), (PrState::Open, level));
            let no = w.engine.approve_change(&person, id, false, "my vote");
            no.await.unwrap();
            w.engine.run_review().await.unwrap();
        };
        let first = went_on_without_its_events(&w, was_held.then_some(&decider)).await;
        let shared = |c: &CardContent| c.source_keys().any(|key| key == "slack:t-1");
        if open {
            let cards = brought(&w, &record(&first).await).await;
            let id = cards.into_iter().find(shared).unwrap().id;
            let who = Actor::member("emp-1");
            assert!(w.engine.flag_card(&who, &id, "wrong").await.unwrap());
        }
        w.engine.run_review().await.unwrap();
        let holds = held(&w).await;
        assert_eq!(holds.len(), if open { 1 } else { 2 });
        let hold = holds.iter().find(|h| shared(&h.cards[0])).unwrap();
        let release = released(&w, hold).await;
        goes_on_without(&w, &release).await;
        says_no(&release, "L2").await;
        says_no(&release, "L3").await;
        assert_eq!(record(&release).await.state, PrState::Closed);
        if open {
            says_no(&first, "L0").await;
            assert_eq!(record(&first).await.level, "L1");
            it_ends(&w, &first, "clash").await;
        }
        assert_eq!(record(&first).await.state, PrState::Closed);
        comes_again(&w).await;
        // The event gives the refused decision in its own words.
        let holds = held(&w).await;
        let case = format!("{open} {was_held}");
        assert!(holds.iter().any(|h| h.cards[0].what == AGAIN), "{case}");
        let at: Vec<_> = holds.iter().map(|h| h.level.as_deref()).collect();
        assert_eq!(at, vec![Some("L3"); if open { 3 } else { 2 }], "{case}");
        assert!(w.store.kv_list("again").await.unwrap().is_empty());
        if !open {
            // What else it says needs the same people.
            let pr = carded(&w, KEY).await.1.unwrap();
            let flags = record(&pr).await.flags;
            assert!(flags.contains("refused:L3"), "{flags:?}");
            vote(&w, &pr).await;
            w.settle().await;
            assert_eq!(texts(&w).await, [INVOICES]);
        }
        common::state::assert_whole(&w).await;
    }
}

/// The first pull request of two late events does not fit any more, and the
/// answer to the opening of the next one gets lost too. The events get on record
/// with that one. Or a card goes: then the event that also gave it comes again
/// when this next one ended.
#[tokio::test]
async fn late_events_get_on_record_with_their_second_pull_request() {
    for (left, was_held) in in_both_ways([false, true]) {
        let (w, decider) = late_world(only_people()).await;
        let first = went_on_without_its_events(&w, was_held.then_some(&decider)).await;
        it_ends(&w, &first, "clash").await;
        w.redeliver().await;
        let second = open_and_lose_the_answer(&w).await.id;
        assert_ne!(first, second);
        goes_on_without(&w, &second).await;
        if left {
            ask(&w, "emp-1", "slack:t-1").await.unwrap();
            w.engine.run_review().await.unwrap();
        }
        comes_again(&w).await;
        assert_eq!(on_record(&w, KEY).await, !left, "{was_held}");
        it_ends(&w, &second, "merged").await;
        comes_again(&w).await;
        approve_all(&w).await;
        all_end(&w).await;
        let shared = match left {
            true => AGAIN,
            false => TIMEOUT.split(" because").next().unwrap(),
        };
        let mut expected = [shared, INVOICES];
        expected.sort_unstable();
        assert_eq!(texts(&w).await, expected);
        assert_eq!(carded(&w, KEY).await.0.len(), 2);
        assert!(w.store.kv_list("again").await.unwrap().is_empty());
        common::state::assert_whole(&w).await;
    }
}

/// The first pull request of a late event merges without it. Then the model finds
/// more in the event, and the answer to the opening of the next pull request gets
/// lost too. A card goes from this one, and not from the first.
#[tokio::test]
async fn an_event_gives_its_own_card_also_after_its_second_pull_request() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let w = World::with(Setup {
        writer: Some(writer),
        ..only_people()
    })
    .await;
    script.overlook(&["canary", "invoices"]);
    let early = w.event("slack", "t-2", "payments", CANARY);
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.clock.advance(chrono::Duration::minutes(1));
    let all = format!("{AGAIN} {CANARY} {INVOICES}");
    w.say("google-meet", "rec-1", "payments", &all).await;
    let first = open_and_lose_the_answer(&w).await.id;
    goes_on_without(&w, &first).await;
    it_ends(&w, &first, "merged").await;

    script.overlooks.lock().unwrap().clear();
    w.send(early).await;
    w.redeliver().await;
    let second = open_and_lose_the_answer(&w).await.id;
    assert_ne!(first, second);
    goes_on_without(&w, &second).await;
    ask(&w, "emp-1", "slack:t-2").await.unwrap();
    w.engine.run_review().await.unwrap();
    comes_again(&w).await;
    assert!(w.store.get_source(KEY).await.unwrap().is_none());
    it_ends(&w, &second, "merged").await;
    comes_again(&w).await;
    approve_all(&w).await;
    all_end(&w).await;
    let found = texts(&w).await;
    assert_eq!(found.len(), 3, "{found:?}");
    let cards = common::state::all_cards(&w).await;
    let canary = cards.iter().find(|c| c.content.what.contains("canary"));
    assert_eq!(sources(canary.unwrap()), [KEY]);
    assert_eq!(carded(&w, KEY).await.0.len(), 3);
    assert!(w.store.kv_list("again").await.unwrap().is_empty());
    common::state::assert_whole(&w).await;
}

/// The pipeline found a late event in an open pull request, and works on another
/// one first. In this time the only card of the late event goes. It does not wait
/// for what is left of the pull request.
#[tokio::test]
async fn an_event_can_lose_its_only_card_while_the_pipeline_has_it() {
    let gate = Gate::new("insider", "canary");
    let w = World::with(Setup {
        decider: Some(gate.clone()),
        ..only_people()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.clock.advance(chrono::Duration::minutes(1));
    w.say("google-meet", "rec-1", "payments", AGAIN).await;
    w.say("slack", "t-3", "payments", INVOICES).await;
    let pr = open_and_lose_the_answer(&w).await.id;
    goes_on_without(&w, &pr).await;
    // The events of this team come first.
    w.say("slack", "t-2", "ops", CANARY).await;
    w.redeliver().await;
    gate.closed.store(true, Ordering::SeqCst);
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    gate.came.notified().await;
    ask(&w, "emp-1", "slack:t-1").await.unwrap();
    w.engine.run_review().await.unwrap();
    gate.go.notify_one();
    pass.await.unwrap();
    comes_again(&w).await;
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Open);
    assert_eq!(record.sources, ["slack:t-3"]);
    let (cards, own) = carded(&w, KEY).await;
    assert_eq!(cards.len(), 1);
    assert_ne!(own.unwrap(), pr);
    approve_all(&w).await;
    all_end(&w).await;
    assert_eq!(sources(&card_of(&w, KEY).await), [KEY]);
    assert_eq!(w.store.card_count().await.unwrap(), 3);
    common::state::assert_whole(&w).await;
}

/// The new texts of a pull request.
async fn brought(w: &World, pr: &PrRecord) -> Vec<CardContent> {
    let mut out = Vec::new();
    for hash in &pr.staged {
        let version = w.store.get_version(hash).await.unwrap();
        out.extend(version.map(|v| v.content));
    }
    out
}

/// The owner says yes. Gives the pull request with the card.
async fn released(w: &World, hold: &Hold) -> String {
    let said = decides(w, hold, true).await.unwrap();
    let pr = said.strip_prefix("released as pull request ");
    pr.unwrap_or_else(|| panic!("{said}")).to_string()
}

/// One of two cards goes to its owner. The forge takes it out of the pull
/// request, but the answer gets lost. The owner releases the card before the next
/// pass. Then the first pull request merges, or it is made again before that. The
/// text of the card is not its own any more.
#[tokio::test]
async fn a_released_text_stays_when_the_pull_request_that_it_left_ends() {
    for made_again in [false, true] {
        let main = SlowWriter::new(0);
        main.set("invoices", Trouble::Unsupported);
        let people = levels(&[("L2", "approve: [ai:main, human:leads]")]);
        let setup = Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        };
        let w = World::with(setup.levels(&people)).await;
        let both = format!("{TIMEOUT} {INVOICES}");
        w.say("google-meet", "rec-1", "payments", &both).await;
        let first = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        let lost = &w.flaky_forge.lose_commit_answers;
        lost.store(1, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        main.trouble.lock().unwrap().clear();
        let hold = held(&w).await.remove(0);
        let release = released(&w, &hold).await;
        if made_again {
            w.say("slack", "t-1", "platform", CANARY).await;
            let other = w.engine.run_pipeline().await.unwrap().prs.remove(0);
            common::state::merge_by_hand(&w, &other).await;
        }
        w.settle().await;
        let first = w.store.get_pr(&first).await.unwrap().unwrap();
        assert_eq!(first.replaced_by.is_some(), made_again);
        let others = 1 + u64::from(made_again);
        assert_eq!(w.store.card_count().await.unwrap(), others);
        vote(&w, &release).await;
        w.settle().await;
        assert!(card(&w, &hold.cards[0].id).await.is_some(), "{made_again}");
        assert_eq!(held(&w).await, []);
        common::state::assert_whole(&w).await;
    }
}

/// A new source of a merged card goes to its owner. A new card in the same change replaces
/// this card. The forge takes the source out, but the answer gets lost. Then the owner decides,
/// or not yet. Nothing in the pull request waits for that any more, so the new card merges.
#[tokio::test]
async fn a_new_card_does_not_wait_for_the_source_of_the_one_that_it_replaces() {
    for decision in [Some(true), Some(false), None] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, "slack:t-1").await.content.id;
        main.set("timeout to 10s", Trouble::Unsupported);
        w.clock.advance(chrono::Duration::minutes(1));
        w.say("google-meet", "rec-1", "payments", AGAIN).await;
        w.clock.advance(chrono::Duration::minutes(1));
        w.say("slack", "t-3", "payments", NEWER).await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
        w.flaky_forge.lose_commit_answers.store(1, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        main.trouble.lock().unwrap().clear();
        let hold = held(&w).await.remove(0);
        assert_eq!(hold.sources, [KEY]);
        if let Some(yes) = decision {
            decides(&w, &hold, yes).await.unwrap();
        }
        all_end(&w).await;
        let there = card(&w, &id).await.unwrap();
        let new = card_of(&w, "slack:t-3").await.content.id;
        assert_eq!(there.pointer.superseded_by, Some(new));
        let backed = sources(&there).contains(&KEY);
        assert_eq!(backed, decision == Some(true), "{decision:?}");
        assert_eq!(held(&w).await.len(), usize::from(decision.is_none()));
        common::state::assert_whole(&w).await;
    }
}

/// A card goes to its owner, but the forge does not take it out of its pull
/// request. The owner releases it. Then a person closes the first pull request,
/// which is only the rest: the release goes on.
#[tokio::test]
async fn a_released_card_merges_when_a_person_closes_what_is_left() {
    let main = SlowWriter::new(0);
    main.set("invoices", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", INVOICES).await;
    let first = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.flaky_forge.fail_commits.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    main.trouble.lock().unwrap().clear();
    let hold = held(&w).await.remove(0);
    let release = released(&w, &hold).await;
    w.forge.close(&first).await.unwrap();
    w.settle().await;
    let release = w.store.get_pr(&release).await.unwrap().unwrap();
    assert_eq!(release.state, PrState::Merged);
    let first = w.store.get_pr(&first).await.unwrap().unwrap();
    assert_eq!(first.state, PrState::Closed);
    assert!(card(&w, &hold.cards[0].id).await.is_some());
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The owner releases a card, and a reviewer refuses it once more. Or a reviewer
/// refuses a new source of a merged card. The forge does not take the card out at
/// this moment, and the owner decides before the next pass. That is the end of it.
#[tokio::test]
async fn an_owner_decides_once_while_the_forge_takes_no_commit() {
    for (merged, yes) in [(false, false), (false, true), (true, false), (true, true)] {
        let main = SlowWriter::new(0);
        let (w, id) = if merged {
            let w = World::with(Setup {
                reviewers: Some(reviewers(main.clone())),
                ..Setup::default()
            })
            .await;
            w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
            w.settle().await;
            w.say("slack", "t-9", "payments", AGAIN).await;
            w.engine.run_pipeline().await.unwrap();
            let id = card_of(&w, KEY).await.content.id;
            (w, id)
        } else {
            let (w, hold) = a_card_is_held(&main).await;
            released(&w, &hold).await;
            (w, hold.cards[0].id.clone())
        };
        main.set("timeout", Trouble::Unsupported);
        w.flaky_forge.fail_commits.store(1, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        let hold = held(&w).await.remove(0);
        assert_eq!(hold.cards[0].id, id);
        let told = w.notices.count("hold");
        if yes {
            main.trouble.lock().unwrap().clear();
        }
        decides(&w, &hold, yes).await.unwrap();
        all_end(&w).await;
        let case = format!("merged: {merged}, yes: {yes}");
        assert_eq!(held(&w).await, [], "{case}");
        assert_eq!(w.notices.count("hold"), told, "{case}");
        let found = card(&w, &id).await;
        assert_eq!(found.is_some(), merged || yes, "{case}");
        if merged {
            let both = [KEY, "slack:t-9"];
            let has = &both[..1 + usize::from(yes)];
            assert_eq!(sources(&found.unwrap()), has, "{case}");
        }
        let key = if merged { "slack:t-9" } else { KEY };
        let left = doc(&w, key).await;
        assert_eq!(left.event.is_some(), yes, "{case}: {left:?}");
        assert_eq!(left.outcome == SourceOutcome::Rejected, !yes, "{case}");
        common::state::assert_whole(&w).await;
    }
}

/// An event gives a merged card one more source, and another card too. A reviewer
/// refuses the first of these, and its owner says no. After that the record of the
/// event leads only to the other card. `late`: the forge did not take the merged
/// card out before the owner decided.
#[tokio::test]
async fn an_event_does_not_lead_to_a_merged_card_after_a_no() {
    for late in [false, true] {
        let main = SlowWriter::new(0);
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        let id = card_of(&w, KEY).await.content.id;
        main.set("timeout", Trouble::Unsupported);
        let both = format!("{AGAIN} {INVOICES}");
        w.say("slack", "t-9", "payments", &both).await;
        w.engine.run_pipeline().await.unwrap();
        w.flaky_forge
            .fail_commits
            .store(usize::from(late), Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        let hold = held(&w).await.remove(0);
        assert_eq!(hold.cards[0].id, id);
        assert_eq!(names(&w, "slack:t-9").await.1.len(), 2);
        decides(&w, &hold, false).await.unwrap();
        all_end(&w).await;
        let (how, cards) = names(&w, "slack:t-9").await;
        assert_eq!((how, cards.len()), ("carded", 1), "late: {late}");
        assert_ne!(cards[0], id, "late: {late}");
        assert_eq!(sources(&card(&w, &id).await.unwrap()), [KEY]);
        common::state::assert_whole(&w).await;

        // Another tool brings the same words. That is news for the merged card.
        main.trouble.lock().unwrap().clear();
        w.say("notes", "n-1", "payments", &both).await;
        w.settle().await;
        for (id, has) in [
            (&id, [KEY, "notes:n-1"]),
            (&cards[0], ["notes:n-1", "slack:t-9"]),
        ] {
            let card = card(&w, id).await.unwrap();
            assert_eq!(sources(&card), has, "late: {late}");
        }
        common::state::assert_whole(&w).await;
    }
}

/// An event is read again, together with another one that says the same as one of its
/// merged cards. A reviewer refuses this new source, and the owner says no before the
/// forge takes it back. The first event gave the card, so it still leads to it.
#[tokio::test]
async fn a_no_to_a_new_source_leaves_the_first_event_with_its_card() {
    let main = SlowWriter::new(0);
    let (w, first) = one_card_is_the_same_as_a_merged_one(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    })
    .await;
    while w.store.get_pr(&first).await.unwrap().unwrap().state != PrState::Merged {
        w.engine.run_review().await.unwrap();
    }
    let known = common::state::all_cards(&w).await;
    let invoices = known.iter().find(|c| c.content.what == INVOICES).unwrap();
    let id = &invoices.content.id;
    main.set("invoices", Trouble::Unsupported);
    w.say("slack", "t-9", "payments", INVOICES).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.sources, [KEY, "slack:t-9"]);
    w.flaky_forge.fail_commits.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    let hold = held(&w).await.remove(0);
    assert_eq!(hold.cards[0].id, *id);
    decides(&w, &hold, false).await.unwrap();
    all_end(&w).await;
    assert_eq!(sources(&card(&w, id).await.unwrap()), [KEY]);
    let (how, cards) = names(&w, KEY).await;
    assert_eq!((how, cards.len()), ("carded", 2));
    assert!(cards.contains(id));
    assert_eq!(names(&w, "slack:t-9").await, ("rejected", vec![]));
    common::state::assert_whole(&w).await;
}

/// The sweep merges two cards, and a reviewer refuses that. The owner says no, also
/// before the forge takes it back. So both cards stay as they are, and the records
/// of their events too.
#[tokio::test]
async fn a_no_to_a_merge_of_two_cards_leaves_their_events_alone() {
    for late in [false, true] {
        let main = SlowWriter::new(0);
        let setup = Setup {
            reviewers: Some(reviewers(main.clone())),
            ..people_decide()
        };
        let w = two_equal_cards(setup).await;
        let before = [names(&w, KEY).await, names(&w, "slack:t-9").await];
        main.set("timeout", Trouble::Unsupported);
        w.engine.run_upkeep().await.unwrap();
        w.flaky_forge
            .fail_commits
            .store(usize::from(late), Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        main.trouble.lock().unwrap().clear();
        let hold = held(&w).await.remove(0);
        assert_eq!(hold.cards[0].source_keys().count(), 2);
        decides(&w, &hold, false).await.unwrap();
        all_end(&w).await;
        let after = [names(&w, KEY).await, names(&w, "slack:t-9").await];
        assert_eq!(after, before, "late: {late}");
        common::state::assert_whole(&w).await;
    }
}

/// Somebody changed the text of a merged card in the database: it names no source
/// any more. Then its owner says no to a new one. Nobody can tell from such a text
/// which events the card has. So both events still lead to the card, and a deletion
/// finds them by that. `late`: the forge did not take the card out before the owner
/// decided.
#[tokio::test]
async fn an_event_still_leads_to_a_card_with_a_changed_text() {
    for late in [false, true] {
        let main = SlowWriter::new(0);
        let mut w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Setup::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        let Pointer { id, hash, .. } = card_of(&w, KEY).await.pointer;
        main.set("timeout", Trouble::Unsupported);
        w.say("slack", "t-9", "payments", AGAIN).await;
        w.engine.run_pipeline().await.unwrap();
        w.flaky_forge
            .fail_commits
            .store(usize::from(late), Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        main.trouble.lock().unwrap().clear();
        let hold = held(&w).await.remove(0);
        w.edit_store(|all| {
            let text = &mut all["versions"][hash.as_str()]["content"];
            let links = text["links"].as_array_mut().unwrap();
            let before = links.len();
            links.retain(|link| link.get("source").is_none());
            assert_eq!(links.len() + 1, before);
        })
        .await;
        decides(&w, &hold, false).await.unwrap();
        all_end(&w).await;
        for key in [KEY, "slack:t-9"] {
            let leads = names(&w, key).await;
            assert_eq!(leads, ("carded", vec![id.clone()]), "{key}, late: {late}");
        }
        let admin = World::admin();
        let gone = w.engine.request_deletion(&admin, &id, "privacy request");
        gone.await.unwrap();
        w.settle().await;
        assert!(card(&w, &id).await.is_none());
        assert_nowhere(&w, "slow calls blocked").await;
    }
}

/// A card is deleted while a pull request brings a new source of it. Then a person
/// closes that one. The record of the first event still says what it gave.
#[tokio::test]
async fn an_event_gave_its_card_also_when_that_is_deleted() {
    let w = World::with(with_leads()).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    approve_all(&w).await;
    let id = card_of(&w, KEY).await.content.id;
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.cycle().await;
    let (cards, waits) = carded(&w, "slack:t-9").await;
    assert_eq!(cards, [id.clone()]);
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &id, "privacy request");
    gone.await.unwrap();
    w.engine.run_review().await.unwrap();
    assert!(card(&w, &id).await.is_none());
    w.forge.close(&waits.unwrap()).await.unwrap();
    w.engine.run_review().await.unwrap();
    assert_eq!(names(&w, KEY).await, ("carded", vec![id]));
    assert_eq!(names(&w, "slack:t-9").await, ("rejected", vec![]));
    common::state::assert_whole(&w).await;
}

/// The owner says no to a new source of a card. While that ends the held item,
/// somebody deletes the card. The first event gave it, and its record still says so.
/// The other one does not give a card of its own: the owner said no.
#[tokio::test]
async fn an_event_gave_its_card_also_when_that_is_deleted_during_a_no() {
    let (mut w, hold, id) = a_new_link_is_held().await;
    let faults = w.with_outages().await;
    let ends = faults.stop_at("remove_hold");
    let engine = w.engine.clone();
    let no = tokio::spawn(async move {
        let admin = World::admin();
        engine.resolve_hold(&admin, &hold.id, false, "wrong").await
    });
    ends.came().await;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &id, "privacy request");
    gone.await.unwrap();
    w.settle().await;
    assert!(card(&w, &id).await.is_none());
    ends.go();
    assert_eq!(no.await.unwrap().unwrap(), "discarded");
    w.settle().await;
    assert_eq!(names(&w, KEY).await, ("carded", vec![id]));
    assert!(doc(&w, "slack:t-9").await.event.is_none());
    assert!(common::state::all_cards(&w).await.is_empty());
    assert_nowhere(&w, "slow calls blocked").await;
    common::state::assert_whole(&w).await;
}

/// The owner releases a card, and a reviewer refuses it again. For some passes
/// the forge takes no commit. The owner hears about it once, and the time to
/// decide does not start again.
#[tokio::test]
async fn an_owner_hears_once_about_a_card_that_the_forge_does_not_let_go() {
    let main = SlowWriter::new(0);
    let (w, hold) = a_card_is_held(&main).await;
    let pr = released(&w, &hold).await;
    main.set("timeout", Trouble::Unsupported);
    w.flaky_forge.fail_commits.store(3, Ordering::SeqCst);
    let told = w.notices.count("hold");
    w.engine.run_review().await.unwrap();
    let first = held(&w).await;
    assert_eq!(first.len(), 1);
    for _ in 0..4 {
        w.clock.advance(chrono::Duration::minutes(5));
        w.engine.run_review().await.unwrap();
        assert_eq!(held(&w).await, first);
    }
    assert_eq!(w.notices.count("hold"), told + 1);
    assert_eq!(w.audited("hold.create").await.len(), 2);
    let says = w.forge.comments(&pr);
    let removed = says.iter().filter(|c| c.starts_with("Removed from"));
    assert_eq!(removed.count(), 1, "{says:#?}");
    let state = w.forge.get_pr(&pr).await.unwrap().state;
    assert_eq!(state, PrState::Closed);
}

/// People refuse a change at the last level, and the forge does not close the
/// pull request at this moment. The owner of the card decides before the next
/// pass, which ends the pull request without a second question.
#[tokio::test]
async fn an_owner_decides_once_when_a_refused_change_does_not_close() {
    for yes in [false, true] {
        let w = World::with(with_leads()).await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        w.engine.run_review().await.unwrap();
        let who = lead();
        let no = w.engine.approve_change(&who, &pr, false, "not now");
        no.await.unwrap();
        w.flaky_forge.fail_closes.store(1, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        let hold = held(&w).await.remove(0);
        let told = w.notices.count("hold");
        decides(&w, &hold, yes).await.unwrap();
        let pass = w.engine.run_review().await.unwrap();
        assert_eq!(pass.rejected, std::slice::from_ref(&pr));
        assert_eq!(w.audited("pr.reject").await.len(), 2);
        assert_eq!(held(&w).await, []);
        assert_eq!(w.notices.count("hold"), told);
        let state = w.forge.get_pr(&pr).await.unwrap().state;
        assert_eq!(state, PrState::Closed);
        approve_all(&w).await;
        assert_eq!(card(&w, &hold.cards[0].id).await.is_some(), yes);
        if !yes {
            assert_eq!(doc(&w, KEY).await.outcome, SourceOutcome::Rejected);
            assert_nowhere(&w, "slow calls blocked").await;
        }
        common::state::assert_whole(&w).await;
    }
}

const MERGER: &str = "We agreed the merger with Northwind closes in March.";

/// The owner releases a whole event, and the queue does not take it. The owner
/// does not try again, but the merge bot does.
#[tokio::test]
async fn a_release_goes_on_when_the_queue_was_away() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    let hold = held(&w).await.remove(0);
    w.flaky_queue.fail_publishes.store(1, Ordering::SeqCst);
    decides(&w, &hold, true).await.unwrap_err();
    assert_eq!(held(&w).await, [hold]);
    for _ in 0..2 {
        w.settle().await;
    }
    assert!(card_of(&w, KEY).await.content.what.contains("merger"));
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The same when the item went in the meantime. The note about it goes too.
#[tokio::test]
async fn the_note_of_a_release_goes_with_its_item() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = held(&w).await.remove(0);
    w.flaky_queue.fail_publishes.store(1, Ordering::SeqCst);
    decides(&w, &hold, true).await.unwrap_err();
    w.store.remove_hold(&hold.id).await.unwrap();
    w.settle().await;
    assert_eq!(w.store.kv_list("again").await.unwrap(), []);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
}

/// An event is held, but its record does not get through. So the queue delivers
/// it again. The owner releases it while the filter reads it the second time.
#[tokio::test]
async fn a_release_counts_while_the_filter_reads_the_event_again() {
    let gate = Gate::new("insider", "merger");
    let mut w = World::with(Setup {
        decider: Some(gate.clone()),
        ..Setup::default()
    })
    .await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    faults.lose("replace_source");
    w.engine.run_pipeline().await.unwrap();
    faults.clear();
    let hold = held(&w).await.remove(0);
    w.redeliver().await;
    gate.closed.store(true, Ordering::SeqCst);
    let engine = w.engine.clone();
    let reads = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    gate.came.notified().await;
    assert_eq!(decides(&w, &hold, true).await.unwrap(), "released");
    gate.go.notify_one();
    reads.await.unwrap();
    assert_eq!(held(&w).await, [], "the owner has decided");
    comes_again(&w).await;
    assert!(card_of(&w, KEY).await.content.what.contains("merger"));
    assert_eq!(held(&w).await, []);
    assert_eq!(w.notices.count("hold"), 1);
    common::state::assert_whole(&w).await;
}

/// The owner releases an event, but hears that it went wrong. The event is read.
/// Right before it gets on record the owner says no. So its card does not merge,
/// and nobody has to say no again.
#[tokio::test]
async fn a_no_to_an_event_counts_while_its_card_is_on_its_way() {
    let mut w = World::new().await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = held(&w).await.remove(0);
    faults.lose("remove_hold");
    decides(&w, &hold, true).await.unwrap_err();
    faults.clear();
    let opens = faults.stop_at("kv_put \"opening\"");
    let engine = w.engine.clone();
    let reads = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    opens.came().await;
    assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
    opens.go();
    assert_eq!(reads.await.unwrap().prs.len(), 1);
    all_end(&w).await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_eq!(held(&w).await, []);
    assert_nowhere(&w, "Northwind").await;
    common::state::assert_whole(&w).await;
}

/// An event that gave a card before is held. The owner says no, and the process
/// stops before the item goes. Then the owner says yes after all. The item has the
/// only text of the event.
#[tokio::test]
async fn a_yes_after_a_no_that_stopped_half_way_does_not_lose_the_event() {
    let decider = later("insider");
    let setup = Setup {
        decider: Some(decider.clone()),
        ..people_decide()
    };
    let (mut w, first, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
    let id = first.cards[0].id.clone();
    decider.now.store(true, Ordering::SeqCst);
    w.engine.run_pipeline().await.unwrap();
    decider.now.store(false, Ordering::SeqCst);
    assert_eq!(names(&w, "slack:t-2").await, ("held", vec![id]));
    let faults = w.with_outages().await;
    let event = event_hold(&w).await;
    faults.lose("remove_hold");
    decides(&w, &event, false).await.unwrap_err();
    faults.clear();
    assert!(doc(&w, "slack:t-2").await.event.is_none());
    assert_eq!(decides(&w, &event, true).await.unwrap(), "released");
    approve_all(&w).await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_eq!(held(&w).await, [first]);
    common::state::assert_whole(&w).await;
}

/// An event comes again while one of its cards waits for its owner. The owner
/// decides right before the event gets on record. The record leads to what is
/// there after that. `more`: the event gives another card too.
#[tokio::test]
async fn a_record_names_a_held_card_as_its_owner_decided() {
    for (more, yes) in [(true, false), (false, false), (true, true), (false, true)] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let setup = Setup {
            writer: Some(writer),
            ..people_decide()
        };
        let (mut w, hold, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
        let id = hold.cards[0].id.clone();
        let faults = w.with_outages().await;
        if !more {
            script.overlook(&["timeout"]);
        }
        let looks = faults.stop_at("holds_about [\"dc-");
        let engine = w.engine.clone();
        let reads = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
        looks.came().await;
        decides(&w, &hold, yes).await.unwrap();
        looks.go();
        assert_eq!(reads.await.unwrap().prs.len(), usize::from(more));
        let case = format!("more: {more}, yes: {yes}");
        let (_, named) = names(&w, "slack:t-2").await;
        assert_eq!(named.contains(&id), yes, "{case}: {named:?}");
        assert_eq!(named.len(), usize::from(more) + usize::from(yes), "{case}");
        let left = doc(&w, "slack:t-2").await;
        assert_eq!(left.event.is_some(), more || yes, "{case}: {left:?}");
        approve_all(&w).await;
        assert_eq!(card(&w, &id).await.is_some(), yes, "{case}");
        common::state::assert_whole(&w).await;
    }
}

/// The owner releases a card, and its event is read again. It gives nothing more.
/// Then a person closes the pull request of the card, or a reviewer refuses the
/// card once more and its owner says no. Nothing is left of the event.
#[tokio::test]
async fn an_event_ends_with_its_released_card() {
    for closed in [true, false] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let setup = Setup {
            writer: Some(writer),
            ..people_decide()
        };
        let (w, hold, main) = a_card_is_held_and_its_event_comes_again(false, setup).await;
        let id = hold.cards[0].id.clone();
        let pr = released(&w, &hold).await;
        script.overlook(&["invoices", "timeout"]);
        w.engine.run_pipeline().await.unwrap();
        assert_eq!(names(&w, "slack:t-2").await, ("carded", vec![id.clone()]));
        if closed {
            w.forge.close(&pr).await.unwrap();
            all_end(&w).await;
        } else {
            main.set("invoices", Trouble::Unsupported);
            all_end(&w).await;
            assert_eq!(names(&w, "slack:t-2").await, ("carded", vec![id]));
            let hold = held(&w).await.remove(0);
            assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
        }
        assert_eq!(names(&w, "slack:t-2").await, ("rejected", vec![]));
        assert!(doc(&w, "slack:t-2").await.event.is_none());
        assert_nowhere(&w, "vendor invoices").await;
        common::state::assert_whole(&w).await;
    }
}

/// A released card is on its way, and its event is read again. It gives nothing
/// more, so its record leads to this card. But before that a person closes the
/// pull request, and the event gets on record while the merge bot ends it. So the
/// merge bot looks once more.
#[tokio::test]
async fn an_event_that_gets_on_record_while_its_card_ends_does_not_stay() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let setup = Setup {
        writer: Some(writer),
        ..people_decide()
    };
    let (mut w, hold, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
    let id = hold.cards[0].id.clone();
    let faults = w.with_outages().await;
    let pr = released(&w, &hold).await;
    w.forge.close(&pr).await.unwrap();
    script.overlook(&["invoices", "timeout"]);
    let writes = faults.stop_at("replace_source");
    let engine = w.engine.clone();
    let reads = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    writes.came().await;
    // The pull request has looked at its events when it deletes this.
    let ends = faults.stop_at("discard_version");
    let engine = w.engine.clone();
    let review = tokio::spawn(async move { engine.run_review().await.unwrap() });
    ends.came().await;
    writes.go();
    assert_eq!(reads.await.unwrap().events, 1);
    assert_eq!(names(&w, "slack:t-2").await, ("carded", vec![id]));
    ends.go();
    review.await.unwrap();
    assert_eq!(names(&w, "slack:t-2").await, ("rejected", vec![]));
    assert!(doc(&w, "slack:t-2").await.event.is_none());
    w.settle().await;
    assert_nowhere(&w, "vendor invoices").await;
    common::state::assert_whole(&w).await;
}

/// The owner says no, and the process stops right after the held item went. The
/// note that it left says which card that was.
#[tokio::test]
async fn an_event_ends_with_its_discarded_card_also_after_a_stop() {
    let (mut w, hold) = a_card_is_held(&SlowWriter::new(0)).await;
    let faults = w.with_outages().await;
    let mut ended = false;
    faults.set(move |call| {
        let stops = ended;
        ended |= call.starts_with("remove_hold");
        stops.then(|| Error::external("stopped"))
    });
    decides(&w, &hold, false).await.unwrap_err();
    faults.clear();
    assert_eq!(held(&w).await, []);
    assert_eq!(names(&w, KEY).await.1, [hold.cards[0].id.clone()]);
    no_note_stays(&w).await;
    assert_eq!(names(&w, KEY).await, ("rejected", vec![]));
    assert!(doc(&w, KEY).await.event.is_none());
    assert_nowhere(&w, "slow calls blocked").await;
    common::state::assert_whole(&w).await;
}

/// The forge takes no commit for some days. The owner says no in this time, and
/// upkeep cleans the old notes. Nobody has to decide about the card again. When a
/// person merges it by hand in the end, its owner hears it.
#[tokio::test]
async fn a_no_counts_as_long_as_the_card_is_in_the_pull_request() {
    no_for_days(false).await;
    no_for_days(true).await;
}

async fn no_for_days(by_hand: bool) {
    let main = SlowWriter::new(0);
    let (w, hold) = a_card_is_held(&main).await;
    let pr = released(&w, &hold).await;
    main.set("timeout", Trouble::Unsupported);
    w.flaky_forge.fail_commits.store(1000, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    let hold = held(&w).await.remove(0);
    let told = w.notices.count("hold");
    decides(&w, &hold, false).await.unwrap();
    for _ in 0..2 {
        w.clock.advance(chrono::Duration::days(4));
        w.engine.run_upkeep().await.unwrap();
        w.engine.run_review().await.unwrap();
    }
    assert_eq!(w.store.list_prs(true).await.unwrap().len(), 1);
    w.flaky_forge.fail_commits.store(0, Ordering::SeqCst);
    if by_hand {
        merge_by_hand(&w, &w.forge.get_pr(&pr).await.unwrap()).await;
    }
    all_end(&w).await;
    assert_eq!(held(&w).await, []);
    assert_eq!(w.notices.count("hold"), told);
    assert_eq!(w.notices.count("discard_too_late"), usize::from(by_hand));
    if !by_hand {
        assert_nowhere(&w, "slow calls blocked").await;
    }
    common::state::assert_whole(&w).await;
    // After that the notes have no use any more.
    w.clock.advance(chrono::Duration::days(4));
    w.engine.run_upkeep().await.unwrap();
    for notes in ["taken-back", "refused"] {
        assert_eq!(w.store.kv_list(notes).await.unwrap(), [], "{notes}");
    }
}

/// The merge bot took a card out and is about to delete its text. At this moment
/// the owner releases the card. The release finds the text still there, and puts
/// it back when it went after that.
#[tokio::test]
async fn a_release_has_its_text_also_when_the_merge_bot_deletes_it_right_then() {
    let main = SlowWriter::new(0);
    main.set("timeout", Trouble::Unsupported);
    let mut w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    })
    .await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.engine.run_pipeline().await.unwrap();
    let deletes = faults.stop_at("discard_version");
    let engine = w.engine.clone();
    let review = tokio::spawn(async move { engine.run_review().await.unwrap() });
    deletes.came().await;
    main.trouble.lock().unwrap().clear();
    let hold = held(&w).await.remove(0);
    let opens = faults.stop_at("kv_put \"opening\"");
    let (engine, id) = (w.engine.clone(), hold.id.clone());
    let release = tokio::spawn(async move {
        let admin = World::admin();
        engine.resolve_hold(&admin, &id, true, "checked").await
    });
    opens.came().await;
    deletes.go();
    review.await.unwrap();
    opens.go();
    let answer = release.await.unwrap().unwrap();
    all_end(&w).await;
    // This release did it, and not one more reading of the event.
    let pr = answer.rsplit(' ').next().unwrap();
    let pr = w.store.get_pr(pr).await.unwrap().unwrap();
    assert_eq!(pr.state, PrState::Merged);
    assert!(card(&w, &hold.cards[0].id).await.is_some());
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The comment about a card that goes to its owner gets lost. That is no reason to
/// stop: the card is out already, and its text goes.
#[tokio::test]
async fn a_lost_comment_does_not_stop_a_pass() {
    let main = SlowWriter::new(0);
    main.set("timeout", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Setup::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.flaky_forge.fail_comments.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    let errors = w.audited("error.").await;
    let errors: Vec<&str> = errors.iter().map(|e| &*e.action).collect();
    assert_eq!(errors, ["error.review.comment"]);
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.staged, []);
    let hold = held(&w).await.remove(0);
    main.trouble.lock().unwrap().clear();
    released(&w, &hold).await;
    all_end(&w).await;
    assert!(card(&w, &hold.cards[0].id).await.is_some());
    common::state::assert_whole(&w).await;
}

/// Two tools bring the same words, and their owner releases both. The first
/// release goes wrong half way. While their card is on its way, the owner says no
/// to this event after all. The other one still counts, and gives its own card.
#[tokio::test]
async fn a_no_to_one_of_two_events_does_not_stop_the_other() {
    let mut w = World::new().await;
    let faults = w.with_outages().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    w.say("slack", "t-1", "payments", MERGER).await;
    w.engine.run_pipeline().await.unwrap();
    let mut both = held(&w).await;
    both.sort_by_key(|h| h.event.as_ref().map(Event::key));
    let [first, second] = both.try_into().unwrap();
    faults.lose("remove_hold");
    decides(&w, &first, true).await.unwrap_err();
    faults.clear();
    decides(&w, &second, true).await.unwrap();
    let opens = faults.stop_at("kv_put \"opening\"");
    let engine = w.engine.clone();
    let reads = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    opens.came().await;
    assert_eq!(decides(&w, &first, false).await.unwrap(), "discarded");
    opens.go();
    assert_eq!(reads.await.unwrap().prs.len(), 1);
    all_end(&w).await;
    let card = card_of(&w, "slack:t-1").await;
    assert!(card.content.what.contains("merger"));
    assert_eq!(sources(&card), ["slack:t-1"]);
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The same with a merged card that gets the event as one more source. The card
/// stays as it is.
#[tokio::test]
async fn a_no_to_an_event_counts_while_a_merged_card_gets_it() {
    let mut w = World::new().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = held(&w).await.remove(0);
    decides(&w, &hold, true).await.unwrap();
    all_end(&w).await;
    let faults = w.with_outages().await;
    let again = format!("Hello all. {MERGER}");
    w.say("slack", "t-1", "payments", &again).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = held(&w).await.remove(0);
    faults.lose("remove_hold");
    decides(&w, &hold, true).await.unwrap_err();
    faults.clear();
    let opens = faults.stop_at("kv_put \"opening\"");
    let engine = w.engine.clone();
    let reads = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    opens.came().await;
    assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
    opens.go();
    assert_eq!(reads.await.unwrap().prs.len(), 1);
    all_end(&w).await;
    assert_eq!(sources(&card_of(&w, KEY).await), [KEY]);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// The same when the record of another event in this pull request gets lost. After
/// a while the merge bot goes on without it. The owner does not hear once more
/// about the event that they discarded.
#[tokio::test]
async fn a_no_to_an_event_counts_also_when_another_event_is_missing() {
    let mut w = World::new().await;
    w.say("google-meet", "rec-1", "payments", MERGER).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = held(&w).await.remove(0);
    w.say("github", "7", "payments", INVOICES).await;
    let faults = w.with_outages().await;
    faults.lose("remove_hold");
    decides(&w, &hold, true).await.unwrap_err();
    let opens = faults.stop_at("kv_put \"opening\"");
    let engine = w.engine.clone();
    let reads = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    opens.came().await;
    faults.clear();
    assert_eq!(decides(&w, &hold, false).await.unwrap(), "discarded");
    faults.set(|call| {
        let lost = call.starts_with("replace_source") && call.contains("key: \"github:7\"");
        lost.then(|| Error::external("connection lost"))
    });
    opens.go();
    let pr = reads.await.unwrap().prs.remove(0);
    faults.clear();
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.sources, ["github:7", KEY]);
    let waits = held_without_its_event(&w).await;
    assert_eq!(waits.cards[0].what, INVOICES);
    for _ in 0..2 {
        w.engine.run_review().await.unwrap();
    }
    assert_eq!(held(&w).await, [waits]);
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_nowhere(&w, "Northwind").await;
    comes_again(&w).await;
    assert_eq!(card_of(&w, "github:7").await.content.what, INVOICES);
    assert_eq!(held(&w).await, []);
    common::state::assert_whole(&w).await;
}

/// An event comes again while its card waits for its owner. The owner says no
/// right before the event gets on record, and the process stops right after that.
/// The next pass makes the record right.
#[tokio::test]
async fn a_record_of_a_card_that_ended_becomes_right_also_after_a_stop() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let setup = Setup {
        writer: Some(writer),
        ..people_decide()
    };
    let (mut w, hold, _) = a_card_is_held_and_its_event_comes_again(false, setup).await;
    let id = hold.cards[0].id.clone();
    let faults = w.with_outages().await;
    script.overlook(&["timeout"]);
    let writes = faults.stop_at("replace_source");
    let engine = w.engine.clone();
    let reads = tokio::spawn(async move { engine.run_pipeline().await.map(drop) });
    writes.came().await;
    decides(&w, &hold, false).await.unwrap();
    let mut written = false;
    faults.set(move |call| {
        let stops = written;
        written |= call.starts_with("replace_source");
        stops.then(|| Error::external("stopped"))
    });
    writes.go();
    let _ = reads.await.unwrap();
    faults.clear();
    assert_eq!(names(&w, "slack:t-2").await, ("carded", vec![id]));
    no_note_stays(&w).await;
    assert_eq!(names(&w, "slack:t-2").await, ("rejected", vec![]));
    assert!(doc(&w, "slack:t-2").await.event.is_none());
    assert_nowhere(&w, "vendor invoices").await;
    common::state::assert_whole(&w).await;
}

/// A filter holds an event after one of its cards was released. A reviewer refuses
/// this card once more, but the forge does not take it out. So the pull request and
/// a held item have it. Both end at the same moment. The record of the event does
/// not lead to it any more.
#[tokio::test]
async fn a_held_event_forgets_a_card_that_ended_in_two_places() {
    let decider = later("insider");
    let setup = Setup {
        decider: Some(decider.clone()),
        ..people_decide()
    };
    let (mut w, first, main) = a_card_is_held_and_its_event_comes_again(false, setup).await;
    let id = first.cards[0].id.clone();
    decider.now.store(true, Ordering::SeqCst);
    w.engine.run_pipeline().await.unwrap();
    decider.now.store(false, Ordering::SeqCst);
    assert_eq!(names(&w, "slack:t-2").await, ("held", vec![id.clone()]));
    let faults = w.with_outages().await;
    let pr = released(&w, &first).await;
    main.set("invoices", Trouble::Unsupported);
    w.flaky_forge.fail_commits.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    let mut again = held(&w).await;
    again.retain(|h| h.event.is_none());
    assert_eq!(again.len(), 1);
    w.forge.close(&pr).await.unwrap();
    // The pull request has looked at its events when it deletes this.
    let ends = faults.stop_at("discard_version");
    let engine = w.engine.clone();
    let review = tokio::spawn(async move { engine.run_review().await.unwrap() });
    ends.came().await;
    decides(&w, &again[0], false).await.unwrap();
    assert_eq!(names(&w, "slack:t-2").await, ("held", vec![id]));
    ends.go();
    review.await.unwrap();
    assert_eq!(names(&w, "slack:t-2").await, ("held", vec![]));
    common::state::assert_whole(&w).await;
}

// What a person reported about a card that never merges.

#[tokio::test]
async fn a_report_about_a_draft_goes_with_its_event() {
    let w = World::new().await;
    stop_merges(&w, true).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.cycle().await;
    let id = carded(&w, KEY).await.0.remove(0);
    let who = Actor::member("emp-1");
    let wrong = "the limit of our customer is another one";
    w.engine.flag_card(&who, &id, wrong).await.unwrap();
    ask(&w, "emp-1", KEY).await.unwrap();
    stop_merges(&w, false).await;
    w.settle().await;
    assert!(card(&w, &id).await.is_none());
    assert_eq!(w.store.kv_list("flagged").await.unwrap(), []);
}

/// Its pull request is closed before the merge bot saw the report.
#[tokio::test]
async fn a_report_about_a_card_that_never_came_does_not_stay() {
    let w = World::new().await;
    stop_merges(&w, true).await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "finance", INVOICES).await;
    w.cycle().await;
    let who = Actor::member("emp-1");
    let mut cards = Vec::new();
    for key in [KEY, "slack:t-2"] {
        let (ids, pr) = carded(&w, key).await;
        w.engine.flag_card(&who, &ids[0], "wrong").await.unwrap();
        cards.push((ids[0].clone(), pr.unwrap()));
    }
    let [(gone, pr), (waits, other)] = cards.try_into().unwrap();
    assert_ne!(pr, other);
    w.forge.close(&pr).await.unwrap();
    w.engine.run_review().await.unwrap();
    let flagged = async || {
        let all = w.store.kv_list("flagged").await.unwrap();
        all.into_iter().map(|(id, _)| id).collect::<Vec<_>>()
    };
    w.engine.run_upkeep().await.unwrap();
    assert_eq!(flagged().await.len(), 2, "its event can come again");
    w.clock.advance(chrono::Duration::days(4));
    w.engine.run_upkeep().await.unwrap();
    let left = flagged().await;
    assert_eq!(left.len(), 1, "{gone} is gone");
    assert!(left[0].starts_with(waits.as_str()), "{left:?}");
}

// Notices after the request.

#[tokio::test]
async fn no_notice_names_a_proposal_that_is_off_the_record() {
    let w = World::with(people_decide()).await;
    let idea = "We propose to move the API gateway to Northwind servers.";
    w.say("google-meet", "rec-1", "payments", idea).await;
    w.settle().await;
    assert_eq!(card_of(&w, KEY).await.pointer.status, CardStatus::Proposed);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    let before = w.notices.0.lock().unwrap().len();
    // The removal waits for a person, and the review day of the proposal passes.
    w.clock.advance(chrono::Duration::days(40));
    w.engine.run_upkeep().await.unwrap();
    let notices = w.notices.0.lock().unwrap()[before..].to_vec();
    let told = json!(notices.iter().map(|n| &n.title).collect::<Vec<_>>()).to_string();
    assert!(!told.contains("Northwind"), "{told}");
}

// Who may ask, and what the answers tell.

#[tokio::test]
async fn an_answer_does_not_tell_a_stranger_that_an_event_is_held() {
    let w = World::new().await;
    let text = "We agreed the merger with Northwind closes in March.";
    w.say("google-meet", "rec-1", "payments", text).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    let mut answers = Vec::new();
    for key in [KEY, "google-meet:rec-2"] {
        let asked = ask(&w, "emp-9", key).await;
        let read = w.engine.get_source(&reader(), key, 0, None).await;
        answers.push(format!("{asked:?} {read:?}").replace(key, "(key)"));
    }
    assert_eq!(answers[0], answers[1]);
}

// Random histories.

/// SplitMix64: the same seed gives the same history.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % sides as u64) as usize
    }

    fn pick<T: Clone>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.roll(from.len())].clone())
    }
}

/// A model that takes the topic and the value of a decision from the words
/// `topic<n>` and `value<n>`. So it never guesses how two cards relate.
#[derive(Default)]
struct Plain {
    /// It does not see that two cards say the same.
    blind: AtomicBool,
    /// It refuses this many cards, and it quotes them.
    refuses: AtomicUsize,
    /// Something that happens while the model works, after some calls.
    meanwhile: Mutex<Option<(usize, BoxFuture<'static, ()>)>>,
    /// When it reads an event again, it overlooks some decisions that have
    /// their card already. Here it sees the cards.
    overlooks: Mutex<Option<(Arc<MemoryStore>, Dice)>>,
}

/// The cards that have this event as a source: merged, held, or in an open pull
/// request.
async fn cards_with(store: &MemoryStore, event: &str) -> Vec<CardContent> {
    let about = [event.to_string()];
    let holds = store.holds_about(&about).await.unwrap();
    let mut cards: Vec<CardContent> = holds.into_iter().flat_map(|h| h.cards).collect();
    for record in store.prs_about(&about).await.unwrap() {
        for hash in record
            .staged
            .iter()
            .filter(|_| record.state == PrState::Open)
        {
            let version = store.get_version(hash).await.unwrap();
            cards.extend(version.map(|v| v.content));
        }
    }
    let doc = store.get_source(event).await.unwrap();
    if let Some(SourceOutcome::Carded { cards: ids, .. }) = doc.map(|d| d.outcome) {
        let merged = store.get_cards(&ids).await.unwrap();
        cards.extend(merged.into_iter().map(|c| c.content));
    }
    cards.retain(|c| c.source_keys().any(|key| key == event));
    cards
}

impl Plain {
    /// The decisions of an event that the model finds.
    async fn found<'a>(&self, event: &'a Event) -> Vec<&'a str> {
        let mut lines: Vec<&str> = event.content.lines().collect();
        let store = self.overlooks.lock().unwrap().as_ref().map(|o| o.0.clone());
        if let Some(store) = store {
            let cards = cards_with(&store, &event.key()).await;
            let mut overlooks = self.overlooks.lock().unwrap();
            let dice = &mut overlooks.as_mut().unwrap().1;
            lines.retain(|line| {
                let same = |c: &CardContent, name| fact(&c.what, name) == fact(line, name);
                let is_it = |c: &CardContent| same(c, "topic") && same(c, "value");
                !cards.iter().any(is_it) || dice.roll(2) == 0
            });
        }
        lines
    }

    async fn work(&self) {
        let now = {
            let mut meanwhile = self.meanwhile.lock().unwrap();
            match &mut *meanwhile {
                Some((0, _)) => meanwhile.take(),
                Some((calls, _)) => {
                    *calls -= 1;
                    None
                }
                None => None,
            }
        };
        if let Some((_, happens)) = now {
            happens.await;
        }
    }
}

fn fact<'a>(text: &'a str, name: &str) -> &'a str {
    let mut words = text.split(|c: char| !c.is_alphanumeric());
    words.find(|w| w.starts_with(name)).unwrap_or("")
}

fn number(text: &str, name: &str) -> Option<usize> {
    fact(text, name).strip_prefix(name)?.parse().ok()
}

#[async_trait]
impl Writer for Plain {
    fn id(&self) -> String {
        "test/plain".into()
    }
    fn prompt_version(&self) -> String {
        "1".into()
    }
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        self.work().await;
        let drafts = self.found(event).await.into_iter().map(|line| Draft {
            title: line.to_string(),
            what: line.to_string(),
            status: if line.contains("propose") {
                DraftStatus::Proposed
            } else {
                DraftStatus::Decided
            },
            ..Default::default()
        });
        Ok(drafts.collect())
    }
    async fn compare(&self, old: &CardContent, new: &CardContent) -> Result<Comparison> {
        self.work().await;
        let same = |name| fact(&old.what, name) == fact(&new.what, name);
        let relation = match (same("topic"), same("value")) {
            (false, _) => Relation::Different,
            (_, true) if self.blind.load(Ordering::SeqCst) => Relation::Different,
            (_, true) => Relation::Same,
            _ if new.what.contains("against") => Relation::Conflict,
            _ => Relation::Update,
        };
        Ok(Comparison {
            relation,
            rationale: String::new(),
        })
    }
    async fn verify(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
    ) -> Result<Verdict> {
        self.work().await;
        let left = self.refuses.load(Ordering::SeqCst);
        if left > 0 {
            self.refuses.store(left - 1, Ordering::SeqCst);
            return Ok(Verdict::fail(format!("nobody says {:?}", card.title)));
        }
        let lines = sources.iter().flat_map(|e| e.content.lines());
        let same = |line: &&str| {
            let same = |name| fact(line, name) == fact(&card.what, name);
            same("topic") && same("value")
        };
        let mut lines = lines.filter(same).peekable();
        if lines.peek().is_none() {
            return Ok(Verdict::fail("no source says this"));
        }
        // Nobody can turn a proposal into a decision but a source.
        let decided = lines.any(|line| !line.contains("propose"));
        assert!(
            decided || status == DraftStatus::Proposed,
            "{:?} was only proposed",
            card.title
        );
        Ok(Verdict::ok())
    }
    async fn check_orders(
        &self,
        card: &CardContent,
        status: DraftStatus,
        sources: &[Event],
        _: bool,
    ) -> Result<Verdict> {
        self.verify(card, status, sources).await
    }
    async fn check_text(&self, _: &Brief, _: bool) -> Result<Verdict> {
        self.work().await;
        Ok(Verdict::ok())
    }
    async fn summarize(&self, _: Option<&str>, below: &[Brief], _: usize) -> Result<Brief> {
        self.work().await;
        // It repeats everything that it reads.
        let all: Vec<&str> = below.iter().map(|b| b.title.as_str()).collect();
        let all = all.join(" ");
        Ok(Brief {
            title: all.chars().take(100).collect(),
            summary: all.chars().take(400).collect(),
        })
    }
    async fn review_change(&self, _: &str) -> Result<Verdict> {
        self.work().await;
        Ok(Verdict::ok())
    }
}

#[async_trait]
impl Embedder for Plain {
    fn id(&self) -> String {
        "test/plain".into()
    }
    fn dim(&self) -> usize {
        32
    }
    fn duplicate_threshold(&self) -> f32 {
        0.9
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let one = |text: &String| {
            let mut v = vec![0.0; 32];
            v[number(text, "topic").unwrap_or(31) % 32] = 1.0;
            v
        };
        Ok(texts.iter().map(one).collect())
    }
}

/// Each line of an event is a decision.
fn line_by_line(writer: &Arc<Plain>, base: Setup) -> Setup {
    let same = |name: &str| (name.to_string(), writer.clone() as Arc<dyn Writer>);
    Setup {
        writer: Some(writer.clone()),
        embedder: Some(Arc::new(Plain::default())),
        reviewers: Some(["main", "judge", "judge-2"].map(same).into()),
        ..base
    }
}

fn topic(card: &CardContent) -> Option<usize> {
    number(&card.what, "topic")
}

/// What an event of a random history says, with words that only it has. Some
/// events say two things.
#[derive(Clone, Debug)]
struct Told {
    key: String,
    /// In the text. The same text from another tool has it too.
    text: String,
    /// In a link, and the name of a person.
    own: String,
    topic: usize,
    value: usize,
    /// It disagrees, or it repeats an old text. So nobody can say which
    /// decision counts.
    unclear: bool,
    /// A person refused it.
    refused: bool,
    confirms: bool,
}

struct History {
    w: World,
    dice: Dice,
    told: Vec<Told>,
    writer: Arc<Plain>,
    /// The database goes away while the engine works.
    faults: Faults,
    /// The events that are off the record, and how many notices were out then.
    gone: Arc<Mutex<BTreeMap<String, usize>>>,
    /// A person asked to delete these cards. By topic.
    deleted: BTreeMap<usize, BTreeSet<CardId>>,
    /// Cards that a person deleted or refused. They do not come back when
    /// their event is read again.
    away: BTreeSet<CardId>,
    /// The cards in changes that a person refused. The last one can still go
    /// on at a higher level.
    said_no: BTreeMap<String, Vec<CardId>>,
    /// So many notices are read.
    heard: usize,
    /// The events that became cards, in the order in which they were read.
    read: Vec<(String, Vec<CardId>)>,
    /// Cards that say the same stand next to each other.
    vague: bool,
    topics: usize,
    values: usize,
    log: Vec<String>,
    wrong: Vec<String>,
}

impl History {
    async fn new(seed: u64) -> Self {
        let mut dice = Dice(seed);
        let writer = Arc::new(Plain::default());
        let lead = "approve: [ai:main, human:leads]";
        let base = match dice.roll(4) {
            0 => people_decide(),
            1 => with_leads(),
            2 => Setup::default().levels(&levels(&[("L0", lead), ("L1", lead)])),
            _ => Setup::default(),
        };
        // The tree is small, so upkeep splits and merges nodes too.
        let setup =
            line_by_line(&writer, base).settings("tree: { max_children: 4, min_children: 2 }");
        let w = World::with(setup).await;
        let mut other = Dice(!seed);
        if other.roll(2) == 0 {
            *writer.overlooks.lock().unwrap() = Some((w.store.clone(), other));
        }
        let mut history = Self {
            w,
            dice,
            told: vec![],
            writer,
            faults: Faults::default(),
            gone: Arc::default(),
            deleted: BTreeMap::new(),
            away: BTreeSet::new(),
            said_no: BTreeMap::new(),
            heard: 0,
            read: vec![],
            vague: false,
            topics: 0,
            values: 0,
            log: vec![],
            wrong: vec![],
        };
        history.restart().await;
        history
    }

    fn note(&mut self, text: impl Into<String>) {
        self.log.push(text.into().replace('\n', " / "));
    }

    fn new_topic(&mut self) -> usize {
        self.topics += 1;
        self.topics
    }

    /// A decision about a new topic, or about one that came before.
    fn decide(&mut self, key: &str, own: &str, n: usize) -> (String, Told) {
        self.values += 1;
        let mut value = self.values;
        let old = self.dice.pick(&self.told);
        let kind = self.dice.roll(8);
        let (topic, says) = match (kind, &old) {
            (0 | 1, _) | (_, None) => (self.new_topic(), "We decided"),
            // The confidential filter holds it.
            (2, _) => (self.new_topic(), "We decided the merger,"),
            (3, Some(old)) => (old.topic, "We changed"),
            (4, Some(old)) => (old.topic, "We are against it:"),
            (5, Some(old)) => (old.topic, "We propose"),
            (_, Some(old)) => {
                value = old.value;
                (old.topic, "Again,")
            }
        };
        let text = format!("text{n}x");
        let content = format!("{says} payment topic{topic} value{value} {text}.");
        let told = Told {
            key: key.to_string(),
            text,
            own: own.to_string(),
            topic,
            value,
            unclear: matches!(kind, 4 | 5),
            refused: false,
            confirms: false,
        };
        (content, told)
    }

    async fn tell(&mut self) {
        let n = self.told.len();
        let source = ["slack", "zoom", "github"][self.dice.roll(3)];
        let (key, own) = (format!("{source}:e-{n}"), format!("own{n}x"));
        let old = self.dice.pick(&self.told).filter(|old| !old.confirms);
        let kind = self.dice.roll(8);
        let (mut content, mut told) = (String::new(), Vec::new());
        if let Some(old) = old.filter(|_| kind == 0) {
            // The same text from another tool.
            let doc = self.w.store.get_source(&old.key).await.unwrap();
            let Some(event) = doc.and_then(|d| d.event) else {
                return;
            };
            content = event.content;
            told.extend(self.told.iter().filter(|t| t.key == old.key).cloned());
            for told in &mut told {
                (told.key, told.own) = (key.clone(), own.clone());
                (told.unclear, told.refused) = (true, false);
            }
        } else {
            for i in 0..if kind < 3 { 2 } else { 1 } {
                let (says, next) = self.decide(&key, &own, n + i);
                if told.iter().all(|t: &Told| t.topic != next.topic) {
                    content = format!("{content}\n{says}").trim().to_string();
                    told.push(next);
                }
            }
        }
        let mut event = of(&self.w, &key, &["emp-1", &own], &content);
        event.links = vec![Link::new(source, format!("https://files.example/{own}"))];
        event.team = Some(["payments", "platform"][self.dice.roll(2)].into());
        self.note(format!("{key} ({:?}): {content}", event.team));
        self.submit(&Actor::system("connector"), event).await;
        self.told.extend(told);
    }

    /// A source system tries again when the queue or the database is away.
    async fn submit(&self, who: &Actor, event: Event) {
        while let Err(e) = self.w.engine.submit(who, event.clone()).await {
            assert!(e.is_retryable(), "{e}");
            self.faults.clear();
        }
        self.w.clock.advance(chrono::Duration::minutes(1));
    }

    /// The merged cards of the events so far.
    async fn cards(&self) -> Vec<(CardId, Told)> {
        let mut out = Vec::new();
        for told in &self.told {
            let doc = self.w.store.get_source(&told.key).await.unwrap();
            let Some(SourceOutcome::Carded { cards, .. }) = doc.map(|d| d.outcome) else {
                continue;
            };
            for id in cards {
                let card = card(&self.w, &id).await;
                if card.is_some_and(|c| topic(&c.content) == Some(told.topic)) {
                    out.push((id, told.clone()));
                }
            }
        }
        out
    }

    async fn confirm(&mut self) {
        let cards = self.cards().await;
        let Some((id, about)) = self.dice.pick(&cards) else {
            return;
        };
        let n = self.told.len();
        let own = format!("own{n}x");
        let key = format!("harness:confirm-{id}-{n}");
        let mut event = confirmation(&self.w, &key, &id);
        event.content = format!("{own} confirms {id}.");
        self.note(format!("{key}: {own} confirms {id}"));
        self.submit(&Actor::member(&own), event).await;
        self.told.push(Told {
            key,
            text: format!("text{n}x"),
            own,
            unclear: true,
            refused: false,
            confirms: true,
            ..about
        });
    }

    async fn ask(&mut self) {
        let Some(told) = self.dice.pick(&self.told) else {
            return;
        };
        // The person tries again when it did not work.
        let mut answer = ask(&self.w, "emp-1", &told.key).await;
        if answer.is_err() {
            self.note(format!("off the record: {}: {answer:?}", told.key));
            self.faults.clear();
            answer = ask(&self.w, "emp-1", &told.key).await;
        }
        self.note(format!("off the record: {}: {}", told.key, answer.unwrap()));
        let now = self.w.notices.0.lock().unwrap().len();
        self.gone.lock().unwrap().entry(told.key).or_insert(now);
    }

    /// The same, but the models work at that moment.
    async fn ask_meanwhile(&mut self) {
        let Some(told) = self.dice.pick(&self.told) else {
            return;
        };
        let (engine, notices) = (self.w.engine.clone(), self.w.notices.clone());
        let (gone, key) = (self.gone.clone(), told.key.clone());
        let faults = self.faults.clone();
        let kind = self.dice.roll(4);
        let ask = async move {
            let (source, id) = key.split_once(':').unwrap();
            let who = Actor::member("emp-1");
            while engine.off_the_record(&who, source, id).await.is_err() {
                faults.clear();
            }
            let now = notices.0.lock().unwrap().len();
            gone.lock().unwrap().entry(key).or_insert(now);
            if kind == 0 {
                // Another process merges while this one writes summaries.
                for _ in 0..3 {
                    _ = engine.run_review().await;
                }
            }
        };
        let calls = self.dice.roll(6);
        *self.writer.meanwhile.lock().unwrap() = Some((calls, Box::pin(ask)));
        self.note(format!("after {calls} calls: off the record: {}", told.key));
        if kind == 0 {
            self.upkeep().await;
        }
        if kind % 2 == 1 {
            self.pipeline().await;
        }
        if kind > 1 {
            self.review().await;
        }
        let late = self.writer.meanwhile.lock().unwrap().take().is_some();
        self.note(format!("it happened: {}", !late));
    }

    async fn stranger(&mut self) {
        let Some(told) = self.dice.pick(&self.told) else {
            return;
        };
        let doc = self.w.store.get_source(&told.key).await.unwrap();
        let known = doc.is_some_and(|d| d.event.is_some());
        let answer = ask(&self.w, "emp-9", &told.key).await;
        self.note(format!("a stranger asks for {}: {answer:?}", told.key));
        let away = answer.as_ref().is_err_and(Error::is_retryable);
        if !away && known != matches!(answer, Err(Error::Denied(_))) {
            self.wrong.push(format!("{}: {answer:?}", told.key));
        }
    }

    async fn delete(&mut self) {
        let cards = self.cards().await;
        let Some((id, about)) = self.dice.pick(&cards) else {
            return;
        };
        let who = Actor::member("emp-1");
        let pr = self.w.engine.request_deletion(&who, &id, "wrong").await;
        self.note(format!("delete {id}: {pr:?}"));
        self.deleted.entry(about.topic).or_default().insert(id);
    }

    async fn decide_holds(&mut self) {
        for hold in self.w.store.list_holds().await.unwrap() {
            let yes = self.dice.roll(2) == 0;
            let admin = World::admin();
            for _ in 0..2 {
                let done = self.w.engine.resolve_hold(&admin, &hold.id, yes, "checked");
                let done = done.await;
                self.note(format!("hold {}: {yes}: {done:?}", hold.id));
                if done.is_ok() {
                    break;
                }
                self.faults.clear();
            }
            for held in &hold.cards {
                if yes {
                    self.away.remove(&held.id);
                } else if card(&self.w, &held.id).await.is_none() {
                    self.away.insert(held.id.clone());
                }
            }
            let mut keys = hold.sources;
            keys.extend(hold.event.map(|e| e.key()));
            // An event that is read again is not in `sources`, but its card names it.
            let named = hold.cards.iter().flat_map(CardContent::source_keys);
            keys.extend(named.map(String::from));
            let about: Vec<_> = hold.cards.iter().filter_map(topic).collect();
            let held = |t: &&mut Told| {
                keys.contains(&t.key) && (about.is_empty() || about.contains(&t.topic))
            };
            for told in self.told.iter_mut().filter(held) {
                told.refused |= !yes;
                // Nobody compares a released card with the others.
                told.unclear |= !hold.cards.is_empty();
            }
        }
    }

    async fn vote(&mut self, all: bool) {
        for pr in self.w.forge.open_prs().await.unwrap() {
            if all || self.dice.roll(3) > 0 {
                let who = lead();
                let why = self.quote(&pr.id).await;
                let done = self.w.engine.approve_change(&who, &pr.id, true, &why);
                if done.await.is_ok() {
                    self.note(format!("vote for {}", pr.id));
                }
            }
        }
    }

    /// Who votes can quote the events of a pull request.
    async fn quote(&self, pr: &str) -> String {
        let record = self.w.store.get_pr(pr).await.unwrap();
        let events = record.map(|r| r.sources).unwrap_or_default();
        let told = self.told.iter().filter(|t| events.contains(&t.key));
        let words: Vec<&str> = told.map(|t| t.own.as_str()).collect();
        format!("yes, {}", words.join(" "))
    }

    /// An open pull request that the merge bot knows.
    async fn open_change(&mut self) -> Option<PrRecord> {
        let open = self.w.store.list_prs(true).await.unwrap();
        let open = open.into_iter().filter(|r| r.state == PrState::Open);
        self.dice.pick(&open.collect::<Vec<_>>())
    }

    /// The same. When there is none, somebody waits for the next one.
    async fn next_change(&mut self) -> Option<PrRecord> {
        if let Some(pr) = self.open_change().await {
            return Some(pr);
        }
        self.pipeline().await;
        self.open_change().await
    }

    async fn close_by_hand(&mut self) {
        let Some(pr) = self.open_change().await else {
            return;
        };
        if self.w.forge.get_pr(&pr.id).await.unwrap().state != PrState::Open {
            // A person merged it before.
            return;
        }
        self.note(format!("a person closes {}: {}", pr.id, pr.title));
        self.w.forge.close(&pr.id).await.unwrap();
        if pr.replaced_by.is_some() {
            // The merge bot could not close it. Its cards are in another one.
            return;
        }
        self.refused(&pr).await;
        // The owner of a card can have released it before. Then it has its own
        // pull request, and this one is only the rest.
        let released = self.released().await;
        let new = self.new_cards(&pr).await.into_iter();
        self.away.extend(new.filter(|id| !released.contains(id)));
    }

    /// A person said no to everything in this pull request. An event that is
    /// read again is not in `sources` any more, but it can still have a card.
    async fn refused(&mut self, pr: &PrRecord) {
        let mut events: BTreeSet<String> = pr.sources.iter().cloned().collect();
        for hash in &pr.staged {
            let version = self.w.store.get_version(hash).await.unwrap();
            let keys = version.iter().flat_map(|v| v.content.source_keys());
            events.extend(keys.map(String::from));
        }
        for told in &mut self.told {
            told.refused |= events.contains(&told.key);
        }
    }

    /// The cards that their owners released, and that are not merged yet.
    async fn released(&self) -> BTreeSet<CardId> {
        let open = self.w.store.list_prs(true).await.unwrap();
        let is_release = |f: &String| f.starts_with("releases:");
        let mut cards = BTreeSet::new();
        for pr in open.iter().filter(|pr| pr.flags.iter().any(is_release)) {
            cards.extend(self.new_cards(pr).await);
        }
        cards
    }

    /// The cards that a pull request brings.
    async fn new_cards(&self, pr: &PrRecord) -> Vec<CardId> {
        let mut new = Vec::new();
        for hash in &pr.staged {
            let version = self.w.store.get_version(hash).await.unwrap();
            if let Some(id) = version.map(|v| v.content.id)
                && card(&self.w, &id).await.is_none()
            {
                new.push(id);
            }
        }
        new
    }

    /// A lead says no. The next level can want a second no.
    async fn refuse(&mut self) {
        let Some(pr) = self.next_change().await else {
            return;
        };
        let new = self.new_cards(&pr).await;
        let engine = &self.w.engine;
        let no = engine.approve_change(&lead(), &pr.id, false, "no").await;
        let fits = !matches!(no, Err(Error::Denied(_) | Error::Conflict(_)));
        self.note(format!("a lead says no to {}: {}: {no:?}", pr.id, pr.title));
        if fits {
            self.refused(&pr).await;
            self.said_no.insert(pr.id, new);
        }
    }

    /// Somebody who was there says that a new card is wrong. Its owner decides.
    async fn report(&mut self) {
        let Some(pr) = self.next_change().await else {
            return;
        };
        let new = self.new_cards(&pr).await;
        let Some(id) = self.dice.pick(&new) else {
            return;
        };
        let who = Actor::member("emp-1");
        let done = self.w.engine.flag_card(&who, &id, "wrong").await;
        self.note(format!("a report about {id} in {}: {done:?}", pr.id));
    }

    async fn merge_by_hand(&mut self) {
        let Some(pr) = self.open_change().await else {
            return;
        };
        let Ok(seen) = self.w.forge.get_pr(&pr.id).await else {
            return;
        };
        let done = self.w.forge.merge(&seen, "by hand").await;
        self.note(format!("a person merges {}: {}: {done:?}", pr.id, pr.title));
    }

    /// The next call of the forge or of the queue fails, or a reviewer refuses
    /// the next cards.
    async fn trouble(&mut self) {
        let what = self.dice.roll(12);
        let forge = &self.w.flaky_forge;
        let next = match what {
            0 => &forge.fail_opens,
            1 => &forge.lose_open_answers,
            2 => &forge.fail_closes,
            3 => &forge.lose_close_answers,
            4 => &self.w.flaky_queue.fail_acks,
            5 => &self.w.flaky_queue.fail_publishes,
            6 => &forge.fail_commits,
            7 => &forge.lose_commit_answers,
            8 => &forge.fail_comments,
            _ => {
                self.writer.refuses.store(what - 8, Ordering::SeqCst);
                self.note(format!("a reviewer refuses {} cards", what - 8));
                return;
            }
        };
        next.store(1, Ordering::SeqCst);
        self.note(format!("trouble {what}"));
    }

    /// The process starts again.
    async fn restart(&mut self) {
        self.faults.clear();
        let store = FlakyStore {
            inner: self.w.store.clone(),
            faults: self.faults.clone(),
        };
        self.w.restart(Arc::new(store)).await;
        self.note("restart");
    }

    /// The database goes away during the next step: after some calls, for a
    /// moment or for longer.
    fn outage(&mut self) {
        let soon = self.dice.roll(2) == 0;
        let after = self.dice.roll(if soon { 12 } else { 150 });
        let calls = [1, 4, 1000][self.dice.roll(3)];
        let mut n = 0;
        self.faults.set(move |_| {
            n += 1;
            let away = (after..after + calls).contains(&n);
            away.then(|| Error::external("the database is away"))
        });
        self.note(format!(
            "the database is away after {after} calls, {calls}x"
        ));
    }

    // The workers. Each one says if something moved.

    async fn pipeline(&mut self) -> bool {
        let p = self.w.engine.run_pipeline().await;
        self.note(format!("pipeline: {p:?}"));
        for told in &self.told {
            let doc = self.w.store.get_source(&told.key).await.unwrap();
            let Some(SourceOutcome::Carded { cards, .. }) = doc.map(|d| d.outcome) else {
                continue;
            };
            let read = (told.key.clone(), cards);
            if !self.read.contains(&read) {
                self.read.retain(|(key, _)| *key != told.key);
                self.read.push(read);
            }
        }
        p.is_err() || p.is_ok_and(|p| p.events > 0)
    }

    async fn review(&mut self) -> bool {
        let r = self.w.engine.run_review().await;
        self.note(format!("review: {r:?}"));
        let notices = self.w.notices.0.lock().unwrap().split_off(self.heard);
        for notice in &notices {
            // A person merged it before its owner said no.
            if notice.kind == "discard_too_late" {
                let card = notice.detail["card"].clone();
                self.away.remove(&serde_json::from_value(card).unwrap());
            }
        }
        self.heard += notices.len();
        self.w.notices.0.lock().unwrap().extend(notices);
        if !self.deleted.is_empty() {
            let cards = self.cards_in_git().await.into_values();
            let gone = cards.filter(|p| p.note.as_deref() == Some("deletion-request"));
            self.away.extend(gone.map(|p| p.id));
        }
        for (id, cards) in self.said_no.clone() {
            // The owner decides about a card that an event brought. A card that
            // its owner let through ends here.
            let mut pr = self.w.store.get_pr(&id).await.unwrap().unwrap();
            while let Some(next) = &pr.replaced_by {
                // The change goes on there, with all votes. A later yes of the same
                // person counts more than the no.
                pr = self.w.store.get_pr(next).await.unwrap().unwrap();
            }
            if pr.state == PrState::Closed && pr.kind == PrKind::Admin {
                self.away.extend(cards);
            }
            if pr.state != PrState::Open {
                self.said_no.remove(&id);
            }
        }
        r.is_err()
            || r.is_ok_and(|r| {
                !(r.merged.is_empty() && r.rejected.is_empty() && r.rebuilt.is_empty())
            })
    }

    async fn upkeep(&mut self) -> bool {
        let u = self.w.engine.run_upkeep().await;
        self.note(format!("upkeep: {u:?}"));
        u.is_err() || u.is_ok_and(|u| !u.prs.is_empty())
    }

    async fn step(&mut self) {
        if self.dice.roll(5) == 0 {
            self.outage();
        }
        self.act().await;
        self.faults.clear();
    }

    async fn act(&mut self) {
        match self.dice.roll(33) {
            0..=6 => self.tell().await,
            7 => {
                self.vague = true;
                self.writer.blind.store(true, Ordering::SeqCst);
                self.pipeline().await;
                self.review().await;
                self.writer.blind.store(false, Ordering::SeqCst);
            }
            8 => _ = self.pipeline().await,
            9..=10 => {
                if self.dice.roll(2) == 0 {
                    self.vote(false).await;
                }
                self.review().await;
            }
            11 => {
                self.pipeline().await;
                self.review().await;
            }
            12 => _ = self.upkeep().await,
            13 => self.vote(false).await,
            14 => self.w.redeliver().await,
            15..=16 => self.ask().await,
            17 => self.stranger().await,
            18 => self.delete().await,
            19..=20 => self.ask_meanwhile().await,
            21 => self.decide_holds().await,
            22 => self.confirm().await,
            23..=24 => self.trouble().await,
            25 => self.restart().await,
            26 => self.close_by_hand().await,
            27 => self.merge_by_hand().await,
            28..=29 => self.refuse().await,
            30..=31 => self.report().await,
            _ => self.w.clock.advance(chrono::Duration::hours(3)),
        }
    }

    /// Everybody does their work until nothing moves any more.
    async fn quiet(&mut self) {
        self.note("everybody works");
        for _ in 0..40 {
            // The merge bot can wait an hour for an event that is not on record.
            self.w.clock.advance(chrono::Duration::minutes(3));
            self.vote(true).await;
            self.decide_holds().await;
            self.w.redeliver().await;
            let mut moved = self.pipeline().await;
            moved |= self.review().await;
            moved |= self.upkeep().await;
            // A request can still wait because the forge was busy.
            let todo = self.w.store.kv_list("otr.todo").await.unwrap();
            moved |= todo.iter().any(|(_, r)| r["refused"] == json!(false));
            if !moved
                && self.w.forge.open_prs().await.unwrap().is_empty()
                && self.w.queue.depth().await.unwrap() == 0
            {
                return;
            }
        }
        self.wrong.push("it does not come to rest".into());
        for record in self.w.store.list_prs(true).await.unwrap() {
            let says = self.w.forge.comments(&record.id);
            let info = self.w.forge.get_pr(&record.id).await.unwrap();
            self.note(format!("waits: {record:?}\n    {info:?}\n    {says:?}"));
        }
    }

    async fn run(seed: u64) -> Self {
        let mut h = Self::new(seed).await;
        for _ in 0..18 {
            h.step().await;
        }
        h.quiet().await;
        // What a person refused stays until somebody asks again.
        let gone: Vec<String> = h.gone.lock().unwrap().keys().cloned().collect();
        for key in gone {
            ask(&h.w, "emp-1", &key).await.unwrap();
        }
        h.quiet().await;
        h.check().await;
        h
    }

    async fn check(&mut self) {
        for (key, _) in self.w.store.kv_list("otr.todo").await.unwrap() {
            self.wrong.push(format!("{key} is not done"));
        }
        if self.w.queue.depth().await.unwrap() > 0 {
            self.wrong.push("the queue is not empty".into());
        }
        let cards = self.cards_in_git().await;
        self.check_relations(&cards);
        for id in &self.away {
            if cards.get(id).is_some_and(|p| !p.deleted) {
                self.wrong.push(format!("{id} came back"));
            }
        }
        let mut unclear = BTreeSet::new();
        for told in self.told.clone() {
            self.check_event(&told, &cards, &mut unclear).await;
        }
        if !self.vague {
            for topic in 1..=self.topics {
                if !unclear.contains(&topic) {
                    self.check_topic(topic, &cards).await;
                }
            }
        }
    }

    async fn cards_in_git(&self) -> BTreeMap<CardId, Pointer> {
        let forge = &self.w.forge;
        let head = forge.head().await.unwrap().unwrap();
        let mut cards = BTreeMap::new();
        for (path, _) in forge.list(&head).await.unwrap() {
            if path.ends_with("cards.jsonl") {
                let file = forge.read(&head, &path).await.unwrap().unwrap();
                let file = CardsFile::parse(&file).unwrap();
                cards.extend(file.iter().map(|p| (p.id.clone(), p.clone())));
            }
        }
        cards
    }

    fn check_relations(&mut self, cards: &BTreeMap<CardId, Pointer>) {
        let gone = |id: &CardId| cards.get(id).is_none_or(|c| c.deleted);
        for p in cards.values().filter(|p| !p.deleted) {
            for id in p.conflicts_with.iter().filter(|id| gone(id)) {
                let wrong = format!("{} disagrees with {id}, which is deleted", p.id);
                self.wrong.push(wrong);
            }
            if let Some(id) = p.superseded_by.as_ref().filter(|id| gone(id)) {
                // After a deletion request the old decision stays old. A
                // duplicate and a card of another event do not.
                let why = cards.get(id).and_then(|c| c.note.as_deref());
                if why == Some("off-the-record") || p.note.is_some() {
                    let wrong = format!("{} is replaced by {id}, which is deleted", p.id);
                    self.wrong.push(wrong);
                }
            }
        }
    }

    /// Nothing is left of an event that somebody took away. Everything is
    /// there of an event that nobody took away.
    async fn check_event(
        &mut self,
        told: &Told,
        cards: &BTreeMap<CardId, Pointer>,
        unclear: &mut BTreeSet<usize>,
    ) {
        let name = &told.key;
        let doc = self.w.store.get_source(name).await.unwrap();
        let outcome = doc.map(|d| d.outcome);
        let own = match &outcome {
            Some(SourceOutcome::Carded { cards, .. }) => cards.as_slice(),
            _ => &[],
        };
        let gone = self.gone.lock().unwrap().clone();
        let since = gone.get(name).copied();
        let is_deleted = |c: &CardId| cards.get(c).is_some_and(|c| c.deleted);
        let deleted = !own.is_empty() && own.iter().all(is_deleted);
        let asked = self.deleted.contains_key(&told.topic);
        if told.unclear || told.refused || deleted || asked {
            unclear.insert(told.topic);
        }
        if since.is_some() || deleted {
            // Nobody knows the people of an event that was refused or deleted
            // before. So a request of one of them comes too late.
            let off = self.w.store.kv_get("otr", name).await.unwrap().is_some();
            let mut words = vec![&told.own];
            let mut others = self.told.iter();
            let others =
                others.any(|t| t.key != *name && t.text == told.text && !gone.contains_key(&t.key));
            if !others {
                words.push(&told.text);
            }
            let notices = self.w.notices.0.lock().unwrap().clone();
            let notices = &notices[since.unwrap_or(notices.len())..];
            for word in words {
                for place in traces(&self.w, word).await {
                    // The record of a pull request has the nodes that Git has.
                    // It also has who sent the event, as Git does, until the
                    // event is off the record. For a week the store counts the
                    // cards that somebody added. The audit log says who did
                    // something and why, and a comment says why a card was
                    // refused.
                    let record = place.starts_with("store.prs");
                    let audit = place.starts_with("store.audit");
                    let stays = record && place.contains(".node.")
                        || record && !off && place.contains(".author: ")
                        || place.starts_with("store.counters: the key authorcards:")
                        || audit && (place.contains(".actor: ") || place.contains(".reason: "))
                        || (audit || place.contains("comments")) && place.contains("nobody says");
                    if !stays {
                        self.wrong.push(format!("{name} is gone, but {place}"));
                    }
                }
                let told = notices
                    .iter()
                    .filter(|n| json!(n).to_string().contains(word));
                self.wrong
                    .extend(told.map(|n| format!("{name} is gone, but a notice says {n:?}")));
            }
            return;
        }
        if deleted {
            return;
        }
        for hold in self.w.store.list_holds().await.unwrap() {
            let mut keys = hold.cards.iter().flat_map(CardContent::source_keys);
            if keys.any(|key| key == name) {
                self.wrong.push(format!("{name} is still held"));
                return;
            }
        }
        // The other thing that the event says can still have its card.
        let two = self.told.iter().filter(|t| t.key == *name).count() == 2;
        // Nobody can confirm a card that is gone.
        let mut confirmed = cards.values().filter(|c| name.contains(c.id.as_str()));
        let nothing_to_confirm = told.confirms && confirmed.any(|c| c.deleted);
        let mut found = told.refused && (two || own.is_empty());
        found |= nothing_to_confirm && own.is_empty();
        // When the event is read again, it does not name the deleted card.
        let mut asked_for = self.deleted.get(&told.topic).into_iter().flatten();
        found |= two && asked_for.any(is_deleted);
        for id in own {
            // The newest card of a chain, or one before it, names the event.
            let mut at = card(&self.w, id).await;
            while let Some(c) = at {
                found |= told.confirms
                    || topic(&c.content) == Some(told.topic)
                        && c.content.source_keys().any(|key| key == name);
                at = match &c.pointer.superseded_by {
                    Some(next) => card(&self.w, next).await,
                    None => None,
                };
            }
        }
        if !found {
            self.wrong.push(format!("{name} is lost: {outcome:?}"));
        }
    }

    /// The decision that was made last counts, and no other one.
    async fn check_topic(&mut self, topic: usize, cards: &BTreeMap<CardId, Pointer>) {
        let gone = self.gone.lock().unwrap().clone();
        let about = |t: &&Told| t.topic == topic && !gone.contains_key(&t.key);
        let said = self.told.iter().rfind(about);
        // What counts when an event is read after a newer one: see graph.rs.
        let mut read = self.read.iter().rev();
        let read = read.find_map(|(key, _)| self.told.iter().filter(about).find(|t| t.key == *key));
        let last: BTreeSet<usize> = [said, read]
            .into_iter()
            .flatten()
            .map(|t| t.value)
            .collect();
        let mut now = Vec::new();
        for p in cards
            .values()
            .filter(|p| !p.deleted && p.status == CardStatus::Active)
        {
            let what = card(&self.w, &p.id).await.unwrap().content.what;
            if number(&what, "topic") == Some(topic) {
                now.extend(number(&what, "value"));
            }
        }
        let fits = match now[..] {
            [] => last.is_empty(),
            [now] => last.contains(&now),
            _ => false,
        };
        if !fits {
            self.wrong
                .push(format!("topic{topic}: value {now:?} counts, not {last:?}"));
        }
    }

    /// What happened, for a person who looks for the reason.
    async fn story(mut self) -> String {
        for line in common::state::done(&self.w).await {
            self.note(line);
        }
        for p in self.cards_in_git().await.values() {
            self.note(format!("card: {}", json!(p)));
        }
        format!("{}\n{}", self.wrong.join("\n"), self.log.join("\n  "))
    }
}

/// `YGG_TEST_EXPLORE=300` tries 300 histories. `YGG_TEST_SEED=17` tries only
/// this one. Both together try 300 histories from 17 on.
#[test]
fn random_histories_leave_no_text_and_lose_no_decision() {
    let var = |name: &str| std::env::var(name).ok().map(|v| v.parse::<u64>().unwrap());
    let (first, count) = (var("YGG_TEST_SEED"), var("YGG_TEST_EXPLORE"));
    let count = count.unwrap_or(if first.is_some() { 1 } else { 12 });
    let first = first.unwrap_or(0);
    let seeds: Vec<u64> = (first..first + count).collect();
    let next = AtomicUsize::new(0);
    let wrong = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                while let Some(seed) = seeds.get(next.fetch_add(1, Ordering::SeqCst)) {
                    let rt = tokio::runtime::Builder::new_current_thread();
                    let rt = { rt }.enable_all().build().unwrap();
                    rt.block_on(async {
                        let history = History::run(*seed).await;
                        if !history.wrong.is_empty() {
                            let story = history.story().await;
                            wrong.lock().unwrap().push(format!("seed {seed}: {story}"));
                        }
                    });
                }
            });
        }
    });
    let wrong = wrong.into_inner().unwrap();
    assert!(
        wrong.is_empty(),
        "{} of {} histories end wrong\n\n{}",
        wrong.len(),
        seeds.len(),
        wrong.join("\n\n")
    );
}
