//! Text that must be gone. After an event is taken off the record, and after a
//! card is deleted, nothing of it is left: not in the store, not in a pull
//! request, not in a notice that goes out later. What other events said stays.

mod common;

use async_trait::async_trait;
use common::flaky::{Faults, FlakyStore};
use common::*;
use futures::future::{BoxFuture, join_all};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use ygg_core::card::{CardContent, CardRecord, CardStatus, Draft, DraftStatus, Pointer};
use ygg_core::event::{Event, HintAction, Hints, Link};
use ygg_core::ids::NodeId;
use ygg_core::ports::{
    AuditQuery, Brief, Comparison, Embedder, Forge, HoldReason, Merged, NewPr, PrInfo, PrRecord,
    PrState, Queue, Relation, SourceOutcome, Store, Verdict, Writer,
};
use ygg_core::repo::{CardsFile, FileChange};
use ygg_core::{CardId, Error, Result};
use ygg_engine::Actor;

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
    w.settle().await;
    w.clock.advance(chrono::Duration::hours(5));
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.settle().await;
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
    assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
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
    assert_eq!(w.store.kv_list("freed").await.unwrap(), []);
}

#[tokio::test]
async fn a_deleted_card_does_not_stay_in_a_hold() {
    let main = SlowWriter::new(0);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    // The reviewer does not see that the second source says the same. So the
    // card with the new link waits for its owner.
    main.set("timeout", Trouble::Unsupported);
    w.say("slack", "t-9", "payments", AGAIN).await;
    w.settle().await;
    main.trouble.lock().unwrap().clear();
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!(holds[0].cards[0].id, id);

    let who = Actor::member("emp-1");
    let gone = w.engine.request_deletion(&who, &id, "privacy request");
    gone.await.unwrap();
    w.settle().await;
    assert!(card(&w, &id).await.is_none());
    assert_nowhere(&w, "slow calls blocked").await;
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
    for release in [true, false] {
        let mut w = World::new().await;
        let faults = w.with_outages().await;
        // The pull request is there. Then the database goes away for longer
        // than the merge bot waits for the event.
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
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
    let w = World::new().await;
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
    let key = format!("harness:{event}");
    let mut event = of(w, &key, &[], "I confirm this, I was there.");
    event.links.clear();
    event.hints = Some(Hints {
        action: HintAction::Confirm,
        card: Some(id.clone()),
        ..Default::default()
    });
    let who = Actor::member("emp-8");
    w.engine.submit(&who, event).await.unwrap();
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

/// The sweep merges two cards, and a reviewer refuses the new text, which names
/// the events of both. So it is held. Then one of the two cards is deleted.
/// After that the owner says no to the held text, or nobody decides in time, or
/// the owner says yes and a person closes the pull request.
#[tokio::test]
async fn a_held_merge_of_two_cards_does_not_keep_the_event_of_a_deleted_one() {
    let people = "approve: [ai:main, human:leads]";
    let people = levels(&[("L1", people), ("L2", people), ("L3", people)]);
    for end in ["no", "too late", "yes and closed"] {
        let main = SlowWriter::new(0);
        let setup = Setup {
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

        let admin = World::admin();
        let gone = w.engine.request_deletion(&admin, &id, "privacy request");
        gone.await.unwrap();
        approve_all(&w).await;
        assert!(card(&w, &id).await.is_none());
        // The reviewers need it when the owner releases the card.
        assert!(doc(&w, "slack:t-9").await.event.is_some());
        if end == "too late" {
            for hours in [168, 2] {
                w.clock.advance(chrono::Duration::hours(hours));
                w.engine.run_upkeep().await.unwrap();
            }
        } else {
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
        assert!(w.store.list_holds().await.unwrap().is_empty());
        let left = doc(&w, "slack:t-9").await;
        assert!(left.event.is_none(), "{end}: {left:?}");
        assert!(matches!(left.outcome, SourceOutcome::Carded { .. }));
        assert!(doc(&w, KEY).await.event.is_some(), "its card is there");
    }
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

/// A leaf with two cards, and its summary tells about both. One of them goes.
async fn a_summary_has_to_change() -> (World, [NodeId; 2]) {
    let (w, nodes) = small_tree().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    write_summaries(&w, &nodes).await;
    assert!(summaries(&w, &nodes)[0].contains("canary"));
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    (w, nodes)
}

fn assert_no_canary(w: &World, nodes: &[NodeId]) {
    let after = summaries(w, nodes);
    assert!(after.iter().all(|s| !s.contains("canary")), "{after:?}");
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
}

impl Plain {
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
        let drafts = event.content.lines().map(|line| Draft {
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
        let base = match dice.roll(3) {
            0 => people_decide(),
            _ => Setup::default(),
        };
        // The tree is small, so upkeep splits and merges nodes too.
        let setup =
            line_by_line(&writer, base).settings("tree: { max_children: 4, min_children: 2 }");
        let mut history = Self {
            w: World::with(setup).await,
            dice,
            told: vec![],
            writer,
            faults: Faults::default(),
            gone: Arc::default(),
            deleted: BTreeMap::new(),
            away: BTreeSet::new(),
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
        for told in &mut self.told {
            told.refused |= pr.sources.contains(&told.key);
        }
        for hash in &pr.staged {
            let version = self.w.store.get_version(hash).await.unwrap();
            if let Some(id) = version.map(|v| v.content.id)
                && card(&self.w, &id).await.is_none()
            {
                self.away.insert(id);
            }
        }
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
        let what = self.dice.roll(9);
        let forge = &self.w.flaky_forge;
        let next = match what {
            0 => &forge.fail_opens,
            1 => &forge.lose_open_answers,
            2 => &forge.fail_closes,
            3 => &forge.lose_close_answers,
            4 => &self.w.flaky_queue.fail_acks,
            5 => &self.w.flaky_queue.fail_publishes,
            _ => {
                self.writer.refuses.store(what - 5, Ordering::SeqCst);
                self.note(format!("a reviewer refuses {} cards", what - 5));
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
        if !self.deleted.is_empty() {
            let cards = self.cards_in_git().await.into_values();
            let gone = cards.filter(|p| p.note.as_deref() == Some("deletion-request"));
            self.away.extend(gone.map(|p| p.id));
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
        match self.dice.roll(29) {
            0..=6 => self.tell().await,
            7 => {
                self.vague = true;
                self.writer.blind.store(true, Ordering::SeqCst);
                self.pipeline().await;
                self.review().await;
                self.writer.blind.store(false, Ordering::SeqCst);
            }
            8 => _ = self.pipeline().await,
            9..=10 => _ = self.review().await,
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
