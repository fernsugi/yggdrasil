//! Off the record: the people of an event can take it out of the memory
//! before it arrives, while it is processed, and after its cards are merged.

mod common;

use common::state::{assert_whole, merge_by_hand};
use common::*;
use std::sync::atomic::Ordering;
use ygg_core::Error;
use ygg_core::card::CardStatus;
use ygg_core::event::{HintAction, Hints};
use ygg_core::ports::{Forge, Merged, PrState, Relation, SourceOutcome, Store};
use ygg_engine::Actor;

const KEY: &str = "google-meet:rec-1";

/// The merge bot did all of its work, and nothing of the event is left: not
/// in the store, not in a pull request.
async fn assert_gone(w: &World, key: &str, words: &str) {
    assert!(w.store.kv_list("otr.todo").await.unwrap().is_empty());
    let doc = doc(w, key).await;
    let reason = "off the record".to_string();
    assert_eq!(doc.outcome, SourceOutcome::Dropped { reason });
    assert!(doc.event.is_none());
    let all = w.everything().await;
    assert!(
        !all.contains(words),
        "{words:?} is still there: {:?}",
        all.match_indices(words)
            .map(|(at, _)| all[at.saturating_sub(300)..].chars().take(420).collect())
            .collect::<Vec<String>>()
    );
}

#[tokio::test]
async fn a_person_can_ask_before_the_event_arrives() {
    let w = World::new().await;
    let answer = ask(&w, "emp-2", KEY).await.unwrap();
    assert!(
        answer.contains("no event google-meet:rec-1 with you as one of its people is on record"),
        "{answer}"
    );
    // This person is not one of its people. Their request changes nothing.
    ask(&w, "emp-9", "slack:t-1").await.unwrap();
    // An admin can always ask.
    let admin = World::admin();
    w.engine
        .off_the_record(&admin, "zoom", "z-1")
        .await
        .unwrap();

    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let hiring = "We agreed to stop hiring in the platform teams until spring.";
    w.say("zoom", "z-1", "payments", hiring).await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.dropped, p.carded, p.prs.len()), (2, 1, 1));
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_eq!(sources(&card_of(&w, "slack:t-1").await), ["slack:t-1"]);
    assert_gone(&w, KEY, "canary").await;
    assert_gone(&w, "zoom:z-1", "hiring").await;

    // The connector sends it again.
    let event = w.event("google-meet", "rec-1", "payments", CANARY);
    deliver_again(&w, &event).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().dropped, 1);
    w.settle().await;
    assert_gone(&w, KEY, "canary").await;
}

#[tokio::test]
async fn a_request_takes_a_card_out_of_an_open_pull_request() {
    let w = World::with(with_leads()).await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    assert_eq!(w.engine.run_review().await.unwrap().waiting, [pr.clone()]);
    assert!(w.forge.body(&pr).unwrap().contains("canary"));
    vote(&w, &pr).await;

    let denied = ask(&w, "emp-9", KEY).await;
    assert!(matches!(denied, Err(Error::Denied(_))), "{denied:?}");
    let answer = ask(&w, "emp-2", KEY).await.unwrap();
    assert!(answer.contains("out of 1 card."), "{answer}");
    assert!(doc(&w, KEY).await.event.is_none(), "the text goes at once");

    // The vote was for both cards, so it covers the one that is left.
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr.clone()]);
    let body = w.forge.body(&pr).unwrap();
    assert!(body.contains("payment API timeout") && !body.contains("canary"));
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    card_of(&w, "slack:t-1").await;
    assert_gone(&w, KEY, "canary").await;
}

#[tokio::test]
async fn what_another_event_says_in_an_open_pull_request_is_processed_again() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.say("slack", "t-1", "payments", AGAIN).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let (cards, _) = carded(&w, "slack:t-1").await;
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(record.state, PrState::Closed, "nothing was left in it");
    let card = card_of(&w, "slack:t-1").await;
    assert_ne!(card.content.id, cards[0], "its text came from the meeting");
    assert_eq!(sources(&card), ["slack:t-1"]);
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_gone(&w, KEY, "slow calls blocked").await;
}

#[tokio::test]
async fn a_merged_card_is_deleted_and_another_source_gives_its_own() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("slack", "t-1", "payments", AGAIN).await;
    w.settle().await;
    let old = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&old), [KEY, "slack:t-1"]);
    let before = w.store.list_prs(false).await.unwrap().len();

    let answer = ask(&w, "emp-2", KEY).await.unwrap();
    assert!(answer.contains("opens a pull request"), "{answer}");
    assert!(card(&w, &old.content.id).await.is_some(), "a review first");
    w.settle().await;
    assert!(card(&w, &old.content.id).await.is_none());
    let new = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&new), ["slack:t-1"]);
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_gone(&w, KEY, "slow calls blocked").await;
    let prs = w.store.list_prs(false).await.unwrap();
    assert_eq!(prs.len(), before + 2, "one to delete, one for the new card");
    assert_eq!(prs[before].level, "L1");
}

#[tokio::test]
async fn a_merged_card_with_another_origin_loses_only_this_source() {
    let w = World::new().await;
    w.send(of(&w, "slack:t-1", &["emp-1", "emp-2"], TIMEOUT))
        .await;
    w.settle().await;
    w.send(of(&w, KEY, &["emp-2", "emp-3"], AGAIN)).await;
    w.settle().await;
    let old = card_of(&w, KEY).await;
    assert_eq!(old.content.people, ["emp-1", "emp-2", "emp-3"]);

    ask(&w, "emp-3", KEY).await.unwrap();
    w.settle().await;
    let new = card(&w, &old.content.id).await.expect("the card stays");
    assert_eq!(sources(&new), ["slack:t-1"]);
    assert_eq!(new.content.people, ["emp-1", "emp-2"]);
    assert!(new.content.links.iter().all(|l| l.kind != "google-meet"));
    assert_eq!(new.content.what, old.content.what);
    assert!(doc(&w, "slack:t-1").await.event.is_some());
    assert_gone(&w, KEY, "FYI we agreed").await;
    // The links alone do not need a stricter review.
    let prs = w.store.list_prs(false).await.unwrap();
    assert_eq!(prs.last().unwrap().level, "L0");
}

#[tokio::test]
async fn held_text_goes_at_once() {
    let main = SlowWriter::new(0);
    main.set("canary", Trouble::Unsupported);
    let w = World::with(Setup {
        reviewers: Some(reviewers(main)),
        ..Default::default()
    })
    .await;
    // The confidential filter holds an event.
    let text = "We agreed the merger with Northwind closes in March.";
    w.say("google-meet", "rec-1", "payments", text).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    // A held event is a secret of its owner. So a stranger gets the answer for
    // an event that never came, and nothing goes.
    let answer = ask(&w, "emp-9", KEY).await.unwrap();
    assert!(answer.starts_with("no event google-meet:rec-1"), "{answer}");
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    let answer = ask(&w, "emp-2", KEY).await.unwrap();
    assert!(answer.contains("Nothing of it is kept"), "{answer}");
    assert!(w.store.list_holds().await.unwrap().is_empty());
    w.settle().await;
    assert_gone(&w, KEY, "Northwind").await;

    // The reviewer holds a card. Its source stays, for the review after a release.
    w.say("google-meet", "rec-2", "payments", CANARY).await;
    w.settle().await;
    assert_eq!(w.store.list_holds().await.unwrap()[0].cards.len(), 1);
    assert!(doc(&w, "google-meet:rec-2").await.event.is_some());
    ask(&w, "emp-1", "google-meet:rec-2").await.unwrap();
    assert!(w.store.list_holds().await.unwrap().is_empty());
    w.settle().await;
    assert_gone(&w, "google-meet:rec-2", "canary").await;
}

#[tokio::test]
async fn a_request_while_the_writer_reads_counts() {
    let writer = SlowWriter::gated();
    let w = World::with(Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    writer.busy(1).await;
    ask(&w, "emp-2", KEY).await.unwrap();
    writer.open_gate();
    let p = pass.await.unwrap();
    assert_eq!((p.prs.len(), p.deferred), (0, 2));
    w.redeliver().await;
    w.settle().await;
    card_of(&w, "slack:t-1").await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_gone(&w, KEY, "canary").await;
}

#[tokio::test]
async fn a_request_while_the_reviewer_reads_counts() {
    for trouble in [None, Some(Trouble::Unsupported)] {
        let main = SlowWriter::gated();
        if let Some(trouble) = trouble {
            main.set("canary", trouble);
        }
        let w = World::with(Setup {
            reviewers: Some(reviewers(main.clone())),
            ..Default::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", CANARY).await;
        let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        let engine = w.engine.clone();
        let pass = tokio::spawn(async move { engine.run_review().await.unwrap() });
        main.busy(1).await;
        ask(&w, "emp-2", KEY).await.unwrap();
        main.open_gate();
        let r = pass.await.unwrap();
        assert_eq!((r.waiting, r.merged.len()), (vec![pr.clone()], 0));
        assert!(w.store.list_holds().await.unwrap().is_empty());
        w.settle().await;
        let record = w.store.get_pr(&pr).await.unwrap().unwrap();
        assert_eq!(record.state, PrState::Closed);
        assert_eq!(w.store.card_count().await.unwrap(), 0);
        assert_gone(&w, KEY, "canary").await;
    }
}

#[tokio::test]
async fn a_refused_removal_stays_refused_until_a_person_asks_again() {
    let levels = levels(&[("L1", "approve: [ai:main, human:leads]")]);
    let w = World::with(Setup::default().levels(&levels)).await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    let id = card_of(&w, KEY).await.content.id;
    ask(&w, "emp-2", KEY).await.unwrap();
    let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
    w.forge.close(&pr).await.unwrap();
    assert_eq!(w.engine.run_review().await.unwrap().rejected, [pr]);
    assert_eq!(w.notices.count("off_the_record_refused"), 2);

    // The connector sends the event again. The card stays, the text is gone.
    let event = w.event("google-meet", "rec-1", "payments", CANARY);
    deliver_again(&w, &event).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().dropped, 1);
    w.settle().await;
    assert_eq!(w.store.list_prs(false).await.unwrap().len(), 2);
    assert!(card(&w, &id).await.is_some());
    assert!(doc(&w, KEY).await.event.is_none());

    let answer = ask(&w, "emp-1", KEY).await.unwrap();
    assert!(answer.contains("out of 1 card."), "{answer}");
    let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
    vote(&w, &pr).await;
    w.settle().await;
    assert!(card(&w, &id).await.is_none());
    assert_gone(&w, KEY, "canary").await;
}

/// People say no at each level. Then the cards stay as they are, and nobody has
/// to decide anything: the item would show a card that is on the main branch, and
/// a yes to it would take the source out after all.
#[tokio::test]
async fn a_refused_removal_leaves_nothing_to_decide() {
    let people = ["L0", "L1", "L2", "L3"].map(|l| (l, "approve: [ai:main, human:leads]"));
    let w = World::with(Setup::default().levels(&levels(&people))).await;
    for (key, text) in [("slack:t-1", TIMEOUT), (KEY, AGAIN)] {
        w.send(of(&w, key, &["emp-1"], text)).await;
        w.engine.run_pipeline().await.unwrap();
        let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
        vote(&w, &pr).await;
        w.settle().await;
    }
    let before = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&before), [KEY, "slack:t-1"]);
    ask(&w, "emp-1", KEY).await.unwrap();
    let pr = w.engine.run_review().await.unwrap().waiting.remove(0);
    let lead = lead();
    let state = async || w.store.get_pr(&pr).await.unwrap().unwrap().state;
    while state().await == PrState::Open {
        let no = w.engine.approve_change(&lead, &pr, false, "Keep it");
        no.await.unwrap();
        w.settle().await;
    }
    assert_eq!(state().await, PrState::Closed);
    assert_eq!(w.store.list_holds().await.unwrap(), []);
    assert_eq!(w.notices.count("off_the_record_refused"), 2);
    assert_eq!(w.notices.count("hold"), 0);
    assert_eq!(card_of(&w, "slack:t-1").await, before);
    assert_whole(&w).await;
}

#[tokio::test]
async fn a_removal_that_does_not_fit_any_more_is_made_again() {
    let w = World::with(with_leads()).await;
    let pass = async |merges: usize| {
        let r = w.engine.run_review().await.unwrap();
        for pr in &r.waiting {
            vote(&w, pr).await;
        }
        let r = w.engine.run_review().await.unwrap();
        assert_eq!(r.merged.len(), merges);
    };
    for (key, text) in [("slack:t-1", TIMEOUT), (KEY, AGAIN)] {
        w.send(of(&w, key, &["emp-1"], text)).await;
        w.engine.run_pipeline().await.unwrap();
        pass(1).await;
    }
    ask(&w, "emp-1", KEY).await.unwrap();
    // Another source for the same card merges while the removal waits.
    let more = "We decided to set the payment API timeout to 10s. This change sets it.";
    w.say("github", "7", "payments", more).await;
    let link = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let waiting = w.engine.run_review().await.unwrap().waiting;
    assert_eq!(waiting.len(), 2);
    let removal = waiting.iter().find(|pr| **pr != link).unwrap();
    vote(&w, removal).await;
    vote(&w, &link).await;
    // The removal was made for the text without the new link. So the vote does
    // not count for the one that follows.
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.rebuilt[0].0, *removal);
    assert_eq!(r.merged, [link]);
    assert_eq!(w.notices.count("off_the_record_refused"), 0);
    pass(1).await;
    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&card), ["github:7", "slack:t-1"]);
    assert_gone(&w, KEY, "FYI we agreed").await;
}

#[tokio::test]
async fn the_same_text_from_another_tool_is_its_own_event() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("zoom", "z-9", "payments", TIMEOUT).await;
    w.settle().await;
    // The first one is still on record.
    ask(&w, "emp-1", "zoom:z-9").await.unwrap();
    w.settle().await;
    let card = card_of(&w, KEY).await;
    assert_eq!(sources(&card), [KEY]);
    assert!(doc(&w, KEY).await.event.is_some());
    assert!(card.content.links.iter().all(|l| l.kind != "zoom"));

    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_gone(&w, KEY, "payment API timeout").await;
}

#[tokio::test]
async fn an_older_decision_counts_again() {
    let w = World::new().await;
    let events = [("slack:t-1", TIMEOUT), (KEY, NEWER), ("slack:t-3", LATER)];
    for (key, text) in &events[..2] {
        w.send(of(&w, key, &["emp-1"], text)).await;
        w.settle().await;
    }
    let first = card_of(&w, "slack:t-1").await;
    assert_eq!(first.pointer.status, CardStatus::Superseded);
    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    let first = card_of(&w, "slack:t-1").await;
    assert_eq!(first.pointer.status, CardStatus::Active);
    assert_eq!(first.pointer.superseded_by, None);
    assert_gone(&w, KEY, "large refunds").await;

    // In a chain of updates the neighbors are joined: once with merged cards,
    // once in an open pull request.
    for merged in [true, false] {
        let w = World::new().await;
        for (key, text) in &events {
            w.send(of(&w, key, &["emp-1"], text)).await;
            if merged || *key == "slack:t-1" {
                w.settle().await;
            }
        }
        if !merged {
            assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
        }
        ask(&w, "emp-1", KEY).await.unwrap();
        w.settle().await;
        let (first, last) = (
            card_of(&w, "slack:t-1").await,
            card_of(&w, "slack:t-3").await,
        );
        assert_eq!(first.pointer.status, CardStatus::Superseded);
        assert_eq!(
            first.pointer.superseded_by.as_ref(),
            Some(&last.content.id),
            "merged: {merged}"
        );
        assert_eq!(last.pointer.supersedes, [first.content.id.clone()]);
        assert_eq!(last.pointer.status, CardStatus::Active);
        assert_eq!(w.store.card_count().await.unwrap(), 2);
        assert_gone(&w, KEY, "large refunds").await;
    }
}

/// Somebody deleted the newest decision of a chain. The one before it can go
/// too, and the first one stays old.
#[tokio::test]
async fn the_middle_of_a_chain_can_go_after_its_end() {
    for off_the_record in [true, false] {
        let w = World::new().await;
        for (key, text) in [("slack:t-1", TIMEOUT), (KEY, NEWER), ("slack:t-3", LATER)] {
            w.send(of(&w, key, &["emp-1"], text)).await;
            w.settle().await;
        }
        let middle = card_of(&w, KEY).await.content.id;
        let last = card_of(&w, "slack:t-3").await.content.id;
        let admin = World::admin();
        let gone = w.engine.request_deletion(&admin, &last, "wrong").await;
        gone.unwrap();
        w.settle().await;
        if off_the_record {
            ask(&w, "emp-1", KEY).await.unwrap();
        } else {
            let gone = w.engine.request_deletion(&admin, &middle, "wrong").await;
            gone.unwrap();
        }
        w.settle().await;
        assert!(card(&w, &middle).await.is_none(), "{off_the_record}");
        let first = card_of(&w, "slack:t-1").await.pointer;
        assert_eq!(first.status, CardStatus::Superseded);
        assert_eq!(first.superseded_by, Some(last));
        assert!(!w.everything().await.contains("large refunds"));
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn a_conflict_ends_when_one_side_goes() {
    for off_the_record in [true, false] {
        let w = World::new().await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let other = "We decided the payment API timeout is 60s for all services.";
        w.say("google-meet", "rec-1", "platform", other).await;
        w.settle().await;
        let (one, two) = (card_of(&w, "slack:t-1").await, card_of(&w, KEY).await);
        assert_eq!(one.pointer.status, CardStatus::Conflict);
        assert_eq!(one.pointer.conflicts_with, [two.content.id.clone()]);
        if off_the_record {
            ask(&w, "emp-1", KEY).await.unwrap();
        } else {
            let admin = World::admin();
            let gone = w.engine.request_deletion(&admin, &two.content.id, "wrong");
            gone.await.unwrap();
        }
        w.settle().await;
        let one = card_of(&w, "slack:t-1").await;
        assert_eq!(one.pointer.status, CardStatus::Active);
        assert!(one.pointer.conflicts_with.is_empty());
        assert_eq!(w.store.card_count().await.unwrap(), 1);
        assert!(doc(&w, KEY).await.event.is_none());
        assert!(!w.everything().await.contains("60s"));
    }
}

#[tokio::test]
async fn a_merged_duplicate_comes_back_or_goes_too() {
    for off_the_record in [true, false] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        *script.relation.lock().unwrap() = Some(Relation::Different);
        let w = World::with(Setup {
            writer: Some(writer),
            ..Default::default()
        })
        .await;
        w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
        w.settle().await;
        w.clock.advance(chrono::Duration::hours(5));
        w.say("slack", "t-9", "payments", AGAIN).await;
        w.settle().await;
        *script.relation.lock().unwrap() = None;
        assert_eq!(w.engine.run_upkeep().await.unwrap().prs.len(), 1);
        w.settle().await;
        let (keep, dup) = (card_of(&w, KEY).await, card_of(&w, "slack:t-9").await);
        assert_eq!(sources(&keep), [KEY, "slack:t-9"]);
        assert_eq!(dup.pointer.superseded_by.as_ref(), Some(&keep.content.id));

        if off_the_record {
            ask(&w, "emp-1", KEY).await.unwrap();
            w.settle().await;
            let dup = card_of(&w, "slack:t-9").await;
            assert_eq!(dup.pointer.status, CardStatus::Active);
            assert_eq!((dup.pointer.superseded_by, dup.pointer.note), (None, None));
            assert_gone(&w, KEY, "slow calls blocked").await;
        } else {
            // It says the same, so it is deleted with the card.
            let admin = World::admin();
            let gone = w.engine.request_deletion(&admin, &keep.content.id, "wrong");
            gone.await.unwrap();
            w.settle().await;
            assert_eq!(w.store.card_count().await.unwrap(), 0);
            assert!(!w.everything().await.contains("payment API timeout"));
        }
    }
}

#[tokio::test]
async fn a_confirmation_can_go_too() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    let mut confirm = of(&w, "harness:log-2", &[], "I confirm this, I was there.");
    confirm.links.clear();
    confirm.hints = Some(Hints {
        action: HintAction::Confirm,
        card: Some(id.clone()),
        ..Default::default()
    });
    let who = Actor::member("emp-8");
    w.engine.submit(&who, confirm).await.unwrap();
    w.settle().await;
    let confirmed = card(&w, &id).await.unwrap().content;
    assert!(confirmed.links.iter().any(|l| l.kind == "confirmed-by"));
    assert!(confirmed.people.contains(&"emp-8".to_string()));

    ask(&w, "emp-8", "harness:log-2").await.unwrap();
    w.settle().await;
    let card = card(&w, &id).await.unwrap().content;
    assert!(card.links.iter().all(|l| l.kind != "confirmed-by"));
    assert_eq!(card.people, ["emp-1", "emp-2"]);
    assert_eq!(card.what, confirmed.what);
    assert_gone(&w, "harness:log-2", "I was there").await;
}

#[tokio::test]
async fn a_request_that_stopped_half_way_goes_on() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.settle().await;
    // The process stopped right after it wrote the first note.
    let note = serde_json::json!({ "by": "emp-1", "mark": { "source": KEY } });
    w.store.kv_put("otr.todo", KEY, note).await.unwrap();
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_gone(&w, KEY, "canary").await;

    // The forge is away while the merge bot works on it.
    w.say("google-meet", "rec-2", "payments", TIMEOUT).await;
    w.settle().await;
    ask(&w, "emp-1", "google-meet:rec-2").await.unwrap();
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert_gone(&w, "google-meet:rec-2", "payment API timeout").await;
}

#[tokio::test]
async fn a_deletion_that_a_person_merges_in_the_forge_cleans_up_too() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    let admin = World::admin();
    let pr = w.engine.request_deletion(&admin, &id, "privacy request");
    let pr = pr.await.unwrap();
    let seen = w.forge.get_pr(&pr).await.unwrap();
    let merged = w.forge.merge(&seen, "Merged by hand").await.unwrap();
    assert!(matches!(merged, Merged::Done(_)), "{merged:?}");
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
    assert!(card(&w, &id).await.is_none());
    assert!(doc(&w, "slack:t-1").await.event.is_none());
    assert!(!w.everything().await.contains("payment API timeout"));
}

/// People merge a change, and the deletion of its card after it, before the
/// merge bot looks. Nobody refused the event: it had a card.
#[tokio::test]
async fn a_card_can_come_and_go_before_the_merge_bot_looks() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    merge_by_hand(&w, &pr).await;
    // The store follows. Everything else after a merge comes later.
    w.engine.sync().await.unwrap();
    let (cards, _) = carded(&w, "slack:t-1").await;
    let admin = World::admin();
    let gone = w.engine.request_deletion(&admin, &cards[0], "wrong");
    merge_by_hand(&w, &gone.await.unwrap()).await;
    w.settle().await;
    assert!(card(&w, &cards[0]).await.is_none());
    assert_eq!(carded(&w, "slack:t-1").await.0, cards);
    assert!(doc(&w, "slack:t-1").await.event.is_none());
    assert_whole(&w).await;
}

#[tokio::test]
async fn the_summaries_of_the_tree_do_not_tell_about_a_deleted_card() {
    let mut nodes = seed();
    for (id, parent) in [("eng-apis", "engineering"), ("eng-apis-live", "eng-apis")] {
        let summary = "APIs, services, payment timeouts, gateways and deploys.";
        let mut n = node(id, Some(parent), "APIs", summary);
        n.fixed = false;
        nodes.push(n);
    }
    let settings = "tree: { min_children: 1 }\n";
    let w = World::with(Setup {
        nodes: Some(nodes),
        writer: Some(SlowWriter::new(0)),
        ..Setup::default().settings(settings)
    })
    .await;
    let ids = ["eng-apis-live", "eng-apis"].map(|id| ygg_core::NodeId::parse(id).unwrap());
    let summaries = || {
        let tree = &w.engine.loaded().tree;
        ids.clone().map(|id| tree.get(&id).unwrap().summary.clone())
    };
    w.say("google-meet", "rec-1", "payments", CANARY).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let placed = w.store.cards_in_node(&ids[0]).await.unwrap();
    assert_eq!(placed.len(), 2);
    for _ in 0..3 {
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

    ask(&w, "emp-1", KEY).await.unwrap();
    w.settle().await;
    // One upkeep pass is enough for all levels.
    assert_eq!(w.engine.run_upkeep().await.unwrap().prs.len(), 1);
    w.settle().await;
    let after = summaries();
    assert!(after.iter().all(|s| s.contains("timeout")), "{after:?}");
    assert!(after.iter().all(|s| !s.contains("canary")), "{after:?}");
}

#[tokio::test]
async fn a_closed_pull_request_shows_no_card_text() {
    let w = World::with(with_leads()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.engine.run_review().await.unwrap();
    assert!(w.forge.body(&pr).unwrap().contains("payment API timeout"));
    w.forge.close(&pr).await.unwrap();
    assert_eq!(w.engine.run_review().await.unwrap().rejected, [pr]);
    assert!(!w.everything().await.contains("payment API timeout"));
}
