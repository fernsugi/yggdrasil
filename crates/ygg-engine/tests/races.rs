//! The pipeline, the merge bot and people work at the same time, and each of
//! them can stop at any point. No event and no vote gets lost.

mod common;

use chrono::Duration as ChronoDuration;
use common::state::{assert_whole, edit_cards, merge_by_hand, open_by_hand};
use common::*;
use serde_json::json;
use std::sync::atomic::Ordering;
use ygg_core::Error;
use ygg_core::card::CardStatus;
use ygg_core::ports::{
    Forge, Hold, HoldReason, Merged, NewPr, PrState, Queue, SourceOutcome, Store,
};
use ygg_core::repo::{CardsFile, FileChange};
use ygg_core::tree::config_file;
use ygg_engine::{Actor, FindOptions};

/// The only card about this topic: its sources.
async fn sources_of(w: &World, topic: &str) -> Vec<String> {
    let options = FindOptions::default();
    let found = w.engine.find(&reader(), topic, &options).await.unwrap();
    let mut out: Vec<String> = found.results[0]
        .links
        .iter()
        .filter(|l| l.kind == "source")
        .map(|l| l.target.clone())
        .collect();
    out.sort();
    out
}

/// A person changes the only card of the main branch in the forge, so that a
/// waiting change to the same card does not fit any more.
async fn change_by_hand(w: &World, status: CardStatus) {
    let head = w.forge.head().await.unwrap().unwrap();
    for (path, _) in w.forge.list(&head).await.unwrap() {
        if !path.ends_with("cards.jsonl") {
            continue;
        }
        let bytes = w.forge.read(&head, &path).await.unwrap().unwrap();
        let mut file = CardsFile::parse(&bytes).unwrap();
        let Some(mut pointer) = file.iter().next().cloned() else {
            continue;
        };
        pointer.status = status;
        file.put(pointer);
        let new = NewPr {
            branch: format!("by-hand/{}", status.as_str()),
            base: head.clone(),
            title: "Status".into(),
            body: String::new(),
            message: "Status".into(),
            author: None,
            changes: vec![FileChange {
                path,
                content: Some(file.to_bytes()),
            }],
        };
        let pr = w.forge.open_pr(new).await.unwrap();
        let merged = w.forge.merge(&pr, "Status").await;
        assert!(matches!(merged.unwrap(), Merged::Done(_)));
        return;
    }
    panic!("no card on the main branch");
}

#[tokio::test]
async fn what_someone_else_merges_during_a_pass_reaches_the_store() {
    let w = World::new().await;
    let head = w.forge.head().await.unwrap().unwrap();
    *w.flaky_forge.merged_before.lock().unwrap() = vec![NewPr {
        branch: "by-hand/settings".into(),
        base: head,
        title: "Settings".into(),
        body: String::new(),
        message: "Settings".into(),
        author: None,
        changes: vec![FileChange {
            path: ygg_core::tree::config_file("settings"),
            content: Some(b"find: { results: 2 }\n".to_vec()),
        }],
    }];
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let (p, r) = w.cycle().await;
    assert_eq!(p.prs, r.merged);
    // The merge bot saw only its own merge. The main branch has both.
    assert_eq!(w.engine.loaded().policy.settings.find.results, 2);
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert!(w.engine.run_review().await.unwrap().merged.is_empty());
}

#[tokio::test]
async fn a_merged_card_arrives_when_the_forge_shows_no_files() {
    let w = World::new().await;
    w.flaky_forge
        .hide_merged_paths
        .store(true, Ordering::SeqCst);
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let (cards, _) = carded(&w, "slack:t-1").await;
    let card = w.store.get_card(&cards[0]).await.unwrap().unwrap();
    assert!(card.content.what.contains("10s"), "its text is still there");
    assert_eq!(w.notices.count("missing_content"), 0);
}

#[tokio::test]
async fn an_event_is_not_lost_when_the_queue_is_away_during_a_clash() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("slack", "t-2", "payments", NEWER).await;
    let waiting = w.engine.run_pipeline().await.unwrap().prs;
    change_by_hand(&w, CardStatus::Conflict).await;

    // The merge bot wants to process the event again. The queue is away.
    w.flaky_queue.fail_publishes.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    assert!(doc(&w, "slack:t-2").await.event.is_some(), "on record");
    let old = w.store.get_pr(&waiting[0]).await.unwrap().unwrap();
    assert_eq!(old.state, PrState::Closed);

    // The queue is back. The next pass sends the event.
    w.engine.run_review().await.unwrap();
    assert_eq!(w.queue.depth().await.unwrap(), 1);
    w.settle().await;
    let (cards, pr) = carded(&w, "slack:t-2").await;
    assert_ne!(pr.as_ref(), Some(&waiting[0]));
    let card = w.store.get_card(&cards[0]).await.unwrap().unwrap();
    assert!(card.content.what.contains("15s"));
    w.engine.run_review().await.unwrap();
    assert!(w.store.kv_list("again").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_release_that_fails_can_be_repeated() {
    let w = World::new().await;
    let text = "We agreed the merger with Northwind closes in March.";
    w.say("slack", "t-1", "payments", text).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let admin = World::admin();
    w.flaky_queue.fail_publishes.store(1, Ordering::SeqCst);
    let failed = w.engine.resolve_hold(&admin, &hold.id, true, "fine").await;
    assert!(failed.is_err());
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    let release = || w.engine.resolve_hold(&admin, &hold.id, true, "fine");
    assert_eq!(release().await.unwrap(), "released");
    w.settle().await;
    let (cards, _) = carded(&w, "slack:t-1").await;
    assert_eq!(cards.len(), 1);
    assert_eq!(w.store.card_count().await.unwrap(), 1);

    // A second hold of the same event, left over from a crash, changes nothing.
    w.store.put_hold(hold.clone()).await.unwrap();
    assert!(release().await.unwrap().contains("processed before"));
    w.store.put_hold(hold.clone()).await.unwrap();
    let discard = w.engine.resolve_hold(&admin, &hold.id, false, "no").await;
    let answer = discard.unwrap();
    assert!(answer.starts_with("not discarded: "), "{answer}");
    assert_eq!(carded(&w, "slack:t-1").await.0, cards);
    assert!(doc(&w, "slack:t-1").await.event.is_some());
    assert!(w.store.list_holds().await.unwrap().is_empty());
}

/// The process stops right after it held an event, so the event is read again.
/// Its owner sees one item. When the event comes back from there and nobody can
/// read it, that is another item.
#[tokio::test]
async fn an_event_that_is_held_in_two_tries_is_one_item() {
    let writer = SlowWriter::new(0);
    writer.set("merger", Trouble::Invalid);
    let mut w = World::with(Setup {
        writer: Some(writer),
        ..Setup::default()
    })
    .await;
    let faults = w.with_outages().await;
    let text = "We agreed the merger with Northwind closes in March.";
    w.say("slack", "t-1", "payments", text).await;
    faults.lose("replace_source");
    let ids = |holds: Vec<Hold>| holds.into_iter().map(|h| h.id).collect::<Vec<_>>();
    let mut holds = Vec::new();
    for _ in 0..2 {
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!(report.held + report.failed, 1);
        holds.push(ids(w.store.list_holds().await.unwrap()));
        faults.clear();
        w.redeliver().await;
    }
    assert_eq!(holds[0].len(), 1);
    assert_eq!(holds[0], holds[1]);

    let admin = World::admin();
    let released = w.engine.resolve_hold(&admin, &holds[0][0], true, "fine");
    released.await.unwrap();
    for n in 0..4 {
        // The model works: it reads another event each time.
        w.say("slack", &format!("t-1{n}"), "payments", TIMEOUT)
            .await;
        w.engine.run_pipeline().await.unwrap();
        w.redeliver().await;
    }
    w.engine.run_review().await.unwrap();
    let again = w.store.list_holds().await.unwrap().remove(0);
    assert_eq!(again.reason, HoldReason::Failed);
    assert_ne!(again.id, holds[0][0]);
    let there = doc(&w, "slack:t-1").await.outcome;
    assert!(matches!(there, SourceOutcome::Held { hold, .. } if hold == again.id));
    assert!(w.store.kv_list("again").await.unwrap().is_empty());
}

/// The process stops right after an item is stored, or right before its event gets on
/// record. The next try finds the item, and its owner hears about it once.
#[tokio::test]
async fn an_item_that_is_held_in_two_tries_is_told_once() {
    for stop in ["put_hold", "replace_source"] {
        let writer = SlowWriter::new(0);
        writer.set("merger", Trouble::Invalid);
        let mut w = World::with(Setup {
            writer: Some(writer),
            ..Setup::default()
        })
        .await;
        let faults = w.with_outages().await;
        let text = "We agreed the merger with Northwind closes in March.";
        w.say("slack", "t-1", "payments", text).await;
        faults.lose_answer(stop);
        w.engine.run_pipeline().await.unwrap();
        faults.clear();
        assert_eq!(w.store.list_holds().await.unwrap().len(), 1, "{stop}");
        for _ in 0..2 {
            w.redeliver().await;
            w.engine.run_pipeline().await.unwrap();
        }
        assert_eq!(w.store.list_holds().await.unwrap().len(), 1, "{stop}");
        assert_eq!(w.notices.count("hold"), 1, "{stop}");
    }
}

/// Two workers have an event that came back from its owner, and none of them can read it. The
/// slower one finds that the other one held it a moment ago. That is one item too.
#[tokio::test]
async fn an_event_that_two_workers_hold_is_one_item() {
    let writer = SlowWriter::new(0);
    writer.set("merger", Trouble::Invalid);
    let mut w = World::with(Setup {
        writer: Some(writer),
        ..Setup::default()
    })
    .await;
    let faults = w.with_outages().await;
    let text = "We agreed the merger with Northwind closes in March.";
    w.say("slack", "t-1", "payments", text).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    let first = w.store.list_holds().await.unwrap().remove(0);
    let admin = World::admin();
    let released = w.engine.resolve_hold(&admin, &first.id, true, "fine");
    released.await.unwrap();
    for n in 0..2 {
        // The model works: it reads another event each time.
        w.say("slack", &format!("t-1{n}"), "payments", TIMEOUT)
            .await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 1);
        w.redeliver().await;
    }
    // The third failure is the last one.
    let counts = faults.stop_at("kv_put \"failures\" \"slack:t-1\"");
    let engine = w.engine.clone();
    let slower = tokio::spawn(async move { engine.run_pipeline().await });
    counts.came().await;
    deliver_again(&w, &first.event.unwrap()).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    counts.go();
    assert_eq!(slower.await.unwrap().unwrap().held, 1);
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!(holds.len(), 1, "{holds:#?}");
    assert_eq!(holds[0].reason, HoldReason::Failed);
    assert_ne!(holds[0].id, first.id);
    assert_eq!(w.notices.count("hold"), 2, "one for each time");
    for _ in 0..2 {
        w.redeliver().await;
        w.settle().await;
    }
    assert_eq!(w.store.list_holds().await.unwrap(), holds);
    assert_whole(&w).await;
}

/// Two workers have an event that comes again. The faster one opens its pull request and puts it
/// on record, right after the other one saw that nobody did that yet. Both ask for the same
/// change, so there is only one.
#[tokio::test]
async fn an_event_that_comes_again_has_one_pull_request_with_two_workers() {
    two_workers_have_an_event(false).await;
}

/// The same when the faster one reads the event some minutes later. Then its new card has another
/// time, and the slower one finds other texts than its own. The record names the merged card
/// all the time.
#[tokio::test]
async fn a_slower_worker_takes_no_card_out_of_the_record() {
    two_workers_have_an_event(true).await;
}

async fn two_workers_have_an_event(later: bool) {
    let (writer, script) = ScriptedWriter::new("test/writer");
    let people = levels(&[("L0", "approve: [human:leads]")]);
    let mut w = World::with(
        Setup {
            writer: Some(writer),
            ..Setup::default()
        }
        .levels(&people),
    )
    .await;
    script.overlook(&["invoices"]);
    let event = w.event(
        "slack",
        "t-1",
        "payments",
        &format!("{TIMEOUT} We agreed to pay vendor invoices within 30 days."),
    );
    w.send(event.clone()).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    vote(&w, &pr).await;
    w.settle().await;
    script.overlooks.lock().unwrap().clear();
    let note = json!({ "from": [pr] });
    w.store.kv_put("again", "slack:t-1", note).await.unwrap();
    w.engine.run_review().await.unwrap();

    let faults = w.with_outages().await;
    let mut stop = faults.stop_at("put_version");
    let engine = w.engine.clone();
    let slower = tokio::spawn(async move { engine.run_pipeline().await });
    // The last look before it opens the pull request.
    for next in [
        "kv_get \"flags\" \"stop.ingest\"",
        "kv_get \"otr.asked\" \"slack:t-1\"",
    ] {
        stop.came().await;
        let before = std::mem::replace(&mut stop, faults.stop_at(next));
        before.go();
    }
    stop.came().await;
    if later {
        w.clock.advance(chrono::Duration::minutes(5));
    }
    deliver_again(&w, &event).await;
    let mut prs = w.engine.run_pipeline().await.unwrap().prs;
    assert_eq!(prs.len(), 1);
    let named = carded(&w, "slack:t-1").await.0;
    assert_eq!(named.len(), 2);
    stop.go();
    assert_eq!(slower.await.unwrap().unwrap().prs, prs);
    assert_eq!(carded(&w, "slack:t-1").await.0, named);
    // The model does not have to find both once more.
    script.overlook(&["timeout"]);
    let open = w.forge.open_prs().await.unwrap().into_iter();
    assert_eq!(open.map(|pr| pr.id).collect::<Vec<_>>(), prs);
    for _ in 0..2 {
        w.redeliver().await;
        w.settle().await;
    }
    vote(&w, &prs.remove(0)).await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    assert_eq!(carded(&w, "slack:t-1").await.0, named);
    assert_whole(&w).await;
}

/// Two workers read one event at the same moment, one of them together with another event. So it
/// has two pull requests. One of them does not fit any more, and the event comes again. But what
/// becomes of the other one still counts for it.
#[tokio::test]
async fn an_event_hears_about_both_of_its_pull_requests() {
    for how in ["refused", "clash"] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        *script.tries.lock().unwrap() = Some(0);
        let people = levels(&[("L0", "approve: [human:leads]")]);
        let mut w = World::with(
            Setup {
                writer: Some(writer),
                ..Setup::default()
            }
            .levels(&people),
        )
        .await;
        let event = w.event("slack", "t-1", "payments", TIMEOUT);
        w.send(event.clone()).await;
        w.say("slack", "t-2", "payments", CANARY).await;
        let faults = w.with_outages().await;
        let stop = faults.stop_at("kv_put \"opening\"");
        let engine = w.engine.clone();
        let slower = tokio::spawn(async move { engine.run_pipeline().await });
        stop.came().await;
        deliver_again(&w, &event).await;
        let own = w.engine.run_pipeline().await.unwrap().prs.remove(0);
        stop.go();
        let both = slower.await.unwrap().unwrap().prs.remove(0);
        assert_eq!(carded(&w, "slack:t-1").await.0.len(), 2);

        let lose = async |pr: &str| {
            let record = w.store.get_pr(pr).await.unwrap().unwrap();
            for hash in &record.staged {
                w.store.discard_version(hash).await.unwrap();
            }
            w.engine.run_review().await.unwrap();
            let record = w.store.get_pr(pr).await.unwrap().unwrap();
            assert_eq!(record.state, PrState::Closed, "{how}");
            let said = w.forge.comments(pr).join("\n");
            assert!(said.contains("Its events are processed again"), "{said}");
        };
        lose(&both).await;
        let left = w.store.get_pr(&own).await.unwrap().unwrap();
        assert_eq!((left.state, left.sources.len()), (PrState::Open, 0));
        if how == "clash" {
            lose(&own).await;
        } else {
            let person = lead();
            let says = w.engine.approve_change(&person, &own, false, "no");
            says.await.unwrap();
            w.engine.run_review().await.unwrap();
        }
        w.redeliver().await;
        w.settle().await;
        for pr in w.store.list_prs(true).await.unwrap() {
            vote(&w, &pr.id).await;
        }
        w.settle().await;
        let holds = w.store.list_holds().await.unwrap();
        if how == "refused" {
            // The refused card, and the same in other words.
            assert_eq!(holds.len(), 2);
            let again = |h: &&Hold| h.reason == HoldReason::RemovedBefore;
            let hold = holds.iter().find(again).unwrap();
            assert_eq!(hold.level.as_deref(), Some("L0"));
        } else {
            assert_eq!(holds, []);
        }
        let merged = if how == "refused" { 1 } else { 2 };
        assert_eq!(w.store.card_count().await.unwrap(), merged);
        assert_whole(&w).await;
    }
}

/// An event comes again, so it left its pull request. Meanwhile people refuse a change. That
/// counts for what the event gives next, but only when the change had something of it.
#[tokio::test]
async fn a_no_counts_only_for_an_event_that_gave_something() {
    const INVOICES: &str = "We agreed to pay vendor invoices within 30 days.";
    for (how, counts) in [
        ("its source", true),
        ("another card of its change", false),
        ("another change of its card", false),
        ("its card has it already", false),
    ] {
        let (writer, script) = ScriptedWriter::new("test/writer");
        let ask_leads = "approve: [human:leads]";
        let people = levels(&[("L0", ask_leads), ("L1", ask_leads)]);
        let w = World::with(
            Setup {
                writer: Some(writer),
                ..Setup::default()
            }
            .levels(&people),
        )
        .await;
        let open = async |id: &str, text: &str| {
            w.say("slack", id, "payments", text).await;
            let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
            w.engine.run_review().await.unwrap();
            pr
        };
        let person = lead();
        let says = async |pr: &str, yes| {
            let said = w.engine.approve_change(&person, pr, yes, "my vote");
            said.await.unwrap();
            w.engine.run_review().await.unwrap();
            w.store.get_pr(pr).await.unwrap().unwrap().state
        };
        let first = open("t-0", TIMEOUT).await;
        assert_eq!(says(&first, true).await, PrState::Merged);

        // The model does not find all at first.
        script.overlook(&["invoices"]);
        let own = if how == "another card of its change" {
            w.say("slack", "t-2", "payments", TIMEOUT).await;
            open("t-1", &format!("{CANARY} {INVOICES}")).await
        } else {
            open("t-1", &format!("{TIMEOUT} {INVOICES}")).await
        };
        if how == "its card has it already" {
            assert_eq!(says(&own, true).await, PrState::Merged);
        }
        let refused = match how {
            "its source" | "another card of its change" => own.clone(),
            _ => open("t-2", TIMEOUT).await,
        };
        let note = json!({ "from": [own] });
        w.store.kv_put("again", "slack:t-1", note).await.unwrap();
        w.engine.run_review().await.unwrap();
        let change = w.store.get_pr(&own).await.unwrap().unwrap();
        let left = !change.sources.contains(&"slack:t-1".into());
        assert_eq!(left, change.state == PrState::Open, "{how}");

        assert_eq!(says(&refused, false).await, PrState::Open, "{how}");
        match how {
            "another card of its change" => {
                ask(&w, "emp-1", "slack:t-2").await.unwrap();
                w.engine.run_review().await.unwrap();
                assert_eq!(says(&own, true).await, PrState::Merged);
            }
            _ => assert_eq!(says(&refused, false).await, PrState::Closed, "{how}"),
        }
        if how == "another change of its card" {
            assert_eq!(says(&own, true).await, PrState::Merged);
        }
        script.overlooks.lock().unwrap().clear();
        w.redeliver().await;
        w.settle().await;
        let next = carded(&w, "slack:t-1").await.1.unwrap();
        let next = w.store.get_pr(&next).await.unwrap().unwrap();
        assert_eq!(next.state, PrState::Open, "{how}");
        let mut flags = next.flags.iter();
        let needs = flags.find(|flag| flag.starts_with("refused:"));
        let level = counts.then_some("refused:L1");
        assert_eq!(needs.map(String::as_str), level, "{how}");
        assert_eq!(says(&next.id, true).await, PrState::Merged, "{how}");
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn a_released_event_is_not_lost_when_its_hold_runs_out() {
    let w = World::new().await;
    let text = "We agreed the merger with Northwind closes in March.";
    w.say("slack", "t-1", "payments", text).await;
    w.engine.run_pipeline().await.unwrap();
    let hold = w.store.list_holds().await.unwrap().remove(0);
    let admin = World::admin();
    let release = w.engine.resolve_hold(&admin, &hold.id, true, "fine");
    release.await.unwrap();
    // The process stopped before it deleted the hold, and the pipeline stands
    // still until the time is over.
    w.store.put_hold(hold).await.unwrap();
    for hours in [167, 2] {
        w.clock.advance(chrono::Duration::hours(hours));
        w.engine.run_upkeep().await.unwrap();
    }
    w.settle().await;
    assert_eq!(carded(&w, "slack:t-1").await.0.len(), 1);
    w.engine.run_upkeep().await.unwrap();
    assert!(w.store.list_holds().await.unwrap().is_empty());
    assert_eq!(w.notices.count("hold_expired"), 0, "it was decided");
}

#[tokio::test]
async fn an_event_that_is_delivered_twice_in_one_pass_keeps_its_text() {
    let w = World::new().await;
    let event = w.event("slack", "t-1", "payments", TIMEOUT);
    deliver_again(&w, &event).await;
    deliver_again(&w, &event).await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.events, p.carded, p.skipped), (2, 1, 1));
    w.settle().await;
    let (cards, _) = carded(&w, "slack:t-1").await;
    assert_eq!(cards.len(), 1);
    assert!(doc(&w, "slack:t-1").await.event.is_some());
    assert_eq!(sources_of(&w, "payment API timeout").await, ["slack:t-1"]);

    // Another tool says the same, and that comes twice too.
    let event = w.event("github", "7", "payments", TIMEOUT);
    deliver_again(&w, &event).await;
    deliver_again(&w, &event).await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.events, p.carded, p.skipped), (2, 0, 2));
    w.settle().await;
    let both = ["github:7", "slack:t-1"];
    assert_eq!(sources_of(&w, "payment API timeout").await, both);
}

#[tokio::test]
async fn after_a_crash_an_event_in_an_open_pull_request_goes_on_record() {
    let w = World::new().await;
    let events = [
        w.event("slack", "t-1", "payments", TIMEOUT),
        // The same text from another tool, in the same pull request.
        w.event("github", "7", "payments", TIMEOUT),
        w.event("slack", "t-2", "payments", CANARY),
    ];
    for event in &events {
        w.send(event.clone()).await;
    }
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);

    // The process stopped after it opened the pull request, before it wrote
    // the events down. The merge bot does not go ahead of the record.
    for event in &events {
        w.store.delete_source(&event.key()).await.unwrap();
        deliver_again(&w, event).await;
    }
    let r = w.engine.run_review().await.unwrap();
    assert_eq!((r.waiting, r.merged.len()), (vec![pr.clone()], 0));

    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!(
        (p.events, p.carded, p.prs.len()),
        (3, 3, 0),
        "no second one"
    );
    for event in &events {
        let (cards, in_pr) = carded(&w, &event.key()).await;
        assert_eq!((cards.len(), in_pr), (1, Some(pr.clone())));
    }
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    let sources = sources_of(&w, "payment API timeout").await;
    assert_eq!(sources, ["github:7", "slack:t-1"]);
}

#[tokio::test]
async fn the_merge_bot_does_not_wait_for_ever_for_a_record() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.store.delete_source("slack:t-1").await.unwrap();
    // The queue gives the event back after some minutes, and the pipeline
    // starts once an hour.
    for minutes in [0, 60, 14] {
        w.clock.advance(ChronoDuration::minutes(minutes));
        assert_eq!(w.engine.run_review().await.unwrap().waiting, [pr.clone()]);
        assert!(w.store.list_holds().await.unwrap().is_empty());
    }
    // The event never came back. Without its text nobody can check the card,
    // so its owner decides.
    w.clock.advance(ChronoDuration::minutes(5));
    w.engine.run_review().await.unwrap();
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!((holds.len(), holds[0].cards.len()), (1, 1));
}

#[tokio::test]
async fn the_same_text_waits_while_the_first_event_is_processed_again() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say("slack", "t-2", "payments", NEWER).await;
    w.engine.run_pipeline().await.unwrap();
    change_by_hand(&w, CardStatus::Conflict).await;
    w.flaky_queue.fail_publishes.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();

    // Another tool sends the same text now. The first event has no card in
    // the tree and no open pull request.
    w.say("github", "7", "payments", NEWER).await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.deferred, p.skipped), (1, 0));
    w.engine.run_review().await.unwrap();
    w.redeliver().await;
    w.settle().await;
    w.redeliver().await;
    w.settle().await;
    let (cards, _) = carded(&w, "slack:t-2").await;
    let card = w.store.get_card(&cards[0]).await.unwrap().unwrap();
    let sources: Vec<&str> = card.content.source_keys().collect();
    assert_eq!(sources, ["github:7", "slack:t-2"]);
}

#[tokio::test]
async fn an_event_that_comes_again_keeps_its_other_cards() {
    keeps_its_other_cards(World::new().await).await;
}

/// Then only what they say tells the two cards of the event apart.
#[tokio::test]
async fn an_event_that_comes_again_keeps_its_other_cards_with_one_title() {
    keeps_its_other_cards(World::with(one_title()).await).await;
}

async fn keeps_its_other_cards(w: World) {
    // Two events with the same decision. One of them has a second decision.
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let first = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let first = w.store.get_pr(&first).await.unwrap().unwrap();
    let staged = &first.staged[0];
    // Two processes staged at the same moment: they cannot see each other.
    w.store.set_version_pr(staged, None).await.unwrap();
    let both = format!("We agreed to pay vendor invoices within 30 days. {TIMEOUT}");
    w.say("google-meet", "rec-1", "platform", &both).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
    let owner = Some(first.id.as_str());
    w.store.set_version_pr(staged, owner).await.unwrap();

    for _ in 0..4 {
        w.settle().await;
        w.redeliver().await;
    }
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    assert_eq!(
        sources_of(&w, "payment API timeout").await,
        ["google-meet:rec-1", "slack:t-1"]
    );
    assert_eq!(
        sources_of(&w, "vendor invoices").await,
        ["google-meet:rec-1"]
    );
    let (cards, _) = carded(&w, "google-meet:rec-1").await;
    assert_eq!(cards.len(), 2);
    for card in &cards {
        assert!(w.store.get_card(card).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn two_decisions_with_the_same_title_are_two_cards() {
    let w = World::with(one_title()).await;
    let both = format!("{TIMEOUT} We agreed to pay vendor invoices within 30 days.");
    w.say("google-meet", "rec-1", "platform", &both).await;
    w.settle().await;
    let (cards, _) = carded(&w, "google-meet:rec-1").await;
    assert_eq!(cards.len(), 2);
    assert_ne!(cards[0], cards[1]);
    for card in &cards {
        let card = w.store.get_card(card).await.unwrap().unwrap();
        assert!(card.content.is_from("google-meet:rec-1"));
        assert!(!card.content.is_from("google-meet:rec-2"));
        assert_eq!(card.content.lang, "en");
    }
}

#[tokio::test]
async fn events_follow_to_a_rebuilt_pull_request() {
    let w = World::with(with_leads()).await;
    // Two teams, the same leaf, the same base: the second is rebuilt.
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "platform", CANARY).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    w.engine.run_review().await.unwrap();
    for pr in &prs {
        let voted = w.engine.approve_change(&lead(), pr, true, "yes").await;
        voted.unwrap();
    }
    // The rebuild stops before the old one is closed, so the new one waits.
    w.flaky_forge.fail_closes.store(1, Ordering::SeqCst);
    let r = w.engine.run_review().await.unwrap();
    assert_eq!((r.merged.len(), r.waiting.len()), (1, 1));
    let old = r.waiting[0].clone();
    let new = w.store.get_pr(&old).await.unwrap().unwrap().replaced_by;
    let new = new.expect("rebuilt");
    let key = if old == prs[0] {
        "slack:t-1"
    } else {
        "slack:t-2"
    };
    assert_eq!(carded(&w, key).await.1, Some(new.clone()));

    // The new one is refused. Nothing of the event stays.
    w.forge.close(&new).await.unwrap();
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.rejected, [new]);
    let doc = doc(&w, key).await;
    assert_eq!(doc.outcome, SourceOutcome::Rejected);
    assert!(doc.event.is_none());
}

/// The merge bot stopped before it closed the old pull request of a rebuild,
/// and a person refuses the new one. Its events are refused with it, whichever
/// of the two the merge bot looks at first.
#[tokio::test]
async fn a_person_refuses_the_new_pull_request_of_a_rebuild_that_stopped() {
    for stops in [1, 2] {
        let w = World::new().await;
        // The new one gets the number 10, the old one is number 9.
        for n in 0..7 {
            let note = FileChange {
                path: format!("notes/{n}.md"),
                content: Some(b"A note".to_vec()),
            };
            let pr = open_by_hand(&w, &format!("note-{n}"), vec![note]).await;
            w.forge.close(&pr).await.unwrap();
        }
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.say("slack", "t-2", "platform", CANARY).await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().prs, ["8", "9"]);
        w.flaky_forge.fail_closes.store(stops, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        let old = w.store.get_pr("9").await.unwrap().unwrap();
        assert_eq!(
            (old.state, old.replaced_by),
            (PrState::Open, Some("10".into()))
        );
        w.forge.close("10").await.unwrap();
        w.settle().await;
        assert!(w.store.list_prs(true).await.unwrap().is_empty());
        for key in ["slack:t-1", "slack:t-2"] {
            let doc = doc(&w, key).await;
            let refused = doc.outcome == SourceOutcome::Rejected && doc.event.is_none();
            assert_eq!(refused, key == "slack:t-2", "{stops}: {doc:?}");
        }
        assert_whole(&w).await;
    }
}

/// Two changes of the same file have their approvals. The first one merges. The
/// process stops somewhere in the middle of the rebuild of the second one: the
/// answer of the forge got lost (0), or the store took only so many of the
/// records. A person who said yes says no after that. They vote on the pull
/// request that they still see as open.
async fn refuse_after_a_rebuild_that_stopped(w: &mut World, prs: &[String], stop: usize) {
    w.engine.run_review().await.unwrap();
    for pr in prs {
        vote(w, pr).await;
    }
    let faults = w.with_outages().await;
    if stop == 0 {
        w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    } else {
        let mut records = 0;
        faults.set(move |call| {
            let rebuilt = call.starts_with("put_pr") && call.contains("\"rebuilds:");
            if rebuilt || (records > 0 && call.starts_with("put_pr")) {
                records += 1;
            }
            (records > stop).then(|| Error::external("connection lost"))
        });
    }
    w.engine.run_review().await.ok();
    faults.clear();

    let no = async |pr: String| w.engine.approve_change(&lead(), &pr, false, "no").await;
    let old = w.store.get_pr(&prs[1]).await.unwrap().unwrap();
    assert_eq!(old.state, PrState::Open, "{stop}");
    let said = match (no(old.id.clone()).await, old.replaced_by) {
        (Err(Error::Conflict(_)), Some(new)) => no(new).await,
        (done, _) => done,
    };
    said.unwrap();
    for _ in 0..3 {
        w.settle().await;
    }
    assert!(w.forge.open_prs().await.unwrap().is_empty(), "{stop}");
}

/// Nothing of the refused change merges.
#[tokio::test]
async fn a_no_counts_when_a_rebuild_stopped_in_the_middle() {
    for stop in 0..4 {
        let mut w = World::with(with_leads()).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.say("slack", "t-2", "platform", CANARY).await;
        let prs = w.engine.run_pipeline().await.unwrap().prs;
        refuse_after_a_rebuild_that_stopped(&mut w, &prs, stop).await;
        assert_eq!(w.store.card_count().await.unwrap(), 1, "{stop}");
        let holds = w.store.list_holds().await.unwrap();
        assert_eq!(holds.len(), 1, "{stop}: its owner decides");
        assert_whole(&w).await;
    }
}

/// The same for a deletion. No card of it is held after the no, so nothing else
/// keeps the new pull request from its merge.
#[tokio::test]
async fn a_no_to_a_deletion_counts_when_its_rebuild_stopped_in_the_middle() {
    let people = "approve: [ai:main, human:leads]";
    let people = levels(&[("L0", people), ("L1", people)]);
    for stop in 0..4 {
        let mut w = World::with(Setup::default().levels(&people)).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        let mut prs = w.engine.run_pipeline().await.unwrap().prs;
        w.engine.run_review().await.unwrap();
        vote(&w, &prs[0]).await;
        w.settle().await;
        let (cards, _) = carded(&w, "slack:t-1").await;

        w.say("slack", "t-2", "platform", CANARY).await;
        prs = w.engine.run_pipeline().await.unwrap().prs;
        let who = Actor::member("emp-1");
        let deletion = w.engine.request_deletion(&who, &cards[0], "wrong").await;
        prs.push(deletion.unwrap());
        refuse_after_a_rebuild_that_stopped(&mut w, &prs, stop).await;
        assert_eq!(w.store.card_count().await.unwrap(), 2, "{stop}");
        let card = card(&w, &cards[0]).await.expect("it stays");
        assert!(card.pointer.counts(), "{stop}: {card:?}");
        assert_whole(&w).await;
    }
}

#[tokio::test]
async fn a_rebuild_that_stopped_early_makes_no_second_replacement() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "platform", CANARY).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    let before = w.store.get_pr(&prs[1]).await.unwrap().unwrap();
    w.flaky_forge.fail_closes.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    // As if the process had stopped right after it opened the new one.
    let old = w.store.get_pr(&prs[1]).await.unwrap().unwrap();
    let made = old.replaced_by.expect("rebuilt");
    w.store.put_pr(&before).await.unwrap();
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.rebuilt, [(prs[1].clone(), made.clone())]);
    w.settle().await;
    assert_eq!(w.store.list_prs(false).await.unwrap().len(), 3);
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    assert_eq!(carded(&w, "slack:t-2").await.1, Some(made));
}

/// Somebody asks for the same deletion again. As long as its pull request waits for the people,
/// that one is the answer. But it can be over, and the forge did not close it yet: people
/// refused it, or it was built again. Then the answer is a pull request that goes on.
#[tokio::test]
async fn a_deletion_that_is_asked_for_again_does_not_end_with_the_first_one() {
    let people = levels(&[("L1", "approve: [human:leads]")]);
    for refused in [true, false] {
        let w = World::with(Setup::default().levels(&people)).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let there = card_of(&w, "slack:t-1").await;
        let (who, id) = (Actor::member("emp-1"), &there.content.id);
        let ask = async || w.engine.request_deletion(&who, id, "wrong").await.unwrap();
        let first = ask().await;
        assert_eq!(ask().await, first);
        w.engine.run_review().await.unwrap();
        if refused {
            let no = w.engine.approve_change(&lead(), &first, false, "no").await;
            no.unwrap();
        } else {
            vote(&w, &first).await;
            let mut line = there.pointer.clone();
            line.note = Some("checked".into());
            let file = edit_cards(&w, &there.node, |file| file.put(line)).await;
            let other = NewPr {
                branch: "by-hand/note".into(),
                base: String::new(),
                title: "A note".into(),
                body: String::new(),
                message: "A note".into(),
                author: None,
                changes: vec![file],
            };
            w.flaky_forge.merged_before.lock().unwrap().push(other);
        }
        w.flaky_forge.fail_closes.store(1, Ordering::SeqCst);
        w.engine.run_review().await.unwrap();
        let old = w.store.get_pr(&first).await.unwrap().unwrap();
        assert_eq!(old.state, PrState::Open);
        let second = ask().await;
        assert_ne!(second, first, "{refused}");
        assert_eq!(old.replaced_by, (!refused).then(|| second.clone()));
        if refused {
            w.engine.run_review().await.unwrap();
            vote(&w, &second).await;
        }
        w.settle().await;
        assert!(card(&w, id).await.is_none(), "{refused}");
        assert!(w.forge.open_prs().await.unwrap().is_empty());
        assert_whole(&w).await;
    }
}

/// The same for a policy file that somebody else changed first, so that the first pull request
/// does not fit any more.
#[tokio::test]
async fn a_policy_change_that_is_asked_for_again_does_not_end_with_the_first_one() {
    let people = levels(&[("L3", "approve: [human:leads]")]);
    let w = World::with(Setup::default().levels(&people)).await;
    let (admin, new) = (World::admin(), "find: { results: 2 }\n");
    let ask = async || {
        w.engine
            .propose_config(&admin, "settings", new, "shorter")
            .await
    };
    let first = ask().await.unwrap();
    let file = FileChange {
        path: config_file("settings"),
        content: Some(b"find: { results: 3 }\n".to_vec()),
    };
    let by_hand = open_by_hand(&w, "settings", vec![file]).await;
    w.engine.run_review().await.unwrap();
    merge_by_hand(&w, &by_hand).await;
    vote(&w, &first).await;
    w.flaky_forge.fail_closes.store(1, Ordering::SeqCst);
    w.engine.run_review().await.unwrap();
    let old = w.store.get_pr(&first).await.unwrap().unwrap();
    assert_eq!((old.state, old.replaced_by), (PrState::Open, None));
    let second = ask().await.unwrap();
    assert_ne!(second, first);
    w.engine.run_review().await.unwrap();
    vote(&w, &second).await;
    w.settle().await;
    for (pr, state) in [(first, PrState::Closed), (second, PrState::Merged)] {
        assert_eq!(w.forge.get_pr(&pr).await.unwrap().state, state);
    }
    assert_eq!(w.engine.loaded().policy.settings.find.results, 2);
}

#[tokio::test]
async fn our_own_pull_request_is_not_a_stranger_while_it_is_opened() {
    let w = World::new().await;
    let node = "id: finance\ntitle: Finance\nsummary: Budget, invoices, vendors, contracts and travel costs.\nfixed: true\n";
    let open = |branch: &str| NewPr {
        branch: branch.into(),
        base: String::new(),
        title: "Travel".into(),
        body: String::new(),
        message: "Travel".into(),
        author: None,
        changes: vec![FileChange {
            path: "tree/finance/node.yaml".into(),
            content: Some(node.into()),
        }],
    };
    let head = w.forge.head().await.unwrap().unwrap();
    let ours = NewPr {
        base: head,
        ..open("ygg/admin/0123456789ab")
    };
    let id = w.forge.open_pr(ours).await.unwrap().id;
    // The process that opens it did not put it on record yet.
    w.engine.run_review().await.unwrap();
    assert!(w.store.get_pr(&id).await.unwrap().is_none());
    // It never does: it stopped. The change is not lost.
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.merged, [id]);
}

#[tokio::test]
async fn a_vote_during_a_long_review_counts() {
    let main = SlowWriter::gated();
    let setup = Setup {
        reviewers: Some(reviewers(main.clone())),
        ..with_leads()
    };
    let w = World::with(setup).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await.unwrap() });
    main.busy(1).await;
    // The model still reads. A person is faster.
    w.engine
        .approve_change(&lead(), &pr, true, "I was there")
        .await
        .unwrap();
    let queue = w.engine.review_queue(&World::admin()).await.unwrap();
    assert_eq!(queue.waiting[0].missing, ["ai:main"]);
    let seen = w.engine.get_change(&reader(), &pr).await.unwrap();
    assert_eq!(seen.reviews.len(), 1);
    main.open_gate();
    assert_eq!(pass.await.unwrap().merged, [pr.clone()]);
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert!(record.reviews.iter().any(|r| r.by == "emp-5"));
    assert!(w.store.kv_list("votes").await.unwrap().is_empty());

    // Too late: the answer says so.
    let late = w.engine.approve_change(&lead(), &pr, false, "wait").await;
    assert!(matches!(late, Err(Error::Conflict(_))), "{late:?}");
    assert!(w.store.kv_list("votes").await.unwrap().is_empty());
}

/// The leads and a model approve everything, also what a person pushed.
const ONE_LEVEL: &str = "levels: { L0: { approve: [\"ai:main\", \"human:leads\"] } }\norder: [L0]\nrules: []\nguard: { enabled: false }\n";

#[tokio::test]
async fn a_vote_is_for_the_commits_that_the_person_saw() {
    let w = World::with(Setup::default().levels(ONE_LEVEL)).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.waiting, [pr.clone()]);
    w.engine
        .approve_change(&lead(), &pr, true, "fine")
        .await
        .unwrap();
    // Someone pushes to the branch after the vote.
    let head = w.forge.get_pr(&pr).await.unwrap().head_commit;
    let sneaky = FileChange {
        path: "tree/finance/node.yaml".into(),
        content: Some("id: finance\ntitle: Finance\nsummary: Everything.\nfixed: true\n".into()),
    };
    w.forge
        .commit_to_pr(&pr, &head, vec![sneaky], "quick")
        .await
        .unwrap();
    let r = w.engine.run_review().await.unwrap();
    assert!(r.merged.is_empty(), "the vote was for something else");
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert!(record.reviews.iter().all(|r| r.by != "emp-5"));
    // The next vote is for what is there now.
    w.engine
        .approve_change(&lead(), &pr, true, "I read it again")
        .await
        .unwrap();
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
}

/// The description can tell about new commits already when the person who read
/// the old ones says yes.
#[tokio::test]
async fn a_vote_names_the_commit_that_the_person_read() {
    let w = World::with(Setup::default().levels(ONE_LEVEL)).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    w.engine.run_review().await.unwrap();
    let read = w.engine.get_change(&lead(), &pr).await.unwrap().head;
    let queue = w.engine.review_queue(&lead()).await.unwrap();
    assert_eq!(queue.waiting[0].head, read);
    let sneaky = FileChange {
        path: "tree/finance/node.yaml".into(),
        content: Some("id: finance\ntitle: Finance\nsummary: Everything.\nfixed: true\n".into()),
    };
    w.forge
        .commit_to_pr(&pr, &read, vec![sneaky], "quick")
        .await
        .unwrap();
    // The merge bot looks at the new commit and describes it.
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.waiting, [pr.clone()]);
    let who = lead();
    let vote = async |head: &str, yes| {
        let vote = w.engine.approve_commit(&who, &pr, Some(head), yes, "yes");
        vote.await
    };
    for yes in [true, false] {
        let old = vote(&read, yes).await;
        assert!(
            matches!(&old, Err(Error::Conflict(e)) if e.contains("Read the change again")),
            "{old:?}"
        );
    }
    assert!(w.engine.run_review().await.unwrap().merged.is_empty());
    let now = w.engine.get_change(&lead(), &pr).await.unwrap().head;
    assert_ne!(now, read);
    assert_eq!(vote(&now, true).await.unwrap(), now);
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
}

#[tokio::test]
async fn a_vote_counts_after_the_merge_bot_took_a_card_out() {
    let main = SlowWriter::gated();
    main.set("canary", Trouble::Unsupported);
    let setup = Setup {
        reviewers: Some(reviewers(main.clone())),
        ..with_leads()
    };
    let w = World::with(setup).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", CANARY).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await.unwrap() });
    main.busy(1).await;
    // This vote is for both cards. One of them leaves right after it.
    let read = w.engine.get_change(&lead(), &pr).await.unwrap().head;
    w.engine
        .approve_change(&lead(), &pr, true, "both are right")
        .await
        .unwrap();
    main.open_gate();
    assert_eq!(pass.await.unwrap().waiting, [pr.clone()]);
    // So is a vote that comes later from somebody who read both.
    let who = lead();
    let later = w.engine.approve_commit(&who, &pr, Some(&read), true, "yes");
    assert_ne!(later.await.unwrap(), read);
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
    assert_eq!(w.store.card_count().await.unwrap(), 1);
}

#[tokio::test]
async fn a_vote_follows_to_the_rebuilt_pull_request() {
    let w = World::with(with_leads()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "platform", CANARY).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    w.engine.run_review().await.unwrap();
    for pr in &prs {
        let voted = w.engine.approve_change(&lead(), pr, true, "yes").await;
        voted.unwrap();
    }
    // The merge bot stops in the middle of the rebuild.
    w.flaky_forge.fail_closes.store(1, Ordering::SeqCst);
    let r = w.engine.run_review().await.unwrap();
    assert_eq!((r.merged.len(), r.waiting.len()), (1, 1));
    let old = r.waiting[0].clone();
    let again = w.engine.approve_change(&lead(), &old, false, "no").await;
    let Err(Error::Conflict(why)) = again else {
        panic!("{again:?}");
    };
    let record = w.store.get_pr(&old).await.unwrap().unwrap();
    let new = record.replaced_by.unwrap();
    assert!(why.contains(&format!("continues in pull request {new}")));
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    let record = w.store.get_pr(&new).await.unwrap().unwrap();
    assert!(record.reviews.iter().any(|r| r.by == "emp-5" && r.approve));
}

/// The rebuilt pull request says the same as the old one. Nobody pays for the
/// same answers twice.
#[tokio::test]
async fn a_rebuilt_pull_request_keeps_the_answers_of_the_models() {
    let w = World::with(Setup {
        semantic: true,
        ..with_leads()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "platform", CANARY).await;
    let prs = w.engine.run_pipeline().await.unwrap().prs;
    w.engine.run_review().await.unwrap();
    for pr in &prs {
        let voted = w.engine.approve_change(&lead(), pr, true, "yes").await;
        voted.unwrap();
    }
    let asked = || w.decider.as_ref().unwrap().calls.lock().unwrap().clone();
    let before = asked();
    assert_eq!(before["level:L3"], 2);
    let r = w.engine.run_review().await.unwrap();
    assert_eq!((r.merged.len(), r.rebuilt.len()), (2, 1));
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    for question in ["level:L3", "injection"] {
        assert_eq!(asked()[question], before[question], "{question}");
    }
}

#[tokio::test]
async fn a_card_can_change_after_its_related_card_was_deleted() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    // The newer card replaces the old one. Then someone asks for its deletion.
    w.say("slack", "t-2", "payments", NEWER).await;
    w.settle().await;
    let (newer, _) = carded(&w, "slack:t-2").await;
    w.engine
        .request_deletion(&World::admin(), &newer[0], "privacy request")
        .await
        .unwrap();
    w.settle().await;
    assert!(w.store.get_card(&newer[0]).await.unwrap().is_none());

    // The first text comes from another tool, together with something new.
    w.say("github", "7", "payments", TIMEOUT).await;
    w.say("slack", "t-3", "payments", CANARY).await;
    w.settle().await;
    let (cards, _) = carded(&w, "slack:t-3").await;
    assert!(w.store.get_card(&cards[0]).await.unwrap().is_some());
    let (older, _) = carded(&w, "slack:t-1").await;
    let older = w.store.get_card(&older[0]).await.unwrap().unwrap();
    assert_eq!(older.pointer.superseded_by.as_ref(), Some(&newer[0]));
    let sources: Vec<&str> = older.content.source_keys().collect();
    assert_eq!(sources, ["github:7", "slack:t-1"]);
}
