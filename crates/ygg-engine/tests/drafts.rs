//! What people see of a change before it merges, and what owners and admins
//! can do on their own: drafts, the review queue of an owner, long texts in
//! parts, policy files, links between branches, and the age of the read log.

mod common;

use chrono::Duration;
use common::*;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use ygg_core::Error;
use ygg_core::card::{CardStatus, Pointer};
use ygg_core::event::{HintAction, Hints, Link};
use ygg_core::ids::{CardId, NodeId};
use ygg_core::ports::{HoldReason, PrRecord, PrState, Relation, Store};
use ygg_core::repo::Op;
use ygg_engine::{Actor, FindOptions};

fn person(id: &str) -> Actor {
    Actor::member(id)
}

/// The team of all events here owns their cards.
fn owner() -> Actor {
    Actor::member("emp-3").with_groups(["payments"])
}

async fn record(w: &World, pr: &str) -> PrRecord {
    w.store.get_pr(pr).await.unwrap().unwrap()
}

/// The new cards of a pull request.
fn cards_of(record: &PrRecord) -> Vec<CardId> {
    let cards = record.ops.iter().filter_map(|op| match op {
        Op::PutCard { pointer, .. } => Some(pointer),
        _ => None,
    });
    let new = cards.filter(|p| record.staged.contains(&p.hash));
    new.map(|p| p.id.clone()).collect()
}

/// Five decisions about different things. Upkeep splits a node that has them.
const TOPICS: [&str; 5] = [
    "to deploy the API gateway service with canary releases.",
    "to rotate the service certificates every quarter.",
    "to keep the outage log in the incident channel.",
    "to run the nightly database backup on two servers.",
    "to write all infrastructure code in modules.",
];

fn small_tree() -> Setup {
    Setup::default().settings("tree: { max_children: 4, min_children: 1 }")
}

/// `who` decides five things, and upkeep splits their node. Gives that change.
async fn split(w: &World, who: &str) -> String {
    for (i, topic) in TOPICS.iter().enumerate() {
        let text = format!("{who} decided {topic}");
        let key = format!("slack:s-{i}");
        w.send(of(w, &key, &["emp-1", "emp-2"], &text)).await;
        w.settle().await;
    }
    let up = w.engine.run_upkeep().await.unwrap();
    assert_eq!(up.prs.len(), 1, "the branch has too many cards");
    w.settle().await;
    assert_eq!(record(w, &up.prs[0]).await.state, PrState::Merged);
    up.prs[0].clone()
}

/// An event of `emp-1` and `emp-2`, and its open pull request.
async fn draft(w: &World, key: &str, text: &str) -> (String, CardId) {
    w.send(of(w, key, &["emp-1", "emp-2"], text)).await;
    let (pipeline, _) = w.cycle().await;
    let pr = pipeline.prs[0].clone();
    let cards = cards_of(&record(w, &pr).await);
    assert_eq!(cards.len(), 1);
    (pr, cards[0].clone())
}

/// The policy, with a time to read each new card.
fn a_day_to_read() -> Setup {
    Setup::default().settings("drafts: { wait_hours: 24 }")
}

// ---- drafts

#[tokio::test]
async fn people_read_a_draft_that_names_them() {
    let w = World::with(with_leads()).await;
    let (pr, id) = draft(&w, "slack:t-1", TIMEOUT).await;
    let open = record(&w, &pr).await;
    assert_eq!(open.state, PrState::Open);
    let read = async |who: &Actor| w.engine.read_drafts(who, &open).await.unwrap();

    // In the card, its owner, who decides, and an admin.
    for who in [person("emp-1"), owner(), lead(), World::admin()] {
        let cards = read(&who).await;
        assert_eq!(cards.len(), 1, "{}", who.id);
        assert!(cards[0].what.contains("10s"));
    }
    assert!(read(&reader()).await.is_empty());

    let mine = w
        .engine
        .review_queue(&person("emp-2"))
        .await
        .unwrap()
        .drafts;
    assert_eq!((mine.len(), &mine[0].change), (1, &pr));
    assert_eq!((mine[0].cards.len(), &mine[0].cards[0].id), (1, &id));
    assert_eq!(mine[0].not_before, None);
    let other = w.engine.review_queue(&reader()).await.unwrap();
    assert!(other.drafts.is_empty() && other.waiting.is_empty());

    // Each read is on record.
    let reads = w.audited("read.drafts").await;
    assert_eq!(reads.len(), 4);
    assert_eq!(reads[0].detail["cards"], json!([id]));

    // After the merge it is a card like any other.
    vote(&w, &pr).await;
    w.settle().await;
    let merged = record(&w, &pr).await;
    assert_eq!(merged.state, PrState::Merged);
    let later = w.engine.read_drafts(&person("emp-1"), &merged).await;
    assert!(later.unwrap().is_empty());
    assert!(w.engine.get_card(&reader(), &id).await.is_ok());
}

#[tokio::test]
async fn a_person_in_a_draft_can_stop_it() {
    let w = World::with(with_leads()).await;
    let (pr, id) = draft(&w, "slack:t-1", TIMEOUT).await;

    // Somebody else does not hear that there is such a card.
    let other = w.engine.flag_card(&reader(), &id, "wrong").await;
    assert!(matches!(other, Err(Error::NotFound(_))), "{other:?}");
    let who = person("emp-1");
    let draft = w.engine.flag_card(&who, &id, "it was 12s").await;
    assert!(draft.unwrap(), "it is not merged yet");
    assert_eq!(w.notices.count("flagged"), 1);

    // It leaves the pull request, also when somebody approves that now.
    let voted = w.engine.approve_change(&lead(), &pr, true, "yes").await;
    voted.unwrap();
    w.cycle().await;
    w.settle().await;
    assert_eq!(record(&w, &pr).await.state, PrState::Closed);
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    let queue = w.engine.review_queue(&owner()).await.unwrap();
    assert_eq!(queue.holds.len(), 1);
    let hold = &queue.holds[0];
    assert_eq!(
        (hold.reason, &hold.cards[0].id),
        (HoldReason::Disputed, &id)
    );
    assert!(hold.detail.contains("emp-1"), "{}", hold.detail);
    assert!(hold.detail.contains("it was 12s"), "{}", hold.detail);
    assert!(queue.flagged.is_empty(), "the hold has it now");
    assert!(w.store.kv_list("flagged").await.unwrap().is_empty());

    // The owner says that it is right after all.
    let team = owner();
    let release = w.engine.resolve_hold(&team, &hold.id, true, "it is 10s");
    release.await.unwrap();
    w.settle().await;
    assert_eq!(
        card_of(&w, "slack:t-1").await.pointer.status,
        CardStatus::Active
    );
}

#[tokio::test]
async fn a_new_card_can_wait_for_its_people() {
    let w = World::with(a_day_to_read()).await;
    let (pr, id) = draft(&w, "slack:t-1", TIMEOUT).await;
    let told = |w: &World| {
        let notices = w.notices.0.lock().unwrap();
        let drafts = notices.iter().filter(|n| n.kind == "draft");
        drafts.map(|n| n.to.clone()).collect::<Vec<_>>()
    };
    assert_eq!(told(&w), ["emp-1", "emp-2"]);
    let mine = w
        .engine
        .review_queue(&person("emp-1"))
        .await
        .unwrap()
        .drafts;
    let end = record(&w, &pr).await.created + Duration::hours(24);
    assert_eq!(mine[0].not_before, Some(end));

    // Nothing happens before that, and nobody hears about it twice.
    w.clock.advance(Duration::hours(23));
    for _ in 0..3 {
        let review = w.engine.run_review().await.unwrap();
        assert_eq!(review.waiting, [pr.clone()]);
    }
    assert_eq!(told(&w).len(), 2);
    assert_eq!(w.store.card_count().await.unwrap(), 0);

    // What an admin changes does not wait.
    let node = node("legal", None, "Legal", "Contracts and terms.");
    let admin = World::admin();
    let nodes = w.engine.propose_nodes(&admin, vec![node], vec![], "new");
    let nodes = nodes.await.unwrap();
    let review = w.engine.run_review().await.unwrap();
    assert!(!review.waiting.contains(&nodes), "{review:?}");

    w.clock.advance(Duration::minutes(61));
    w.settle().await;
    let merged = w.store.get_card(&id).await.unwrap();
    assert!(merged.is_some_and(|c| c.pointer.counts()));
    assert!(w.store.list_prs(true).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_draft_that_is_made_again_keeps_its_time() {
    let w = World::with(a_day_to_read()).await;
    let (first, _) = draft(&w, "slack:t-1", TIMEOUT).await;
    let (second, id) = draft(&w, "slack:t-2", CANARY).await;
    w.clock.advance(Duration::hours(25));
    // Both change the same file. So one of them has to be made again.
    let review = w.engine.run_review().await.unwrap();
    assert_eq!(review.rebuilt.len(), 1, "{review:?}");
    let (old, new) = review.rebuilt[0].clone();
    assert_eq!(old, second);
    assert_eq!(review.merged, [first, new], "it does not wait another day");
    assert!(w.store.get_card(&id).await.unwrap().is_some());
    assert_eq!(w.notices.count("draft"), 4);
}

/// Without a draft nobody has something to read.
#[tokio::test]
async fn only_new_cards_wait_for_their_people() {
    let w = World::with(a_day_to_read()).await;
    draft(
        &w,
        "slack:t-1",
        "We propose to set the payment API timeout to 10s.",
    )
    .await;
    w.clock.advance(Duration::hours(25));
    w.settle().await;
    let idea = card_of(&w, "slack:t-1").await;
    assert_eq!(idea.pointer.status, CardStatus::Proposed);
    // Somebody confirms it, and then the people decide it.
    let mut confirm = of(&w, "harness:log-1", &["emp-8"], "Yes, we do that.");
    confirm.links.clear();
    confirm.hints = Some(Hints {
        action: HintAction::Confirm,
        card: Some(idea.content.id.clone()),
        ..Default::default()
    });
    w.send(confirm).await;
    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert!(card.content.people.contains(&"emp-8".to_string()));
    w.say("zoom", "z-9", "payments", TIMEOUT).await;
    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&card), ["slack:t-1", "zoom:z-9"]);
    assert_eq!(card.pointer.status, CardStatus::Active);
}

/// The models read the change for some time. Meanwhile a person in the draft
/// says that it is wrong.
#[tokio::test]
async fn a_draft_can_be_stopped_until_the_last_moment() {
    let main = SlowWriter::gated();
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.send(of(&w, "slack:t-1", &["emp-1", "emp-2"], TIMEOUT))
        .await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let id = cards_of(&record(&w, &pr).await).remove(0);
    let engine = w.engine.clone();
    let bot = tokio::spawn(async move { engine.run_review().await.unwrap() });
    main.busy(1).await;
    let who = person("emp-1");
    let draft = w.engine.flag_card(&who, &id, "it was 12s").await;
    assert!(draft.unwrap(), "the tool says that it leaves");
    main.open_gate();
    assert_eq!(bot.await.unwrap().merged, [""; 0]);
    w.settle().await;
    assert!(w.store.get_card(&id).await.unwrap().is_none());
    let holds = w.engine.review_queue(&owner()).await.unwrap().holds;
    assert_eq!(holds[0].reason, HoldReason::Disputed);
}

/// A source says what the draft says, so the same people can read it.
#[tokio::test]
async fn the_source_of_a_draft_is_for_its_people() {
    let w = World::with(with_leads()).await;
    let key = "google-meet:rec-1";
    let (pr, id) = draft(&w, key, TIMEOUT).await;
    let reads = async |who: &Actor| {
        let part = w.engine.get_source(who, key, 0, None).await;
        match part {
            Ok(part) => part.item.content.contains("10s"),
            Err(e) => {
                // The answer does not tell that there is such a source.
                let none = w.engine.get_source(who, "google-meet:none", 0, None).await;
                let none = none.unwrap_err().to_string();
                assert_eq!(e.to_string(), none.replace("none:", "rec-1:"));
                false
            }
        }
    };
    let everybody = [person("emp-1"), owner(), lead(), World::admin(), reader()];
    let can = async || {
        let mut out = Vec::new();
        for who in &everybody {
            out.push(reads(who).await);
        }
        out
    };
    // In the event, its owner, who decides, an admin, and somebody else.
    assert_eq!(can().await, [true, true, true, true, false]);

    // A person says that it is wrong, so it waits for its owner.
    let who = person("emp-1");
    w.engine.flag_card(&who, &id, "not so").await.unwrap();
    w.cycle().await;
    w.settle().await;
    assert_eq!(record(&w, &pr).await.state, PrState::Closed);
    let hold = w.store.list_holds().await.unwrap().remove(0);
    assert_eq!(can().await, [true, true, false, true, false]);

    // Merged: everybody.
    let team = owner();
    let release = w.engine.resolve_hold(&team, &hold.id, true, "it is so");
    release.await.unwrap();
    w.settle().await;
    assert_eq!(can().await, [true; 5]);

    // Hidden: its owner decides what happens to it.
    let admin = World::admin();
    w.engine.quarantine(&admin, &id, "check it").await.unwrap();
    assert_eq!(can().await, [true, true, false, true, false]);
}

/// An event comes again, so it has left its pull request. This one still brings the card. So
/// its people can still read the event, and nobody else.
#[tokio::test]
async fn a_source_that_comes_again_is_for_the_people_of_its_draft_too() {
    let w = World::with(with_leads()).await;
    let reads = async |who: &Actor, key: &str| {
        let part = w.engine.get_source(who, key, 0, None).await;
        part.is_ok()
    };
    let leaves = async |key: &str, pr: &str| {
        let note = json!({ "from": [pr] });
        w.store.kv_put("again", key, note).await.unwrap();
        w.engine.run_review().await.unwrap();
        let open = record(&w, pr).await;
        assert_eq!((open.state, open.sources.len()), (PrState::Open, 0));
    };
    let (one, two) = ("google-meet:rec-1", "slack:t-2");
    let (pr, id) = draft(&w, one, TIMEOUT).await;
    leaves(one, &pr).await;
    for who in [person("emp-1"), owner(), lead(), World::admin()] {
        assert!(reads(&who, one).await, "{who:?}");
    }
    assert!(!reads(&reader(), one).await);

    // The card merges, and another event backs it. Then somebody hides the card. Who decides
    // about the change can read the new source, but not the old one.
    vote(&w, &pr).await;
    w.settle().await;
    assert!(w.store.get_card(&id).await.unwrap().is_some());
    w.send(of(&w, two, &["emp-2"], AGAIN)).await;
    let next = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    leaves(two, &next).await;
    assert!(reads(&lead(), one).await && reads(&lead(), two).await);
    w.engine
        .quarantine(&World::admin(), &id, "check it")
        .await
        .unwrap();
    assert!(!reads(&lead(), one).await);
}

/// The events of a team share a pull request. Who can read one card of it, or
/// a merged card that an event repeats, cannot read what the others said.
#[tokio::test]
async fn a_shared_change_does_not_share_its_sources() {
    let w = World::with(with_leads()).await;
    let reads = async |who: &Actor, key: &str| {
        let part = w.engine.get_source(who, key, 0, None).await;
        let none = |e: &Error| assert!(e.to_string().contains("no text is kept"), "{e}");
        part.inspect_err(none).is_ok()
    };
    let yes = async |pr: &str| {
        let vote = w.engine.approve_change(&lead(), pr, true, "right").await;
        vote.unwrap();
        w.settle().await;
    };
    let (one, other) = ("google-meet:rec-1", "slack:t-9");
    let (ann, bob) = (person("emp-1"), person("emp-8"));
    w.send(of(&w, one, &["emp-1"], TIMEOUT)).await;
    w.send(of(&w, other, &["emp-8"], CANARY)).await;
    let (pipeline, _) = w.cycle().await;
    let [pr] = pipeline.prs.try_into().unwrap();
    let open = record(&w, &pr).await;
    assert_eq!(open.sources, [one, other]);
    for (who, own, others) in [(&ann, one, other), (&bob, other, one)] {
        let drafts = w.engine.read_drafts(who, &open).await.unwrap();
        assert_eq!(drafts.len(), 1);
        assert!(reads(who, own).await, "{own}");
        assert!(!reads(who, others).await, "{others}");
    }
    yes(&pr).await;
    assert!(reads(&ann, other).await && reads(&bob, one).await);

    // It repeats a card that everybody can read, and says something new.
    let both = format!("{AGAIN} We agreed to pay vendor invoices within 30 days.");
    let third = "zoom:z-1";
    w.send(of(&w, third, &["emp-1"], &both)).await;
    w.cycle().await;
    assert!(reads(&ann, third).await);
    assert!(!reads(&bob, third).await, "nobody approved it yet");
    let pr = carded(&w, third).await.1.unwrap();
    yes(&pr).await;
    assert!(reads(&bob, third).await);
}

#[tokio::test]
async fn an_update_of_a_card_can_be_stopped_too() {
    let w = World::with(a_day_to_read()).await;
    draft(&w, "slack:t-1", TIMEOUT).await;
    w.clock.advance(Duration::hours(25));
    w.settle().await;
    let old = card_of(&w, "slack:t-1").await;
    let (_, id) = draft(&w, "slack:t-2", NEWER).await;
    let who = person("emp-2");
    let flagged = w.engine.flag_card(&who, &id, "not decided").await;
    assert!(flagged.unwrap());
    w.clock.advance(Duration::hours(25));
    w.settle().await;
    let same = card_of(&w, "slack:t-1").await;
    assert_eq!(same.pointer, old.pointer, "the old card still counts");
    assert_eq!(
        w.engine.review_queue(&owner()).await.unwrap().holds.len(),
        1
    );
    state::assert_whole(&w).await;
}

#[tokio::test]
async fn an_owner_reads_what_everybody_says_about_a_draft() {
    let w = World::with(with_leads()).await;
    let (_, id) = draft(&w, "slack:t-1", TIMEOUT).await;
    let (one, two) = (person("emp-1"), World::admin());
    w.engine.flag_card(&one, &id, "it was 12s").await.unwrap();
    w.engine.flag_card(&two, &id, "a typo").await.unwrap();
    w.cycle().await;
    let queue = w.engine.review_queue(&owner()).await.unwrap();
    let detail = &queue.holds[0].detail;
    assert!(
        detail.contains("it was 12s") && detail.contains("a typo"),
        "{detail}"
    );
    assert!(w.store.kv_list("flagged").await.unwrap().is_empty());
}

// ---- the queue of an owner

#[tokio::test]
async fn a_report_does_not_replace_the_one_of_somebody_else() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    // An older version kept one report for a card.
    let old = json!({ "by": "emp-7", "reason": "old", "at": w.engine.now() });
    w.store.kv_put("flagged", id.as_str(), old).await.unwrap();
    for (who, why) in [
        (reader(), "it has data of a customer"),
        (person("emp-1"), "a typo"),
        // A person has one report: the newest.
        (person("emp-1"), "two typos"),
    ] {
        w.engine.flag_card(&who, &id, why).await.unwrap();
    }
    let queue = async || w.engine.review_queue(&owner()).await.unwrap().flagged;
    let flagged = queue().await;
    assert!(flagged.iter().all(|(card, _)| card == id.as_str()));
    let mut reasons: Vec<&str> = flagged
        .iter()
        .map(|(_, n)| n["reason"].as_str().unwrap())
        .collect();
    reasons.sort_unstable();
    assert_eq!(reasons, ["it has data of a customer", "old", "two typos"]);
    w.engine.clear_flag(&owner(), &id).await.unwrap();
    assert_eq!(queue().await, []);
    assert_eq!(w.store.kv_list("flagged").await.unwrap(), []);
}

#[tokio::test]
async fn an_owner_sees_what_happens_to_the_cards_of_the_team() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    let queue = async |who: &Actor| w.engine.review_queue(who).await.unwrap();

    let draft = w.engine.flag_card(&reader(), &id, "it is old").await;
    assert!(!draft.unwrap(), "it is merged");
    assert_eq!(queue(&owner()).await.flagged.len(), 1);
    assert_eq!(queue(&World::admin()).await.flagged.len(), 1);
    assert!(queue(&reader()).await.flagged.is_empty());
    let denied = w.engine.clear_flag(&reader(), &id).await;
    assert!(matches!(denied, Err(Error::Denied(_))), "{denied:?}");
    w.engine.clear_flag(&owner(), &id).await.unwrap();
    assert!(queue(&World::admin()).await.flagged.is_empty());

    let admin = World::admin();
    w.engine.quarantine(&admin, &id, "wrong").await.unwrap();
    assert_eq!(queue(&owner()).await.quarantined, [id.to_string()]);
    assert!(queue(&reader()).await.quarantined.is_empty());
}

#[tokio::test]
async fn a_long_held_text_is_read_in_parts() {
    let w = World::new().await;
    let talk = "We agreed the merger closes in March. ".repeat(900);
    let talk = talk.trim_end();
    w.say("google-meet", "rec-1", "payments", talk).await;
    w.cycle().await;
    let queue = w.engine.review_queue(&owner()).await.unwrap();
    let hold = &queue.holds[0];
    assert_eq!(hold.reason, HoldReason::Confidential);
    let start = &hold.event.as_ref().unwrap().content;
    assert!(start.chars().count() <= 601, "only the start of it");

    let mut all = String::new();
    let mut next = Some(0);
    while let Some(offset) = next {
        let part = w.engine.get_hold(&owner(), &hold.id, offset).await.unwrap();
        assert_eq!(part.chars, talk.chars().count());
        all.push_str(&part.item.event.unwrap().content);
        next = part.next_offset;
    }
    assert_eq!(all, talk);
    let other = w.engine.get_hold(&reader(), &hold.id, 0).await;
    assert!(matches!(other, Err(Error::Denied(_))), "{other:?}");
}

/// The tool `log_decision` sends the same words as hints and as content.
#[tokio::test]
async fn an_answer_has_the_words_of_a_logged_decision_only_once() {
    fn size(v: &impl serde::Serialize) -> usize {
        serde_json::to_string(v).unwrap().len()
    }
    let w = World::new().await;
    // Nearly as long as a logged decision can be.
    let long = "We agreed the merger closes in March. ".repeat(150);
    let title = "Merger";
    w.log(
        "emp-1",
        "payments",
        "log-1",
        title,
        long.trim(),
        "It is time.",
    )
    .await;
    // Words that are only in the hints stay, but not all of them.
    let mut other = w.event("tickets", "t-1", "payments", "The merger is off.");
    other.hints = Some(Hints {
        what: Some(long.repeat(6)),
        ..Default::default()
    });
    w.send(other).await;
    w.cycle().await;
    let queue = w.engine.review_queue(&owner()).await.unwrap();
    assert_eq!(queue.holds.len(), 2);
    for hold in &queue.holds {
        assert!(size(hold) < 5_000, "{}", size(hold));
        let id = &hold.event.as_ref().unwrap().id;
        let part = w.engine.get_hold(&owner(), &hold.id, 0).await.unwrap();
        let most = if id == "t-1" { 22_000 } else { 8_000 };
        assert!(size(&part) < most, "{id}: {}", size(&part));
        let hints = part.item.event.unwrap().hints.unwrap();
        assert_eq!(hints.what.is_some(), id == "t-1", "{id}");
    }

    let long = format!("{TIMEOUT} {}", "They talked about lunch. ".repeat(200));
    let why = "Slow calls blocked the queue.";
    let key = w
        .log("emp-1", "payments", "log-2", "Payment API", &long, why)
        .await;
    w.settle().await;
    let part = w.engine.get_source(&reader(), &key, 0, Some(100)).await;
    let part = part.unwrap();
    assert!(size(&part) < 2_000, "{}", size(&part));
    assert_eq!(part.item.content.chars().count(), 100);
}

#[tokio::test]
async fn many_held_items_come_in_several_answers() {
    let mut w = World::new().await;
    for n in 0..35 {
        let text = format!("The merger number {n} closes in March.");
        w.say("google-meet", &format!("rec-{n}"), "payments", &text)
            .await;
    }
    w.settle().await;
    let mut seen = BTreeSet::new();
    let first = w.engine.review_queue(&owner()).await.unwrap();
    assert_eq!((first.holds.len(), first.more_holds), (30, 5));
    let rest = w.engine.review_queue_after(&owner(), 30).await.unwrap();
    assert_eq!((rest.holds.len(), rest.more_holds), (5, 0));
    seen.extend(first.holds.into_iter().chain(rest.holds).map(|h| h.id));
    assert_eq!(seen.len(), 35);
    let end = w.engine.review_queue_after(&owner(), 99).await.unwrap();
    assert!(end.holds.is_empty() && end.more_holds == 0);
    let other = w.engine.review_queue(&reader()).await.unwrap();
    assert!(other.holds.is_empty() && other.more_holds == 0);

    // Only what an answer shows is read. All texts together can be too much
    // for the memory of the process.
    let faults = w.with_outages().await;
    let read = Arc::new(AtomicUsize::new(0));
    let counter = read.clone();
    faults.set(move |call| {
        counter.fetch_add(call.starts_with("get_hold ").into(), Ordering::SeqCst);
        let all = ["list_holds", "holds_about"].map(|name| call.starts_with(name));
        let all = all.contains(&true);
        all.then(|| Error::external("this reads the texts of all"))
    });
    for who in [owner(), World::admin()] {
        read.store(0, Ordering::SeqCst);
        let first = w.engine.review_queue(&who).await.unwrap();
        assert_eq!((first.holds.len(), first.more_holds), (30, 5));
        assert_eq!(read.load(Ordering::SeqCst), 30, "{}", who.id);
    }
}

/// Everybody can report a card with many words, and send an event with many
/// names.
#[tokio::test]
async fn long_lists_do_not_fill_the_queue() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    let long = "This is not right. ".repeat(500);
    for n in 0..52 {
        let who = Actor::member(format!("emp-{n}"));
        w.engine.flag_card(&who, &id, &long).await.unwrap();
    }
    let queue = w.engine.review_queue(&World::admin()).await.unwrap();
    assert_eq!((queue.flagged.len(), queue.more_flagged), (50, 2));
    let (card, note) = &queue.flagged[0];
    assert_eq!(card, id.as_str());
    assert!(note["reason"].as_str().unwrap().chars().count() < 700);

    let mut other = w.event("tickets", "t-1", "payments", "The merger is off.");
    other.people = (0..500).map(|n| format!("emp-{n}")).collect();
    let link = |n| Link::new("issue", format!("PAY-{n}"));
    other.links = (0..199).map(link).collect();
    let far = format!("https://tickets.example/{}", "x".repeat(1_900));
    other.links.insert(0, Link::new("issue", far));
    w.send(other).await;
    w.cycle().await;
    let queue = w.engine.review_queue(&World::admin()).await.unwrap();
    let held = queue.holds[0].event.as_ref().unwrap();
    assert_eq!((held.people.len(), held.links.len()), (20, 20));
    assert!(serde_json::to_string(held).unwrap().len() < 3_000);
}

#[tokio::test]
async fn a_long_source_is_read_in_parts() {
    let w = World::new().await;
    let talk = format!("{TIMEOUT} {}", "They talked about lunch. ".repeat(2000));
    w.say("google-meet", "rec-1", "payments", &talk).await;
    w.settle().await;
    let who = reader();
    let get = async |offset, max| {
        let key = "google-meet:rec-1";
        let part = w.engine.get_source(&who, key, offset, max).await;
        part.unwrap()
    };
    let mut all = String::new();
    let mut next = Some(0);
    let mut parts = 0;
    while let Some(offset) = next {
        let part = get(offset, None).await;
        all.push_str(&part.item.content);
        next = part.next_offset;
        parts += 1;
    }
    assert_eq!((all.trim_end(), parts), (talk.trim_end(), 3));
    let one = get(3, Some(7)).await;
    assert_eq!((&*one.item.content, one.next_offset), ("decided", Some(10)));
    assert_eq!(get(1_000_000, None).await.item.content, "");
}

// ---- admins

#[tokio::test]
async fn an_admin_reads_a_policy_file_before_a_change() {
    let w = World::new().await;
    let admin = World::admin();
    let filters = w.engine.get_policy(&admin, "filters").await.unwrap();
    assert_eq!(filters.name, "filters");
    assert!(filters.yaml.contains("confidential"));
    let changed = format!("{}\n# Checked in December.\n", filters.yaml.trim_end());
    let pr = w
        .engine
        .propose_config(&admin, "filters", &changed, "a note");
    pr.await.unwrap();
    w.settle().await;
    let now = w.engine.get_policy(&admin, "filters").await.unwrap();
    assert_eq!((now.yaml, now.built_in), (changed, false));

    let member = w.engine.get_policy(&owner(), "filters").await;
    assert!(matches!(member, Err(Error::Denied(_))), "{member:?}");
    let unknown = w.engine.get_policy(&admin, "../ygg").await;
    assert!(matches!(unknown, Err(Error::Invalid(_))), "{unknown:?}");
}

#[tokio::test]
async fn a_new_connector_is_described_in_plain_words() {
    let w = World::new().await;
    let entry = json!({
        "connectors": [{
            "name": "acme-chat",
            "version": "1.0.0",
            "tier": "community",
            "sha256": "0".repeat(64),
            "publisher_key": "ab".repeat(32),
            "signature": "0".repeat(128),
            "hosts": ["api.example.com"],
            "secrets": ["ACME_KEY"],
        }],
    });
    // JSON is YAML too.
    let (admin, yaml) = (World::admin(), entry.to_string());
    let pr = w
        .engine
        .propose_config(&admin, "connectors", &yaml, "A small fix.");
    let body = w.forge.body(&pr.await.unwrap()).unwrap();
    for words in [
        "What this changes for the connectors",
        "New connector `acme-chat` 1.0.0, community",
        "It can reach: api.example.com. It can read the secrets: ACME_KEY.",
    ] {
        assert!(body.contains(words), "{words} is not in {body}");
    }
}

#[tokio::test]
async fn the_owner_of_a_branch_hears_when_it_changes() {
    let mut nodes = seed();
    nodes[0].owner = Some("eng-leads".into());
    let w = World::with(Setup {
        nodes: Some(nodes),
        ..small_tree()
    })
    .await;
    let change = split(&w, "We").await;
    let notices = w.notices.0.lock().unwrap();
    let heard = notices.iter().filter(|n| n.detail["pr"] == change);
    let heard: Vec<&str> = heard.map(|n| &*n.to).collect();
    assert!(heard.contains(&"eng-leads"), "{heard:?}");
}

// ---- links between branches

#[tokio::test]
async fn a_card_names_cards_about_the_same_in_other_branches() {
    // The model that compares two cards sees no duplicate and no conflict.
    let (writer, script) = ScriptedWriter::new("test/writer");
    *script.relation.lock().unwrap() = Some(Relation::Different);
    let w = World::with(Setup {
        semantic: true,
        writer: Some(writer),
        ..Setup::default().settings("dedup: { similarity_threshold: 0.5 }")
    })
    .await;
    let code = "We decided to set the payment API timeout to 10s after the outage.";
    let money = "We decided to set the payment budget for vendors and contracts after the outage.";
    let other = "We decided to set the unrelated-topic budget for vendors after the outage.";
    w.say("slack", "t-1", "payments", code).await;
    w.settle().await;
    let first = card_of(&w, "slack:t-1").await;
    w.say("slack", "t-2", "payments", money).await;
    w.settle().await;
    let second = card_of(&w, "slack:t-2").await;
    let top = |n: &NodeId| w.engine.loaded().tree.top_of(n).cloned();
    assert_ne!(top(&first.node), top(&second.node));
    assert_eq!(second.pointer.see_also, [first.content.id.clone()]);
    let only_link = Pointer {
        see_also: vec![],
        ..second.pointer.clone()
    };
    assert_eq!(only_link.supersedes, [] as [CardId; 0]);
    assert!(only_link.conflicts_with.is_empty());

    // The answer of a search says it.
    let found = w
        .engine
        .find(
            &reader(),
            "vendors contracts budget",
            &FindOptions::default(),
        )
        .await
        .unwrap();
    let hit = found.results.iter().find(|f| f.id == second.content.id);
    assert_eq!(hit.unwrap().see_also, [first.content.id.clone()]);

    // The decision model says that this one is about something else.
    w.say("slack", "t-3", "payments", other).await;
    w.settle().await;
    let third = card_of(&w, "slack:t-3").await;
    assert_eq!(third.pointer.see_also, [] as [CardId; 0]);
    state::assert_whole(&w).await;
}

/// A card waits for people, and it names a card of another branch. Meanwhile its own node gets
/// a child node. So the card goes there, and not to the card that it names.
#[tokio::test]
async fn a_card_stays_in_its_branch_when_its_node_gets_a_child_node() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    *script.relation.lock().unwrap() = Some(Relation::Different);
    let w = World::with(Setup {
        semantic: true,
        writer: Some(writer),
        ..with_leads().settings("dedup: { similarity_threshold: 0.5 }")
    })
    .await;
    let code = "We decided to set the payment API timeout to 10s after the outage.";
    let money = "We decided to set the payment budget for vendors and contracts after the outage.";
    w.say("slack", "t-1", "payments", code).await;
    w.settle().await;
    vote(&w, &carded(&w, "slack:t-1").await.1.unwrap()).await;
    w.settle().await;
    let first = card_of(&w, "slack:t-1").await;
    w.say("slack", "t-2", "payments", money).await;
    w.settle().await;
    let child = node(
        "vendors",
        Some("finance"),
        "Vendors",
        "Vendors and contracts.",
    );
    let admin = World::admin();
    let new = w
        .engine
        .propose_nodes(&admin, vec![child], vec![], "more room");
    new.await.unwrap();
    w.settle().await;
    assert!(w.engine.loaded().tree.get(&nid("vendors")).is_some());
    let (_, pr) = carded(&w, "slack:t-2").await;
    vote(&w, &pr.unwrap()).await;
    w.settle().await;
    let second = card_of(&w, "slack:t-2").await;
    assert_eq!(second.pointer.see_also, [first.content.id]);
    assert_eq!(second.node, nid("vendors"));
    state::assert_whole(&w).await;
}

/// The line of a deleted card stays in its file, and it names another card that
/// is deleted later. The node of that line can still be divided.
#[tokio::test]
async fn a_node_can_be_divided_when_a_deleted_card_names_another_one() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    *script.relation.lock().unwrap() = Some(Relation::Different);
    let w = World::with(Setup {
        semantic: true,
        writer: Some(writer),
        ..Setup::default().settings("dedup: { similarity_threshold: 0.5 }")
    })
    .await;
    let code = "We decided to set the payment API timeout to 10s after the outage.";
    let money = "We decided to set the payment budget for vendors and contracts after the outage.";
    for (id, text) in [("t-1", code), ("t-2", money)] {
        w.say("slack", id, "payments", text).await;
        w.settle().await;
    }
    let [first, second] = ["slack:t-1", "slack:t-2"].map(|key| card_of(&w, key));
    let (first, second) = (first.await.content.id, second.await);
    assert_eq!(second.pointer.see_also, [first.clone()]);
    let admin = World::admin();
    for card in [&second.content.id, &first] {
        let gone = w.engine.request_deletion(&admin, card, "privacy request");
        gone.await.unwrap();
        w.settle().await;
        assert!(common::card(&w, card).await.is_none());
    }
    let main = state::main_branch(&w).await;
    let mut lines = main.cards.iter().map(|(_, p)| p);
    let line = lines.find(|p| p.id == second.content.id).unwrap();
    assert!(line.deleted && line.see_also == [first], "{line:?}");

    let child = node(
        "vendors",
        Some(second.node.as_str()),
        "Vendors",
        "Contracts.",
    );
    let divide = w
        .engine
        .propose_nodes(&admin, vec![child], vec![], "more detail");
    let divide = divide.await.unwrap();
    w.settle().await;
    assert_eq!(record(&w, &divide).await.state, PrState::Merged);
    state::assert_whole(&w).await;
}

// ---- what is kept

#[tokio::test]
async fn the_text_of_a_new_node_names_nobody() {
    let w = World::with(small_tree()).await;
    split(&w, "emp-1").await;
    let tree = w.engine.loaded().tree.clone();
    let new: Vec<_> = tree.iter().filter(|n| !n.fixed).collect();
    assert!(new.len() >= 2, "the branch was split");
    for node in new {
        let text = format!("{} {}", node.title, node.summary);
        assert!(!text.contains("emp-1"), "{text}");
    }
}

#[tokio::test]
async fn the_log_of_reads_has_an_end() {
    for (days, left) in [(30, 0), (0, 1)] {
        let policy = format!("retention: {{ read_log_days: {days} }}");
        let w = World::with(Setup::default().settings(&policy)).await;
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let options = FindOptions::default();
        let find = async || w.engine.find(&reader(), "timeout", &options).await;
        find().await.unwrap();
        w.clock.advance(Duration::days(31));
        w.engine.run_upkeep().await.unwrap();
        assert_eq!(w.audited("read.find").await.len(), left);
        find().await.unwrap();
        w.engine.run_upkeep().await.unwrap();
        assert_eq!(w.audited("read.find").await.len(), left + 1);
        assert_eq!(w.audited("merge").await.len(), 1, "that stays");
    }
}
