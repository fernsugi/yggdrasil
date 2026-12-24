//! The main flows, end to end: event in, pull request, review, merge, find.

mod common;

use common::*;
use ygg_core::card::{CardRecord, CardStatus};
use ygg_core::ids::NodeId;
use ygg_core::ports::{AuditQuery, Forge, PrState, Queue, SourceOutcome, Store};
use ygg_core::repo::CardsFile;
use ygg_core::tree::cards_file;
use ygg_engine::{Actor, FindOptions};

const TIMEOUT: &str = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";

fn eng() -> NodeId {
    NodeId::parse("engineering").unwrap()
}

#[tokio::test]
async fn a_logged_decision_becomes_a_card_that_find_returns() {
    let w = World::new().await;
    let key = w
        .log(
            "emp-7",
            "payments",
            "log-1",
            "Payment API timeout 30s to 10s",
            "The payment API timeout is now 10s.",
            "Slow calls blocked the queue in the outage on 12/1.",
        )
        .await;
    assert_eq!(key, "harness:log-1");
    assert_eq!(w.queue.depth().await.unwrap(), 1);

    // Pipeline: one pull request, nothing merged yet, the event is acknowledged.
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.events, p.carded, p.prs.len()), (1, 1, 1));
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    let pr = &p.prs[0];
    let reader = Actor::member("emp-9");
    assert!(
        w.engine
            .find(&reader, "payment timeout", &FindOptions::default())
            .await
            .unwrap()
            .results
            .is_empty(),
        "staged text must not be readable"
    );
    // Git holds a hash, not the text. The description holds the text.
    let info = w.forge.get_pr(pr).await.unwrap();
    let path = cards_file(&eng(), &eng());
    let on_branch = String::from_utf8(
        w.forge
            .read(&info.head_commit, &path)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(on_branch.contains("sha256:") && !on_branch.contains("timeout"));
    assert!(
        w.forge
            .body(pr)
            .unwrap()
            .contains("The payment API timeout is now 10s.")
    );

    // Merge bot: level L0, one AI approval, merged.
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.merged, [pr.clone()]);
    let record = w.store.get_pr(pr).await.unwrap().unwrap();
    assert_eq!(
        (record.state, record.level.as_str(), record.applied),
        (PrState::Merged, "L0", true)
    );
    assert_eq!(record.reviews.len(), 1);
    assert_eq!(record.author.as_deref(), Some("emp-7"));

    // Find: the card with its place in the tree.
    let found = w
        .engine
        .find(
            &reader,
            "why is the payment timeout 10s?",
            &FindOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(found.results.len(), 1);
    let card = &found.results[0];
    assert_eq!(card.title, "Payment API timeout 30s to 10s");
    assert_eq!(card.status, CardStatus::Active);
    assert_eq!(card.path, ["Engineering"]);
    assert_eq!(card.owner, "payments");
    assert!(card.why.contains("outage"));
    assert!(
        card.links
            .iter()
            .any(|l| l.kind == "source" && l.target == "harness:log-1")
    );
    assert!(found.hops >= 1);

    // The main branch of the real Git repository holds the pointer.
    let head = w.forge.head().await.unwrap().unwrap();
    let file = CardsFile::parse(&w.forge.read(&head, &path).await.unwrap().unwrap()).unwrap();
    assert_eq!(file.get(&card.id).unwrap().status, CardStatus::Active);

    // The source text is kept, and the audit log has the whole story.
    let doc = w.store.get_source("harness:log-1").await.unwrap().unwrap();
    assert!(doc.event.is_some());
    assert!(matches!(doc.outcome, SourceOutcome::Carded { .. }));
    let actions: Vec<String> = w
        .store
        .audit_query(&AuditQuery {
            limit: Some(50),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.action)
        .collect();
    for expected in ["ingest.submit", "pr.open", "merge", "read.find"] {
        assert!(
            actions.iter().any(|a| a == expected),
            "audit log misses {expected}: {actions:?}"
        );
    }
    let merge = w
        .store
        .audit_query(&AuditQuery {
            action: Some("merge".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .remove(0);
    assert_eq!(merge.detail["level"], "L0");
    assert_eq!(merge.detail["reviews"][0]["by"], "baseline/marker-writer");
    assert_eq!(merge.detail["reviews"][0]["prompt_version"], "baseline-1");
}

#[tokio::test]
async fn the_same_decision_again_adds_a_source_and_no_card() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);

    // The next day in chat, then in the code change: the same decision.
    w.say(
        "slack",
        "t-77",
        "payments",
        "FYI we agreed the payment API timeout is 10s now.",
    )
    .await;
    w.settle().await;
    w.say(
        "github",
        "payments/pull/4821",
        "payments",
        "We decided to set the payment API timeout to 10s. This change sets it in the config.",
    )
    .await;
    w.settle().await;

    assert_eq!(
        w.store.card_count().await.unwrap(),
        1,
        "one decision is one card"
    );
    let found = w
        .engine
        .find(
            &Actor::member("emp-9"),
            "payment API timeout",
            &FindOptions::default(),
        )
        .await
        .unwrap();
    let card = &found.results[0];
    let sources: Vec<&str> = card
        .links
        .iter()
        .filter(|l| l.kind == "source")
        .map(|l| l.target.as_str())
        .collect();
    assert_eq!(
        sources,
        [
            "github:payments/pull/4821",
            "google-meet:rec-1",
            "slack:t-77"
        ]
    );
    assert!(card.links.iter().any(|l| l.kind == "github"));
    // A source-only change stays at the lowest level.
    let prs = w.store.list_prs(false).await.unwrap();
    assert_eq!(prs.len(), 3);
    assert!(
        prs.iter()
            .all(|r| r.level == "L0" && r.state == PrState::Merged),
        "{:?}",
        prs.iter().map(|r| (&r.level, r.state)).collect::<Vec<_>>()
    );
    assert!(prs[1].title.contains("1 linked"));
}

#[tokio::test]
async fn changes_that_come_together_replace_each_other() {
    let w = World::new().await;
    // The third one is most like the first one, which counts no more.
    let third = TIMEOUT.replace("10s", "12s");
    for (id, text) in [("t-1", TIMEOUT), ("t-2", NEWER), ("t-3", &third)] {
        w.say("slack", id, "payments", text).await;
    }
    w.settle().await;
    let [first, second, third] = [1, 2, 3].map(|n| format!("slack:t-{n}"));
    let (first, second) = (card_of(&w, &first).await, card_of(&w, &second).await);
    let third = card_of(&w, &third).await;
    let next = |c: &CardRecord| c.pointer.superseded_by.clone();
    assert_eq!(next(&first), Some(second.content.id.clone()));
    assert_eq!(next(&second), Some(third.content.id.clone()));
    assert_eq!(third.pointer.supersedes, [second.content.id]);
    assert_eq!(third.pointer.status, CardStatus::Active);
}

#[tokio::test]
async fn the_same_text_from_two_tools_is_one_card_with_two_sources() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    // The same notes arrive again from another tool, with other spacing.
    let mut copy = w.event("zoom", "z-9", "payments", &TIMEOUT.replace(' ', "  "));
    copy.people = vec!["emp-4".into()];
    w.send(copy).await;
    let (p, _) = w.cycle().await;
    assert_eq!((p.skipped, p.carded, p.prs.len()), (1, 0, 1));
    w.settle().await;

    assert_eq!(w.store.card_count().await.unwrap(), 1);
    let card = &w
        .engine
        .find(
            &Actor::member("emp-9"),
            "payment timeout",
            &FindOptions::default(),
        )
        .await
        .unwrap()
        .results[0];
    assert!(card.links.iter().any(|l| l.target == "zoom:z-9"));
    // The second event stays on record with its own people: each of the two
    // can be taken off the record without the other.
    let doc = w.store.get_source("zoom:z-9").await.unwrap().unwrap();
    assert_eq!(doc.event.unwrap().people, ["emp-4"]);
    assert!(matches!(
        doc.outcome,
        SourceOutcome::Carded { cards, .. } if cards == [card.id.clone()]
    ));
    let text = w
        .engine
        .get_source(&Actor::member("emp-9"), "zoom:z-9", 0, None)
        .await
        .unwrap();
    assert_eq!((&*text.item.source, text.next_offset), ("zoom", None));
}

#[tokio::test]
async fn a_newer_decision_supersedes_the_old_one() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.say(
        "google-meet",
        "rec-2",
        "payments",
        "We decided to change the payment API timeout to 15s because 10s broke large refunds.",
    )
    .await;
    let (p, r) = w.cycle().await;
    assert_eq!(p.prs.len(), 1);
    let record = w.store.get_pr(&p.prs[0]).await.unwrap().unwrap();
    assert_eq!(
        record.level, "L1",
        "a change to an existing decision is L1: {:?}",
        record.reasons
    );
    assert_eq!(r.merged.len(), 1);
    assert!(w.forge.body(&p.prs[0]).unwrap().contains("```diff"));
    assert_eq!(w.notices.count("merged"), 1, "L1 tells the owner");

    let reader = Actor::member("emp-9");
    let found = w
        .engine
        .find(&reader, "payment API timeout", &FindOptions::default())
        .await
        .unwrap();
    assert_eq!(
        found.results.len(),
        1,
        "find gives the current decision only"
    );
    let new = &found.results[0];
    assert!(new.what.contains("15s"));
    assert_eq!(new.supersedes.len(), 1);
    let old = w
        .engine
        .get_card(&reader, &new.supersedes[0])
        .await
        .unwrap();
    assert_eq!(old.status, CardStatus::Superseded);
    assert_eq!(old.superseded_by.as_ref(), Some(&new.id));
    let both = w
        .engine
        .find(
            &reader,
            "payment API timeout",
            &FindOptions {
                include_superseded: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(both.results.len(), 2);
    assert_eq!(
        both.results[0].status,
        CardStatus::Active,
        "the active card comes first"
    );
}

#[tokio::test]
async fn a_disagreement_keeps_both_sides_and_needs_two_models() {
    let w = World::new().await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    // Another team decides something else about the same thing.
    w.say(
        "slack",
        "t-5",
        "platform",
        "We decided the payment API timeout is 60s for all services.",
    )
    .await;
    let (p, r) = w.cycle().await;
    let record = w.store.get_pr(&p.prs[0]).await.unwrap().unwrap();
    assert_eq!(record.level, "L2", "{:?}", record.reasons);
    assert_eq!(r.merged.len(), 1);
    let approvers: Vec<String> = record
        .reviews
        .iter()
        .map(|r| r.approver.to_string())
        .collect();
    assert_eq!(
        approvers,
        ["ai:main", "ai:judge"],
        "L2 needs two different reviewers"
    );

    let found = w
        .engine
        .find(
            &Actor::member("emp-9"),
            "payment API timeout",
            &FindOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(found.results.len(), 2, "nobody picks a winner");
    for c in &found.results {
        assert_eq!(c.status, CardStatus::Conflict);
        assert_eq!(c.conflicts_with.len(), 1);
    }
    let queue = w.engine.review_queue(&World::admin()).await.unwrap();
    assert_eq!(queue.conflicts.len(), 2);
    assert!(
        w.forge
            .body(&p.prs[0])
            .unwrap()
            .contains("Both sides are kept.")
    );
}

#[tokio::test]
async fn one_event_with_two_decisions_is_split_and_a_proposal_ranks_lower() {
    let w = World::new().await;
    w.say(
        "google-meet",
        "rec-3",
        "payments",
        "We decided to set the payment API timeout to 10s because of the outage. \
         We agreed to pay vendor invoices within 30 days because of the new contracts budget. \
         Maybe we should move the payment API deploys to Tuesday.",
    )
    .await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 3);
    let reader = Actor::member("emp-9");
    let invoice = &w
        .engine
        .find(&reader, "vendor invoices budget", &FindOptions::default())
        .await
        .unwrap()
        .results[0];
    assert_eq!(
        invoice.path,
        ["Finance"],
        "each decision goes to its own branch"
    );
    let found = w
        .engine
        .find(&reader, "payment API", &FindOptions::default())
        .await
        .unwrap();
    let statuses: Vec<CardStatus> = found.results.iter().map(|c| c.status).collect();
    let first_proposed = statuses
        .iter()
        .position(|s| *s == CardStatus::Proposed)
        .unwrap();
    assert!(
        statuses[..first_proposed]
            .iter()
            .all(|s| *s == CardStatus::Active),
        "decided cards come before proposed ones: {statuses:?}"
    );
    let proposal = &found.results[first_proposed];
    assert!(proposal.review_by.is_some());
    assert_eq!(w.engine.browse(&reader, None).await.unwrap().nodes.len(), 3);
    let leaf = w.engine.browse(&reader, Some(&eng())).await.unwrap();
    assert_eq!(
        (leaf.path, leaf.cards.len()),
        (vec!["Engineering".to_string()], 2)
    );
}
