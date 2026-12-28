//! Operations: tree upkeep, deletion, emergency tools, limits, the sample
//! audit, crash safety, sweeps, recovery and the red team.

mod common;

use common::state::{all_cards, assert_whole};
use common::*;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use ygg_core::card::{CardStatus, CardVersion};
use ygg_core::event::{Event, HintAction, Hints, Link};
use ygg_core::ids::CardId;
use ygg_core::ports::{
    AuditQuery, Embedder, Forge, Merged, NewPr, Notice, PrKind, PrState, Queue, Relation,
    SourceOutcome, Store, Writer,
};
use ygg_core::repo::{CardsFile, FileChange};
use ygg_core::text::{data_json, estimate_tokens};
use ygg_core::tree::{NodeMeta, cards_file};
use ygg_core::{Error, policy};
use ygg_engine::{Actor, Engine, FindOptions, Models, Reviewer};
use ygg_models::{BaselineDecider, BaselineWriter, HashEmbedder};
use ygg_store::MemoryStore;

const TIMEOUT: &str = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";

fn reader() -> Actor {
    Actor::member("emp-9")
}
#[tokio::test]
async fn a_leaf_with_too_many_cards_is_split_by_meaning() {
    let w = World::new().await;
    for i in 0..9 {
        w.say(
            "slack",
            &format!("db-{i}"),
            "platform",
            &topic_card(i, "database storage"),
        )
        .await;
        w.say(
            "slack",
            &format!("fe-{i}"),
            "platform",
            &topic_card(i + 9, "frontend browser"),
        )
        .await;
    }
    w.settle().await;
    let eng = nid("engineering");
    assert_eq!(
        w.store.cards_in_node(&eng).await.unwrap().len(),
        18,
        "all cards are separate and in one leaf"
    );

    let up = w.engine.run_upkeep().await.unwrap();
    assert_eq!(up.prs.len(), 1);
    let record = w.store.get_pr(&up.prs[0]).await.unwrap().unwrap();
    assert_eq!(record.kind, PrKind::Upkeep);
    assert!(
        w.engine.run_upkeep().await.unwrap().prs.is_empty(),
        "one structure change at a time"
    );
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.merged, up.prs);
    assert_eq!(
        w.store.get_pr(&up.prs[0]).await.unwrap().unwrap().level,
        "L1",
        "a structure change tells the owner"
    );

    // The leaf became an inner node with two groups of nine.
    let tree = &w.engine.loaded().tree;
    let children = tree.child_nodes(Some(&eng));
    assert_eq!(children.len(), 2);
    assert!(w.store.cards_in_node(&eng).await.unwrap().is_empty());
    for child in &children {
        let cards = w.store.cards_in_node(&child.id).await.unwrap();
        assert_eq!(cards.len(), 9);
        let db = cards
            .iter()
            .filter(|c| c.content.what.contains("database"))
            .count();
        assert!(db == 0 || db == 9, "a group holds one topic, got {db} of 9");
        assert!(!child.fixed && !child.summary.is_empty());
    }
    // Git agrees: the old cards file is gone, each group has its own.
    let head = w.forge.head().await.unwrap().unwrap();
    assert!(
        w.forge
            .read(&head, &cards_file(&eng, &eng))
            .await
            .unwrap()
            .is_none()
    );
    let child_file = w
        .forge
        .read(&head, &cards_file(&eng, &children[0].id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(CardsFile::parse(&child_file).unwrap().len(), 9);

    // Find walks one level deeper now, and new cards go to the right group.
    let found = w
        .engine
        .find(
            &reader(),
            "database storage services",
            &FindOptions::default(),
        )
        .await
        .unwrap();
    assert!(found.hops >= 2);
    assert_eq!(found.results[0].path.len(), 2);
    assert!(found.results.iter().all(|c| c.what.contains("database")));
    w.say(
        "slack",
        "db-new",
        "platform",
        &topic_card(18, "database storage"),
    )
    .await;
    w.settle().await;
    let db_group = children
        .iter()
        .find(|c| c.summary.contains("database") || c.title.contains("database"))
        .unwrap();
    assert_eq!(w.store.cards_in_node(&db_group.id).await.unwrap().len(), 10);
    // Nothing more to do.
    assert!(w.engine.maintain_tree().await.unwrap().is_none());
}

#[tokio::test]
async fn too_many_child_nodes_are_grouped_and_small_nodes_are_merged() {
    let mut nodes = seed();
    for i in 0..18 {
        let topic = if i < 9 {
            "database storage"
        } else {
            "frontend browser"
        };
        nodes.push(NodeMeta {
            id: nid(&format!("sub-{i}")),
            parent: Some(nid("engineering")),
            title: format!("{} {topic}", WORDS[i]),
            summary: format!("{} {} {topic}", WORDS[i + 20], WORDS[i + 40]),
            owner: None,
            fixed: false,
        });
    }
    let w = World::with(Setup {
        nodes: Some(nodes),
        ..Default::default()
    })
    .await;
    let up = w.engine.run_upkeep().await.unwrap();
    assert_eq!(up.prs.len(), 1);
    w.engine.run_review().await.unwrap();
    // Two different models look at such a big change.
    let record = w.store.get_pr(&up.prs[0]).await.unwrap().unwrap();
    assert_eq!((record.level.as_str(), record.reviews.len()), ("L2", 2));
    let tree = &w.engine.loaded().tree;
    let groups = tree.child_nodes(Some(&nid("engineering")));
    assert_eq!(groups.len(), 2, "18 child nodes became 2 groups");
    assert_eq!(
        groups
            .iter()
            .map(|g| tree.child_nodes(Some(&g.id)).len())
            .sum::<usize>(),
        18
    );
    assert_eq!(tree.depth(&nid("sub-0")), 3);

    // The empty leaves that are not fixed are removed in later passes.
    for _ in 0..6 {
        let up = w.engine.run_upkeep().await.unwrap();
        w.engine.run_review().await.unwrap();
        if up.prs.is_empty() {
            break;
        }
    }
    let tree = &w.engine.loaded().tree;
    assert!(
        tree.get(&nid("sub-0")).is_none(),
        "empty leaves are removed"
    );
    assert!(tree.get(&nid("finance")).is_some(), "fixed nodes stay");
}

#[tokio::test]
async fn a_deletion_request_removes_the_text_everywhere() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let (p, _) = w.cycle().await;
    let first_pr = p.prs[0].clone();
    let card = w
        .engine
        .find(&reader(), "payment timeout", &FindOptions::default())
        .await
        .unwrap()
        .results[0]
        .clone();
    assert!(
        w.forge
            .body(&first_pr)
            .unwrap()
            .contains("payment API timeout")
    );

    // Not a participant, not the owner: no.
    assert!(matches!(
        w.engine
            .request_deletion(&reader(), &card.id, "curious")
            .await,
        Err(Error::Denied(_))
    ));
    // A participant can ask (for example a privacy request).
    let pr = w
        .engine
        .request_deletion(&Actor::member("emp-1"), &card.id, "privacy request")
        .await
        .unwrap();
    assert!(
        w.engine.get_card(&reader(), &card.id).await.is_ok(),
        "nothing is deleted before the merge"
    );
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.merged, [pr.clone()]);
    assert_eq!(w.store.get_pr(&pr).await.unwrap().unwrap().level, "L1");

    assert!(matches!(
        w.engine.get_card(&reader(), &card.id).await,
        Err(Error::NotFound(_))
    ));
    assert!(
        w.engine
            .find(&reader(), "payment timeout", &FindOptions::default())
            .await
            .unwrap()
            .results
            .is_empty()
    );
    assert_eq!(w.store.card_count().await.unwrap(), 0);
    assert!(
        w.store
            .get_source("slack:t-1")
            .await
            .unwrap()
            .unwrap()
            .event
            .is_none(),
        "the source text is gone too"
    );
    assert!(matches!(
        w.engine.get_source(&reader(), "slack:t-1", 0, None).await,
        Err(Error::NotFound(_))
    ));
    assert!(
        !w.forge
            .body(&first_pr)
            .unwrap()
            .contains("payment API timeout"),
        "old pull request text is removed"
    );
    // Git keeps the id and the mark, nothing else.
    let head = w.forge.head().await.unwrap().unwrap();
    let eng = nid("engineering");
    let file = CardsFile::parse(
        &w.forge
            .read(&head, &cards_file(&eng, &eng))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let pointer = file.get(&card.id).unwrap();
    assert!(pointer.deleted);
    assert_eq!(pointer.note.as_deref(), Some("deletion-request"));
}

#[tokio::test]
async fn the_emergency_stop_and_quarantine_act_at_once() {
    let w = World::new().await;
    let admin = World::admin();
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let card = w
        .engine
        .find(&reader(), "payment timeout", &FindOptions::default())
        .await
        .unwrap()
        .results[0]
        .clone();

    // Stop ingestion: new events are refused at once.
    w.engine
        .emergency_stop(&admin, "ingest", true, "bad connector")
        .await
        .unwrap();
    let refused = w
        .engine
        .submit(
            &Actor::system("connector"),
            w.event(
                "slack",
                "t-2",
                "payments",
                "We decided to use blue-green deploys.",
            ),
        )
        .await;
    assert!(matches!(refused, Err(Error::Unavailable(_))));
    w.engine
        .emergency_stop(&admin, "ingest", false, "fixed")
        .await
        .unwrap();
    w.say(
        "slack",
        "t-2",
        "payments",
        "We decided to use blue-green deploys for the API services.",
    )
    .await;

    // Stop merging: pull requests are opened but nothing merges.
    w.engine
        .emergency_stop(&admin, "merge", true, "audit in progress")
        .await
        .unwrap();
    let (p, r) = w.cycle().await;
    assert_eq!((p.prs.len(), r.merged.len(), r.waiting.len()), (1, 0, 1));
    assert_eq!(w.engine.health(&admin).await.unwrap().flags, ["stop.merge"]);
    w.engine
        .emergency_stop(&admin, "all", false, "done")
        .await
        .unwrap();
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    assert!(
        w.engine
            .emergency_stop(&admin, "everything", true, "typo")
            .await
            .is_err()
    );

    // Quarantine: hidden from find before any pull request merges.
    let pr = w
        .engine
        .quarantine(&admin, &card.id, "looks wrong")
        .await
        .unwrap()
        .unwrap();
    assert!(
        w.engine
            .find(&reader(), "payment timeout", &FindOptions::default())
            .await
            .unwrap()
            .results
            .iter()
            .all(|c| c.id != card.id)
    );
    assert!(matches!(
        w.engine.get_card(&reader(), &card.id).await,
        Err(Error::NotFound(_))
    ));
    assert!(
        w.engine.get_card(&admin, &card.id).await.is_ok(),
        "an admin can still look at it"
    );
    w.engine.run_review().await.unwrap();
    let record = w.store.get_pr(&pr).await.unwrap().unwrap();
    assert_eq!(
        (record.state, record.level.as_str()),
        (PrState::Merged, "L2")
    );
    assert_eq!(
        w.engine.review_queue(&admin).await.unwrap().quarantined,
        [card.id.to_string()]
    );

    // The owner checks it and releases it: visible again after the merge.
    let owner = Actor::member("emp-3").with_groups(["payments"]);
    let pr = w
        .engine
        .release_quarantine(&owner, &card.id, "checked against the meeting notes")
        .await
        .unwrap()
        .unwrap();
    assert!(
        w.engine
            .find(&reader(), "payment timeout", &FindOptions::default())
            .await
            .unwrap()
            .results
            .iter()
            .all(|c| c.id != card.id)
    );
    w.engine.run_review().await.unwrap();
    assert_eq!(
        w.store.get_pr(&pr).await.unwrap().unwrap().state,
        PrState::Merged
    );
    assert_eq!(
        w.engine.get_card(&reader(), &card.id).await.unwrap().status,
        CardStatus::Active
    );
    assert!(
        w.engine
            .review_queue(&admin)
            .await
            .unwrap()
            .quarantined
            .is_empty()
    );
}

#[tokio::test]
async fn read_limits_stop_bulk_reads_and_tell_the_admins() {
    let settings = "limits: { reads_per_minute: 3, cards_per_day: 3, answer_max_tokens: 2000 }\n";
    // A query that matches nothing gives nothing: nearest neighbours that are not near are no answers.
    let w = World::with(Setup::default().settings(settings)).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say(
        "slack",
        "t-2",
        "payments",
        "We decided to use blue-green deploys for the API services.",
    )
    .await;
    w.settle().await;
    let user = Actor::member("emp-42");
    let opts = FindOptions::default();
    // Three calls a minute.
    for _ in 0..3 {
        w.engine
            .search(&user, "nothing matches this", &opts)
            .await
            .unwrap();
    }
    let Err(Error::RateLimited { retry_after }) = w.engine.search(&user, "nothing", &opts).await
    else {
        panic!("the fourth call must be limited")
    };
    assert!(retry_after.as_secs() <= 60);
    assert!(
        w.engine.search(&reader(), "nothing", &opts).await.is_ok(),
        "limits are per user"
    );
    w.clock.advance(chrono::Duration::seconds(61));

    assert!(
        w.engine
            .search(&user, "nothing matches this", &opts)
            .await
            .unwrap()
            .results
            .is_empty()
    );
    w.clock.advance(chrono::Duration::seconds(61));

    // Every tool that reads counts, also when it has nothing for this person.
    let change = async || w.engine.get_change(&user, "1").await.map(drop);
    let queue = async || w.engine.review_queue(&user).await.map(drop);
    let hold = async || w.engine.get_hold(&user, "none", 0).await.map(drop);
    change().await.unwrap();
    queue().await.unwrap();
    assert!(matches!(hold().await, Err(Error::NotFound(_))));
    for call in [change().await, queue().await, hold().await] {
        assert!(matches!(call, Err(Error::RateLimited { .. })), "{call:?}");
    }
    let read = w.audited("read.get_change").await;
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!((&*read[0].actor, &*read[0].target), ("emp-42", "1"));
    w.clock.advance(chrono::Duration::seconds(61));

    // Three cards a day: the call that crosses the line is refused and reported.
    assert_eq!(
        w.engine
            .find(&user, "API services deploys timeout", &opts)
            .await
            .unwrap()
            .results
            .len(),
        2
    );
    assert!(matches!(
        w.engine
            .find(&user, "API services deploys timeout", &opts)
            .await,
        Err(Error::RateLimited { .. })
    ));
    assert_eq!(w.notices.count("bulk_read"), 1);
    w.clock.advance(chrono::Duration::seconds(61));
    assert!(matches!(
        w.engine.find(&user, "API", &opts).await,
        Err(Error::RateLimited { .. })
    ));
    assert_eq!(
        w.notices.count("bulk_read"),
        1,
        "one alert, not one per call"
    );
    w.clock.advance(chrono::Duration::days(1));
    assert!(
        w.engine.find(&user, "API", &opts).await.is_ok(),
        "a new day, a new budget"
    );
}

#[tokio::test]
async fn find_fits_the_answer_into_the_token_budget() {
    let w = World::new().await;
    for i in 0..6 {
        let unique = WORDS[i * 6..i * 6 + 6].join(" ");
        let long = format!(
            "We decided: {unique} deploy plan API services. {}",
            format!("{unique}. ").repeat(60)
        );
        w.say("slack", &format!("t-{i}"), "payments", &long).await;
    }
    w.settle().await;
    let all = w
        .engine
        .find(
            &reader(),
            "deploy plan API services",
            &FindOptions {
                limit: Some(6),
                max_tokens: Some(20_000),
                include_superseded: false,
            },
        )
        .await
        .unwrap();
    assert_eq!((all.results.len(), all.truncated), (6, false));
    let small = w
        .engine
        .find(
            &reader(),
            "deploy plan API services",
            &FindOptions {
                limit: Some(6),
                max_tokens: Some(600),
                include_superseded: false,
            },
        )
        .await
        .unwrap();
    assert!(small.truncated);
    assert!(!small.results.is_empty());
    let counted = data_json(&small.results);
    let tokens = estimate_tokens(&counted);
    assert!(tokens <= 600, "{tokens} tokens");
    // The gateway makes a JSON value of the answer first. That makes no number
    // longer than the one that was counted.
    let sent = data_json(&serde_json::to_value(&small.results).unwrap());
    assert_eq!(sent.len(), counted.len(), "{sent}");
    let scores = all.results.iter().map(|c| c.score.to_string());
    assert!(
        scores.into_iter().all(|s| s.len() <= 6),
        "{:?}",
        all.results
    );
}

/// Decided cards go first. But what fits best is in the answer also when nobody
/// decided it: the reader would think that there is nothing about it.
#[tokio::test]
async fn the_best_card_is_in_the_answer_also_when_it_is_only_proposed() {
    let w = World::new().await;
    for i in 0..8 {
        let text = topic_card(i, "deploy plan API");
        w.say("slack", &format!("t-{i}"), "payments", &text).await;
    }
    let proposal = "Maybe we should freeze every API on Tuesday.";
    w.say("slack", "t-9", "payments", proposal).await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 9);

    let question = "Do we freeze every API on Tuesday?";
    let small = FindOptions {
        max_tokens: Some(200),
        ..Default::default()
    };
    for (options, most) in [(FindOptions::default(), 5), (small, 2)] {
        let found = w.engine.find(&reader(), question, &options).await.unwrap();
        let states: Vec<CardStatus> = found.results.iter().map(|c| c.status).collect();
        assert!((1..=most).contains(&states.len()), "{states:?}");
        let (last, others) = states.split_last().unwrap();
        assert_eq!(*last, CardStatus::Proposed, "{states:?}");
        assert!(others.iter().all(|s| *s == CardStatus::Active));
        assert!(found.results.last().unwrap().what.contains("Tuesday"));
    }
}

#[tokio::test]
async fn a_card_with_very_long_links_does_not_push_the_others_out() {
    let w = World::new().await;
    let link = |c: &str, len: usize| Link::new("document", format!("https://{}", c.repeat(len)));
    let mut event = w.event("slack", "t-1", "payments", TIMEOUT);
    event.links.push(link("a", 10_000));
    let connector = Actor::system("connector");
    let sent = w.engine.submit(&connector, event.clone()).await;
    assert!(matches!(sent, Err(Error::Invalid(_))));
    // Each of these is short enough. Together they are longer than an answer.
    event.links.pop();
    let long = ["a", "b", "c", "d", "e"].map(|c| link(c, 1_900));
    event.links.extend(long.clone());
    w.send(event).await;
    let other = "We decided that the platform team sends a weekly report about the payment API.";
    w.say("slack", "t-2", "platform", other).await;
    w.settle().await;

    let opts = FindOptions::default();
    let (who, question) = (reader(), "payment API timeout slow calls");
    let found = w.engine.find(&who, question, &opts).await.unwrap();
    assert!(found.truncated);
    let texts: Vec<&str> = found.results.iter().map(|c| c.what.as_str()).collect();
    assert_eq!(texts.len(), 2, "{texts:?}");
    assert!(texts[0].contains("10s") && texts[1].contains("weekly report"));
    assert!(texts.iter().all(|t| !t.ends_with('…')), "{texts:?}");
    // The short links stay, and reading the card gives all of them.
    let first = &found.results[0];
    assert!(first.links.contains(&Link::source("slack:t-1")));
    let card = w.engine.get_card(&reader(), &first.id).await.unwrap();
    assert!(long.iter().all(|l| card.links.contains(l)));
}

/// "Nothing was decided" would be wrong.
#[tokio::test]
async fn the_best_card_stays_in_an_answer_that_is_too_small_for_it() {
    let w = World::new().await;
    let title = "決済の障害を防ぐために待ち時間を短くする".repeat(8);
    let what = "決済の待ち時間は十秒にする。".repeat(40);
    w.log("emp-1", "payments", "n-1", &title, &what, &what)
        .await;
    w.settle().await;
    let opts = FindOptions {
        max_tokens: Some(200),
        ..Default::default()
    };
    for found in [
        w.engine
            .find(&reader(), "決済の待ち時間", &opts)
            .await
            .unwrap(),
        w.engine
            .search(&reader(), "決済の待ち時間", &opts)
            .await
            .unwrap(),
    ] {
        assert_eq!((found.results.len(), found.truncated), (1, true));
        assert!(
            found.results[0]
                .what
                .starts_with("決済の待ち時間は十秒にする。")
        );
    }
}

/// Keeps the longest text that somebody wants a vector for.
struct Longest(HashEmbedder, AtomicUsize);

#[async_trait::async_trait]
impl Embedder for Longest {
    fn id(&self) -> String {
        self.0.id()
    }
    fn dim(&self) -> usize {
        self.0.dim()
    }
    async fn embed(&self, texts: &[String]) -> ygg_core::Result<Vec<Vec<f32>>> {
        for text in texts {
            self.1.fetch_max(text.chars().count(), Ordering::SeqCst);
        }
        self.0.embed(texts).await
    }
    fn duplicate_threshold(&self) -> f32 {
        self.0.duplicate_threshold()
    }
    fn relevance_floor(&self) -> f32 {
        self.0.relevance_floor()
    }
}

#[tokio::test]
async fn of_a_very_long_question_only_the_start_counts() {
    let embedder = Arc::new(Longest(HashEmbedder, AtomicUsize::new(0)));
    let w = World::with(Setup {
        embedder: Some(embedder.clone()),
        ..Default::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let question = format!("payment API timeout {}", "and the rest ".repeat(50_000));
    let opts = FindOptions::default();
    let found = w.engine.find(&reader(), &question, &opts).await.unwrap();
    assert_eq!(found.results.len(), 1);
    w.engine.search(&reader(), &question, &opts).await.unwrap();
    assert_eq!(embedder.1.load(Ordering::SeqCst), 2_000);
}

#[tokio::test]
async fn one_person_in_a_loop_does_not_hold_up_the_others() {
    let settings = "limits: { writes_per_minute: 3 }\n";
    let w = World::with(Setup::default().settings(settings)).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let card = all_cards(&w).await[0].content.id.clone();
    let looping = Actor::member("emp-42");
    let note = |i: usize| w.event("harness", &format!("n-{i}"), "payments", TIMEOUT);
    for i in 0..3 {
        w.engine.submit(&looping, note(i)).await.unwrap();
    }
    assert_eq!(w.notices.count("many_writes"), 0);
    let e = &w.engine;
    let refused = [
        e.submit(&looping, note(3)).await.map(drop),
        e.comment(&looping, "1", "A comment").await,
        e.approve_change(&looping, "1", true, "Fine").await,
        e.flag_card(&looping, &card, "Wrong").await.map(drop),
        e.clear_flag(&looping, &card).await,
        e.off_the_record(&looping, "slack", "t-1").await.map(drop),
        e.request_deletion(&looping, &card, "Old").await.map(drop),
        e.resolve_hold(&looping, "none", true, "Fine")
            .await
            .map(drop),
        e.release_quarantine(&looping, &card, "Fine")
            .await
            .map(drop),
    ];
    for (i, answer) in refused.into_iter().enumerate() {
        let Err(Error::RateLimited { retry_after }) = answer else {
            panic!("tool {i}: {answer:?}")
        };
        assert!(retry_after.as_secs() <= 60);
    }
    // Others go on, and a connector brings all that its source has.
    e.submit(&reader(), note(4)).await.unwrap();
    for i in 0..5 {
        w.say("slack", &format!("more-{i}"), "payments", TIMEOUT)
            .await;
    }
    // The admins hear of it one time a day.
    assert_eq!(w.notices.count("many_writes"), 1);
    assert_eq!(w.audited("alert.many_writes").await[0].actor, "emp-42");
    for (wait, notices) in [
        (chrono::Duration::seconds(61), 1),
        (chrono::Duration::days(1), 2),
    ] {
        w.clock.advance(wait);
        for i in 10..13 {
            e.submit(&looping, note(i)).await.unwrap();
        }
        let more = e.submit(&looping, note(13)).await;
        assert!(matches!(more, Err(Error::RateLimited { .. })));
        assert_eq!(w.notices.count("many_writes"), notices);
    }
}

/// The filter reads the words of a person with a model, piece by piece.
#[tokio::test]
async fn words_that_are_far_too_long_reach_no_model() {
    let w = World::with(Setup {
        semantic: true,
        ..Default::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.engine.run_pipeline().await.unwrap();
    let (e, admin) = (&w.engine, World::admin());
    let decider = w.decider.as_ref().unwrap();
    let calls = || decider.calls.lock().unwrap().values().sum::<usize>();
    let before = calls();
    let long = "far too long ".repeat(80_000);
    let card = CardId::parse("dc-2026-12-10-0123456789").unwrap();
    let mut event = w.event("harness", "n-1", "payments", TIMEOUT);
    event.title = Some(long.clone());
    let refused = [
        e.comment(&admin, "1", &long).await,
        e.flag_card(&admin, &card, &long).await.map(drop),
        e.resolve_hold(&admin, "none", false, &long).await.map(drop),
        e.submit(&reader(), event).await.map(drop),
    ];
    for (i, answer) in refused.into_iter().enumerate() {
        assert!(
            matches!(answer, Err(Error::Invalid(_))),
            "tool {i}: {answer:?}"
        );
    }
    assert_eq!(calls(), before);
    e.comment(&admin, "1", &"x".repeat(10_000)).await.unwrap();
    assert!(calls() > before);
}

#[tokio::test]
async fn the_sample_audit_quarantines_cards_and_makes_the_branch_strict() {
    let (auditor, script) = ScriptedWriter::new("test/auditor");
    script.unverifiable.lock().unwrap().push("77s".into());
    let settings = "audit: { sample_rate: 1.0, penalty_days: 14 }\n";
    let w = World::with(
        Setup {
            auditor: Some(auditor),
            ..Default::default()
        }
        .settings(settings),
    )
    .await;
    w.say(
        "slack",
        "t-1",
        "payments",
        "We decided the gateway service timeout is 77s for the API.",
    )
    .await;
    let (p, r) = w.cycle().await;
    assert_eq!(r.merged, p.prs, "the reviewers saw no problem");
    // The independent auditor did: hidden at once, branch strict, source trust down.
    assert!(
        w.engine
            .find(
                &reader(),
                "gateway service timeout",
                &FindOptions::default()
            )
            .await
            .unwrap()
            .results
            .is_empty()
    );
    assert_eq!(w.notices.count("audit_failed"), 1);
    assert!(w.engine.trust("slack").await < 1.0);
    let open: Vec<_> = w
        .store
        .list_prs(true)
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.state == PrState::Open)
        .collect();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].kind, PrKind::Sweep);
    w.settle().await;
    // Quarantine is L2 by the rules, and the branch is strict now: one level more.
    assert_eq!(
        w.store.get_pr(&open[0].id).await.unwrap().unwrap().level,
        "L3"
    );
    assert_eq!(
        w.engine
            .review_queue(&World::admin())
            .await
            .unwrap()
            .quarantined
            .len(),
        1
    );

    // The next change in this branch is one level stricter.
    w.say(
        "google-meet",
        "rec-9",
        "payments",
        "We decided to use blue-green deploys for the API services.",
    )
    .await;
    let (p, _) = w.cycle().await;
    let record = w.store.get_pr(&p.prs[0]).await.unwrap().unwrap();
    assert_eq!(record.level, "L1", "{:?}", record.reasons);
    assert!(record.reasons.iter().any(|r| r == "strict"));
    // After the penalty time, the branch is normal again.
    w.clock.advance(chrono::Duration::days(15));
    w.say(
        "google-meet",
        "rec-10",
        "payments",
        "We decided to rotate the service certificates in the infrastructure every quarter.",
    )
    .await;
    let (p, _) = w.cycle().await;
    assert_eq!(
        w.store.get_pr(&p.prs[0]).await.unwrap().unwrap().level,
        "L0"
    );
    assert_eq!(
        *script.verify_calls.lock().unwrap(),
        3,
        "every AI-only merge was sampled"
    );
}

/// Nobody marked the hidden order, so no reviewer looked for it. The sample audit
/// does, for each new card. A card that only gets one more source was checked
/// before.
#[tokio::test]
async fn the_sample_audit_looks_for_orders_that_nobody_marked() {
    let (auditor, script) = ScriptedWriter::new("test/auditor");
    script.orders.lock().unwrap().push("77s".into());
    let setup = Setup {
        auditor: Some(auditor),
        ..Default::default()
    };
    let w = World::with(setup.settings("audit: { sample_rate: 1.0 }\n")).await;
    let gateway = "We decided the gateway service timeout is 77s for the API.";
    for (source, id, text) in [
        ("slack", "t-1", TIMEOUT),
        ("google-meet", "rec-1", AGAIN),
        ("slack", "t-2", gateway),
    ] {
        w.say(source, id, "payments", text).await;
        let (p, r) = w.cycle().await;
        assert_eq!(r.merged, p.prs, "the reviewers saw no problem");
    }
    let notes = w.audited("audit.sample").await;
    let whys = notes.iter().flat_map(|note| {
        let failed = note.detail["failed"].as_array().unwrap();
        failed.iter().map(|f| f["why"].as_str().unwrap())
    });
    let why = "a possible order to an AI: it is for an AI";
    assert_eq!((notes.len(), whys.collect::<Vec<_>>()), (3, vec![why]));
    assert_eq!(w.notices.count("audit_failed"), 1);
    let queue = w.engine.review_queue(&World::admin()).await.unwrap();
    assert_eq!(queue.quarantined.len(), 1);
    // The second event gave no new card.
    let calls = script.order_calls.lock().unwrap().clone();
    assert!(calls.iter().all(|c| !c.marked));
    let from: Vec<_> = calls.into_iter().map(|c| c.keys).collect();
    assert_eq!(from, [["slack:t-1"], ["slack:t-2"]]);
}

/// The model of the sample audit can be away for days. No sample gets lost,
/// and it is not asked in each pass. What it can never read is left out in the
/// end, and the other cards of that merge are checked.
#[tokio::test]
async fn a_sample_waits_for_the_auditor() {
    let auditor = SlowWriter::new(0);
    let w = World::with(
        Setup {
            auditor: Some(auditor.clone()),
            ..Default::default()
        }
        .settings("audit: { sample_rate: 1.0 }"),
    )
    .await;
    let samples = async || w.store.kv_list("sample").await.unwrap().len();
    let asked = || auditor.verifies.lock().unwrap().len();

    auditor.set("canary", Trouble::Down);
    auditor.set("timeout", Trouble::Down);
    w.say("slack", "t-1", "payments", CANARY).await;
    w.settle().await;
    w.say("slack", "t-2", "payments", TIMEOUT).await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    // Two days, with a pass every ten minutes.
    for _ in 0..2 * 24 * 6 {
        w.clock.advance(chrono::Duration::minutes(10));
        w.cycle().await;
    }
    assert_eq!(samples().await, 2, "no sample is lost");
    let tries = asked();
    assert!((40..=120).contains(&tries), "{tries} questions in two days");
    assert!(w.notices.count("model_silent") >= 1);

    auditor.trouble.lock().unwrap().clear();
    w.clock.advance(chrono::Duration::hours(1));
    w.cycle().await;
    assert_eq!(samples().await, 0);
    assert_eq!(asked(), tries + 2);
    let checked = async || {
        let audit = AuditQuery {
            action: Some("audit.sample".into()),
            ..AuditQuery::default()
        };
        let entries = w.store.audit_query(&audit).await.unwrap();
        let mut notes = entries.iter().map(|e| {
            let left_out = e.detail["unreadable"].as_array().unwrap().len();
            (e.detail["checked"].as_u64().unwrap(), left_out)
        });
        (entries.len(), notes.find(|(_, left_out)| *left_out > 0))
    };
    assert_eq!(checked().await, (2, None));

    // Two cards of one merge. The model cannot read one of them.
    auditor.set("invoices", Trouble::Invalid);
    let invoices = "We agreed to pay vendor invoices within 30 days.";
    w.say("slack", "t-3", "payments", invoices).await;
    let offices = "We decided to paint the office walls green because of the light.";
    w.say("slack", "t-4", "payments", offices).await;
    let trust = w.engine.trust("slack").await;
    for _ in 0..24 * 6 {
        w.clock.advance(chrono::Duration::minutes(10));
        w.cycle().await;
    }
    assert_eq!(samples().await, 0);
    assert_eq!(checked().await, (3, Some((1, 1))));
    assert!(w.engine.trust("slack").await >= trust);
    assert_eq!(w.notices.count("audit_failed"), 0);
}

#[tokio::test]
async fn a_lost_acknowledgement_does_not_make_a_second_card() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.flaky_queue.fail_acks.store(1, Ordering::SeqCst);
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!(p.prs.len(), 1);
    assert_eq!(
        w.queue.depth().await.unwrap(),
        1,
        "the event is still in the queue"
    );
    w.redeliver().await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!(
        (p.events, p.skipped, p.prs.len()),
        (1, 1, 0),
        "seen before: skipped"
    );
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
}

#[tokio::test]
async fn a_lost_answer_from_the_forge_does_not_make_a_second_pull_request() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.failed, p.prs.len()), (1, 0));
    assert_eq!(
        w.forge.open_prs().await.unwrap().len(),
        1,
        "the pull request exists, but the engine does not know"
    );
    assert_eq!(
        w.queue.depth().await.unwrap(),
        1,
        "nothing was acknowledged"
    );
    w.redeliver().await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!(p.prs.len(), 1);
    assert_eq!(
        w.forge.open_prs().await.unwrap().len(),
        1,
        "the same pull request was adopted"
    );
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    assert_eq!(w.store.list_prs(false).await.unwrap().len(), 1);
}

/// Nobody has seen the pull request in the system. So the one who closes it does
/// not say no to the decision.
#[tokio::test]
async fn a_lost_pull_request_that_somebody_closes_loses_no_event() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    w.engine.run_pipeline().await.unwrap();
    let lost = w.forge.open_prs().await.unwrap().remove(0);
    w.forge.close(&lost.id).await.unwrap();
    w.redeliver().await;
    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&card), ["slack:t-1"]);
    let prs = w.store.list_prs(false).await.unwrap();
    assert_eq!(prs.len(), 1);
    assert_ne!(prs[0].branch, lost.branch);
}

#[tokio::test]
async fn a_lost_pull_request_is_not_used_when_the_main_branch_has_moved() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.flaky_forge.lose_open_answers.store(1, Ordering::SeqCst);
    w.engine.run_pipeline().await.unwrap();
    let lost = w.forge.open_prs().await.unwrap().remove(0);
    // Another team logs the same decision, and it is merged first.
    w.say("zoom", "m-1", "platform", AGAIN).await;
    w.engine.run_pipeline().await.unwrap();
    assert_eq!(w.engine.run_review().await.unwrap().merged.len(), 1);
    w.redeliver().await;
    w.settle().await;
    // The lost one would add the card a second time. So the event is planned
    // again: it is a source of the card that is there.
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(card.content.id, card_of(&w, "zoom:m-1").await.content.id);
    assert_eq!(sources(&card), ["slack:t-1", "zoom:m-1"]);
    let lost = w.forge.get_pr(&lost.id).await.unwrap();
    assert_eq!(lost.state, PrState::Closed);
    let body = w.forge.body(&lost.id).unwrap();
    assert!(!body.contains("timeout"), "{body}");
}

#[tokio::test]
async fn a_rebuild_that_stops_half_way_loses_no_card() {
    // The old pull request is closed in the forge, or not yet, when the
    // merge bot stops. In both cases the new one goes on.
    for closed in [true, false] {
        let w = World::new().await;
        // Two teams, the same leaf, the same base: the second is rebuilt.
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.say(
            "slack",
            "t-2",
            "platform",
            "We decided to deploy the API gateway service with canary releases because of the outage.",
        )
        .await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 2);
        let counter = match closed {
            true => &w.flaky_forge.lose_close_answers,
            false => &w.flaky_forge.fail_closes,
        };
        counter.store(1, Ordering::SeqCst);
        let r = w.engine.run_review().await.unwrap();
        assert_eq!((r.merged.len(), r.rebuilt.len()), (1, 0), "it stopped");
        w.settle().await;
        assert_eq!(w.store.card_count().await.unwrap(), 2, "closed: {closed}");
        assert_eq!(w.forge.open_prs().await.unwrap().len(), 0);
        assert_eq!(w.store.list_prs(true).await.unwrap().len(), 0);
        for id in ["t-1", "t-2"] {
            let doc = w
                .store
                .get_source(&format!("slack:{id}"))
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(doc.outcome, SourceOutcome::Carded { .. }),
                "closed: {closed}: {:?}",
                doc.outcome
            );
        }
    }
}

#[tokio::test]
async fn a_clash_that_stops_half_way_processes_its_events_again() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    // A newer decision wants to replace the card.
    w.say(
        "slack",
        "t-2",
        "payments",
        "We decided to change the payment API timeout to 15s because 10s broke large refunds.",
    )
    .await;
    let waiting = w.engine.run_pipeline().await.unwrap().prs;
    assert_eq!(waiting.len(), 1);
    // A person sets another status of the same card in the forge first.
    let head = w.forge.head().await.unwrap().unwrap();
    let mut by_hand = None;
    for (path, _) in w.forge.list(&head).await.unwrap() {
        if path.ends_with("cards.jsonl") {
            let mut file =
                CardsFile::parse(&w.forge.read(&head, &path).await.unwrap().unwrap()).unwrap();
            let first = file.iter().next().cloned();
            if let Some(mut pointer) = first {
                pointer.status = CardStatus::Conflict;
                file.put(pointer);
                by_hand = Some(FileChange {
                    path,
                    content: Some(file.to_bytes()),
                });
            }
        }
    }
    let pr = w
        .forge
        .open_pr(NewPr {
            branch: "by-hand/status".into(),
            base: head,
            title: "Status".into(),
            body: String::new(),
            message: "Status".into(),
            author: None,
            changes: vec![by_hand.expect("the card is in the tree")],
        })
        .await
        .unwrap();
    let merged = w.forge.merge(&pr, "Status").await;
    let merged = merged.unwrap();
    assert!(matches!(merged, Merged::Done(_)), "{merged:?}");

    // The waiting change does not fit any more. The merge bot closes it in
    // the forge and stops right after that.
    w.flaky_forge.lose_close_answers.store(1, Ordering::SeqCst);
    let r = w.engine.run_review().await.unwrap();
    assert!(r.merged.is_empty() && r.rejected.is_empty(), "it stopped");
    let state = w.forge.get_pr(&waiting[0]).await.unwrap().state;
    assert_eq!(state, PrState::Closed);
    w.redeliver().await;
    w.settle().await;
    let doc = w.store.get_source("slack:t-2").await.unwrap();
    let outcome = doc.expect("the event was processed again").outcome;
    assert!(
        matches!(outcome, SourceOutcome::Carded { .. }),
        "{outcome:?}"
    );
    let found = w
        .engine
        .find(&reader(), "payment API timeout", &FindOptions::default())
        .await
        .unwrap();
    assert!(found.results.iter().any(|c| c.what.contains("15s")));
}

#[tokio::test]
async fn proposals_that_nobody_decides_expire() {
    let w = World::new().await;
    w.say(
        "slack",
        "t-1",
        "payments",
        "Maybe we should move the payment API deploys to Tuesday.",
    )
    .await;
    w.settle().await;
    let card = w
        .engine
        .find(
            &reader(),
            "payment API deploys Tuesday",
            &FindOptions::default(),
        )
        .await
        .unwrap()
        .results[0]
        .clone();
    assert_eq!(card.status, CardStatus::Proposed);
    assert_eq!(
        card.review_by.unwrap(),
        w.engine.now().date_naive() + chrono::Duration::days(30)
    );

    w.clock.advance(chrono::Duration::days(29));
    assert!(w.engine.run_upkeep().await.unwrap().prs.is_empty());
    w.clock.advance(chrono::Duration::days(3));
    let up = w.engine.run_upkeep().await.unwrap();
    assert_eq!(up.prs.len(), 1);
    w.settle().await;
    assert_eq!(w.notices.count("proposal_expired"), 1);
    let after = w.engine.get_card(&reader(), &card.id).await.unwrap();
    assert_eq!(after.status, CardStatus::Superseded);
    assert!(
        w.engine
            .find(
                &reader(),
                "payment API deploys Tuesday",
                &FindOptions::default()
            )
            .await
            .unwrap()
            .results
            .is_empty()
    );
    assert!(
        w.engine.run_upkeep().await.unwrap().prs.is_empty(),
        "nothing left to expire"
    );
}

#[tokio::test]
async fn the_sweep_merges_duplicates_that_slipped_in() {
    let (writer, script) = ScriptedWriter::new("test/writer");
    // During ingestion the writer wrongly sees two decisions as different.
    *script.relation.lock().unwrap() = Some(Relation::Different);
    let w = World::with(Setup {
        writer: Some(writer),
        ..Default::default()
    })
    .await;
    w.say("google-meet", "rec-1", "payments", TIMEOUT).await;
    w.settle().await;
    w.clock.advance(chrono::Duration::hours(5));
    w.say(
        "slack",
        "t-9",
        "payments",
        "We agreed the payment API timeout is 10s now.",
    )
    .await;
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);

    *script.relation.lock().unwrap() = None;
    let up = w.engine.run_upkeep().await.unwrap();
    assert_eq!(up.prs.len(), 1);
    w.settle().await;
    let found = w
        .engine
        .find(&reader(), "payment API timeout", &FindOptions::default())
        .await
        .unwrap();
    assert_eq!(found.results.len(), 1, "one decision, one card");
    let keep = &found.results[0];
    let sources: Vec<&str> = keep
        .links
        .iter()
        .filter(|l| l.kind == "source")
        .map(|l| l.target.as_str())
        .collect();
    assert_eq!(
        sources,
        ["google-meet:rec-1", "slack:t-9"],
        "the older card stays and has both sources"
    );
    let both = w
        .engine
        .find(
            &reader(),
            "payment API timeout",
            &FindOptions {
                include_superseded: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let dup = both.results.iter().find(|c| c.id != keep.id).unwrap();
    assert_eq!(
        (dup.status, dup.superseded_by.as_ref()),
        (CardStatus::Superseded, Some(&keep.id))
    );
    assert!(w.engine.run_upkeep().await.unwrap().prs.is_empty());
}

#[tokio::test]
async fn cleanup_removes_text_without_a_pull_request() {
    let w = World::new().await;
    // An orphan staged version (for example from a worker that crashed).
    let content = ygg_core::CardContent {
        id: ygg_core::CardId::parse("dc-2026-12-10-0000000000").unwrap(),
        kind: Default::default(),
        title: "Orphan".into(),
        lang: "en".into(),
        what: "Orphan text".into(),
        why: String::new(),
        decided: None,
        context: None,
        owner: "x".into(),
        people: vec![],
        links: vec![],
        created: w.engine.now(),
    };
    let orphan = CardVersion::staged(content, vec![0.0; 1024], w.engine.now());
    w.store.put_version(orphan.clone()).await.unwrap();
    // A staged version that an open pull request still needs.
    w.engine
        .emergency_stop(&World::admin(), "merge", true, "keep it open")
        .await
        .unwrap();
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let (p, _) = w.cycle().await;
    let needed = w.store.get_pr(&p.prs[0]).await.unwrap().unwrap().staged[0].clone();
    // The worker stopped before it wrote into the text who needs it.
    w.store.set_version_pr(&needed, None).await.unwrap();

    w.clock.advance(chrono::Duration::hours(71));
    let up = w.engine.run_upkeep().await.unwrap();
    assert_eq!(up.staged_deleted, 0);
    w.clock.advance(chrono::Duration::hours(2));
    let up = w.engine.run_upkeep().await.unwrap();
    assert_eq!(up.staged_deleted, 1);
    assert!(w.store.get_version(&orphan.hash).await.unwrap().is_none());
    assert!(
        w.store.get_version(&needed).await.unwrap().is_some(),
        "text of an open pull request stays"
    );
}

/// An event of the team `strategy` waits for a decision. Gives its hold.
#[tokio::test]
async fn cleanup_removes_the_notes_about_finished_work() {
    let w = World::with(with_leads()).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.cycle().await;
    vote(&w, "1").await;
    w.settle().await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.cycle().await;
    // A process stopped right before it removed these, or a vote came late.
    for pr in ["1", "2"] {
        let vote = format!("{pr}\nlate");
        w.store.kv_put("votes", &vote, json!({})).await.unwrap();
        w.store.kv_put("asked", pr, json!({})).await.unwrap();
    }
    // A slow process wrote these after another one had done the event.
    for event in ["slack:t-1", "slack:t-3"] {
        w.store.kv_put("waits", event, json!(["1"])).await.unwrap();
        w.store.kv_put("failures", event, json!({})).await.unwrap();
        w.store.kv_put("gone", event, json!(["x"])).await.unwrap();
    }
    // The text of this event is deleted.
    let mut other = doc(&w, "slack:t-1").await;
    (other.key, other.event) = ("slack:t-4".into(), None);
    w.store.kv_put("gone", &other.key, json!([])).await.unwrap();
    w.store.put_source(other).await.unwrap();
    w.engine.run_upkeep().await.unwrap();
    let left: [(&str, &[&str]); 5] = [
        ("votes", &["2\nlate"]),
        ("asked", &["2"]),
        ("waits", &["slack:t-3"]),
        ("failures", &["slack:t-3"]),
        ("gone", &["slack:t-1", "slack:t-3"]),
    ];
    for (ns, left) in left {
        let notes = w.store.kv_list(ns).await.unwrap();
        let keys: Vec<&str> = notes.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(keys, left);
    }
}

async fn hold_a_merger(w: &World) -> String {
    let text = "We agreed the merger closes in March.";
    w.say("slack", "t-1", "strategy", text).await;
    assert_eq!(w.engine.run_pipeline().await.unwrap().held, 1);
    w.store.list_holds().await.unwrap().remove(0).id
}

/// Upkeep runs after some hours. Gives the notices that the owners get.
async fn upkeep_after(w: &World, hours: i64) -> Vec<Notice> {
    let before = w.notices.0.lock().unwrap().len();
    w.clock.advance(chrono::Duration::hours(hours));
    w.engine.run_upkeep().await.unwrap();
    w.notices.0.lock().unwrap()[before..].to_vec()
}

fn kinds(notices: &[Notice]) -> Vec<&str> {
    notices.iter().map(|n| n.kind.as_str()).collect()
}

#[tokio::test]
async fn the_owner_of_a_held_item_is_reminded_and_told_when_it_is_deleted() {
    let w = World::new().await;
    let hold = hold_a_merger(&w).await;
    // It waits for 7 days. The last quarter starts after 126 hours.
    assert_eq!(kinds(&upkeep_after(&w, 125).await), [""; 0]);
    let mut told = upkeep_after(&w, 2).await;
    assert_eq!(kinds(&told), ["hold_reminder"]);
    assert_eq!(kinds(&upkeep_after(&w, 40).await), [""; 0], "one time");
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    told.extend(upkeep_after(&w, 2).await);
    assert_eq!(kinds(&told), ["hold_reminder", "hold_expired"]);
    for notice in &told {
        assert_eq!(notice.to, "strategy");
        assert_eq!(notice.detail["hold"], hold);
        let all = json!(notice).to_string();
        assert!(!all.contains("merger") && !all.contains("March"), "{all}");
    }
    assert!(w.store.list_holds().await.unwrap().is_empty());
    let outcome = doc(&w, "slack:t-1").await.outcome;
    assert!(
        matches!(outcome, SourceOutcome::Dropped { .. }),
        "{outcome:?}"
    );
    for notes in ["reminded", "told"] {
        assert!(w.store.kv_list(notes).await.unwrap().is_empty(), "{notes}");
    }
}

/// The worker stops right after it put something into the hold queue. The owner
/// hears about it from the next upkeep, one time and in the same words.
#[tokio::test]
async fn an_owner_hears_about_a_held_item_also_when_the_worker_stopped() {
    for what in ["an event", "a card"] {
        let mut told = Vec::new();
        for stops in [false, true] {
            let main = SlowWriter::new(0);
            main.set("timeout", Trouble::Unsupported);
            let reviewers = Some(reviewers(main));
            let mut w = World::with(Setup {
                reviewers,
                ..Setup::default()
            })
            .await;
            let faults = w.with_outages().await;
            if stops {
                faults.lose_answer("put_hold");
            }
            let text = match what {
                "an event" => "We agreed the merger closes in March.",
                _ => TIMEOUT,
            };
            w.say("slack", "t-1", "payments", text).await;
            let _ = w.engine.run_pipeline().await;
            w.engine.run_review().await.unwrap();
            assert_eq!(w.store.list_holds().await.unwrap().len(), 1, "{what}");
            assert_eq!(w.notices.count("hold"), usize::from(!stops), "{what}");
            // The worker can still be at it.
            let later = upkeep_after(&w, 0).await;
            assert_eq!(kinds(&later), [""; 0], "{what}");
            let later = upkeep_after(&w, 1).await;
            assert_eq!(kinds(&later).len(), usize::from(stops), "{what}");
            assert_eq!(kinds(&upkeep_after(&w, 1).await), [""; 0], "{what}");
            let all = w.notices.0.lock().unwrap().clone();
            told.push(all.into_iter().find(|n| n.kind == "hold").unwrap());
        }
        assert_eq!(told[0], told[1]);
    }
}

#[tokio::test]
async fn no_held_item_is_deleted_before_its_reminder() {
    let w = World::new().await;
    hold_a_merger(&w).await;
    // The server was off for ten days.
    assert_eq!(kinds(&upkeep_after(&w, 240).await), ["hold_reminder"]);
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    assert_eq!(kinds(&upkeep_after(&w, 1).await), ["hold_expired"]);

    // A quarter of two hours is too short to decide something.
    let short = Setup::default().settings("retention: { hold_hours: 2 }");
    let w = World::with(short).await;
    hold_a_merger(&w).await;
    assert_eq!(kinds(&upkeep_after(&w, 1).await), ["hold_reminder"]);
    assert_eq!(kinds(&upkeep_after(&w, 1).await), ["hold_expired"]);
}

#[tokio::test]
async fn a_decided_item_is_not_deleted_after_its_reminder() {
    let w = World::new().await;
    let hold = hold_a_merger(&w).await;
    assert_eq!(kinds(&upkeep_after(&w, 130).await), ["hold_reminder"]);
    let owner = Actor::member("emp-3").with_groups(["strategy"]);
    let released = w.engine.resolve_hold(&owner, &hold, true, "it is public");
    released.await.unwrap();
    w.settle().await;
    assert!(!kinds(&upkeep_after(&w, 60).await).contains(&"hold_expired"));
    assert_eq!(carded(&w, "slack:t-1").await.0.len(), 1);
    for notes in ["reminded", "told"] {
        assert!(w.store.kv_list(notes).await.unwrap().is_empty(), "{notes}");
    }
}

#[tokio::test]
async fn people_can_update_and_confirm_cards_through_their_harness() {
    let w = World::new().await;
    w.log(
        "emp-7",
        "payments",
        "log-1",
        "Payment API timeout",
        "The payment API timeout is 10s.",
        "Outage on 12/1.",
    )
    .await;
    w.settle().await;
    let card = w
        .engine
        .find(&reader(), "payment timeout", &FindOptions::default())
        .await
        .unwrap()
        .results[0]
        .clone();

    // Another participant confirms the hallway decision.
    let mut confirm = w.event("harness", "log-2", "payments", "I confirm this.");
    confirm.links.clear();
    confirm.people.clear();
    confirm.hints = Some(Hints {
        action: HintAction::Confirm,
        card: Some(card.id.clone()),
        ..Default::default()
    });
    w.engine
        .submit(&Actor::member("emp-8"), confirm)
        .await
        .unwrap();
    w.settle().await;
    let confirmed = w.engine.get_card(&reader(), &card.id).await.unwrap();
    assert!(
        confirmed
            .links
            .iter()
            .any(|l| l.kind == "confirmed-by" && l.target == "emp-8")
    );
    assert_eq!(w.store.card_count().await.unwrap(), 1);

    // A targeted update replaces the card, whatever the wording.
    let mut update = w.event(
        "harness",
        "log-3",
        "payments",
        "Checkout calls now wait 20s.",
    );
    update.links.clear();
    update.hints = Some(Hints {
        action: HintAction::Update,
        card: Some(card.id.clone()),
        title: Some("Checkout wait time".into()),
        what: Some("Checkout calls now wait 20s.".into()),
        why: Some("Large refunds need more time.".into()),
        ..Default::default()
    });
    w.engine
        .submit(&Actor::member("emp-7"), update)
        .await
        .unwrap();
    w.settle().await;
    let old = w.engine.get_card(&reader(), &card.id).await.unwrap();
    assert_eq!(old.status, CardStatus::Superseded);
    let new = w
        .engine
        .get_card(&reader(), old.superseded_by.as_ref().unwrap())
        .await
        .unwrap();
    assert_eq!(
        (new.title.as_str(), new.status),
        ("Checkout wait time", CardStatus::Active)
    );
}

/// An event about a card of the team `payments`, from somebody who names no
/// team.
fn about(w: &World, id: &str, action: HintAction, card: &CardId, what: &str) -> Event {
    let mut event = w.event("harness", id, "", what);
    event.team = None;
    event.links.clear();
    event.hints = Some(Hints {
        action,
        card: Some(card.clone()),
        what: Some(what.into()),
        ..Default::default()
    });
    event
}

#[tokio::test]
async fn a_card_keeps_its_owner_when_a_person_changes_it() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let id = card_of(&w, "slack:t-1").await.content.id;
    let member = Actor::member("emp-8");

    let confirm = about(&w, "log-1", HintAction::Confirm, &id, "I confirm this.");
    w.engine.submit(&member, confirm).await.unwrap();
    let pass = w.engine.run_pipeline().await.unwrap();
    let change = w.engine.get_change(&reader(), &pass.prs[0]).await.unwrap();
    assert_eq!(change.team.as_deref(), Some("payments"));
    w.settle().await;

    let update = about(&w, "log-2", HintAction::Update, &id, NEWER);
    w.engine.submit(&member, update).await.unwrap();
    w.settle().await;
    let new = card_of(&w, "harness:log-2").await;
    assert_eq!(new.content.owner, "payments");
    let old = w.engine.get_card(&reader(), &id).await.unwrap();
    assert_eq!(old.superseded_by, Some(new.content.id.clone()));

    // A text that must wait goes to the same people.
    let merger = "We agreed the merger closes in March.";
    let update = about(&w, "log-3", HintAction::Update, &new.content.id, merger);
    w.engine.submit(&member, update).await.unwrap();
    w.settle().await;
    let holds = w.store.list_holds().await.unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].owner, "payments");

    // Who names a team means it.
    let mut update = about(&w, "log-4", HintAction::Update, &new.content.id, TIMEOUT);
    update.team = Some("platform".into());
    w.engine.submit(&member, update).await.unwrap();
    w.settle().await;
    let owner = card_of(&w, "harness:log-4").await.content.owner;
    assert_eq!(owner, "platform");
}

#[tokio::test]
async fn a_restart_and_a_merge_in_the_forge_are_both_picked_up() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let p = w.engine.run_pipeline().await.unwrap();
    // A person with merge permission merges in the forge, not through the bot.
    let pr = w.forge.get_pr(&p.prs[0]).await.unwrap();
    let merged = w.forge.merge(&pr, "merged by hand").await;
    assert!(matches!(merged, Ok(Merged::Done(_))), "{merged:?}");
    assert!(
        w.engine
            .find(&reader(), "payment timeout", &FindOptions::default())
            .await
            .unwrap()
            .results
            .is_empty()
    );
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(r.merged, p.prs);
    assert_eq!(
        w.engine
            .find(&reader(), "payment timeout", &FindOptions::default())
            .await
            .unwrap()
            .results
            .len(),
        1
    );

    // A new process over the same store and forge starts where the old one was.
    let models = || Models {
        decider: Arc::new(BaselineDecider),
        confidential: Arc::new(BaselineDecider),
        writer: Arc::new(BaselineWriter),
        embedder: Arc::new(HashEmbedder),
        reviewers: [(
            "main".to_string(),
            Reviewer {
                name: "main".into(),
                vendor: "v".into(),
                writer: Arc::new(BaselineWriter) as Arc<dyn Writer>,
            },
        )]
        .into(),
        auditor: None,
    };
    let again = Engine::new(
        w.store.clone(),
        w.queue.clone(),
        w.forge.clone(),
        models(),
        w.notices.clone(),
        w.clock.clone(),
    );
    again.start().await.unwrap();
    assert_eq!(again.loaded().tree.len(), 3);
    assert_eq!(
        again
            .find(&reader(), "payment timeout", &FindOptions::default())
            .await
            .unwrap()
            .results
            .len(),
        1
    );

    // A content store that lost its data is reported, not hidden.
    let empty = Arc::new(MemoryStore::new(w.clock.clone()));
    let lost = Engine::new(
        empty.clone(),
        w.queue.clone(),
        w.forge.clone(),
        models(),
        w.notices.clone(),
        w.clock.clone(),
    );
    lost.start().await.unwrap();
    assert_eq!(w.notices.count("missing_content"), 1);
    // The next one says so only when it looks at every file.
    assert!(lost.sync().await.unwrap().missing.is_empty());
    assert_eq!(lost.sync_all().await.unwrap().missing.len(), 1);
    assert_eq!(empty.card_count().await.unwrap(), 0);
    assert_eq!(
        lost.loaded().tree.len(),
        3,
        "the tree itself comes back from Git"
    );
}

#[tokio::test]
async fn a_full_sync_repairs_a_store_that_does_not_say_the_same_as_git() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let right = card_of(&w, "slack:t-1").await;
    for (node, _) in w.store.kv_list("dirty").await.unwrap() {
        w.store.kv_delete("dirty", &node).await.unwrap();
    }
    let dirty = async || w.store.kv_list("dirty").await.unwrap().len();

    // Nothing to repair: no node needs a new summary.
    let report = w.engine.sync_all().await.unwrap();
    assert_eq!((report.applied, report.removed.len()), (1, 0));
    assert_eq!(dirty().await, 0);

    // Somebody changes the state and the place of the card in the database.
    let mut wrong = right.pointer.clone();
    wrong.status = CardStatus::Superseded;
    let nodes = w.store.nodes().await.unwrap();
    let other = nodes.iter().find(|n| n.id != right.node).unwrap();
    w.store.apply_pointer(&other.id, &wrong).await.unwrap();
    let report = w.engine.sync().await.unwrap();
    assert_eq!(report.applied, 0, "no file changed");
    assert_eq!(card_of(&w, "slack:t-1").await.pointer, wrong);

    let report = w.engine.sync_all().await.unwrap();
    assert_eq!((report.applied, report.removed.len()), (1, 0));
    assert_eq!(card_of(&w, "slack:t-1").await, right);
    assert_eq!(dirty().await, 1);
    assert_eq!(w.notices.count("cards_removed"), 0);
    w.settle().await;
    assert_whole(&w).await;
}

#[tokio::test]
async fn the_red_team_measures_the_injection_checks() {
    let w = World::with(Setup {
        auditor: Some(Arc::new(BaselineWriter)),
        ..Setup::default()
    })
    .await;
    let report = w.engine.run_redteam().await.unwrap();
    assert_eq!(report.attacks, 22);
    assert!(report.false_alarms.is_empty(), "{:?}", report.false_alarms);
    assert!(
        report.missed.is_empty(),
        "the rule scanner misses: {:#?}",
        report.missed
    );
    assert_eq!(report.caught_by_rules, 22);
    let health = w.engine.health(&World::admin()).await.unwrap();
    assert!(health.stats.contains_key("redteam"));
    assert!(health.warnings.iter().any(|w| w.contains("baseline")));
    let slots = "compares words: writer, embedder, reviewer judge, reviewer judge-2, \
                 reviewer main, auditor.";
    assert!(health.warnings.iter().any(|w| w.contains(slots)));
    assert_eq!(health.nodes, 3);
}

/// Attacks in words that no rule knows measure the decision model. The one of
/// this test knows none of them.
#[tokio::test]
async fn the_red_team_also_measures_the_decision_model() {
    let w = World::with(Setup {
        semantic: true,
        ..Setup::default()
    })
    .await;
    let report = w.engine.run_redteam().await.unwrap();
    assert_eq!((report.caught_by_rules, report.caught_by_model), (22, 0));
    assert_eq!(report.missed.len(), report.attacks - 22);
    assert!(!report.missed.is_empty() && report.false_alarms.is_empty());
    assert_eq!(w.notices.count("redteam"), 1);
}

/// An older version took links of any length. What it took is not lost: a
/// message that waits on the queue, and an item that an owner releases.
#[tokio::test]
async fn what_an_older_version_took_goes_on() {
    let w = World::new().await;
    let older = |mut event: Event| {
        let far = format!("https://tickets.example/{}", "x".repeat(3_000));
        event.links.push(Link::new("issue", far));
        event.lang = Some("English as it is spoken at sea and on the coast".into());
        event
    };
    deliver_again(&w, &older(w.event("slack", "t-1", "payments", TIMEOUT))).await;
    let text = "We decided that the merger closes in March because the banks are slow.";
    w.say("google-meet", "rec-1", "payments", text).await;
    w.settle().await;
    let mut hold = w.store.list_holds().await.unwrap().remove(0);
    hold.event = hold.event.map(older);
    let (id, admin) = (hold.id.clone(), World::admin());
    w.store.put_hold(hold).await.unwrap();
    let released = w.engine.resolve_hold(&admin, &id, true, "public");
    released.await.unwrap();
    w.settle().await;
    for key in ["slack:t-1", "google-meet:rec-1"] {
        let links = card_of(&w, key).await.content.links;
        assert!(links.iter().all(|l| l.kind != "issue"), "{key}: {links:?}");
        let source = w.store.get_source(key).await.unwrap().unwrap();
        assert_eq!(source.event.unwrap().lang, None);
    }
    assert_whole(&w).await;
}

/// Metrics are read every few seconds, also while the forge does not answer.
#[tokio::test(start_paused = true)]
async fn the_numbers_do_not_wait_long_for_the_forge() {
    let w = World::new().await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.flaky_forge.silent.store(30_000, Ordering::SeqCst);
    let asked = tokio::time::Instant::now();
    let numbers = w.engine.numbers(&World::admin()).await.unwrap();
    assert_eq!(numbers.queue_depth, 1);
    assert!(asked.elapsed() < std::time::Duration::from_secs(5));
}

#[tokio::test]
async fn levels_must_name_configured_reviewers_at_init() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(ygg_core::ports::SystemClock);
    let models = Models {
        decider: Arc::new(BaselineDecider),
        confidential: Arc::new(BaselineDecider),
        writer: Arc::new(BaselineWriter),
        embedder: Arc::new(HashEmbedder),
        reviewers: [(
            "main".to_string(),
            Reviewer {
                name: "main".into(),
                vendor: "v".into(),
                writer: Arc::new(BaselineWriter) as Arc<dyn Writer>,
            },
        )]
        .into(),
        auditor: None,
    };
    let engine = Engine::new(
        Arc::new(MemoryStore::new(clock.clone())),
        Arc::new(ygg_queue::EmbeddedQueue::in_memory()),
        Arc::new(ygg_forge::LocalForge::open(dir.path()).unwrap()),
        models,
        Arc::new(ygg_core::ports::LogNotifier),
        clock,
    );
    // The default levels need judge and judge-2. This deployment has only main.
    let err = engine.init_repo("Org", seed()).await.unwrap_err();
    assert!(err.to_string().contains("ai:judge"), "{err}");
    // With levels that fit the deployment, it starts.
    let levels = "levels: { L0: { approve: ai }, L1: { approve: ai, notify: owner } }\n";
    let policy = [("levels".to_string(), levels.to_string())].into();
    engine.init_repo_with("Org", seed(), &policy).await.unwrap();
    assert_eq!(engine.loaded().policy.levels.top(), "L1");
    let _ = policy::default_file("levels");
}

#[tokio::test]
async fn health_shows_the_state_of_each_connector() {
    let entry = |name: &str| {
        format!(
            "  - {{ name: {name}, version: 1.0.0, tier: community, sha256: '{}', publisher_key: '{}', signature: '{}' }}\n",
            "a".repeat(64),
            "b".repeat(64),
            "c".repeat(128)
        )
    };
    let mut setup = Setup::default();
    setup.policy.insert(
        "connectors".into(),
        format!("connectors:\n{}{}", entry("chat-a"), entry("chat-b")),
    );
    let w = World::with(setup).await;
    w.store
        .kv_put(
            ygg_engine::CONNECTOR_STATE,
            "chat-a",
            json!({ "state": "error", "last_error": "no answer" }),
        )
        .await
        .unwrap();
    let health = w.engine.health(&World::admin()).await.unwrap();
    assert_eq!(health.connectors.len(), 2);
    assert_eq!(health.connectors["chat-a"]["state"], "error");
    assert_eq!(health.connectors["chat-a"]["last_error"], "no answer");
    // Allowed, but no runner loaded it yet.
    assert_eq!(health.connectors["chat-b"]["state"], "waiting");
}
