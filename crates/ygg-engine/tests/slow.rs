//! Slow models, outages, crashes and stops in the middle of a pass.

mod common;

use async_trait::async_trait;
use common::*;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use ygg_core::ports::{
    Answer, AuditQuery, Decider, HoldReason, PrState, Question, Queue, SourceOutcome, Store,
};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Scope};
use ygg_models::BaselineDecider;

const TIMEOUT: &str = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";

const TOPICS: [&str; 12] = [
    TIMEOUT,
    "We decided to buy standing desks for the Osaka office because many backs hurt.",
    "We decided to hire two designers in spring because the roadmap doubled.",
    "We decided to rotate database passwords every month because the audit asked.",
    "We decided to print invoices on recycled paper because customers like it.",
    "We decided to drop the old Android app because nobody opens it.",
    "We decided to move team lunch to Thursday because Friday is empty.",
    "We decided to ship the search feature in June because sales promised it.",
    "We decided to keep logs for ninety days because storage is cheap.",
    "We decided to translate the manual into Thai because Bangkok grows.",
    "We decided to freeze travel spending until autumn because cash is short.",
    "We decided to use blue-green deploys for web servers because rollbacks hurt.",
];

/// What people logged, with the parts of the card.
const LOGGED: [(&str, &str); 5] = [
    ("Service owners", "Each service has one owner."),
    ("Kitchen", "The coffee machine is cleaned on Fridays."),
    ("Backups", "Database backups go to a second region."),
    ("Interviews", "Two people join every interview."),
    ("Release notes", "Release notes are written in English."),
];

async fn say_topics(w: &World, n: usize) {
    for (i, text) in TOPICS.iter().take(n).enumerate() {
        w.say("slack", &format!("t-{i}"), "payments", text).await;
    }
}

fn guard() -> Actor {
    Actor::member("emp-7").with_scopes([Scope::Emergency])
}

#[tokio::test]
async fn slow_models_read_many_events_at_once_and_no_event_is_delivered_twice() {
    let writer = SlowWriter::new(600);
    let setup = Setup {
        writer: Some(writer.clone()),
        redelivery: Some(Duration::from_millis(1500)),
        ..Default::default()
    };
    let w = World::with(setup.settings("batch: { parallel: 4 }")).await;
    say_topics(&w, 12).await;
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    writer.busy(1).await;
    // Another worker looks for events the whole time. The pass takes longer
    // than the queue waits for an answer.
    let mut stolen = 0;
    while !pass.is_finished() {
        let got = w.queue.pull(10, Duration::from_millis(50)).await.unwrap();
        stolen += got.len();
    }
    let report = pass.await.unwrap();
    assert_eq!(stolen, 0);
    assert_eq!(
        (report.events, report.carded, report.prs.len()),
        (12, 12, 1)
    );
    assert_eq!(writer.extracts.lock().unwrap().len(), 12);
    assert_eq!(writer.most.load(Ordering::SeqCst), 4, "as many as allowed");
    assert_eq!(w.queue.depth().await.unwrap(), 0);
}

/// Models behind HTTP: each request has a time limit. Like the HTTP client, the
/// future looks at its limit first. When nobody asks for the answer in time, it
/// is lost, also when it is there.
struct Remote {
    /// The place of a new card in the tree takes this long.
    place: Duration,
}

async fn request(answer: Duration, limit: Duration) -> Result<()> {
    tokio::select! {
        biased;
        () = tokio::time::sleep(limit) => Err(Error::external("timed out")),
        () = tokio::time::sleep(answer) => Ok(()),
    }
}

#[async_trait]
impl Decider for Remote {
    fn id(&self) -> String {
        "test/remote".into()
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        if questions.iter().any(|q| q.id == "branch") {
            tokio::time::sleep(self.place).await;
        } else {
            request(Duration::from_millis(50), Duration::from_millis(800)).await?;
        }
        BaselineDecider.decide(state, questions).await
    }
}

#[tokio::test]
async fn an_answer_is_heard_while_other_events_are_planned() {
    let setup = Setup {
        decider: Some(Arc::new(Remote {
            place: Duration::from_millis(200),
        })),
        ..Default::default()
    };
    let w = World::with(setup.settings("batch: { parallel: 8 }")).await;
    say_topics(&w, 12).await;
    let report = w.engine.run_pipeline().await.unwrap();
    assert_eq!((report.events, report.failed, report.carded), (12, 0, 12));
}

#[tokio::test]
async fn a_held_event_is_recorded_at_once_and_asked_about_once() {
    let w = World::new().await;
    let secret = "We agreed the merger with Northwind closes in March.";
    w.say("google-meet", "rec-1", "payments", secret).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    // The pull request of this batch cannot be opened.
    w.flaky_forge.fail_opens.store(1, Ordering::SeqCst);
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.held, p.carded, p.failed, p.prs.len()), (1, 0, 1, 0));
    let doc = w.store.get_source("google-meet:rec-1").await.unwrap();
    assert!(matches!(doc.unwrap().outcome, SourceOutcome::Held { .. }));

    w.redeliver().await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.events, p.held, p.carded, p.prs.len()), (1, 0, 1, 1));
    assert_eq!(w.store.list_holds().await.unwrap().len(), 1);
    assert_eq!(w.notices.count("hold"), 1);
}

#[tokio::test]
async fn an_outage_of_the_models_gives_no_event_away() {
    let writer = SlowWriter::new(0);
    writer.set("decided", Trouble::Down);
    let setup = Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    };
    let w = World::with(setup.settings("batch: { parallel: 3 }")).await;
    say_topics(&w, 12).await;
    let p = w.engine.run_pipeline().await.unwrap();
    // After five failures in a row the pass leaves the rest alone.
    assert_eq!((p.failed, p.deferred, p.carded), (5, 7, 0));
    assert!(writer.extracts.lock().unwrap().len() < 12);
    assert_eq!(w.notices.count("pipeline_stuck"), 1);
    for _ in 0..8 {
        w.redeliver().await;
        w.engine.run_pipeline().await.unwrap();
    }
    assert!(w.store.list_holds().await.unwrap().is_empty());
    assert_eq!(w.queue.depth().await.unwrap(), 12);
    assert_eq!(w.notices.count("pipeline_stuck"), 1, "once an hour at most");

    // The models are back.
    writer.trouble.lock().unwrap().clear();
    let mut carded = 0;
    for _ in 0..12 {
        w.redeliver().await;
        carded += w.engine.run_pipeline().await.unwrap().carded;
    }
    assert_eq!(carded, 12);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    assert!(w.store.kv_list("failures").await.unwrap().is_empty());
}

/// The forge can be read, and it takes no new pull request: its disk is full,
/// or the token lost a right. The events were read well, so only the end of
/// each pass fails.
#[tokio::test]
async fn a_forge_that_takes_nothing_costs_less_and_less() {
    let writer = SlowWriter::new(0);
    let w = World::with(Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    })
    .await;
    w.flaky_forge.fail_opens.store(usize::MAX, Ordering::SeqCst);
    say_topics(&w, 4).await;
    let reads = || writer.extracts.lock().unwrap().len();
    for _ in 0..5 {
        assert_eq!(w.engine.run_pipeline().await.unwrap().failed, 4);
        w.redeliver().await;
    }
    assert_eq!(w.notices.count("pipeline_stuck"), 1);
    // The waits grow to an hour.
    let before = reads();
    for _ in 0..36 {
        w.engine.run_pipeline().await.unwrap();
        w.redeliver().await;
    }
    let more = reads() - before;
    assert!((4..=5 * 4).contains(&more), "{more} more in four hours");
    assert_eq!(w.store.list_holds().await.unwrap(), []);
    assert_eq!(w.staged().await.len(), 4, "the texts of old tries are gone");

    // It takes them again. All of them come in one pull request.
    w.flaky_forge.fail_opens.store(0, Ordering::SeqCst);
    let mut prs = Vec::new();
    for _ in 0..12 {
        prs.extend(w.engine.run_pipeline().await.unwrap().prs);
        w.redeliver().await;
    }
    assert_eq!(prs.len(), 1);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    assert!(w.store.kv_list("failures").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_model_that_gives_nobody_a_usable_answer_gives_no_event_away() {
    let writer = SlowWriter::new(0);
    writer.set("decided", Trouble::Invalid);
    let w = World::with(Setup {
        writer: Some(writer.clone()),
        semantic: true,
        ..Default::default()
    })
    .await;
    say_topics(&w, 2).await;
    for pass in 1..=5 {
        // Events that need no writer go through. They say nothing about it.
        let id = format!("f-{pass}");
        w.say("slack", &id, "payments", "Any weekend plans?").await;
        let (title, rule) = LOGGED[pass - 1];
        w.log("emp-1", "payments", &id, title, rule, "").await;
        let p = w.engine.run_pipeline().await.unwrap();
        assert_eq!((p.failed, p.held, p.dropped, p.carded), (2, 0, 1, 1));
        // Two events never fail five times in a row in one pass, but each
        // of them fails again and again.
        let told = usize::from(pass >= 5);
        assert_eq!(w.notices.count("pipeline_stuck"), told, "pass {pass}");
        w.redeliver().await;
    }
    // The waits grow to an hour. Nothing changes until the model works.
    let mut tries = 0;
    for _ in 0..30 {
        w.redeliver().await;
        let p = w.engine.run_pipeline().await.unwrap();
        assert_eq!(p.held, 0);
        tries += p.failed;
    }
    assert!((4..=16).contains(&tries), "{tries} more tries");
    assert_eq!(w.queue.depth().await.unwrap(), 2);
    let health = w.engine.health(&World::admin()).await.unwrap();
    let waiting = "events that failed and wait for another try: 2";
    assert!(health.warnings.iter().any(|w| w.contains(waiting)));

    // The model works again.
    writer.trouble.lock().unwrap().clear();
    for _ in 0..10 {
        w.redeliver().await;
        w.engine.run_pipeline().await.unwrap();
    }
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    let health = w.engine.health(&World::admin()).await.unwrap();
    assert!(
        !health
            .warnings
            .iter()
            .any(|w| w.contains("events that failed"))
    );
}

#[tokio::test]
async fn an_event_that_always_fails_goes_to_its_owner_and_stops_no_other() {
    let writer = SlowWriter::new(0);
    writer.set("poison", Trouble::Invalid);
    writer.set("boomerang", Trouble::Panic);
    let w = World::with(Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    })
    .await;
    let poison = "We decided to label every poison bottle because the lab asked.";
    w.say("slack", "bad-1", "payments", poison).await;
    let panic = "We decided to throw the boomerang on Monday because of the wind.";
    w.say("slack", "bad-2", "payments", panic).await;
    say_topics(&w, 3).await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.carded, p.failed, p.held), (3, 2, 0));
    let mut held = 0;
    for _ in 0..4 {
        w.redeliver().await;
        held += w.engine.run_pipeline().await.unwrap().held;
    }
    assert_eq!(held, 2);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    let holds = w.store.list_holds().await.unwrap();
    assert!(holds.iter().all(|h| h.reason == HoldReason::Failed));
    assert!(holds.iter().all(|h| h.detail.contains("failed 3 times")));
    assert!(holds.iter().all(|h| h.event.is_some()), "nothing is lost");
    // The text of a panic can hold a part of the event. It is not on record.
    let everything = AuditQuery {
        limit: Some(1000),
        ..Default::default()
    };
    let audit = w.store.audit_query(&everything).await.unwrap();
    assert!(!format!("{audit:?}").contains("boomerang"));
}

/// The oldest pull request comes first, so without this nothing would merge
/// until a person closes it.
#[tokio::test]
async fn a_review_that_crashes_does_not_stop_the_reviews_of_the_others() {
    let reviewer = SlowWriter::new(0);
    reviewer.set("boomerang", Trouble::Panic);
    let w = World::with(Setup {
        reviewers: Some(reviewers(reviewer.clone())),
        ..Default::default()
    })
    .await;
    let bad = "We decided to throw the boomerang on Monday because of the wind.";
    let mut prs = Vec::new();
    for (i, (team, text)) in [("people", bad), ("payments", TIMEOUT)].iter().enumerate() {
        w.say("slack", &format!("t-{i}"), team, text).await;
        prs.extend(w.engine.run_pipeline().await.unwrap().prs);
        w.clock.advance(chrono::Duration::minutes(1));
    }
    let [bad, good] = &prs[..] else {
        panic!("{prs:?}")
    };
    let r = w.engine.run_review().await.unwrap();
    assert_eq!(
        (&r.merged, &r.waiting),
        (&vec![good.clone()], &vec![bad.clone()])
    );
    let query = AuditQuery {
        action: Some("error.review".into()),
        ..Default::default()
    };
    let audit = w.store.audit_query(&query).await.unwrap();
    assert_eq!((audit.len(), &audit[0].target), (1, bad));
    assert!(!format!("{audit:?}").contains("boomerang"));

    // It is reviewed again.
    reviewer.trouble.lock().unwrap().clear();
    w.engine.run_review().await.unwrap();
    card_of(&w, "slack:t-0").await;
}

#[tokio::test]
async fn the_emergency_stop_counts_in_the_middle_of_a_pipeline_pass() {
    let writer = SlowWriter::gated();
    let setup = Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    };
    let w = World::with(setup.settings("batch: { parallel: 2 }")).await;
    say_topics(&w, 6).await;
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_pipeline().await.unwrap() });
    writer.busy(2).await;
    w.engine
        .emergency_stop(&guard(), "ingest", true, "a bad source")
        .await
        .unwrap();
    writer.open_gate();
    let p = pass.await.unwrap();
    assert_eq!((p.carded, p.deferred, p.prs.len()), (0, 6, 0));
    assert!(writer.extracts.lock().unwrap().len() < 6);
    assert!(w.store.list_prs(false).await.unwrap().is_empty());
    assert_eq!(w.queue.depth().await.unwrap(), 6, "no event is lost");

    w.engine
        .emergency_stop(&guard(), "ingest", false, "fixed")
        .await
        .unwrap();
    w.redeliver().await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.carded, p.prs.len()), (6, 1));
}

#[tokio::test]
async fn the_emergency_stop_counts_right_before_a_merge() {
    let main = SlowWriter::gated();
    let w = World::with(Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let engine = w.engine.clone();
    let pass = tokio::spawn(async move { engine.run_review().await.unwrap() });
    main.busy(1).await;
    w.engine
        .emergency_stop(&guard(), "merge", true, "look first")
        .await
        .unwrap();
    main.open_gate();
    let r = pass.await.unwrap();
    assert!(r.merged.is_empty(), "{r:?}");
    assert_eq!(r.waiting, [pr.clone()]);
    assert_eq!(w.store.card_count().await.unwrap(), 0);

    w.engine
        .emergency_stop(&guard(), "merge", false, "all good")
        .await
        .unwrap();
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr]);
    assert_eq!(main.verifies.lock().unwrap().len(), 1, "the review stays");
}

#[tokio::test]
async fn a_change_that_waits_for_a_person_is_read_once() {
    let main = SlowWriter::new(0);
    let levels = levels(&[("L0", "approve: [ai:main, human:leads]")]);
    let setup = Setup {
        semantic: true,
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    };
    let w = World::with(setup.levels(&levels)).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let pr = w.engine.run_pipeline().await.unwrap().prs.remove(0);
    let calls = || w.decider.as_ref().unwrap().calls.lock().unwrap().clone();
    assert_eq!(w.engine.run_review().await.unwrap().waiting, [pr.clone()]);
    let first = calls();
    assert!(first["level:L3"] >= 1 && first["injection"] >= 1);
    for _ in 0..3 {
        assert_eq!(w.engine.run_review().await.unwrap().waiting, [pr.clone()]);
    }
    assert_eq!(calls(), first, "the same question is asked once");
    assert_eq!(main.verifies.lock().unwrap().len(), 1);

    // The answers go away with the pull request: they can quote the text.
    assert!(w.store.kv_get("asked", &pr).await.unwrap().is_some());
    let lead = Actor::member("emp-5").with_groups(["leads"]);
    w.engine
        .approve_change(&lead, &pr, true, "fine")
        .await
        .unwrap();
    assert_eq!(w.engine.run_review().await.unwrap().merged, [pr.clone()]);
    assert!(w.store.kv_get("asked", &pr).await.unwrap().is_none());
}

#[tokio::test]
async fn a_review_that_breaks_goes_on_where_it_stopped() {
    let main = SlowWriter::new(0);
    main.set("designers", Trouble::Down);
    let setup = Setup {
        reviewers: Some(reviewers(main.clone())),
        ..Default::default()
    };
    let w = World::with(setup.settings("batch: { parallel: 1 }")).await;
    say_topics(&w, 5).await;
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.carded, p.prs.len()), (5, 1));
    let r = w.engine.run_review().await.unwrap();
    assert_eq!((r.waiting, r.merged.len()), (p.prs.clone(), 0));
    let before = main.verifies.lock().unwrap().clone();
    assert!(before.last().unwrap().contains("designers"), "{before:?}");

    main.trouble.lock().unwrap().clear();
    w.clock.advance(chrono::Duration::minutes(1));
    assert_eq!(w.engine.run_review().await.unwrap().merged, p.prs);
    let mut all = main.verifies.lock().unwrap().clone();
    assert_eq!(all.len(), 5 + 1, "only the broken check ran twice");
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 5);
    assert_eq!(w.store.card_count().await.unwrap(), 5);
}

#[tokio::test]
async fn the_same_text_from_many_places_is_read_once_and_links_every_source() {
    let writer = SlowWriter::new(0);
    let w = World::with(Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("email", "m-1", "payments", TIMEOUT).await;
    w.say("teams", "x-1", "platform", TIMEOUT).await;
    let p = w.engine.run_pipeline().await.unwrap();
    // The other team has to wait until the card is there.
    assert_eq!((p.carded, p.skipped, p.deferred), (1, 1, 1));
    assert_eq!(p.prs.len(), 1);
    assert_eq!(w.engine.run_review().await.unwrap().merged, p.prs);
    w.redeliver().await;
    w.settle().await;
    assert_eq!(writer.extracts.lock().unwrap().len(), 1);
    assert_eq!(w.store.card_count().await.unwrap(), 1);
    let doc = w.store.get_source("slack:t-1").await.unwrap().unwrap();
    let SourceOutcome::Carded { cards, .. } = doc.outcome else {
        panic!("{:?}", doc.outcome)
    };
    let card = w.store.get_card(&cards[0]).await.unwrap().unwrap();
    let keys: Vec<&str> = card.content.source_keys().collect();
    for key in ["slack:t-1", "email:m-1", "teams:x-1"] {
        assert!(keys.contains(&key), "{keys:?}");
    }
}

#[tokio::test]
async fn nothing_is_taken_from_the_queue_while_the_forge_is_away() {
    let writer = SlowWriter::new(0);
    let w = World::with(Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    })
    .await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.flaky_forge.down.store(true, Ordering::SeqCst);
    assert!(w.engine.run_pipeline().await.is_err());
    assert!(writer.extracts.lock().unwrap().is_empty());
    w.flaky_forge.down.store(false, Ordering::SeqCst);
    // At once: the event never left the queue.
    let p = w.engine.run_pipeline().await.unwrap();
    assert_eq!((p.carded, p.prs.len()), (1, 1));
    let pr = w.store.get_pr(&p.prs[0]).await.unwrap().unwrap();
    assert_eq!(pr.state, PrState::Open);
}

/// Everybody can send a very long text of any shape. The time to read it and to merge its
/// cards must not grow with the square of its length.
#[tokio::test]
async fn a_very_long_text_is_read_in_a_moment() {
    let many = |part: &str| part.repeat(300_000 / part.len());
    let limits = (0..3_000).map(|n| format!("We decided that team {n} gets {n} days.\n"));
    for text in [
        format!("{TIMEOUT}\n{}", many("Yes\n")),
        format!("{TIMEOUT} {}", many("We agree. ")),
        format!("{TIMEOUT} {}", many("x")),
        format!("{}{TIMEOUT}", many("> ")),
        many("从三月起，发票由系统自动发送。"),
        limits.collect(),
    ] {
        let w = World::new().await;
        let start = std::time::Instant::now();
        w.say("slack", "t-1", "payments", &text).await;
        w.settle().await;
        assert!(!state::all_cards(&w).await.is_empty());
        let time = start.elapsed();
        assert!(time.as_secs() < 30, "{time:?} for {:?}", text.get(..120));
    }
}
