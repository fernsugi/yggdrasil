//! Slow models, outages, crashes and stops in the middle of a pass.

mod common;

use async_trait::async_trait;
use common::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use ygg_core::card::{CardContent, Draft};
use ygg_core::event::Event;
use ygg_core::ports::{
    AuditQuery, Brief, Comparison, HoldReason, PrState, Queue, SourceOutcome, Store, Verdict,
    Writer,
};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Scope};
use ygg_models::BaselineWriter;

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

#[derive(Clone, Copy)]
enum Trouble {
    Down,
    Invalid,
    Panic,
}

/// The baseline writer, with waits and trouble that tests set.
struct SlowWriter {
    wait: Duration,
    /// When set, each call waits for a permit.
    gate: Option<Semaphore>,
    /// Texts with this word give trouble.
    trouble: Mutex<BTreeMap<&'static str, Trouble>>,
    now: AtomicUsize,
    most: AtomicUsize,
    extracts: Mutex<Vec<String>>,
    verifies: Mutex<Vec<String>>,
}

impl SlowWriter {
    fn new(wait_ms: u64) -> Arc<Self> {
        Arc::new(Self::build(wait_ms, None))
    }

    /// Every call waits until the test opens the gate.
    fn gated() -> Arc<Self> {
        Arc::new(Self::build(0, Some(Semaphore::new(0))))
    }

    fn build(wait_ms: u64, gate: Option<Semaphore>) -> Self {
        Self {
            wait: Duration::from_millis(wait_ms),
            gate,
            trouble: Mutex::default(),
            now: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            extracts: Mutex::default(),
            verifies: Mutex::default(),
        }
    }

    fn set(&self, word: &'static str, trouble: Trouble) {
        self.trouble.lock().unwrap().insert(word, trouble);
    }

    fn open_gate(&self) {
        self.gate.as_ref().unwrap().add_permits(1000);
    }

    /// Wait until `n` calls are in work.
    async fn busy(&self, n: usize) {
        while self.now.load(Ordering::SeqCst) < n {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn work(&self, text: &str) -> Result<()> {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(self.wait).await;
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        self.now.fetch_sub(1, Ordering::SeqCst);
        let trouble = self
            .trouble
            .lock()
            .unwrap()
            .iter()
            .find(|(word, _)| text.contains(*word))
            .map(|(_, t)| *t);
        match trouble {
            None => Ok(()),
            Some(Trouble::Down) => Err(Error::external("the model does not answer")),
            Some(Trouble::Invalid) => Err(Error::invalid("no usable answer")),
            Some(Trouble::Panic) => panic!("cannot work on: {text}"),
        }
    }
}

#[async_trait]
impl Writer for SlowWriter {
    fn id(&self) -> String {
        "test/slow".into()
    }
    fn prompt_version(&self) -> String {
        "test-1".into()
    }
    async fn extract(&self, event: &Event) -> Result<Vec<Draft>> {
        self.extracts.lock().unwrap().push(event.key());
        self.work(&event.content).await?;
        BaselineWriter.extract(event).await
    }
    async fn compare(&self, a: &CardContent, b: &CardContent) -> Result<Comparison> {
        BaselineWriter.compare(a, b).await
    }
    async fn verify(&self, card: &CardContent, sources: &[String]) -> Result<Verdict> {
        self.verifies.lock().unwrap().push(card.title.clone());
        self.work(&card.search_text()).await?;
        BaselineWriter.verify(card, sources).await
    }
    async fn summarize(
        &self,
        title: Option<&str>,
        children: &[Brief],
        max_tokens: usize,
    ) -> Result<Brief> {
        BaselineWriter.summarize(title, children, max_tokens).await
    }
    async fn review_change(&self, _: &str) -> Result<Verdict> {
        Ok(Verdict::ok())
    }
}

fn reviewers(main: Arc<SlowWriter>) -> BTreeMap<String, Arc<dyn Writer>> {
    let other = || Arc::new(BaselineWriter) as Arc<dyn Writer>;
    BTreeMap::from([
        ("main".into(), main as Arc<dyn Writer>),
        ("judge".into(), other()),
        ("judge-2".into(), other()),
    ])
}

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

#[tokio::test]
async fn a_model_that_gives_nobody_a_usable_answer_gives_no_event_away() {
    let writer = SlowWriter::new(0);
    writer.set("decided", Trouble::Invalid);
    let w = World::with(Setup {
        writer: Some(writer.clone()),
        ..Default::default()
    })
    .await;
    say_topics(&w, 2).await;
    for pass in 1..=5 {
        let p = w.engine.run_pipeline().await.unwrap();
        assert_eq!((p.failed, p.held), (2, 0));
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
    let levels = ygg_core::policy::default_file("levels").unwrap().replace(
        "L0: { approve: ai }",
        "L0: { approve: [\"ai:main\", \"human:leads\"] }",
    );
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
    assert!(first["level"] >= 1 && first["injection"] >= 1);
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
