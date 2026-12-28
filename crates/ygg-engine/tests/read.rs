//! The read path with slow and broken models: it asks them at the same time,
//! does not wait long, and answers without them.

mod common;

use async_trait::async_trait;
use common::{Setup, World, node};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use ygg_core::card::{CardStatus, CardVersion, Pointer};
use ygg_core::ids::CardId;
use ygg_core::ports::{Answer, Clock, Decider, Embedder, Question, Store};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, FindOptions, FindResult};
use ygg_models::{BaselineDecider, HashEmbedder};
use ygg_store::testkit;

/// A model server that tests can slow down or switch off.
#[derive(Default)]
struct Line {
    delay_ms: AtomicU64,
    down: AtomicBool,
}

impl Line {
    async fn call(&self) -> Result<()> {
        tokio::time::sleep(Duration::from_millis(self.delay_ms.load(Ordering::SeqCst))).await;
        if self.down.load(Ordering::SeqCst) {
            return Err(Error::external("http://models.internal:8000 refused"));
        }
        Ok(())
    }
}

struct RemoteDecider(Arc<Line>);

#[async_trait]
impl Decider for RemoteDecider {
    fn id(&self) -> String {
        "test/remote-decider".into()
    }
    fn semantic(&self) -> bool {
        false
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        self.0.call().await?;
        BaselineDecider.decide(state, questions).await
    }
}

/// A decision model that answers with one letter.
struct Letters;

#[async_trait]
impl Decider for Letters {
    fn id(&self) -> String {
        "test/letters".into()
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        if questions.iter().any(|q| q.options.len() > 26) {
            return Err(Error::invalid("too many options (max 26)"));
        }
        BaselineDecider.decide(state, questions).await
    }
}

struct RemoteEmbedder(Arc<Line>);

#[async_trait]
impl Embedder for RemoteEmbedder {
    fn id(&self) -> String {
        "test/remote-embedder".into()
    }
    fn dim(&self) -> usize {
        HashEmbedder.dim()
    }
    fn duplicate_threshold(&self) -> f32 {
        HashEmbedder.duplicate_threshold()
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.0.call().await?;
        HashEmbedder.embed(texts).await
    }
}

struct Remote {
    world: World,
    decider: Arc<Line>,
    embedder: Arc<Line>,
}

impl Remote {
    /// A tree with three levels of choices, and one card in it.
    async fn new() -> Self {
        let mut nodes = common::seed();
        for top in ["engineering", "finance", "people"] {
            for (i, area) in ["payments", "offices"].iter().enumerate() {
                let mid = format!("{top}-{i}");
                nodes.push(node(&mid, Some(top), area, area));
                for (j, detail) in ["timeouts", "contracts"].iter().enumerate() {
                    nodes.push(node(&format!("{mid}-{j}"), Some(&mid), detail, detail));
                }
            }
        }
        let decider = Arc::new(Line::default());
        let embedder = Arc::new(Line::default());
        let world = World::with(Setup {
            decider: Some(Arc::new(RemoteDecider(decider.clone()))),
            embedder: Some(Arc::new(RemoteEmbedder(embedder.clone()))),
            nodes: Some(nodes),
            ..Setup::default()
        })
        .await;
        world
            .say(
                "github",
                "pull/1",
                "payments",
                "We decided to set the payment API timeout to 10s because slow calls blocked the queue.",
            )
            .await;
        world.settle().await;
        Self {
            world,
            decider,
            embedder,
        }
    }

    /// Ask, and measure the waiting time on the test clock.
    async fn ask(&self, words: &str) -> (FindResult, Duration) {
        let reader = Actor::member("emp-9");
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let found = self
            .world
            .engine
            .find(&reader, words, &FindOptions::default())
            .await
            .unwrap();
        let took = started.elapsed();
        tokio::time::resume();
        (found, took)
    }
}

#[tokio::test]
async fn models_are_asked_at_the_same_time() {
    let r = Remote::new().await;
    r.decider.delay_ms.store(100, Ordering::SeqCst);
    r.embedder.delay_ms.store(100, Ordering::SeqCst);
    let (found, took) = r.ask("payment timeout").await;
    assert_eq!(found.results.len(), 1);
    assert_eq!(found.hops, 3);
    assert!(found.unavailable.is_empty());
    // One round for each level of the tree. Five choices and the vector one
    // after another would take 600 ms.
    assert!(
        (Duration::from_millis(300)..Duration::from_millis(350)).contains(&took),
        "took {took:?}"
    );
}

#[tokio::test]
async fn a_broken_model_does_not_stop_the_search() {
    let r = Remote::new().await;

    r.decider.down.store(true, Ordering::SeqCst);
    let (found, _) = r.ask("payment timeout").await;
    assert_eq!(found.results.len(), 1, "search still works");
    assert_eq!(found.unavailable, ["tree walk"]);

    r.embedder.down.store(true, Ordering::SeqCst);
    let (found, _) = r.ask("payment timeout").await;
    assert_eq!(found.results.len(), 1, "the word search still works");
    assert_eq!(found.unavailable, ["search by meaning", "tree walk"]);
    let answer = serde_json::to_string(&found).unwrap();
    assert!(
        !answer.contains("models.internal"),
        "a reader does not see where the models run"
    );

    let reader = Actor::member("emp-9");
    let found = r
        .world
        .engine
        .search(&reader, "payment timeout", &FindOptions::default())
        .await
        .unwrap();
    assert_eq!(found.results.len(), 1);
    assert_eq!(found.unavailable, ["search by meaning"]);

    // Operators see it.
    let health = r.world.engine.health(&Actor::system("ops")).await.unwrap();
    assert_eq!(health.stats["find.unavailable"], 4);

    // Everything is back when the models are back.
    r.decider.down.store(false, Ordering::SeqCst);
    r.embedder.down.store(false, Ordering::SeqCst);
    let (found, _) = r.ask("payment timeout").await;
    assert!(found.unavailable.is_empty());
}

#[tokio::test]
async fn a_hanging_model_does_not_hold_the_reader() {
    let r = Remote::new().await;
    r.decider.delay_ms.store(600_000, Ordering::SeqCst);
    let (found, took) = r.ask("payment timeout").await;
    assert_eq!(found.results.len(), 1);
    assert_eq!(found.unavailable, ["tree walk"]);
    assert!(
        took <= Duration::from_millis(900),
        "the default waiting time is 0.8 seconds, took {took:?}"
    );
}

/// An embedding model that knows which texts belong together, also when they
/// have no word in common.
struct Meanings;

#[async_trait]
impl Embedder for Meanings {
    fn id(&self) -> String {
        "test/meanings".into()
    }
    fn dim(&self) -> usize {
        3
    }
    fn duplicate_threshold(&self) -> f32 {
        0.9
    }
    fn relevance_floor(&self) -> f32 {
        0.35
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let vector = |text: &String| {
            let refund = text.contains("efund") || text.contains("money back");
            let client = text.contains("client");
            let other = !refund && !client;
            vec![f32::from(refund), 0.5 * f32::from(client), f32::from(other)]
        };
        Ok(texts.iter().map(vector).collect())
    }
}

/// The card that answers the question has none of its words. Another card has
/// some of them, and it is in the results of all searches.
#[tokio::test]
async fn the_answer_goes_before_a_card_with_the_words_of_the_question() {
    let w = World::with(Setup {
        embedder: Some(Arc::new(Meanings)),
        ..Setup::default()
    })
    .await;
    for (id, text) in [
        (
            "t-1",
            "We decided: refunds over 500 EUR need two signatures.",
        ),
        (
            "t-2",
            "We decided that each client gets a new contact in May.",
        ),
        ("t-3", "We decided that the office closes at six."),
    ] {
        w.say("slack", id, "payments", text).await;
    }
    w.settle().await;
    let (reader, options) = (Actor::member("emp-9"), FindOptions::default());
    let question = "Who agrees when a client gets money back, and money back at once?";
    let e = &w.engine;
    let found = [
        e.find(&reader, question, &options).await.unwrap(),
        e.search(&reader, question, &options).await.unwrap(),
    ];
    for found in found {
        let texts: Vec<&str> = found.results.iter().map(|c| c.what.as_str()).collect();
        assert!(texts[0].contains("two signatures"), "{texts:?}");
        assert!(texts[1].contains("new contact"), "{texts:?}");
    }
}

/// An embedding model for texts that say how near they are to the question:
/// "near 78" is 0.78, and all others are the question.
struct Near;

#[async_trait]
impl Embedder for Near {
    fn id(&self) -> String {
        "test/near".into()
    }
    fn dim(&self) -> usize {
        2
    }
    fn duplicate_threshold(&self) -> f32 {
        0.9
    }
    fn relevance_floor(&self) -> f32 {
        0.35
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let vector = |text: &String| {
            let near = text.split_once("near ").map(|(_, rest)| &rest[..2]);
            let near = near.map_or(1.0, |near| near.parse::<f32>().unwrap() / 100.0);
            vec![near, (1.0 - near * near).sqrt()]
        };
        Ok(texts.iter().map(vector).collect())
    }
}

/// Put a merged card into the store.
async fn put(
    w: &World,
    embedder: &dyn Embedder,
    title: &str,
    text: &str,
    status: CardStatus,
) -> CardId {
    put_in(w, "engineering", embedder, title, text, status).await
}

async fn put_in(
    w: &World,
    node: &str,
    embedder: &dyn Embedder,
    title: &str,
    text: &str,
    status: CardStatus,
) -> CardId {
    let content = testkit::content("read", title, text);
    let vector = embedder.embed(&[content.search_text()]).await.unwrap();
    let version = CardVersion::staged(content, vector[0].clone(), w.clock.now());
    w.store.put_version(version.clone()).await.unwrap();
    let pointer = Pointer::new(version.content.id, version.hash, status);
    let node = common::nid(node);
    w.store.apply_pointer(&node, &pointer).await.unwrap();
    pointer.id
}

/// Each search gives only its 24 best cards. Here one search alone does not
/// know how good the answer is.
#[tokio::test]
async fn a_card_that_only_one_search_gives_has_a_value_in_the_other_one() {
    // The shortest texts with a word are the first ones. The answer is longer.
    let long =
        "When the gateway of the shop fails, somebody starts the second one by hand. near 75";
    // Four of the best ones by meaning have no word of the question.
    let holidays = "The retry of a payment over the limit waits for the bank. near 78";
    for (question, answer, others) in [
        ("gateway", long, "The gateway has a new label. near 29"),
        (
            "retry limit bank holidays",
            holidays,
            "The invoice goes out in May. near 81",
        ),
    ] {
        let w = World::with(Setup {
            embedder: Some(Arc::new(Near)),
            ..Setup::default()
        })
        .await;
        for i in 0..30 {
            let title = format!("Card {i}");
            put(&w, &Near, &title, others, CardStatus::Active).await;
        }
        let right = put(&w, &Near, "Answer", answer, CardStatus::Active).await;
        let (reader, options) = (Actor::member("emp-9"), FindOptions::default());
        for found in [
            w.engine.search(&reader, question, &options).await.unwrap(),
            w.engine.find(&reader, question, &options).await.unwrap(),
        ] {
            let first = &found.results[0];
            assert_eq!(first.id, right, "{question}: {}", first.what);
            assert_eq!(found.results.len(), 5);
        }
    }
}

/// Only the tree walk gives the right card: 30 others are nearer, and 30 others
/// are shorter texts with the same words. But this one has both.
#[tokio::test]
async fn a_card_that_only_the_walk_gives_has_a_value_in_both_searches() {
    let w = World::with(Setup {
        embedder: Some(Arc::new(Near)),
        ..Setup::default().settings("find: { beam: 1 }\n")
    })
    .await;
    for i in 0..30 {
        for (name, text) in [
            ("Near", "The invoice goes out in May. near 95"),
            ("Short", "A payment gateway. near 10"),
        ] {
            let title = format!("{name} {i}");
            put_in(&w, "people", &Near, &title, text, CardStatus::Active).await;
        }
    }
    let text = "When the payment gateway of the shop fails, somebody starts another one. near 85";
    let right = put(&w, &Near, "Answer", text, CardStatus::Active).await;
    let (reader, options) = (Actor::member("emp-9"), FindOptions::default());
    let e = &w.engine;
    let found = e.search(&reader, "payment gateway", &options).await;
    assert!(found.unwrap().results.iter().all(|c| c.id != right));
    let found = e.find(&reader, "payment gateway", &options).await.unwrap();
    assert_eq!(found.results[0].id, right, "{:#?}", found.results);
}

/// Without a model, all cards with the words of the question are equally good.
#[tokio::test]
async fn of_equal_cards_the_decided_ones_stay_in_an_answer_that_is_too_long() {
    let remote = Remote::new().await;
    let w = &remote.world;
    let text = "The kubernetes cluster gets its new nodes in the second week of the month, \
                and the team that runs it tells all others one day before it starts.";
    let mut decided = Vec::new();
    for title in ["Cluster one", "Cluster two"] {
        decided.push(put(w, &HashEmbedder, title, text, CardStatus::Active).await);
    }
    put(w, &HashEmbedder, "Cluster new", text, CardStatus::Proposed).await;
    remote.embedder.down.store(true, Ordering::SeqCst);
    let reader = Actor::member("emp-9");
    let found = async |tokens| {
        let options = FindOptions {
            max_tokens: Some(tokens),
            ..FindOptions::default()
        };
        let found = w.engine.search(&reader, "kubernetes", &options).await;
        found.unwrap().results
    };
    let all = found(2_000).await;
    assert!(all.len() == 3 && all.windows(2).all(|c| c[0].score == c[1].score));
    let short = found(200).await;
    assert!(!short.is_empty() && short.len() < 3, "{short:?}");
    assert!(short.iter().all(|c| decided.contains(&c.id)), "{short:?}");
}

/// People can make a level as wide as they like. The model gets it in parts.
#[tokio::test]
async fn a_level_with_more_nodes_than_letters_is_asked_in_rounds() {
    const WORDS: [&str; 10] = [
        "bicycles",
        "printers",
        "translations",
        "greenhouses",
        "elevators",
        "uniforms",
        "museums",
        "tractors",
        "podcasts",
        "pharmacies",
    ];
    const PLACES: [&str; 8] = [
        "Osaka", "Lyon", "Nairobi", "Lima", "Oslo", "Pune", "Quito", "Turin",
    ];
    for wide in [27, 40, 80] {
        let names = |i: usize| (WORDS[i % 10], PLACES[i / 10]);
        let nodes = (0..wide).map(|i| {
            let (what, place) = names(i);
            node(
                &format!("n-{i}"),
                None,
                what,
                &format!("The {what} of {place}."),
            )
        });
        let w = World::with(Setup {
            decider: Some(Arc::new(Letters)),
            nodes: Some(nodes.collect()),
            ..Setup::default()
        })
        .await;
        let l = w.engine.loaded();
        for i in 0..wide {
            let (what, place) = names(i);
            let text = format!("We repair the {what} of {place} in May.");
            let found = w.engine.place(&l.tree, &text).await.unwrap();
            assert_eq!(found.as_str(), format!("n-{i}"), "{text}");
        }
        // More than one path is open. Each of them has its probability.
        let walked = w.engine.walk(&l.tree, "The bicycles of Osaka", 3).await;
        let probs: Vec<f32> = walked.unwrap().iter().map(|r| r.prob).collect();
        assert_eq!(probs.len(), 3);
        assert!(probs[0] > probs[1] && probs[2] > 0.0, "{probs:?}");
    }
}
