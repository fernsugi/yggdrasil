//! The read path with slow and broken models: it asks them at the same time,
//! does not wait long, and answers without them.

mod common;

use async_trait::async_trait;
use common::{Setup, World, node};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use ygg_core::ports::{Answer, Decider, Embedder, Question};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, FindOptions, FindResult};
use ygg_models::{BaselineDecider, HashEmbedder};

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
        took <= Duration::from_millis(3100),
        "the default waiting time is 3 seconds, took {took:?}"
    );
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
