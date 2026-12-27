//! The embedding model changes while there are cards. All of them get new
//! vectors, and nothing that comes in meanwhile is compared with only a part of
//! them.

mod common;

use async_trait::async_trait;
use common::*;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use ygg_core::card::CardVersion;
use ygg_core::ids::ContentHash;
use ygg_core::ports::{AuditQuery, Embedder, Queue, Store};
use ygg_core::{Error, Result};
use ygg_engine::{Engine, FindOptions, ReembedReport};
use ygg_models::HashEmbedder;
use ygg_store::testkit;

/// It says what happens with the texts of a call.
type Rule = Box<dyn FnMut(&[String]) -> Result<()> + Send>;

/// The new model, with trouble that a test sets.
struct Model {
    rule: Mutex<Rule>,
    /// The texts of each call.
    calls: Mutex<Vec<Vec<String>>>,
}

impl Model {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            rule: Mutex::new(Box::new(|_| Ok(()))),
            calls: Mutex::default(),
        })
    }

    fn set(&self, rule: impl FnMut(&[String]) -> Result<()> + Send + 'static) {
        *self.rule.lock().unwrap() = Box::new(rule);
    }

    fn texts(&self) -> Vec<String> {
        self.calls.lock().unwrap().concat()
    }
}

#[async_trait]
impl Embedder for Model {
    fn id(&self) -> String {
        NewModel.id()
    }
    fn dim(&self) -> usize {
        NewModel.dim()
    }
    fn duplicate_threshold(&self) -> f32 {
        NewModel.duplicate_threshold()
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.rule.lock().unwrap()(texts)?;
        self.calls.lock().unwrap().push(texts.to_vec());
        NewModel.embed(texts).await
    }
}

/// A process with the new model on the servers of `w`.
async fn process(w: &World, model: &Arc<Model>) -> Arc<Engine> {
    let mut models = w.engine.models.clone();
    models.embedder = model.clone();
    let engine = Engine::new(
        w.store.clone(),
        w.flaky_queue.clone(),
        w.flaky_forge.clone(),
        models,
        w.notices.clone(),
        w.clock.clone(),
    );
    engine.start().await.unwrap();
    Arc::new(engine)
}

/// A store that knows its model, with these texts beside the cards.
async fn world(texts: usize) -> World {
    let w = World::new().await;
    w.engine.check_embedder(false).await.unwrap();
    for i in 0..texts {
        let content = testkit::content("t", &format!("Text {i:03}"), "Some words");
        let vector = HashEmbedder.embed(&[content.search_text()]).await.unwrap();
        let version = CardVersion::staged(content, vector.concat(), w.engine.now());
        w.store.put_version(version).await.unwrap();
    }
    w
}

async fn errors(w: &World, action: &str) -> usize {
    let query = AuditQuery {
        action: Some(action.into()),
        ..Default::default()
    };
    w.store.audit_query(&query).await.unwrap().len()
}

/// The only staged text with this word.
async fn text(w: &World, word: &str) -> ContentHash {
    for (hash, _) in w.staged().await {
        let version = w.store.get_version(&hash).await.unwrap().unwrap();
        if version.content.title.contains(word) {
            return hash;
        }
    }
    panic!("no text with {word}");
}

async fn vector(w: &World, hash: &ContentHash) -> Vec<f32> {
    let version = w.store.get_version(hash).await.unwrap();
    version.unwrap().embedding
}

async fn warning(e: &Engine) -> String {
    let health = e.health(&World::admin()).await.unwrap();
    let about = |w: &String| w.contains("without a search vector");
    health.warnings.into_iter().filter(about).collect()
}

const DOWN: fn(&[String]) -> Result<()> = |_| Err(Error::external("the model is away"));

/// `AGAIN` says the same as `TIMEOUT`, and only the vectors show it.
#[tokio::test]
async fn events_wait_until_all_cards_have_their_vectors() {
    let mut w = world(0).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.say("slack", "t-2", "payments", CANARY).await;
    w.settle().await;
    let model = Model::new();
    let new = process(&w, &model).await;

    // Nobody loses the vectors by an accident.
    let error = new.check_embedder(false).await.unwrap_err().to_string();
    for words in ["test/new-model", &HashEmbedder.id(), "yggd job reembed"] {
        assert!(error.contains(words), "{error}");
    }
    assert_eq!(w.store.count_without_vector().await.unwrap(), 0);
    assert_eq!(warning(&new).await, "");

    new.check_embedder(true).await.unwrap();
    w.engine.release_leases().await;
    w.engine = new;
    model.set(DOWN);
    w.say("slack", "t-3", "payments", AGAIN).await;
    for _ in 0..3 {
        assert!(w.engine.run_pipeline().await.is_err());
        w.engine.run_review().await.unwrap();
    }
    assert_eq!(w.queue.depth().await.unwrap(), 1);
    assert!(w.store.get_source("slack:t-3").await.unwrap().is_none());
    let about = warning(&w.engine).await;
    assert!(about.contains("vector: 2."), "{about}");
    // People can still read.
    model.set(|_| Ok(()));
    let (who, options) = (reader(), FindOptions::default());
    let found = w.engine.search(&who, "payment API timeout", &options);
    assert!(json!(found.await.unwrap()).to_string().contains("10s"));

    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(sources(&card), ["slack:t-1", "slack:t-3"]);
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    assert_eq!(vector(&w, &card.pointer.hash).await.len(), model.dim());
    assert_eq!(warning(&w.engine).await, "");
}

/// A new card is compared again when another one was merged since. For that,
/// all must have their vectors.
#[tokio::test]
async fn new_cards_are_merged_when_they_can_be_compared() {
    let mut w = world(0).await;
    for (id, text) in [("t-1", TIMEOUT), ("t-2", CANARY)] {
        w.say("slack", id, "payments", text).await;
        assert_eq!(w.engine.run_pipeline().await.unwrap().prs.len(), 1);
    }
    let model = Model::new();
    let new = process(&w, &model).await;
    new.check_embedder(true).await.unwrap();
    w.engine.release_leases().await;
    w.engine = new;
    for merged in [1, 0, 0] {
        let report = w.engine.run_review().await.unwrap();
        let both = (report.merged.len(), report.waiting.len());
        assert_eq!(both, (merged, 1), "{report:?}");
    }
    assert_eq!(errors(&w, "error.review").await, 0);
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
}

/// The model goes away, and later the process stops. What is made stays.
#[tokio::test]
async fn the_work_goes_on_where_it_stopped() {
    let w = world(200).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    new.check_embedder(true).await.unwrap();
    w.say("slack", "t-1", "payments", TIMEOUT).await;

    let mut calls = 0;
    model.set(move |_| {
        calls += 1;
        match calls {
            1 => Ok(()),
            _ => Err(Error::external("the model is away")),
        }
    });
    let error = new.run_pipeline().await.unwrap_err();
    assert!(error.to_string().contains("away"), "{error}");
    assert_eq!(w.store.count_without_vector().await.unwrap(), 200 - 64);

    let stop = new.clone();
    model.set(move |_| {
        stop.stop_soon();
        Ok(())
    });
    let report = new.run_pipeline().await.unwrap();
    assert!(report.waits && report.events == 0, "{report:?}");
    assert_eq!(w.store.count_without_vector().await.unwrap(), 200 - 128);

    model.set(|_| Ok(()));
    let next = process(&w, &model).await;
    let report = next.reembed().await.unwrap();
    assert_eq!((report.made, report.left), (200 - 128, 0));
    let texts = model.texts();
    let old = texts.iter().filter(|t| t.contains("Some words"));
    assert_eq!(old.count(), 200);
    assert_eq!(next.run_pipeline().await.unwrap().events, 1);
}

/// One text that the model cannot read does not stop all others.
#[tokio::test]
async fn a_text_that_the_model_refuses_gets_an_empty_place() {
    let w = world(80).await;
    let model = Model::new();
    model.set(|texts| match texts.iter().any(|t| t.contains("Text 041")) {
        true => Err(Error::invalid("too long")),
        false => Ok(()),
    });
    let new = process(&w, &model).await;
    let report = new.reembed().await.unwrap();
    let expected = ReembedReport {
        model: format!("test/new-model (dim {})", model.dim()),
        before: Some(format!(
            "{} (dim {})",
            HashEmbedder.id(),
            HashEmbedder.dim()
        )),
        made: 79,
        refused: 1,
        left: 0,
    };
    assert_eq!(report, expected);
    let refused = text(&w, "041").await;
    assert_eq!(vector(&w, &refused).await, vec![0.0; model.dim()]);
    assert_eq!(errors(&w, "error.embed").await, 1);
    // The next run finds nothing to do, and the model is still the same.
    let again = new.reembed().await.unwrap();
    assert_eq!((again.made, again.refused), (0, 0));
    assert_eq!(again.before, Some(again.model));
    assert_eq!(errors(&w, "admin.embedder").await, 1);
}

/// The server fails with one text, and it looks like any other trouble. The
/// text gets more tries. The others do not wait for it, and in the end the
/// events do not wait either.
#[tokio::test]
async fn a_text_that_breaks_the_model_server_does_not_stop_the_work() {
    let w = world(80).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    new.check_embedder(true).await.unwrap();
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    // A server that is away tells nothing about the texts.
    model.set(DOWN);
    for _ in 0..40 {
        assert!(new.run_pipeline().await.is_err());
    }
    assert_eq!(w.store.count_without_vector().await.unwrap(), 80);

    model.set(|texts| match texts.iter().any(|t| t.contains("Text 041")) {
        true => Err(Error::external("HTTP 500")),
        false => Ok(()),
    });
    let broken = text(&w, "041").await;
    let version = w.store.get_version(&broken).await.unwrap().unwrap();
    let error = new.reembed().await.unwrap_err().to_string();
    for words in ["1 of the texts", version.content.id.as_str(), "HTTP 500"] {
        assert!(error.contains(words), "{error}");
    }
    assert_eq!(w.store.count_without_vector().await.unwrap(), 1);
    for _ in 0..28 {
        assert!(new.run_pipeline().await.is_err());
    }
    assert_eq!(errors(&w, "error.embed").await, 0);
    assert_eq!(new.run_pipeline().await.unwrap().events, 1);
    assert_eq!(vector(&w, &broken).await, vec![0.0; model.dim()]);
    assert_eq!(errors(&w, "error.embed").await, 1);
}

/// A model on a slow machine does not read 64 texts before the time is up.
#[tokio::test]
async fn a_slow_model_gets_one_text_at_a_time() {
    let w = world(80).await;
    let model = Model::new();
    model.set(|texts| match texts.len() > 10 {
        true => Err(Error::external("timed out")),
        false => Ok(()),
    });
    let report = process(&w, &model).await.reembed().await.unwrap();
    assert_eq!((report.made, report.refused, report.left), (80, 0, 0));
}

/// It is the model that is wrong here, not the texts.
#[tokio::test]
async fn a_model_that_refuses_everything_costs_no_vector() {
    let w = world(3).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    let refuse = |_: &[String]| Err(Error::invalid("the vectors have another length"));
    for rule in [refuse, DOWN] {
        model.set(rule);
        assert!(new.reembed().await.is_err());
        assert_eq!(w.store.count_without_vector().await.unwrap(), 0);
    }
    // The old one can still go on.
    w.engine.check_embedder(false).await.unwrap();

    model.set(refuse);
    new.check_embedder(true).await.unwrap();
    assert!(new.run_pipeline().await.is_err());
    assert_eq!(w.store.count_without_vector().await.unwrap(), 3);
    assert_eq!(errors(&w, "error.embed").await, 0);
}

/// The model gets only texts that a pull request brought.
#[tokio::test]
async fn a_text_that_somebody_changed_goes_to_no_model() {
    let mut w = world(3).await;
    let changed = text(&w, "001").await;
    w.edit_store(|all| {
        all["versions"][changed.as_str()]["content"]["what"] = Value::from("Other words");
    })
    .await;
    let model = Model::new();
    let new = process(&w, &model).await;
    let report = new.reembed().await.unwrap();
    assert_eq!((report.made, report.refused, report.left), (2, 1, 0));
    assert!(model.texts().iter().all(|t| !t.contains("Other")));
    assert_eq!(errors(&w, "error.changed_content").await, 1);
    assert_eq!(new.reembed().await.unwrap().refused, 0);
}

#[tokio::test]
async fn two_processes_make_each_vector_once() {
    let w = world(150).await;
    let model = Model::new();
    let first = process(&w, &model).await;
    let second = process(&w, &model).await;
    first.check_embedder(true).await.unwrap();
    second.check_embedder(false).await.unwrap();
    for _ in 0..2 {
        let (a, b) = tokio::join!(first.run_pipeline(), second.run_pipeline());
        a.unwrap();
        b.unwrap();
    }
    assert_eq!(w.store.count_without_vector().await.unwrap(), 0);
    assert_eq!(model.texts().len(), 150);
}

/// Somebody forgot to stop a process. It gives the store no vector of the old
/// model, also not for an event that it has in work.
#[tokio::test]
async fn a_process_with_the_old_model_writes_no_vectors() {
    let writer = SlowWriter::gated();
    let setup = Setup {
        writer: Some(writer.clone()),
        ..Setup::default()
    };
    let mut w = World::with(setup).await;
    w.engine.check_embedder(false).await.unwrap();
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    let change = async {
        writer.busy(1).await;
        new.reembed().await.unwrap();
        writer.open_gate();
    };
    let (report, ()) = tokio::join!(w.engine.run_pipeline(), change);
    assert_eq!(report.unwrap().failed, 1);
    let error = w.engine.run_pipeline().await.unwrap_err().to_string();
    assert!(error.contains("restart it with the new config"), "{error}");
    assert_eq!(w.queue.depth().await.unwrap(), 1);
    assert!(w.staged().await.is_empty());

    w.engine.release_leases().await;
    w.engine = new;
    w.redeliver().await;
    w.settle().await;
    let card = card_of(&w, "slack:t-1").await;
    assert_eq!(vector(&w, &card.pointer.hash).await.len(), model.dim());
}

/// Somebody starts such a process again, or a container does it by itself,
/// right after the change. No text has its new vector yet.
#[tokio::test]
async fn a_process_with_the_old_model_does_not_take_the_store_back() {
    let w = world(3).await;
    let new = process(&w, &Model::new()).await;
    new.check_embedder(true).await.unwrap();
    let error = w.engine.check_embedder(false).await.unwrap_err();
    assert!(error.to_string().contains("yggd job reembed"), "{error}");
    new.check_embedder(false).await.unwrap();
    let report = new.reembed().await.unwrap();
    assert_eq!((report.made, report.left), (3, 0));
}

/// A store without cards has nothing to lose.
#[tokio::test]
async fn an_empty_store_takes_any_model() {
    let w = world(0).await;
    let new = process(&w, &Model::new()).await;
    new.check_embedder(false).await.unwrap();
    assert!(w.engine.run_pipeline().await.is_err());
    assert_eq!(new.run_pipeline().await.unwrap().events, 0);
}
