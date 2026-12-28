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
use ygg_core::ports::{AuditQuery, Clock, Embedder, Queue, Store};
use ygg_core::{Error, Result};
use ygg_engine::{Engine, FindOptions, ReembedReport};
use ygg_models::HashEmbedder;
use ygg_store::testkit;

/// It says what happens with the texts of a call.
type Rule = Box<dyn FnMut(&[String]) -> Result<()> + Send>;

/// The new model, with trouble that a test sets.
struct Model {
    name: String,
    rule: Mutex<Rule>,
    /// The texts of each call.
    calls: Mutex<Vec<Vec<String>>>,
}

impl Model {
    fn new() -> Arc<Self> {
        Self::named(&NewModel.id())
    }

    fn named(name: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.into(),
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
        self.name.clone()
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

/// The model does not read texts with this word.
fn not(word: &'static str, error: fn() -> Error) -> impl FnMut(&[String]) -> Result<()> + Send {
    move |texts| match texts.iter().any(|t| t.contains(word)) {
        true => Err(error()),
        false => Ok(()),
    }
}

fn too_long() -> Error {
    Error::invalid("HTTP 400: the text is too long")
}

fn broken() -> Error {
    Error::external("HTTP 500: input is too large to process")
}

/// Texts that have a vector of only zeros.
async fn refused(w: &World) -> usize {
    let mut n = 0;
    for (hash, _) in w.staged().await {
        let vector = vector(w, &hash).await;
        n += usize::from(!vector.is_empty() && vector.iter().all(|x| *x == 0.0));
    }
    n
}

/// One pass of the pipeline each minute.
async fn minutes(w: &World, engine: &Engine, n: usize) -> usize {
    let mut events = 0;
    for _ in 0..n {
        w.clock.advance(chrono::Duration::minutes(1));
        events += engine
            .run_pipeline()
            .await
            .map_or(0, |report| report.events);
    }
    events
}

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

    // After a failure the first ones go one by one, and then all at once again.
    let stop = new.clone();
    model.set(move |texts| {
        if texts.len() > 1 {
            stop.stop_soon();
        }
        Ok(())
    });
    let report = new.run_pipeline().await.unwrap();
    assert!(report.waits && report.events == 0, "{report:?}");
    assert_eq!(w.store.count_without_vector().await.unwrap(), 200 - 192);

    model.set(|_| Ok(()));
    let next = process(&w, &model).await;
    let report = next.reembed().await.unwrap();
    assert_eq!((report.made, report.left), (200 - 192, 0));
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
    model.set(not("Text 041", too_long));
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
    // The next run has nothing else to do, and the model is still the same.
    let again = new.reembed().await.unwrap();
    assert_eq!((again.made, again.refused), (0, 1));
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

    model.set(|_| Ok(()));
    new.check_embedder(true).await.unwrap();
    model.set(refuse);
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
    let again = new.reembed().await.unwrap();
    assert_eq!((again.made, again.refused, again.left), (0, 1, 0));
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
    let texts = model.texts();
    let ours = texts.iter().filter(|t| t.contains("Some words"));
    assert_eq!(ours.count(), 150);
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

/// The server goes down when it reads one of the texts, and is back soon. In
/// between it answers nothing, so nobody sees at once which text it is.
#[tokio::test]
async fn a_text_that_takes_the_server_down_does_not_stop_the_work() {
    let w = world(80).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    new.check_embedder(true).await.unwrap();
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    model.set(down_after(&w, &["Text 041"]));
    assert_eq!(minutes(&w, &new, 35).await, 1);
    assert_eq!(w.store.count_without_vector().await.unwrap(), 0);
    assert_eq!(refused(&w).await, 1);
    assert_eq!(errors(&w, "error.embed").await, 1);
}

/// The model server is away for 20 seconds after each text with one of these
/// words. It answers nothing then.
fn down_after(
    w: &World,
    words: &'static [&str],
) -> impl FnMut(&[String]) -> Result<()> + Send + use<> {
    let clock = w.clock.clone();
    let mut back = clock.now();
    move |texts| {
        if clock.now() < back {
            return Err(Error::external("connection refused"));
        }
        if texts.iter().any(|t| words.iter().any(|w| t.contains(w))) {
            back = clock.now() + chrono::Duration::seconds(20);
            return Err(Error::external("the connection was closed"));
        }
        Ok(())
    }
}

/// The same with the text of a new decision. No try gets an answer, so only
/// their number tells that the text is the reason. A model can find other words
/// for the decision each time.
#[tokio::test]
async fn a_new_text_that_takes_the_server_down_becomes_a_card() {
    let (main, script) = ScriptedWriter::new("test/other-words");
    *script.tries.lock().unwrap() = Some(0);
    let mut w = World::with(Setup {
        writer: Some(main),
        ..Setup::default()
    })
    .await;
    let model = Model::new();
    let new = process(&w, &model).await;
    new.check_embedder(false).await.unwrap();
    w.engine.release_leases().await;
    w.engine = new;
    let again = async || {
        w.clock.advance(chrono::Duration::minutes(1));
        for _ in 0..10 {
            w.redeliver().await;
        }
        w.engine.run_pipeline().await.unwrap()
    };
    // The event has a second decision, and the model reads that one.
    let text = format!("{CANARY} {TIMEOUT}");
    w.say("slack", "t-1", "payments", &text).await;
    model.set(down_after(&w, &[ONLY_THERE]));
    assert_eq!(again().await.failed, 1);
    // An outage is not the fault of the text, however long it is.
    model.set(DOWN);
    for _ in 0..10 {
        assert_eq!(again().await.failed, 1);
    }
    model.set(down_after(&w, &[ONLY_THERE]));
    assert_eq!(again().await.failed, 1);
    assert_eq!(errors(&w, "error.embed").await, 0);
    let report = again().await;
    assert_eq!((report.failed, report.carded), (0, 1), "{report:?}");
    assert_eq!(refused(&w).await, 1);
    assert_eq!(errors(&w, "error.embed").await, 1);
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
}

/// The model does not read more texts than one pass tries, or each of them
/// takes the server down. All others get their vectors before these come again.
#[tokio::test]
async fn no_text_waits_for_the_tries_of_others() {
    const BAD: &[&str] = &["Text 00", "Text 01"];
    for down in [false, true] {
        let w = world(200).await;
        let model = Model::new();
        let new = process(&w, &model).await;
        new.check_embedder(true).await.unwrap();
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        if down {
            model.set(down_after(&w, BAD));
        } else {
            model.set(
                |texts| match texts.iter().any(|t| BAD.iter().any(|b| t.contains(b))) {
                    true => Err(broken()),
                    false => Ok(()),
                },
            );
        }
        let mut passes = 0;
        while w.store.count_without_vector().await.unwrap() > 20 {
            passes += 1;
            assert!(passes < if down { 45 } else { 5 }, "{passes} passes");
            assert_eq!(minutes(&w, &new, 1).await, 0);
        }
        assert_eq!(refused(&w).await, 0);
        // They come again, and then the events go on.
        model.set(|_| Ok(()));
        assert_eq!(minutes(&w, &new, 1).await, 1);
        assert_eq!(w.store.count_without_vector().await.unwrap(), 0);
        // Nothing is left of them.
        assert!(
            w.store
                .kv_get("yggd", "embedder.trouble")
                .await
                .unwrap()
                .is_none()
        );
    }
}

/// A server can be too busy for the text of a card, but not for one word. That
/// is no reason to give up the texts.
#[tokio::test]
async fn a_busy_server_costs_no_vector() {
    for error in [broken, too_long] {
        let w = world(3).await;
        let model = Model::new();
        let new = process(&w, &model).await;
        new.check_embedder(true).await.unwrap();
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        model.set(move |texts| match texts.iter().any(|t| t.len() > 20) {
            true => Err(error()),
            false => Ok(()),
        });
        assert_eq!(minutes(&w, &new, 40).await, 0);
        assert_eq!(w.store.count_without_vector().await.unwrap(), 3);
        model.set(|_| Ok(()));
        assert_eq!(minutes(&w, &new, 1).await, 1);
        assert_eq!(refused(&w).await, 0);
    }
}

/// The admin takes another model, because the first one cannot read a text. Its
/// tries say nothing about the new one.
#[tokio::test]
async fn each_model_has_its_own_tries() {
    let w = world(3).await;
    let first = Model::new();
    first.set(not("Text 001", broken));
    let one = process(&w, &first).await;
    one.check_embedder(true).await.unwrap();
    minutes(&w, &one, 29).await;
    assert_eq!(w.store.count_without_vector().await.unwrap(), 1);
    one.release_leases().await;

    let second = Model::named("test/second");
    let mut failures = 2;
    second.set(move |texts| {
        if failures > 0 && texts.iter().any(|t| t.contains("Text 001")) {
            failures -= 1;
            return Err(broken());
        }
        Ok(())
    });
    let two = process(&w, &second).await;
    assert!(two.reembed().await.is_err());
    assert_eq!(two.reembed().await.unwrap().made, 1);
    assert_eq!(refused(&w).await, 0);
}

/// Two servers can be behind one address, and one of them is not right. Or a
/// server forgets its model in the middle of the work.
#[tokio::test]
async fn one_wrong_answer_costs_no_vector() {
    let w = world(80).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    let mut calls = 0;
    model.set(move |texts| {
        calls += usize::from(texts[0].contains("Some words"));
        match calls % 2 {
            1 => Err(Error::invalid("the vector has another length")),
            _ => Ok(()),
        }
    });
    let report = new.reembed().await;
    assert_eq!(refused(&w).await, 0, "{report:?}");
    new.release_leases().await;

    let w = world(80).await;
    let new = process(&w, &model).await;
    let mut alone = 0;
    model.set(move |texts| {
        alone += usize::from(texts.len() == 1 && texts[0].contains("Some words"));
        if alone > 10 {
            return Err(Error::invalid("HTTP 400: no model is loaded"));
        }
        not("Text 041", too_long)(texts)
    });
    assert!(new.reembed().await.is_err());
    model.set(not("Text 041", too_long));
    new.reembed().await.unwrap();
    assert_eq!(refused(&w).await, 1);
}

/// Many texts are too long for a slow server, and each costs a minute. The
/// admins hear of it soon, and it ends.
#[tokio::test]
async fn many_slow_texts_do_not_stop_the_work_for_ever() {
    let w = world(80).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    new.check_embedder(true).await.unwrap();
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    let clock = w.clock.clone();
    model.set(move |texts| {
        let slow = |t: &String| ["Text 0", "Text 1", "Text 2"].iter().any(|s| t.contains(s));
        let slow = |t: &String| slow(t) && !t.contains("Text 07");
        if texts.iter().any(slow) {
            clock.advance(chrono::Duration::minutes(1));
            return Err(Error::external("timed out"));
        }
        Ok(())
    });
    let start = w.clock.now();
    let error = new.run_pipeline().await.unwrap_err().to_string();
    for words in [
        "10 of the texts",
        "timed out",
        "max_input_chars",
        "timeout_secs",
    ] {
        assert!(error.contains(words), "{error}");
    }
    let spent = w.clock.now() - start;
    assert!(spent < chrono::Duration::minutes(15), "{spent}");

    let mut events = 0;
    while events == 0 {
        events = minutes(&w, &new, 1).await;
        let spent = w.clock.now() - start;
        assert!(spent < chrono::Duration::days(3), "{spent}");
    }
    assert_eq!(refused(&w).await, 70);
}

/// The admins see how many texts the model did not read. After a repair, the
/// job tries them again.
#[tokio::test]
async fn the_job_tries_refused_texts_again() {
    let w = world(3).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    model.set(not("Text 001", too_long));
    for refused in [1, 1] {
        let report = new.reembed().await.unwrap();
        assert_eq!((report.refused, report.left), (refused, 0));
        let health = new.health(&World::admin()).await.unwrap();
        let warnings = health.warnings.join("\n");
        assert!(warnings.contains("in the database: 1."), "{warnings}");
    }
    model.set(|_| Ok(()));
    let report = new.reembed().await.unwrap();
    assert_eq!((report.made, report.refused, report.left), (1, 0, 0));
    let health = new.health(&World::admin()).await.unwrap();
    let warnings = health.warnings.join("\n");
    assert!(!warnings.contains("does not read"), "{warnings}");
}

/// It shares words with `TIMEOUT` and is about something else.
const SIGN: &str = "We decided to print the timeout of the parking lot on a big unrelated-topic sign at the gate because guests asked for it.";

/// A word of `TIMEOUT` that is not in `SIGN`.
const ONLY_THERE: &str = "slow calls blocked the queue";

/// The model does not read the text of a merged card. What comes later is still
/// compared with it.
#[tokio::test]
async fn a_refused_text_does_not_stop_later_events() {
    for error in [too_long, broken] {
        let mut w = World::with(Setup {
            semantic: true,
            ..Setup::default()
        })
        .await;
        w.engine.check_embedder(false).await.unwrap();
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        w.settle().await;
        let model = Model::new();
        let new = process(&w, &model).await;
        new.check_embedder(true).await.unwrap();
        w.engine.release_leases().await;
        w.engine = new;
        model.set(not(ONLY_THERE, error));
        minutes(&w, &w.engine, 31).await;
        w.say("slack", "t-2", "support", SIGN).await;
        let report = w.engine.run_pipeline().await.unwrap();
        assert_eq!((report.failed, report.carded), (0, 1), "{report:?}");
        w.settle().await;
        assert_eq!(w.store.card_count().await.unwrap(), 2);
    }
}

/// The same for a pull request that is open when the model changes.
#[tokio::test]
async fn a_refused_text_does_not_stop_the_merge_bot() {
    let mut w = World::with(Setup {
        semantic: true,
        ..Setup::default()
    })
    .await;
    w.engine.check_embedder(false).await.unwrap();
    for (id, team, text) in [("t-1", "payments", TIMEOUT), ("t-2", "support", SIGN)] {
        w.say("slack", id, team, text).await;
        w.engine.run_pipeline().await.unwrap();
    }
    let model = Model::new();
    let new = process(&w, &model).await;
    new.check_embedder(true).await.unwrap();
    w.engine.release_leases().await;
    w.engine = new;
    model.set(not(ONLY_THERE, too_long));
    w.settle().await;
    assert_eq!(w.store.card_count().await.unwrap(), 2);
    assert_eq!(errors(&w, "error.review").await, 0);
}

/// A decision does not wait for a person only because its text is too long for
/// the search by meaning.
#[tokio::test]
async fn a_new_text_that_the_model_does_not_read_becomes_a_card() {
    for error in [too_long, broken] {
        let w = world(0).await;
        let model = Model::new();
        let new = process(&w, &model).await;
        new.check_embedder(true).await.unwrap();
        w.say("slack", "t-1", "payments", TIMEOUT).await;
        // It is the server, not the text.
        model.set(DOWN);
        assert_eq!(new.run_pipeline().await.unwrap().failed, 1);
        assert_eq!(errors(&w, "error.embed").await, 0);
        model.set(not(ONLY_THERE, error));
        w.redeliver().await;
        let report = new.run_pipeline().await.unwrap();
        assert_eq!((report.carded, report.held), (1, 0), "{report:?}");
        assert_eq!(refused(&w).await, 1);
        assert_eq!(errors(&w, "error.embed").await, 1);
    }
}

/// `yggd dev` starts with a new model in its config. A wrong address or key
/// must not cost the old vectors.
#[tokio::test]
async fn a_start_asks_the_new_model_first() {
    let w = world(3).await;
    let model = Model::new();
    let new = process(&w, &model).await;
    model.set(DOWN);
    let error = new.check_embedder(true).await.unwrap_err();
    assert!(error.to_string().contains("away"), "{error}");
    assert_eq!(w.store.count_without_vector().await.unwrap(), 0);
    w.engine.check_embedder(false).await.unwrap();
    model.set(|_| Ok(()));
    new.check_embedder(true).await.unwrap();
    assert_eq!(w.store.count_without_vector().await.unwrap(), 3);
}

/// Somebody forgot to stop a process. The vectors of the new model would give
/// it wrong cards, or an error when they have another length.
#[tokio::test]
async fn a_process_with_the_old_model_searches_by_words() {
    let w = world(0).await;
    w.say("slack", "t-1", "payments", TIMEOUT).await;
    w.settle().await;
    let new = process(&w, &Model::new()).await;
    new.reembed().await.unwrap();
    let (who, options) = (reader(), FindOptions::default());
    let old = &w.engine;
    for (engine, away) in [(old, true), (&new, false)] {
        let find = engine.find(&who, "payment API timeout", &options);
        let search = engine.search(&who, "payment API timeout", &options);
        for found in [find.await.unwrap(), search.await.unwrap()] {
            assert_eq!(found.results.len(), 1);
            let meaning = found.unavailable.contains(&"search by meaning".to_string());
            assert_eq!(meaning, away, "{:?}", found.unavailable);
        }
    }
}
