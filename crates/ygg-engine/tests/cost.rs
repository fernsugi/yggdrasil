//! The cost view: calls, tokens and money for each day and model, also with
//! several processes and restarts.

mod common;

use async_trait::async_trait;
use chrono::Duration;
use common::{World, reader};
use std::sync::{Arc, Mutex};
use ygg_core::Result;
use ygg_core::ports::{Answer, Decider, Question, Store, Usage};
use ygg_engine::{Cost, Engine, KEEP_DAYS, Models, Price, Prices};
use ygg_models::BaselineDecider;

/// A decision model with counters that a test can move.
struct Counted {
    id: &'static str,
    usage: Mutex<Usage>,
}

impl Counted {
    fn new(id: &'static str) -> Arc<Self> {
        Arc::new(Self {
            id,
            usage: Mutex::default(),
        })
    }

    fn call(&self, input: u64, cached: u64, output: u64) {
        let mut u = self.usage.lock().unwrap();
        u.calls += 1;
        u.input_tokens += input;
        u.cached_tokens += cached;
        u.output_tokens += output;
    }
}

#[async_trait]
impl Decider for Counted {
    fn id(&self) -> String {
        self.id.into()
    }
    async fn decide(&self, state: &str, questions: &[Question]) -> Result<Vec<Answer>> {
        BaselineDecider.decide(state, questions).await
    }
    fn usage(&self) -> Usage {
        *self.usage.lock().unwrap()
    }
}

/// One more process on the store of the world, with its own counters.
fn process(w: &World) -> (Engine, Arc<Counted>, Arc<Counted>) {
    let decider = Counted::new("http-decide/example-decider");
    let confidential = Counted::new("openai-compatible/org/example-filter");
    let models = Models {
        decider: decider.clone(),
        confidential: confidential.clone(),
        ..w.engine.models.clone()
    };
    let mut engine = Engine::new(
        w.store.clone(),
        w.queue.clone(),
        w.forge.clone(),
        models,
        w.notices.clone(),
        w.clock.clone(),
    );
    let price = |input, cached_input, output| Price {
        input,
        cached_input,
        output,
    };
    engine.prices = Prices {
        currency: "EUR".into(),
        per_million: [
            ("example-decider".to_string(), price(2.0, Some(0.5), 10.0)),
            ("org/example-filter".to_string(), price(1.0, None, 0.0)),
        ]
        .into(),
    };
    (engine, decider, confidential)
}

async fn cost(e: &Engine, days: u32) -> Cost {
    e.cost(&World::admin(), days).await.unwrap()
}

async fn rows(w: &World) -> Vec<String> {
    let rows = w.store.kv_list("cost").await.unwrap();
    rows.into_iter().map(|(key, _)| key).collect()
}

#[tokio::test]
async fn tokens_become_money_for_each_model_and_day() {
    let w = World::new().await;
    let (e, decider, filter) = process(&w);
    let empty = cost(&e, 30).await;
    assert_eq!((empty.total, empty.models.len()), (Some(0.0), 0));
    assert!(rows(&w).await.is_empty(), "nothing was used");

    // 600,000 fresh and 400,000 cached input tokens, 100,000 output tokens.
    decider.call(1_000_000, 400_000, 100_000);
    filter.call(500_000, 100_000, 7);
    let first = cost(&e, 30).await;
    let of = |c: &Cost, slot: &str| c.models.iter().find(|m| m.slot == slot).unwrap().clone();
    assert_eq!(of(&first, "decider").cost, Some(1.2 + 0.2 + 1.0));
    assert_eq!(
        of(&first, "confidential").cost,
        Some(0.5),
        "cached tokens at the full price"
    );
    assert_eq!(first.total, Some(2.9));
    assert_eq!(first.currency.as_deref(), Some("EUR"));
    assert_eq!(first.notes, Vec::<String>::new());

    // The next day counts from zero.
    w.clock.advance(Duration::days(1));
    decider.call(1_000_000, 0, 0);
    let second = cost(&e, 30).await;
    let days: Vec<_> = second
        .days
        .iter()
        .map(|d| (d.day.to_string(), d.cost, d.usage.calls))
        .collect();
    assert_eq!(
        days,
        [
            ("2026-12-11".to_string(), Some(2.0), 1),
            ("2026-12-10".to_string(), Some(2.9), 2),
        ]
    );
    assert_eq!(second.total, Some(4.9));
    assert_eq!(of(&second, "decider").usage.calls, 2);
    let today = cost(&e, 1).await;
    assert_eq!((today.total, today.days.len()), (Some(2.0), 1));
    assert_eq!(today.from, today.to);
}

#[tokio::test]
async fn every_process_and_every_restart_counts_once() {
    let w = World::new().await;
    let (a, model_a, _) = process(&w);
    let (b, model_b, _) = process(&w);
    model_a.call(100, 0, 1);
    model_b.call(200, 0, 2);
    a.record_usage().await.unwrap();
    // The same numbers again change nothing.
    for _ in 0..3 {
        a.record_usage().await.unwrap();
        b.record_usage().await.unwrap();
    }
    model_a.call(1000, 0, 10);
    // `a` stops. Its last numbers are in the store. A new process goes on.
    a.record_usage().await.unwrap();
    drop(a);
    let (c, model_c, _) = process(&w);
    model_c.call(5, 0, 0);
    let seen = cost(&c, 7).await;
    assert_eq!(seen.models.len(), 1);
    assert_eq!(
        (
            seen.models[0].usage.calls,
            seen.models[0].usage.input_tokens
        ),
        (4, 1305)
    );
    // What `b` has not written yet is not there. The next answer of `b` has it.
    model_b.call(10_000, 0, 0);
    assert_eq!(cost(&c, 7).await.models[0].usage.input_tokens, 1305);
    assert_eq!(cost(&b, 7).await.models[0].usage.input_tokens, 11_305);
    assert_eq!(rows(&w).await.len(), 3);
}

#[tokio::test]
async fn old_days_become_one_row_and_very_old_days_go() {
    let w = World::new().await;
    let (a, model_a, _) = process(&w);
    let (b, model_b, _) = process(&w);
    model_a.call(100, 0, 1);
    model_b.call(200, 0, 2);
    a.record_usage().await.unwrap();
    b.record_usage().await.unwrap();
    // The day after: a process with a clock that is behind can still write.
    w.clock.advance(Duration::days(1));
    let (c, ..) = process(&w);
    c.record_usage().await.unwrap();
    assert_eq!(rows(&w).await.len(), 2);
    w.clock.advance(Duration::days(1));
    let (d, model_d, _) = process(&w);
    model_d.call(1, 0, 0);
    let before = cost(&d, 30).await;
    assert_eq!(
        rows(&w)
            .await
            .iter()
            .filter(|r| r.ends_with("/all"))
            .count(),
        1
    );
    assert_eq!(rows(&w).await.len(), 2, "one of the old day, one of today");
    assert_eq!(before.models[0].usage.input_tokens, 301);

    // A stop in the middle of the join leaves rows that are already in the sum.
    let all = "2026-12-10/all";
    let mut whole = w.store.kv_get("cost", all).await.unwrap().unwrap();
    let single = serde_json::json!({ "used": whole["used"] });
    whole["joins"] = serde_json::json!(["ygg-stopped"]);
    w.store.kv_put("cost", all, whole).await.unwrap();
    w.store
        .kv_put("cost", "2026-12-10/ygg-stopped", single)
        .await
        .unwrap();
    assert_eq!(cost(&d, 30).await.models[0].usage.input_tokens, 301);
    w.clock.advance(Duration::days(1));
    assert_eq!(cost(&d, 30).await.models[0].usage.input_tokens, 301);
    assert_eq!(rows(&w).await.len(), 2, "the next join ends the work");

    w.clock.advance(Duration::days(i64::from(KEEP_DAYS)));
    cost(&d, KEEP_DAYS).await;
    assert_eq!(rows(&w).await, Vec::<String>::new());
}

#[tokio::test]
async fn the_notes_say_what_the_numbers_leave_out() {
    let w = World::new().await;
    let (mut e, decider, filter) = process(&w);
    decider.call(1_000_000, 0, 0);
    filter.call(1_000_000, 0, 0);
    e.prices.per_million.remove("org/example-filter");
    let some = cost(&e, 30).await;
    assert_eq!(some.total, Some(2.0));
    assert_eq!(some.days[0].cost, Some(2.0));
    assert!(
        some.notes[0].contains("openai-compatible/org/example-filter"),
        "{:?}",
        some.notes
    );
    // The full id is a good name too.
    let price = Price {
        input: 3.0,
        ..Default::default()
    };
    e.prices
        .per_million
        .insert("openai-compatible/org/example-filter".into(), price);
    assert_eq!(cost(&e, 30).await.total, Some(5.0));

    e.prices = Prices::default();
    let none = cost(&e, 30).await;
    assert_eq!(
        (none.total, none.currency, none.days[0].cost),
        (None, None, None)
    );
    assert_eq!(none.models[0].usage.calls, 1);
    assert!(none.notes[0].contains("models.prices"));
    for days in [0, KEEP_DAYS + 1] {
        assert!(e.cost(&World::admin(), days).await.is_err());
    }
    assert!(e.cost(&reader(), 30).await.is_err(), "only for admins");
}

#[test]
fn prices_are_checked() {
    let good: Prices = serde_json::from_value(serde_json::json!({
        "currency": "EUR",
        "per_million": { "example-writer": { "input": 4, "cached_input": 0.4, "output": 20 } }
    }))
    .unwrap();
    good.check().unwrap();
    let with = |change: &dyn Fn(&mut Prices)| {
        let mut p = good.clone();
        change(&mut p);
        p.check()
    };
    assert!(with(&|p| p.currency = "".into()).is_err());
    assert!(with(&|p| p.currency = "a long text".into()).is_err());
    let set = |p: &mut Prices, price: Price| p.per_million.insert("x".into(), price);
    for input in [-1.0, f64::NAN, f64::INFINITY] {
        assert!(
            with(&|p| {
                set(
                    p,
                    Price {
                        input,
                        ..Default::default()
                    },
                );
            })
            .is_err()
        );
        assert!(
            with(&|p| {
                set(
                    p,
                    Price {
                        output: input,
                        ..Default::default()
                    },
                );
            })
            .is_err()
        );
    }
}
