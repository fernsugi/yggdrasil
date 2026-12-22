//! A real engine for the tests: memory store, embedded queue, local forge
//! and baseline models.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ygg_core::event::Event;
use ygg_core::ports::{LogNotifier, ManualClock, Queue, Store, Writer};
use ygg_engine::{Engine, Models, Reviewer};
use ygg_forge::LocalForge;
use ygg_models::{BaselineDecider, BaselineWriter, HashEmbedder};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

use super::flaky::{Faults, FlakyQueue, FlakyStore};

/// An engine without a tree repository, and its slots. `store` and `queue`
/// always work. The engine reaches them through `faults`.
pub struct Slots {
    pub engine: Arc<Engine>,
    pub store: Arc<MemoryStore>,
    pub queue: Arc<EmbeddedQueue>,
    pub clock: Arc<ManualClock>,
    pub faults: Faults,
}

/// Make an engine.
pub fn engine(dir: &Path) -> Slots {
    let clock = clock();
    let store = Arc::new(MemoryStore::new(clock.clone()));
    let queue = Arc::new(EmbeddedQueue::in_memory());
    let faults = Faults::default();
    let flaky_store = FlakyStore {
        inner: store.clone(),
        faults: faults.clone(),
    };
    let flaky_queue = FlakyQueue {
        inner: queue.clone(),
        faults: faults.clone(),
    };
    Slots {
        engine: engine_with(
            dir,
            Arc::new(flaky_store),
            Arc::new(flaky_queue),
            clock.clone(),
        ),
        store,
        queue,
        clock,
        faults,
    }
}

/// A clock that stands still at the same time in every test.
pub fn clock() -> Arc<ManualClock> {
    let start: DateTime<Utc> = "2026-12-10T09:00:00Z".parse().unwrap();
    Arc::new(ManualClock::new(start))
}

/// An engine with this store and queue. The rest is local.
pub fn engine_with(
    dir: &Path,
    store: Arc<dyn Store>,
    queue: Arc<dyn Queue>,
    clock: Arc<ManualClock>,
) -> Arc<Engine> {
    let reviewers: BTreeMap<String, Reviewer> = ["main", "judge", "judge-2"]
        .into_iter()
        .map(|n| {
            let writer = Arc::new(BaselineWriter) as Arc<dyn Writer>;
            let reviewer = Reviewer {
                name: n.into(),
                vendor: "baseline".into(),
                writer,
            };
            (n.to_string(), reviewer)
        })
        .collect();
    let models = Models {
        decider: Arc::new(BaselineDecider),
        confidential: Arc::new(BaselineDecider),
        writer: Arc::new(BaselineWriter),
        embedder: Arc::new(HashEmbedder),
        reviewers,
        auditor: None,
    };
    Arc::new(Engine::new(
        store,
        queue,
        Arc::new(LocalForge::open(dir.join("forge")).unwrap()),
        models,
        Arc::new(LogNotifier),
        clock,
    ))
}

/// Take everything from the queue.
pub async fn take(queue: &EmbeddedQueue) -> Vec<Event> {
    let mut out = Vec::new();
    for d in queue.pull(1000, Duration::ZERO).await.unwrap() {
        out.push(serde_json::from_slice(&d.payload).unwrap());
        queue.ack(&d).await.unwrap();
    }
    out
}
