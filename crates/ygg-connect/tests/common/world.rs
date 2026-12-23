//! A real engine for the tests: memory store, embedded queue, local forge
//! and baseline models.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use ygg_core::event::Event;
use ygg_core::ports::{LogNotifier, ManualClock, Notice, Notifier, Queue, Store, Writer};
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
    pub notices: Arc<Notices>,
}

/// Keeps the notices.
#[derive(Default)]
pub struct Notices(Mutex<Vec<Notice>>);

#[async_trait::async_trait]
impl Notifier for Notices {
    async fn notify(&self, notice: Notice) {
        self.0.lock().unwrap().push(notice);
    }
}

impl Notices {
    /// The new notices for the admins, as `kind: title`.
    pub fn take(&self) -> Vec<String> {
        let notices = std::mem::take(&mut *self.0.lock().unwrap());
        assert!(notices.iter().all(|n| n.to == "admin"));
        let text = |n: &Notice| format!("{}: {}", n.kind, n.title);
        notices.iter().map(text).collect()
    }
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
    let notices = Arc::new(Notices::default());
    Slots {
        engine: engine_from(
            dir,
            Arc::new(flaky_store),
            Arc::new(flaky_queue),
            clock.clone(),
            notices.clone(),
        ),
        store,
        queue,
        clock,
        faults,
        notices,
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
    engine_from(dir, store, queue, clock, Arc::new(LogNotifier))
}

fn engine_from(
    dir: &Path,
    store: Arc<dyn Store>,
    queue: Arc<dyn Queue>,
    clock: Arc<ManualClock>,
    notifier: Arc<dyn Notifier>,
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
        notifier,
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
