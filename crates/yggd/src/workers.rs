//! The scheduler: background tasks that call the engine's passes.
//!
//! Each worker waits, runs one pass, logs an error if there is one, and
//! waits again. An error never stops a worker. At shutdown a worker ends
//! its wait at once, but it always finishes a pass that has started.

use crate::config::WorkersConfig;
use crate::slots::Slots;
use chrono::{DateTime, Utc};
use serde_json::json;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use ygg_core::Result;
use ygg_core::policy::Settings;
use ygg_engine::Engine;

/// Key-value namespace in the store for the scheduler's own state.
pub const KV_NS: &str = "yggd.workers";

/// How long a worker waits when it has nothing to do right now, before it
/// looks again (for example, when the pipeline window is turned off).
const RECHECK: Duration = Duration::from_secs(60);

/// The pipeline interval for the current policy. `None` means the
/// pipeline does not run now.
///
/// `workers.pipeline_seconds` wins over the policy. Without it, the policy
/// value `settings.batch.window_minutes` gives the interval; a window of 0
/// means "process at once", which is every `idle_seconds`.
pub fn pipeline_interval(cfg: &WorkersConfig, settings: &Settings) -> Option<Duration> {
    let seconds = match cfg.pipeline_seconds {
        Some(s) => s,
        None if settings.batch.window_minutes > 0 => u64::from(settings.batch.window_minutes) * 60,
        None => cfg.idle_seconds,
    };
    (seconds > 0).then(|| Duration::from_secs(seconds))
}

/// True when a pipeline pass took a full batch, so more events may wait:
/// then the next pass runs at once.
pub fn took_full_batch(events: usize, settings: &Settings) -> bool {
    events > 0 && events >= settings.batch.max_events
}

/// True when a due-based job should run: it never ran, or its interval has
/// passed since its last start.
pub fn is_due(last: Option<DateTime<Utc>>, interval: Duration, now: DateTime<Utc>) -> bool {
    match last {
        None => true,
        Some(last) => match chrono::Duration::from_std(interval) {
            Ok(i) => last + i <= now,
            Err(_) => false,
        },
    }
}

/// How long to wait before a due-based job is due. Zero when it is due.
/// The wait is at most `cap`, so that a moved clock is noticed.
pub fn until_due(
    last: Option<DateTime<Utc>>,
    interval: Duration,
    now: DateTime<Utc>,
    cap: Duration,
) -> Duration {
    if is_due(last, interval, now) {
        return Duration::ZERO;
    }
    let last = last.expect("not due means it ran before");
    let due = last + chrono::Duration::from_std(interval).unwrap_or(chrono::Duration::MAX);
    (due - now).to_std().unwrap_or(Duration::ZERO).min(cap)
}

/// The last start of a due-based job, from the store.
pub async fn last_start(engine: &Engine, job: &str) -> Option<DateTime<Utc>> {
    let v = engine.store.kv_get(KV_NS, job).await.ok().flatten()?;
    serde_json::from_value(v.get("started")?.clone()).ok()
}

/// Record the start of a due-based job in the store, so that a restart does
/// not run it again too early.
pub async fn record_start(engine: &Engine, job: &str) {
    let now = engine.now();
    if let Err(e) = engine
        .store
        .kv_put(KV_NS, job, json!({ "started": now }))
        .await
    {
        tracing::warn!(job, error = %e, "cannot record the start of a job");
    }
}

/// Wait for `d`, or less when `cancel` fires. True when cancelled.
async fn wait(cancel: &CancellationToken, d: Duration) -> bool {
    tokio::select! {
        _ = cancel.cancelled() => true,
        _ = tokio::time::sleep(d) => false,
    }
}

fn log_result<T: std::fmt::Debug>(worker: &str, result: Result<T>) -> Option<T> {
    match result {
        Ok(report) => {
            tracing::debug!(worker, ?report, "pass done");
            Some(report)
        }
        Err(e) => {
            tracing::error!(worker, error = %e, "pass failed; the worker goes on");
            None
        }
    }
}

/// Start the workers. They stop when `cancel` fires; wait for the returned
/// set to let them finish their current pass.
pub fn spawn(slots: &Slots, cfg: &WorkersConfig, cancel: &CancellationToken) -> JoinSet<()> {
    let mut set = JoinSet::new();
    if !cfg.enabled {
        tracing::info!("workers are turned off: gateway only");
        return set;
    }
    let engine = slots.engine.clone();
    if cfg.pipeline_seconds != Some(0) {
        set.spawn(pipeline(engine.clone(), cfg.clone(), cancel.clone()));
    }
    if cfg.review_seconds > 0 {
        let every = Duration::from_secs(cfg.review_seconds);
        let e = engine.clone();
        set.spawn(every_interval("review", every, cancel.clone(), move || {
            let e = e.clone();
            async move { log_result("review", e.run_review().await).map(|_| ()) }
        }));
    }
    if cfg.upkeep_seconds > 0 {
        let e = engine.clone();
        set.spawn(due_based(
            engine.clone(),
            "upkeep",
            Duration::from_secs(cfg.upkeep_seconds),
            cancel.clone(),
            move || {
                let e = e.clone();
                async move { log_result("upkeep", e.run_upkeep().await).map(|_| ()) }
            },
        ));
    }
    if cfg.redteam_seconds > 0 {
        let e = engine.clone();
        set.spawn(due_based(
            engine.clone(),
            "redteam",
            Duration::from_secs(cfg.redteam_seconds),
            cancel.clone(),
            move || {
                let e = e.clone();
                async move {
                    let report = log_result("redteam", e.run_redteam().await)?;
                    if !report.missed.is_empty() || !report.false_alarms.is_empty() {
                        tracing::warn!(
                            missed = report.missed.len(),
                            false_alarms = report.false_alarms.len(),
                            "the red team found gaps in the filters"
                        );
                    }
                    Some(())
                }
            },
        ));
    }
    if cfg.flush_seconds > 0
        && let Some(memory) = slots.memory.clone()
    {
        let every = Duration::from_secs(cfg.flush_seconds);
        set.spawn(every_interval("flush", every, cancel.clone(), move || {
            let memory = memory.clone();
            async move {
                let result = tokio::task::spawn_blocking(move || memory.flush())
                    .await
                    .unwrap_or_else(|e| Err(ygg_core::Error::internal(e)));
                log_result("flush", result)
            }
        }));
    }
    set
}

async fn pipeline(engine: Arc<Engine>, cfg: WorkersConfig, cancel: CancellationToken) {
    let mut again_now = false;
    loop {
        // Read the policy on every cycle: a merge can change it.
        let settings = engine.loaded().policy.settings.clone();
        if !again_now {
            let Some(every) = pipeline_interval(&cfg, &settings) else {
                if wait(&cancel, RECHECK).await {
                    return;
                }
                continue;
            };
            if wait(&cancel, every).await {
                return;
            }
        } else if cancel.is_cancelled() {
            return;
        }
        let report = log_result("pipeline", engine.run_pipeline().await);
        again_now = report.is_some_and(|r| took_full_batch(r.events, &settings));
    }
}

async fn every_interval<F, Fut>(
    name: &'static str,
    every: Duration,
    cancel: CancellationToken,
    pass: F,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = Option<()>>,
{
    loop {
        if wait(&cancel, every).await {
            tracing::debug!(worker = name, "stopped");
            return;
        }
        pass().await;
    }
}

async fn due_based<F, Fut>(
    engine: Arc<Engine>,
    job: &'static str,
    interval: Duration,
    cancel: CancellationToken,
    pass: F,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = Option<()>>,
{
    loop {
        let last = last_start(&engine, job).await;
        let d = until_due(last, interval, engine.now(), RECHECK);
        if d.is_zero() {
            if cancel.is_cancelled() {
                return;
            }
            record_start(&engine, job).await;
            pass().await;
            continue;
        }
        if wait(&cancel, d).await {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ygg_core::ports::{Clock, ManualClock};

    fn settings(window: u32, max: usize) -> Settings {
        let mut s = Settings::default();
        s.batch.window_minutes = window;
        s.batch.max_events = max;
        s
    }

    #[test]
    fn the_pipeline_follows_the_policy_window_unless_overridden() {
        let cfg = WorkersConfig::default();
        assert_eq!(
            pipeline_interval(&cfg, &settings(60, 200)),
            Some(Duration::from_secs(3600))
        );
        // A window of 0 means "at once": every idle_seconds.
        assert_eq!(
            pipeline_interval(&cfg, &settings(0, 200)),
            Some(Duration::from_secs(5))
        );
        let idle_off = WorkersConfig {
            idle_seconds: 0,
            ..Default::default()
        };
        assert_eq!(pipeline_interval(&idle_off, &settings(0, 200)), None);
        // The config wins over the policy.
        let fixed = WorkersConfig {
            pipeline_seconds: Some(2),
            ..Default::default()
        };
        assert_eq!(
            pipeline_interval(&fixed, &settings(60, 200)),
            Some(Duration::from_secs(2))
        );
        let off = WorkersConfig {
            pipeline_seconds: Some(0),
            ..Default::default()
        };
        assert_eq!(pipeline_interval(&off, &settings(60, 200)), None);
    }

    #[test]
    fn a_full_batch_runs_again_at_once() {
        assert!(took_full_batch(200, &settings(60, 200)));
        assert!(!took_full_batch(199, &settings(60, 200)));
        assert!(!took_full_batch(0, &settings(60, 200)));
    }

    #[test]
    fn due_based_jobs_count_from_their_last_start() {
        let clock = ManualClock::new(
            DateTime::parse_from_rfc3339("2026-12-10T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        let hour = Duration::from_secs(3600);
        let cap = Duration::from_secs(60);
        // Never ran: due now.
        assert!(is_due(None, hour, clock.now()));
        assert_eq!(until_due(None, hour, clock.now(), cap), Duration::ZERO);
        let last = clock.now();
        assert!(!is_due(Some(last), hour, clock.now()));
        assert_eq!(until_due(Some(last), hour, clock.now(), cap), cap);
        clock.advance(chrono::Duration::minutes(59) + chrono::Duration::seconds(30));
        assert!(!is_due(Some(last), hour, clock.now()));
        assert_eq!(
            until_due(Some(last), hour, clock.now(), cap),
            Duration::from_secs(30)
        );
        clock.advance(chrono::Duration::seconds(30));
        assert!(
            is_due(Some(last), hour, clock.now()),
            "exactly at the interval"
        );
        clock.advance(chrono::Duration::days(3));
        assert!(is_due(Some(last), hour, clock.now()), "a long stop");
        // A last start in the future (a clock moved back) waits, capped.
        assert_eq!(
            until_due(
                Some(clock.now() + chrono::Duration::days(1)),
                hour,
                clock.now(),
                cap
            ),
            cap
        );
    }

    #[tokio::test]
    async fn the_last_start_survives_in_the_store() {
        use ygg_core::ports::LogNotifier;
        let clock = Arc::new(ManualClock::new(
            DateTime::parse_from_rfc3339("2026-12-10T08:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        ));
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::Config::dev(dir.path(), "127.0.0.1:0", "dev");
        let engine = Engine::new(
            Arc::new(ygg_store::MemoryStore::new(clock.clone())),
            Arc::new(ygg_queue::EmbeddedQueue::in_memory()),
            Arc::new(ygg_forge::LocalForge::open(dir.path()).unwrap()),
            crate::slots::models(&cfg),
            Arc::new(LogNotifier),
            clock.clone(),
        );
        assert_eq!(last_start(&engine, "upkeep").await, None);
        record_start(&engine, "upkeep").await;
        assert_eq!(last_start(&engine, "upkeep").await, Some(clock.now()));
        assert_eq!(last_start(&engine, "redteam").await, None);
    }
}
