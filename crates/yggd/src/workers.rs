//! The scheduler: background tasks that call the engine's passes.
//!
//! Each worker waits, runs one pass, logs an error if there is one, and
//! waits again. An error never stops a worker, and a panic in a pass ends
//! only that pass. When a worker keeps failing, the admins get a notice. At
//! shutdown a worker ends its wait at once, but it always finishes a pass that
//! has started.

use crate::config::WorkersConfig;
use crate::slots::Slots;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::FutureExt;
use futures::future::BoxFuture;
use serde_json::json;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use ygg_core::Result;
use ygg_core::policy::Settings;
use ygg_core::ports::{Clock, Notice, Notifier};
use ygg_engine::Engine;

/// Key-value namespace in the store for the scheduler's own state.
pub const KV_NS: &str = "yggd.workers";

/// The longest wait of a worker that follows the clock or the policy. After
/// it the worker looks again, so that a changed policy or a moved clock is
/// noticed within this time.
const RECHECK: Duration = Duration::from_secs(60);

/// How often a process without a merge bot interval looks for a merge.
const REFRESH: Duration = Duration::from_secs(30);

/// How often a process writes down what its models used.
const USAGE: Duration = Duration::from_secs(60);

/// The longest wait after a failed run of a job with a long interval.
const RETRY: Duration = Duration::from_secs(15 * 60);

/// How long a worker can fail before the admins hear about it. Shorter
/// trouble, such as a restart of the database, ends by itself.
const TELL_AFTER: Duration = Duration::from_secs(5 * 60);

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

/// How often a process without the merge bot looks for a merge of another
/// process. `None` when it runs the merge bot, which does the same.
pub fn refresh_interval(cfg: &WorkersConfig) -> Option<Duration> {
    match cfg.review_seconds {
        0 => Some(REFRESH),
        s if !cfg.enabled => Some(Duration::from_secs(s)),
        _ => None,
    }
}

/// True when a pipeline pass took a full batch, so more events may wait:
/// then the next pass runs at once.
pub fn took_full_batch(events: usize, settings: &Settings) -> bool {
    events > 0 && events >= settings.batch.max_events
}

/// How long to wait before a job is due: it never ran, or its interval has
/// passed since `last`. Zero when it is due. The wait is at most `cap`.
///
/// A `last` that lies more than one interval in the future comes from a
/// clock that was wrong. It does not count: the job is due.
pub fn until_due(
    last: Option<DateTime<Utc>>,
    interval: Duration,
    now: DateTime<Utc>,
    cap: Duration,
) -> Duration {
    let Some(last) = last else {
        return Duration::ZERO;
    };
    // An interval that is too long for the calendar never ends.
    let Ok(interval) = chrono::Duration::from_std(interval) else {
        return cap;
    };
    let Some(due) = last.checked_add_signed(interval) else {
        return cap;
    };
    if due <= now || last - now > interval {
        return Duration::ZERO;
    }
    (due - now).to_std().unwrap_or(Duration::ZERO).min(cap)
}

/// The last start of a job, from the time in the store and the time that
/// this process remembers. The store can know a later one (`yggd job`, or
/// another process). A time in the future does not count.
fn latest_start(
    stored: Option<DateTime<Utc>>,
    here: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    match (stored, here) {
        (Some(s), Some(h)) if s > h && s <= now => Some(s),
        (_, Some(h)) => Some(h),
        (s, None) => s,
    }
}

/// Where the start times of the jobs are kept, so that a restart does not
/// reset them.
#[async_trait]
trait Starts: Send + Sync {
    async fn last(&self, job: &str) -> Result<Option<DateTime<Utc>>>;
    async fn record(&self, job: &str, at: DateTime<Utc>) -> Result<()>;
    /// True when this process may start a job that is due. When several
    /// processes see it at the same moment, only one of them may. The others
    /// look at the start time again after [`RECHECK`].
    async fn claim(&self, job: &str) -> Result<bool>;
}

#[async_trait]
impl Starts for Engine {
    async fn last(&self, job: &str) -> Result<Option<DateTime<Utc>>> {
        last_start(self, job).await
    }

    async fn record(&self, job: &str, at: DateTime<Utc>) -> Result<()> {
        self.store
            .kv_put(KV_NS, job, json!({ "started": at }))
            .await
    }

    async fn claim(&self, job: &str) -> Result<bool> {
        // Shorter than RECHECK: the process that takes the job writes its start
        // time at once, so the others need this only for a moment.
        self.store
            .try_lease(&format!("{KV_NS}.{job}"), &self.instance, RECHECK / 2)
            .await
    }
}

/// The last start of a job, from the store. `None` when it never ran.
pub async fn last_start(engine: &Engine, job: &str) -> Result<Option<DateTime<Utc>>> {
    let v = engine.store.kv_get(KV_NS, job).await?;
    Ok(v.and_then(|v| serde_json::from_value(v.get("started")?.clone()).ok()))
}

/// Forget when the pipeline last ran, so that it does not wait for its window.
pub async fn pipeline_at_once(engine: &Engine) -> Result<()> {
    engine.store.kv_delete(KV_NS, "pipeline").await
}

/// Record the start of a job in the store, so that a restart does not run it
/// again too early.
pub async fn record_start(engine: &Engine, job: &str) {
    record(engine, job, engine.now()).await;
}

async fn record(starts: &dyn Starts, job: &str, at: DateTime<Utc>) {
    if let Err(e) = starts.record(job, at).await {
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

/// Knows which workers fail. Tells the admins when one keeps failing, and when
/// it works again.
struct Watch {
    notifier: Arc<dyn Notifier>,
    clock: Arc<dyn Clock>,
    /// The name of this process.
    process: String,
    failing: Mutex<BTreeMap<&'static str, Failing>>,
}

/// A worker whose last pass failed.
struct Failing {
    since: DateTime<Utc>,
    told: bool,
}

impl Watch {
    fn new(engine: &Engine) -> Arc<Self> {
        Arc::new(Self {
            notifier: engine.notifier.clone(),
            clock: engine.clock.clone(),
            process: engine.instance.clone(),
            failing: Mutex::default(),
        })
    }

    /// Run one pass and log how it ended. The pass runs in its own task, so
    /// that a panic in it does not end the worker. When the worker is aborted
    /// (the hard limit at shutdown), its pass is aborted too.
    async fn run<T, Fut>(&self, worker: &'static str, pass: Fut) -> Option<T>
    where
        T: std::fmt::Debug + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let error = match AbortOnDropHandle::new(tokio::spawn(pass)).await {
            Ok(Ok(report)) => {
                tracing::debug!(worker, ?report, "pass done");
                self.worked(worker).await;
                return Some(report);
            }
            Ok(Err(e)) => {
                tracing::error!(worker, error = %e, "pass failed; the worker goes on");
                e.to_string()
            }
            Err(e) => {
                tracing::error!(worker, error = %e, "pass crashed; the worker goes on");
                "the pass crashed; the log has the details".to_string()
            }
        };
        self.failed(worker, &error).await;
        None
    }

    fn failing(&self) -> std::sync::MutexGuard<'_, BTreeMap<&'static str, Failing>> {
        self.failing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn worked(&self, worker: &'static str) {
        let was = self.failing().remove(worker);
        if let Some(Failing { since, told: true }) = was {
            let title = format!("The worker {worker} works again");
            self.tell("worker_works_again", worker, title, since, None)
                .await;
        }
    }

    async fn failed(&self, worker: &'static str, error: &str) {
        let now = self.clock.now();
        let since = {
            let mut failing = self.failing();
            let it = failing.entry(worker).or_insert(Failing {
                since: now,
                told: false,
            });
            let long = (now - it.since).to_std().is_ok_and(|d| d >= TELL_AFTER);
            if it.told || !long {
                return;
            }
            it.told = true;
            it.since
        };
        let minutes = (now - since).num_minutes();
        let title = format!("The worker {worker} has failed for {minutes} minutes: {error}");
        self.tell("worker_failing", worker, title, since, Some(error))
            .await;
    }

    async fn tell(
        &self,
        kind: &str,
        worker: &str,
        title: String,
        since: DateTime<Utc>,
        error: Option<&str>,
    ) {
        let mut detail = json!({ "worker": worker, "since": since, "process": self.process });
        if let Some(error) = error {
            detail["error"] = json!(error);
        }
        self.notifier
            .notify(Notice {
                kind: kind.into(),
                to: "admin".into(),
                title,
                detail,
            })
            .await;
    }
}

/// A function that runs one watched pass of `worker` with each call.
fn watched<T, F, Fut>(
    watch: &Arc<Watch>,
    worker: &'static str,
    pass: F,
) -> impl Fn() -> BoxFuture<'static, Option<T>> + Send + 'static
where
    T: std::fmt::Debug + Send + 'static,
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
{
    let watch = watch.clone();
    move || {
        let (watch, pass) = (watch.clone(), pass());
        Box::pin(async move { watch.run(worker, pass).await })
    }
}

/// What a worker needs to plan its passes.
#[derive(Clone)]
struct Plan {
    clock: Arc<dyn Clock>,
    starts: Arc<dyn Starts>,
    cancel: CancellationToken,
}

/// Start the workers. They stop when `cancel` fires; wait for the returned
/// set to let them finish their current pass. With `workers.enabled: false`
/// only the flush of the memory store, the refresh of the tree and the count of
/// the model use run.
pub fn spawn(slots: &Slots, cfg: &WorkersConfig, cancel: &CancellationToken) -> JoinSet<()> {
    let mut set = JoinSet::new();
    let engine = slots.engine.clone();
    let watch = Watch::new(&engine);
    // Not a pass: a gateway changes the store too, so it saves in every case.
    if cfg.flush_seconds > 0
        && let Some(memory) = slots.memory.clone()
    {
        let every = Duration::from_secs(cfg.flush_seconds);
        let pass = watched(&watch, "flush", move || {
            let memory = memory.clone();
            async move {
                tokio::task::spawn_blocking(move || memory.flush())
                    .await
                    .unwrap_or_else(|e| Err(ygg_core::Error::internal(e)))
            }
        });
        set.spawn(every_interval(every, cancel.clone(), pass));
    }
    if let Some(every) = refresh_interval(cfg) {
        let e = engine.clone();
        let pass = watched(&watch, "refresh", move || {
            let e = e.clone();
            async move { e.refresh().await }
        });
        set.spawn(every_interval(every, cancel.clone(), pass));
    }
    // The search uses models too.
    let e = engine.clone();
    let pass = watched(&watch, "usage", move || {
        let e = e.clone();
        async move { e.record_usage().await }
    });
    set.spawn(every_interval(USAGE, cancel.clone(), pass));
    if !cfg.enabled {
        tracing::info!("workers are turned off: gateway only");
        return set;
    }
    let plan = Plan {
        clock: engine.clock.clone(),
        starts: engine.clone(),
        cancel: cancel.clone(),
    };
    let (e, stop) = (engine.clone(), cancel.clone());
    set.spawn(async move {
        stop.cancelled().await;
        e.stop_soon();
    });
    if cfg.pipeline_seconds != Some(0) {
        let settings = {
            let e = engine.clone();
            move || e.loaded().policy.settings.clone()
        };
        let e = engine.clone();
        let pass = watched(&watch, "pipeline", move || {
            let e = e.clone();
            async move { e.run_pipeline().await }
        });
        set.spawn(pipeline(plan.clone(), cfg.clone(), settings, move || {
            // A pass that took nothing because texts wait for their vectors
            // counts as failed: the next one comes soon.
            pass().map(|report| report.filter(|r| !r.waits).map(|r| r.events))
        }));
    }
    if cfg.review_seconds > 0 {
        let every = Duration::from_secs(cfg.review_seconds);
        let e = engine.clone();
        let pass = watched(&watch, "review", move || {
            let e = e.clone();
            async move { e.run_review().await }
        });
        set.spawn(every_interval(every, cancel.clone(), pass));
    }
    if cfg.upkeep_seconds > 0 {
        let every = Duration::from_secs(cfg.upkeep_seconds);
        let e = engine.clone();
        let pass = watched(&watch, "upkeep", move || {
            let e = e.clone();
            async move { e.run_upkeep().await }
        });
        set.spawn(due_based(plan.clone(), "upkeep", every, pass));
    }
    if cfg.redteam_seconds > 0 {
        let every = Duration::from_secs(cfg.redteam_seconds);
        let pass = watched(&watch, "redteam", move || {
            let e = engine.clone();
            async move {
                let report = e.run_redteam().await?;
                if !(report.missed.is_empty() && report.false_alarms.is_empty()) {
                    tracing::warn!(
                        missed = report.missed.len(),
                        false_alarms = report.false_alarms.len(),
                        "the red team found gaps in the filters"
                    );
                }
                Ok(report)
            }
        });
        set.spawn(due_based(plan, "redteam", every, pass));
    }
    set
}

/// The pipeline worker: one pass per window. `pass` gives the number of
/// events it took, or `None` when it failed.
///
/// The interval counts from the end of the last pass. A long window also
/// counts across a restart, through the start time in the store. After a pass
/// that failed (the database, the queue or the forge is away) the next one
/// comes soon, not a whole window later.
async fn pipeline<S, F, Fut>(plan: Plan, cfg: WorkersConfig, settings: S, pass: F)
where
    S: Fn() -> Settings,
    F: Fn() -> Fut,
    Fut: Future<Output = Option<usize>>,
{
    const JOB: &str = "pipeline";
    let mut last = plan.starts.last(JOB).await.unwrap_or_else(|e| {
        tracing::warn!(job = JOB, error = %e, "cannot read the last start of a job");
        None
    });
    let mut again_now = false;
    let mut failed = false;
    loop {
        // Read the policy on every cycle: a merge can change it.
        let settings = settings();
        let interval = pipeline_interval(&cfg, &settings);
        let d = match interval {
            None => RECHECK,
            Some(_) if again_now => Duration::ZERO,
            Some(every) => {
                let every = if failed { every.min(RECHECK) } else { every };
                until_due(last, every, plan.clock.now(), RECHECK)
            }
        };
        if !d.is_zero() {
            if wait(&plan.cancel, d).await {
                return;
            }
            continue;
        }
        if plan.cancel.is_cancelled() {
            return;
        }
        if interval.is_some_and(|i| i >= RECHECK) {
            record(&*plan.starts, JOB, plan.clock.now()).await;
        }
        let events = pass().await;
        failed = events.is_none();
        again_now = events.is_some_and(|n| took_full_batch(n, &settings));
        last = Some(plan.clock.now());
    }
}

/// A worker with a fixed pause between its passes.
async fn every_interval<F, Fut>(every: Duration, cancel: CancellationToken, pass: F)
where
    F: Fn() -> Fut,
    Fut: Future,
{
    while !wait(&cancel, every).await {
        pass().await;
    }
}

/// A worker with a long interval that counts from its last start, also
/// across restarts. `pass` gives `None` when it failed: then the next one comes
/// sooner.
async fn due_based<F, Fut, T>(plan: Plan, job: &'static str, interval: Duration, pass: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    // Kept here too: when the store cannot take the time, the job must not
    // run again and again.
    let mut started_here = None;
    let mut failed = false;
    loop {
        let interval = if failed {
            interval.min(RETRY)
        } else {
            interval
        };
        let now = plan.clock.now();
        let d = match plan.starts.last(job).await {
            Ok(stored) => until_due(
                latest_start(stored, started_here, now),
                interval,
                now,
                RECHECK,
            ),
            Err(e) => {
                // Not known is not the same as "never ran": look again later.
                tracing::error!(job, error = %e, "cannot read the last start of a job; trying again");
                RECHECK
            }
        };
        if !d.is_zero() {
            if wait(&plan.cancel, d).await {
                return;
            }
            continue;
        }
        if plan.cancel.is_cancelled() {
            return;
        }
        match plan.starts.claim(job).await {
            Ok(true) => {}
            Ok(false) => {
                if wait(&plan.cancel, RECHECK).await {
                    return;
                }
                continue;
            }
            Err(e) => {
                tracing::warn!(job, error = %e, "cannot ask if another process starts this job")
            }
        }
        started_here = Some(now);
        record(&*plan.starts, job, now).await;
        failed = pass().await.is_none();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
    use ygg_core::Error;
    use ygg_core::ports::ManualClock;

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

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn due_based_jobs_count_from_their_last_start() {
        let clock = ManualClock::new(at("2026-12-10T00:00:00Z"));
        let hour = Duration::from_secs(3600);
        let cap = Duration::from_secs(60);
        // Never ran: due now.
        assert_eq!(until_due(None, hour, clock.now(), cap), Duration::ZERO);
        let last = clock.now();
        assert_eq!(until_due(Some(last), hour, clock.now(), cap), cap);
        clock.advance(chrono::Duration::minutes(59) + chrono::Duration::seconds(30));
        assert_eq!(
            until_due(Some(last), hour, clock.now(), cap),
            Duration::from_secs(30)
        );
        clock.advance(chrono::Duration::seconds(30));
        assert_eq!(
            until_due(Some(last), hour, clock.now(), cap),
            Duration::ZERO,
            "exactly at the interval"
        );
        clock.advance(chrono::Duration::days(3));
        assert_eq!(
            until_due(Some(last), hour, clock.now(), cap),
            Duration::ZERO,
            "a long stop"
        );
    }

    #[test]
    fn a_wrong_clock_or_a_huge_interval_does_not_break_the_schedule() {
        let now = at("2026-12-10T00:00:00Z");
        let hour = Duration::from_secs(3600);
        let cap = Duration::from_secs(60);
        // The clock moved back a little: wait, at most one more interval.
        let ahead = now + chrono::Duration::minutes(5);
        assert_eq!(until_due(Some(ahead), hour, now, cap), cap);
        // The stored time comes from a clock that was years ahead: run now,
        // do not wait for years.
        let far = now + chrono::Duration::days(3650);
        assert_eq!(until_due(Some(far), hour, now, cap), Duration::ZERO);
        // Intervals that no calendar can hold: never due, and no panic.
        for seconds in [u64::MAX, i64::MAX as u64 / 1000, 1 << 50] {
            let d = until_due(Some(now), Duration::from_secs(seconds), now, cap);
            assert_eq!(d, cap, "{seconds}");
        }
    }

    #[test]
    fn the_later_known_start_counts() {
        let now = at("2026-12-10T12:00:00Z");
        let early = now - chrono::Duration::hours(5);
        let late = now - chrono::Duration::hours(1);
        let future = now + chrono::Duration::hours(9);
        assert_eq!(latest_start(None, None, now), None);
        assert_eq!(latest_start(Some(early), None, now), Some(early));
        assert_eq!(latest_start(None, Some(early), now), Some(early));
        // Another process ran the job later.
        assert_eq!(latest_start(Some(late), Some(early), now), Some(late));
        // The store could not take the last start.
        assert_eq!(latest_start(Some(early), Some(late), now), Some(late));
        assert_eq!(latest_start(Some(future), Some(early), now), Some(early));
    }

    /// A clock that follows Tokio's time, which the tests pause: waiting
    /// takes no real time, and `sleep` moves this clock.
    struct TestClock {
        start: DateTime<Utc>,
        since: tokio::time::Instant,
    }

    impl Clock for TestClock {
        fn now(&self) -> DateTime<Utc> {
            self.start + chrono::Duration::from_std(self.since.elapsed()).unwrap()
        }
    }

    /// Start times in memory, with switches that make reads or writes fail.
    #[derive(Default)]
    struct TestStarts {
        times: Mutex<BTreeMap<String, DateTime<Utc>>>,
        broken_read: AtomicBool,
        broken_write: AtomicBool,
        /// Another process starts the job at this moment.
        claimed: AtomicBool,
    }

    #[async_trait]
    impl Starts for TestStarts {
        async fn last(&self, job: &str) -> Result<Option<DateTime<Utc>>> {
            if self.broken_read.load(Ordering::SeqCst) {
                return Err(Error::external("the store is down"));
            }
            Ok(self.times.lock().unwrap().get(job).copied())
        }
        async fn record(&self, job: &str, at: DateTime<Utc>) -> Result<()> {
            if self.broken_write.load(Ordering::SeqCst) {
                return Err(Error::external("the store is down"));
            }
            self.times.lock().unwrap().insert(job.into(), at);
            Ok(())
        }
        async fn claim(&self, _: &str) -> Result<bool> {
            Ok(!self.claimed.load(Ordering::SeqCst))
        }
    }

    fn plan(starts: &Arc<TestStarts>) -> Plan {
        Plan {
            clock: Arc::new(TestClock {
                start: at("2026-12-10T08:00:00Z"),
                since: tokio::time::Instant::now(),
            }),
            starts: starts.clone(),
            cancel: CancellationToken::new(),
        }
    }

    /// Start a due-based worker that counts its passes.
    fn count_due(plan: &Plan, every: Duration) -> (Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let runs = Arc::new(AtomicUsize::new(0));
        let r = runs.clone();
        let task = tokio::spawn(due_based(plan.clone(), "upkeep", every, move || {
            r.fetch_add(1, Ordering::SeqCst);
            async { Some(()) }
        }));
        (runs, task)
    }

    const HOUR: Duration = Duration::from_secs(3600);

    #[tokio::test(start_paused = true)]
    async fn a_restart_does_not_reset_a_due_based_job() {
        let starts = Arc::new(TestStarts::default());
        let first = plan(&starts);
        let (runs, task) = count_due(&first, HOUR);
        tokio::time::sleep(Duration::from_secs(40 * 60)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1, "it never ran: at once");
        first.cancel.cancel();
        task.await.unwrap();
        // The new process waits only for the rest of the hour.
        let second = Plan {
            cancel: CancellationToken::new(),
            ..first
        };
        let (runs, task) = count_due(&second, HOUR);
        tokio::time::sleep(Duration::from_secs(19 * 60)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0, "59 minutes: not due");
        tokio::time::sleep(Duration::from_secs(2 * 60)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1, "61 minutes: it ran");
        second.cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_that_is_down_does_not_make_a_job_run_again_and_again() {
        let starts = Arc::new(TestStarts::default());
        // The start cannot be written: this process remembers it.
        starts.broken_write.store(true, Ordering::SeqCst);
        let p = plan(&starts);
        let (runs, task) = count_due(&p, HOUR);
        tokio::time::sleep(HOUR / 2).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        // The last start cannot be read: that does not mean "never ran".
        starts.broken_read.store(true, Ordering::SeqCst);
        tokio::time::sleep(HOUR * 3).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        // The store is back: the job runs again, once.
        starts.broken_read.store(false, Ordering::SeqCst);
        starts.broken_write.store(false, Ordering::SeqCst);
        tokio::time::sleep(HOUR / 2).await;
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        p.cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_job_that_another_process_starts_does_not_run_twice() {
        let starts = Arc::new(TestStarts::default());
        let p = plan(&starts);
        starts.claimed.store(true, Ordering::SeqCst);
        let (runs, task) = count_due(&p, HOUR);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        // The other process wrote its start time.
        starts.record("upkeep", p.clock.now()).await.unwrap();
        starts.claimed.store(false, Ordering::SeqCst);
        tokio::time::sleep(HOUR / 2).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        tokio::time::sleep(HOUR).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        p.cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn only_one_process_gets_a_job() {
        let clock = Arc::new(ManualClock::new(at("2026-12-10T08:00:00Z")));
        let store = Arc::new(ygg_store::MemoryStore::new(clock.clone()));
        let dir = tempfile::tempdir().unwrap();
        let a = engine_on(store.clone(), clock.clone(), dir.path());
        let b = engine_on(store, clock.clone(), dir.path());
        assert!(a.claim("redteam").await.unwrap());
        assert!(!b.claim("redteam").await.unwrap());
        assert!(b.claim("upkeep").await.unwrap(), "each job by itself");
        // The first one stopped before it wrote its start time.
        clock.advance(chrono::Duration::seconds(31));
        assert!(b.claim("redteam").await.unwrap());
    }

    #[test]
    fn a_process_without_the_merge_bot_looks_for_merges() {
        let with = |enabled, review_seconds| {
            refresh_interval(&WorkersConfig {
                enabled,
                review_seconds,
                ..Default::default()
            })
        };
        assert_eq!(with(true, 15), None);
        assert_eq!(with(false, 15), Some(Duration::from_secs(15)));
        assert_eq!(with(false, 0), Some(Duration::from_secs(30)));
        assert_eq!(with(true, 0), Some(Duration::from_secs(30)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_pipeline_pass_does_not_cost_a_whole_window() {
        let starts = Arc::new(TestStarts::default());
        let p = plan(&starts);
        let down = Arc::new(AtomicBool::new(true));
        let runs = Arc::new(AtomicUsize::new(0));
        let (d, r) = (down.clone(), runs.clone());
        let task = tokio::spawn(pipeline(
            p.clone(),
            WorkersConfig::default(),
            || settings(60, 10),
            move || {
                r.fetch_add(1, Ordering::SeqCst);
                let down = d.load(Ordering::SeqCst);
                async move { (!down).then_some(0) }
            },
        ));
        tokio::time::sleep(Duration::from_secs(150)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 3, "one try per minute");
        down.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 4);
        // It worked: back to one pass per window.
        tokio::time::sleep(Duration::from_secs(55 * 60)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 4);
        p.cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn the_pipeline_notices_a_new_window_and_drains_a_full_queue() {
        let starts = Arc::new(TestStarts::default());
        let p = plan(&starts);
        let window = Arc::new(AtomicU32::new(24 * 60));
        let waiting = Arc::new(AtomicUsize::new(0));
        let runs = Arc::new(AtomicUsize::new(0));
        let (w, q, r) = (window.clone(), waiting.clone(), runs.clone());
        let task = tokio::spawn(pipeline(
            p.clone(),
            WorkersConfig::default(),
            move || settings(w.load(Ordering::SeqCst), 10),
            move || {
                r.fetch_add(1, Ordering::SeqCst);
                let left = q.load(Ordering::SeqCst);
                let taken = left.min(10);
                q.store(left - taken, Ordering::SeqCst);
                async move { Some(taken) }
            },
        ));
        tokio::time::sleep(HOUR).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1, "one pass per window");
        assert!(starts.times.lock().unwrap().contains_key("pipeline"));
        // A merge changes the window from a day to an hour. The worker does
        // not sleep through the old window.
        window.store(60, Ordering::SeqCst);
        waiting.store(35, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(waiting.load(Ordering::SeqCst), 0);
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1 + 4,
            "three full batches run again at once, the fourth is not full"
        );
        // A window of 0: every idle_seconds.
        window.store(0, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(60 + 50)).await;
        assert!(runs.load(Ordering::SeqCst) >= 5 + 10);
        p.cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_restart_does_not_reset_the_pipeline_window() {
        let starts = Arc::new(TestStarts::default());
        let p = plan(&starts);
        starts
            .record("pipeline", p.clock.now() - chrono::Duration::minutes(50))
            .await
            .unwrap();
        let runs = Arc::new(AtomicUsize::new(0));
        let r = runs.clone();
        let task = tokio::spawn(pipeline(
            p.clone(),
            WorkersConfig::default(),
            || settings(60, 10),
            move || {
                r.fetch_add(1, Ordering::SeqCst);
                async { Some(0) }
            },
        ));
        tokio::time::sleep(Duration::from_secs(9 * 60)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        tokio::time::sleep(Duration::from_secs(2 * 60)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        p.cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_error_or_a_panic_in_a_pass_does_not_stop_a_worker() {
        let cancel = CancellationToken::new();
        let runs = Arc::new(AtomicUsize::new(0));
        let good = Arc::new(AtomicUsize::new(0));
        let (r, g) = (runs.clone(), good.clone());
        let (watch, _) = watch(&plan(&Arc::default()));
        let task = tokio::spawn(every_interval(
            Duration::from_secs(1),
            cancel.clone(),
            move || {
                let n = r.fetch_add(1, Ordering::SeqCst);
                let (g, watch) = (g.clone(), watch.clone());
                async move {
                    let pass = watch.run("test", async move {
                        match n {
                            0 => Err(Error::external("the model server is down")),
                            1 => panic!("a bug in a pass"),
                            _ => Ok(n),
                        }
                    });
                    if pass.await.is_some() {
                        g.fetch_add(1, Ordering::SeqCst);
                    }
                }
            },
        ));
        tokio::time::sleep(Duration::from_millis(4500)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 4);
        assert_eq!(good.load(Ordering::SeqCst), 2);
        cancel.cancel();
        task.await.expect("the worker ends without a panic");
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_ends_a_wait_but_not_a_pass() {
        let cancel = CancellationToken::new();
        let finished = Arc::new(AtomicUsize::new(0));
        let f = finished.clone();
        let (watch, _) = watch(&plan(&Arc::default()));
        let pass = watched(&watch, "test", move || {
            let f = f.clone();
            async move {
                tokio::time::sleep(Duration::from_secs(30)).await;
                f.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });
        let every = Duration::from_secs(1);
        let task = tokio::spawn(every_interval(every, cancel.clone(), pass));
        tokio::time::sleep(Duration::from_secs(2)).await;
        cancel.cancel();
        task.await.unwrap();
        assert_eq!(finished.load(Ordering::SeqCst), 1, "the pass was finished");
    }

    /// Keeps the notices.
    #[derive(Default)]
    struct Notices(Mutex<Vec<Notice>>);

    #[async_trait]
    impl Notifier for Notices {
        async fn notify(&self, notice: Notice) {
            self.0.lock().unwrap().push(notice);
        }
    }

    fn watch(plan: &Plan) -> (Arc<Watch>, Arc<Notices>) {
        let notices = Arc::new(Notices::default());
        let watch = Watch {
            notifier: notices.clone(),
            clock: plan.clock.clone(),
            process: "process-1".into(),
            failing: Mutex::default(),
        };
        (Arc::new(watch), notices)
    }

    #[tokio::test(start_paused = true)]
    async fn the_admins_hear_once_about_a_worker_that_keeps_failing() {
        let p = plan(&Arc::default());
        let (watch, notices) = watch(&p);
        let down = Arc::new(AtomicBool::new(true));
        let d = down.clone();
        let pass = watched(&watch, "review", move || {
            let down = d.load(Ordering::SeqCst);
            async move {
                if down {
                    return Err(Error::external("the forge does not answer"));
                }
                Ok(())
            }
        });
        let every = Duration::from_secs(30);
        let task = tokio::spawn(every_interval(every, p.cancel.clone(), pass));
        let titles = || -> Vec<String> {
            let notices = notices.0.lock().unwrap();
            assert!(notices.iter().all(|n| n.to == "admin"));
            notices.iter().map(|n| n.title.clone()).collect()
        };
        // Two minutes: a restart of a server is no news.
        tokio::time::sleep(Duration::from_secs(2 * 60)).await;
        down.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(10 * 60)).await;
        assert_eq!(titles(), Vec::<String>::new());
        // An hour: one notice, and one when it is over.
        down.store(true, Ordering::SeqCst);
        tokio::time::sleep(HOUR).await;
        assert_eq!(
            titles(),
            ["The worker review has failed for 5 minutes: external: the forge does not answer"]
        );
        down.store(false, Ordering::SeqCst);
        tokio::time::sleep(HOUR).await;
        assert_eq!(titles()[1..], ["The worker review works again"]);
        let last = notices.0.lock().unwrap().pop().unwrap();
        assert_eq!(last.kind, "worker_works_again");
        assert_eq!(last.detail["process"], "process-1");
        p.cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_weekly_job_that_failed_does_not_wait_a_week() {
        let p = plan(&Arc::default());
        let (watch, notices) = watch(&p);
        let runs = Arc::new(AtomicUsize::new(0));
        let r = runs.clone();
        let pass = watched(&watch, "redteam", move || {
            let n = r.fetch_add(1, Ordering::SeqCst);
            async move {
                match n {
                    0 | 1 => Err(Error::external("the model does not answer")),
                    _ => Ok(()),
                }
            }
        });
        let task = tokio::spawn(due_based(p.clone(), "redteam", HOUR * 24 * 7, pass));
        tokio::time::sleep(HOUR / 3).await;
        assert_eq!(runs.load(Ordering::SeqCst), 2, "again after 15 minutes");
        assert_eq!(notices.0.lock().unwrap().len(), 1);
        tokio::time::sleep(HOUR).await;
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        // It worked: the next one is a week later.
        tokio::time::sleep(HOUR * 24 * 6).await;
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        p.cancel.cancel();
        task.await.unwrap();
    }

    /// An engine of one process.
    fn engine_on(
        store: Arc<ygg_store::MemoryStore>,
        clock: Arc<ManualClock>,
        dir: &std::path::Path,
    ) -> Engine {
        let cfg = crate::config::Config::dev(dir, "127.0.0.1:0", "dev");
        Engine::new(
            store,
            Arc::new(ygg_queue::EmbeddedQueue::in_memory()),
            Arc::new(ygg_forge::LocalForge::open(dir).unwrap()),
            crate::slots::models(&cfg, &|_: &str| None).unwrap(),
            Arc::new(ygg_core::ports::LogNotifier),
            clock,
        )
    }

    #[tokio::test]
    async fn the_last_start_survives_in_the_store() {
        let clock = Arc::new(ManualClock::new(at("2026-12-10T08:00:00Z")));
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(ygg_store::MemoryStore::new(clock.clone()));
        let engine = engine_on(store, clock.clone(), dir.path());
        assert_eq!(last_start(&engine, "upkeep").await.unwrap(), None);
        record_start(&engine, "upkeep").await;
        assert_eq!(
            last_start(&engine, "upkeep").await.unwrap(),
            Some(clock.now())
        );
        assert_eq!(last_start(&engine, "redteam").await.unwrap(), None);
    }
}
