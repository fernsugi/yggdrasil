//! Entry points: dev, serve, stdio, job, init, check.

use crate::config::{
    Config, Env, ForgeConfig, Kind, LogConfig, LogFormat, Mode, NotifierConfig, QueueConfig,
    StoreConfig, check_level,
};
use crate::slots::{self, DataLock, Slots};
use crate::workers;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{IsTerminal, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;
use ygg_connect::Connect;
use ygg_core::env::variable;
use ygg_core::policy::POLICY_FILES;
use ygg_core::ports::{Forge, NOTICE, SystemClock};
use ygg_core::tree::{MARKER_FILE, NodeMeta};
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Engine, ReembedReport, default_seed};
use ygg_mcp::{Auth, HttpConfig};
use ygg_store::WordSearch;

/// Set up logging. Logs always go to standard error, because standard
/// output is the MCP channel of `yggd stdio` and the report of `yggd job`.
/// `RUST_LOG` wins over the configured level. A second call does nothing.
pub fn init_logging(cfg: &LogConfig) {
    // An empty RUST_LOG counts as not set. Read as a filter it hides almost all lines.
    let from_env = std::env::var(EnvFilter::DEFAULT_ENV).ok();
    let from_env = from_env.filter(|v| !v.trim().is_empty());
    let wrong = from_env
        .as_deref()
        .and_then(|v| check_level(EnvFilter::DEFAULT_ENV, v).err());
    let level = match (&from_env, &wrong) {
        (Some(level), None) => level,
        _ => &cfg.level,
    };
    let builder = tracing_subscriber::fmt()
        .with_env_filter(log_filter(level))
        // Colour codes only for a person at a terminal, not in log files.
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr);
    let _ = match cfg.format {
        LogFormat::Text => builder.try_init(),
        LogFormat::Json => builder.json().try_init(),
    };
    if let Some(e) = wrong {
        tracing::warn!(error = %e, "RUST_LOG is not a log filter, so log.level counts");
    }
}

/// The filter for the lines of the log. The notices of `notifier: { kind: log }`
/// always get through: nobody else tells their readers. A filter that names
/// them itself (`warn,notice=off`) counts as it is.
fn log_filter(level: &str) -> EnvFilter {
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    let names_them = |part: &str| part.trim().split('=').next() == Some(NOTICE);
    if level.split(',').any(names_them) {
        return filter;
    }
    let always = format!("{NOTICE}=info").parse();
    filter.add_directive(always.expect("this is a directive"))
}

/// What to do when the tree repository is empty.
#[derive(Clone, Debug)]
pub enum WhenEmpty {
    /// Make the first commit with the default seed (dev mode).
    Initialize {
        /// Name of the organization in the marker file.
        organization: String,
    },
    /// Fail and tell the operator to run `yggd init`.
    Refuse,
}

/// The error for a repository that holds files, but no tree of ours. Every
/// tree has the marker file since its first commit.
async fn check_tree(forge: &dyn Forge, head: &str) -> Result<()> {
    if forge.read(head, MARKER_FILE).await?.is_some() {
        return Ok(());
    }
    Err(Error::invalid(format!(
        "forge: the repository has files, but no Yggdrasil tree ({MARKER_FILE} is missing at {head}). Use an empty repository and run yggd init, or correct the forge section of the config"
    )))
}

/// Check that the store belongs to this tree: the repository has the commit
/// that the store was last brought in line with. `head` is the newest commit.
///
/// Two deployments on one store, each with its own repository, would undo the
/// work of each other in every pass, and mix up their pull requests.
async fn check_store(engine: &Engine, head: Option<&str>) -> Result<()> {
    let Some(synced) = engine.synced().await? else {
        return Ok(());
    };
    let known = match head {
        None => false,
        Some(head) if head == synced => true,
        Some(_) => match engine.forge.read(&synced, MARKER_FILE).await {
            Ok(marker) => marker.is_some(),
            Err(Error::NotFound(_)) => false,
            Err(e) => return Err(e),
        },
    };
    if known {
        return Ok(());
    }
    Err(Error::Conflict(format!(
        "store: it belongs to another tree: the commit that it knows, {synced}, is not in the repository. Each deployment needs a store and a repository of its own, so correct the store or the forge section of the config (for a new tree: an empty store). If this repository was restored from an old backup, run yggd job sync --take-over --config <file> once"
    )))
}

/// How long `yggd serve` waits at the start for a server that is away: after
/// a boot, the database can need longer than yggd.
const SERVER_WAIT: Duration = Duration::from_secs(5 * 60);

/// The longest pause between two tries.
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// Check the config, lock the data directory, build the slots, and load the
/// tree. Every process that runs the engine starts here. `job` is the pass that
/// `yggd job` runs then.
///
/// Only `yggd serve` waits for a server that is away. A person looks at the
/// other commands, and wants the error at once.
async fn prepare(
    cfg: &Config,
    mode: Mode,
    env: Env<'_>,
    when_empty: &WhenEmpty,
    job: Option<Job>,
) -> Result<(Slots, Option<DataLock>)> {
    ygg_http::install_crypto();
    cfg.validate(mode, env)?;
    let lock = if cfg.uses_local_files() {
        Some(DataLock::acquire(&cfg.data_dir)?)
    } else {
        None
    };
    for warning in cfg.warnings() {
        tracing::warn!("{warning}");
    }
    let end = Instant::now() + SERVER_WAIT;
    let mut pause = Duration::from_secs(1);
    loop {
        match open(cfg, mode, env, when_empty, job).await {
            Ok(slots) => return Ok((slots, lock)),
            Err(e @ Error::External(_))
                if mode == Mode::Serve && cfg.uses_servers() && Instant::now() + pause < end =>
            {
                tracing::warn!(
                    error = %e,
                    "cannot start yet, trying again in {} seconds",
                    pause.as_secs()
                );
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            Err(e) => return Err(e),
        }
    }
}

/// Connect to the servers, look at the store and the repository, and load the
/// tree.
async fn open(
    cfg: &Config,
    mode: Mode,
    env: Env<'_>,
    when_empty: &WhenEmpty,
    job: Option<Job>,
) -> Result<Slots> {
    let slots = slots::build(cfg, env, Arc::new(SystemClock)).await?;
    if let Err(e) = load_tree(cfg, mode, &slots, when_empty, job).await {
        // The next try makes its own connections.
        let _ = tokio::time::timeout(Duration::from_secs(2), slots.close()).await;
        return Err(e);
    }
    Ok(slots)
}

async fn load_tree(
    cfg: &Config,
    mode: Mode,
    slots: &Slots,
    when_empty: &WhenEmpty,
    job: Option<Job>,
) -> Result<()> {
    let any_store = job == Some(Job::Sync { take_over: true });
    if let Ok(Some(true)) = slots.engine.forge.is_public().await {
        tracing::warn!("{}", ygg_engine::PUBLIC_REPOSITORY);
    }
    let head = slots.engine.forge.head().await?;
    match check_store(&slots.engine, head.as_deref()).await {
        // Dev mode has one store and one repository in one folder.
        Err(e @ Error::Conflict(_))
            if any_store || matches!(when_empty, WhenEmpty::Initialize { .. }) =>
        {
            tracing::warn!(error = %e, "going on: the store takes over this tree");
        }
        checked => checked?,
    }
    let new_store = slots.engine.synced().await?.is_none();
    match head {
        Some(head) => {
            check_tree(&*slots.engine.forge, &head).await?;
            // Only one process at a time works with a local repository.
            if new_store && !matches!(cfg.forge, ForgeConfig::Local { .. }) {
                tracing::warn!(
                    "this store sees the tree for the first time. When another yggd with another store works on the same repository, stop one of the two: each closes the pull requests of the other"
                );
            }
        }
        None => match when_empty {
            WhenEmpty::Initialize { organization } => {
                let commit = slots.engine.init_repo(organization, default_seed()).await?;
                tracing::info!(commit = %commit, organization = %organization, "initialized a new tree");
            }
            WhenEmpty::Refuse => {
                return Err(Error::invalid(
                    "the tree repository is empty: run yggd init --config <file> --organization <name> first",
                ));
            }
        },
    }
    // The job for that asks the model first.
    if job != Some(Job::Reembed) {
        // These two are for one person, who has just changed the config. But
        // others can use the same database.
        let own = matches!(cfg.store, StoreConfig::Memory { .. });
        let take = own && matches!(mode, Mode::Dev | Mode::Stdio);
        slots.engine.check_embedder(take).await?;
        if slots.engine.vectors_missing().await? {
            workers::pipeline_at_once(&slots.engine).await?;
        }
    }
    slots.engine.start().await
}

/// The sources of the config: WASM connectors, webhooks, drop folders and
/// MCP servers.
fn sources(cfg: &Config, engine: &Arc<Engine>, env: Env<'_>) -> Result<Arc<Connect>> {
    let mut connect = cfg.connect.clone();
    // A running poll must end inside the time of the whole shutdown.
    let half = Duration::from_secs(cfg.workers.shutdown_seconds) / 2;
    connect.runner.shutdown_grace = connect.runner.shutdown_grace.min(half);
    let mut connect = Connect::with_env(engine.clone(), connect, env)?;
    if let Some(transcriber) = slots::transcriber(cfg, env)? {
        connect = connect.with_transcriber(&transcriber);
    }
    Ok(Arc::new(connect))
}

/// Read the sources in the background, unless the workers are turned off.
fn run_sources(
    cfg: &Config,
    connect: &Arc<Connect>,
    workers: &mut JoinSet<()>,
    cancel: &CancellationToken,
) {
    if cfg.workers.enabled {
        let (connect, cancel) = (connect.clone(), cancel.child_token());
        workers.spawn(async move { connect.run(cancel).await });
    }
}

/// A running gateway with its workers.
pub struct Running {
    /// The address the gateway listens on (with the real port when the
    /// config asked for port 0).
    pub addr: SocketAddr,
    /// The engine.
    pub engine: Arc<Engine>,
    mcp_url: String,
    /// Stops the listener and the workers.
    cancel: CancellationToken,
    /// Ends the MCP calls that still run, without an answer.
    calls: CancellationToken,
    server: Option<JoinHandle<std::io::Result<()>>>,
    workers: JoinSet<()>,
    slots: Slots,
    limit: Duration,
    _lock: Option<DataLock>,
}

/// Start the HTTP gateway and the workers. Used by `yggd dev` and
/// `yggd serve`, and by tests that run everything in one process.
pub async fn start(
    cfg: &Config,
    mode: Mode,
    env: Env<'_>,
    when_empty: &WhenEmpty,
) -> Result<Running> {
    let (slots, lock) = prepare(cfg, mode, env, when_empty, None).await?;
    let auth = Arc::new(Auth::new(
        cfg.auth.clone(),
        ygg_http::client(Duration::from_secs(10)),
    )?);
    if mode == Mode::Serve && auth.is_empty() {
        return Err(Error::invalid("no sign-in is configured"));
    }
    let listener = tokio::net::TcpListener::bind(&cfg.listen)
        .await
        .map_err(|e| Error::external(format!("cannot listen on {}: {e}", cfg.listen)))?;
    let addr = listener.local_addr()?;
    check_bound(auth.is_open(), addr)?;
    let mut allowed_hosts = cfg.allowed_hosts.clone();
    if allowed_hosts.is_empty() {
        // The config checks allow this only for a loopback address.
        allowed_hosts = local_hosts(&cfg.listen, addr);
    }
    let (cancel, calls) = (CancellationToken::new(), CancellationToken::new());
    let connect = sources(cfg, &slots.engine, env)?;
    let app = ygg_mcp::router(
        slots.engine.clone(),
        auth,
        HttpConfig {
            allowed_hosts,
            public_url: cfg.public_url.clone(),
        },
        calls.clone(),
    )
    // Outside the sign-in: the signature of a webhook is its sign-in.
    .merge(connect.router());
    let stop = cancel.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });
    let mut workers = workers::spawn(&slots, &cfg.workers, &cancel);
    run_sources(cfg, &connect, &mut workers, &cancel);
    if !cfg.workers.enabled {
        workers.spawn(connect.runner().clone().serve(cancel.child_token()));
    }
    tracing::info!(%addr, "the gateway is listening");
    let base = match &cfg.public_url {
        Some(url) => url.trim_end_matches('/').to_string(),
        None => format!("http://{addr}"),
    };
    Ok(Running {
        addr,
        engine: slots.engine.clone(),
        mcp_url: format!("{base}/mcp"),
        cancel,
        calls,
        server: Some(server),
        workers,
        slots,
        limit: Duration::from_secs(cfg.workers.shutdown_seconds),
        _lock: lock,
    })
}

/// The open dev identity must never answer on a public address. The config
/// check looks a host name up before the listener opens, and the name can
/// change in between: look at the address that is really in use.
fn check_bound(open: bool, addr: SocketAddr) -> Result<()> {
    if open && !addr.ip().is_loopback() {
        return Err(Error::invalid(format!(
            "auth.dev_actor works only on a loopback address, but the gateway got {addr}"
        )));
    }
    Ok(())
}

/// The host names that a client on this machine can use for a loopback
/// address: the usual ones, the address itself, and the name in the config.
fn local_hosts(listen: &str, addr: SocketAddr) -> Vec<String> {
    let mut hosts: Vec<String> = ["localhost", "127.0.0.1", "::1"].map(String::from).into();
    hosts.push(addr.ip().to_string());
    if let Some((host, _)) = listen.rsplit_once(':') {
        hosts.push(host.trim_matches(['[', ']']).to_string());
    }
    hosts.retain(|h| !h.is_empty());
    hosts
}

impl Running {
    /// The MCP endpoint, as clients reach it: under `public_url` when it is
    /// set, else at the listen address.
    pub fn mcp_url(&self) -> &str {
        &self.mcp_url
    }

    /// Run until a stop signal, then shut down. Fails when the server stops
    /// by itself.
    pub async fn run_until(mut self, stop: &mut StopSignal) -> Result<()> {
        let mut server = self.server.take().expect("the server runs");
        let early = tokio::select! {
            () = stop.recv() => None,
            r = &mut server => Some(r),
        };
        match early {
            None => {
                tracing::info!("shutting down");
                self.server = Some(server);
                self.shutdown().await
            }
            Some(r) => {
                let why = match r {
                    Ok(Ok(())) => "the server stopped".to_string(),
                    Ok(Err(e)) => format!("the server failed: {e}"),
                    Err(e) => format!("the server task failed: {e}"),
                };
                let _ = self.shutdown().await;
                Err(Error::external(why))
            }
        }
    }

    /// Stop: refuse new connections, let the running calls and the current
    /// pass of each worker finish, drain the notifier, flush the store.
    /// `workers.shutdown_seconds` limits the wait.
    pub async fn shutdown(mut self) -> Result<()> {
        let times = StopTimes::from_now(self.limit);
        self.cancel.cancel();
        if let Some(mut server) = self.server.take() {
            match tokio::time::timeout_at(times.passes, &mut server).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => tracing::warn!(error = %e, "the server ended with an error"),
                Ok(Err(e)) => tracing::warn!(error = %e, "the server task failed"),
                Err(_) => {
                    tracing::warn!("open connections did not close before the shutdown limit");
                    server.abort();
                }
            }
        }
        self.calls.cancel();
        finish(self.workers, &self.slots, times).await
    }
}

/// The times of a shutdown. All steps together stay inside
/// `workers.shutdown_seconds`: a supervisor with a longer limit never ends the
/// process hard.
#[derive(Clone, Copy, Debug)]
struct StopTimes {
    /// Until then the requests and the passes can finish.
    passes: Instant,
    /// Until then the store gets the leases back, and the notices go out.
    notices: Instant,
    /// Then the connections are closed, or left alone.
    end: Instant,
}

impl StopTimes {
    /// The longest time for the steps after the passes.
    const LAST_STEPS: Duration = Duration::from_secs(3);

    fn from_now(limit: Duration) -> Self {
        let last = (limit / 4).min(Self::LAST_STEPS);
        let end = Instant::now() + limit;
        Self {
            passes: end - last,
            notices: end - last / 3,
            end,
        }
    }
}

/// Wait for the workers, give the leases back, drain the notifier, flush the
/// store and close the connections, inside `times`.
async fn finish(mut workers: JoinSet<()>, slots: &Slots, times: StopTimes) -> Result<()> {
    let waited = tokio::time::timeout_at(times.passes, async {
        while let Some(r) = workers.join_next().await {
            if let Err(e) = r {
                tracing::warn!(error = %e, "a worker task failed");
            }
        }
    })
    .await;
    if waited.is_err() {
        tracing::warn!(
            left = workers.len(),
            "workers did not finish their pass before the shutdown limit; stopping them"
        );
        workers.abort_all();
        // An aborted task ends at its next wait. Give it a moment.
        let ended = async { while workers.join_next().await.is_some() {} };
        let _ = tokio::time::timeout((times.notices - times.passes) / 4, ended).await;
    }
    // A database that is away must not hold the process up. It gets half of
    // the time that is left, so that the notices have some too.
    let half = times.notices.saturating_duration_since(Instant::now()) / 2;
    let last = async {
        if let Err(e) = slots.engine.record_usage().await {
            tracing::warn!(error = %e, "cannot write down what the models used");
        }
        slots.engine.release_leases().await
    };
    if tokio::time::timeout(half, last).await.is_err() {
        tracing::warn!(
            "the store does not answer; the leases of this process run out by themselves"
        );
    }
    // Save first: whoever stops this process can end it hard while the
    // notifier still waits for a receiver that does not answer.
    if let Err(e) = slots.flush().await {
        tracing::warn!(error = %e, "cannot write the snapshot; trying again after the notices");
    }
    let left = times.notices.saturating_duration_since(Instant::now());
    slots
        .notifier
        .drain(left.max(Duration::from_millis(100)))
        .await;
    slots.flush().await?;
    if tokio::time::timeout_at(times.end, slots.close())
        .await
        .is_err()
    {
        tracing::warn!("the connections did not close before the shutdown limit");
    }
    tracing::info!("stopped");
    Ok(())
}

/// The signals that stop the process: SIGINT and SIGTERM (Ctrl-C on systems
/// without Unix signals).
pub struct StopSignal {
    #[cfg(unix)]
    term: tokio::signal::unix::Signal,
    #[cfg(unix)]
    int: tokio::signal::unix::Signal,
}

impl StopSignal {
    /// Start to watch. From now on the signals do not end the process by
    /// themselves, so call this before there is something to save.
    pub fn watch() -> Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            Ok(Self {
                term: signal(SignalKind::terminate())
                    .map_err(|e| Error::internal(format!("cannot watch SIGTERM: {e}")))?,
                int: signal(SignalKind::interrupt())
                    .map_err(|e| Error::internal(format!("cannot watch SIGINT: {e}")))?,
            })
        }
        #[cfg(not(unix))]
        Ok(Self {})
    }

    /// Wait for a stop signal. Also sees one that came after [`Self::watch`].
    pub async fn recv(&mut self) {
        #[cfg(unix)]
        tokio::select! {
            _ = self.term.recv() => {}
            _ = self.int.recv() => {}
        }
        #[cfg(not(unix))]
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %e, "cannot watch Ctrl-C");
            std::future::pending::<()>().await;
        }
    }
}

/// Print lines for the person who started the process. A closed standard
/// output (`yggd dev | head -1`) must not stop the server, so errors do not matter.
fn say(lines: &[String]) {
    let mut out = std::io::stdout().lock();
    for line in lines {
        let _ = writeln!(out, "{line}");
    }
    let _ = out.flush();
}

/// `yggd dev` and `yggd serve`: start, print how to connect, run until a signal.
pub async fn serve(cfg: &Config, mode: Mode, env: Env<'_>, when_empty: &WhenEmpty) -> Result<()> {
    let mut stop = StopSignal::watch()?;
    let running = tokio::select! {
        r = start(cfg, mode, env, when_empty) => r?,
        () = stop.recv() => {
            tracing::info!("stopped during the start");
            return Ok(());
        }
    };
    let mut lines = vec![
        "Yggdrasil is running.".to_string(),
        format!("  MCP endpoint: {}", running.mcp_url()),
    ];
    if let Some(actor) = &cfg.auth.dev_actor {
        lines.push(format!(
            "  Sign-in: none (dev mode); every request acts as {actor:?}"
        ));
    }
    if cfg.uses_local_files() {
        lines.push(format!("  Data: {}", cfg.data_dir.display()));
    }
    lines.push(
        "Add the MCP endpoint to your AI tool as a streamable HTTP server. Stop with Ctrl-C."
            .to_string(),
    );
    say(&lines);
    running.run_until(&mut stop).await
}

/// `yggd stdio`: MCP over standard input and output as one identity, with
/// the workers in the same process. Ends when standard input closes.
pub async fn stdio(cfg: &Config, actor: &str, env: Env<'_>, when_empty: &WhenEmpty) -> Result<()> {
    if actor.trim().is_empty() {
        return Err(Error::invalid("--as needs an identity"));
    }
    let mut stop = StopSignal::watch()?;
    let (slots, _lock) = tokio::select! {
        r = prepare(cfg, Mode::Stdio, env, when_empty, None) => r?,
        () = stop.recv() => return Ok(()),
    };
    if !cfg.connect.webhooks.is_empty() {
        tracing::warn!("yggd stdio opens no port, so the sources in connect.webhooks get nothing");
    }
    let connect = sources(cfg, &slots.engine, env)?;
    let cancel = CancellationToken::new();
    let mut workers = workers::spawn(&slots, &cfg.workers, &cancel);
    run_sources(cfg, &connect, &mut workers, &cancel);
    tracing::info!(actor, "serving MCP on standard input and output");
    let served = tokio::select! {
        r = ygg_mcp::serve_stdio(slots.engine.clone(), Actor::system(actor)) => r,
        () = stop.recv() => Ok(()),
    };
    cancel.cancel();
    let times = StopTimes::from_now(Duration::from_secs(cfg.workers.shutdown_seconds));
    let finished = finish(workers, &slots, times).await;
    served.and(finished)
}

/// The one-pass jobs of `yggd job`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Job {
    /// One pipeline pass.
    Pipeline,
    /// One merge bot pass.
    Review,
    /// One upkeep run.
    Upkeep,
    /// One red-team run.
    Redteam,
    /// Bring the store in line with the main branch.
    Sync {
        /// Also take a store that belongs to another tree. Cards that are not
        /// in this one leave it, so only a person can say this.
        take_over: bool,
    },
    /// One look at every source: poll the connectors and MCP servers that are
    /// due and read the drop folders.
    Connect,
    /// Change to the embedding model of the config, and make all search vectors
    /// that are missing.
    Reembed,
}

/// `yggd job`: one pass. Returns the report as JSON.
pub async fn job(cfg: &Config, which: Job, env: Env<'_>) -> Result<Value> {
    let (slots, _lock) = prepare(cfg, Mode::Job, env, &WhenEmpty::Refuse, Some(which)).await?;
    let e = &slots.engine;
    let out = match which {
        Job::Pipeline => e.run_pipeline().await.and_then(to_json),
        Job::Review => e.run_review().await.and_then(to_json),
        Job::Upkeep => {
            workers::record_start(e, "upkeep").await;
            e.run_upkeep().await.and_then(to_json)
        }
        Job::Redteam => {
            workers::record_start(e, "redteam").await;
            e.run_redteam().await.and_then(to_json)
        }
        Job::Sync { .. } => e.sync_all().await.map(|r| {
            json!({
                "applied": r.applied,
                "missing": r.missing.iter().map(|c| c.as_str()).collect::<Vec<_>>(),
                "removed": r.removed.iter().map(|c| c.as_str()).collect::<Vec<_>>(),
            })
        }),
        Job::Connect => match sources(cfg, e, env) {
            Ok(connect) => {
                connect.settle().await;
                to_json(connect.cycle().await)
            }
            Err(e) => Err(e),
        },
        Job::Reembed => reembed(e).await.and_then(to_json),
    };
    let times = StopTimes::from_now(Duration::from_secs(cfg.workers.shutdown_seconds));
    let finished = finish(JoinSet::new(), &slots, times).await;
    let out = out?;
    finished?;
    Ok(out)
}

/// This can take hours. A stop signal ends it after the current batch, and what
/// is made stays.
async fn reembed(engine: &Engine) -> Result<ReembedReport> {
    let mut stop = StopSignal::watch()?;
    let mut work = std::pin::pin!(engine.reembed());
    tokio::select! {
        done = &mut work => done,
        () = stop.recv() => {
            engine.stop_soon();
            work.await
        }
    }
}

fn to_json<T: serde::Serialize>(report: T) -> Result<Value> {
    Ok(serde_json::to_value(report)?)
}

/// Read a seed file: a YAML list of nodes. They are the top levels that the
/// organization fixes, so every node gets `fixed: true`, also when the file
/// leaves it out: else upkeep would remove a top level that is still empty.
pub fn load_seed(path: &Path) -> Result<Vec<NodeMeta>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Error::invalid(format!("cannot read the seed {}: {e}", path.display())))?;
    let mut nodes: Vec<NodeMeta> = serde_yaml_ng::from_str(&text)
        .map_err(|e| Error::invalid(format!("seed {}: {e}", path.display())))?;
    if nodes.is_empty() {
        return Err(Error::invalid(format!(
            "seed {}: the list of nodes is empty",
            path.display()
        )));
    }
    for node in &mut nodes {
        node.fixed = true;
    }
    Ok(nodes)
}

/// Read a policy folder: optional `levels.yaml`, `filters.yaml`,
/// `settings.yaml` and `connectors.yaml`. Other YAML files are refused, so
/// that a typo in a file name is not silently ignored.
pub fn load_policy_dir(dir: &Path) -> Result<BTreeMap<String, String>> {
    let entries = std::fs::read_dir(dir).map_err(|e| {
        Error::invalid(format!(
            "cannot read the policy folder {}: {e}",
            dir.display()
        ))
    })?;
    let mut out = BTreeMap::new();
    for entry in entries {
        let path = entry?.path();
        let ext = path.extension().and_then(|e| e.to_str());
        if !matches!(ext, Some("yaml" | "yml")) || !path.is_file() {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        if !POLICY_FILES.contains(&stem.as_str()) || ext != Some("yaml") {
            return Err(Error::invalid(format!(
                "policy folder: {} is not a policy file; use {}",
                path.display(),
                POLICY_FILES.map(|n| format!("{n}.yaml")).join(", ")
            )));
        }
        let text = std::fs::read_to_string(&path)?;
        out.insert(stem, text);
    }
    Ok(out)
}

/// `yggd init`: the first commit of the tree repository.
pub async fn init(
    cfg: &Config,
    organization: &str,
    seed: Vec<NodeMeta>,
    policy: &BTreeMap<String, String>,
    env: Env<'_>,
) -> Result<String> {
    if organization.trim().is_empty() {
        return Err(Error::invalid("--organization needs a name"));
    }
    ygg_http::install_crypto();
    cfg.validate(Mode::Init, env)?;
    let _lock = if cfg.uses_local_files() {
        Some(DataLock::acquire(&cfg.data_dir)?)
    } else {
        None
    };
    let slots = slots::build(cfg, env, Arc::new(SystemClock)).await?;
    let head = slots.engine.forge.head().await?;
    if let Some(head) = &head {
        check_tree(&*slots.engine.forge, head).await?;
        return Err(Error::Conflict(format!(
            "the tree repository is not empty: it has a tree already (main is at {head}); yggd init runs only once"
        )));
    }
    check_store(&slots.engine, None).await?;
    let commit = slots
        .engine
        .init_repo_with(organization, seed, policy)
        .await;
    let times = StopTimes::from_now(Duration::from_secs(cfg.workers.shutdown_seconds));
    let finished = finish(JoinSet::new(), &slots, times).await;
    let commit = commit?;
    finished?;
    Ok(commit)
}

/// `yggd check`: validate the config as for `yggd serve` and describe it.
/// The summary never holds a secret value.
pub fn check(cfg: &Config, env: Env<'_>) -> Result<String> {
    cfg.validate(Mode::Serve, env)?;
    let models = slots::models(cfg, env)?;
    let mut lines = vec![
        "The config is valid.".to_string(),
        format!("listen: {}", cfg.listen),
        format!(
            "public_url: {}",
            cfg.public_url.as_deref().unwrap_or("(none)")
        ),
        format!("allowed_hosts: {}", list(&cfg.allowed_hosts)),
        if cfg.uses_local_files() {
            format!("data_dir: {}", cfg.data_dir.display())
        } else {
            "data_dir: (not used)".to_string()
        },
        store_line(&cfg.store),
        queue_line(&cfg.queue),
        forge_line(&cfg.forge),
        format!("decider: {}", models.decider.id()),
        format!("confidential filter: {}", models.confidential.id()),
        format!("writer: {}", models.writer.id()),
        format!("embedder: {}", models.embedder.id()),
        format!(
            "reviewers: {}",
            list(
                &models
                    .reviewers
                    .values()
                    .map(|r| format!("{} ({}, {})", r.name, r.vendor, r.writer.id()))
                    .collect::<Vec<_>>()
            )
        ),
        format!(
            "auditor: {}",
            models
                .auditor
                .as_ref()
                .map(|r| format!("{} ({})", r.vendor, r.writer.id()))
                .unwrap_or_else(|| "off".into())
        ),
        format!(
            "speech to text: {}",
            slots::transcriber(cfg, env)?.map_or("off".into(), |t| t.id())
        ),
    ];
    let mut auth = Vec::new();
    if let Some(a) = &cfg.auth.dev_actor {
        auth.push(format!("dev_actor {a}"));
    }
    if !cfg.auth.tokens.is_empty() {
        auth.push(format!("{} static tokens", cfg.auth.tokens.len()));
    }
    if let Some(o) = &cfg.auth.oidc {
        auth.push(format!("oidc {}", o.issuer));
    }
    lines.push(format!("auth: {}", list(&auth)));
    lines.push(match &cfg.notifier {
        NotifierConfig::Log {} => "notifier: log".to_string(),
        // Only the host: the rest of the URL can hold a token.
        NotifierConfig::Webhook { url, .. } => format!(
            "notifier: webhook to {}",
            crate::notify::check_url(url)?
                .host_str()
                .unwrap_or_default()
        ),
    });
    let w = &cfg.workers;
    lines.push(if w.enabled {
        format!(
            "workers: pipeline {}, review {}s, upkeep {}s, red team {}s, flush {}s",
            w.pipeline_seconds
                .map(|s| format!("{s}s"))
                .unwrap_or_else(|| "per policy window".into()),
            w.review_seconds,
            w.upkeep_seconds,
            w.redteam_seconds,
            w.flush_seconds
        )
    } else {
        "workers: off (gateway only)".to_string()
    });
    let c = &cfg.connect;
    lines.push(format!("connector packages: {}", c.packages.display()));
    let hooks: Vec<String> = c.webhooks.iter().map(|w| w.source.clone()).collect();
    lines.push(format!("webhook sources: {}", list(&hooks)));
    let folders: Vec<String> = c
        .folders
        .iter()
        .map(|f| format!("{} ({})", f.source, f.path.display()))
        .collect();
    lines.push(format!("drop folders: {}", list(&folders)));
    // Only the host: the rest of the URL can hold a key.
    let host = |url: &str| {
        let url = url::Url::parse(url).ok();
        url.and_then(|u| u.host_str().map(String::from))
            .unwrap_or_default()
    };
    let servers: Vec<String> = c
        .mcp
        .iter()
        .map(|m| format!("{} ({} at {})", m.source, m.tool, host(&m.url)))
        .collect();
    lines.push(format!("MCP sources: {}", list(&servers)));
    let mut secrets = cfg.secret_envs();
    let mut warnings = cfg.warnings();
    for hook in &c.webhooks {
        let field = format!("connect.webhooks, {}", hook.source);
        for name in &hook.secret_env {
            // One of the two can be missing.
            if env(name).is_some_and(|v| !v.is_empty()) {
                secrets.push((field.clone(), name.clone()));
            } else {
                warnings.push(format!("{} is not set", variable(&field, name)));
            }
        }
    }
    let secrets: Vec<String> = secrets
        .into_iter()
        .map(|(field, name)| format!("{name} ({field})"))
        .collect();
    lines.push(format!("secrets, all set: {}", list(&secrets)));
    lines.extend(warnings.into_iter().map(|w| format!("warning: {w}")));
    Ok(lines.join("\n"))
}

fn list(items: &[String]) -> String {
    if items.is_empty() {
        "(none)".into()
    } else {
        items.join(", ")
    }
}

/// The store in the summary. The URL of the database can hold a password, so
/// only the name of its variable is shown.
fn store_line(store: &StoreConfig) -> String {
    let kind = store.kind();
    match store {
        StoreConfig::Memory { .. } => format!("store: {kind}"),
        StoreConfig::Postgres(c) => format!(
            "store: {kind}, URL in {}, schema {}, word search {}, at most {} connections",
            c.url_env,
            c.schema.as_deref().unwrap_or("(default)"),
            match c.word_search {
                WordSearch::Auto => "auto",
                WordSearch::Pgroonga => "pgroonga",
                WordSearch::Trgm => "trgm",
            },
            c.max_connections
        ),
    }
}

/// The queue in the summary. The config checks refuse a login in the URL.
fn queue_line(queue: &QueueConfig) -> String {
    let kind = queue.kind();
    match queue {
        QueueConfig::Embedded { .. } => format!("queue: {kind}"),
        QueueConfig::Nats(c) => format!(
            "queue: {kind} at {}, stream {}, consumer {}, login {}",
            c.url,
            c.stream,
            c.consumer,
            if c.token_env.is_some() {
                "with a token".to_string()
            } else if c.user_env.is_some() {
                "with user and password".to_string()
            } else if let Some(file) = &c.creds_file {
                format!("with {}", file.display())
            } else {
                "none".to_string()
            }
        ),
    }
}

/// The forge in the summary. The config checks refuse a login in the URL.
fn forge_line(forge: &ForgeConfig) -> String {
    let kind = forge.kind();
    let (url, owner, repo, branch) = match forge {
        ForgeConfig::Local { .. } => return format!("forge: {kind}"),
        ForgeConfig::Gitea(c) => (&c.url, &c.owner, &c.repo, &c.branch),
        ForgeConfig::GitHub(c) => (&c.api_url, &c.owner, &c.repo, &c.branch),
    };
    format!("forge: {kind} {owner}/{repo} at {url}, branch {branch}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ygg_core::card::CardVersion;

    #[test]
    fn the_address_in_use_decides_about_the_open_identity() {
        let addr = |s: &str| s.parse::<SocketAddr>().unwrap();
        for ok in ["127.0.0.1:1", "127.0.1.1:1", "[::1]:1"] {
            check_bound(true, addr(ok)).unwrap();
        }
        for public in ["0.0.0.0:1", "10.0.0.5:1", "[::]:1", "[2001:db8::1]:1"] {
            let err = check_bound(true, addr(public)).unwrap_err().to_string();
            assert!(err.contains("dev_actor"), "{err}");
            check_bound(false, addr(public)).unwrap();
        }
    }

    #[test]
    fn local_hosts_hold_the_address_and_the_name_in_the_config() {
        let hosts = |listen: &str, addr: &str| local_hosts(listen, addr.parse().unwrap());
        assert!(hosts("127.0.0.2:0", "127.0.0.2:9").contains(&"127.0.0.2".to_string()));
        assert!(hosts("devbox:7878", "127.0.1.1:7878").contains(&"devbox".to_string()));
        assert!(hosts("[::1]:7878", "[::1]:7878").contains(&"::1".to_string()));
    }

    /// What the log shows at a level: a notice, a line of the level info, and
    /// one of the level warn.
    fn shown(level: &str) -> [bool; 3] {
        #[derive(Clone, Default)]
        struct Lines(Arc<std::sync::Mutex<Vec<u8>>>);
        impl Write for Lines {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let lines = Lines::default();
        let to = lines.clone();
        let log = tracing_subscriber::fmt()
            .with_env_filter(log_filter(level))
            .with_writer(move || to.clone())
            .finish();
        let notice = ygg_core::ports::Notice {
            kind: "hold".into(),
            to: "payments".into(),
            title: "the notice".into(),
            detail: Value::Null,
        };
        tracing::subscriber::with_default(log, || {
            tracing::info!("some info");
            tracing::warn!("a warning");
            let told = ygg_core::ports::Notifier::notify(&ygg_core::ports::LogNotifier, notice);
            futures::executor::block_on(told);
        });
        let text = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
        ["the notice", "some info", "a warning"].map(|t| text.contains(t))
    }

    #[test]
    fn a_higher_log_level_does_not_hide_the_notices() {
        assert_eq!(shown("info"), [true, true, true]);
        assert_eq!(shown("warn"), [true, false, true]);
        assert_eq!(shown("error"), [true, false, false]);
        assert_eq!(shown("off"), [true, false, false]);
        assert_eq!(shown("warn,ygg_engine=debug"), [true, false, true]);
        // Only a filter that names them turns them off.
        assert_eq!(shown("info,notice=off"), [false, true, true]);
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn check_describes_the_config_without_secret_values() {
        let text = include_str!("../config.example.yaml");
        let cfg = Config::parse(text, Path::new("/srv")).unwrap();
        let value = ["very", "secret", "value"].join("-");
        let env = |n: &str| (n == "YGG_WEBHOOK_SECRET").then(|| value.clone());
        let summary = check(&cfg, &env).unwrap();
        assert!(summary.contains("store: memory"), "{summary}");
        assert!(summary.contains("YGG_WEBHOOK_SECRET"), "{summary}");
        assert!(summary.contains("1 static tokens"), "{summary}");
        assert!(!summary.contains(&value), "{summary}");
        assert!(!summary.contains(&"0".repeat(16)), "no token hashes either");
        let err = check(&cfg, &no_env).unwrap_err().to_string();
        assert!(err.contains("YGG_WEBHOOK_SECRET"), "{err}");
    }

    #[test]
    fn check_shows_the_servers_and_no_login() {
        let cfg = Config::parse(
            "auth: { dev_actor: dev }\nstore: { kind: postgres, url_env: ACME_DB, schema: memory }\nqueue: { kind: nats, url: 'tls://nats.example.com', token_env: ACME_NATS }\nforge: { kind: gitea, url: 'https://git.example.com', owner: acme, repo: tree, token_env: ACME_GIT }",
            Path::new("/srv"),
        )
        .unwrap();
        let value = ["very", "secret", "value"].join("-");
        let env = |n: &str| {
            Some(if n == "ACME_DB" {
                format!("postgres://ygg:{value}@db.example.com/ygg")
            } else {
                value.clone()
            })
        };
        let summary = check(&cfg, &env).unwrap();
        for part in [
            "data_dir: (not used)",
            "store: postgres, URL in ACME_DB, schema memory, word search auto, at most 10 connections",
            "queue: nats at tls://nats.example.com, stream YGG_EVENTS, consumer ygg-pipeline, login with a token",
            "forge: gitea acme/tree at https://git.example.com, branch main",
            "ACME_DB (store.url_env), ACME_NATS (queue.token_env), ACME_GIT (forge.token_env)",
        ] {
            assert!(summary.contains(part), "{part}: {summary}");
        }
        assert!(!summary.contains(&value), "{summary}");
        assert!(!summary.contains("db.example.com"), "{summary}");
    }

    #[test]
    fn check_shows_the_sources_and_no_signing_secret() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("drop")).unwrap();
        let cfg = Config::parse(
            "auth: { dev_actor: dev }\nconnect: { folders: [{ source: notes, path: drop }], webhooks: [{ source: tickets, secret_env: [ACME_NEW, ACME_OLD] }] }",
            dir.path(),
        )
        .unwrap();
        let value = ["signing", "words", "of", "acme"].join("-");
        let summary = check(&cfg, &|n: &str| (n == "ACME_NEW").then(|| value.clone())).unwrap();
        for part in [
            "webhook sources: tickets",
            "drop folders: notes (",
            "ACME_NEW (connect.webhooks, tickets)",
            "warning: the environment variable ACME_OLD (from connect.webhooks, tickets) is not set",
        ] {
            assert!(summary.contains(part), "{part}: {summary}");
        }
        assert_eq!(summary.matches("warning").count(), 1, "{summary}");
        assert!(!summary.contains(&value), "{summary}");
    }

    #[test]
    fn check_lists_model_ids_and_no_key() {
        let cfg = Config::parse(
            "auth: { dev_actor: dev }\nmodels: { writer: { kind: anthropic, model: example-model, api_key_env: ACME_KEY }, confidential: { kind: http-decide, url: 'http://decider.internal/decide', model: local-filter, self_hosted: true } }",
            Path::new("/srv"),
        )
        .unwrap();
        let value = ["very", "secret", "value"].join("-");
        let summary = check(&cfg, &|n: &str| (n == "ACME_KEY").then(|| value.clone())).unwrap();
        for part in [
            "writer: anthropic/example-model",
            "confidential filter: http-decide/local-filter",
            "embedder: baseline/hash-embedder",
            "ACME_KEY (models.writer.api_key_env)",
        ] {
            assert!(summary.contains(part), "{part}: {summary}");
        }
        assert!(!summary.contains(&value), "{summary}");
        let err = check(&cfg, &no_env).unwrap_err().to_string();
        assert!(err.contains("ACME_KEY"), "{err}");
    }

    #[test]
    fn policy_folders_take_only_policy_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "batch:\n  window_minutes: 0\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("README.md"), "notes").unwrap();
        let p = load_policy_dir(dir.path()).unwrap();
        assert_eq!(p.keys().collect::<Vec<_>>(), ["settings"]);
        std::fs::write(dir.path().join("level.yaml"), "levels: {}").unwrap();
        let err = load_policy_dir(dir.path()).unwrap_err().to_string();
        assert!(err.contains("level.yaml"), "{err}");
    }

    #[test]
    fn seed_files_are_lists_of_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("seed.yaml");
        std::fs::write(
            &file,
            "- { id: sales, title: Sales, summary: Deals and customers., fixed: true }\n- { id: build, title: Build, summary: Code and services. }\n",
        )
        .unwrap();
        let nodes = load_seed(&file).unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[0].id.as_str(), "sales");
        // `fixed` was left out for the second one. The seed is the fixed top level.
        assert!(nodes.iter().all(|n| n.fixed));
        std::fs::write(&file, "[]").unwrap();
        assert!(load_seed(&file).is_err());
        std::fs::write(&file, "- { id: x, titel: y }").unwrap();
        assert!(load_seed(&file).is_err());
    }

    #[tokio::test]
    async fn init_refuses_a_repository_that_is_not_empty() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::dev(dir.path(), "127.0.0.1:0", "dev");
        let mut policy = BTreeMap::new();
        policy.insert(
            "settings".to_string(),
            "batch:\n  window_minutes: 0\n".to_string(),
        );
        let commit = init(&cfg, "Acme", default_seed(), &policy, &no_env)
            .await
            .unwrap();
        assert_eq!(commit.len(), 40);
        let err = init(&cfg, "Acme", default_seed(), &policy, &no_env)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not empty"), "{err}");
        // The policy from the folder is in the tree: a job sees it.
        let (slots, _lock) = prepare(&cfg, Mode::Job, &no_env, &WhenEmpty::Refuse, None)
            .await
            .unwrap();
        assert_eq!(
            slots.engine.loaded().policy.settings.batch.window_minutes,
            0
        );
    }

    /// A config like that of `yggd dev`, with this embedding model.
    fn with_embedder(dir: &Path, embedder: &str) -> Config {
        let mut cfg = Config::dev(dir, "127.0.0.1:0", "dev");
        let text = format!("models: {{ {embedder} }}");
        cfg.models = Config::parse(&text, dir).unwrap().models;
        cfg
    }

    /// Nothing answers there.
    const OTHER: &str = "embedder: { kind: openai-compatible, base_url: 'http://127.0.0.1:9/v1', model: m, dim: 8 }";

    /// A server for the model of [`OTHER`].
    async fn other_model() -> String {
        use axum::Json;
        async fn embed(Json(body): Json<Value>) -> Json<Value> {
            let n = body["input"].as_array().unwrap().len();
            let one = |i| json!({ "index": i, "embedding": [1, 0, 0, 0, 0, 0, 0, 0] });
            Json(json!({ "data": (0..n).map(one).collect::<Vec<_>>() }))
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let app = axum::Router::new().route("/v1/embeddings", axum::routing::post(embed));
        tokio::spawn(async move { axum::serve(listener, app).await });
        OTHER.replace("127.0.0.1:9", &addr)
    }

    /// Give the store a card without a pull request.
    async fn add_text(cfg: &Config) {
        let acme = WhenEmpty::Initialize {
            organization: "Acme".into(),
        };
        let started = prepare(cfg, Mode::Dev, &no_env, &acme, None);
        let (slots, _lock) = started.await.unwrap();
        let content = ygg_store::testkit::content("t", "Timeout", "It is 10s");
        let vector = slots.engine.models.embedder.embed(&["10s".into()]).await;
        let version = CardVersion::staged(content, vector.unwrap().concat(), slots.engine.now());
        slots.engine.store.put_version(version).await.unwrap();
        slots.flush().await.unwrap();
    }

    async fn missing(slots: &Slots) -> u64 {
        let store = &slots.engine.store;
        store.count_without_vector().await.unwrap()
    }

    #[tokio::test]
    async fn only_the_job_and_dev_mode_take_another_embedding_model() {
        let dir = tempfile::tempdir().unwrap();
        let old = with_embedder(dir.path(), "");
        add_text(&old).await;
        let new = with_embedder(dir.path(), OTHER);

        let refuse = WhenEmpty::Refuse;
        let serve = start(&new, Mode::Serve, &no_env, &refuse).await.err();
        let sync = job(&new, Job::Sync { take_over: false }, &no_env);
        let pipeline = job(&new, Job::Pipeline, &no_env).await.err();
        for error in [serve, pipeline, sync.await.err()] {
            let error = error.unwrap().to_string();
            for words in [
                "baseline/hash-embedder",
                "openai-compatible/m (dim 8)",
                "stop all yggd processes and run yggd job reembed --config",
                "put the old model back",
            ] {
                assert!(error.contains(words), "{error}");
            }
        }
        // Nobody takes a model that does not answer.
        assert!(job(&new, Job::Reembed, &no_env).await.is_err());
        for mode in [Mode::Dev, Mode::Stdio] {
            let started = prepare(&new, mode, &no_env, &refuse, None).await;
            let error = started.err().unwrap().to_string();
            assert!(error.contains("openai-compatible/m: error"), "{error}");
        }
        let started = prepare(&old, Mode::Job, &no_env, &refuse, None);
        let (slots, lock) = started.await.unwrap();
        assert_eq!(missing(&slots).await, 0);
        workers::record_start(&slots.engine, "pipeline").await;
        slots.flush().await.unwrap();
        drop((slots, lock));

        let new = with_embedder(dir.path(), &other_model().await);
        let started = prepare(&new, Mode::Dev, &no_env, &refuse, None);
        let (slots, lock) = started.await.unwrap();
        assert_eq!(missing(&slots).await, 1);
        // The pipeline does not wait for its window.
        let last = workers::last_start(&slots.engine, "pipeline").await;
        assert_eq!(last.unwrap(), None);
        slots.flush().await.unwrap();
        drop((slots, lock));

        // Nobody takes it back without the job, also while no text has a vector.
        assert!(job(&old, Job::Review, &no_env).await.is_err());
        let report = job(&old, Job::Reembed, &no_env).await.unwrap();
        assert_eq!(report["made"], 1, "{report}");
        assert_eq!(report["before"], "openai-compatible/m (dim 8)");
        assert!(job(&old, Job::Review, &no_env).await.is_ok());
    }

    #[tokio::test]
    async fn a_store_without_cards_takes_another_embedding_model() {
        let dir = tempfile::tempdir().unwrap();
        let old = with_embedder(dir.path(), "");
        let policy = BTreeMap::new();
        init(&old, "Acme", default_seed(), &policy, &no_env)
            .await
            .unwrap();
        for cfg in [&old, &with_embedder(dir.path(), OTHER)] {
            job(cfg, Job::Review, &no_env).await.unwrap();
        }
    }

    #[tokio::test]
    async fn jobs_refuse_an_empty_tree_and_a_locked_folder() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::dev(dir.path(), "127.0.0.1:0", "dev");
        let err = job(&cfg, Job::Pipeline, &no_env).await.unwrap_err();
        assert!(err.to_string().contains("yggd init"), "{err}");
        let err = start(&cfg, Mode::Serve, &no_env, &WhenEmpty::Refuse)
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("yggd init"), "{err}");
        let err = stdio(&cfg, "dev", &no_env, &WhenEmpty::Refuse)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("yggd init"), "{err}");
        init(&cfg, "Acme", default_seed(), &BTreeMap::new(), &no_env)
            .await
            .unwrap();
        // A held lock stops a job on the same folder.
        let lock = DataLock::acquire(&cfg.data_dir).unwrap();
        let err = job(&cfg, Job::Review, &no_env).await.unwrap_err();
        assert!(err.to_string().contains("another yggd process"), "{err}");
        drop(lock);
        let report = job(&cfg, Job::Review, &no_env).await.unwrap();
        assert_eq!(report["merged"], json!([]));
    }
}
