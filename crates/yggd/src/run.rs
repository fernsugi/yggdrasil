//! Entry points: dev, serve, stdio, job, init, check.

use crate::config::{Config, Env, Kind, LogConfig, LogFormat, Mode, NotifierConfig};
use crate::slots::{self, DataLock, Slots};
use crate::workers;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use ygg_core::policy::POLICY_FILES;
use ygg_core::ports::SystemClock;
use ygg_core::tree::NodeMeta;
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Engine, default_seed};
use ygg_mcp::{Auth, HttpConfig};

/// Set up logging. Logs always go to standard error, because standard
/// output is the MCP channel of `yggd stdio` and the report of `yggd job`.
/// `RUST_LOG` wins over the configured level. A second call does nothing.
pub fn init_logging(cfg: &LogConfig) {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(&cfg.level))
        .unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    let _ = match cfg.format {
        LogFormat::Text => builder.try_init(),
        LogFormat::Json => builder.json().try_init(),
    };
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

/// Check the config, lock the data directory, build the slots, and load the
/// tree. Every process that runs the engine starts here.
async fn prepare(
    cfg: &Config,
    mode: Mode,
    env: Env<'_>,
    when_empty: &WhenEmpty,
) -> Result<(Slots, Option<DataLock>)> {
    ygg_http::install_crypto();
    cfg.validate(mode, env)?;
    let lock = if cfg.uses_local_files() {
        Some(DataLock::acquire(&cfg.data_dir)?)
    } else {
        None
    };
    let slots = slots::build(cfg, env, Arc::new(SystemClock))?;
    if slots.engine.forge.head().await?.is_none() {
        match when_empty {
            WhenEmpty::Initialize { organization } => {
                let commit = slots.engine.init_repo(organization, default_seed()).await?;
                tracing::info!(commit = %commit, organization = %organization, "initialized a new tree");
            }
            WhenEmpty::Refuse => {
                return Err(Error::invalid(
                    "the tree repository is empty: run yggd init --config <file> --organization <name> first",
                ));
            }
        }
    }
    slots.engine.start().await?;
    Ok((slots, lock))
}

/// A running gateway with its workers.
pub struct Running {
    /// The address the gateway listens on (with the real port when the
    /// config asked for port 0).
    pub addr: SocketAddr,
    /// The engine.
    pub engine: Arc<Engine>,
    cancel: CancellationToken,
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
    let (slots, lock) = prepare(cfg, mode, env, when_empty).await?;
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
    let cancel = CancellationToken::new();
    let app = ygg_mcp::router(
        slots.engine.clone(),
        auth,
        HttpConfig {
            allowed_hosts: cfg.allowed_hosts.clone(),
            public_url: cfg.public_url.clone(),
        },
        cancel.child_token(),
    );
    let stop = cancel.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });
    let workers = workers::spawn(&slots, &cfg.workers, &cancel);
    tracing::info!(%addr, "the gateway is listening");
    Ok(Running {
        addr,
        engine: slots.engine.clone(),
        cancel,
        server: Some(server),
        workers,
        slots,
        limit: Duration::from_secs(cfg.workers.shutdown_seconds),
        _lock: lock,
    })
}

impl Running {
    /// The MCP endpoint.
    pub fn mcp_url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    /// Run until SIGINT or SIGTERM (Ctrl-C on other systems), then shut down.
    /// Fails when the server stops by itself.
    pub async fn run_until_signal(mut self) -> Result<()> {
        let mut server = self.server.take().expect("the server runs");
        let early = tokio::select! {
            r = shutdown_signal() => { r?; None }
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

    /// Stop: cancel the MCP service, let each worker finish its current
    /// pass, drain the notifier, flush the store. `workers.shutdown_seconds`
    /// limits the wait.
    pub async fn shutdown(mut self) -> Result<()> {
        let deadline = Instant::now() + self.limit;
        self.cancel.cancel();
        if let Some(server) = self.server.take() {
            match tokio::time::timeout_at(deadline, server).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => tracing::warn!(error = %e, "the server ended with an error"),
                Ok(Err(e)) => tracing::warn!(error = %e, "the server task failed"),
                Err(_) => {
                    tracing::warn!("open connections did not close before the shutdown limit")
                }
            }
        }
        finish(self.workers, &self.slots, deadline).await
    }
}

/// Wait for the workers, drain the notifier and flush the store, until `deadline`.
async fn finish(mut workers: JoinSet<()>, slots: &Slots, deadline: Instant) -> Result<()> {
    let waited = tokio::time::timeout_at(deadline, async {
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
    }
    let left = deadline.saturating_duration_since(Instant::now());
    slots
        .notifier
        .drain(left.max(Duration::from_millis(100)))
        .await;
    slots.flush().await?;
    tracing::info!("stopped");
    Ok(())
}

/// Wait for SIGINT or SIGTERM (Ctrl-C on systems without Unix signals).
pub async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())
            .map_err(|e| Error::internal(format!("cannot watch SIGTERM: {e}")))?;
        let mut int = signal(SignalKind::interrupt())
            .map_err(|e| Error::internal(format!("cannot watch SIGINT: {e}")))?;
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .map_err(|e| Error::internal(format!("cannot watch Ctrl-C: {e}")))
    }
}

/// `yggd dev` and `yggd serve`: start, print how to connect, run until a signal.
pub async fn serve(cfg: &Config, mode: Mode, env: Env<'_>, when_empty: &WhenEmpty) -> Result<()> {
    let running = start(cfg, mode, env, when_empty).await?;
    println!("Yggdrasil is running.");
    println!("  MCP endpoint: {}", running.mcp_url());
    if let Some(actor) = &cfg.auth.dev_actor {
        println!("  Sign-in: none (dev mode); every request acts as {actor:?}");
    }
    println!("  Data: {}", cfg.data_dir.display());
    println!("Add the MCP endpoint to your AI tool as a streamable HTTP server. Stop with Ctrl-C.");
    running.run_until_signal().await
}

/// `yggd stdio`: MCP over standard input and output as one identity, with
/// the workers in the same process. Ends when standard input closes.
pub async fn stdio(cfg: &Config, actor: &str, env: Env<'_>, when_empty: &WhenEmpty) -> Result<()> {
    if actor.trim().is_empty() {
        return Err(Error::invalid("--as needs an identity"));
    }
    let (slots, _lock) = prepare(cfg, Mode::Stdio, env, when_empty).await?;
    let cancel = CancellationToken::new();
    let workers = workers::spawn(&slots, &cfg.workers, &cancel);
    tracing::info!(actor, "serving MCP on standard input and output");
    let served = tokio::select! {
        r = ygg_mcp::serve_stdio(slots.engine.clone(), Actor::system(actor)) => r,
        r = shutdown_signal() => r,
    };
    cancel.cancel();
    let deadline = Instant::now() + Duration::from_secs(cfg.workers.shutdown_seconds);
    let finished = finish(workers, &slots, deadline).await;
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
    Sync,
}

/// `yggd job`: one pass. Returns the report as JSON.
pub async fn job(cfg: &Config, which: Job, env: Env<'_>) -> Result<Value> {
    let (slots, _lock) = prepare(cfg, Mode::Job, env, &WhenEmpty::Refuse).await?;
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
        Job::Sync => e.sync().await.map(|r| {
            json!({
                "applied": r.applied,
                "missing": r.missing.iter().map(|c| c.as_str()).collect::<Vec<_>>(),
            })
        }),
    };
    let deadline = Instant::now() + Duration::from_secs(cfg.workers.shutdown_seconds);
    let finished = finish(JoinSet::new(), &slots, deadline).await;
    let out = out?;
    finished?;
    Ok(out)
}

fn to_json<T: serde::Serialize>(report: T) -> Result<Value> {
    Ok(serde_json::to_value(report)?)
}

/// Read a seed file: a YAML list of nodes (the fixed top levels).
pub fn load_seed(path: &Path) -> Result<Vec<NodeMeta>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Error::invalid(format!("cannot read the seed {}: {e}", path.display())))?;
    let nodes: Vec<NodeMeta> = serde_yaml_ng::from_str(&text)
        .map_err(|e| Error::invalid(format!("seed {}: {e}", path.display())))?;
    if nodes.is_empty() {
        return Err(Error::invalid(format!(
            "seed {}: the list of nodes is empty",
            path.display()
        )));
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
    let slots = slots::build(cfg, env, Arc::new(SystemClock))?;
    if let Some(head) = slots.engine.forge.head().await? {
        return Err(Error::Conflict(format!(
            "the tree repository is not empty (main is at {head}); yggd init runs only once"
        )));
    }
    let commit = slots
        .engine
        .init_repo_with(organization, seed, policy)
        .await;
    let deadline = Instant::now() + Duration::from_secs(cfg.workers.shutdown_seconds);
    let finished = finish(JoinSet::new(), &slots, deadline).await;
    let commit = commit?;
    finished?;
    Ok(commit)
}

/// `yggd check`: validate the config as for `yggd serve` and describe it.
/// The summary never holds a secret value.
pub fn check(cfg: &Config, env: Env<'_>) -> Result<String> {
    cfg.validate(Mode::Serve, env)?;
    let mut lines = vec![
        "The config is valid.".to_string(),
        format!("listen: {}", cfg.listen),
        format!(
            "public_url: {}",
            cfg.public_url.as_deref().unwrap_or("(none)")
        ),
        format!("allowed_hosts: {}", list(&cfg.allowed_hosts)),
        format!("data_dir: {}", cfg.data_dir.display()),
        format!("store: {}", kind(&cfg.store)),
        format!("queue: {}", kind(&cfg.queue)),
        format!("forge: {}", kind(&cfg.forge)),
        format!(
            "models: decider {}, confidential {}, writer {}, embedder {}",
            kind(&cfg.models.decider),
            kind(&cfg.models.confidential),
            kind(&cfg.models.writer),
            kind(&cfg.models.embedder)
        ),
        format!(
            "reviewers: {}",
            list(
                &cfg.models
                    .reviewers
                    .iter()
                    .map(|(n, r)| format!("{n} ({}, {})", r.vendor, kind(&r.writer)))
                    .collect::<Vec<_>>()
            )
        ),
        format!(
            "auditor: {}",
            cfg.models
                .auditor
                .as_ref()
                .map(|r| format!("{} ({})", r.vendor, kind(&r.writer)))
                .unwrap_or_else(|| "off".into())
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
        NotifierConfig::Webhook {
            url, secret_env, ..
        } => format!("notifier: webhook {url} (secret from ${secret_env}, set)"),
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
    Ok(lines.join("\n"))
}

fn list(items: &[String]) -> String {
    if items.is_empty() {
        "(none)".into()
    } else {
        items.join(", ")
    }
}

fn kind(v: &impl Kind) -> &'static str {
    v.kind()
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(!summary.contains("2c26b46b"), "no token hashes either");
        let err = check(&cfg, &no_env).unwrap_err().to_string();
        assert!(err.contains("YGG_WEBHOOK_SECRET"), "{err}");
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
        let (slots, _lock) = prepare(&cfg, Mode::Job, &no_env, &WhenEmpty::Refuse)
            .await
            .unwrap();
        assert_eq!(
            slots.engine.loaded().policy.settings.batch.window_minutes,
            0
        );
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
