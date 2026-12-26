//! The config of all connector parts, and the one entry point that runs them.
//!
//! `connect.example.yaml` in this crate shows every field. The policy (which
//! connectors are allowed) is not here: it lives in the tree repository.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use ygg_core::event::is_slug;
use ygg_core::ports::Transcriber;
use ygg_core::{Error, Result};
use ygg_engine::{CONNECTOR_STATE, Engine};

use crate::folder::{DropFolder, FOLDER, Folder, FolderReport, charset};
use crate::ingest::RESERVED_SOURCES;
use crate::limits::Limits;
use crate::mcp::{MCP, McpReader, McpReport, McpSource};
use crate::receiver::{Receiver, WEBHOOK, WebhookSource, signing_secrets};
use crate::runner::{PollReport, Runner, RunnerConfig};
use crate::sandbox::{Sandbox, SandboxConfig};
use crate::secrets::{ChainSecrets, DEFAULT_ENV_PREFIX, DirSecrets, EnvSecrets, SecretSource};

/// The connector part of the deployment config. Secrets are never in it,
/// only the names of environment variables.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConnectConfig {
    /// The folder with the package files of the WASM connectors. The
    /// allowlist in the tree repository says which of them run.
    pub packages: PathBuf,
    /// Where the WASM connectors get their secrets from.
    pub secrets: SecretsConfig,
    /// Limits for one call into a WASM connector.
    pub limits: Limits,
    /// Let WASM connectors use plain http to this machine. For tests and
    /// development only.
    pub allow_http_loopback: bool,
    /// Poll and webhook settings of the WASM connectors.
    pub runner: RunnerConfig,
    /// Sources that send events to `POST /ingest/<source>`.
    pub webhooks: Vec<WebhookSource>,
    /// Folders where files are dropped.
    pub folders: Vec<DropFolder>,
    /// MCP servers that are read like a connector.
    pub mcp: Vec<McpSource>,
}

impl Default for ConnectConfig {
    fn default() -> Self {
        let runner = RunnerConfig::default();
        Self {
            packages: runner.packages.clone(),
            secrets: SecretsConfig::default(),
            limits: Limits::default(),
            allow_http_loopback: false,
            runner,
            webhooks: Vec::new(),
            folders: Vec::new(),
            mcp: Vec::new(),
        }
    }
}

/// Where the WASM connectors get their secrets from. The folder is asked
/// first, then the environment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SecretsConfig {
    /// The secret `NAME` is in the environment variable `<env_prefix>NAME`.
    /// It cannot be empty: a connector must not reach the other variables.
    pub env_prefix: String,
    /// A folder with one file per secret, for a vault agent or container
    /// secrets.
    pub dir: Option<PathBuf>,
}

impl Default for SecretsConfig {
    fn default() -> Self {
        Self {
            env_prefix: DEFAULT_ENV_PREFIX.into(),
            dir: None,
        }
    }
}

impl SecretsConfig {
    fn source(&self) -> Arc<dyn SecretSource> {
        let env = Arc::new(EnvSecrets::new(self.env_prefix.clone()));
        match &self.dir {
            None => env,
            Some(dir) => Arc::new(ChainSecrets(vec![
                Arc::new(DirSecrets::new(dir.clone())),
                env,
            ])),
        }
    }
}

/// Longest time that files of a drop folder can stay, about 27 years.
const MAX_KEEP_DAYS: u32 = 10_000;

impl ConnectConfig {
    /// Check everything that does not need the environment.
    pub fn validate(&self) -> Result<()> {
        let bad = |text: String| Err(Error::invalid(format!("connect: {text}")));
        if self.secrets.env_prefix.is_empty() {
            return bad("secrets.env_prefix cannot be empty".into());
        }
        let hooks = self.webhooks.iter().map(|w| (&w.source, &w.team));
        let folders = self.folders.iter().map(|f| (&f.source, &f.team));
        let mcp = self.mcp.iter().map(|m| (&m.source, &m.team));
        let mut names = BTreeSet::new();
        for (source, team) in hooks.chain(folders).chain(mcp) {
            if !is_slug(source) || RESERVED_SOURCES.contains(&source.as_str()) {
                return bad(format!(
                    "the source {source:?} is reserved or is not a slug of a-z, 0-9, '-', '_' or '.'"
                ));
            }
            if !names.insert(source) {
                return bad(format!("the source {source:?} is there twice"));
            }
            if let Some(team) = team
                && !is_slug(team)
            {
                return bad(format!("the team {team:?} of {source:?} is not a slug"));
            }
        }
        for w in &self.webhooks {
            if w.max_body_bytes == 0 || w.max_events == 0 || w.window_seconds == 0 {
                return bad(format!("a limit of the webhook {:?} is 0", w.source));
            }
        }
        let mut paths = BTreeSet::new();
        for f in &self.folders {
            if f.keep_days > MAX_KEEP_DAYS {
                return bad(format!(
                    "keep_days of the folder {:?} can be {MAX_KEEP_DAYS} at most; 0 keeps the files",
                    f.source
                ));
            }
            if f.max_file_bytes == 0 || f.max_events == 0 {
                return bad(format!("a limit of the folder {:?} is 0", f.source));
            }
            charset(f.charset.as_deref())?;
            if !paths.insert(&f.path) {
                return bad(format!("{} is used by two folders", f.path.display()));
            }
        }
        for m in &self.mcp {
            if let Err(e) = m.validate() {
                return bad(format!("the MCP source {:?}: {e}", m.source));
            }
        }
        Ok(())
    }

    /// Check that the environment has the signing secrets of the webhook
    /// sources and the tokens of the MCP sources. An error names the
    /// variable, never the value.
    pub fn check_secrets(&self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        signing_secrets(&self.webhooks, &env)?;
        self.mcp.iter().try_for_each(|m| m.check_token(&env))
    }

    /// Make relative paths relative to `base`, for example the folder of
    /// the config file.
    pub fn resolve_paths(&mut self, base: &Path) {
        let folders = self.folders.iter_mut().map(|f| &mut f.path);
        for path in std::iter::once(&mut self.packages)
            .chain(self.secrets.dir.as_mut())
            .chain(folders)
        {
            // An absolute path stays as it is.
            *path = base.join(&path);
        }
    }
}

/// All connector parts of one process.
pub struct Connect {
    engine: Arc<Engine>,
    runner: Arc<Runner>,
    receiver: Arc<Receiver>,
    folders: Vec<Arc<Folder>>,
    mcp: Vec<Arc<McpReader>>,
}

/// What one pass over everything did.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ConnectReport {
    /// WASM connectors that ran or were refused.
    pub connectors: Vec<PollReport>,
    /// The drop folders.
    pub folders: Vec<FolderReport>,
    /// The MCP sources.
    pub mcp: Vec<McpReport>,
}

impl Connect {
    /// Build all parts. The signing secrets and the tokens of the MCP
    /// sources come from the environment.
    pub fn new(engine: Arc<Engine>, config: ConnectConfig) -> Result<Self> {
        Self::with_env(engine, config, |name| std::env::var(name).ok())
    }

    /// Like [`Connect::new`], with another way to look up the signing
    /// secrets of the webhook sources and the tokens of the MCP sources.
    pub fn with_env(
        engine: Arc<Engine>,
        config: ConnectConfig,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        config.validate()?;
        let sandbox = Sandbox::new(
            SandboxConfig {
                limits: config.limits,
                allow_http_loopback: config.allow_http_loopback,
            },
            config.secrets.source(),
        )?;
        let hooks = config.webhooks.iter().map(|w| &w.source);
        let folders = config.folders.iter().map(|f| &f.source);
        let mcp = config.mcp.iter().map(|m| &m.source);
        let runner = RunnerConfig {
            packages: config.packages,
            other_sources: hooks.chain(folders).chain(mcp).cloned().collect(),
            ..config.runner
        };
        Ok(Self {
            runner: Runner::new(engine.clone(), Arc::new(sandbox), runner),
            receiver: Arc::new(Receiver::new(engine.clone(), &config.webhooks, &env)?),
            folders: config
                .folders
                .into_iter()
                .map(|f| Folder::new(engine.clone(), f).map(Arc::new))
                .collect::<Result<_>>()?,
            mcp: config
                .mcp
                .into_iter()
                .map(|m| McpReader::new(engine.clone(), m, &env).map(Arc::new))
                .collect::<Result<_>>()?,
            engine,
        })
    }

    /// Read recordings in the drop folders with this speech-to-text model.
    /// Without one they are bad files.
    pub fn with_transcriber(mut self, transcriber: &Arc<dyn Transcriber>) -> Self {
        for folder in &mut self.folders {
            if let Some(folder) = Arc::get_mut(folder) {
                folder.set_transcriber(transcriber.clone());
            }
        }
        self
    }

    /// The routes `POST /ingest/{source}` and
    /// `POST /connectors/{name}/webhook`. Merge them into the router of the
    /// gateway, outside its sign-in: signatures are the sign-in here.
    pub fn router(&self) -> Router {
        self.receiver
            .clone()
            .router()
            .merge(crate::webhook::router(self.runner.clone()))
    }

    /// The runner of the WASM connectors.
    pub fn runner(&self) -> &Arc<Runner> {
        &self.runner
    }

    /// One pass: poll every WASM connector and MCP source that is due and
    /// look at every folder once.
    pub async fn cycle(&self) -> ConnectReport {
        let mut report = ConnectReport {
            connectors: self.runner.cycle().await,
            ..Default::default()
        };
        let never = CancellationToken::new();
        for folder in &self.folders {
            report.folders.push(folder.cycle(&never).await);
        }
        // At the same time: a slow server must not hold up the others.
        report.mcp = join_all(self.mcp.iter().map(|m| m.cycle(&never))).await;
        report
    }

    /// Wait until the files that came into the folders just now are settled,
    /// so that one [`Connect::cycle`] takes them.
    pub async fn settle(&self) {
        join_all(self.folders.iter().map(|f| f.settle())).await;
    }

    /// Show the webhook sources, folders and MCP sources of the config in
    /// `health`, and drop the rows of the ones that are gone.
    async fn announce(&self) -> Result<()> {
        self.receiver.announce().await?;
        for folder in &self.folders {
            folder.announce().await?;
        }
        for source in &self.mcp {
            source.announce().await?;
        }
        let known: BTreeSet<String> = self
            .receiver
            .keys()
            .chain(self.folders.iter().map(|f| f.key()))
            .chain(self.mcp.iter().map(|m| m.key()))
            .collect();
        let store = &self.engine.store;
        for (key, row) in store.kv_list(CONNECTOR_STATE).await? {
            let ours = [WEBHOOK, FOLDER, MCP]
                .iter()
                .any(|kind| row.get("type").and_then(Value::as_str) == Some(kind));
            if ours && !known.contains(&key) {
                store.kv_delete(CONNECTOR_STATE, &key).await?;
            }
        }
        Ok(())
    }

    /// Run until `cancel`. Each running call or file is finished first (a
    /// poll of a WASM connector gets `runner.shutdown_grace`). A call to an
    /// MCP server is given up and made again after the next start.
    pub async fn run(&self, cancel: CancellationToken) {
        if let Err(e) = self.announce().await {
            tracing::warn!(error = %e, "cannot save the state of the sources");
        }
        let mut set = JoinSet::new();
        set.spawn(self.runner.clone().run(cancel.clone()));
        for folder in &self.folders {
            let (folder, cancel) = (folder.clone(), cancel.clone());
            set.spawn(async move { folder.run(cancel).await });
        }
        for source in &self.mcp {
            let (source, cancel) = (source.clone(), cancel.clone());
            set.spawn(async move { source.run(cancel).await });
        }
        while let Some(ended) = set.join_next().await {
            if let Err(e) = ended {
                tracing::error!(error = %e, "a connector worker stopped");
            }
        }
    }
}

/// The connector parts that run in the background.
pub struct Running {
    /// The routes to merge into the router of the gateway.
    pub router: Router,
    /// The parts, for example for `runner().state(..)`.
    pub connect: Arc<Connect>,
    /// Ends after the cancel, when the running calls are finished. Wait for
    /// it before the store is closed.
    pub task: tokio::task::JoinHandle<()>,
}

/// Build all connector parts and run them in the background until `cancel`.
/// Fails at once when the config is wrong or a signing secret or a token is
/// missing.
pub fn start(
    engine: Arc<Engine>,
    config: ConnectConfig,
    cancel: CancellationToken,
) -> Result<Running> {
    Ok(Connect::new(engine, config)?.spawn(cancel))
}

impl Connect {
    /// Run in the background until `cancel`.
    pub fn spawn(self, cancel: CancellationToken) -> Running {
        let connect = Arc::new(self);
        let worker = connect.clone();
        Running {
            router: connect.router(),
            connect,
            task: tokio::spawn(async move { worker.run(cancel).await }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::People;
    use ygg_core::event::EventKind;

    const EXAMPLE: &str = include_str!("../connect.example.yaml");

    #[test]
    fn the_example_file_is_valid() {
        let c: ConnectConfig = serde_yaml_ng::from_str(EXAMPLE).unwrap();
        c.validate().unwrap();
        assert_eq!(c.webhooks[0].secret_env.len(), 2);
        assert_eq!(c.webhooks[0].kind, Some(EventKind::Ticket));
        assert_eq!(c.webhooks[1].people, People::Mapped);
        assert_eq!(c.folders[0].settle_seconds, 5);
        assert_eq!(c.folders[1].charset.as_deref(), Some("shift_jis"));
        let mcp = &c.mcp[0];
        assert_eq!(mcp.arguments["updated_since"], "{since}");
        assert_eq!(mcp.next.as_deref(), Some("/next_cursor"));
        assert_eq!(mcp.fields.id.0, ["/id", "/version"]);
        assert_eq!(mcp.fields.time.0, ["/updated_at"]);
        assert_eq!(mcp.since.unwrap().timestamp(), 1_767_225_600);
        // The values in the example for whole sections are the defaults.
        assert_eq!(c.limits, Limits::default());
        assert_eq!(c.runner, RunnerConfig::default());
        let short = "{ source: a, url: u, tool: t, fields: { id: /i, time: /t, content: /c } }";
        let short: McpSource = serde_yaml_ng::from_str(short).unwrap();
        assert_eq!(
            McpSource {
                kind: short.kind,
                people: short.people,
                poll_seconds: short.poll_seconds,
                max_pages: short.max_pages,
                timeout_seconds: short.timeout_seconds,
                max_response_bytes: short.max_response_bytes,
                ..mcp.clone()
            },
            *mcp
        );
    }

    #[test]
    fn an_empty_config_is_valid_and_unknown_fields_are_not() {
        let c: ConnectConfig = serde_yaml_ng::from_str("{}").unwrap();
        assert_eq!(c, ConnectConfig::default());
        c.validate().unwrap();
        for text in [
            "webhook: []",
            "runner: { packages: x }",
            "webhooks: [{ source: a, secret_env: [A], secret: x }]",
            "folders: [{ source: a, path: b, watch: true }]",
            "mcp: [{ source: a, url: u, tool: t, fields: { id: /i, time: /t } }]",
            "mcp: [{ source: a, url: u, tool: t, fields: { id: /i, time: /t, content: 5 } }]",
            "mcp: [{ source: a, url: u, tool: t, fields: { id: /i, time: /t, content: /c, x: /x } }]",
            "mcp: [{ source: a, url: u, tool: t, token: x, fields: { id: /i, time: /t, content: /c } }]",
            "mcp: [{ source: a, url: u, tool: t, since: soon, fields: { id: /i, time: /t, content: /c } }]",
        ] {
            assert!(
                serde_yaml_ng::from_str::<ConnectConfig>(text).is_err(),
                "{text}"
            );
        }
    }

    #[test]
    fn wrong_values_are_refused() {
        for (text, want) in [
            ("secrets: { env_prefix: '' }", "env_prefix"),
            ("folders: [{ source: harness, path: a }]", "reserved"),
            ("folders: [{ source: Notes, path: a }]", "slug"),
            ("folders: [{ source: a, path: a, team: A B }]", "team"),
            (
                "folders: [{ source: a, path: a, charset: klingon }]",
                "charset",
            ),
            (
                "folders: [{ source: a, path: a }, { source: b, path: a }]",
                "two folders",
            ),
            (
                "{ folders: [{ source: a, path: a }], webhooks: [{ source: a, secret_env: [A] }] }",
                "twice",
            ),
            (
                "webhooks: [{ source: a, secret_env: [A] }, { source: a, secret_env: [B] }]",
                "twice",
            ),
            (
                "folders: [{ source: a, path: a }, { source: a, path: b }]",
                "twice",
            ),
            (
                "webhooks: [{ source: a, secret_env: [A], max_body_bytes: 0 }]",
                "limit",
            ),
        ] {
            let c: ConnectConfig = serde_yaml_ng::from_str(text).unwrap();
            let e = c.validate().unwrap_err().to_string();
            assert!(e.contains(want), "{text}: {e}");
        }
    }

    #[test]
    fn wrong_mcp_sources_are_refused_with_their_name() {
        let good = "source: acme-wiki, url: 'https://mcp.example.com/mcp', tool: list_pages, \
                    fields: { id: /id, time: /time, content: /text }";
        for (from, to, want) in [
            ("source: acme-wiki", "source: Wiki", "slug"),
            ("source: acme-wiki", "source: harness", "reserved"),
            ("tool: list_pages", "tool: t, team: A B", "team"),
            ("https://", "http://", "https"),
            ("https://", "http://localhost.", "https"),
            ("https://", "ftp://", "https"),
            ("https://", "", "url"),
            ("https://", "https://me:pw@", "token_env"),
            ("tool: list_pages", "tool: ''", "tool"),
            ("tool: list_pages", "tool: t, poll_seconds: 0", "limit"),
            ("tool: list_pages", "tool: t, max_pages: 0", "limit"),
            ("tool: list_pages", "tool: t, timeout_seconds: 0", "limit"),
            (
                "tool: list_pages",
                "tool: t, max_response_bytes: 0",
                "limit",
            ),
            ("id: /id", "id: []", "fields.id"),
            ("time: /time", "time: []", "fields.time"),
            ("content: /text", "content: [/a, text]", "\"text\""),
            ("tool: list_pages", "tool: t, items: pages", "\"pages\""),
            ("tool: list_pages", "tool: t, next: /next", "{cursor}"),
            (
                "tool: list_pages",
                "tool: t, arguments: { c: '{cursor}' }",
                "next",
            ),
            ("tool: list_pages", "tool: t, since: 2026-01-01", "{since}"),
        ] {
            let text = format!("mcp: [{{ {} }}]", good.replacen(from, to, 1));
            let c: ConnectConfig = serde_yaml_ng::from_str(&text).unwrap();
            let e = c.validate().unwrap_err().to_string();
            assert!(e.contains(want), "{text}: {e}");
            assert!(e.contains(&c.mcp[0].source), "{text}: {e}");
        }
        for text in [
            format!("mcp: [{{ {good} }}]"),
            // `http` works to this machine.
            format!("mcp: [{{ {good} }}]")
                .replace("https://mcp.example.com", "http://127.0.0.1:8080"),
            // The two values can be anywhere in the arguments.
            format!(
                "mcp: [{{ {good}, next: /n, since: 2026-01-01, \
                 arguments: {{ filter: {{ from: '{{since}}' }}, page: ['{{cursor}}'] }} }}]"
            ),
        ] {
            let c: ConnectConfig = serde_yaml_ng::from_str(&text).unwrap();
            c.validate().unwrap();
        }
        let twice = "{ folders: [{ source: a, path: a }], mcp: [{ source: a, url: 'https://a.example.com', \
                     tool: t, fields: { id: /id, time: /time, content: /text } }] }";
        let c: ConnectConfig = serde_yaml_ng::from_str(twice).unwrap();
        assert!(c.validate().unwrap_err().to_string().contains("twice"));
    }

    #[test]
    fn relative_paths_start_at_the_base() {
        let mut c: ConnectConfig =
            serde_yaml_ng::from_str("{ packages: p, folders: [{ source: a, path: /srv/a }] }")
                .unwrap();
        c.resolve_paths(Path::new("/etc/ygg"));
        assert_eq!(c.packages, PathBuf::from("/etc/ygg/p"));
        assert_eq!(c.folders[0].path, PathBuf::from("/srv/a"));
    }
}
