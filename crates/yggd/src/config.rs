//! The deployment config: where the parts run and how they connect.
//!
//! Policy is not here. Policy lives in the tree repository. Secrets are not
//! here either: the file only names environment variables (fields that end
//! in `_env`), and their values are read at start.

use serde::Deserialize;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;
use ygg_connect::ConnectConfig;
use ygg_core::env::variable;
use ygg_core::{Error, Result};
use ygg_forge::{GitHubConfig, GitHubForge, GiteaConfig, GiteaForge};
use ygg_mcp::{Auth, AuthConfig};
pub use ygg_models::config::{DeciderConfig, EmbedderConfig, TranscriberConfig, WriterConfig};
use ygg_models::config::{check_confidential, check_transcriber};
use ygg_queue::NatsConfig;
use ygg_store::PgConfig;

/// Reads an environment variable. Tests pass their own lookup, so that no
/// test changes the process environment.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

/// The real process environment.
pub fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// Default listen address: loopback only.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:7878";

/// The whole deployment config.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Address and port of the HTTP gateway.
    #[serde(default = "default_listen")]
    pub listen: String,
    /// The public address of the gateway (for sign-in metadata).
    #[serde(default)]
    pub public_url: Option<String>,
    /// Host names that clients use to reach the gateway. Needed for a
    /// public listen address. `*` turns the check off (only behind a proxy
    /// that checks hosts itself).
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    /// Folder for local files. A relative path is read from the folder of
    /// the config file. Not used when no part keeps local files.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Content store.
    #[serde(default)]
    pub store: StoreConfig,
    /// Event queue.
    #[serde(default)]
    pub queue: QueueConfig,
    /// Git forge that holds the tree repository.
    #[serde(default)]
    pub forge: ForgeConfig,
    /// Model slots.
    #[serde(default)]
    pub models: ModelsConfig,
    /// Sign-in.
    #[serde(default)]
    pub auth: AuthConfig,
    /// Where notices go.
    #[serde(default)]
    pub notifier: NotifierConfig,
    /// Background workers.
    #[serde(default)]
    pub workers: WorkersConfig,
    /// Where events come from: WASM connectors, signed webhooks, drop folders
    /// and MCP servers.
    #[serde(default)]
    pub connect: ConnectConfig,
    /// Logs.
    #[serde(default)]
    pub log: LogConfig,
}

fn default_listen() -> String {
    DEFAULT_LISTEN.into()
}
fn default_data_dir() -> PathBuf {
    PathBuf::from(".ygg")
}

/// The content store.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum StoreConfig {
    /// In memory, written to a snapshot file. For dev mode and small teams.
    Memory {
        /// Snapshot file, under `data_dir`. `null` keeps the store in memory only.
        #[serde(default = "default_snapshot")]
        snapshot: Option<PathBuf>,
    },
    /// PostgreSQL with pgvector. Several processes can use one database.
    Postgres(PgConfig),
}

fn default_snapshot() -> Option<PathBuf> {
    Some(PathBuf::from("store.json"))
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self::Memory {
            snapshot: default_snapshot(),
        }
    }
}

/// The event queue.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum QueueConfig {
    /// An append-only log file in this process.
    Embedded {
        /// Folder under `data_dir`.
        #[serde(default = "default_queue_folder")]
        folder: PathBuf,
        /// A message that a worker took but did not acknowledge within this
        /// time is delivered again.
        #[serde(default = "default_visibility")]
        visibility_seconds: u64,
    },
    /// NATS JetStream. Several processes can use one stream.
    Nats(NatsConfig),
}

fn default_queue_folder() -> PathBuf {
    PathBuf::from("queue")
}
fn default_visibility() -> u64 {
    300
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self::Embedded {
            folder: default_queue_folder(),
            visibility_seconds: default_visibility(),
        }
    }
}

/// The Git forge.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ForgeConfig {
    /// A bare Git repository on this machine, with pull requests in a file.
    Local {
        /// Folder under `data_dir`.
        #[serde(default = "default_forge_folder")]
        folder: PathBuf,
    },
    /// A repository on a Gitea or Forgejo server.
    Gitea(GiteaConfig),
    /// A repository on GitHub or GitHub Enterprise Server.
    #[serde(rename = "github")]
    GitHub(GitHubConfig),
}

fn default_forge_folder() -> PathBuf {
    PathBuf::from("forge")
}

impl Default for ForgeConfig {
    fn default() -> Self {
        Self::Local {
            folder: default_forge_folder(),
        }
    }
}

/// One AI reviewer.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewerConfig {
    /// Vendor label. Reviewers of one level should come from different vendors.
    pub vendor: String,
    /// The model that reviews.
    #[serde(default = "baseline_writer")]
    pub writer: WriterConfig,
}

/// The model slots. The kinds and their settings are in [`ygg_models::config`].
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelsConfig {
    /// Decision model for choices.
    #[serde(default = "baseline_decider")]
    pub decider: DeciderConfig,
    /// Decision model for the confidential filter. It reads raw text before
    /// any filter has passed, so it must be self-hosted
    /// ([`ygg_models::config::check_confidential`]).
    #[serde(default = "baseline_decider")]
    pub confidential: DeciderConfig,
    /// Writer for extraction, comparison and summaries.
    #[serde(default = "baseline_writer")]
    pub writer: WriterConfig,
    /// Embedding model.
    #[serde(default = "baseline_embedder")]
    pub embedder: EmbedderConfig,
    /// AI reviewers by the name that `levels.yaml` uses. Default: `main`,
    /// `judge` and `judge-2`, the names of the default levels.
    #[serde(default = "default_reviewers")]
    pub reviewers: BTreeMap<String, ReviewerConfig>,
    /// The independent auditor. None turns the sample check off.
    #[serde(default)]
    pub auditor: Option<ReviewerConfig>,
    /// Speech to text, for the recordings in drop folders. It hears raw
    /// speech, so it must be self-hosted
    /// ([`ygg_models::config::check_transcriber`]). Without it, recordings
    /// are not read.
    #[serde(default)]
    pub transcriber: Option<TranscriberConfig>,
    /// What the models cost. Only for the tool `cost`.
    #[serde(default)]
    pub prices: Option<ygg_engine::Prices>,
}

fn baseline_decider() -> DeciderConfig {
    DeciderConfig::Baseline {}
}
fn baseline_writer() -> WriterConfig {
    WriterConfig::Baseline {}
}
fn baseline_embedder() -> EmbedderConfig {
    EmbedderConfig::Baseline {}
}

fn default_reviewers() -> BTreeMap<String, ReviewerConfig> {
    ["main", "judge", "judge-2"]
        .into_iter()
        .map(|n| {
            (
                n.to_string(),
                ReviewerConfig {
                    vendor: "baseline".into(),
                    writer: baseline_writer(),
                },
            )
        })
        .collect()
}

impl Default for ModelsConfig {
    fn default() -> Self {
        Self {
            decider: baseline_decider(),
            confidential: baseline_decider(),
            writer: baseline_writer(),
            embedder: baseline_embedder(),
            reviewers: default_reviewers(),
            auditor: None,
            transcriber: None,
            prices: None,
        }
    }
}

impl ModelsConfig {
    /// The model servers that need an API key.
    fn keyed(&self) -> Vec<KeyedModel<'_>> {
        // The field with the address, the address, the variable of the key.
        type Server<'a> = Option<(&'static str, &'a str, &'a str)>;
        fn server<'a>(field: &'static str, url: &'a str, key: &'a Option<String>) -> Server<'a> {
            key.as_deref().map(|key| (field, url, key))
        }
        fn decider(c: &DeciderConfig) -> Server<'_> {
            match c {
                DeciderConfig::Baseline {} => None,
                DeciderConfig::OpenaiCompatible(c) => {
                    server("base_url", &c.base_url, &c.api_key_env)
                }
                DeciderConfig::Anthropic(c) => Some(("base_url", &c.base_url, &c.api_key_env)),
                DeciderConfig::HttpDecide(c) => server("url", &c.url, &c.api_key_env),
            }
        }
        fn writer(c: &WriterConfig) -> Server<'_> {
            match c {
                WriterConfig::Baseline {} => None,
                WriterConfig::OpenaiCompatible(c) => {
                    server("base_url", &c.base_url, &c.api_key_env)
                }
                WriterConfig::Anthropic(c) => Some(("base_url", &c.base_url, &c.api_key_env)),
            }
        }
        let embedder = match &self.embedder {
            EmbedderConfig::Baseline {} => None,
            EmbedderConfig::OpenaiCompatible(c) => server("base_url", &c.base_url, &c.api_key_env),
        };
        let mut slots = vec![
            ("decider".to_string(), decider(&self.decider)),
            ("confidential".to_string(), decider(&self.confidential)),
            ("writer".to_string(), writer(&self.writer)),
            ("embedder".to_string(), embedder),
        ];
        for (name, r) in &self.reviewers {
            slots.push((format!("reviewers.{name}.writer"), writer(&r.writer)));
        }
        if let Some(r) = &self.auditor {
            slots.push(("auditor.writer".to_string(), writer(&r.writer)));
        }
        if let Some(TranscriberConfig::OpenaiCompatible(c)) = &self.transcriber {
            let server = server("base_url", &c.base_url, &c.api_key_env);
            slots.push(("transcriber".to_string(), server));
        }
        slots
            .into_iter()
            .filter_map(|(slot, server)| {
                let (field, url, key) = server?;
                Some(KeyedModel {
                    slot: format!("models.{slot}"),
                    field,
                    url,
                    key,
                })
            })
            .collect()
    }
}

/// A model server that gets an API key with each request.
struct KeyedModel<'a> {
    /// The slot, for example `models.writer`.
    slot: String,
    /// The field with the address.
    field: &'static str,
    url: &'a str,
    /// The variable with the key.
    key: &'a str,
}

/// Where notices go.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum NotifierConfig {
    /// Write notices to the log.
    Log {},
    /// POST each notice as signed JSON to a URL.
    Webhook {
        /// The receiver. https only, except for loopback hosts.
        url: String,
        /// Name of the environment variable that holds the signing secret.
        secret_env: String,
        /// Time limit of one request.
        #[serde(default = "default_webhook_timeout")]
        timeout_seconds: u64,
        /// Notices that can wait for delivery. More are dropped with a warning.
        #[serde(default = "default_webhook_queue")]
        queue_size: usize,
    },
}

fn default_webhook_timeout() -> u64 {
    10
}
fn default_webhook_queue() -> usize {
    1000
}

/// Background workers. An interval of 0 turns that worker off.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkersConfig {
    /// False gives a gateway-only process: no pipeline, review, upkeep or red
    /// team. The memory store is still written every `flush_seconds`.
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Seconds between pipeline passes. Default: follow the policy value
    /// `settings.batch.window_minutes`; when that window is 0, every
    /// `idle_seconds`.
    #[serde(default)]
    pub pipeline_seconds: Option<u64>,
    /// Seconds between pipeline passes when the policy window is 0.
    #[serde(default = "default_idle")]
    pub idle_seconds: u64,
    /// Seconds between merge bot passes.
    #[serde(default = "default_review")]
    pub review_seconds: u64,
    /// Seconds between upkeep runs. Counted from the last run, also across restarts.
    #[serde(default = "default_upkeep")]
    pub upkeep_seconds: u64,
    /// Seconds between red-team runs. Counted from the last run, also across restarts.
    #[serde(default = "default_redteam")]
    pub redteam_seconds: u64,
    /// Seconds between writes of the memory store's snapshot file.
    #[serde(default = "default_flush")]
    pub flush_seconds: u64,
    /// The longest time for the whole shutdown: the passes that run, the waiting
    /// notices, and closing the connections.
    /// Must be above 0.
    #[serde(default = "default_shutdown")]
    pub shutdown_seconds: u64,
}

fn yes() -> bool {
    true
}
fn default_idle() -> u64 {
    5
}
fn default_review() -> u64 {
    30
}
fn default_upkeep() -> u64 {
    3600
}
fn default_redteam() -> u64 {
    7 * 24 * 3600
}
fn default_flush() -> u64 {
    10
}
fn default_shutdown() -> u64 {
    // Supervisors often kill a process 30 seconds after the stop signal.
    25
}

impl Default for WorkersConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            pipeline_seconds: None,
            idle_seconds: default_idle(),
            review_seconds: default_review(),
            upkeep_seconds: default_upkeep(),
            redteam_seconds: default_redteam(),
            flush_seconds: default_flush(),
            shutdown_seconds: default_shutdown(),
        }
    }
}

/// Log output. Logs always go to standard error.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    /// `text` or `json`.
    #[serde(default)]
    pub format: LogFormat,
    /// A filter such as `info,rmcp=warn` (the default) or
    /// `info,ygg_engine=debug`. `RUST_LOG` wins.
    #[serde(default = "default_level")]
    pub level: String,
}

fn default_level() -> String {
    // The MCP library writes three lines for each call at `info`.
    "info,rmcp=warn".into()
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            format: LogFormat::Text,
            level: default_level(),
        }
    }
}

/// Log line format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LogFormat {
    /// Lines for people.
    #[default]
    Text,
    /// One JSON object per line, for log collectors.
    Json,
}

/// The `kind` name of a tagged config section, as written in the file.
pub trait Kind {
    /// The kind, for example `memory` or `webhook`.
    fn kind(&self) -> &'static str;
}

impl Kind for StoreConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Memory { .. } => "memory",
            Self::Postgres(_) => "postgres",
        }
    }
}
impl Kind for QueueConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Embedded { .. } => "embedded",
            Self::Nats(_) => "nats",
        }
    }
}
impl Kind for ForgeConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Local { .. } => "local",
            Self::Gitea(_) => "gitea",
            Self::GitHub(_) => "github",
        }
    }
}
impl Kind for NotifierConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Log {} => "log",
            Self::Webhook { .. } => "webhook",
        }
    }
}

/// What the process is started for. The checks differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// `yggd dev`: local, open, initializes by itself.
    Dev,
    /// `yggd serve`: the HTTP gateway and the workers.
    Serve,
    /// `yggd stdio`: MCP over standard input and output.
    Stdio,
    /// `yggd job`: one pass.
    Job,
    /// `yggd init`: the first commit.
    Init,
}

impl Mode {
    /// True when this mode opens the HTTP listener.
    pub fn listens(self) -> bool {
        matches!(self, Self::Dev | Self::Serve)
    }
}

impl Config {
    /// The zero-setup config of `yggd dev`: local files, baseline models,
    /// one open identity, fast workers.
    pub fn dev(data_dir: impl Into<PathBuf>, listen: impl Into<String>, actor: &str) -> Self {
        let data_dir = data_dir.into();
        let mut connect = ConnectConfig::default();
        connect.resolve_paths(&data_dir);
        Self {
            listen: listen.into(),
            public_url: None,
            allowed_hosts: Vec::new(),
            data_dir,
            store: StoreConfig::default(),
            queue: QueueConfig::default(),
            forge: ForgeConfig::default(),
            models: ModelsConfig::default(),
            auth: AuthConfig {
                dev_actor: Some(actor.to_string()),
                ..Default::default()
            },
            notifier: NotifierConfig::Log {},
            workers: WorkersConfig {
                pipeline_seconds: Some(2),
                review_seconds: 2,
                ..Default::default()
            },
            connect,
            log: LogConfig::default(),
        }
    }

    /// Parse config text. `base` is the folder that every relative path starts
    /// at: `data_dir`, `queue.creds_file` and the paths in `connect`.
    pub fn parse(text: &str, base: &Path) -> Result<Self> {
        let mut cfg: Config = serde_yaml_ng::from_str(text)
            .map_err(|e| Error::invalid(format!("config: {}", without_value(&e.to_string()))))?;
        if cfg.data_dir.is_relative() {
            cfg.data_dir = base.join(&cfg.data_dir);
        }
        if let QueueConfig::Nats(nats) = &mut cfg.queue
            && let Some(file) = &mut nats.creds_file
            && file.is_relative()
        {
            *file = base.join(&*file);
        }
        cfg.connect.resolve_paths(base);
        Ok(cfg)
    }

    /// Read and parse a config file.
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            Error::invalid(format!("cannot read the config {}: {e}", path.display()))
        })?;
        let base = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        Self::parse(&text, base).map_err(|e| Error::invalid(format!("{}: {e}", path.display())))
    }

    /// The environment variables that hold secrets: (config field, variable name).
    pub fn secret_envs(&self) -> Vec<(String, String)> {
        let keys = self.models.keyed().into_iter();
        let mut out: Vec<(String, String)> = keys
            .map(|m| (format!("{}.api_key_env", m.slot), m.key.to_string()))
            .collect();
        if let StoreConfig::Postgres(pg) = &self.store {
            out.push(("store.url_env".into(), pg.url_env.clone()));
        }
        if let QueueConfig::Nats(nats) = &self.queue {
            for (field, name) in [
                ("queue.token_env", &nats.token_env),
                ("queue.user_env", &nats.user_env),
                ("queue.password_env", &nats.password_env),
            ] {
                out.extend(name.iter().map(|n| (field.to_string(), n.clone())));
            }
        }
        match &self.forge {
            ForgeConfig::Local { .. } => {}
            ForgeConfig::Gitea(c) => out.push(("forge.token_env".into(), c.token_env.clone())),
            ForgeConfig::GitHub(c) => out.push(("forge.token_env".into(), c.token_env.clone())),
        }
        if let NotifierConfig::Webhook { secret_env, .. } = &self.notifier {
            out.push(("notifier.secret_env".into(), secret_env.clone()));
        }
        for source in &self.connect.mcp {
            let field = format!("connect.mcp ({}): token_env", source.source);
            out.extend(source.token_env.iter().map(|n| (field.clone(), n.clone())));
        }
        out
    }

    /// The files and folders under `data_dir` that the parts use: (config field, path).
    fn local_paths(&self) -> Vec<(&'static str, &Path)> {
        let mut out = Vec::new();
        match &self.store {
            StoreConfig::Memory { snapshot } => {
                out.extend(snapshot.as_deref().map(|p| ("store.snapshot", p)));
            }
            StoreConfig::Postgres(_) => {}
        }
        match &self.queue {
            QueueConfig::Embedded { folder, .. } => out.push(("queue.folder", folder)),
            QueueConfig::Nats(_) => {}
        }
        match &self.forge {
            ForgeConfig::Local { folder } => out.push(("forge.folder", folder)),
            ForgeConfig::Gitea(_) | ForgeConfig::GitHub(_) => {}
        }
        out
    }

    /// True when a part keeps its data in local files under `data_dir`.
    /// Such a process locks the folder. Without local files nothing is
    /// locked, and several processes can run at the same time.
    pub fn uses_local_files(&self) -> bool {
        !self.local_paths().is_empty()
    }

    /// True when a part is a server, which can be away for a while.
    pub fn uses_servers(&self) -> bool {
        matches!(self.store, StoreConfig::Postgres(_))
            || matches!(self.queue, QueueConfig::Nats(_))
            || !matches!(self.forge, ForgeConfig::Local { .. })
    }

    /// Check the config before a start. Each problem gives a message that
    /// says what to change.
    pub fn validate(&self, mode: Mode, env: Env<'_>) -> Result<()> {
        // First: these problems must not hide behind a missing key.
        check_confidential(&self.models.confidential)
            .map_err(|e| in_field("models.confidential", e))?;
        if let Some(transcriber) = &self.models.transcriber {
            check_transcriber(transcriber).map_err(|e| in_field("models.transcriber", e))?;
        }
        if let Some(prices) = &self.models.prices {
            prices.check().map_err(|e| in_field("models.prices", e))?;
        }
        for (field, name) in self.secret_envs() {
            resolve_secret(env, &field, &name)?;
        }
        // Building the clients checks their URLs, limits and keys. It opens no connection.
        crate::slots::models(self, env)?;
        crate::slots::transcriber(self, env)?;
        self.check_servers(env)?;
        self.check_local_files()?;
        self.check_notifier()?;
        self.check_times()?;
        self.check_sources(env)?;
        for name in self.models.reviewers.keys() {
            if name.trim().is_empty() {
                return Err(Error::invalid("models.reviewers: a reviewer needs a name"));
            }
        }
        check_level("log.level", &self.log.level)?;
        self.check_auth()?;
        for host in &self.allowed_hosts {
            check_host(host)?;
        }
        if let Some(url) = &self.public_url {
            check_web_url("public_url", url)?;
        }
        if mode == Mode::Stdio && (!self.auth.tokens.is_empty() || self.auth.oidc.is_some()) {
            return Err(Error::invalid(
                "yggd stdio has no sign-in, so it runs only in dev mode: remove auth.tokens and auth.oidc from this config, or use yggd serve",
            ));
        }
        if mode.listens() {
            self.check_listener(mode)?;
        }
        Ok(())
    }

    /// The settings of the parts that are servers, as far as they can be
    /// checked without a connection.
    fn check_servers(&self, env: Env<'_>) -> Result<()> {
        if let StoreConfig::Postgres(pg) = &self.store {
            pg.validate().map_err(|e| in_field("store", e))?;
            let url = resolve_secret(env, "store.url_env", &pg.url_env)?;
            let field = format!("store.url_env ({})", pg.url_env);
            pg.check_url(&url).map_err(|e| in_field(&field, e))?;
            ygg_store::postgres::check_vector_length(self.vector_length(env)?)
                .map_err(|e| in_field("models.embedder", e))?;
        }
        if let QueueConfig::Nats(nats) = &self.queue {
            nats.check(env).map_err(|e| in_field("queue", e))?;
        }
        // Making the client reads the token and checks the address and the names.
        match &self.forge {
            ForgeConfig::Local { .. } => Ok(()),
            ForgeConfig::Gitea(c) => GiteaForge::connect(c.clone(), env).map(|_| ()),
            ForgeConfig::GitHub(c) => GitHubForge::connect(c.clone(), env).map(|_| ()),
        }
        .map_err(|e| in_field("forge", e))
    }

    /// The sources, the signing secrets of the webhooks and the tokens for
    /// the MCP servers.
    fn check_sources(&self, env: Env<'_>) -> Result<()> {
        self.connect.validate()?;
        for hook in &self.connect.webhooks {
            let field = format!("connect.webhooks ({}): secret_env", hook.source);
            for name in &hook.secret_env {
                check_env_name(&field, name)?;
            }
        }
        self.connect
            .check_secrets(env)
            .map_err(|e| in_field("connect", e))
    }

    /// What works, but is a risk. For `yggd check` and the log at the start.
    pub fn warnings(&self) -> Vec<String> {
        // (config field, address, the scheme to use, what an observer gets)
        let mut addresses: Vec<(String, &str, &str, &str)> = Vec::new();
        match &self.forge {
            ForgeConfig::Gitea(c) => {
                addresses.push(("forge.url".into(), &c.url, "https", "the login"));
            }
            ForgeConfig::GitHub(c) => {
                addresses.push(("forge.api_url".into(), &c.api_url, "https", "the login"));
            }
            ForgeConfig::Local { .. } => {}
        }
        for m in self.models.keyed() {
            let field = format!("{}.{}", m.slot, m.field);
            addresses.push((field, m.url, "https", "the API key"));
        }
        if let Some(oidc) = &self.auth.oidc {
            // `Auth::new` refuses it when the signing keys come from there.
            let field = "auth.oidc.issuer".to_string();
            addresses.push((field, &oidc.issuer, "https", "the login of the people"));
        }
        if let QueueConfig::Nats(c) = &self.queue
            && (c.token_env.is_some() || c.user_env.is_some())
        {
            let urls = c.url.split(',').map(str::trim);
            addresses.extend(urls.map(|url| ("queue.url".into(), url, "tls", "the login")));
        }
        let open = |url: &str| {
            // Without a scheme, the NATS client takes nats://.
            let (scheme, rest) = url.split_once("://").unwrap_or(("nats", url));
            match scheme.to_ascii_lowercase().as_str() {
                "nats" => ygg_http::clear_text(&format!("http://{rest}")),
                _ => ygg_http::clear_text(url),
            }
        };
        let logins = addresses
            .into_iter()
            .filter(|(_, url, ..)| open(url))
            .map(|(field, url, scheme, what)| {
                // What comes after the ? can be a key.
                let url = url.split('?').next().unwrap_or_default();
                format!("{field}: {what} can go over the network in clear text to {url}. Use {scheme}:// when the server is on another machine")
            });
        let gone = self.connect.folders.iter().filter(|f| !f.path.is_dir());
        let folders = gone.map(|f| {
            format!(
                "connect.folders ({}): there is no folder {}. Nothing is read from it until you make it",
                f.source,
                f.path.display()
            )
        });
        let loopback = self.connect.allow_http_loopback.then(|| {
            "connect.allow_http_loopback is on: connectors can reach every server on this machine without TLS. Use it only for tests".to_string()
        });
        logins.chain(folders).chain(loopback).collect()
    }

    /// The vector length of the configured embedder.
    fn vector_length(&self, env: Env<'_>) -> Result<usize> {
        let embedder = ygg_models::config::build_embedder(&self.models.embedder, env)
            .map_err(|e| in_field("models.embedder", e))?;
        Ok(embedder.dim())
    }

    /// Paths must stay under `data_dir`: only that folder is locked.
    fn check_local_files(&self) -> Result<()> {
        for (field, path) in self.local_paths() {
            let mut names = 0;
            let inside = path.components().all(|c| match c {
                Component::Normal(_) => {
                    names += 1;
                    true
                }
                Component::CurDir => true,
                _ => false,
            });
            if !inside || names == 0 {
                return Err(Error::invalid(format!(
                    "{field} must be a relative path under data_dir, without `..`; it is {path:?}"
                )));
            }
        }
        Ok(())
    }

    fn check_notifier(&self) -> Result<()> {
        if let NotifierConfig::Webhook {
            url, queue_size, ..
        } = &self.notifier
        {
            crate::notify::check_url(url)?;
            if !(1..=MAX_QUEUE).contains(queue_size) {
                return Err(Error::invalid(format!(
                    "notifier.queue_size must be between 1 and {MAX_QUEUE}"
                )));
            }
        }
        Ok(())
    }

    /// Times that are too long make the clock arithmetic fail later.
    fn check_times(&self) -> Result<()> {
        let w = &self.workers;
        // (field, value, 0 is allowed)
        let mut times = vec![
            (
                "workers.pipeline_seconds",
                w.pipeline_seconds.unwrap_or(0),
                true,
            ),
            ("workers.idle_seconds", w.idle_seconds, true),
            ("workers.review_seconds", w.review_seconds, true),
            ("workers.upkeep_seconds", w.upkeep_seconds, true),
            ("workers.redteam_seconds", w.redteam_seconds, true),
            ("workers.flush_seconds", w.flush_seconds, true),
            ("workers.shutdown_seconds", w.shutdown_seconds, false),
        ];
        match &self.queue {
            QueueConfig::Embedded {
                visibility_seconds, ..
            } => times.push(("queue.visibility_seconds", *visibility_seconds, false)),
            // `NatsConfig` has its own limits.
            QueueConfig::Nats(_) => {}
        }
        if let NotifierConfig::Webhook {
            timeout_seconds, ..
        } = &self.notifier
        {
            times.push(("notifier.timeout_seconds", *timeout_seconds, false));
        }
        for (field, value, zero) in times {
            if value == 0 && !zero {
                return Err(Error::invalid(format!("{field} must be above 0")));
            }
            if value > MAX_SECONDS {
                return Err(Error::invalid(format!(
                    "{field} is {value} seconds; the most is {MAX_SECONDS} (ten years)"
                )));
            }
        }
        Ok(())
    }

    /// The sign-in section by itself.
    fn check_auth(&self) -> Result<()> {
        let auth = &self.auth;
        // The gateway's own checks, so that `yggd check` and `yggd serve` agree.
        Auth::new(auth.clone(), ygg_http::client(Duration::from_secs(10)))?;
        let mut seen: BTreeMap<String, &str> = BTreeMap::new();
        for t in &auth.tokens {
            if let Some(other) = seen.insert(t.sha256.to_ascii_lowercase(), &t.id) {
                return Err(Error::invalid(format!(
                    "auth.tokens: {other} and {} have the same sha256; each identity needs its own token",
                    t.id
                )));
            }
        }
        if let Some(oidc) = &auth.oidc {
            check_web_url("auth.oidc.issuer", &oidc.issuer)?;
            if let Some(uri) = &oidc.jwks_uri {
                check_web_url("auth.oidc.jwks_uri", uri)?;
            }
            if oidc.audience.trim().is_empty() {
                return Err(Error::invalid(
                    "auth.oidc.audience is empty: it must be the audience of the tokens for Yggdrasil",
                ));
            }
        }
        if auth.dev_actor.as_ref().is_some_and(|a| a.trim().is_empty()) {
            return Err(Error::invalid("auth.dev_actor needs an identity"));
        }
        Ok(())
    }

    /// Who can reach the gateway, and who gets in.
    fn check_listener(&self, mode: Mode) -> Result<()> {
        let auth = &self.auth;
        let loopback = listen_is_loopback(&self.listen)?;
        if auth.dev_actor.is_some() {
            const OPEN: &str = "auth.dev_actor lets every request in without sign-in";
            if !loopback {
                return Err(Error::invalid(format!(
                    "{OPEN}, so it works only on a loopback address (127.0.0.1 or ::1); listen is {:?}. Remove dev_actor and configure auth.tokens or auth.oidc",
                    self.listen
                )));
            }
            if !auth.tokens.is_empty() || auth.oidc.is_some() {
                return Err(Error::invalid(format!(
                    "{OPEN}, so auth.tokens and auth.oidc would protect nothing. Remove dev_actor, or remove the other two"
                )));
            }
            // A public name in front of a loopback address: a proxy passes
            // requests on. `*`: any web page can reach the gateway through a
            // name that it points to this machine (DNS rebinding).
            if let Some(host) = self.allowed_hosts.iter().find(|h| !is_local_host(h)) {
                return Err(Error::invalid(format!(
                    "{OPEN}, so allowed_hosts can hold only local names (localhost, 127.0.0.1, ::1), not {host:?}. Remove dev_actor and configure auth.tokens or auth.oidc"
                )));
            }
            if let Some(url) = &self.public_url
                && !check_web_url("public_url", url)?
                    .host_str()
                    .is_some_and(is_local_host)
            {
                return Err(Error::invalid(format!(
                    "{OPEN}, so public_url cannot be a public address. Remove dev_actor and configure auth.tokens or auth.oidc"
                )));
            }
        }
        if mode == Mode::Serve
            && auth.dev_actor.is_none()
            && auth.tokens.is_empty()
            && auth.oidc.is_none()
        {
            return Err(Error::invalid(
                "no sign-in is configured: set auth.tokens or auth.oidc (or auth.dev_actor on a loopback address)",
            ));
        }
        if !loopback && self.allowed_hosts.is_empty() {
            return Err(Error::invalid(format!(
                "listen {:?} is not a loopback address, but allowed_hosts is empty, so the gateway would refuse every request: set allowed_hosts to the host names that clients use",
                self.listen
            )));
        }
        Ok(())
    }
}

/// Put the name of the config field in front of a message about its value.
pub(crate) fn in_field(field: &str, e: Error) -> Error {
    match e {
        Error::Invalid(why) => Error::Invalid(format!("{field}: {why}")),
        other => other,
    }
}

/// The text of a YAML error without the value from the file: that can be a
/// secret in the wrong place. The place and what was expected are enough.
fn without_value(error: &str) -> String {
    let kinds = [
        "invalid type: ",
        "invalid value: ",
        "unknown variant ",
        "unknown field ",
    ];
    let starts = kinds.iter().filter_map(|k| Some((error.find(k)?, *k)));
    let Some((at, kind)) = starts.min() else {
        return error.to_string();
    };
    let (start, value) = error.split_at(at + kind.len());
    // The value can hold these words too, so the last ones count.
    let end = [", expected ", ", there are no "]
        .iter()
        .find_map(|words| value.rfind(words))
        .unwrap_or(value.len());
    let (value, rest) = value.split_at(end);
    let name = |c: char| c.is_ascii_alphanumeric() || "_-`".contains(c);
    let shown = match kind {
        // The name of a field helps. With another sign in it, it can be a name
        // and its value without a space between them.
        "unknown field " if value.chars().all(name) => value,
        "unknown field " => "",
        // `string "..."` or "integer `...`": the first word is no value.
        _ => value.split(['"', '`']).next().unwrap_or_default(),
    };
    format!("{}{rest}", format!("{start}{shown}").trim_end())
}

/// The longest time in the config: ten years, in seconds.
const MAX_SECONDS: u64 = 10 * 366 * 24 * 3600;

/// The most notices that can wait in memory.
const MAX_QUEUE: usize = 1_000_000;

/// Read a secret from the environment. A missing or blank variable is an
/// error that names the variable (never a value).
pub fn resolve_secret(env: Env<'_>, field: &str, name: &str) -> Result<String> {
    check_env_name(field, name)?;
    match env(name) {
        Some(v) if !v.trim().is_empty() => Ok(v),
        _ => Err(Error::invalid(format!(
            "{} is not set or empty",
            variable(field, name)
        ))),
    }
}

/// Check that a value is the name of an environment variable. The secret
/// itself, written there by mistake, must not reach the logs.
fn check_env_name(field: &str, name: &str) -> Result<()> {
    let plain = !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        return Ok(());
    }
    Err(Error::invalid(format!(
        "{field} must be the name of an environment variable (letters, digits and _), never the secret itself"
    )))
}

/// Check that a value is an absolute http or https URL.
fn check_web_url(field: &str, value: &str) -> Result<url::Url> {
    match url::Url::parse(value) {
        Ok(u) if matches!(u.scheme(), "http" | "https") && u.host_str().is_some() => Ok(u),
        _ => Err(Error::invalid(format!(
            "{field} must be an http or https URL, for example https://ygg.example.com"
        ))),
    }
}

/// Check an entry of `allowed_hosts`: `*`, or a host name with an optional port.
fn check_host(entry: &str) -> Result<()> {
    let bare = entry == "*"
        || (!entry.is_empty()
            && !entry.contains(|c: char| c == '/' || c == '@' || c.is_whitespace()));
    if bare {
        return Ok(());
    }
    Err(Error::invalid(format!(
        "allowed_hosts: {entry:?} is not a host name; write only the name that clients use, for example ygg.example.com"
    )))
}

/// True for a host (with an optional port) that only this machine can mean.
fn is_local_host(entry: &str) -> bool {
    let host = match entry.parse::<IpAddr>() {
        // An IPv6 address without a port and without brackets.
        Ok(ip) => return ip.is_loopback(),
        Err(_) => match entry.rsplit_once(':') {
            Some((host, port)) if port.bytes().all(|b| b.is_ascii_digit()) => host,
            _ => entry,
        },
    };
    let host = host.trim_matches(['[', ']']);
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Check the log filter. The filter syntax takes any word as a module name,
/// so `warning` would hide every line without an error.
pub(crate) fn check_level(name: &str, level: &str) -> Result<()> {
    let wrong = |what: &str| {
        Error::invalid(format!(
            "{name}: {what}; use error, warn, info, debug, trace or off, and module=level for single parts"
        ))
    };
    if level.trim().is_empty() {
        return Err(wrong("it is empty"));
    }
    EnvFilter::try_new(level).map_err(|e| wrong(&e.to_string()))?;
    for part in level.split(',').map(str::trim) {
        if !part.is_empty() && !part.contains(['=', '[']) && part.parse::<LevelFilter>().is_err() {
            return Err(wrong(&format!("{part:?} is not a level")));
        }
    }
    Ok(())
}

/// True when every address that `listen` resolves to is a loopback address.
pub fn listen_is_loopback(listen: &str) -> Result<bool> {
    let addrs: Vec<SocketAddr> = listen
        .to_socket_addrs()
        .map_err(|e| {
            Error::invalid(format!(
                "listen {listen:?} is not a host:port address that resolves: {e}"
            ))
        })?
        .collect();
    if addrs.is_empty() {
        return Err(Error::invalid(format!(
            "listen {listen:?} resolves to no address"
        )));
    }
    Ok(addrs.iter().all(|a| a.ip().is_loopback()))
}

impl Default for NotifierConfig {
    fn default() -> Self {
        Self::Log {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ygg_mcp::TokenConfig;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn parse(text: &str) -> Result<Config> {
        Config::parse(text, Path::new("/srv/ygg"))
    }

    #[test]
    fn the_example_file_parses_and_passes_the_checks() {
        let text = include_str!("../config.example.yaml");
        let cfg = parse(text).unwrap();
        assert_eq!(cfg.listen, "0.0.0.0:7878");
        assert_eq!(cfg.allowed_hosts, vec!["ygg.example.com".to_string()]);
        assert_eq!(cfg.data_dir, PathBuf::from("/var/lib/yggdrasil"));
        assert_eq!(cfg.auth.tokens.len(), 1);
        assert_eq!(cfg.models.reviewers.len(), 3);
        assert!(cfg.models.auditor.is_some());
        assert!(matches!(cfg.notifier, NotifierConfig::Webhook { .. }));
        assert_eq!(cfg.workers.pipeline_seconds, None);
        assert_eq!(cfg.log.format, LogFormat::Json);
        // The secret is named, not given. With the variable set, every check passes.
        assert_eq!(
            cfg.secret_envs(),
            vec![(
                "notifier.secret_env".to_string(),
                "YGG_WEBHOOK_SECRET".to_string()
            )]
        );
        let env = |n: &str| (n == "YGG_WEBHOOK_SECRET").then(|| "s".repeat(32));
        cfg.validate(Mode::Serve, &env).unwrap();
        let err = cfg.validate(Mode::Serve, &no_env).unwrap_err().to_string();
        assert!(err.contains("YGG_WEBHOOK_SECRET"), "{err}");
    }

    #[test]
    fn an_empty_file_gives_the_defaults() {
        let cfg = parse("{}").unwrap();
        assert_eq!(cfg.listen, DEFAULT_LISTEN);
        assert_eq!(cfg.data_dir, PathBuf::from("/srv/ygg/.ygg"));
        assert_eq!(cfg.store, StoreConfig::default());
        assert_eq!(
            cfg.queue,
            QueueConfig::Embedded {
                folder: "queue".into(),
                visibility_seconds: 300
            }
        );
        assert_eq!(cfg.forge, ForgeConfig::default());
        assert_eq!(
            cfg.models.reviewers.keys().collect::<Vec<_>>(),
            ["judge", "judge-2", "main"]
        );
        assert_eq!(cfg.notifier, NotifierConfig::Log {});
        assert_eq!(cfg.workers, WorkersConfig::default());
        assert!(cfg.workers.enabled);
        assert_eq!(cfg.log, LogConfig::default());
        assert!(cfg.uses_local_files());
        // An absolute data_dir stays as it is.
        let cfg = parse("data_dir: /data").unwrap();
        assert_eq!(cfg.data_dir, PathBuf::from("/data"));
        // A store without a snapshot.
        let cfg = parse("store: { kind: memory, snapshot: null }").unwrap();
        assert_eq!(cfg.store, StoreConfig::Memory { snapshot: None });
    }

    #[test]
    fn unknown_fields_and_kinds_are_refused() {
        for text in [
            "listen_on: 1.2.3.4:1",
            "store: { kind: memory, snapshots: x }",
            "store: { kind: postgress }",
            "queue: { kind: embedded, visibility: 3 }",
            "forge: { kind: local, path: x }",
            "models: { decider: { kind: baseline, model: x } }",
            "models: { writer: { kind: gpt } }",
            "models: { reviewers: { main: { vendor: a, model: b } } }",
            "models: { extra: 1 }",
            "auth: { dev_actor: a, admins: [] }",
            "notifier: { kind: webhook, url: 'https://example.com', secret_env: X, secret: plain }",
            "notifier: { kind: log, url: x }",
            "workers: { pipeline_minutes: 3 }",
            "connect: { webhook: [] }",
            "connect: { folders: [{ source: a, path: b, watch: true }] }",
            "log: { format: xml }",
            "log: { colour: true }",
        ] {
            let err = parse(text).err().unwrap_or_else(|| panic!("{text} parsed"));
            assert!(err.to_string().starts_with("invalid: config:"), "{err}");
        }
    }

    #[test]
    fn the_sources_are_checked_and_their_paths_start_at_the_config_file() {
        let cfg = parse(
            "connect: { packages: pkg, folders: [{ source: notes, path: drop }], webhooks: [{ source: tickets, secret_env: [ACME_NEW, ACME_OLD] }] }",
        )
        .unwrap();
        assert_eq!(cfg.connect.packages, PathBuf::from("/srv/ygg/pkg"));
        assert_eq!(cfg.connect.folders[0].path, PathBuf::from("/srv/ygg/drop"));
        assert_eq!(
            parse("{}").unwrap().connect.packages,
            PathBuf::from("/srv/ygg/packages")
        );
        let dev = Config::dev("/data", DEFAULT_LISTEN, "dev");
        assert_eq!(dev.connect.packages, PathBuf::from("/data/packages"));

        // One of the two secrets is enough, so that it can be changed.
        let value = ["signing", "words", "of", "acme"].join("-");
        let old = |n: &str| (n == "ACME_OLD").then(|| value.clone());
        cfg.validate(Mode::Job, &old).unwrap();
        let err = cfg.validate(Mode::Job, &no_env).unwrap_err().to_string();
        for part in ["tickets", "ACME_NEW", "ACME_OLD"] {
            assert!(err.contains(part), "{err}");
        }
        // A folder that is not there is no reason to stop.
        let warnings = cfg.warnings();
        assert!(warnings[0].contains("/srv/ygg/drop"), "{warnings:?}");

        // The secret itself, written into the file, does not get into the log.
        let mut wrong = cfg.clone();
        wrong.connect.webhooks[0].secret_env = vec![value.clone()];
        let err = wrong.validate(Mode::Job, &old).unwrap_err().to_string();
        assert!(err.contains("never the secret itself"), "{err}");
        assert!(!err.contains(&value), "{err}");

        let twice = "connect: { folders: [{ source: a, path: b }, { source: a, path: c }] }";
        let err = parse(twice).unwrap().validate(Mode::Job, &no_env);
        let err = err.unwrap_err().to_string();
        assert!(err.starts_with("invalid: connect: "), "{err}");
    }

    #[test]
    fn the_token_of_an_mcp_source_is_checked_before_the_start() {
        let cfg = |token_env: &str| {
            parse(&format!(
                "auth: {{ dev_actor: dev }}\nconnect: {{ mcp: [{{ source: acme-wiki, url: 'https://mcp.example.com/mcp', token_env: '{token_env}', tool: list_pages, fields: {{ id: /id, time: /time, content: /text }} }}] }}"
            ))
            .unwrap()
        };
        let token = ["wiki", "words", "of", "acme"].join("-");
        let env = |n: &str| match n {
            "ACME_WIKI" => Some(token.clone()),
            "ACME_SHORT" => Some("abc".to_string()),
            _ => None,
        };
        cfg("ACME_WIKI").validate(Mode::Job, &env).unwrap();
        let summary = crate::run::check(&cfg("ACME_WIKI"), &env).unwrap();
        for line in [
            "MCP sources: acme-wiki (list_pages at mcp.example.com)",
            "secrets, all set: ACME_WIKI (connect.mcp (acme-wiki): token_env)",
        ] {
            assert!(summary.lines().any(|l| l == line), "{summary}");
        }
        assert!(!summary.contains(&token), "{summary}");
        for (name, want) in [
            ("ACME_NOT_SET", "ACME_NOT_SET"),
            ("ACME_SHORT", "shorter"),
            // The token itself, written into the file, does not get into the log.
            (token.as_str(), "never the secret itself"),
        ] {
            let err = cfg(name).validate(Mode::Job, &env).unwrap_err().to_string();
            assert!(err.contains("acme-wiki") && err.contains(want), "{err}");
            assert!(!err.contains(&token) && !err.contains("abc"), "{err}");
        }
    }

    #[test]
    fn a_missing_secret_variable_is_named() {
        let cfg = parse(
            "notifier: { kind: webhook, url: 'https://hooks.example.com/ygg', secret_env: ACME_HOOK_SECRET }",
        )
        .unwrap();
        let err = cfg.validate(Mode::Job, &no_env).unwrap_err().to_string();
        assert!(err.contains("ACME_HOOK_SECRET"), "{err}");
        assert!(err.contains("notifier.secret_env"), "{err}");
        // An empty value counts as missing.
        let empty = |_: &str| Some(String::new());
        assert!(cfg.validate(Mode::Job, &empty).is_err());
        let set = |_: &str| Some("x".repeat(40));
        cfg.validate(Mode::Job, &set).unwrap();
    }

    #[test]
    fn webhook_urls_must_use_https_unless_loopback() {
        let env = |_: &str| Some("x".repeat(40));
        for (url, ok) in [
            ("https://hooks.example.com/ygg", true),
            ("http://127.0.0.1:9000/hook", true),
            ("http://localhost:9000/hook", true),
            ("http://[::1]:9000/hook", true),
            ("http://hooks.example.com/ygg", false),
            ("ftp://hooks.example.com/ygg", false),
            ("not a url", false),
        ] {
            let cfg = parse(&format!(
                "notifier: {{ kind: webhook, url: '{url}', secret_env: S }}"
            ))
            .unwrap();
            assert_eq!(cfg.validate(Mode::Job, &env).is_ok(), ok, "{url}");
        }
    }

    #[test]
    fn dev_actor_needs_a_loopback_address() {
        for listen in [
            "0.0.0.0:7878",
            "[::]:7878",
            "192.168.1.20:7878",
            "10.0.0.5:80",
        ] {
            let mut cfg = Config::dev("/tmp/x", listen, "dev");
            // allowed_hosts does not make dev_actor safe.
            cfg.allowed_hosts = vec!["ygg.example.com".into()];
            let err = cfg.validate(Mode::Dev, &no_env).unwrap_err().to_string();
            assert!(err.contains("dev_actor"), "{listen}: {err}");
            let err = cfg.validate(Mode::Serve, &no_env).unwrap_err().to_string();
            assert!(err.contains("dev_actor"), "{listen}: {err}");
        }
        for listen in ["127.0.0.1:7878", "[::1]:0", "localhost:7878", "127.0.0.2:1"] {
            Config::dev("/tmp/x", listen, "dev")
                .validate(Mode::Dev, &no_env)
                .unwrap_or_else(|e| panic!("{listen}: {e}"));
        }
        // A name that does not resolve is an error, not a silent pass.
        let cfg = Config::dev("/tmp/x", "no-such-host.invalid:1", "dev");
        assert!(cfg.validate(Mode::Dev, &no_env).is_err());
        // Jobs and init open no listener, so the address does not matter.
        Config::dev("/tmp/x", "0.0.0.0:1", "dev")
            .validate(Mode::Job, &no_env)
            .unwrap();
    }

    #[test]
    fn serve_needs_a_way_to_sign_in() {
        let cfg = parse("listen: 127.0.0.1:7878").unwrap();
        let err = cfg.validate(Mode::Serve, &no_env).unwrap_err().to_string();
        assert!(err.contains("no sign-in"), "{err}");
        // Jobs do not serve anyone.
        cfg.validate(Mode::Job, &no_env).unwrap();
        let mut cfg = cfg;
        cfg.auth.tokens.push(TokenConfig {
            sha256: "ab".repeat(32),
            id: "ops-agent".into(),
            groups: vec![],
            scopes: vec![ygg_engine::Scope::Read],
        });
        cfg.validate(Mode::Serve, &no_env).unwrap();
    }

    #[test]
    fn a_public_address_needs_allowed_hosts() {
        let mut cfg = parse(&format!(
            "listen: 0.0.0.0:7878\nauth: {{ tokens: [ {{ sha256: '{}', id: svc, scopes: [read] }} ] }}",
            "cd".repeat(32)
        ))
        .unwrap();
        let err = cfg.validate(Mode::Serve, &no_env).unwrap_err().to_string();
        assert!(err.contains("allowed_hosts"), "{err}");
        cfg.allowed_hosts = vec!["ygg.example.com".into()];
        cfg.validate(Mode::Serve, &no_env).unwrap();
    }

    #[test]
    fn stdio_refuses_real_sign_in() {
        let cfg = parse(&format!(
            "auth: {{ tokens: [ {{ sha256: '{}', id: svc, scopes: [read] }} ] }}",
            "ef".repeat(32)
        ))
        .unwrap();
        let err = cfg.validate(Mode::Stdio, &no_env).unwrap_err().to_string();
        assert!(err.contains("stdio"), "{err}");
        let cfg =
            parse("auth: { oidc: { issuer: 'https://id.example.com', audience: ygg } }").unwrap();
        assert!(cfg.validate(Mode::Stdio, &no_env).is_err());
        // A dev config is fine, wherever it would listen: stdio opens no listener.
        Config::dev("/tmp/x", "0.0.0.0:1", "dev")
            .validate(Mode::Stdio, &no_env)
            .unwrap();
    }

    #[test]
    fn zero_values_that_cannot_work_are_refused() {
        let env = |_: &str| Some("x".repeat(40));
        let cfg = parse("queue: { kind: embedded, visibility_seconds: 0 }").unwrap();
        assert!(cfg.validate(Mode::Job, &env).is_err());
        let cfg = parse(
            "notifier: { kind: webhook, url: 'https://example.com', secret_env: S, queue_size: 0 }",
        )
        .unwrap();
        assert!(cfg.validate(Mode::Job, &env).is_err());
    }

    /// Validate for `yggd serve`, with a sign-in that works, and give the error.
    fn serve_error(yaml: &str) -> String {
        let signed_in = format!(
            "{yaml}\n{}",
            if yaml.contains("auth:") {
                String::new()
            } else {
                format!(
                    "auth: {{ tokens: [ {{ sha256: '{}', id: svc, scopes: [read] }} ] }}",
                    "ab".repeat(32)
                )
            }
        );
        let env = |_: &str| Some("x".repeat(40));
        match parse(&signed_in).and_then(|cfg| cfg.validate(Mode::Serve, &env)) {
            Ok(()) => "accepted".into(),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn folders_stay_under_the_data_directory() {
        // The lock covers only data_dir: files outside of it could be shared
        // by two processes.
        for yaml in [
            "queue: { kind: embedded, folder: /srv/shared/queue }",
            "queue: { kind: embedded, folder: ../queue }",
            "queue: { kind: embedded, folder: '' }",
            "forge: { kind: local, folder: a/../../forge }",
            "forge: { kind: local, folder: '.' }",
            "store: { kind: memory, snapshot: /srv/shared/store.json }",
            "store: { kind: memory, snapshot: ../store.json }",
        ] {
            let err = serve_error(yaml);
            assert!(err.contains("data_dir"), "{yaml}: {err}");
        }
        for yaml in [
            "queue: { kind: embedded, folder: a/queue }",
            "forge: { kind: local, folder: ./forge }",
            "store: { kind: memory, snapshot: null }",
        ] {
            assert_eq!(serve_error(yaml), "accepted", "{yaml}");
        }
    }

    #[test]
    fn a_secret_in_the_wrong_place_is_not_repeated() {
        let secret = ["hush", "hush", "42"].join("-");
        // The secret itself instead of the name of a variable.
        let err = serve_error(&format!(
            "notifier: {{ kind: webhook, url: 'https://hooks.example.com', secret_env: '{secret}' }}"
        ));
        assert!(err.contains("notifier.secret_env"), "{err}");
        assert!(!err.contains(&secret), "{err}");
        // Many tokens have only letters, digits and `_`, like a name.
        let part = "aB3".repeat(12);
        for secret in [["ghp", &part].join("_"), "ab12".repeat(10)] {
            let key = format!("api_key_env: {secret}");
            for (field, part) in [
                (
                    "forge.token_env",
                    format!(
                        "forge: {{ kind: github, owner: acme, repo: memory, token_env: {secret} }}"
                    ),
                ),
                (
                    "queue.token_env",
                    format!(
                        "queue: {{ kind: nats, url: 'tls://nats.example.com', token_env: {secret} }}"
                    ),
                ),
                (
                    "store.url_env",
                    format!("store: {{ kind: postgres, url_env: {secret} }}"),
                ),
                (
                    "models.writer.api_key_env",
                    format!(
                        "models: {{ writer: {{ kind: openai-compatible, base_url: 'https://models.example.com/v1', model: m, {key} }} }}"
                    ),
                ),
                (
                    "secret_env",
                    format!(
                        "connect: {{ webhooks: [{{ source: tickets, secret_env: [{secret}] }}] }}"
                    ),
                ),
                (
                    "secret_env",
                    format!(
                        "connect: {{ webhooks: [{{ source: tickets, secret_env: {secret} }}] }}"
                    ),
                ),
                (
                    "token_env",
                    format!(
                        "connect: {{ mcp: [{{ source: wiki, url: 'https://mcp.example.com', token_env: {secret}, tool: t, fields: {{ id: /id, time: /time, content: /text }} }}] }}"
                    ),
                ),
            ] {
                let cfg = parse(&format!("auth: {{ dev_actor: dev }}\n{part}")).unwrap();
                let err = cfg.validate(Mode::Serve, &no_env).unwrap_err().to_string();
                assert!(err.contains(field), "{field}: {err}");
                assert!(!err.contains(&secret), "{field}: {err}");
            }
        }
        // A password in the URL.
        for url in [
            format!("https://user:{secret}@hooks.example.com/x"),
            format!("https://{secret}@hooks.example.com/x"),
            format!("http://hooks.example.com/{secret}"),
            format!("https//broken/{secret}"),
        ] {
            let err = serve_error(&format!(
                "notifier: {{ kind: webhook, url: '{url}', secret_env: S }}"
            ));
            assert!(err.contains("notifier.url"), "{err}");
            assert!(!err.contains(&secret), "{err}");
        }
        // A value that cannot be read at all: the text of the YAML reader.
        let number = "4711".repeat(4);
        let tricky = format!("a\", expected `b`, expected {secret}");
        for (yaml, place) in [
            (
                format!("connect: {{ webhooks: [{{ source: tickets, secret_env: {number} }}] }}"),
                "webhooks[0]: secret_env must be a name or a list of names",
            ),
            (
                format!(
                    "connect: {{ webhooks: [{{ source: tickets, secret_env: [[{secret}]] }}] }}"
                ),
                "webhooks[0]: secret_env must be a name or a list of names",
            ),
            (
                format!("store: {{ kind: postgres, url_env: {number} }}"),
                "config: invalid type: integer, expected a string",
            ),
            (
                format!("store: {{ kind: postgres, url_env: -{number}.5 }}"),
                "config: invalid type: floating point, expected a string",
            ),
            (
                format!("store: {{ kind: {secret} }}"),
                "store.kind: unknown variant, expected `memory`",
            ),
            (
                format!("workers: {{ idle_seconds: {secret} }}"),
                "workers.idle_seconds: invalid type: string, expected u64 at line 1",
            ),
            (
                format!("workers: {{ idle_seconds: '{tricky}' }}"),
                "workers.idle_seconds: invalid type: string, expected u64 at line 1",
            ),
            (
                format!(
                    "connect: {{ webhooks: [{{ source: tickets, secret_env: S, window_seconds: {number} }}] }}"
                ),
                "window_seconds: invalid value: integer, expected u32",
            ),
            (
                format!("notifier: '{tricky}'"),
                "notifier: invalid type: string, expected",
            ),
            (
                format!(
                    "connect: {{ mcp: [{{ source: wiki, url: 'https://mcp.example.com', tool: t, since: {secret} }}] }}"
                ),
                "connect.mcp[0]: since is not a time",
            ),
            // Without a space, the name and the value are one name.
            (
                format!("workers: {{ idle_seconds:{secret} }}"),
                "workers: unknown field, expected one of",
            ),
            (secret.clone(), "invalid type: string, expected struct"),
        ] {
            let err = parse(&yaml).unwrap_err().to_string();
            assert!(err.contains(place), "{place}: {err}");
            for hidden in [&secret, &number] {
                assert!(!err.contains(hidden), "{place}: {err}");
            }
        }
        let err = parse("workers: { idle: 5 }").unwrap_err().to_string();
        assert!(err.contains("unknown field `idle`, expected"), "{err}");
        // A blank secret counts as missing.
        let cfg =
            parse("notifier: { kind: webhook, url: 'https://hooks.example.com', secret_env: S }")
                .unwrap();
        assert!(
            cfg.validate(Mode::Job, &|_: &str| Some(" \n".into()))
                .is_err()
        );
    }

    #[test]
    fn the_open_identity_goes_with_nothing_that_is_public() {
        for (yaml, why) in [
            // Sign-in is configured, but nobody would need it.
            (
                format!(
                    "auth: {{ dev_actor: dev, tokens: [ {{ sha256: '{}', id: svc, scopes: [read] }} ] }}",
                    "ab".repeat(32)
                ),
                "auth.tokens",
            ),
            (
                "auth: { dev_actor: dev, oidc: { issuer: 'https://id.example.com', audience: ygg } }"
                    .into(),
                "auth.oidc",
            ),
            // A proxy in front of the loopback address.
            (
                "allowed_hosts: [ygg.example.com]\nauth: { dev_actor: dev }".into(),
                "allowed_hosts",
            ),
            // No host check: a web page could reach the gateway (DNS rebinding).
            (
                "allowed_hosts: ['*']\nauth: { dev_actor: dev }".into(),
                "allowed_hosts",
            ),
            (
                "public_url: https://ygg.example.com\nauth: { dev_actor: dev }".into(),
                "public_url",
            ),
            ("auth: { dev_actor: ' ' }".into(), "dev_actor"),
        ] {
            let err = serve_error(&yaml);
            assert!(err.contains(why) && err.contains("dev_actor"), "{yaml}: {err}");
        }
        for yaml in [
            "auth: { dev_actor: dev }",
            "allowed_hosts: [localhost, '127.0.0.1:7878', '[::1]:7878', '::1']\nauth: { dev_actor: dev }",
            "public_url: http://localhost:7878\nauth: { dev_actor: dev }",
        ] {
            assert_eq!(serve_error(yaml), "accepted", "{yaml}");
        }
    }

    #[test]
    fn values_that_would_fail_later_are_refused_now() {
        for (yaml, why) in [
            // Without this check `yggd check` says "valid" and `yggd serve` fails.
            (
                "auth: { tokens: [ { sha256: abc, id: svc, scopes: [read] } ] }",
                "auth.tokens",
            ),
            (
                "auth: { oidc: { issuer: id.example.com, audience: ygg } }",
                "auth.oidc.issuer",
            ),
            (
                "auth: { oidc: { issuer: 'https://id.example.com', audience: '' } }",
                "auth.oidc.audience",
            ),
            // `warning` is not a level. The filter reads it as a module name
            // and then hides every log line.
            ("log: { level: warning }", "log.level"),
            ("log: { level: '' }", "log.level"),
            ("log: { level: 'info,ygg_engine=loud' }", "log.level"),
            ("public_url: ygg.example.com", "public_url"),
            // Entries that no Host header can match.
            (
                "allowed_hosts: ['https://ygg.example.com']",
                "allowed_hosts",
            ),
            ("allowed_hosts: ['ygg.example.com/mcp']", "allowed_hosts"),
            ("allowed_hosts: ['']", "allowed_hosts"),
            (
                "workers: { shutdown_seconds: 0 }",
                "workers.shutdown_seconds",
            ),
        ] {
            let err = serve_error(yaml);
            assert!(err.contains(why), "{yaml}: {err}");
        }
        for yaml in [
            "log: { level: 'warn,ygg_engine=debug' }",
            "log: { level: 'off' }",
            "allowed_hosts: ['ygg.example.com:8443', 'YGG.example.com', '*']",
        ] {
            assert_eq!(serve_error(yaml), "accepted", "{yaml}");
        }
    }

    #[test]
    fn two_tokens_cannot_have_the_same_hash() {
        let hash = "ab".repeat(32);
        let err = serve_error(&format!(
            "auth: {{ tokens: [ {{ sha256: '{hash}', id: reader, scopes: [read] }}, {{ sha256: '{}', id: ops, scopes: [admin] }} ] }}",
            hash.to_uppercase()
        ));
        assert!(err.contains("reader") && err.contains("ops"), "{err}");
    }

    #[test]
    fn times_that_no_clock_can_hold_are_refused() {
        let huge = u64::MAX;
        for (yaml, why) in [
            (
                format!("queue: {{ kind: embedded, visibility_seconds: {huge} }}"),
                "queue.visibility_seconds",
            ),
            (
                format!("workers: {{ shutdown_seconds: {huge} }}"),
                "workers.shutdown_seconds",
            ),
            (
                format!("workers: {{ upkeep_seconds: {huge} }}"),
                "workers.upkeep_seconds",
            ),
            (
                format!("workers: {{ pipeline_seconds: {huge} }}"),
                "workers.pipeline_seconds",
            ),
            (
                format!(
                    "notifier: {{ kind: webhook, url: 'https://example.com', secret_env: S, timeout_seconds: {huge} }}"
                ),
                "notifier.timeout_seconds",
            ),
            (
                format!(
                    "notifier: {{ kind: webhook, url: 'https://example.com', secret_env: S, queue_size: {huge} }}"
                ),
                "notifier.queue_size",
            ),
        ] {
            let err = serve_error(&yaml);
            assert!(err.contains(why), "{yaml}: {err}");
        }
    }

    #[test]
    fn the_example_token_hash_belongs_to_no_known_token() {
        // Someone will run a copy of the example without a change.
        let cfg = parse(include_str!("../config.example.yaml")).unwrap();
        for t in &cfg.auth.tokens {
            for word in [
                "", "foo", "bar", "test", "token", "secret", "changeme", "password",
            ] {
                assert_ne!(t.sha256, ygg_mcp::token_hash(word), "{word:?} signs in");
            }
            assert_eq!(
                t.sha256,
                "0".repeat(64),
                "a value that is clearly a gap to fill"
            );
        }
    }

    /// The commented examples of the example file: (title, their YAML).
    fn examples() -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        let mut open = false;
        for line in include_str!("../config.example.yaml").lines() {
            if let Some(title) = line.strip_prefix("# --- example: ") {
                out.push((title.into(), String::new()));
                open = true;
            } else if line == "# --- end" {
                open = false;
            } else if open {
                let (_, text) = out.last_mut().unwrap();
                let line = line.strip_prefix("# ").expect("a commented line");
                text.push_str(line);
                text.push('\n');
            }
        }
        assert!(!open, "an example has no end line");
        out
    }

    /// The examples with exactly these sections.
    fn examples_of(sections: &[&str]) -> Vec<(String, String)> {
        examples()
            .into_iter()
            .filter(|(_, text)| {
                let map: serde_yaml_ng::Mapping = serde_yaml_ng::from_str(text).unwrap();
                map.keys()
                    .map(|k| k.as_str().unwrap())
                    .eq(sections.iter().copied())
            })
            .collect()
    }

    /// The example file with the sections of one commented example.
    fn with_example(text: &str) -> Config {
        let file = include_str!("../config.example.yaml");
        let mut whole: serde_yaml_ng::Mapping = serde_yaml_ng::from_str(file).unwrap();
        let sections: serde_yaml_ng::Mapping = serde_yaml_ng::from_str(text).unwrap();
        whole.extend(sections);
        parse(&serde_yaml_ng::to_string(&whole).unwrap()).unwrap()
    }

    /// Every variable is set. A database variable holds a database URL.
    fn all_set(name: &str) -> Option<String> {
        Some(if name.contains("POSTGRES") {
            "postgres://ygg@db.example.com/ygg".into()
        } else {
            "x".repeat(40)
        })
    }

    /// Each secret of a config is needed: without it, the error names the
    /// variable and the field.
    fn each_secret_is_needed(title: &str, cfg: &Config) {
        let secrets = cfg.secret_envs();
        assert!(secrets.len() > 1, "{title}");
        for (_, missing) in &secrets {
            for blank in [None, Some(" \n".to_string())] {
                let env = |n: &str| {
                    if n == missing {
                        blank.clone()
                    } else {
                        all_set(n)
                    }
                };
                let err = cfg.validate(Mode::Serve, &env).unwrap_err().to_string();
                assert!(err.contains(missing), "{title}: {err}");
                assert!(
                    secrets.iter().any(|(f, n)| n == missing && err.contains(f)),
                    "{title}: {err}"
                );
            }
        }
    }

    #[test]
    fn the_commented_server_examples_work() {
        let examples = examples_of(&["store", "queue", "forge"]);
        assert_eq!(examples.len(), 2);
        let mut kinds = std::collections::BTreeSet::new();
        for (title, text) in &examples {
            let cfg = with_example(text);
            cfg.validate(Mode::Serve, &all_set)
                .unwrap_or_else(|e| panic!("{title}: {e}"));
            assert!(!cfg.uses_local_files(), "{title}");
            kinds.extend([cfg.store.kind(), cfg.queue.kind(), cfg.forge.kind()]);
            each_secret_is_needed(title, &cfg);
        }
        assert_eq!(
            kinds.into_iter().collect::<Vec<_>>(),
            ["gitea", "github", "nats", "postgres"]
        );
        // The first example shows the defaults, so a copy of it changes nothing.
        let first = with_example(&examples[0].1);
        let StoreConfig::Postgres(pg) = &first.store else {
            panic!("{:?}", first.store)
        };
        let mut plain = PgConfig::new("YGG_POSTGRES_URL");
        plain.schema = pg.schema.clone();
        assert_eq!(*pg, plain);
        let QueueConfig::Nats(nats) = &first.queue else {
            panic!("{:?}", first.queue)
        };
        let mut plain = NatsConfig::new(nats.url.clone());
        plain.token_env = nats.token_env.clone();
        assert_eq!(*nats, plain);
        // No field is without an explanation.
        let file = include_str!("../config.example.yaml");
        for field in [
            "url_env",
            "max_connections",
            "schema",
            "word_search",
            "stream",
            "consumer",
            "visibility_seconds",
            "dedup_window_seconds",
            "replicas",
            "token_env",
            "user_env",
            "password_env",
            "creds_file",
            "api_url",
            "owner",
            "repo",
            "branch",
        ] {
            assert!(file.contains(field), "{field}");
        }
    }

    /// The config of the compose stack, with its gaps filled as
    /// deploy/bootstrap.sh does it.
    fn deployed() -> String {
        let script = include_str!("../../../deploy/bootstrap.sh");
        let mut text = include_str!("../../../deploy/config.template.yaml").to_string();
        for (gap, value) in [
            ("__ADMIN_TOKEN_SHA256__", ygg_mcp::token_hash("a token")),
            ("__PORT__", "7878".into()),
            ("__PIPELINE_SECONDS__", "60".into()),
        ] {
            assert!(text.contains(gap), "the template has no {gap}");
            assert!(script.contains(gap), "bootstrap.sh does not fill {gap}");
            text = text.replace(gap, &value);
        }
        assert!(!text.contains("__"), "a gap is left: {text}");
        text
    }

    #[test]
    fn the_compose_stack_has_a_valid_config() {
        let cfg = parse(&deployed()).unwrap();
        cfg.validate(Mode::Serve, &all_set).unwrap();
        assert_eq!(
            [cfg.store.kind(), cfg.queue.kind(), cfg.forge.kind()],
            ["postgres", "nats", "gitea"]
        );
        assert!(!cfg.uses_local_files());
        each_secret_is_needed("compose", &cfg);
        // compose.yaml gives the container every variable that the config names.
        let compose = include_str!("../../../deploy/compose.yaml");
        // Docker ends a container hard after 10 seconds, if not told otherwise.
        assert!(!compose.contains("stop_grace_period"));
        assert!(cfg.workers.shutdown_seconds <= 8);
        for (field, name) in cfg.secret_envs() {
            assert!(
                compose.contains(&format!("      {name}: ")),
                "{field}: {name}"
            );
        }
    }

    #[test]
    fn the_signing_keys_come_only_over_https() {
        let cfg = |oidc: &str| {
            let text =
                format!("listen: 127.0.0.1:0\nauth: {{ oidc: {{ audience: yggdrasil, {oidc} }} }}");
            parse(&text).unwrap()
        };
        for (oidc, field) in [
            ("issuer: 'http://id.example.com'", "auth.oidc.issuer"),
            (
                "issuer: 'https://id.example.com', jwks_uri: 'http://10.0.0.7/keys'",
                "auth.oidc.jwks_uri",
            ),
        ] {
            let err = crate::run::check(&cfg(oidc), &no_env).unwrap_err();
            let err = err.to_string();
            assert!(err.contains(field) && err.contains("https"), "{err}");
        }
        for oidc in [
            "issuer: 'https://id.example.com'",
            "issuer: 'http://127.0.0.1:8080'",
            "issuer: 'http://keycloak:8080/realms/acme'",
        ] {
            let shown = crate::run::check(&cfg(oidc), &no_env).unwrap();
            assert!(!shown.contains("warning"), "{shown}");
        }
        // The keys are safe, but people type their password there.
        let split = "issuer: 'http://id.example.com', jwks_uri: 'https://id.example.com/keys'";
        let shown = crate::run::check(&cfg(split), &no_env).unwrap();
        assert!(shown.contains("warning: auth.oidc.issuer"), "{shown}");
    }

    #[test]
    fn a_login_in_clear_text_gives_a_warning() {
        let nats = "queue: { kind: nats, token_env: T, url: ";
        let gitea = "forge: { kind: gitea, owner: acme, repo: memory, token_env: T, url: ";
        for (part, url, field) in [
            (gitea, "http://git.example.com", Some("forge.url")),
            (gitea, "HTTP://10.0.0.7:3000/git", Some("forge.url")),
            (gitea, "'http://[2001:db8::7]:3000'", Some("forge.url")),
            (gitea, "https://git.example.com", None),
            (gitea, "http://gitea:3000", None),
            (gitea, "http://127.0.0.1:3000", None),
            (gitea, "'http://[::1]:3000'", None),
            (nats, "nats://nats.example.com:4222", Some("queue.url")),
            (
                nats,
                "'tls://a.example.com, b.example.com:4222'",
                Some("queue.url"),
            ),
            (nats, "tls://nats.example.com:4222", None),
            (nats, "nats://nats:4222", None),
        ] {
            let cfg = parse(&format!("auth: {{ dev_actor: dev }}\n{part}{url} }}")).unwrap();
            cfg.validate(Mode::Serve, &all_set).unwrap();
            let warnings = cfg.warnings();
            assert_eq!(warnings.len(), usize::from(field.is_some()), "{url}");
            if let Some(field) = field {
                assert!(warnings[0].starts_with(field), "{warnings:?}");
                let shown = crate::run::check(&cfg, &all_set).unwrap();
                assert!(shown.contains(&format!("warning: {field}")), "{shown}");
            }
        }
        // The key of a model server.
        let chat = "kind: openai-compatible, model: m, base_url: 'http://models.example.com/v1'";
        for (models, field) in [
            (format!("writer: {{ {chat}, api_key_env: K }}"), Some("models.writer.base_url")),
            (
                "decider: { kind: http-decide, url: 'http://models.example.com/decide?code=hush', api_key_env: K }".into(),
                Some("models.decider.url"),
            ),
            (
                format!("reviewers: {{ main: {{ vendor: a, writer: {{ {chat}, api_key_env: K }} }} }}"),
                Some("models.reviewers.main.writer.base_url"),
            ),
            (format!("writer: {{ {chat} }}"), None),
        ] {
            let cfg = parse(&format!("models: {{ {models} }}")).unwrap();
            let warnings = cfg.warnings();
            assert_eq!(warnings.len(), usize::from(field.is_some()), "{warnings:?}");
            if let Some(field) = field {
                assert!(warnings[0].starts_with(field), "{warnings:?}");
                assert!(warnings[0].contains("http://models.example.com/"), "{warnings:?}");
                assert!(!warnings[0].contains("hush"), "{warnings:?}");
            }
        }
        // Without a login there is nothing to steal.
        let cfg = parse("queue: { kind: nats, url: 'nats://nats.example.com' }").unwrap();
        assert!(cfg.warnings().is_empty());
        assert!(parse(&deployed()).unwrap().warnings().is_empty());
    }

    const POSTGRES: &str = "store: { kind: postgres, url_env: YGG_POSTGRES_URL }";

    /// Validate one part for `yggd serve` with this database URL.
    fn part_error(yaml: &str, url: &str) -> String {
        let cfg = match parse(&format!("auth: {{ dev_actor: dev }}\n{yaml}")) {
            Ok(cfg) => cfg,
            Err(e) => return e.to_string(),
        };
        let env = |n: &str| match n {
            "YGG_POSTGRES_URL" => Some(url.to_string()),
            n => all_set(n),
        };
        match cfg.validate(Mode::Serve, &env) {
            Ok(()) => "accepted".into(),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn wrong_server_settings_are_found_without_a_connection() {
        let good = "postgres://ygg@db.example.com/ygg";
        for (yaml, why) in [
            ("store: { kind: postgres }", "url_env"),
            (
                "store: { kind: postgres, url_env: YGG_POSTGRES_URL, url: x }",
                "url",
            ),
            (
                "store: { kind: postgres, url_env: YGG_POSTGRES_URL, max_connections: 0 }",
                "store: max_connections",
            ),
            (
                "store: { kind: postgres, url_env: YGG_POSTGRES_URL, word_search: magic }",
                "unknown variant, expected",
            ),
            (
                "store: { kind: postgres, url_env: YGG_POSTGRES_URL }\nmodels: { embedder: { kind: openai-compatible, base_url: 'http://m.internal/v1', model: e, dim: 60000 } }",
                "models.embedder: vector length 60000",
            ),
            ("queue: { kind: nats }", "url"),
            (
                "queue: { kind: nats, url: 'http://nats.example.com' }",
                "queue: nats: url",
            ),
            (
                "queue: { kind: nats, url: 'nats://n', visibility_seconds: 0 }",
                "queue: nats: visibility_seconds",
            ),
            (
                "queue: { kind: nats, url: 'nats://n', dedup_window_seconds: 18446744073709551615 }",
                "queue: nats: dedup_window_seconds",
            ),
            (
                "queue: { kind: nats, url: 'nats://n', token_env: A, user_env: B, password_env: C }",
                "queue: nats: use only one of",
            ),
            (
                "queue: { kind: nats, url: 'nats://n', creds_file: no-such-file.creds }",
                "creds_file /srv/ygg/no-such-file.creds",
            ),
            (
                "forge: { kind: gitea, url: git.example.com, owner: acme, repo: memory, token_env: T }",
                "forge: the forge address",
            ),
            (
                "forge: { kind: gitea, url: 'https://git.example.com', owner: acme/x, repo: memory, token_env: T }",
                "forge: bad forge owner",
            ),
            (
                "forge: { kind: github, owner: acme, repo: '', token_env: T }",
                "forge: bad forge repo",
            ),
            (
                "forge: { kind: github, owner: acme, repo: memory }",
                "token_env",
            ),
            (
                "forge: { kind: git-hub, owner: acme, repo: memory, token_env: T }",
                "unknown variant",
            ),
        ] {
            let err = part_error(yaml, good);
            assert!(err.contains(why), "{yaml}: {err}");
        }
        for yaml in [
            POSTGRES,
            "queue: { kind: nats, url: 'nats://a.example.com, tls://b.example.com' }",
            "forge: { kind: gitea, url: 'http://gitea:3000/', owner: acme, repo: memory, token_env: T, branch: tree }",
            "forge: { kind: github, owner: acme, repo: memory, token_env: T }",
        ] {
            assert_eq!(part_error(yaml, good), "accepted", "{yaml}");
        }
    }

    #[test]
    fn a_server_login_in_the_wrong_place_is_not_repeated() {
        let secret = ["hush", "hush", "42"].join("-");
        let good = "postgres://ygg@db.example.com/ygg";
        for (yaml, url) in [
            // The value of the variable is wrong.
            (POSTGRES.to_string(), format!("mysql://ygg:{secret}@db/ygg")),
            (
                POSTGRES.to_string(),
                format!("postgres://ygg:{secret}@db:x/ygg"),
            ),
            (
                POSTGRES.to_string(),
                format!("postgres://db/ygg?pasword={secret}"),
            ),
            // The secret stands in the file.
            (
                format!("store: {{ kind: postgres, url_env: 'postgres://ygg:{secret}@db/ygg' }}"),
                good.into(),
            ),
            (
                format!("queue: {{ kind: nats, url: 'nats://ygg:{secret}@n' }}"),
                good.into(),
            ),
            (
                format!("queue: {{ kind: nats, url: 'nats://n', token_env: '{secret}' }}"),
                good.into(),
            ),
            (
                format!(
                    "forge: {{ kind: gitea, url: 'https://ygg:{secret}@git.example.com', owner: acme, repo: memory, token_env: T }}"
                ),
                good.into(),
            ),
            (
                format!(
                    "forge: {{ kind: github, api_url: 'https//ygg:{secret}@x', owner: acme, repo: memory, token_env: T }}"
                ),
                good.into(),
            ),
        ] {
            let err = part_error(&yaml, &url);
            assert_ne!(err, "accepted", "{yaml}");
            assert!(!err.contains(&secret), "{err}");
        }
    }

    #[test]
    fn a_creds_file_is_read_from_the_folder_of_the_config() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("ygg.creds"), "x").unwrap();
        let text = "auth: { dev_actor: dev }\nqueue: { kind: nats, url: 'nats://n', creds_file: ygg.creds }";
        let cfg = Config::parse(text, dir.path()).unwrap();
        cfg.validate(Mode::Serve, &no_env).unwrap();
        // The queue is a server, but the store and the forge are still local.
        assert!(cfg.uses_local_files());
    }

    #[test]
    fn local_files_are_counted_part_by_part() {
        let servers = [
            POSTGRES,
            "queue: { kind: nats, url: 'nats://n' }",
            "forge: { kind: github, owner: acme, repo: memory, token_env: T }",
        ];
        assert!(!parse(&servers.join("\n")).unwrap().uses_local_files());
        for part in 0..3 {
            let mut some = servers.to_vec();
            some.remove(part);
            assert!(parse(&some.join("\n")).unwrap().uses_local_files());
        }
        // A memory store without a snapshot file is no local file.
        let text = format!(
            "store: {{ kind: memory, snapshot: null }}\n{}\n{}",
            servers[1], servers[2]
        );
        assert!(!parse(&text).unwrap().uses_local_files());
    }

    #[test]
    fn the_commented_model_examples_work() {
        let examples = examples_of(&["models"]);
        assert_eq!(examples.len(), 2);
        let mut kinds = std::collections::BTreeSet::new();
        for (title, models) in &examples {
            let cfg = with_example(models);
            cfg.validate(Mode::Serve, &all_set)
                .unwrap_or_else(|e| panic!("{title}: {e}"));
            assert_eq!(cfg.models.reviewers.len(), 3, "{title}");
            assert!(cfg.models.auditor.is_some(), "{title}");
            let built = crate::slots::models(&cfg, &all_set).unwrap();
            assert!(built.decider.semantic(), "{title}");
            for line in models.lines() {
                if let Some((_, rest)) = line.split_once("kind: ") {
                    let word = rest.split([' ', ',']).next().unwrap();
                    kinds.insert(word.to_string());
                }
            }
            each_secret_is_needed(title, &cfg);
        }
        // With the baseline of the active section, every kind has an example.
        assert_eq!(
            kinds.into_iter().collect::<Vec<_>>(),
            ["anthropic", "http-decide", "openai-compatible"]
        );
    }

    const OPENAI: &str = "{ kind: openai-compatible, base_url: 'http://models.internal:8000/v1', model: m, self_hosted: true }";
    const ANTHROPIC: &str = "{ kind: anthropic, model: m }";
    const HTTP_DECIDE: &str =
        "{ kind: http-decide, url: 'http://decider.internal/decide', self_hosted: true }";
    const EMBED: &str =
        "{ kind: openai-compatible, base_url: 'http://models.internal:8001/v1', model: e, dim: 8 }";

    #[test]
    fn every_kind_works_in_every_slot_that_allows_it() {
        let deciders = ["{ kind: baseline }", OPENAI, ANTHROPIC, HTTP_DECIDE];
        let writers = ["{ kind: baseline }", OPENAI, ANTHROPIC];
        let mut good = Vec::new();
        good.extend(deciders.map(|d| format!("decider: {d}")));
        good.extend(
            ["{ kind: baseline }", OPENAI, HTTP_DECIDE].map(|d| format!("confidential: {d}")),
        );
        good.extend(writers.map(|w| format!("writer: {w}")));
        good.extend(["{ kind: baseline }", EMBED].map(|e| format!("embedder: {e}")));
        good.extend(
            writers.map(|w| format!("reviewers: {{ judge: {{ vendor: v, writer: {w} }} }}")),
        );
        good.extend(writers.map(|w| format!("auditor: {{ vendor: v, writer: {w} }}")));
        for slot in good {
            assert_eq!(
                serve_error(&format!("models: {{ {slot} }}")),
                "accepted",
                "{slot}"
            );
        }
        // Kinds that make no sense in a slot.
        for slot in [
            format!("writer: {HTTP_DECIDE}"),
            format!("embedder: {ANTHROPIC}"),
            format!("embedder: {HTTP_DECIDE}"),
            format!("reviewers: {{ judge: {{ vendor: v, writer: {HTTP_DECIDE} }} }}"),
        ] {
            let err = serve_error(&format!("models: {{ {slot} }}"));
            assert!(err.contains("unknown variant"), "{slot}: {err}");
        }
    }

    #[test]
    fn a_wrong_model_setting_names_its_slot() {
        for (slot, why) in [
            (
                "decider: { kind: http-decide, url: 'decider.internal' }",
                "models.decider:",
            ),
            (
                "writer: { kind: openai-compatible, base_url: 'http://m.internal/v1', model: '' }",
                "models.writer:",
            ),
            (
                "embedder: { kind: openai-compatible, base_url: 'http://m.internal/v1', model: e, dim: 0 }",
                "models.embedder:",
            ),
            (
                "reviewers: { judge: { vendor: v, writer: { kind: anthropic, model: m, timeout_secs: 0 } } }",
                "models.reviewers.judge.writer: timeout_secs",
            ),
            (
                "auditor: { vendor: v, writer: { kind: anthropic, model: m, base_url: 'ftp://x' } }",
                "models.auditor.writer: base_url",
            ),
            (
                "decider: { kind: anthropic }",
                "models.decider: the kind anthropic needs the field model",
            ),
            (
                "reviewers: { judge: { vendor: v, writer: { kind: anthropic, effort: low } } }",
                "models.reviewers.judge.writer: the kind anthropic needs the field model",
            ),
            (
                "transcriber: { kind: openai-compatible, base_url: 'http://m.internal/v1', model: '', self_hosted: true }",
                "models.transcriber: transcriber: model is empty",
            ),
            (
                "prices: { currency: EUR, per_million: { m: { input: -1 } } }",
                "models.prices: per_million.m: a price",
            ),
        ] {
            let err = serve_error(&format!("models: {{ {slot} }}"));
            assert!(err.contains(why), "{slot}: {err}");
        }
    }

    #[test]
    fn a_missing_model_key_is_named_with_its_field() {
        let cfg = parse(
            "models: { reviewers: { judge: { vendor: v, writer: { kind: anthropic, model: m, api_key_env: ACME_KEY } } } }",
        )
        .unwrap();
        let err = cfg.validate(Mode::Job, &no_env).unwrap_err().to_string();
        assert!(
            err.contains("ACME_KEY") && err.contains("models.reviewers.judge.writer.api_key_env"),
            "{err}"
        );
        // The key itself in the place of the name is not repeated.
        let key = ["key", "with", "dashes"].join("-");
        let cfg = parse(&format!(
            "models: {{ writer: {{ kind: anthropic, model: m, api_key_env: {key} }} }}"
        ))
        .unwrap();
        let err = cfg.validate(Mode::Job, &no_env).unwrap_err().to_string();
        assert!(
            err.contains("models.writer.api_key_env") && !err.contains(&key),
            "{err}"
        );
    }

    #[test]
    fn the_confidential_slot_refuses_hosted_models() {
        for (slot, why) in [
            (ANTHROPIC, "hosted API"),
            // No statement of the operator.
            (
                "{ kind: http-decide, url: 'http://decider.internal/decide' }",
                "self_hosted: true",
            ),
            (
                "{ kind: openai-compatible, base_url: 'http://models.internal/v1', model: m }",
                "self_hosted: true",
            ),
            // A statement that is not true.
            (
                "{ kind: openai-compatible, base_url: 'https://api.openai.com/v1', model: m, api_key_env: K, self_hosted: true }",
                "hosted API host",
            ),
        ] {
            let cfg = parse(&format!("models: {{ confidential: {slot} }}")).unwrap();
            // In every mode, and also when the key is missing: the slot is the problem.
            for mode in [Mode::Dev, Mode::Serve, Mode::Stdio, Mode::Job, Mode::Init] {
                let err = cfg.validate(mode, &no_env).unwrap_err().to_string();
                assert!(
                    err.contains("models.confidential:") && err.contains(why),
                    "{slot}: {err}"
                );
            }
        }
    }

    /// It hears the raw speech, so the same rule holds.
    #[test]
    fn the_speech_slot_refuses_hosted_models() {
        for (more, why) in [
            ("base_url: 'http://models.internal/v1'", "self_hosted: true"),
            (
                "base_url: 'https://api.openai.com/v1', self_hosted: true",
                "hosted API host",
            ),
            (
                "base_url: 'http://models.internal/v1', self_hosted: true",
                "variable K (from models.transcriber.api_key_env)",
            ),
        ] {
            let slot = format!("{{ kind: openai-compatible, model: m, api_key_env: K, {more} }}");
            let cfg = parse(&format!("models: {{ transcriber: {slot} }}")).unwrap();
            let err = cfg.validate(Mode::Job, &no_env).unwrap_err().to_string();
            assert!(
                err.contains("models.transcriber") && err.contains(why),
                "{slot}: {err}"
            );
        }
        let cfg = parse(&format!(
            "auth: {{ tokens: [ {{ sha256: '{}', id: svc, scopes: [read] }} ] }}",
            "ab".repeat(32)
        ));
        let summary = crate::run::check(&cfg.unwrap(), &no_env).unwrap();
        assert!(summary.contains("speech to text: off"), "{summary}");
    }
}
