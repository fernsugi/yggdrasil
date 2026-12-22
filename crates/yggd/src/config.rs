//! The deployment config: where the parts run and how they connect.
//!
//! Policy is not here. Policy lives in the tree repository. Secrets are not
//! here either: the file only names environment variables (fields that end
//! in `_env`), and their values are read at start.

use serde::Deserialize;
use std::collections::BTreeMap;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use ygg_core::{Error, Result};
use ygg_mcp::AuthConfig;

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
    /// the config file.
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

/// A decision model.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DeciderConfig {
    /// The offline word-overlap stand-in. For dev mode and tests.
    Baseline {},
}

/// A writer model.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum WriterConfig {
    /// The offline stand-in writer. For dev mode and tests.
    Baseline {},
}

/// An embedding model.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum EmbedderConfig {
    /// The offline hashing embedder. For dev mode and tests.
    Baseline {},
}

/// One AI reviewer.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewerConfig {
    /// Vendor label. Reviewers of one level should come from different vendors.
    pub vendor: String,
    /// The model that reviews.
    #[serde(default)]
    pub writer: WriterConfig,
}

/// The model slots.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelsConfig {
    /// Decision model for choices.
    #[serde(default)]
    pub decider: DeciderConfig,
    /// Decision model for the confidential filter. Must be self-hosted.
    #[serde(default)]
    pub confidential: DeciderConfig,
    /// Writer for extraction, comparison and summaries.
    #[serde(default)]
    pub writer: WriterConfig,
    /// Embedding model.
    #[serde(default)]
    pub embedder: EmbedderConfig,
    /// AI reviewers by the name that `levels.yaml` uses. Default: `main`,
    /// `judge` and `judge-2`, the names of the default levels.
    #[serde(default = "default_reviewers")]
    pub reviewers: BTreeMap<String, ReviewerConfig>,
    /// The independent auditor. None turns the sample check off.
    #[serde(default)]
    pub auditor: Option<ReviewerConfig>,
}

fn default_reviewers() -> BTreeMap<String, ReviewerConfig> {
    ["main", "judge", "judge-2"]
        .into_iter()
        .map(|n| {
            (
                n.to_string(),
                ReviewerConfig {
                    vendor: "baseline".into(),
                    writer: WriterConfig::Baseline {},
                },
            )
        })
        .collect()
}

impl Default for ModelsConfig {
    fn default() -> Self {
        Self {
            decider: DeciderConfig::default(),
            confidential: DeciderConfig::default(),
            writer: WriterConfig::default(),
            embedder: EmbedderConfig::default(),
            reviewers: default_reviewers(),
            auditor: None,
        }
    }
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
    /// False gives a gateway-only process.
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
    /// Longest wait for the workers at shutdown.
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
    30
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
    /// A filter such as `info` or `info,ygg_engine=debug`. `RUST_LOG` wins.
    #[serde(default = "default_level")]
    pub level: String,
}

fn default_level() -> String {
    "info".into()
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
    /// The kind, for example `memory` or `baseline`.
    fn kind(&self) -> &'static str;
}

impl Kind for StoreConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Memory { .. } => "memory",
        }
    }
}
impl Kind for QueueConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Embedded { .. } => "embedded",
        }
    }
}
impl Kind for ForgeConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Local { .. } => "local",
        }
    }
}
impl Kind for DeciderConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Baseline {} => "baseline",
        }
    }
}
impl Kind for WriterConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Baseline {} => "baseline",
        }
    }
}
impl Kind for EmbedderConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Baseline {} => "baseline",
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
        Self {
            listen: listen.into(),
            public_url: None,
            allowed_hosts: Vec::new(),
            data_dir: data_dir.into(),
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
            log: LogConfig::default(),
        }
    }

    /// Parse config text. `base` is the folder that a relative `data_dir`
    /// is read from.
    pub fn parse(text: &str, base: &Path) -> Result<Self> {
        let mut cfg: Config =
            serde_yaml_ng::from_str(text).map_err(|e| Error::invalid(format!("config: {e}")))?;
        if cfg.data_dir.is_relative() {
            cfg.data_dir = base.join(&cfg.data_dir);
        }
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
    pub fn secret_envs(&self) -> Vec<(&'static str, String)> {
        let mut out = Vec::new();
        if let NotifierConfig::Webhook { secret_env, .. } = &self.notifier {
            out.push(("notifier.secret_env", secret_env.clone()));
        }
        out
    }

    /// True when a part keeps its data in local files under `data_dir`.
    /// Such a process locks the folder.
    pub fn uses_local_files(&self) -> bool {
        let store = match &self.store {
            StoreConfig::Memory { snapshot } => snapshot.is_some(),
        };
        let queue = match &self.queue {
            QueueConfig::Embedded { .. } => true,
        };
        let forge = match &self.forge {
            ForgeConfig::Local { .. } => true,
        };
        store || queue || forge
    }

    /// Check the config before a start. Each problem gives a message that
    /// says what to change.
    pub fn validate(&self, mode: Mode, env: Env<'_>) -> Result<()> {
        for (field, name) in self.secret_envs() {
            resolve_secret(env, field, &name)?;
        }
        if let NotifierConfig::Webhook {
            url,
            timeout_seconds,
            queue_size,
            ..
        } = &self.notifier
        {
            crate::notify::check_url(url)?;
            if *timeout_seconds == 0 || *queue_size == 0 {
                return Err(Error::invalid(
                    "notifier: timeout_seconds and queue_size must be above 0",
                ));
            }
        }
        if let QueueConfig::Embedded {
            visibility_seconds: 0,
            ..
        } = &self.queue
        {
            return Err(Error::invalid("queue.visibility_seconds must be above 0"));
        }
        for name in self.models.reviewers.keys() {
            if name.trim().is_empty() {
                return Err(Error::invalid("models.reviewers: a reviewer needs a name"));
            }
        }
        let auth = &self.auth;
        if mode == Mode::Stdio && (!auth.tokens.is_empty() || auth.oidc.is_some()) {
            return Err(Error::invalid(
                "yggd stdio has no sign-in, so it runs only in dev mode: remove auth.tokens and auth.oidc from this config, or use yggd serve",
            ));
        }
        if !mode.listens() {
            return Ok(());
        }
        let loopback = listen_is_loopback(&self.listen)?;
        if auth.dev_actor.is_some() && !loopback {
            return Err(Error::invalid(format!(
                "auth.dev_actor lets every request in without sign-in, so it works only on a loopback address (127.0.0.1 or ::1); listen is {:?}. Remove dev_actor and configure auth.tokens or auth.oidc",
                self.listen
            )));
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

/// Read a secret from the environment. A missing or empty variable is an
/// error that names the variable (never a value).
pub fn resolve_secret(env: Env<'_>, field: &str, name: &str) -> Result<String> {
    if name.trim().is_empty() {
        return Err(Error::invalid(format!(
            "{field} must name an environment variable"
        )));
    }
    match env(name) {
        Some(v) if !v.is_empty() => Ok(v),
        _ => Err(Error::invalid(format!(
            "the environment variable {name} (from {field}) is not set"
        ))),
    }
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

impl Default for DeciderConfig {
    fn default() -> Self {
        Self::Baseline {}
    }
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self::Baseline {}
    }
}

impl Default for EmbedderConfig {
    fn default() -> Self {
        Self::Baseline {}
    }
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
            vec![("notifier.secret_env", "YGG_WEBHOOK_SECRET".to_string())]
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
            "log: { format: xml }",
            "log: { colour: true }",
        ] {
            let err = parse(text).err().unwrap_or_else(|| panic!("{text} parsed"));
            assert!(err.to_string().starts_with("invalid: config:"), "{err}");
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
}
