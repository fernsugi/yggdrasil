//! Build the slots (store, queue, forge, models, notifier) from the config.

use crate::config::{
    Config, Env, ForgeConfig, NotifierConfig, QueueConfig, ReviewerConfig, StoreConfig, in_field,
    resolve_secret,
};
use crate::notify::{WebhookNotifier, WebhookSettings};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::ports::{
    Clock, Delivery, Forge, LogNotifier, Merged, NewPr, Notifier, PrInfo, Queue, Store, Transcriber,
};
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};
use ygg_engine::{Engine, Models, Reviewer};
use ygg_forge::{GitHubConfig, GitHubForge, GiteaConfig, GiteaForge, LocalForge};
use ygg_models::config::{build_decider, build_embedder, build_transcriber, build_writer};
use ygg_queue::{EmbeddedQueue, NatsConfig, NatsQueue};
use ygg_store::{MemoryStore, PgConfig, PgStore};

/// Name of the lock file in the data directory.
pub const LOCK_FILE: &str = "yggd.lock";

/// An exclusive lock on the data directory. Only one process may use the
/// local files at a time. The lock ends when this value is dropped (or the
/// process ends).
#[derive(Debug)]
pub struct DataLock {
    _file: File,
    path: PathBuf,
}

impl DataLock {
    /// Take the lock, or fail when another process holds it.
    pub fn acquire(dir: &Path) -> Result<Self> {
        create_private(dir).map_err(|e| {
            Error::external(format!(
                "cannot create the data directory {}: {e}",
                dir.display()
            ))
        })?;
        let path = dir.join(LOCK_FILE);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|e| Error::external(format!("cannot open {}: {e}", path.display())))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file, path }),
            Err(TryLockError::WouldBlock) => Err(Error::Conflict(format!(
                "another yggd process uses the data directory {}; stop it first (yggd job and yggd stdio cannot run next to a server on the same local files)",
                dir.display()
            ))),
            Err(TryLockError::Error(e)) => Err(Error::external(format!(
                "cannot lock {}: {e}",
                path.display()
            ))),
        }
    }

    /// The lock file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Make a folder that only this user can read: the local files hold raw
/// events and held items. A folder that exists stays as it is.
fn create_private(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

/// The notifier, with a handle to drain it at shutdown.
#[derive(Clone)]
pub enum NotifierHandle {
    /// Notices go to the log.
    Log,
    /// Notices go to a webhook.
    Webhook(Arc<WebhookNotifier>),
}

impl NotifierHandle {
    /// The notifier for the engine.
    pub fn notifier(&self) -> Arc<dyn Notifier> {
        match self {
            Self::Log {} => Arc::new(LogNotifier),
            Self::Webhook(w) => w.clone(),
        }
    }

    /// Deliver the waiting notices, until `deadline`. False when the
    /// deadline ended the wait.
    pub async fn drain(&self, deadline: Duration) -> bool {
        match self {
            Self::Log => true,
            Self::Webhook(w) => w.drain(deadline).await,
        }
    }
}

/// Everything a process needs: the engine and handles for shutdown.
pub struct Slots {
    /// The engine, with all slots in it.
    pub engine: Arc<Engine>,
    /// The memory store, when the store is one: it needs flushing.
    pub memory: Option<Arc<MemoryStore>>,
    /// The PostgreSQL store, when the store is one: it needs closing.
    pub postgres: Option<Arc<PgStore>>,
    /// The NATS queue, when the queue is one: it needs closing.
    pub nats: Option<Arc<NatsQueue>>,
    /// The notifier, to drain at shutdown.
    pub notifier: NotifierHandle,
}

impl Slots {
    /// Write the memory store's snapshot file. Does nothing for other stores.
    pub async fn flush(&self) -> Result<()> {
        match &self.memory {
            Some(memory) => flush(memory).await,
            None => Ok(()),
        }
    }

    /// Close the connections to the queue and the database. Nothing works
    /// after it, so call it last. Waits for calls that still run.
    pub async fn close(&self) {
        if let Some(nats) = &self.nats {
            nats.close().await;
        }
        if let Some(postgres) = &self.postgres {
            postgres.close().await;
        }
    }
}

/// Write the snapshot file on a blocking thread.
async fn flush(memory: &Arc<MemoryStore>) -> Result<()> {
    let memory = memory.clone();
    tokio::task::spawn_blocking(move || memory.flush())
        .await
        .map_err(|e| Error::internal(format!("flush task: {e}")))?
}

/// A queue next to a memory store. An acknowledged event is gone for good,
/// but the memory store is written only from time to time. So this queue
/// writes the store first: after a crash, an event is still in the queue or
/// its result is in the store file. When the store cannot be written, the
/// event stays in the queue.
struct SaveBeforeAck {
    queue: Arc<dyn Queue>,
    memory: Arc<MemoryStore>,
}

/// A forge next to a memory store. A merge or a closed pull request stays in
/// the forge for good. So this forge writes the store first: after a crash,
/// the store file knows the pull request and holds the text of its cards.
struct SaveBeforeMerge {
    forge: Arc<dyn Forge>,
    memory: Arc<MemoryStore>,
}

#[async_trait]
impl Forge for SaveBeforeMerge {
    async fn head(&self) -> Result<Option<String>> {
        self.forge.head().await
    }
    async fn is_public(&self) -> Result<Option<bool>> {
        self.forge.is_public().await
    }
    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        self.forge.init(files, message).await
    }
    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        self.forge.read(rev, path).await
    }
    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        self.forge.list(rev).await
    }
    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        // The text of the change is staged now. Save it with the pull request.
        flush(&self.memory).await?;
        self.forge.open_pr(new).await
    }
    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        self.forge.find_pr(branch).await
    }
    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        self.forge.get_pr(id).await
    }
    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        self.forge.open_prs().await
    }
    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        self.forge.pr_paths(id).await
    }
    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        message: &str,
    ) -> Result<String> {
        self.forge.commit_to_pr(id, head, changes, message).await
    }
    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        self.forge.set_body(id, body).await
    }
    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        self.forge.comment(id, text).await
    }
    async fn merge(&self, seen: &PrInfo, message: &str) -> Result<Merged> {
        flush(&self.memory).await?;
        self.forge.merge(seen, message).await
    }
    async fn close(&self, id: &str) -> Result<()> {
        flush(&self.memory).await?;
        self.forge.close(id).await
    }
}

#[async_trait]
impl Queue for SaveBeforeAck {
    async fn publish(&self, subject: &str, payload: &[u8], dedup_id: Option<&str>) -> Result<()> {
        self.queue.publish(subject, payload, dedup_id).await
    }
    async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>> {
        self.queue.pull(max, wait).await
    }
    async fn ack(&self, delivery: &Delivery) -> Result<()> {
        if let Err(e) = flush(&self.memory).await {
            tracing::error!(error = %e, "cannot write the store: the event stays in the queue");
            return Err(e);
        }
        self.queue.ack(delivery).await
    }
    async fn nack(&self, delivery: &Delivery, delay: Duration) -> Result<()> {
        self.queue.nack(delivery, delay).await
    }
    async fn extend(&self, delivery: &Delivery) -> Result<()> {
        self.queue.extend(delivery).await
    }
    fn redelivery(&self) -> Duration {
        self.queue.redelivery()
    }
    async fn depth(&self) -> Result<u64> {
        self.queue.depth().await
    }
}

fn reviewer(field: &str, name: &str, cfg: &ReviewerConfig, env: Env<'_>) -> Result<Reviewer> {
    let writer = build_writer(&cfg.writer, env)
        .map_err(|e| in_field(&format!("models.{field}.writer"), e))?;
    Ok(Reviewer {
        name: name.to_string(),
        vendor: cfg.vendor.clone(),
        writer,
    })
}

/// Build the model slots. Reads the API keys from `env`. An error names the
/// config field that is wrong.
pub fn models(cfg: &Config, env: Env<'_>) -> Result<Models> {
    let m = &cfg.models;
    let mut reviewers = BTreeMap::new();
    for (name, r) in &m.reviewers {
        let built = reviewer(&format!("reviewers.{name}"), name, r, env)?;
        reviewers.insert(name.clone(), built);
    }
    Ok(Models {
        decider: build_decider(&m.decider, env).map_err(|e| in_field("models.decider", e))?,
        confidential: build_decider(&m.confidential, env)
            .map_err(|e| in_field("models.confidential", e))?,
        writer: build_writer(&m.writer, env).map_err(|e| in_field("models.writer", e))?,
        embedder: build_embedder(&m.embedder, env).map_err(|e| in_field("models.embedder", e))?,
        reviewers,
        auditor: m
            .auditor
            .as_ref()
            .map(|r| reviewer("auditor", "auditor", r, env))
            .transpose()?,
    })
}

/// Build the speech-to-text model, when the config has one.
pub fn transcriber(cfg: &Config, env: Env<'_>) -> Result<Option<Arc<dyn Transcriber>>> {
    let config = cfg.models.transcriber.as_ref();
    let built = config.map(|c| build_transcriber(c, env)).transpose();
    built.map_err(|e| in_field("models.transcriber", e))
}

/// Put the name of a part in front of an error at the start, and what to do
/// about it behind. The result is one line, also when a server sent several.
fn at_start(part: &str, e: Error, help: impl Fn(&Error) -> String) -> Error {
    let advice = help(&e);
    let line = |why: String| {
        let why = why.split_whitespace().collect::<Vec<_>>().join(" ");
        let why = why.trim_end_matches('.');
        if advice.is_empty() {
            format!("{part}: {why}")
        } else {
            format!("{part}: {why}. {advice}")
        }
    };
    match e {
        Error::NotFound(why) => Error::NotFound(line(why)),
        Error::Invalid(why) => Error::Invalid(line(why)),
        Error::Conflict(why) => Error::Conflict(line(why)),
        Error::Denied(why) => Error::Denied(line(why)),
        Error::Unavailable(why) => Error::Unavailable(line(why)),
        Error::Internal(why) => Error::Internal(line(why)),
        Error::External(why) => Error::External(line(why)),
        limited @ Error::RateLimited { .. } => Error::External(line(limited.to_string())),
    }
}

async fn postgres(
    pg: &PgConfig,
    env: Env<'_>,
    clock: Arc<dyn Clock>,
    dim: usize,
) -> Result<Arc<PgStore>> {
    let url = resolve_secret(env, "store.url_env", &pg.url_env)?;
    // The engine looks which model made the vectors, and says what to do.
    let pg = &PgConfig {
        any_length: true,
        ..pg.clone()
    };
    let store = PgStore::connect(&url, pg, clock, dim).await.map_err(|e| {
        at_start("store", e, |e| match e {
            Error::External(_) | Error::Denied(_) | Error::NotFound(_) => format!(
                "Check that the server is up, the host, the user, the password and the database in the variable {}, and that the user can make tables in the schema",
                pg.url_env
            ),
            _ => String::new(),
        })
    })?;
    tracing::info!(words = ?store.word_search(), dim, "connected to PostgreSQL");
    Ok(Arc::new(store))
}

async fn nats(cfg: &NatsConfig, env: Env<'_>) -> Result<Arc<NatsQueue>> {
    let queue = NatsQueue::connect(cfg, env).await.map_err(|e| {
        at_start("queue", e, |e| match e {
            Error::Denied(_) => {
                "Check the login and its rights: queue.token_env, queue.user_env with queue.password_env, or queue.creds_file".into()
            }
            Error::External(_) => format!(
                "Check that the NATS server at {} is up and runs with JetStream",
                cfg.url
            ),
            _ => String::new(),
        })
    })?;
    tracing::info!(stream = %cfg.stream, "connected to NATS");
    Ok(Arc::new(queue))
}

/// What to do about an error of a remote forge at the start.
fn forge_help(e: &Error, url: &str, owner: &str, repo: &str, token_env: &str) -> String {
    match e {
        Error::NotFound(_) => format!(
            "Check forge.owner and forge.repo: {owner}/{repo} must exist at {url}, and the account of the token in {token_env} must see it"
        ),
        Error::Denied(_) => format!(
            "Check the token in the variable {token_env}: it must be valid and able to write to {owner}/{repo}"
        ),
        Error::External(_) => format!("Check that the server at {url} is up"),
        _ => String::new(),
    }
}

async fn gitea(c: &GiteaConfig, env: Env<'_>) -> Result<Arc<dyn Forge>> {
    let help = |e: &Error| forge_help(e, &c.url, &c.owner, &c.repo, &c.token_env);
    let failed = |e| at_start("forge", e, help);
    let forge = GiteaForge::connect(c.clone(), env).map_err(failed)?;
    forge.check_access().await.map_err(failed)?;
    Ok(Arc::new(forge))
}

async fn github(c: &GitHubConfig, env: Env<'_>) -> Result<Arc<dyn Forge>> {
    let help = |e: &Error| forge_help(e, &c.api_url, &c.owner, &c.repo, &c.token_env);
    let failed = |e| at_start("forge", e, help);
    let forge = GitHubForge::connect(c.clone(), env).map_err(failed)?;
    forge.check_access().await.map_err(failed)?;
    Ok(Arc::new(forge))
}

/// Build every slot and the engine, and connect to the servers. Reads the
/// secrets from `env`. Needs a Tokio runtime (the webhook notifier starts a
/// task). The caller holds the data directory lock when the parts use local
/// files.
pub async fn build(cfg: &Config, env: Env<'_>, clock: Arc<dyn Clock>) -> Result<Slots> {
    let data = &cfg.data_dir;
    let models = models(cfg, env)?;
    let mut memory = None;
    let mut database = None;
    let store: Arc<dyn Store> = match &cfg.store {
        StoreConfig::Memory { snapshot } => {
            let m = Arc::new(match snapshot {
                Some(file) => MemoryStore::open(data.join(file), clock.clone())?,
                None => MemoryStore::new(clock.clone()),
            });
            memory = Some(m.clone());
            m
        }
        StoreConfig::Postgres(pg) => {
            let p = postgres(pg, env, clock.clone(), models.embedder.dim()).await?;
            database = Some(p.clone());
            p
        }
    };
    let mut remote_queue = None;
    let queue: Arc<dyn Queue> = match &cfg.queue {
        QueueConfig::Embedded {
            folder,
            visibility_seconds,
        } => Arc::new(EmbeddedQueue::open(
            data.join(folder),
            Duration::from_secs(*visibility_seconds),
        )?),
        QueueConfig::Nats(c) => {
            let q = nats(c, env).await?;
            remote_queue = Some(q.clone());
            q
        }
    };
    let forge: Arc<dyn Forge> = match &cfg.forge {
        ForgeConfig::Local { folder } => Arc::new(LocalForge::open(data.join(folder))?),
        ForgeConfig::Gitea(c) => gitea(c, env).await?,
        ForgeConfig::GitHub(c) => github(c, env).await?,
    };
    if memory.is_some() && !cfg.uses_local_files() {
        tracing::warn!(
            "the store keeps everything in the memory of this process: run only one process, and use a store with a file or PostgreSQL for real work"
        );
    }
    let (queue, forge): (Arc<dyn Queue>, Arc<dyn Forge>) = match &memory {
        Some(memory) => (
            Arc::new(SaveBeforeAck {
                queue,
                memory: memory.clone(),
            }),
            Arc::new(SaveBeforeMerge {
                forge,
                memory: memory.clone(),
            }),
        ),
        None => (queue, forge),
    };
    let notifier = match &cfg.notifier {
        NotifierConfig::Log {} => NotifierHandle::Log,
        NotifierConfig::Webhook {
            url,
            secret_env,
            timeout_seconds,
            queue_size,
        } => {
            let secret = resolve_secret(env, "notifier.secret_env", secret_env)?;
            NotifierHandle::Webhook(WebhookNotifier::start(
                WebhookSettings {
                    url: url.clone(),
                    secret,
                    timeout: Duration::from_secs(*timeout_seconds),
                    queue_size: *queue_size,
                },
                clock.clone(),
            )?)
        }
    };
    let mut engine = Engine::new(store, queue, forge, models, notifier.notifier(), clock);
    engine.prices = cfg.models.prices.clone().unwrap_or_default();
    Ok(Slots {
        engine: Arc::new(engine),
        memory,
        postgres: database,
        nats: remote_queue,
        notifier,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_lock_on_the_same_folder_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let first = DataLock::acquire(dir.path()).unwrap();
        assert!(first.path().ends_with(LOCK_FILE));
        let err = DataLock::acquire(dir.path()).unwrap_err();
        assert!(matches!(err, Error::Conflict(_)), "{err}");
        assert!(err.to_string().contains("another yggd process"), "{err}");
        // Another folder is fine.
        let other = tempfile::tempdir().unwrap();
        let _second = DataLock::acquire(other.path()).unwrap();
        // The lock ends with its holder.
        drop(first);
        let _again = DataLock::acquire(dir.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_new_data_directory_is_private() {
        use std::os::unix::fs::PermissionsExt;
        // The local files hold raw events and held items.
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("a/data");
        let _lock = DataLock::acquire(&data).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&data), 0o700);
        // A folder that exists keeps the permissions that the operator gave it.
        let shared = dir.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        std::fs::set_permissions(&shared, PermissionsExt::from_mode(0o750)).unwrap();
        let _other = DataLock::acquire(&shared).unwrap();
        assert_eq!(mode(&shared), 0o750);
    }

    #[tokio::test]
    async fn an_event_stays_in_the_queue_until_the_store_is_on_disk() {
        use ygg_core::ports::SystemClock;
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("store");
        let clock = Arc::new(SystemClock);
        let memory = Arc::new(MemoryStore::open(folder.join("store.json"), clock.clone()).unwrap());
        let queue = SaveBeforeAck {
            queue: Arc::new(
                EmbeddedQueue::open(dir.path().join("queue"), Duration::from_secs(60)).unwrap(),
            ),
            memory: memory.clone(),
        };
        queue.publish("events", b"one", Some("1")).await.unwrap();
        let got = queue.pull(1, Duration::ZERO).await.unwrap();
        memory
            .kv_put("test", "result", serde_json::json!("done"))
            .await
            .unwrap();
        // A file is in the place of the folder: the store cannot be written.
        std::fs::remove_dir_all(&folder).ok();
        std::fs::write(&folder, b"").unwrap();
        assert!(queue.ack(&got[0]).await.is_err());
        assert_eq!(queue.depth().await.unwrap(), 1);
        std::fs::remove_file(&folder).unwrap();
        queue.ack(&got[0]).await.unwrap();
        assert_eq!(queue.depth().await.unwrap(), 0);
        let saved = MemoryStore::open(folder.join("store.json"), clock).unwrap();
        assert_eq!(
            saved.kv_get("test", "result").await.unwrap(),
            Some(serde_json::json!("done"))
        );
    }

    #[tokio::test]
    async fn nothing_merges_or_closes_until_the_store_is_on_disk() {
        use ygg_core::ports::{PrState, SystemClock};
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("store");
        let clock = Arc::new(SystemClock);
        let memory = Arc::new(MemoryStore::open(folder.join("store.json"), clock.clone()).unwrap());
        let forge = SaveBeforeMerge {
            forge: Arc::new(LocalForge::open(dir.path().join("forge")).unwrap()),
            memory: memory.clone(),
        };
        let file = |path: &str| FileChange {
            path: path.into(),
            content: Some(b"text".to_vec()),
        };
        let base = forge.init(vec![file("a")], "init").await.unwrap();
        let new = |branch: &str| NewPr {
            branch: branch.into(),
            base: base.clone(),
            title: "t".into(),
            body: String::new(),
            message: "m".into(),
            author: None,
            changes: vec![file(branch)],
        };
        let one = forge.open_pr(new("one")).await.unwrap();
        let two = forge.open_pr(new("two")).await.unwrap().id;
        let put = |value: &'static str| memory.kv_put("test", "pr", value.into());
        put("known").await.unwrap();
        // A file is in the place of the folder: the store cannot be written.
        std::fs::remove_dir_all(&folder).ok();
        std::fs::write(&folder, b"").unwrap();
        assert!(forge.merge(&one, "m").await.is_err());
        assert!(forge.close(&two).await.is_err());
        assert!(forge.open_pr(new("three")).await.is_err());
        for id in [&one.id, &two] {
            assert_eq!(forge.get_pr(id).await.unwrap().state, PrState::Open);
        }
        std::fs::remove_file(&folder).unwrap();
        let saved = async || {
            let store = MemoryStore::open(folder.join("store.json"), clock.clone()).unwrap();
            store.kv_get("test", "pr").await.unwrap()
        };
        forge.merge(&one, "m").await.unwrap();
        assert_eq!(saved().await, Some("known".into()));
        put("newer").await.unwrap();
        forge.close(&two).await.unwrap();
        assert_eq!(saved().await, Some("newer".into()));
    }

    #[test]
    fn the_models_follow_the_config() {
        let cfg = Config::dev("/tmp/x", "127.0.0.1:0", "dev");
        let m = models(&cfg, &|_: &str| None).unwrap();
        assert_eq!(
            m.reviewers.keys().collect::<Vec<_>>(),
            ["judge", "judge-2", "main"]
        );
        assert_eq!(m.reviewers["main"].name, "main");
        assert!(m.auditor.is_none());
        assert!(!m.decider.semantic());
    }
}
