//! Build the slots (store, queue, forge, models, notifier) from the config.

use crate::config::{
    Config, DeciderConfig, EmbedderConfig, Env, ForgeConfig, NotifierConfig, QueueConfig,
    ReviewerConfig, StoreConfig, WriterConfig, resolve_secret,
};
use crate::notify::{WebhookNotifier, WebhookSettings};
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use ygg_core::ports::{
    Clock, Decider, Embedder, Forge, LogNotifier, Notifier, Queue, Store, Writer,
};
use ygg_core::{Error, Result};
use ygg_engine::{Engine, Models, Reviewer};
use ygg_forge::LocalForge;
use ygg_models::{BaselineDecider, BaselineWriter, HashEmbedder};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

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
        std::fs::create_dir_all(dir).map_err(|e| {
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
    /// The notifier, to drain at shutdown.
    pub notifier: NotifierHandle,
}

impl Slots {
    /// Write the memory store's snapshot file. Blocking file I/O runs on a
    /// blocking thread. Does nothing for other stores.
    pub async fn flush(&self) -> Result<()> {
        let Some(memory) = self.memory.clone() else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || memory.flush())
            .await
            .map_err(|e| Error::internal(format!("flush task: {e}")))?
    }
}

fn decider(cfg: &DeciderConfig) -> Arc<dyn Decider> {
    match cfg {
        DeciderConfig::Baseline {} => Arc::new(BaselineDecider),
    }
}

fn writer(cfg: &WriterConfig) -> Arc<dyn Writer> {
    match cfg {
        WriterConfig::Baseline {} => Arc::new(BaselineWriter),
    }
}

fn embedder(cfg: &EmbedderConfig) -> Arc<dyn Embedder> {
    match cfg {
        EmbedderConfig::Baseline {} => Arc::new(HashEmbedder),
    }
}

fn reviewer(name: &str, cfg: &ReviewerConfig) -> Reviewer {
    Reviewer {
        name: name.to_string(),
        vendor: cfg.vendor.clone(),
        writer: writer(&cfg.writer),
    }
}

/// Build the model slots.
pub fn models(cfg: &Config) -> Models {
    let m = &cfg.models;
    Models {
        decider: decider(&m.decider),
        confidential: decider(&m.confidential),
        writer: writer(&m.writer),
        embedder: embedder(&m.embedder),
        reviewers: m
            .reviewers
            .iter()
            .map(|(name, r)| (name.clone(), reviewer(name, r)))
            .collect(),
        auditor: m.auditor.as_ref().map(|r| reviewer("auditor", r)),
    }
}

/// Build every slot and the engine. Reads the secrets from `env`. Needs a
/// Tokio runtime (the webhook notifier starts a task). The caller holds the
/// data directory lock.
pub fn build(cfg: &Config, env: Env<'_>, clock: Arc<dyn Clock>) -> Result<Slots> {
    let data = &cfg.data_dir;
    let (store, memory): (Arc<dyn Store>, Option<Arc<MemoryStore>>) = match &cfg.store {
        StoreConfig::Memory { snapshot } => {
            let m = Arc::new(match snapshot {
                Some(file) => MemoryStore::open(data.join(file), clock.clone())?,
                None => MemoryStore::new(clock.clone()),
            });
            (m.clone(), Some(m))
        }
    };
    let queue: Arc<dyn Queue> = match &cfg.queue {
        QueueConfig::Embedded {
            folder,
            visibility_seconds,
        } => Arc::new(EmbeddedQueue::open(
            data.join(folder),
            Duration::from_secs(*visibility_seconds),
        )?),
    };
    let forge: Arc<dyn Forge> = match &cfg.forge {
        ForgeConfig::Local { folder } => Arc::new(LocalForge::open(data.join(folder))?),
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
    let engine = Arc::new(Engine::new(
        store,
        queue,
        forge,
        models(cfg),
        notifier.notifier(),
        clock,
    ));
    Ok(Slots {
        engine,
        memory,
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

    #[test]
    fn the_models_follow_the_config() {
        let cfg = Config::dev("/tmp/x", "127.0.0.1:0", "dev");
        let m = models(&cfg);
        assert_eq!(
            m.reviewers.keys().collect::<Vec<_>>(),
            ["judge", "judge-2", "main"]
        );
        assert_eq!(m.reviewers["main"].name, "main");
        assert!(m.auditor.is_none());
        assert!(!m.decider.semantic());
    }
}
