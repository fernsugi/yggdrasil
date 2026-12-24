//! A server can stand still in the middle of a pass: its machine is paused, or
//! a call hangs. After some minutes another server takes over and goes on. When
//! the first one wakes up, it still has the old state in its memory. It must
//! not write that over the new one.
//!
//! So a pass puts a mark of its own into the store when its turn starts. Before
//! each change of the store or the forge it looks whether the mark is still
//! there. When another pass has started since, the change is an error, and the
//! pass ends.
//!
//! The turn belongs to the running task. What a pass calls needs to know
//! nothing about it, and a tool call or the pipeline has no turn.

use crate::engine::ns;
use async_trait::async_trait;
use serde_json::json;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use ygg_core::ports::{Forge, Merged, NewPr, PrInfo, Store};
use ygg_core::repo::FileChange;
use ygg_core::{Error, Result};

tokio::task_local! {
    static TURN: Arc<Turn>;
}

/// The turn of a pass. It ends when another pass with the same name starts.
pub(crate) struct Turn {
    store: Arc<dyn Store>,
    name: &'static str,
    mark: String,
    over: AtomicBool,
}

impl Turn {
    /// The turn of an earlier pass with this name is over from now on. `store`
    /// is the plain one, without a check of its own.
    pub async fn start(store: Arc<dyn Store>, name: &'static str) -> Result<Arc<Self>> {
        // A pass that slept must not end the turn of the one that goes on.
        still_ours().await?;
        let mark = uuid::Uuid::new_v4().simple().to_string();
        store.kv_put(ns::TURN, name, json!(mark)).await?;
        Ok(Arc::new(Self {
            store,
            name,
            mark,
            over: AtomicBool::new(false),
        }))
    }

    /// Do this work in the turn.
    pub async fn run<T>(self: &Arc<Self>, work: impl Future<Output = T>) -> T {
        TURN.scope(self.clone(), Box::pin(work)).await
    }

    /// True when another server can have taken over. The pass must stop.
    pub fn is_over(&self) -> bool {
        self.over.load(Ordering::Relaxed)
    }

    pub fn end(&self) {
        self.over.store(true, Ordering::Relaxed);
    }

    /// Looks once more, for after the last change. The look comes before each
    /// change. When a server stands still right between the two, this one change
    /// still happens, and it is too late.
    pub async fn is_lost(&self) -> bool {
        // An error of the store says nothing about the turn.
        let _ = self.check().await;
        self.is_over()
    }

    pub fn mark(&self) -> &str {
        &self.mark
    }

    async fn check(&self) -> Result<()> {
        if !self.is_over() {
            let mark = self.store.kv_get(ns::TURN, self.name).await?;
            if mark.is_some_and(|m| m.as_str() == Some(&self.mark)) {
                return Ok(());
            }
            tracing::warn!(
                name = self.name,
                "another server took over; this pass stops"
            );
            self.end();
        }
        Err(Error::Conflict(format!(
            "another server took over this work ({})",
            self.name
        )))
    }
}

/// Call this before a change. It is an error when the change belongs to a pass
/// whose turn is over.
pub(crate) async fn still_ours() -> Result<()> {
    match TURN.try_with(Arc::clone) {
        Ok(turn) => turn.check().await,
        Err(_) => Ok(()),
    }
}

/// The forge as the engine uses it: a pass changes it only in its turn.
pub(crate) struct InTurn(pub Arc<dyn Forge>);

#[async_trait]
impl Forge for InTurn {
    async fn head(&self) -> Result<Option<String>> {
        self.0.head().await
    }

    async fn init(&self, files: Vec<FileChange>, message: &str) -> Result<String> {
        still_ours().await?;
        self.0.init(files, message).await
    }

    async fn read(&self, rev: &str, path: &str) -> Result<Option<Vec<u8>>> {
        self.0.read(rev, path).await
    }

    async fn list(&self, rev: &str) -> Result<Vec<(String, String)>> {
        self.0.list(rev).await
    }

    async fn open_pr(&self, new: NewPr) -> Result<PrInfo> {
        still_ours().await?;
        self.0.open_pr(new).await
    }

    async fn find_pr(&self, branch: &str) -> Result<Option<PrInfo>> {
        self.0.find_pr(branch).await
    }

    async fn get_pr(&self, id: &str) -> Result<PrInfo> {
        self.0.get_pr(id).await
    }

    async fn open_prs(&self) -> Result<Vec<PrInfo>> {
        self.0.open_prs().await
    }

    async fn pr_paths(&self, id: &str) -> Result<Vec<String>> {
        self.0.pr_paths(id).await
    }

    async fn commit_to_pr(
        &self,
        id: &str,
        head: &str,
        changes: Vec<FileChange>,
        message: &str,
    ) -> Result<String> {
        still_ours().await?;
        self.0.commit_to_pr(id, head, changes, message).await
    }

    async fn set_body(&self, id: &str, body: &str) -> Result<()> {
        still_ours().await?;
        self.0.set_body(id, body).await
    }

    async fn comment(&self, id: &str, text: &str) -> Result<()> {
        still_ours().await?;
        self.0.comment(id, text).await
    }

    async fn merge(&self, id: &str, head: &str, message: &str) -> Result<Merged> {
        still_ours().await?;
        self.0.merge(id, head, message).await
    }

    async fn close(&self, id: &str) -> Result<()> {
        still_ours().await?;
        self.0.close(id).await
    }

    async fn is_public(&self) -> Result<Option<bool>> {
        self.0.is_public().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ygg_core::ports::SystemClock;
    use ygg_store::MemoryStore;

    #[tokio::test]
    async fn a_pass_changes_nothing_after_another_one_started() {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new(Arc::new(SystemClock)));
        // Outside of a pass everything goes.
        still_ours().await.unwrap();
        let first = Turn::start(store.clone(), "review").await.unwrap();
        let other = Turn::start(store.clone(), "upkeep").await.unwrap();
        first.run(still_ours()).await.unwrap();

        let second = Turn::start(store.clone(), "review").await.unwrap();
        assert!(!first.is_over(), "it does not know yet");
        let late = first.run(still_ours()).await;
        assert!(matches!(late, Err(Error::Conflict(_))), "{late:?}");
        assert!(first.is_over());
        // It cannot take the turn back either.
        let again = first.run(Turn::start(store.clone(), "sync")).await;
        assert!(again.is_err());
        second.run(still_ours()).await.unwrap();
        other.run(still_ours()).await.unwrap();

        // A turn inside a turn: the inner one counts.
        second
            .run(async {
                let sync = Turn::start(store.clone(), "sync").await.unwrap();
                sync.run(still_ours()).await.unwrap();
                still_ours().await.unwrap();
            })
            .await;
    }
}
