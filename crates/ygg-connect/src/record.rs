//! What operators see about webhook sources, drop folders and MCP sources.
//! The rows live in the same place as the state of the WASM connectors, and
//! `health` shows them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use ygg_core::{Error, Result};
use ygg_engine::{CONNECTOR_STATE, Engine};

use crate::failing::{Failing, News, tell_admins};
use crate::folder::FOLDER;
use crate::mcp::MCP;
use crate::runner::RunState;
use crate::sandbox::{cut, one_line};

/// Trouble of one kind goes to the audit log at most this often: anyone who
/// knows the address can cause a bad call.
const ERROR_EVERY: TimeDelta = TimeDelta::minutes(1);

/// The same text goes there again at most this often. A folder that is
/// read-only for a day is one problem, not thousands.
const SAME_ERROR_EVERY: TimeDelta = TimeDelta::hours(1);

/// Longest error text in the state, in bytes.
const MAX_ERROR_BYTES: usize = 500;

/// Trouble with the signature of a call. Anyone can cause it.
pub(crate) const SIGNATURE: &str = "signature";

/// Items of an MCP source that were left out.
const ITEMS: &str = "items";

/// A file of a drop folder.
const FILE: &str = "file";
const FILE_NOTICE: &str = "file notice";

/// The state of a webhook source, a drop folder or an MCP source.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SourceState {
    /// `webhook`, `folder` or `mcp`.
    #[serde(rename = "type")]
    pub kind: String,
    /// `ok`, or `error` when the last pass or file of a folder or the last
    /// run of an MCP source failed. A refused webhook call does not change
    /// it: anyone can send one.
    pub state: RunState,
    /// The last time that events came in. For an MCP source, the last run
    /// that worked, also when nothing was new.
    pub last_success: Option<DateTime<Utc>>,
    /// The last error since then, or why items were skipped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// What the last error is about, for example `file`, `folder`, `mcp`,
    /// `items`, `events` or `signature`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error_in: Option<String>,
    /// Since when nothing works, and whether the admins heard of it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failing: Option<Failing>,
    /// Events submitted so far.
    pub events: u64,
    /// Items with missing or bad fields so far. Only an MCP source skips
    /// them: a webhook and a folder refuse the whole request or file.
    pub skipped: u64,
}

impl SourceState {
    fn good(&mut self) -> News {
        self.clear();
        News::works(&mut self.failing)
    }

    fn clear(&mut self) {
        self.state = RunState::Ok;
        self.last_error = None;
        self.last_error_in = None;
    }

    fn bad(&mut self, what: &str, text: &str) {
        self.state = RunState::Error;
        self.last_error = Some(text.into());
        self.last_error_in = Some(what.into());
    }
}

/// Writes the state of one source.
pub(crate) struct Recorder {
    engine: Arc<Engine>,
    kind: &'static str,
    source: String,
    changing: tokio::sync::Mutex<()>,
    /// The last text and its time in the audit log, for each kind of trouble.
    noted: Mutex<BTreeMap<&'static str, (String, DateTime<Utc>)>>,
    /// The row can say that the source is broken: from this process, or from
    /// the one before.
    maybe_broken: AtomicBool,
}

impl Recorder {
    pub(crate) fn new(engine: Arc<Engine>, kind: &'static str, source: &str) -> Self {
        Self {
            engine,
            kind,
            source: source.to_string(),
            changing: Default::default(),
            noted: Default::default(),
            maybe_broken: AtomicBool::new(true),
        }
    }

    /// The key of the row: a name with `/` can never be a WASM connector.
    pub(crate) fn key(&self) -> String {
        format!("{}/{}", self.kind, self.source)
    }

    /// Write a first row, so that the source is visible before its first event.
    pub(crate) async fn announce(&self) -> Result<()> {
        self.try_change(|_| News::Nothing).await.map(|_| ())
    }

    async fn try_change(&self, change: impl FnOnce(&mut SourceState) -> News) -> Result<News> {
        let _held = self.changing.lock().await;
        let store = &self.engine.store;
        let mut state: SourceState = store
            .kv_get(CONNECTOR_STATE, &self.key())
            .await?
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        let news = change(&mut state);
        state.kind = self.kind.into();
        let row = serde_json::to_value(state)?;
        store.kv_put(CONNECTOR_STATE, &self.key(), row).await?;
        Ok(news)
    }

    async fn change(&self, change: impl FnOnce(&mut SourceState) -> News) {
        match self.try_change(change).await {
            Ok(news) => {
                let source = &self.source;
                news.tell(&self.engine, self.what(), source, self.kind)
                    .await;
            }
            Err(e) => {
                tracing::warn!(source = %self.source, error = %e, "cannot save the source state");
            }
        }
    }

    /// The kind of source, for people.
    fn what(&self) -> &'static str {
        match self.kind {
            FOLDER => "The drop folder",
            MCP => "The MCP source",
            _ => "The webhook",
        }
    }

    /// Events came in.
    pub(crate) async fn success(&self, events: usize) {
        let now = self.engine.now();
        self.change(|s| {
            s.last_success = Some(now);
            s.events += events as u64;
            s.good()
        })
        .await;
    }

    /// A file was taken. It says nothing about the other files: only a whole
    /// pass can say that the folder works ([`Recorder::works`]).
    pub(crate) async fn took_file(&self, events: usize) {
        let now = self.engine.now();
        self.change(|s| {
            s.last_success = Some(now);
            s.events += events as u64;
            if s.last_error_in.as_deref() == Some(FILE) {
                s.clear();
            }
            News::Nothing
        })
        .await;
    }

    /// Events came in, but the run did not get to its end.
    pub(crate) async fn count(&self, events: usize) {
        if events > 0 {
            self.change(|s| {
                s.events += events as u64;
                News::Nothing
            })
            .await;
        }
    }

    /// The source works, but some of its items were left out.
    pub(crate) async fn skipped(&self, items: usize, why: &Error) {
        let text = cut(&why.to_string(), MAX_ERROR_BYTES);
        if self.due(ITEMS, &text) {
            self.note(ITEMS, &text, why).await;
        }
        self.change(|s| {
            s.skipped += items as u64;
            s.last_error = Some(text);
            s.last_error_in = Some(ITEMS.into());
            News::Nothing
        })
        .await;
    }

    /// The folder works. This ends an earlier [`Recorder::broken`].
    pub(crate) async fn works(&self) {
        if self.maybe_broken.swap(false, Ordering::Relaxed) {
            self.change(|s| match s.last_error_in.as_deref() {
                Some(what) if what == self.kind => s.good(),
                // A bad file stays on record.
                _ => News::works(&mut s.failing),
            })
            .await;
        }
    }

    /// The whole folder or the MCP source does not work now.
    pub(crate) async fn broken(&self, e: &Error) {
        self.maybe_broken.store(true, Ordering::Relaxed);
        let text = cut(&e.to_string(), MAX_ERROR_BYTES);
        if self.due(self.kind, &text) {
            self.note(self.kind, &text, e).await;
        }
        let now = self.engine.now();
        self.change(|s| {
            s.bad(self.kind, &text);
            News::failed(&mut s.failing, now, &text)
        })
        .await;
    }

    /// A call was refused or the store did not work. The source stays `ok`.
    pub(crate) async fn trouble(&self, what: &'static str, e: &Error) {
        let text = cut(&e.to_string(), MAX_ERROR_BYTES);
        if !self.due(what, &text) {
            tracing::debug!(source = %self.source, kind = self.kind, what, "source error again");
            return;
        }
        self.note(what, &text, e).await;
        let now = self.engine.now();
        self.change(|s| {
            // A stranger must not hide an error of the source itself.
            let other = s.last_error_in.as_deref().is_some_and(|w| w != SIGNATURE);
            if what != SIGNATURE || !other {
                s.last_error = Some(text.clone());
                s.last_error_in = Some(what.into());
            }
            // Only refused calls for an hour: maybe the secret changed.
            News::failed(&mut s.failing, now, &text)
        })
        .await;
    }

    /// A file was bad. This goes on record in every case. The admins hear of
    /// it, because nobody else misses what the file says.
    pub(crate) async fn bad_file(&self, e: &Error) {
        let text = cut(&e.to_string(), MAX_ERROR_BYTES);
        self.note(FILE, &text, e).await;
        self.change(|s| {
            s.bad(FILE, &text);
            News::Nothing
        })
        .await;
        // One for many bad files.
        if self.due(FILE_NOTICE, "") {
            let title = format!("{} {} cannot use a file: {text}", self.what(), self.source);
            let detail = json!({ "source": self.source, "error": text });
            tell_admins(&self.engine, "file_failed", title, detail).await;
        }
    }

    fn due(&self, what: &'static str, text: &str) -> bool {
        let now = self.engine.now();
        let mut noted = self.noted.lock().unwrap_or_else(PoisonError::into_inner);
        let due = noted.get(what).is_none_or(|(last, at)| {
            let wait = if last == text {
                SAME_ERROR_EVERY
            } else {
                ERROR_EVERY
            };
            // A time in the future means that the clock moved back.
            now - *at >= wait || now < *at
        });
        if due {
            noted.insert(what, (text.to_string(), now));
        }
        due
    }

    async fn note(&self, what: &str, text: &str, e: &Error) {
        // The text can repeat what came from outside, for example a file name.
        let error = one_line(text);
        tracing::warn!(source = %self.source, kind = self.kind, what, %error, "source error");
        self.engine
            .audit(
                "system",
                "error.connector",
                &self.source,
                json!({ "error": text, "code": e.code(), "in": what, "type": self.kind }),
            )
            .await;
    }
}
