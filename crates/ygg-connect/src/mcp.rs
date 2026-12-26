//! MCP servers that exist already, as sources: one tool of a remote server
//! is called every few minutes, and the items in its result become events.
//!
//! The operator names the server, the tool with its arguments, and where the
//! fields of an event are in an item. Everything that comes from the server
//! is data. Nothing in it changes these settings. Only the text for the next
//! page goes back into the arguments.
//!
//! A run submits each page before it asks for the next one. The store keeps
//! where the next run starts: the newest time of the items of all complete
//! runs (`since`), and the cursor when more pages wait. To read an item
//! twice does no harm: the reader remembers what it submitted, and the queue
//! drops repeats by `source:id`. An item with a missing or bad field is
//! skipped and counted, and the others go on.
//!
//! A lease in the store lets only one process at a time read a source. A run
//! that failed is made again later, and each time the wait is longer.

mod client;
mod result;

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use rmcp::model::JsonObject;
use serde::de::{Deserializer, Error as _};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use url::Url;
use ygg_core::env::variable;
use ygg_core::event::{EventKind, parse_time};
use ygg_core::ids::sha256_hex;
use ygg_core::{Error, Result};
use ygg_engine::Engine;

use self::client::{Client, Session};
use self::result::Page;
pub use self::result::{Fields, Pointers};
use crate::fetch::is_loopback;
use crate::ingest::{Ingest, People};
use crate::record::Recorder;
use crate::runner::{backoff, is_over, no_panic};

/// The kind of these sources in the state.
pub(crate) const MCP: &str = "mcp";

/// Where each source goes on, by its name: a [`Progress`].
const PROGRESS: &str = "connector.mcp";

/// The value of an argument that stands for the start of the run.
const SINCE: &str = "{since}";

/// The value of an argument that stands for the next page.
const CURSOR: &str = "{cursor}";

/// Most items that a source remembers, the same number as in the built-in
/// queue.
const MAX_KNOWN: usize = 100_000;

/// Shortest accepted token, in bytes. A shorter one could not be taken out of
/// a text without hitting normal words.
const MIN_TOKEN_BYTES: usize = 8;

/// Longest wait after repeated failures.
const MAX_BACKOFF: Duration = Duration::from_secs(3600);

/// Failed runs in a row with the same saved page until the run starts again at
/// the first page. A server can forget what stands for a page. But most
/// failures are short, and a long list would never end if each one of them
/// went back to its start.
const MAX_CURSOR_TRIES: u32 = 6;

/// After this many empty pages in a row, times `max_pages`, the list is over.
/// Some lists have empty pages in the middle, but some tools name a next page
/// for ever.
const MAX_EMPTY_RUNS: u32 = 5;

/// Longest time between two looks at the due time.
const MAX_TICK: Duration = Duration::from_secs(5);

/// Time for the store and the queue, next to the time of the calls.
const LEASE_MARGIN: Duration = Duration::from_secs(60);

/// One MCP server that is read as a source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpSource {
    /// The name of the source of all events from this server.
    pub source: String,
    /// The address of the server (Streamable HTTP): `https`, or `http` to
    /// this machine.
    pub url: String,
    /// The variable with the bearer token. Without it, no token is sent.
    #[serde(default)]
    pub token_env: Option<String>,
    /// The tool that gives the items. No other tool is called.
    pub tool: String,
    /// The arguments of the tool. A value that is the text `{since}` or
    /// `{cursor}` stands for the start of the run or for the next page. It
    /// is left out while there is none.
    #[serde(default)]
    pub arguments: JsonObject,
    /// Where the list of items is in the result, as a JSON pointer. The
    /// default is the result itself. One object is a list with one item.
    #[serde(default)]
    pub items: String,
    /// Where the text for the next page is in the result, as a JSON pointer.
    /// Without it, there is only one page.
    #[serde(default)]
    pub next: Option<String>,
    /// Where the fields of an event are in an item.
    pub fields: Fields,
    /// The kind of all events.
    #[serde(default = "default_kind")]
    pub kind: EventKind,
    /// The team for items that name none.
    #[serde(default)]
    pub team: Option<String>,
    /// What the people ids in the items are.
    #[serde(default)]
    pub people: People,
    /// Where the first run starts. Without it, the first run asks for
    /// everything.
    #[serde(default, deserialize_with = "time")]
    pub since: Option<DateTime<Utc>>,
    /// Time between the starts of two runs, in seconds.
    #[serde(default = "default_poll")]
    pub poll_seconds: u32,
    /// Most pages in one run. The next run goes on with the page after them.
    #[serde(default = "default_pages")]
    pub max_pages: u32,
    /// Longest time for one call, in seconds.
    #[serde(default = "default_timeout")]
    pub timeout_seconds: u32,
    /// Largest answer to one call, in bytes.
    #[serde(default = "default_response_bytes")]
    pub max_response_bytes: usize,
}

fn default_kind() -> EventKind {
    EventKind::Doc
}
fn default_poll() -> u32 {
    300
}
fn default_pages() -> u32 {
    20
}
fn default_timeout() -> u32 {
    60
}
fn default_response_bytes() -> usize {
    16 * 1024 * 1024
}

fn time<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<DateTime<Utc>>, D::Error> {
    let text = Option::<String>::deserialize(d)?;
    text.map(|t| parse_time(&t).ok_or_else(|| D::Error::custom("since is not a time")))
        .transpose()
}

/// True when a value, or a value in it, is this text.
fn has(value: &Value, text: &str) -> bool {
    match value {
        Value::String(s) => s == text,
        Value::Array(list) => list.iter().any(|v| has(v, text)),
        Value::Object(map) => map.values().any(|v| has(v, text)),
        _ => false,
    }
}

/// The value with the start and the cursor in their places. `None` when it
/// stands for something that is not known yet.
fn fill(value: &Value, since: Option<&Value>, cursor: Option<&Value>) -> Option<Value> {
    Some(match value {
        Value::String(s) if s == SINCE => since?.clone(),
        Value::String(s) if s == CURSOR => cursor?.clone(),
        Value::Array(list) => list.iter().filter_map(|v| fill(v, since, cursor)).collect(),
        Value::Object(map) => Value::Object(fill_all(map, since, cursor)),
        other => other.clone(),
    })
}

fn fill_all(map: &JsonObject, since: Option<&Value>, cursor: Option<&Value>) -> JsonObject {
    let filled = |(k, v): (&String, &Value)| Some((k.clone(), fill(v, since, cursor)?));
    map.iter().filter_map(filled).collect()
}

impl McpSource {
    /// Check that the environment has the token. An error names the source and
    /// the variable, never the value.
    pub fn check_token(&self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        self.token(env).map(|_| ()).map_err(|e| self.fault(&e))
    }

    /// The variable with the token, and the token.
    fn token(
        &self,
        env: impl Fn(&str) -> Option<String>,
    ) -> std::result::Result<Option<(String, String)>, String> {
        let Some(name) = &self.token_env else {
            return Ok(None);
        };
        let token = env(name).unwrap_or_default().trim().to_string();
        if token.len() < MIN_TOKEN_BYTES {
            return Err(format!(
                "the token in {} is missing or shorter than {MIN_TOKEN_BYTES} bytes",
                variable("token_env", name)
            ));
        }
        if !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(format!(
                "the token in {name} has characters that a token cannot have"
            ));
        }
        Ok(Some((name.clone(), token)))
    }

    fn fault(&self, text: &str) -> Error {
        Error::invalid(format!("MCP source {:?}: {text}", self.source))
    }

    /// Check the settings. The error says what is wrong.
    pub(crate) fn validate(&self) -> std::result::Result<(), String> {
        let url = Url::parse(&self.url).map_err(|e| format!("the url is not valid: {e}"))?;
        if url.scheme() != "https" && !(url.scheme() == "http" && is_loopback(&url)) {
            return Err("the url needs https (http works only for this machine)".into());
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err("the url has a user name or a password; use token_env".into());
        }
        if self.tool.is_empty() {
            return Err("tool is empty".into());
        }
        let limits = [self.poll_seconds, self.max_pages, self.timeout_seconds];
        if limits.contains(&0) || self.max_response_bytes == 0 {
            return Err("a limit is 0".into());
        }
        let fields = self.fields.all();
        if let Some((name, _)) = fields[..3].iter().find(|(_, p)| p.0.is_empty()) {
            return Err(format!("fields.{name} is empty"));
        }
        let pointers = fields.iter().flat_map(|(_, p)| &p.0);
        for p in pointers.chain([&self.items]).chain(&self.next) {
            if !p.is_empty() && !p.starts_with('/') {
                return Err(format!("{p:?} is not a JSON pointer: it starts with \"/\""));
            }
        }
        let used = |text| self.arguments.values().any(|v| has(v, text));
        if used(CURSOR) != self.next.is_some() {
            return Err(format!(
                "for more than one page, set next and an argument with the value {CURSOR:?}"
            ));
        }
        if self.since.is_some() && !used(SINCE) {
            return Err(format!("since needs an argument with the value {SINCE:?}"));
        }
        Ok(())
    }

    /// A hash of the settings that say what is read.
    fn query(&self) -> Result<String> {
        Ok(sha256_hex(serde_json::to_vec(&(
            &self.url,
            &self.tool,
            &self.arguments,
            &self.items,
            &self.next,
            &self.fields,
            &self.since,
        ))?))
    }
}

/// Where a source goes on, in the store. A row of an older version can have
/// fewer fields.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct Progress {
    /// See [`McpSource::query`]. With another one the source starts again: a
    /// time and a cursor say nothing about other settings.
    query: String,
    /// Newest time of the items of all complete runs.
    since: Option<DateTime<Utc>>,
    /// The next page of a run that is not complete.
    cursor: Option<Value>,
    /// Newest time of the items of that run so far.
    newest: Option<DateTime<Utc>>,
    /// Pages of the list that are read, up to the cursor.
    pages: u32,
    /// The cursor was given up at a page that always failed: this many pages
    /// came before it. The source works again when a later run gets past it.
    stuck_after: Option<u32>,
    /// Empty pages in a row.
    empty: u32,
    /// The last list did not end by itself.
    endless: bool,
    /// Failed runs in a row that read no page.
    tries: u32,
    /// The wait for the next run begins here: at the start of the last run,
    /// or at its end when it failed. Without it, the next run starts at once.
    waits_from: Option<DateTime<Utc>>,
    /// Failed runs in a row.
    failures: u32,
}

impl Progress {
    /// Go to the first page of the list.
    fn start_again(&mut self) {
        self.cursor = None;
        (self.pages, self.empty, self.tries) = (0, 0, 0);
    }
}

/// What one pass over an MCP source did.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct McpReport {
    /// The source.
    pub source: String,
    /// Pages that were read. 0 when the source was not due.
    pub pages: u32,
    /// Events that were submitted. An item that comes again with the same id
    /// is not submitted again.
    pub events: usize,
    /// Items that were left out because a field is missing or bad.
    pub skipped: usize,
    /// What was wrong with the first one, or that no list was found.
    pub warning: Option<String>,
    /// Why the run failed.
    pub error: Option<String>,
}

/// How a run ended without an error.
enum Ended {
    /// The last page or `max_pages` is reached.
    Done,
    /// The emergency stop or a shutdown came first.
    Interrupted,
    /// The lease ended before the work did, and another process reads the
    /// source now.
    TakenOver,
}

/// Reads one MCP server.
pub struct McpReader {
    engine: Arc<Engine>,
    config: McpSource,
    query: String,
    client: Client,
    ingest: Ingest,
    recorder: Recorder,
    /// The ids that this process submitted. Most runs give some items again,
    /// and all of them when the tool has no start. The queue would drop them,
    /// but each one would write a line into the audit log.
    known: Mutex<HashSet<String>>,
}

impl McpReader {
    /// Make a reader. `env` gives the value of an environment variable. The
    /// server is not called yet.
    pub fn new(
        engine: Arc<Engine>,
        config: McpSource,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        config.validate().map_err(|e| config.fault(&e))?;
        let token = config.token(env).map_err(|e| config.fault(&e))?;
        Ok(Self {
            query: config.query()?,
            client: Client::new(&config, token),
            ingest: Ingest::new(engine.clone(), &config.source)?.with_people(config.people),
            recorder: Recorder::new(engine.clone(), MCP, &config.source),
            known: Mutex::default(),
            engine,
            config,
        })
    }

    /// The settings.
    pub fn config(&self) -> &McpSource {
        &self.config
    }

    /// Make the source visible in `health`.
    pub async fn announce(&self) -> Result<()> {
        self.recorder.announce().await
    }

    /// The key of the state row.
    pub(crate) fn key(&self) -> String {
        self.recorder.key()
    }

    /// Read the source every `poll_seconds` until `cancel`. A call that runs
    /// at that time is given up. The next start makes it again.
    pub async fn run(&self, cancel: CancellationToken) {
        let poll = Duration::from_secs(self.config.poll_seconds.into());
        while !cancel.is_cancelled() {
            self.cycle(&cancel).await;
            tokio::select! {
                () = cancel.cancelled() => {}
                () = tokio::time::sleep(poll.min(MAX_TICK)) => {}
            }
        }
    }

    /// One pass: read the source when it is due.
    pub async fn cycle(&self, cancel: &CancellationToken) -> McpReport {
        let mut report = McpReport {
            source: self.config.source.clone(),
            ..Default::default()
        };
        // A panic in one pass must not end the worker.
        let result = no_panic(self.pass(cancel, &mut report)).await;
        if let Err(e) = result.and_then(|r| r) {
            self.recorder.broken(&e).await;
            report.error = Some(e.to_string());
        }
        report
    }

    /// Start a run when it is time and no other process reads the source.
    async fn pass(&self, cancel: &CancellationToken, report: &mut McpReport) -> Result<()> {
        if !self.is_due(&self.progress().await?) || self.stopped().await? || !self.lease().await? {
            return Ok(());
        }
        // Another process can be done just now.
        let result = match self.progress().await {
            Ok(progress) if self.is_due(&progress) => self.read(progress, cancel, report).await,
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        };
        // Give the lease back: it ends now.
        let _ = self.lease_for(Duration::ZERO).await;
        result
    }

    fn is_due(&self, progress: &Progress) -> bool {
        let wait = match progress.failures {
            0 => Duration::from_secs(self.config.poll_seconds.into()),
            n => backoff(n, MAX_BACKOFF),
        };
        is_over(wait, progress.waits_from, self.engine.now())
    }

    async fn stopped(&self) -> Result<bool> {
        self.engine.flag("stop.ingest").await
    }

    /// Take or keep the lease: long enough to open a session and make a call.
    async fn lease(&self) -> Result<bool> {
        let call = Duration::from_secs(self.config.timeout_seconds.into());
        self.lease_for(call * 2 + LEASE_MARGIN).await
    }

    async fn lease_for(&self, time: Duration) -> Result<bool> {
        let name = format!("{MCP}/{}", self.config.source);
        let store = &self.engine.store;
        store.try_lease(&name, &self.engine.instance, time).await
    }

    async fn progress(&self) -> Result<Progress> {
        let store = &self.engine.store;
        let row = store.kv_get(PROGRESS, &self.config.source).await?;
        let saved = row.and_then(|v| serde_json::from_value(v).ok());
        let saved = saved.filter(|p: &Progress| p.query == self.query);
        Ok(saved.unwrap_or_else(|| Progress {
            query: self.query.clone(),
            ..Default::default()
        }))
    }

    async fn save(&self, progress: &Progress) -> Result<()> {
        let row = serde_json::to_value(progress)?;
        let store = &self.engine.store;
        store.kv_put(PROGRESS, &self.config.source, row).await
    }

    /// One run, and what is kept of it.
    async fn read(
        &self,
        mut progress: Progress,
        cancel: &CancellationToken,
        report: &mut McpReport,
    ) -> Result<()> {
        // A process that dies in the middle of a run waits like after one.
        progress.waits_from = Some(self.engine.now());
        self.save(&progress).await?;
        let mut session = None;
        let pages = self.pages(&mut session, &mut progress, cancel, report);
        let ended = no_panic(pages).await.and_then(|r| r);
        if let Some(session) = session {
            session.close().await;
        }
        match &ended {
            Ok(Ended::Done) => progress.failures = 0,
            // Not a failure. The next pass goes on at once.
            Ok(Ended::Interrupted) => progress.waits_from = None,
            // The place in the source belongs to the other process now.
            Ok(Ended::TakenOver) => {}
            Err(_) => {
                progress.failures = progress.failures.saturating_add(1);
                progress.waits_from = Some(self.engine.now());
                if report.pages == 0 {
                    progress.tries += 1;
                }
                if progress.tries >= MAX_CURSOR_TRIES {
                    progress.stuck_after = Some(progress.pages);
                    progress.newest = None;
                    progress.start_again();
                }
            }
        }
        let saved = match &ended {
            Ok(Ended::TakenOver) => Ok(()),
            _ => self.save(&progress).await,
        };
        match &ended {
            // The pages before the bad one say nothing about it.
            Ok(Ended::Done) if progress.stuck_after.is_none() => {
                self.recorder.success(report.events).await;
            }
            _ => self.recorder.count(report.events).await,
        }
        if progress.endless && report.warning.is_none() {
            report.warning =
                Some("the tool always names a next page, also after the last item".into());
        }
        if let Some(warning) = &report.warning {
            let text = match report.skipped {
                0 => warning.clone(),
                n => format!("skipped items: {n}, the first is {warning}"),
            };
            let why = Error::Invalid(text);
            self.recorder.skipped(report.skipped, &why).await;
        }
        ended.and(saved)
    }

    /// Read page after page. `progress` moves with each page.
    async fn pages(
        &self,
        session: &mut Option<Session>,
        progress: &mut Progress,
        cancel: &CancellationToken,
        report: &mut McpReport,
    ) -> Result<Ended> {
        for _ in 0..self.config.max_pages {
            if self.stopped().await? {
                return Ok(Ended::Interrupted);
            }
            let page = tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(Ended::Interrupted),
                page = self.page(session, progress) => page,
            };
            let page = page?;
            report.pages += 1;
            progress.tries = 0;
            if page.items.is_none() && report.warning.is_none() {
                let at = &self.config.items;
                report.warning = Some(format!("there is nothing at {at:?} in the result"));
            }
            let items = page.items.unwrap_or_default();
            if !self.submit_all(&items, progress, cancel, report).await? {
                return Ok(Ended::Interrupted);
            }
            // A slow store can take longer than the lease.
            if !self.lease().await? {
                return Ok(Ended::TakenOver);
            }
            // Only a page that is taken counts. Another one is read again.
            progress.pages = progress.pages.saturating_add(1);
            if progress.stuck_after.is_some_and(|n| progress.pages > n) {
                progress.stuck_after = None;
            }
            progress.empty = match items.is_empty() {
                true => progress.empty.saturating_add(1),
                false => 0,
            };
            let most = self.config.max_pages.saturating_mul(MAX_EMPTY_RUNS);
            let endless = page.next.is_some() && progress.empty >= most;
            progress.cursor = page.next.filter(|_| !endless);
            if progress.cursor.is_none() {
                progress.since = progress.since.max(progress.newest.take());
                (progress.endless, progress.stuck_after) = (endless, None);
                progress.start_again();
                break;
            }
        }
        Ok(Ended::Done)
    }

    /// Ask for the next page. The first call opens the session.
    async fn page(&self, session: &mut Option<Session>, progress: &Progress) -> Result<Page> {
        let session = match session {
            Some(open) => open,
            None => session.insert(self.client.open().await?),
        };
        let since = progress.since.or(self.config.since);
        let since = since.map(|t| json!(t.to_rfc3339_opts(SecondsFormat::AutoSi, true)));
        let cursor = progress.cursor.as_ref();
        let arguments = fill_all(&self.config.arguments, since.as_ref(), cursor);
        let data = self.client.call(session, arguments).await?;
        let (items, next) = (&self.config.items, self.config.next.as_deref());
        Page::read(data, items, next, cursor).map_err(|text| self.client.error(&text))
    }

    /// Submit the items of a page. False when a stop came before the end.
    async fn submit_all(
        &self,
        items: &[Value],
        progress: &mut Progress,
        cancel: &CancellationToken,
        report: &mut McpReport,
    ) -> Result<bool> {
        for (i, item) in items.iter().enumerate() {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            match self.submit(item).await {
                Ok((time, new)) => {
                    report.events += usize::from(new);
                    // One wrong date must not stop the source for ever.
                    let time = Some(time).filter(|t| *t <= self.engine.now());
                    progress.newest = progress.newest.max(time);
                }
                Err(Error::Invalid(reason)) => {
                    if report.skipped == 0 {
                        let (item, page) = (i + 1, report.pages);
                        report.warning = Some(format!("item {item} of page {page}: {reason}"));
                    }
                    report.skipped += 1;
                }
                Err(_) if self.stopped().await.unwrap_or(false) => return Ok(false),
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }

    /// Submit one item, if it is new. Gives its time, and whether it is new.
    /// [`Error::Invalid`] when a field is missing or bad.
    async fn submit(&self, item: &Value) -> Result<(DateTime<Utc>, bool)> {
        let event = self.config.fields.event(item, self.config.kind);
        let (mut event, time) = event.map_err(Error::Invalid)?;
        let id = event.id.clone();
        if self.known().contains(&id) {
            return Ok((time, false));
        }
        event.team = event.team.or_else(|| self.config.team.clone());
        let mut submitted = self.ingest.submit(vec![event]).await?;
        if let Some((_, reason)) = submitted.refused.pop() {
            return Err(Error::Invalid(reason));
        }
        let mut known = self.known();
        if known.len() >= MAX_KNOWN {
            known.clear();
        }
        known.insert(id);
        Ok((time, true))
    }

    fn known(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
