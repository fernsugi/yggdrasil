//! The WebAssembly sandbox: wasmtime with the component model.
//!
//! WASI is linked so that guests from common toolchains can start, but the
//! context grants nothing: no folders, no environment variables, no
//! arguments, a closed stdin, no TCP, no UDP, no name lookup and no
//! `wasi:http`. Clocks and random numbers stay. Stdout and stderr go to a
//! bounded buffer that ends in the log. `http-fetch` is the only way out.
//!
//! Every call gets a fresh store and instance: nothing survives between
//! calls except the cursor that the runner keeps.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Bytes;
use serde_json::Value;
use tokio::io::AsyncWrite;
use wasmtime::component::{Component, HasSelf, Linker, ResourceTable};
use wasmtime::{Store, Trap};
use wasmtime_wasi::cli::{IsTerminal, StdoutStream};
use wasmtime_wasi::p2::{OutputStream, Pollable, StreamResult};
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};
use ygg_core::event::EventKind;
use ygg_core::{Error, Result};

use crate::fetch;
use crate::limits::Limits;
use crate::secrets::SecretSource;

mod bindings {
    wasmtime::component::bindgen!({
        path: "wit",
        world: "connector",
        imports: { default: async },
        exports: { default: async },
    });
}

use bindings::yggdrasil::connector::types as wit;
use bindings::{Connector, ConnectorPre};

/// Fuel between two yields to the async executor. A guest in a busy loop
/// gives the thread back this often, so a timeout can fire.
const YIELD_EVERY: u64 = 1_000_000;

/// The longest time between two yields. A loop of host calls uses little
/// fuel but much time, so the clock must count too.
const YIELD_AFTER: Duration = Duration::from_millis(10);

/// Handles (timers, streams) that one call can have. Each one takes memory
/// of the host.
const MAX_HANDLES: usize = 10_000;

/// Random bytes in one call to WASI. The host makes them before the guest
/// needs room for them.
const MAX_RANDOM_BYTES: u64 = 1024 * 1024;

/// Headers of one HTTP request.
const MAX_HEADERS: usize = 100;

/// The method, the URL and the headers of one HTTP request, in bytes.
const MAX_HEAD_BYTES: usize = 64 * 1024;

/// Largest cursor, in bytes. The host keeps it in its store.
pub const MAX_CURSOR_BYTES: usize = 64 * 1024;

/// Table entries of one call, all tables together.
const MAX_TABLE_ELEMENTS: usize = 1_000_000;

/// Core instances, memories and tables of one call. Real toolchains use a
/// few dozen at most.
const MAX_INSTANCES: usize = 1000;
const MAX_MEMORIES: usize = 50;
const MAX_TABLES: usize = 200;

/// Secret values shorter than this are not removed from text: the search
/// would hit normal words.
const MIN_REDACTED: usize = 4;

/// What the organization granted to one connector, and what its manifest
/// declares. The sandbox enforces it on every call.
#[derive(Clone, Debug, PartialEq)]
pub struct Grant {
    /// Connector name. Used in logs.
    pub name: String,
    /// The only hosts it can reach.
    pub hosts: Vec<String>,
    /// The only secrets it can read.
    pub secrets: Vec<String>,
    /// The organization's config, given to `get-config` as JSON text.
    pub config: Value,
    /// The event kinds that the manifest declares. Other kinds are refused.
    pub data_types: Vec<EventKind>,
    /// The event kinds that the organization allows. Other ones are left out.
    /// `None` allows all that the manifest declares.
    pub allowed: Option<Vec<EventKind>>,
}

/// One event as the connector gave it, before the host maps people and
/// sets the source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawEvent {
    /// The kind of item.
    pub kind: EventKind,
    /// The id in the source system.
    pub id: String,
    /// The time as text (RFC 3339).
    pub time: String,
    /// People ids of the source system.
    pub people: Vec<String>,
    /// Language code.
    pub lang: Option<String>,
    /// Team slug.
    pub team: Option<String>,
    /// Title.
    pub title: Option<String>,
    /// The text.
    pub content: String,
    /// Links: kind and target.
    pub links: Vec<(String, String)>,
}

impl RawEvent {
    /// All text bytes of the event together.
    pub fn bytes(&self) -> usize {
        self.id.len()
            + self.time.len()
            + self.people.iter().map(String::len).sum::<usize>()
            + self.lang.as_ref().map_or(0, String::len)
            + self.team.as_ref().map_or(0, String::len)
            + self.title.as_ref().map_or(0, String::len)
            + self.content.len()
            + self
                .links
                .iter()
                .map(|(k, t)| k.len() + t.len())
                .sum::<usize>()
    }
}

/// The secrets that a call read, with their values. It takes the values out
/// of every text that ends in a log or an error.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Redactor(Vec<(String, String)>);

impl std::fmt::Debug for Redactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|(n, _)| n))
            .finish()
    }
}

impl Redactor {
    pub(crate) fn add(&mut self, name: String, value: &str) {
        if !self.0.iter().any(|(n, _)| *n == name) {
            self.0.push((name, value.to_string()));
            // One value can be the start of another one: the longest first.
            self.0.sort_by_key(|(_, v)| std::cmp::Reverse(v.len()));
        }
    }

    /// The text with `[secret NAME]` in place of each value.
    pub fn clean(&self, text: &str) -> String {
        let mut out = text.to_string();
        for (name, value) in &self.0 {
            if value.len() < MIN_REDACTED {
                continue;
            }
            for form in [value, &quoted(value)] {
                if out.contains(form) {
                    out = out.replace(form, &format!("[secret {name}]"));
                }
            }
        }
        out
    }

    /// The first `max` bytes of the cleaned text. A guest can write a text
    /// as large as its memory, so only the start of it is copied.
    pub(crate) fn clean_start(&self, text: &str, max: usize) -> String {
        let copied = max.saturating_mul(2).saturating_add(self.longest());
        if text.len() <= copied {
            return cut(&self.clean(text), max);
        }
        let mut out = self.clean_part(&text[..text.floor_char_boundary(copied)]);
        out.truncate(out.floor_char_boundary(max));
        out + "..."
    }

    /// Clean the first part of a longer text. The cut can go through a
    /// value, so the end of the part is left out.
    fn clean_part(&self, part: &str) -> String {
        let mut out = self.clean(part);
        out.truncate(out.floor_char_boundary(out.len().saturating_sub(self.longest())));
        out
    }

    /// The length of the longest form of a value.
    fn longest(&self) -> usize {
        let forms = self.0.iter().map(|(_, v)| quoted(v).len());
        forms.max().unwrap_or(0)
    }
}

/// How a value looks in an error text: a line break or a quote in it is an
/// escape there.
fn quoted(value: &str) -> String {
    let quoted = format!("{value:?}");
    quoted[1..quoted.len() - 1].to_string()
}

/// The result of one poll.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    /// New items.
    pub events: Vec<RawEvent>,
    /// Items that are too large: their id and the reason.
    pub refused: Vec<(String, String)>,
    /// Number of items of a kind that the organization does not allow.
    pub left_out: usize,
    /// The next cursor. `None` keeps the old one.
    pub cursor: Option<String>,
    /// True when more items wait.
    pub more: bool,
    /// The secrets that the call read. Clean every text with it that repeats
    /// a field of an event in a log or an error.
    pub secrets: Redactor,
}

/// A webhook call for a connector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebhookCall {
    /// HTTP method.
    pub method: String,
    /// Query string without `?`.
    pub query: String,
    /// Request headers.
    pub headers: Vec<(String, String)>,
    /// Request body.
    pub body: Vec<u8>,
}

/// The connector's answer to a webhook call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebhookReply {
    /// HTTP status for the service.
    pub status: u16,
    /// Content type of the body.
    pub content_type: Option<String>,
    /// Body.
    pub body: Option<Vec<u8>>,
    /// Items the call carried.
    pub events: Vec<RawEvent>,
    /// Items that are too large, like in [`Batch`].
    pub refused: Vec<(String, String)>,
    /// Number of items that are not allowed, like in [`Batch`].
    pub left_out: usize,
    /// The secrets that the call read, like in [`Batch`].
    pub secrets: Redactor,
}

/// Settings of the sandbox host.
#[derive(Clone, Debug, Default)]
pub struct SandboxConfig {
    /// Limits for each call.
    pub limits: Limits,
    /// Allow plain http to loopback addresses (tests and development only).
    pub allow_http_loopback: bool,
}

/// A compiled connector, ready to instantiate.
#[derive(Clone)]
pub struct Compiled {
    pre: ConnectorPre<HostState>,
}

/// The sandbox host: one wasmtime engine, the linker, and the compiled
/// packages by sha256.
pub struct Sandbox {
    engine: wasmtime::Engine,
    linker: Linker<HostState>,
    cache: Mutex<BTreeMap<String, Compiled>>,
    http: ygg_http::reqwest::Client,
    secrets: Arc<dyn SecretSource>,
    config: SandboxConfig,
}

fn wasm_err(context: &str, e: wasmtime::Error) -> Error {
    Error::invalid(format!("{context}: {e:#}"))
}

impl Sandbox {
    /// Make the host.
    pub fn new(config: SandboxConfig, secrets: Arc<dyn SecretSource>) -> Result<Self> {
        let mut cfg = wasmtime::Config::new();
        cfg.wasm_component_model(true);
        cfg.consume_fuel(true);
        cfg.epoch_interruption(true);
        let engine = wasmtime::Engine::new(&cfg).map_err(|e| wasm_err("wasmtime engine", e))?;
        // It must be a thread: a task would wait behind the guest that it
        // has to interrupt. It ends with the last user of the engine.
        let clock = engine.weak();
        std::thread::Builder::new()
            .name("ygg-wasm-clock".into())
            .spawn(move || {
                while let Some(engine) = clock.upgrade() {
                    engine.increment_epoch();
                    drop(engine);
                    std::thread::sleep(YIELD_AFTER);
                }
            })
            .map_err(|e| Error::internal(format!("wasmtime clock: {e}")))?;
        let mut linker: Linker<HostState> = Linker::new(&engine);
        wasmtime_wasi::p2::add_to_linker_async(&mut linker)
            .map_err(|e| wasm_err("link WASI", e))?;
        Connector::add_to_linker::<HostState, HasSelf<HostState>>(&mut linker, |s| s)
            .map_err(|e| wasm_err("link the host interface", e))?;
        Ok(Self {
            engine,
            linker,
            cache: Mutex::new(BTreeMap::new()),
            http: ygg_http::client(config.limits.request_timeout),
            secrets,
            config,
        })
    }

    /// The settings.
    pub fn config(&self) -> &SandboxConfig {
        &self.config
    }

    /// Compile a package, or take it from memory when the same sha256 was
    /// compiled before. Compiled code stays in memory only.
    pub async fn compile(&self, sha256: &str, package: &[u8]) -> Result<Compiled> {
        if let Some(c) = self.lock().get(sha256) {
            return Ok(c.clone());
        }
        let engine = self.engine.clone();
        let bytes = package.to_vec();
        let component = tokio::task::spawn_blocking(move || Component::new(&engine, &bytes))
            .await
            .map_err(|e| Error::internal(format!("compile task: {e}")))?
            .map_err(|e| wasm_err("the package is not a valid component", e))?;
        let pre = self
            .linker
            .instantiate_pre(&component)
            .map_err(|e| wasm_err("the component does not fit the connector world", e))?;
        let pre = ConnectorPre::new(pre)
            .map_err(|e| wasm_err("the component does not export poll-events and webhook", e))?;
        let compiled = Compiled { pre };
        self.lock().insert(sha256.to_string(), compiled.clone());
        Ok(compiled)
    }

    /// Forget compiled packages whose sha256 is not in `keep`.
    pub fn retain(&self, keep: &BTreeSet<String>) {
        self.lock().retain(|k, _| keep.contains(k));
    }

    /// The number of compiled packages in memory.
    pub fn cached(&self) -> usize {
        self.lock().len()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Compiled>> {
        self.cache.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn store(&self, grant: &Grant) -> Result<(Store<HostState>, Stdio)> {
        let limits = self.config.limits.clone();
        let stdio = Stdio {
            out: Capped::new(limits.max_stdio_bytes),
            err: Capped::new(limits.max_stdio_bytes),
        };
        let mut wasi = WasiCtxBuilder::new();
        wasi.stdout(stdio.out.clone())
            .stderr(stdio.err.clone())
            .allow_tcp(false)
            .allow_udp(false)
            .allow_ip_name_lookup(false)
            .max_random_size(MAX_RANDOM_BYTES);
        let state = HostState {
            wasi: wasi.build(),
            table: ResourceTable::new(),
            memory: MemoryLimit {
                max: limits.memory_bytes,
                used: 0,
                hit: false,
                table_elements: 0,
            },
            grant: grant.clone(),
            http: self.http.clone(),
            secrets: self.secrets.clone(),
            allow_http_loopback: self.config.allow_http_loopback,
            requests: 0,
            log_lines: 0,
            secrets_read: Redactor::default(),
            limits,
        };
        let mut store = Store::new(&self.engine, state);
        store.limiter(|s| &mut s.memory);
        // What the host copies out of the guest in one answer. Without this,
        // a small guest could point many list items at the same text and make
        // the host hold it many times.
        store.set_hostcall_fuel(self.config.limits.memory_bytes);
        store.set_max_component_handles(MAX_HANDLES);
        store
            .set_fuel(self.config.limits.fuel)
            .map_err(|e| Error::internal(format!("fuel: {e}")))?;
        store
            .fuel_async_yield_interval(Some(YIELD_EVERY))
            .map_err(|e| Error::internal(format!("fuel: {e}")))?;
        store.set_epoch_deadline(1);
        store.epoch_deadline_async_yield_and_update(1);
        Ok((store, stdio))
    }

    /// Call `poll-events` with a fresh instance.
    pub async fn poll(
        &self,
        compiled: &Compiled,
        grant: &Grant,
        cursor: Option<&str>,
    ) -> Result<Batch> {
        let (mut store, stdio) = self.store(grant)?;
        let limits = self.config.limits.clone();
        let pre = compiled.pre.clone();
        let run = async {
            let instance = pre.instantiate_async(&mut store).await?;
            instance.call_poll_events(&mut store, cursor).await
        };
        let outcome = within(limits.timeout, run).await;
        stdio.flush(store.data());
        let result = finish(&grant.name, "poll", outcome, &store, &limits)?;
        let batch = result.map_err(|e| guest_error(store.data(), &e))?;
        let secrets = std::mem::take(&mut store.data_mut().secrets_read);
        if batch
            .cursor
            .as_ref()
            .is_some_and(|c| c.len() > MAX_CURSOR_BYTES)
        {
            return Err(Error::invalid(format!(
                "{}: the cursor is larger than {MAX_CURSOR_BYTES} bytes",
                grant.name
            )));
        }
        let good = check_events(grant, &limits, batch.events, &secrets)?;
        Ok(Batch {
            events: good.events,
            refused: good.refused,
            left_out: good.left_out,
            cursor: batch.cursor,
            more: batch.more,
            secrets,
        })
    }

    /// Call `webhook` with a fresh instance.
    pub async fn webhook(
        &self,
        compiled: &Compiled,
        grant: &Grant,
        call: WebhookCall,
    ) -> Result<WebhookReply> {
        let (mut store, stdio) = self.store(grant)?;
        let limits = self.config.limits.clone();
        let pre = compiled.pre.clone();
        let request = wit::WebhookRequest {
            method: call.method,
            query: call.query,
            headers: call.headers,
            body: call.body,
        };
        let run = async {
            let instance = pre.instantiate_async(&mut store).await?;
            instance.call_webhook(&mut store, &request).await
        };
        let outcome = within(limits.timeout, run).await;
        stdio.flush(store.data());
        let result = finish(&grant.name, "webhook", outcome, &store, &limits)?;
        let reply = result.map_err(|e| guest_error(store.data(), &e))?;
        let secrets = std::mem::take(&mut store.data_mut().secrets_read);
        if !(200..=599).contains(&reply.status) {
            return Err(Error::invalid(format!(
                "{}: the webhook reply has the status {}",
                grant.name, reply.status
            )));
        }
        if reply
            .body
            .as_ref()
            .is_some_and(|b| b.len() > limits.max_request_bytes)
        {
            return Err(Error::invalid(format!(
                "{}: the body of the webhook reply is larger than {} bytes",
                grant.name, limits.max_request_bytes
            )));
        }
        let good = check_events(grant, &limits, reply.events, &secrets)?;
        Ok(WebhookReply {
            status: reply.status,
            content_type: reply.content_type,
            body: reply.body,
            events: good.events,
            refused: good.refused,
            left_out: good.left_out,
            secrets,
        })
    }
}

/// Run a call for at most `limit`. `None` when the time is up. The clock is
/// also read at every yield: a timer alone would come late while this call
/// keeps the thread busy.
async fn within<T>(limit: Duration, call: impl Future<Output = T>) -> Option<T> {
    let end = Instant::now() + limit;
    let mut call = pin!(call);
    let call = std::future::poll_fn(|cx| {
        if Instant::now() >= end {
            return Poll::Ready(None);
        }
        call.as_mut().poll(cx).map(Some)
    });
    tokio::time::timeout(limit, call).await.ok().flatten()
}

/// Turn the outcome of a call into an error with a clear reason.
fn finish<T>(
    name: &str,
    what: &str,
    outcome: Option<wasmtime::Result<T>>,
    store: &Store<HostState>,
    limits: &Limits,
) -> Result<T> {
    match outcome {
        None => Err(Error::Unavailable(format!(
            "{name}: {what} took longer than the limit of {:?}",
            limits.timeout
        ))),
        Some(Ok(v)) => Ok(v),
        Some(Err(e)) => {
            if e.downcast_ref::<Trap>() == Some(&Trap::OutOfFuel) {
                return Err(Error::Unavailable(format!(
                    "{name}: {what} used all its fuel ({} units)",
                    limits.fuel
                )));
            }
            if store.data().memory.hit {
                return Err(Error::Unavailable(format!(
                    "{name}: {what} went over the memory limit of {} bytes",
                    limits.memory_bytes
                )));
            }
            tracing::debug!(connector = %name, what, trace = ?e.to_string(), "call failed");
            Err(Error::External(format!(
                "{name}: {what} failed: {}",
                why(&e)
            )))
        }
    }
}

/// The causes of a failed call in one line, without the stack trace of the
/// guest. The trace is long and comes first, so a short text for operators
/// would show nothing else.
fn why(e: &wasmtime::Error) -> String {
    let causes: Vec<String> = e
        .chain()
        .map(|c| c.to_string())
        .filter(|c| !c.starts_with("error while executing at wasm backtrace"))
        .collect();
    one_line(&causes.join(": "))
}

fn guest_error(state: &HostState, message: &str) -> Error {
    Error::External(format!(
        "{}: the connector reported an error: {}",
        state.grant.name,
        cut(
            &one_line(&state.secrets_read.clean_start(message, 1000)),
            1000
        )
    ))
}

fn kind_of(k: wit::EventKind) -> EventKind {
    match k {
        wit::EventKind::Meeting => EventKind::Meeting,
        wit::EventKind::Chat => EventKind::Chat,
        wit::EventKind::Code => EventKind::Code,
        wit::EventKind::Doc => EventKind::Doc,
        wit::EventKind::Ticket => EventKind::Ticket,
        wit::EventKind::Voice => EventKind::Voice,
        wit::EventKind::Email => EventKind::Email,
        wit::EventKind::Note => EventKind::Note,
    }
}

/// What is left of the items of one answer after the checks.
#[derive(Default)]
struct Good {
    events: Vec<RawEvent>,
    refused: Vec<(String, String)>,
    left_out: usize,
}

/// Apply the event caps and the data types. An event that is too large is only
/// left out: the next poll would give it again, and it would block the source
/// for ever.
fn check_events(
    grant: &Grant,
    limits: &Limits,
    events: Vec<wit::Event>,
    secrets: &Redactor,
) -> Result<Good> {
    if events.len() > limits.max_events {
        return Err(Error::invalid(format!(
            "{}: {} events in one answer; the limit is {}",
            grant.name,
            events.len(),
            limits.max_events
        )));
    }
    let mut good = Good::default();
    for e in events {
        let raw = RawEvent {
            kind: kind_of(e.kind),
            id: e.id,
            time: e.time,
            people: e.people,
            lang: e.lang,
            team: e.team,
            title: e.title,
            content: e.content,
            links: e.links.into_iter().map(|l| (l.kind, l.target)).collect(),
        };
        let id = || secrets.clean_start(&raw.id, 256);
        if !grant.data_types.contains(&raw.kind) {
            return Err(Error::Denied(format!(
                "{}: the event {:?} has the kind {:?}, which the manifest does not declare",
                grant.name,
                id(),
                raw.kind
            )));
        }
        if grant
            .allowed
            .as_ref()
            .is_some_and(|k| !k.contains(&raw.kind))
        {
            good.left_out += 1;
            continue;
        }
        if raw.bytes() > limits.max_event_bytes {
            let (bytes, limit) = (raw.bytes(), limits.max_event_bytes);
            let reason = format!("it has {bytes} bytes; the limit is {limit}");
            good.refused.push((id(), reason));
            continue;
        }
        good.events.push(raw);
    }
    Ok(good)
}

// ---------------------------------------------------------------- host side

/// The state of one call.
struct HostState {
    wasi: WasiCtx,
    table: ResourceTable,
    memory: MemoryLimit,
    grant: Grant,
    http: ygg_http::reqwest::Client,
    secrets: Arc<dyn SecretSource>,
    allow_http_loopback: bool,
    requests: u32,
    log_lines: u32,
    /// Secrets that this call read. The host removes their values from
    /// everything the connector writes to a log or an error.
    secrets_read: Redactor,
    limits: Limits,
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

/// Caps the linear memory of all memories of one call together, and the
/// tables.
struct MemoryLimit {
    max: usize,
    used: usize,
    hit: bool,
    table_elements: usize,
}

impl wasmtime::ResourceLimiter for MemoryLimit {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        let extra = desired.saturating_sub(current);
        if self.used.saturating_add(extra) > self.max {
            self.hit = true;
            return Ok(false);
        }
        self.used += extra;
        Ok(true)
    }

    fn table_growing(
        &mut self,
        current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        let total = self
            .table_elements
            .saturating_add(desired.saturating_sub(current));
        if total > MAX_TABLE_ELEMENTS {
            return Ok(false);
        }
        self.table_elements = total;
        Ok(true)
    }

    fn instances(&self) -> usize {
        MAX_INSTANCES
    }

    fn tables(&self) -> usize {
        MAX_TABLES
    }

    fn memories(&self) -> usize {
        MAX_MEMORIES
    }
}

impl wit::Host for HostState {}

impl bindings::yggdrasil::connector::host::Host for HostState {
    async fn http_fetch(
        &mut self,
        request: wit::HttpRequest,
    ) -> std::result::Result<wit::HttpResponse, String> {
        let result = self.fetch(request).await;
        if let Err(reason) = &result {
            let text = format!("request refused or failed: {reason}");
            self.write_log(wit::LogLevel::Warn, &text);
        }
        result
    }

    async fn get_secret(&mut self, name: String) -> std::result::Result<String, String> {
        if !self.grant.secrets.contains(&name) {
            let reason = format!(
                "the secret {} is not granted to this connector",
                cut(&name, 128)
            );
            self.write_log(wit::LogLevel::Warn, &reason);
            return Err(reason);
        }
        match self.secrets.get(&name).await {
            Ok(Some(v)) => {
                self.secrets_read.add(name, &v);
                Ok(v)
            }
            Ok(None) => Err(format!("the secret {name} is not set on this host")),
            Err(e) => {
                let text = format!("cannot read the secret {name}: {}", e.code());
                self.write_log(wit::LogLevel::Warn, &text);
                Err(format!("the secret {name} cannot be read"))
            }
        }
    }

    async fn get_config(&mut self) -> String {
        if self.grant.config.is_null() {
            "{}".into()
        } else {
            self.grant.config.to_string()
        }
    }

    async fn log(&mut self, level: wit::LogLevel, message: String) {
        self.write_log(level, &message);
    }
}

/// Cut text to at most `max` bytes on a character boundary.
pub(crate) fn cut(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

/// Text in one line: control characters are shown as escapes, also those that
/// change the direction of the text. So a text from outside cannot look like
/// more lines of the log or like another text.
pub(crate) fn one_line(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        let turns = matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
        if c.is_control() || turns || matches!(c, '\u{2028}' | '\u{2029}') {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out
}

impl HostState {
    /// Write one line about this connector to the log. Every line that a
    /// connector can cause counts against the same limit.
    fn write_log(&mut self, level: wit::LogLevel, message: &str) {
        if self.log_lines >= self.limits.max_log_lines {
            return;
        }
        self.log_lines += 1;
        let max = self.limits.max_log_bytes;
        let mut text = one_line(&self.secrets_read.clean_start(message, max));
        if self.log_lines == self.limits.max_log_lines {
            text.push_str(" (log limit reached: later lines are dropped)");
        }
        let name = &self.grant.name;
        match level {
            wit::LogLevel::Debug => tracing::debug!(connector = %name, "{text}"),
            wit::LogLevel::Info => tracing::info!(connector = %name, "{text}"),
            wit::LogLevel::Warn => tracing::warn!(connector = %name, "{text}"),
            wit::LogLevel::Error => tracing::error!(connector = %name, "{text}"),
        }
    }

    async fn fetch(
        &mut self,
        request: wit::HttpRequest,
    ) -> std::result::Result<wit::HttpResponse, String> {
        if self.requests >= self.limits.max_requests {
            return Err(format!(
                "the limit of {} requests in one call is reached",
                self.limits.max_requests
            ));
        }
        self.requests += 1;
        // Before the text is read: a guest can send one as large as its memory.
        let headers = request.headers.iter().map(|(k, v)| k.len() + v.len());
        let head = request.method.len() + request.url.len() + headers.sum::<usize>();
        if head > MAX_HEAD_BYTES {
            return Err(format!(
                "the URL and the headers have {head} bytes; the limit is {MAX_HEAD_BYTES}"
            ));
        }
        let url = fetch::check_url(&request.url, &self.grant.hosts, self.allow_http_loopback)?;
        let method = fetch::check_method(&request.method)?;
        let method = ygg_http::reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|_| "the method is not valid".to_string())?;
        if request.headers.len() > MAX_HEADERS {
            return Err(format!(
                "the request has {} headers; the limit is {MAX_HEADERS}",
                request.headers.len()
            ));
        }
        let mut headers = ygg_http::reqwest::header::HeaderMap::new();
        for (name, value) in &request.headers {
            fetch::check_header(name)?;
            let n = ygg_http::reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| format!("the header name {name:?} is not valid"))?;
            let mut v = ygg_http::reqwest::header::HeaderValue::from_str(value)
                .map_err(|_| format!("the value of the header {n} is not valid"))?;
            // The HTTP client hides such a value in its own debug output.
            v.set_sensitive(self.secrets_read.clean(value) != *value);
            headers.append(n, v);
        }
        let mut builder = self
            .http
            .request(method, url)
            .headers(headers)
            .timeout(self.limits.request_timeout);
        if let Some(body) = request.body {
            if body.len() > self.limits.max_request_bytes {
                return Err(format!(
                    "the request body has {} bytes; the limit is {}",
                    body.len(),
                    self.limits.max_request_bytes
                ));
            }
            builder = builder.body(body);
        }
        let mut response = builder.send().await.map_err(|e| {
            if e.is_timeout() {
                format!(
                    "the request took longer than {:?}",
                    self.limits.request_timeout
                )
            } else {
                format!("the request failed: {}", ygg_http::reason(e))
            }
        })?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.to_string(), v.to_string())))
            .collect();
        let max = self.limits.max_response_bytes;
        if response.content_length().is_some_and(|n| n > max as u64) {
            return Err(format!("the response body is larger than {max} bytes"));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| format!("reading the response failed: {}", ygg_http::reason(e)))?
        {
            if body.len() + chunk.len() > max {
                return Err(format!("the response body is larger than {max} bytes"));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(wit::HttpResponse {
            status,
            headers,
            body,
        })
    }
}

// -------------------------------------------------------------------- stdio

/// Stdout and stderr of one call.
struct Stdio {
    out: Capped,
    err: Capped,
}

impl Stdio {
    /// Write what the guest printed to the log.
    fn flush(&self, state: &HostState) {
        for (stream, c) in [("stdout", &self.out), ("stderr", &self.err)] {
            let bytes = c.take();
            if bytes.is_empty() {
                continue;
            }
            let text = String::from_utf8_lossy(&bytes);
            let text = if bytes.len() < c.cap {
                state.secrets_read.clean(&text)
            } else {
                state.secrets_read.clean_part(&text)
            };
            let lines = text.lines().filter(|l| !l.trim().is_empty());
            for line in lines.take(state.limits.max_log_lines as usize) {
                let line = one_line(&cut(line, state.limits.max_log_bytes));
                tracing::info!(connector = %state.grant.name, stream, "{line}");
            }
        }
    }
}

/// An output stream that keeps the first bytes up to a cap and drops the
/// rest, so a chatty guest neither fails nor fills the memory.
#[derive(Clone)]
struct Capped {
    buf: Arc<Mutex<Vec<u8>>>,
    cap: usize,
}

impl Capped {
    fn new(cap: usize) -> Self {
        Self {
            buf: Arc::new(Mutex::new(Vec::new())),
            cap,
        }
    }

    fn keep(&self, data: &[u8]) {
        let mut buf = self.buf.lock().unwrap_or_else(|p| p.into_inner());
        let room = self.cap.saturating_sub(buf.len());
        buf.extend_from_slice(&data[..data.len().min(room)]);
    }

    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut *self.buf.lock().unwrap_or_else(|p| p.into_inner()))
    }
}

impl IsTerminal for Capped {
    fn is_terminal(&self) -> bool {
        false
    }
}

impl StdoutStream for Capped {
    fn async_stream(&self) -> Box<dyn AsyncWrite + Send + Sync> {
        Box::new(self.clone())
    }

    /// The default writes in a task of its own and logs the raw bytes at the
    /// level debug: a printed secret would get there.
    fn p2_stream(&self) -> Box<dyn OutputStream> {
        Box::new(self.clone())
    }
}

#[async_trait]
impl Pollable for Capped {
    async fn ready(&mut self) {}
}

impl OutputStream for Capped {
    fn write(&mut self, bytes: Bytes) -> StreamResult<()> {
        self.keep(&bytes);
        Ok(())
    }

    fn flush(&mut self) -> StreamResult<()> {
        Ok(())
    }

    fn check_write(&mut self) -> StreamResult<usize> {
        Ok(64 * 1024)
    }
}

impl AsyncWrite for Capped {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.keep(data);
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_stays_in_its_line() {
        assert_eq!(
            one_line("a\nb\u{1b}[0m 日本\u{2028}\u{202e}"),
            "a\\nb\\u{1b}[0m 日本\\u{2028}\\u{202e}"
        );
    }

    #[test]
    fn no_part_of_a_secret_is_left() {
        let mut r = Redactor::default();
        let value = ["very", "private", "\"value\"", "日本"].join("-");
        r.add("SHORT".into(), &value[..12]);
        r.add("LONG".into(), &value);
        assert_eq!(r.clean(&format!("a {value} b")), "a [secret LONG] b");
        assert_eq!(r.clean(&format!("a {value:?} b")), "a \"[secret LONG]\" b");
        // Wherever the text is cut, no first part of the value is left.
        for before in 0..200 {
            let text = format!("{}{}", "x".repeat(before), format!("{value} ").repeat(50));
            for max in [1, 10, 64, 100] {
                let out = r.clean_start(&text, max);
                assert!(!out.contains("ver"), "{before} {max}: {out}");
                assert!(out.len() <= max + 3 && out.ends_with("..."));
            }
            let part = r.clean_part(&text[..text.floor_char_boundary(before + 40)]);
            assert!(!part.contains("ver"), "{before}: {part}");
        }
        assert_eq!(r.clean_start("short", 10), "short");
    }

    #[test]
    fn cut_keeps_whole_characters() {
        assert_eq!(cut("abc", 5), "abc");
        assert_eq!(cut("日本語", 4), "日...");
        assert_eq!(cut("abcdef", 3), "abc...");
    }

    #[tokio::test]
    async fn capped_output_drops_the_rest() {
        use tokio::io::AsyncWriteExt;
        let c = Capped::new(4);
        let mut w = c.clone();
        w.write_all(b"hello world").await.unwrap();
        assert_eq!(c.take(), b"hell");
    }
}
