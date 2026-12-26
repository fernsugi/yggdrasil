//! The generic webhook receiver for in-house and legacy systems:
//! `POST /ingest/{source}`.
//!
//! The body is one event or a list of events in the standard event format
//! (JSON). The caller signs each request with a shared secret:
//!
//! * `X-Ygg-Timestamp`: unix seconds.
//! * `X-Ygg-Signature`: `v1=` and the hex HMAC-SHA256 of
//!   `timestamp + "." + body`, with the secret as the key.
//!
//! Answers:
//!
//! * `202` `{"accepted": ["<source>:<id>", ...]}`: all events are in the queue.
//! * `401`: the signature is missing or wrong, or the timestamp is too far
//!   from the clock of the server.
//! * `404`: no such source.
//! * `413`: the body is too large or has too many events.
//! * `422` `{"error": "...", "index": 1, "reason": "...", "accepted": []}`:
//!   an event is bad, and sending it again does not help. `accepted` has the
//!   events that are in the queue. It is empty, except when only the queue
//!   refused the event, for example because it is too large for a message:
//!   then the events before it are in, and those behind it are not.
//! * `503`: ingestion is stopped, the store does not work, or too many large
//!   bodies come in at once. Send it again later: events that came in
//!   already are not doubled.
//!
//! A request that is sent again inside the time window does no harm: the
//! queue drops events that it already has.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use futures::StreamExt;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::sync::{Semaphore, SemaphorePermit};
use ygg_core::env::variable;
use ygg_core::event::EventKind;
use ygg_core::{Error, Result};
use ygg_engine::Engine;

use crate::ingest::{Ingest, People, Stopped};
use crate::record::{Recorder, SIGNATURE};
use crate::standard::{self, Defaults, Fault};

/// The kind of these sources in the state.
pub(crate) const WEBHOOK: &str = "webhook";

/// Shortest accepted secret, in bytes.
pub const MIN_SECRET_BYTES: usize = 16;

/// All bodies of one source that are read at the same time take at most as
/// much memory as this number of its largest bodies: they are read before
/// the signature can be checked, so anyone can send them.
const LARGEST_AT_ONCE: usize = 8;

/// Time that a caller gets to send its body.
const BODY_TIMEOUT: Duration = Duration::from_secs(20);

/// One source of the generic webhook receiver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookSource {
    /// The name of the source system. It is the path (`/ingest/<source>`)
    /// and the source of all its events.
    pub source: String,
    /// Names of one or two environment variables that hold the signing
    /// secret. Two at once let you change the secret without a gap: a
    /// request can use either of them. One name can stand without a list.
    #[serde(deserialize_with = "one_or_list")]
    pub secret_env: Vec<String>,
    /// The team for events that name none.
    #[serde(default)]
    pub team: Option<String>,
    /// The kind for events that have no `type`. Without it, every event
    /// must have one.
    #[serde(default)]
    pub kind: Option<EventKind>,
    /// What the people ids in the events are.
    #[serde(default)]
    pub people: People,
    /// Largest request body, in bytes.
    #[serde(default = "default_body_bytes")]
    pub max_body_bytes: usize,
    /// Most events in one request.
    #[serde(default = "default_events")]
    pub max_events: usize,
    /// How far the timestamp of a request can be from the clock of the
    /// server, in seconds.
    #[serde(default = "default_window")]
    pub window_seconds: u32,
}

fn one_or_list<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<String>, D::Error> {
    // An error does not repeat the value: it can be the secret itself.
    #[derive(Deserialize)]
    #[serde(untagged, expecting = "secret_env must be a name or a list of names")]
    enum Names {
        One(String),
        List(Vec<String>),
    }
    Ok(match Names::deserialize(d)? {
        Names::One(name) => vec![name],
        Names::List(names) => names,
    })
}

fn default_body_bytes() -> usize {
    4 * 1024 * 1024
}
fn default_events() -> usize {
    1000
}
fn default_window() -> u32 {
    300
}

/// The signature of a request, as the caller sends it in `X-Ygg-Signature`.
pub fn signature(secret: &[u8], timestamp: i64, body: &[u8]) -> String {
    let mac = keyed(secret, &timestamp.to_string(), body);
    format!("v1={}", hex::encode(mac.finalize().into_bytes()))
}

fn keyed(secret: &[u8], timestamp: &str, body: &[u8]) -> Hmac<Sha256> {
    let mut mac =
        <Hmac<Sha256> as KeyInit>::new_from_slice(secret).expect("HMAC takes a key of any length");
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(body);
    mac
}

struct Source {
    config: WebhookSource,
    secrets: Vec<Vec<u8>>,
    ingest: Ingest,
    recorder: Recorder,
    /// Bytes that bodies can still take.
    room: Semaphore,
}

fn fault(source: &str, text: impl std::fmt::Display) -> Error {
    Error::invalid(format!("webhook source {source:?}: {text}"))
}

/// The signing secrets of each source. `env` gives the value of an environment
/// variable. Fails when a source has no secret, a short secret, or the secret
/// of another source. The error names the variable, never the value.
pub(crate) fn signing_secrets(
    configs: &[WebhookSource],
    env: impl Fn(&str) -> Option<String>,
) -> Result<Vec<Vec<Vec<u8>>>> {
    let mut used: BTreeMap<Vec<u8>, &str> = BTreeMap::new();
    let mut out = Vec::new();
    for config in configs {
        let name = &config.source;
        if config.secret_env.is_empty() || config.secret_env.len() > 2 {
            return Err(fault(name, "secret_env needs one or two variable names"));
        }
        let mut secrets = Vec::new();
        for variable in &config.secret_env {
            let Some(value) = env(variable).filter(|v| !v.is_empty()) else {
                continue;
            };
            if value.len() < MIN_SECRET_BYTES {
                return Err(fault(
                    name,
                    format!("the secret in {variable} is shorter than {MIN_SECRET_BYTES} bytes"),
                ));
            }
            let value = value.into_bytes();
            if let Some(other) = used.insert(value.clone(), name)
                && other != name
            {
                // A request for one source would be good for the other.
                return Err(fault(
                    name,
                    format!("the secret in {variable} is also the secret of {other:?}"),
                ));
            }
            secrets.push(value);
        }
        if secrets.is_empty() {
            let names = config.secret_env.iter();
            let names: Vec<String> = names.map(|n| variable("secret_env", n)).collect();
            return Err(fault(
                name,
                format!("no signing secret: set {}", names.join(" or ")),
            ));
        }
        out.push(secrets);
    }
    Ok(out)
}

/// Why a body was not read.
enum Unread {
    TooLarge,
    CutOff,
    /// Too many other bodies wait.
    NoRoom,
}

/// The generic webhook receiver.
pub struct Receiver {
    engine: Arc<Engine>,
    sources: BTreeMap<String, Source>,
}

impl Receiver {
    /// Make the receiver. `env` gives the value of an environment variable.
    /// Fails like [`signing_secrets`].
    pub fn new(
        engine: Arc<Engine>,
        configs: &[WebhookSource],
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let mut sources = BTreeMap::new();
        for (config, secrets) in configs.iter().zip(signing_secrets(configs, env)?) {
            let name = &config.source;
            if secrets.len() < config.secret_env.len() {
                // One of two can be missing while a secret is changed.
                let names = config.secret_env.iter();
                let names: Vec<String> = names.map(|n| variable("secret_env", n)).collect();
                tracing::warn!(
                    source = %name,
                    variables = %names.join(", "),
                    "one of the variables for the signing secret is not set"
                );
            }
            let source = Source {
                ingest: Ingest::new(engine.clone(), name)?.with_people(config.people),
                recorder: Recorder::new(engine.clone(), WEBHOOK, name),
                room: room(config.max_body_bytes),
                config: config.clone(),
                secrets,
            };
            if sources.insert(name.clone(), source).is_some() {
                return Err(fault(name, "it is there twice"));
            }
        }
        Ok(Self { engine, sources })
    }

    /// Make every source visible in `health`.
    pub async fn announce(&self) -> Result<()> {
        for s in self.sources.values() {
            s.recorder.announce().await?;
        }
        Ok(())
    }

    /// The keys of the state rows.
    pub(crate) fn keys(&self) -> impl Iterator<Item = String> {
        self.sources.values().map(|s| s.recorder.key())
    }

    /// The route. Merge it into the router of the gateway, outside the
    /// sign-in: the signature is the sign-in.
    pub fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/ingest/{source}", post(handle))
            .with_state(self)
    }

    /// The timestamp and the signature when both have the right form and
    /// the timestamp is inside the window.
    fn signed<'a>(
        &self,
        source: &Source,
        headers: &'a HeaderMap,
    ) -> std::result::Result<(&'a str, Vec<u8>), &'static str> {
        let one = |name: &str| {
            let mut all = headers.get_all(name).iter();
            let first = all.next()?.to_str().ok()?;
            all.next().is_none().then_some(first)
        };
        let timestamp = one("x-ygg-timestamp").ok_or("no X-Ygg-Timestamp header")?;
        let signature = one("x-ygg-signature").ok_or("no X-Ygg-Signature header")?;
        let given = signature
            .strip_prefix("v1=")
            .and_then(|s| hex::decode(s).ok())
            .ok_or("the signature is not `v1=` and hex text")?;
        let at = Some(timestamp)
            .filter(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|t| t.parse::<i64>().ok())
            .ok_or("the timestamp is not in unix seconds")?;
        if self.engine.now().timestamp().abs_diff(at) > u64::from(source.config.window_seconds) {
            return Err("the timestamp is outside the time window");
        }
        Ok((timestamp, given))
    }

    async fn receive(&self, source: &Source, headers: &HeaderMap, body: Body) -> Response {
        // Look at the headers first: a call without a good form costs nothing.
        let (timestamp, given) = match self.signed(source, headers) {
            Ok(s) => s,
            Err(reason) => return unsigned(source, reason).await,
        };
        let read = read(body, source.config.max_body_bytes, &source.room);
        // The room is taken until the answer is ready.
        let (body, _taken) = match tokio::time::timeout(BODY_TIMEOUT, read).await {
            Ok(Ok(read)) => read,
            Ok(Err(Unread::TooLarge)) => {
                return answer(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    json!({ "error": "the body is too large" }),
                );
            }
            Ok(Err(Unread::CutOff)) => {
                return answer(
                    StatusCode::BAD_REQUEST,
                    json!({ "error": "the body was cut off" }),
                );
            }
            Ok(Err(Unread::NoRoom)) => return later("too many calls at once"),
            Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
        };
        // `verify_slice` compares in constant time. Every secret is tried,
        // so the time does not tell which one is good.
        let good = source
            .secrets
            .iter()
            .map(|s| keyed(s, timestamp, &body).verify_slice(&given).is_ok())
            .fold(false, |a, b| a | b);
        if !good {
            return unsigned(source, "the signature is wrong").await;
        }
        match self.engine.flag("stop.ingest").await {
            Ok(false) => {}
            Ok(true) => return later("ingestion is stopped"),
            Err(e) => {
                source.recorder.trouble("store", &e).await;
                return later("the events cannot be stored now");
            }
        }
        match self.take(source, &body).await {
            Ok(keys) => {
                source.recorder.success(keys.len()).await;
                answer(StatusCode::ACCEPTED, json!({ "accepted": keys }))
            }
            Err(Refused::TooMany) => answer(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({ "error": format!("more than {} events in one request", source.config.max_events) }),
            ),
            Err(Refused::Fault(Fault::Bad { index, reason })) => {
                bad(source, index, reason, Vec::new()).await
            }
            // The queue will never take it, so "later" would be wrong.
            Err(Refused::Queue {
                taken,
                error: Error::Invalid(reason),
            }) => bad(source, Some(taken.len()), reason, taken).await,
            Err(Refused::Queue { error, .. }) => {
                source.recorder.trouble("submit", &error).await;
                later("the events cannot be stored now")
            }
            Err(Refused::Fault(Fault::Later(e))) => {
                source.recorder.trouble("submit", &e).await;
                later("the events cannot be stored now")
            }
        }
    }

    async fn take(
        &self,
        source: &Source,
        body: &[u8],
    ) -> std::result::Result<Vec<String>, Refused> {
        let document: Value = serde_json::from_slice(body)
            .map_err(|e| Fault::document(format!("the body is not JSON: {e}")))?;
        let items = standard::items(document);
        if items.len() > source.config.max_events {
            return Err(Refused::TooMany);
        }
        let defaults = Defaults {
            kind: source.config.kind,
            team: source.config.team.clone(),
        };
        let events = standard::prepare(&source.ingest, &defaults, items).await?;
        let submitted = source.ingest.submit_prepared(events).await;
        submitted.map_err(|Stopped { taken, error }| Refused::Queue { taken, error })
    }
}

enum Refused {
    TooMany,
    /// Nothing was taken.
    Fault(Fault),
    /// The queue stopped after these events.
    Queue {
        taken: Vec<String>,
        error: Error,
    },
}

impl From<Fault> for Refused {
    fn from(f: Fault) -> Self {
        Self::Fault(f)
    }
}

async fn handle(
    State(receiver): State<Arc<Receiver>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    match receiver.sources.get(&name) {
        Some(source) => receiver.receive(source, &headers, body).await,
        None => answer(StatusCode::NOT_FOUND, json!({ "error": "no such source" })),
    }
}

fn room(max_body_bytes: usize) -> Semaphore {
    let bytes = max_body_bytes.saturating_mul(LARGEST_AT_ONCE);
    Semaphore::new(bytes.min(Semaphore::MAX_PERMITS))
}

/// Read a body of at most `max` bytes. Its bytes come out of `room`, and the
/// permit gives them back.
async fn read(
    body: Body,
    max: usize,
    room: &Semaphore,
) -> std::result::Result<(Vec<u8>, SemaphorePermit<'_>), Unread> {
    let mut chunks = body.into_data_stream();
    let mut out = Vec::new();
    let mut taken = room.try_acquire_many(0).map_err(|_| Unread::NoRoom)?;
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|_| Unread::CutOff)?;
        if chunk.len() > max - out.len() {
            return Err(Unread::TooLarge);
        }
        let size = u32::try_from(chunk.len()).map_err(|_| Unread::TooLarge)?;
        taken.merge(room.try_acquire_many(size).map_err(|_| Unread::NoRoom)?);
        out.extend_from_slice(&chunk);
    }
    Ok((out, taken))
}

/// The answer for an event that is bad. `taken` has the events before it
/// that are in the queue.
async fn bad(
    source: &Source,
    index: Option<usize>,
    reason: String,
    taken: Vec<String>,
) -> Response {
    let place = index.map(|i| format!("event {i}: ")).unwrap_or_default();
    let e = Error::invalid(format!("{place}{reason}"));
    source.recorder.trouble("events", &e).await;
    let text = match taken.is_empty() {
        true => "nothing was taken",
        false => "only the events before the bad one were taken",
    };
    let mut out = json!({ "error": text, "reason": reason, "accepted": taken });
    if let Some(i) = index {
        out["index"] = json!(i);
    }
    answer(StatusCode::UNPROCESSABLE_ENTITY, out)
}

async fn unsigned(source: &Source, reason: &'static str) -> Response {
    let e = Error::Denied(reason.into());
    source.recorder.trouble(SIGNATURE, &e).await;
    answer(StatusCode::UNAUTHORIZED, json!({ "error": reason }))
}

fn later(reason: &str) -> Response {
    let mut response = answer(StatusCode::SERVICE_UNAVAILABLE, json!({ "error": reason }));
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
    response
}

fn answer(status: StatusCode, body: Value) -> Response {
    (status, axum::Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn waiting_bodies_have_a_limit_together() {
        let max = 1000;
        let room = room(max);
        let mut waiting = Vec::new();
        for _ in 0..LARGEST_AT_ONCE {
            let read = read(Body::from(vec![1; max]), max, &room).await;
            waiting.push(read.ok().unwrap());
        }
        let more = async || read(Body::from("x"), max, &room).await;
        assert!(matches!(more().await, Err(Unread::NoRoom)));
        // One is done: there is room again.
        waiting.pop();
        assert_eq!(more().await.ok().unwrap().0, b"x");
        // A body that is refused gives its room back.
        drop(waiting);
        let large = read(Body::from(vec![1; max + 1]), max, &room).await;
        assert!(matches!(large, Err(Unread::TooLarge)));
        assert_eq!(room.available_permits(), max * LARGEST_AT_ONCE);
    }

    #[test]
    fn signature_has_a_known_value() {
        // Made with: printf '1700000000.{}' | openssl dgst -sha256 -hmac key
        assert_eq!(signature(b"key", 1_700_000_000, b"{}"), KNOWN);
    }
    const KNOWN: &str = "v1=9d713ed406bb7076d4123f0dc2c39d2df5c654ed4b0cd56b52c8b4c940bd63ae";
}
