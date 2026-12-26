//! The queue for real work: NATS JetStream.
//!
//! * One stream holds every subject under `ygg.events.` in files. It is a work
//!   queue: a message leaves the stream when it is acknowledged, and only then.
//! * One durable pull consumer hands the messages out. All `yggd` processes
//!   share it, so two workers never hold the same message at the same time.
//! * A publish returns after the server confirmed that it stored the message.
//!   An acknowledgement returns after the server confirmed it too.
//!
//! The stream and the consumer are created when they are missing. When they
//! exist, their settings are checked: settings that can change without risk
//! are updated to the config, any other difference is an error.
//!
//! Notes for operators:
//!
//! * The server flushes its files to disk every two minutes by default. With
//!   one replica, a power failure can lose the newest messages. Set
//!   `jetstream { sync_interval: always }`, or use three replicas.
//! * The server accepts messages up to 1 MiB by default. An event can be
//!   larger after JSON encoding. Set `max_payload: 8MB` in the server config.
//! * The server forgets the duplicate-check ids of acknowledged messages when
//!   it restarts.
//! * The server writes the state of the consumer to disk a moment later
//!   (0.1 seconds). After a crash of the server the attempt count of a message
//!   can start again, and an acknowledgement for a delivery from before the
//!   crash can fail. The message is then delivered again.
//! * An account with limited rights must be able to publish to `$JS.API.>`,
//!   `$JS.ACK.>` and `ygg.events.>`, and to subscribe to `_INBOX.>`.

use async_nats::jetstream::consumer::{
    self, AckPolicy, DeliverPolicy, FromConsumer, PriorityPolicy, PullConsumer, ReplayPolicy, pull,
};
use async_nats::jetstream::context::{GetStreamErrorKind, PublishErrorKind};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::stream::{
    self, ConsumerErrorKind, ConsumerUpdateErrorKind, DiscardPolicy, PersistenceMode,
    RetentionPolicy, StorageType,
};
use async_nats::jetstream::{self, AckKind, ErrorCode};
use async_nats::{ConnectErrorKind, ConnectOptions, Event, ServerAddr, ServerError, StatusCode};
use async_trait::async_trait;
use futures::StreamExt as _;
use serde::{Deserialize, Serialize};
use std::fmt::Display;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use ygg_core::env::variable;
use ygg_core::ports::{Delivery, Queue};
use ygg_core::{Error, Result};

/// Every subject of this queue starts with this text.
const SUBJECT_PREFIX: &str = "ygg.events.";
/// The one subject filter of the stream.
const STREAM_SUBJECTS: &str = "ygg.events.>";
/// How long one request to the server may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest wait of one pull request. A longer pull sends several.
const MAX_PULL_WAIT: Duration = Duration::from_secs(20);
/// The largest number of messages in one pull.
const MAX_PULL_MESSAGES: usize = 1_000;
/// The number of bytes that one pull request can bring. The server drops a
/// client that has more than 64 MiB on the way. The byte limit of the pull
/// request itself is no help: a cluster can report its end before it sends the
/// messages.
const MAX_REQUEST_BYTES: usize = 32 << 20;
/// The longest delay of a nack.
const MAX_NACK_DELAY: Duration = Duration::from_secs(366 * 86_400);
/// The longest subject on the wire. The server closes the connection when a
/// protocol line is longer than 4 KiB.
const MAX_SUBJECT_BYTES: usize = 1_024;
/// The longest duplicate-check id on the wire.
const MAX_DEDUP_BYTES: usize = 16_384;

/// How the config reads an environment variable.
pub type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

fn default_stream() -> String {
    "YGG_EVENTS".to_string()
}

fn default_consumer() -> String {
    "ygg-pipeline".to_string()
}

fn default_visibility() -> u64 {
    300
}

fn default_dedup_window() -> u64 {
    86_400
}

fn default_replicas() -> usize {
    1
}

/// How to reach the NATS server and how the queue is set up there.
///
/// Secrets are never in the config: it holds only names of environment
/// variables and paths of files. Use at most one way to log in.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsConfig {
    /// Server address: `nats://host:4222`, or `tls://host:4222` to insist on
    /// TLS. For a cluster: several addresses with commas between them. One
    /// `tls://` address is enough to insist on TLS for all of them.
    ///
    /// Use `tls://` when the server runs on another machine: with `nats://` a
    /// login travels without encryption unless the server asks for TLS. The
    /// authority of the server certificate must be one that the system trusts,
    /// or the file named by the environment variable `SSL_CERT_FILE`.
    pub url: String,
    /// Name of the stream.
    #[serde(default = "default_stream")]
    pub stream: String,
    /// Name of the durable consumer. All workers must use the same name.
    #[serde(default = "default_consumer")]
    pub consumer: String,
    /// A message that is not acknowledged within this time is delivered again.
    #[serde(default = "default_visibility")]
    pub visibility_seconds: u64,
    /// How long a second message with the same duplicate-check id is dropped.
    #[serde(default = "default_dedup_window")]
    pub dedup_window_seconds: u64,
    /// Copies of each message in the cluster. Use 3 for high availability.
    /// When you raise it later, the cluster makes the new copies in the
    /// background (about half a minute). Until then the loss of a server can
    /// stop the queue.
    #[serde(default = "default_replicas")]
    pub replicas: usize,
    /// Name of the environment variable with an access token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// Name of the environment variable with the user name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_env: Option<String>,
    /// Name of the environment variable with the password.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_env: Option<String>,
    /// Path of a NATS credentials file (`.creds`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creds_file: Option<PathBuf>,
}

impl NatsConfig {
    /// A config with the default settings and no login.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            stream: default_stream(),
            consumer: default_consumer(),
            visibility_seconds: default_visibility(),
            dedup_window_seconds: default_dedup_window(),
            replicas: default_replicas(),
            token_env: None,
            user_env: None,
            password_env: None,
            creds_file: None,
        }
    }

    /// Check everything that can be checked without the server.
    pub fn validate(&self) -> Result<()> {
        self.servers()?;
        check_name("stream", &self.stream)?;
        check_name("consumer", &self.consumer)?;
        check_range("visibility_seconds", self.visibility_seconds, 1, 7 * 86_400)?;
        check_range(
            "dedup_window_seconds",
            self.dedup_window_seconds,
            1,
            366 * 86_400,
        )?;
        check_range("replicas", self.replicas as u64, 1, 5)?;
        if self.user_env.is_some() != self.password_env.is_some() {
            return Err(Error::invalid(
                "nats: user_env and password_env belong together: set both or none",
            ));
        }
        let logins = [
            self.token_env.is_some(),
            self.user_env.is_some(),
            self.creds_file.is_some(),
        ];
        if logins.iter().filter(|set| **set).count() > 1 {
            return Err(Error::invalid(
                "nats: use only one of token_env, user_env with password_env, or creds_file",
            ));
        }
        Ok(())
    }

    /// Check the settings and the login: the variables are set, and the
    /// credentials file can be read. Opens no connection.
    pub fn check(&self, env: EnvLookup<'_>) -> Result<()> {
        self.validate()?;
        if let Login::File(path) = self.login(env)? {
            std::fs::File::open(&path)
                .and_then(|f| f.metadata())
                .and_then(|m| {
                    if m.is_file() {
                        Ok(())
                    } else {
                        Err(std::io::Error::other("it is not a file"))
                    }
                })
                .map_err(|e| {
                    Error::invalid(format!(
                        "nats: cannot read the creds_file {}: {e}",
                        path.display()
                    ))
                })?;
        }
        Ok(())
    }

    /// The server addresses. The errors never repeat the address, because it
    /// could hold a password.
    fn servers(&self) -> Result<Vec<ServerAddr>> {
        let mut out = Vec::new();
        for part in self.url.split(',') {
            let part = part.trim();
            if part.is_empty() {
                return Err(Error::invalid("nats: url has an empty address"));
            }
            let addr: ServerAddr = part
                .parse()
                .map_err(|e| Error::invalid(format!("nats: url: {e}")))?;
            if addr.host().is_empty() {
                return Err(Error::invalid("nats: url has an address without a host"));
            }
            if addr.username().is_some() || addr.password().is_some() {
                return Err(Error::invalid(
                    "nats: url must not hold a login; use token_env, user_env with password_env, or creds_file",
                ));
            }
            out.push(addr);
        }
        Ok(out)
    }

    fn visibility(&self) -> Duration {
        Duration::from_secs(self.visibility_seconds)
    }

    fn login(&self, env: EnvLookup<'_>) -> Result<Login> {
        if let Some(name) = &self.token_env {
            return Ok(Login::Token(read_secret("token_env", name, env)?));
        }
        if let (Some(user), Some(password)) = (&self.user_env, &self.password_env) {
            return Ok(Login::Password(
                read_secret("user_env", user, env)?,
                read_secret("password_env", password, env)?,
            ));
        }
        Ok(match &self.creds_file {
            Some(path) => Login::File(path.clone()),
            None => Login::None,
        })
    }

    /// The stream as this queue needs it.
    fn stream_config(&self) -> stream::Config {
        stream::Config {
            name: self.stream.clone(),
            description: Some("Yggdrasil events that wait for the pipeline".to_string()),
            subjects: vec![STREAM_SUBJECTS.to_string()],
            retention: RetentionPolicy::WorkQueue,
            storage: StorageType::File,
            discard: DiscardPolicy::New,
            max_messages: -1,
            max_bytes: -1,
            max_messages_per_subject: -1,
            max_consumers: -1,
            num_replicas: self.replicas,
            duplicate_window: Duration::from_secs(self.dedup_window_seconds),
            ..Default::default()
        }
    }

    /// The consumer as this queue needs it.
    fn consumer_config(&self) -> pull::Config {
        pull::Config {
            durable_name: Some(self.consumer.clone()),
            name: Some(self.consumer.clone()),
            description: Some("Yggdrasil pipeline workers".to_string()),
            deliver_policy: DeliverPolicy::All,
            replay_policy: ReplayPolicy::Instant,
            ack_policy: AckPolicy::Explicit,
            ack_wait: self.visibility(),
            // Deliver again until someone acknowledges it.
            max_deliver: -1,
            // No limit: a message that waits after a nack counts as "not
            // acknowledged", and must not block the messages behind it.
            max_ack_pending: -1,
            ..Default::default()
        }
    }
}

fn check_name(field: &str, name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
    if ok {
        return Ok(());
    }
    Err(Error::invalid(format!(
        "nats: {field} {name:?} must have 1 to 64 characters of a-z, A-Z, 0-9, '-' and '_'"
    )))
}

fn check_range(field: &str, value: u64, min: u64, max: u64) -> Result<()> {
    if (min..=max).contains(&value) {
        return Ok(());
    }
    Err(Error::invalid(format!(
        "nats: {field} is {value}, but it must be between {min} and {max}"
    )))
}

/// Read a secret. The error names the variable, never a value.
fn read_secret(field: &str, name: &str, env: EnvLookup<'_>) -> Result<String> {
    let value = env(name).unwrap_or_default();
    let value = value.trim_end_matches(['\r', '\n']);
    if value.is_empty() {
        return Err(Error::invalid(format!(
            "nats: {} is not set or empty",
            variable(field, name)
        )));
    }
    Ok(value.to_string())
}

/// A login that was read from its source. It has no `Debug` on purpose.
enum Login {
    None,
    Token(String),
    Password(String, String),
    File(PathBuf),
}

/// The NATS JetStream queue.
pub struct NatsQueue {
    client: async_nats::Client,
    js: jetstream::Context,
    stream: stream::Stream,
    consumer: PullConsumer,
    stream_name: String,
    consumer_name: String,
    /// How long a worker has for a message.
    visibility: Duration,
    /// Counts lost connections. It wakes everyone who waits for an answer.
    lost: Arc<watch::Sender<u64>>,
    /// The last request that the server refused because the account has no
    /// right to it. The server does not answer such a request.
    refused: Arc<watch::Sender<String>>,
}

impl NatsQueue {
    /// Connect, and make sure that the stream and the consumer exist and fit.
    ///
    /// When the stream or the consumer exists with other settings:
    ///
    /// * Updated to this config: `replicas`, `dedup_window_seconds`,
    ///   `visibility_seconds`, and consumer limits that would hold messages back.
    /// * An error ([`Error::Invalid`]) for everything that could lose messages
    ///   or that the server cannot change (for example another retention
    ///   policy, memory storage, a maximum age, other subjects).
    ///
    /// The server must be reachable now. When the connection breaks later, the
    /// queue connects again by itself.
    pub fn connect<'a>(
        config: &'a NatsConfig,
        env: EnvLookup<'_>,
    ) -> impl Future<Output = Result<Self>> + Send + use<'a> {
        // Read the secrets here, so that the future does not hold `env`.
        let login = config.validate().and_then(|()| config.login(env));
        async move { Self::connect_with(config, login?).await }
    }

    async fn connect_with(config: &NatsConfig, login: Login) -> Result<Self> {
        let lost = Arc::new(watch::Sender::new(0u64));
        let refused = Arc::new(watch::Sender::new(String::new()));
        let (on_event, on_refusal) = (lost.clone(), refused.clone());
        let mut options = ConnectOptions::new()
            .name("yggdrasil")
            .connection_timeout(REQUEST_TIMEOUT)
            .request_timeout(Some(REQUEST_TIMEOUT))
            .reconnect_delay_callback(reconnect_delay)
            .event_callback(move |event| {
                match event {
                    Event::Disconnected | Event::Closed => {
                        on_event.send_modify(|n| *n = n.wrapping_add(1));
                    }
                    Event::ServerError(ServerError::Other(text)) if is_refusal(&text) => {
                        on_refusal.send_replace(text);
                    }
                    _ => {}
                }
                async {}
            });
        options = match login {
            Login::None => options,
            Login::Token(token) => options.token(token),
            Login::Password(user, password) => options.user_and_password(user, password),
            Login::File(path) => options.credentials_file(&path).await.map_err(|e| {
                Error::invalid(format!("nats: credentials file {}: {e}", path.display()))
            })?,
        };
        let client = options.connect(config.servers()?).await.map_err(|e| {
            let text = format!("nats: connect: {e}");
            match e.kind() {
                ConnectErrorKind::ServerParse | ConnectErrorKind::Configuration => {
                    Error::Invalid(text)
                }
                ConnectErrorKind::Authentication | ConnectErrorKind::AuthorizationViolation => {
                    Error::Denied(text)
                }
                _ => Error::External(text),
            }
        })?;
        if client.max_payload() < 2 * ygg_core::event::MAX_EVENT_BYTES {
            tracing::warn!(
                max_payload = client.max_payload(),
                "nats: the server refuses large events; set max_payload to 8MB in its config"
            );
        }
        let mut js = jetstream::new(client.clone());
        js.set_timeout(REQUEST_TIMEOUT);
        let mut refusals = refused.subscribe();
        let setup = async {
            let stream = ensure_stream(&js, &config.stream_config()).await?;
            let consumer = ensure_consumer(&stream, &config.consumer_config()).await?;
            Ok::<_, Error>((stream, consumer))
        };
        let (stream, consumer) = tokio::select! {
            biased;
            done = setup => done?,
            Ok(()) = refusals.changed() => return Err(missing_right(&refusals.borrow())),
        };
        Ok(Self {
            client,
            js,
            stream,
            consumer,
            stream_name: config.stream.clone(),
            consumer_name: config.consumer.clone(),
            visibility: config.visibility(),
            lost,
            refused,
        })
    }

    /// Close the connection. Every call after it is an error.
    pub async fn close(&self) {
        // Without a connection there is nothing to close.
        if self.check_connected("close").is_err() {
            return;
        }
        let mut lost = self.lost.subscribe();
        if self.client.drain().await.is_ok() {
            // The client says "closed" when everything was sent.
            let _ = tokio::time::timeout(REQUEST_TIMEOUT, lost.changed()).await;
        }
    }

    /// Run one request. Fail at once when the connection is down or breaks,
    /// so that nobody waits for an answer that cannot come.
    async fn request<T>(&self, what: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
        let mut lost = self.lost.subscribe();
        let refusals = self.refused.subscribe();
        self.check_connected(what)?;
        let done = tokio::select! {
            biased;
            done = tokio::time::timeout(2 * REQUEST_TIMEOUT, work) => {
                done.unwrap_or_else(|_| Err(external(what, "no answer in time")))
            }
            _ = lost.changed() => Err(external(what, "the connection to the server broke")),
        };
        done.map_err(|e| or_refusal(e, &refusals))
    }

    fn check_connected(&self, what: &str) -> Result<()> {
        match self.client.connection_state() {
            async_nats::connection::State::Connected => Ok(()),
            _ => Err(external(what, "not connected to the server")),
        }
    }

    /// The number of messages for one pull request, so that even messages of
    /// the largest size stay below the byte limit of the connection.
    fn step(&self) -> usize {
        (MAX_REQUEST_BYTES / self.client.max_payload().max(1)).max(1)
    }

    /// Take the messages that are ready now.
    async fn fetch_ready(&self, max: usize) -> Result<Vec<Delivery>> {
        let step = self.step();
        let mut out = Vec::new();
        while out.len() < max {
            let ask = step.min(max - out.len());
            match self.fetch(ask, None).await {
                Ok(got) => {
                    let more = got.len() == ask;
                    out.extend(got);
                    if !more {
                        break;
                    }
                }
                Err(e) if out.is_empty() => return Err(e),
                Err(e) => {
                    pull_ended_early(&e, out.len());
                    break;
                }
            }
        }
        Ok(out)
    }

    /// One pull request. Without `expires` the server answers at once. With
    /// it, the server waits that long for the first message. Either way it
    /// ends the request as soon as it has no more messages to give.
    async fn fetch(&self, max: usize, expires: Option<Duration>) -> Result<Vec<Delivery>> {
        const WHAT: &str = "pull";
        let mut lost = self.lost.subscribe();
        let refusals = self.refused.subscribe();
        self.check_connected(WHAT)?;
        let deadline = Instant::now() + expires.unwrap_or_default() + REQUEST_TIMEOUT;
        let request = pull::BatchConfig {
            batch: max,
            expires,
            no_wait: true,
            ..Default::default()
        };
        let mut out = Vec::new();
        let read = async {
            // A new inbox for each request: an answer that comes too late for
            // one pull can never end up in the next one.
            let inbox = self.client.new_inbox();
            let mut answers = self
                .client
                .subscribe(inbox.clone())
                .await
                .map_err(|e| external(WHAT, e))?;
            self.consumer
                .request_batch(request, inbox.into())
                .await
                .map_err(|e| external(WHAT, e))?;
            while out.len() < max {
                let Some(message) = answers.next().await else {
                    return Err(external(WHAT, "the connection to the server broke"));
                };
                match message.status {
                    None | Some(StatusCode::OK) => out.push(delivery_of(message)?),
                    // No (more) messages.
                    Some(StatusCode::NOT_FOUND | StatusCode::TIMEOUT) => break,
                    Some(StatusCode::NO_RESPONDERS) => {
                        return Err(external(
                            WHAT,
                            format!(
                                "the consumer {} does not answer: it was deleted, or JetStream is still starting",
                                self.consumer_name
                            ),
                        ));
                    }
                    Some(status) => {
                        let text = message.description.unwrap_or_default();
                        return Err(external(WHAT, format!("{status} {text}")));
                    }
                }
            }
            Ok(())
        };
        let end = tokio::select! {
            biased;
            done = tokio::time::timeout_at(deadline, read) => {
                done.unwrap_or_else(|_| Err(external(WHAT, "no answer in time")))
            }
            _ = lost.changed() => Err(external(WHAT, "the connection to the server broke")),
        };
        match end {
            Err(e) if out.is_empty() => Err(or_refusal(e, &refusals)),
            Err(e) => {
                pull_ended_early(&e, out.len());
                Ok(out)
            }
            Ok(()) => Ok(out),
        }
    }

    /// Answer a delivery and wait until the server confirms it.
    async fn answer(&self, what: &str, delivery: &Delivery, kind: AckKind) -> Result<()> {
        match AckSubject::parse(&delivery.id) {
            Some(a) if a.stream == self.stream_name && a.consumer == self.consumer_name => {}
            _ => {
                return Err(Error::invalid(format!(
                    "nats: {:?} is not the id of a delivery of this queue",
                    delivery.id
                )));
            }
        }
        self.request(what, async {
            self.client
                .request(delivery.id.clone(), kind.into())
                .await
                .map(|_| ())
                .map_err(|e| external(what, e))
        })
        .await
    }
}

#[async_trait]
impl Queue for NatsQueue {
    async fn publish(&self, subject: &str, payload: &[u8], dedup_id: Option<&str>) -> Result<()> {
        let subject = subject_to_wire(subject)?;
        let mut message = PublishMessage::build()
            .payload(payload.to_vec().into())
            .expected_stream(&self.stream_name);
        if let Some(id) = dedup_id {
            let id = escape(id);
            if id.len() > MAX_DEDUP_BYTES {
                return Err(Error::invalid("nats: the duplicate-check id is too long"));
            }
            message = message.message_id(id);
        }
        self.request("publish", async {
            // The first await sends the message, the second waits until the
            // server has stored it.
            let stored = self
                .js
                .send_publish(subject, message)
                .await
                .map_err(publish_error)?;
            stored.await.map_err(publish_error)?;
            Ok(())
        })
        .await
    }

    async fn pull(&self, max: usize, wait: Duration) -> Result<Vec<Delivery>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let max = max.min(MAX_PULL_MESSAGES);
        let start = Instant::now();
        // First ask for what is there now, however short `wait` is.
        let mut out = self.fetch_ready(max).await?;
        while out.is_empty() {
            let left = wait.saturating_sub(start.elapsed());
            if left < Duration::from_millis(1) {
                break;
            }
            let expires = left.min(MAX_PULL_WAIT);
            let asked = Instant::now();
            out = self.fetch(max.min(self.step()), Some(expires)).await?;
            if out.is_empty() && asked.elapsed() < expires {
                // The server refused to wait, because other pulls already wait
                // for the same messages. Do not ask again in a tight loop.
                tokio::time::sleep(Duration::from_millis(20).min(left)).await;
            }
        }
        Ok(out)
    }

    async fn ack(&self, delivery: &Delivery) -> Result<()> {
        self.answer("ack", delivery, AckKind::Ack).await
    }

    async fn nack(&self, delivery: &Delivery, delay: Duration) -> Result<()> {
        let delay = (!delay.is_zero()).then(|| delay.min(MAX_NACK_DELAY));
        self.answer("nack", delivery, AckKind::Nak(delay)).await
    }

    async fn extend(&self, delivery: &Delivery) -> Result<()> {
        self.answer("extend", delivery, AckKind::Progress).await
    }

    fn redelivery(&self) -> Duration {
        self.visibility
    }

    async fn depth(&self) -> Result<u64> {
        // The stream holds the messages without an acknowledgement. In a
        // cluster it removes an acknowledged message a moment later, but the
        // consumer knows about it at once. So we count what is in flight or
        // delayed (the consumer knows) and what was never delivered (the
        // numbers of the stream after the last delivered one). Numbers can
        // have gaps, but there are never more messages than the stream holds.
        self.request("depth", async {
            let failed = |e: &dyn Display| external("depth", e);
            let stream = self.stream.get_info().await.map_err(|e| failed(&e))?;
            let consumer = self.consumer.get_info().await.map_err(|e| failed(&e))?;
            if !from_leader(stream.cluster.as_ref()) || !from_leader(consumer.cluster.as_ref()) {
                return Err(failed(&"the cluster is choosing a new leader"));
            }
            let stream = stream.state;
            let new = stream
                .last_sequence
                .saturating_sub(consumer.delivered.stream_sequence);
            Ok(stream.messages.min(new + consumer.num_ack_pending as u64))
        })
        .await
    }
}

/// True when the numbers of an answer can be trusted. While a cluster chooses a
/// leader, any server answers, also one that does not have the messages yet.
/// Such an answer names no leader. A single server has no cluster part.
fn from_leader(cluster: Option<&stream::ClusterInfo>) -> bool {
    cluster.is_none_or(|c| c.leader.as_ref().is_some_and(|name| !name.is_empty()))
}

/// The messages that arrived are ours now, so they are not an error. The next
/// pull reports the problem when it is still there.
fn pull_ended_early(e: &Error, messages: usize) {
    tracing::warn!(error = %e, messages, "nats: a pull ended early");
}

/// True for the text of the server about a missing right.
fn is_refusal(text: &str) -> bool {
    text.to_ascii_lowercase()
        .starts_with("permissions violation")
}

/// The error for a missing right. `text` names the subject.
fn missing_right(text: &str) -> Error {
    Error::Denied(format!(
        "nats: {text}. The account must be able to publish to $JS.API.>, $JS.ACK.> and {STREAM_SUBJECTS}, and to subscribe to _INBOX.>"
    ))
}

/// The server does not answer a request without the right to it. So "no
/// answer" has this reason when a refusal came in the meantime.
fn or_refusal(e: Error, refusals: &watch::Receiver<String>) -> Error {
    match e {
        Error::External(_) if refusals.has_changed().unwrap_or(false) => {
            missing_right(&refusals.borrow())
        }
        e => e,
    }
}

fn external(what: &str, e: impl Display) -> Error {
    Error::External(format!("nats: {what}: {e}"))
}

/// Try again fast at first, then once per second, for as long as it takes.
fn reconnect_delay(attempts: usize) -> Duration {
    match attempts {
        0 | 1 => Duration::ZERO,
        n => Duration::from_millis(10 << (n - 2).min(7)).min(Duration::from_secs(1)),
    }
}

fn publish_error(e: async_nats::jetstream::context::PublishError) -> Error {
    let too_large = e.kind() == PublishErrorKind::MaxPayloadExceeded
        || std::error::Error::source(&e)
            .and_then(|s| s.downcast_ref::<jetstream::Error>())
            .is_some_and(|s| {
                matches!(
                    s.error_code(),
                    ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM
                        | ErrorCode::STREAM_HEADER_EXCEEDS_MAXIMUM
                )
            });
    if too_large {
        Error::invalid(format!(
            "nats: publish: the message is larger than the server allows (see max_payload in its config): {e}"
        ))
    } else {
        external("publish", e)
    }
}

/// An error of the JetStream setup. The server's "bad request" answers are
/// config problems: a retry does not help. Some of them are not: the server
/// also uses them while a cluster is not complete or is changing.
fn setup_error(what: &str, js: Option<jetstream::Error>, e: impl Display) -> Error {
    /// The code has no name in the client: "stream reconfiguration already in
    /// progress".
    const RECONFIGURE_IN_PROGRESS: ErrorCode = ErrorCode(10_226);
    let config_problem = js.is_some_and(|js| match js.error_code() {
        ErrorCode::STREAM_REPLICAS_NOT_SUPPORTED => true,
        // Not enough servers for the replicas. A server that did not say
        // hello yet, for example after a restart, does not count.
        ErrorCode::CLUSTER_NO_PEERS
        | ErrorCode::CLUSTER_SERVER_MEMBER_CHANGE_INFLIGHT
        | ErrorCode::STREAM_MOVE_IN_PROGRESS
        | RECONFIGURE_IN_PROGRESS => false,
        // 404: someone removed it just now. 429: too many requests.
        _ => (400..500).contains(&js.code()) && !matches!(js.code(), 404 | 429),
    });
    if config_problem {
        Error::Invalid(format!("nats: {what}: {e}"))
    } else {
        external(what, e)
    }
}

async fn ensure_stream(js: &jetstream::Context, want: &stream::Config) -> Result<stream::Stream> {
    let what = format!("stream {}", want.name);
    let get_error = |e: jetstream::context::GetStreamError| {
        let js_error = match e.kind() {
            GetStreamErrorKind::JetStream(js) => Some(js),
            _ => None,
        };
        setup_error(&what, js_error, e)
    };
    let mut stream = match js.get_stream(&want.name).await {
        Ok(stream) => stream,
        Err(e) if matches!(e.kind(), GetStreamErrorKind::JetStream(js) if js.error_code() == ErrorCode::STREAM_NOT_FOUND) =>
        {
            match js.create_stream(want.clone()).await {
                Ok(stream) => stream,
                Err(e) => match e.kind() {
                    // Another process was faster, with other settings.
                    jetstream::context::CreateStreamErrorKind::JetStream(js_error)
                        if js_error.error_code() == ErrorCode::STREAM_NAME_EXIST =>
                    {
                        js.get_stream(&want.name).await.map_err(get_error)?
                    }
                    jetstream::context::CreateStreamErrorKind::JetStream(js_error) => {
                        return Err(setup_error(&what, Some(js_error), e));
                    }
                    _ => return Err(setup_error(&what, None, e)),
                },
            }
        }
        Err(e) => return Err(get_error(e)),
    };
    let have = stream.cached_info().config.clone();
    check_stream(&have)?;
    if have.num_replicas != want.num_replicas || have.duplicate_window != want.duplicate_window {
        tracing::info!(stream = %want.name, "nats: updating the stream to the config");
        let update = stream::Config {
            num_replicas: want.num_replicas,
            duplicate_window: want.duplicate_window,
            ..have
        };
        js.update_stream(update).await.map_err(|e| match e.kind() {
            jetstream::context::CreateStreamErrorKind::JetStream(js_error) => {
                setup_error(&what, Some(js_error), e)
            }
            _ => setup_error(&what, None, e),
        })?;
        stream = js.get_stream(&want.name).await.map_err(get_error)?;
    }
    Ok(stream)
}

/// Refuse a stream that could lose messages or that is not only ours.
fn check_stream(have: &stream::Config) -> Result<()> {
    let limited = have.max_messages > 0 || have.max_bytes > 0 || have.max_messages_per_subject > 0;
    let problem = if have.retention != RetentionPolicy::WorkQueue {
        "its retention policy must be `workqueue`"
    } else if have.storage != StorageType::File {
        "its storage must be `file`"
    } else if have.subjects != [STREAM_SUBJECTS] {
        "its only subject must be `ygg.events.>`"
    } else if !have.max_age.is_zero() {
        "it must not have a maximum age, because old messages would be lost"
    } else if limited && have.discard != DiscardPolicy::New {
        "with a size limit its discard policy must be `new`, because old messages would be lost"
    } else if have.no_ack {
        "it must confirm each publish (no_ack is set)"
    } else if have.persist_mode == Some(PersistenceMode::Async) {
        "it must store a message before it confirms it (persist_mode is `async`)"
    } else if have.sealed {
        "it is sealed"
    } else if have.mirror.is_some() || have.subject_transform.is_some() {
        "it must not be a mirror or change subjects"
    } else {
        return Ok(());
    };
    Err(Error::invalid(format!(
        "nats: the stream {} exists with other settings: {problem}; use another stream name or change the stream",
        have.name
    )))
}

async fn ensure_consumer(stream: &stream::Stream, want: &pull::Config) -> Result<PullConsumer> {
    let name = want.durable_name.clone().unwrap_or_default();
    let what = format!("consumer {name}");
    let have = match stream.consumer_info(&name).await {
        Ok(info) => info.config,
        Err(e) => match e.kind() {
            consumer_missing if is_missing(&consumer_missing) => {
                return stream
                    .create_consumer(want.clone())
                    .await
                    .map_err(|e| match e.kind() {
                        ConsumerErrorKind::JetStream(js) => setup_error(&what, Some(js), e),
                        _ => setup_error(&what, None, e),
                    });
            }
            jetstream::context::ConsumerInfoErrorKind::JetStream(js) => {
                return Err(setup_error(&what, Some(js), e));
            }
            _ => return Err(setup_error(&what, None, e)),
        },
    };
    check_consumer(&name, &have)?;
    let have = pull::Config::try_from_consumer_config(have)
        .map_err(|e| Error::invalid(format!("nats: {what}: {e}")))?;
    let update = pull::Config {
        ack_wait: want.ack_wait,
        max_deliver: want.max_deliver,
        max_ack_pending: want.max_ack_pending,
        // Each of these would hold messages back, or delete the consumer.
        max_batch: 0,
        max_bytes: 0,
        max_expires: Duration::ZERO,
        inactive_threshold: Duration::ZERO,
        backoff: Vec::new(),
        pause_until: None,
        ..have.clone()
    };
    if update != have {
        tracing::info!(consumer = %name, "nats: updating the consumer to the config");
        stream
            .update_consumer(update)
            .await
            .map_err(|e| match e.kind() {
                ConsumerUpdateErrorKind::JetStream(js) => setup_error(&what, Some(js), e),
                _ => setup_error(&what, None, e),
            })?;
    }
    stream
        .get_consumer(&name)
        .await
        .map_err(|e| external(&what, e))
}

fn is_missing(kind: &jetstream::context::ConsumerInfoErrorKind) -> bool {
    *kind == jetstream::context::ConsumerInfoErrorKind::NotFound
}

/// Refuse a consumer that cannot be corrected with an update.
fn check_consumer(name: &str, have: &consumer::Config) -> Result<()> {
    let problem = if have.deliver_subject.is_some() {
        "it must be a pull consumer"
    } else if have.ack_policy != AckPolicy::Explicit {
        "its ack policy must be `explicit`"
    } else if have.deliver_policy != DeliverPolicy::All {
        "its deliver policy must be `all`"
    } else if !have.filter_subject.is_empty() || !have.filter_subjects.is_empty() {
        "it must not filter subjects"
    } else if have.replay_policy != ReplayPolicy::Instant {
        "its replay policy must be `instant`"
    } else if have.headers_only {
        "it must deliver whole messages (headers_only is set)"
    } else if have.memory_storage {
        "it must keep its state in files (mem_storage is set)"
    } else if have.priority_policy != PriorityPolicy::None {
        "it must not have a priority policy"
    } else {
        return Ok(());
    };
    Err(Error::invalid(format!(
        "nats: the consumer {name} exists with other settings: {problem}; use another consumer name or delete the consumer"
    )))
}

/// The parts of the reply subject of a delivery. The server listens on this
/// subject for the answer, so the subject alone is enough to acknowledge.
///
/// The old form is `$JS.ACK.<stream>.<consumer>.<delivered>.<stream seq>.
/// <consumer seq>.<time>.<pending>`. The new form has `<domain>.<account>`
/// before the stream and may have more parts at the end.
struct AckSubject<'a> {
    stream: &'a str,
    consumer: &'a str,
    delivered: u32,
}

impl<'a> AckSubject<'a> {
    fn parse(subject: &'a str) -> Option<Self> {
        let parts: Vec<&str> = subject.strip_prefix("$JS.ACK.")?.split('.').collect();
        let clean = |p: &&str| {
            !p.is_empty()
                && p.bytes()
                    .all(|b| b.is_ascii_graphic() && !matches!(b, b'*' | b'>'))
        };
        if !parts.iter().all(clean) {
            return None;
        }
        let parts = match parts.len() {
            7 => &parts[..],
            n if n >= 9 => &parts[2..],
            _ => return None,
        };
        let delivered = parts[2].parse::<u64>().ok()?;
        Some(Self {
            stream: parts[0],
            consumer: parts[1],
            delivered: u32::try_from(delivered).unwrap_or(u32::MAX),
        })
    }
}

fn delivery_of(message: async_nats::Message) -> Result<Delivery> {
    let id = message.reply.as_deref().unwrap_or_default();
    let attempt = AckSubject::parse(id)
        .ok_or_else(|| external("pull", format!("unexpected reply subject {id:?}")))?
        .delivered;
    Ok(Delivery {
        id: id.to_string(),
        subject: subject_from_wire(&message.subject),
        payload: message.payload.to_vec(),
        attempt,
    })
}

/// Write any text with visible ASCII characters only: every other byte, and
/// the characters `%`, `*` and `>`, becomes `%XX`. Empty text becomes `%`.
fn escape(text: &str) -> String {
    if text.is_empty() {
        return "%".to_string();
    }
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        if b.is_ascii_graphic() && !matches!(b, b'%' | b'*' | b'>') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Undo [`escape`]. `None` when the text does not come from there.
fn unescape(text: &str) -> Option<String> {
    if text == "%" {
        return Some(String::new());
    }
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        if b == b'%' {
            let (hex, tail) = tail.split_at_checked(2)?;
            out.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
            rest = tail;
        } else {
            out.push(b);
            rest = tail;
        }
    }
    String::from_utf8(out).ok()
}

/// NATS does not allow spaces, wildcards or empty parts in a subject. A team
/// name such as `a..b` has them, so each part is escaped.
fn subject_to_wire(subject: &str) -> Result<String> {
    let Some(rest) = subject.strip_prefix(SUBJECT_PREFIX) else {
        return Err(Error::invalid(format!(
            "nats: the subject {subject:?} must start with {SUBJECT_PREFIX:?}"
        )));
    };
    let parts: Vec<String> = rest.split('.').map(escape).collect();
    let wire = format!("{SUBJECT_PREFIX}{}", parts.join("."));
    if wire.len() > MAX_SUBJECT_BYTES {
        return Err(Error::invalid("nats: the subject is too long"));
    }
    Ok(wire)
}

fn subject_from_wire(wire: &str) -> String {
    wire.split('.')
        .map(unescape)
        .collect::<Option<Vec<_>>>()
        .map_or_else(|| wire.to_string(), |parts| parts.join("."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects_survive_the_wire() {
        for subject in [
            "ygg.events.payments",
            "ygg.events.a..b",
            "ygg.events.",
            "ygg.events..",
            "ygg.events.決済 チーム.*.>",
            "ygg.events.50%25",
            "ygg.events.%",
        ] {
            let wire = subject_to_wire(subject).unwrap();
            assert!(wire.bytes().all(|b| b.is_ascii_graphic()), "{wire}");
            assert!(
                wire.split('.')
                    .all(|p| !p.is_empty() && p != "*" && p != ">"),
                "{wire}"
            );
            assert_eq!(subject_from_wire(&wire), subject);
        }
        assert_eq!(
            subject_to_wire("ygg.events.payments").unwrap(),
            "ygg.events.payments"
        );
        // A message from another program keeps its subject.
        assert_eq!(subject_from_wire("ygg.events.%zz"), "ygg.events.%zz");
        assert!(matches!(
            subject_to_wire("other.subject"),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            subject_to_wire(&format!("ygg.events.{}", "x".repeat(2_000))),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn different_ids_stay_different() {
        let ids = [
            "", "%", " ", "a b", "a\nb", "a\r\nb", "a%20b", "a", " a", "é", "e",
        ];
        let wire: std::collections::BTreeSet<String> = ids.iter().map(|i| escape(i)).collect();
        assert_eq!(wire.len(), ids.len());
        for id in ids {
            assert_eq!(unescape(&escape(id)).unwrap(), id);
        }
    }

    #[test]
    fn ack_subjects_of_old_and_new_servers_are_read() {
        let old = AckSubject::parse("$JS.ACK.S.c.3.10.12.1790230470084404000.4").unwrap();
        assert_eq!((old.stream, old.consumer, old.delivered), ("S", "c", 3));
        for new in [
            "$JS.ACK._.acc.S.c.2.10.12.1790230470084404000.4",
            "$JS.ACK.hub.acc.S.c.2.10.12.1790230470084404000.4.token.more",
        ] {
            let new = AckSubject::parse(new).unwrap();
            assert_eq!((new.stream, new.consumer, new.delivered), ("S", "c", 2));
        }
        for bad in [
            "",
            "17",
            "$JS.ACK.S.c.3",
            "$JS.ACK.S.c.x.10.12.1.4",
            "$JS.ACK.S.c.3.10.12.1.>",
            "$JS.ACK.S.c.3.10.12.1.4 x",
            "$JS.API.S.c.3.10.12.1.4",
        ] {
            assert!(AckSubject::parse(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn the_config_reads_defaults_and_refuses_unknown_fields() {
        let c: NatsConfig =
            serde_json::from_str(r#"{ "url": "nats://queue.example.com:4222" }"#).unwrap();
        assert_eq!(c, NatsConfig::new("nats://queue.example.com:4222"));
        c.validate().unwrap();
        let err = serde_json::from_str::<NatsConfig>(r#"{ "url": "nats://a", "token": "x" }"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("token"), "{err}");
    }

    #[test]
    fn bad_configs_are_refused() {
        let good = NatsConfig::new("nats://a.example.com:4222, tls://b.example.com");
        good.validate().unwrap();
        let bad = |change: fn(&mut NatsConfig)| {
            let mut c = good.clone();
            change(&mut c);
            match c.validate() {
                Err(Error::Invalid(text)) => text,
                other => panic!("{other:?}"),
            }
        };
        bad(|c| c.url = String::new());
        bad(|c| c.url = "nats://a,,nats://b".into());
        bad(|c| c.url = "http://a.example.com".into());
        bad(|c| c.stream = "a.b".into());
        bad(|c| c.stream = "a b".into());
        bad(|c| c.consumer = "*".into());
        bad(|c| c.consumer = String::new());
        bad(|c| c.visibility_seconds = 0);
        bad(|c| c.dedup_window_seconds = 0);
        bad(|c| c.replicas = 0);
        bad(|c| c.user_env = Some("NATS_USER".into()));
        bad(|c| {
            c.token_env = Some("NATS_TOKEN".into());
            c.creds_file = Some("ygg.creds".into());
        });
        let text = bad(|c| c.url = format!("nats://worker:{}@a.example.com", "pass-word"));
        assert!(!text.contains("pass-word"), "{text}");
    }

    #[test]
    fn a_missing_secret_is_named() {
        let mut c = NatsConfig::new("nats://a.example.com");
        c.token_env = Some("NATS_TOKEN".into());
        for value in [None, Some("\n".to_string())] {
            match c.login(&|_| value.clone()) {
                Err(Error::Invalid(text)) => assert!(text.contains("NATS_TOKEN")),
                _ => panic!("the token is missing"),
            }
        }
        assert!(matches!(c.login(&|_| Some("abc\n".into())), Ok(Login::Token(t)) if t == "abc"));
    }

    #[test]
    fn the_login_is_checked_without_a_server() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("ygg.creds");
        let mut c = NatsConfig::new("nats://a.example.com");
        c.check(&|_| None).unwrap();
        // A file that is not there, and a folder.
        for path in [file.as_path(), dir.path()] {
            c.creds_file = Some(path.to_path_buf());
            let e = c.check(&|_| None).unwrap_err().to_string();
            assert!(e.contains("creds_file"), "{e}");
        }
        std::fs::write(&file, "x").unwrap();
        c.creds_file = Some(file);
        c.check(&|_| None).unwrap();
        c.creds_file = None;
        c.token_env = Some("NATS_TOKEN".into());
        let e = c.check(&|_| None).unwrap_err().to_string();
        assert!(e.contains("NATS_TOKEN"), "{e}");
    }

    #[test]
    fn a_state_of_the_cluster_that_passes_is_not_a_config_problem() {
        let kind = |code: u64, err_code: u64| {
            let e: jetstream::Error = serde_json::from_value(serde_json::json!({
                "code": code, "err_code": err_code, "description": "text of the server",
            }))
            .unwrap();
            let error = setup_error("stream S", Some(e.clone()), e);
            assert!(error.to_string().contains("text of the server"), "{error}");
            error
        };
        // One server of the cluster is still away, a change is in progress,
        // too many requests, no leader yet, removed by someone else just now.
        for (code, err_code) in [
            (400, 10_005),
            (400, 10_124),
            (400, 10_202),
            (400, 10_226),
            (429, 10_167),
            (503, 10_008),
            (404, 10_059),
        ] {
            let e = kind(code, err_code);
            assert!(e.is_retryable(), "{err_code}: {e:?}");
        }
        // Subjects that overlap with another stream, copies without a cluster.
        for (code, err_code) in [(400, 10_065), (500, 10_074)] {
            let e = kind(code, err_code);
            assert!(matches!(e, Error::Invalid(_)), "{err_code}: {e:?}");
        }
    }

    #[test]
    fn an_answer_without_a_leader_is_not_trusted() {
        let cluster = |leader: Option<&str>| stream::ClusterInfo {
            name: Some("queue".into()),
            leader: leader.map(str::to_string),
            ..Default::default()
        };
        assert!(from_leader(None));
        assert!(from_leader(Some(&cluster(Some("server-1")))));
        assert!(!from_leader(Some(&cluster(None))));
        assert!(!from_leader(Some(&cluster(Some("")))));
    }

    #[test]
    fn the_reconnect_delay_is_short_and_has_a_limit() {
        assert_eq!(reconnect_delay(1), Duration::ZERO);
        assert_eq!(reconnect_delay(2), Duration::from_millis(10));
        assert_eq!(reconnect_delay(usize::MAX), Duration::from_secs(1));
    }
}
