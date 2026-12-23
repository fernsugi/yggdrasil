//! The client of one MCP server. It opens a session and calls one tool.
//!
//! The protocol is the work of the SDK. What is here: the server is offered
//! no capabilities, all answers have limits, and the token stays out of
//! every text. The SDK writes errors, messages and ids of the server to the
//! log. So it never gets the token, and the token is taken out of everything
//! that the server says before the SDK sees it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientConfig, ClientJsonRpcMessage, ErrorData,
    Implementation, JsonObject, ProtocolVersion, ServerJsonRpcMessage,
};
use rmcp::service::{
    ClientInitializeError, ClientLifecycleMode, ClientServiceExt, RoleClient, RunningService,
    ServiceError,
};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::common::client_side_sse::BoxedSseResponse;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpClientTransportConfig, StreamableHttpError,
    StreamableHttpPostResponse, StreamableHttpResponseLimits,
};
use serde_json::Value;
use tracing::instrument::WithSubscriber;
use tracing::subscriber::NoSubscriber;
use ygg_core::{Error, Result};
use ygg_http::reqwest;
use ygg_http::reqwest::header::{HeaderName, HeaderValue};

use super::{MIN_TOKEN_BYTES, McpSource, result};
use crate::sandbox::{Redactor, one_line};

/// Time to end a session. A shutdown waits for it.
const CLOSE_TIME: Duration = Duration::from_secs(2);

/// Longest text of a server in an error, in bytes.
const MAX_TEXT_BYTES: usize = 300;

/// Calls the tool of one source.
pub(super) struct Client {
    tool: String,
    seconds: u32,
    settings: StreamableHttpClientTransportConfig,
    http: Http,
    /// The server knows only the older way to open a session. Some of these
    /// servers keep a session for each question about the newer way, so they
    /// are asked only once.
    old: AtomicBool,
}

/// An open session.
pub(super) struct Session {
    service: RunningService<RoleClient, ClientConfig>,
    http: Http,
}

impl Session {
    pub(super) async fn close(mut self) {
        let _ = self.service.close_with_timeout(CLOSE_TIME).await;
    }
}

impl Client {
    /// The server is not called yet. `token` has the name of its variable too.
    pub(super) fn new(config: &McpSource, token: Option<(String, String)>) -> Self {
        let mut http = Http {
            client: ygg_http::client(Duration::from_secs(config.timeout_seconds.into())),
            token: None,
            secrets: Redactor::default(),
            parts: Redactor::default(),
            trouble: Arc::default(),
        };
        if let Some((name, token)) = token {
            http.secrets.add(name.clone(), &token);
            http.parts = http.secrets.clone();
            let parts = token.split(|c: char| !c.is_ascii_alphanumeric());
            for (i, part) in parts.filter(|p| p.len() >= MIN_TOKEN_BYTES).enumerate() {
                http.parts.add(format!("{name}, part {}", i + 1), part);
            }
            http.token = Some(token);
        }
        let max = config.max_response_bytes;
        // Enough to find a token that begins in the part that is shown.
        let error = 4 * MAX_TEXT_BYTES + 2 * http.token.as_ref().map_or(0, String::len);
        Self {
            tool: config.tool.clone(),
            seconds: config.timeout_seconds,
            settings: StreamableHttpClientTransportConfig::with_uri(config.url.as_str())
                .max_json_response_size(max)
                .max_sse_event_size(max)
                .max_error_response_size(error),
            http,
            old: AtomicBool::new(false),
        }
    }

    /// Open a session. No capabilities are offered, so the server cannot ask
    /// for a model call, for input or for folders.
    pub(super) async fn open(&self) -> Result<Session> {
        let http = Http {
            trouble: Arc::default(),
            ..self.http.clone()
        };
        let start = |mode| {
            let me = Implementation::new("yggdrasil", env!("CARGO_PKG_VERSION"));
            let (http, settings) = (http.clone(), self.settings.clone());
            ClientConfig::new(ClientCapabilities::default(), me)
                .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
                .serve_with_lifecycle(
                    StreamableHttpClientTransport::with_client(http, settings),
                    mode,
                )
        };
        let ask = ClientLifecycleMode::Auto {
            preferred_versions: vec![ProtocolVersion::LATEST],
            legacy_version: None,
        };
        let old = self.old.swap(false, Ordering::Relaxed);
        let opened = self.in_time(async {
            let mut opened = match old {
                true => start(ClientLifecycleMode::Initialize).await,
                false => start(ask).await,
            };
            if let Err(ClientInitializeError::NoCompatibleProtocolVersion { .. }) = opened {
                // The server knows the question, but it has only older versions.
                opened = start(ClientLifecycleMode::Initialize).await;
            }
            opened.map_err(|e| self.error(&http.why_closed(e)))
        });
        let service = opened.await?;
        let old = service.peer_info();
        let old = old.is_some_and(|server| server.protocol_version.has_initialize());
        self.old.store(old, Ordering::Relaxed);
        Ok(Session { service, http })
    }

    /// Call the tool once. Gives the data of its result.
    pub(super) async fn call(&self, session: &Session, arguments: JsonObject) -> Result<Value> {
        let call = CallToolRequestParams::new(self.tool.clone()).with_arguments(arguments);
        // The service would answer when the tool asks for input. The peer
        // makes one call and nothing else.
        let result = self.in_time(async {
            let result = session.service.peer().call_tool(call).await;
            result.map_err(|e| self.error(&session.http.why_failed(e)))
        });
        let result = result.await?;
        if result.is_error == Some(true) {
            let texts = result.content.iter().filter_map(|c| c.as_text());
            let texts: Vec<&str> = texts.map(|t| t.text.trim()).collect();
            return Err(match texts.join(" ") {
                why if why.is_empty() => self.error("the tool failed, and it does not say why"),
                why => self.error(&format!("the tool failed: {why}")),
            });
        }
        result::data(result).ok_or_else(|| self.error("the result of the tool has no JSON"))
    }

    async fn in_time<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let time = Duration::from_secs(self.seconds.into());
        match tokio::time::timeout(time, work).await {
            Ok(done) => done,
            Err(_) => Err(self.error(&format!("no answer in {} s", self.seconds))),
        }
    }

    /// An error with a text that can come from the server.
    pub(super) fn error(&self, text: &str) -> Error {
        Error::external(self.http.tidy(text))
    }
}

/// The HTTP client that the SDK uses.
#[derive(Clone)]
struct Http {
    client: reqwest::Client,
    token: Option<String>,
    /// Takes the token out of messages.
    secrets: Redactor,
    /// Takes the token out of errors, and its longer parts too: in an error
    /// the signs between them can have another form, for example `%2F`.
    parts: Redactor,
    /// Why the last request failed. The SDK does not always hand it on.
    trouble: Arc<Mutex<Option<String>>>,
}

/// Why a request failed, in words.
#[derive(Debug)]
struct Failed(String);

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failed {}

/// The words of an error that the server gave as its answer.
fn refused(e: &ErrorData) -> String {
    format!("the server refused: {} ({})", e.message, e.code.0)
}

impl Http {
    /// A text in one line, not too long and without the token.
    fn tidy(&self, text: &str) -> String {
        one_line(&self.parts.clean_start(text, MAX_TEXT_BYTES))
    }

    /// Why no session was opened.
    fn why_closed(&self, e: ClientInitializeError) -> String {
        match e {
            ClientInitializeError::JsonRpcError(e) => refused(&e),
            ClientInitializeError::LegacyFallbackFailed { fallback, .. } => {
                self.why_closed(*fallback)
            }
            ClientInitializeError::ConnectionClosed(_) => self.why(NO_ANSWER),
            e => self.why(&e.to_string()),
        }
    }

    /// Why a call failed.
    fn why_failed(&self, e: ServiceError) -> String {
        match e {
            ServiceError::McpError(e) => refused(&e),
            ServiceError::UnexpectedResponse => {
                "the tool wants input or more time, and there is none for it here".into()
            }
            ServiceError::TransportClosed => self.why(NO_ANSWER),
            e => self.why(&e.to_string()),
        }
    }

    /// What was wrong with the last request, else this.
    fn why(&self, other: &str) -> String {
        self.trouble().take().unwrap_or_else(|| other.to_string())
    }

    fn trouble(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.trouble.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep the reason of a failed request.
    fn note(&self, text: &str) -> String {
        let text = self.tidy(text);
        *self.trouble() = Some(text.clone());
        text
    }

    fn failed(&self, text: &str) -> StreamableHttpError<Failed> {
        StreamableHttpError::Client(Failed(self.note(text)))
    }

    fn error(&self, e: StreamableHttpError<reqwest::Error>) -> StreamableHttpError<Failed> {
        use StreamableHttpError as E;
        const NO_TOKEN: &str = "HTTP 401: the server does not accept the token";
        match e {
            // The SDK has its own ways to go on after these two.
            E::SessionExpired => {
                self.note("HTTP 404: the server does not know the session any more");
                E::SessionExpired
            }
            E::ServerDoesNotSupportSse => E::ServerDoesNotSupportSse,
            E::Client(e) => self.failed(&ygg_http::reason(e)),
            E::AuthRequired(_) => self.failed(NO_TOKEN),
            E::InsufficientScope(_) => self.failed("HTTP 403: the token does not allow this"),
            E::ResponseBodyTooLarge { .. } => self.failed(TOO_LARGE),
            E::UnexpectedContentType(kind) => self.failed(&format!(
                "the answer is not from an MCP server: it is {}",
                kind.as_deref().unwrap_or("of no known type")
            )),
            E::UnexpectedServerResponse(text) => match text.get(..6) {
                Some("HTTP 3") => self.failed(&format!(
                    "{}: redirects are not followed, put the final address into the configuration",
                    text.split(':').next().unwrap_or_default()
                )),
                Some("HTTP 4") if text.starts_with("HTTP 401") => self.failed(NO_TOKEN),
                Some("HTTP 4" | "HTTP 5") => self.failed(&text),
                // The rest of this text shows the start of the answer, and
                // the token can be cut in it.
                _ => self.failed("the answer is not a message of the protocol"),
            },
            other => self.failed(&other.to_string()),
        }
    }

    /// A message of the server, without the token.
    fn clean(&self, message: ServerJsonRpcMessage) -> ServerJsonRpcMessage {
        let text = match &self.token {
            Some(_) => serde_json::to_string(&message).unwrap_or_default(),
            None => return message,
        };
        let clean = self.secrets.clean(&text);
        match clean == text {
            true => message,
            false => serde_json::from_str(&clean).unwrap_or(message),
        }
    }

    /// JSON of the server, without the token. In JSON a sign can have several
    /// forms (`/` and `\/`), so the text is written again first.
    fn clean_json(&self, text: String) -> String {
        if self.token.is_none() {
            return text;
        }
        let written = serde_json::from_str::<Value>(&text).map(|v| v.to_string());
        self.secrets.clean(&written.unwrap_or(text))
    }

    fn clean_events(&self, events: BoxedSseResponse) -> BoxedSseResponse {
        let http = self.clone();
        let events = events.map(move |event| match event {
            Ok(mut event) => {
                event.id = event.id.map(|id| http.secrets.clean(&id));
                event.data = event.data.map(|data| http.clean_json(data));
                Ok(event)
            }
            Err(e) => {
                let text = e.to_string();
                let too_large = text.contains("exceeded the maximum size");
                http.note(if too_large { TOO_LARGE } else { &text });
                Err(e)
            }
        });
        events.boxed()
    }
}

const TOO_LARGE: &str = "the answer is larger than max_response_bytes";
const NO_ANSWER: &str = "the connection ended without an answer";

type Headers = HashMap<HeaderName, HeaderValue>;
type Answer<T> = std::result::Result<T, StreamableHttpError<Failed>>;

/// The SDK has no token to give, so the parameter for it is not used.
impl StreamableHttpClient for Http {
    type Error = Failed;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session: Option<Arc<str>>,
        token: Option<String>,
        headers: Headers,
    ) -> Answer<StreamableHttpPostResponse> {
        let limits = StreamableHttpResponseLimits::default();
        self.post_message_with_response_limits(uri, message, session, token, headers, limits)
            .await
    }

    async fn post_message_with_response_limits(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session: Option<Arc<str>>,
        _: Option<String>,
        headers: Headers,
        limits: StreamableHttpResponseLimits,
    ) -> Answer<StreamableHttpPostResponse> {
        use StreamableHttpPostResponse as Post;
        let asked = match &message {
            ClientJsonRpcMessage::Request(request) => Some(request.id.clone()),
            _ => None,
        };
        let token = self.token.clone();
        *self.trouble() = None;
        let answer = self
            .client
            .post_message_with_response_limits(uri, message, session, token, headers, limits)
            // It would write headers of a bad answer to the log.
            .with_subscriber(NoSubscriber::default())
            .await;
        let answer = answer.map_err(|e| self.error(e))?;
        if let Post::Json(_, Some(id)) | Post::Sse(_, Some(id)) = &answer
            && self.secrets.clean(id) != *id
        {
            // The SDK writes the id of the session to the log.
            return Err(self.failed("the server uses the token as the id of the session"));
        }
        match answer {
            Post::Json(message, session) => {
                let mut message = self.clean(message);
                // An error in the answer is about this request, also when it
                // does not name it. Else the SDK would wait for another one.
                if let ServerJsonRpcMessage::Error(error) = &mut message {
                    error.id = asked.or(error.id.take());
                }
                Ok(Post::Json(message, session))
            }
            Post::Sse(events, session) => Ok(Post::Sse(self.clean_events(events), session)),
            other => Ok(other),
        }
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session: Arc<str>,
        _: Option<String>,
        headers: Headers,
    ) -> Answer<()> {
        let token = self.token.clone();
        // Not every server can do this. It does not matter: the work is done.
        let ended = self.client.delete_session(uri, session, token, headers);
        if ended.await.is_err() {
            tracing::debug!("the MCP server did not end the session");
        }
        Ok(())
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session: Option<Arc<str>>,
        last_event: Option<String>,
        token: Option<String>,
        headers: Headers,
    ) -> Answer<BoxedSseResponse> {
        let max = StreamableHttpResponseLimits::default().max_sse_event_size;
        self.get_stream_with_max_sse_event_size(uri, session, last_event, token, headers, max)
            .await
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session: Option<Arc<str>>,
        last_event: Option<String>,
        _: Option<String>,
        headers: Headers,
        max: usize,
    ) -> Answer<BoxedSseResponse> {
        if last_event.is_none() {
            // This stream has only news, and nobody here waits for them.
            // An answer that broke off is asked for with its last event.
            return Err(StreamableHttpError::ServerDoesNotSupportSse);
        }
        let token = self.token.clone();
        let events = self
            .client
            .get_stream_with_max_sse_event_size(uri, session, last_event, token, headers, max)
            .with_subscriber(NoSubscriber::default())
            .await;
        Ok(self.clean_events(events.map_err(|e| self.error(e))?))
    }
}
