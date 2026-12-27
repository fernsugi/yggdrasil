//! One place that builds HTTP clients for the adapters (models, forges,
//! identity provider, connectors): TLS setup, timeouts, retries and error
//! mapping.

use serde::de::DeserializeOwned;
use std::net::IpAddr;
use std::sync::Once;
use std::time::Duration;
use tokio::time::Instant;
use ygg_core::{Error, Result};

pub use reqwest;
use reqwest::StatusCode;

/// Tries of one request, when the server is busy or cannot be reached.
const TRIES: u32 = 4;
/// No new try after this time. A server that needs a minute for a refusal
/// does not get faster from more requests. The caller can come back later.
const RETRY_FOR: Duration = Duration::from_secs(60);

/// Pick the TLS crypto code once for the whole process: ring. It needs only a
/// C compiler to build.
pub fn install_crypto() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // rustls marks ring as deprecated because it has no post-quantum key
        // exchange; a move to aws-lc-rs is on the roadmap (docs/security.md).
        // An error only means that another part of the process chose first.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// True when a request to this address can cross a network in clear text. A
/// loopback address does not count, and neither does a name without a dot: it
/// is one of the same machine or of a container network.
pub fn clear_text(url: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(url) else {
        return false;
    };
    let host = url.host_str().unwrap_or_default().trim_matches(['[', ']']);
    let near = match host.parse::<IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => !host.contains('.'),
    };
    url.scheme() == "http" && !near
}

/// A client with a total timeout for each request. It follows no redirects:
/// a redirect would carry the request, its text and some of its keys to a
/// place that is not in the configuration.
///
/// It uses the proxy that the environment names (`HTTPS_PROXY` and so on).
///
/// On a system without certificate authorities, `https` fails and the log says
/// why. Plain `http` to this machine still works.
pub fn client(timeout: Duration) -> reqwest::Client {
    build(timeout, |settings| settings)
}

/// Like [`client`], for a server inside the organization. It never uses a
/// proxy: that one would read the text, and it can be somewhere else.
pub fn direct_client(timeout: Duration) -> reqwest::Client {
    build(timeout, reqwest::ClientBuilder::no_proxy)
}

fn build(
    timeout: Duration,
    more: impl Fn(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
) -> reqwest::Client {
    install_crypto();
    let settings = || {
        let settings = reqwest::Client::builder()
            .timeout(timeout)
            .connect_timeout(timeout.min(Duration::from_secs(10)))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("yggdrasil/", env!("CARGO_PKG_VERSION")));
        more(settings)
    };
    settings().build().unwrap_or_else(|e| {
        static ONCE: Once = Once::new();
        ONCE.call_once(|| {
            tracing::warn!(
                error = %reason(e),
                "https does not work: install the package ca-certificates, or correct SSL_CERT_FILE"
            );
        });
        settings()
            .tls_certs_only([])
            .build()
            .expect("the HTTP client settings are valid")
    })
}

/// Why a request did not work, after all tries.
#[derive(Debug)]
pub enum Failure {
    /// The server refused. The body can repeat what the request said.
    Status(StatusCode, Vec<u8>),
    /// The server sends us to this address (without its query).
    Redirect(StatusCode, String),
    /// No connection to the server. The text holds no address.
    NoConnection(String),
    /// The server gave no full answer, or not in time. The text holds no
    /// address.
    NoAnswer(String),
}

impl Failure {
    /// A short text for the log, without what the server said.
    fn short(&self) -> String {
        match self {
            Self::Status(status, _) | Self::Redirect(status, _) => format!("HTTP {status}"),
            Self::NoConnection(why) | Self::NoAnswer(why) => why.clone(),
        }
    }
}

/// Send a request. Tries again, with growing waits, when the server is busy or
/// cannot be reached: model and forge APIs do that often. A request that
/// reached the server and got no answer in time is not sent again.
pub async fn request(
    build: impl Fn() -> reqwest::RequestBuilder,
) -> std::result::Result<Vec<u8>, Failure> {
    request_within(RETRY_FOR, build).await
}

async fn request_within(
    retry_for: Duration,
    build: impl Fn() -> reqwest::RequestBuilder,
) -> std::result::Result<Vec<u8>, Failure> {
    let start = Instant::now();
    let mut wait = Duration::from_millis(500);
    for attempt in 1.. {
        let (failure, busy, asked) = match send_once(build()).await {
            Ok(body) => return Ok(body),
            Err(failed) => failed,
        };
        wait = wait.max(asked);
        if !busy || attempt >= TRIES || start.elapsed() + wait > retry_for {
            return Err(failure);
        }
        tracing::debug!(attempt, error = %failure.short(), "a request failed, trying again");
        tokio::time::sleep(wait).await;
        wait *= 2;
    }
    unreachable!("the loop has an end")
}

/// One try. On failure: why, if a new try can help, and the wait that the
/// server asks for.
async fn send_once(
    request: reqwest::RequestBuilder,
) -> std::result::Result<Vec<u8>, (Failure, bool, Duration)> {
    let no_answer = |e: reqwest::Error| {
        let failure = match e.is_connect() {
            true => Failure::NoConnection,
            false => Failure::NoAnswer,
        };
        let busy = e.is_connect() || !e.is_timeout();
        (failure(reason(e)), busy, Duration::ZERO)
    };
    let response = request.send().await.map_err(no_answer)?;
    let status = response.status();
    if status.is_redirection() {
        let to = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| response.url().join(v).ok())
            .map(|mut url| {
                url.set_query(None);
                url.set_fragment(None);
                url.to_string()
            })
            .unwrap_or_else(|| "an unknown address".into());
        return Err((Failure::Redirect(status, to), false, Duration::ZERO));
    }
    let asked = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(Duration::ZERO, |s| Duration::from_secs(s.min(30)));
    let body = response.bytes().await.map_err(no_answer)?;
    if status.is_success() {
        return Ok(body.to_vec());
    }
    let busy = status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
    Err((Failure::Status(status, body.to_vec()), busy, asked))
}

/// The causes of an error, without the address: an address can hold a token.
pub fn reason(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut cause = std::error::Error::source(&e);
    while let Some(c) = cause {
        let c_text = c.to_string();
        if !text.contains(&c_text) {
            text = format!("{text}: {c_text}");
        }
        cause = c.source();
    }
    text
}

/// Send a request and read a JSON answer. The error shows the start of a bad
/// answer. For answers that can repeat private text, use [`request`].
pub async fn send_json<T: DeserializeOwned>(
    what: &str,
    build: impl Fn() -> reqwest::RequestBuilder,
) -> Result<T> {
    let bytes = send(what, build).await?;
    serde_json::from_slice(&bytes).map_err(|e| {
        Error::external(format!(
            "{what}: the answer is not the expected JSON ({e}): {}",
            head(&bytes, 300)
        ))
    })
}

/// Like [`send_json`], for answers that are not JSON or not needed.
pub async fn send(what: &str, build: impl Fn() -> reqwest::RequestBuilder) -> Result<Vec<u8>> {
    request(build).await.map_err(|failure| match failure {
        Failure::NoConnection(why) | Failure::NoAnswer(why) => {
            Error::external(format!("{what}: {why}"))
        }
        Failure::Redirect(status, to) => Error::external(redirect_text(what, status, &to)),
        Failure::Status(status, body) => {
            let text = format!("{what}: HTTP {status}: {}", head(&body, 500));
            match status.as_u16() {
                404 => Error::NotFound(text),
                401 | 403 => Error::Denied(text),
                409 | 422 => Error::Conflict(text),
                400 => Error::Invalid(text),
                _ => Error::external(text),
            }
        }
    })
}

/// What to tell an admin about a redirect.
pub fn redirect_text(what: &str, status: StatusCode, to: &str) -> String {
    format!(
        "{what}: HTTP {status}: the server sends us to {to}. Redirects are not followed: put the final address into the configuration"
    )
}

fn head(bytes: &[u8], chars: usize) -> String {
    String::from_utf8_lossy(bytes).chars().take(chars).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::response::Redirect;
    use axum::routing::get;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn serve(app: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    /// Count the calls, then answer.
    fn counted<F>(
        hits: &Arc<AtomicUsize>,
        answer: impl Fn(usize) -> F + Clone + Send + Sync + 'static,
    ) -> axum::routing::MethodRouter
    where
        F: Future<Output = (StatusCode, &'static str)> + Send + 'static,
    {
        let hits = hits.clone();
        get(move || answer(hits.fetch_add(1, Ordering::SeqCst)))
    }

    /// Runs itself again as a process that finds no certificate authorities.
    #[tokio::test]
    async fn a_system_without_certificate_authorities_gets_a_client() {
        const CHILD: &str = "YGG_TEST_NO_CERTIFICATES";
        if std::env::var_os(CHILD).is_some() {
            let base = serve(axum::Router::new().route("/", get(|| async { "here" }))).await;
            let c = client(Duration::from_secs(5));
            assert_eq!(send("local", || c.get(&base)).await.unwrap(), b"here");
            return;
        }
        let me = std::env::current_exe().unwrap();
        let out = std::process::Command::new(me)
            .args(["a_system_without_certificate_authorities", "--nocapture"])
            .env(CHILD, "1")
            .env("SSL_CERT_FILE", "/does/not/exist")
            .env("SSL_CERT_DIR", "/does/not/exist")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && text.contains("1 passed"), "{text}");
    }

    #[tokio::test]
    async fn retries_busy_servers_and_maps_errors() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new()
            .route(
                "/flaky",
                counted(&hits, |n| async move {
                    if n < 2 {
                        (StatusCode::SERVICE_UNAVAILABLE, "busy")
                    } else {
                        (StatusCode::OK, r#"{"ok":true}"#)
                    }
                }),
            )
            .route(
                "/missing",
                get(|| async { (StatusCode::NOT_FOUND, "nope") }),
            )
            .route("/denied", get(|| async { (StatusCode::FORBIDDEN, "no") }))
            .route("/text", get(|| async { "not json" }));
        let base = serve(app).await;
        let c = client(Duration::from_secs(5));

        let v: serde_json::Value = send_json("flaky", || c.get(format!("{base}/flaky")))
            .await
            .unwrap();
        assert_eq!(v["ok"], true);
        assert_eq!(
            hits.load(Ordering::SeqCst),
            3,
            "two busy answers, then success"
        );
        assert!(matches!(
            send("missing", || c.get(format!("{base}/missing"))).await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            send("denied", || c.get(format!("{base}/denied"))).await,
            Err(Error::Denied(_))
        ));
        assert!(matches!(
            send_json::<serde_json::Value>("text", || c.get(format!("{base}/text"))).await,
            Err(Error::External(_))
        ));
    }

    #[tokio::test]
    async fn a_request_without_an_answer_in_time_is_not_sent_again() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/slow",
            counted(&hits, |_| async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                (StatusCode::OK, "late")
            }),
        );
        let base = serve(app).await;
        let c = client(Duration::from_millis(300));
        let start = Instant::now();
        let e = send("slow", || c.get(format!("{base}/slow?key=k1")))
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Error::External(m) if m.contains("timed out")),
            "{e}"
        );
        assert!(!e.to_string().contains("k1"), "{e}");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn a_busy_server_gets_no_new_try_after_the_time_is_up() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/busy",
            counted(&hits, |_| async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                (StatusCode::SERVICE_UNAVAILABLE, "busy")
            }),
        );
        let base = serve(app).await;
        let c = client(Duration::from_secs(5));
        let e = request_within(Duration::from_millis(600), || c.get(format!("{base}/busy")))
            .await
            .unwrap_err();
        assert!(matches!(
            e,
            Failure::Status(StatusCode::SERVICE_UNAVAILABLE, _)
        ));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_server_that_is_not_there_gives_the_cause_without_the_address() {
        // It holds the port and does not listen. So nobody else gets the port.
        let place = tokio::net::TcpSocket::new_v4().unwrap();
        place.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = place.local_addr().unwrap();
        let c = client(Duration::from_secs(5));
        let start = Instant::now();
        let e = send("model", || c.get(format!("http://{addr}/hook/t0ken")))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("refused"), "{e}");
        assert!(!e.to_string().contains("t0ken"), "{e}");
        assert!(
            start.elapsed() >= Duration::from_secs(3),
            "it was tried again"
        );
    }

    #[tokio::test]
    async fn redirects_are_not_followed() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new()
            .route("/old", get(|| async { Redirect::permanent("/new?key=k1") }))
            .route("/new", counted(&hits, |_| async { (StatusCode::OK, "{}") }));
        let base = serve(app).await;
        let c = client(Duration::from_secs(5));
        let e = send("forge", || c.get(format!("{base}/old")))
            .await
            .unwrap_err();
        let text = e.to_string();
        assert!(text.contains(&format!("sends us to {base}/new. ")), "{e}");
        assert!(!text.contains("k1"), "{e}");
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }
}
