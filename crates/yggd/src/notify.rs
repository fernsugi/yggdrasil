//! The webhook notifier: each notice becomes a signed JSON POST.
//!
//! The request body is `{id, at, kind, to, title, detail}`. The headers are:
//!
//! * `X-Ygg-Event`: the notice kind.
//! * `X-Ygg-Delivery`: the notice id (the same on a retry, so a receiver can
//!   skip a notice it has seen).
//! * `X-Ygg-Timestamp`: unix seconds when the request was signed.
//! * `X-Ygg-Signature`: `v1=` and the hex HMAC-SHA256 of
//!   `timestamp + "." + body`, with the shared secret as the key.
//!
//! How a receiver checks a request:
//!
//! 1. Read the raw body bytes. Do not parse and serialize them again.
//! 2. Compute `HMAC-SHA256(secret, X-Ygg-Timestamp + "." + body)` and write
//!    it as lowercase hex.
//! 3. Compare it with the value after `v1=` in `X-Ygg-Signature`. Use a
//!    comparison in constant time.
//! 4. Refuse a timestamp that is more than five minutes away from the
//!    receiver's clock, so that an old request cannot be sent again.
//!
//! `notify()` never blocks and never fails the engine: notices go into a
//! bounded queue in memory, and a background task delivers them. When the
//! queue is full, a notice is dropped with a warning.

use async_trait::async_trait;
use hmac::{Hmac, KeyInit, Mac};
use serde_json::json;
use sha2::Sha256;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use ygg_core::ports::{Clock, Notice, Notifier};
use ygg_core::{Error, Result};
use ygg_http::reqwest;

/// Settings of the webhook notifier, with the secret already read.
#[derive(Clone)]
pub struct WebhookSettings {
    /// The receiver.
    pub url: String,
    /// The signing secret.
    pub secret: String,
    /// Time limit of one request.
    pub timeout: Duration,
    /// Notices that can wait for delivery.
    pub queue_size: usize,
}

impl std::fmt::Debug for WebhookSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookSettings")
            .field("url", &self.url)
            .field("secret", &"<hidden>")
            .field("timeout", &self.timeout)
            .field("queue_size", &self.queue_size)
            .finish()
    }
}

/// Check a webhook URL: https, or http to a loopback host. The errors do not
/// show the URL, because a part of it can be a secret.
pub fn check_url(raw: &str) -> Result<url::Url> {
    let url = url::Url::parse(raw)
        .map_err(|e| Error::invalid(format!("notifier.url is not a URL: {e}")))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(Error::invalid(
            "notifier.url must not hold a user name or password; the receiver checks the signature instead",
        ));
    }
    let loopback = match url.host() {
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    match url.scheme() {
        "https" if url.host().is_some() => Ok(url),
        "http" if loopback => Ok(url),
        _ => Err(Error::invalid(
            "notifier.url must use https (http is allowed only for a loopback host)",
        )),
    }
}

/// The signature header value: `v1=` and the hex HMAC-SHA256 of
/// `timestamp + "." + body`.
pub fn sign(secret: &[u8], timestamp: i64, body: &[u8]) -> String {
    let mut mac =
        <Hmac<Sha256> as KeyInit>::new_from_slice(secret).expect("HMAC takes a key of any length");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    format!("v1={}", hex::encode(mac.finalize().into_bytes()))
}

/// The HTTP client of the notifier. It follows no redirects: the other place
/// could be a plain http address. Plain http goes to a loopback host only, so
/// it must not go through a proxy.
fn http_client(url: &url::Url, timeout: Duration) -> Result<reqwest::Client> {
    ygg_http::install_crypto();
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(10).min(timeout))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("yggdrasil/", env!("CARGO_PKG_VERSION")));
    if url.scheme() == "http" {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|e| Error::internal(format!("webhook client: {e}")))
}

/// Send one notice. Tries again when the receiver is busy or not there.
/// The error is a text for the log. It does not show the URL, because a part
/// of it can be a token of the receiver.
async fn deliver(
    client: &reqwest::Client,
    settings: &WebhookSettings,
    url: &url::Url,
    clock: &dyn Clock,
    id: &str,
    notice: &Notice,
) -> std::result::Result<(), String> {
    let body = serde_json::to_vec(&json!({
        "id": id,
        "at": clock.now(),
        "kind": notice.kind,
        "to": notice.to,
        "title": notice.title,
        "detail": notice.detail,
    }))
    .map_err(|e| format!("cannot encode the notice: {e}"))?;
    ygg_http::send("webhook notice", || {
        // Sign each attempt with a fresh timestamp, so that a late
        // retry is not refused as old.
        let ts = clock.now().timestamp();
        client
            .post(url.clone())
            .header("content-type", "application/json")
            .header("x-ygg-event", notice.kind.as_str())
            .header("x-ygg-delivery", id)
            .header("x-ygg-timestamp", ts.to_string())
            .header(
                "x-ygg-signature",
                sign(settings.secret.as_bytes(), ts, &body),
            )
            .body(body.clone())
    })
    .await
    .map(|_| ())
    .map_err(|e| e.to_string().replace(url.as_str(), "(notifier.url)"))
}

/// A notifier that POSTs signed JSON to a URL in the background.
pub struct WebhookNotifier {
    tx: Mutex<Option<mpsc::Sender<Notice>>>,
    task: Mutex<Option<JoinHandle<()>>>,
    dropped: AtomicU64,
    delivered: Arc<AtomicU64>,
}

impl WebhookNotifier {
    /// Check the settings and start the delivery task. Needs a Tokio runtime.
    pub fn start(settings: WebhookSettings, clock: Arc<dyn Clock>) -> Result<Arc<Self>> {
        let url = check_url(&settings.url)?;
        if settings.secret.is_empty() {
            return Err(Error::invalid("the webhook secret is empty"));
        }
        let (tx, mut rx) = mpsc::channel::<Notice>(settings.queue_size.max(1));
        let client = http_client(&url, settings.timeout)?;
        let delivered = Arc::new(AtomicU64::new(0));
        let count = delivered.clone();
        let task = tokio::spawn(async move {
            while let Some(notice) = rx.recv().await {
                let id = uuid::Uuid::now_v7().to_string();
                match deliver(&client, &settings, &url, &*clock, &id, &notice).await {
                    Ok(()) => {
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(e) => {
                        tracing::warn!(kind = %notice.kind, delivery = %id, error = %e, "cannot deliver a notice to the webhook");
                    }
                }
            }
        });
        Ok(Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            task: Mutex::new(Some(task)),
            dropped: AtomicU64::new(0),
            delivered,
        }))
    }

    /// Notices dropped because the queue was full or closed.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::SeqCst)
    }

    /// Notices that the receiver accepted.
    pub fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::SeqCst)
    }

    /// Stop taking notices and deliver the waiting ones, until `deadline`.
    /// Returns false when the deadline ended the wait.
    pub async fn drain(&self, deadline: Duration) -> bool {
        drop(self.tx.lock().unwrap_or_else(|p| p.into_inner()).take());
        let task = self.task.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(mut task) = task else {
            return true;
        };
        match tokio::time::timeout(deadline, &mut task).await {
            Ok(_) => true,
            Err(_) => {
                task.abort();
                tracing::warn!(
                    "the webhook notifier did not deliver all notices before the shutdown limit"
                );
                false
            }
        }
    }
}

#[async_trait]
impl Notifier for WebhookNotifier {
    async fn notify(&self, notice: Notice) {
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let Some(tx) = guard.as_ref() else {
            self.dropped.fetch_add(1, Ordering::SeqCst);
            tracing::warn!(kind = %notice.kind, "the webhook notifier is shut down; notice dropped");
            return;
        };
        if let Err(e) = tx.try_send(notice) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
            let (why, notice) = match e {
                mpsc::error::TrySendError::Full(n) => ("full", n),
                mpsc::error::TrySendError::Closed(n) => ("closed", n),
            };
            tracing::warn!(kind = %notice.kind, why, "the webhook queue cannot take the notice; notice dropped");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::post;
    use std::time::Instant;
    use tokio::sync::mpsc::UnboundedSender;
    use ygg_core::ports::SystemClock;

    fn secret() -> String {
        // Built at run time, so that it does not look like a stored secret.
        ["test", "hook", "key"].join("-")
    }

    fn notice(n: usize) -> Notice {
        Notice {
            kind: "merged".into(),
            to: "payments".into(),
            title: format!("Card {n} merged"),
            detail: json!({ "pr": format!("pr-{n}"), "text": "日本語 und Ünïcode" }),
        }
    }

    async fn receiver(tx: UnboundedSender<(HeaderMap, Bytes)>) -> String {
        let app = axum::Router::new().route(
            "/hook",
            post(move |headers: HeaderMap, body: Bytes| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send((headers, body));
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}/hook")
    }

    fn settings(url: String, queue_size: usize) -> WebhookSettings {
        WebhookSettings {
            url,
            secret: secret(),
            timeout: Duration::from_secs(2),
            queue_size,
        }
    }

    #[tokio::test]
    async fn a_receiver_gets_a_signed_notice() {
        ygg_http::install_crypto();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let url = receiver(tx).await;
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        hook.notify(notice(1)).await;
        let (headers, body) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("the notice arrives")
            .unwrap();
        let h = |n: &str| headers[n].to_str().unwrap().to_string();
        assert_eq!(h("x-ygg-event"), "merged");
        assert_eq!(h("content-type"), "application/json");
        let ts: i64 = h("x-ygg-timestamp").parse().unwrap();
        assert!((chrono::Utc::now().timestamp() - ts).abs() < 60);
        // The receiver's check, as the module doc describes it.
        let expected = sign(secret().as_bytes(), ts, &body);
        assert_eq!(h("x-ygg-signature"), expected);
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret().as_bytes()).unwrap();
        mac.update(format!("{ts}.").as_bytes());
        mac.update(&body);
        let given = hex::decode(h("x-ygg-signature").strip_prefix("v1=").unwrap()).unwrap();
        mac.verify_slice(&given).expect("the signature checks out");
        // A wrong secret or a changed body does not check out.
        assert_ne!(sign(b"other", ts, &body), expected);
        assert_ne!(sign(secret().as_bytes(), ts, b"{}"), expected);
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["kind"], "merged");
        assert_eq!(v["to"], "payments");
        assert_eq!(v["title"], "Card 1 merged");
        assert_eq!(v["detail"]["text"], "日本語 und Ünïcode");
        assert_eq!(v["id"].as_str().unwrap(), h("x-ygg-delivery"));
        assert!(v["at"].is_string());
        assert!(hook.drain(Duration::from_secs(5)).await);
        assert_eq!(hook.delivered(), 1);
        assert_eq!(hook.dropped(), 0);
        // After the drain, notices are dropped, not sent.
        hook.notify(notice(2)).await;
        assert_eq!(hook.dropped(), 1);
    }

    #[tokio::test]
    async fn a_redirect_is_not_followed() {
        ygg_http::install_crypto();
        let (tx, mut elsewhere) = tokio::sync::mpsc::unbounded_channel();
        let target = receiver(tx).await;
        let app = axum::Router::new().route(
            "/hook",
            post(move || {
                let to = axum::response::Redirect::temporary(&target);
                async move { to }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        hook.notify(notice(1)).await;
        assert!(hook.drain(Duration::from_secs(10)).await);
        // The other place can be a plain http address: the check of the URL
        // would mean nothing.
        assert!(elsewhere.try_recv().is_err(), "the notice went elsewhere");
        assert_eq!(hook.delivered(), 0);
    }

    #[tokio::test]
    async fn a_dead_receiver_does_not_block_and_a_full_queue_drops() {
        ygg_http::install_crypto();
        // A receiver that takes the connection and never answers.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let dead = format!("http://{}/hook", silent.local_addr().unwrap());
        let hook = WebhookNotifier::start(settings(dead, 2), Arc::new(SystemClock)).unwrap();
        let started = Instant::now();
        for n in 0..10 {
            hook.notify(notice(n)).await;
        }
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "notify() must not wait for delivery: {:?}",
            started.elapsed()
        );
        // Two wait in the queue, at most one is in flight: the rest is dropped.
        let dropped = hook.dropped();
        assert!((7..=8).contains(&dropped), "dropped {dropped}");
        // The drain gives up at its deadline instead of hanging.
        let started = Instant::now();
        assert!(!hook.drain(Duration::from_millis(300)).await);
        assert!(started.elapsed() < Duration::from_secs(3));
        assert_eq!(hook.delivered(), 0);
    }

    #[tokio::test]
    async fn an_error_does_not_show_the_url() {
        let token = ["path", "token"].join("-");
        let dead = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}/{token}", l.local_addr().unwrap())
        };
        let url = check_url(&dead).unwrap();
        let client = http_client(&url, Duration::from_secs(1)).unwrap();
        let err = deliver(
            &client,
            &settings(dead, 1),
            &url,
            &SystemClock,
            "id-1",
            &notice(1),
        )
        .await
        .unwrap_err();
        assert!(err.contains("webhook notice"), "{err}");
        assert!(!err.contains(&token), "{err}");
    }

    #[test]
    fn the_secret_is_not_in_debug_output() {
        let s = settings("https://example.com".into(), 1);
        assert!(!format!("{s:?}").contains(&secret()));
    }
}
