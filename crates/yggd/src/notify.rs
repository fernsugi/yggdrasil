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
//! bounded queue in memory, and a background task delivers them, one after the
//! other. While the receiver is away, they wait. A notice that does not work
//! is put aside after a few rounds, so that the next ones can go. A notice is
//! lost when the receiver refuses it, when it does not work again and again
//! while the receiver takes others, when the queue is full, or when the process
//! ends while the receiver is away. The log names each lost notice, and
//! `health` says how many they are.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::json;
use sha2::Sha256;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use ygg_core::ports::{Clock, Notice, Notifier};
use ygg_core::{Error, Result};
use ygg_http::Failure;
use ygg_http::reqwest::{self, StatusCode};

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
    // The connection gets a part of the time: so its end is known as "no
    // connection", and not as "no answer in time".
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(10).min(timeout * 4 / 5))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("yggdrasil/", env!("CARGO_PKG_VERSION")));
    if url.scheme() == "http" {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|e| Error::internal(format!("webhook client: {e}")))
}

/// Why a notice did not get to the receiver. The texts do not show the URL, and
/// not what the receiver said: it can repeat the URL, and a part of that can be
/// a token.
#[derive(Debug, PartialEq)]
enum Failed {
    /// The receiver is away.
    NoConnection(String),
    /// The receiver is busy, has an error of its own, or does not answer.
    NotNow(String),
    /// The receiver does not take this notice.
    Refused(String),
}

/// Send one notice. Tries again for a moment when the receiver is busy or not
/// there.
async fn deliver(
    client: &reqwest::Client,
    settings: &WebhookSettings,
    url: &url::Url,
    clock: &dyn Clock,
    id: &str,
    notice: &Notice,
) -> std::result::Result<(), Failed> {
    let body = serde_json::to_vec(&json!({
        "id": id,
        "at": clock.now(),
        "kind": notice.kind,
        "to": notice.to,
        "title": notice.title,
        "detail": notice.detail,
    }))
    .map_err(|e| Failed::Refused(format!("cannot encode the notice: {e}")))?;
    let sent = ygg_http::request(|| {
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
    });
    match sent.await {
        Ok(_) => Ok(()),
        Err(Failure::NoConnection(why)) => Err(Failed::NoConnection(why)),
        Err(Failure::NoAnswer(why)) => Err(Failed::NotNow(why)),
        Err(Failure::Status(status, _)) => {
            let busy = [StatusCode::REQUEST_TIMEOUT, StatusCode::TOO_MANY_REQUESTS];
            let why = format!("the receiver answers HTTP {status}");
            match busy.contains(&status) || status.is_server_error() {
                true => Err(Failed::NotNow(why)),
                false => Err(Failed::Refused(why)),
            }
        }
        Err(Failure::Redirect(status, _)) => Err(Failed::Refused(format!(
            "the receiver answers HTTP {status}: it wants the notice at another address. Redirects are not followed: put the final address into notifier.url"
        ))),
    }
}

/// The wait before a notice is sent again. It doubles up to the longest one.
const FIRST_WAIT: Duration = match cfg!(test) {
    true => Duration::from_millis(100),
    false => Duration::from_secs(5),
};
const LONGEST_WAIT: Duration = match cfg!(test) {
    true => Duration::from_millis(200),
    false => Duration::from_secs(300),
};
/// The rounds of a notice that does not work before the next ones go.
const ROUNDS_FIRST: u32 = 3;
/// The rounds against a notice until it is lost, see [`Waiting::against`]. With
/// the waits between them, that is about half an hour at least.
const ROUNDS_AGAINST: u32 = 10;

/// What the notifier and its delivery task both see.
#[derive(Default)]
struct Shared {
    delivered: AtomicU64,
    lost: AtomicU64,
    /// Notices that did not work yet. They have left the queue.
    waiting: AtomicUsize,
    /// Since when the receiver takes no notices, and why.
    away: Mutex<Option<(DateTime<Utc>, String)>>,
    /// The process stops: do not wait long any more.
    stopping: CancellationToken,
    /// The time is over: what is left is lost.
    give_up: CancellationToken,
}

impl Shared {
    fn away(&self) -> std::sync::MutexGuard<'_, Option<(DateTime<Utc>, String)>> {
        self.away.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The notices in the queue and those that did not work yet.
    fn waiting(&self, queue: &mpsc::Sender<Notice>) -> usize {
        let queued = queue.max_capacity() - queue.capacity();
        queued + self.waiting.load(Ordering::SeqCst)
    }

    /// This notice will not arrive. The log line is what is left of it.
    fn lose(&self, notice: &Notice, why: &str) {
        self.lost.fetch_add(1, Ordering::SeqCst);
        tracing::error!(kind = %notice.kind, to = %notice.to, title = %notice.title, why, "a notice is lost");
    }
}

/// The task that delivers the notices.
struct Delivery {
    client: reqwest::Client,
    settings: WebhookSettings,
    url: url::Url,
    clock: Arc<dyn Clock>,
    shared: Arc<Shared>,
}

/// A notice on its way.
struct Waiting {
    notice: Notice,
    /// The same for each try, so that the receiver can see a repeat.
    id: String,
    /// The rounds that did not work. A round is one call of [`deliver`].
    rounds: u32,
    /// The rounds that did not work although the receiver took another notice
    /// since the round before. Only these say something about this notice: in
    /// all others, the trouble can be the receiver.
    against: u32,
    /// The receiver took another notice since the last round.
    others_work: bool,
    /// The time of the next round.
    due: Instant,
}

impl Delivery {
    async fn run(self, mut rx: mpsc::Receiver<Notice>) {
        let mut waiting = Vec::new();
        tokio::select! {
            biased;
            () = self.shared.give_up.cancelled() => {}
            () = self.send_all(&mut rx, &mut waiting) => return,
        }
        let why = "the process stops while the receiver is away";
        for one in &waiting {
            self.shared.lose(&one.notice, why);
        }
        while let Some(notice) = rx.recv().await {
            self.shared.lose(&notice, why);
        }
    }

    /// Send the notices until the channel is closed and none waits. A new one
    /// goes before those that did not work.
    async fn send_all(&self, rx: &mut mpsc::Receiver<Notice>, waiting: &mut Vec<Waiting>) {
        let stopping = &self.shared.stopping;
        let (mut open, mut hold, mut hurry) = (true, false, false);
        loop {
            let next = waiting.iter().enumerate().min_by_key(|(_, one)| one.due);
            let next = next.map(|(at, one)| (at, one.due));
            let (at, due) = next.unwrap_or_else(|| (0, Instant::now()));
            let at = tokio::select! {
                biased;
                () = stopping.cancelled(), if !hurry && next.is_some() => {
                    hurry = true;
                    waiting.iter_mut().for_each(|one| one.due = Instant::now());
                    continue;
                }
                notice = rx.recv(), if open && !hold => {
                    let Some(notice) = notice else {
                        open = false;
                        continue;
                    };
                    waiting.push(Waiting {
                        notice,
                        id: uuid::Uuid::now_v7().to_string(),
                        rounds: 0,
                        against: 0,
                        others_work: false,
                        due: Instant::now(),
                    });
                    waiting.len() - 1
                }
                () = tokio::time::sleep_until(due), if next.is_some() => at,
                else => return,
            };
            hold = self.round(waiting, at).await;
            self.shared.waiting.store(waiting.len(), Ordering::SeqCst);
        }
    }

    /// One round with one notice. It leaves `waiting` when it arrives or is
    /// lost. True when the new ones must wait for it.
    async fn round(&self, waiting: &mut Vec<Waiting>, at: usize) -> bool {
        let Waiting { id, notice, .. } = &waiting[at];
        let (clock, url) = (&*self.clock, &self.url);
        let sent = deliver(&self.client, &self.settings, url, clock, id, notice).await;
        let (connected, why) = match sent {
            Ok(()) => {
                waiting.remove(at);
                self.shared.delivered.fetch_add(1, Ordering::SeqCst);
                if self.shared.away().take().is_some() {
                    tracing::info!("the webhook takes notices again");
                }
                // The receiver works, so those that waited for it go at once.
                // One that has a trouble of its own keeps its time.
                for other in waiting {
                    if other.against == 0 && !other.others_work {
                        other.due = Instant::now();
                    }
                    other.others_work = true;
                }
                return false;
            }
            Err(Failed::Refused(why)) => {
                self.shared.away().take();
                self.shared.lose(&waiting.remove(at).notice, &why);
                return false;
            }
            Err(Failed::NoConnection(why)) => (false, why),
            Err(Failed::NotNow(why)) => (true, why),
        };
        let alone = waiting.len() == 1;
        let one = &mut waiting[at];
        one.rounds += 1;
        if std::mem::take(&mut one.others_work) && connected {
            one.against += 1;
            if one.against == ROUNDS_AGAINST {
                let why = format!("{why} each time, but it takes others");
                self.shared.lose(&waiting.remove(at).notice, &why);
                return false;
            }
        }
        let wait = match self.shared.stopping.is_cancelled() {
            true => FIRST_WAIT,
            false => (FIRST_WAIT * (1 << (one.rounds - 1).min(10))).min(LONGEST_WAIT),
        };
        one.due = Instant::now() + wait;
        tracing::warn!(
            kind = %one.notice.kind, delivery = %one.id, error = %why, wait_seconds = wait.as_secs(),
            "the webhook does not take a notice now; trying again"
        );
        let only_this_one = connected && one.against > 0;
        if !only_this_one {
            let mut away = self.shared.away();
            let since = away.take().map_or_else(|| self.clock.now(), |a| a.0);
            *away = Some((since, why));
        }
        !connected || (alone && !only_this_one && one.rounds < ROUNDS_FIRST)
    }
}

/// A notifier that POSTs signed JSON to a URL in the background.
pub struct WebhookNotifier {
    tx: Mutex<Option<mpsc::Sender<Notice>>>,
    task: Mutex<Option<JoinHandle<()>>>,
    shared: Arc<Shared>,
}

impl WebhookNotifier {
    /// Check the settings and start the delivery task. Needs a Tokio runtime.
    pub fn start(settings: WebhookSettings, clock: Arc<dyn Clock>) -> Result<Arc<Self>> {
        let url = check_url(&settings.url)?;
        if settings.secret.is_empty() {
            return Err(Error::invalid("the webhook secret is empty"));
        }
        let (tx, rx) = mpsc::channel::<Notice>(settings.queue_size.max(1));
        let shared = Arc::new(Shared::default());
        let delivery = Delivery {
            client: http_client(&url, settings.timeout)?,
            settings,
            url,
            clock,
            shared: shared.clone(),
        };
        Ok(Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            task: Mutex::new(Some(tokio::spawn(delivery.run(rx)))),
            shared,
        }))
    }

    /// Notices that will not arrive: the receiver did not take them, the queue
    /// was full, or the process stopped before.
    pub fn lost(&self) -> u64 {
        self.shared.lost.load(Ordering::SeqCst)
    }

    /// Notices that the receiver accepted.
    pub fn delivered(&self) -> u64 {
        self.shared.delivered.load(Ordering::SeqCst)
    }

    /// Stop taking notices and deliver the waiting ones, until `deadline`.
    /// Returns false when the deadline ended the wait: then the others are
    /// lost.
    pub async fn drain(&self, deadline: Duration) -> bool {
        drop(self.tx.lock().unwrap_or_else(|p| p.into_inner()).take());
        let task = self.task.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(mut task) = task else {
            return true;
        };
        self.shared.stopping.cancel();
        if tokio::time::timeout(deadline, &mut task).await.is_ok() {
            return true;
        }
        // The task writes the names of the lost notices into the log.
        self.shared.give_up.cancel();
        if let Err(e) = task.await {
            tracing::warn!(error = %e, "the webhook task failed");
        }
        false
    }
}

#[async_trait]
impl Notifier for WebhookNotifier {
    async fn notify(&self, notice: Notice) {
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let Some(tx) = guard.as_ref() else {
            return self.shared.lose(&notice, "the process stops");
        };
        let too_many = "too many notices wait (notifier.queue_size)";
        // One more than the size: that one is on its way.
        if self.shared.waiting(tx) > tx.max_capacity() {
            return self.shared.lose(&notice, too_many);
        }
        match tx.try_send(notice) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(n)) => self.shared.lose(&n, too_many),
            Err(mpsc::error::TrySendError::Closed(n)) => {
                self.shared.lose(&n, "the webhook task has ended");
            }
        }
    }

    fn problem(&self) -> Option<String> {
        let mut parts = Vec::new();
        let aside = self.shared.waiting.load(Ordering::SeqCst);
        if let Some((since, why)) = &*self.shared.away() {
            let tx = self.tx.lock().unwrap_or_else(|p| p.into_inner());
            let waiting = tx.as_ref().map_or(aside, |tx| self.shared.waiting(tx));
            let since = since.format("%Y-%m-%d %H:%M UTC");
            parts.push(format!(
                "the webhook takes no notices since {since} ({why}); {waiting} wait"
            ));
        } else if aside > 0 {
            parts.push(format!(
                "{aside} notices wait: the webhook does not take them, but it answers others; the log says why"
            ));
        }
        if let n @ 1.. = self.lost() {
            parts.push(format!(
                "{n} notices are lost since the start of this process; the log names them"
            ));
        }
        (!parts.is_empty()).then(|| parts.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::post;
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
        assert_eq!((hook.delivered(), hook.lost()), (1, 0));
        assert_eq!(hook.problem(), None);
        // After the drain, notices are lost, not sent.
        hook.notify(notice(2)).await;
        assert_eq!(hook.lost(), 1);
    }

    /// Answers with one status after the other, then always with the last one.
    async fn answers(all: Vec<StatusCode>, text: String) -> (String, Arc<Mutex<Vec<HeaderMap>>>) {
        let seen: Arc<Mutex<Vec<HeaderMap>>> = Arc::default();
        let log = seen.clone();
        let app = axum::Router::new().fallback(post(move |headers: HeaderMap| {
            let mut log = log.lock().unwrap();
            log.push(headers);
            let status = *all.get(log.len() - 1).or(all.last()).unwrap();
            let text = text.clone();
            async move { (status, [("location", text.clone())], text) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, seen)
    }

    /// Look until it is true.
    async fn until(what: &str, is: impl Fn() -> bool) {
        let started = Instant::now();
        while !is() {
            assert!(started.elapsed() < Duration::from_secs(30), "{what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn a_notice_waits_for_a_receiver_that_is_busy() {
        let mut all = vec![StatusCode::SERVICE_UNAVAILABLE; 5];
        all.push(StatusCode::TOO_MANY_REQUESTS);
        all.push(StatusCode::NO_CONTENT);
        let (url, seen) = answers(all, String::new()).await;
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        hook.notify(notice(1)).await;
        let mut second = notice(2);
        second.kind = "second".into();
        hook.notify(second).await;
        until("a problem", || hook.problem().is_some()).await;
        let problem = hook.problem().unwrap();
        assert!(problem.contains("HTTP 503"), "{problem}");
        assert!(problem.ends_with("2 wait"), "{problem}");
        until("both arrive", || hook.delivered() == 2).await;
        assert_eq!((hook.problem(), hook.lost()), (None, 0));
        let seen = seen.lock().unwrap();
        let all = |name: &str| -> Vec<String> {
            let of = |h: &HeaderMap| h[name].to_str().unwrap().to_string();
            seen.iter().map(of).collect()
        };
        let mut kinds = vec!["merged"; 7];
        kinds.push("second");
        assert_eq!(all("x-ygg-event"), kinds);
        // The receiver can see that it is the same notice.
        let ids = all("x-ygg-delivery");
        assert!(ids[..7].iter().all(|id| *id == ids[0]), "{ids:?}");
        assert_ne!(ids[7], ids[0]);
    }

    /// Hands each notice to `answer` by its kind, and keeps the kinds.
    async fn by_kind<F>(
        answer: impl Fn(String) -> F + Clone + Send + Sync + 'static,
    ) -> (String, Arc<Mutex<Vec<String>>>)
    where
        F: Future<Output = StatusCode> + Send + 'static,
    {
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let log = seen.clone();
        let app = axum::Router::new().fallback(post(move |headers: HeaderMap| {
            let kind = headers["x-ygg-event"].to_str().unwrap().to_string();
            log.lock().unwrap().push(kind.clone());
            answer(kind)
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, seen)
    }

    fn tries(seen: &Mutex<Vec<String>>, kind: &str) -> usize {
        let seen = seen.lock().unwrap();
        seen.iter().filter(|k| *k == kind).count()
    }

    fn of_kind(kind: &str) -> Notice {
        Notice {
            kind: kind.into(),
            ..notice(1)
        }
    }

    #[tokio::test]
    async fn a_notice_that_never_works_does_not_hold_up_the_others() {
        // 408 stands for all answers of a receiver in trouble: it is the one
        // that is not tried again within a round.
        let (url, seen) = by_kind(async |kind| match kind.as_str() {
            "bad" => StatusCode::REQUEST_TIMEOUT,
            _ => StatusCode::OK,
        })
        .await;
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        let start = Instant::now();
        hook.notify(of_kind("bad")).await;
        hook.notify(of_kind("good")).await;
        until("the next one arrives", || hook.delivered() == 1).await;
        let problem = hook.problem().unwrap();
        assert!(problem.starts_with("1 notices wait"), "{problem}");
        // It is lost when the receiver takes others again and again.
        let mut good = 1;
        while hook.lost() == 0 && start.elapsed() < Duration::from_secs(60) {
            hook.notify(of_kind("good")).await;
            good += 1;
            until("it arrives", || hook.delivered() == good).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let problem = hook.problem().unwrap();
        assert!(problem.starts_with("1 notices are lost"), "{problem}");
        // Many others do not make its waits shorter.
        let bad = tries(&seen, "bad");
        let most = 2 + start.elapsed().as_millis() / FIRST_WAIT.as_millis();
        assert!(bad as u128 <= most, "{bad} rounds, {most} fit");
        assert_eq!(bad, (ROUNDS_FIRST + ROUNDS_AGAINST) as usize);
        hook.notify(of_kind("good")).await;
        assert!(hook.drain(Duration::from_secs(10)).await);
        assert_eq!((hook.delivered(), hook.lost()), (good + 1, 1));
    }

    #[tokio::test]
    async fn a_second_outage_does_not_count_against_a_notice() {
        let (url, seen) = by_kind(async |kind| match kind.as_str() {
            "good" => StatusCode::OK,
            _ => StatusCode::REQUEST_TIMEOUT,
        })
        .await;
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        hook.notify(of_kind("first")).await;
        hook.notify(of_kind("good")).await;
        until("the good one arrives", || hook.delivered() == 1).await;
        // From now on the receiver takes nothing.
        let most = (ROUNDS_FIRST + ROUNDS_AGAINST + 2) as usize;
        until("many rounds", || tries(&seen, "first") >= most).await;
        assert_eq!(hook.lost(), 0);
        // Another one shows that the receiver is away again.
        assert!(!hook.problem().unwrap().contains("takes no notices"));
        hook.notify(of_kind("second")).await;
        until("it is away", || {
            let problem = hook.problem().unwrap();
            problem.contains("takes no notices") && problem.ends_with("2 wait")
        })
        .await;
        assert_eq!(hook.lost(), 0);
    }

    #[tokio::test]
    async fn a_notice_without_an_answer_does_not_hold_up_the_others() {
        let (url, _) = by_kind(async |kind| match kind.as_str() {
            "bad" => std::future::pending().await,
            _ => StatusCode::OK,
        })
        .await;
        let mut settings = settings(url, 8);
        settings.timeout = Duration::from_millis(500);
        let hook = WebhookNotifier::start(settings, Arc::new(SystemClock)).unwrap();
        hook.notify(of_kind("bad")).await;
        hook.notify(of_kind("good")).await;
        until("the next one arrives", || hook.delivered() == 1).await;
    }

    #[tokio::test]
    async fn a_long_outage_behind_a_proxy_loses_nothing() {
        let works = CancellationToken::new();
        let up = works.clone();
        let (url, seen) = by_kind(move |_| {
            let up = up.is_cancelled();
            async move {
                match up {
                    true => StatusCode::OK,
                    false => StatusCode::REQUEST_TIMEOUT,
                }
            }
        })
        .await;
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        let kinds = ["a", "b", "c"];
        for kind in kinds {
            hook.notify(of_kind(kind)).await;
        }
        // Each one fails more often than a notice may that is alone in trouble.
        let most = (ROUNDS_FIRST + ROUNDS_AGAINST + 1) as usize;
        until("all are tried", || {
            kinds.iter().all(|kind| tries(&seen, kind) >= most)
        })
        .await;
        assert_eq!((hook.delivered(), hook.lost()), (0, 0));
        let problem = hook.problem().unwrap();
        assert!(problem.contains("HTTP 408"), "{problem}");
        assert!(problem.ends_with("3 wait"), "{problem}");
        works.cancel();
        until("all arrive", || hook.delivered() == 3).await;
        assert_eq!((hook.problem(), hook.lost()), (None, 0));
    }

    #[tokio::test]
    async fn a_notice_that_is_put_aside_needs_a_place_in_the_queue() {
        let (url, _) = answers(vec![StatusCode::REQUEST_TIMEOUT], String::new()).await;
        let hook = WebhookNotifier::start(settings(url, 2), Arc::new(SystemClock)).unwrap();
        for n in 1..=3 {
            hook.notify(notice(n)).await;
            let wait = format!("; {n} wait");
            until("it waits", || {
                hook.problem().is_some_and(|p| p.ends_with(&wait))
            })
            .await;
        }
        until("none is in the queue", || {
            let tx = hook.tx.lock().unwrap();
            tx.as_ref().is_some_and(|tx| tx.capacity() == 2)
        })
        .await;
        assert_eq!(hook.lost(), 0);
        hook.notify(notice(4)).await;
        assert_eq!(hook.lost(), 1);
        // At a stop, these are lost too when the receiver stays away.
        assert!(!hook.drain(Duration::from_millis(300)).await);
        assert_eq!((hook.delivered(), hook.lost()), (0, 4));
    }

    #[tokio::test]
    async fn a_notice_waits_for_a_receiver_that_is_not_there() {
        // The socket holds the port. It does not listen yet.
        let place = tokio::net::TcpSocket::new_v4().unwrap();
        place.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let url = format!("http://{}/hook", place.local_addr().unwrap());
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        hook.notify(notice(1)).await;
        hook.notify(of_kind("second")).await;
        until("a problem", || hook.problem().is_some()).await;
        assert_eq!((hook.delivered(), hook.lost()), (0, 0));

        let (tx, mut seen) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().fallback(post(async move |headers: HeaderMap| {
            let _ = tx.send(headers["x-ygg-event"].clone());
        }));
        let listener = place.listen(16).unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        until("both arrive", || hook.delivered() == 2).await;
        assert_eq!(seen.try_recv().unwrap(), "merged");
        assert_eq!(seen.try_recv().unwrap(), "second");
        assert_eq!(hook.problem(), None);
    }

    #[tokio::test]
    async fn a_refused_notice_does_not_hold_up_the_next_one() {
        let all = vec![StatusCode::BAD_REQUEST, StatusCode::OK];
        let (url, _) = answers(all, String::new()).await;
        let hook = WebhookNotifier::start(settings(url, 8), Arc::new(SystemClock)).unwrap();
        hook.notify(notice(1)).await;
        hook.notify(notice(2)).await;
        assert!(hook.drain(Duration::from_secs(10)).await);
        assert_eq!((hook.delivered(), hook.lost()), (1, 1));
        let problem = hook.problem().unwrap();
        assert!(problem.starts_with("1 notices are lost"), "{problem}");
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
        assert_eq!((hook.delivered(), hook.lost()), (0, 1));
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
        // Two wait in the queue, at most one is in flight: the rest is lost.
        let lost = hook.lost();
        assert!((7..=8).contains(&lost), "lost {lost}");
        // The drain gives up at its deadline instead of hanging, and then the
        // others are lost too.
        let started = Instant::now();
        assert!(!hook.drain(Duration::from_millis(300)).await);
        assert!(started.elapsed() < Duration::from_secs(3));
        assert_eq!((hook.delivered(), hook.lost()), (0, 10));
    }

    #[tokio::test]
    async fn an_error_does_not_show_the_url() {
        let token = ["path", "token"].join("-");
        let dead = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}/{token}", l.local_addr().unwrap())
        };
        let send = async |url: String| {
            let settings = settings(url, 1);
            let url = check_url(&settings.url).unwrap();
            let client = http_client(&url, Duration::from_secs(1)).unwrap();
            let sent = deliver(&client, &settings, &url, &SystemClock, "id-1", &notice(1)).await;
            format!("{:?}", sent.unwrap_err())
        };
        let err = send(dead).await;
        assert!(err.starts_with("NoConnection"), "{err}");
        assert!(!err.contains(&token), "{err}");
        // Many servers repeat the path when they do not know it.
        for status in [StatusCode::NOT_FOUND, StatusCode::PERMANENT_REDIRECT] {
            let text = format!("https://elsewhere.example.com/{token}");
            let (url, _) = answers(vec![status], text).await;
            let err = send(format!("{url}/{token}")).await;
            assert!(err.starts_with("Refused"), "{err}");
            assert!(err.contains(status.as_str()), "{err}");
            assert!(!err.contains(&token), "{err}");
        }
    }

    #[test]
    fn the_secret_is_not_in_debug_output() {
        let s = settings("https://example.com".into(), 1);
        assert!(!format!("{s:?}").contains(&secret()));
    }
}
