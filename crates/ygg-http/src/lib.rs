//! One place that builds HTTP clients for the adapters (models, forges,
//! identity provider, connectors): TLS setup, timeouts, retries and error
//! mapping.

use serde::de::DeserializeOwned;
use std::sync::Once;
use std::time::Duration;
use ygg_core::{Error, Result};

pub use reqwest;

/// Pick the TLS crypto code once for the whole process (ring: pure build,
/// no C toolchain needed).
pub fn install_crypto() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // ring builds everywhere without a C toolchain. rustls marks it as
        // deprecated because it has no post-quantum key exchange; a move to
        // aws-lc-rs is on the roadmap (see docs/security.md).
        // An error only means that another part of the process chose first.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// A client with a total timeout for each request.
pub fn client(timeout: Duration) -> reqwest::Client {
    install_crypto();
    reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(10))
        .user_agent(concat!("yggdrasil/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("the HTTP client settings are valid")
}

/// Send a request and read a JSON answer. Tries again (up to 4 times, with
/// growing waits) when the server is busy or the network fails, because
/// model and forge APIs do that often and a retry usually works.
pub async fn send_json<T: DeserializeOwned>(
    what: &str,
    build: impl Fn() -> reqwest::RequestBuilder,
) -> Result<T> {
    let bytes = send(what, build).await?;
    serde_json::from_slice(&bytes).map_err(|e| {
        let head: String = String::from_utf8_lossy(&bytes).chars().take(300).collect();
        Error::external(format!(
            "{what}: the answer is not the expected JSON ({e}): {head}"
        ))
    })
}

/// Like [`send_json`], for answers that are not JSON or not needed.
pub async fn send(what: &str, build: impl Fn() -> reqwest::RequestBuilder) -> Result<Vec<u8>> {
    let mut wait = Duration::from_millis(500);
    let mut last = String::new();
    for attempt in 1..=4u32 {
        match build().send().await {
            Ok(response) => {
                let status = response.status();
                let retry_after = response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok());
                let body = response
                    .bytes()
                    .await
                    .map_err(|e| Error::external(format!("{what}: {e}")))?;
                if status.is_success() {
                    return Ok(body.to_vec());
                }
                let text: String = String::from_utf8_lossy(&body).chars().take(500).collect();
                last = format!("HTTP {status}: {text}");
                let busy = status.as_u16() == 429 || status.is_server_error();
                if !busy {
                    return Err(match status.as_u16() {
                        404 => Error::NotFound(format!("{what}: {last}")),
                        401 | 403 => Error::Denied(format!("{what}: {last}")),
                        409 | 422 => Error::Conflict(format!("{what}: {last}")),
                        400 => Error::Invalid(format!("{what}: {last}")),
                        _ => Error::external(format!("{what}: {last}")),
                    });
                }
                if let Some(seconds) = retry_after {
                    wait = wait.max(Duration::from_secs(seconds.min(30)));
                }
            }
            Err(e) => last = e.to_string(),
        }
        if attempt < 4 {
            tracing::debug!(what, attempt, error = %last, "request failed, trying again");
            tokio::time::sleep(wait).await;
            wait *= 2;
        }
    }
    Err(Error::external(format!("{what}: {last}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::routing::get;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn serve(app: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn retries_busy_servers_and_maps_errors() {
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        let app = axum::Router::new()
            .route(
                "/flaky",
                get(move || {
                    let h = h.clone();
                    async move {
                        if h.fetch_add(1, Ordering::SeqCst) < 2 {
                            (StatusCode::SERVICE_UNAVAILABLE, "busy".to_string())
                        } else {
                            (StatusCode::OK, r#"{"ok":true}"#.to_string())
                        }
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
}
