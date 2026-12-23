//! Keys and texts never reach the logs, even at trace level. This is the only
//! test of its program: `tracing` keeps state for the whole process, and
//! tests that run at the same time without a subscriber would disturb it.

use axum::extract::State;
use axum::http::{StatusCode, Uri};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use ygg_core::ports::Question;
use ygg_models::config::{DeciderConfig, build_decider};

/// Collects everything that is logged.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Two invalid answers that repeat the text, then an HTTP error, and again.
async fn reply(State(calls): State<Arc<AtomicUsize>>, uri: Uri) -> (StatusCode, String) {
    if calls.fetch_add(1, Ordering::SeqCst) % 3 == 2 {
        return (StatusCode::UNAUTHORIZED, "no".into());
    }
    let bad = json!({ "answers": "the payroll is late" });
    let body = match uri.path() {
        "/v1/messages" => {
            json!({ "content": [{ "type": "text", "text": bad.to_string() }], "stop_reason": "end_turn" })
        }
        "/v1/chat/completions" => {
            json!({ "choices": [{ "message": { "content": bad.to_string() }, "finish_reason": "stop" }] })
        }
        _ => bad,
    };
    (StatusCode::OK, body.to_string())
}

#[tokio::test]
async fn keys_and_texts_never_reach_the_logs() {
    let logs = Logs::default();
    let writer = logs.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let app = axum::Router::new()
        .fallback(reply)
        .with_state(Arc::<AtomicUsize>::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // Built from parts so no scanner mistakes it for a secret.
    let key = ["test", "key", "0123"].join("-");
    let env = |name: &str| (name == "EXAMPLE_KEY").then(|| key.clone());
    for config in [
        format!("kind: anthropic\nbase_url: {base}/v1\nmodel: m"),
        format!("kind: openai-compatible\nbase_url: {base}/v1\nmodel: m"),
        format!("kind: http-decide\nurl: {base}/decide"),
    ] {
        let config: DeciderConfig =
            serde_yaml_ng::from_str(&format!("{config}\napi_key_env: EXAMPLE_KEY")).unwrap();
        let d = build_decider(&config, &env).unwrap();
        let q = [Question::yes_no("pay", "Is it about pay?")];
        for want in ["twice", "401"] {
            let e = d.decide("the payroll is late", &q).await.unwrap_err();
            let e = e.to_string();
            assert!(e.contains(want), "{e}");
            assert!(!e.contains("payroll") && !e.contains(&key), "{e}");
        }
    }
    let logged = String::from_utf8_lossy(&logs.0.lock().unwrap()).to_string();
    // The test proves something only when our code and the libraries log.
    for want in ["invalid decide answer", "invalid model answer", "TRACE"] {
        assert!(logged.contains(want), "{want} is missing: {logged}");
    }
    assert!(!logged.contains(&key), "{logged}");
    assert!(!logged.contains("payroll"), "{logged}");
}
