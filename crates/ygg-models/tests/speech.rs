//! The speech-to-text client against a server on 127.0.0.1 that reads the
//! form with an independent parser. No test calls a real model.

use axum::extract::{DefaultBodyLimit, Multipart, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use ygg_core::Error;
use ygg_core::ports::{Recording, Transcriber};
use ygg_models::config::{TranscriberConfig, build_transcriber, check_transcriber};

/// One call: the fields of the form, the file and its description.
#[derive(Clone, Debug, Default)]
struct Call {
    fields: BTreeMap<String, String>,
    file: Vec<u8>,
    file_name: String,
    media_type: String,
    key: Option<String>,
}

type Answer = Arc<dyn Fn(usize) -> (u16, Value) + Send + Sync>;

#[derive(Clone)]
struct Server {
    calls: Arc<Mutex<Vec<Call>>>,
    answer: Answer,
}

async fn handle(
    State(s): State<Server>,
    headers: HeaderMap,
    mut form: Multipart,
) -> impl IntoResponse {
    let mut call = Call {
        key: headers
            .get("authorization")
            .map(|v| v.to_str().unwrap().to_string()),
        ..Default::default()
    };
    while let Some(field) = form.next_field().await.unwrap() {
        let name = field.name().unwrap().to_string();
        if name == "file" {
            call.file_name = field.file_name().unwrap().to_string();
            call.media_type = field.content_type().unwrap().to_string();
            call.file = field.bytes().await.unwrap().to_vec();
        } else {
            let old = call.fields.insert(name, field.text().await.unwrap());
            assert_eq!(old, None, "a field is there twice");
        }
    }
    let n = {
        let mut calls = s.calls.lock().unwrap();
        calls.push(call);
        calls.len() - 1
    };
    let (status, answer) = (s.answer)(n);
    (StatusCode::from_u16(status).unwrap(), answer.to_string())
}

async fn server(
    answer: impl Fn(usize) -> (u16, Value) + Send + Sync + 'static,
) -> (String, Server) {
    let s = Server {
        calls: Arc::default(),
        answer: Arc::new(answer),
    };
    let app = axum::Router::new()
        .route("/v1/audio/transcriptions", post(handle))
        .layer(DefaultBodyLimit::disable())
        .with_state(s.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/v1"), s)
}

fn config(url: &str, more: &str) -> TranscriberConfig {
    serde_yaml_ng::from_str(&format!(
        "{{ kind: openai-compatible, base_url: '{url}', model: example-whisper, self_hosted: true{more} }}"
    ))
    .unwrap()
}

fn build(url: &str, more: &str) -> Arc<dyn Transcriber> {
    let key = |name: &str| (name == "SPEECH_KEY").then(|| ["test", "key", "0123"].join("-"));
    build_transcriber(&config(url, more), &key).unwrap()
}

/// All byte values, line breaks and lines that look like the end of a part.
fn recording(format: &str) -> Recording {
    let mut bytes: Vec<u8> = (0..=255).cycle().take(300_000).collect();
    bytes.extend_from_slice(b"\r\n--ygg-0123\r\n--\r\n\r\n");
    Recording {
        format: format.into(),
        bytes,
    }
}

#[tokio::test]
async fn the_server_gets_the_whole_recording() {
    let (url, s) = server(|_| (200, json!({ "text": " We raise the timeout.\n" }))).await;
    let t = build(
        &format!("{url}/"),
        ", language: de, prompt: 'Zahlungsdienst, Größe', api_key_env: SPEECH_KEY",
    );
    assert_eq!(t.id(), "openai-compatible/example-whisper");
    let said = t.transcribe(recording("mp3")).await.unwrap();
    assert_eq!(said.text, "We raise the timeout.");
    assert_eq!(said.lang.as_deref(), Some("de"));

    let call = s.calls.lock().unwrap()[0].clone();
    assert_eq!(call.file, recording("mp3").bytes);
    assert_eq!(call.file_name, "recording.mp3");
    assert_eq!(call.media_type, "audio/mpeg");
    assert_eq!(call.key.unwrap(), "Bearer test-key-0123");
    let fields: Vec<(&str, &str)> = call
        .fields
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(
        fields,
        [
            ("language", "de"),
            ("model", "example-whisper"),
            ("prompt", "Zahlungsdienst, Größe"),
            ("response_format", "json"),
        ]
    );

    // Without settings the model finds out the language.
    let (url, s) = server(|_| (200, json!({ "text": "x", "language": "ja" }))).await;
    let said = build(&url, "").transcribe(recording("webm")).await.unwrap();
    assert_eq!(said.lang.as_deref(), Some("ja"));
    let call = s.calls.lock().unwrap()[0].clone();
    assert_eq!((call.key, call.fields.len()), (None, 2));
}

#[tokio::test]
async fn errors_say_whether_a_new_try_can_help() {
    let (url, s) = server(|n| match n {
        0 => (503, json!({ "error": "busy" })),
        1 => (200, json!({ "text": "Second try." })),
        2 => (
            400,
            json!({ "error": { "message": "the file has no sound" } }),
        ),
        3 => (415, json!({ "error": "no such format" })),
        // Some servers say it like this.
        4 => (200, json!({ "error": "failed to read the audio data" })),
        5 => (401, json!({ "error": "no" })),
        6 => (200, json!({ "words": [] })),
        _ => (200, json!([])),
    })
    .await;
    let t = build(&url, "");
    // A busy server is asked again, with the same recording.
    let said = t.transcribe(recording("wav")).await.unwrap();
    assert_eq!(said.text, "Second try.");
    {
        let calls = s.calls.lock().unwrap();
        assert_eq!(calls[0].file, calls[1].file);
    }
    // The server works, but not with this file.
    for why in [
        "the file has no sound",
        "no such format",
        "failed to read the audio data",
    ] {
        let e = t.transcribe(recording("wav")).await.unwrap_err();
        assert!(matches!(&e, Error::Invalid(m) if m.contains(why)), "{e}");
    }
    // It works again when somebody corrects the key.
    let e = t.transcribe(recording("wav")).await.unwrap_err();
    assert!(e.is_retryable(), "{e}");
    for _ in 0..2 {
        let e = t.transcribe(recording("wav")).await.unwrap_err();
        assert!(
            matches!(&e, Error::External(m) if m.contains("no text")),
            "{e}"
        );
    }
    let calls = s.calls.lock().unwrap().len();
    let e = t.transcribe(recording("exe")).await.unwrap_err();
    assert!(matches!(e, Error::Invalid(_)), "{e}");
    assert_eq!(s.calls.lock().unwrap().len(), calls, "nothing was sent");
}

#[test]
fn the_model_must_be_inside_the_organization() {
    let ok = config("http://models.internal:8002/v1", "");
    check_transcriber(&ok).unwrap();
    for (yaml, why) in [
        (
            "{ kind: openai-compatible, base_url: 'http://models.internal/v1', model: m }",
            "set self_hosted: true",
        ),
        (
            "{ kind: openai-compatible, base_url: 'https://api.openai.com/v1', model: m, self_hosted: true }",
            "hosted API host api.openai.com",
        ),
        (
            "{ kind: openai-compatible, base_url: 'models.internal', model: m, self_hosted: true }",
            "is not a URL",
        ),
        (
            "{ kind: openai-compatible, base_url: 'http://models.internal/v1', model: ' ', self_hosted: true }",
            "model is empty",
        ),
        (
            "{ kind: openai-compatible, base_url: 'http://models.internal/v1', model: m, language: 'a\\r\\nb', self_hosted: true }",
            "language must be",
        ),
        (
            "{ kind: openai-compatible, base_url: 'http://models.internal/v1', model: m, timeout_secs: 0, self_hosted: true }",
            "timeout_secs",
        ),
    ] {
        let config: TranscriberConfig = serde_yaml_ng::from_str(yaml).unwrap();
        let e = build_transcriber(&config, &|_| None).err().unwrap();
        assert!(e.to_string().contains(why), "{yaml}: {e}");
    }
    assert!(serde_yaml_ng::from_str::<TranscriberConfig>("{ kind: baseline }").is_err());
}
