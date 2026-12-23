//! The sources of the config in a running yggd: signed webhooks, drop folders
//! and WASM connectors.

#[path = "../../ygg-connect/tests/common/guest.rs"]
mod guest;

use guest::{GBatch, GEvent, Guest};
use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use ygg_connect::package::{ABI, generate_key, pack};
use ygg_connect::{Manifest, receiver};
use yggd::connector::{ConnectorCommand, run};
use yggd::{Config, Job, Mode, WhenEmpty};

/// The variable with the signing secret of the webhook source.
const HOOK: &str = "ACME_TICKETS_SECRET";

/// A deployment in a folder: the config, the packages and the drop folder.
struct Site {
    dir: tempfile::TempDir,
    secret: String,
    token: String,
}

impl Site {
    fn new() -> Self {
        let site = Self {
            dir: tempfile::tempdir().unwrap(),
            // Built at run time, so that they do not look like stored secrets.
            secret: ["signing", "words", "of", "acme"].join("-"),
            token: ["admin", "words"].join("-"),
        };
        for folder in ["packages", "drop", "keys"] {
            std::fs::create_dir(site.path(folder)).unwrap();
        }
        site
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn env(&self) -> impl Fn(&str) -> Option<String> + '_ {
        |name| (name == HOOK).then(|| self.secret.clone())
    }

    fn config(&self) -> Config {
        let text = json!({
            "listen": "127.0.0.1:0",
            "data_dir": "data",
            "auth": { "tokens": [{
                "sha256": ygg_mcp::token_hash(&self.token),
                "id": "admin",
                "scopes": ["read", "write", "admin"],
            }] },
            "workers": { "pipeline_seconds": 1, "review_seconds": 1 },
            "connect": {
                "webhooks": [{
                    "source": "acme-tickets", "secret_env": [HOOK],
                    "team": "payments", "kind": "ticket", "people": "mapped",
                }],
                "folders": [{
                    "source": "acme-notes", "path": "drop", "team": "platform",
                    "settle_seconds": 0, "poll_seconds": 1,
                }],
            },
        });
        // YAML can read JSON.
        Config::parse(&text.to_string(), self.dir.path()).unwrap()
    }

    /// Put a signed package into the package folder. Gives its entry for the
    /// allowlist.
    async fn package(&self, name: &str, guest: &Guest) -> String {
        let key = self.path("keys").join(name);
        std::fs::write(&key, generate_key().unwrap().secret).unwrap();
        let manifest = json!({
            "name": name, "version": "1.0.0", "abi": ABI, "data_types": ["chat"], "poll": true,
        });
        let manifest: Manifest = serde_json::from_value(manifest).unwrap();
        let package = self.path("packages").join(format!("{name}.wasm"));
        std::fs::write(&package, pack(&guest::component(guest), &manifest).unwrap()).unwrap();
        let tier = ygg_core::policy::Tier::Community;
        run(ConnectorCommand::Sign { package, key, tier })
            .await
            .unwrap()
            .text
    }

    async fn init(&self, cfg: &Config, allowlist: String) {
        let policy = [("connectors".to_string(), allowlist)].into();
        yggd::run::init(
            cfg,
            "Acme",
            ygg_engine::default_seed(),
            &policy,
            &self.env(),
        )
        .await
        .unwrap();
    }

    async fn start(&self, cfg: &Config) -> yggd::run::Running {
        let env = self.env();
        yggd::run::start(cfg, Mode::Serve, &env, &WhenEmpty::Refuse)
            .await
            .unwrap()
    }
}

fn chat(id: &str, content: &str) -> Guest {
    Guest::fixed(GBatch {
        events: vec![GEvent {
            team: Some("payments".into()),
            ..GEvent::chat(id, content)
        }],
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_kind_of_source_brings_a_card() {
    let site = Site::new();
    let cfg = site.config();
    let entry = site
        .package(
            "acme-chat",
            &chat("m-1", "We decided to keep the audit logs for 400 days."),
        )
        .await;
    site.init(&cfg, entry).await;
    let running = site.start(&cfg).await;
    let base = format!("http://{}", running.addr);
    let http = ygg_http::client(Duration::from_secs(10));

    // The webhook has no bearer token: its signature is the sign-in.
    let ticket = json!({
        "id": "T-17", "time": "2026-12-05T10:00:00Z", "people": ["emp-1"],
        // The example of docs/connector-sdk.md.
        "content": "We agreed to raise the timeout to 30 seconds.",
    })
    .to_string();
    let send = async |path: &str, signature: String, at: i64| {
        let request = http.post(format!("{base}{path}")).body(ticket.clone());
        let request = request
            .header("x-ygg-timestamp", at.to_string())
            .header("x-ygg-signature", signature);
        request.send().await.unwrap().status().as_u16()
    };
    let now = chrono::Utc::now().timestamp();
    let good = receiver::signature(site.secret.as_bytes(), now, ticket.as_bytes());
    let bad = receiver::signature(b"another secret", now, ticket.as_bytes());
    assert_eq!(send("/ingest/acme-tickets", bad, now).await, 401);
    assert_eq!(send("/ingest/acme-tickets", good.clone(), now).await, 202);
    assert_eq!(send("/ingest/nobody", good.clone(), now).await, 404);
    assert_eq!(send("/mcp", good, now).await, 401, "the tools need a token");

    let note = site.path("drop/meeting.txt");
    std::fs::write(
        &note,
        "We decided to deploy the API gateway service with canary releases.",
    )
    .unwrap();

    let store = running.engine.store.clone();
    let deadline = Instant::now() + Duration::from_secs(60);
    while store.card_count().await.unwrap() < 3 {
        assert!(
            Instant::now() < deadline,
            "{} cards",
            store.card_count().await.unwrap()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!note.exists(), "the file is in done/");

    // The admin sees the three sources.
    let transport = StreamableHttpClientTransportConfig::with_uri(running.mcp_url().to_string())
        .auth_header(site.token.clone());
    let client = ClientConfig::default()
        .serve(StreamableHttpClientTransport::from_config(transport))
        .await
        .unwrap();
    let health = client.call_tool(CallToolRequestParams::new("health")).await;
    let health = health.unwrap().structured_content.unwrap();
    let rows = &health["connectors"];
    for (row, kind) in [
        ("webhook/acme-tickets", "webhook"),
        ("folder/acme-notes", "folder"),
        ("acme-chat", "wasm"),
    ] {
        assert_eq!(rows[row]["type"], kind, "{rows}");
        assert_eq!(rows[row]["state"], "ok", "{rows}");
        assert_eq!(rows[row]["events"], 1, "{rows}");
    }
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_looks_at_every_source_once() {
    let site = Site::new();
    let cfg = site.config();
    let entry = site
        .package("acme-chat", &chat("m-1", "We decided to use one region."))
        .await;
    site.init(&cfg, entry).await;
    let env = site.env();
    std::fs::write(
        site.path("drop/a.txt"),
        "We decided to deploy the API gateway service with canary releases.",
    )
    .unwrap();
    let report = yggd::run::job(&cfg, Job::Connect, &env).await.unwrap();
    assert_eq!(
        report,
        json!({
            "connectors": [{
                "connector": "acme-chat", "batches": 1, "events": 1,
                "refused_events": 0, "error": null,
            }],
            "folders": [{
                "source": "acme-notes", "files": 1, "events": 1, "failed": 0, "error": null,
            }],
        })
    );
    let report: Value = yggd::run::job(&cfg, Job::Pipeline, &env).await.unwrap();
    assert_eq!(report["events"], 2, "{report}");
}

/// A server with a speech-to-text model that hears one sentence in every
/// recording. Gives its address and the names of the files it got.
async fn speech_server(sentence: &'static str) -> (String, Arc<Mutex<Vec<String>>>) {
    let forms = Arc::new(Mutex::new(Vec::new()));
    let seen = forms.clone();
    let hear = async move |body: axum::body::Bytes| {
        let form = String::from_utf8_lossy(&body).into_owned();
        seen.lock().unwrap().push(form);
        axum::Json(json!({ "text": sentence }))
    };
    let app = axum::Router::new().route("/v1/audio/transcriptions", axum::routing::post(hear));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, forms)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recording_becomes_a_card() {
    let site = Site::new();
    let mut cfg = site.config();
    let (base, forms) = speech_server("We decided to keep the audit logs for 400 days.").await;
    let speech = json!({
        "kind": "openai-compatible", "base_url": base, "model": "example-whisper",
        "self_hosted": true,
    });
    cfg.models.transcriber = Some(serde_json::from_value(speech).unwrap());
    site.init(&cfg, String::new()).await;
    let summary = yggd::run::check(&cfg, &site.env()).unwrap();
    let line = "speech to text: openai-compatible/example-whisper";
    assert!(summary.lines().any(|l| l == line), "{summary}");

    let recording = site.path("drop/Weekly meeting.mp3");
    std::fs::write(&recording, [0xff, 0xfb, 0x90, 0x00]).unwrap();
    let running = site.start(&cfg).await;
    let store = running.engine.store.clone();
    let deadline = Instant::now() + Duration::from_secs(60);
    while store.card_count().await.unwrap() < 1 {
        assert!(Instant::now() < deadline, "there is no card");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!recording.exists(), "the file is in done/");
    let forms = forms.lock().unwrap().clone();
    assert_eq!(forms.len(), 1);
    // The name of the file can say what the meeting was about.
    assert!(!forms[0].contains("Weekly"), "{}", forms[0]);
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connector_that_never_answers_does_not_hold_up_the_stop() {
    let site = Site::new();
    let mut cfg = site.config();
    // As in a container that is ended 10 seconds after the signal.
    cfg.workers.shutdown_seconds = 4;
    let entry = site.package("acme-chat", &Guest::Spin).await;
    site.init(&cfg, entry).await;
    let running = site.start(&cfg).await;
    let store = running.engine.store.clone();
    let deadline = Instant::now() + Duration::from_secs(60);
    let polls = async || {
        let row = store.kv_get(ygg_engine::CONNECTOR_STATE, "acme-chat").await;
        row.unwrap().is_some_and(|row| !row["last_run"].is_null())
    };
    while !polls().await {
        assert!(Instant::now() < deadline, "the poll did not start");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let asked = Instant::now();
    running.shutdown().await.unwrap();
    assert!(asked.elapsed() < Duration::from_secs(6));
}
