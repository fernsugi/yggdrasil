//! yggd with model servers: one mock that speaks the OpenAI-compatible API
//! (writer, reviewers, embedder) and the HTTP decide contract (decider and
//! confidential filter). The mocks answer over real HTTP on 127.0.0.1. They
//! prove the wiring, not the quality of a model.

use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use futures::FutureExt as _;
use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};
use sqlx::Connection;
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use ygg_core::ports::Embedder;
use yggd::{Config, Mode, Running, WhenEmpty};

const GOOD: u8 = 0;
const BROKEN: u8 = 1;
const SILENT: u8 = 2;

const WHAT: &str = "The payment API gives up after 10 seconds.";
const WHY: &str = "Slow calls blocked the queue during an outage.";

/// The mock model servers.
#[derive(Default)]
struct Mock {
    /// How the chat model behaves.
    chat: AtomicU8,
    /// The chat model and the embedder answer after a second.
    slow: AtomicBool,
    /// Requests by kind: the schema name of a chat call, `embeddings`, or `decide:<question id>`.
    seen: Mutex<BTreeMap<String, usize>>,
}

impl Mock {
    fn count(&self, kind: &str) {
        *self.seen.lock().unwrap().entry(kind.into()).or_default() += 1;
    }
    fn hits(&self, kind: &str) -> usize {
        self.seen.lock().unwrap().get(kind).copied().unwrap_or(0)
    }
    /// Wait until a request of this kind came in.
    async fn asked(&self, kind: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while self.hits(kind) == 0 {
            assert!(Instant::now() < deadline, "nobody asked for {kind}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    async fn think(&self) {
        if self.slow.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

fn key() -> String {
    // Built at run time, so that it does not look like a stored secret.
    ["model", "server", "key"].join("-")
}

fn signed_in(headers: &HeaderMap) {
    let expected = format!("Bearer {}", key());
    assert_eq!(headers["authorization"].to_str().unwrap(), expected);
}

async fn chat(
    State(mock): State<Arc<Mock>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Json<Value> {
    signed_in(&headers);
    let task = body["response_format"]["json_schema"]["name"]
        .as_str()
        .unwrap()
        .to_string();
    mock.count(&task);
    let answer = match task.as_str() {
        "extract" => json!({ "drafts": [{
            "kind": "decision", "title": "Payment API timeout", "what": WHAT, "why": WHY,
            "status": "decided", "decided": null, "context": null, "owner": null, "lang": "en"
        }] }),
        "compare" => json!({ "relation": "different", "rationale": "Two topics." }),
        "verify" | "verify_link" => json!({ "ok": true, "issues": [] }),
        "review_change" => json!({
            "change": "It moves a card.", "contradiction": false, "misplaced": false,
            "other_topic": false, "weaker_safeguard": false, "why": ""
        }),
        "summarize" => json!({ "title": "Payments", "summary": "Payment decisions." }),
        other => panic!("no such task: {other}"),
    };
    mock.think().await;
    let text = match mock.chat.load(Ordering::SeqCst) {
        SILENT => std::future::pending().await,
        BROKEN => "{ \"drafts\": [ this is not JSON".to_string(),
        _ => answer.to_string(),
    };
    Json(json!({
        "choices": [{ "message": { "role": "assistant", "content": text }, "finish_reason": "stop" }],
        "usage": { "prompt_tokens": 7, "completion_tokens": 3 }
    }))
}

/// Vectors from word hashing, so that texts with common words are near.
async fn embeddings(State(mock): State<Arc<Mock>>, Json(body): Json<Value>) -> Json<Value> {
    mock.count("embeddings");
    mock.think().await;
    let texts: Vec<String> = serde_json::from_value(body["input"].clone()).unwrap();
    let mut vectors = ygg_models::HashEmbedder.embed(&texts).await.unwrap();
    if body["model"] == "longer-embedder" {
        vectors.iter_mut().for_each(|v| v.insert(0, 0.0));
    }
    let data: Vec<Value> = vectors
        .iter()
        .enumerate()
        .map(|(i, v)| json!({ "index": i, "embedding": v }))
        .collect();
    Json(json!({ "data": data, "usage": { "prompt_tokens": 5 } }))
}

/// Says "no" to every yes/no question, picks the engineering branch of the
/// tree, and the first step of the risk levels.
async fn decide(State(mock): State<Arc<Mock>>, Json(body): Json<Value>) -> Json<Value> {
    let mut answers = Vec::new();
    for q in body["questions"].as_array().unwrap() {
        mock.count(&format!("decide:{}", q["id"].as_str().unwrap()));
        let options: Vec<&str> = q["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o.as_str().unwrap())
            .collect();
        let pick = options
            .iter()
            .position(|o| *o == "no" || o.starts_with("Engineering"))
            .unwrap_or(0);
        let probs: Vec<f32> = (0..options.len())
            .map(|i| if i == pick { 1.0 } else { 0.0 })
            .collect();
        answers.push(json!({ "id": q["id"], "probs": probs }));
    }
    Json(json!({ "answers": answers, "usage": { "input_tokens": 2, "output_tokens": 1 } }))
}

/// Start the mock servers: the chat and embedding API, and the decide API.
async fn mock_servers() -> (Arc<Mock>, String, String) {
    let mock = Arc::new(Mock::default());
    let api = Router::new()
        .route("/v1/chat/completions", post(chat))
        .route("/v1/embeddings", post(embeddings))
        .with_state(mock.clone());
    let decider = Router::new()
        .route("/decide", post(decide))
        .with_state(mock.clone());
    let mut bases = Vec::new();
    for app in [api, decider] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        bases.push(format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    }
    let decider = bases.pop().unwrap();
    (mock, bases.pop().unwrap(), decider)
}

/// The config as an operator writes it, with real model kinds in every slot.
fn config(dir: &Path, api: &str, decider: &str) -> Config {
    let chat = |model: &str| {
        format!(
            "{{ kind: openai-compatible, base_url: '{api}/v1', model: {model}, api_key_env: MODEL_KEY, timeout_secs: 30 }}"
        )
    };
    let text = format!(
        "listen: 127.0.0.1:0
data_dir: data
auth: {{ dev_actor: emp-123 }}
models:
  decider: {{ kind: http-decide, url: '{decider}/decide', model: mock-decider }}
  confidential: {{ kind: http-decide, url: '{decider}/decide', model: mock-filter, self_hosted: true }}
  writer: {writer}
  embedder: {{ kind: openai-compatible, base_url: '{api}/v1', model: mock-embedder, dim: {dim}, duplicate_threshold: 0.45, relevance_floor: 0.05 }}
  reviewers:
    main: {{ vendor: a, writer: {main} }}
    judge: {{ vendor: b, writer: {judge} }}
    judge-2: {{ vendor: c, writer: {judge2} }}
  prices: {{ currency: EUR, per_million: {{ mock-writer: {{ input: 1000000, output: 2000000 }} }} }}
workers: {{ pipeline_seconds: 1, review_seconds: 1, upkeep_seconds: 0, redteam_seconds: 0, shutdown_seconds: 20 }}
",
        writer = chat("mock-writer"),
        main = chat("mock-main"),
        judge = chat("mock-judge"),
        judge2 = chat("mock-judge-2"),
        dim = ygg_models::HashEmbedder.dim(),
    );
    Config::parse(&text, dir).unwrap()
}

fn env(name: &str) -> Option<String> {
    (name == "MODEL_KEY").then(key)
}

async fn start(cfg: &Config) -> Running {
    let acme = WhenEmpty::Initialize {
        organization: "Acme".into(),
    };
    yggd::run::start(cfg, Mode::Serve, &env, &acme)
        .await
        .unwrap()
}

type Client = RunningService<RoleClient, ClientConfig>;

async fn connect(running: &Running) -> Client {
    let cfg = StreamableHttpClientTransportConfig::with_uri(running.mcp_url().to_string());
    ClientConfig::default()
        .serve(StreamableHttpClientTransport::from_config(cfg))
        .await
        .expect("the MCP handshake works")
}

async fn call(client: &Client, tool: &str, args: Value) -> Value {
    let params = CallToolRequestParams::new(tool.to_string())
        .with_arguments(args.as_object().cloned().unwrap());
    let result = client.call_tool(params).await.expect("the call works");
    assert_ne!(result.is_error, Some(true), "{tool}: {:?}", result.content);
    result.structured_content.unwrap()
}

/// The health report, asked again until `ready` says yes. (`find` has a read
/// limit per minute, so the tests do not poll with it.)
async fn health_when(client: &Client, what: &str, ready: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let health = call(client, "health", json!({})).await;
        if ready(&health) {
            return health;
        }
        assert!(Instant::now() < deadline, "{what}: {health}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Wait for a number of merged cards, then ask `find`.
async fn find_when(client: &Client, cards: u64, query: Value) -> Value {
    health_when(client, "the card did not come", |h| h["cards"] == cards).await;
    let answer = call(client, "find", query).await;
    assert!(found(&answer), "{answer}");
    answer
}

/// A raw event, as a connector sends it: the writer model has to read it.
fn meeting() -> Value {
    json!({ "event": {
        "source": "meetings", "type": "meeting", "id": "standup-1",
        "time": "2026-12-01T09:00:00Z", "team": "payments",
        "title": "Payments standup",
        "content": "We talked about the outage. Let us stop waiting so long for the payment API: ten seconds, then we give up."
    } })
}

fn query() -> Value {
    json!({ "query": "when does the payment API give up?" })
}

fn found(answer: &Value) -> bool {
    !answer["results"].as_array().unwrap().is_empty()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_servers_turn_events_into_cards() {
    let (mock, api, decider) = mock_servers().await;
    let dir = tempfile::tempdir().unwrap();
    let running = start(&config(dir.path(), &api, &decider)).await;
    let client = connect(&running).await;

    // A raw event: the card has the text of the writer model, not of the event.
    call(&client, "submit_event", meeting()).await;
    let answer = find_when(&client, 1, query()).await;
    let id = answer["results"][0]["id"].clone();
    let card = call(&client, "get_card", json!({ "id": id })).await;
    assert_eq!(card["what"], WHAT);
    assert_eq!(card["why"], WHY);
    assert_eq!(card["owner"], "payments");

    // A logged decision has its own text. The writer model does not rewrite it.
    let what = "Refund emails go out within one hour.";
    call(
        &client,
        "log_decision",
        json!({ "what": what, "title": "Refund emails", "team": "payments", "id": "log-1" }),
    )
    .await;
    let refund = json!({ "query": "when do refund emails go out?" });
    let answer = find_when(&client, 2, refund).await;
    let id = answer["results"][0]["id"].clone();
    let card = call(&client, "get_card", json!({ "id": id })).await;
    assert_eq!(card["what"], what);

    // Every slot was asked, each by its own way.
    for kind in ["extract", "verify", "embeddings", "decide:branch"] {
        assert!(mock.hits(kind) > 0, "{kind}: {:?}", mock.seen);
    }
    assert_eq!(mock.hits("extract"), 1, "only the raw event was extracted");
    let health = call(&client, "health", json!({})).await;
    assert_eq!(health["recent_errors"], json!([]), "{health}");
    for slot in [
        "decider:http-decide/mock-decider",
        "confidential:http-decide/mock-filter",
        "writer:openai-compatible/mock-writer",
        "embedder:openai-compatible/mock-embedder",
        "reviewer:main:openai-compatible/mock-main",
    ] {
        assert!(
            health["usage"][slot]["calls"].as_u64().unwrap() > 0,
            "{slot}: {health}"
        );
    }
    let calls = health["usage"]["writer:openai-compatible/mock-writer"]["calls"].clone();
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();

    // The next process knows what the last one used. A call of the mock is 7
    // tokens in and 3 out.
    let running = start(&config(dir.path(), &api, &decider)).await;
    let client = connect(&running).await;
    let health = call(&client, "health", json!({})).await;
    let counted = |v: &Value| v["calls"].as_u64().unwrap();
    assert!(
        health["usage"]
            .as_object()
            .unwrap()
            .values()
            .all(|u| counted(u) == 0)
    );
    let cost = call(&client, "cost", json!({})).await;
    let models = cost["models"].as_array().unwrap();
    let writer = models.iter().find(|m| m["slot"] == "writer").unwrap();
    assert_eq!(writer["calls"], calls, "{cost}");
    assert_eq!(writer["cost"], json!(counted(writer) as f64 * 13.0));
    assert_eq!(
        (&cost["total"], &cost["currency"]),
        (&writer["cost"], &json!("EUR"))
    );
    let note = cost["notes"][0].as_str().unwrap();
    assert!(note.contains("openai-compatible/mock-embedder"), "{note}");
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();
}

/// The store is a real PostgreSQL. Without `YGG_TEST_POSTGRES_URL` the test is
/// skipped, but not with `YGG_REQUIRE_INTEGRATION=1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_changes_the_embedding_model() {
    let Ok(url) = std::env::var("YGG_TEST_POSTGRES_URL") else {
        assert!(std::env::var("YGG_REQUIRE_INTEGRATION").is_err());
        return println!("skipped: YGG_TEST_POSTGRES_URL is not set");
    };
    let schema = format!("ygg_models_{}", uuid::Uuid::new_v4().simple());
    let test = change_the_model(url.clone(), schema.clone());
    let result = AssertUnwindSafe(test).catch_unwind().await;
    let mut sql = sqlx::PgConnection::connect(&url).await.unwrap();
    let drop = format!("drop schema if exists \"{schema}\" cascade");
    let dropped = sqlx::raw_sql(sqlx::AssertSqlSafe(drop)).execute(&mut sql);
    dropped.await.unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

async fn change_the_model(url: String, schema: String) {
    let (_mock, api, decider) = mock_servers().await;
    let dir = tempfile::tempdir().unwrap();
    let env = |name: &str| match name {
        "YGG_POSTGRES_URL" => Some(url.clone()),
        name => env(name),
    };
    let mut old = config(dir.path(), &api, &decider);
    let store = format!("store: {{ kind: postgres, url_env: YGG_POSTGRES_URL, schema: {schema} }}");
    old.store = Config::parse(&store, dir.path()).unwrap().store;
    let mut new = old.clone();
    let dim = ygg_models::HashEmbedder.dim() + 1;
    let longer = format!(
        "models: {{ embedder: {{ kind: openai-compatible, base_url: '{api}/v1', model: longer-embedder, dim: {dim}, duplicate_threshold: 0.45, relevance_floor: 0.05 }} }}"
    );
    new.models.embedder = Config::parse(&longer, dir.path()).unwrap().models.embedder;

    let acme = WhenEmpty::Initialize {
        organization: "Acme".into(),
    };
    let start = async |cfg: &Config| yggd::run::start(cfg, Mode::Serve, &env, &acme).await;
    let running = start(&old).await.unwrap();
    let client = connect(&running).await;
    call(&client, "submit_event", meeting()).await;
    find_when(&client, 1, query()).await;
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();

    let error = start(&new).await.err().unwrap().to_string();
    for words in ["mock-embedder", "longer-embedder", "yggd job reembed"] {
        assert!(error.contains(words), "{error}");
    }
    // Without the note of the first model, the length still tells.
    let mut sql = sqlx::PgConnection::connect(&url).await.unwrap();
    let forget = format!("delete from \"{schema}\".ygg_kv where key = 'embedder'");
    let forgotten = sqlx::raw_sql(sqlx::AssertSqlSafe(forget)).execute(&mut sql);
    assert_eq!(forgotten.await.unwrap().rows_affected(), 1);
    let error = start(&new).await.err().unwrap().to_string();
    assert!(error.contains("yggd job reembed"), "{error}");
    let report = yggd::run::job(&new, yggd::run::Job::Reembed, &env).await;
    let report = report.unwrap();
    assert_eq!((&report["made"], &report["left"]), (&json!(1), &json!(0)));

    let running = start(&new).await.unwrap();
    let client = connect(&running).await;
    find_when(&client, 1, query()).await;
    // Another meeting with the same decision gives no second card.
    let mut again = meeting();
    again["event"]["id"] = json!("standup-2");
    call(&client, "submit_event", again).await;
    let merged = |h: &Value| h["stats"]["merged"] == 2;
    let health = health_when(&client, "the event did not come", merged).await;
    assert_eq!(health["cards"], 1);
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broken_model_answer_loses_no_event() {
    let (mock, api, decider) = mock_servers().await;
    mock.chat.store(BROKEN, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), &api, &decider);
    let running = start(&cfg).await;
    let client = connect(&running).await;
    call(&client, "submit_event", meeting()).await;

    // The error is in the health report, and the event still waits.
    let health = health_when(&client, "no error in health", |h| {
        !h["recent_errors"].as_array().unwrap().is_empty()
    })
    .await;
    let error = &health["recent_errors"][0];
    assert_eq!(error["action"], "error.pipeline.event", "{health}");
    assert_eq!(error["target"], "meetings:standup-1", "{health}");
    assert_eq!(health["queue_depth"], 1, "{health}");
    assert!(!found(&call(&client, "find", query()).await));
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();

    // The model works again, and yggd starts again: the event becomes a card.
    mock.chat.store(GOOD, Ordering::SeqCst);
    let running = start(&cfg).await;
    let client = connect(&running).await;
    let answer = find_when(&client, 1, query()).await;
    assert_eq!(answer["results"][0]["title"], "Payment API timeout");
    let health = call(&client, "health", json!({})).await;
    assert_eq!(health["queue_depth"], 0, "{health}");
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_shutdown_limit_ends_a_pass_that_hangs() {
    let (mock, api, decider) = mock_servers().await;
    mock.chat.store(SILENT, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), &api, &decider);
    cfg.workers.shutdown_seconds = 1;
    let running = start(&cfg).await;
    let client = connect(&running).await;
    call(&client, "submit_event", meeting()).await;
    mock.asked("extract").await;
    client.cancel().await.unwrap();

    // The model never answers. The pass gets three quarters of the second. The
    // rest is for giving up, saving and closing.
    let started = Instant::now();
    running.shutdown().await.unwrap();
    let took = started.elapsed();
    assert!(took >= Duration::from_millis(700), "{took:?}: it waits");
    assert!(took < Duration::from_secs(5), "{took:?}: it gives up");
    assert!(cfg.data_dir.join("store.json").is_file(), "it saves");

    // The event was not finished, so it comes back.
    mock.chat.store(GOOD, Ordering::SeqCst);
    let running = start(&cfg).await;
    let client = connect(&running).await;
    find_when(&client, 1, query()).await;
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_lets_the_running_calls_finish() {
    let (mock, api, decider) = mock_servers().await;
    mock.slow.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), &api, &decider);
    // Only the job that a person starts reads the queue.
    cfg.workers.enabled = false;
    // A question of a person, and a job of an admin.
    for (tool, args, model) in [
        ("find", query(), "embeddings"),
        ("run_job", json!({ "job": "pipeline" }), "extract"),
    ] {
        let running = start(&cfg).await;
        let address = running.addr;
        let client = connect(&running).await;
        if tool == "run_job" {
            call(&client, "submit_event", meeting()).await;
        }
        let answer = tokio::spawn(async move { call(&client, tool, args).await });
        mock.asked(model).await;
        assert!(!answer.is_finished(), "{tool}: the model still thinks");
        let stopped = tokio::spawn(running.shutdown());
        // The listener is closed long before the answer.
        while tokio::net::TcpStream::connect(address).await.is_ok() {
            assert!(!answer.is_finished(), "{tool}: a new caller gets in");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let answer = answer.await.expect("the call gets its answer");
        if tool == "run_job" {
            assert_eq!(answer["events"], 1, "{answer}");
        }
        stopped.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn a_hosted_model_in_the_confidential_slot_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path(), "http://127.0.0.1:9", "http://127.0.0.1:9");
    let hosted = "models: { confidential: { kind: anthropic, api_key_env: MODEL_KEY } }";
    cfg.models.confidential = Config::parse(hosted, dir.path())
        .unwrap()
        .models
        .confidential;
    let acme = WhenEmpty::Initialize {
        organization: "Acme".into(),
    };
    let err = yggd::run::start(&cfg, Mode::Serve, &env, &acme)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("models.confidential"), "{err}");
    let err = yggd::run::check(&cfg, &env).unwrap_err().to_string();
    assert!(err.contains("models.confidential"), "{err}");
    assert!(!cfg.data_dir.exists(), "nothing was started");
}
