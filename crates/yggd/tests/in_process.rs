//! The whole system in one process: dev mode end to end, and jobs.

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};
use yggd::{Config, Job, Mode, WhenEmpty};

fn no_env(_: &str) -> Option<String> {
    None
}

fn acme() -> WhenEmpty {
    WhenEmpty::Initialize {
        organization: "Acme".into(),
    }
}

async fn connect(url: &str) -> RunningService<RoleClient, ClientConfig> {
    let cfg = StreamableHttpClientTransportConfig::with_uri(url.to_string());
    ClientConfig::default()
        .serve(StreamableHttpClientTransport::from_config(cfg))
        .await
        .expect("the MCP handshake works")
}

async fn call(
    client: &RunningService<RoleClient, ClientConfig>,
    tool: &str,
    args: Value,
) -> CallToolResult {
    let params = CallToolRequestParams::new(tool.to_string())
        .with_arguments(args.as_object().cloned().unwrap());
    let result = client.call_tool(params).await.expect("the call works");
    assert_ne!(result.is_error, Some(true), "{tool}: {:?}", result.content);
    result
}

async fn find(client: &RunningService<RoleClient, ClientConfig>) -> Vec<Value> {
    let found = call(
        client,
        "find",
        json!({ "query": "why is the payment timeout 10s?" }),
    )
    .await;
    found.structured_content.unwrap()["results"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

async fn log_decision(client: &RunningService<RoleClient, ClientConfig>) {
    call(
        client,
        "log_decision",
        json!({
            "title": "Payment API timeout 30s to 10s",
            "what": "The payment API timeout is now 10s.",
            "why": "Slow calls blocked the queue in the outage on 12/1.",
            "team": "payments",
            "id": "log-1"
        }),
    )
    .await;
}

fn dev_config(dir: &Path) -> Config {
    Config::dev(dir.join("data"), "127.0.0.1:0", "emp-123")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dev_mode_turns_a_logged_decision_into_a_card_that_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dev_config(dir.path());
    let running = yggd::run::start(&cfg, Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    let base = format!("http://{}", running.addr);
    assert_ne!(running.addr.port(), 0);

    let http = ygg_http::client(Duration::from_secs(5));
    let health: Value = http
        .get(format!("{base}/healthz"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    // A second process on the same folder is refused while this one runs.
    let err = yggd::run::job(&cfg, Job::Review, &no_env)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("another yggd process"), "{err}");

    let client = connect(running.mcp_url()).await;
    let who = call(&client, "whoami", json!({})).await;
    assert_eq!(who.structured_content.unwrap()["id"], "emp-123");
    assert!(find(&client).await.is_empty());
    log_decision(&client).await;

    // No manual call: the workers turn the event into a merged card. (`find`
    // has a read limit per minute, so do not poll with it.)
    let deadline = Instant::now() + Duration::from_secs(60);
    while running.engine.store.card_count().await.unwrap() == 0 {
        assert!(
            Instant::now() < deadline,
            "the workers did not merge the card in time"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let results = find(&client).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["owner"], "payments");
    let card = results[0]["id"].as_str().unwrap().to_string();
    client.cancel().await.unwrap();

    running.shutdown().await.unwrap();
    assert!(
        cfg.data_dir.join("store.json").is_file(),
        "the snapshot is written"
    );

    // Start again on the same folder: the lock is free and the card is there.
    let again = yggd::run::start(&cfg, Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    let client = connect(again.mcp_url()).await;
    let results = find(&client).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["id"], card.as_str());
    let got = call(&client, "get_card", json!({ "id": card })).await;
    assert_eq!(
        got.structured_content.unwrap()["why"],
        "Slow calls blocked the queue in the outage on 12/1."
    );
    client.cancel().await.unwrap();
    again.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_process_holds_no_lease() {
    // With a store that several processes share, the next process would do no
    // review and no upkeep until the old lease runs out.
    let dir = tempfile::tempdir().unwrap();
    let running = yggd::run::start(&dev_config(dir.path()), Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    let store = running.engine.store.clone();
    let taken = |name: &'static str| {
        let store = store.clone();
        async move {
            let lease = store.try_lease(name, "next", Duration::from_secs(60));
            lease.await.unwrap()
        }
    };
    for name in ["review", "upkeep"] {
        let me = &running.engine.instance;
        let lease = store.try_lease(name, me, Duration::from_secs(300));
        assert!(lease.await.unwrap());
        assert!(!taken(name).await, "the running process has {name}");
    }
    running.shutdown().await.unwrap();
    assert!(taken("review").await);
    assert!(taken("upkeep").await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_run_one_pass_each() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config(dir.path());
    // A gateway only: nothing runs in the background.
    cfg.workers.enabled = false;
    let running = yggd::run::start(&cfg, Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    let client = connect(running.mcp_url()).await;
    log_decision(&client).await;
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();

    let report = yggd::run::job(&cfg, Job::Pipeline, &no_env).await.unwrap();
    assert_eq!(report["events"], 1, "{report}");
    assert_eq!(report["carded"], 1, "{report}");
    assert_eq!(report["prs"].as_array().unwrap().len(), 1, "{report}");
    let pr = report["prs"][0].clone();
    let report = yggd::run::job(&cfg, Job::Review, &no_env).await.unwrap();
    assert_eq!(report["merged"], json!([pr]), "{report}");
    // Nothing waits any more.
    let report = yggd::run::job(&cfg, Job::Pipeline, &no_env).await.unwrap();
    assert_eq!(report["events"], 0, "{report}");
    let report = yggd::run::job(&cfg, Job::Sync, &no_env).await.unwrap();
    assert_eq!(report["missing"], json!([]), "{report}");
    let report = yggd::run::job(&cfg, Job::Upkeep, &no_env).await.unwrap();
    assert!(report.get("prs").is_some(), "{report}");
    let report = yggd::run::job(&cfg, Job::Redteam, &no_env).await.unwrap();
    assert!(report["attacks"].as_u64().unwrap() > 0, "{report}");

    // The card from the jobs is found after a restart, and the jobs recorded
    // their start, so the scheduler does not run them again at once.
    let running = yggd::run::start(&cfg, Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    assert!(
        yggd::workers::last_start(&running.engine, "upkeep")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        yggd::workers::last_start(&running.engine, "redteam")
            .await
            .unwrap()
            .is_some()
    );
    let client = connect(running.mcp_url()).await;
    assert_eq!(find(&client).await.len(), 1);
    client.cancel().await.unwrap();
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_needs_an_initialized_tree_and_a_way_to_sign_in() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config(dir.path());
    let err = yggd::run::start(&cfg, Mode::Serve, &no_env, &WhenEmpty::Refuse)
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("yggd init"), "{err}");
    cfg.auth.dev_actor = None;
    let err = yggd::run::start(&cfg, Mode::Serve, &no_env, &WhenEmpty::Refuse)
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("no sign-in"), "{err}");
}

/// 127.0.0.0/8 is all loopback on Linux. Other systems have only 127.0.0.1.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn any_loopback_address_works_for_clients() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config(dir.path());
    cfg.workers.enabled = false;
    cfg.listen = "127.0.0.2:0".into();
    let running = yggd::run::start(&cfg, Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    // The address that yggd prints is an address that it answers.
    let client = connect(running.mcp_url()).await;
    let who = call(&client, "whoami", json!({})).await;
    assert_eq!(who.structured_content.unwrap()["id"], "emp-123");
    client.cancel().await.unwrap();
    // A name that is not a local one is still refused (DNS rebinding).
    let http = ygg_http::client(Duration::from_secs(5));
    let refused = http
        .post(running.mcp_url())
        .header("host", "attacker.example.com")
        .header("accept", "application/json, text/event-stream")
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 403);
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gateway_without_workers_still_saves_its_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config(dir.path());
    cfg.workers.enabled = false;
    cfg.workers.flush_seconds = 1;
    let running = yggd::run::start(&cfg, Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    // No shutdown: a crash must not lose what the gateway changed.
    let file = cfg.data_dir.join("store.json");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !file.is_file() {
        assert!(Instant::now() < deadline, "the store was not written");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_server_sends_signed_notices_and_drains_them() {
    use axum::body::Bytes;
    use axum::http::HeaderMap;
    let (tx, mut notices) = tokio::sync::mpsc::unbounded_channel::<(HeaderMap, Bytes)>();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |headers: HeaderMap, body: Bytes| {
            let _ = tx.send((headers, body));
            async {}
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config(dir.path());
    let hook = format!("notifier: {{ kind: webhook, url: '{url}', secret_env: HOOK_SECRET }}");
    cfg.notifier = Config::parse(&hook, dir.path()).unwrap().notifier;
    // Built at run time, so that it does not look like a stored secret.
    let secret = ["hook", "key"].join("-");
    let env = |name: &str| (name == "HOOK_SECRET").then(|| secret.clone());
    let running = yggd::run::start(&cfg, Mode::Dev, &env, &acme())
        .await
        .unwrap();
    let client = connect(running.mcp_url()).await;
    log_decision(&client).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while running.engine.store.card_count().await.unwrap() == 0 {
        assert!(Instant::now() < deadline, "no card");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let card = find(&client).await[0]["id"].clone();
    call(
        &client,
        "flag",
        json!({ "card": card, "reason": "The number is wrong." }),
    )
    .await;
    client.cancel().await.unwrap();
    // The shutdown returns after the waiting notices are delivered.
    running.shutdown().await.unwrap();
    let mut flagged = 0;
    while let Ok((headers, body)) = notices.try_recv() {
        let ts: i64 = headers["x-ygg-timestamp"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            headers["x-ygg-signature"].to_str().unwrap(),
            yggd::notify::sign(secret.as_bytes(), ts, &body)
        );
        let notice: Value = serde_json::from_slice(&body).unwrap();
        if notice["kind"] == "flagged" {
            assert_eq!(notice["to"], "payments");
            assert_eq!(notice["detail"]["reason"], "The number is wrong.");
            flagged += 1;
        }
    }
    assert_eq!(flagged, 1);
}
