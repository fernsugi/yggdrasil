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

    let client = connect(&running.mcp_url()).await;
    let who = call(&client, "whoami", json!({})).await;
    assert_eq!(who.structured_content.unwrap()["id"], "emp-123");
    assert!(find(&client).await.is_empty());
    log_decision(&client).await;

    // No manual call: the workers turn the event into a merged card.
    let deadline = Instant::now() + Duration::from_secs(60);
    let results = loop {
        let results = find(&client).await;
        if !results.is_empty() {
            break results;
        }
        assert!(
            Instant::now() < deadline,
            "the workers did not merge the card in time"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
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
    let client = connect(&again.mcp_url()).await;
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
async fn jobs_run_one_pass_each() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config(dir.path());
    // A gateway only: nothing runs in the background.
    cfg.workers.enabled = false;
    let running = yggd::run::start(&cfg, Mode::Dev, &no_env, &acme())
        .await
        .unwrap();
    let client = connect(&running.mcp_url()).await;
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
            .is_some()
    );
    assert!(
        yggd::workers::last_start(&running.engine, "redteam")
            .await
            .is_some()
    );
    let client = connect(&running.mcp_url()).await;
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
