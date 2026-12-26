//! The real `yggd` binary, started as a child process.

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use serde_json::{Value, json};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Child;

const BIN: &str = env!("CARGO_BIN_EXE_yggd");

fn run_with_stdin(args: &[&str], input: &str) -> Output {
    let mut child = Command::new(BIN)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn token_hash_prints_the_sha256_and_refuses_empty_input() {
    let raw = ["service", "token", "42"].join("-");
    let out = run_with_stdin(&["token-hash"], &format!("{raw}\n"));
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        String::from_utf8(out.stdout).unwrap().trim(),
        ygg_mcp::token_hash(&raw)
    );
    let out = run_with_stdin(&["token-hash"], "");
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("no token"));
}

#[test]
fn check_names_a_missing_secret_and_never_prints_a_value() {
    let example = concat!(env!("CARGO_MANIFEST_DIR"), "/config.example.yaml");
    let out = Command::new(BIN)
        .args(["check", "--config", example])
        .env_remove("YGG_WEBHOOK_SECRET")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("YGG_WEBHOOK_SECRET"));
    let value = ["not", "for", "print"].join("-");
    let out = Command::new(BIN)
        .args(["check", "--config", example])
        .env("YGG_WEBHOOK_SECRET", &value)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(all.contains("The config is valid."), "{all}");
    assert!(!all.contains(&value), "{all}");
}

#[test]
fn init_then_a_job_and_the_refusals() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.yaml");
    std::fs::write(
        &config,
        "listen: 0.0.0.0:7878\nallowed_hosts: [ygg.example.com]\nauth: { dev_actor: dev }\nlog: { format: json }\n",
    )
    .unwrap();
    let init = |org: &str| {
        Command::new(BIN)
            .args([
                "init",
                "--config",
                config.to_str().unwrap(),
                "--organization",
                org,
            ])
            .output()
            .unwrap()
    };
    let out = init("Acme");
    assert!(out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("Initialized the tree"));
    assert!(
        dir.path().join(".ygg/forge/tree.git").is_dir(),
        "data_dir is next to the config"
    );
    let out = init("Acme");
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("not empty"));

    // One job: only its report is on standard output.
    let job = |which: &str| {
        Command::new(BIN)
            .args(["job", which, "--config", config.to_str().unwrap()])
            .env_remove("RUST_LOG")
            .output()
            .unwrap()
    };
    let out = job("pipeline");
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["events"], 0, "{report}");
    // `log.format: json`: one JSON object per line on standard error.
    let logs = String::from_utf8(out.stderr).unwrap();
    assert!(!logs.is_empty());
    for line in logs.lines() {
        let v: Value = serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}"));
        assert!(v["level"].is_string(), "{line}");
    }
    // A job that cannot run gives exit code 1 and no report.
    let forge = dir.path().join(".ygg/forge");
    std::fs::rename(&forge, dir.path().join("moved")).unwrap();
    let out = job("sync");
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");
    // The store knows the tree of the repository that is gone.
    assert!(String::from_utf8_lossy(&out.stderr).contains("another tree"));
    let job = |more: &[&str]| {
        let out = Command::new(BIN)
            .args(["job", "sync", "--config", config.to_str().unwrap()])
            .args(more)
            .output()
            .unwrap();
        String::from_utf8(out.stderr).unwrap()
    };
    let err = job(&["--take-over"]);
    assert!(err.contains("yggd init"), "{err}");
    let out = Command::new(BIN)
        .args(["serve", "--config", config.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("dev_actor"),
        "{out:?}"
    );
}

/// Start `yggd dev` on a free port. The child is killed when the test ends early.
fn spawn_dev(data: &Path) -> Child {
    tokio::process::Command::new(BIN)
        .args(["dev", "--data-dir", data.to_str().unwrap()])
        .args(["--listen", "127.0.0.1:0"])
        .env_remove("RUST_LOG")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

/// Read lines until one holds `mark`. Gives the text after it.
async fn after<R: tokio::io::AsyncRead + Unpin>(
    lines: &mut tokio::io::Lines<BufReader<R>>,
    mark: &str,
) -> String {
    let read = async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some((_, rest)) = line.split_once(mark) {
                return rest.trim().to_string();
            }
        }
        panic!("the output ended without {mark:?}");
    };
    tokio::time::timeout(Duration::from_secs(60), read)
        .await
        .unwrap_or_else(|_| panic!("no line with {mark:?} in time"))
}

async fn healthy(base: &str) {
    // A program that listens and answers: no wait is needed, the port is open
    // before the address is printed.
    let http = ygg_http::client(Duration::from_secs(10));
    let answer = http.get(format!("{base}/healthz")).send().await.unwrap();
    let health: Value = answer.json().await.unwrap();
    assert_eq!(health["status"], "ok");
}

/// Send a signal with the `kill` command and give the exit code.
async fn stop(child: &mut Child, signal: &str) -> Option<i32> {
    let status = Command::new("kill")
        .args([signal, &child.id().unwrap().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap_or_else(|_| panic!("yggd did not stop after {signal}"))
        .unwrap()
        .code()
}

#[tokio::test]
async fn dev_mode_starts_and_stops_cleanly_on_sigterm_and_sigint() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    for signal in ["-TERM", "-INT"] {
        let mut child = spawn_dev(&data);
        let mut out = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut err = BufReader::new(child.stderr.take().unwrap()).lines();
        let url = after(&mut out, "MCP endpoint:").await;
        let base = url.strip_suffix("/mcp").expect("the MCP URL").to_string();
        healthy(&base).await;
        assert_eq!(stop(&mut child, signal).await, Some(0), "{signal}");
        assert!(data.join("store.json").is_file(), "the store was flushed");
        // Logs in a file or a pipe have no colour codes.
        while let Some(line) = err.next_line().await.unwrap() {
            assert!(!line.contains('\u{1b}'), "{line:?}");
        }
    }
}

#[tokio::test]
async fn a_closed_standard_output_does_not_stop_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = spawn_dev(&dir.path().join("data"));
    // Nobody reads what yggd prints, as in `yggd dev | head -1`.
    drop(child.stdout.take());
    let mut err = BufReader::new(child.stderr.take().unwrap()).lines();
    let addr = after(&mut err, "the gateway is listening addr=").await;
    healthy(&format!("http://{addr}")).await;
    assert_eq!(stop(&mut child, "-TERM").await, Some(0));
}

#[tokio::test]
async fn stdio_stops_on_sigterm_while_standard_input_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = tokio::process::Command::new(BIN)
        .args(["stdio", "--as", "emp-123", "--data-dir"])
        .arg(dir.path().join("data"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap()).lines();
    for msg in [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}"#,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#,
    ] {
        stdin.write_all(msg.as_bytes()).await.unwrap();
        stdin.write_all(b"\n").await.unwrap();
    }
    after(&mut out, r#""id":2"#).await;
    // yggd waits for the next message now. That read cannot be cancelled.
    assert_eq!(stop(&mut child, "-TERM").await, Some(0));
    assert!(dir.path().join("data/store.json").is_file());
    drop(stdin);
}

#[tokio::test]
async fn stdio_speaks_mcp_with_the_sdk_client() {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = tokio::process::Command::new(BIN);
    cmd.args([
        "stdio",
        "--data-dir",
        dir.path().join("data").to_str().unwrap(),
        "--as",
        "emp-123",
    ]);
    let (transport, _) = TokioChildProcess::builder(cmd)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let client = ClientConfig::default()
        .serve(transport)
        .await
        .expect("the MCP handshake works over stdio");
    let info = client.peer_info().expect("server info");
    assert_eq!(
        info.server_info.as_ref().map(|i| i.name.as_str()),
        Some("yggdrasil")
    );
    let who = client
        .call_tool(CallToolRequestParams::new("whoami"))
        .await
        .unwrap();
    assert_eq!(who.structured_content.unwrap()["id"], "emp-123");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn stdio_keeps_stdout_for_mcp_and_ends_when_stdin_closes() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = tokio::process::Command::new(BIN)
        .args([
            "stdio",
            "--data-dir",
            dir.path().join("data").to_str().unwrap(),
            "--as",
            "emp-123",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    for msg in [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}"#,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"whoami","arguments":{}}}"#,
    ] {
        stdin.write_all(msg.as_bytes()).await.unwrap();
        stdin.write_all(b"\n").await.unwrap();
    }
    stdin.flush().await.unwrap();
    // Every line on stdout is a JSON-RPC message: no log line gets in.
    let read = async {
        let mut ids = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            let v: Value = serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("not JSON-RPC on stdout ({e}): {line}"));
            assert_eq!(v["jsonrpc"], "2.0", "{line}");
            ids.push(v["id"].clone());
            if v["id"] == 2 {
                assert_eq!(v["result"]["structuredContent"]["id"], "emp-123", "{line}");
                break;
            }
        }
        ids
    };
    let ids = tokio::time::timeout(Duration::from_secs(60), read)
        .await
        .expect("answers arrive");
    assert_eq!(ids, vec![Value::from(1), Value::from(2)]);
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(30), child.wait())
        .await
        .expect("yggd stdio ends when stdin closes")
        .unwrap();
    assert_eq!(status.code(), Some(0));
    assert!(dir.path().join("data/store.json").is_file());
}

type HttpClient = RunningService<RoleClient, ClientConfig>;

async fn call(client: &HttpClient, tool: &str, args: Value) -> Value {
    let params = CallToolRequestParams::new(tool.to_string())
        .with_arguments(args.as_object().cloned().unwrap());
    let result = client.call_tool(params).await.expect("the call works");
    assert_ne!(result.is_error, Some(true), "{tool}: {:?}", result.content);
    result.structured_content.unwrap()
}

/// Start `yggd serve` and connect a client.
async fn serve(config: &Path) -> (Child, HttpClient) {
    let mut child = tokio::process::Command::new(BIN)
        .args(["serve", "--config", config.to_str().unwrap()])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap()).lines();
    let url = after(&mut out, "MCP endpoint:").await;
    ygg_http::install_crypto();
    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(url),
    );
    let client = ClientConfig::default().serve(transport).await.unwrap();
    (child, client)
}

async fn wait_for_a_card(client: &HttpClient) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let health = call(client, "health", json!({})).await;
        if health["cards"] == 1 {
            return health;
        }
        assert!(Instant::now() < deadline, "no card: {health}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_hard_kill_after_a_merge_loses_no_text() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.yaml");
    // The periodic write of the store never comes in this test.
    std::fs::write(
        &config,
        "listen: 127.0.0.1:0\nauth: { dev_actor: emp-123 }\nworkers: { pipeline_seconds: 1, review_seconds: 1, flush_seconds: 3600 }\n",
    )
    .unwrap();
    let init = Command::new(BIN)
        .args(["init", "--organization", "Acme", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(init.status.success(), "{init:?}");
    let (mut child, client) = serve(&config).await;
    let what = "The payment API timeout is now 10s.";
    call(
        &client,
        "log_decision",
        json!({ "title": "Payment API timeout", "what": what, "team": "payments", "id": "log-1" }),
    )
    .await;
    wait_for_a_card(&client).await;
    // SIGKILL: no shutdown code runs.
    child.kill().await.unwrap();
    drop(client);

    // The merge is in the Git tree. The text must be in the store.
    let (mut child, client) = serve(&config).await;
    let health = wait_for_a_card(&client).await;
    assert_eq!(health["recent_errors"], json!([]), "{health}");
    let found = call(&client, "find", json!({ "query": "payment API timeout" })).await;
    let id = found["results"][0]["id"].clone();
    let card = call(&client, "get_card", json!({ "id": id })).await;
    assert_eq!(card["what"], what);
    client.cancel().await.unwrap();
    assert_eq!(stop(&mut child, "-TERM").await, Some(0));
}

/// Run a command until it ends: exit code, standard error and the time.
async fn bad_start(
    command: &[&str],
    config: &Path,
    token: &str,
) -> (Option<i32>, String, Duration) {
    let start = Instant::now();
    let run = tokio::process::Command::new(BIN)
        .args(command)
        .args(["--config", config.to_str().unwrap()])
        .env("FORGE_TOKEN", token)
        .env_remove("RUST_LOG")
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("yggd ends in time")
        .unwrap();
    let text = String::from_utf8(out.stderr).unwrap();
    (out.status.code(), text, start.elapsed())
}

#[tokio::test]
async fn the_server_waits_for_a_forge_that_is_away_until_a_stop_signal() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.yaml");
    let nobody = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };
    let text = format!(
        "auth: {{ dev_actor: dev }}
listen: 127.0.0.1:0
forge: {{ kind: gitea, url: 'http://{nobody}', owner: acme, repo: memory, token_env: FORGE_TOKEN }}
"
    );
    std::fs::write(&config, text).unwrap();
    let mut child = tokio::process::Command::new(BIN)
        .args(["serve", "--config", config.to_str().unwrap()])
        .env("FORGE_TOKEN", ["forge", "token", "42"].join("-"))
        .env_remove("RUST_LOG")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut err = BufReader::new(child.stderr.take().unwrap()).lines();
    // One line for each try. It says why, and the wait grows.
    for wait in ["1 seconds", "2 seconds", "4 seconds"] {
        let line = after(&mut err, "trying again in").await;
        assert!(line.starts_with(wait), "{line}");
        assert!(line.contains("forge: "), "{line}");
    }
    let started = Instant::now();
    assert_eq!(stop(&mut child, "-TERM").await, Some(0));
    assert!(started.elapsed() < Duration::from_secs(3), "at once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forge_that_is_away_or_says_no_gives_one_clear_line() {
    // Refuses each token, as GitHub and Gitea do.
    let (seen, mut asked) = tokio::sync::mpsc::unbounded_channel::<String>();
    let app = axum::Router::new().fallback(move |uri: axum::http::Uri| {
        let _ = seen.send(uri.path().to_string());
        async {
            let body = json!({ "message": "Bad credentials" });
            (axum::http::StatusCode::UNAUTHORIZED, axum::Json(body))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let refuses = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let nobody = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };
    let token = ["forge", "token", "42"].join("-");
    let dir = tempfile::tempdir().unwrap();
    for (kind, field) in [("github", "api_url"), ("gitea", "url")] {
        // Only the server waits for a forge that is away.
        for (name, command, host, says) in [
            ("refuses", &["serve"][..], refuses, "FORGE_TOKEN"),
            ("nobody", &["job", "review"], nobody, "is up"),
        ] {
            let config = dir.path().join(format!("{kind}-{name}.yaml"));
            let text = format!(
                "auth: {{ dev_actor: dev }}
listen: 127.0.0.1:0
store: {{ kind: memory, snapshot: null }}
queue: {{ kind: embedded }}
forge: {{ kind: {kind}, {field}: 'http://{host}', owner: acme, repo: memory, token_env: FORGE_TOKEN }}
log: {{ level: 'off' }}
"
            );
            std::fs::write(&config, text).unwrap();
            let (code, err, took) = bad_start(command, &config, &token).await;
            assert_eq!(code, Some(1), "{kind} {name}: {err}");
            assert_eq!(err.trim_end().lines().count(), 1, "{kind} {name}: {err}");
            assert!(err.contains("forge: "), "{kind} {name}: {err}");
            assert!(err.contains(says), "{kind} {name}: {err}");
            assert!(!err.contains(&token), "{kind} {name}: {err}");
            assert!(took < Duration::from_secs(30), "{kind} {name}: {took:?}");
        }
        let path = asked.recv().await.unwrap();
        assert!(path.ends_with("/repos/acme/memory"), "{kind}: {path}");
        while asked.try_recv().is_ok() {}
    }
}
