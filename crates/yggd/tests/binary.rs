//! The real `yggd` binary, started as a child process.

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::transport::TokioChildProcess;
use serde_json::Value;
use std::io::Write;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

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

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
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
fn init_then_serve_refuses_a_second_init_and_dev_actor_on_a_public_address() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.yaml");
    std::fs::write(
        &config,
        "listen: 0.0.0.0:7878\nallowed_hosts: [ygg.example.com]\nauth: { dev_actor: dev }\n",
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

#[test]
fn dev_mode_starts_and_stops_cleanly_on_sigterm() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let listen = format!("127.0.0.1:{}", free_port());
    let mut child = Command::new(BIN)
        .args([
            "dev",
            "--data-dir",
            data.to_str().unwrap(),
            "--listen",
            &listen,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let healthy = rt.block_on(async {
        let http = ygg_http::client(Duration::from_secs(2));
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if let Ok(r) = http.get(format!("http://{listen}/healthz")).send().await
                && let Ok(v) = r.json::<Value>().await
                && v["status"] == "ok"
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        false
    });
    if !healthy {
        let _ = child.kill();
        panic!("yggd dev did not become healthy");
    }
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    let deadline = Instant::now() + Duration::from_secs(30);
    let exit = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("yggd dev did not stop after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(exit.code(), Some(0));
    let mut out = String::new();
    std::io::Read::read_to_string(&mut child.stdout.take().unwrap(), &mut out).unwrap();
    assert!(out.contains(&format!("http://{listen}/mcp")), "{out}");
    assert!(data.join("store.json").is_file(), "the store was flushed");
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
