//! `yggd ask` with the real binary: the built-in model, mock model servers
//! over real HTTP, and the Python tool that makes the report.

use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Barrier;

const ML: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../ml");
const MARK: &str = "zebra payroll";

/// `python3` in the `ml` folder, or `None` when the machine has no Python.
fn python() -> Option<Command> {
    let found = Command::new("python3")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    if !found {
        assert!(
            std::env::var("YGG_REQUIRE_INTEGRATION").as_deref() != Ok("1"),
            "YGG_REQUIRE_INTEGRATION is 1, but python3 is not found"
        );
        println!("skipped: python3 is not found");
        return None;
    }
    let mut c = Command::new("python3");
    c.current_dir(ML).env("PYTHONDONTWRITEBYTECODE", "1");
    Some(c)
}

fn key() -> String {
    // Built at run time, so that it does not look like a stored secret.
    ["model", "server", "key"].join("-")
}

/// A folder with a config and a case file.
struct Setup {
    dir: tempfile::TempDir,
}

impl Setup {
    fn new(models: &str, cases: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("config.yaml"), models).unwrap();
        std::fs::write(dir.path().join("cases.jsonl"), cases).unwrap();
        Self { dir }
    }
    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }
    /// Run `yggd ask`. The log level shows everything that yggd could log.
    fn command(&self, slot: &str, cases: &Path) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_yggd"));
        c.args(["ask", "--slot", slot, "--config"])
            .arg(self.path("config.yaml"))
            .arg("--cases")
            .arg(cases)
            .env("RUST_LOG", "trace")
            .env("MODEL_KEY", key());
        c
    }
    async fn ask(&self, slot: &str, more: &[&str]) -> Output {
        let mut c = self.command(slot, &self.path("cases.jsonl"));
        c.args(more);
        tokio::task::spawn_blocking(move || c.output().unwrap())
            .await
            .unwrap()
    }
}

fn rows(text: &[u8]) -> Vec<Value> {
    std::str::from_utf8(text)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn last_line(out: &Output) -> String {
    let err = String::from_utf8_lossy(&out.stderr);
    err.lines().last().unwrap_or_default().to_string()
}

/// A case with two questions. The state has a number and [`MARK`].
fn case(n: usize) -> String {
    json!({
        "task": "demo", "state": format!("{n}: {MARK} 給与"), "lang": "en",
        "questions": [
            { "id": "a", "prompt": "Is it about pay?", "options": ["yes", "no"] },
            { "id": "b", "prompt": "Which?", "options": ["x", "y", "z"] }
        ],
        "expected": { "a": "yes" }
    })
    .to_string()
}

/// The mock model server.
struct Mock {
    seen: Mutex<Vec<Value>>,
    /// Each request waits until this many requests are there.
    together: Barrier,
}

/// The decide contract. A state that starts with `2` gets a refusal that
/// repeats the text, as real servers do.
async fn decide(
    State(mock): State<Arc<Mock>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    assert_eq!(headers["authorization"], format!("Bearer {}", key()));
    let state = body["state"].as_str().unwrap().to_string();
    mock.seen.lock().unwrap().push(body);
    mock.together.wait().await;
    if state.starts_with('2') {
        let error = json!({ "error": format!("cannot read: {state}") });
        return (StatusCode::BAD_REQUEST, Json(error));
    }
    // The first number says which case it was. The sum is not 1.
    let p = if state.starts_with('1') { 0.35 } else { 0.15 };
    let answers = json!([
        { "id": "b", "probs": [0.0, 0.5, 0.5] },
        { "id": "a", "probs": [p, 1.0 - p] }
    ]);
    (StatusCode::OK, Json(json!({ "answers": answers })))
}

/// The same answer from a chat model.
async fn chat(State(mock): State<Arc<Mock>>, Json(body): Json<Value>) -> Json<Value> {
    mock.seen.lock().unwrap().push(body);
    let answer = json!({ "answers": [
        { "id": "a", "probs": [1, 0] }, { "id": "b", "probs": [1, 1, 0] }
    ] });
    Json(json!({
        "choices": [{ "message": { "content": answer.to_string() }, "finish_reason": "stop" }]
    }))
}

/// Start the mock. The config uses the decide contract in the confidential
/// slot and the chat API in the decider slot.
async fn mock(together: usize) -> (Arc<Mock>, String) {
    let mock = Arc::new(Mock {
        seen: Mutex::default(),
        together: Barrier::new(together),
    });
    let app = Router::new()
        .route("/decide", post(decide))
        .route("/v1/chat/completions", post(chat))
        .with_state(mock.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    // The webhook secret is not set: `ask` needs only the model of its slot.
    let config = format!(
        "notifier: {{ kind: webhook, url: 'https://hooks.example.com/x', secret_env: YGG_NOT_SET }}
models:
  confidential: {{ kind: http-decide, url: '{base}/decide', api_key_env: MODEL_KEY, self_hosted: true }}
  decider: {{ kind: openai-compatible, base_url: '{base}/v1', model: m }}
  writer: {{ kind: openai-compatible, base_url: '{base}/v1', model: m, api_key_env: YGG_NOT_SET }}
"
    );
    (mock, config)
}

/// The environment can name a proxy for the internet. What is in the
/// confidential slot must not go through it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_inside_the_organization_is_asked_without_a_proxy() {
    let proxied = Arc::new(Mutex::new(Vec::new()));
    let seen = proxied.clone();
    let refuse = move |method: Method, uri: Uri| async move {
        seen.lock().unwrap().push(format!("{method} {uri}"));
        StatusCode::FORBIDDEN
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(refuse);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let (mock, config) = mock(1).await;
    let setup = Setup::new(&config, &case(1));
    let ask = async |slot| {
        let mut c = setup.command(slot, &setup.path("cases.jsonl"));
        for name in ["NO_PROXY", "no_proxy", "REQUEST_METHOD"] {
            c.env_remove(name);
        }
        for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"] {
            c.env(name, &proxy).env(name.to_lowercase(), &proxy);
        }
        let run = tokio::task::spawn_blocking(move || c.output().unwrap());
        run.await.unwrap()
    };
    // The other slot has a server somewhere: it uses the proxy.
    assert_eq!(ask("decider").await.status.code(), Some(1));
    assert!(mock.seen.lock().unwrap().is_empty());
    let asked = std::mem::take(&mut *proxied.lock().unwrap());
    assert!(asked[0].contains("/v1/chat/completions"), "{asked:?}");

    let out = ask("confidential").await;
    assert!(out.status.success(), "{out:?}");
    assert_eq!(mock.seen.lock().unwrap().len(), 1);
    assert_eq!(*proxied.lock().unwrap(), Vec::<String>::new());
}

#[test]
fn the_built_in_model_and_the_report_of_the_python_tool() {
    if python().is_none() {
        return;
    }
    let setup = Setup::new("models: {}", "");
    let folder = Path::new(ML).join("eval/cases");
    let mut files = 0;
    for entry in std::fs::read_dir(folder).unwrap() {
        let cases = entry.unwrap().path();
        if cases.extension().is_none_or(|e| e != "jsonl") {
            continue;
        }
        files += 1;
        let (replies, report) = (setup.path("replies.jsonl"), setup.path("report.json"));
        let out = setup
            .command("decider", &cases)
            .arg("--out")
            .arg(&replies)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("stand-in"));
        let count = std::fs::read_to_string(&cases).unwrap().lines().count();
        assert_eq!(
            last_line(&out),
            format!("yggd: cases: {count}, without an answer: 0")
        );

        let run = || {
            python()
                .unwrap()
                .args(["-m", "eval", "run", "--cases"])
                .arg(&cases)
                .arg("--replies")
                .arg(&replies)
                .arg("--out")
                .arg(&report)
                .output()
                .unwrap()
        };
        let out = run();
        assert!(out.status.success(), "{}: {out:?}", cases.display());
        let r: Value = serde_json::from_slice(&std::fs::read(&report).unwrap()).unwrap();
        for (task, t) in r["tasks"].as_object().unwrap() {
            // `<task>:any` counts texts, the others count questions.
            let labelled = t["labelled"].as_u64().unwrap() as usize;
            assert!(labelled >= count, "{task}: {labelled} of {count}");
            assert!(t["latency_ms"]["p95"].as_f64().unwrap() >= 0.0, "{task}");
        }

        // Without its last line, the file gives no report.
        let text = std::fs::read_to_string(&replies).unwrap();
        let end = text.trim_end().rfind('\n').unwrap();
        std::fs::write(&replies, &text[..end]).unwrap();
        let out = run();
        assert_eq!(out.status.code(), Some(2), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(&format!("case {count} is missing")),
            "{out:?}"
        );
    }
    assert!(files > 0, "there are no cases");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_model_of_the_slot_is_asked_with_its_settings() {
    let (mock, config) = mock(1).await;
    let cases = format!("# comment\n{}\n\n{}\r\n{}", case(1), case(2), case(3));
    let setup = Setup::new(&config, &cases);
    let out = setup.ask("confidential", &[]).await;

    // One case has no answer: exit code 1, and all lines are there in order.
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(last_line(&out), "yggd: cases: 3, without an answer: 1");
    let lines = rows(&out.stdout);
    assert_eq!(lines.len(), 3);
    for (line, n, p) in [(&lines[0], 1, 0.35), (&lines[2], 3, 0.15)] {
        assert_eq!(line["case"], n);
        assert_eq!(
            line["answers"],
            json!([{ "id": "a", "probs": [p, 1.0 - p] }, { "id": "b", "probs": [0.0, 0.5, 0.5] }])
        );
        assert!(line["ms"].as_f64().unwrap() > 0.0, "{line}");
    }
    assert_eq!(lines[1]["case"], 2);
    assert!(
        lines[1]["error"].as_str().unwrap().contains("HTTP 400"),
        "{}",
        lines[1]
    );
    assert_eq!(lines[1].as_object().unwrap().len(), 2, "{}", lines[1]);

    // The server got what the file says, and not the label.
    let seen = mock.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 3);
    for (body, n) in seen.iter().zip(1..) {
        let c: Value = serde_json::from_str(&case(n)).unwrap();
        assert_eq!(
            *body,
            json!({ "state": c["state"], "questions": c["questions"] })
        );
    }

    // No text and no key in the output or in the log, at the highest level.
    let all = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
    assert!(all.contains("TRACE"), "the test proves something");
    for secret in ["zebra", "payroll", "給与", &key()] {
        assert!(!all.contains(secret), "{secret}: {all}");
    }

    // The other slot has the other model.
    let out = setup.ask("decider", &[]).await;
    assert!(out.status.success(), "{out:?}");
    let lines = rows(&out.stdout);
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[1]["answers"][0]["probs"], json!([1.0, 0.0]));
    assert_eq!(lines[1]["answers"][1]["probs"], json!([0.5, 0.5, 0.0]));
    assert_eq!(mock.seen.lock().unwrap()[3]["model"], "m");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn several_cases_at_the_same_time_keep_their_order() {
    // The server answers when three requests are there. One at a time would
    // never get an answer.
    let (_mock, config) = mock(3).await;
    let numbers = [1, 3, 4, 5, 1, 6];
    let cases = numbers.map(case).join("\n");
    let setup = Setup::new(&config, &cases);
    let out = setup.ask("confidential", &["--parallel", "3"]).await;
    assert!(out.status.success(), "{out:?}");
    let first: Vec<(Value, Value)> = rows(&out.stdout)
        .iter()
        .map(|l| (l["case"].clone(), l["answers"][0]["probs"][0].clone()))
        .collect();
    let want = numbers.map(|n| if n == 1 { 0.35 } else { 0.15 });
    let want: Vec<(Value, Value)> = (1..).zip(want).map(|(i, p)| (json!(i), json!(p))).collect();
    assert_eq!(first, want);
    let out = setup.ask("confidential", &["--parallel", "0"]).await;
    assert_eq!(out.status.code(), Some(2), "{out:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_does_not_answer_gives_an_error_for_each_case() {
    // The connection is made, and nothing comes back.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = silent.local_addr().unwrap();
    let config = format!(
        "models: {{ confidential: {{ kind: http-decide, url: 'http://{address}/decide', self_hosted: true, timeout_secs: 1 }} }}"
    );
    let setup = Setup::new(&config, &[case(1), case(2)].join("\n"));
    let ask = async |cases: &str| {
        std::fs::write(setup.path("cases.jsonl"), cases).unwrap();
        let out = tokio::time::timeout(
            Duration::from_secs(60),
            setup.ask(
                "confidential",
                &["--out", setup.path("out.jsonl").to_str().unwrap()],
            ),
        )
        .await
        .expect("it ends");
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let lines = rows(&std::fs::read(setup.path("out.jsonl")).unwrap());
        for (line, n) in lines.iter().zip(1..) {
            assert_eq!(line["case"], n);
            assert!(!line["error"].as_str().unwrap().is_empty(), "{line}");
        }
        (lines.len(), last_line(&out))
    };
    let (lines, last) = ask(&[case(1), case(2)].join("\n")).await;
    assert_eq!(lines, 2);
    assert_eq!(last, "yggd: cases: 2, without an answer: 2");
    // Nothing listens any more.
    drop(silent);
    let (lines, last) = ask(&case(1)).await;
    assert_eq!(lines, 1);
    assert_eq!(last, "yggd: cases: 1, without an answer: 1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mistake_is_found_before_a_model_is_asked() {
    let (mock, config) = mock(1).await;
    let setup = Setup::new(&config, "");
    let cases = setup.path("cases.jsonl");
    let out_file = setup.path("out.jsonl");
    std::fs::write(&out_file, "from an earlier run").unwrap();
    let good = case(1);
    let cut = &good[..good.len() / 2];
    let no_state = good.replace("\"state\"", "\"text\"");
    let wrong_label = good.replace(r#"{"a":"yes"}"#, &format!(r#"{{"a":"{MARK}"}}"#));
    for (text, want) in [
        (
            format!("{good}\n\n{cut}\n"),
            "cases.jsonl: line 3: not valid JSON",
        ),
        (format!("{good}\n{no_state}"), "line 2: \"state\""),
        (format!("# x\n{wrong_label}"), "line 2: \"expected\""),
        ("# only a comment\n".into(), "no cases"),
    ] {
        std::fs::write(&cases, &text).unwrap();
        let out = setup
            .ask("confidential", &["--out", out_file.to_str().unwrap()])
            .await;
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let error = last_line(&out);
        assert!(error.contains(want), "{want}: {error}");
        let all = String::from_utf8_lossy(&out.stderr).to_string();
        assert!(!all.contains("zebra") && out.stdout.is_empty(), "{all}");
    }
    assert_eq!(
        std::fs::read_to_string(&out_file).unwrap(),
        "from an earlier run"
    );

    // The case file is not overwritten.
    std::fs::write(&cases, &good).unwrap();
    let out = setup
        .ask("confidential", &["--out", cases.to_str().unwrap()])
        .await;
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        last_line(&out).contains("--out is the case file"),
        "{out:?}"
    );
    assert_eq!(std::fs::read_to_string(&cases).unwrap(), good);

    // The confidential slot never sends a text to a model that is not self-hosted.
    let hosted = config.replace(", self_hosted: true", "");
    std::fs::write(setup.path("config.yaml"), hosted).unwrap();
    let out = setup.ask("confidential", &[]).await;
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(last_line(&out).contains("models.confidential"), "{out:?}");
    assert!(mock.seen.lock().unwrap().is_empty(), "nothing was asked");
}
