//! The Rust `HttpDecider` against the real Python reference server
//! (`ml/decide_server`), and the answer check of both sides on the same
//! replies. The tests need `python3` and nothing else: without it they are
//! skipped, or fail when `YGG_REQUIRE_INTEGRATION=1` is set.

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;
use ygg_core::Error;
use ygg_core::ports::{Decider, Question, Usage};
use ygg_models::HttpDecider;
use ygg_models::chat::Secret;
use ygg_models::config::{HttpDecideConfig, build_decider};
use ygg_models::decider::check_answers;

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
    c.current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../../ml"))
        .env("PYTHONDONTWRITEBYTECODE", "1");
    Some(c)
}

/// The running server. It stops when this value is dropped.
struct Server {
    child: Child,
    url: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

const KEY_ENV: &str = "YGG_TEST_DECIDE_KEY";

/// A key-like test value, built from parts so no scanner mistakes it for a secret.
fn test_key() -> String {
    ["test", "key", "0123"].join("-")
}

/// Start the server on a free port and read the port from its first line.
fn start(mut python: Command) -> Server {
    let mut child = python
        .args(["-m", "decide_server", "--backend", "overlap"])
        .args(["--listen", "127.0.0.1:0", "--api-key-env", KEY_ENV])
        .env(KEY_ENV, test_key())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let mut server = Server {
        child,
        url: String::new(),
    };
    let (send, lines) = mpsc::channel();
    std::thread::spawn(move || {
        // Read to the end, so that the server never blocks on a full pipe.
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = send.send(line);
        }
    });
    let mut seen = Vec::new();
    while let Ok(line) = lines.recv_timeout(Duration::from_secs(30)) {
        if let Some((_, rest)) = line.split_once("listening on ") {
            let addr = rest.split_whitespace().next().unwrap();
            server.url = format!("http://{addr}/decide");
            return server;
        }
        seen.push(line);
    }
    panic!("the Python server did not start: {seen:?}");
}

fn client(url: &str, key: Option<String>) -> HttpDecider {
    let config: HttpDecideConfig =
        serde_yaml_ng::from_str(&format!("url: {url}\nself_hosted: true")).unwrap();
    HttpDecider::new(config, key.map(Secret::new)).unwrap()
}

#[tokio::test]
async fn http_decider_works_with_the_python_reference_server() {
    let Some(python) = python() else { return };
    let server = start(python);

    // Through the config, as yggd builds it.
    let config = serde_yaml_ng::from_str(&format!(
        "kind: http-decide\nurl: {}\napi_key_env: {KEY_ENV}\nself_hosted: true",
        server.url
    ))
    .unwrap();
    let d = build_decider(&config, &|name| (name == KEY_ENV).then(test_key)).unwrap();
    let topic = |id: &str, options: &[&str]| {
        Question::choice(
            id,
            "Which topic?",
            options.iter().map(|o| o.to_string()).collect(),
        )
    };
    // The demo backend compares characters, so the right option shares text
    // with the state. Several scripts, several questions, 1 to 3 options.
    let cases = [
        (
            "The payment timeout is 10 seconds. \"Quotes\", \\ and\nlines stay.",
            vec![
                topic("a", &["holidays", "payment timeout"]),
                Question::yes_no("b", "Is it about pay?"),
                topic("only", &["one"]),
            ],
            1,
        ),
        (
            "支払いのタイムアウトは10秒です。",
            vec![topic("質問", &["支払い", "休暇", "採用"])],
            0,
        ),
        (
            "مهلة الدفع عشر ثوان 🕙",
            vec![topic("a", &["إجازة", "مهلة الدفع"])],
            1,
        ),
        ("", vec![topic("a", &["x", "y"])], 0),
    ];
    for (n, (state, questions, best)) in cases.iter().enumerate() {
        let answers = d.decide(state, questions).await.unwrap();
        assert_eq!(answers.len(), questions.len(), "{state}");
        for (a, q) in answers.iter().zip(questions) {
            assert_eq!(a.id, q.id);
            assert_eq!(a.probs.len(), q.options.len());
            assert!((a.probs.iter().sum::<f32>() - 1.0).abs() < 1e-5);
        }
        assert_eq!(answers[0].best().0, *best, "{state}");
        assert_eq!(
            d.usage(),
            Usage {
                calls: n as u64 + 1,
                // The demo backend has no model and counts no tokens.
                input_tokens: 0,
                cached_tokens: 0,
                output_tokens: 0
            }
        );
    }

    // The error kinds of the contract, from the real server.
    let q = [Question::yes_no("a", "Is it about pay?")];
    for key in [None, Some("wrong".to_string())] {
        let e = client(&server.url, key).decide("x", &q).await.unwrap_err();
        assert!(
            e.is_retryable() && e.to_string().contains("HTTP 401"),
            "{e}"
        );
    }
    let d = client(&server.url, Some(test_key()));
    let twice = [q[0].clone(), q[0].clone()];
    let e = d.decide("x", &twice).await.unwrap_err();
    assert!(
        matches!(&e, Error::Invalid(m) if m.contains("duplicate")),
        "{e}"
    );
    let e = d.decide("x", &[topic("a", &[])]).await.unwrap_err();
    assert!(matches!(e, Error::Invalid(_)), "{e}");
}

/// Replies that the client may get, as raw text. `true`: a valid reply to
/// the questions `a` (2 options) and `b` (3 options).
const REPLIES: &[(bool, &str)] = &[
    (
        true,
        r#"{"answers":[{"id":"a","probs":[0.9,0.1]},{"id":"b","probs":[0.2,0.3,0.5]}]}"#,
    ),
    // Any order, more fields, scores that do not sum to 1, whole numbers.
    (
        true,
        r#"{"answers":[{"id":"b","probs":[1,1,0],"x":1},{"id":"a","probs":[0.2,0.6]}],"usage":null,"y":[]}"#,
    ),
    (
        true,
        r#"{"answers":[{"id":"a","probs":[-0.0,1e-9]},{"id":"b","probs":[1e-320,1.0,1e-400]}]}"#,
    ),
    // The last value of a repeated key counts.
    (
        true,
        r#"{"answers":7,"answers":[{"id":"a","probs":[0,1]},{"id":"b","probs":[0,0,1]}]}"#,
    ),
    (false, r#"{}"#),
    (false, r#"[]"#),
    (false, r#"null"#),
    (false, r#"{"answers":null}"#),
    (false, r#"{"answers":{}}"#),
    (false, r#"{"answers":[]}"#),
    (false, r#"{"answers":["a","b"]}"#),
    (false, r#"{"answers":[{"id":"a","probs":[0.9,0.1]}]}"#),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[1,0]},{"id":"a","probs":[1,0]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[1,0]},{"id":"b","probs":[1,0,0]},{"id":"c","probs":[1]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":1,"probs":[1,0]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a"},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[1]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[1,0,0]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[0,0]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[1.01,0]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[-0.1,1]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[true,false]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":["1","0"]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[null,1]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[NaN,1]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[Infinity,1]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[1e999,1]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (
        false,
        r#"{"answers":[{"id":"a","probs":[100000000000000000000000000000,1]},{"id":"b","probs":[1,0,0]}]}"#,
    ),
    (false, r#"{"answers":[{"id":"a","probs":[1,0]}"#),
];

/// Runs `ml/eval/runner.py:check_answers` on each reply.
const PYTHON_CHECK: &str = r#"
import json, sys
from eval.runner import EvalError, check_answers
data = json.load(sys.stdin)
out = []
for raw in data["replies"]:
    try:
        out.append(check_answers({"questions": data["questions"]}, json.loads(raw)))
    except (ValueError, EvalError):
        out.append(None)
json.dump(out, sys.stdout)
"#;

#[test]
fn both_sides_accept_the_same_replies() {
    let questions = [
        Question::yes_no("a", "Is it about pay?"),
        Question::choice("b", "Which team?", vec!["x".into(), "y".into(), "z".into()]),
    ];
    let ours: Vec<Option<Value>> = REPLIES
        .iter()
        .map(|(_, raw)| {
            let reply: Value = serde_json::from_str(raw).ok()?;
            let answers = check_answers(&questions, &reply).ok()?;
            Some(answers.iter().map(|a| (&a.id, &a.probs)).fold(
                json!({}),
                |mut all, (id, probs)| {
                    all[id] = json!(probs);
                    all
                },
            ))
        })
        .collect();
    for ((valid, raw), got) in REPLIES.iter().zip(&ours) {
        assert_eq!(got.is_some(), *valid, "Rust: {raw}");
    }

    let Some(mut python) = python() else { return };
    let mut child = python
        .args(["-c", PYTHON_CHECK])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let replies: Vec<&str> = REPLIES.iter().map(|(_, raw)| *raw).collect();
    let input = json!({ "questions": questions, "replies": replies }).to_string();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "the Python check failed");
    let theirs: Vec<Option<Value>> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(theirs.len(), REPLIES.len());
    for (((valid, raw), rust), python) in REPLIES.iter().zip(&ours).zip(&theirs) {
        assert_eq!(python.is_some(), *valid, "Python: {raw}");
        let (Some(rust), Some(python)) = (rust, python) else {
            continue;
        };
        for id in ["a", "b"] {
            let (r, p) = (rust[id].as_array().unwrap(), python[id].as_array().unwrap());
            assert_eq!(r.len(), p.len(), "{raw}");
            for (r, p) in r.iter().zip(p) {
                let gap = (r.as_f64().unwrap() - p.as_f64().unwrap()).abs();
                assert!(gap < 1e-6, "{raw}: {r} and {p}");
            }
        }
    }
}
