//! The sandbox rules and limits, each attacked by a real guest component.

mod common;

use common::guest::{GBatch, GEvent, GReply, Guest, component};
use common::{MapSecrets, all_logs, http, logs_of, record_logs, server};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use ygg_connect::{Batch, Grant, Limits, Sandbox, SandboxConfig, WebhookCall};
use ygg_core::event::EventKind;
use ygg_core::{Error, Result};

/// A secret value, built at run time.
fn secret_value() -> String {
    ["very", "private", "value", "42"].join("-")
}

fn sandbox(limits: Limits) -> Sandbox {
    let secrets = MapSecrets(
        [
            ("API_TOKEN", secret_value()),
            ("OTHER", "other-value".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect(),
    );
    Sandbox::new(
        SandboxConfig {
            limits,
            allow_http_loopback: true,
        },
        Arc::new(secrets),
    )
    .unwrap()
}

fn grant(name: &str, hosts: &[&str]) -> Grant {
    Grant {
        name: name.into(),
        hosts: hosts.iter().map(|h| h.to_string()).collect(),
        secrets: vec!["API_TOKEN".into()],
        config: json!({ "room": "ops" }),
        data_types: vec![EventKind::Chat],
        allowed: None,
    }
}

async fn poll(sandbox: &Sandbox, grant: &Grant, guest: &Guest) -> Result<Batch> {
    let bytes = component(guest);
    let compiled = sandbox
        .compile(&ygg_connect::package::digest(&bytes), &bytes)
        .await?;
    sandbox.poll(&compiled, grant, None).await
}

fn get(url: &str) -> Guest {
    Guest::Fetch {
        method: "GET".into(),
        url: url.into(),
        headers: vec![],
        body: None,
        repeat: 1,
    }
}

fn small() -> Limits {
    Limits {
        timeout: Duration::from_secs(20),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_batch_crosses_the_border_unchanged() {
    let s = sandbox(small());
    let event = GEvent {
        kind: 1,
        id: "m-1".into(),
        time: "2026-12-05T10:00:00Z".into(),
        people: vec!["u-1".into(), "u-2".into()],
        lang: Some("ja".into()),
        team: Some("payments".into()),
        title: Some("タイムアウト".into()),
        content: "タイムアウトを10秒にする。".into(),
        links: vec![("url".into(), "https://chat.example.com/m-1".into())],
    };
    let batch = GBatch {
        events: vec![event, GEvent::chat("m-2", "second")],
        cursor: Some("c-2".into()),
        more: true,
    };
    let got = poll(&s, &grant("fixed", &[]), &Guest::fixed(batch))
        .await
        .unwrap();
    assert_eq!(got.cursor.as_deref(), Some("c-2"));
    assert!(got.more);
    assert_eq!(got.events.len(), 2);
    let e = &got.events[0];
    assert_eq!(e.kind, EventKind::Chat);
    assert_eq!(
        (e.id.as_str(), e.time.as_str()),
        ("m-1", "2026-12-05T10:00:00Z")
    );
    assert_eq!(e.people, ["u-1", "u-2"]);
    assert_eq!(e.lang.as_deref(), Some("ja"));
    assert_eq!(e.team.as_deref(), Some("payments"));
    assert_eq!(e.title.as_deref(), Some("タイムアウト"));
    assert_eq!(e.content, "タイムアウトを10秒にする。");
    assert_eq!(
        e.links,
        [(
            "url".to_string(),
            "https://chat.example.com/m-1".to_string()
        )]
    );
    assert_eq!(got.events[1].lang, None);
}

#[tokio::test]
async fn compiled_packages_stay_in_memory_by_hash() {
    let s = sandbox(small());
    let bytes = component(&Guest::fixed(GBatch::default()));
    let sha = ygg_connect::package::digest(&bytes);
    s.compile(&sha, &bytes).await.unwrap();
    // The second time the bytes are not needed.
    s.compile(&sha, b"").await.unwrap();
    assert_eq!(s.cached(), 1);
    s.retain(&Default::default());
    assert_eq!(s.cached(), 0);
    assert!(s.compile(&sha, b"").await.is_err());
}

// ------------------------------------------------------------- time and fuel

/// One executor thread. When the guest blocked it, the ticker could not run
/// and the timeout could not fire.
#[tokio::test(flavor = "current_thread")]
async fn a_busy_loop_hits_the_timeout_and_never_blocks_the_thread() {
    let s = sandbox(Limits {
        timeout: Duration::from_millis(400),
        fuel: u64::MAX,
        ..Default::default()
    });
    let ticks = Arc::new(AtomicU64::new(0));
    let t = ticks.clone();
    tokio::spawn(async move {
        let mut every = tokio::time::interval(Duration::from_millis(5));
        loop {
            every.tick().await;
            t.fetch_add(1, Ordering::Relaxed);
        }
    });
    let g = grant("spin", &[]);
    let bytes = component(&Guest::Spin);
    let compiled = s.compile("spin", &bytes).await.unwrap();
    let before = ticks.load(Ordering::Relaxed);
    let start = Instant::now();
    let err = s.poll(&compiled, &g, None).await.unwrap_err();
    assert!(err.to_string().contains("took longer"), "{err}");
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "{:?}",
        start.elapsed()
    );
    let during = ticks.load(Ordering::Relaxed) - before;
    assert!(during >= 5, "the ticker ran {during} times during the loop");
}

/// Loops that spend their time in the host or in one large instruction, so
/// they use little fuel. The timeout must still fire, on one thread.
#[tokio::test(flavor = "current_thread")]
async fn a_loop_of_host_calls_never_blocks_the_thread() {
    let loops = [
        (
            "large log lines",
            "(drop (memory.grow (i32.const 1600)))
             (loop $l (call $log (i32.const 1) (i32.const 65536) (i32.const 104857600)) (br $l)) unreachable",
        ),
        (
            "random bytes",
            "(local $h i32) (local.set $h (global.get $heap))
             (loop $l
               (global.set $heap (local.get $h))
               (call $random (i64.const 1000000) (i32.const 1024))
               (br $l)) unreachable",
        ),
        (
            "memory fill",
            "(drop (memory.grow (i32.const 1600)))
             (loop $l (memory.fill (i32.const 0) (i32.const 0) (i32.const 104857600)) (br $l)) unreachable",
        ),
        (
            "refused requests",
            "(drop (memory.grow (i32.const 1600)))
             (loop $l
               (call $fetch (i32.const 65536) (i32.const 3) (i32.const 65536) (i32.const 52428800)
                 (i32.const 0) (i32.const 0) (i32.const 0) (i32.const 0) (i32.const 0) (i32.const 1024))
               (br $l)) unreachable",
        ),
    ];
    for (what, body) in loops {
        let s = sandbox(Limits {
            timeout: Duration::from_millis(300),
            fuel: u64::MAX,
            ..Default::default()
        });
        let start = Instant::now();
        let err = poll(&s, &grant("flood", &[]), &Guest::Raw(body))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("took longer"), "{what}: {err}");
        // Without a yield it never ends. The rest is room for a busy machine.
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{what}: {:?}",
            start.elapsed()
        );
    }
}

#[tokio::test]
async fn a_busy_loop_runs_out_of_fuel() {
    let s = sandbox(Limits {
        fuel: 5_000_000,
        ..small()
    });
    let err = poll(&s, &grant("fuel", &[]), &Guest::Spin)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("used all its fuel"), "{err}");
    assert!(matches!(err, Error::Unavailable(_)), "{err}");
}

#[tokio::test]
async fn a_server_that_never_answers_hits_the_request_timeout() {
    let (addr, seen) = server(|_| Vec::new()).await;
    let s = sandbox(Limits {
        request_timeout: Duration::from_millis(200),
        ..small()
    });
    let g = grant("slow", &[&addr]);
    let err = poll(&s, &g, &get(&format!("http://{addr}/")))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("the request took longer"), "{err}");
    assert_eq!(seen.lock().unwrap().len(), 1);
}

// -------------------------------------------------------------------- memory

#[tokio::test]
async fn memory_growth_stops_at_the_limit() {
    let s = sandbox(Limits {
        memory_bytes: 8 * 1024 * 1024,
        ..small()
    });
    let err = poll(&s, &grant("grow", &[]), &Guest::Grow)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("memory limit of 8388608"), "{err}");
}

#[tokio::test]
async fn an_answer_cannot_be_larger_than_the_memory_limit() {
    let s = sandbox(Limits {
        memory_bytes: 4 * 1024 * 1024,
        ..small()
    });
    let g = grant("alias", &[]);
    // 10 x 100 KiB is fine; 1000 x 100 KiB is 100 MB from 200 KB of memory.
    let ok = Guest::Alias {
        events: 10,
        bytes: 100 * 1024,
    };
    assert_eq!(poll(&s, &g, &ok).await.unwrap().events.len(), 10);
    let bad = Guest::Alias {
        events: 1000,
        bytes: 100 * 1024,
    };
    let err = poll(&s, &g, &bad).await.unwrap_err();
    assert!(err.to_string().contains("poll failed"), "{err}");
    assert!(err.to_string().contains("fuel"), "{err}");
}

#[tokio::test]
async fn endless_recursion_is_a_trap() {
    let s = sandbox(small());
    let body = "(call $poll (local.get 0) (local.get 1) (local.get 2))";
    let err = poll(&s, &grant("deep", &[]), &Guest::Raw(body))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("call stack exhausted"), "{err}");
}

#[tokio::test]
async fn host_memory_that_a_guest_can_ask_for_is_capped() {
    let s = sandbox(small());
    // Handles live in host memory, not in the memory of the guest.
    let body = "(loop $l (drop (call $timer (i64.const 1))) (br $l)) unreachable";
    let err = poll(&s, &grant("handles", &[]), &Guest::Raw(body))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("handle limit"), "{err}");
    // The host makes random bytes before the guest has room for them.
    let body = "(call $random (i64.const 60000000) (i32.const 1024)) unreachable";
    let err = poll(&s, &grant("random", &[]), &Guest::Raw(body))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("exceeds limit"), "{err}");
}

// ------------------------------------------------------------------ the way out

#[tokio::test]
async fn a_granted_host_answers() {
    let (addr, seen) = server(|_| http("200 OK", "", "hello")).await;
    let s = sandbox(small());
    let guest = Guest::Fetch {
        method: "POST".into(),
        url: format!("http://{addr}/items?x=1"),
        headers: vec![("X-Test".into(), "yes".into())],
        body: Some(b"payload".to_vec()),
        repeat: 1,
    };
    let got = poll(&s, &grant("granted", &[&addr]), &guest).await.unwrap();
    assert_eq!(got.events[0].title.as_deref(), Some("status 200"));
    assert_eq!(got.events[0].content, "hello");
    let seen = seen.lock().unwrap();
    assert!(
        seen[0].starts_with("POST /items?x=1 HTTP/1.1"),
        "{}",
        seen[0]
    );
    assert!(seen[0].contains("x-test: yes"), "{}", seen[0]);
    assert!(seen[0].ends_with("payload"), "{}", seen[0]);
}

#[tokio::test]
async fn a_host_that_is_not_granted_is_never_called() {
    let (addr, seen) = server(|_| http("200 OK", "", "secret page")).await;
    let s = sandbox(small());
    // Another port of the same host is another grant.
    let g = grant("not-granted", &["api.example.com", "127.0.0.1:1"]);
    let err = poll(&s, &g, &get(&format!("http://{addr}/")))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("not granted"), "{err}");
    let err = poll(&s, &g, &get("https://evil.example/"))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("evil.example is not granted"),
        "{err}"
    );
    assert!(
        seen.lock().unwrap().is_empty(),
        "no request left the sandbox"
    );
}

#[tokio::test]
async fn plain_http_is_refused() {
    // To a host that is not loopback, even when it is granted.
    let s = sandbox(small());
    let g = grant("plain", &["api.example.com"]);
    let err = poll(&s, &g, &get("http://api.example.com/"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("plain http is refused"), "{err}");

    // To loopback, when the host config does not allow it (the default).
    let (addr, seen) = server(|_| http("200 OK", "", "x")).await;
    let strict = Sandbox::new(SandboxConfig::default(), Arc::new(MapSecrets::default())).unwrap();
    let g = grant("plain", &[&addr]);
    let err = poll(&strict, &g, &get(&format!("http://{addr}/")))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("plain http is refused"), "{err}");
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_redirect_comes_back_and_is_not_followed() {
    let (target, target_seen) = server(|_| http("200 OK", "", "inner page")).await;
    let to = target.clone();
    let (addr, _) = server(move |_| {
        http(
            "302 Found",
            &format!("location: http://{to}/inner\r\n"),
            "moved",
        )
    })
    .await;
    let s = sandbox(small());
    // Both hosts are granted: the guest still gets the 3xx.
    let g = grant("redirect", &[&addr, &target]);
    let got = poll(&s, &g, &get(&format!("http://{addr}/")))
        .await
        .unwrap();
    assert_eq!(got.events[0].title.as_deref(), Some("status 302"));
    assert_eq!(got.events[0].content, "moved");
    assert!(target_seen.lock().unwrap().is_empty(), "nobody followed it");
}

#[tokio::test]
async fn bad_methods_headers_and_user_info_are_refused() {
    let (addr, seen) = server(|_| http("200 OK", "", "x")).await;
    let s = sandbox(small());
    let g = grant("bad-request", &[&addr]);
    let with = |method: &str, header: Option<(&str, &str)>, url: String| Guest::Fetch {
        method: method.into(),
        url,
        headers: header
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        body: None,
        repeat: 1,
    };
    let url = format!("http://{addr}/");
    for (guest, want) in [
        (with("CONNECT", None, url.clone()), "method"),
        (
            with("GET", Some(("Host", "inner.example")), url.clone()),
            "header host",
        ),
        (
            with("GET", Some(("Transfer-Encoding", "chunked")), url.clone()),
            "header transfer-encoding",
        ),
        (
            with("GET", Some(("X-A", "a\r\nX-B: b")), url.clone()),
            "value of the header",
        ),
        (
            with("GET", None, format!("http://user:pw@{addr}/")),
            "user name",
        ),
        (
            // More than the header map of the HTTP client can hold.
            Guest::Fetch {
                method: "GET".into(),
                url: url.clone(),
                headers: vec![("a".into(), String::new()); 40_000],
                body: None,
                repeat: 1,
            },
            "40000 headers",
        ),
    ] {
        let err = poll(&s, &g, &guest).await.unwrap_err().to_string();
        assert!(err.contains(want), "{want}: {err}");
    }
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn request_and_response_caps() {
    let (addr, seen) = server(|head| {
        if head.starts_with("GET /chunked") {
            // No content-length: the cap must count the bytes that arrive.
            let body = "x".repeat(5000);
            format!("HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n{body}").into_bytes()
        } else {
            http("200 OK", "", &"x".repeat(5000))
        }
    })
    .await;
    let s = sandbox(Limits {
        max_response_bytes: 4999,
        max_request_bytes: 10,
        max_requests: 3,
        ..small()
    });
    let g = grant("caps", &[&addr]);
    for path in ["/", "/chunked"] {
        let err = poll(&s, &g, &get(&format!("http://{addr}{path}")))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("larger than 4999"),
            "{path}: {err}"
        );
    }

    let before = seen.lock().unwrap().len();
    let big = Guest::Fetch {
        method: "POST".into(),
        url: format!("http://{addr}/"),
        headers: vec![],
        body: Some(vec![b'x'; 11]),
        repeat: 1,
    };
    let err = poll(&s, &g, &big).await.unwrap_err();
    assert!(
        err.to_string().contains("request body has 11 bytes"),
        "{err}"
    );
    assert_eq!(
        seen.lock().unwrap().len(),
        before,
        "the large body was not sent"
    );

    // The limit for the body has no way around it through the URL or the
    // headers.
    let long = "x".repeat(40_000);
    for (path, headers) in [
        (long.repeat(2), vec![]),
        (String::new(), vec![("X-A", &long), ("X-B", &long)]),
        (long.clone(), vec![("X-A", &long)]),
    ] {
        let big = Guest::Fetch {
            method: "GET".into(),
            url: format!("http://{addr}/{path}"),
            headers: headers
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            body: None,
            repeat: 1,
        };
        let err = poll(&s, &g, &big).await.unwrap_err();
        assert!(err.to_string().contains("the limit is 65536"), "{err}");
    }
    assert_eq!(seen.lock().unwrap().len(), before, "nothing was sent");

    // The same sandbox with a normal answer: 3 requests pass, the 4th not.
    let (addr, seen) = server(|_| http("200 OK", "", "ok")).await;
    let g = grant("caps", &[&addr]);
    let many = |repeat| Guest::Fetch {
        method: "GET".into(),
        url: format!("http://{addr}/"),
        headers: vec![],
        body: None,
        repeat,
    };
    poll(&s, &g, &many(3)).await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 3);
    let err = poll(&s, &g, &many(4)).await.unwrap_err();
    assert!(err.to_string().contains("limit of 3 requests"), "{err}");
    assert_eq!(seen.lock().unwrap().len(), 6);
}

// ----------------------------------------------------- secrets, config, log

#[tokio::test]
async fn only_granted_secrets() {
    let s = sandbox(small());
    let g = grant("secrets", &[]);
    let got = poll(&s, &g, &Guest::Secret("API_TOKEN".into()))
        .await
        .unwrap();
    assert_eq!(got.events[0].content, secret_value());
    // The source has it, the grant does not.
    let err = poll(&s, &g, &Guest::Secret("OTHER".into()))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("OTHER is not granted"), "{err}");
    assert!(!err.contains("other-value"), "{err}");
    // Granted, but nobody set it.
    let mut g = grant("secrets", &[]);
    g.secrets.push("UNSET".into());
    let err = poll(&s, &g, &Guest::Secret("UNSET".into()))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("is not set"), "{err}");
}

#[tokio::test]
async fn a_secret_value_never_reaches_a_log_or_an_error() {
    record_logs();
    let s = sandbox(small());
    let g = grant("leaky", &[]);
    let err = poll(&s, &g, &Guest::Leak("API_TOKEN".into()))
        .await
        .unwrap_err()
        .to_string();
    assert!(!err.contains(&secret_value()), "{err}");
    assert!(err.contains("[secret API_TOKEN]"), "{err}");
    let log = logs_of("leaky").join("\n");
    assert!(log.contains("[secret API_TOKEN]"), "{log}");
    assert!(!log.contains(&secret_value()), "{log}");

    let g = grant("leaky-print", &[]);
    poll(&s, &g, &Guest::PrintSecret("API_TOKEN".into()))
        .await
        .unwrap();
    let log = logs_of("leaky-print").join("\n");
    assert!(log.contains("[secret API_TOKEN]"), "{log}");
    // Not in a line of a library either, at the level debug.
    assert!(!all_logs().contains(&secret_value()));
}

#[tokio::test]
async fn a_secret_in_an_event_field_never_reaches_an_error() {
    // The errors about bad events repeat the id.
    let s = sandbox(Limits {
        max_event_bytes: 10,
        ..small()
    });
    let mut g = grant("leaky-id", &[]);
    let guest = Guest::SecretId("API_TOKEN".into());
    let too_large = format!("{:?}", poll(&s, &g, &guest).await.unwrap());
    assert!(too_large.contains("the limit is 10"), "{too_large}");
    g.data_types = vec![EventKind::Doc];
    let undeclared = poll(&s, &g, &guest).await.unwrap_err().to_string();
    for err in [too_large, undeclared] {
        assert!(!err.contains(&secret_value()), "{err}");
        assert!(err.contains("[secret API_TOKEN]"), "{err}");
    }
    // The runner makes texts too. It gets what it needs to clean them.
    let batch = poll(&sandbox(small()), &grant("leaky-id", &[]), &guest)
        .await
        .unwrap();
    assert_eq!(
        batch.secrets.clean(&batch.events[0].id),
        "[secret API_TOKEN]"
    );
    assert!(!format!("{:?}", batch.secrets).contains(&secret_value()));
}

#[tokio::test]
async fn a_guest_cannot_forge_lines_of_the_log() {
    record_logs();
    let s = sandbox(small());
    let forged = "ok\n2026-12-05T10:00:00Z  INFO forged connector=forger stop is off\r\u{1b}[2K";
    let g = grant("forger", &[]);
    let log = Guest::Log {
        lines: 1,
        message: forged.into(),
    };
    poll(&s, &g, &log).await.unwrap();
    poll(&s, &g, &Guest::Print(forged.into())).await.unwrap();
    let error = Guest::Script {
        entries: vec![],
        default: Err(forged.into()),
        reply: None,
    };
    let err = poll(&s, &g, &error).await.unwrap_err().to_string();
    assert!(!err.contains(char::is_control), "{err:?}");
    // One line for the log call, two for what it printed: each one says that
    // it comes from this connector.
    let lines = logs_of("forger");
    assert_eq!(lines.len(), 3, "{lines:?}");
    for line in lines {
        assert!(line.contains("ygg_connect::sandbox"), "{line}");
        assert!(!line.contains('\u{1b}'), "{line}");
    }
}

#[tokio::test]
async fn config_comes_from_the_grant() {
    let s = sandbox(small());
    let got = poll(&s, &grant("config", &[]), &Guest::Config)
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_str(&got.events[0].content).unwrap();
    assert_eq!(v, json!({ "room": "ops" }));
}

#[tokio::test]
async fn log_lines_are_capped() {
    record_logs();
    let s = sandbox(Limits {
        max_log_lines: 5,
        max_log_bytes: 20,
        ..small()
    });
    let guest = Guest::Log {
        lines: 100,
        message: format!("start-{}-end", "z".repeat(100)),
    };
    poll(&s, &grant("chatty", &[]), &guest).await.unwrap();
    let lines = logs_of("chatty");
    assert_eq!(lines.len(), 5, "{lines:?}");
    assert!(lines[0].contains("start-zzzzzzzzzzzzzz..."), "{}", lines[0]);
    assert!(!lines.join("").contains("-end"));
    assert!(lines[4].contains("log limit reached"), "{}", lines[4]);
}

// ---------------------------------------------------------------------- WASI

#[tokio::test]
async fn wasi_gives_nothing() {
    let s = sandbox(small());
    poll(&s, &grant("probe", &[]), &Guest::WasiProbe)
        .await
        .unwrap();
}

#[tokio::test]
async fn wasi_http_is_not_linked() {
    let s = sandbox(small());
    let err = poll(&s, &grant("wasi-http", &[]), &Guest::WasiHttp)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("wasi:http/outgoing-handler"),
        "{err}"
    );
}

#[tokio::test]
async fn stdout_goes_to_the_log_with_a_cap() {
    record_logs();
    let s = sandbox(Limits {
        max_stdio_bytes: 12,
        ..small()
    });
    poll(
        &s,
        &grant("printer", &[]),
        &Guest::Print("hello stdout and more".into()),
    )
    .await
    .unwrap();
    let lines = logs_of("printer");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains(": hello stdout connector="),
        "{}",
        lines[0]
    );
}

// ------------------------------------------------------------ events and traps

#[tokio::test]
async fn too_many_events_are_refused_and_too_large_ones_are_left_out() {
    let s = sandbox(Limits {
        max_events: 3,
        max_event_bytes: 100,
        ..small()
    });
    let g = grant("many", &[]);
    let batch = |n: usize, text: &str| {
        Guest::fixed(GBatch {
            events: (0..n)
                .map(|i| GEvent::chat(&format!("e-{i}"), text))
                .collect(),
            ..Default::default()
        })
    };
    assert_eq!(poll(&s, &g, &batch(3, "ok")).await.unwrap().events.len(), 3);
    let err = poll(&s, &g, &batch(4, "ok")).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("4 events in one answer; the limit is 3"),
        "{err}"
    );
    // One item that is too large does not hold up the others.
    let mixed = Guest::fixed(GBatch {
        events: vec![
            GEvent::chat("e-0", "ok"),
            GEvent::chat("e-1", &"x".repeat(100)),
            GEvent::chat("e-2", "ok"),
        ],
        cursor: Some("next".into()),
        ..Default::default()
    });
    let got = poll(&s, &g, &mixed).await.unwrap();
    let ids: Vec<&str> = got.events.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["e-0", "e-2"]);
    assert_eq!(got.cursor.as_deref(), Some("next"));
    let (id, reason) = &got.refused[0];
    assert_eq!((got.refused.len(), id.as_str()), (1, "e-1"));
    assert!(reason.contains("the limit is 100"), "{reason}");
}

#[tokio::test]
async fn a_kind_that_the_manifest_does_not_declare_is_refused() {
    let s = sandbox(small());
    let mut event = GEvent::chat("mail-1", "x");
    event.kind = 6;
    let guest = Guest::fixed(GBatch {
        events: vec![event],
        ..Default::default()
    });
    let err = poll(&s, &grant("kinds", &[]), &guest).await.unwrap_err();
    assert!(matches!(err, Error::Denied(_)), "{err}");
    assert!(err.to_string().contains("does not declare"), "{err}");
}

#[tokio::test]
async fn a_huge_cursor_is_refused() {
    let s = sandbox(small());
    let guest = Guest::fixed(GBatch {
        cursor: Some("c".repeat(ygg_connect::sandbox::MAX_CURSOR_BYTES + 1)),
        ..Default::default()
    });
    let err = poll(&s, &grant("cursor", &[]), &guest).await.unwrap_err();
    assert!(err.to_string().contains("cursor is larger"), "{err}");
}

#[tokio::test]
async fn a_trap_is_an_error_and_the_next_call_starts_fresh() {
    let s = sandbox(small());
    let err = poll(&s, &grant("trap", &[]), &Guest::Trap)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::External(_)), "{err}");
    assert!(err.to_string().contains("unreachable"), "{err}");
    // The host still works.
    poll(&s, &grant("trap", &[]), &Guest::Config).await.unwrap();
}

#[tokio::test]
async fn webhook_calls_and_replies() {
    let s = sandbox(small());
    let g = grant("hook", &[]);
    let reply = |status| Guest::Script {
        entries: vec![],
        default: Ok(GBatch::default()),
        reply: Some(GReply {
            status,
            content_type: Some("text/plain".into()),
            echo: true,
            events: vec![GEvent::chat("h-1", "from a webhook")],
        }),
    };
    let call = WebhookCall {
        method: "POST".into(),
        query: "a=1".into(),
        headers: vec![("x-signature".into(), "abc".into())],
        body: b"challenge-123".to_vec(),
    };
    let run = async |guest: Guest| {
        let bytes = component(&guest);
        let c = s
            .compile(&ygg_connect::package::digest(&bytes), &bytes)
            .await
            .unwrap();
        s.webhook(&c, &g, call.clone()).await
    };
    let got = run(reply(202)).await.unwrap();
    assert_eq!(got.status, 202);
    assert_eq!(got.content_type.as_deref(), Some("text/plain"));
    assert_eq!(got.body.as_deref(), Some(b"challenge-123".as_slice()));
    assert_eq!(got.events[0].content, "from a webhook");
    // Not an HTTP status for an answer.
    for bad in [101, 999] {
        assert!(run(reply(bad)).await.is_err(), "{bad}");
    }
    // A guest that does not serve webhooks gives an error.
    assert!(run(Guest::fixed(GBatch::default())).await.is_err());
}
