//! The connectors in the `connectors/` folder, built with their real
//! toolchains, packed, signed and run by the real runner against a local
//! copy of the API that they read.
//!
//! The tests need tools that not every machine has. Without them they are
//! skipped, or fail when `YGG_REQUIRE_INTEGRATION=1` is set.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use common::world::{Slots, engine, take};
use common::{Seen, http, server, skipped};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use ygg_connect::package::{self, generate_key, pack, sign};
use ygg_connect::{Connect, ConnectConfig, Manifest, RunState};
use ygg_core::event::{Event, EventKind};
use ygg_core::ports::ManualClock;
use ygg_engine::{Actor, Engine, default_seed};
use ygg_queue::EmbeddedQueue;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A server with one connector that is packed, signed and allowed.
struct World {
    engine: Arc<Engine>,
    queue: Arc<EmbeddedQueue>,
    clock: Arc<ManualClock>,
    connect: Connect,
    name: String,
    _dir: tempfile::TempDir,
}

impl World {
    async fn new(
        folder: &str,
        component: &[u8],
        hosts: &[&str],
        secrets: &[(&str, &str)],
        config: Value,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let manifest = root().join("connectors").join(folder).join("manifest.json");
        let manifest: Manifest = serde_json::from_slice(&std::fs::read(manifest).unwrap()).unwrap();
        let file = pack(component, &manifest).unwrap();
        for sub in ["packages", "secrets"] {
            std::fs::create_dir(dir.path().join(sub)).unwrap();
        }
        std::fs::write(dir.path().join("packages/connector.wasm"), &file).unwrap();
        for (name, value) in secrets {
            std::fs::write(dir.path().join("secrets").join(name), value).unwrap();
        }
        let key = generate_key().unwrap();
        let sha256 = package::digest(&file);
        let entry = json!({
            "name": manifest.name,
            "version": manifest.version,
            "tier": "community",
            "signature": sign(&key.secret, &sha256).unwrap(),
            "sha256": sha256,
            "publisher_key": key.public,
            "hosts": hosts,
            "secrets": secrets.iter().map(|(n, _)| n).collect::<Vec<_>>(),
            "poll_seconds": 60,
            "config": config,
        });
        let Slots {
            engine,
            queue,
            clock,
            ..
        } = engine(dir.path());
        let policy = json!({ "connectors": [entry] }).to_string();
        engine
            .init_repo_with(
                "Acme",
                default_seed(),
                &[("connectors".to_string(), policy)].into(),
            )
            .await
            .unwrap();
        let mut config: ConnectConfig = serde_json::from_value(json!({
            "packages": "packages",
            "secrets": { "dir": "secrets" },
            "allow_http_loopback": true,
        }))
        .unwrap();
        config.resolve_paths(dir.path());
        Self {
            connect: Connect::new(engine.clone(), config).unwrap(),
            name: manifest.name,
            engine,
            queue,
            clock,
            _dir: dir,
        }
    }

    /// One pass when the connector is due again. It must work.
    async fn poll(&self) -> Vec<Event> {
        self.clock.advance(chrono::Duration::seconds(60));
        let report = self.connect.cycle().await;
        assert_eq!(report.connectors.len(), 1, "{report:?}");
        assert_eq!(report.connectors[0].error, None);
        assert_eq!(report.connectors[0].refused_events, 0);
        let state = self.connect.runner().state(&self.name).await.unwrap();
        assert_eq!(state.unwrap().state, RunState::Ok);
        take(&self.queue).await
    }

    async fn map(&self, id: &str, person: &str) {
        let admin = Actor::system("admin");
        self.engine
            .map_identity(&admin, &self.name, id, person)
            .await
            .unwrap();
    }
}

/// The query of a request line, as pairs.
fn query(head: &str) -> std::collections::BTreeMap<String, String> {
    let target = head.split(' ').nth(1).unwrap();
    let url = format!("http://localhost{target}");
    ygg_http::reqwest::Url::parse(&url)
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect()
}

fn count(seen: &Seen) -> usize {
    seen.lock().unwrap().len()
}

fn ids(events: &[Event]) -> Vec<&str> {
    events.iter().map(|e| e.id.as_str()).collect()
}

// ------------------------------------------------------------------- Python

/// Build the Python connector. `None` when the tool is not here.
fn build_python() -> Option<Vec<u8>> {
    let version = Command::new("componentize-py").arg("--version").output();
    if !version.is_ok_and(|v| v.status.success()) {
        skipped("componentize-py is not installed");
        return None;
    }
    let out = tempfile::tempdir().unwrap();
    // A copy, so that the build leaves nothing in the source folder.
    let source = root().join("connectors/example-python/app.py");
    std::fs::copy(source, out.path().join("app.py")).unwrap();
    let guest = out.path().join("guest.wasm");
    let built = Command::new("componentize-py")
        .arg("-d")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("wit"))
        .args(["-w", "connector", "componentize", "app", "-o"])
        .arg(&guest)
        .current_dir(out.path())
        .output()
        .unwrap();
    assert!(
        built.status.success(),
        "componentize-py: {}",
        String::from_utf8_lossy(&built.stderr)
    );
    Some(std::fs::read(guest).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_python_example_polls_and_takes_webhooks() {
    let Some(component) = build_python() else {
        return;
    };
    let token = ["example", "api", "value"].join("-");
    let hook_secret = ["example", "hook", "value"].join("-");
    let want = format!("authorization: bearer {token}");
    let (addr, seen) = server(move |head| {
        if !head.to_lowercase().contains(&want) {
            return http("401 Unauthorized", "", "");
        }
        let item = |n: u32, text: &str| {
            json!({
                "id": n, "type": "ticket", "created_at": "2026-12-05T10:00:00Z",
                "author": "u-7", "title": format!("Ticket {n}"), "text": text,
                "url": format!("https://api.example.com/items/{n}"),
            })
        };
        let answer = match query(head).get("after").map(String::as_str) {
            None => json!({
                "items": [
                    item(1, "We decided to set the payment API timeout to 10s because slow calls blocked the queue."),
                    item(2, "タイムアウトは10秒にします。"),
                ],
                "next": "after 2&x=1", "more": true,
            }),
            Some("after 2&x=1") => json!({ "items": [item(3, "Third.")], "next": "3", "more": false }),
            Some("3") => json!({ "items": [], "next": null, "more": false }),
            Some(other) => panic!("cursor {other:?}"),
        };
        http("200 OK", "content-type: application/json\r\n", &answer.to_string())
    })
    .await;
    let w = World::new(
        "example-python",
        &component,
        &[&addr],
        &[
            ("EXAMPLE_API_TOKEN", &token),
            ("EXAMPLE_WEBHOOK_SECRET", &hook_secret),
        ],
        json!({ "base_url": format!("http://{addr}"), "team": "payments" }),
    )
    .await;
    w.map("u-7", "emp-7").await;

    // The first pass reads two pages, the second one starts at the cursor.
    let events = w.poll().await;
    assert_eq!(ids(&events), ["1", "2", "3"]);
    let e = &events[1];
    assert_eq!(
        (e.source.as_str(), e.kind),
        ("example-python", EventKind::Ticket)
    );
    assert_eq!(e.content, "タイムアウトは10秒にします。");
    assert_eq!(e.people, ["emp-7"]);
    assert_eq!(e.team.as_deref(), Some("payments"));
    assert_eq!(e.links[0].target, "https://api.example.com/items/2");
    assert_eq!(count(&seen), 2);
    assert!(w.poll().await.is_empty());
    assert_eq!(count(&seen), 3);

    // Webhooks over real HTTP.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/connectors/example-python/webhook",
        listener.local_addr().unwrap()
    );
    let router = w.connect.router();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = ygg_http::client(Duration::from_secs(60));
    let post = async |body: Value, secret: &str| {
        let body = body.to_string();
        let mut mac = <Hmac<sha2::Sha256> as KeyInit>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(body.as_bytes());
        let reply = client
            .post(&url)
            .header(
                "X-Example-Signature",
                hex::encode(mac.finalize().into_bytes()),
            )
            .body(body)
            .send()
            .await
            .unwrap();
        (reply.status().as_u16(), reply.text().await.unwrap())
    };
    let item = json!({ "item": {
        "id": "hook-1", "type": "doc", "created_at": "2026-12-06T10:00:00Z", "text": "Pushed.",
    }});
    let (status, text) = post(item.clone(), "wrong").await;
    assert_eq!((status, text.as_str()), (401, "bad signature"));
    assert!(take(&w.queue).await.is_empty());
    let (status, text) = post(json!({ "challenge": "abc" }), &hook_secret).await;
    assert_eq!((status, text.as_str()), (200, "abc"));
    assert_eq!(post(item, &hook_secret).await.0, 200);
    let events = take(&w.queue).await;
    assert_eq!(ids(&events), ["hook-1"]);
    assert_eq!(events[0].kind, EventKind::Doc);
}

// --------------------------------------------------------------- github-prs

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_github_connector_reads_merged_pull_requests() {
    const VARIABLE: &str = "YGG_TEST_GUEST_GITHUB_PRS";
    let Some(path) = std::env::var_os(VARIABLE).filter(|p| !p.is_empty()) else {
        return skipped(&format!("{VARIABLE} is not set"));
    };
    // `cargo test` runs in the crate folder; the path can be relative to the root.
    let component = std::fs::read(root().join(path)).unwrap();
    let token = ["example", "github", "value"].join("-");
    let want = format!("authorization: bearer {token}");
    let (addr, seen) = server(move |head| {
        let lower = head.to_lowercase();
        if !lower.contains(&want) || !lower.contains("user-agent: ") {
            return http("403 Forbidden", "", "");
        }
        assert!(
            head.starts_with("GET /repos/acme/payments/pulls?"),
            "{head}"
        );
        let q = query(head);
        assert_eq!(
            (
                q["state"].as_str(),
                q["sort"].as_str(),
                q["direction"].as_str()
            ),
            ("closed", "updated", "desc")
        );
        let (page, per_page): (usize, usize) =
            (q["page"].parse().unwrap(), q["per_page"].parse().unwrap());
        let list: Vec<Value> = (1..=5)
            .rev()
            .map(|n| {
                let at = format!("2026-12-0{n}T10:00:00Z");
                json!({
                    "number": n, "title": format!("Change {n}"),
                    "body": "<!-- template -->Because slow calls blocked the queue. 日本語",
                    "html_url": format!("https://github.com/acme/payments/pull/{n}"),
                    "updated_at": at, "merged_at": if n == 3 { None } else { Some(at.clone()) },
                    "user": { "login": "sam-example", "id": 1 }, "state": "closed",
                })
            })
            .skip((page - 1) * per_page)
            .take(per_page)
            .collect();
        http(
            "200 OK",
            "content-type: application/json\r\n",
            &Value::Array(list).to_string(),
        )
    })
    .await;
    let w = World::new(
        "github-prs",
        &component,
        &[&addr],
        &[("GITHUB_TOKEN", &token)],
        json!({
            "repository": "acme/payments", "team": "payments", "per_page": 2,
            "api_url": format!("http://{addr}"),
        }),
    )
    .await;
    w.map("sam-example", "emp-7").await;
    let events = w.poll().await;
    assert_eq!(
        ids(&events),
        [
            "acme/payments#5",
            "acme/payments#4",
            "acme/payments#2",
            "acme/payments#1"
        ]
    );
    let e = &events[0];
    assert_eq!((e.source.as_str(), e.kind), ("github-prs", EventKind::Code));
    assert_eq!(e.people, ["emp-7"]);
    assert_eq!(e.time.to_rfc3339(), "2026-12-05T10:00:00+00:00");
    assert_eq!(e.title.as_deref(), Some("Change 5"));
    assert_eq!(
        e.content,
        "Change 5\n\nBecause slow calls blocked the queue. 日本語"
    );
    assert_eq!(e.links[0].target, "https://github.com/acme/payments/pull/5");
    // Four pages: each one starts with the last pull request of the one before.
    assert_eq!(count(&seen), 4);
    // Nothing new: one more request, no event.
    assert!(w.poll().await.is_empty());
    assert_eq!(count(&seen), 5);
}
