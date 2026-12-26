//! The signed webhook receiver and the drop folders, end to end with a real
//! engine and real HTTP.

mod common;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::TimeDelta;
use common::flaky::Faults;
use common::world::{Notices, Slots, engine, take};
use common::{all_logs, record_logs};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use ygg_connect::receiver::signature;
use ygg_connect::{Connect, ConnectConfig, FolderReport, RunState};
use ygg_core::Error;
use ygg_core::event::{Event, EventKind};
use ygg_core::ids::sha256_hex;
use ygg_core::ports::{
    AuditQuery, Clock, ManualClock, Recording, SourceOutcome, Store, Transcriber, Transcript,
};
use ygg_engine::{Actor, CONNECTOR_STATE, Engine, FindOptions, default_seed};
use ygg_http::reqwest;
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

const DECISION: &str = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";

struct World {
    engine: Arc<Engine>,
    store: Arc<MemoryStore>,
    queue: Arc<EmbeddedQueue>,
    clock: Arc<ManualClock>,
    faults: Faults,
    notices: Arc<Notices>,
    dir: tempfile::TempDir,
}

/// The signing secret behind a variable of the test config.
fn secret(variable: &str) -> String {
    ["test", "signing", "value", variable].join("-")
}

impl World {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let Slots {
            engine,
            store,
            queue,
            clock,
            faults,
            notices,
        } = engine(dir.path());
        engine.init_repo("Acme", default_seed()).await.unwrap();
        std::fs::create_dir(dir.path().join("drop")).unwrap();
        Self {
            engine,
            store,
            queue,
            clock,
            faults,
            notices,
            dir,
        }
    }

    fn drop_dir(&self) -> PathBuf {
        self.dir.path().join("drop")
    }

    fn put(&self, name: &str, content: impl AsRef<[u8]>) {
        std::fs::write(self.drop_dir().join(name), content).unwrap();
    }

    fn connect(&self, config: Value) -> Connect {
        self.try_connect(config).unwrap()
    }

    fn try_connect(&self, config: Value) -> ygg_core::Result<Connect> {
        let mut config: ConnectConfig = serde_json::from_value(config).unwrap();
        config.resolve_paths(self.dir.path());
        std::fs::create_dir_all(&config.packages).unwrap();
        let env = |name: &str| (!name.starts_with("UNSET")).then(|| secret(name));
        Connect::with_env(self.engine.clone(), config, env)
    }

    /// One drop folder that takes files at once, with more settings.
    fn folder(&self, more: Value) -> Connect {
        let mut folder = json!({ "source": "notes", "path": "drop", "settle_seconds": 0 });
        for (k, v) in more.as_object().unwrap() {
            folder[k] = v.clone();
        }
        self.connect(json!({ "folders": [folder] }))
    }

    async fn take(&self) -> Vec<Event> {
        take(&self.queue).await
    }

    async fn state(&self, key: &str) -> Value {
        let row = self.store.kv_get(CONNECTOR_STATE, key).await.unwrap();
        row.unwrap_or_default()
    }

    async fn stop(&self, on: bool) {
        let admin = Actor::system("admin");
        self.engine
            .emergency_stop(&admin, "ingest", on, "test")
            .await
            .unwrap();
    }

    fn now(&self) -> i64 {
        self.clock.now().timestamp()
    }
}

fn names(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir)
        .map(|l| {
            l.map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    out.sort();
    out
}

async fn pass(c: &Connect) -> FolderReport {
    c.cycle().await.folders.remove(0)
}

struct Api {
    url: String,
    client: reqwest::Client,
}

impl Api {
    async fn new(router: axum::Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            url,
            client: ygg_http::client(Duration::from_secs(20)),
        }
    }

    async fn send(
        &self,
        source: &str,
        headers: &[(&str, String)],
        body: impl Into<reqwest::Body>,
    ) -> (u16, Value) {
        let mut request = self
            .client
            .post(format!("{}/ingest/{source}", self.url))
            .body(body);
        for (k, v) in headers {
            request = request.header(*k, v);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or_default())
    }

    /// A request that is signed the right way.
    async fn signed(&self, source: &str, variable: &str, at: i64, body: &str) -> (u16, Value) {
        let headers = [
            ("X-Ygg-Timestamp", at.to_string()),
            (
                "X-Ygg-Signature",
                signature(secret(variable).as_bytes(), at, body.as_bytes()),
            ),
        ];
        self.send(source, &headers, body.to_string()).await
    }
}

fn event(id: &str) -> Value {
    json!({ "id": id, "type": "ticket", "time": "2026-12-05T10:00:00Z", "content": DECISION })
}

fn tickets(more: Value) -> Value {
    let mut source = json!({ "source": "acme-tickets", "secret_env": ["A", "B"] });
    for (k, v) in more.as_object().unwrap() {
        source[k] = v.clone();
    }
    json!({ "webhooks": [source, { "source": "acme-hr", "secret_env": ["C"], "people": "mapped" }] })
}

// ----------------------------------------------------------------- webhooks

#[tokio::test]
async fn a_signed_call_becomes_a_pull_request() {
    let w = World::new().await;
    w.engine
        .map_identity(&Actor::system("admin"), "acme-tickets", "u-17", "emp-123")
        .await
        .unwrap();
    let c = w.connect(tickets(json!({ "team": "payments", "kind": "chat" })));
    let api = Api::new(c.router()).await;
    let body = json!({
        "id": 17, "time": "2026-12-05T10:00:00Z", "content": DECISION,
        "people": ["u-17", "sam@example.com"], "title": "Timeouts",
    });
    let (status, reply) = api
        .signed("acme-tickets", "A", w.now(), &body.to_string())
        .await;
    assert_eq!(status, 202, "{reply}");
    assert_eq!(reply, json!({ "accepted": ["acme-tickets:17"] }));

    let pending = w.queue_events().await;
    assert_eq!(pending.len(), 1);
    let e = &pending[0];
    assert_eq!(
        (e.key().as_str(), e.kind),
        ("acme-tickets:17", EventKind::Chat)
    );
    assert_eq!(e.team.as_deref(), Some("payments"));
    assert_eq!(e.submitted_by.as_deref(), Some("acme-tickets"));
    assert_eq!(e.people[0], "emp-123");
    assert!(e.people[1].starts_with("ext-"), "{:?}", e.people);

    let report = w.engine.run_pipeline().await.unwrap();
    assert_eq!(report.prs.len(), 1, "{report:?}");
    let open = w.engine.forge.open_prs().await.unwrap();
    assert_eq!(open.len(), 1);

    let state = w.state("webhook/acme-tickets").await;
    assert_eq!(
        (&state["state"], &state["events"]),
        (&json!("ok"), &json!(1))
    );
    let health = w.engine.health(&Actor::system("admin")).await.unwrap();
    assert!(health.connectors.contains_key("webhook/acme-tickets"));
}

impl World {
    /// What waits in the queue. The events stay there.
    async fn queue_events(&self) -> Vec<Event> {
        use ygg_core::ports::Queue;
        let mut out = Vec::new();
        for d in self.queue.pull(100, Duration::ZERO).await.unwrap() {
            out.push(serde_json::from_slice(&d.payload).unwrap());
            self.queue.nack(&d, Duration::ZERO).await.unwrap();
        }
        out
    }
}

#[tokio::test]
async fn only_a_good_signature_opens_the_door() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({})));
    let api = Api::new(c.router()).await;
    let (now, body) = (w.now(), event("a").to_string());
    let sig = |variable: &str, at: i64| signature(secret(variable).as_bytes(), at, body.as_bytes());
    let time = |v: String| ("X-Ygg-Timestamp", v);
    let sign = |v: String| ("X-Ygg-Signature", v);
    let good = sig("A", now);
    let cases: Vec<(&str, Vec<(&str, String)>)> = vec![
        ("nothing", vec![]),
        ("no signature", vec![time(now.to_string())]),
        ("no timestamp", vec![sign(good.clone())]),
        (
            "another secret",
            vec![time(now.to_string()), sign(sig("C", now))],
        ),
        (
            "another time",
            vec![time((now - 1).to_string()), sign(good.clone())],
        ),
        (
            "no version",
            vec![time(now.to_string()), sign(good[3..].to_string())],
        ),
        (
            "cut off",
            vec![time(now.to_string()), sign(good[..20].to_string())],
        ),
        ("empty", vec![time(now.to_string()), sign("v1=".into())]),
        ("not hex", vec![time(now.to_string()), sign("v1=zz".into())]),
        (
            "two signatures",
            vec![
                time(now.to_string()),
                sign("v1=00".into()),
                sign(good.clone()),
            ],
        ),
        (
            "a signed time",
            vec![time(format!("+{now}")), sign(good.clone())],
        ),
        (
            "too old",
            vec![time((now - 301).to_string()), sign(sig("A", now - 301))],
        ),
        (
            "too new",
            vec![time((now + 301).to_string()), sign(sig("A", now + 301))],
        ),
    ];
    for (what, headers) in cases {
        let (status, reply) = api.send("acme-tickets", &headers, body.clone()).await;
        assert_eq!(status, 401, "{what}: {reply}");
    }
    // The signature belongs to this body.
    let headers = [time(now.to_string()), sign(good.clone())];
    let (status, _) = api
        .send("acme-tickets", &headers, event("b").to_string())
        .await;
    assert_eq!(status, 401);
    // The secret belongs to this source.
    let (status, _) = api.send("acme-hr", &headers, body.clone()).await;
    assert_eq!(status, 401);
    let (status, _) = api.send("nobody", &headers, body.clone()).await;
    assert_eq!(status, 404);
    assert!(w.take().await.is_empty());

    // It is on record, once and not for each call, and without a secret.
    let audits = w
        .store
        .audit_query(&AuditQuery {
            action: Some("error.connector".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(audits.len(), 2, "one per source: {audits:?}");
    let state = w.state("webhook/acme-tickets").await;
    assert_eq!(state["state"], "ok", "strangers cannot make it look broken");
    assert!(state["last_error"].is_string());

    // Both secrets are good, and the edge of the window too.
    for (variable, at) in [("A", now), ("B", now), ("A", now - 300), ("A", now + 300)] {
        let (status, _) = api.signed("acme-tickets", variable, at, &body).await;
        assert_eq!(status, 202, "{variable} {at}");
    }
    assert_eq!(w.take().await.len(), 1, "repeats are dropped");
}

#[tokio::test]
async fn an_old_request_cannot_be_sent_again() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({ "window_seconds": 60 })));
    let api = Api::new(c.router()).await;
    let (at, body) = (w.now(), event("a").to_string());
    assert_eq!(api.signed("acme-tickets", "A", at, &body).await.0, 202);
    assert_eq!(api.signed("acme-tickets", "A", at, &body).await.0, 202);
    w.clock.advance(chrono::Duration::seconds(61));
    let (status, reply) = api.signed("acme-tickets", "A", at, &body).await;
    assert_eq!(status, 401);
    assert!(reply["error"].as_str().unwrap().contains("time window"));
    assert_eq!(w.take().await.len(), 1);
}

#[tokio::test]
async fn a_list_is_taken_whole_or_not_at_all() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({ "max_events": 3 })));
    let api = Api::new(c.router()).await;
    let post = async |source: &str, variable: &str, body: Value| {
        api.signed(source, variable, w.now(), &body.to_string())
            .await
    };
    let with = |id: &str, key: &str, value: Value| {
        let mut e = event(id);
        e[key] = value;
        e
    };
    for (bad, want) in [
        (
            with("b", "source", json!("acme-hr")),
            "names another source",
        ),
        (with("b", "time", json!("soon")), "RFC 3339"),
        (with("b", "content", json!("  ")), "content is empty"),
        (with("b", "content", json!("x".repeat(1_000_001))), "larger"),
        (with("b", "type", json!("gossip")), "`type` is not one of"),
        (with("b", "team", json!("A B")), "team"),
        (with("b", "links", json!([{ "source": "x:1" }])), "reserved"),
        (
            with(
                "b",
                "hints",
                json!({ "action": "confirm", "card": "dc-2026-12-05-abc" }),
            ),
            "only a person can confirm",
        ),
        (
            with("b", "hints", json!({ "owner": "sam@example.com" })),
            "hints.owner",
        ),
        (with("a", "content", json!("again")), "twice"),
        (json!("text"), "map of fields"),
    ] {
        let (status, reply) = post("acme-tickets", "A", json!([event("a"), bad])).await;
        assert_eq!(status, 422, "{reply}");
        assert_eq!(reply["index"], 1, "{reply}");
        assert!(reply["reason"].as_str().unwrap().contains(want), "{reply}");
    }
    let (status, reply) = api.signed("acme-tickets", "A", w.now(), "{ not json").await;
    assert_eq!((status, reply.get("index")), (422, None), "{reply}");
    let many = json!([event("a"), event("b"), event("c"), event("d")]);
    assert_eq!(post("acme-tickets", "A", many).await.0, 413);
    assert!(w.take().await.is_empty(), "nothing of all this was taken");

    // A source can name itself.
    let good = json!([with("a", "source", json!("acme-tickets")), event("b")]);
    let (status, reply) = post("acme-tickets", "A", good).await;
    assert_eq!(status, 202);
    assert_eq!(
        reply["accepted"],
        json!(["acme-tickets:a", "acme-tickets:b"])
    );
    assert_eq!(post("acme-tickets", "A", json!([])).await.0, 202);

    // Mapped people are used as they are, but an address is never one.
    let hr = with("a", "people", json!(["emp-1", "emp-2", "emp-1"]));
    assert_eq!(post("acme-hr", "C", hr).await.0, 202);
    let bad = with("b", "people", json!(["sam@example.com"]));
    let (status, reply) = post("acme-hr", "C", bad).await;
    assert_eq!(status, 422);
    assert!(!reply.to_string().contains("sam@"), "{reply}");
    let events = w.take().await;
    assert_eq!(events.len(), 3);
    assert_eq!(events[2].people, ["emp-1", "emp-2"]);
}

/// A link or a language code that is far too long says little. The text counts.
#[tokio::test]
async fn an_event_goes_on_without_a_link_that_is_too_long() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({})));
    let api = Api::new(c.router()).await;
    let mut e = event("a");
    e["lang"] = json!("e".repeat(500));
    e["links"] = json!([
        { "document": format!("https://docs.example/{}", "a".repeat(10_000)) },
        { "ticket": "https://tickets.example/a" },
    ]);
    let (status, reply) = api
        .signed("acme-tickets", "A", w.now(), &e.to_string())
        .await;
    assert_eq!(status, 202, "{reply}");
    let taken = w.take().await.remove(0);
    // As without a code: the text says which language it is.
    assert_eq!(taken.lang.as_deref(), Some("en"));
    let links: Vec<_> = taken.links.iter().map(|l| l.target.as_str()).collect();
    assert_eq!(links, ["https://tickets.example/a"]);
}

#[tokio::test]
async fn large_bodies_and_the_emergency_stop() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({ "max_body_bytes": 1000 })));
    let api = Api::new(c.router()).await;
    let mut big = event("a");
    big["content"] = json!("x".repeat(1000));
    let (status, _) = api
        .signed("acme-tickets", "A", w.now(), &big.to_string())
        .await;
    assert_eq!(status, 413);

    w.stop(true).await;
    let body = event("a").to_string();
    let (status, reply) = api.signed("acme-tickets", "A", w.now(), &body).await;
    assert_eq!(status, 503, "{reply}");
    // A stranger does not learn about the stop.
    assert_eq!(api.send("acme-tickets", &[], body.clone()).await.0, 401);
    w.stop(false).await;
    assert_eq!(api.signed("acme-tickets", "A", w.now(), &body).await.0, 202);
    assert_eq!(w.take().await.len(), 1);
}

#[tokio::test]
async fn signing_secrets_are_checked_at_the_start() {
    let w = World::new().await;
    let try_one = |hooks: Value| match w.try_connect(json!({ "webhooks": hooks })) {
        Ok(_) => String::new(),
        Err(e) => e.to_string(),
    };
    // One of two is enough.
    assert_eq!(
        try_one(json!([{ "source": "a", "secret_env": ["UNSET_1", "A"] }])),
        ""
    );
    // A single name is a list with one.
    assert_eq!(try_one(json!([{ "source": "a", "secret_env": "A" }])), "");
    let e = try_one(json!([{ "source": "a", "secret_env": ["UNSET_1", "UNSET_2"] }]));
    assert!(e.contains("UNSET_1") && e.contains("UNSET_2"), "{e}");
    let e = try_one(json!([{ "source": "a", "secret_env": [] }]));
    assert!(e.contains("one or two"), "{e}");
    let e = try_one(
        json!([{ "source": "a", "secret_env": ["A"] }, { "source": "b", "secret_env": ["A"] }]),
    );
    assert!(e.contains("also the secret of"), "{e}");
    assert!(!e.contains(&secret("A")), "{e}");

    let config = json!({ "webhooks": [{ "source": "a", "secret_env": ["A"] }] });
    let config: ConnectConfig = serde_json::from_value(config).unwrap();
    let short = Connect::with_env(w.engine.clone(), config, |_| Some("short".into()));
    let e = short.err().unwrap().to_string();
    assert!(e.contains("shorter than 16"), "{e}");
}

// ------------------------------------------------------------------ folders

#[tokio::test]
async fn a_dropped_file_becomes_a_pull_request() {
    let w = World::new().await;
    let c = w.folder(json!({ "team": "payments", "kind": "meeting" }));
    w.put("Timeouts 決定.md", DECISION);
    let written = w.clock.now() - TimeDelta::days(1);
    let file = w.drop_dir().join("Timeouts 決定.md");
    let file = std::fs::File::options().append(true).open(file).unwrap();
    file.set_modified(written.into()).unwrap();
    let report = pass(&c).await;
    assert_eq!((report.files, report.events), (1, 1), "{report:?}");
    let events = w.queue_events().await;
    let e = &events[0];
    assert_eq!(e.id, sha256_hex(DECISION));
    assert_eq!((e.source.as_str(), e.kind), ("notes", EventKind::Meeting));
    assert_eq!(e.title.as_deref(), Some("Timeouts 決定.md"));
    assert_eq!(e.team.as_deref(), Some("payments"));
    assert_eq!(e.time, written, "the time of the file");
    assert_eq!(names(&w.drop_dir()), ["done", "failed"]);
    assert_eq!(names(&w.drop_dir().join("done")), ["Timeouts 決定.md"]);

    let report = w.engine.run_pipeline().await.unwrap();
    assert_eq!(report.prs.len(), 1, "{report:?}");
    assert_eq!(w.engine.forge.open_prs().await.unwrap().len(), 1);
}

#[tokio::test]
async fn every_file_type() {
    let w = World::new().await;
    w.engine
        .map_identity(&Actor::system("admin"), "notes", "sam@example.com", "emp-7")
        .await
        .unwrap();
    let c = w.folder(json!({}));
    w.put("one.json", event("json-1").to_string());
    w.put(
        "two.JSON",
        json!([event("json-2"), event("json-3")]).to_string(),
    );
    w.put(
        "lines.jsonl",
        format!("{}\n\n{}\n", event("line-1"), event("line-2")),
    );
    w.put(
        "one.yaml",
        "id: yaml-1\ntime: 2026-12-05T10:00\ncontent: |\n  Wir nehmen zehn Sekunden.\nlinks:\n  - wiki: a/b\n",
    );
    w.put(
        "two.yml",
        "- { id: 2, time: 2026-12-05, type: chat, content: eins }\n- { id: 3, time: 2026-12-05, content: zwei }\n",
    );
    w.put(
        "mail.eml",
        "From: Sam <Sam@Example.com>\r\nTo: lee@example.com\r\nMessage-ID: <m-1@example.com>\r\nDate: Sat, 05 Dec 2026 10:00:00 +0000\r\nSubject: =?UTF-8?B?5rG65a6a?=\r\nContent-Type: text/plain; charset=windows-1251\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n=C4=E0, =E4=E5=F1=FF=F2=FC.\r\n",
    );
    w.put("plain.txt", "Text.");
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (7, 0), "{report:?}");
    assert_eq!(names(&w.drop_dir().join("failed")), [] as [&str; 0]);
    let mut events = w.take().await;
    events.sort_by(|a, b| a.id.cmp(&b.id));
    let ids: Vec<&str> = events.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(
        ids,
        [
            "2",
            "3",
            &sha256_hex("Text."),
            "json-1",
            "json-2",
            "json-3",
            "line-1",
            "line-2",
            "m-1@example.com",
            "yaml-1"
        ]
    );
    let get = |id: &str| events.iter().find(|e| e.id == id).unwrap();
    assert_eq!(get("2").kind, EventKind::Chat);
    assert_eq!(get("3").kind, EventKind::Doc);
    let mail = get("m-1@example.com");
    assert_eq!(mail.kind, EventKind::Email);
    assert_eq!(mail.title.as_deref(), Some("決定"));
    assert_eq!(mail.content.trim(), "Да, десять.");
    assert_eq!(mail.time.to_rfc3339(), "2026-12-05T10:00:00+00:00");
    assert_eq!(mail.people[0], "emp-7");
    assert!(mail.people[1].starts_with("ext-"), "{:?}", mail.people);
    let all = serde_json::to_string(&mail).unwrap().to_lowercase();
    assert!(!all.contains("sam@") && !all.contains("lee@"), "{all}");
}

/// A wrong clock, or a date on purpose. The event counts from the moment when
/// it came in, so a later update wins.
#[tokio::test]
async fn nothing_is_said_later_than_it_came_in() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    let mail = format!(
        "Message-ID: <m-1@example.com>\r\nDate: Fri, 1 Jan 2100 00:00:00 +0000\r\n\r\n{DECISION}\r\n"
    );
    w.put("a.eml", mail);
    let mut other = event("b");
    other["time"] = json!("2100-01-01T00:00:00Z");
    other["content"] = json!("Lunch is at noon.");
    w.put("b.json", other.to_string());
    let mut past = event("c");
    past["content"] = json!("Tea is at four.");
    w.put("c.json", past.to_string());
    assert_eq!(pass(&c).await.files, 3);
    for e in w.queue_events().await {
        let want = match e.id.as_str() {
            "c" => "2026-12-05T10:00:00+00:00",
            _ => "2026-12-10T09:00:00+00:00",
        };
        assert_eq!(e.time.to_rfc3339(), want, "{}", e.id);
    }

    let settle = async || {
        w.engine.run_pipeline().await.unwrap();
        w.engine.run_review().await.unwrap();
    };
    let card_of = async |key: &str| {
        let doc = w.store.get_source(key).await.unwrap().unwrap();
        let SourceOutcome::Carded { cards, .. } = doc.outcome else {
            panic!("{key}: {:?}", doc.outcome);
        };
        w.store.get_card(&cards[0]).await.unwrap().unwrap()
    };
    settle().await;
    let old = card_of("notes:m-1@example.com").await.content.id;
    w.clock.advance(TimeDelta::hours(1));
    let what = "The payment API timeout is 20s now.";
    let mut update = event("log-1");
    update["source"] = json!("harness");
    update["time"] = json!(w.clock.now());
    update["content"] = json!(what);
    update["hints"] = json!({ "action": "update", "card": old, "what": what });
    let update = serde_json::from_value(update).unwrap();
    let person = Actor::member("emp-1");
    let key = w.engine.submit(&person, update).await.unwrap();
    settle().await;
    let new = card_of(&key).await.pointer;
    assert_eq!((new.supersedes, new.superseded_by), (vec![old], None));
    let options = FindOptions::default();
    let found = w.engine.find(&person, "payment API timeout", &options);
    let found = found.await.unwrap().results;
    assert_eq!(found[0].what, what);
}

#[tokio::test]
async fn mapped_people_do_not_turn_mail_addresses_into_people() {
    let w = World::new().await;
    let c = w.folder(json!({ "people": "mapped" }));
    let mut one = event("a");
    one["people"] = json!(["emp-1"]);
    w.put("a.json", one.to_string());
    w.put("b.eml", "From: sam@example.com\r\n\r\nWe agreed.\r\n");
    assert_eq!(pass(&c).await.files, 2);
    let mut people: Vec<String> = w.take().await.into_iter().flat_map(|e| e.people).collect();
    people.sort();
    assert_eq!(people[0], "emp-1");
    assert!(people[1].starts_with("ext-"), "{people:?}");
}

#[tokio::test]
async fn the_same_file_twice_is_one_event() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    w.put("a.txt", "Same text.");
    pass(&c).await;
    w.put("a.txt", "Same text.");
    w.put("b.txt", "Same text.");
    assert_eq!(pass(&c).await.files, 2);
    let done = names(&w.drop_dir().join("done"));
    assert_eq!(done, ["a-2.txt", "a.txt", "b.txt"]);
    assert_eq!(w.take().await.len(), 1);
}

#[tokio::test]
async fn bad_files_go_to_failed_with_the_reason() {
    let w = World::new().await;
    let c = w.folder(json!({ "max_file_bytes": 2000, "on_success": "delete", "max_events": 2 }));
    let named =
        json!([event("a"), { "source": "other", "id": "b", "time": "2026-12-05", "content": "x" }]);
    w.put("named.json", named.to_string());
    w.put("lines.jsonl", format!("{}\n\n{{\"id\": 1}}\n", event("a")));
    w.put("broken.json", "{");
    w.put("broken.yaml", "a: [");
    w.put("big.txt", "x".repeat(2001));
    w.put("many.yaml", "[{}, {}, {}]");
    w.put("empty.txt", "");
    w.put("report.pdf", "%PDF");
    w.put("old.txt", b"\x8c\x88\x92\xe8");
    w.put("nothing.eml", "Subject: x\r\n\r\n");
    w.put("good.txt", "Good.");
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (1, 10), "{report:?}");
    // The good file is deleted by this config.
    assert_eq!(names(&w.drop_dir()), ["failed"]);
    let failed = w.drop_dir().join("failed");
    assert_eq!(names(&failed).len(), 20);
    for (name, want) in [
        ("named.json", "event 1: the event names another source"),
        ("lines.jsonl", "line 3: "),
        ("broken.json", "not JSON"),
        ("broken.yaml", "not YAML"),
        ("big.txt", "larger than 2000 bytes"),
        ("many.yaml", "more than 2 events"),
        ("empty.txt", "content is empty"),
        ("report.pdf", "file type is not known"),
        ("old.txt", "not UTF-8 text"),
        ("nothing.eml", "no text"),
    ] {
        assert!(failed.join(name).is_file(), "{name}");
        let reason = std::fs::read_to_string(failed.join(format!("{name}.error.txt"))).unwrap();
        assert!(reason.contains(want), "{name}: {reason}");
    }
    assert_eq!(w.take().await.len(), 1, "only the good file");
    // They are not tried again.
    assert_eq!(
        pass(&c).await,
        FolderReport {
            source: "notes".into(),
            ..Default::default()
        }
    );
    let health = w.engine.health(&Actor::system("admin")).await.unwrap();
    assert!(
        health
            .recent_errors
            .iter()
            .any(|e| e.action == "error.connector")
    );
    // One notice for all of them. An hour later there can be another one.
    let notices = w.notices.take();
    assert_eq!(notices.len(), 1);
    let want = "file_failed: The drop folder notes cannot use a file: ";
    assert!(notices[0].starts_with(want), "{notices:?}");
    for (seconds, more) in [(3599, 0), (1, 1)] {
        w.clock.advance(TimeDelta::seconds(seconds));
        w.put("empty.txt", "");
        assert_eq!(pass(&c).await.failed, 1);
        assert_eq!(w.notices.take().len(), more);
    }
}

/// What is in an event can be an address or a signed link. The log, the audit
/// log and the notices keep a text for ever, so an error says only what is
/// wrong with which field.
#[tokio::test]
async fn an_error_does_not_repeat_what_is_in_the_event() {
    let w = World::new().await;
    let mut config = tickets(json!({}));
    config["folders"] = json!([{ "source": "notes", "path": "drop", "settle_seconds": 0 }]);
    let c = w.connect(config);
    let api = Api::new(c.router()).await;
    record_logs();
    let mark = format!("MARK-{}", "sam@example.com");
    for field in ["people", "links", "time", "type", "source"] {
        let mut bad = event("a");
        bad[field] = json!(mark);
        w.put("a.json", bad.to_string());
        assert_eq!(pass(&c).await.failed, 1, "{field}");
        let state = w.state("folder/notes").await;
        let error = state["last_error"].as_str().unwrap();
        assert!(error.contains(field) && !error.contains(&mark), "{error}");

        w.clock.advance(TimeDelta::hours(2));
        let body = bad.to_string();
        let reply = api.signed("acme-tickets", "A", w.now(), &body).await;
        assert_eq!(reply.0, 422);
        let state = w.state("webhook/acme-tickets").await;
        let error = state["last_error"].as_str().unwrap();
        assert!(error.contains(field) && !error.contains(&mark), "{error}");
    }
    // The YAML parser names the keys around the place that it cannot read.
    let key = "MARK-key";
    w.put("b.yaml", format!("{{ id: a, {key}: {{ [1]: x }} }}"));
    assert_eq!(pass(&c).await.failed, 1);
    let everything = format!(
        "{:?} {} {:?} {}",
        errors(&w).await,
        w.state("folder/notes").await,
        w.notices.take(),
        all_logs()
    );
    assert!(everything.contains("not YAML"));
    for value in [&mark, key] {
        assert!(!everything.contains(value), "{value}: {everything}");
    }
    // Next to the file there is more.
    let reason = w.drop_dir().join("failed/b.yaml.error.txt");
    let reason = std::fs::read_to_string(reason).unwrap();
    assert!(reason.contains(key), "{reason}");
}

#[tokio::test]
async fn waiting_files_links_and_subfolders_are_left_alone() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    std::fs::write(w.dir.path().join("private.txt"), "Not for this folder.").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        w.dir.path().join("private.txt"),
        w.drop_dir().join("link.txt"),
    )
    .unwrap();
    std::fs::create_dir(w.drop_dir().join("sub.txt")).unwrap();
    for name in [".hidden.txt", "a.txt~", "a.txt.tmp", "a.txt.part"] {
        w.put(name, "Later.");
    }
    let before = names(&w.drop_dir());
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (0, 0), "{report:?}");
    assert_eq!(names(&w.drop_dir()), before);
    // The file is taken when it gets its final name.
    std::fs::rename(w.drop_dir().join("a.txt.part"), w.drop_dir().join("a.txt")).unwrap();
    assert_eq!(pass(&c).await.files, 1);
    assert_eq!(w.take().await[0].content, "Later.");
}

#[cfg(unix)]
#[tokio::test]
async fn old_files_are_deleted() {
    let w = World::new().await;
    let real_now = chrono::Utc::now();
    let c = w.folder(json!({ "keep_days": 7 }));
    w.put("good.txt", "Same text.");
    w.put("bad.pdf", "x");
    pass(&c).await;
    let left = || {
        let dir = w.drop_dir();
        (names(&dir.join("done")), names(&dir.join("failed")))
    };
    // Hidden files, subfolders and the drop folder itself are not touched.
    let done = w.drop_dir().join("done");
    std::fs::write(done.join(".gitkeep"), "").unwrap();
    std::fs::create_dir(done.join("mine")).unwrap();
    let all = (
        vec![".gitkeep".to_string(), "good.txt".into(), "mine".into()],
        vec!["bad.pdf".to_string(), "bad.pdf.error.txt".into()],
    );
    let at = |time| w.clock.advance(time - w.clock.now());
    at(real_now + TimeDelta::days(6));
    pass(&c).await;
    assert_eq!(left(), all);
    // Not during the emergency stop.
    w.stop(true).await;
    at(real_now + TimeDelta::days(8));
    pass(&c).await;
    assert_eq!(left(), all);
    w.stop(false).await;
    // The next look comes one hour later.
    pass(&c).await;
    assert_eq!(left(), all);
    at(real_now + TimeDelta::days(8) + TimeDelta::hours(1));
    let report = pass(&c).await;
    assert_eq!(report.error, None);
    assert_eq!(left(), (vec![".gitkeep".into(), "mine".into()], vec![]));

    // 0 keeps them.
    let c = w.folder(json!({ "keep_days": 0 }));
    w.put("other.txt", "Other text.");
    pass(&c).await;
    at(real_now + TimeDelta::days(9000));
    pass(&c).await;
    assert!(left().0.contains(&"other.txt".to_string()));
    let forever = json!({ "folders": [{ "source": "a", "path": "drop", "keep_days": 40000 }] });
    let err = w.try_connect(forever).err().unwrap().to_string();
    assert!(err.contains("0 keeps the files"), "{err}");
}

#[tokio::test]
async fn done_cannot_be_a_link_to_another_place() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    let other = w.dir.path().join("other");
    std::fs::create_dir(&other).unwrap();
    std::os::unix::fs::symlink(&other, w.drop_dir().join("done")).unwrap();
    w.put("a.txt", "Text.");
    let report = pass(&c).await;
    assert!(report.error.unwrap().contains("not a folder"));
    assert!(w.take().await.is_empty(), "nothing is submitted first");
    assert!(names(&other).is_empty());
    assert_eq!(w.state("folder/notes").await["state"], "error");
}

#[tokio::test]
async fn a_file_waits_until_it_is_settled() {
    let w = World::new().await;
    let c = w.folder(json!({ "settle_seconds": 1 }));
    // An old date does not help: the file came in just now.
    let written = Instant::now();
    w.put("a.txt", "First half,");
    let file = std::fs::File::options()
        .append(true)
        .open(w.drop_dir().join("a.txt"))
        .unwrap();
    let old = std::time::SystemTime::now() - Duration::from_secs(3600);
    file.set_modified(old).unwrap();
    assert_eq!(pass(&c).await.files, 0);
    // A change starts the wait again.
    let deadline = Instant::now() + Duration::from_secs(20);
    while written.elapsed() < Duration::from_millis(500) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let changed = Instant::now();
    std::io::Write::write_all(&mut &file, b" second half.").unwrap();
    while pass(&c).await.files == 0 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let waited = changed.elapsed();
    assert!(waited >= Duration::from_millis(950), "{waited:?}");
    assert_eq!(w.take().await[0].content, "First half, second half.");
}

/// A process that makes only one pass waits once for new files.
#[tokio::test(start_paused = true)]
async fn one_pass_takes_the_files_that_came_just_now() {
    let w = World::new().await;
    let c = w.folder(json!({ "settle_seconds": 60 }));
    let start = tokio::time::Instant::now();
    c.settle().await;
    assert_eq!(start.elapsed(), Duration::ZERO, "there is no file");
    w.put("a.txt", "Text.");
    c.settle().await;
    assert_eq!(pass(&c).await.files, 1);
    assert!(start.elapsed() >= Duration::from_secs(60));
}

/// A program always uses the same name, and its next file can come at any
/// moment: also while the last one is moved.
#[tokio::test]
async fn a_file_that_replaces_another_one_is_read() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    let done = w.drop_dir().join("done");
    std::fs::create_dir(&done).unwrap();
    // The search for a free name takes a while.
    std::fs::write(done.join("a.txt"), "").unwrap();
    for n in 2..3000 {
        std::fs::write(done.join(format!("a-{n}.txt")), "").unwrap();
    }
    for round in 0..40 {
        w.put("a.txt", format!("First {round}."));
        w.put(".a.tmp", format!("Second {round}."));
        let dir = w.drop_dir();
        let thread = Arc::new(Mutex::new(None));
        let handle = thread.clone();
        count_publishes(&w.faults, move |_| {
            let dir = dir.clone();
            let replace = move || {
                std::thread::sleep(Duration::from_micros(round * 300));
                std::fs::rename(dir.join(".a.tmp"), dir.join("a.txt")).unwrap();
            };
            *handle.lock().unwrap() = Some(std::thread::spawn(replace));
        });
        pass(&c).await;
        w.faults.clear();
        thread.lock().unwrap().take().unwrap().join().unwrap();
        assert_eq!(pass(&c).await.error, None);
        assert_eq!(names(&w.drop_dir()), ["done", "failed"]);
    }
    let read: Vec<String> = w.take().await.into_iter().map(|e| e.content).collect();
    for name in names(&done) {
        let text = std::fs::read_to_string(done.join(&name)).unwrap();
        assert!(text.is_empty() || read.contains(&text), "{name}: {text}");
    }
    assert_eq!(read.len(), 80);
}

#[tokio::test]
async fn files_stay_during_the_emergency_stop_and_under_a_lease() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    w.put("a.txt", "Text.");
    w.stop(true).await;
    assert_eq!(pass(&c).await.files, 0);
    assert_eq!(names(&w.drop_dir()), ["a.txt"]);
    w.stop(false).await;
    // Another process has the folder.
    let hour = Duration::from_secs(3600);
    assert!(
        w.store
            .try_lease("folder/notes", "other", hour)
            .await
            .unwrap()
    );
    assert_eq!(pass(&c).await.files, 0);
    w.clock.advance(chrono::Duration::seconds(3601));
    assert_eq!(pass(&c).await.files, 1);
    // The lease is given back.
    assert!(
        w.store
            .try_lease("folder/notes", "other", hour)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn a_missing_folder_is_an_error_until_it_is_there() {
    let w = World::new().await;
    let c = w.folder(json!({ "path": "later" }));
    let report = pass(&c).await;
    assert!(
        report
            .error
            .unwrap()
            .contains("cannot read the drop folder")
    );
    assert_eq!(w.state("folder/notes").await["state"], "error");
    w.clock.advance(TimeDelta::minutes(59));
    pass(&c).await;
    assert!(w.notices.take().is_empty());
    w.clock.advance(TimeDelta::minutes(1));
    pass(&c).await;
    pass(&c).await;
    let notices = w.notices.take();
    assert_eq!(notices.len(), 1);
    let want = "source_failing: The drop folder notes has failed for 60 minutes: ";
    assert!(notices[0].starts_with(want), "{notices:?}");
    std::fs::create_dir(w.dir.path().join("later")).unwrap();
    std::fs::write(w.dir.path().join("later/a.txt"), "Text.").unwrap();
    assert_eq!(pass(&c).await.files, 1);
    let state = w.state("folder/notes").await;
    assert_eq!(state["state"], "ok");
    assert!(state.get("last_error").is_none());
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The drop folder notes works again"]
    );
}

// ------------------------------------------------- outages of store and queue

/// What the queue got, the repeats too.
fn count_publishes(faults: &Faults, mut rule: impl FnMut(&str) + Send + 'static) -> Arc<AtomicU32> {
    let count = Arc::new(AtomicU32::new(0));
    let counted = count.clone();
    faults.set(move |call| {
        if call.starts_with("publish ") {
            counted.fetch_add(1, Ordering::SeqCst);
            rule(call);
        }
        None
    });
    count
}

async fn errors(w: &World) -> Vec<Value> {
    let query = AuditQuery {
        action: Some("error.connector".into()),
        ..Default::default()
    };
    let entries = w.store.audit_query(&query).await.unwrap();
    entries.into_iter().map(|e| e.detail).collect()
}

#[tokio::test]
async fn an_outage_in_the_middle_of_a_webhook_list_loses_nothing() {
    let mut list = [event("a"), event("b"), event("c")];
    list[2]["people"] = json!(["u-1"]);
    let body = json!(list).to_string();
    for (call, queued) in [
        ("publish acme-tickets:b", 1),
        ("kv_get \"identity\"", 0),
        ("kv_get", 0),
    ] {
        let w = World::new().await;
        let c = w.connect(tickets(json!({})));
        let api = Api::new(c.router()).await;
        w.faults.lose(call);
        let (status, reply) = api.signed("acme-tickets", "A", w.now(), &body).await;
        assert_eq!(status, 503, "{call}: {reply}");
        // The answer says nothing about what is behind the server.
        assert!(!reply.to_string().contains("connection"), "{reply}");
        use ygg_core::ports::Queue;
        assert_eq!(w.queue.depth().await.unwrap(), queued, "{call}");
        w.faults.clear();
        let (status, reply) = api.signed("acme-tickets", "A", w.now(), &body).await;
        assert_eq!(status, 202, "{call}: {reply}");
        let ids: Vec<String> = w.take().await.into_iter().map(|e| e.id).collect();
        assert_eq!(ids, ["a", "b", "c"], "{call}");
    }
}

/// The queue can have a smaller limit than Yggdrasil. Sending such an event
/// again never helps.
#[tokio::test]
async fn an_event_that_the_queue_never_takes_is_a_bad_event() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({})));
    let api = Api::new(c.router()).await;
    w.faults.set(|call| {
        call.ends_with(":big")
            .then(|| Error::invalid("the message is too large"))
    });
    let body = json!([event("a"), event("big"), event("c")]).to_string();
    let (status, reply) = api.signed("acme-tickets", "A", w.now(), &body).await;
    assert_eq!(status, 422, "{reply}");
    assert_eq!(reply["index"], 1, "{reply}");
    assert!(reply["reason"].as_str().unwrap().contains("too large"));
    // It says what the queue has already.
    assert_eq!(reply["accepted"], json!(["acme-tickets:a"]));

    // In a folder it does not stand in the way of the files behind it.
    let c = w.folder(json!({}));
    w.put("1.json", json!([event("x"), event("big")]).to_string());
    w.put("2.txt", "Behind it.");
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (1, 1), "{report:?}");
    assert_eq!(names(&w.drop_dir()), ["done", "failed"]);
    let reason = w.drop_dir().join("failed/1.json.error.txt");
    let reason = std::fs::read_to_string(reason).unwrap();
    assert!(
        reason.contains("event 1: the message is too large"),
        "{reason}"
    );
    assert!(reason.contains("before it were taken"), "{reason}");
}

#[tokio::test]
async fn an_outage_in_the_middle_of_a_file_loses_nothing() {
    let mut list = [event("a"), event("b"), event("c")];
    list[2]["people"] = json!(["u-1"]);
    for call in [
        "publish notes:b",
        "kv_get \"identity\"",
        "kv_get",
        "try_lease",
    ] {
        let w = World::new().await;
        let c = w.folder(json!({}));
        w.put("1.json", json!(list).to_string());
        w.put("2.txt", "Text.");
        w.faults.lose(call);
        let error = pass(&c).await.error.unwrap();
        assert!(error.contains("connection lost"), "{call}: {error}");
        let left: Vec<String> = names(&w.drop_dir());
        assert!(left.contains(&"1.json".into()), "{call}: {left:?}");
        assert!(left.contains(&"2.txt".into()), "{call}: {left:?}");
        w.faults.clear();
        let report = pass(&c).await;
        assert_eq!((report.files, report.events), (2, 4), "{call}");
        let ids: Vec<String> = w.take().await.into_iter().map(|e| e.id).collect();
        assert_eq!(ids[..3], ["a", "b", "c"], "{call}");
        assert_eq!(ids.len(), 4, "{call}");
        assert_eq!(w.state("folder/notes").await["state"], "ok", "{call}");
    }
}

/// A file that was submitted but cannot be moved. The queue forgets its
/// events after a day, so they must not be submitted again and again.
#[tokio::test]
async fn a_file_that_cannot_be_moved_is_submitted_once() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    let done = w.drop_dir().join("done");
    let place = done.clone();
    // Something breaks after the look at the folder and before the move.
    let published = count_publishes(&w.faults, move |_| {
        std::fs::remove_dir(&place).unwrap();
        std::fs::write(&place, "in the way").unwrap();
    });
    w.put("a.txt", "Text.");
    let error = pass(&c).await.error.unwrap();
    assert!(error.contains("a.txt was taken, but"), "{error}");
    assert_eq!(names(&w.drop_dir()), ["a.txt", "done", "failed"]);
    // Six hours of tries: nothing new is submitted, and the record is calm.
    for _ in 0..720 {
        w.clock.advance(chrono::Duration::seconds(30));
        assert!(pass(&c).await.error.is_some());
    }
    assert_eq!(published.load(Ordering::SeqCst), 1);
    let recorded = errors(&w).await.len();
    assert!((2..=8).contains(&recorded), "{recorded} entries in the log");
    assert_eq!(w.state("folder/notes").await["state"], "error");

    // A new process does not submit it again either: it only moves it.
    let known = async || w.store.kv_list("connector.folder").await.unwrap().len();
    assert_eq!(known().await, 1);
    std::fs::remove_file(&done).unwrap();
    let c = w.folder(json!({}));
    let report = pass(&c).await;
    assert_eq!((report.files, report.error), (0, None));
    assert_eq!(published.load(Ordering::SeqCst), 1);
    assert_eq!(names(&done), ["a.txt"]);
    assert_eq!(w.state("folder/notes").await["state"], "ok");
    assert_eq!(known().await, 0);
    // A new file with the same name is a new file.
    w.faults.clear();
    w.put("a.txt", "More text.");
    assert_eq!(pass(&c).await.files, 1);
    assert_eq!(w.take().await.len(), 2);
}

/// The same with a folder that is really read-only. The administrator of
/// the machine can write there all the same, so it needs a normal user.
#[cfg(unix)]
#[tokio::test]
async fn a_file_in_a_read_only_folder_is_submitted_once() {
    use std::os::unix::fs::PermissionsExt;
    let w = World::new().await;
    let mode = |m| {
        let mode = std::fs::Permissions::from_mode(m);
        std::fs::set_permissions(w.drop_dir(), mode).unwrap();
    };
    // The first pass makes `done` and `failed`.
    w.put("first.txt", "First.");
    assert_eq!(pass(&w.folder(json!({}))).await.files, 1);
    w.put("a.txt", "Text.");
    mode(0o555);
    if std::fs::write(w.drop_dir().join("probe"), "x").is_ok() {
        println!("skipped: this user can write to a read-only folder");
        return;
    }
    let published = count_publishes(&w.faults, |_| {});
    for _ in 0..3 {
        // Each time a new process.
        let c = w.folder(json!({}));
        for _ in 0..3 {
            let error = pass(&c).await.error.unwrap();
            assert!(error.contains("a.txt was taken, but"), "{error}");
        }
    }
    assert_eq!(published.load(Ordering::SeqCst), 1);
    mode(0o755);
    let report = pass(&w.folder(json!({}))).await;
    assert_eq!((report.files, report.error), (0, None));
    assert_eq!(names(&w.drop_dir().join("done")), ["a.txt", "first.txt"]);
    assert_eq!(published.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_bad_file_that_cannot_be_moved_is_reported_once() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    w.put("a.json", "{");
    // `failed` breaks when the reason goes to the audit log.
    let place = w.drop_dir().join("failed");
    w.faults.set(move |call| {
        if call.starts_with("audit") && place.is_dir() {
            std::fs::remove_dir(&place).unwrap();
            std::fs::write(&place, "in the way").unwrap();
        }
        None
    });
    assert_eq!(pass(&c).await.failed, 1);
    w.faults.clear();
    std::fs::remove_file(w.drop_dir().join("failed")).unwrap();
    let report = pass(&w.folder(json!({}))).await;
    assert_eq!((report.failed, report.error), (0, None));
    let reason = w.drop_dir().join("failed/a.json.error.txt");
    assert!(
        std::fs::read_to_string(reason)
            .unwrap()
            .contains("not JSON")
    );
}

#[tokio::test]
async fn an_emergency_stop_in_the_middle_of_a_file_is_not_an_error() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    w.put("a.json", json!([event("a"), event("b")]).to_string());
    let store = w.store.clone();
    count_publishes(&w.faults, move |_| {
        let stop = store.kv_put("flags", "stop.ingest", json!(true));
        futures::executor::block_on(stop).unwrap();
    });
    let report = pass(&c).await;
    assert_eq!((report.files, report.error), (0, None));
    assert!(errors(&w).await.is_empty());
    w.faults.clear();
    w.stop(false).await;
    assert_eq!(pass(&c).await.files, 1);
    assert_eq!(w.take().await.len(), 2);
}

/// Anyone can send a call without a signature. That must not hide the
/// errors of the calls with one.
#[tokio::test]
async fn strangers_cannot_hide_the_errors_of_a_source() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({})));
    let api = Api::new(c.router()).await;
    let post = async |body: &str| api.signed("acme-tickets", "A", w.now(), body).await.0;
    for _ in 0..3 {
        assert_eq!(api.send("acme-tickets", &[], "x").await.0, 401);
        assert_eq!(post("{ not json").await, 422);
    }
    let mut places: Vec<Value> = errors(&w).await.iter().map(|e| e["in"].clone()).collect();
    places.sort_by_key(Value::to_string);
    assert_eq!(places, ["events", "signature"]);
    let state = w.state("webhook/acme-tickets").await;
    let error = state["last_error"].as_str().unwrap();
    assert!(error.contains("not JSON"), "{error}");
}

#[tokio::test]
async fn a_webhook_that_only_refuses_calls_is_told_to_the_admins() {
    let w = World::new().await;
    let c = w.connect(tickets(json!({})));
    let api = Api::new(c.router()).await;
    let bad = async || assert_eq!(api.send("acme-tickets", &[], "x").await.0, 401);
    let good = async |id: &str| {
        let body = event(id).to_string();
        let answer = api.signed("acme-tickets", "A", w.now(), &body).await;
        assert_eq!(answer.0, 202, "{answer:?}");
    };
    // Calls that work between bad ones: somebody else has a wrong secret.
    bad().await;
    w.clock.advance(TimeDelta::minutes(40));
    good("a").await;
    w.clock.advance(TimeDelta::minutes(40));
    bad().await;
    assert!(w.notices.take().is_empty());
    // Only bad ones for an hour: maybe ours is the wrong one.
    w.clock.advance(TimeDelta::minutes(61));
    bad().await;
    let notices = w.notices.take();
    assert_eq!(notices.len(), 1);
    let want = "source_failing: The webhook acme-tickets has failed for 61 minutes: ";
    assert!(notices[0].starts_with(want), "{notices:?}");
    w.clock.advance(TimeDelta::hours(5));
    bad().await;
    assert!(w.notices.take().is_empty());
    good("b").await;
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The webhook acme-tickets works again"]
    );
}

// ----------------------------------------------------------------- recordings

type Heard = futures::future::BoxFuture<'static, ygg_core::Result<Transcript>>;

/// A speech-to-text model that answers what the test says.
struct Ear {
    calls: Mutex<Vec<Recording>>,
    answer: Box<dyn Fn(Recording) -> Heard + Send + Sync>,
}

#[async_trait::async_trait]
impl Transcriber for Ear {
    fn id(&self) -> String {
        "test/ear".into()
    }
    async fn transcribe(&self, recording: Recording) -> ygg_core::Result<Transcript> {
        self.calls.lock().unwrap().push(recording.clone());
        (self.answer)(recording).await
    }
}

impl Ear {
    fn new(answer: impl Fn(Recording) -> Heard + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::default(),
            answer: Box::new(answer),
        })
    }

    fn calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

/// The recording is the text that the model hears in it.
fn words(recording: &Recording) -> Transcript {
    Transcript {
        text: String::from_utf8_lossy(&recording.bytes).into_owned(),
        lang: Some("de".into()),
    }
}

fn heard(answer: ygg_core::Result<Transcript>) -> Heard {
    Box::pin(std::future::ready(answer))
}

impl World {
    /// Like [`World::folder`], with a speech-to-text model.
    fn listening(&self, more: Value, ear: &Arc<Ear>) -> Connect {
        let ear: Arc<dyn Transcriber> = ear.clone();
        self.folder(more).with_transcriber(&ear)
    }
}

#[tokio::test]
async fn a_recording_becomes_an_event() {
    let w = World::new().await;
    let ear = Ear::new(|r| heard(Ok(words(&r))));
    let c = w.listening(json!({ "team": "payments" }), &ear);
    w.put("Weekly sync.MP3", "We raise the timeout.");
    w.put("later.txt", "A note.");
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (2, 0), "{report:?}");
    assert_eq!(ear.calls.lock().unwrap()[0].format, "mp3");
    let events = w.take().await;
    // Texts do not wait for a recording.
    assert_eq!(events[0].kind, EventKind::Doc);
    let e = &events[1];
    assert_eq!(e.kind, EventKind::Voice);
    assert_eq!(e.content, "We raise the timeout.");
    assert_eq!(e.id, sha256_hex("We raise the timeout."));
    assert_eq!(e.title.as_deref(), Some("Weekly sync.MP3"));
    assert_eq!(e.lang.as_deref(), Some("de"));
    assert_eq!(e.team.as_deref(), Some("payments"));
    assert_eq!(
        names(&w.drop_dir().join("done")),
        ["Weekly sync.MP3", "later.txt"]
    );

    // The kind of the folder wins.
    let c = w.listening(json!({ "kind": "meeting" }), &ear);
    w.put("b.wav", "Another meeting.");
    pass(&c).await;
    assert_eq!(w.take().await[0].kind, EventKind::Meeting);
}

#[tokio::test]
async fn a_recording_that_cannot_be_read_is_a_bad_file() {
    let w = World::new().await;
    let reason = |name: &str| {
        let path = w.drop_dir().join(format!("failed/{name}.error.txt"));
        std::fs::read_to_string(path).unwrap()
    };
    w.put("a.mp3", "x");
    assert_eq!(pass(&w.folder(json!({}))).await.failed, 1);
    assert!(reason("a.mp3").contains("models.transcriber"));

    let ear = Ear::new(|r| {
        heard(match r.bytes.as_slice() {
            b"silence" => Ok(Transcript::default()),
            _ => Err(Error::invalid("this is no sound file")),
        })
    });
    let c = w.listening(json!({ "max_file_bytes": 100 }), &ear);
    w.put("silence.ogg", "silence");
    w.put("broken.wav", "RIFF");
    w.put("long.flac", "x".repeat(101));
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (0, 3), "{report:?}");
    assert!(reason("silence.ogg").contains("nobody speaks"));
    assert!(reason("broken.wav").contains("no sound file"));
    assert!(reason("long.flac").contains("larger than 100 bytes"));
    assert_eq!(ear.calls(), 2);
    assert!(w.take().await.is_empty());
}

/// The model is away for a while. Nothing is lost, and it is not asked all
/// the time.
#[tokio::test(start_paused = true)]
async fn a_recording_waits_for_its_model() {
    let w = World::new().await;
    let up = Arc::new(AtomicBool::new(false));
    let is_up = up.clone();
    let ear = Ear::new(move |r| {
        heard(if is_up.load(Ordering::SeqCst) {
            Ok(words(&r))
        } else {
            Err(Error::external("no connection"))
        })
    });
    let c = w.listening(json!({}), &ear);
    w.put("a.mp3", "We raise the timeout.");
    let error = pass(&c).await.error.unwrap();
    assert!(error.contains("a.mp3") && error.contains("no connection"));
    // Other files go on. The health row shows the error as long as the
    // recording waits.
    w.put("b.txt", "A note.");
    for files in [1, 0, 0] {
        let report = pass(&c).await;
        assert_eq!((report.files, report.error.as_ref()), (files, Some(&error)));
        assert_eq!(ear.calls(), 1);
        assert_eq!(w.state("folder/notes").await["state"], "error");
    }
    assert_eq!(errors(&w).await.len(), 1);
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(pass(&c).await.error.is_some());
    assert_eq!(ear.calls(), 2);
    // The second wait is longer.
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(pass(&c).await.error.is_some());
    assert_eq!(ear.calls(), 2);
    up.store(true, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(60)).await;
    let report = pass(&c).await;
    assert_eq!((report.files, report.error), (1, None));
    assert_eq!(w.state("folder/notes").await["state"], "ok");
    let texts: Vec<String> = w.take().await.into_iter().map(|e| e.content).collect();
    assert_eq!(texts, ["A note.", "We raise the timeout."]);
}

impl World {
    /// Let time pass, on both clocks.
    async fn wait(&self, minutes: i64) {
        self.clock.advance(TimeDelta::minutes(minutes));
        let time = Duration::from_secs(60 * minutes.unsigned_abs());
        tokio::time::advance(time).await;
    }
}

/// Notes go on while the model is away. The admins hear of it once, and
/// nobody says that the folder works again.
#[tokio::test(start_paused = true)]
async fn good_files_do_not_hide_that_the_model_is_away() {
    let w = World::new().await;
    let up = Arc::new(AtomicBool::new(false));
    let is_up = up.clone();
    let ear = Ear::new(move |r| {
        heard(match is_up.load(Ordering::SeqCst) {
            true => Ok(words(&r)),
            false => Err(Error::external("no connection")),
        })
    });
    let c = w.listening(json!({}), &ear);
    w.put("a.mp3", "We raise the timeout.");
    let mut notices = Vec::new();
    for n in 0..7 {
        w.put(&format!("{n}.txt"), format!("Note {n}."));
        assert_eq!(pass(&c).await.files, 1);
        let state = w.state("folder/notes").await;
        assert_eq!(
            (&state["state"], &state["events"]),
            (&json!("error"), &json!(n + 1))
        );
        assert_eq!(state["last_success"], json!(w.clock.now()));
        notices.extend(w.notices.take());
        w.wait(30).await;
    }
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].starts_with("source_failing: "), "{notices:?}");
    // A new process does not know at its first look what is wrong.
    let c = w.listening(json!({ "settle_seconds": 5 }), &ear);
    assert_eq!(pass(&c).await.error, None);
    assert!(w.notices.take().is_empty());
    w.wait(1).await;
    assert!(pass(&c).await.error.is_some());
    assert!(w.notices.take().is_empty());
    up.store(true, Ordering::SeqCst);
    w.wait(60).await;
    assert_eq!(pass(&c).await.error, None);
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The drop folder notes works again"]
    );
}

/// The model reads all recordings but one, and its error does not say that
/// the file is bad.
#[tokio::test(start_paused = true)]
async fn a_recording_that_fails_for_a_day_is_a_bad_file() {
    let w = World::new().await;
    let ear = Ear::new(|r| {
        heard(match r.bytes.as_slice() {
            b"bad" => Err(Error::external("cannot decode")),
            _ => Ok(words(&r)),
        })
    });
    let mut c = w.listening(json!({}), &ear);
    w.put("a.mp3", "bad");
    let known = async || w.store.kv_list("connector.folder").await.unwrap().len();
    let mut hours = 0;
    while w.drop_dir().join("a.mp3").exists() {
        assert!(hours < 30);
        if hours % 3 == 0 {
            w.put(&format!("{hours}.mp3"), format!("Meeting {hours}."));
        }
        if hours == 12 {
            // A new process goes on with the same day.
            c = w.listening(json!({}), &ear);
        }
        pass(&c).await;
        w.wait(60).await;
        hours += 1;
    }
    assert!(hours > 24, "{hours}");
    let reason = w.drop_dir().join("failed/a.mp3.error.txt");
    let reason = std::fs::read_to_string(reason).unwrap();
    assert!(reason.contains("cannot decode"), "{reason}");
    assert!(reason.contains("reads other recordings"), "{reason}");
    let kinds: Vec<String> = w.notices.take();
    let kinds: Vec<&str> = kinds.iter().map(|n| n.split(':').next().unwrap()).collect();
    assert_eq!(
        kinds,
        ["source_failing", "file_failed", "source_works_again"]
    );
    assert_eq!(known().await, 0);
    assert_eq!(pass(&c).await.error, None);
}

/// While the model reads nothing at all, no recording is a bad file.
#[tokio::test(start_paused = true)]
async fn recordings_wait_for_days_when_the_model_is_away() {
    let w = World::new().await;
    let ear = Ear::new(|r| {
        heard(match r.bytes.as_slice() {
            b"early" => Ok(words(&r)),
            _ => Err(Error::external("no connection")),
        })
    });
    let c = w.listening(json!({}), &ear);
    w.put("a.mp3", "One.");
    pass(&c).await;
    // The model works for a moment, but then not for days.
    w.put("early.mp3", "early");
    pass(&c).await;
    w.put("b.mp3", "Two.");
    for _ in 0..72 {
        assert!(pass(&c).await.error.is_some());
        w.wait(60).await;
    }
    assert_eq!(names(&w.drop_dir()), ["a.mp3", "b.mp3", "done", "failed"]);
    assert!(names(&w.drop_dir().join("failed")).is_empty());
    // The files are gone: nothing about them stays in the store.
    std::fs::remove_file(w.drop_dir().join("a.mp3")).unwrap();
    std::fs::remove_file(w.drop_dir().join("b.mp3")).unwrap();
    assert_eq!(pass(&c).await.error, None);
    assert!(
        w.store
            .kv_list("connector.folder")
            .await
            .unwrap()
            .is_empty()
    );
}

/// The time of an outage says nothing about a recording. After three days
/// without the model, some more failures do not make it a bad file.
#[tokio::test(start_paused = true)]
async fn an_outage_does_not_make_a_recording_a_bad_file() {
    let w = World::new().await;
    // What the model does not read now. At first that is everything.
    let away = Arc::new(Mutex::new(String::new()));
    let is_away = away.clone();
    let ear = Ear::new(move |r| {
        let words = words(&r);
        heard(match words.text.contains(&*is_away.lock().unwrap()) {
            true => Err(Error::external("no connection")),
            false => Ok(words),
        })
    });
    let c = w.listening(json!({}), &ear);
    w.put("a.mp3", "One.");
    w.put("b.mp3", "Two.");
    for _ in 0..72 {
        assert_eq!(pass(&c).await.files, 0);
        w.wait(60).await;
    }
    // It comes back, but it is away again at each try of the first one.
    *away.lock().unwrap() = "One.".into();
    for n in 0..5 {
        w.put(&format!("{n}.mp3"), format!("Meeting {n}."));
        assert_eq!(pass(&c).await.failed, 0);
        assert!(w.drop_dir().join("a.mp3").exists());
        w.wait(60).await;
    }
    *away.lock().unwrap() = "nothing".into();
    assert_eq!(pass(&c).await.error, None);
    let texts: Vec<String> = w.take().await.into_iter().map(|e| e.content).collect();
    assert_eq!((texts.len(), texts.last().unwrap().as_str()), (7, "One."));
    assert!(names(&w.drop_dir().join("failed")).is_empty());
}

/// `yggd job connect` from cron: each pass is a new process.
#[tokio::test(start_paused = true)]
async fn a_bad_recording_is_found_when_each_pass_is_a_new_process() {
    let w = World::new().await;
    let ear = Ear::new(|r| {
        heard(match r.bytes.as_slice() {
            b"bad" => Err(Error::external("cannot decode")),
            _ => Ok(words(&r)),
        })
    });
    w.put("a.mp3", "bad");
    // It does not get the file at each pass: the waits get longer.
    for _ in 0..24 {
        let error = pass(&w.listening(json!({}), &ear)).await.error.unwrap();
        assert!(
            error.contains("a.mp3") && error.contains("cannot decode"),
            "{error}"
        );
        w.wait(5).await;
    }
    assert_eq!(ear.calls(), 7);
    let mut hours = 2;
    while w.drop_dir().join("a.mp3").exists() {
        assert!(hours < 30);
        if hours % 3 == 0 {
            w.put(&format!("{hours}.mp3"), format!("Meeting {hours}."));
        }
        pass(&w.listening(json!({}), &ear)).await;
        w.wait(60).await;
        hours += 1;
    }
    assert!(hours > 24, "{hours}");
    let reason = w.drop_dir().join("failed/a.mp3.error.txt");
    let reason = std::fs::read_to_string(reason).unwrap();
    assert!(reason.contains("reads other recordings"), "{reason}");
    assert_eq!(pass(&w.listening(json!({}), &ear)).await.error, None);
}

/// The model needs much longer than a lease lasts.
#[tokio::test(start_paused = true)]
async fn a_long_recording_keeps_the_folder() {
    let w = World::new().await;
    let (clock, store) = (w.clock.clone(), w.store.clone());
    let ear = Ear::new(move |r| {
        let (clock, store) = (clock.clone(), store.clone());
        Box::pin(async move {
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_secs(40)).await;
                clock.advance(TimeDelta::seconds(40));
                let minute = Duration::from_secs(60);
                let other = store.try_lease("folder/notes", "another process", minute);
                assert!(!other.await.unwrap(), "the lease is gone");
            }
            Ok(words(&r))
        })
    });
    let c = w.listening(json!({}), &ear);
    w.put("long.mp3", "A long meeting.");
    let report = pass(&c).await;
    assert_eq!((report.files, report.error), (1, None));
    assert_eq!(w.take().await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_does_not_wait_for_a_recording() {
    let w = World::new().await;
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let ear = Ear::new(move |r| {
        if stop.is_cancelled() {
            return heard(Ok(words(&r)));
        }
        stop.cancel();
        Box::pin(std::future::pending())
    });
    let c = w.listening(json!({}), &ear);
    w.put("a.mp3", "A long meeting.");
    c.run(cancel).await;
    assert_eq!(names(&w.drop_dir()), ["a.mp3", "done", "failed"]);
    assert!(w.take().await.is_empty());
    // The next process reads it from the start.
    assert_eq!(pass(&c).await.files, 1);
    assert_eq!((ear.calls(), w.take().await.len()), (2, 1));
}

/// A row of recordings in the background: a text that comes meanwhile is
/// read before the next recording.
#[tokio::test]
async fn texts_come_between_two_recordings() {
    let w = World::new().await;
    let dir = w.drop_dir();
    let ear = Ear::new(move |r| {
        if r.bytes == b"One." {
            std::fs::write(dir.join("note.txt"), "Two.").unwrap();
        }
        heard(Ok(words(&r)))
    });
    let c = w.listening(json!({ "poll_seconds": 1 }), &ear);
    w.put("1.mp3", "One.");
    tokio::time::sleep(Duration::from_millis(20)).await;
    w.put("2.mp3", "Three.");
    let cancel = CancellationToken::new();
    let running = c.spawn(cancel.clone());
    let deadline = Instant::now() + Duration::from_secs(20);
    while !w.drop_dir().join("done/2.mp3").exists() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel.cancel();
    running.task.await.unwrap();
    let texts: Vec<String> = w.take().await.into_iter().map(|e| e.content).collect();
    assert_eq!(texts, ["One.", "Two.", "Three."]);
}

// ------------------------------------------------------------- hostile files

/// A small file must not stop the server.
#[tokio::test]
async fn e_mails_inside_of_e_mails_cannot_use_up_the_stack() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    let nested = "Content-Type: message/rfc822\r\n\r\n".repeat(100_000);
    w.put("nested.eml", nested);
    w.put(
        "good.eml",
        "From: a@example.com\r\n\r\nWe agreed on 10 seconds.",
    );
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (1, 1), "{report:?}");
    let failed = names(&w.drop_dir().join("failed"));
    assert_eq!(failed, ["nested.eml", "nested.eml.error.txt"]);
    assert_eq!(w.take().await[0].content, "We agreed on 10 seconds.");
}

/// 90 KB of YAML that stand for more than 100 million values.
#[tokio::test]
async fn yaml_aliases_cannot_fill_the_memory() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    let bomb = |n: usize| format!("- &a [{}1]\n{}", "1,".repeat(n), "- *a\n".repeat(n));
    w.put("bomb.yaml", bomb(13_000));
    w.put("large.yaml", "- 1\n".repeat(1024 * 1024 + 1));
    // An alias that repeats a little is fine.
    w.put(
        "ok.yaml",
        "- { id: 1, time: 2026-12-05, content: x, links: &l [{ wiki: a/b }] }\n- { id: 2, time: 2026-12-05, content: y, links: *l }\n",
    );
    let report = pass(&c).await;
    assert_eq!((report.files, report.failed), (1, 2), "{report:?}");
    for (name, want) in [("bomb", "alias"), ("large", "larger than 4194304 bytes")] {
        let reason = w.drop_dir().join(format!("failed/{name}.yaml.error.txt"));
        let reason = std::fs::read_to_string(reason).unwrap();
        assert!(reason.contains(want), "{reason}");
    }
    let events = w.take().await;
    assert_eq!(events[1].links[0].target, "a/b");
}

/// Many file systems have 255 bytes for a name. In most scripts that is not
/// many letters.
#[tokio::test]
async fn long_file_names_can_be_moved() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    let good = format!("{}.txt", "決".repeat(83));
    let bad = format!("{}.json", "決".repeat(83));
    for n in 0..3 {
        w.put(&good, format!("Text {n}."));
        w.put(&bad, "{");
        let report = pass(&c).await;
        assert_eq!((report.files, report.failed), (1, 1), "{report:?}");
        assert_eq!(report.error, None);
    }
    assert_eq!(names(&w.drop_dir()), ["done", "failed"]);
    let done = names(&w.drop_dir().join("done"));
    assert_eq!(done.len(), 3);
    assert!(done.contains(&good), "{done:?}");
    // Each bad file has its reason.
    assert_eq!(names(&w.drop_dir().join("failed")).len(), 6);
}

/// A fault of the server during one pass must not end the worker.
#[tokio::test]
async fn a_panic_does_not_stop_the_folder() {
    let w = World::new().await;
    let c = w.connect(json!({
        "folders": [{ "source": "notes", "path": "drop", "settle_seconds": 0, "poll_seconds": 1 }],
    }));
    let mut first = true;
    w.faults.set(move |call| {
        if call.starts_with("publish") && std::mem::take(&mut first) {
            panic!("a fault in the server");
        }
        None
    });
    w.put("a.txt", "Text.");
    let cancel = CancellationToken::new();
    let running = c.spawn(cancel.clone());
    let deadline = Instant::now() + Duration::from_secs(20);
    while !w.drop_dir().join("done/a.txt").exists() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        errors(&w).await[0]["error"]
            .as_str()
            .unwrap()
            .contains("server failed")
    );
    cancel.cancel();
    running.task.await.unwrap();
}

/// A shutdown in the middle of a file: the file is finished first.
#[tokio::test]
async fn the_shutdown_finishes_the_current_file() {
    let w = World::new().await;
    let c = w.folder(json!({}));
    w.put(
        "1.json",
        json!([event("a"), event("b"), event("c")]).to_string(),
    );
    w.put("2.txt", "Text.");
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    count_publishes(&w.faults, move |_| stop.cancel());
    let running = c.spawn(cancel);
    let ended = tokio::time::timeout(Duration::from_secs(20), running.task);
    ended.await.expect("it stops").unwrap();
    assert_eq!(names(&w.drop_dir()), ["2.txt", "done", "failed"]);
    assert_eq!(w.take().await.len(), 3);
}

// --------------------------------------------------------------- everything

#[tokio::test]
async fn it_runs_in_the_background_until_the_cancel() {
    let w = World::new().await;
    // A row of a source that is not in the config any more.
    let old = json!({ "type": "webhook", "state": RunState::Ok });
    w.store
        .kv_put(CONNECTOR_STATE, "webhook/gone", old)
        .await
        .unwrap();
    let c = w.connect(json!({
        "folders": [{ "source": "notes", "path": "drop", "settle_seconds": 0, "poll_seconds": 1 }],
        "webhooks": [{ "source": "acme-tickets", "secret_env": ["A"] }],
    }));
    let cancel = CancellationToken::new();
    let running = c.spawn(cancel.clone());
    let api = Api::new(running.router.clone()).await;
    let body = event("a").to_string();
    let (status, _) = api.signed("acme-tickets", "A", w.now(), &body).await;
    assert_eq!(status, 202);
    // The route of the WASM connectors is there too.
    let url = format!("{}/connectors/nobody/webhook", api.url);
    let reply = api.client.post(url).send().await.unwrap();
    assert_eq!(reply.status().as_u16(), 404);

    let deadline = Instant::now() + Duration::from_secs(20);
    for n in 0..2 {
        w.put(&format!("{n}.txt"), format!("Text {n}."));
        while !w.drop_dir().join(format!("done/{n}.txt")).exists() {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    assert_eq!(w.take().await.len(), 3);
    let health = w.engine.health(&Actor::system("admin")).await.unwrap();
    let rows: Vec<&String> = health.connectors.keys().collect();
    assert_eq!(rows, ["folder/notes", "webhook/acme-tickets"]);

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), running.task)
        .await
        .expect("it stops at once when nothing runs")
        .unwrap();
}
