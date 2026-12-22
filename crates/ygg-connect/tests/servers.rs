//! The connectors with a real PostgreSQL and a real NATS server: what the
//! other tests show with the memory store and the embedded queue holds there
//! too.
//!
//! `YGG_TEST_POSTGRES_URL` is the address of the database: the test makes a
//! schema of its own and drops it. `YGG_TEST_NATS_SERVER` is the path of a
//! `nats-server` program: the test starts its own server. Without them the
//! test is skipped, or fails when `YGG_REQUIRE_INTEGRATION=1` is set.

mod common;

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::guest::{GBatch, GEvent, Guest, component};
use common::skipped;
use common::world::{clock, engine_with};
use serde_json::{Value, json};
use ygg_connect::package::{self, ABI, generate_key, pack, sign};
use ygg_connect::receiver::signature;
use ygg_connect::{Connect, ConnectConfig, Manifest, RunState};
use ygg_core::event::{Event, EventKind};
use ygg_core::ports::{Embedder, ManualClock, Queue, Store};
use ygg_engine::{Engine, default_seed};
use ygg_models::HashEmbedder;
use ygg_queue::{NatsConfig, NatsQueue};
use ygg_store::{PgConfig, PgStore};

const POSTGRES: &str = "YGG_TEST_POSTGRES_URL";
const NATS: &str = "YGG_TEST_NATS_SERVER";
const SOON: Duration = Duration::from_secs(60);

fn var(name: &str) -> Option<String> {
    let value = std::env::var(name).ok().filter(|v| !v.is_empty());
    if value.is_none() {
        skipped(&format!("{name} is not set"));
    }
    value
}

/// A `nats-server` with an empty data folder. It ends with the test.
struct Nats {
    child: Child,
    port: u16,
    _dir: tempfile::TempDir,
}

impl Nats {
    async fn start(program: &str) -> Self {
        let deadline = Instant::now() + SOON;
        loop {
            let mut server = Self::spawn(program);
            while server.child.try_wait().unwrap().is_none() {
                if server.connect().await.is_ok() {
                    return server;
                }
                assert!(Instant::now() < deadline, "nats-server does not start");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // It ended: another program took the port first.
        }
    }

    fn spawn(program: &str) -> Self {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .unwrap()
            .port();
        let dir = tempfile::tempdir().unwrap();
        let child = Command::new(program)
            .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
            .arg(dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("YGG_TEST_NATS_SERVER must name a nats-server program");
        Self {
            child,
            port,
            _dir: dir,
        }
    }

    async fn connect(&self) -> ygg_core::Result<NatsQueue> {
        let config = NatsConfig::new(format!("nats://127.0.0.1:{}", self.port));
        NatsQueue::connect(&config, &|_: &str| None).await
    }
}

impl Drop for Nats {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One yggd process: its own connections and nothing in memory.
struct Process {
    store: Arc<PgStore>,
    queue: Arc<NatsQueue>,
    engine: Arc<Engine>,
    connect: Connect,
}

fn signing_secret() -> String {
    ["test", "signing", "value", "for", "tickets"].join("-")
}

impl Process {
    async fn new(
        url: &str,
        schema: &str,
        nats: &Nats,
        dir: &Path,
        clock: &Arc<ManualClock>,
    ) -> Self {
        let mut config = PgConfig::new(POSTGRES);
        config.schema = Some(schema.into());
        config.max_connections = 4;
        let dim = HashEmbedder.dim();
        let store = PgStore::connect(url, &config, clock.clone(), dim).await;
        let store = Arc::new(store.unwrap());
        let queue = Arc::new(nats.connect().await.unwrap());
        let engine = engine_with(dir, store.clone(), queue.clone(), clock.clone());
        let mut config: ConnectConfig = serde_json::from_value(json!({
            "packages": "packages",
            "webhooks": [{ "source": "acme-tickets", "secret_env": ["TICKETS"], "kind": "ticket" }],
            "folders": [{ "source": "notes", "path": "drop", "settle_seconds": 0 }],
        }))
        .unwrap();
        config.resolve_paths(dir);
        let env = |_: &str| Some(signing_secret());
        let connect = Connect::with_env(engine.clone(), config, env).unwrap();
        Self {
            store,
            queue,
            engine,
            connect,
        }
    }

    /// Send a signed call over real HTTP.
    async fn post(&self, body: &Value) -> (u16, Value) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/ingest/acme-tickets",
            listener.local_addr().unwrap()
        );
        let router = self.connect.router();
        let serving = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (body, now) = (body.to_string(), self.engine.now().timestamp());
        let reply = ygg_http::client(SOON)
            .post(url)
            .header("X-Ygg-Timestamp", now)
            .header(
                "X-Ygg-Signature",
                signature(signing_secret().as_bytes(), now, body.as_bytes()),
            )
            .body(body)
            .send()
            .await
            .unwrap();
        let status = reply.status().as_u16();
        let answer = serde_json::from_str(&reply.text().await.unwrap()).unwrap();
        serving.abort();
        (status, answer)
    }

    /// The ids of the next `n` events. There must be no more.
    async fn take(&self, n: usize) -> Vec<String> {
        let deadline = Instant::now() + SOON;
        let mut out = Vec::new();
        while out.len() < n {
            assert!(Instant::now() < deadline, "only {out:?} of {n}");
            for d in self
                .queue
                .pull(10, Duration::from_millis(200))
                .await
                .unwrap()
            {
                let event: Event = serde_json::from_slice(&d.payload).unwrap();
                out.push(event.id);
                self.queue.ack(&d).await.unwrap();
            }
        }
        while self.queue.depth().await.unwrap() > 0 {
            assert!(
                Instant::now() < deadline,
                "more than {n} events are in the queue"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        out.sort();
        out
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_processes_share_postgres_and_nats() {
    let (Some(url), Some(program)) = (var(POSTGRES), var(NATS)) else {
        return;
    };
    let schema = format!("ygg test {}", ygg_store::testkit::tag());
    let result = tokio::spawn(flow(url.clone(), schema.clone(), program)).await;
    use sqlx::Connection;
    let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
    let drop = format!("drop schema if exists \"{schema}\" cascade");
    sqlx::raw_sql(sqlx::AssertSqlSafe(drop))
        .execute(&mut c)
        .await
        .unwrap();
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn flow(url: String, schema: String, program: String) {
    let nats = Nats::start(&program).await;
    let (dir, clock) = (tempfile::tempdir().unwrap(), clock());
    for sub in ["packages", "drop"] {
        std::fs::create_dir(dir.path().join(sub)).unwrap();
    }
    // A connector with one event for each cursor.
    let batch = |id: &str, cursor: &str| GBatch {
        events: vec![GEvent::chat(id, "text")],
        cursor: Some(cursor.into()),
        more: false,
    };
    let guest = Guest::Script {
        entries: vec![
            (None, Ok(batch("poll-1", "c1"))),
            (Some("c1".into()), Ok(batch("poll-2", "c2"))),
            (Some("c2".into()), Ok(batch("poll-3", "c3"))),
        ],
        default: Ok(GBatch::default()),
        reply: None,
    };
    let manifest: Manifest = serde_json::from_value(json!({
        "name": "acme-chat", "version": "1.0.0", "abi": ABI, "description": "", "publisher": "Acme",
        "license": "Apache-2.0", "data_types": [EventKind::Chat], "languages": ["*"],
        "hosts": [], "secrets": [], "poll": true, "webhook": false,
    }))
    .unwrap();
    let file = pack(&component(&guest), &manifest).unwrap();
    std::fs::write(dir.path().join("packages/acme-chat.wasm"), &file).unwrap();
    let (key, sha256) = (generate_key().unwrap(), package::digest(&file));
    let policy = json!({ "connectors": [{
        "name": "acme-chat", "version": "1.0.0", "tier": "community",
        "signature": sign(&key.secret, &sha256).unwrap(), "sha256": sha256,
        "publisher_key": key.public, "hosts": [], "secrets": [], "poll_seconds": 60,
    }]});
    let a = Process::new(&url, &schema, &nats, dir.path(), &clock).await;
    let policy = [("connectors".to_string(), policy.to_string())].into();
    let first = a.engine.init_repo_with("Acme", default_seed(), &policy);
    first.await.unwrap();
    let b = Process::new(&url, &schema, &nats, dir.path(), &clock).await;
    b.engine.start().await.unwrap();

    // The first process polls, takes a file and a signed call.
    std::fs::write(dir.path().join("drop/note.txt"), "We agreed on 10 seconds.").unwrap();
    let report = a.connect.cycle().await;
    assert_eq!(
        (report.connectors[0].events, &report.connectors[0].error),
        (1, &None)
    );
    assert_eq!(
        (report.folders[0].files, &report.folders[0].error),
        (1, &None)
    );
    let event = |id: &str, content: &str| json!({ "id": id, "time": "2026-12-05T10:00:00Z", "content": content });
    let list = json!([event("t-1", "One."), event("t-2", "Two.")]);
    assert_eq!(a.post(&list).await.0, 202);
    // The same call again, to the other process: the server drops the repeat.
    assert_eq!(b.post(&list).await.0, 202);
    let got = b.take(4).await;
    assert_eq!(got[1..], ["poll-1", "t-1", "t-2"]);

    // The second process waits for the due time. Then it gets the lease that
    // the first one gave back, and goes on from its cursor.
    assert!(b.connect.cycle().await.connectors.is_empty());
    clock.advance(chrono::Duration::seconds(60));
    assert_eq!(b.connect.cycle().await.connectors[0].events, 1);
    assert_eq!(b.take(1).await, ["poll-2"]);
    // While somebody has the lease, nobody else polls.
    clock.advance(chrono::Duration::seconds(60));
    let lease = async |time| {
        a.store
            .try_lease("connector/acme-chat", "other", time)
            .await
    };
    assert!(lease(Duration::from_secs(600)).await.unwrap());
    assert!(b.connect.cycle().await.connectors.is_empty());
    assert!(lease(Duration::ZERO).await.unwrap());
    assert_eq!(a.connect.cycle().await.connectors[0].events, 1);
    assert_eq!(a.take(1).await, ["poll-3"]);
    let state = b
        .connect
        .runner()
        .state("acme-chat")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((state.state, state.events), (RunState::Ok, 3));

    // An event that Yggdrasil allows, but not this server: its largest
    // message is 1 MiB with everything around the text.
    let large = "\"".repeat(900_000);
    let list = json!([
        event("s-1", "Small."),
        event("l-1", &large),
        event("s-2", "Small.")
    ]);
    let (status, answer) = a.post(&list).await;
    assert_eq!((status, &answer["index"]), (422, &json!(1)), "{answer}");
    assert_eq!(answer["accepted"], json!(["acme-tickets:s-1"]));
    std::fs::write(dir.path().join("drop/1.json"), list.to_string()).unwrap();
    std::fs::write(dir.path().join("drop/2.md"), "Behind it.").unwrap();
    let folder = &b.connect.cycle().await.folders[0];
    assert_eq!((folder.files, folder.failed), (1, 1), "{folder:?}");
    let reason = dir.path().join("drop/failed/1.json.error.txt");
    let reason = std::fs::read_to_string(reason).unwrap();
    assert!(
        reason.contains("event 1: ") && reason.contains("max_payload"),
        "{reason}"
    );
    let got = a.take(3).await;
    assert_eq!(got.iter().filter(|id| *id == "s-1").count(), 2, "{got:?}");
    a.store.close().await;
    b.store.close().await;
}
