//! End to end: a real engine (memory store, embedded queue, local forge,
//! baseline models), an allowlist that comes from the tree repository, and
//! real guest components in the sandbox.

mod common;

use common::MapSecrets;
use common::flaky::Faults;
use common::guest::{GBatch, GEvent, GReply, Guest, component};
use common::world::{Notices, Slots, engine, engine_with, take};
use futures::FutureExt;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use ygg_connect::package::{self, ABI, KeyPair, generate_key, pack, sign};
use ygg_connect::runner::{CURSOR, WebhookError};
use ygg_connect::{
    Connect, ConnectConfig, ConnectorState, Ingest, Limits, Manifest, PollReport, RawEvent,
    RunState, Runner, RunnerConfig, Sandbox, SandboxConfig, SecretSource, WebhookCall, webhook,
};
use ygg_core::Error;
use ygg_core::event::{Event, EventKind};
use ygg_core::policy::{ConnectorEntry, Tier};
use ygg_core::ports::{AuditEntry, AuditQuery, ManualClock, NewPr, Queue, Store};
use ygg_core::repo::FileChange;
use ygg_core::tree::config_file;
use ygg_engine::{Actor, CONNECTOR_STATE, Engine, default_seed};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

struct World {
    engine: Arc<Engine>,
    store: Arc<MemoryStore>,
    queue: Arc<EmbeddedQueue>,
    clock: Arc<ManualClock>,
    faults: Faults,
    notices: Arc<Notices>,
    key: KeyPair,
    dir: tempfile::TempDir,
}

fn yaml(entries: &[ConnectorEntry]) -> String {
    // JSON is valid YAML.
    json!({ "connectors": entries }).to_string()
}

impl World {
    /// A tree repository whose first commit holds the allowlist. `make`
    /// builds the entries and writes their packages.
    async fn new(make: impl FnOnce(&Packages) -> Vec<ConnectorEntry>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let Slots {
            engine,
            store,
            queue,
            clock,
            faults,
            notices,
        } = engine(dir.path());
        let key = generate_key().unwrap();
        std::fs::create_dir(dir.path().join("packages")).unwrap();
        let world = Self {
            engine,
            store,
            queue,
            clock,
            faults,
            notices,
            key,
            dir,
        };
        let entries = make(&world.packages());
        let policy = [("connectors".to_string(), yaml(&entries))].into();
        world
            .engine
            .init_repo_with("Acme", default_seed(), &policy)
            .await
            .unwrap();
        world
    }

    fn packages(&self) -> Packages {
        Packages {
            dir: self.dir.path().join("packages"),
            key: self.key.clone(),
        }
    }

    fn runner(&self) -> Arc<Runner> {
        self.runner_with(self.config(), Limits::default())
    }

    fn config(&self) -> RunnerConfig {
        RunnerConfig {
            packages: self.dir.path().join("packages"),
            tick: Duration::from_millis(20),
            ..Default::default()
        }
    }

    /// A runner with nothing in memory, like a new process.
    fn runner_with(&self, config: RunnerConfig, limits: Limits) -> Arc<Runner> {
        self.runner_from(config, limits, Arc::new(MapSecrets::default()))
    }

    fn runner_from(
        &self,
        config: RunnerConfig,
        limits: Limits,
        secrets: Arc<dyn SecretSource>,
    ) -> Arc<Runner> {
        Runner::new(self.engine.clone(), self.sandbox(limits, secrets), config)
    }

    /// A runner in another process with its own engine.
    fn runner_on(&self, engine: Arc<Engine>) -> Arc<Runner> {
        let sandbox = self.sandbox(Limits::default(), Arc::new(MapSecrets::default()));
        Runner::new(engine, sandbox, self.config())
    }

    fn runner_and_sandbox(&self) -> (Arc<Runner>, Arc<Sandbox>) {
        let sandbox = self.sandbox(Limits::default(), Arc::new(MapSecrets::default()));
        let runner = Runner::new(self.engine.clone(), sandbox.clone(), self.config());
        (runner, sandbox)
    }

    /// The engine of another process that starts now. It has the same store,
    /// queue and forge.
    async fn second_engine(&self) -> Arc<Engine> {
        let (store, queue) = (self.store.clone(), self.queue.clone());
        let engine = engine_with(self.dir.path(), store, queue, self.clock.clone());
        engine.start().await.unwrap();
        engine
    }

    fn sandbox(&self, limits: Limits, secrets: Arc<dyn SecretSource>) -> Arc<Sandbox> {
        let sandbox = Sandbox::new(
            SandboxConfig {
                limits,
                allow_http_loopback: false,
            },
            secrets,
        )
        .unwrap();
        Arc::new(sandbox)
    }

    /// Merge a new allowlist into the main branch and load it.
    async fn merge_allowlist(&self, entries: &[ConnectorEntry]) {
        self.merge_text(yaml(entries)).await;
    }

    /// The same with any text in the file.
    async fn merge_text(&self, text: String) {
        let forge = &self.engine.forge;
        let pr = forge
            .open_pr(NewPr {
                branch: format!("allowlist-{}", self.engine.now().timestamp_micros()),
                base: forge.head().await.unwrap().unwrap(),
                title: "Change the allowlist".into(),
                body: String::new(),
                message: "Change the allowlist".into(),
                author: None,
                changes: vec![FileChange {
                    path: config_file("connectors"),
                    content: Some(text.into_bytes()),
                }],
            })
            .await
            .unwrap();
        forge.merge(&pr, "Change the allowlist").await.unwrap();
        self.engine.sync().await.unwrap();
    }

    fn pass(&self, seconds: i64) {
        self.clock.advance(chrono::Duration::seconds(seconds));
    }

    /// Take everything from the queue.
    async fn take(&self) -> Vec<Event> {
        take(&self.queue).await
    }

    async fn cursor(&self, name: &str) -> Option<String> {
        let v = self.store.kv_get(CURSOR, name).await.unwrap()?;
        Some(v.as_str().unwrap().to_string())
    }

    async fn audits(&self, action: &str) -> Vec<AuditEntry> {
        self.store
            .audit_query(&AuditQuery {
                action: Some(action.into()),
                ..Default::default()
            })
            .await
            .unwrap()
    }

    async fn health(&self) -> Value {
        let admin = Actor::system("admin");
        serde_json::to_value(self.engine.health(&admin).await.unwrap()).unwrap()
    }

    async fn stop(&self, on: bool) {
        self.engine
            .emergency_stop(&Actor::system("admin"), "ingest", on, "test")
            .await
            .unwrap();
    }
}

struct Packages {
    dir: PathBuf,
    key: KeyPair,
}

impl Packages {
    /// Write a package and give its allowlist entry: polled every minute.
    fn add(&self, name: &str, guest: &Guest) -> ConnectorEntry {
        self.add_with(name, guest, |_| {})
    }

    fn add_with(
        &self,
        name: &str,
        guest: &Guest,
        change: impl FnOnce(&mut Manifest),
    ) -> ConnectorEntry {
        let mut manifest = Manifest {
            name: name.into(),
            version: "1.0.0".into(),
            abi: ABI.into(),
            description: "A test connector".into(),
            publisher: "Acme".into(),
            license: "MIT".into(),
            data_types: vec![EventKind::Chat],
            languages: vec!["*".into()],
            hosts: vec![],
            secrets: vec![],
            poll: true,
            webhook: false,
        };
        change(&mut manifest);
        let file = pack(&component(guest), &manifest).unwrap();
        // The file name does not matter.
        let sha256 = package::digest(&file);
        std::fs::write(self.dir.join(format!("{}.wasm", &sha256[..16])), &file).unwrap();
        ConnectorEntry {
            name: name.into(),
            version: "1.0.0".into(),
            tier: Tier::Community,
            signature: sign(&self.key.secret, &sha256).unwrap(),
            sha256,
            publisher_key: self.key.public.clone(),
            hosts: vec![],
            secrets: vec![],
            data_types: None,
            languages: vec![],
            poll_seconds: 60,
            config: Value::Null,
        }
    }
}

fn batch(ids: &[&str], cursor: Option<&str>, more: bool) -> GBatch {
    GBatch {
        events: ids
            .iter()
            .map(|id| GEvent::chat(id, &format!("We agreed on item {id}.")))
            .collect(),
        cursor: cursor.map(str::to_string),
        more,
    }
}

/// First `a` with cursor c1, then `b` with cursor c2, then nothing new.
fn two_steps(more: bool) -> Guest {
    Guest::Script {
        entries: vec![
            (None, Ok(batch(&["a"], Some("c1"), more))),
            (Some("c1".into()), Ok(batch(&["b"], Some("c2"), false))),
        ],
        default: Ok(GBatch::default()),
        reply: None,
    }
}

fn ids(events: &[Event]) -> Vec<&str> {
    events.iter().map(|e| e.id.as_str()).collect()
}

async fn state(r: &Runner, name: &str) -> ConnectorState {
    r.state(name).await.unwrap().unwrap()
}

fn error_of(reports: &[PollReport], name: &str) -> String {
    reports
        .iter()
        .find(|r| r.connector == name)
        .and_then(|r| r.error.clone())
        .unwrap_or_else(|| panic!("no error of {name} in {reports:?}"))
}

// -------------------------------------------------------------------- polls

#[tokio::test]
async fn events_reach_the_queue_with_source_people_and_team() {
    let event = GEvent {
        people: vec!["u-1".into(), "sam@example.com".into()],
        team: Some("payments".into()),
        title: Some("Timeouts".into()),
        links: vec![("url".into(), "https://chat.example.com/a".into())],
        ..GEvent::chat("a", "We set the timeout to 10s.")
    };
    let w = World::new(|p| {
        let guest = Guest::fixed(GBatch {
            events: vec![event],
            ..Default::default()
        });
        vec![p.add("acme-chat", &guest)]
    })
    .await;
    w.engine
        .map_identity(&Actor::system("admin"), "acme-chat", "u-1", "emp-123")
        .await
        .unwrap();

    let r = w.runner();
    let reports = r.cycle().await;
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(reports[0].events, 1, "{reports:?}");
    let events = w.take().await;
    assert_eq!(events.len(), 1);
    let e = &events[0];
    assert_eq!(e.source, "acme-chat", "the host sets the source");
    assert_eq!(e.submitted_by.as_deref(), Some("acme-chat"));
    assert_eq!(e.people[0], "emp-123");
    assert!(e.people[1].starts_with("ext-"), "{:?}", e.people);
    assert!(
        !serde_json::to_string(e)
            .unwrap()
            .contains("sam@example.com")
    );
    assert_eq!(e.team.as_deref(), Some("payments"));
    assert_eq!(e.title.as_deref(), Some("Timeouts"));
    assert_eq!(e.time.to_rfc3339(), "2026-12-05T10:00:00+00:00");
    assert_eq!(e.links[0].target, "https://chat.example.com/a");

    // The load is on record with what the manifest declares.
    let loaded = w.audits("connector.loaded").await;
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].target, "acme-chat");
    assert_eq!(loaded[0].detail["data_types"], json!(["chat"]));
    assert_eq!(loaded[0].detail["languages"], json!(["*"]));
    let health = w.health().await;
    let c = &health["connectors"]["acme-chat"];
    assert_eq!(c["state"], "ok");
    assert_eq!(c["version"], "1.0.0");
    assert_eq!(c["events"], 1);
    assert!(c["last_success"].is_string());
}

#[tokio::test]
async fn a_polled_event_becomes_a_card() {
    let w = World::new(|p| {
        let text = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";
        let guest = Guest::fixed(GBatch {
            events: vec![GEvent {
                team: Some("payments".into()),
                ..GEvent::chat("a", text)
            }],
            ..Default::default()
        });
        vec![p.add("acme-chat", &guest)]
    })
    .await;
    w.runner().cycle().await;
    let report = w.engine.run_pipeline().await.unwrap();
    assert_eq!(report.events, 1, "{report:?}");
    let source = w.store.get_source("acme-chat:a").await.unwrap().unwrap();
    assert!(
        matches!(&source.outcome, ygg_core::ports::SourceOutcome::Carded { cards, .. } if cards.len() == 1),
        "{source:?}"
    );
}

#[tokio::test]
async fn polls_wait_for_their_time_and_the_cursor_survives_a_new_runner() {
    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(false))]).await;
    let r = w.runner();
    r.cycle().await;
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c1"));
    // Not due yet.
    w.pass(59);
    assert!(r.cycle().await.is_empty());
    assert_eq!(r.file_reads(), 1, "the package was read once");

    // A new process on the same store goes on from the cursor, and it also
    // knows when the last poll was.
    let r2 = w.runner();
    assert!(r2.cycle().await.is_empty());
    w.pass(1);
    assert_eq!(r2.cycle().await[0].events, 1);
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c2"));
    assert_eq!(ids(&w.take().await), ["a", "b"]);
    // `none` as the next cursor keeps the old one.
    w.pass(60);
    assert_eq!(r2.cycle().await[0].events, 0);
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c2"));
}

#[tokio::test]
async fn more_is_followed_up_to_the_cap() {
    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(true))]).await;
    let reports = w.runner().cycle().await;
    assert_eq!((reports[0].batches, reports[0].events), (2, 2));
    assert_eq!(ids(&w.take().await), ["a", "b"]);

    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(true))]).await;
    let config = RunnerConfig {
        max_batches: 1,
        ..w.config()
    };
    let r = w.runner_with(config, Limits::default());
    assert_eq!(r.cycle().await[0].batches, 1);
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c1"));

    // `more` without a new cursor would never end.
    let w = World::new(|p| {
        let stuck = Guest::fixed(batch(&["a"], None, true));
        vec![p.add("stuck", &stuck)]
    })
    .await;
    let reports = w.runner().cycle().await;
    assert_eq!(reports[0].batches, 1);
    assert!(error_of(&reports, "stuck").contains("cursor did not move"));
}

#[tokio::test]
async fn the_same_batch_twice_is_not_doubled() {
    let w = World::new(|p| {
        let same = Guest::fixed(batch(&["a", "b"], None, false));
        vec![p.add("acme-chat", &same)]
    })
    .await;
    let r = w.runner();
    r.cycle().await;
    w.pass(60);
    assert_eq!(r.cycle().await[0].events, 2, "submitted again");
    assert_eq!(w.queue.depth().await.unwrap(), 2);
    assert_eq!(ids(&w.take().await), ["a", "b"]);
}

#[tokio::test]
async fn one_bad_event_does_not_block_the_others() {
    let bad_time = GEvent {
        time: "yesterday".into(),
        ..GEvent::chat("t", "text")
    };
    // A connector must not claim that a card comes from another source.
    let forged = GEvent {
        links: vec![("source".into(), "hr-system:1".into())],
        ..GEvent::chat("f", "text")
    };
    let empty = GEvent::chat("e", " ");
    let huge = GEvent::chat("h", &"x".repeat(ygg_core::event::MAX_EVENT_BYTES));
    let w = World::new(|p| {
        let guest = Guest::fixed(GBatch {
            events: vec![bad_time, forged, empty, huge, GEvent::chat("good", "text")],
            cursor: Some("c1".into()),
            more: false,
        });
        vec![p.add("acme-chat", &guest)]
    })
    .await;
    let r = w.runner();
    let reports = r.cycle().await;
    assert_eq!((reports[0].events, reports[0].refused_events), (1, 4));
    assert_eq!(ids(&w.take().await), ["good"]);
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c1"));
    let s = state(&r, "acme-chat").await;
    assert_eq!((s.state, s.refused_events), (RunState::Ok, 4));
    let error = s.last_error.unwrap();
    assert!(
        error.starts_with("events that are too large or have bad fields were not submitted (4);"),
        "{error}"
    );
    assert!(error.contains("not in RFC 3339"), "{error}");
    // One line in the audit log, not one for each event.
    assert_eq!(w.audits("error.connector").await.len(), 1);
}

/// The allowlist says which kinds of items a connector can bring.
#[tokio::test]
async fn an_event_of_a_kind_that_is_not_allowed_is_left_out() {
    let events = || {
        let mail = GEvent {
            kind: 6,
            ..GEvent::chat("mail", "We agreed by mail.")
        };
        vec![mail, GEvent::chat("chat", "We agreed in the chat.")]
    };
    let w = World::new(|p| {
        let guest = Guest::Script {
            entries: vec![],
            default: Ok(GBatch {
                events: events(),
                cursor: Some("c1".into()),
                more: false,
            }),
            reply: Some(GReply {
                status: 200,
                content_type: None,
                echo: false,
                events: events(),
            }),
        };
        let mut entry = p.add_with("acme-chat", &guest, |m| {
            m.data_types = vec![EventKind::Chat, EventKind::Email];
            m.languages = vec!["en".into()];
            m.webhook = true;
        });
        entry.data_types = Some(vec![EventKind::Chat, EventKind::Doc]);
        entry.languages = vec!["en".into(), "ja".into()];
        vec![entry]
    })
    .await;
    let r = w.runner();
    let report = &r.cycle().await[0];
    assert_eq!((report.events, report.left_out_events), (1, 1));
    assert_eq!((report.refused_events, report.error.as_ref()), (0, None));
    assert_eq!(ids(&w.take().await), ["chat"]);
    // It is a decision of the organization, so it is not an error.
    let s = state(&r, "acme-chat").await;
    assert_eq!((s.state, s.left_out_events), (RunState::Ok, 1));
    assert_eq!((s.refused_events, s.last_error), (0, None));
    let hints = s.warnings.join("\n");
    for hint in [
        "names the kind email, the allowlist does not grant it",
        "grants the kind doc, the manifest does not name it",
        "wants the language ja, the manifest names only en",
    ] {
        assert!(hints.contains(hint), "{hint}: {hints}");
    }
    assert_eq!(s.warnings.len(), 3, "{hints}");
    let loaded = w.audits("connector.loaded").await;
    assert_eq!(loaded[0].detail["data_types"], json!(["chat", "doc"]));

    let call = WebhookCall {
        method: "POST".into(),
        query: String::new(),
        headers: vec![],
        body: vec![],
    };
    r.webhook("acme-chat", call).await.unwrap();
    let s = state(&r, "acme-chat").await;
    assert_eq!((s.events, s.left_out_events), (2, 2));
    assert_eq!(s.last_webhook_error, None);
}

#[tokio::test]
async fn two_processes_do_not_poll_at_once() {
    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(false))]).await;
    let held = w
        .store
        .try_lease("connector/acme-chat", "other", Duration::from_secs(30))
        .await
        .unwrap();
    assert!(held);
    let r = w.runner();
    assert!(r.cycle().await.is_empty());
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    w.pass(31);
    assert_eq!(r.cycle().await[0].events, 1);
    // The runner gave the lease back at the end.
    let free = w
        .store
        .try_lease("connector/acme-chat", "other", Duration::from_secs(30))
        .await
        .unwrap();
    assert!(free);
}

// ---------------------------------------------------------------- allowlist

#[tokio::test]
async fn a_merged_allowlist_starts_and_stops_connectors() {
    let w = World::new(|_| vec![]).await;
    let r = w.runner();
    let entry = w.packages().add("acme-chat", &two_steps(false));
    // The file alone does nothing.
    assert!(r.cycle().await.is_empty());

    w.merge_allowlist(std::slice::from_ref(&entry)).await;
    assert_eq!(r.cycle().await[0].events, 1);
    assert_eq!(w.health().await["connectors"]["acme-chat"]["state"], "ok");

    w.pass(60);
    w.merge_allowlist(&[]).await;
    assert!(r.cycle().await.is_empty());
    assert_eq!(ids(&w.take().await), ["a"], "it did not run again");
    assert_eq!(w.health().await["connectors"], json!({}));
    assert_eq!(w.audits("connector.removed").await.len(), 1);

    // It comes back and goes on where it stopped.
    w.pass(1);
    w.merge_allowlist(&[entry]).await;
    r.cycle().await;
    assert_eq!(ids(&w.take().await), ["b"]);
}

#[tokio::test]
async fn packages_that_fail_the_checks_are_refused() {
    let w = World::new(|p| {
        let guest = Guest::fixed(batch(&["a"], None, false));
        let good = p.add("good", &guest);
        let mut wrong_key = p.add("wrong-key", &guest);
        wrong_key.publisher_key = generate_key().unwrap().public;
        let mut missing = p.add("missing", &guest);
        missing.sha256 = "0".repeat(64);
        // The package of `good` under another name.
        let mut renamed = good.clone();
        renamed.name = "renamed".into();
        // The name that marks what people log themselves.
        let reserved = p.add("harness", &guest);
        vec![good, wrong_key, missing, renamed, reserved]
    })
    .await;
    let r = w.runner();
    let reports = r.cycle().await;
    assert!(error_of(&reports, "wrong-key").contains("does not match"));
    assert!(error_of(&reports, "missing").contains("packages folder"));
    assert!(error_of(&reports, "renamed").contains("names the connector"));
    assert!(error_of(&reports, "harness").contains("reserved"));
    let events = w.take().await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].source, "good");
    let health = w.health().await;
    for name in ["wrong-key", "missing", "renamed", "harness"] {
        assert_eq!(health["connectors"][name]["state"], "refused", "{name}");
        assert!(health["connectors"][name]["last_error"].is_string());
    }
    // A refusal is reported and audited once, not on every pass.
    assert!(r.cycle().await.is_empty());
    assert_eq!(w.audits("connector.refused").await.len(), 4);
    // The admins hear of each one, also only once: a new process knows it.
    let mut notices = w.notices.take();
    notices.sort();
    assert_eq!(notices.len(), 4);
    assert!(
        notices[0].starts_with("source_failing: The connector harness does not run: "),
        "{notices:?}"
    );
    assert!(w.runner().cycle().await.iter().all(|r| r.error.is_some()));
    assert!(w.notices.take().is_empty());
}

#[tokio::test]
async fn a_package_file_that_arrives_later_is_loaded() {
    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(false))]).await;
    let file = std::fs::read_dir(w.packages().dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let bytes = std::fs::read(&file).unwrap();
    // One changed byte in the file: its hash is not the pinned one.
    let mut changed = bytes.clone();
    *changed.last_mut().unwrap() ^= 1;
    std::fs::write(&file, &changed).unwrap();
    let r = w.runner();
    assert!(error_of(&r.cycle().await, "acme-chat").contains("pinned sha256"));
    assert_eq!(state(&r, "acme-chat").await.state, RunState::Refused);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    assert_eq!(w.notices.take().len(), 1);

    std::fs::write(file.with_file_name("right.wasm"), &bytes).unwrap();
    assert_eq!(r.cycle().await[0].events, 1);
    let s = state(&r, "acme-chat").await;
    assert_eq!((s.state, s.last_error), (RunState::Ok, None));
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The connector acme-chat works again"]
    );
}

// ------------------------------------------------------- more than one process

/// The names in the state of the connectors.
async fn rows(w: &World) -> Vec<String> {
    let rows = w.store.kv_list(CONNECTOR_STATE).await.unwrap();
    rows.into_iter().map(|(name, _)| name).collect()
}

/// A process that starts while the policy on the main branch is broken knows no
/// connector. The other processes go on with the last good policy.
#[tokio::test]
async fn a_process_without_a_policy_leaves_the_connectors_alone() {
    let w = World::new(|p| vec![p.add_with("acme-chat", &two_steps(false), |m| m.webhook = true)])
        .await;
    let a = w.runner();
    assert_eq!(a.cycle().await[0].events, 1);
    w.merge_text("connectors: [{ name: }]".into()).await;
    let b = w.runner_on(w.second_engine().await);
    assert!(b.cycle().await.is_empty());
    assert_eq!(rows(&w).await, ["acme-chat"]);
    assert!(w.audits("connector.removed").await.is_empty());
    // Nobody knows there what is allowed, so the service sends it again.
    assert_eq!(
        b.admit_webhook("acme-chat").await,
        Err(WebhookError::Unavailable)
    );

    assert!(a.cycle().await.is_empty(), "it is not due");
    w.pass(60);
    assert_eq!(a.cycle().await[0].events, 1);
    assert_eq!(a.admit_webhook("nobody").await, Err(WebhookError::NotFound));
}

/// Only one process merges. The others have the older list until they look.
#[tokio::test]
async fn a_process_with_an_old_policy_neither_deletes_nor_polls() {
    let w = World::new(|p| vec![p.add("old", &two_steps(false))]).await;
    let a = w.runner();
    let b = w.runner_on(w.second_engine().await);
    b.cycle().await;
    assert_eq!(rows(&w).await, ["old"]);

    w.merge_allowlist(&[w.packages().add("new", &two_steps(false))])
        .await;
    assert_eq!(a.cycle().await[0].connector, "new");
    assert_eq!(rows(&w).await, ["new"]);
    // `old` would be due, and the row of `new` must stay.
    w.pass(30);
    assert!(b.cycle().await.is_empty());
    assert_eq!(rows(&w).await, ["new"]);
    let removed = w.audits("connector.removed").await;
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].target, "old");
}

/// A policy that cannot be read can have taken a connector away.
#[tokio::test]
async fn a_process_that_cannot_read_the_newest_policy_waits() {
    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(false))]).await;
    let r = w.runner();
    r.cycle().await;
    let gone = json!({ "type": "wasm", "state": "ok" });
    w.store.kv_put(CONNECTOR_STATE, "gone", gone).await.unwrap();
    let commit = w.engine.loaded().head.clone();
    let main = |commit: String| w.store.kv_put("sync", "main", json!(commit));
    main("0".repeat(40)).await.unwrap();
    w.pass(60);
    assert!(r.cycle().await.is_empty());
    assert_eq!(rows(&w).await, ["acme-chat", "gone"]);
    main(commit).await.unwrap();
    assert_eq!(r.cycle().await[0].events, 1);
    assert_eq!(rows(&w).await, ["acme-chat"]);
}

/// The same for a webhook. The service sends the call again after a 503.
#[tokio::test]
async fn a_process_that_cannot_read_the_newest_policy_takes_no_webhook() {
    let guest = hook_guest(vec![GEvent::chat("h", "text")]);
    let w = World::new(|p| vec![p.add_with("hook", &guest, |m| m.webhook = true)]).await;
    let r = w.runner();
    let hooks = Hooks::new(&r).await;
    assert_eq!(hooks.post("hook", "x").await.status(), 202);
    assert_eq!(ids(&w.take().await), ["h"]);
    let commit = w.engine.loaded().head.clone();
    let main = |commit: String| w.store.kv_put("sync", "main", json!(commit));
    main("0".repeat(40)).await.unwrap();
    assert_eq!(
        r.admit_webhook("hook").await,
        Err(WebhookError::Unavailable)
    );
    assert_eq!(hooks.post("hook", "x").await.status(), 503);
    main(commit).await.unwrap();
    assert_eq!(r.admit_webhook("hook").await, Ok(()));
}

/// Another process took the connector away. The first call finds it out.
#[tokio::test]
async fn a_webhook_call_counts_against_the_newest_policy() {
    let guest = hook_guest(vec![GEvent::chat("h", "text")]);
    let w = World::new(|p| vec![p.add_with("hook", &guest, |m| m.webhook = true)]).await;
    let gateway = w.runner_on(w.second_engine().await);
    assert_eq!(gateway.admit_webhook("hook").await, Ok(()));
    w.merge_allowlist(&[]).await;
    assert_eq!(
        gateway.admit_webhook("hook").await,
        Err(WebhookError::NotFound)
    );
}

/// The last good policy can be older than a good one that this process missed.
#[tokio::test]
async fn a_process_with_a_broken_policy_on_main_deletes_nothing() {
    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(false))]).await;
    let r = w.runner();
    r.cycle().await;
    w.merge_text("connectors: 5".into()).await;
    let other = json!({ "type": "wasm", "state": "ok" });
    w.store
        .kv_put(CONNECTOR_STATE, "other", other)
        .await
        .unwrap();
    w.pass(60);
    assert_eq!(r.cycle().await[0].events, 1, "the last good policy counts");
    assert_eq!(rows(&w).await, ["acme-chat", "other"]);
}

// ------------------------------------------------------- the size of the texts

/// A guest can point many events at one large text. What the server writes
/// about them must stay small.
#[tokio::test]
async fn refused_events_keep_little_text() {
    let w = World::new(|_| vec![]).await;
    let raw = |id: &str, time: &str| RawEvent {
        kind: EventKind::Chat,
        id: id.into(),
        time: time.into(),
        people: vec![],
        lang: None,
        team: None,
        title: None,
        content: "text".into(),
        links: vec![],
    };
    let long = "\u{7f}".repeat(900_000);
    let mut events = vec![raw("a", &long), raw(&long, "yesterday")];
    let mut link = raw("b", "2026-12-05T10:00:00Z");
    link.links = vec![(format!("source{}", " ".repeat(900_000)), "x".into())];
    events.push(link);
    events.extend((0..300).map(|i| raw(&format!("e-{i}"), "yesterday")));
    events.push(raw("good", "2026-12-05T10:00:00Z"));
    let ingest = Ingest::new(w.engine.clone(), "acme-chat").unwrap();
    let got = ingest.submit(events).await.unwrap();
    assert_eq!((got.accepted, got.refused_count), (1, 303));
    assert_eq!(got.refused[0].0, "a");
    assert!(got.refused.len() <= 10, "{}", got.refused.len());
    for (id, reason) in &got.refused {
        assert!(
            id.len() <= 300 && reason.len() <= 600,
            "{} {}",
            id.len(),
            reason.len()
        );
    }
}

// ------------------------------------------------------- stop and failures

#[tokio::test]
async fn the_emergency_stop_pauses_polls_and_cursors() {
    let w = World::new(|p| vec![p.add("acme-chat", &two_steps(false))]).await;
    let r = w.runner();
    w.stop(true).await;
    assert!(r.cycle().await.is_empty());
    assert_eq!(w.cursor("acme-chat").await, None);
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    // A pause is not a failure.
    assert_eq!(state(&r, "acme-chat").await.failures, 0);
    assert!(w.audits("error.connector").await.is_empty());

    w.stop(false).await;
    assert_eq!(r.cycle().await[0].events, 1);
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c1"));
}

/// Turns the emergency stop on when a connector reads a secret, so the stop
/// comes in the middle of a poll.
struct StopOnRead(Arc<Engine>);

#[async_trait::async_trait]
impl SecretSource for StopOnRead {
    async fn get(&self, _name: &str) -> ygg_core::Result<Option<String>> {
        self.0
            .emergency_stop(&Actor::system("admin"), "ingest", true, "test")
            .await?;
        Ok(Some("text".into()))
    }
}

#[tokio::test]
async fn a_stop_in_the_middle_of_a_poll_submits_nothing() {
    let w = World::new(|p| {
        let mut e = p.add("acme-chat", &Guest::Secret("TOKEN".into()));
        e.secrets = vec!["TOKEN".into()];
        vec![e]
    })
    .await;
    let secrets = Arc::new(StopOnRead(w.engine.clone()));
    let r = w.runner_from(w.config(), Limits::default(), secrets);
    let reports = r.cycle().await;
    assert_eq!((reports[0].batches, reports[0].error.as_ref()), (0, None));
    assert_eq!(w.queue.depth().await.unwrap(), 0);
    let s = state(&r, "acme-chat").await;
    assert_eq!(
        (s.failures, s.last_run),
        (0, None),
        "it goes on after the stop"
    );

    // Without the stop the same guest gives its event at once.
    w.stop(false).await;
    let r = w.runner_from(w.config(), Limits::default(), {
        let map = [("TOKEN".to_string(), "text".to_string())].into();
        Arc::new(MapSecrets(map))
    });
    assert_eq!(r.cycle().await[0].events, 1);
}

#[tokio::test]
async fn a_failing_connector_backs_off_and_does_not_stop_the_others() {
    let w = World::new(|p| {
        let broken = Guest::Script {
            entries: vec![],
            default: Err("the service said no".into()),
            reply: None,
        };
        let mut broken = p.add("broken", &broken);
        broken.poll_seconds = 10;
        vec![
            broken,
            p.add("trapping", &Guest::Trap),
            p.add("works", &two_steps(false)),
        ]
    })
    .await;
    let r = w.runner();
    let reports = r.cycle().await;
    assert_eq!(reports.len(), 3);
    assert!(error_of(&reports, "broken").contains("the service said no"));
    assert!(error_of(&reports, "trapping").contains("unreachable"));
    assert_eq!(ids(&w.take().await), ["a"]);

    let health = w.health().await;
    let c = &health["connectors"]["broken"];
    assert_eq!(c["state"], "error");
    assert_eq!(c["failures"], 1);
    assert!(
        c["last_error"]
            .as_str()
            .unwrap()
            .contains("the service said no")
    );
    assert_eq!(health["connectors"]["works"]["state"], "ok");
    let recent = health["recent_errors"].to_string();
    assert!(recent.contains("error.connector"), "{recent}");

    // It polls every 10 s, but after a failure it waits 30 s, then 60 s.
    w.pass(29);
    assert!(r.cycle().await.is_empty());
    w.pass(1);
    assert_eq!(r.cycle().await.len(), 1);
    assert_eq!(state(&r, "broken").await.failures, 2);
    w.pass(59);
    assert!(!r.cycle().await.iter().any(|x| x.connector == "broken"));
    w.pass(1);
    assert!(r.cycle().await.iter().any(|x| x.connector == "broken"));

    // After an hour the admins hear of it, once. A new process knows that.
    assert!(w.notices.take().is_empty());
    w.pass(3600);
    r.cycle().await;
    let mut notices = w.notices.take();
    notices.sort();
    assert_eq!(notices.len(), 2, "{notices:?}");
    let want = "source_failing: The connector broken has failed for 61 minutes: ";
    assert!(notices[0].starts_with(want), "{notices:?}");
    assert!(notices[0].contains("the service said no"), "{notices:?}");
    w.pass(3600);
    assert!(!w.runner().cycle().await.is_empty());
    assert!(w.notices.take().is_empty());

    // It works again, with the next version.
    let fixed = w.packages().add("broken", &two_steps(false));
    w.merge_allowlist(&[fixed]).await;
    r.cycle().await;
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The connector broken works again"]
    );
}

/// A fault of the server itself while it works for a connector.
struct Panics;

#[async_trait::async_trait]
impl SecretSource for Panics {
    async fn get(&self, _name: &str) -> ygg_core::Result<Option<String>> {
        panic!("a fault in the server");
    }
}

#[tokio::test]
async fn a_panic_in_the_server_is_a_failure_of_that_connector_only() {
    let w = World::new(|p| {
        let mut e = p.add("acme-chat", &Guest::Secret("TOKEN".into()));
        e.secrets = vec!["TOKEN".into()];
        vec![e, p.add("works", &two_steps(false))]
    })
    .await;
    let r = w.runner_from(w.config(), Limits::default(), Arc::new(Panics));
    let reports = r.cycle().await;
    assert!(error_of(&reports, "acme-chat").contains("the server failed"));
    assert_eq!(ids(&w.take().await), ["a"]);
    let s = state(&r, "acme-chat").await;
    assert_eq!((s.state, s.failures), (RunState::Error, 1));
    let free = w
        .store
        .try_lease("connector/acme-chat", "other", Duration::from_secs(30));
    assert!(free.await.unwrap(), "the lease came back");
}

#[tokio::test]
async fn a_secret_in_a_bad_event_is_not_on_record() {
    // The error shows the line break and the quote as escapes.
    let value = ["very", "private\"", "\nvalue"].join("-");
    let w = World::new(|p| {
        let mut e = p.add("acme-chat", &Guest::SecretId("TOKEN".into()));
        e.secrets = vec!["TOKEN".into()];
        vec![e]
    })
    .await;
    let map = [("TOKEN".to_string(), value.clone())].into();
    let r = w.runner_from(w.config(), Limits::default(), Arc::new(MapSecrets(map)));
    r.cycle().await;
    let text = state(&r, "acme-chat").await.last_error.unwrap();
    assert!(text.contains("[secret TOKEN]"), "{text}");
    let audits = format!("{:?}", w.audits("error.connector").await);
    assert!(audits.contains("[secret TOKEN]"), "{audits}");
    assert!(!text.contains("private") && !audits.contains("private"));
}

#[tokio::test]
async fn a_failed_batch_does_not_move_the_cursor() {
    let w = World::new(|p| {
        // The second batch holds a kind that the manifest does not declare.
        let mail = GEvent {
            kind: 6,
            ..GEvent::chat("mail", "text")
        };
        let guest = Guest::Script {
            entries: vec![
                (None, Ok(batch(&["a"], Some("c1"), true))),
                (
                    Some("c1".into()),
                    Ok(GBatch {
                        events: vec![GEvent::chat("b", "text"), mail],
                        cursor: Some("c2".into()),
                        more: false,
                    }),
                ),
            ],
            default: Ok(GBatch::default()),
            reply: None,
        };
        vec![p.add("acme-chat", &guest)]
    })
    .await;
    let r = w.runner();
    let reports = r.cycle().await;
    assert!(error_of(&reports, "acme-chat").contains("does not declare"));
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c1"));
    assert_eq!(ids(&w.take().await), ["a"]);
    assert_eq!(state(&r, "acme-chat").await.events, 1);
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !done().await {
        assert!(Instant::now() < end, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The background loop: a connector in a busy loop holds only its own turn.
#[tokio::test]
async fn the_loop_serves_others_while_one_hangs_and_stops_on_request() {
    let w = World::new(|p| {
        vec![
            p.add("hangs", &Guest::Spin),
            p.add("works", &two_steps(false)),
        ]
    })
    .await;
    let limits = Limits {
        timeout: Duration::from_secs(3),
        fuel: u64::MAX,
        ..Default::default()
    };
    let r = w.runner_with(w.config(), limits);
    // The row is missing until the package is loaded.
    let failures = async || r.state("hangs").await.unwrap().map_or(0, |s| s.failures);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(r.clone().run(cancel.clone()));
    let start = Instant::now();
    until("the first poll", async || {
        w.queue.depth().await.unwrap() == 1
    })
    .await;
    w.pass(60);
    until("the second poll", async || {
        w.queue.depth().await.unwrap() == 2
    })
    .await;
    if start.elapsed() < Duration::from_secs(3) {
        assert_eq!(failures().await, 0, "it still runs");
    }
    until("the timeout", async || failures().await >= 1).await;
    assert!(
        state(&r, "hangs")
            .await
            .last_error
            .unwrap()
            .contains("took longer")
    );
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the loop ends")
        .unwrap();
}

#[tokio::test]
async fn a_poll_that_the_shutdown_stops_gives_its_lease_back() {
    let w = World::new(|p| vec![p.add("hangs", &Guest::Spin)]).await;
    let config = RunnerConfig {
        shutdown_grace: Duration::from_millis(50),
        ..w.config()
    };
    let limits = Limits {
        fuel: u64::MAX,
        ..Default::default()
    };
    let r = w.runner_with(config, limits);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(r.clone().run(cancel.clone()));
    let lease = async |holder: &str| {
        let second = Duration::from_secs(1);
        w.store
            .try_lease("connector/hangs", holder, second)
            .await
            .unwrap()
    };
    until("the poll runs", async || {
        r.state("hangs")
            .await
            .unwrap()
            .is_some_and(|s| s.last_run.is_some())
    })
    .await;
    assert!(!lease("other").await, "the running poll has the lease");
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the loop ends")
        .unwrap();
    assert!(lease("other").await, "the next start does not wait for it");
}

/// Gives a secret only when the test opens the gate, so a poll runs for as
/// long as the test wants.
struct Gate(tokio::sync::Semaphore);

#[async_trait::async_trait]
impl SecretSource for Gate {
    async fn get(&self, _name: &str) -> ygg_core::Result<Option<String>> {
        self.0.acquire().await.unwrap().forget();
        Ok(Some("text".into()))
    }
}

/// A connector that waits at the gate and then gives one event.
async fn gated() -> (World, Arc<Gate>) {
    let w = World::new(|p| {
        let mut e = p.add("acme-chat", &Guest::Secret("TOKEN".into()));
        e.secrets = vec!["TOKEN".into()];
        e.poll_seconds = 86_400;
        vec![e]
    })
    .await;
    (w, Arc::new(Gate(tokio::sync::Semaphore::new(0))))
}

/// The lease is there while a poll runs.
async fn polls(w: &World) -> bool {
    let lease = w
        .store
        .try_lease("connector/acme-chat", "x", Duration::ZERO);
    !lease.await.unwrap()
}

#[tokio::test]
async fn a_poll_that_ends_in_time_is_kept_at_the_shutdown() {
    let (w, gate) = gated().await;
    let r = w.runner_from(w.config(), Limits::default(), gate.clone());
    let cancel = CancellationToken::new();
    let task = tokio::spawn(r.clone().run(cancel.clone()));
    until("the poll runs", async || polls(&w).await).await;
    cancel.cancel();
    gate.0.add_permits(1);
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("the loop ends")
        .unwrap();
    assert_eq!(ids(&w.take().await), ["secret"]);
    let s = state(&r, "acme-chat").await;
    assert_eq!((s.state, s.events, s.failures), (RunState::Ok, 1, 0));
    assert!(s.last_success.is_some());
}

#[tokio::test]
async fn a_poll_that_the_shutdown_stopped_runs_again_at_the_next_start() {
    let (w, gate) = gated().await;
    let config = RunnerConfig {
        shutdown_grace: Duration::from_millis(50),
        ..w.config()
    };
    let r = w.runner_from(config, Limits::default(), gate.clone());
    let cancel = CancellationToken::new();
    let task = tokio::spawn(r.clone().run(cancel.clone()));
    until("the poll runs", async || polls(&w).await).await;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("the loop ends")
        .unwrap();
    assert!(w.take().await.is_empty());
    // It is not a failure, and the event does not wait a day.
    gate.0.add_permits(1);
    let next = w.runner_from(w.config(), Limits::default(), gate);
    assert_eq!(next.cycle().await[0].events, 1);
    assert_eq!(state(&next, "acme-chat").await.failures, 0);
    assert_eq!(ids(&w.take().await), ["secret"]);
}

// ------------------------------------------------- outages of store and queue

/// `a`, `b` and `c` with cursor c1, then nothing new.
fn three_events() -> Guest {
    Guest::Script {
        entries: vec![(None, Ok(batch(&["a", "b", "c"], Some("c1"), false)))],
        default: Ok(GBatch::default()),
        reply: None,
    }
}

#[tokio::test]
async fn an_outage_in_the_middle_of_a_batch_loses_nothing() {
    for (call, queued) in [
        ("publish acme-chat:b", 1),
        ("kv_put \"connector.cursor\"", 3),
        ("kv_get \"connector.cursor\"", 0),
        ("kv_get \"identity\"", 0),
    ] {
        let w = World::new(|p| {
            let mut guest = batch(&["a", "b", "c"], Some("c1"), false);
            guest.events[0].people = vec!["u-1".into()];
            vec![p.add(
                "acme-chat",
                &Guest::Script {
                    entries: vec![(None, Ok(guest))],
                    default: Ok(GBatch::default()),
                    reply: None,
                },
            )]
        })
        .await;
        let r = w.runner();
        w.faults.lose(call);
        let error = error_of(&r.cycle().await, "acme-chat");
        assert!(error.contains("connection lost"), "{call}: {error}");
        assert_eq!(w.queue.depth().await.unwrap(), queued, "{call}");
        assert_eq!(w.cursor("acme-chat").await, None, "{call}");
        assert_eq!(state(&r, "acme-chat").await.failures, 1, "{call}");

        w.faults.clear();
        w.pass(60);
        let report = &r.cycle().await[0];
        assert_eq!((report.events, report.error.as_ref()), (3, None), "{call}");
        assert_eq!(ids(&w.take().await), ["a", "b", "c"], "{call}");
        assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c1"), "{call}");
    }
}

#[tokio::test]
async fn an_event_that_the_queue_never_takes_does_not_block_the_others() {
    let w = World::new(|p| vec![p.add("acme-chat", &three_events())]).await;
    w.faults.set(|call| {
        (call == "publish acme-chat:b").then(|| Error::invalid("the message is too large"))
    });
    let r = w.runner();
    let report = &r.cycle().await[0];
    assert_eq!((report.events, report.refused_events), (2, 1));
    assert_eq!(ids(&w.take().await), ["a", "c"]);
    let error = state(&r, "acme-chat").await.last_error.unwrap();
    assert!(error.contains("\"b\": the message is too large"), "{error}");
}

/// The store was so slow that the lease ended, and another process went on.
#[tokio::test]
async fn a_process_that_lost_its_lease_does_not_move_the_cursor_back() {
    let w = World::new(|p| vec![p.add("acme-chat", &three_events())]).await;
    let (clock, store) = (w.clock.clone(), w.store.clone());
    w.faults.set(move |call| {
        if call == "publish acme-chat:c" {
            clock.advance(chrono::Duration::hours(1));
            futures::executor::block_on(async {
                let hour = Duration::from_secs(3600);
                let lease = store.try_lease("connector/acme-chat", "other", hour);
                assert!(lease.await.unwrap());
                let cursor = store.kv_put(CURSOR, "acme-chat", json!("c9"));
                cursor.await.unwrap();
            });
        }
        None
    });
    let reports = w.runner().cycle().await;
    assert_eq!(reports[0].error, None);
    assert_eq!(w.cursor("acme-chat").await.as_deref(), Some("c9"));
}

// ---------------------------------------------------------- names of sources

/// A connector and a webhook with the same name would share event ids and
/// people.
#[tokio::test]
async fn a_connector_with_the_name_of_another_source_is_refused() {
    let w = World::new(|p| {
        let hook = |name: &str| p.add_with(name, &hook_guest(vec![]), |m| m.webhook = true);
        vec![hook("acme-tickets"), hook("notes"), hook("free")]
    })
    .await;
    let connect = |config: Value| {
        let mut config: ConnectConfig = serde_json::from_value(config).unwrap();
        config.resolve_paths(w.dir.path());
        let env = |_: &str| Some("a-test-value-for-signing".to_string());
        Connect::with_env(w.engine.clone(), config, env).unwrap()
    };
    let c = connect(json!({
        "webhooks": [{ "source": "acme-tickets", "secret_env": ["A"] }],
        "folders": [{ "source": "notes", "path": "drop" }],
    }));
    let reports = c.runner().cycle().await;
    for name in ["acme-tickets", "notes"] {
        let error = error_of(&reports, name);
        assert!(error.contains("webhook or drop folder"), "{error}");
        assert_eq!(state(c.runner(), name).await.state, RunState::Refused);
    }
    assert_eq!(state(c.runner(), "free").await.state, RunState::Ok);
    assert_eq!(w.audits("connector.refused").await.len(), 2);
    let hooks = Hooks::new(c.runner()).await;
    assert_eq!(hooks.post("notes", "x").await.status(), 404);
    assert_eq!(hooks.post("free", "x").await.status(), 202);

    // A new deployment config without the two sources: the connectors run.
    let c = connect(json!({}));
    assert!(c.runner().cycle().await.iter().all(|r| r.error.is_none()));
    assert_eq!(state(c.runner(), "notes").await.state, RunState::Ok);
}

// ----------------------------------------------------------------- webhooks

struct Hooks {
    url: String,
    client: ygg_http::reqwest::Client,
}

impl Hooks {
    async fn new(r: &Arc<Runner>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = webhook::router(r.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            url,
            client: ygg_http::client(Duration::from_secs(20)),
        }
    }
    async fn post(&self, name: &str, body: &str) -> ygg_http::reqwest::Response {
        self.client
            .post(format!("{}/connectors/{name}/webhook", self.url))
            .body(body.to_string())
            .send()
            .await
            .unwrap()
    }
}

fn hook_guest(events: Vec<GEvent>) -> Guest {
    Guest::Script {
        entries: vec![],
        default: Ok(GBatch::default()),
        reply: Some(GReply {
            status: 202,
            content_type: Some("text/plain; charset=utf-8".into()),
            echo: true,
            events,
        }),
    }
}

#[tokio::test]
async fn webhook_calls_reach_the_guest_and_their_events_the_queue() {
    let w = World::new(|p| {
        let mut hook = p.add_with("hook", &hook_guest(vec![GEvent::chat("h", "text")]), |m| {
            m.webhook = true
        });
        hook.poll_seconds = 0;
        let broken = p.add_with("broken", &Guest::Trap, |m| m.webhook = true);
        vec![hook, broken, p.add("poll-only", &two_steps(false))]
    })
    .await;
    let r = w.runner();
    let hooks = Hooks::new(&r).await;
    let answer = hooks.post("hook", "challenge-1").await;
    assert_eq!(answer.status(), 202);
    assert_eq!(
        answer.headers()["content-type"],
        "text/plain; charset=utf-8"
    );
    assert_eq!(answer.headers()["x-content-type-options"], "nosniff");
    assert_eq!(answer.text().await.unwrap(), "challenge-1");
    let events = w.take().await;
    assert_eq!(ids(&events), ["h"]);
    assert_eq!(events[0].source, "hook");
    let s = state(&r, "hook").await;
    assert_eq!(s.events, 1);
    assert!(s.last_webhook.is_some());

    // Unknown, and known but without a webhook in the manifest.
    assert_eq!(hooks.post("nobody", "x").await.status(), 404);
    assert_eq!(hooks.post("poll-only", "x").await.status(), 404);
    // Only POST.
    let get = hooks
        .client
        .get(format!("{}/connectors/hook/webhook", hooks.url));
    assert_eq!(get.send().await.unwrap().status(), 405);

    // The guest gives an error: the caller learns nothing about it.
    for _ in 0..3 {
        let answer = hooks.post("broken", "x").await;
        assert_eq!(answer.status(), 502);
        assert_eq!(
            answer.text().await.unwrap(),
            "the connector could not handle the call"
        );
    }
    let s = state(&r, "broken").await;
    assert!(
        s.last_webhook_error
            .unwrap()
            .contains("does not serve webhooks")
    );
    assert_eq!(s.failures, 0, "a caller cannot slow the polls down");
    assert_eq!(w.audits("error.connector").await.len(), 1, "one a minute");
    assert!(s.webhook_failing.is_some_and(|f| !f.told));

    // During the emergency stop the service must send it again later.
    w.stop(true).await;
    let answer = hooks.post("hook", "x").await;
    assert_eq!(answer.status(), 503);
    assert!(answer.headers().contains_key("retry-after"));
}

#[tokio::test]
async fn an_outage_in_the_middle_of_a_webhook_call_loses_nothing() {
    let w = World::new(|p| {
        let mut events = vec![
            GEvent::chat("a", "text"),
            GEvent::chat("b", "text"),
            GEvent::chat("c", "text"),
        ];
        events[2].people = vec!["u-1".into()];
        vec![
            p.add_with("hook", &hook_guest(events), |m| m.webhook = true),
            p.add_with("broken", &Guest::Trap, |m| m.webhook = true),
        ]
    })
    .await;
    let r = w.runner();
    let hooks = Hooks::new(&r).await;
    for (call, queued) in [("publish hook:b", 1), ("kv_get \"identity\"", 2)] {
        w.faults.lose(call);
        let answer = hooks.post("hook", "x").await;
        assert_eq!(answer.status(), 503, "{call}");
        assert!(answer.headers().contains_key("retry-after"));
        // The queue drops the repeat of `a`.
        assert_eq!(w.queue.depth().await.unwrap(), queued, "{call}");
    }
    let error = state(&r, "hook").await.last_webhook_error.unwrap();
    assert!(error.contains("connection lost"), "{error}");
    w.faults.clear();
    // The service sends the call again.
    assert_eq!(hooks.post("hook", "x").await.status(), 202);
    assert_eq!(ids(&w.take().await), ["a", "b", "c"]);
    assert_eq!(state(&r, "hook").await.last_webhook_error, None);
}

/// Anyone can send a call that the guest cannot handle. That must not hide
/// that the store does not work.
#[tokio::test]
async fn bad_webhook_calls_do_not_hide_an_outage() {
    let w = World::new(|p| {
        // Without a body the guest gives an event, with one it fails.
        let mut guest = hook_guest(vec![GEvent::chat("a", "text")]);
        if let Guest::Script { reply: Some(r), .. } = &mut guest {
            r.echo = false;
        }
        vec![p.add_with("hook", &guest, |m| m.webhook = true)]
    })
    .await;
    let r = w.runner();
    let hooks = Hooks::new(&r).await;
    assert_eq!(hooks.post("hook", "bad").await.status(), 502);
    w.faults.lose("publish");
    assert_eq!(hooks.post("hook", "").await.status(), 503);
    let error = state(&r, "hook").await.last_webhook_error.unwrap();
    assert!(error.contains("connection lost"), "{error}");
    assert_eq!(w.audits("error.connector").await.len(), 2);
}

#[tokio::test]
async fn webhook_body_and_rate_limits() {
    let w = World::new(|p| {
        let add = |name: &str| p.add_with(name, &hook_guest(vec![]), |m| m.webhook = true);
        vec![add("hook"), add("other")]
    })
    .await;
    let config = RunnerConfig {
        webhook_body_bytes: 100,
        webhook_per_minute: 3,
        ..w.config()
    };
    let hooks = Hooks::new(&w.runner_with(config, Limits::default())).await;
    assert_eq!(hooks.post("hook", &"x".repeat(101)).await.status(), 413);
    assert_eq!(hooks.post("hook", &"x".repeat(100)).await.status(), 202);
    assert_eq!(hooks.post("hook", "x").await.status(), 202);
    let answer = hooks.post("hook", "x").await;
    assert_eq!(answer.status(), 429);
    assert!(answer.headers().contains_key("retry-after"));
    // Each connector has its own limit.
    assert_eq!(hooks.post("other", "x").await.status(), 202);
}

#[tokio::test]
async fn state_rows_of_other_connector_kinds_are_left_alone() {
    let w = World::new(|_| vec![]).await;
    let row = json!({ "type": "folder", "state": "ok" });
    w.store
        .kv_put(CONNECTOR_STATE, "drop-box", row.clone())
        .await
        .unwrap();
    w.runner().cycle().await;
    assert_eq!(w.health().await["connectors"]["drop-box"], row);
}

/// A guest that answers every call with this status and these events.
fn answers(status: u16, events: Vec<GEvent>) -> Guest {
    Guest::Script {
        entries: vec![],
        default: Ok(GBatch::default()),
        reply: Some(GReply {
            status,
            content_type: None,
            echo: true,
            events,
        }),
    }
}

/// When the secret of the service changes, the connector refuses every call.
/// The caller sees that, and the admins must hear of it too.
#[tokio::test]
async fn a_refused_webhook_call_is_not_a_call_that_worked() {
    let hook =
        |p: &Packages, status| p.add_with("hook", &answers(status, vec![]), |m| m.webhook = true);
    let w = World::new(|p| vec![hook(p, 401)]).await;
    let r = w.runner();
    let hooks = Hooks::new(&r).await;
    for _ in 0..3 {
        assert_eq!(hooks.post("hook", "x").await.status(), 401);
    }
    let s = state(&r, "hook").await;
    assert_eq!(s.last_webhook, None);
    let error = s.last_webhook_error.unwrap();
    assert!(error.contains("answered 401"), "{error}");
    assert_eq!(s.last_webhook_error_in.as_deref(), Some("webhook-answer"));
    assert!(s.webhook_failing.is_some_and(|f| !f.told));
    assert_eq!(w.audits("error.connector").await.len(), 1, "one a minute");
    assert!(w.notices.take().is_empty());

    // An hour later. The limit of one a minute is in memory only.
    w.pass(3600);
    let hooks = Hooks::new(&w.runner()).await;
    assert_eq!(hooks.post("hook", "x").await.status(), 401);
    let told = w.notices.take();
    assert_eq!(told.len(), 1, "{told:?}");
    let start = "source_failing: The webhook of the connector hook has failed for 60 minutes";
    assert!(told[0].starts_with(start), "{told:?}");
    assert!(told[0].contains("answered 401"), "{told:?}");

    // The calls work again.
    w.merge_allowlist(&[hook(&w.packages(), 202)]).await;
    assert_eq!(hooks.post("hook", "x").await.status(), 202);
    let s = state(&r, "hook").await;
    assert_eq!(
        (s.last_webhook_error, s.last_webhook_error_in),
        (None, None)
    );
    assert_eq!(s.last_webhook, Some(w.engine.now()));
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The webhook of the connector hook works again"]
    );
}

/// Anyone can send a call that the connector refuses.
#[tokio::test]
async fn a_refused_webhook_call_does_not_hide_an_outage() {
    let w = World::new(|p| {
        let guest = answers(401, vec![GEvent::chat("a", "text")]);
        let broken = Guest::Trap;
        vec![
            p.add_with("hook", &guest, |m| m.webhook = true),
            p.add_with("broken", &broken, |m| m.webhook = true),
        ]
    })
    .await;
    let r = w.runner();
    let hooks = Hooks::new(&r).await;
    w.faults.lose("publish");
    assert_eq!(hooks.post("hook", "x").await.status(), 503);
    w.faults.clear();
    let outage = state(&r, "hook").await;
    assert_eq!(
        outage.last_webhook_error_in.as_deref(),
        Some("webhook-submit")
    );

    w.pass(3600);
    assert_eq!(hooks.post("hook", "x").await.status(), 401);
    let s = state(&r, "hook").await;
    let error = s.last_webhook_error.unwrap();
    assert!(error.contains("connection lost"), "{error}");
    assert_eq!(
        s.webhook_failing.unwrap().since,
        outage.webhook_failing.unwrap().since
    );
    assert_eq!((s.last_webhook, s.events), (None, 1));
    // The notice tells the error of the server too.
    let told = w.notices.take();
    assert!(
        told.len() == 1 && told[0].contains("connection lost"),
        "{told:?}"
    );
}

/// A service gives up after some seconds. The compiler can need longer.
#[tokio::test]
async fn a_caller_that_hangs_up_does_not_stop_the_load() {
    let w =
        World::new(|p| vec![p.add_with("hook", &hook_guest(vec![]), |m| m.webhook = true)]).await;
    let (r, sandbox) = w.runner_and_sandbox();
    for _ in 0..3 {
        // The call begins, and then its future is dropped.
        assert_eq!(r.admit_webhook("hook").now_or_never(), None);
        tokio::task::yield_now().await;
    }
    until("the package is compiled", async || sandbox.cached() == 1).await;
    assert_eq!(r.admit_webhook("hook").await, Ok(()));
    assert_eq!((r.file_reads(), sandbox.cached()), (1, 1));
}

/// A gateway without workers has everything ready before the first call.
#[tokio::test]
async fn a_process_that_does_not_poll_loads_the_webhooks() {
    let hook = |p: &Packages, name: &str| {
        p.add_with(name, &hook_guest(vec![GEvent::chat("h", name)]), |m| {
            m.webhook = true
        })
    };
    let w = World::new(|p| vec![p.add("poll-only", &two_steps(false)), hook(p, "first")]).await;
    let engine = w.second_engine().await;
    let sandbox = w.sandbox(Limits::default(), Arc::new(MapSecrets::default()));
    let gateway = Runner::new(engine.clone(), sandbox.clone(), w.config());
    let cancel = CancellationToken::new();
    let task = tokio::spawn(gateway.clone().serve(cancel.clone()));
    // They are loaded in the order of the list. The first one is not compiled.
    until("the webhook is ready", async || sandbox.cached() > 0).await;
    assert_eq!(sandbox.cached(), 1);

    // A merge in another process changes what is ready.
    let packages = w.packages();
    let (second, third) = (hook(&packages, "second"), hook(&packages, "third"));
    w.merge_allowlist(&[second, third]).await;
    until("the new ones are ready", async || sandbox.cached() == 2).await;
    assert_eq!(
        gateway.admit_webhook("first").await,
        Err(WebhookError::NotFound)
    );
    let reads = gateway.file_reads();
    let hooks = Hooks::new(&gateway).await;
    assert_eq!(hooks.post("second", "x").await.status(), 202);
    assert_eq!(gateway.file_reads(), reads);

    // It did not poll, and the state belongs to the process that does.
    assert_eq!(ids(&w.take().await), ["h"]);
    assert_eq!(state(&gateway, "second").await.entry, "");
    assert_eq!(gateway.state("poll-only").await.unwrap(), None);
    assert!(w.audits("connector.loaded").await.is_empty());
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the loop ends")
        .unwrap();
}

/// The first turn after a webhook call puts the load on record.
#[tokio::test]
async fn a_webhook_call_before_the_first_poll_does_not_hide_the_load() {
    let w = World::new(|p| {
        vec![
            p.add_with("hook", &two_steps(false), |m| m.webhook = true),
            p.add("poll-only", &two_steps(false)),
        ]
    })
    .await;
    let r = w.runner();
    assert_eq!(r.admit_webhook("hook").await, Ok(()));
    assert_eq!(
        r.admit_webhook("poll-only").await,
        Err(WebhookError::NotFound)
    );
    let reports = r.cycle().await;
    assert_eq!(reports.iter().map(|r| r.events).collect::<Vec<_>>(), [1, 1]);
    assert_eq!(w.audits("connector.loaded").await.len(), 2);
    assert_eq!(state(&r, "hook").await.version, "1.0.0");
}

/// Services drop an event after a 404 and send it again after a 503.
#[tokio::test]
async fn a_webhook_whose_package_is_not_there_yet_asks_for_the_call_again() {
    let w = World::new(|p| {
        vec![
            p.add_with("hook", &hook_guest(vec![GEvent::chat("h", "text")]), |m| {
                m.webhook = true
            }),
        ]
    })
    .await;
    let worker = w.runner();
    worker.cycle().await;
    // Another process, whose packages folder is still empty.
    let empty = w.dir.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    let config = RunnerConfig {
        packages: empty.clone(),
        ..w.config()
    };
    let hooks = Hooks::new(&w.runner_with(config, Limits::default())).await;
    let answer = hooks.post("hook", "x").await;
    assert_eq!(answer.status(), 503);
    assert!(answer.headers().contains_key("retry-after"));
    // It is on record, but the connector itself runs well elsewhere.
    let s = state(&worker, "hook").await;
    assert_eq!((s.state, s.last_error), (RunState::Ok, None));
    assert_eq!(s.last_webhook_error_in.as_deref(), Some("webhook-load"));
    assert!(s.last_webhook_error.unwrap().contains("pinned sha256"));
    assert!(w.audits("connector.refused").await.is_empty());
    assert!(w.notices.take().is_empty());

    let file = std::fs::read_dir(w.packages().dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::copy(&file, empty.join("hook.wasm")).unwrap();
    assert_eq!(hooks.post("hook", "x").await.status(), 202);
    assert_eq!(ids(&w.take().await), ["h"]);
    assert_eq!(state(&worker, "hook").await.last_webhook_error, None);
    // A package that can never run stays a 404.
    let mut bad = w.engine.loaded().policy.connectors.connectors[0].clone();
    bad.signature = "0".repeat(128);
    w.merge_allowlist(&[bad]).await;
    assert_eq!(hooks.post("hook", "x").await.status(), 404);
}
