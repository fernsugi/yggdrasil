//! `NatsQueue` against a real NATS server.
//!
//! * `YGG_TEST_NATS_SERVER`: path of a `nats-server` program. Each test starts
//!   its own server. All tests run. Use this one in CI.
//! * `YGG_TEST_NATS_URL`: address of a running server with JetStream. Tests
//!   that stop the server or change its settings are skipped. The tests
//!   delete every stream on that server whose name starts with `YGG_TEST`.
//!
//! A test that has no server prints `skipped` and passes. With
//! `YGG_REQUIRE_INTEGRATION=1` it fails instead, so that nothing is skipped
//! without notice. Then the program is needed: the address is not enough.

use async_nats::jetstream::{self, consumer, stream};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::StreamExt as _;
use nkeys::KeyPair;
use serde_json::json;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::sync::{Mutex, MutexGuard};
use ygg_core::Error;
use ygg_core::ports::{Delivery, Queue};
use ygg_queue::{NatsConfig, NatsQueue, testkit};

const STREAM: &str = "YGG_TEST";
const SUBJECT: &str = "ygg.events.payments";
const SOON: Duration = Duration::from_secs(60);
/// An operation against a dead server must fail within this time.
const FAST: Duration = Duration::from_secs(3);

/// Tests that share one running server take turns.
static TURN: Mutex<()> = Mutex::const_new(());

fn no_env(_: &str) -> Option<String> {
    None
}

/// A `nats-server` process with its own data folder.
struct Server {
    program: PathBuf,
    args: Vec<String>,
    port: u16,
    dir: tempfile::TempDir,
    child: Child,
}

impl Server {
    /// Start a server. `args` come after the address and data folder.
    async fn start(program: &Path, args: &[&str]) -> Self {
        let deadline = Instant::now() + SOON;
        loop {
            if let Some(server) = Self::try_start(program, args).await {
                return server;
            }
            assert!(Instant::now() < deadline, "nats-server does not start");
        }
    }

    /// Start a server once. `None` when it exited: another program can take
    /// the port before the server does.
    async fn try_start(program: &Path, args: &[&str]) -> Option<Self> {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let dir = tempfile::tempdir().unwrap();
        let args: Vec<String> = args.iter().map(|a| (*a).to_string()).collect();
        let child = spawn(program, port, dir.path(), &args);
        let mut server = Self {
            program: program.to_path_buf(),
            args,
            port,
            dir,
            child,
        };
        let started = server.answers(Instant::now() + SOON).await;
        started.then_some(server)
    }

    /// Wait until the server accepts connections. False when it exited.
    async fn answers(&mut self, deadline: Instant) -> bool {
        while Instant::now() < deadline {
            if self.child.try_wait().unwrap().is_some() {
                return false;
            }
            // Another program on this port can keep silent.
            let greets = tokio::time::timeout(Duration::from_secs(5), self.greets());
            if matches!(greets.await, Ok(Ok(true))) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    /// True when the server on our port is really ours: it greets each client
    /// with its name.
    async fn greets(&self) -> std::io::Result<bool> {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port)).await?;
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).await?;
        Ok(line.contains(&server_name(self.dir.path())))
    }

    /// Stop the process at once, like a crash.
    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    /// Ask the process to stop, and wait until it did.
    async fn stop(&mut self) {
        self.signal("-TERM");
        let deadline = Instant::now() + SOON;
        while self.child.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "nats-server does not stop");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Send a signal to the process.
    fn signal(&self, signal: &str) {
        let sent = Command::new("kill")
            .args([signal, &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
    }

    /// Make the process hang, and wait until it is silent. The signal needs a
    /// moment on a busy machine.
    async fn hang(&self) {
        self.signal("-STOP");
        let deadline = Instant::now() + SOON;
        while let Ok(Ok(true)) =
            tokio::time::timeout(Duration::from_millis(500), self.greets()).await
        {
            assert!(Instant::now() < deadline, "nats-server does not hang");
        }
    }

    /// Start it again on the same port with the same data.
    async fn start_again(&mut self) {
        let deadline = Instant::now() + SOON;
        loop {
            self.child = spawn(&self.program, self.port, self.dir.path(), &self.args);
            if self.answers(deadline).await {
                return;
            }
            assert!(Instant::now() < deadline, "nats-server does not come back");
        }
    }

    fn url(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

/// The random name of the data folder is also the name of the server.
fn server_name(dir: &Path) -> String {
    let folder = dir.file_name().unwrap_or_default().to_string_lossy();
    format!("test-{}", folder.trim_start_matches('.'))
}

fn spawn(program: &Path, port: u16, dir: &Path, args: &[String]) -> Child {
    Command::new(program)
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(dir)
        .args(["-n", &server_name(dir)])
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("YGG_TEST_NATS_SERVER must name a nats-server program")
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn skip(what: &str) {
    assert!(
        var("YGG_REQUIRE_INTEGRATION").as_deref() != Some("1"),
        "{what} is not set, but YGG_REQUIRE_INTEGRATION=1"
    );
    println!("skipped: {what} is not set");
}

/// The server program, for tests that need their own server.
fn program() -> Option<PathBuf> {
    let program = var("YGG_TEST_NATS_SERVER").map(PathBuf::from);
    if program.is_none() {
        skip("YGG_TEST_NATS_SERVER");
    }
    program
}

/// A server for one test: its own, or the shared one with an empty stream.
struct World {
    url: String,
    stream: String,
    _server: Option<Server>,
    _turn: Option<MutexGuard<'static, ()>>,
}

impl World {
    async fn new() -> Option<Self> {
        if let Some(p) = var("YGG_TEST_NATS_SERVER") {
            let server = Server::start(Path::new(&p), &[]).await;
            return Some(Self {
                url: server.url(),
                stream: STREAM.into(),
                _server: Some(server),
                _turn: None,
            });
        }
        let Some(url) = var("YGG_TEST_NATS_URL") else {
            skip("YGG_TEST_NATS_SERVER or YGG_TEST_NATS_URL");
            return None;
        };
        let turn = TURN.lock().await;
        let js = context(&url).await;
        let mut names = js.stream_names();
        while let Some(name) = names.next().await {
            let name = name.unwrap();
            if name.starts_with(STREAM) {
                js.delete_stream(name).await.unwrap();
            }
        }
        // A new name for each test: see `two_processes_can_start_at_the_same_time`.
        let stream = format!("{STREAM}_{}", uuid::Uuid::new_v4().simple());
        Some(Self {
            url,
            stream,
            _server: None,
            _turn: Some(turn),
        })
    }

    fn config(&self, visibility_seconds: u64) -> NatsConfig {
        NatsConfig {
            stream: self.stream.clone(),
            ..config(&self.url, visibility_seconds)
        }
    }
}

fn config(url: &str, visibility_seconds: u64) -> NatsConfig {
    NatsConfig {
        stream: STREAM.into(),
        visibility_seconds,
        ..NatsConfig::new(url)
    }
}

async fn context(url: &str) -> jetstream::Context {
    jetstream::new(async_nats::connect(url).await.unwrap())
}

/// Connect. JetStream needs a moment after the port is open.
async fn open(config: &NatsConfig) -> NatsQueue {
    let deadline = Instant::now() + SOON;
    loop {
        match NatsQueue::connect(config, &no_env).await {
            Ok(q) => return q,
            Err(Error::External(e)) if Instant::now() < deadline => {
                println!("waiting for the server: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

/// Wait until the queue answers again after the server came back.
async fn depth_when_back(q: &NatsQueue) -> u64 {
    let deadline = Instant::now() + SOON;
    loop {
        match q.depth().await {
            Ok(n) => return n,
            Err(Error::External(e)) if Instant::now() < deadline => {
                println!("not back yet: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

/// Pull until `n` messages are here.
async fn pull_all(q: &NatsQueue, n: usize) -> Vec<Delivery> {
    let deadline = Instant::now() + SOON;
    let mut out = Vec::new();
    while out.len() < n {
        assert!(Instant::now() < deadline, "only {} of {n}", out.len());
        out.extend(
            q.pull(n - out.len(), Duration::from_millis(500))
                .await
                .unwrap(),
        );
    }
    out
}

fn texts(deliveries: &[Delivery]) -> Vec<&str> {
    deliveries
        .iter()
        .map(|d| std::str::from_utf8(&d.payload).unwrap())
        .collect()
}

/// The error must be `External`, and it must come fast.
async fn fails_fast<T: std::fmt::Debug>(
    what: &str,
    work: impl Future<Output = ygg_core::Result<T>>,
) {
    let start = Instant::now();
    match work.await {
        Err(Error::External(e)) => assert!(!e.is_empty()),
        other => panic!("{what}: {other:?}"),
    }
    assert!(start.elapsed() < FAST, "{what} took {:?}", start.elapsed());
}

fn invalid<T>(result: ygg_core::Result<T>) -> String {
    match result {
        Err(Error::Invalid(e)) => e,
        Err(e) => panic!("another error: {e}"),
        Ok(_) => panic!("it must fail"),
    }
}

#[tokio::test]
async fn nats_queue_passes_the_queue_suite() {
    let Some(w) = World::new().await else { return };
    let q = open(&w.config(2)).await;
    testkit::run_all(Arc::new(q), Duration::from_secs(2)).await;
}

#[tokio::test]
async fn a_second_message_with_the_same_id_is_dropped_within_the_window() {
    let Some(w) = World::new().await else { return };
    let q = open(&NatsConfig {
        dedup_window_seconds: 5,
        ..w.config(60)
    })
    .await;
    // Ids that look alike stay different. No script or space is special.
    let ids = ["a b", "a\nb", "a%20b", "決済:1", "", "-"];
    for id in ids {
        q.publish(SUBJECT, id.as_bytes(), Some(id)).await.unwrap();
    }
    for id in ids {
        q.publish("ygg.events.other", b"again", Some(id))
            .await
            .unwrap();
    }
    assert_eq!(q.depth().await.unwrap(), ids.len() as u64);
    let got = pull_all(&q, ids.len()).await;
    assert_eq!(texts(&got), ids);
    // An acknowledged message still blocks its id.
    q.ack(&got[0]).await.unwrap();
    q.publish(SUBJECT, b"again", Some("a b")).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), ids.len() as u64 - 1);
    // After the window the id is free.
    let deadline = Instant::now() + SOON;
    while q.depth().await.unwrap() < ids.len() as u64 {
        assert!(Instant::now() < deadline, "the window never ends");
        tokio::time::sleep(Duration::from_millis(100)).await;
        q.publish(SUBJECT, b"again", Some("a b")).await.unwrap();
    }
}

#[tokio::test]
async fn a_message_comes_back_after_the_visibility_time_and_not_before() {
    let Some(w) = World::new().await else { return };
    let q = open(&w.config(1)).await;
    q.publish(SUBJECT, b"slow", None).await.unwrap();
    let start = Instant::now();
    let first = pull_all(&q, 1).await.remove(0);
    let second = pull_all(&q, 1).await.remove(0);
    assert!(start.elapsed() >= Duration::from_millis(900));
    assert_eq!((first.attempt, second.attempt), (1, 2));
    assert_ne!(first.id, second.id);
    // The slow worker is done after all: its late ack counts.
    q.ack(&first).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 0);
    // The answer of the second worker changes nothing.
    q.nack(&second, Duration::ZERO).await.unwrap();
    let nothing = q.pull(1, Duration::from_millis(1_500)).await.unwrap();
    assert!(nothing.is_empty(), "{nothing:?}");
}

#[tokio::test]
async fn a_nack_waits_for_its_delay_and_blocks_nobody() {
    let Some(w) = World::new().await else { return };
    let q = open(&w.config(60)).await;
    q.publish(SUBJECT, b"later", None).await.unwrap();
    q.publish(SUBJECT, b"now", None).await.unwrap();
    let got = pull_all(&q, 2).await;
    let start = Instant::now();
    q.nack(&got[0], Duration::from_millis(1_200)).await.unwrap();
    q.nack(&got[1], Duration::ZERO).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 2);
    let now = pull_all(&q, 1).await;
    assert_eq!((texts(&now), now[0].attempt), (vec!["now"], 2));
    let later = pull_all(&q, 1).await;
    assert_eq!((texts(&later), later[0].attempt), (vec!["later"], 2));
    assert!(start.elapsed() >= Duration::from_millis(1_150));
}

#[tokio::test]
async fn two_queues_on_one_stream_never_hold_the_same_message() {
    let Some(w) = World::new().await else { return };
    let config = w.config(60);
    let a = Arc::new(open(&config).await);
    let b = Arc::new(open(&config).await);
    const N: usize = 300;
    let workers: Vec<_> = [a.clone(), b.clone(), a.clone(), b.clone()]
        .into_iter()
        .map(|q| {
            tokio::spawn(async move {
                let mut got = Vec::new();
                loop {
                    let batch = q.pull(7, Duration::from_secs(1)).await.unwrap();
                    if batch.is_empty() {
                        return got;
                    }
                    got.extend(batch);
                }
            })
        })
        .collect();
    for n in 0..N {
        a.publish(SUBJECT, n.to_string().as_bytes(), None)
            .await
            .unwrap();
    }
    let mut all = Vec::new();
    let mut busy = 0;
    for w in workers {
        let got = w.await.unwrap();
        busy += usize::from(!got.is_empty());
        all.extend(got);
    }
    // Nobody acknowledged anything, and still each message came once.
    assert!(all.iter().all(|d| d.attempt == 1));
    let unique: BTreeSet<&[u8]> = all.iter().map(|d| d.payload.as_slice()).collect();
    assert_eq!((all.len(), unique.len()), (N, N));
    assert!(busy > 1, "one worker got everything");
    assert_eq!(b.depth().await.unwrap(), N as u64);
    // A delivery of one queue can be acknowledged through the other.
    for d in &all[..10] {
        a.ack(d).await.unwrap();
    }
    for d in &all[10..20] {
        b.ack(d).await.unwrap();
    }
    assert_eq!(a.depth().await.unwrap(), N as u64 - 20);
}

#[tokio::test]
async fn many_waiting_pulls_each_get_a_message() {
    let Some(w) = World::new().await else { return };
    let q = Arc::new(open(&w.config(60)).await);
    let waiting: Vec<_> = (0..8)
        .map(|_| {
            let q = q.clone();
            tokio::spawn(async move { q.pull(1, SOON).await.unwrap() })
        })
        .collect();
    for n in 0..8 {
        q.publish(SUBJECT, n.to_string().as_bytes(), None)
            .await
            .unwrap();
    }
    let mut seen = BTreeSet::new();
    for w in waiting {
        let got = w.await.unwrap();
        assert_eq!(got.len(), 1);
        seen.insert(got[0].payload.clone());
    }
    assert_eq!(seen.len(), 8);
}

#[tokio::test]
async fn a_pull_that_is_dropped_loses_nothing() {
    let Some(w) = World::new().await else { return };
    let q = open(&w.config(60)).await;
    for _ in 0..5 {
        let cut = tokio::time::timeout(Duration::from_millis(30), q.pull(10, SOON)).await;
        assert!(cut.is_err());
    }
    q.publish(SUBJECT, b"x", None).await.unwrap();
    // The dropped pulls do not take the message.
    let got = q.pull(10, Duration::from_secs(2)).await.unwrap();
    assert_eq!((texts(&got), got[0].attempt), (vec!["x"], 1));
}

#[tokio::test]
async fn many_messages_in_flight_do_not_block_new_ones() {
    let Some(w) = World::new().await else { return };
    let q = open(&w.config(60)).await;
    // The server's own default stops at 1000 messages in flight.
    for n in 0..1_100u32 {
        q.publish(SUBJECT, n.to_string().as_bytes(), None)
            .await
            .unwrap();
    }
    let got = pull_all(&q, 1_100).await;
    let order: Vec<String> = (0..1_100u32).map(|n| n.to_string()).collect();
    assert_eq!(texts(&got), order);
    q.publish(SUBJECT, b"new", None).await.unwrap();
    assert_eq!(texts(&pull_all(&q, 1).await), ["new"]);
}

#[tokio::test]
async fn odd_subjects_and_large_or_binary_messages_arrive_whole() {
    let Some(w) = World::new().await else { return };
    let q = open(&w.config(60)).await;
    let every_byte: Vec<u8> = (0..=255).collect();
    let subjects = ["ygg.events.a..b", "ygg.events.*", "ygg.events.決済 チーム"];
    for s in subjects {
        q.publish(s, &every_byte, None).await.unwrap();
    }
    q.publish(SUBJECT, b"", None).await.unwrap();
    let got = pull_all(&q, 4).await;
    assert_eq!(
        got.iter()
            .take(3)
            .map(|d| d.subject.as_str())
            .collect::<Vec<_>>(),
        subjects
    );
    assert!(got.iter().take(3).all(|d| d.payload == every_byte));
    assert!(got[3].payload.is_empty());

    // 72 MB at once would be more than the server keeps ready for a client.
    let large = vec![b'x'; 900_000];
    for _ in 0..80 {
        q.publish(SUBJECT, &large, None).await.unwrap();
    }
    let got_large = q.pull(100, Duration::from_secs(2)).await.unwrap();
    assert_eq!(got_large.len(), 80);
    assert!(
        got_large
            .iter()
            .all(|d| d.payload == large && d.attempt == 1)
    );

    // Input that can never work is the caller's error, not a remote failure.
    let huge = vec![b'x'; 9 << 20];
    assert!(invalid(q.publish(SUBJECT, &huge, None).await).contains("max_payload"));
    invalid(q.publish("other.subject", b"x", None).await);
    let mut forged = got[0].clone();
    for id in ["", "7", "$JS.API.STREAM.DELETE.YGG_TEST"] {
        forged.id = id.into();
        invalid(q.ack(&forged).await);
        invalid(q.nack(&forged, Duration::ZERO).await);
    }
    forged.id = got[0].id.replace(&w.stream, "OTHER");
    invalid(q.ack(&forged).await);
    assert!(q.pull(0, SOON).await.unwrap().is_empty());
}

#[tokio::test]
async fn messages_and_attempts_survive_a_server_restart() {
    let Some(program) = program() else { return };
    let mut server = Server::start(&program, &[]).await;
    let q = open(&config(&server.url(), 2)).await;
    for id in ["done", "taken", "waiting"] {
        q.publish(SUBJECT, id.as_bytes(), Some(id)).await.unwrap();
    }
    let got = pull_all(&q, 2).await;
    q.ack(&got[0]).await.unwrap();

    server.stop().await;
    server.start_again().await;

    // The same queue value works again, and the acknowledged message is gone.
    assert_eq!(depth_when_back(&q).await, 2);
    // The ids of messages that still wait are remembered.
    q.publish(SUBJECT, b"again", Some("waiting")).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 2);
    let mut back = pull_all(&q, 2).await;
    back.sort_by(|a, b| a.payload.cmp(&b.payload));
    assert_eq!(texts(&back), ["taken", "waiting"]);
    assert_eq!((back[0].attempt, back[1].attempt), (2, 1));

    // A delivery from before a restart can be acknowledged after it, from its
    // own fields alone, by a new process.
    server.stop().await;
    server.start_again().await;
    let other = open(&config(&server.url(), 2)).await;
    for d in &back {
        other.ack(d).await.unwrap();
    }
    assert_eq!(other.depth().await.unwrap(), 0);
}

#[tokio::test]
async fn no_message_is_lost_when_the_server_crashes() {
    let Some(program) = program() else { return };
    let mut server = Server::start(&program, &[]).await;
    let q = open(&config(&server.url(), 1)).await;
    let mut open_ones = BTreeSet::new();
    for round in 0..3u32 {
        for n in 0..20u32 {
            let text = format!("{round}-{n}");
            q.publish(SUBJECT, text.as_bytes(), Some(&text))
                .await
                .unwrap();
            open_ones.insert(text);
        }
        for d in &pull_all(&q, 5).await {
            q.ack(d).await.unwrap();
            open_ones.remove(texts(std::slice::from_ref(d))[0]);
        }
        // Everything that was confirmed until now is in the files.
        server.kill();
        server.start_again().await;
        assert!(depth_when_back(&q).await >= open_ones.len() as u64);
    }
    // Every message without an acknowledgement comes back. An acknowledged one
    // may come again: at least once is the promise.
    let deadline = Instant::now() + SOON;
    while !open_ones.is_empty() {
        assert!(Instant::now() < deadline, "lost: {open_ones:?}");
        for d in q.pull(100, Duration::from_millis(500)).await.unwrap() {
            q.ack(&d).await.unwrap();
            open_ones.remove(texts(std::slice::from_ref(&d))[0]);
        }
    }
}

#[tokio::test]
async fn operations_fail_fast_while_the_server_is_away() {
    let Some(program) = program() else { return };
    let mut server = Server::start(&program, &[]).await;
    let config = config(&server.url(), 1);
    let q = Arc::new(open(&config).await);
    q.publish(SUBJECT, b"one", Some("1")).await.unwrap();
    let held = pull_all(&q, 1).await.remove(0);
    // This pull waits when the server dies. Its first request has an empty
    // answer, so it is in the long wait after a moment.
    let waiting = {
        let q = q.clone();
        tokio::spawn(async move { q.pull(1, Duration::from_secs(60)).await })
    };
    let js = context(&server.url()).await;
    let consumer = js
        .get_stream(STREAM)
        .await
        .unwrap()
        .get_consumer::<consumer::pull::Config>(&config.consumer)
        .await
        .unwrap();
    let deadline = Instant::now() + SOON;
    while consumer.get_info().await.unwrap().num_waiting == 0 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    server.kill();
    let start = Instant::now();
    match waiting.await.unwrap() {
        // The message can come back just before the server dies.
        Ok(got) => assert_eq!(got.len(), 1),
        Err(e) => assert!(matches!(e, Error::External(_)), "{e}"),
    }
    assert!(start.elapsed() < FAST);
    fails_fast("publish", q.publish(SUBJECT, b"two", Some("2"))).await;
    fails_fast("pull", q.pull(1, Duration::from_secs(60))).await;
    fails_fast("ack", q.ack(&held)).await;
    fails_fast("nack", q.nack(&held, Duration::ZERO)).await;
    fails_fast("depth", q.depth()).await;
    fails_fast("connect", async {
        NatsQueue::connect(&config, &no_env).await.map(|_| ())
    })
    .await;

    server.start_again().await;
    assert_eq!(depth_when_back(&q).await, 1);
    // The caller tries the publish again.
    q.publish(SUBJECT, b"two", Some("2")).await.unwrap();
    q.publish(SUBJECT, b"two", Some("2")).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 2);
    let mut got = pull_all(&q, 2).await;
    got.sort_by(|a, b| a.payload.cmp(&b.payload));
    assert_eq!(texts(&got), ["one", "two"]);
    for d in &got {
        q.ack(d).await.unwrap();
    }
    assert_eq!(q.depth().await.unwrap(), 0);
}

#[tokio::test]
async fn nobody_waits_forever_for_a_server_that_hangs() {
    let Some(program) = program() else { return };
    let server = Server::start(&program, &[]).await;
    let config = config(&server.url(), 60);
    let q = open(&config).await;
    q.publish(SUBJECT, b"one", Some("1")).await.unwrap();
    q.publish(SUBJECT, b"two", Some("2")).await.unwrap();
    let held = pull_all(&q, 2).await;

    // The connection stays open, but nobody answers.
    server.hang().await;
    let start = Instant::now();
    let (publish, pull, ack, nack, depth, connect) = tokio::join!(
        q.publish(SUBJECT, b"three", Some("3")),
        q.pull(1, SOON),
        q.ack(&held[0]),
        q.nack(&held[1], Duration::ZERO),
        q.depth(),
        NatsQueue::connect(&config, &no_env),
    );
    let took = start.elapsed();
    server.signal("-CONT");
    let failed = [
        publish.err(),
        pull.err(),
        ack.err(),
        nack.err(),
        depth.err(),
        connect.err(),
    ];
    for (n, e) in failed.iter().enumerate() {
        assert!(matches!(e, Some(Error::External(_))), "{n}: {e:?}");
    }
    assert!(took < Duration::from_secs(12), "{took:?}");

    // The same value works again. Nobody knows which requests the server still
    // did, so the caller does them again. Nothing happens twice.
    depth_when_back(&q).await;
    q.publish(SUBJECT, b"three", Some("3")).await.unwrap();
    q.ack(&held[0]).await.unwrap();
    q.nack(&held[1], Duration::ZERO).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 2);
}

/// Three servers that form one cluster.
async fn cluster(program: &Path) -> Vec<Server> {
    let deadline = Instant::now() + SOON;
    loop {
        if let Some(servers) = try_cluster(program).await {
            return servers;
        }
        assert!(Instant::now() < deadline, "the cluster does not start");
    }
}

/// Start a cluster once. `None` when another program took one of the ports.
async fn try_cluster(program: &Path) -> Option<Vec<Server>> {
    // Hold all three ports until each server has its own.
    let held: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let routes: Vec<String> = held
        .iter()
        .map(|l| format!("nats://{}", l.local_addr().unwrap()))
        .collect();
    drop(held);
    let all = routes.join(",");
    let mut servers = Vec::new();
    for route in &routes {
        let args = [
            "--cluster_name",
            "test",
            "--cluster",
            route,
            "--routes",
            &all,
        ];
        servers.push(Server::try_start(program, &args).await?);
    }
    Some(servers)
}

#[tokio::test]
async fn a_cluster_with_three_copies_works_and_survives_the_loss_of_a_server() {
    let Some(program) = program() else { return };
    let mut servers = cluster(&program).await;
    let urls: Vec<String> = servers.iter().map(Server::url).collect();
    let config = NatsConfig {
        replicas: 3,
        ..config(&urls.join(","), 3)
    };
    let q = Arc::new(open(&config).await);
    testkit::run_all(q.clone(), Duration::from_secs(3)).await;

    let texts: Vec<String> = (0..30).map(|n| n.to_string()).collect();
    for text in &texts {
        q.publish(SUBJECT, text.as_bytes(), Some(text))
            .await
            .unwrap();
    }
    // One of three servers dies. The other two go on.
    servers[0].kill();
    let deadline = Instant::now() + SOON;
    let mut open_ones: BTreeSet<&str> = texts.iter().map(String::as_str).collect();
    let mut last_error = None;
    while !open_ones.is_empty() {
        assert!(
            Instant::now() < deadline,
            "lost: {open_ones:?}, {last_error:?}"
        );
        match q.pull(10, Duration::from_millis(500)).await {
            Ok(got) => {
                for d in got {
                    // An error here means: it comes again.
                    if q.ack(&d).await.is_ok() {
                        open_ones.remove(std::str::from_utf8(&d.payload).unwrap());
                    }
                }
            }
            Err(e) => {
                assert!(matches!(e, Error::External(_)), "{e}");
                last_error = Some(e);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    let deadline = Instant::now() + SOON;
    while depth_when_back(&q).await > 0 {
        assert!(Instant::now() < deadline);
        for d in q
            .pull(10, Duration::from_millis(100))
            .await
            .unwrap_or_default()
        {
            let _ = q.ack(&d).await;
        }
    }
}

#[tokio::test]
async fn a_stream_with_one_copy_can_get_more_later() {
    let Some(program) = program() else { return };
    let servers = cluster(&program).await;
    let one = config(&servers[0].url(), 60);
    let q = open(&one).await;
    for text in ["taken", "waiting"] {
        q.publish(SUBJECT, text.as_bytes(), Some(text))
            .await
            .unwrap();
    }
    let taken = pull_all(&q, 1).await;

    // The cluster makes the copies in the background. Until they are ready,
    // the queue works on, but it does not survive the loss of a server yet.
    // So this test does not stop one.
    let q = open(&NatsConfig { replicas: 3, ..one }).await;
    let stream = context(&servers[1].url()).await.get_stream(STREAM).await;
    let copies = stream.unwrap().cached_info().config.num_replicas;
    assert_eq!(copies, 3);
    assert_eq!(depth_when_back(&q).await, 2);
    q.publish(SUBJECT, b"again", Some("waiting")).await.unwrap();
    q.ack(&taken[0]).await.unwrap();
    let rest = pull_all(&q, 1).await;
    assert_eq!((texts(&rest), rest[0].attempt), (vec!["waiting"], 1));
    q.ack(&rest[0]).await.unwrap();
    assert_eq!(depth_when_back(&q).await, 0);
}

#[tokio::test]
async fn existing_streams_and_consumers_are_checked_and_updated() {
    let Some(program) = program() else { return };
    let server = Server::start(&program, &[]).await;
    let first = config(&server.url(), 60);
    let q = open(&first).await;
    q.publish(SUBJECT, b"kept", None).await.unwrap();
    let js = context(&server.url()).await;
    let mut stream = js.get_stream(STREAM).await.unwrap();
    let made = stream.cached_info().config.clone();
    assert_eq!(made.storage, stream::StorageType::File);
    assert_eq!(made.retention, stream::RetentionPolicy::WorkQueue);

    // Safe changes are applied, and the messages stay.
    let second = NatsConfig {
        visibility_seconds: 1,
        dedup_window_seconds: 600,
        ..first.clone()
    };
    let q2 = open(&second).await;
    assert_eq!(q2.depth().await.unwrap(), 1);
    let window = stream.info().await.unwrap().config.duplicate_window;
    assert_eq!(window, Duration::from_secs(600));
    let info = stream.consumer_info(&first.consumer).await.unwrap();
    assert_eq!(info.config.ack_wait, Duration::from_secs(1));
    assert_eq!(pull_all(&q2, 1).await[0].attempt, 1);
    assert_eq!(pull_all(&q2, 1).await[0].attempt, 2);

    // A second consumer would split the messages.
    invalid(
        NatsQueue::connect(
            &NatsConfig {
                consumer: "other".into(),
                ..second.clone()
            },
            &no_env,
        )
        .await,
    );
    // One server cannot hold three copies.
    let e = invalid(
        NatsQueue::connect(
            &NatsConfig {
                replicas: 3,
                ..second.clone()
            },
            &no_env,
        )
        .await,
    );
    assert!(e.contains("replicas"), "{e}");

    // The consumer was deleted: a clear error now, and a new connect repairs it.
    stream.delete_consumer(&first.consumer).await.unwrap();
    fails_fast("pull", q2.pull(1, Duration::from_secs(5))).await;
    assert_eq!(texts(&pull_all(&open(&second).await, 1).await), ["kept"]);

    // A consumer with a filter would leave messages behind.
    stream.delete_consumer(&first.consumer).await.unwrap();
    stream
        .create_consumer(consumer::pull::Config {
            durable_name: Some(first.consumer.clone()),
            ack_policy: consumer::AckPolicy::Explicit,
            filter_subject: SUBJECT.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let e = invalid(NatsQueue::connect(&second, &no_env).await);
    assert!(e.contains("filter"), "{e}");

    // Streams that drop messages, or that hold something else.
    let good = stream::Config {
        name: STREAM.into(),
        subjects: vec!["ygg.events.>".into()],
        retention: stream::RetentionPolicy::WorkQueue,
        ..Default::default()
    };
    let bad = [
        (
            "retention",
            stream::Config {
                retention: stream::RetentionPolicy::Limits,
                ..good.clone()
            },
        ),
        (
            "storage",
            stream::Config {
                storage: stream::StorageType::Memory,
                ..good.clone()
            },
        ),
        (
            "subject",
            stream::Config {
                subjects: vec!["ygg.>".into()],
                ..good.clone()
            },
        ),
        (
            "maximum age",
            stream::Config {
                max_age: Duration::from_secs(3_600),
                ..good.clone()
            },
        ),
        (
            "discard",
            stream::Config {
                max_messages: 10,
                ..good.clone()
            },
        ),
    ];
    for (word, config) in bad {
        js.delete_stream(STREAM).await.unwrap();
        js.create_stream(config).await.unwrap();
        let e = invalid(NatsQueue::connect(&second, &no_env).await);
        assert!(e.contains(word), "{word}: {e}");
    }

    // A full stream with a limit refuses new messages. It never drops old ones.
    js.delete_stream(STREAM).await.unwrap();
    js.create_stream(stream::Config {
        max_messages: 1,
        discard: stream::DiscardPolicy::New,
        ..good
    })
    .await
    .unwrap();
    let q = open(&second).await;
    q.publish(SUBJECT, b"old", None).await.unwrap();
    fails_fast("publish", q.publish(SUBJECT, b"new", None)).await;
    let old = pull_all(&q, 1).await;
    assert_eq!(texts(&old), ["old"]);
    q.ack(&old[0]).await.unwrap();
    q.publish(SUBJECT, b"new", None).await.unwrap();
}

#[tokio::test]
async fn two_processes_can_start_at_the_same_time() {
    let Some(w) = World::new().await else { return };
    let config = w.config(60);
    // Wait until JetStream is ready, then remove the stream again.
    let mut last = (open(&config).await, open(&config).await);
    let js = context(&w.url).await;
    for _ in 0..10 {
        js.delete_stream(&w.stream).await.unwrap();
        let (a, b) = tokio::join!(
            NatsQueue::connect(&config, &no_env),
            NatsQueue::connect(&config, &no_env)
        );
        last = (a.unwrap(), b.unwrap());
    }
    // Both use the same stream. (No messages in the rounds above: the server
    // removes a deleted stream in the background, and a new stream with the
    // same name can find messages of the old one.)
    let (a, b) = last;
    a.publish(SUBJECT, b"x", None).await.unwrap();
    assert_eq!(b.depth().await.unwrap(), 1);
}

#[tokio::test]
async fn token_and_password_logins_work() {
    let Some(program) = program() else { return };
    let secret = format!("s3cret-{}", 40 + 2);
    let env = |name: &str| match name {
        "Q_SECRET" => Some(format!("{secret}\n")),
        "Q_USER" => Some("worker".to_string()),
        "Q_WRONG" => Some("wrong".to_string()),
        _ => None,
    };

    let server = Server::start(&program, &["--auth", &secret]).await;
    let mut c = config(&server.url(), 60);
    denied(NatsQueue::connect(&c, &env).await, &secret);
    c.token_env = Some("Q_WRONG".into());
    denied(NatsQueue::connect(&c, &env).await, &secret);
    c.token_env = Some("Q_MISSING".into());
    assert!(invalid(NatsQueue::connect(&c, &env).await).contains("Q_MISSING"));
    c.token_env = Some("Q_SECRET".into());
    works(&c, &env).await;

    let server = Server::start(&program, &["--user", "worker", "--pass", &secret]).await;
    let mut c = config(&server.url(), 60);
    c.user_env = Some("Q_USER".into());
    c.password_env = Some("Q_WRONG".into());
    denied(NatsQueue::connect(&c, &env).await, &secret);
    c.password_env = Some("Q_SECRET".into());
    works(&c, &env).await;
}

/// The server does not answer a request without the right to it. The error
/// must say more than "no answer".
#[tokio::test]
async fn a_missing_right_of_the_account_is_named() {
    let Some(program) = program() else { return };
    let secret = format!("s3cret-{}", 40 + 2);
    let env = |name: &str| match name {
        "Q_SECRET" => Some(secret.clone()),
        "Q_USER" => Some("worker".to_string()),
        _ => None,
    };
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("server.conf");
    let all = ["$JS.API.>", "$JS.ACK.>", "ygg.events.>"];
    // The rights that the docs name are enough, and each one is needed.
    for missing in [
        None,
        Some(all[0]),
        Some(all[1]),
        Some(all[2]),
        Some("_INBOX.>"),
    ] {
        let rights: Vec<&str> = all.into_iter().filter(|r| Some(*r) != missing).collect();
        let inbox = if missing == Some("_INBOX.>") {
            "other.>"
        } else {
            "_INBOX.>"
        };
        let user = json!({
            "user": "worker", "password": secret,
            "permissions": { "publish": rights, "subscribe": [inbox] },
        });
        std::fs::write(
            &file,
            json!({ "authorization": { "users": [user] } }).to_string(),
        )
        .unwrap();
        let server = Server::start(&program, &["-c", file.to_str().unwrap()]).await;
        let mut c = config(&server.url(), 60);
        c.user_env = Some("Q_USER".into());
        c.password_env = Some("Q_SECRET".into());
        let Some(missing) = missing else {
            works(&c, &env).await;
            continue;
        };
        let start = Instant::now();
        let problem = async {
            let q = NatsQueue::connect(&c, &env).await?;
            q.publish(SUBJECT, b"x", None).await?;
            let got = pull_all(&q, 1).await;
            q.ack(&got[0]).await
        };
        match problem.await {
            Err(Error::Denied(e)) => {
                let subject = missing.trim_end_matches('>');
                assert!(e.contains(&format!("\"{subject}")), "{missing}: {e}");
                assert!(!e.contains(&secret));
            }
            other => panic!("{missing}: {other:?}"),
        }
        println!("{missing}: {:?}", start.elapsed());
    }
}

fn denied(result: ygg_core::Result<NatsQueue>, secret: &str) {
    match result {
        Err(Error::Denied(e)) => assert!(!e.contains(secret)),
        Err(e) => panic!("another error: {e}"),
        Ok(_) => panic!("it must be denied"),
    }
}

/// Connect with a login and send one message through.
async fn works(config: &NatsConfig, env: &dyn Fn(&str) -> Option<String>) {
    let deadline = Instant::now() + SOON;
    let q = loop {
        match NatsQueue::connect(config, env).await {
            Ok(q) => break q,
            Err(Error::External(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e}"),
        }
    };
    q.publish(SUBJECT, b"x", None).await.unwrap();
    let got = pull_all(&q, 1).await;
    q.ack(&got[0]).await.unwrap();
    assert_eq!(q.depth().await.unwrap(), 0);
}

/// A NATS account token: signed claims in the JWT format.
fn claims(issuer: &KeyPair, subject: &KeyPair, name: &str, nats: serde_json::Value) -> String {
    let b64 = |v: serde_json::Value| URL_SAFE_NO_PAD.encode(v.to_string());
    let head = b64(json!({ "typ": "JWT", "alg": "ed25519-nkey" }));
    let body = b64(json!({
        "jti": name,
        "iat": 1_700_000_000,
        "iss": issuer.public_key(),
        "sub": subject.public_key(),
        "name": name,
        "nats": nats,
    }));
    let text = format!("{head}.{body}");
    let signature = URL_SAFE_NO_PAD.encode(issuer.sign(text.as_bytes()).unwrap());
    format!("{text}.{signature}")
}

#[tokio::test]
async fn a_credentials_file_works() {
    let Some(program) = program() else { return };
    let (operator, system, account, user) = (
        KeyPair::new_operator(),
        KeyPair::new_account(),
        KeyPair::new_account(),
        KeyPair::new_user(),
    );
    let limits = json!({
        "subs": -1, "data": -1, "payload": -1, "imports": -1, "exports": -1,
        "wildcards": true, "conn": -1, "leaf": -1,
    });
    let mut storage = limits.clone();
    for key in ["mem_storage", "disk_storage", "streams", "consumer"] {
        storage[key] = json!(-1);
    }
    let account_claims = |key: &KeyPair, name: &str, limits: &serde_json::Value| {
        claims(
            &operator,
            key,
            name,
            json!({ "type": "account", "version": 2, "limits": limits, "default_permissions": { "pub": {}, "sub": {} } }),
        )
    };
    let folder = tempfile::tempdir().unwrap();
    let server_config = folder.path().join("server.conf");
    std::fs::write(
        &server_config,
        format!(
            "operator: {}\nsystem_account: {}\nresolver: MEMORY\nresolver_preload: {{\n  {}: {}\n  {}: {}\n}}\n",
            claims(&operator, &operator, "operator", json!({ "type": "operator", "version": 2 })),
            system.public_key(),
            system.public_key(),
            account_claims(&system, "system", &limits),
            account.public_key(),
            account_claims(&account, "queue", &storage),
        ),
    )
    .unwrap();
    let user_claims = claims(
        &account,
        &user,
        "worker",
        json!({ "type": "user", "version": 2, "subs": -1, "data": -1, "payload": -1, "pub": {}, "sub": {} }),
    );
    let creds = folder.path().join("worker.creds");
    let line = "-".repeat(5);
    std::fs::write(
        &creds,
        format!(
            "{line}BEGIN NATS USER JWT{line}\n{user_claims}\n------END NATS USER JWT------\n\n\
             {line}BEGIN USER NKEY SEED{line}\n{}\n------END USER NKEY SEED------\n",
            user.seed().unwrap()
        ),
    )
    .unwrap();

    let server = Server::start(&program, &["-c", server_config.to_str().unwrap()]).await;
    let mut c = config(&server.url(), 60);
    denied(NatsQueue::connect(&c, &no_env).await, "no secret here");
    c.creds_file = Some(folder.path().join("missing.creds"));
    assert!(invalid(NatsQueue::connect(&c, &no_env).await).contains("missing.creds"));
    c.creds_file = Some(creds);
    works(&c, &no_env).await;
}

/// Files for a server with TLS: a new authority and a certificate that it
/// signed for 127.0.0.1. Returns the server config and the authority.
fn tls_files(folder: &Path) -> (PathBuf, PathBuf) {
    let authority = {
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        rcgen::CertifiedIssuer::self_signed(params, rcgen::KeyPair::generate().unwrap()).unwrap()
    };
    let key = rcgen::KeyPair::generate().unwrap();
    let certificate = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()])
        .unwrap()
        .signed_by(&key, &authority)
        .unwrap();
    let write = |name: &str, text: String| {
        let path = folder.join(name);
        std::fs::write(&path, text).unwrap();
        path
    };
    let ca = write("ca.pem", authority.pem());
    let cert = write("server.pem", certificate.pem());
    let key = write("server.key", key.serialize_pem());
    let config = write(
        "server.conf",
        format!("tls {{ cert_file: {cert:?}, key_file: {key:?} }}\n"),
    );
    (config, ca)
}

#[tokio::test]
async fn tls_works_with_an_authority_that_the_system_trusts() {
    const NAME: &str = "tls_works_with_an_authority_that_the_system_trusts";
    const URL: &str = "YGG_TEST_TLS_CHILD_URL";
    // The second half of this test, in its own process: see below.
    if let Some(url) = var(URL) {
        works(&config(&url, 60), &no_env).await;
        println!("the TLS child is done");
        return;
    }
    let Some(program) = program() else { return };
    let folder = tempfile::tempdir().unwrap();
    let (server_config, ca) = tls_files(folder.path());
    let server = Server::start(&program, &["-c", server_config.to_str().unwrap()]).await;
    let url = format!("tls://127.0.0.1:{}", server.port);

    // Nobody trusts this authority here.
    match NatsQueue::connect(&config(&url, 60), &no_env).await {
        Err(Error::External(e)) => assert!(e.contains("certificate"), "{e}"),
        Err(e) => panic!("another error: {e}"),
        Ok(_) => panic!("the certificate must be refused"),
    }
    // A process reads the trusted authorities from its environment. A test
    // cannot change its own environment safely, so it starts itself again.
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME, "--nocapture"])
        .env("SSL_CERT_FILE", &ca)
        .env_remove("SSL_CERT_DIR")
        .env(URL, &url)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && text.contains("the TLS child is done"),
        "{text}\n{}",
        String::from_utf8_lossy(&child.stderr)
    );
}

/// A false server that says it has no TLS. Returns its port, and what the
/// first client said to it.
async fn server_without_tls() -> (u16, tokio::task::JoinHandle<Vec<u8>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let heard = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let info = json!({
            "server_id": "x", "version": "2.15.3", "proto": 1, "headers": true,
            "max_payload": 1_048_576, "jetstream": true, "auth_required": true,
            "host": "127.0.0.1", "port": port,
        });
        stream
            .write_all(format!("INFO {info}\r\n").as_bytes())
            .await
            .unwrap();
        let mut heard = Vec::new();
        let _ = stream.read_to_end(&mut heard).await;
        heard
    });
    (port, heard)
}

#[tokio::test]
async fn a_tls_address_never_sends_the_login_without_tls() {
    // One `tls://` address in a list is a wish for the whole list. Nobody
    // listens on port 1.
    for url in [
        "tls://127.0.0.1:PORT",
        "nats://127.0.0.1:PORT, tls://127.0.0.1:1",
    ] {
        let (port, heard) = server_without_tls().await;
        let mut c = config(&url.replace("PORT", &port.to_string()), 60);
        c.token_env = Some("Q_SECRET".into());
        let env = |_: &str| Some("a-token".to_string());
        match NatsQueue::connect(&c, &env).await {
            Err(Error::External(e)) => assert!(!e.contains("a-token"), "{e}"),
            Err(e) => panic!("another error: {e}"),
            Ok(_) => panic!("it must insist on TLS"),
        }
        let heard = heard.await.unwrap();
        assert!(heard.is_empty(), "{:?}", String::from_utf8_lossy(&heard));
    }
}

#[tokio::test]
async fn a_closed_queue_leaves_the_server() {
    let Some(w) = World::new().await else { return };
    let q = open(&w.config(60)).await;
    q.publish(SUBJECT, b"one", None).await.unwrap();
    q.close().await;
    fails_fast("publish", q.publish(SUBJECT, b"two", None)).await;
    // A second call does nothing.
    q.close().await;
    let again = open(&w.config(60)).await;
    assert_eq!(again.depth().await.unwrap(), 1);
}
