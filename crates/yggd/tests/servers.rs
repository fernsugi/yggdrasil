//! The real `yggd` binary with real servers: PostgreSQL, NATS and Gitea.
//!
//! The variables are the same as in the tests of the adapters:
//!
//! * `YGG_TEST_POSTGRES_URL`: a user that can make schemas and extensions.
//! * `YGG_TEST_NATS_SERVER`: the path of a `nats-server` program.
//! * `YGG_TEST_GITEA_URL`, `YGG_TEST_GITEA_TOKEN` and, when the owner is not
//!   the user of the token, `YGG_TEST_GITEA_OWNER`.
//!
//! When one is missing, a test prints `skipped` and passes. With
//! `YGG_REQUIRE_INTEGRATION=1` it fails instead.
//!
//! Each test has its own schema, its own NATS server and its own repository,
//! and removes them at the end, also when it fails.

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::watch;
use ygg_http::reqwest::Method;

const BIN: &str = env!("CARGO_BIN_EXE_yggd");
/// The longest wait for something that must happen.
const SOON: Duration = Duration::from_secs(90);

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// The value of a variable that the tests need. `None` skips the test.
fn needed(name: &str) -> Option<String> {
    let value = var(name);
    if value.is_none() {
        assert!(
            var("YGG_REQUIRE_INTEGRATION").as_deref() != Some("1"),
            "{name} is not set, but YGG_REQUIRE_INTEGRATION=1"
        );
        println!("skipped: {name} is not set");
    }
    value
}

fn tag() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_string()
}

/// Ask again and again until there is an answer.
async fn until<T, F: Future<Output = Option<T>>>(what: &str, ask: impl Fn() -> F) -> T {
    let deadline = Instant::now() + SOON;
    loop {
        if let Some(answer) = ask().await {
            return answer;
        }
        assert!(Instant::now() < deadline, "not in time: {what}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

// ---------------------------------------------------------------- servers

/// A `nats-server` process for one test. It ends with this value.
struct Nats {
    port: u16,
    _child: Child,
    _dir: tempfile::TempDir,
}

impl Nats {
    /// Start a server that asks for `token`.
    async fn start(program: &str, token: &str, jetstream: bool) -> Self {
        let deadline = Instant::now() + SOON;
        loop {
            // Another program can take the port before the server does.
            if let Some(server) = Self::try_start(program, token, jetstream).await {
                return server;
            }
            assert!(Instant::now() < deadline, "nats-server does not start");
        }
    }

    async fn try_start(program: &str, token: &str, jetstream: bool) -> Option<Self> {
        let port = free_port();
        let dir = tempfile::tempdir().unwrap();
        let name = format!("test-{}", tag());
        let mut command = Command::new(program);
        command
            .args(["-a", "127.0.0.1", "-p", &port.to_string()])
            .args(["-n", &name, "--auth", token]);
        if jetstream {
            command.arg("-js").arg("-sd").arg(dir.path());
        }
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("YGG_TEST_NATS_SERVER must name a nats-server program");
        let deadline = Instant::now() + SOON;
        while Instant::now() < deadline && child.try_wait().unwrap().is_none() {
            // The server greets each client with its name.
            if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)).await {
                let mut line = String::new();
                let mut read = BufReader::new(stream);
                let greeting = read.read_line(&mut line);
                let _ = tokio::time::timeout(Duration::from_secs(5), greeting).await;
                if line.contains(&name) {
                    return Some(Self {
                        port,
                        _child: child,
                        _dir: dir,
                    });
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        None
    }

    fn url(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }
}

/// A port where nothing listens.
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// The API of the Gitea server, for what a person would do in the web pages.
#[derive(Clone)]
struct Gitea {
    url: String,
    token: String,
    owner: String,
    repo: String,
    http: ygg_http::reqwest::Client,
}

impl Gitea {
    async fn call(&self, method: Method, path: &str, body: Value) -> (u16, Value) {
        let mut request = self
            .http
            .request(method, format!("{}/api/v1/{path}", self.url))
            .header("authorization", format!("token {}", self.token));
        if !body.is_null() {
            request = request.json(&body);
        }
        let answer = request.send().await.unwrap();
        let status = answer.status().as_u16();
        let bytes = answer.bytes().await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    async fn ok(&self, method: Method, path: &str, body: Value) -> Value {
        let (status, answer) = self.call(method.clone(), path, body).await;
        assert!((200..300).contains(&status), "{method} {path}: {status}");
        answer
    }

    /// Make an empty repository.
    async fn make(&self, repo: &str) {
        let me = self.ok(Method::GET, "user", Value::Null).await;
        let path = if me["login"] == self.owner.as_str() {
            "user/repos".to_string()
        } else {
            format!("orgs/{}/repos", self.owner)
        };
        let body = json!({ "name": repo, "private": true, "default_branch": "main" });
        self.ok(Method::POST, &path, body).await;
    }

    async fn remove(&self, repo: &str) {
        let path = format!("repos/{}/{repo}", self.owner);
        let (status, _) = self.call(Method::DELETE, &path, Value::Null).await;
        assert!(
            matches!(status, 204 | 404),
            "delete the repository: {status}"
        );
    }

    /// The titles of all pull requests that were merged.
    async fn merged(&self) -> Vec<String> {
        let path = format!(
            "repos/{}/{}/pulls?state=closed&limit=50",
            self.owner, self.repo
        );
        let pulls = self.ok(Method::GET, &path, Value::Null).await;
        let pulls = pulls.as_array().unwrap().iter();
        pulls
            .filter(|p| p["merged"] == true)
            .map(|p| p["title"].as_str().unwrap().to_string())
            .collect()
    }

    async fn head(&self) -> String {
        let path = format!("repos/{}/{}/branches/main", self.owner, self.repo);
        let branch = self.ok(Method::GET, &path, Value::Null).await;
        branch["commit"]["id"].as_str().unwrap().to_string()
    }
}

/// What a [`Proxy`] does with connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Line {
    /// Pass everything on.
    Open,
    /// Break the connections and refuse new ones, like a server that is down.
    Cut,
    /// Take connections and data, and pass nothing on, like a broken network.
    Silent,
}

/// A TCP proxy between `yggd` and a server.
struct Proxy {
    port: u16,
    line: watch::Sender<Line>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Proxy {
    async fn start(to: String) -> Self {
        // An address that no other test uses: nobody takes the port while the
        // line is cut.
        let listener = TcpListener::bind("127.0.0.2:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let line = watch::Sender::new(Line::Open);
        let task = tokio::spawn(Self::run(listener, port, to, line.subscribe()));
        Self { port, line, task }
    }

    async fn run(first: TcpListener, port: u16, to: String, mut line: watch::Receiver<Line>) {
        let mut listener = Some(first);
        loop {
            if *line.borrow_and_update() == Line::Cut {
                listener = None;
                if line.changed().await.is_err() {
                    return;
                }
                continue;
            }
            let open = match listener.take() {
                Some(l) => l,
                None => TcpListener::bind(("127.0.0.2", port)).await.unwrap(),
            };
            tokio::select! {
                accepted = open.accept() => {
                    if let Ok((client, _)) = accepted {
                        tokio::spawn(Self::join(client, to.clone(), line.clone()));
                    }
                }
                changed = line.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
            listener = Some(open);
        }
    }

    async fn join(client: TcpStream, to: String, mut line: watch::Receiver<Line>) {
        if line.wait_for(|l| *l != Line::Silent).await.is_err() {
            return;
        }
        let Ok(server) = TcpStream::connect(to).await else {
            return;
        };
        let (from_client, to_client) = client.into_split();
        let (from_server, to_server) = server.into_split();
        let cut = {
            let mut line = line.clone();
            async move {
                let _ = line.wait_for(|l| *l == Line::Cut).await;
            }
        };
        tokio::select! {
            () = cut => {}
            () = Self::pump(from_client, to_server, line.clone()) => {}
            () = Self::pump(from_server, to_client, line.clone()) => {}
        }
    }

    async fn pump(
        mut from: impl AsyncReadExt + Unpin,
        mut to: impl AsyncWriteExt + Unpin,
        mut line: watch::Receiver<Line>,
    ) {
        let mut buffer = vec![0; 64 << 10];
        while let Ok(n @ 1..) = from.read(&mut buffer).await {
            if line.wait_for(|l| *l != Line::Silent).await.is_err()
                || to.write_all(&buffer[..n]).await.is_err()
            {
                return;
            }
        }
    }

    fn set(&self, line: Line) {
        self.line.send_replace(line);
    }

    fn host(&self) -> String {
        format!("127.0.0.2:{}", self.port)
    }
}

/// The host and the port of a server address.
fn host_of(url: &str) -> String {
    let url = url::Url::parse(url).unwrap();
    let port = url.port_or_known_default().unwrap_or(5432);
    format!("{}:{port}", url.host_str().unwrap())
}

/// The same address with another host and port.
fn through(url: &str, host: &str) -> String {
    let mut url = url::Url::parse(url).unwrap();
    let (host, port) = host.split_once(':').unwrap();
    url.set_host(Some(host)).unwrap();
    url.set_port(Some(port.parse().unwrap())).unwrap();
    url.to_string()
}

// ------------------------------------------------------------------ world

/// The servers of one test, and the ways to them.
#[derive(Clone)]
struct World {
    postgres_url: String,
    schema: String,
    nats: Arc<Nats>,
    nats_url: String,
    nats_token: String,
    gitea: Gitea,
    /// The address of Gitea in the config. The tests use `gitea` directly.
    gitea_url: String,
    admin_token: String,
    /// The YAML of the `models` section.
    models: &'static str,
    log: &'static str,
    dir: Arc<tempfile::TempDir>,
}

/// Run a test with its own schema, NATS server and repository. They are
/// removed also when the test fails.
async fn with_world<F, T>(test: F)
where
    F: FnOnce(World) -> T,
    T: Future<Output = ()> + Send + 'static,
{
    let (Some(postgres_url), Some(program), Some(url), Some(token)) = (
        needed("YGG_TEST_POSTGRES_URL"),
        needed("YGG_TEST_NATS_SERVER"),
        needed("YGG_TEST_GITEA_URL"),
        needed("YGG_TEST_GITEA_TOKEN"),
    ) else {
        return;
    };
    let tag = tag();
    let mut gitea = Gitea {
        url: url.trim_end_matches('/').to_string(),
        token,
        owner: String::new(),
        repo: format!("e2e-{tag}"),
        http: ygg_http::client(Duration::from_secs(60)),
    };
    gitea.owner = match var("YGG_TEST_GITEA_OWNER") {
        Some(owner) => owner,
        None => {
            let me = gitea.ok(Method::GET, "user", Value::Null).await;
            me["login"].as_str().unwrap().to_string()
        }
    };
    gitea.make(&gitea.repo).await;
    let nats_token = format!("queue-{}", uuid::Uuid::new_v4().simple());
    let nats = Arc::new(Nats::start(&program, &nats_token, true).await);
    let world = World {
        postgres_url,
        schema: format!("ygg_e2e_{tag}"),
        nats_url: nats.url(),
        nats,
        nats_token,
        gitea_url: gitea.url.clone(),
        gitea,
        admin_token: format!("admin-{}", uuid::Uuid::new_v4().simple()),
        models: "{}",
        log: "info,rmcp=warn,ygg_engine=debug,yggd=debug",
        dir: Arc::new(tempfile::tempdir().unwrap()),
    };
    let result = tokio::spawn(test(world.clone())).await;
    let mut schemas = vec![world.schema.clone()];
    schemas.push(format!("{}_new", world.schema));
    for schema in schemas {
        world
            .sql(&format!("drop schema if exists \"{schema}\" cascade"))
            .await;
    }
    world.gitea.remove(&world.gitea.repo).await;
    if let Err(e) = result {
        world.show_logs();
        std::panic::resume_unwind(e.into_panic());
    }
    world.check_logs();
}

impl World {
    /// How many entries of the audit log have this action.
    async fn audited(&self, action: &str) -> i64 {
        let mut c = PgConnection::connect(&self.postgres_url).await.unwrap();
        let sql = format!(
            "select count(*) from \"{}\".ygg_audit where action = $1",
            self.schema
        );
        let count = sqlx::query_scalar(AssertSqlSafe(sql)).bind(action);
        count.fetch_one(&mut c).await.unwrap()
    }

    async fn sql(&self, sql: &str) {
        let mut c = PgConnection::connect(&self.postgres_url).await.unwrap();
        sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
            .execute(&mut c)
            .await
            .unwrap();
    }

    /// Write a config file. `workers` is the YAML of that section.
    fn config(&self, name: &str, workers: &str) -> PathBuf {
        let text = format!(
            "listen: 127.0.0.1:0
data_dir: data-{name}
store: {{ kind: postgres, url_env: E2E_POSTGRES_URL, schema: {schema}, max_connections: 5 }}
queue: {{ kind: nats, url: '{nats}', token_env: E2E_NATS_TOKEN, visibility_seconds: 3 }}
forge: {{ kind: gitea, url: '{gitea}', owner: {owner}, repo: {repo}, token_env: E2E_GITEA_TOKEN }}
auth:
  tokens:
    - {{ sha256: {hash}, id: emp-123, scopes: [read, write, ingest, admin, emergency] }}
workers: {workers}
models: {models}
log: {{ level: '{log}' }}
",
            models = self.models,
            log = self.log,
            schema = self.schema,
            nats = self.nats_url,
            gitea = self.gitea_url,
            owner = self.gitea.owner,
            repo = self.gitea.repo,
            hash = ygg_mcp::token_hash(&self.admin_token),
        );
        let path = self.dir.path().join(format!("{name}.yaml"));
        std::fs::write(&path, text).unwrap();
        path
    }

    /// `yggd` with the secrets in its environment.
    fn yggd(&self, args: &[&str], config: &Path) -> Command {
        let mut command = Command::new(BIN);
        command
            .args(args)
            .arg("--config")
            .arg(config)
            .env("E2E_POSTGRES_URL", &self.postgres_url)
            .env("E2E_NATS_TOKEN", &self.nats_token)
            .env("E2E_GITEA_TOKEN", &self.gitea.token)
            .env_remove("RUST_LOG")
            .stdin(Stdio::null())
            .kill_on_drop(true);
        command
    }

    /// Run `yggd` to its end: exit code, standard output, standard error.
    async fn run(&self, args: &[&str], config: &Path) -> (Option<i32>, String, String) {
        ended(self.yggd(args, config)).await
    }

    async fn init(&self, config: &Path) {
        let (code, out, err) = self.run(&["init", "--organization", "Acme"], config).await;
        assert_eq!(code, Some(0), "{err}");
        assert!(out.contains("Initialized the tree"), "{out}");
    }

    /// One pass of a worker in a process of its own, next to the server.
    async fn job(&self, which: &str, config: &Path) -> Value {
        let (code, out, err) = self.run(&["job", which], config).await;
        assert_eq!(code, Some(0), "{which}: {err}");
        serde_json::from_str(&out).unwrap()
    }

    /// Start `yggd serve` and connect to it. Its log goes to a file.
    async fn serve(&self, config: &Path) -> Server {
        let log = self.dir.path().join(format!("{}.log", tag()));
        let mut child = self
            .yggd(&["serve"], config)
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let url = tokio::time::timeout(SOON, async {
            while let Some(line) = lines.next_line().await.unwrap() {
                if let Some((_, url)) = line.split_once("MCP endpoint:") {
                    return url.trim().to_string();
                }
            }
            panic!("{}", std::fs::read_to_string(&log).unwrap());
        })
        .await
        .expect("yggd starts in time");
        let settings = StreamableHttpClientTransportConfig::with_uri(url.clone())
            .auth_header(self.admin_token.clone());
        let transport = StreamableHttpClientTransport::from_config(settings);
        let client = ClientConfig::default().serve(transport).await.unwrap();
        Server { child, client, url }
    }

    /// The time of the leases is over. A killed process does not give them
    /// back, and the next one waits five minutes for them. The test does not.
    async fn five_minutes_later(&self) {
        self.sql(&format!(
            "update \"{}\".ygg_leases set expires = expires - interval '5 minutes'",
            self.schema
        ))
        .await;
    }

    fn logs(&self) -> Vec<(PathBuf, String)> {
        std::fs::read_dir(self.dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "log"))
            .map(|p| (p.clone(), std::fs::read_to_string(p).unwrap()))
            .collect()
    }

    fn secrets(&self) -> [&str; 3] {
        [&self.admin_token, &self.nats_token, &self.gitea.token]
    }

    fn show_logs(&self) {
        for (path, text) in self.logs() {
            // The end is enough to see what happened.
            let lines: Vec<&str> = text.lines().collect();
            let mut end = lines[lines.len().saturating_sub(80)..].join("\n");
            for secret in self.secrets() {
                end = end.replace(secret, "(secret)");
            }
            println!("---- {}\n{end}", path.display());
        }
    }

    /// No secret in any log, and no folder for local files.
    fn check_logs(&self) {
        for (path, text) in self.logs() {
            for secret in self.secrets() {
                assert!(!text.contains(secret), "a secret in {}", path.display());
            }
        }
        for entry in std::fs::read_dir(self.dir.path()).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(!name.starts_with("data-"), "{name} was made");
        }
    }
}

/// Run a command to its end: exit code, standard output, standard error.
async fn ended(mut command: Command) -> (Option<i32>, String, String) {
    let out = tokio::time::timeout(SOON, command.output())
        .await
        .expect("yggd ends in time")
        .unwrap();
    (
        out.status.code(),
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8(out.stderr).unwrap(),
    )
}

/// A running `yggd serve` with an MCP client.
struct Server {
    child: Child,
    client: RunningService<RoleClient, ClientConfig>,
    url: String,
}

impl Server {
    /// Call a tool. An error of the tool comes back as its text.
    async fn try_call(&self, tool: &str, args: Value) -> Result<Value, String> {
        let params = CallToolRequestParams::new(tool.to_string())
            .with_arguments(args.as_object().cloned().unwrap());
        let result = self
            .client
            .call_tool(params)
            .await
            .map_err(|e| format!("transport: {e}"))?;
        if result.is_error == Some(true) {
            return Err(serde_json::to_string(&result.content).unwrap());
        }
        result
            .structured_content
            .ok_or_else(|| format!("no value: {:?}", result.content))
    }

    async fn call(&self, tool: &str, args: Value) -> Value {
        self.try_call(tool, args)
            .await
            .unwrap_or_else(|e| panic!("{tool}: {e}"))
    }

    async fn health(&self) -> Value {
        self.call("health", json!({})).await
    }

    async fn log(&self, d: &Decision) {
        self.call("log_decision", d.args()).await;
    }

    async fn find(&self, query: &str) -> Vec<Value> {
        let found = self.call("find", json!({ "query": query })).await;
        found["results"].as_array().unwrap().clone()
    }

    /// Wait until the store has so many cards and nothing waits any more.
    async fn settled(&self, cards: u64) -> Value {
        let what = format!("{cards} cards and no work left");
        until(&what, || async {
            let h = self.try_call("health", json!({})).await.ok()?;
            let done = h["cards"] == cards && h["queue_depth"] == 0 && h["open_prs"] == json!({});
            done.then_some(h)
        })
        .await
    }

    /// The one card about a decision.
    async fn card_of(&self, d: &Decision) -> Value {
        let found = self.find(d.what).await;
        let mut same = found.iter().filter(|c| c["title"] == d.title);
        let card = same
            .next()
            .unwrap_or_else(|| panic!("{}: {found:?}", d.title));
        assert!(same.next().is_none(), "{} is there twice", d.title);
        assert_eq!(card["what"], d.what);
        card.clone()
    }

    /// The process answers, whatever happens to its servers.
    async fn is_up(&mut self) {
        assert!(self.child.try_wait().unwrap().is_none(), "yggd ended");
        let base = self.url.strip_suffix("/mcp").unwrap();
        let http = ygg_http::client(Duration::from_secs(5));
        let answer = http.get(format!("{base}/healthz")).send().await.unwrap();
        assert!(answer.status().is_success());
    }

    /// SIGTERM. It must end by itself, in time, with exit code 0.
    async fn stop(mut self) {
        let _ = self.client.cancel().await;
        let pid = self.child.id().unwrap().to_string();
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap();
        assert!(sent.success());
        let ended = tokio::time::timeout(Duration::from_secs(20), self.child.wait());
        let status = ended.await.expect("yggd stops in time").unwrap();
        assert_eq!(status.code(), Some(0));
    }

    /// SIGKILL: no shutdown code runs.
    async fn kill(mut self) {
        self.child.kill().await.unwrap();
    }
}

/// A decision to log.
#[derive(Clone, Copy)]
struct Decision {
    id: &'static str,
    title: &'static str,
    what: &'static str,
    team: &'static str,
}

impl Decision {
    /// The arguments of `log_decision`. The same id is the same decision.
    fn args(&self) -> Value {
        json!({ "id": self.id, "title": self.title, "what": self.what, "team": self.team })
    }
}

/// Decisions that have nothing in common. The team is the same, so decisions
/// that wait at the same time become one pull request.
const DECISIONS: [Decision; 5] = [
    Decision {
        id: "d-timeout",
        title: "Payment API timeout",
        what: "The payment API timeout is now 10s.",
        team: "payments",
    },
    Decision {
        id: "d-office",
        title: "Office move",
        what: "Our northern office moves to the harbour building in March.",
        team: "payments",
    },
    Decision {
        id: "d-invoice",
        title: "Invoice archive",
        what: "Paper invoices go to the archive after seven years.",
        team: "payments",
    },
    Decision {
        id: "d-interview",
        title: "Interview rounds",
        what: "Candidates get two interview rounds, never more.",
        team: "payments",
    },
    Decision {
        id: "d-logo",
        title: "Logo colour",
        what: "Marketing prints the logo in dark green on every brochure.",
        team: "payments",
    },
];

/// Only the pipeline and the merge bot, as fast as the config allows.
const FAST: &str = "{ pipeline_seconds: 1, review_seconds: 1, upkeep_seconds: 0, redteam_seconds: 0, shutdown_seconds: 10 }";
/// No work in this process. It looks for merges every second.
const GATEWAY: &str = "{ enabled: false, review_seconds: 1, shutdown_seconds: 10 }";

// ------------------------------------------------------------------ tests

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_decision_lives_through_an_update_and_a_restart() {
    with_world(|w| async move {
        // All workers, also upkeep and the red team.
        let config = w.config(
            "all",
            "{ pipeline_seconds: 1, review_seconds: 1, shutdown_seconds: 10 }",
        );
        w.init(&config).await;
        let (code, _, err) = w.run(&["init", "--organization", "Acme"], &config).await;
        assert_eq!(code, Some(1));
        assert!(err.contains("it has a tree already"), "{err}");

        let server = w.serve(&config).await;
        let first = &DECISIONS[0];
        server.log(first).await;
        server.settled(1).await;
        let old = server.card_of(first).await;
        let what = "The payment API timeout is now 30s.";
        let args = json!({ "card": old["id"], "what": what, "title": "Longer payment timeout" });
        server.call("propose_update", args).await;
        until("the update is merged", || async {
            let card = server.call("get_card", json!({ "id": old["id"] })).await;
            (card["status"] == "superseded").then_some(())
        })
        .await;
        let before = until("no work is left", || async {
            let h = server.health().await;
            // The store gets the new cards first and the new head last.
            let synced = h["head"] == w.gitea.head().await;
            (synced && h["queue_depth"] == 0 && h["open_prs"] == json!({})).then_some(h)
        })
        .await;
        let found = server.find("payment API timeout").await;
        let new = found.iter().find(|c| c["what"] == what).unwrap();

        // Jobs run in processes of their own while the server runs.
        for job in ["pipeline", "review", "upkeep", "redteam", "sync"] {
            let report = w.job(job, &config).await;
            assert!(report.is_object(), "{job}: {report}");
        }
        let merged = w.gitea.merged().await;
        assert_eq!(merged.len(), 2, "{merged:?}");
        server.stop().await;

        // Everything is still there. Now everyone can read the repository.
        let public = |health: &Value| {
            let warnings = health["warnings"].as_array().unwrap().iter();
            warnings
                .filter(|w| w.as_str().unwrap().contains("is public"))
                .count()
        };
        assert_eq!(public(&before), 0, "{before}");
        let path = format!("repos/{}/{}", w.gitea.owner, w.gitea.repo);
        let body = json!({ "private": false });
        w.gitea.ok(Method::PATCH, &path, body).await;
        let server = w.serve(&config).await;
        let found = server.find("payment API timeout").await;
        let titles: Vec<&Value> = found.iter().map(|c| &c["title"]).collect();
        assert_eq!(titles, [&new["title"]], "only the newest decision");
        assert_eq!(found[0]["id"], new["id"]);
        // The same event again, and passes that find nothing to do.
        server.log(first).await;
        let after = until("the queue is empty", || async {
            let h = server.health().await;
            (h["queue_depth"] == 0).then_some(h)
        })
        .await;
        w.job("pipeline", &config).await;
        w.job("review", &config).await;
        assert_eq!(public(&after), 1, "{after}");
        assert_eq!(after["cards"], before["cards"]);
        assert_eq!(after["head"], before["head"]);
        assert_eq!(after["recent_errors"], json!([]), "{after}");
        assert_eq!(w.gitea.merged().await, merged, "nothing is done twice");
        assert_eq!(w.audited("merge").await, 2);
        server.stop().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gateway_and_a_worker_share_the_work() {
    with_world(|w| async move {
        let gateway_config = w.config("gateway", GATEWAY);
        let worker_config = w.config("worker", FAST);
        w.init(&gateway_config).await;
        let (gateway, worker) = tokio::join!(w.serve(&gateway_config), w.serve(&worker_config));
        for d in &DECISIONS[..2] {
            gateway.log(d).await;
        }
        gateway.settled(2).await;
        for d in &DECISIONS[..2] {
            gateway.card_of(d).await;
        }

        // A policy change and a new tree node, proposed at the gateway.
        let both = "payment API timeout, northern office moves to the harbour building";
        assert_eq!(gateway.find(both).await.len(), 2);
        let head = gateway.health().await["head"].clone();
        let policy = json!({
            "name": "settings", "yaml": "find: { results: 1 }\n", "reason": "one answer is enough",
        });
        gateway.call("propose_policy", policy).await;
        let node = json!({
            "id": "research", "title": "Research", "summary": "Studies and trials.", "fixed": true,
        });
        let args = json!({ "put": [node], "reason": "a new top level" });
        gateway.call("propose_nodes", args).await;
        let merged = until("both changes are at the gateway", || async {
            let health = gateway.health().await;
            let done = health["open_prs"] == json!({}) && health["head"] == w.gitea.head().await;
            done.then_some(health["head"].clone())
        })
        .await;
        assert_ne!(merged, head);
        let top = gateway.call("browse", json!({})).await;
        let nodes = top["nodes"].as_array().unwrap();
        assert!(nodes.iter().any(|n| n["id"] == "research"), "{top}");
        assert_eq!(gateway.find(both).await.len(), 1);
        let health = gateway.health().await;
        assert_eq!(health["recent_errors"], json!([]), "{health}");
        gateway.stop().await;
        worker.stop().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_worker_loses_and_doubles_nothing() {
    with_world(|w| async move {
        let gateway_config = w.config("gateway", GATEWAY);
        let worker_config = w.config("worker", FAST);
        w.init(&gateway_config).await;
        let gateway = w.serve(&gateway_config).await;
        for d in &DECISIONS {
            gateway.log(d).await;
        }
        // Kill a worker as soon as it changed something. The next one starts
        // from there. A fast one can have done all the work by then.
        let all = json!([DECISIONS.len(), 0, {}]);
        let state = || async {
            let h = gateway.health().await;
            let work = json!([h["cards"], h["queue_depth"], h["open_prs"]]);
            (work, h["head"].clone())
        };
        for _ in 0..3 {
            let before = state().await;
            if before.0 == all {
                break;
            }
            let worker = w.serve(&worker_config).await;
            until("the worker does something", || async {
                (state().await != before).then_some(())
            })
            .await;
            worker.kill().await;
            w.five_minutes_later().await;
        }
        let worker = w.serve(&worker_config).await;
        let health = gateway.settled(DECISIONS.len() as u64).await;
        assert_eq!(health["holds"], 0, "{health}");
        for d in &DECISIONS {
            gateway.card_of(d).await;
        }
        // The Git tree and the store agree.
        let report = w.job("sync", &worker_config).await;
        assert_eq!(report["missing"], json!([]), "{report}");
        gateway.settled(DECISIONS.len() as u64).await;
        worker.stop().await;
        gateway.stop().await;
    })
    .await;
}

/// One part is away while the server runs. Calls that need it fail in time,
/// and after it is back the work goes on. These tests mostly wait. Their names
/// put them first in the order, so that they wait next to the others.
async fn outage(w: World, proxy: Proxy, needs: Option<(&str, Value)>, names: &str) {
    let config = w.config(
        "all",
        &FAST.replace("shutdown_seconds: 10", "shutdown_seconds: 4"),
    );
    // The first commit and the first card need all parts.
    w.init(&config).await;
    let mut server = w.serve(&config).await;
    server.log(&DECISIONS[0]).await;
    server.settled(1).await;
    // This one can be in any state when the line breaks.
    server.log(&DECISIONS[1]).await;
    for (line, next) in [(Line::Cut, &DECISIONS[2]), (Line::Silent, &DECISIONS[3])] {
        proxy.set(line);
        let (tool, args) = needs
            .clone()
            .unwrap_or_else(|| ("log_decision", next.args()));
        let start = Instant::now();
        let error = server
            .try_call(tool, args)
            .await
            .expect_err("the call needs the part that is away");
        let took = start.elapsed();
        println!("{line:?}: {tool} failed after {took:?}: {error}");
        assert!(error.contains(names), "{line:?}: {error}");
        assert!(took < Duration::from_secs(30), "{line:?}: {took:?}");
        server.is_up().await;
        proxy.set(Line::Open);
        // No restart. A new decision and the one from before become cards.
        until("the server takes a decision again", || async {
            server.try_call("log_decision", next.args()).await.ok()
        })
        .await;
    }
    server.settled(4).await;
    for d in &DECISIONS[..4] {
        server.card_of(d).await;
    }
    // A part that does not answer does not hold up the shutdown either.
    proxy.set(Line::Silent);
    let start = Instant::now();
    server.stop().await;
    let took = start.elapsed();
    println!("stopped after {took:?}");
    // All steps together stay inside `shutdown_seconds: 4`.
    assert!(took < Duration::from_secs(5), "{took:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_can_go_away_for_a_while() {
    with_world(|mut w| async move {
        let proxy = Proxy::start(host_of(&w.postgres_url)).await;
        let direct = w.postgres_url.clone();
        w.postgres_url = through(&direct, &proxy.host());
        let query = json!({ "query": "payment API timeout" });
        outage(w, proxy, Some(("find", query)), "PostgreSQL").await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_can_go_away_for_a_while() {
    with_world(|mut w| async move {
        let proxy = Proxy::start(format!("127.0.0.1:{}", w.nats.port)).await;
        w.nats_url = format!("nats://{}", proxy.host());
        outage(w, proxy, None, "nats").await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forge_can_go_away_for_a_while() {
    with_world(|mut w| async move {
        let proxy = Proxy::start(host_of(&w.gitea.url)).await;
        w.gitea_url = through(&w.gitea.url, &proxy.host());
        let args = json!({ "name": "settings", "yaml": "find: { results: 3 }\n", "reason": "x" });
        outage(w, proxy, Some(("propose_policy", args)), "external").await;
    })
    .await;
}

/// After a boot, the servers can be there later than yggd.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_that_comes_later_than_yggd() {
    with_world(|mut w| async move {
        let config = w.config("all", FAST);
        w.init(&config).await;
        let proxy = Proxy::start(host_of(&w.postgres_url)).await;
        w.postgres_url = through(&w.postgres_url, &proxy.host());
        proxy.set(Line::Cut);
        let line = proxy.line.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            line.send_replace(Line::Open);
        });
        let start = Instant::now();
        let server = w.serve(&config).await;
        assert!(start.elapsed() >= Duration::from_secs(5), "it waited");
        server.health().await;
        server.stop().await;
        let logs = w.logs();
        let log = &logs[0].1;
        assert!(log.contains("trying again in 1 seconds"), "{log}");
        assert!(log.contains("connect to PostgreSQL"), "{log}");
    })
    .await;
}

/// A server that takes a login like PostgreSQL and refuses it. The test server
/// lets everybody in, so it cannot say no.
async fn refuses_logins() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            tokio::spawn(async move {
                loop {
                    let size = client.read_u32().await? as usize;
                    let mut message = vec![0; size.saturating_sub(4)];
                    client.read_exact(&mut message).await?;
                    // The first message can ask for TLS. No, thank you.
                    if message == 80_877_103_u32.to_be_bytes() {
                        client.write_all(b"N").await?;
                        continue;
                    }
                    let fields = b"SFATAL\0VFATAL\0C28P01\0Mpassword authentication failed\0\0";
                    client.write_all(b"E").await?;
                    client.write_u32(fields.len() as u32 + 4).await?;
                    client.write_all(fields).await?;
                    return client.shutdown().await;
                }
            });
        }
    });
    port
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_setting_gives_one_clear_line() {
    with_world(|w| async move {
        // Only the error, without the log.
        let w = World { log: "off", ..w };
        let hush = ["not", "the", "right", "one"].join("-");
        // It holds the port and does not listen. So nobody else gets the port.
        let place = tokio::net::TcpSocket::new_v4().unwrap();
        place.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let nobody = place.local_addr().unwrap().port();
        let door = refuses_logins().await;
        let program = var("YGG_TEST_NATS_SERVER").unwrap();
        let plain = Arc::new(Nats::start(&program, &w.nats_token, false).await);
        let silent = Proxy::start(host_of(&w.gitea.url)).await;
        silent.set(Line::Silent);
        let gone = format!("http://127.0.0.1:{nobody}");
        let gitea = |change: &dyn Fn(&mut Gitea)| {
            let mut gitea = w.gitea.clone();
            change(&mut gitea);
            gitea
        };
        let other = || w.clone();
        // The server waits for a part that is away, and a job does not. A
        // part that says no stops both.
        const JOB: &[&str] = &["job", "review"];
        const SERVE: &[&str] = &["serve"];
        let cases: Vec<(&str, &[&str], World, &[&str])> = vec![
            (
                "no database server",
                JOB,
                World {
                    postgres_url: format!("postgres://ygg:{hush}@127.0.0.1:{nobody}/ygg"),
                    ..other()
                },
                &["store: ", "E2E_POSTGRES_URL"],
            ),
            (
                "a database server that does not answer",
                JOB,
                World {
                    postgres_url: format!("postgres://ygg:{hush}@{}/ygg", silent.host()),
                    ..other()
                },
                &["store: ", "E2E_POSTGRES_URL"],
            ),
            (
                "a wrong database password",
                SERVE,
                World {
                    postgres_url: format!("postgres://ygg:{hush}@127.0.0.1:{door}/ygg"),
                    ..other()
                },
                &["store: ", "password", "E2E_POSTGRES_URL"],
            ),
            (
                "no such database",
                SERVE,
                World {
                    postgres_url: {
                        let mut url = url::Url::parse(&w.postgres_url).unwrap();
                        url.set_path("/ygg_no_such_database");
                        url.to_string()
                    },
                    ..other()
                },
                &["store: ", "ygg_no_such_database", "E2E_POSTGRES_URL"],
            ),
            (
                "no queue server",
                JOB,
                World {
                    nats_url: format!("nats://127.0.0.1:{nobody}"),
                    ..other()
                },
                &["queue: ", "is up"],
            ),
            (
                "a queue server that does not answer",
                JOB,
                World {
                    nats_url: format!("nats://{}", silent.host()),
                    ..other()
                },
                &["queue: ", "is up"],
            ),
            (
                "a wrong queue token",
                SERVE,
                World {
                    nats_token: hush.clone(),
                    ..other()
                },
                &["queue: ", "queue.token_env"],
            ),
            (
                "a queue server without JetStream",
                JOB,
                World {
                    nats_url: plain.url(),
                    ..other()
                },
                &["queue: ", "JetStream"],
            ),
            (
                "no forge",
                JOB,
                World {
                    gitea_url: gone,
                    ..other()
                },
                &["forge: ", "is up"],
            ),
            (
                "a forge that does not answer",
                JOB,
                World {
                    gitea_url: format!("http://{}", silent.host()),
                    ..other()
                },
                &["forge: ", "is up"],
            ),
            (
                "a wrong forge token",
                SERVE,
                World {
                    gitea: gitea(&|g| g.token = hush.clone()),
                    ..other()
                },
                &["forge: ", "E2E_GITEA_TOKEN"],
            ),
            (
                "no such repository",
                SERVE,
                World {
                    gitea: gitea(&|g| g.repo = "no-such-repository".into()),
                    ..other()
                },
                &["forge: ", "no-such-repository", "must exist"],
            ),
            (
                "an empty repository",
                SERVE,
                other(),
                &["the tree repository is empty", "yggd init"],
            ),
        ];
        let runs = cases
            .iter()
            .enumerate()
            .map(|(n, (what, command, w, expected))| {
                let hush = &hush;
                async move {
                    let config = w.config(&format!("bad-{n}"), FAST);
                    let start = Instant::now();
                    let (code, out, err) = w.run(command, &config).await;
                    let took = start.elapsed();
                    println!("{what}, after {took:?}: {err}");
                    assert_eq!(code, Some(1), "{what}: {err}");
                    assert!(took < Duration::from_secs(30), "{what}: {took:?}");
                    assert_eq!(err.trim_end().lines().count(), 1, "{what}: {err}");
                    for part in *expected {
                        assert!(err.contains(part), "{what}: {part}: {err}");
                    }
                    assert!(!format!("{out}{err}").contains(hush.as_str()), "{what}");
                    for secret in w.secrets() {
                        assert!(!format!("{out}{err}").contains(secret), "{what}");
                    }
                }
            });
        futures::future::join_all(runs).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repository_with_other_files_is_not_touched() {
    with_world(|w| async move {
        let config = w.config("all", FAST);
        let repo = format!("repos/{}/{}", w.gitea.owner, w.gitea.repo);
        // "Hello" in base64.
        let file = json!({ "content": "SGVsbG8=", "message": "A readme", "branch": "main" });
        let path = format!("{repo}/contents/README.md");
        w.gitea.ok(Method::POST, &path, file).await;
        let head = w.gitea.head().await;
        for args in [&["init", "--organization", "Acme"][..], &["serve"]] {
            let (code, _, err) = w.run(args, &config).await;
            assert_eq!(code, Some(1), "{err}");
            assert!(err.contains("has files, but no Yggdrasil tree"), "{err}");
            assert!(err.contains("Use an empty repository"), "{err}");
        }
        assert_eq!(w.gitea.head().await, head);
    })
    .await;
}

/// A second deployment with a repository of its own, but by mistake with the
/// schema of the first one: both would undo the work of each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_repositories_cannot_share_a_database() {
    with_world(|w| async move {
        let config = w.config("all", FAST);
        w.init(&config).await;
        let other = World {
            dir: Arc::new(tempfile::tempdir().unwrap()),
            ..w.clone()
        };
        let second = other.config("second", FAST);
        let forge = |line: &str| match line.starts_with("forge:") {
            true => "forge: { kind: local, folder: forge }".to_string(),
            false => line.to_string(),
        };
        let text = std::fs::read_to_string(&second).unwrap();
        let text: Vec<String> = text.lines().map(forge).collect();
        std::fs::write(&second, text.join("\n")).unwrap();
        for args in [&["init", "--organization", "Acme"][..], &["serve"]] {
            let (code, _, err) = w.run(args, &second).await;
            assert_eq!(code, Some(1), "{args:?}: {err}");
            assert!(args[0] == "serve" || err.contains("another tree"), "{err}");
        }
        // The first one works as before.
        let report = w.job("sync", &config).await;
        assert_eq!(report["missing"], json!([]), "{report}");
    })
    .await;
}

/// One person starts `yggd stdio` with the database of the organization, and has
/// another embedding model in the config. All others keep their vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_person_cannot_change_the_embedding_model_of_all() {
    with_world(|w| async move {
        let config = w.config("all", FAST);
        w.init(&config).await;
        let server = w.serve(&config).await;
        server.log(&DECISIONS[0]).await;
        server.settled(1).await;
        let own = World {
            models: "{ embedder: { kind: openai-compatible, base_url: 'http://127.0.0.1:9/v1', model: m, dim: 8 } }",
            ..w.clone()
        };
        let own = own.config("own", FAST);
        // `yggd stdio` has no sign-in.
        let text = std::fs::read_to_string(&own).unwrap();
        let (before, rest) = text.split_once("auth:").unwrap();
        let (_, after) = rest.split_once("workers:").unwrap();
        std::fs::write(&own, format!("{before}workers:{after}")).unwrap();
        let (code, _, err) = w.run(&["stdio", "--as", "emp-1"], &own).await;
        assert_eq!(code, Some(1), "{err}");
        for words in ["openai-compatible/m (dim 8)", "yggd job reembed"] {
            assert!(err.contains(words), "{err}");
        }
        server.log(&DECISIONS[1]).await;
        server.settled(2).await;
        server.stop().await;
        let report = w.job("reembed", &config).await;
        assert_eq!(report["made"], 0, "{report}");
        assert_eq!(report["before"], report["model"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_database_starts_with_the_tree_of_the_old_one() {
    with_world(|w| async move {
        let config = w.config("all", FAST);
        w.init(&config).await;
        let server = w.serve(&config).await;
        server.log(&DECISIONS[0]).await;
        server.settled(1).await;
        let id = server.card_of(&DECISIONS[0]).await["id"].clone();
        server.stop().await;

        let new = World {
            schema: format!("{}_new", w.schema),
            ..w.clone()
        };
        let config = new.config("new", FAST);
        let server = new.serve(&config).await;
        // The tree is there, also for a reader. The text of the old card is
        // only in the old database: the card is not shown at all, and the
        // admin sees which one it is.
        let health = server.health().await;
        assert_eq!(health["head"], w.gitea.head().await);
        assert_eq!(health["cards"], 0);
        let error = &health["recent_errors"][0];
        assert_eq!(error["action"], "error.missing_content", "{health}");
        assert_eq!(error["detail"]["cards"], json!([id]));
        let args = json!({ "id": id });
        let error = server.try_call("get_card", args).await.unwrap_err();
        assert!(error.contains("not_found"), "{error}");
        assert!(server.find(DECISIONS[0].what).await.is_empty());
        let top = server.call("browse", json!({})).await;
        assert_eq!(top["nodes"].as_array().unwrap().len(), 6, "{top}");
        // New decisions work, next to the old card in the same tree.
        server.log(&DECISIONS[1]).await;
        server.settled(1).await;
        server.card_of(&DECISIONS[1]).await;
        server.stop().await;
    })
    .await;
}
