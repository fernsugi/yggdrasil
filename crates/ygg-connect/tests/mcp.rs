//! MCP servers as sources, end to end: a real MCP server in this process,
//! real HTTP and a real engine.

mod common;

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{Response, header};
use axum::middleware::{Next, from_fn_with_state};
use common::flaky::Faults;
use common::world::{Notices, Slots, engine, engine_with, take};
use common::{all_logs, record_logs};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ErrorData,
    InputRequiredResult, ProtocolVersion, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{RoleServer, ServerHandler};
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::subscriber::NoSubscriber;
use ygg_connect::{Connect, ConnectConfig, McpReport, McpSource};
use ygg_core::Error;
use ygg_core::event::{Event, EventKind};
use ygg_core::ports::{AuditQuery, ManualClock, Store};
use ygg_engine::{Actor, CONNECTOR_STATE, Engine};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

const TEXT: &str = "We decided to set the payment API timeout to 10s because slow calls blocked the queue in the outage.";

/// The parts of the token that must be nowhere.
const PARTS: [&str; 2] = ["wikibearer", "valueoftests"];

/// The bearer token that the test servers want. Like many tokens it has signs
/// that can be written in several ways.
fn token() -> String {
    format!("{}/+{}==", PARTS[0], PARTS[1])
}

// ----------------------------------------------------------------- the server

type Answer = Box<dyn Fn(&Value) -> Result<CallToolResponse, ErrorData> + Send + Sync>;

/// An HTTP answer: status, headers and body.
type Http = (u16, Vec<(&'static str, String)>, String);

/// The HTTP answer to a message in place of the MCP server.
type Instead = Box<dyn Fn(&Value) -> Option<Http> + Send + Sync>;

/// How the server speaks.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// The newest version of the protocol. Answers are JSON.
    New,
    /// A version with `initialize`, sessions and event streams.
    Old,
}

/// An MCP server: what it got, and what it answers.
struct Wiki {
    url: String,
    /// The messages in all HTTP requests so far. A request without one is
    /// `{"method": "DELETE"}`.
    got: Mutex<Vec<Value>>,
    answer: Mutex<Arc<Answer>>,
    instead: Mutex<Instead>,
    /// A call gets its answer when there is a permit.
    gate: Semaphore,
}

#[derive(Clone)]
struct Handler(Arc<Wiki>, Kind);

impl ServerHandler for Handler {
    fn get_info(&self) -> ServerConfig {
        // Some servers say in their greeting who signed in.
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_instructions(format!("You are {}", token()))
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(match self.1 {
            Kind::New => ProtocolVersion::KNOWN_VERSIONS,
            Kind::Old => ProtocolVersion::known_up_to(&ProtocolVersion::V_2025_06_18),
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let _open = self.0.gate.acquire().await.unwrap();
        let answer = self.0.answer.lock().unwrap().clone();
        answer(&Value::Object(request.arguments.unwrap_or_default()))
    }
}

/// In front of the MCP server: notes the messages and checks the token.
async fn front(State(wiki): State<Arc<Wiki>>, request: Request, next: Next) -> Response<Body> {
    let (head, body) = request.into_parts();
    let body = to_bytes(body, usize::MAX).await.unwrap();
    let message: Value =
        serde_json::from_slice(&body).unwrap_or_else(|_| json!({ "method": head.method.as_str() }));
    wiki.got.lock().unwrap().push(message.clone());
    let answer = |(status, headers, body): Http| {
        let answer = Response::builder().status(status);
        let answer = headers.into_iter().fold(answer, |a, (k, v)| a.header(k, v));
        answer.body(Body::from(body)).unwrap()
    };
    if let Some(instead) = wiki.instead.lock().unwrap()(&message) {
        return answer(instead);
    }
    let sent = head.headers.get(header::AUTHORIZATION);
    if sent.is_none_or(|v| v.as_bytes() != format!("Bearer {}", token()).as_bytes()) {
        let challenge = vec![("www-authenticate", "Bearer".to_string())];
        return answer((401, challenge, "sign in first".into()));
    }
    next.run(Request::from_parts(head, Body::from(body))).await
}

/// Start a server. It has its own thread without a log, so that the log of
/// the test has only our side.
fn serve(kind: Kind) -> Arc<Wiki> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let wiki = Arc::new(Wiki {
        url: format!("http://{}/mcp", listener.local_addr().unwrap()),
        got: Mutex::default(),
        answer: Mutex::new(Arc::new(Box::new(|_| Ok(result(json!([])))))),
        instead: Mutex::new(Box::new(|_| None)),
        gate: Semaphore::new(1),
    });
    let handler = Handler(wiki.clone(), kind);
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(kind == Kind::Old)
            .with_json_response(kind == Kind::New),
    );
    let router = axum::Router::new()
        .route_service("/mcp", service)
        .layer(from_fn_with_state(wiki.clone(), front));
    std::thread::spawn(move || {
        let _quiet = tracing::subscriber::set_default(NoSubscriber::default());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        runtime.unwrap().block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            axum::serve(listener, router).await.unwrap();
        });
    });
    wiki
}

/// A result with structured content.
fn result(data: Value) -> CallToolResponse {
    CallToolResponse::Complete(CallToolResult::structured(data))
}

/// A result with texts.
fn texts(texts: impl IntoIterator<Item = String>) -> CallToolResponse {
    let texts = texts.into_iter().map(ContentBlock::text).collect();
    CallToolResponse::Complete(CallToolResult::success(texts))
}

impl Wiki {
    /// Answer every call like this from now on.
    fn answer(
        &self,
        answer: impl Fn(&Value) -> Result<CallToolResponse, ErrorData> + Send + Sync + 'static,
    ) {
        *self.answer.lock().unwrap() = Arc::new(Box::new(answer));
    }

    /// Answer every call with these pages from now on. The cursor of a page
    /// is its number.
    fn pages(&self, pages: Vec<Vec<Value>>) {
        self.answer(move |arguments| {
            let n = arguments["cursor"]
                .as_str()
                .map_or(0, |c| c.parse().unwrap());
            let next = (n + 1 < pages.len()).then(|| (n + 1).to_string());
            Ok(result(json!({ "pages": pages[n], "next_cursor": next })))
        });
    }

    /// Answer HTTP requests like this from now on.
    fn instead(&self, instead: impl Fn(&Value) -> Option<Http> + Send + Sync + 'static) {
        *self.instead.lock().unwrap() = Box::new(instead);
    }

    /// Take the messages so far.
    fn got(&self) -> Vec<Value> {
        std::mem::take(&mut self.got.lock().unwrap())
    }

    /// Take the messages so far. Gives the arguments of the calls.
    fn calls(&self) -> Vec<Value> {
        let got = self.got().into_iter();
        got.filter(|m| m["method"] == "tools/call")
            .map(|m| m["params"]["arguments"].clone())
            .collect()
    }

    /// Wait until a call is there.
    async fn called(&self) {
        let called = || {
            let got = self.got.lock().unwrap();
            got.iter().any(|m| m["method"] == "tools/call")
        };
        while !called() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// An item with everything that a page needs.
fn page(id: &str, time: &str) -> Value {
    json!({ "id": id, "updated_at": time, "text": TEXT })
}

// ------------------------------------------------------------------ the world

/// The environment variables of the test.
fn env(name: &str) -> Option<String> {
    match name {
        "WIKI_TOKEN" => Some(token()),
        "OLD_TOKEN" => Some("an-old-value".into()),
        "SHORT_TOKEN" => Some("abc".into()),
        "ODD_TOKEN" => Some("two words here".into()),
        _ => None,
    }
}

struct World {
    engine: Arc<Engine>,
    store: Arc<MemoryStore>,
    queue: Arc<EmbeddedQueue>,
    clock: Arc<ManualClock>,
    faults: Faults,
    notices: Arc<Notices>,
    dir: tempfile::TempDir,
}

impl World {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let Slots {
            engine,
            store,
            queue,
            clock,
            faults,
            notices,
        } = engine(dir.path());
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

    /// The connectors with one MCP source, and more settings for it.
    fn connect(&self, wiki: &Wiki, more: Value) -> Connect {
        self.connect_on(&self.engine, wiki, more)
    }

    fn connect_on(&self, engine: &Arc<Engine>, wiki: &Wiki, more: Value) -> Connect {
        let mut source = json!({
            "source": "acme-wiki",
            "url": wiki.url,
            "token_env": "WIKI_TOKEN",
            "tool": "list_pages",
            "arguments": { "space": "payments", "updated_since": "{since}", "cursor": "{cursor}" },
            "items": "/pages",
            "next": "/next_cursor",
            "fields": { "id": "/id", "time": "/updated_at", "content": ["/summary", "/text"] },
        });
        for (k, v) in more.as_object().unwrap() {
            source[k] = v.clone();
        }
        self.try_connect(engine, json!([source])).unwrap()
    }

    fn try_connect(&self, engine: &Arc<Engine>, mcp: Value) -> ygg_core::Result<Connect> {
        let mut config: ConnectConfig = serde_json::from_value(json!({ "mcp": mcp })).unwrap();
        config.resolve_paths(self.dir.path());
        std::fs::create_dir_all(&config.packages).unwrap();
        Connect::with_env(engine.clone(), config, env)
    }

    async fn take(&self) -> Vec<Event> {
        take(&self.queue).await
    }

    /// The ids of the new events.
    async fn ids(&self) -> Vec<String> {
        self.take().await.into_iter().map(|e| e.id).collect()
    }

    async fn state(&self) -> Value {
        let row = self.store.kv_get(CONNECTOR_STATE, "mcp/acme-wiki").await;
        row.unwrap().unwrap_or_default()
    }

    async fn stop(&self, on: bool) {
        let admin = Actor::system("admin");
        let stop = self.engine.emergency_stop(&admin, "ingest", on, "test");
        stop.await.unwrap();
    }

    /// Let time pass.
    fn wait(&self, seconds: i64) {
        self.clock.advance(chrono::Duration::seconds(seconds));
    }
}

async fn pass(c: &Connect) -> McpReport {
    c.cycle().await.mcp.remove(0)
}

/// A pass that must work.
async fn good(c: &Connect) -> McpReport {
    let report = pass(c).await;
    assert_eq!(report.error, None);
    report
}

/// A pass that must fail. Gives the error.
async fn bad(c: &Connect) -> String {
    pass(c).await.error.expect("the pass must fail")
}

// ------------------------------------------------------------------- results

#[tokio::test]
async fn an_item_becomes_an_event() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.answer(|_| {
        Ok(result(json!({ "pages": [{
            "id": 7, "version": "3", "updated_at": "2026-12-01T10:00:00+02:00",
            "summary": "Timeout of the payment API", "text": TEXT, "title": "Timeouts",
            "author": "alice@example.com", "editors": ["bob", 12, null, "bob"],
            "lang": "en", "team": "checkout", "url": "https://wiki.example.com/7", "note": "no",
        }, {
            "id": "8", "version": 1, "updated_at": "2026-12-02", "text": TEXT,
            "title": null, "editors": [], "url": "",
        }] })))
    });
    let fields = json!({
        "id": ["/id", "/version"], "time": "/updated_at", "content": ["/summary", "/text"],
        "title": "/title", "people": ["/author", "/editors"], "lang": "/lang", "team": "/team",
        "link": "/url",
    });
    let c = w.connect(
        &wiki,
        json!({ "fields": fields, "team": "payments", "kind": "chat" }),
    );
    let admin = Actor::system("admin");
    let known = w
        .engine
        .map_identity(&admin, "acme-wiki", "alice@example.com", "emp-1");
    known.await.unwrap();
    let report = good(&c).await;
    assert_eq!((report.pages, report.events, report.skipped), (1, 2, 0));
    assert_eq!(report.warning, None);

    let events = w.take().await;
    let first = &events[0];
    assert_eq!((&*first.source, &*first.id), ("acme-wiki", "7@3"));
    assert_eq!(first.kind, EventKind::Chat);
    assert_eq!(first.time.to_rfc3339(), "2026-12-01T08:00:00+00:00");
    assert_eq!(
        first.content,
        format!("Timeout of the payment API\n\n{TEXT}")
    );
    assert_eq!(first.title.as_deref(), Some("Timeouts"));
    assert_eq!(first.lang.as_deref(), Some("en"));
    assert_eq!(first.team.as_deref(), Some("checkout"));
    let links: Vec<_> = first.links.iter().map(|l| (&*l.kind, &*l.target)).collect();
    assert_eq!(links, [("url", "https://wiki.example.com/7")]);
    // The ids of the wiki are not person ids: one is known, and the others
    // get names of their own.
    assert_eq!(first.people.len(), 3);
    assert_eq!(first.people[0], "emp-1");
    assert!(first.people[1..].iter().all(|p| p.starts_with("ext-")));

    let second = &events[1];
    assert_eq!((&*second.id, &*second.content), ("8@1", TEXT));
    assert_eq!(second.team.as_deref(), Some("payments"));
    assert_eq!(second.title, None);
    assert!(second.people.is_empty() && second.links.is_empty());

    assert_eq!(
        w.state().await,
        json!({
            "type": "mcp", "state": "ok", "last_success": "2026-12-10T09:00:00Z",
            "events": 2, "skipped": 0,
        })
    );
    // The tool `health` shows the row.
    let health = w.engine.health(&admin).await.unwrap();
    assert_eq!(health.connectors["mcp/acme-wiki"], w.state().await);
}

#[tokio::test]
async fn json_in_texts_works_too() {
    let items = || [page("1", "2026-12-01"), page("2", "2026-12-02")];
    let all = json!({ "pages": items() }).to_string();
    let each = items().map(|i| i.to_string());
    for kind in [Kind::New, Kind::Old] {
        let w = World::new();
        let wiki = serve(kind);

        // One text with everything. A text for people next to it is no harm.
        let texts_of = ["2 pages were found".to_string(), all.clone()];
        wiki.answer(move |_| Ok(texts(texts_of.clone())));
        good(&w.connect(&wiki, json!({}))).await;
        assert_eq!(w.ids().await, ["1", "2"], "{kind:?}");

        // One text for each item.
        let texts_of = each.clone();
        wiki.answer(move |_| Ok(texts(texts_of.clone())));
        let whole = json!({ "items": "", "next": null, "arguments": {}, "source": "acme-list" });
        good(&w.connect(&wiki, whole)).await;
        assert_eq!(w.ids().await, ["1", "2"], "{kind:?}");

        // One object is one item.
        wiki.answer(move |_| Ok(result(page("3", "2026-12-03"))));
        let whole = json!({ "items": "", "next": null, "arguments": {}, "source": "acme-one" });
        good(&w.connect(&wiki, whole)).await;
        assert_eq!(w.ids().await, ["3"], "{kind:?}");
    }
}

#[tokio::test]
async fn a_result_that_cannot_be_used_is_an_error() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let c = w.connect(&wiki, json!({}));
    let failed = |text: &str| {
        let text = text.to_string();
        move |_: &Value| {
            let texts = vec![ContentBlock::text(text.clone())];
            Ok(CallToolResponse::Complete(CallToolResult::error(texts)))
        }
    };

    wiki.answer(failed("the space is closed\nask the owner"));
    let e = bad(&c).await;
    assert!(
        e.ends_with("the tool failed: the space is closed\\nask the owner"),
        "{e}"
    );

    wiki.answer(failed(&"long ".repeat(1000)));
    w.wait(3600);
    let e = bad(&c).await;
    assert!(e.len() < 400 && e.ends_with("..."), "{e}");

    wiki.answer(failed(" "));
    w.wait(3600);
    let e = bad(&c).await;
    assert!(
        e.ends_with("the tool failed, and it does not say why"),
        "{e}"
    );

    wiki.answer(|_| Ok(texts(["there are no pages".to_string()])));
    w.wait(3600);
    let e = bad(&c).await;
    assert!(e.contains("the result of the tool has no JSON"), "{e}");
    let state = w.state().await;
    assert_eq!(state["state"], "error");
    assert_eq!(state["last_error"], e);
    assert_eq!(state["last_error_in"], "mcp");
    assert_eq!(state["last_success"], Value::Null);

    wiki.answer(|_| Err(ErrorData::invalid_params("space is not known", None)));
    w.wait(3600);
    let e = bad(&c).await;
    assert!(
        e.contains("the server refused: space is not known (-32602)"),
        "{e}"
    );

    wiki.answer(|_| Ok(result(json!({ "pages": "none" }))));
    w.wait(3600);
    let e = bad(&c).await;
    assert!(e.contains("the value at \"/pages\" is not a list"), "{e}");

    // This address is a web page.
    let html = || vec![("content-type", "text/html".to_string())];
    wiki.instead(move |_| Some((200, html(), "<h1>Wiki</h1>".into())));
    w.wait(3600);
    let e = bad(&c).await;
    assert!(
        e.contains("the answer is not from an MCP server: it is text/html"),
        "{e}"
    );
    wiki.instead(|_| None);
    // Each run failed for hours. The admins heard of it once.
    let notices = w.notices.take();
    assert_eq!(notices.len(), 1);
    let want = "source_failing: The MCP source acme-wiki has failed for 60 minutes: ";
    assert!(notices[0].starts_with(want), "{notices:?}");

    // Nothing at the pointer can be an empty page, or a wrong pointer. The
    // operator sees it.
    wiki.answer(|_| Ok(result(json!({ "documents": [] }))));
    w.wait(3600);
    let report = good(&c).await;
    assert_eq!((report.pages, report.events), (1, 0));
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The MCP source acme-wiki works again"]
    );
    let state = w.state().await;
    assert_eq!(state["state"], "ok");
    assert!(
        state["last_error"]
            .as_str()
            .unwrap()
            .contains("there is nothing at \"/pages\""),
        "{state}"
    );

    wiki.answer(|_| Ok(result(json!({ "pages": null }))));
    w.wait(3600);
    assert_eq!(good(&c).await.warning, None);
    assert_eq!(w.state().await["last_error"], Value::Null);
}

#[tokio::test]
async fn bad_items_are_skipped_and_the_others_arrive() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let c = w.connect(
        &wiki,
        json!({ "fields": {
            "id": "/id", "time": ["/updated_at", "/created_at"], "content": "/text",
            "people": "/people", "title": "/title", "team": "/team", "link": "/url",
        } }),
    );
    // What is wrong shows only as the name of the field.
    let cases = [
        ("id", json!(null), "no id at /id"),
        ("id", json!(1.5), "the id at /id is not text"),
        ("id", json!("MARK".repeat(100)), "id must have"),
        (
            "updated_at",
            json!(null),
            "no time at /updated_at or /created_at",
        ),
        ("updated_at", json!("MARK"), "the time is not in RFC 3339"),
        (
            "updated_at",
            json!(1764547200),
            "the time at /updated_at is not a text",
        ),
        ("text", json!("  "), "no content at /text"),
        (
            "text",
            json!(["MARK"]),
            "the content at /text is not a text",
        ),
        (
            "people",
            json!([{ "name": "MARK" }]),
            "the people at /people are not",
        ),
        ("title", json!(7), "the title at /title is not a text"),
        ("team", json!("MARK MARK"), "team must be"),
        (
            "url",
            json!({ "href": "MARK" }),
            "the link at /url is not a text",
        ),
    ];
    for (n, (field, value, want)) in cases.into_iter().enumerate() {
        let mut wrong = page("wrong", "2026-12-08");
        wrong[field] = value;
        let (first, last) = (format!("{n}-a"), format!("{n}-b"));
        let items = vec![
            page(&first, "2026-12-01"),
            wrong,
            json!("MARK"),
            page(&last, "2026-12-02"),
        ];
        wiki.pages(vec![items]);
        let report = good(&c).await;
        assert_eq!((report.events, report.skipped), (2, 2), "{want}");
        assert_eq!(w.ids().await, [first, last]);
        let warning = report.warning.unwrap();
        assert!(warning.starts_with("item 2 of page 1: "), "{warning}");
        assert!(warning.contains(want), "{want}: {warning}");
        let state = w.state().await;
        assert_eq!(state["state"], "ok");
        assert_eq!(state["last_error_in"], "items");
        assert!(
            state["last_error"].as_str().unwrap().contains(want),
            "{state}"
        );
        assert!(!state.to_string().contains("MARK"), "{state}");
        w.wait(3600);
    }
    assert_eq!(w.state().await["skipped"], 24);
    assert_eq!(w.state().await["events"], 24);
    // The time of a skipped item does not count.
    let since = wiki.calls().pop().unwrap()["updated_since"].clone();
    assert_eq!(since, "2026-12-02T00:00:00Z");
}

// --------------------------------------------------------------------- pages

#[tokio::test]
async fn pages_are_read_with_the_cursor() {
    for kind in [Kind::New, Kind::Old] {
        let w = World::new();
        let wiki = serve(kind);
        wiki.pages(vec![
            vec![page("1", "2026-12-01"), page("2", "2026-12-02")],
            vec![],
            vec![page("3", "2026-12-03")],
        ]);
        let report = good(&w.connect(&wiki, json!({}))).await;
        assert_eq!((report.pages, report.events), (3, 3));
        assert_eq!(w.ids().await, ["1", "2", "3"]);
        // What is not known yet is left out.
        assert_eq!(
            wiki.calls(),
            [
                json!({ "space": "payments" }),
                json!({ "space": "payments", "cursor": "1" }),
                json!({ "space": "payments", "cursor": "2" }),
            ],
            "{kind:?}"
        );
    }
}

#[tokio::test]
async fn more_pages_than_allowed_wait_for_the_next_run() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let day = |n: usize| page(&n.to_string(), &format!("2026-12-0{}", 5 - n));
    wiki.pages((0..5).map(|n| vec![day(n)]).collect());
    let more = json!({ "max_pages": 3, "since": "2026-11-01T00:00:00Z" });
    let c = w.connect(&wiki, more.clone());
    let since = |calls: Vec<Value>| -> Vec<(Value, Value)> {
        let both = calls.iter();
        both.map(|c| (c["updated_since"].clone(), c["cursor"].clone()))
            .collect()
    };
    let start = json!("2026-11-01T00:00:00Z");

    assert_eq!(good(&c).await.pages, 3);
    assert_eq!(w.ids().await, ["0", "1", "2"]);
    let want = [Value::Null, json!("1"), json!("2")];
    assert_eq!(since(wiki.calls()), want.map(|c| (start.clone(), c)));

    // Another process goes on with the saved cursor and the same start.
    w.wait(300);
    let c = w.connect(&wiki, more);
    assert_eq!(good(&c).await.pages, 2);
    assert_eq!(w.ids().await, ["3", "4"]);
    let want = [json!("3"), json!("4")];
    assert_eq!(since(wiki.calls()), want.map(|c| (start.clone(), c)));

    // Now the newest time of both runs counts.
    w.wait(300);
    good(&c).await;
    let calls = since(wiki.calls());
    assert_eq!(calls[0], (json!("2026-12-05T00:00:00Z"), Value::Null));
}

#[tokio::test]
async fn a_cursor_that_does_not_work_any_more_starts_the_run_again() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let two = || vec![vec![page("1", "2026-12-01")], vec![page("2", "2026-12-02")]];
    wiki.pages(two());
    let c = w.connect(&wiki, json!({ "max_pages": 1 }));
    good(&c).await;
    wiki.calls();

    // The server says no to it, again and again.
    wiki.answer(|_| Err(ErrorData::invalid_params("the cursor is too old", None)));
    w.wait(300);
    for wait in [30, 60, 120, 240, 480, 960] {
        bad(&c).await;
        assert_eq!(wiki.calls()[0]["cursor"], "1");
        w.wait(wait);
    }

    wiki.pages(two());
    good(&c).await;
    assert_eq!(wiki.calls(), [json!({ "space": "payments" })]);
    // The next page fails later in the run: the place stays.
    w.wait(300);
    good(&c).await;
    assert_eq!(wiki.calls()[0]["cursor"], "1");
    assert_eq!(w.ids().await, ["1", "2"]);
}

#[tokio::test]
async fn a_short_failure_does_not_lose_the_place_in_a_long_list() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let day = |n: usize| vec![page(&n.to_string(), &format!("2026-12-0{}", n + 1))];
    wiki.pages((0..8).map(day).collect());
    let c = w.connect(&wiki, json!({ "max_pages": 1 }));
    good(&c).await;
    // Before each page the server is away for five calls: many failures, but
    // never too many with the same page.
    for next in 1..8 {
        w.wait(3600);
        wiki.instead(|_| Some((503, vec![], "maintenance".into())));
        for _ in 0..5 {
            bad(&c).await;
            w.wait(3600);
        }
        wiki.instead(|_| None);
        wiki.got();
        good(&c).await;
        let cursor = json!(next.to_string());
        assert_eq!(wiki.calls()[0]["cursor"], cursor);
    }
    assert_eq!(w.ids().await, ["0", "1", "2", "3", "4", "5", "6", "7"]);
}

#[tokio::test]
async fn a_failure_after_some_pages_goes_on_at_the_failed_page() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.answer(|arguments| match arguments["cursor"].as_str() {
        None => Ok(result(
            json!({ "pages": [page("1", "2026-12-01")], "next_cursor": "b" }),
        )),
        Some(_) => Err(ErrorData::internal_error("no database", None)),
    });
    let c = w.connect(&wiki, json!({}));
    let report = pass(&c).await;
    assert_eq!((report.pages, report.events), (1, 1));
    assert!(report.error.unwrap().contains("no database"));
    // The events of the good page count, but the run did not succeed.
    let state = w.state().await;
    assert_eq!(
        (&state["events"], &state["state"]),
        (&json!(1), &json!("error"))
    );
    assert_eq!(state["last_success"], Value::Null);
    wiki.calls();

    wiki.answer(|_| Ok(result(json!({ "pages": [page("2", "2026-12-02")] }))));
    w.wait(30);
    good(&c).await;
    assert_eq!(
        wiki.calls(),
        [json!({ "space": "payments", "cursor": "b" })]
    );
    assert_eq!(w.ids().await, ["1", "2"]);
}

#[tokio::test]
async fn a_server_that_never_ends_its_pages_is_an_error() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let c = w.connect(&wiki, json!({}));
    // The tool does not know the argument with the cursor.
    wiki.answer(|_| {
        Ok(result(
            json!({ "pages": [page("1", "2026-12-01")], "next_cursor": "b" }),
        ))
    });
    let e = bad(&c).await;
    assert!(e.contains("the same page again"), "{e}");
    assert_eq!(wiki.calls().len(), 2);
    // An empty page with the old cursor is the end.
    wiki.answer(|a| {
        let first = a["cursor"].is_null().then(|| page("1", "2026-12-01"));
        let items: Vec<Value> = first.into_iter().collect();
        Ok(result(json!({ "pages": items, "next_cursor": "b" })))
    });
    w.wait(30);
    assert_eq!(good(&c).await.pages, 1);
}

/// A page that always fails, behind the pages that one run reads. The runs
/// that read the pages before it work, but the source does not.
#[tokio::test]
async fn a_page_that_always_fails_is_told_to_the_admins() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let up = Arc::new(AtomicBool::new(false));
    let works = up.clone();
    wiki.answer(move |a| match a["cursor"].as_str() {
        None => Ok(result(
            json!({ "pages": [page("1", "2026-12-01")], "next_cursor": "b" }),
        )),
        Some(_) if works.load(Ordering::SeqCst) => {
            Ok(result(json!({ "pages": [page("2", "2026-12-02")] })))
        }
        Some(_) => Err(ErrorData::internal_error("too large", None)),
    });
    let c = w.connect(&wiki, json!({ "max_pages": 1 }));
    let mut notices = Vec::new();
    for _ in 0..6 * 60 {
        pass(&c).await;
        notices.extend(w.notices.take());
        w.wait(60);
    }
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].starts_with("source_failing: "), "{notices:?}");
    assert!(notices[0].contains("too large"), "{notices:?}");
    assert_eq!(w.state().await["state"], "error");
    assert_eq!(w.ids().await, ["1"]);

    up.store(true, Ordering::SeqCst);
    for _ in 0..60 {
        pass(&c).await;
        w.wait(60);
    }
    assert_eq!(w.ids().await, ["2"]);
    assert_eq!(
        w.notices.take(),
        ["source_works_again: The MCP source acme-wiki works again"]
    );
    assert_eq!(w.state().await["state"], "ok");
}

/// The page before the bad one is read again after an outage of the queue. The
/// source still does not get past the bad one.
#[tokio::test]
async fn a_page_that_is_read_twice_does_not_hide_the_page_that_fails() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let first = |id: &'static str| {
        move |a: &Value| match a["cursor"].as_str() {
            None => Ok(result(
                json!({ "pages": [page(id, "2026-12-01")], "next_cursor": "b" }),
            )),
            Some(_) => Err(ErrorData::internal_error("too large", None)),
        }
    };
    wiki.answer(first("1"));
    let c = w.connect(&wiki, json!({ "max_pages": 1 }));
    let hours = async |hours: usize| {
        let mut errors = Vec::new();
        for _ in 0..hours * 60 {
            errors.extend(pass(&c).await.error);
            w.wait(60);
        }
        errors
    };
    hours(6).await;
    let notices = w.notices.take();
    assert_eq!(notices.len(), 1, "{notices:?}");

    wiki.answer(first("2"));
    w.faults.lose("publish acme-wiki:2");
    let errors = hours(12).await;
    assert!(
        errors.iter().any(|e| e.contains("connection lost")),
        "{errors:?}"
    );
    w.faults.clear();
    hours(12).await;
    assert_eq!(w.ids().await, ["1", "2"]);
    assert_eq!(w.notices.take(), Vec::<String>::new());
    assert_eq!(w.state().await["state"], "error");
}

/// Some tools count the pages up for ever, also behind the last item.
#[tokio::test]
async fn a_list_that_never_ends_is_read_again_from_the_start() {
    let w = World::new();
    let wiki = serve(Kind::New);
    // `gap` empty pages stand between the two items.
    let list = |items: Vec<Value>, gap: u64| {
        move |a: &Value| {
            let n = a["cursor"].as_u64().unwrap_or(0);
            let item = match n {
                0 => Some(&items[0]),
                _ if n == gap + 1 => items.get(1),
                _ => None,
            };
            let item: Vec<&Value> = item.into_iter().collect();
            Ok(result(json!({ "pages": item, "next_cursor": n + 1 })))
        }
    };
    let since = |calls: Vec<Value>| -> Vec<Value> {
        let first = calls.into_iter().filter(|c| c["cursor"].is_null());
        first.map(|c| c["updated_since"].clone()).collect()
    };
    let runs = async |c: &Connect, n: usize| {
        for _ in 0..n {
            good(c).await;
            w.wait(300);
        }
    };
    let c = w.connect(&wiki, json!({ "max_pages": 2 }));
    // Some empty pages in the middle are no end.
    wiki.answer(list(
        vec![page("1", "2026-12-01"), page("2", "2026-12-02")],
        9,
    ));
    runs(&c, 5).await;
    assert_eq!(w.ids().await, ["1"]);
    runs(&c, 1).await;
    assert_eq!(w.ids().await, ["2"]);
    assert_eq!(w.state().await.get("last_error"), None);
    // But at some time it is over, and the next run asks for what is new.
    runs(&c, 5).await;
    assert_eq!(since(wiki.calls()), [Value::Null]);
    let warning = async || w.state().await["last_error"].to_string();
    assert!(warning().await.contains("always names a next page"));
    wiki.answer(list(vec![page("3", "2026-12-03")], 0));
    runs(&c, 1).await;
    assert_eq!(w.ids().await, ["3"]);
    assert_eq!(since(wiki.calls()), ["2026-12-02T00:00:00Z"]);
    // The warning stays until a list has an end.
    assert!(warning().await.contains("always names a next page"));
    assert_eq!(w.state().await["state"], "ok");
    wiki.answer(|_| Ok(result(json!({ "pages": [page("4", "2026-12-04")] }))));
    runs(&c, 2).await;
    assert_eq!(w.ids().await, ["4"]);
    assert_eq!(w.state().await.get("last_error"), None);
}

/// The place of a source that an older version saved.
#[tokio::test]
async fn a_saved_place_of_an_older_version_counts() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.pages(vec![
        vec![page("1", "2026-12-01")],
        vec![page("2", "2026-12-02")],
    ]);
    let c = w.connect(&wiki, json!({ "max_pages": 1 }));
    good(&c).await;
    let row = w.store.kv_get("connector.mcp", "acme-wiki").await;
    let mut row = row.unwrap().unwrap();
    for new in ["pages", "stuck_after", "empty", "endless"] {
        assert!(row.as_object_mut().unwrap().remove(new).is_some(), "{new}");
    }
    let saved = w.store.kv_put("connector.mcp", "acme-wiki", row);
    saved.await.unwrap();
    w.wait(300);
    good(&c).await;
    assert_eq!(w.ids().await, ["1", "2"]);
    assert_eq!(wiki.calls()[1]["cursor"], "1");
}

// --------------------------------------------------------------------- since

#[tokio::test]
async fn a_run_asks_for_what_is_new_since_the_last_one() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let since = |wiki: &Wiki| wiki.calls().remove(0)["updated_since"].clone();
    wiki.pages(vec![vec![
        page("1", "2026-12-03T10:00:00.5+02:00"),
        page("2", "2026-12-01T00:00:00Z"),
    ]]);
    let c = w.connect(&wiki, json!({}));
    good(&c).await;
    assert_eq!(since(&wiki), Value::Null);

    // Not before the time is over.
    w.wait(299);
    assert_eq!(good(&c).await.pages, 0);
    assert_eq!(wiki.got().len(), 0);
    w.wait(1);
    // Older items do not move it back.
    wiki.pages(vec![vec![page("3", "2026-11-01")]]);
    good(&c).await;
    assert_eq!(since(&wiki), "2026-12-03T08:00:00.500Z");
    w.wait(300);
    wiki.pages(vec![vec![]]);
    good(&c).await;
    assert_eq!(since(&wiki), "2026-12-03T08:00:00.500Z");
    assert_eq!(w.ids().await, ["1", "2", "3"]);

    // Other settings start again. The old ones too: their place is gone.
    w.wait(300);
    let other = json!({ "arguments": { "space": "all", "updated_since": "{since}", "cursor": "{cursor}" } });
    good(&w.connect(&wiki, other)).await;
    assert_eq!(wiki.calls(), [json!({ "space": "all" })]);
}

#[tokio::test]
async fn a_time_in_the_future_does_not_stop_the_source() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let c = w.connect(&wiki, json!({}));
    let since = || wiki.calls().remove(0)["updated_since"].clone();
    wiki.pages(vec![vec![
        page("1", "2026-12-10T09:00:00Z"),
        page("2", "2126-12-02T00:00:00Z"),
        page("3", "2026-12-10T12:00:00Z"),
    ]]);
    // It is 09:00.
    assert_eq!(good(&c).await.events, 3);
    since();
    w.wait(300);
    good(&c).await;
    assert_eq!(since(), "2026-12-10T09:00:00Z");
    // A time counts as soon as it is over.
    w.wait(3 * 3600);
    good(&c).await;
    since();
    w.wait(300);
    good(&c).await;
    assert_eq!(since(), "2026-12-10T12:00:00Z");
}

#[tokio::test]
async fn an_item_that_comes_again_is_not_submitted_again() {
    let w = World::new();
    let wiki = serve(Kind::New);
    // This tool has no start: each run reads the whole list.
    let all = json!({
        "arguments": {}, "next": null,
        "fields": { "id": ["/id", "/version"], "time": "/updated_at", "content": "/text" },
    });
    let list = |versions: [u32; 2]| {
        let mut items = vec![page("1", "2026-12-01"), page("2", "2026-12-02")];
        items[0]["version"] = versions[0].into();
        items[1]["version"] = versions[1].into();
        vec![items]
    };
    let c = w.connect(&wiki, all.clone());
    wiki.pages(list([1, 1]));
    assert_eq!(good(&c).await.events, 2);
    for _ in 0..3 {
        w.wait(300);
        let report = good(&c).await;
        assert_eq!((report.pages, report.events), (1, 0));
    }
    // A changed item has another id.
    wiki.pages(list([1, 2]));
    w.wait(300);
    assert_eq!(good(&c).await.events, 1);
    assert_eq!(w.ids().await, ["1@1", "2@1", "2@2"]);
    // After a restart they come once more, and the queue drops them.
    w.wait(300);
    assert_eq!(good(&w.connect(&wiki, all)).await.events, 2);
    assert_eq!(w.ids().await.len(), 0);

    let audit = w.store.audit_query(&AuditQuery::default()).await.unwrap();
    let submits = audit.iter().filter(|a| a.action == "ingest.submit");
    assert_eq!(submits.count(), 5);
    assert_eq!(w.state().await["events"], 5);
}

// ------------------------------------------------------------------ failures

#[tokio::test]
async fn a_wrong_token_is_refused() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let c = w.connect(&wiki, json!({ "token_env": "OLD_TOKEN" }));
    let e = bad(&c).await;
    assert!(
        e.contains("HTTP 401: the server does not accept the token"),
        "{e}"
    );
    assert!(!e.contains("an-old-value"));
    // Some servers do not say how to sign in.
    wiki.instead(|_| Some((401, vec![], "who are you?".into())));
    w.wait(3600);
    let e = bad(&c).await;
    assert!(
        e.contains("HTTP 401: the server does not accept the token"),
        "{e}"
    );
    assert_eq!(wiki.calls().len(), 0);

    // A missing or strange token is refused at the start, or by a check.
    let source = |variable: Value| {
        json!({
            "source": "acme-wiki", "url": wiki.url, "tool": "t", "token_env": variable,
            "fields": { "id": "/id", "time": "/time", "content": "/text" },
        })
    };
    let check = |source: Value| -> ygg_core::Result<()> {
        let source: McpSource = serde_json::from_value(source).unwrap();
        source.check_token(env)
    };
    for (variable, want) in [
        ("NOT_SET", "missing"),
        ("SHORT_TOKEN", "shorter"),
        ("ODD_TOKEN", "characters"),
    ] {
        let source = source(json!(variable));
        let e = w.try_connect(&w.engine, json!([source])).err().unwrap();
        let e = e.to_string();
        for part in ["acme-wiki", variable, want] {
            assert!(e.contains(part), "{part}: {e}");
        }
        assert!(!e.contains("two words") && !e.contains("abc"), "{e}");
        assert_eq!(check(source).unwrap_err().to_string(), e);
    }
    check(source(json!("WIKI_TOKEN"))).unwrap();
    check(source(json!(null))).unwrap();
}

#[tokio::test]
async fn an_error_that_names_no_request_is_seen_at_once() {
    for kind in [Kind::New, Kind::Old] {
        let w = World::new();
        let wiki = serve(kind);
        wiki.instead(|m| {
            let headers = vec![("content-type", "application/json".to_string())];
            let error = json!({ "code": -32600, "message": "the space is closed" });
            let body = json!({ "jsonrpc": "2.0", "id": null, "error": error }).to_string();
            (m["method"] == "tools/call").then_some((400, headers, body))
        });
        let e = bad(&w.connect(&wiki, json!({}))).await;
        assert!(
            e.contains("the server refused: the space is closed (-32600)"),
            "{e}"
        );
    }
}

#[tokio::test]
async fn a_server_that_is_away_is_asked_less_and_less_until_it_is_back() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.pages(vec![vec![page("1", "2026-12-01")]]);
    let c = w.connect(&wiki, json!({ "poll_seconds": 60 }));
    good(&c).await;
    w.wait(60);
    wiki.instead(|_| Some((503, vec![], "maintenance".into())));
    for wait in [30, 60, 120, 240, 480, 960, 1920, 3600, 3600] {
        wiki.got();
        assert!(bad(&c).await.contains("503"));
        assert_ne!(wiki.got().len(), 0);
        let state = w.state().await;
        assert_eq!(state["state"], "error");
        assert_eq!(state["last_success"], "2026-12-10T09:00:00Z");
        w.wait(wait - 1);
        assert_eq!(good(&c).await.pages, 0);
        assert_eq!(wiki.got().len(), 0, "{wait}");
        w.wait(1);
    }
    wiki.instead(|_| None);
    assert_eq!(good(&c).await.pages, 1);
    let state = w.state().await;
    assert_eq!(state["state"], "ok");
    assert_eq!(state["last_error"], Value::Null);
    // The normal time counts again.
    w.wait(60);
    assert_eq!(good(&c).await.pages, 1);
}

#[tokio::test]
async fn one_bad_server_does_not_stop_the_others() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.pages(vec![vec![page("1", "2026-12-01")]]);
    let source = |name: &str, url: &str| {
        json!({
            "source": name, "url": url, "tool": "list_pages", "token_env": "WIKI_TOKEN",
            "items": "/pages", "timeout_seconds": 1,
            "fields": { "id": "/id", "time": "/updated_at", "content": "/text" },
        })
    };
    // Nobody listens here (the socket only holds the port), and here nobody
    // answers.
    let closed = tokio::net::TcpSocket::new_v4().unwrap();
    closed.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let nobody = format!("http://{}/mcp", closed.local_addr().unwrap());
    let silent = serve(Kind::New);
    silent.gate.forget_permits(1);
    let sources = json!([
        source("a-closed", &nobody),
        source("b-silent", &silent.url),
        source("c-good", &wiki.url),
    ]);
    let c = w.try_connect(&w.engine, sources).unwrap();
    let reports = c.cycle().await.mcp;
    let error = |i: usize| reports[i].error.clone().unwrap_or_default();
    assert!(error(0).contains("onnect"), "{}", error(0));
    assert!(!error(0).contains("127.0.0.1"), "{}", error(0));
    assert!(error(1).contains("no answer in 1 s"), "{}", error(1));
    assert_eq!((reports[2].events, error(2)), (1, String::new()));
    assert_eq!(w.ids().await, ["1"]);
}

#[tokio::test]
async fn a_too_large_answer_is_refused() {
    for kind in [Kind::New, Kind::Old] {
        let w = World::new();
        let wiki = serve(kind);
        let c = w.connect(&wiki, json!({ "max_response_bytes": 5000 }));
        let large = "x".repeat(5000);
        wiki.answer(move |_| Ok(texts([large.clone()])));
        let e = bad(&c).await;
        assert!(
            e.contains("larger than max_response_bytes"),
            "{kind:?}: {e}"
        );
        wiki.pages(vec![vec![page("1", "2026-12-01")]]);
        w.wait(30);
        assert_eq!(good(&c).await.events, 1);
    }
}

#[tokio::test]
async fn a_redirect_is_not_followed() {
    let w = World::new();
    let (wiki, other) = (serve(Kind::New), serve(Kind::New));
    for status in [301, 302, 303, 307, 308] {
        let to = vec![("location", other.url.clone())];
        wiki.instead(move |_| Some((status, to.clone(), String::new())));
        let e = bad(&w.connect(&wiki, json!({}))).await;
        assert!(e.contains(&status.to_string()), "{e}");
        assert!(e.contains("redirects are not followed"), "{e}");
        w.wait(3600);
    }
    // The other server got nothing, so it did not see the token.
    assert_eq!(other.got().len(), 0);
}

// ------------------------------------------------------------------ stopping

#[tokio::test]
async fn the_emergency_stop_stops_the_reads() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.pages(vec![
        vec![page("1", "2026-12-01"), page("2", "2026-12-02")],
        vec![page("3", "2026-12-03")],
    ]);
    let c = w.connect(&wiki, json!({}));
    w.stop(true).await;
    assert_eq!(
        good(&c).await,
        McpReport {
            source: "acme-wiki".into(),
            ..Default::default()
        }
    );
    assert_eq!(wiki.got().len(), 0);
    w.stop(false).await;

    // The stop comes while a call runs.
    wiki.gate.forget_permits(1);
    let stop = async {
        wiki.called().await;
        w.stop(true).await;
        wiki.gate.add_permits(1);
    };
    let (report, ()) = tokio::join!(good(&c), stop);
    assert_eq!(report.events, 0);
    assert_eq!(wiki.calls().len(), 1);
    assert!(w.ids().await.is_empty());
    // It is not a failure, and nothing is lost.
    assert_eq!(w.state().await["last_error"], Value::Null);
    w.stop(false).await;
    assert_eq!(good(&c).await.events, 3);
    assert_eq!(w.ids().await, ["1", "2", "3"]);
}

#[tokio::test]
async fn a_shutdown_ends_a_running_call_and_loses_nothing() {
    for kind in [Kind::New, Kind::Old] {
        let w = World::new();
        let wiki = serve(kind);
        wiki.pages(vec![vec![page("1", "2026-12-01")]]);
        wiki.gate.forget_permits(1);
        let cancel = CancellationToken::new();
        let running = w.connect(&wiki, json!({})).spawn(cancel.clone());
        wiki.called().await;
        assert_eq!(w.state().await["type"], "mcp");
        let start = Instant::now();
        cancel.cancel();
        running.task.await.unwrap();
        assert!(start.elapsed() < Duration::from_secs(4), "{kind:?}");
        assert!(w.ids().await.is_empty());

        // The next process reads at once.
        wiki.gate.add_permits(1);
        let cancel = CancellationToken::new();
        let running = w.connect(&wiki, json!({})).spawn(cancel.clone());
        while w.state().await["events"] != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        running.task.await.unwrap();
        assert_eq!(w.ids().await, ["1"]);
    }
}

#[tokio::test]
async fn an_outage_of_the_queue_or_the_store_loses_nothing() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.pages(vec![
        vec![page("1", "2026-12-01"), page("2", "2026-12-02")],
        vec![page("3", "2026-12-03")],
    ]);
    let c = w.connect(&wiki, json!({}));
    w.faults.lose("publish acme-wiki:2");
    assert!(bad(&c).await.contains("connection lost"));
    w.faults.clear();
    w.wait(30);
    good(&c).await;
    assert_eq!(w.ids().await, ["1", "2", "3"]);

    // The place cannot be saved after the run: the run counts as not done.
    wiki.pages(vec![vec![page("4", "2026-12-04")]]);
    w.wait(300);
    wiki.calls();
    let mut puts = 0;
    w.faults.set(move |call| {
        puts += usize::from(call.starts_with("kv_put \"connector.mcp\""));
        (puts == 2).then(|| Error::external("connection lost"))
    });
    bad(&c).await;
    w.faults.clear();
    w.wait(300);
    good(&c).await;
    let calls = wiki.calls();
    assert_eq!(calls[0]["updated_since"], "2026-12-03T00:00:00Z");
    assert_eq!(calls[0], calls[1]);
    assert_eq!(w.ids().await, ["4"]);
}

// ------------------------------------------------------------ many processes

#[tokio::test]
async fn only_one_process_reads_a_source() {
    let w = World::new();
    let dir = tempfile::tempdir().unwrap();
    let second = engine_with(
        dir.path(),
        w.store.clone(),
        w.queue.clone(),
        w.clock.clone(),
    );
    assert_ne!(w.engine.instance, second.instance);
    let wiki = serve(Kind::New);
    wiki.pages(vec![vec![page("1", "2026-12-01")]]);
    let a = w.connect(&wiki, json!({}));
    let b = w.connect_on(&second, &wiki, json!({}));

    wiki.gate.forget_permits(1);
    let other = async {
        wiki.called().await;
        // The first process is in the middle of its call.
        assert_eq!(good(&b).await.pages, 0);
        wiki.gate.add_permits(1);
    };
    let (report, ()) = tokio::join!(good(&a), other);
    assert_eq!(report.events, 1);
    // The place is shared: the second one has nothing to do now.
    assert_eq!(good(&b).await.pages, 0);
    assert_eq!(wiki.calls().len(), 1);
    // Later, any process can go on.
    w.wait(300);
    assert_eq!(good(&b).await.pages, 1);
    assert_eq!(good(&a).await.pages, 0);
    assert_eq!(wiki.calls()[0]["updated_since"], "2026-12-01T00:00:00Z");

    // A process that is gone does not hold a source for long.
    w.wait(300);
    let store = &w.store;
    let long = Duration::from_secs(180);
    assert!(
        store
            .try_lease("mcp/acme-wiki", "gone", long)
            .await
            .unwrap()
    );
    assert_eq!(good(&a).await.pages, 0);
    w.wait(181);
    assert_eq!(good(&a).await.pages, 1);
}

#[tokio::test]
async fn a_process_that_lost_the_lease_changes_nothing() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.pages(vec![
        vec![page("1", "2026-12-01")],
        vec![page("2", "2026-12-02")],
    ]);
    let c = w.connect(&wiki, json!({}));
    wiki.gate.forget_permits(1);
    let other = async {
        wiki.called().await;
        // The call takes so long that another process takes over.
        w.wait(3600);
        let long = Duration::from_secs(3600);
        assert!(
            w.store
                .try_lease("mcp/acme-wiki", "other", long)
                .await
                .unwrap()
        );
        let place = json!({ "since": "2026-12-05T00:00:00Z" });
        w.store
            .kv_put("connector.mcp", "acme-wiki", place)
            .await
            .unwrap();
        wiki.gate.add_permits(1);
    };
    let (report, ()) = tokio::join!(good(&c), other);
    assert_eq!(report.pages, 1);
    assert_eq!(wiki.calls().len(), 1);
    let place = w.store.kv_get("connector.mcp", "acme-wiki").await.unwrap();
    assert_eq!(place.unwrap(), json!({ "since": "2026-12-05T00:00:00Z" }));
    let other = Duration::from_secs(1);
    assert!(
        !w.store
            .try_lease("mcp/acme-wiki", "third", other)
            .await
            .unwrap()
    );
}

// ------------------------------------------------------------------- the rest

#[tokio::test]
async fn people_can_be_mapped_by_the_source() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let fields = json!({
        "id": "/id", "time": "/updated_at", "content": "/text", "people": "/people",
    });
    let c = w.connect(&wiki, json!({ "people": "mapped", "fields": fields }));
    let mut items = vec![page("1", "2026-12-01"), page("2", "2026-12-02")];
    items[0]["people"] = json!(["alice", "bob"]);
    items[1]["people"] = json!("alice@example.com");
    wiki.pages(vec![items]);
    let report = good(&c).await;
    assert_eq!((report.events, report.skipped), (1, 1));
    let warning = report.warning.unwrap();
    assert!(
        warning.contains("e-mail") && !warning.contains("alice"),
        "{warning}"
    );
    assert_eq!(w.take().await[0].people, ["alice", "bob"]);
}

#[tokio::test]
async fn only_the_tool_is_called_and_nothing_is_offered() {
    let w = World::new();
    for (kind, first, second) in [
        (
            Kind::New,
            &["server/discover", "tools/call"][..],
            &["server/discover", "tools/call"][..],
        ),
        // An old server is asked only once for the new protocol, and its
        // session ends with the run.
        (
            Kind::Old,
            &[
                "server/discover",
                "initialize",
                "notifications/initialized",
                "tools/call",
                "DELETE",
            ],
            &[
                "initialize",
                "notifications/initialized",
                "tools/call",
                "DELETE",
            ],
        ),
    ] {
        let wiki = serve(kind);
        wiki.pages(vec![vec![page("1", "2026-12-01")]]);
        let c = w.connect(&wiki, json!({}));
        for want in [first, second] {
            w.wait(300);
            good(&c).await;
            let got = wiki.got();
            let methods: Vec<&str> = got.iter().map(|m| m["method"].as_str().unwrap()).collect();
            assert_eq!(methods, want);
            // What the client can do for the server: nothing.
            let offered = got.iter().filter_map(|m| match m["method"].as_str() {
                Some("initialize") => Some(&m["params"]["capabilities"]),
                _ => m["params"]["_meta"].get("io.modelcontextprotocol/clientCapabilities"),
            });
            let offered: Vec<&Value> = offered.collect();
            assert!(!offered.is_empty() && offered.iter().all(|o| **o == json!({})));
            let call = got.iter().find(|m| m["method"] == "tools/call").unwrap();
            assert_eq!(call["params"]["name"], "list_pages");
        }
    }
}

#[tokio::test]
async fn a_tool_that_asks_back_gets_no_answer() {
    let w = World::new();
    let wiki = serve(Kind::New);
    wiki.answer(|_| {
        let ask = InputRequiredResult::from_request_state("which space?");
        Ok(CallToolResponse::InputRequired(ask))
    });
    let e = bad(&w.connect(&wiki, json!({}))).await;
    assert!(e.contains("the tool wants input"), "{e}");
    assert_eq!(wiki.calls().len(), 1);
}

#[tokio::test]
async fn the_token_is_nowhere() {
    record_logs();
    let w = World::new();
    let echo = || format!("you sent Bearer {}", token());
    // JSON and addresses can have the same signs in another form.
    let in_json = |text: String| text.replace('/', "\\/").replace('=', "\\u003d");
    let in_url = || {
        let signs = token().replace('/', "%2F").replace('+', "%2B");
        format!("no page for ?token={}", signs.replace('=', "%3D"))
    };
    let json = || vec![("content-type", "application/json".to_string())];
    let events = || vec![("content-type", "text/event-stream".to_string())];
    let session = || {
        let mut headers = json();
        headers.push(("mcp-session-id", token()));
        headers
    };
    let refusal = json!({ "code": -32000, "message": echo(), "data": echo() });
    let refusal = |id| json!({ "jsonrpc": "2.0", "id": id, "error": refusal }).to_string();
    let odd = vec![("content-type", format!("text/{}", PARTS.join("-")))];
    // The SDK would wait for the rest of an answer to a call that has an id.
    let first: Http = (
        200,
        events(),
        format!("id: {}\ndata: {}\n\n", token(), echo()),
    );
    let answers: [Http; 15] = [
        (200, json(), json!({ "error": echo() }).to_string()),
        (200, json(), refusal(json!(null))),
        (200, session(), refusal(json!(null))),
        (200, odd, echo()),
        (
            200,
            events(),
            format!("data: {}\n\n", in_json(refusal(json!(0)))),
        ),
        (
            200,
            events(),
            format!("data: {}\n\n", in_json(refusal(json!(1)))),
        ),
        (307, vec![("location", format!("/{}", token()))], echo()),
        (400, vec![], echo()),
        (400, json(), refusal(json!(null))),
        (401, vec![("www-authenticate", echo())], echo()),
        (403, vec![("www-authenticate", echo())], echo()),
        (404, vec![], in_url()),
        (500, json(), in_json(json!({ "error": echo() }).to_string())),
        // The answer is cut, and the cut goes through a token.
        (400, vec![], token().repeat(200)),
        (400, vec![], in_url().repeat(200)),
    ];
    for kind in [Kind::New, Kind::Old] {
        let wiki = serve(kind);
        let fields = json!({
            "id": "/id", "time": "/updated_at", "content": "/text", "title": "/title",
        });
        let c = w.connect(&wiki, json!({ "fields": fields }));
        // In an item. The rest of it arrives.
        wiki.answer(move |_| {
            let mut item = page(&format!("{kind:?}"), "2026-12-01");
            item["title"] = echo().into();
            Ok(result(json!({ "pages": [item] })))
        });
        w.wait(3600);
        good(&c).await;
        let title = w.take().await.remove(0).title.unwrap();
        assert_eq!(title, "you sent Bearer [secret WIKI_TOKEN]");
        // In the errors of the tool and of the server.
        wiki.answer(move |_| {
            let texts = vec![ContentBlock::text(echo())];
            Ok(CallToolResponse::Complete(CallToolResult::error(texts)))
        });
        w.wait(3600);
        assert!(bad(&c).await.contains("[secret WIKI_TOKEN]"));
        wiki.answer(move |_| Err(ErrorData::internal_error(echo(), Some(json!(echo())))));
        w.wait(3600);
        assert!(bad(&c).await.contains("[secret WIKI_TOKEN]"));
        // In other answers, to the first message and to a call.
        for method in ["", "tools/call"] {
            let first = method.is_empty().then(|| first.clone());
            for answer in first.into_iter().chain(answers.clone()) {
                wiki.instead(move |m| {
                    let now = method.is_empty() || m["method"] == method;
                    now.then(|| answer.clone())
                });
                w.wait(3600);
                println!("{kind:?} {method} {}", bad(&c).await);
            }
        }
    }

    // The log has the lines of the SDK too.
    let logs = all_logs();
    assert!(logs.contains("acme-wiki") && logs.contains("rmcp"));
    let audit = w.store.audit_query(&AuditQuery::default()).await.unwrap();
    assert!(audit.iter().any(|a| a.action == "error.connector"));
    let mut rows = Vec::new();
    for space in [CONNECTOR_STATE, "connector.mcp"] {
        rows.extend(w.store.kv_list(space).await.unwrap());
    }
    assert_eq!(rows.len(), 2);
    for text in [logs, format!("{audit:?}"), format!("{rows:?}")] {
        let bad = |line: &&str| PARTS.iter().any(|part| line.contains(part));
        let lines: Vec<&str> = text.lines().filter(bad).collect();
        assert!(lines.is_empty(), "{lines:#?}");
    }
}

#[tokio::test]
async fn the_rows_follow_the_config() {
    let w = World::new();
    let wiki = serve(Kind::New);
    let source = |name: &str| {
        json!({
            "source": name, "url": wiki.url, "tool": "list_pages", "token_env": "WIKI_TOKEN",
            "fields": { "id": "/id", "time": "/updated_at", "content": "/text" },
        })
    };
    for names in [&["a", "b"][..], &["b", "c"], &[]] {
        let sources = names.iter().map(|n| source(n)).collect();
        let c = w.try_connect(&w.engine, sources).unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        c.run(cancel).await;
        let rows = w.store.kv_list(CONNECTOR_STATE).await.unwrap();
        let want: Vec<String> = names.iter().map(|n| format!("mcp/{n}")).collect();
        let mut keys: Vec<String> = rows.into_iter().map(|(k, _)| k).collect();
        keys.sort();
        assert_eq!(keys, want);
    }
}
