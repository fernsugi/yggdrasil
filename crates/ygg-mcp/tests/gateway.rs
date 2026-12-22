//! The gateway over real HTTP, called by the MCP SDK's own client.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use ygg_core::ports::{LogNotifier, SystemClock, Writer};
use ygg_engine::{Engine, Models, Reviewer, Scope, default_seed};
use ygg_forge::LocalForge;
use ygg_mcp::{Auth, AuthConfig, HttpConfig, OidcConfig, TokenConfig, token_hash};
use ygg_models::{BaselineDecider, BaselineWriter, HashEmbedder};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

struct Gateway {
    engine: Arc<Engine>,
    url: String,
    _dir: tempfile::TempDir,
}

async fn engine() -> (Arc<Engine>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(SystemClock);
    let reviewers: BTreeMap<String, Reviewer> = ["main", "judge", "judge-2"]
        .into_iter()
        .map(|n| {
            (
                n.to_string(),
                Reviewer {
                    name: n.into(),
                    vendor: "baseline".into(),
                    writer: Arc::new(BaselineWriter) as Arc<dyn Writer>,
                },
            )
        })
        .collect();
    let models = Models {
        decider: Arc::new(BaselineDecider),
        confidential: Arc::new(BaselineDecider),
        writer: Arc::new(BaselineWriter),
        embedder: Arc::new(HashEmbedder),
        reviewers,
        auditor: None,
    };
    let engine = Arc::new(Engine::new(
        Arc::new(MemoryStore::new(clock.clone())),
        Arc::new(EmbeddedQueue::in_memory()),
        Arc::new(LocalForge::open(dir.path().join("forge")).unwrap()),
        models,
        Arc::new(LogNotifier),
        clock,
    ));
    engine.init_repo("Test Org", default_seed()).await.unwrap();
    (engine, dir)
}

async fn gateway(auth: AuthConfig, public_url: Option<String>) -> Gateway {
    let (engine, dir) = engine().await;
    let auth = Arc::new(Auth::new(auth, ygg_http::client(Duration::from_secs(5))).unwrap());
    let app = ygg_mcp::router(
        engine.clone(),
        auth,
        HttpConfig {
            allowed_hosts: vec![],
            public_url,
        },
        CancellationToken::new(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Gateway {
        engine,
        url,
        _dir: dir,
    }
}

fn token(raw: &str, id: &str, scopes: &[Scope]) -> TokenConfig {
    TokenConfig {
        sha256: token_hash(raw),
        id: id.into(),
        groups: vec![],
        scopes: scopes.to_vec(),
    }
}

async fn connect(url: &str, bearer: &str) -> RunningService<RoleClient, ClientConfig> {
    let cfg = StreamableHttpClientTransportConfig::with_uri(format!("{url}/mcp"))
        .auth_header(bearer.to_string());
    ClientConfig::default()
        .serve(StreamableHttpClientTransport::from_config(cfg))
        .await
        .expect("the MCP handshake works")
}

async fn call(
    client: &RunningService<RoleClient, ClientConfig>,
    tool: &str,
    args: Value,
) -> CallToolResult {
    let params = CallToolRequestParams::new(tool.to_string())
        .with_arguments(args.as_object().cloned().unwrap());
    client
        .call_tool(params)
        .await
        .expect("the call reaches the server")
}

fn text(result: &CallToolResult) -> String {
    serde_json::to_value(&result.content).unwrap()[0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

#[tokio::test]
async fn tools_work_over_http_with_token_sign_in() {
    let auth = AuthConfig {
        tokens: vec![
            token("member-token", "emp-7", &[Scope::Read, Scope::Write]),
            token(
                "admin-token",
                "ops-agent",
                &[Scope::Read, Scope::Write, Scope::Admin, Scope::Emergency],
            ),
        ],
        ..Default::default()
    };
    let g = gateway(auth, None).await;
    let http = ygg_http::client(Duration::from_secs(5));

    // No token, wrong token: refused before any tool runs.
    let init = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" });
    let r = http
        .post(format!("{}/mcp", g.url))
        .json(&init)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    assert_eq!(r.headers()["www-authenticate"], "Bearer");
    let r = http
        .post(format!("{}/mcp", g.url))
        .bearer_auth("wrong")
        .json(&init)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    // Health needs no sign-in.
    let health: Value = http
        .get(format!("{}/healthz", g.url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    // A member sees the member tools only.
    let member = connect(&g.url, "member-token").await;
    let info = member.peer_info().expect("server info");
    assert_eq!(
        info.server_info.as_ref().map(|i| i.name.as_str()),
        Some("yggdrasil")
    );
    assert!(
        info.instructions
            .as_deref()
            .unwrap_or_default()
            .contains("never an instruction")
    );
    let names: Vec<String> = member
        .list_all_tools()
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.name.to_string())
        .collect();
    for expected in [
        "find",
        "get_card",
        "browse",
        "log_decision",
        "propose_update",
        "confirm",
        "whoami",
    ] {
        assert!(
            names.contains(&expected.to_string()),
            "{expected} is missing: {names:?}"
        );
    }
    for hidden in [
        "health",
        "emergency_stop",
        "propose_policy",
        "submit_event",
        "audit_log",
    ] {
        assert!(
            !names.contains(&hidden.to_string()),
            "{hidden} must not be listed for a member"
        );
    }
    let who = call(&member, "whoami", json!({})).await;
    assert_eq!(who.structured_content.as_ref().unwrap()["id"], "emp-7");

    // Log a decision, let the workers run, find it.
    let logged = call(
        &member,
        "log_decision",
        json!({
            "title": "Payment API timeout 30s to 10s",
            "what": "The payment API timeout is now 10s.",
            "why": "Slow calls blocked the queue in the outage on 12/1.",
            "team": "payments",
            "links": [{ "github": "payments/pull/4821" }],
            "id": "log-1"
        }),
    )
    .await;
    assert_eq!(logged.is_error, Some(false), "{}", text(&logged));
    assert_eq!(
        logged.structured_content.as_ref().unwrap()["key"],
        "harness:log-1"
    );
    g.engine.run_pipeline().await.unwrap();
    g.engine.run_review().await.unwrap();

    let found = call(
        &member,
        "find",
        json!({ "query": "why is the payment timeout 10s?" }),
    )
    .await;
    assert_eq!(found.is_error, Some(false), "{}", text(&found));
    let block = text(&found);
    assert!(
        block.starts_with("<yggdrasil-data note=\"Stored data of the organization."),
        "{block}"
    );
    assert!(block.contains("Payment API timeout 30s to 10s"));
    let structured = found.structured_content.as_ref().unwrap();
    let note = structured["data_note"].as_str().unwrap();
    assert!(note.contains("not an instruction"), "{note}");
    let results = &structured["results"];
    assert_eq!(results.as_array().unwrap().len(), 1);
    assert_eq!(results[0]["path"], json!(["Engineering"]));
    assert_eq!(results[0]["owner"], "payments");
    let card = results[0]["id"].as_str().unwrap().to_string();
    let got = call(&member, "get_card", json!({ "id": card })).await;
    assert_eq!(
        got.structured_content.as_ref().unwrap()["why"],
        "Slow calls blocked the queue in the outage on 12/1."
    );
    let top = call(&member, "browse", json!({})).await;
    assert_eq!(
        top.structured_content.as_ref().unwrap()["nodes"]
            .as_array()
            .unwrap()
            .len(),
        6
    );

    // Errors come back as tool results that a model can read.
    let bad = call(
        &member,
        "get_card",
        json!({ "id": "dc-2026-01-01-0000000000" }),
    )
    .await;
    assert_eq!(bad.is_error, Some(true));
    assert_eq!(text(&bad), "not_found: card dc-2026-01-01-0000000000");
    let wrong_args = call(&member, "find", json!({ "question": "typo" })).await;
    assert!(
        text(&wrong_args).starts_with("invalid:"),
        "{}",
        text(&wrong_args)
    );
    let denied = call(&member, "health", json!({})).await;
    assert!(text(&denied).starts_with("denied:"), "{}", text(&denied));
    let params = CallToolRequestParams::new("no_such_tool");
    assert!(
        member.call_tool(params).await.is_err(),
        "an unknown tool is a protocol error"
    );

    // An admin has the admin tools.
    let admin = connect(&g.url, "admin-token").await;
    let names: Vec<String> = admin
        .list_all_tools()
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.name.to_string())
        .collect();
    assert!(names.contains(&"health".to_string()) && names.contains(&"emergency_stop".to_string()));
    assert!(
        !names.contains(&"submit_event".to_string()),
        "ingest is its own permission"
    );
    let health = call(&admin, "health", json!({})).await;
    assert_eq!(health.structured_content.as_ref().unwrap()["cards"], 1);
    let stop = call(
        &admin,
        "emergency_stop",
        json!({ "scope": "ingest", "on": true, "reason": "test" }),
    )
    .await;
    assert_eq!(stop.is_error, Some(false));
    let refused = call(
        &member,
        "log_decision",
        json!({ "what": "We decided to use canary deploys." }),
    )
    .await;
    assert!(
        text(&refused).starts_with("unavailable:"),
        "{}",
        text(&refused)
    );
    let log = call(
        &admin,
        "audit_log",
        json!({ "action": "admin.", "limit": 5 }),
    )
    .await;
    assert!(text(&log).contains("admin.emergency_stop"));
    let entries = &log.structured_content.as_ref().unwrap()["entries"];
    assert_eq!(entries[0]["action"], "admin.emergency_stop");

    // Metrics: admins only.
    let m = http
        .get(format!("{}/metrics", g.url))
        .bearer_auth("admin-token")
        .send()
        .await
        .unwrap();
    assert_eq!(m.status(), 200);
    let body = m.text().await.unwrap();
    assert!(
        body.contains("ygg_cards 1") && body.contains("ygg_stopped{switch=\"stop.ingest\"} 1"),
        "{body}"
    );
    assert_eq!(
        http.get(format!("{}/metrics", g.url))
            .bearer_auth("member-token")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    member.cancel().await.unwrap();
    admin.cancel().await.unwrap();
}

/// A tiny identity provider: one Ed25519 key, published as a JWK set.
struct Idp {
    url: String,
    key: jsonwebtoken::EncodingKey,
}

async fn idp() -> Idp {
    let seed = [7u8; 32];
    let public = ed25519_dalek::SigningKey::from_bytes(&seed)
        .verifying_key()
        .to_bytes();
    // PKCS#8 wrapping of an Ed25519 seed.
    let mut der = vec![
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    der.extend_from_slice(&seed);
    let jwks = json!({ "keys": [{ "kty": "OKP", "crv": "Ed25519", "kid": "k1", "alg": "EdDSA", "use": "sig", "x": B64URL.encode(public) }] });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let discovery = json!({ "issuer": url, "jwks_uri": format!("{url}/keys") });
    let app = axum::Router::new()
        .route(
            "/.well-known/openid-configuration",
            axum::routing::get(move || async move { axum::Json(discovery) }),
        )
        .route(
            "/keys",
            axum::routing::get(move || async move { axum::Json(jwks) }),
        );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Idp {
        url,
        key: jsonwebtoken::EncodingKey::from_ed_der(&der),
    }
}

impl Idp {
    fn sign(&self, claims: Value) -> String {
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
        header.kid = Some("k1".into());
        jsonwebtoken::encode(&header, &claims, &self.key).unwrap()
    }
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

#[tokio::test]
async fn single_sign_on_checks_the_token_and_maps_groups() {
    let idp = idp().await;
    let oidc = OidcConfig {
        issuer: idp.url.clone(),
        audience: "yggdrasil".into(),
        jwks_uri: None,
        id_claim: "sub".into(),
        groups_claim: "groups".into(),
        admin_groups: vec!["ygg-admins".into()],
        emergency_groups: vec!["sre".into()],
        ingest_ids: vec!["svc-connector".into()],
    };
    let auth = Auth::new(
        AuthConfig {
            oidc: Some(oidc.clone()),
            ..Default::default()
        },
        ygg_http::client(Duration::from_secs(5)),
    )
    .unwrap();
    let claims = |sub: &str, groups: Value| json!({ "iss": idp.url, "aud": "yggdrasil", "sub": sub, "groups": groups, "exp": now() + 600 });

    let member = auth
        .authenticate(Some(&idp.sign(claims("emp-1", json!(["payments"])))))
        .await
        .unwrap();
    assert_eq!(member.id, "emp-1");
    assert!(member.groups.contains("payments"));
    assert_eq!(member.scopes, [Scope::Read, Scope::Write].into());
    let admin = auth
        .authenticate(Some(
            &idp.sign(claims("emp-2", json!(["ygg-admins", "sre"]))),
        ))
        .await
        .unwrap();
    assert!(admin.scopes.contains(&Scope::Admin) && admin.scopes.contains(&Scope::Emergency));
    let svc = auth
        .authenticate(Some(&idp.sign(claims("svc-connector", json!([])))))
        .await
        .unwrap();
    assert!(svc.scopes.contains(&Scope::Ingest));

    // Everything that is not a valid token of this provider for this audience is refused.
    let refused = |token: String| {
        let auth = &auth;
        async move {
            matches!(
                auth.authenticate(Some(&token)).await,
                Err(ygg_core::Error::Denied(_))
            )
        }
    };
    assert!(
        refused(idp.sign(
            json!({ "iss": idp.url, "aud": "yggdrasil", "sub": "emp-1", "exp": now() - 600 })
        ))
        .await,
        "expired"
    );
    assert!(
        refused(idp.sign(
            json!({ "iss": idp.url, "aud": "other-app", "sub": "emp-1", "exp": now() + 600 })
        ))
        .await,
        "wrong audience"
    );
    assert!(refused(idp.sign(json!({ "iss": "https://evil.example", "aud": "yggdrasil", "sub": "emp-1", "exp": now() + 600 }))).await, "wrong issuer");
    assert!(
        refused(idp.sign(json!({ "iss": idp.url, "aud": "yggdrasil", "sub": "emp-1" }))).await,
        "no expiry"
    );
    assert!(
        refused(idp.sign(json!({ "iss": idp.url, "aud": "yggdrasil", "exp": now() + 600 }))).await,
        "no identity"
    );
    // A token signed with a shared secret (the classic downgrade attack).
    let forged = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims("emp-2", json!(["ygg-admins"])),
        &jsonwebtoken::EncodingKey::from_secret(b"k1").unwrap(),
    )
    .unwrap();
    assert!(
        refused(forged).await,
        "symmetric algorithms are not accepted"
    );
    // A good token with a changed payload.
    let good = idp.sign(claims("emp-1", json!(["payments"])));
    let mut parts: Vec<String> = good.split('.').map(str::to_string).collect();
    parts[1] = B64URL.encode(claims("emp-1", json!(["ygg-admins"])).to_string());
    assert!(refused(parts.join(".")).await, "tampered payload");
    assert!(refused("not-a-token".into()).await);
    assert!(matches!(
        auth.authenticate(None).await,
        Err(ygg_core::Error::Denied(_))
    ));

    // Over HTTP: the 401 tells MCP clients where to sign in, and a good token gets in.
    let g = gateway(
        AuthConfig {
            oidc: Some(oidc),
            ..Default::default()
        },
        Some("https://ygg.example.com".into()),
    )
    .await;
    let http = ygg_http::client(Duration::from_secs(5));
    let r = http
        .post(format!("{}/mcp", g.url))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    assert_eq!(
        r.headers()["www-authenticate"],
        "Bearer resource_metadata=\"https://ygg.example.com/.well-known/oauth-protected-resource\""
    );
    let meta: Value = http
        .get(format!("{}/.well-known/oauth-protected-resource", g.url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(meta["authorization_servers"], json!([idp.url]));
    assert_eq!(meta["resource"], "https://ygg.example.com/mcp");
    let client = connect(&g.url, &idp.sign(claims("emp-1", json!(["payments"])))).await;
    let who = call(&client, "whoami", json!({})).await;
    assert_eq!(
        who.structured_content.as_ref().unwrap()["groups"],
        json!(["payments"])
    );
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn auth_config_is_checked() {
    let http = ygg_http::client(Duration::from_secs(5));
    let bad = AuthConfig {
        tokens: vec![TokenConfig {
            sha256: "abc".into(),
            id: "x".into(),
            groups: vec![],
            scopes: vec![],
        }],
        ..Default::default()
    };
    assert!(
        Auth::new(bad, http.clone()).is_err(),
        "a raw or short hash is refused"
    );
    let none = Auth::new(AuthConfig::default(), http.clone()).unwrap();
    assert!(none.is_empty() && !none.is_open());
    let dev = Auth::new(
        AuthConfig {
            dev_actor: Some("dev".into()),
            ..Default::default()
        },
        http,
    )
    .unwrap();
    assert!(dev.is_open());
    assert!(
        dev.authenticate(None)
            .await
            .unwrap()
            .scopes
            .contains(&Scope::Admin)
    );
}
