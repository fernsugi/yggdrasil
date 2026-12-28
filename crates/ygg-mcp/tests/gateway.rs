//! The gateway over real HTTP, called by the MCP SDK's own client.

mod common;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use common::{call, connect, gateway, text, token};
use jsonwebtoken::{Algorithm, EncodingKey};
use p256::pkcs8::EncodePrivateKey as _;
use rmcp::model::CallToolRequestParams;
use rsa::pkcs1::EncodeRsaPrivateKey as _;
use rsa::traits::PublicKeyParts as _;
use rsa::{BoxedUint, PrivateKey};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use ygg_core::Error;
use ygg_engine::Scope;
use ygg_mcp::{Auth, AuthConfig, OidcConfig, TokenConfig};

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
        "harness:log-fff017607b7a-log-1"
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
    let mut keys = Vec::new();
    for _ in 0..2 {
        let done = call(&member, "confirm", json!({ "card": card })).await;
        keys.push(done.structured_content.unwrap()["key"].clone());
    }
    assert_eq!(keys[0], keys[1], "one person confirms a card one time");
    let key = keys[0].as_str().unwrap();
    // The key stays for ever, also when the person takes it back.
    assert!(!key.contains("emp-7"), "{key}");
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
    for line in [
        "ygg_cards 1",
        "ygg_stopped{switch=\"stop.ingest\"} 1",
        "ygg_open_changes{level=\"L0\"} 0",
        "ygg_open_changes{level=\"L3\"} 0",
    ] {
        assert!(body.lines().any(|l| l == line), "{line} is not in\n{body}");
    }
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
    key: EncodingKey,
    /// The keys that it publishes now. `None`: it is away.
    keys: Arc<Mutex<Option<Vec<Value>>>>,
    /// How often somebody asked for the keys.
    asked: Arc<AtomicUsize>,
}

/// A key to sign with, and the same key as the provider publishes it.
fn key_pair(seed: u8) -> (EncodingKey, Value) {
    let seed = [seed; 32];
    let public = ed25519_dalek::SigningKey::from_bytes(&seed)
        .verifying_key()
        .to_bytes();
    // PKCS#8 wrapping of an Ed25519 seed.
    let mut der = vec![
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    der.extend_from_slice(&seed);
    let jwk = json!({ "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "x": B64URL.encode(public) });
    (EncodingKey::from_ed_der(&der), jwk)
}

fn named(jwk: &Value, kid: &str) -> Value {
    let mut jwk = jwk.clone();
    jwk["kid"] = json!(kid);
    jwk
}

async fn idp() -> Idp {
    let (key, jwk) = key_pair(7);
    let keys = Arc::new(Mutex::new(Some(vec![named(&jwk, "k1")])));
    let asked = Arc::new(AtomicUsize::new(0));
    let published = (keys.clone(), asked.clone());
    let answer = move || {
        published.1.fetch_add(1, Ordering::Relaxed);
        let keys = published.0.lock().unwrap().clone();
        let away = axum::http::StatusCode::SERVICE_UNAVAILABLE;
        std::future::ready(keys.map_or(Err(away), |k| Ok(axum::Json(json!({ "keys": k })))))
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let discovery = json!({ "issuer": url, "jwks_uri": format!("{url}/keys") });
    let app = axum::Router::new()
        .route(
            "/.well-known/openid-configuration",
            axum::routing::get(move || async move { axum::Json(discovery) }),
        )
        .route("/keys", axum::routing::get(answer));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Idp {
        url,
        key,
        keys,
        asked,
    }
}

fn sign(key: &EncodingKey, kid: Option<&str>, claims: &Value) -> String {
    sign_with(Algorithm::EdDSA, key, kid, claims)
}

fn sign_with(alg: Algorithm, key: &EncodingKey, kid: Option<&str>, claims: &Value) -> String {
    let mut header = jsonwebtoken::Header::new(alg);
    header.kid = kid.map(str::to_string);
    jsonwebtoken::encode(&header, claims, key).unwrap()
}

impl Idp {
    fn sign(&self, claims: Value) -> String {
        sign(&self.key, Some("k1"), &claims)
    }
}

/// Later, without waiting. Only between two calls: a timeout sees it too.
async fn later(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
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
    // One group can come as a plain string. Its name can have spaces.
    for (group, scopes) in [
        ("payments, ygg-admins", [Scope::Read, Scope::Write].into()),
        ("payments ygg-admins", [Scope::Read, Scope::Write].into()),
        (
            "ygg-admins",
            BTreeSet::from([Scope::Read, Scope::Write, Scope::Admin]),
        ),
    ] {
        let token = idp.sign(claims("emp-3", json!(group)));
        let one = auth.authenticate(Some(&token)).await.unwrap();
        assert_eq!(one.groups, [group.to_string()].into());
        assert_eq!(one.scopes, scopes, "{group}");
    }
    let svc = auth
        .authenticate(Some(&idp.sign(claims("svc-connector", json!([])))))
        .await
        .unwrap();
    assert!(svc.scopes.contains(&Scope::Ingest));

    // Everything that is not a valid token of this provider for this audience is refused.
    let refused = |token: String| {
        let auth = &auth;
        async move { matches!(auth.authenticate(Some(&token)).await, Err(Error::Denied(_))) }
    };
    assert!(
        refused(idp.sign(
            json!({ "iss": idp.url, "aud": "yggdrasil", "sub": "emp-1", "exp": now() - 600 })
        ))
        .await,
        "expired"
    );
    let from = |start: i64| json!({ "iss": idp.url, "aud": "yggdrasil", "sub": "emp-1", "nbf": start, "exp": now() + 1200 });
    assert!(refused(idp.sign(from(now() + 600))).await, "not valid yet");
    assert!(!refused(idp.sign(from(now() - 5))).await, "valid by now");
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
        &jsonwebtoken::Header::new(Algorithm::HS256),
        &claims("emp-2", json!(["ygg-admins"])),
        &EncodingKey::from_secret(b"k1").unwrap(),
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
        Err(Error::Denied(_))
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

/// A provider behind a proxy can name the address that the proxy sees.
#[tokio::test]
async fn keys_that_would_come_in_clear_text_are_refused() {
    let idp = idp().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let discovery = json!({ "issuer": url, "jwks_uri": "http://id.example.com/keys" });
    let app = axum::Router::new().fallback(move || async move { axum::Json(discovery) });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let auth = |oidc: Value| {
        let config: AuthConfig = serde_json::from_value(json!({ "oidc": oidc })).unwrap();
        Auth::new(config, ygg_http::client(Duration::from_secs(5)))
    };
    let one = auth(json!({ "issuer": url, "audience": "yggdrasil" })).unwrap();
    let claims = json!({ "iss": url, "aud": "yggdrasil", "sub": "emp-1", "exp": now() + 600 });
    let error = one.authenticate(Some(&idp.sign(claims))).await.unwrap_err();
    let error = error.to_string();
    assert!(error.contains("http://id.example.com/keys"), "{error}");
    assert!(
        error.contains("jwks_uri") && error.contains("https"),
        "{error}"
    );
    // The addresses of the config stop the start.
    let open = "http://id.example.com";
    for (oidc, field) in [
        (
            json!({ "issuer": open, "audience": "a" }),
            "auth.oidc.issuer",
        ),
        (
            json!({ "issuer": "https://id.example.com", "audience": "a", "jwks_uri": open }),
            "auth.oidc.jwks_uri",
        ),
    ] {
        let error = auth(oidc).err().unwrap().to_string();
        assert!(error.contains(field), "{error}");
    }
}

/// Many providers sign with RSA, and some with an elliptic curve.
#[tokio::test]
async fn single_sign_on_takes_each_kind_of_key() {
    let idp = idp().await;
    // The two largest prime numbers below 2^1024. Everybody can find them, so
    // this key is no secret.
    let prime = |last: u8| {
        let mut bytes = [0xff; 128];
        bytes[127] = last;
        BoxedUint::from_be_slice_vartime(&bytes)
    };
    let rsa = PrivateKey::from_p_q(prime(0x97), prime(0x4d), 65_537u64.into()).unwrap();
    let curve = p256::ecdsa::SigningKey::from_slice(&[7; 32]).unwrap();
    let point = curve.verifying_key().to_sec1_point(false);
    let number = |bytes: &[u8]| json!(B64URL.encode(bytes));
    *idp.keys.lock().unwrap() = Some(vec![
        json!({ "kid": "rsa", "kty": "RSA", "use": "sig", "n": number(&rsa.n_bytes()), "e": number(&rsa.e_bytes()) }),
        json!({ "kid": "curve", "kty": "EC", "use": "sig", "crv": "P-256", "x": number(point.x().unwrap()), "y": number(point.y().unwrap()) }),
    ]);
    let rsa = EncodingKey::from_rsa_der(rsa.to_pkcs1_der().unwrap().as_bytes());
    let curve = EncodingKey::from_ec_der(curve.to_pkcs8_der().unwrap().as_bytes());

    let config = json!({ "oidc": { "issuer": idp.url, "audience": "yggdrasil" } });
    let config: AuthConfig = serde_json::from_value(config).unwrap();
    let auth = Auth::new(config, ygg_http::client(Duration::from_secs(5))).unwrap();
    let claims = json!({ "iss": idp.url, "aud": "yggdrasil", "sub": "emp-1", "exp": now() + 600 });
    for (alg, key, kid, other) in [
        (Algorithm::RS256, &rsa, "rsa", "curve"),
        (Algorithm::RS384, &rsa, "rsa", "curve"),
        (Algorithm::RS512, &rsa, "rsa", "curve"),
        (Algorithm::PS256, &rsa, "rsa", "curve"),
        (Algorithm::PS384, &rsa, "rsa", "curve"),
        (Algorithm::PS512, &rsa, "rsa", "curve"),
        (Algorithm::ES256, &curve, "curve", "rsa"),
    ] {
        let good = sign_with(alg, key, Some(kid), &claims);
        let actor = auth.authenticate(Some(&good)).await;
        assert_eq!(actor.unwrap().id, "emp-1", "{alg:?}");
        let mut parts: Vec<&str> = good.split('.').collect();
        let payload = B64URL.encode(claims.to_string().replace("emp-1", "emp-2"));
        parts[1] = &payload;
        let named_wrong = sign_with(alg, key, Some(other), &claims);
        for bad in [parts.join("."), named_wrong] {
            let refused = auth.authenticate(Some(&bad)).await;
            assert!(matches!(refused, Err(Error::Denied(_))), "{alg:?}");
        }
    }
}

/// The provider changes its keys while Yggdrasil runs. A new key counts soon,
/// and a withdrawn one ends. When the provider is away, the last keys count.
#[tokio::test]
async fn the_provider_changes_its_keys() {
    let idp = idp().await;
    let config = json!({ "oidc": { "issuer": idp.url, "audience": "yggdrasil" } });
    let config: AuthConfig = serde_json::from_value(config).unwrap();
    let auth = || Auth::new(config.clone(), ygg_http::client(Duration::from_secs(5))).unwrap();
    let claims = json!({ "iss": idp.url, "aud": "yggdrasil", "sub": "emp-1", "exp": now() + 600 });
    let ((old, old_key), (new, new_key)) = (key_pair(8), key_pair(9));
    let publish = |keys: Option<Value>| *idp.keys.lock().unwrap() = keys.map(|k| vec![k]);
    let asked = || idp.asked.load(Ordering::Relaxed);

    // Tokens that name their key. An unknown name is a reason to ask again,
    // but everybody can send one, so the provider is not asked each time.
    let of_old = sign(&old, Some("old"), &claims);
    let of_new = sign(&new, Some("new"), &claims);
    let one = auth();
    let good = async |token: &str| one.authenticate(Some(token)).await.is_ok();
    publish(Some(named(&old_key, "old")));
    assert!(good(&of_old).await);
    publish(Some(named(&new_key, "new")));
    for _ in 0..3 {
        assert!(!good(&of_new).await);
    }
    assert_eq!(asked(), 1);
    later(31).await;
    assert!(good(&of_new).await);
    assert!(!good(&of_old).await, "withdrawn");

    // Nobody uses the new key yet: the withdrawn one ends within the hour.
    publish(Some(named(&old_key, "old")));
    later(1800).await;
    assert!(good(&of_new).await);
    later(1801).await;
    assert!(!good(&of_new).await);

    // The provider is away for a long time.
    publish(None);
    later(7200).await;
    let before = asked();
    for _ in 0..3 {
        assert!(good(&of_old).await, "the last keys still count");
    }
    assert_eq!(asked() - before, 1);
    publish(Some(named(&new_key, "new")));
    later(31).await;
    assert!(good(&of_new).await && !good(&of_old).await);

    // Tokens that do not name their key. Nothing tells that there is a new one.
    let (of_old, of_new) = (sign(&old, None, &claims), sign(&new, None, &claims));
    let two = auth();
    let good = async |token: &str| two.authenticate(Some(token)).await.is_ok();
    publish(Some(old_key));
    assert!(good(&of_old).await && !good(&of_new).await);
    publish(Some(new_key));
    later(61).await;
    assert!(good(&of_new).await);
    assert!(!good(&of_old).await, "withdrawn");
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
