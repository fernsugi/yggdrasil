//! The HTTP side of the gateway: the MCP endpoint, sign-in, health and metrics.

use crate::auth::Auth;
use crate::server::YggServer;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use serde_json::json;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use ygg_core::Error;
use ygg_engine::{Actor, Engine, Scope};

/// Settings of the HTTP side.
#[derive(Clone, Debug, Default)]
pub struct HttpConfig {
    /// Host names that clients use to reach the gateway. Empty = local only.
    /// `*` turns the check off (only behind a proxy that checks hosts itself).
    pub allowed_hosts: Vec<String>,
    /// The public address of the gateway, for sign-in metadata.
    pub public_url: Option<String>,
}

struct GatewayState {
    engine: Arc<Engine>,
    auth: Arc<Auth>,
    cfg: HttpConfig,
}

/// Build the router: `/mcp`, `/healthz`, `/metrics` and the sign-in metadata.
pub fn router(
    engine: Arc<Engine>,
    auth: Arc<Auth>,
    cfg: HttpConfig,
    cancel: CancellationToken,
) -> Router {
    let mut mcp_cfg = StreamableHttpServerConfig::default()
        // Tools only, one answer per call: no sessions, plain JSON answers.
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_cancellation_token(cancel);
    if cfg.allowed_hosts.iter().any(|h| h == "*") {
        mcp_cfg = mcp_cfg.disable_allowed_hosts();
    } else if !cfg.allowed_hosts.is_empty() {
        mcp_cfg = mcp_cfg.with_allowed_hosts(cfg.allowed_hosts.clone());
    }
    let for_mcp = engine.clone();
    let mcp = StreamableHttpService::new(
        move || Ok(YggServer::new(for_mcp.clone())),
        Arc::new(LocalSessionManager::default()),
        mcp_cfg,
    );
    let state = Arc::new(GatewayState { engine, auth, cfg });
    let protected = Router::new()
        .nest_service("/mcp", mcp)
        .route("/metrics", get(metrics))
        .layer(middleware::from_fn_with_state(state.clone(), require_auth));
    Router::new()
        .route("/healthz", get(healthz))
        .route(
            "/.well-known/oauth-protected-resource",
            get(resource_metadata),
        )
        .merge(protected)
        .with_state(state)
}

async fn require_auth(
    State(state): State<Arc<GatewayState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let bearer = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
        })
        .map(str::to_string);
    match state.auth.authenticate(bearer.as_deref()).await {
        Ok(actor) => {
            request.extensions_mut().insert(actor);
            next.run(request).await
        }
        Err(Error::Denied(why)) => {
            let mut response = (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "unauthorized", "detail": why })),
            )
                .into_response();
            // Tell MCP clients where to sign in (RFC 9728).
            let challenge = match (&state.cfg.public_url, state.auth.resource_metadata("")) {
                (Some(url), Some(_)) => {
                    format!(
                        "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource\"",
                        url.trim_end_matches('/')
                    )
                }
                _ => "Bearer".to_string(),
            };
            if let Ok(value) = HeaderValue::from_str(&challenge) {
                response
                    .headers_mut()
                    .insert(header::WWW_AUTHENTICATE, value);
            }
            response
        }
        Err(e) => {
            tracing::warn!(error = %e, "sign-in check failed");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "sign-in is not available right now" })),
            )
                .into_response()
        }
    }
}

async fn healthz(State(state): State<Arc<GatewayState>>) -> Response {
    let head = state.engine.loaded().head.clone();
    if head.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "starting" })),
        )
            .into_response();
    }
    Json(json!({ "status": "ok", "head": head })).into_response()
}

async fn resource_metadata(State(state): State<Arc<GatewayState>>) -> Response {
    let resource = state
        .cfg
        .public_url
        .clone()
        .map(|u| format!("{}/mcp", u.trim_end_matches('/')))
        .unwrap_or_default();
    match state.auth.resource_metadata(&resource) {
        Some(doc) => Json(doc).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Metrics in the Prometheus text format. Needs the admin permission.
async fn metrics(
    State(state): State<Arc<GatewayState>>,
    Extension(actor): Extension<Actor>,
) -> Response {
    if !actor.scopes.contains(&Scope::Admin) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let health = match state.engine.numbers(&actor).await {
        Ok(h) => h,
        Err(e) => return (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
    };
    let mut out = String::new();
    let mut gauge = |name: &str, help: &str, lines: Vec<(String, f64)>| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
        for (labels, value) in lines {
            let _ = writeln!(out, "{name}{labels} {value}");
        }
    };
    gauge(
        "ygg_cards",
        "Merged cards.",
        vec![(String::new(), health.cards as f64)],
    );
    gauge(
        "ygg_nodes",
        "Tree nodes.",
        vec![(String::new(), health.nodes as f64)],
    );
    gauge(
        "ygg_queue_depth",
        "Events that wait in the queue.",
        vec![(String::new(), health.queue_depth as f64)],
    );
    gauge(
        "ygg_holds",
        "Held items that wait for an owner.",
        vec![(String::new(), health.holds as f64)],
    );
    // Each level has a line. Without it a graph shows a gap, not 0.
    let loaded = state.engine.loaded();
    let levels = loaded.policy.levels.order().iter();
    let mut open: BTreeMap<&String, usize> = levels.map(|level| (level, 0)).collect();
    open.extend(health.open_prs.iter().map(|(level, n)| (level, *n)));
    gauge(
        "ygg_open_changes",
        "Open pull requests per level.",
        open.into_iter()
            .map(|(level, n)| (format!("{{level=\"{level}\"}}"), n as f64))
            .collect(),
    );
    gauge(
        "ygg_stopped",
        "Emergency stop switches that are on.",
        health
            .flags
            .iter()
            .map(|f| (format!("{{switch=\"{f}\"}}"), 1.0))
            .collect(),
    );
    gauge(
        "ygg_setup_warnings",
        "Setup problems that an operator should fix.",
        vec![(String::new(), health.warnings.len() as f64)],
    );
    let label = |slot: &str| slot.replace(['"', '\\', '\n'], "_");
    gauge(
        "ygg_model_calls",
        "Calls per model slot.",
        health
            .usage
            .iter()
            .map(|(s, u)| (format!("{{slot=\"{}\"}}", label(s)), u.calls as f64))
            .collect(),
    );
    gauge(
        "ygg_model_tokens",
        "Tokens per model slot.",
        health
            .usage
            .iter()
            .flat_map(|(s, u)| {
                [
                    (
                        format!("{{slot=\"{}\",kind=\"input\"}}", label(s)),
                        u.input_tokens as f64,
                    ),
                    (
                        format!("{{slot=\"{}\",kind=\"cached_input\"}}", label(s)),
                        u.cached_tokens as f64,
                    ),
                    (
                        format!("{{slot=\"{}\",kind=\"output\"}}", label(s)),
                        u.output_tokens as f64,
                    ),
                ]
            })
            .collect(),
    );
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out).into_response()
}
