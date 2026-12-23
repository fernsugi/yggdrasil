//! The gateway over real HTTP and the MCP SDK's own client, for tests.
#![allow(dead_code)]

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use ygg_core::ports::{LogNotifier, SystemClock, Writer};
use ygg_engine::{Engine, Models, Reviewer, Scope, default_seed};
use ygg_forge::LocalForge;
use ygg_mcp::{Auth, AuthConfig, HttpConfig, TokenConfig, token_hash};
use ygg_models::{BaselineDecider, BaselineWriter, HashEmbedder};
use ygg_queue::EmbeddedQueue;
use ygg_store::MemoryStore;

pub type Client = RunningService<RoleClient, ClientConfig>;

pub struct Gateway {
    pub engine: Arc<Engine>,
    pub forge: Arc<LocalForge>,
    pub url: String,
    _dir: tempfile::TempDir,
}

/// A gateway with the organization's own text for some policy files.
pub async fn gateway_with(
    auth: AuthConfig,
    public_url: Option<String>,
    policy: &[(&str, String)],
) -> Gateway {
    let dir = tempfile::tempdir().unwrap();
    let forge = Arc::new(LocalForge::open(dir.path().join("forge")).unwrap());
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
        forge.clone(),
        models,
        Arc::new(LogNotifier),
        clock,
    ));
    let policy: BTreeMap<String, String> = policy
        .iter()
        .map(|(name, yaml)| (name.to_string(), yaml.clone()))
        .collect();
    engine
        .init_repo_with("Test Org", default_seed(), &policy)
        .await
        .unwrap();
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
        forge,
        url,
        _dir: dir,
    }
}

pub async fn gateway(auth: AuthConfig, public_url: Option<String>) -> Gateway {
    gateway_with(auth, public_url, &[]).await
}

pub fn token(raw: &str, id: &str, scopes: &[Scope]) -> TokenConfig {
    TokenConfig {
        sha256: token_hash(raw),
        id: id.into(),
        groups: vec![],
        scopes: scopes.to_vec(),
    }
}

pub async fn connect(url: &str, bearer: &str) -> Client {
    let cfg = StreamableHttpClientTransportConfig::with_uri(format!("{url}/mcp"))
        .auth_header(bearer.to_string());
    ClientConfig::default()
        .serve(StreamableHttpClientTransport::from_config(cfg))
        .await
        .expect("the MCP handshake works")
}

pub async fn call(client: &Client, tool: &str, args: Value) -> CallToolResult {
    let params = CallToolRequestParams::new(tool.to_string())
        .with_arguments(args.as_object().cloned().unwrap());
    client
        .call_tool(params)
        .await
        .expect("the call reaches the server")
}

pub fn text(result: &CallToolResult) -> String {
    serde_json::to_value(&result.content).unwrap()[0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}
