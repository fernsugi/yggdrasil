//! The MCP gateway: the only door into Yggdrasil. Tools for reading,
//! writing and administration, sign-in, read limits and the audit log.

pub mod auth;
pub mod http;
pub mod server;

pub use auth::{Auth, AuthConfig, OidcConfig, TokenConfig, token_hash};
pub use http::{HttpConfig, router};
pub use server::YggServer;

use std::sync::Arc;
use ygg_engine::{Actor, Engine};

/// Serve MCP over standard input and output, as one fixed identity. For a
/// harness that starts Yggdrasil as a child process.
pub async fn serve_stdio(engine: Arc<Engine>, actor: Actor) -> ygg_core::Result<()> {
    use rmcp::ServiceExt;
    let service = YggServer::with_actor(engine, actor)
        .serve(rmcp::transport::stdio())
        .await
        .map_err(|e| ygg_core::Error::external(format!("mcp stdio: {e}")))?;
    service
        .waiting()
        .await
        .map_err(|e| ygg_core::Error::external(format!("mcp stdio: {e}")))?;
    Ok(())
}
