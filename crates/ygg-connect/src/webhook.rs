//! The HTTP route for webhook calls to WASM connectors:
//! `POST /connectors/{name}/webhook`.
//!
//! The route has no sign-in: the connector checks the signature of its
//! service. So the route caps the body, limits the rate per connector, and
//! tells a caller nothing about what went wrong.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;

use crate::runner::{Runner, WebhookError};
use crate::sandbox::WebhookCall;

/// Time that a caller gets to send its body.
const BODY_TIMEOUT: Duration = Duration::from_secs(20);

/// The route. Merge it into the router of the gateway, outside the sign-in.
pub fn router(runner: Arc<Runner>) -> Router {
    Router::new()
        .route("/connectors/{name}/webhook", post(handle))
        .with_state(runner)
}

async fn handle(
    State(runner): State<Arc<Runner>>,
    Path(name): Path<String>,
    RawQuery(query): RawQuery,
    method: Method,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if let Err(e) = runner.admit_webhook(&name).await {
        return refusal(&e);
    }
    let read = axum::body::to_bytes(body, runner.config().webhook_body_bytes);
    let body = match tokio::time::timeout(BODY_TIMEOUT, read).await {
        Ok(Ok(bytes)) => bytes.to_vec(),
        Ok(Err(_)) => {
            let text = "the body is too large or was cut off";
            return (StatusCode::PAYLOAD_TOO_LARGE, text).into_response();
        }
        Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
    };
    let headers = headers
        .iter()
        .filter_map(|(k, v)| Some((k.to_string(), v.to_str().ok()?.to_string())))
        .collect();
    let call = WebhookCall {
        method: method.to_string(),
        query: query.unwrap_or_default(),
        headers,
        body,
    };
    match runner.webhook(&name, call).await {
        Ok(reply) => {
            let status = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::OK);
            let mut response = (status, reply.body.unwrap_or_default()).into_response();
            let out = response.headers_mut();
            out.remove(header::CONTENT_TYPE);
            if let Some(v) = reply
                .content_type
                .and_then(|t| HeaderValue::from_str(&t).ok())
            {
                out.insert(header::CONTENT_TYPE, v);
            }
            // The body can echo text of the caller. A browser must not run
            // it as a page of this server.
            out.insert(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            );
            out.insert(
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static("default-src 'none'; sandbox"),
            );
            response
        }
        Err(e) => refusal(&e),
    }
}

fn refusal(e: &WebhookError) -> Response {
    let (status, wait, text) = match e {
        WebhookError::NotFound => (StatusCode::NOT_FOUND, None, "no such webhook"),
        WebhookError::Busy(wait) => (
            StatusCode::TOO_MANY_REQUESTS,
            Some(wait.as_secs_f64().ceil().max(1.0) as u64),
            "too many calls",
        ),
        WebhookError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, Some(60), "try again later"),
        WebhookError::Failed => (
            StatusCode::BAD_GATEWAY,
            None,
            "the connector could not handle the call",
        ),
    };
    let mut response = (status, text).into_response();
    if let Some(seconds) = wait {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from(seconds));
    }
    response
}
