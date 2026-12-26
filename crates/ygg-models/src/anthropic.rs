//! A client for the Anthropic Messages API (`POST {base_url}/messages`),
//! with raw HTTP, so it shares the HTTP and TLS code of the other clients.
//!
//! What the client sends, on purpose:
//!
//! * No `temperature`, `top_p` or `top_k`: the API version it uses refuses them.
//! * No `thinking` field: current models think adaptively by default. Depth
//!   is set with `output_config.effort`, only when configured.
//! * No assistant prefill and no forced `tool_choice`. JSON comes from
//!   `output_config.format` with a JSON schema.
//! * The server-side refusal fallback (`fallbacks: "default"` with its beta
//!   header) for the models that support it, unless it is turned off.
//! * One `cache_control` mark at the end of the part that many requests have
//!   in common. The API keeps that part for 5 minutes, and a second request
//!   pays much less for it. A part that is too short is not kept, and costs
//!   nothing extra.

use crate::chat::{ChatModel, ChatRequest, Secret, UsageMeter, head, http_client, post_json};
use crate::config::{AnthropicConfig, Fallbacks};
use async_trait::async_trait;
use serde_json::{Value, json};
use ygg_core::ports::Usage;
use ygg_core::{Error, Result};

/// The API version header value.
pub const ANTHROPIC_VERSION: &str = "2026-10-21";
/// The beta header value that turns on the server-side refusal fallback.
pub const FALLBACK_BETA: &str = "server-side-fallback-2026-07-01";

/// The stop reason for output that never matched the JSON schema.
const SCHEMA_FAILED: &str = "schema_enforcement_failed";

/// A chat client for the Anthropic Messages API.
#[derive(Debug)]
pub struct AnthropicChat {
    config: AnthropicConfig,
    key: Secret,
    http: reqwest::Client,
    meter: UsageMeter,
}

impl AnthropicChat {
    /// Make a client with its API key.
    pub fn new(config: AnthropicConfig, key: Secret) -> Result<Self> {
        config.check()?;
        let http = http_client(config.timeout_secs, false)?;
        Ok(Self {
            config,
            key,
            http,
            meter: UsageMeter::default(),
        })
    }

    /// The JSON body of a request.
    pub fn body(&self, request: &ChatRequest) -> Value {
        let mut messages: Vec<Value> = request
            .messages
            .iter()
            .map(|m| json!({ "role": m.role.as_str(), "content": m.content }))
            .collect();
        let mark = json!({ "type": "ephemeral" });
        let mut system = json!({ "type": "text", "text": request.system });
        match messages.first_mut() {
            Some(first) if !request.shared.is_empty() => {
                first["content"] = json!([
                    { "type": "text", "text": request.shared, "cache_control": mark },
                    { "type": "text", "text": first["content"] },
                ]);
            }
            _ => system["cache_control"] = mark,
        }
        let mut output_config = json!({
            "format": { "type": "json_schema", "schema": request.schema }
        });
        if let Some(effort) = self.config.effort {
            output_config["effort"] = json!(effort.as_str());
        }
        let mut body = json!({
            "model": self.config.model,
            "max_tokens": self.config.max_tokens,
            "system": [system],
            "messages": messages,
            "output_config": output_config,
        });
        if self.config.fallbacks() == Fallbacks::Default {
            body["fallbacks"] = json!("default");
        }
        body
    }

    /// Send one request and count its tokens.
    async fn send(&self, what: &str, body: &Value, texts: &[&str]) -> Result<Value> {
        let url = format!("{}/messages", self.config.base_url.trim_end_matches('/'));
        let fallback = self.config.fallbacks() == Fallbacks::Default;
        let answer = post_json(what, texts, || {
            let b = self
                .http
                .post(&url)
                .header("x-api-key", self.key.expose())
                .header("anthropic-version", ANTHROPIC_VERSION)
                .json(body);
            if fallback {
                b.header("anthropic-beta", FALLBACK_BETA)
            } else {
                b
            }
        })
        .await?;
        let usage = |field: &str| answer["usage"][field].as_u64().unwrap_or(0);
        let cached = usage("cache_read_input_tokens");
        // `input_tokens` has only the tokens that are not in the cache.
        let input = usage("input_tokens") + usage("cache_creation_input_tokens") + cached;
        self.meter.record(input, usage("output_tokens"));
        self.meter.record_cached(cached);
        Ok(answer)
    }
}

#[async_trait]
impl ChatModel for AnthropicChat {
    fn id(&self) -> String {
        format!("anthropic/{}", self.config.model)
    }

    async fn chat(&self, request: &ChatRequest) -> Result<String> {
        let body = self.body(request);
        let what = self.id();
        let texts = request.texts();
        let mut answer = self.send(&what, &body, &texts).await?;
        if answer["stop_reason"] == SCHEMA_FAILED {
            // The output never matched the schema. It must not be used, not
            // even as an earlier answer. The same request can succeed.
            answer = self.send(&what, &body, &texts).await?;
        }
        match answer["stop_reason"].as_str() {
            Some("refusal") => {
                let category = answer["stop_details"]["category"]
                    .as_str()
                    .unwrap_or("not given");
                return Err(Error::invalid(format!(
                    "{what}: the model declined to answer (category: {})",
                    head(category, 60)
                )));
            }
            Some("max_tokens") => {
                return Err(Error::invalid(format!(
                    "{what}: the output was cut off at max_tokens ({})",
                    self.config.max_tokens
                )));
            }
            Some("model_context_window_exceeded") => {
                return Err(Error::invalid(format!(
                    "{what}: the output was cut off, the context window of the model is full"
                )));
            }
            Some(SCHEMA_FAILED) => {
                return Err(Error::invalid(format!(
                    "{what}: the output did not match the JSON schema, twice"
                )));
            }
            _ => {}
        }
        // Read by field: use the text blocks, skip every other block type.
        // The JSON is in the last one: text before a `fallback` block comes
        // from the model that declined.
        let text = answer["content"]
            .as_array()
            .into_iter()
            .flatten()
            .rfind(|b| b["type"] == "text")
            .and_then(|b| b["text"].as_str());
        match text {
            Some(t) => Ok(t.to_string()),
            None => Err(Error::external(format!(
                "{what}: the answer has no text block (stop_reason {})",
                answer["stop_reason"]
            ))),
        }
    }

    fn usage(&self) -> Usage {
        self.meter.get()
    }
}
