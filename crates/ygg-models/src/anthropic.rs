//! A client for the Anthropic Messages API (`POST {base_url}/messages`),
//! with raw HTTP: Rust has no official SDK.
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

use crate::chat::{ChatModel, ChatRequest, Secret, UsageMeter, head};
use crate::config::{AnthropicConfig, Fallbacks, check_url};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::time::Duration;
use ygg_core::ports::Usage;
use ygg_core::{Error, Result};

/// The API version header value.
pub const ANTHROPIC_VERSION: &str = "2026-10-21";
/// The beta header value that turns on the server-side refusal fallback.
pub const FALLBACK_BETA: &str = "server-side-fallback-2026-07-01";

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
        check_url("base_url", &config.base_url)?;
        if config.model.trim().is_empty() {
            return Err(Error::invalid("anthropic: model is empty"));
        }
        if config.max_tokens == 0 {
            return Err(Error::invalid("anthropic: max_tokens must be above 0"));
        }
        let http = ygg_http::client(Duration::from_secs(config.timeout_secs.max(1)));
        Ok(Self {
            config,
            key,
            http,
            meter: UsageMeter::default(),
        })
    }

    /// The JSON body of a request.
    pub fn body(&self, request: &ChatRequest) -> Value {
        let messages: Vec<Value> = request
            .messages
            .iter()
            .map(|m| json!({ "role": m.role.as_str(), "content": m.content }))
            .collect();
        let mut output_config = json!({
            "format": { "type": "json_schema", "schema": request.schema }
        });
        if let Some(effort) = self.config.effort {
            output_config["effort"] = json!(effort.as_str());
        }
        let mut body = json!({
            "model": self.config.model,
            "max_tokens": self.config.max_tokens,
            "system": request.system,
            "messages": messages,
            "output_config": output_config,
        });
        if self.config.fallbacks() == Fallbacks::Default {
            body["fallbacks"] = json!("default");
        }
        body
    }
}

#[async_trait]
impl ChatModel for AnthropicChat {
    fn id(&self) -> String {
        format!("anthropic/{}", self.config.model)
    }

    async fn chat(&self, request: &ChatRequest) -> Result<String> {
        let url = format!("{}/messages", self.config.base_url.trim_end_matches('/'));
        let body = self.body(request);
        let fallback = self.config.fallbacks() == Fallbacks::Default;
        let what = self.id();
        let answer: Value = ygg_http::send_json(&what, || {
            let b = self
                .http
                .post(&url)
                .header("x-api-key", self.key.expose())
                .header("anthropic-version", ANTHROPIC_VERSION)
                .json(&body);
            if fallback {
                b.header("anthropic-beta", FALLBACK_BETA)
            } else {
                b
            }
        })
        .await?;
        let usage = &answer["usage"];
        self.meter.record(
            usage["input_tokens"].as_u64().unwrap_or(0),
            usage["output_tokens"].as_u64().unwrap_or(0),
        );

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
            _ => {}
        }
        // Read by field: use the text blocks, skip every other block type.
        let text = answer["content"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|b| b["type"] == "text")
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
