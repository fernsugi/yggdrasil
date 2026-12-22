//! A client for OpenAI-compatible APIs: chat completions and embeddings.
//! It works with vLLM, the llama.cpp server, Ollama and hosted APIs that
//! speak the same protocol.

use crate::chat::{ChatModel, ChatRequest, Secret, UsageMeter, head};
use crate::config::{JsonMode, OpenAiChatConfig, OpenAiEmbedConfig, check_url};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::time::Duration;
use ygg_core::ports::Usage;
use ygg_core::{Error, Result};

/// A chat client for `POST {base_url}/chat/completions`.
#[derive(Debug)]
pub struct OpenAiChat {
    config: OpenAiChatConfig,
    key: Option<Secret>,
    http: reqwest::Client,
    meter: UsageMeter,
}

impl OpenAiChat {
    /// Make a client. `key` is sent as a bearer token when set.
    pub fn new(config: OpenAiChatConfig, key: Option<Secret>) -> Result<Self> {
        check_url("base_url", &config.base_url)?;
        if config.model.trim().is_empty() {
            return Err(Error::invalid("openai-compatible: model is empty"));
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
        let mut system = request.system.clone();
        if self.config.json_mode != JsonMode::JsonSchema {
            // Without a schema mode the server cannot enforce the shape,
            // so the prompt carries it.
            system.push_str(&format!(
                "\n\nAnswer with one JSON value only, no other text. It must match this JSON schema:\n{}",
                request.schema
            ));
        }
        let mut messages = vec![json!({ "role": "system", "content": system })];
        for m in &request.messages {
            messages.push(json!({ "role": m.role.as_str(), "content": m.content }));
        }
        let mut body = json!({ "model": self.config.model, "messages": messages });
        match self.config.json_mode {
            JsonMode::JsonSchema => {
                body["response_format"] = json!({
                    "type": "json_schema",
                    "json_schema": {
                        "name": request.schema_name,
                        "schema": request.schema,
                        "strict": true,
                    }
                });
            }
            JsonMode::JsonObject => body["response_format"] = json!({ "type": "json_object" }),
            JsonMode::None => {}
        }
        if let Some(n) = self.config.max_tokens {
            body["max_tokens"] = json!(n);
        }
        body
    }
}

/// Read the token counts of an OpenAI-style `usage` object.
fn usage_of(answer: &Value) -> (u64, u64) {
    let u = &answer["usage"];
    (
        u["prompt_tokens"].as_u64().unwrap_or(0),
        u["completion_tokens"].as_u64().unwrap_or(0),
    )
}

#[async_trait]
impl ChatModel for OpenAiChat {
    fn id(&self) -> String {
        format!("openai-compatible/{}", self.config.model)
    }

    async fn chat(&self, request: &ChatRequest) -> Result<String> {
        let url = format!(
            "{}/chat/completions",
            self.config.base_url.trim_end_matches('/')
        );
        let body = self.body(request);
        let what = self.id();
        let answer: Value = ygg_http::send_json(&what, || {
            let b = self.http.post(&url).json(&body);
            match &self.key {
                Some(k) => b.bearer_auth(k.expose()),
                None => b,
            }
        })
        .await?;
        let (input, output) = usage_of(&answer);
        self.meter.record(input, output);

        let choice = &answer["choices"][0];
        let message = &choice["message"];
        if let Some(refusal) = message["refusal"].as_str().filter(|r| !r.is_empty()) {
            return Err(Error::invalid(format!(
                "{what}: the model declined to answer: {}",
                head(refusal, 300)
            )));
        }
        match choice["finish_reason"].as_str() {
            Some("length") => {
                return Err(Error::invalid(format!(
                    "{what}: the output was cut off at the token limit"
                )));
            }
            Some("content_filter") => {
                return Err(Error::invalid(format!(
                    "{what}: the model declined to answer (content filter)"
                )));
            }
            _ => {}
        }
        match message["content"].as_str() {
            Some(text) => Ok(text.to_string()),
            None => Err(Error::external(format!(
                "{what}: the answer has no message text: {}",
                head(&answer.to_string(), 300)
            ))),
        }
    }

    fn usage(&self) -> Usage {
        self.meter.get()
    }
}

/// An embeddings client for `POST {base_url}/embeddings`.
#[derive(Debug)]
pub struct OpenAiEmbeddings {
    config: OpenAiEmbedConfig,
    key: Option<Secret>,
    http: reqwest::Client,
    meter: UsageMeter,
}

impl OpenAiEmbeddings {
    /// Make a client. `key` is sent as a bearer token when set.
    pub fn new(config: OpenAiEmbedConfig, key: Option<Secret>) -> Result<Self> {
        config.check()?;
        let http = ygg_http::client(Duration::from_secs(config.timeout_secs.max(1)));
        Ok(Self {
            config,
            key,
            http,
            meter: UsageMeter::default(),
        })
    }

    /// The configuration.
    pub fn config(&self) -> &OpenAiEmbedConfig {
        &self.config
    }

    /// Embed one batch with one call.
    async fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let url = format!("{}/embeddings", self.config.base_url.trim_end_matches('/'));
        let mut body = json!({ "model": self.config.model, "input": texts });
        if self.config.send_dimensions {
            body["dimensions"] = json!(self.config.dim);
        }
        let what = format!("openai-compatible/{}", self.config.model);
        let answer: Value = ygg_http::send_json(&what, || {
            let b = self.http.post(&url).json(&body);
            match &self.key {
                Some(k) => b.bearer_auth(k.expose()),
                None => b,
            }
        })
        .await?;
        let (input, _) = usage_of(&answer);
        self.meter.record(input, 0);

        let data = answer["data"]
            .as_array()
            .ok_or_else(|| Error::external(format!("{what}: the answer has no data list")))?;
        if data.len() != texts.len() {
            return Err(Error::external(format!(
                "{what}: asked for {} vectors, got {}",
                texts.len(),
                data.len()
            )));
        }
        let mut out: Vec<Option<Vec<f32>>> = vec![None; texts.len()];
        for (pos, item) in data.iter().enumerate() {
            // Servers give `index`; without it, the list order counts.
            let i = item["index"].as_u64().map(|i| i as usize).unwrap_or(pos);
            let vector: Vec<f32> = item["embedding"]
                .as_array()
                .ok_or_else(|| Error::external(format!("{what}: item {i} has no embedding")))?
                .iter()
                .map(|x| x.as_f64().map(|x| x as f32))
                .collect::<Option<Vec<f32>>>()
                .ok_or_else(|| {
                    Error::external(format!(
                        "{what}: item {i} holds a value that is not a number"
                    ))
                })?;
            if vector.len() != self.config.dim {
                return Err(Error::invalid(format!(
                    "{what}: the vector length is {}, the configured dim is {}",
                    vector.len(),
                    self.config.dim
                )));
            }
            if vector.iter().any(|x| !x.is_finite()) {
                return Err(Error::external(format!("{what}: item {i} is not finite")));
            }
            match out.get_mut(i) {
                Some(slot @ None) => *slot = Some(vector),
                _ => {
                    return Err(Error::external(format!(
                        "{what}: index {i} is out of range or repeated"
                    )));
                }
            }
        }
        out.into_iter()
            .map(|v| v.ok_or_else(|| Error::external(format!("{what}: a vector is missing"))))
            .collect()
    }

    /// Embed texts, in batches of the configured size.
    pub async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let mut all = Vec::with_capacity(texts.len());
        for batch in texts.chunks(self.config.batch_size.max(1)) {
            all.extend(self.embed_batch(batch).await?);
        }
        Ok(all)
    }

    /// Token use so far.
    pub fn usage(&self) -> Usage {
        self.meter.get()
    }
}
