//! A client for OpenAI-compatible APIs: chat completions and embeddings.
//! It works with vLLM, the llama.cpp server, Ollama and hosted APIs that
//! speak the same protocol.

use crate::chat::{
    ChatModel, ChatRequest, Secret, UsageMeter, http_client, post_json, server_error,
};
use crate::config::{JsonMode, OpenAiChatConfig, OpenAiEmbedConfig, check_base_url};
use async_trait::async_trait;
use serde_json::{Value, json};
use ygg_core::ports::Usage;
use ygg_core::{Error, Result};

/// The fields of a request that `extra_body` cannot set. With another value in
/// them, this client could not read the answer.
const OUR_FIELDS: [&str; 5] = [
    "model",
    "messages",
    "response_format",
    "max_tokens",
    "stream",
];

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
        check_base_url(&config.base_url)?;
        if config.model.trim().is_empty() {
            return Err(Error::invalid("openai-compatible: model is empty"));
        }
        if config.max_tokens == Some(0) {
            return Err(Error::invalid(
                "openai-compatible: max_tokens must be above 0",
            ));
        }
        if let Some(name) = OUR_FIELDS
            .iter()
            .find(|f| config.extra_body.contains_key(**f))
        {
            return Err(Error::invalid(format!(
                "openai-compatible: extra_body cannot set {name}"
            )));
        }
        let http = http_client(config.timeout_secs, config.self_hosted)?;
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
        // These servers keep the start of a prompt by themselves.
        let mut shared = request.shared.as_str();
        for m in &request.messages {
            let content = format!("{shared}{}", m.content);
            messages.push(json!({ "role": m.role.as_str(), "content": content }));
            shared = "";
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
        for (name, value) in &self.config.extra_body {
            body[name] = value.clone();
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
        let texts = request.texts();
        let answer = post_json(&what, &texts, || {
            let b = self.http.post(&url).json(&body);
            match &self.key {
                Some(k) => b.bearer_auth(k.expose()),
                None => b,
            }
        })
        .await?;
        let (input, output) = usage_of(&answer);
        self.meter.record(input, output);
        let cached = &answer["usage"]["prompt_tokens_details"]["cached_tokens"];
        self.meter.record_cached(cached.as_u64().unwrap_or(0));

        let choice = &answer["choices"][0];
        let message = &choice["message"];
        // Errors never quote model text: it can repeat what the source says.
        if message["refusal"].as_str().is_some_and(|r| !r.is_empty()) {
            return Err(Error::invalid(format!(
                "{what}: the model declined to answer"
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
            // Some gateways send an error object with HTTP 200.
            None if !answer["error"].is_null() => Err(Error::external(format!(
                "{what}: the server sent an error: {}",
                server_error(&serde_json::to_vec(&answer)?, &texts)
            ))),
            None => Err(Error::external(format!(
                "{what}: the answer has no message text (finish_reason {})",
                choice["finish_reason"]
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
        let http = http_client(config.timeout_secs, config.self_hosted)?;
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

    /// The start of a text, up to the configured number of characters.
    fn cut<'a>(&self, text: &'a str) -> &'a str {
        self.config
            .max_input_chars
            .and_then(|max| text.char_indices().nth(max))
            .map_or(text, |(end, _)| &text[..end])
    }

    /// Embed one batch with one call.
    async fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let url = format!("{}/embeddings", self.config.base_url.trim_end_matches('/'));
        let input: Vec<&str> = texts.iter().map(|t| self.cut(t)).collect();
        let mut body = json!({ "model": self.config.model, "input": input });
        if self.config.send_dimensions {
            body["dimensions"] = json!(self.config.dim);
        }
        let what = format!("openai-compatible/{}", self.config.model);
        let answer = post_json(&what, &input, || {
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
            let i = match &item["index"] {
                Value::Null => pos,
                v => v
                    .as_u64()
                    .and_then(|i| usize::try_from(i).ok())
                    .ok_or_else(|| {
                        Error::external(format!("{what}: item {pos} has a bad index"))
                    })?,
            };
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
