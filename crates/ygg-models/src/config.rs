//! Configuration of the model slots, made to be embedded in the deployment
//! config of `yggd`, and the builders that turn it into slot objects.
//!
//! Secrets are never in the config. A config names an environment variable
//! (`api_key_env`) and the builders read it through a lookup function, so
//! tests never touch the real environment.
//!
//! ```yaml
//! decider:
//!   kind: openai-compatible
//!   base_url: http://models.internal:8000/v1
//!   model: example-decider
//!   self_hosted: true
//! writer:
//!   kind: anthropic
//!   model: example-writer
//!   api_key_env: ANTHROPIC_API_KEY
//!   effort: high
//! embedder:
//!   kind: openai-compatible
//!   base_url: http://models.internal:8001/v1
//!   model: example-embedder
//!   dim: 1024
//! ```

use crate::anthropic::AnthropicChat;
use crate::baseline::{BaselineDecider, BaselineWriter, HashEmbedder};
use crate::chat::{ChatModel, Secret};
use crate::decider::{HttpDecider, LlmDecider};
use crate::embedder::ApiEmbedder;
use crate::openai::{OpenAiChat, OpenAiEmbeddings};
use crate::speech::OpenAiSpeech;
use crate::writer::LlmWriter;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use ygg_core::env::variable;
use ygg_core::ports::{Decider, Embedder, Transcriber, Writer};
use ygg_core::{Error, Result};

/// Reads an environment variable. Use [`process_env`] in production and a
/// map in tests.
pub type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Reads the real process environment.
pub fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// The model ids that support the server-side refusal fallback. For them
/// the Anthropic client sends `fallbacks: "default"` unless it is turned off.
pub const FALLBACK_MODELS: &[&str] = &[
    "claude-fable-5-2",
    "claude-fable-5-1",
    "claude-opus-5-5",
    "claude-opus-5",
    "claude-sonnet-5-5",
];

/// How an OpenAI-compatible server is asked for JSON. Servers differ.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JsonMode {
    /// `response_format` of type `json_schema`, strict. Best when the
    /// server supports it (vLLM, llama.cpp server, Ollama, most hosted APIs).
    #[default]
    JsonSchema,
    /// `response_format` of type `json_object`; the schema is in the prompt.
    JsonObject,
    /// No `response_format`; the schema is in the prompt.
    None,
}

/// Settings of an OpenAI-compatible chat model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenAiChatConfig {
    /// The API root with its version path, for example `http://localhost:8000/v1`.
    pub base_url: String,
    /// The model name the server knows.
    pub model: String,
    /// Name of the environment variable with the bearer key. No key when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    /// How to ask for JSON.
    #[serde(default)]
    pub json_mode: JsonMode,
    /// Most output tokens per call. The server default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    /// More fields for the body of each request, as this server knows them.
    /// An open model that thinks before it answers needs one to stop that,
    /// for example `chat_template_kwargs: { enable_thinking: false }`.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra_body: serde_json::Map<String, serde_json::Value>,
    /// Timeout of one request, in seconds.
    #[serde(default = "default_chat_timeout")]
    pub timeout_secs: u64,
    /// The operator states that this server runs inside the organization.
    /// Required for the confidential filter (see [`check_confidential`]).
    #[serde(default)]
    pub self_hosted: bool,
}

/// Depth of thinking for the Anthropic API (`output_config.effort`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Effort {
    /// Least thinking.
    Low,
    /// Medium.
    Medium,
    /// High.
    High,
    /// Higher.
    Xhigh,
    /// Most thinking.
    Max,
}

impl Effort {
    /// The value as the API spells it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
            Self::Max => "max",
        }
    }
}

/// The server-side refusal fallback of the Anthropic API.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Fallbacks {
    /// Send `fallbacks: "default"`: on a refusal the server tries a
    /// fallback model inside the same call.
    Default,
    /// Send no fallback field.
    Off,
}

/// Settings of the Anthropic Messages API client.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnthropicConfig {
    /// The API root with its version path.
    #[serde(default = "default_anthropic_url")]
    pub base_url: String,
    /// The model id, exactly as the API lists it. Required: a default in the
    /// code would get old. An empty value stands for a missing field. The
    /// builders refuse it, because they know the slot and can name it.
    #[serde(default)]
    pub model: String,
    /// Name of the environment variable with the API key.
    #[serde(default = "default_anthropic_key_env")]
    pub api_key_env: String,
    /// Depth of thinking. The model default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<Effort>,
    /// The refusal fallback. When unset: `default` for the models in
    /// [`FALLBACK_MODELS`], `off` for every other model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallbacks: Option<Fallbacks>,
    /// Most output tokens per call (thinking included).
    #[serde(default = "default_anthropic_max_tokens")]
    pub max_tokens: u32,
    /// Timeout of one request, in seconds. Thinking can take minutes.
    #[serde(default = "default_anthropic_timeout")]
    pub timeout_secs: u64,
}

impl AnthropicConfig {
    /// Check the values.
    pub fn check(&self) -> Result<()> {
        check_base_url(&self.base_url)?;
        if self.model.trim().is_empty() {
            return Err(Error::invalid(
                "the kind anthropic needs the field model: the id of a model, exactly as the \
                 API lists it. There is no default",
            ));
        }
        if self.max_tokens == 0 {
            return Err(Error::invalid("anthropic: max_tokens must be above 0"));
        }
        Ok(())
    }

    /// The fallback setting in effect.
    pub fn fallbacks(&self) -> Fallbacks {
        self.fallbacks
            .unwrap_or(if FALLBACK_MODELS.contains(&self.model.as_str()) {
                Fallbacks::Default
            } else {
                Fallbacks::Off
            })
    }
}

/// Settings of a dedicated decision model behind the HTTP decide contract
/// (see [`HttpDecider`]).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpDecideConfig {
    /// The full URL to post to, for example `http://decider.internal:9000/decide`.
    pub url: String,
    /// A name for logs and audit entries. The URL host when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Name of the environment variable with the bearer key. No key when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    /// Timeout of one request, in seconds.
    #[serde(default = "default_decide_timeout")]
    pub timeout_secs: u64,
    /// The operator states that this server runs inside the organization.
    /// Required for the confidential filter (see [`check_confidential`]).
    #[serde(default)]
    pub self_hosted: bool,
}

/// Settings of an OpenAI-compatible embeddings model.
///
/// `duplicate_threshold` and `relevance_floor` depend on the model: each
/// model spreads cosine similarities differently. The defaults (0.6 and
/// 0.35) come from a small test with a current multilingual embedding model.
/// Two cards that contradict each other are often not very similar, so a high
/// threshold hides them. Measure on your own cards and tune both.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenAiEmbedConfig {
    /// The API root with its version path, for example `http://localhost:8001/v1`.
    pub base_url: String,
    /// The model name the server knows.
    pub model: String,
    /// Name of the environment variable with the bearer key. No key when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    /// The vector length of the model. Every answer is checked against it.
    pub dim: usize,
    /// Most texts per call.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Most characters of a text that are sent; the rest is cut off. Many
    /// servers refuse a text over the token limit of the model, and then the
    /// search finds the card by words only. Set it when that limit is small: a
    /// character can be one token or more, depending on the script. No limit
    /// when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_input_chars: Option<usize>,
    /// Cosine similarity at or above which two cards are duplicate candidates.
    #[serde(default = "default_duplicate_threshold")]
    pub duplicate_threshold: f32,
    /// Cosine similarity below which a card is not an answer to a query.
    #[serde(default = "default_relevance_floor")]
    pub relevance_floor: f32,
    /// Send `dimensions: dim` with each call, for models that can shorten
    /// their vectors.
    #[serde(default)]
    pub send_dimensions: bool,
    /// Timeout of one request, in seconds.
    #[serde(default = "default_embed_timeout")]
    pub timeout_secs: u64,
    /// The server runs inside the organization. Then no proxy is used.
    #[serde(default)]
    pub self_hosted: bool,
}

impl OpenAiEmbedConfig {
    /// Check the values.
    pub fn check(&self) -> Result<()> {
        check_base_url(&self.base_url)?;
        if self.model.trim().is_empty() {
            return Err(Error::invalid("embedder: model is empty"));
        }
        if self.dim == 0 || self.batch_size == 0 || self.max_input_chars == Some(0) {
            return Err(Error::invalid(
                "embedder: dim, batch_size and max_input_chars must be above 0",
            ));
        }
        for (name, v) in [
            ("duplicate_threshold", self.duplicate_threshold),
            ("relevance_floor", self.relevance_floor),
        ] {
            if !(0.0..=1.0).contains(&v) {
                return Err(Error::invalid(format!(
                    "embedder: {name} must be between 0 and 1, got {v}"
                )));
            }
        }
        Ok(())
    }
}

/// Settings of an OpenAI-compatible speech-to-text model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenAiSpeechConfig {
    /// The API root with its version path, for example `http://localhost:8002/v1`.
    pub base_url: String,
    /// The model name the server knows.
    pub model: String,
    /// Name of the environment variable with the bearer key. No key when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    /// The language code of all recordings. The model finds it out when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    /// Words that the model should know, for example names of products.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Timeout of one request, in seconds. A long meeting takes many minutes.
    #[serde(default = "default_speech_timeout")]
    pub timeout_secs: u64,
    /// The operator states that this server runs inside the organization.
    /// Required (see [`check_transcriber`]).
    #[serde(default)]
    pub self_hosted: bool,
}

impl OpenAiSpeechConfig {
    /// Check the values.
    pub fn check(&self) -> Result<()> {
        check_base_url(&self.base_url)?;
        if self.model.trim().is_empty() {
            return Err(Error::invalid("transcriber: model is empty"));
        }
        let code = |l: &String| {
            !l.is_empty()
                && l.len() <= 16
                && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        };
        if !self.language.as_ref().is_none_or(code) {
            return Err(Error::invalid(
                "transcriber: language must be a language code of letters, digits and '-'",
            ));
        }
        Ok(())
    }
}

fn default_chat_timeout() -> u64 {
    300
}
fn default_speech_timeout() -> u64 {
    1800
}
fn default_anthropic_url() -> String {
    "https://api.anthropic.com/v1".into()
}
fn default_anthropic_key_env() -> String {
    "ANTHROPIC_API_KEY".into()
}
fn default_anthropic_max_tokens() -> u32 {
    16_000
}
fn default_anthropic_timeout() -> u64 {
    600
}
fn default_decide_timeout() -> u64 {
    120
}
fn default_batch_size() -> usize {
    64
}
fn default_duplicate_threshold() -> f32 {
    0.6
}
fn default_relevance_floor() -> f32 {
    0.35
}
fn default_embed_timeout() -> u64 {
    60
}

/// The decision model slot (also used for the confidential filter).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DeciderConfig {
    /// The word-overlap stand-in. No network.
    Baseline {},
    /// A chat model behind an OpenAI-compatible API.
    #[serde(rename = "openai-compatible")]
    OpenaiCompatible(OpenAiChatConfig),
    /// A model behind the Anthropic Messages API.
    Anthropic(AnthropicConfig),
    /// A dedicated decision model behind the HTTP decide contract.
    HttpDecide(HttpDecideConfig),
}

/// The writer model slot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum WriterConfig {
    /// The marker-word stand-in. No network.
    Baseline {},
    /// A chat model behind an OpenAI-compatible API.
    #[serde(rename = "openai-compatible")]
    OpenaiCompatible(OpenAiChatConfig),
    /// A model behind the Anthropic Messages API.
    Anthropic(AnthropicConfig),
}

/// The embedding model slot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum EmbedderConfig {
    /// The word-hashing stand-in. No network.
    Baseline {},
    /// An embeddings model behind an OpenAI-compatible API.
    #[serde(rename = "openai-compatible")]
    OpenaiCompatible(OpenAiEmbedConfig),
}

/// The speech-to-text slot. There is no stand-in: without a model, recordings
/// cannot be read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum TranscriberConfig {
    /// A model behind an OpenAI-compatible transcription API.
    #[serde(rename = "openai-compatible")]
    OpenaiCompatible(OpenAiSpeechConfig),
}

/// Check that a URL is an absolute http or https URL without credentials.
/// The error does not show the URL: a wrong one can hold a password.
pub(crate) fn check_url(field: &str, value: &str) -> Result<url::Url> {
    let u =
        url::Url::parse(value).map_err(|e| Error::invalid(format!("{field} is not a URL: {e}")))?;
    if !matches!(u.scheme(), "http" | "https") || u.host_str().is_none() {
        return Err(Error::invalid(format!(
            "{field} must be an http or https URL with a host"
        )));
    }
    if !u.username().is_empty() || u.password().is_some() {
        return Err(Error::invalid(format!(
            "{field} must not hold a user name or password; name the environment variable \
             with the key in api_key_env"
        )));
    }
    Ok(u)
}

/// Check a `base_url`. The clients add a path to it, so it must end with one.
pub(crate) fn check_base_url(value: &str) -> Result<()> {
    let u = check_url("base_url", value)?;
    if u.query().is_some() || u.fragment().is_some() {
        return Err(Error::invalid(
            "base_url must end with its path, without a query (?) or a fragment (#)",
        ));
    }
    Ok(())
}

/// Read a key from the environment. The error names the variable, never a value.
fn read_key(name: &str, env: EnvLookup<'_>) -> Result<Secret> {
    // A key that someone wrote here by mistake must not reach the logs.
    let plain = !name.starts_with(|c: char| c.is_ascii_digit())
        && !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !plain {
        return Err(Error::invalid(
            "api_key_env must be the name of an environment variable (letters, digits and _), \
             never the key itself",
        ));
    }
    let value = env(name).unwrap_or_default();
    let value = value.trim();
    if value.is_empty() {
        return Err(Error::invalid(format!(
            "{} is not set or empty; it must hold the API key",
            variable("api_key_env", name)
        )));
    }
    if reqwest::header::HeaderValue::from_str(value).is_err() {
        return Err(Error::invalid(format!(
            "the environment variable {name} holds characters that an API key cannot have \
             (for example a line break)"
        )));
    }
    Ok(Secret::new(value))
}

fn read_optional_key(name: Option<&str>, env: EnvLookup<'_>) -> Result<Option<Secret>> {
    name.map(|n| read_key(n, env)).transpose()
}

fn openai_chat(c: &OpenAiChatConfig, env: EnvLookup<'_>) -> Result<Arc<dyn ChatModel>> {
    let key = read_optional_key(c.api_key_env.as_deref(), env)?;
    Ok(Arc::new(OpenAiChat::new(c.clone(), key)?))
}

fn anthropic_chat(c: &AnthropicConfig, env: EnvLookup<'_>) -> Result<Arc<dyn ChatModel>> {
    c.check()?;
    let key = read_key(&c.api_key_env, env)?;
    Ok(Arc::new(AnthropicChat::new(c.clone(), key)?))
}

/// Build the decision model of a config.
pub fn build_decider(config: &DeciderConfig, env: EnvLookup<'_>) -> Result<Arc<dyn Decider>> {
    Ok(match config {
        DeciderConfig::Baseline {} => Arc::new(BaselineDecider),
        DeciderConfig::OpenaiCompatible(c) => Arc::new(LlmDecider::new(openai_chat(c, env)?)),
        DeciderConfig::Anthropic(c) => Arc::new(LlmDecider::new(anthropic_chat(c, env)?)),
        DeciderConfig::HttpDecide(c) => {
            let key = read_optional_key(c.api_key_env.as_deref(), env)?;
            Arc::new(HttpDecider::new(c.clone(), key)?)
        }
    })
}

/// Build the writer model of a config.
pub fn build_writer(config: &WriterConfig, env: EnvLookup<'_>) -> Result<Arc<dyn Writer>> {
    Ok(match config {
        WriterConfig::Baseline {} => Arc::new(BaselineWriter),
        WriterConfig::OpenaiCompatible(c) => Arc::new(LlmWriter::new(openai_chat(c, env)?)),
        WriterConfig::Anthropic(c) => Arc::new(LlmWriter::new(anthropic_chat(c, env)?)),
    })
}

/// Build the embedding model of a config.
pub fn build_embedder(config: &EmbedderConfig, env: EnvLookup<'_>) -> Result<Arc<dyn Embedder>> {
    Ok(match config {
        EmbedderConfig::Baseline {} => Arc::new(HashEmbedder),
        EmbedderConfig::OpenaiCompatible(c) => {
            let key = read_optional_key(c.api_key_env.as_deref(), env)?;
            Arc::new(ApiEmbedder::new(OpenAiEmbeddings::new(c.clone(), key)?))
        }
    })
}

/// Build the speech-to-text model of a config.
pub fn build_transcriber(
    config: &TranscriberConfig,
    env: EnvLookup<'_>,
) -> Result<Arc<dyn Transcriber>> {
    check_transcriber(config)?;
    Ok(match config {
        TranscriberConfig::OpenaiCompatible(c) => {
            let key = read_optional_key(c.api_key_env.as_deref(), env)?;
            Arc::new(OpenAiSpeech::new(c.clone(), key)?)
        }
    })
}

/// Hosts of well-known hosted model APIs. A host matches when it is one of
/// these or a subdomain of one.
pub const HOSTED_API_HOSTS: &[&str] = &[
    "openai.com",
    "anthropic.com",
    "claude.ai",
    "googleapis.com",
    "openai.azure.com",
    "cognitiveservices.azure.com",
    "services.ai.azure.com",
    "inference.ai.azure.com",
    "mistral.ai",
    "cohere.com",
    "cohere.ai",
    "groq.com",
    "together.xyz",
    "together.ai",
    "deepseek.com",
    "openrouter.ai",
    "fireworks.ai",
    "x.ai",
    "perplexity.ai",
    "huggingface.co",
    "ollama.com",
    "cerebras.ai",
    "deepinfra.com",
    "api.nvidia.com",
];

/// True for the model API hosts of a cloud provider that also rents out
/// plain machines under the same domain (`bedrock-runtime.<region>...`).
fn is_bedrock(host: &str) -> bool {
    host.starts_with("bedrock")
        && [".amazonaws.com", ".amazonaws.com.cn", ".api.aws"]
            .iter()
            .any(|d| host.ends_with(d))
}

/// True when a host belongs to a well-known hosted model API.
fn is_hosted_api(host: &str) -> bool {
    is_bedrock(host)
        || HOSTED_API_HOSTS
            .iter()
            .any(|h| host == *h || host.ends_with(&format!(".{h}")))
}

/// Check the config of the confidential filter. Design rule: raw text never
/// leaves the organization before this filter runs, so its model must be
/// self-hosted.
///
/// * `baseline` is allowed (it runs in the process).
/// * `anthropic` is refused (a hosted API).
/// * `openai-compatible` and `http-decide` need `self_hosted: true`, and
///   their URL must not be a well-known hosted API ([`HOSTED_API_HOSTS`]).
///
/// The list of hosts catches mistakes. It cannot know every hosted API: the
/// operator answers for `self_hosted: true`. The clients follow no redirects,
/// so the text goes to the host of the URL and nowhere else.
pub fn check_confidential(config: &DeciderConfig) -> Result<()> {
    let (kind, url, self_hosted) = match config {
        DeciderConfig::Baseline {} => return Ok(()),
        DeciderConfig::Anthropic(_) => {
            return Err(Error::invalid(
                "the confidential filter must be self-hosted: the kind anthropic is a hosted API. \
                 Use baseline, or a self-hosted openai-compatible or http-decide model",
            ));
        }
        DeciderConfig::OpenaiCompatible(c) => {
            ("openai-compatible", c.base_url.as_str(), c.self_hosted)
        }
        DeciderConfig::HttpDecide(c) => ("http-decide", c.url.as_str(), c.self_hosted),
    };
    check_self_hosted("the confidential filter", kind, url, self_hosted)
}

/// Check the config of the speech-to-text model with the same rule: it hears
/// the raw speech before the confidential filter has run.
pub fn check_transcriber(config: &TranscriberConfig) -> Result<()> {
    let TranscriberConfig::OpenaiCompatible(c) = config;
    check_self_hosted(
        "the speech-to-text model",
        "openai-compatible",
        &c.base_url,
        c.self_hosted,
    )
}

fn check_self_hosted(part: &str, kind: &str, url: &str, self_hosted: bool) -> Result<()> {
    let host = check_url(&format!("the URL of {part}"), url)?
        .host_str()
        .unwrap_or_default()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if is_hosted_api(&host) {
        return Err(Error::invalid(format!(
            "{part} must be self-hosted, but {kind} points to the hosted API host {host}"
        )));
    }
    if !self_hosted {
        return Err(Error::invalid(format!(
            "{part} must be self-hosted: set self_hosted: true on the {kind} \
             config to state that {host} runs inside the organization"
        )));
    }
    Ok(())
}
