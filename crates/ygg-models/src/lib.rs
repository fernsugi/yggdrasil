//! Model slots: decision models, writers, embedders and speech to text.
//!
//! * [`baseline`]: offline stand-ins that read word overlap. For tests and demos.
//! * [`openai`]: a client for OpenAI-compatible APIs (vLLM, llama.cpp server,
//!   Ollama, hosted APIs): chat completions and embeddings.
//! * [`anthropic`]: a client for the Anthropic Messages API.
//! * [`writer`]: [`LlmWriter`], the writer slot over either chat client.
//! * [`decider`]: [`LlmDecider`] over a chat client and [`HttpDecider`] for
//!   dedicated decision models.
//! * [`embedder`]: [`ApiEmbedder`] over an embeddings endpoint.
//! * [`speech`]: [`OpenAiSpeech`], speech to text over a transcription endpoint.
//! * [`config`]: config types and builders for the deployment config.

pub mod anthropic;
pub mod baseline;
pub mod chat;
pub mod config;
mod cut;
pub mod decider;
pub mod embedder;
pub mod openai;
mod orders;
pub mod speech;
pub mod writer;

pub use anthropic::AnthropicChat;
pub use baseline::{BaselineDecider, BaselineWriter, HashEmbedder};
pub use chat::{ChatModel, UsageMeter};
pub use decider::{HttpDecider, LlmDecider};
pub use embedder::ApiEmbedder;
pub use openai::{OpenAiChat, OpenAiEmbeddings};
pub use speech::OpenAiSpeech;
pub use writer::LlmWriter;
