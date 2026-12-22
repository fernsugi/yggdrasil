//! An embedding model over an OpenAI-compatible embeddings endpoint.

use crate::openai::OpenAiEmbeddings;
use async_trait::async_trait;
use ygg_core::Result;
use ygg_core::ports::{Embedder, Usage};

/// An [`Embedder`] over `POST {base_url}/embeddings`. It sends texts in
/// batches and checks every vector against the configured `dim`.
///
/// The thresholds come from the config. They depend on the model; see
/// [`crate::config::OpenAiEmbedConfig`].
#[derive(Debug)]
pub struct ApiEmbedder {
    client: OpenAiEmbeddings,
}

impl ApiEmbedder {
    /// Use this client.
    pub fn new(client: OpenAiEmbeddings) -> Self {
        Self { client }
    }
}

#[async_trait]
impl Embedder for ApiEmbedder {
    fn id(&self) -> String {
        format!("openai-compatible/{}", self.client.config().model)
    }
    fn dim(&self) -> usize {
        self.client.config().dim
    }
    fn duplicate_threshold(&self) -> f32 {
        self.client.config().duplicate_threshold
    }
    fn relevance_floor(&self) -> f32 {
        self.client.config().relevance_floor
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.client.embed(texts).await
    }
    fn usage(&self) -> Usage {
        self.client.usage()
    }
}
