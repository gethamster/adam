//! OpenAI-compatible gateway models (Vercel AI Gateway, OpenRouter, LiteLLM, Ollama, ...).

use std::collections::BTreeMap;

use adam_definitions::BoxFuture;

use crate::error::ModelResult;
use crate::http::USER_AGENT;
use crate::model::{LanguageModel, ModelStream};
use crate::providers::openai_chat::OpenAiChatModel;
use crate::types::ModelRequest;

/// Default AI Gateway base URL (`internal/gateway.ts`).
pub const AI_GATEWAY_BASE_URL: &str = "https://ai-gateway.vercel.sh";
/// OpenAI-compatible prefix on the gateway.
pub const AI_GATEWAY_OPENAI_COMPAT_URL: &str = "https://ai-gateway.vercel.sh/v1";
/// AI Gateway model catalog endpoint.
pub const AI_GATEWAY_MODELS_CATALOG_URL: &str = "https://ai-gateway.vercel.sh/v1/models/catalog";
/// AI Gateway model listing endpoint.
pub const AI_GATEWAY_MODELS_URL: &str = "https://ai-gateway.vercel.sh/v1/models";

/// A model reached through an OpenAI-compatible gateway by bare `provider/model` id.
#[derive(Clone, Debug)]
pub struct GatewayModel {
    inner: OpenAiChatModel,
}

impl GatewayModel {
    /// `base_url` is the OpenAI-compatible root (`.../v1`).
    pub fn new(
        model_id: impl Into<String>,
        api_key: impl Into<String>,
        base_url: impl Into<String>,
    ) -> Self {
        let inner = OpenAiChatModel::new(model_id, api_key)
            .with_base_url(base_url)
            .with_provider("gateway", "gateway")
            .with_header("user-agent", USER_AGENT);
        Self { inner }
    }
    pub fn vercel(model_id: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self::new(model_id, api_key, AI_GATEWAY_OPENAI_COMPAT_URL)
    }
    pub fn with_headers(mut self, headers: BTreeMap<String, String>) -> Self {
        for (name, value) in headers {
            self.inner = self.inner.with_header(name, value);
        }
        self
    }
    pub fn base_url(&self) -> &str {
        self.inner.base_url()
    }
}

impl LanguageModel for GatewayModel {
    fn provider(&self) -> &str {
        "gateway"
    }
    fn model_id(&self) -> &str {
        self.inner.model_id()
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        self.inner.stream(request)
    }
}
