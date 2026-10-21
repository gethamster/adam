//! OpenAI-compatible gateway models (Vercel AI Gateway, OpenRouter, LiteLLM, Ollama, ...).

use std::collections::BTreeMap;

use adam_definitions::BoxFuture;
use futures::StreamExt;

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
    vercel_options: bool,
}

impl GatewayModel {
    /// `base_url` is the OpenAI-compatible root (`.../v1`).
    pub fn new(
        model_id: impl Into<String>,
        api_key: impl Into<crate::model_auth::transport::ModelAuth>,
        base_url: impl Into<String>,
    ) -> Self {
        let inner = OpenAiChatModel::new(model_id, api_key)
            .with_base_url(base_url)
            .with_provider("gateway", "gateway")
            .with_header("user-agent", USER_AGENT);
        Self {
            inner,
            vercel_options: false,
        }
    }
    pub fn vercel(
        model_id: impl Into<String>,
        api_key: impl Into<crate::model_auth::transport::ModelAuth>,
    ) -> Self {
        Self::new(model_id, api_key, AI_GATEWAY_OPENAI_COMPAT_URL).with_vercel_options()
    }
    /// Selects Vercel's documented provider-options envelope at an explicit endpoint.
    pub fn with_vercel_options(self) -> Self {
        Self {
            vercel_options: true,
            ..self
        }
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
    fn verified_terminal_usage(
        &self,
        part: &crate::types::ModelStreamPart,
    ) -> Option<crate::types::ModelUsage> {
        self.inner.verified_terminal_usage(part)
    }
    fn provider(&self) -> &str {
        "gateway"
    }
    fn model_id(&self) -> &str {
        self.inner.model_id()
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        if !self.vercel_options {
            return self.inner.stream(request);
        }
        Box::pin(async move {
            if request.is_aborted() {
                return Err(crate::ModelError::Aborted);
            }
            let (request, byok) = super::gateway_options::prepare(request)?;
            let stream = self.inner.stream(request).await.map_err(|error| {
                if byok {
                    super::gateway_options::private_error(error)
                } else {
                    error
                }
            })?;
            if byok {
                Ok(stream.map(super::gateway_options::private_part).boxed())
            } else {
                Ok(stream)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    //! Port of `internal/gateway.test.ts`. eve's `resolveProviderHeaders` cases (the eve
    //! user-agent for bare ids and gateway models, none for direct providers) are ported against
    //! the harness's `build_gateway_attribution_headers` in `adam-harness`'s tool-loop tests.

    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn only_explicit_vercel_construction_selects_its_wire_contract() {
        assert!(GatewayModel::vercel("test", "fixture").vercel_options);
        assert!(!GatewayModel::new("test", "fixture", AI_GATEWAY_OPENAI_COMPAT_URL).vercel_options);
        assert!(
            GatewayModel::new("test", "fixture", "http://127.0.0.1:1")
                .with_vercel_options()
                .vercel_options
        );
    }

    #[test]
    fn point_at_the_gateway_origin() {
        assert_eq!(
            AI_GATEWAY_MODELS_URL,
            "https://ai-gateway.vercel.sh/v1/models"
        );
        assert_eq!(
            AI_GATEWAY_MODELS_CATALOG_URL,
            "https://ai-gateway.vercel.sh/v1/models/catalog"
        );
    }

    #[tokio::test]
    async fn sends_the_eve_product_token_as_the_user_agent() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1/models", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = socket.read(&mut buffer).unwrap();
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let body = "{\"data\":[]}";
            write!(
                socket,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            String::from_utf8_lossy(&request).to_ascii_lowercase()
        });

        crate::gateway_models::fetch_gateway_models_from(&url)
            .await
            .unwrap();
        let request = server.join().unwrap();

        let user_agent = request
            .lines()
            .find_map(|line| line.strip_prefix("user-agent: "))
            .expect("a user-agent header");
        assert!(user_agent.starts_with("eve/"), "{user_agent}");
        assert!(user_agent.len() > "eve/".len());
    }
}
