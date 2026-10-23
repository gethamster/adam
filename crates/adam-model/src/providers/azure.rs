//! Azure-owned language-model identity and transport, sharing native OpenAI projections.
use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::JsonObject;
use futures::StreamExt;
use serde::{Deserialize, Serialize};

use crate::model::{LanguageModel, ModelStream};
use crate::model_auth::transport::ModelAuth;
use crate::{GenerateResult, ModelRequest, ModelResult, ModelStreamPart, ModelUsage};

use super::{azure_projection as projection, azure_transport::AzureTransport};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AzureLanguageModelSettings {
    /// Reported/capability identity. Omitted/null uses deployment; empty is explicit.
    pub model_id: Option<String>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AzureProviderSettings {
    pub resource_name: Option<String>,
    #[serde(rename = "baseURL", alias = "baseUrl")]
    pub base_url: Option<String>,
    pub api_version: Option<String>,
    #[serde(default)]
    pub use_deployment_based_urls: bool,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}
impl std::fmt::Debug for AzureProviderSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureProviderSettings")
            .field("custom_endpoint", &self.base_url.is_some())
            .field("deployment_urls", &self.use_deployment_based_urls)
            .field("headers", &self.headers.len())
            .finish_non_exhaustive()
    }
}

/// Authentication methods are exclusive; a Source is resolved for each request.
#[derive(Clone, Debug)]
pub enum AzureAuthentication {
    ApiKey(ModelAuth),
    EntraToken(ModelAuth),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AzureApi {
    Responses,
    Chat,
    Completion,
}
impl AzureApi {
    pub(super) fn path(self) -> &'static str {
        match self {
            Self::Responses => "/responses",
            Self::Chat => "/chat/completions",
            Self::Completion => "/completions",
        }
    }
    pub(super) fn provider(self) -> &'static str {
        match self {
            Self::Responses => "azure.responses",
            Self::Chat => "azure.chat",
            Self::Completion => "azure.completion",
        }
    }
}

#[derive(Clone, Debug)]
pub struct AzureOpenAiProvider {
    transport: Arc<AzureTransport>,
}
impl AzureOpenAiProvider {
    pub fn new(settings: AzureProviderSettings, auth: AzureAuthentication) -> ModelResult<Self> {
        Ok(Self {
            transport: Arc::new(AzureTransport::new(settings, auth)?),
        })
    }
    pub fn model(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<AzureOpenAiModel> {
        self.responses(deployment, settings)
    }
    pub fn language_model(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<AzureOpenAiModel> {
        self.responses(deployment, settings)
    }
    pub fn responses(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<AzureOpenAiModel> {
        self.create(deployment, settings, AzureApi::Responses)
    }
    pub fn chat(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<AzureOpenAiModel> {
        self.create(deployment, settings, AzureApi::Chat)
    }
    pub fn completion(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<AzureOpenAiModel> {
        self.create(deployment, settings, AzureApi::Completion)
    }
    pub fn create(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
        api: AzureApi,
    ) -> ModelResult<AzureOpenAiModel> {
        if deployment.is_empty() {
            return Err(crate::ModelError::config(
                "Azure deployment ID must not be empty.",
            ));
        }
        Ok(AzureOpenAiModel {
            transport: self.transport.clone(),
            deployment_id: deployment.into(),
            model_id: settings
                .and_then(|s| s.model_id)
                .unwrap_or_else(|| deployment.into()),
            api,
        })
    }
}

#[derive(Clone, Debug)]
pub struct AzureOpenAiModel {
    transport: Arc<AzureTransport>,
    deployment_id: String,
    model_id: String,
    api: AzureApi,
}
impl AzureOpenAiModel {
    fn prepare(
        &self,
        request: &ModelRequest,
    ) -> ModelResult<(ModelRequest, JsonObject, Vec<String>)> {
        let projected = projection::request(request, self.api)?;
        let (mut body, mut warnings) = match self.api {
            AzureApi::Responses => super::openai_responses::OpenAiResponsesModel::new(
                &self.model_id,
                self.transport.auth(),
            )
            .with_file_policy(super::openai_responses_files::FilePolicy::Azure)
            .prepare_body(&projected)?,
            AzureApi::Chat => {
                super::openai_chat::OpenAiChatModel::new(&self.model_id, self.transport.auth())
                    .prepare_body(&projected)?
            }
            AzureApi::Completion => super::azure_completion::prepare(&projected)?,
        };
        projection::finish_body(
            &mut body,
            &projected,
            self.api,
            &self.model_id,
            &mut warnings,
        )?;
        body.insert("model".into(), serde_json::json!(self.deployment_id));
        if self.api == AzureApi::Responses
            && self.transport.explicit_message_item_type()
            && let Some(serde_json::Value::Array(input)) = body.get_mut("input")
        {
            for item in input {
                if let Some(item) = item.as_object_mut()
                    && item.contains_key("role")
                    && !item.contains_key("type")
                {
                    item.insert("type".into(), serde_json::json!("message"));
                }
            }
        }
        Ok((projected, body, warnings))
    }
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        self.prepare(request).map(|(_, body, _)| body)
    }
    pub fn generate_nonstream(
        &self,
        request: ModelRequest,
    ) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        Box::pin(async move {
            let (projected, mut body, warnings) = self.prepare(&request)?;
            body.insert("stream".into(), serde_json::json!(false));
            body.remove("stream_options");
            let response = self
                .transport
                .send(
                    self.api,
                    &self.deployment_id,
                    &request,
                    &body,
                    "application/json",
                )
                .await?;
            let result = match self.api {
                AzureApi::Responses => {
                    super::responses_completion::collect_response(response, &projected, warnings)
                        .await
                        .map(projection::response)
                }
                AzureApi::Chat => {
                    super::chat_completion::collect_response(
                        self.provider(),
                        response,
                        request.abort.as_ref(),
                        warnings,
                    )
                    .await
                }
                AzureApi::Completion => {
                    super::azure_completion::collect_response(response, &request, warnings).await
                }
            };
            result.map_err(|error| projection::error(self.provider(), error))
        })
    }
}
impl LanguageModel for AzureOpenAiModel {
    fn provider(&self) -> &str {
        self.api.provider()
    }
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        crate::model::verified_terminal_usage(part)
    }
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        if projection::options(&request, self.api)
            .ok()
            .and_then(|o| o.get("stream").cloned())
            == Some(serde_json::json!(false))
        {
            return self.generate_nonstream(request);
        }
        Box::pin(async move { crate::model::collect_stream(self.stream(request).await?).await })
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            let (projected, mut body, warnings) = self.prepare(&request)?;
            body.insert("stream".into(), serde_json::json!(true));
            if self.api == AzureApi::Completion {
                body.insert(
                    "stream_options".into(),
                    serde_json::json!({"include_usage":true}),
                );
            }
            let response = self
                .transport
                .send(
                    self.api,
                    &self.deployment_id,
                    &request,
                    &body,
                    "text/event-stream",
                )
                .await?;
            let events =
                crate::sse::sse_events(crate::http::body_stream(self.provider(), response));
            let parts = match self.api {
                AzureApi::Responses => super::openai_responses::parse_responses_stream_with_tools(
                    events,
                    request.abort.clone(),
                    projected.tools,
                ),
                AzureApi::Chat => super::openai_chat_stream::parse_native_chat_stream(
                    self.provider(),
                    events,
                    request.abort.clone(),
                ),
                AzureApi::Completion => {
                    super::azure_completion::parse_stream(events, request.abort.clone())
                }
            };
            let api = self.api;
            let parts: ModelStream = Box::pin(parts.map(move |part| {
                part.map(|part| {
                    if api == AzureApi::Responses {
                        projection::part(part)
                    } else {
                        projection::sanitize_part(part)
                    }
                })
                .map_err(|error| projection::error(api.provider(), error))
            }));
            // Cancellation must win while a shared parser is awaiting a stalled body.
            let abort = request.abort.clone();
            let parts: ModelStream = Box::pin(futures::stream::unfold(Some(parts), move |state| {
                let abort = abort.clone();
                async move {
                    let mut parts = state?;
                    match &abort {
                        Some(token) => tokio::select! { biased;
                            _ = token.cancelled() => Some((Err(crate::ModelError::Aborted), None)),
                            next = parts.next() => next.map(|part| (part, Some(parts))),
                        },
                        None => parts.next().await.map(|part| (part, Some(parts))),
                    }
                }
            }));
            Ok(super::convert::stream_warnings(parts, warnings))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn public_runtime_factories_keep_underlying_identity_and_default_response_aliases() {
        let provider = AzureOpenAiProvider::new(
            AzureProviderSettings {
                resource_name: Some("resource".into()),
                ..Default::default()
            },
            AzureAuthentication::ApiKey("test-key".into()),
        )
        .unwrap();
        for model in [
            provider.model("deployment", None),
            provider.language_model("deployment", None),
            provider.responses("deployment", None),
        ] {
            let model = model.unwrap();
            assert_eq!(model.provider(), "azure.responses");
            assert_eq!(model.model_id(), "deployment");
        }
        assert_eq!(
            provider
                .chat(
                    "deployment",
                    Some(AzureLanguageModelSettings {
                        model_id: Some(String::new())
                    })
                )
                .unwrap()
                .model_id(),
            ""
        );
        assert_eq!(
            provider
                .completion(
                    "deployment",
                    Some(AzureLanguageModelSettings {
                        model_id: Some("underlying".into())
                    })
                )
                .unwrap()
                .model_id(),
            "underlying"
        );
        for api in [AzureApi::Responses, AzureApi::Chat, AzureApi::Completion] {
            assert!(provider.create("", None, api).is_err());
        }
    }
}
