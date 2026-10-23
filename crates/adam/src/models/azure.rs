//! Serializable Azure language-model factories; descriptors retain no API-key value.
use adam_definitions::agent::{ModelApi, ModelInstance, StaticModel};
pub use adam_model::providers::azure::{AzureLanguageModelSettings, AzureProviderSettings};
use adam_model::{ModelError, ModelResult};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default)]
pub struct Azure {
    settings: AzureProviderSettings,
    api_key_env: Option<String>,
    token_env: Option<String>,
}
impl Azure {
    pub fn new(settings: AzureProviderSettings) -> Self {
        Self {
            settings,
            ..Self::default()
        }
    }
    pub fn with_api_key_env(self, name: impl Into<String>) -> Self {
        Self {
            api_key_env: Some(name.into()),
            ..self
        }
    }
    pub fn with_token_env(self, name: impl Into<String>) -> Self {
        Self {
            token_env: Some(name.into()),
            ..self
        }
    }
    pub fn model(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<StaticModel> {
        self.responses(deployment, settings)
    }
    pub fn language_model(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<StaticModel> {
        self.responses(deployment, settings)
    }
    pub fn responses(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<StaticModel> {
        self.create(deployment, settings, ModelApi::Responses, "azure.responses")
    }
    pub fn chat(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<StaticModel> {
        self.create(
            deployment,
            settings,
            ModelApi::ChatCompletions,
            "azure.chat",
        )
    }
    pub fn completion(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
    ) -> ModelResult<StaticModel> {
        self.create(
            deployment,
            settings,
            ModelApi::Completions,
            "azure.completion",
        )
    }
    fn create(
        &self,
        deployment: &str,
        settings: Option<AzureLanguageModelSettings>,
        api: ModelApi,
        provider: &str,
    ) -> ModelResult<StaticModel> {
        if deployment.is_empty() {
            return Err(ModelError::config("Azure deployment ID must not be empty."));
        }
        if self.api_key_env.is_some() && self.token_env.is_some() {
            return Err(ModelError::config(
                "Choose one Azure authentication method.",
            ));
        }
        let mut config = serde_json::to_value(&self.settings)
            .map_err(|_| ModelError::config("Invalid Azure provider settings."))?
            .as_object()
            .cloned()
            .ok_or_else(|| ModelError::config("Invalid Azure provider settings."))?;
        config.remove("baseURL");
        config.insert("deploymentId".into(), serde_json::json!(deployment));
        if let Some(env) = &self.token_env {
            config.insert("tokenEnv".into(), serde_json::json!(env));
        }
        Ok(StaticModel::Instance(ModelInstance {
            provider: provider.into(),
            model_id: settings
                .and_then(|s| s.model_id)
                .unwrap_or_else(|| deployment.into()),
            base_url: self.settings.base_url.clone(),
            api_key_env: self.api_key_env.clone(),
            api: Some(api),
            provider_options: Some(BTreeMap::from([("azure".into(), config)])),
        }))
    }
}
/// Default Azure Responses factory. Endpoint/key settings resolve from the host environment.
pub fn azure(deployment: &str) -> ModelResult<StaticModel> {
    Azure::default().responses(deployment, None)
}
