//! Construction of router and Azure provider instances.

use std::sync::Arc;

use adam_definitions::agent::{ModelApi, ModelInstance};

use super::{
    AZURE_API_KEY_ENV, DefaultModelResolver, OPENROUTER_API_KEY_ENV, OPENROUTER_BASE_URL,
    TUARA_API_KEY_ENV, TUARA_BASE_URL, compatible_tool_content,
};
use crate::error::{ModelError, ModelResult};
use crate::model::SharedModel;
use crate::model_auth::transport::ModelAuth;
use crate::providers::{
    AzureApi, AzureAuthentication, AzureLanguageModelSettings, AzureOpenAiProvider,
    AzureProviderSettings, OpenAiChatModel,
};

impl DefaultModelResolver {
    pub(super) fn resolve_router(
        &self,
        provider: &str,
        model_id: &str,
        instance: Option<&ModelInstance>,
    ) -> ModelResult<SharedModel> {
        if model_id.is_empty()
            || model_id.chars().any(char::is_whitespace)
            || model_id
                .split('/')
                .any(|part| part.is_empty() || part != part.trim())
        {
            return Err(ModelError::config(
                "A router model id must not be empty or padded.",
            ));
        }
        if instance.is_some_and(|instance| {
            !matches!(
                instance.provider.as_str(),
                "openrouter" | "openrouter.chat" | "tuara" | "tuara.chat"
            ) || instance
                .api
                .is_some_and(|api| api != ModelApi::ChatCompletions)
        }) {
            return Err(ModelError::config(
                "OpenRouter and Tuara require the ChatCompletions API.",
            ));
        }
        let (env, default_url) = match provider {
            "openrouter" => (OPENROUTER_API_KEY_ENV, OPENROUTER_BASE_URL),
            "tuara" => (TUARA_API_KEY_ENV, TUARA_BASE_URL),
            _ => unreachable!("only built-in routers reach this branch"),
        };
        let selected_env = instance
            .and_then(|instance| instance.api_key_env.as_deref())
            .unwrap_or(env);
        let auth = match instance.and_then(|instance| instance.api_key_env.as_deref()) {
            Some(env) => self.named_key(env),
            None => self.direct_auth(env),
        }
        .ok_or_else(|| self.missing_key(provider, selected_env))?;
        let base_url = instance
            .and_then(|instance| instance.base_url.as_deref())
            .unwrap_or(default_url);
        let compatible_content = instance
            .map(compatible_tool_content)
            .transpose()?
            .unwrap_or(false);
        Ok(Arc::new(
            OpenAiChatModel::new(model_id, auth)
                .with_base_url(base_url)
                .with_provider(format!("{provider}.chat"), provider)
                .with_compatible_tool_content(compatible_content),
        ))
    }

    /// Resolves Azure OpenAI without sending deployment/settings fields to OpenAI adapters.
    pub(super) fn resolve_azure(&self, instance: &ModelInstance) -> ModelResult<SharedModel> {
        let api = match (instance.provider.as_str(), instance.api) {
            ("azure", None | Some(ModelApi::Responses))
            | ("azure.responses", None | Some(ModelApi::Responses)) => AzureApi::Responses,
            ("azure", Some(ModelApi::ChatCompletions))
            | ("azure.chat", None | Some(ModelApi::ChatCompletions)) => AzureApi::Chat,
            ("azure", Some(ModelApi::Completions))
            | ("azure.completion", None | Some(ModelApi::Completions)) => AzureApi::Completion,
            _ => {
                return Err(ModelError::config(
                    "Unsupported Azure OpenAI provider/API pair.",
                ));
            }
        };
        let config = instance
            .provider_options
            .as_ref()
            .and_then(|options| options.get("azure"));
        let mut settings: AzureProviderSettings = serde_json::from_value(
            config
                .cloned()
                .map(serde_json::Value::Object)
                .unwrap_or_else(|| serde_json::json!({})),
        )
        .map_err(|_| ModelError::config("Invalid Azure provider settings."))?;
        settings.base_url = instance.base_url.clone().or(settings.base_url);
        settings.resource_name = settings
            .resource_name
            .or_else(|| self.credentials.var("AZURE_RESOURCE_NAME"));
        let string = |name: &str| -> ModelResult<Option<String>> {
            match config
                .and_then(|options| options.get(name))
                .filter(|value| !value.is_null())
            {
                None => Ok(None),
                Some(serde_json::Value::String(value)) => Ok(Some(value.clone())),
                Some(_) => Err(ModelError::config(
                    "Invalid Azure model or authentication setting.",
                )),
            }
        };
        let deployment = string("deploymentId")?.unwrap_or_else(|| instance.model_id.clone());
        let model_id = string("modelId")?.unwrap_or_else(|| instance.model_id.clone());
        let auth = if let Some(env) = string("tokenEnv")? {
            if instance.api_key_env.is_some() {
                return Err(ModelError::config(
                    "Choose one Azure authentication method.",
                ));
            }
            AzureAuthentication::EntraToken(
                self.credentials
                    .var(&env)
                    .map(ModelAuth::ApiKey)
                    .ok_or_else(|| self.missing_key("Azure", &env))?,
            )
        } else {
            let env = instance.api_key_env.as_deref().unwrap_or(AZURE_API_KEY_ENV);
            AzureAuthentication::ApiKey(
                self.direct_auth(env)
                    .or_else(|| self.named_key(instance.api_key_env.as_deref()?))
                    .ok_or_else(|| self.missing_key("Azure", env))?,
            )
        };
        let model = AzureOpenAiProvider::new(settings, auth)?.create(
            &deployment,
            Some(AzureLanguageModelSettings {
                model_id: Some(model_id),
            }),
            api,
        )?;
        Ok(Arc::new(model))
    }
}
