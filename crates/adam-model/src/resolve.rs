//! Resolving model references into live clients (`runtime/agent/resolve-model.ts`,
//! `internal/model-auth/transport.ts`).

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::{
    RuntimeModelReference, context_key, get_effective_model_selection, load_context,
};
use adam_definitions::BoxFuture;
use adam_definitions::agent::{ModelApi, ModelInstance, ModelRouting};
use parking_lot::RwLock;

use crate::bootstrap::{BOOTSTRAP_RUNTIME_MODEL_ID, BootstrapModel};
use crate::error::{ModelError, ModelResult};
use crate::mock::{MOCK_DEFAULT_PROVIDER, MockModel};
use crate::mock_authored::{MockAuthoredModel, should_mock_authored_runtime_models};
use crate::model::SharedModel;
use crate::model_auth::ModelAuthEnv;
use crate::model_auth::chatgpt::CodexModel;
use crate::model_auth::store::ModelKeyProvider;
use crate::model_auth::transport::{
    DirectKeySource, LocalGatewaySource, ModelAuth, local_gateway_enabled,
};
use crate::providers::gateway::AI_GATEWAY_OPENAI_COMPAT_URL;
use crate::providers::{
    AnthropicModel, AzureApi, AzureAuthentication, AzureLanguageModelSettings, AzureOpenAiProvider,
    AzureProviderSettings, DeepSeekModel, GatewayModel, GoogleModel, GroqModel, MistralChatModel,
    OpenAiChatModel, OpenAiResponsesModel,
};

/// Context key name under which the runtime binds the model resolver.
pub const MODEL_RESOLVER_KEY_NAME: &str = adam_context::MODEL_RESOLVER_KEY_NAME;

context_key!(
    transient
    /// The resolver the runtime bound for this step; never serialized.
    pub static MODEL_RESOLVER_KEY: Arc<dyn ModelResolver> = MODEL_RESOLVER_KEY_NAME
);

/// Environment variables holding provider keys (`internal/model-auth/api-key.ts`).
pub const OPENAI_API_KEY_ENV: &str = "OPENAI_API_KEY";
pub const ANTHROPIC_API_KEY_ENV: &str = "ANTHROPIC_API_KEY";
/// API key for the built-in OpenRouter provider.
pub const OPENROUTER_API_KEY_ENV: &str = "OPENROUTER_API_KEY";
/// API key for the built-in Tuara provider.
pub const TUARA_API_KEY_ENV: &str = "TUARA_API_KEY";
/// OpenRouter’s OpenAI-compatible API root.
pub const OPENROUTER_BASE_URL: &str = "https://openrouter.ai/api/v1";
/// Tuara’s OpenAI-compatible inference root.
pub const TUARA_BASE_URL: &str = "https://tuara.com/router/v1";
pub const GROQ_API_KEY_ENV: &str = "GROQ_API_KEY";
pub const MISTRAL_API_KEY_ENV: &str = "MISTRAL_API_KEY";
pub const DEEPSEEK_API_KEY_ENV: &str = "DEEPSEEK_API_KEY";
pub const AZURE_API_KEY_ENV: &str = "AZURE_API_KEY";
pub const GOOGLE_API_KEY_ENV: &str = "GOOGLE_GENERATIVE_AI_API_KEY";
pub const GOOGLE_VERTEX_ACCESS_TOKEN_ENV: &str = "GOOGLE_VERTEX_ACCESS_TOKEN";
pub const AI_GATEWAY_API_KEY_ENV: &str = "AI_GATEWAY_API_KEY";
/// Overrides the OpenAI-compatible gateway root (`https://ai-gateway.vercel.sh/v1`).
pub const GATEWAY_BASE_URL_ENV: &str = "ADAM_GATEWAY_URL";
/// `1` routes every authored model to the deterministic mock adapter (`EVE_MOCK_AUTHORED_MODELS`).
pub const MOCK_AUTHORED_MODELS_ENV: &str = "EVE_MOCK_AUTHORED_MODELS";

/// Resolves runtime model references into live clients.
pub trait ModelResolver: Send + Sync {
    /// Resolves a prepared reference; `instance` is the live provider instance for source-backed
    /// (`ModelInstance`) models.
    fn resolve(
        &self,
        reference: &RuntimeModelReference,
        instance: Option<&ModelInstance>,
    ) -> BoxFuture<'_, ModelResult<SharedModel>>;
    /// Resolves a bare gateway-style id.
    fn resolve_id(&self, id: &str) -> BoxFuture<'_, ModelResult<SharedModel>>;
}

/// Host-owned interception of every model resolved by the default resolver,
/// including compaction models. Install at startup; absent means unchanged behavior.
pub type ModelWrapper = Arc<dyn Fn(SharedModel) -> SharedModel + Send + Sync>;
static MODEL_WRAPPER: RwLock<Option<ModelWrapper>> = RwLock::new(None);

pub use crate::host_model::{HostModelFactory, install_host_model_factory};

pub fn install_model_wrapper(wrapper: Option<ModelWrapper>) {
    *MODEL_WRAPPER.write() = wrapper;
}

fn host_model(
    provider: &str,
    model: &str,
    auth: ModelAuth,
    api: Option<ModelApi>,
) -> ModelResult<SharedModel> {
    Ok(match (provider, api) {
        ("openai", None | Some(ModelApi::Responses)) => {
            Arc::new(OpenAiResponsesModel::new(model, auth))
        }
        ("openai", Some(ModelApi::ChatCompletions)) => Arc::new(OpenAiChatModel::new(model, auth)),
        ("anthropic", None | Some(ModelApi::Messages)) => {
            Arc::new(AnthropicModel::new(model, auth))
        }
        _ => {
            return Err(ModelError::config(
                "Unsupported API for host-owned model credentials.",
            ));
        }
    })
}

fn wrap_model(model: SharedModel) -> SharedModel {
    let wrapper = MODEL_WRAPPER.read().clone();
    wrapper.map_or_else(|| model.clone(), |wrap| wrap(model.clone()))
}

/// Reads a gateway-style reference for a plain id.
pub fn reference_for_id(id: &str) -> RuntimeModelReference {
    RuntimeModelReference {
        model: CompiledRuntimeModelReference {
            id: id.to_string(),
            routing: ModelRouting::Gateway {
                target: id.split('/').next().unwrap_or("").to_string(),
                byok: None,
            },
            context_window_tokens: None,
            max_output_tokens: None,
            provider_options: None,
            source: None,
        },
        reasoning: None,
    }
}

/// Resolves the session's effective model through the ambient context.
pub async fn resolve_effective_model(resolver: &dyn ModelResolver) -> ModelResult<SharedModel> {
    let selection = {
        let ctx = load_context().map_err(|error| ModelError::config(error.to_string()))?;
        let guard = ctx.lock();
        get_effective_model_selection(&*guard)
            .map_err(|error| ModelError::config(error.to_string()))?
    };
    let Some(selection) = selection else {
        return Err(ModelError::config(
            "No effective model is selected for this session; a dynamic model resolver must select one first.",
        ));
    };
    resolver
        .resolve(&selection.reference, selection.model.as_ref())
        .await
}

type MockRegistry = RwLock<BTreeMap<String, MockModel>>;
static MOCK_MODELS: LazyLock<MockRegistry> = LazyLock::new(|| RwLock::new(BTreeMap::new()));

/// Registers a mock model under `name` so `ModelInstance { provider: "eve-mock", model_id: name }`
/// resolves to it (the closure-carrying `mockModel()` value cannot cross the manifest boundary).
pub fn register_mock_model(name: impl Into<String>, model: MockModel) {
    MOCK_MODELS.write().insert(name.into(), model);
}

/// The registered mock model, if any.
pub fn registered_mock_model(name: &str) -> Option<MockModel> {
    MOCK_MODELS.read().get(name).cloned()
}

/// Process-environment credentials.
#[derive(Clone, Debug, Default)]
pub struct EnvCredentials {
    pub openai_api_key: Option<String>,
    pub anthropic_api_key: Option<String>,
    pub gateway_api_key: Option<String>,
    pub gateway_base_url: Option<String>,
    pub mock_authored_models: bool,
    /// This process belongs to an `adam dev` session (`EVE_DEV=1`): direct provider keys may come
    /// from the dev host's model-auth broker or a key saved by `/login`.
    pub development: bool,
    /// Bare gateway ids resolve their credential per request through the local connection
    /// (`createLocalGateway`'s gate: `adam dev` with the broker or a gateway connection).
    pub local_gateway: bool,
    /// Every other variable, for `api_key_env` lookups on custom instances.
    pub extra: BTreeMap<String, String>,
}

impl EnvCredentials {
    /// Reads the process environment.
    pub fn from_env() -> Self {
        let read = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        Self {
            openai_api_key: read(OPENAI_API_KEY_ENV),
            anthropic_api_key: read(ANTHROPIC_API_KEY_ENV),
            gateway_api_key: read(AI_GATEWAY_API_KEY_ENV),
            gateway_base_url: read(GATEWAY_BASE_URL_ENV),
            mock_authored_models: should_mock_authored_runtime_models(
                read("NODE_ENV").as_deref(),
                read(MOCK_AUTHORED_MODELS_ENV).as_deref(),
            ),
            development: ModelAuthEnv::process().is_dev(),
            local_gateway: local_gateway_enabled(&ModelAuthEnv::process()),
            extra: std::env::vars().collect(),
        }
    }
    fn var(&self, name: &str) -> Option<String> {
        match name {
            OPENAI_API_KEY_ENV => self.openai_api_key.clone(),
            ANTHROPIC_API_KEY_ENV => self.anthropic_api_key.clone(),
            AI_GATEWAY_API_KEY_ENV => self.gateway_api_key.clone(),
            _ => self
                .extra
                .get(name)
                .cloned()
                .filter(|v| !v.trim().is_empty()),
        }
    }
}

/// The default resolver: bare ids go through the gateway when a gateway key exists, otherwise
/// directly to the provider whose key is set; instances go to their provider.
#[derive(Clone, Debug)]
pub struct DefaultModelResolver {
    credentials: EnvCredentials,
}

impl Default for DefaultModelResolver {
    fn default() -> Self {
        Self::from_env()
    }
}

impl DefaultModelResolver {
    pub fn from_env() -> Self {
        Self::new(EnvCredentials::from_env())
    }
    pub fn new(credentials: EnvCredentials) -> Self {
        Self { credentials }
    }

    fn gateway_base_url(&self) -> String {
        self.credentials
            .gateway_base_url
            .clone()
            .unwrap_or_else(|| AI_GATEWAY_OPENAI_COMPAT_URL.to_string())
    }

    fn missing_key(&self, provider: &str, env: &str) -> ModelError {
        ModelError::config(format!(
            "Set {env} in the server environment to use {provider} models, or connect with `adam dev` /login."
        ))
    }

    /// A direct provider's key: the environment key, or under `adam dev` a per-request
    /// [`DirectKeySource`] (`createDirectModelFetch`: the dev host's broker, then a key saved by
    /// `/login`).
    fn direct_auth(&self, env: &str) -> Option<ModelAuth> {
        if self.credentials.development {
            let provider = match env {
                OPENROUTER_API_KEY_ENV => Some(ModelKeyProvider::OpenRouter),
                TUARA_API_KEY_ENV => Some(ModelKeyProvider::Tuara),
                _ => None,
            };
            if let Some(provider) = provider {
                return Some(ModelAuth::Source(Arc::new(DirectKeySource::new(provider))));
            }
        }
        if let Some(key) = self.credentials.var(env) {
            return Some(ModelAuth::ApiKey(key));
        }
        let provider = match env {
            OPENAI_API_KEY_ENV => ModelKeyProvider::OpenAi,
            ANTHROPIC_API_KEY_ENV => ModelKeyProvider::Anthropic,
            OPENROUTER_API_KEY_ENV => ModelKeyProvider::OpenRouter,
            TUARA_API_KEY_ENV => ModelKeyProvider::Tuara,
            _ => return None,
        };
        self.credentials
            .development
            .then(|| ModelAuth::Source(Arc::new(DirectKeySource::new(provider))))
    }

    /// Resolves a bare `provider/model` id.
    pub fn resolve_gateway_id(&self, id: &str) -> ModelResult<SharedModel> {
        crate::host_model::deny_bare_id()?;
        if id == BOOTSTRAP_RUNTIME_MODEL_ID {
            return Ok(Arc::new(BootstrapModel));
        }
        let (provider, model_id) = id.split_once('/').unwrap_or(("", id));
        if let Some(auth) = crate::model_auth::host_source::source(provider)? {
            return host_model(provider, model_id, ModelAuth::Source(auth), None);
        }

        if self.credentials.mock_authored_models {
            return Ok(Arc::new(mock_authored_model(id)));
        }
        if matches!(provider, "openrouter" | "tuara") {
            return self.resolve_router(provider, model_id, None);
        }
        if let Some(selected @ ("openrouter" | "tuara")) = self
            .credentials
            .var(crate::model_auth::env::MODEL_CONNECTION_ENV)
            .as_deref()
        {
            return self.resolve_router(selected, id, None);
        }
        if let Some(key) = &self.credentials.gateway_api_key {
            return Ok(Arc::new(
                GatewayModel::new(id, key, self.gateway_base_url()).with_vercel_options(),
            ));
        }
        // `localGatewayModel`: under `adam dev` a bare id reads the current gateway connection on
        // every request. adam keeps its direct-provider fallback for a provider whose own key is
        // in the environment.
        let direct_key = match provider {
            "anthropic" => self.credentials.anthropic_api_key.clone(),
            "openai" => self.credentials.openai_api_key.clone(),
            "deepseek" => self.credentials.var(DEEPSEEK_API_KEY_ENV),
            "groq" => self.credentials.var(GROQ_API_KEY_ENV),
            "google" => self
                .credentials
                .var(GOOGLE_API_KEY_ENV)
                .or_else(|| self.credentials.var("GOOGLE_API_KEY")),
            _ => None,
        };
        if self.credentials.local_gateway && direct_key.is_none() {
            return Ok(Arc::new(
                GatewayModel::new(
                    id,
                    ModelAuth::Source(Arc::new(LocalGatewaySource::default())),
                    self.gateway_base_url(),
                )
                .with_vercel_options(),
            ));
        }
        match provider {
            // Keep existing local-gateway precedence above, including when a Mistral key exists.
            "mistral" => match self.direct_auth(MISTRAL_API_KEY_ENV) {
                Some(auth) => Ok(Arc::new(MistralChatModel::new(model_id, auth))),
                None => Err(self.missing_key("Mistral", MISTRAL_API_KEY_ENV)),
            },
            "groq" => match self.direct_auth(GROQ_API_KEY_ENV) {
                Some(auth) => Ok(Arc::new(GroqModel::new(model_id, auth))),
                None => Err(self.missing_key("Groq", GROQ_API_KEY_ENV)),
            },
            "deepseek" => match self.direct_auth(DEEPSEEK_API_KEY_ENV) {
                Some(auth) => Ok(Arc::new(DeepSeekModel::new(model_id, auth))),
                None => Err(self.missing_key("DeepSeek", DEEPSEEK_API_KEY_ENV)),
            },
            "google" => match self
                .direct_auth(GOOGLE_API_KEY_ENV)
                .or_else(|| self.direct_auth("GOOGLE_API_KEY"))
            {
                Some(auth) => Ok(Arc::new(GoogleModel::new(model_id, auth))),
                None => Err(self.missing_key("Google", GOOGLE_API_KEY_ENV)),
            },
            "anthropic" => match self.direct_auth(ANTHROPIC_API_KEY_ENV) {
                Some(auth) => Ok(Arc::new(AnthropicModel::new(model_id, auth))),
                None => Err(self.missing_key("Anthropic", ANTHROPIC_API_KEY_ENV)),
            },
            "openai" => match self.direct_auth(OPENAI_API_KEY_ENV) {
                Some(auth) => Ok(Arc::new(OpenAiResponsesModel::new(model_id, auth))),
                None => Err(self.missing_key("OpenAI", OPENAI_API_KEY_ENV)),
            },
            _ => Err(ModelError::config(format!(
                "Model \"{id}\" routes through an AI gateway. Set {AI_GATEWAY_API_KEY_ENV} (and optionally {GATEWAY_BASE_URL_ENV}) in the server environment."
            ))),
        }
    }

    fn resolve_router(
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
            Some(env) => self.credentials.var(env).map(ModelAuth::ApiKey),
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
    fn resolve_azure(&self, instance: &ModelInstance) -> ModelResult<SharedModel> {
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

    /// Resolves a direct provider instance.
    pub fn resolve_instance(&self, instance: &ModelInstance) -> ModelResult<SharedModel> {
        if let Some(factory) = crate::host_model::installed() {
            return factory(instance);
        }
        let provider = instance.provider.split('.').next().unwrap_or("");
        if let Some(auth) = crate::model_auth::host_source::source(provider)? {
            let expected = match provider {
                "openai" => "https://api.openai.com/v1",
                "anthropic" => "https://api.anthropic.com/v1",
                _ => unreachable!(),
            };
            if instance.api_key_env.is_some()
                || instance
                    .base_url
                    .as_deref()
                    .is_some_and(|url| url.trim_end_matches('/') != expected)
            {
                return Err(ModelError::config(
                    "Host-owned model credentials cannot be retargeted or replaced.",
                ));
            }
            return host_model(
                provider,
                &instance.model_id,
                ModelAuth::Source(auth),
                instance.api,
            );
        }
        if self.credentials.mock_authored_models && instance.provider != MOCK_DEFAULT_PROVIDER {
            return Ok(Arc::new(mock_authored_model(&format!(
                "{}/{}",
                instance.provider, instance.model_id
            ))));
        }
        let key = |default_env: &str| -> ModelResult<ModelAuth> {
            match instance.api_key_env.as_deref() {
                Some(env) => self
                    .credentials
                    .var(env)
                    .map(ModelAuth::ApiKey)
                    .ok_or_else(|| self.missing_key(&instance.provider, env)),
                None => self
                    .direct_auth(default_env)
                    .ok_or_else(|| self.missing_key(&instance.provider, default_env)),
            }
        };
        if instance.provider == "azure.deepseek" {
            if instance
                .api
                .is_some_and(|api| api != ModelApi::ChatCompletions)
            {
                return Err(ModelError::config(
                    "Azure DeepSeek requires the ChatCompletions API.",
                ));
            }
            let base_url = instance.base_url.as_ref().ok_or_else(|| {
                ModelError::config("Azure DeepSeek requires an explicit Chat API base URL.")
            })?;
            return Ok(Arc::new(DeepSeekModel::azure(
                &instance.model_id,
                key(AZURE_API_KEY_ENV)?,
                base_url,
            )));
        }
        if instance.provider == "azure" || instance.provider.starts_with("azure.") {
            return self.resolve_azure(instance);
        }
        if instance.api == Some(ModelApi::Completions) {
            return Err(ModelError::config(
                "Legacy Completions is supported only by Azure OpenAI.",
            ));
        }
        let vertex = matches!(
            instance.provider.as_str(),
            "google.vertex.chat" | "googleVertex" | "vertex" | "vertex.chat"
        );
        if vertex {
            let base_url = instance.base_url.as_ref().ok_or_else(|| {
                ModelError::config(
                    "Native Vertex models require an explicit project/location/publisher base URL.",
                )
            })?;
            return Ok(Arc::new(
                GoogleModel::new(&instance.model_id, key(GOOGLE_VERTEX_ACCESS_TOKEN_ENV)?)
                    .with_vertex_base_url(base_url),
            ));
        }
        let provider = instance.provider.split('.').next().unwrap_or("");
        if matches!(provider, "openrouter" | "tuara") {
            return self.resolve_router(provider, &instance.model_id, Some(instance));
        }
        Ok(match provider {
            // An explicit-base Mistral descriptor already means generic Chat. Preserve that
            // path, credentials, suffix handling and replay; only add the missing default route.
            "mistral" if instance.base_url.is_none() => {
                if !matches!(instance.provider.as_str(), "mistral" | "mistral.chat")
                    || instance.api.is_some_and(|api| api != ModelApi::ChatCompletions)
                {
                    return Err(ModelError::config("Native Mistral requires the ChatCompletions API."));
                }
                Arc::new(MistralChatModel::new(&instance.model_id, key(MISTRAL_API_KEY_ENV)?))
            }
            MOCK_DEFAULT_PROVIDER => Arc::new(registered_mock_model(&instance.model_id).ok_or_else(|| {
                ModelError::config(format!(
                    "No mock model named \"{}\" is registered. Call adam_model::register_mock_model() before the session starts.",
                    instance.model_id
                ))
            })?),
            "google" if instance.api != Some(ModelApi::ChatCompletions) => {
                let auth = if instance.api_key_env.is_some() {
                    key(GOOGLE_API_KEY_ENV)?
                } else {
                    self.direct_auth(GOOGLE_API_KEY_ENV)
                        .or_else(|| self.direct_auth("GOOGLE_API_KEY"))
                        .ok_or_else(|| self.missing_key("Google", GOOGLE_API_KEY_ENV))?
                };
                let mut model = GoogleModel::new(&instance.model_id, auth);
                if let Some(url) = &instance.base_url {
                    model = model.with_base_url(url);
                }
                Arc::new(model)
            }
            "groq" => {
                if !matches!(instance.provider.as_str(), "groq" | "groq.chat") || instance.api.is_some_and(|api| api != ModelApi::ChatCompletions) {
                    return Err(ModelError::config("Groq requires the ChatCompletions API."));
                }
                let mut model = GroqModel::new(&instance.model_id, key(GROQ_API_KEY_ENV)?);
                if let Some(base_url) = &instance.base_url { model = model.with_base_url(base_url); }
                Arc::new(model)
            }
            "deepseek" => {
                if !matches!(instance.provider.as_str(), "deepseek" | "deepseek.chat") || instance.api.is_some_and(|api| api != ModelApi::ChatCompletions) {
                    return Err(ModelError::config("DeepSeek requires the ChatCompletions API."));
                }
                let mut model = DeepSeekModel::new(&instance.model_id, key(DEEPSEEK_API_KEY_ENV)?);
                if let Some(base_url) = &instance.base_url { model = model.with_base_url(base_url); }
                Arc::new(model)
            }
            "anthropic" => {
                let mut model = AnthropicModel::new(&instance.model_id, key(ANTHROPIC_API_KEY_ENV)?);
                if let Some(base_url) = &instance.base_url {
                    model = model.with_base_url(base_url);
                }
                Arc::new(model)
            }
            "openai" => {
                let api_key = key(OPENAI_API_KEY_ENV)?;
                match instance.api.unwrap_or(ModelApi::Responses) {
                    ModelApi::ChatCompletions => {
                        let mut model = OpenAiChatModel::new(&instance.model_id, api_key);
                        if let Some(base_url) = &instance.base_url {
                            model = model.with_base_url(base_url);
                        }
                        Arc::new(model)
                    }
                    _ => {
                        let mut model = OpenAiResponsesModel::new(&instance.model_id, api_key);
                        if let Some(base_url) = &instance.base_url {
                            model = model.with_base_url(base_url);
                        }
                        Arc::new(model)
                    }
                }
            }
            "codex" | "chatgpt" => Arc::new(CodexModel::new(&instance.model_id)?),
            "gateway" => {
                let api_key = match key(AI_GATEWAY_API_KEY_ENV) {
                    Ok(key) => key,
                    Err(_) if self.credentials.local_gateway => {
                        ModelAuth::Source(Arc::new(LocalGatewaySource::default()))
                    }
                    Err(error) => return Err(error),
                };
                let base_url = instance
                    .base_url
                    .clone()
                    .unwrap_or_else(|| self.gateway_base_url());
                let model = GatewayModel::new(&instance.model_id, api_key, base_url);
                Arc::new(if instance.base_url.is_none() {
                    model.with_vercel_options()
                } else {
                    model
                })
            }
            "ollama" => {
                let base_url = instance
                    .base_url
                    .clone()
                    .unwrap_or_else(|| "http://localhost:11434/v1".to_string());
                Arc::new(
                    OpenAiChatModel::new(&instance.model_id, "ollama")
                        .with_base_url(base_url)
                        .with_provider("ollama.chat", "ollama")
                        .with_compatible_tool_content(compatible_tool_content(instance)?),
                )
            }
            other => {
                let Some(base_url) = &instance.base_url else {
                    return Err(ModelError::config(format!(
                        "Model provider \"{other}\" needs a base URL for its OpenAI-compatible endpoint."
                    )));
                };
                let api_key = instance
                    .api_key_env
                    .as_deref()
                    .and_then(|env| self.credentials.var(env))
                    .unwrap_or_default();
                Arc::new(
                    OpenAiChatModel::new(&instance.model_id, api_key)
                        .with_base_url(base_url)
                        .with_provider(format!("{other}.chat"), other)
                        .with_compatible_tool_content(compatible_tool_content(instance)?),
                )
            }
        })
    }
}

/// Instance-owned capability, never merged from per-request provider options.
fn compatible_tool_content(instance: &ModelInstance) -> ModelResult<bool> {
    let Some(value) = instance
        .provider_options
        .as_ref()
        .and_then(|options| options.get(&instance.provider))
        .and_then(|options| options.get("supportsMultiPartToolContent"))
    else {
        return Ok(false);
    };
    if instance
        .api
        .is_some_and(|api| api != ModelApi::ChatCompletions)
    {
        return Err(ModelError::config(
            "Multipart tool content is a compatible Chat capability.",
        ));
    }
    value.as_bool().ok_or_else(|| {
        ModelError::config("supportsMultiPartToolContent must be a boolean factory setting.")
    })
}

/// The deterministic stand-in for authored models under the test seam (`mock-model-adapter.ts`).
fn mock_authored_model(id: &str) -> MockAuthoredModel {
    MockAuthoredModel::new(id)
}

impl ModelResolver for DefaultModelResolver {
    fn resolve(
        &self,
        reference: &RuntimeModelReference,
        instance: Option<&ModelInstance>,
    ) -> BoxFuture<'_, ModelResult<SharedModel>> {
        let reference = reference.clone();
        let instance = instance.cloned();
        Box::pin(async move {
            if let Some(instance) = &instance {
                return self.resolve_instance(instance).map(wrap_model);
            }
            let model = match &reference.model.routing {
                ModelRouting::Gateway { .. } => self.resolve_gateway_id(reference.id()),
                ModelRouting::External { provider } => {
                    if reference.model.source.is_some() {
                        return Err(ModelError::config(format!(
                            "Expected a live provider instance to resolve the authored runtime model \"{}\".",
                            reference.id()
                        )));
                    }
                    let model_id = reference
                        .id()
                        .split_once('/')
                        .map(|(_, id)| id)
                        .unwrap_or(reference.id());
                    self.resolve_instance(&ModelInstance {
                        provider: provider.clone(),
                        model_id: model_id.to_string(),
                        base_url: None,
                        api_key_env: None,
                        api: None,
                        provider_options: None,
                    })
                }
            }?;
            Ok(wrap_model(model))
        })
    }

    fn resolve_id(&self, id: &str) -> BoxFuture<'_, ModelResult<SharedModel>> {
        let id = id.to_string();
        Box::pin(async move { self.resolve_gateway_id(&id).map(wrap_model) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolver(credentials: EnvCredentials) -> DefaultModelResolver {
        DefaultModelResolver::new(credentials)
    }

    #[tokio::test]
    async fn default_resolver_applies_optional_host_wrapper() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        install_model_wrapper(Some(Arc::new(move |model| {
            observed.fetch_add(1, Ordering::SeqCst);
            model
        })));
        let resolver = resolver(EnvCredentials {
            openai_api_key: Some("fixture".into()),
            ..Default::default()
        });
        let instance = ModelInstance {
            provider: "openai".into(),
            model_id: "test".into(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        };
        let resolved = resolver
            .resolve(&reference_for_id("openai/test"), Some(&instance))
            .await;
        install_model_wrapper(None);
        assert!(resolved.is_ok());
        assert!(calls.load(Ordering::SeqCst) >= 1);
    }
    #[test]
    fn prefers_gateway_when_keyed() {
        let model = resolver(EnvCredentials {
            gateway_api_key: Some("g".into()),
            anthropic_api_key: Some("a".into()),
            ..Default::default()
        })
        .resolve_gateway_id("anthropic/claude-sonnet-5")
        .unwrap();
        assert_eq!(model.provider(), "gateway");
        assert_eq!(model.model_id(), "anthropic/claude-sonnet-5");
    }

    #[test]
    fn falls_back_to_direct_providers() {
        let model = resolver(EnvCredentials {
            anthropic_api_key: Some("a".into()),
            ..Default::default()
        })
        .resolve_gateway_id("anthropic/claude-sonnet-5")
        .unwrap();
        assert_eq!(model.provider(), "anthropic.messages");
        assert_eq!(model.model_id(), "claude-sonnet-5");
        let error = resolver(EnvCredentials::default())
            .resolve_gateway_id("openai/gpt-5.6")
            .map(|_| ())
            .unwrap_err();
        assert_eq!(error.tag(), "config");
        assert!(error.to_string().contains(OPENAI_API_KEY_ENV));
    }

    #[test]
    fn resolves_native_google_without_changing_gateway_priority() {
        let extra = BTreeMap::from([("GOOGLE_API_KEY".into(), "google-fixture".into())]);
        let direct = resolver(EnvCredentials {
            extra: extra.clone(),
            local_gateway: true,
            ..Default::default()
        });
        let model = direct.resolve_gateway_id("google/gemini-4-argon").unwrap();
        assert_eq!(model.provider(), "google.generative-ai");
        assert_eq!(model.model_id(), "gemini-4-argon");
        let gateway = resolver(EnvCredentials {
            extra,
            gateway_api_key: Some("gateway-fixture".into()),
            ..Default::default()
        });
        assert_eq!(
            gateway
                .resolve_gateway_id("google/gemini-4-argon")
                .unwrap()
                .provider(),
            "gateway"
        );
    }

    #[test]
    fn native_vertex_requires_an_explicit_endpoint_and_bearer_source() {
        let resolver = resolver(EnvCredentials {
            extra: BTreeMap::from([("GOOGLE_VERTEX_ACCESS_TOKEN".into(), "vertex-fixture".into())]),
            ..Default::default()
        });
        let mut instance = ModelInstance {
            provider: "google.vertex.chat".into(),
            model_id: "gemini-4-argon".into(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        };
        assert!(resolver.resolve_instance(&instance).is_err());
        instance.base_url=Some("https://us-aiplatform.googleapis.com/v1/projects/project/locations/us/publishers/google".into());
        assert_eq!(
            resolver.resolve_instance(&instance).unwrap().provider(),
            "google.vertex.chat"
        );
    }

    #[test]
    fn resolves_bootstrap_and_mock() {
        let bootstrap = resolver(EnvCredentials::default())
            .resolve_gateway_id(BOOTSTRAP_RUNTIME_MODEL_ID)
            .unwrap();
        assert_eq!(bootstrap.provider(), "eve-bootstrap");
        register_mock_model("unit", MockModel::text("hi"));
        let instance = ModelInstance {
            provider: "eve-mock".into(),
            model_id: "unit".into(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        };
        let mock = resolver(EnvCredentials::default())
            .resolve_instance(&instance)
            .unwrap();
        assert!(mock.is_mock());
    }
}
