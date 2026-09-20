//! Runtime model catalog (`runtime/agent/model-catalog.ts`): context-window metadata fetched
//! from the gateway catalog and cached in durable state.

use std::sync::Arc;

use adam_compiler::model_catalog::{
    CatalogModel, find_catalog_model_by_provider_model_id, find_catalog_model_by_slug,
    model_catalog_limits_from_provider,
};
use adam_context::{
    CachedModelMetadata, ContextReader, ContextReaderExt, RUNTIME_MODEL_METADATA_CACHE_KEY,
};
use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;
use indexmap::IndexMap;
use serde::Deserialize;
use tokio::sync::OnceCell;

use crate::error::{ModelError, ModelResult};
use crate::http;
use crate::providers::gateway::AI_GATEWAY_MODELS_CATALOG_URL;

/// Context-window metadata for one resolved model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeModelMetadata {
    pub context_window_tokens: u64,
    pub max_output_tokens: Option<u64>,
    pub resolved_model_id: String,
}

/// Source of model metadata.
pub trait RuntimeModelCatalog: Send + Sync {
    fn get_by_gateway_id(
        &self,
        model_id: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>>;
    fn get_by_provider_model_id(
        &self,
        provider: &str,
        provider_model_id: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>>;
}

#[derive(Clone, Debug, Deserialize)]
struct CatalogResponse {
    models: Vec<CatalogModel>,
    #[serde(default, rename = "providerAliases")]
    provider_aliases: IndexMap<String, String>,
}

/// Fetches and memoizes the gateway catalog.
pub struct GatewayModelCatalog {
    url: String,
    api_key: Option<String>,
    cache: OnceCell<Arc<CatalogResponse>>,
}

impl GatewayModelCatalog {
    pub fn new(api_key: Option<String>) -> Self {
        Self {
            url: AI_GATEWAY_MODELS_CATALOG_URL.to_string(),
            api_key,
            cache: OnceCell::new(),
        }
    }
    pub fn with_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    async fn load(&self) -> ModelResult<Arc<CatalogResponse>> {
        self.cache
            .get_or_try_init(|| async {
                let mut builder = http::client().get(&self.url);
                if let Some(key) = &self.api_key {
                    builder = builder.bearer_auth(key);
                }
                let response = http::send_json("gateway", builder, None).await?;
                let value: JsonValue =
                    response.json().await.map_err(|error| ModelError::Parse {
                        provider: "gateway".into(),
                        message: error.to_string(),
                    })?;
                let parsed: CatalogResponse =
                    serde_json::from_value(value).map_err(|_| ModelError::Parse {
                        provider: "gateway".into(),
                        message:
                            "AI Gateway model catalog response did not match the expected schema."
                                .into(),
                    })?;
                Ok(Arc::new(parsed))
            })
            .await
            .cloned()
    }
}

impl RuntimeModelCatalog for GatewayModelCatalog {
    fn get_by_gateway_id(
        &self,
        model_id: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        let model_id = model_id.to_string();
        Box::pin(async move {
            let catalog = self.load().await?;
            let Some(model) = find_catalog_model_by_slug(&catalog.models, &model_id) else {
                return Ok(None);
            };
            for provider in &model.providers {
                if let Some(limits) = model_catalog_limits_from_provider(provider) {
                    return Ok(Some(RuntimeModelMetadata {
                        context_window_tokens: limits.context_window_tokens,
                        max_output_tokens: limits.max_output_tokens,
                        resolved_model_id: model.slug.clone(),
                    }));
                }
            }
            Ok(None)
        })
    }

    fn get_by_provider_model_id(
        &self,
        provider: &str,
        provider_model_id: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        let provider = provider.to_string();
        let provider_model_id = provider_model_id.to_string();
        Box::pin(async move {
            let catalog = self.load().await?;
            let aliases: std::collections::BTreeMap<String, String> = catalog
                .provider_aliases
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let Some((model, provider)) = find_catalog_model_by_provider_model_id(
                &catalog.models,
                &provider,
                &aliases,
                &provider_model_id,
            ) else {
                return Ok(None);
            };
            Ok(
                model_catalog_limits_from_provider(provider).map(|limits| RuntimeModelMetadata {
                    context_window_tokens: limits.context_window_tokens,
                    max_output_tokens: limits.max_output_tokens,
                    resolved_model_id: model.slug.clone(),
                }),
            )
        })
    }
}

/// Cache lifetime for successful catalog selections (24 hours).
pub const RUNTIME_MODEL_METADATA_CACHE_TTL_MS: f64 = 24.0 * 60.0 * 60.0 * 1000.0;

/// Reads an unexpired cached selection.
pub fn read_cached_model_metadata(
    ctx: &(impl ContextReader + ?Sized),
    cache_key: &str,
    now_ms: f64,
) -> Option<CachedModelMetadata> {
    ctx.get(&RUNTIME_MODEL_METADATA_CACHE_KEY)?
        .get(cache_key)
        .filter(|entry| entry.expires_at > now_ms)
        .cloned()
}

/// Builds the updated cache map with expired entries dropped and `entry` inserted.
pub fn with_cached_model_metadata(
    current: Option<&IndexMap<String, CachedModelMetadata>>,
    cache_key: &str,
    metadata: &RuntimeModelMetadata,
    now_ms: f64,
) -> (IndexMap<String, CachedModelMetadata>, CachedModelMetadata) {
    let entry = CachedModelMetadata {
        context_window_tokens: metadata.context_window_tokens,
        expires_at: now_ms + RUNTIME_MODEL_METADATA_CACHE_TTL_MS,
        max_output_tokens: metadata.max_output_tokens,
        resolved_model_id: metadata.resolved_model_id.clone(),
    };
    let mut next: IndexMap<String, CachedModelMetadata> = current
        .map(|map| {
            map.iter()
                .filter(|(_, value)| value.expires_at > now_ms)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        })
        .unwrap_or_default();
    next.insert(cache_key.to_string(), entry.clone());
    (next, entry)
}
