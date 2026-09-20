//! Compile-time model limits (`compiler/model-catalog.ts`, `internal/model-catalog.ts`).
//!
//! eve resolves limits from the AI Gateway catalog with an on-disk cache. adam ships a built-in
//! table (`models.toml`), reads eve's cache file when present, and lets callers plug in a
//! network-backed catalog through the [`ModelCatalog`] trait.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

/// Stable runtime model limits embedded in compiled artifacts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledRuntimeModelLimits {
    pub context_window_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
}

/// A catalog match by provider model id: the gateway slug plus limits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderModelMatch {
    pub slug: String,
    pub limits: CompiledRuntimeModelLimits,
}

/// Loader that resolves compile-time model limits for one application build.
pub trait ModelCatalog {
    fn get_model_limits(
        &self,
        model_id: &str,
    ) -> Result<Option<CompiledRuntimeModelLimits>, String>;
    fn get_by_provider_model_id(
        &self,
        provider: &str,
        provider_model_id: &str,
    ) -> Result<Option<ProviderModelMatch>, String>;
}

const THINKING_SUFFIX: &str = "-thinking";

/// Strips the `-thinking` suffix some ids carry.
pub fn normalize_catalog_model_id(model_id: &str) -> &str {
    model_id.strip_suffix(THINKING_SUFFIX).unwrap_or(model_id)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogModelProvider {
    pub provider: String,
    pub provider_model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogModel {
    pub slug: String,
    pub providers: Vec<CatalogModelProvider>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

pub fn find_catalog_model_by_slug<'a>(
    models: &'a [CatalogModel],
    slug: &str,
) -> Option<&'a CatalogModel> {
    if let Some(exact) = models.iter().find(|model| model.slug == slug) {
        return Some(exact);
    }
    let normalized = normalize_catalog_model_id(slug);
    if normalized == slug {
        None
    } else {
        models.iter().find(|model| model.slug == normalized)
    }
}

pub fn find_catalog_model_by_provider_model_id<'a>(
    models: &'a [CatalogModel],
    provider: &str,
    provider_aliases: &BTreeMap<String, String>,
    provider_model_id: &str,
) -> Option<(&'a CatalogModel, &'a CatalogModelProvider)> {
    let base_provider = provider.split('.').next().unwrap_or(provider);
    let resolved_provider = provider_aliases
        .get(base_provider)
        .map(String::as_str)
        .unwrap_or(base_provider);
    let normalized_model_id = normalize_catalog_model_id(provider_model_id);
    for model in models {
        for candidate in &model.providers {
            if candidate.provider == resolved_provider
                && normalize_catalog_model_id(&candidate.provider_model_id) == normalized_model_id
            {
                return Some((model, candidate));
            }
        }
    }
    None
}

pub fn model_catalog_limits_from_provider(
    provider: &CatalogModelProvider,
) -> Option<CompiledRuntimeModelLimits> {
    let context_window_tokens = provider
        .context_window_tokens
        .filter(|tokens| *tokens > 0)?;
    Some(CompiledRuntimeModelLimits {
        context_window_tokens,
        max_output_tokens: provider.max_output_tokens.filter(|tokens| *tokens > 0),
    })
}

/// eve's on-disk model catalog cache (`.eve/cache/model-catalog.json`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelCatalogCache {
    pub fetched_at: String,
    pub kind: String,
    pub models: Vec<CatalogModel>,
    pub provider_aliases: BTreeMap<String, String>,
    pub version: u32,
}

pub const MODEL_CATALOG_CACHE_KIND: &str = "eve-model-catalog-cache";
pub const MODEL_CATALOG_CACHE_VERSION: u32 = 2;

/// Resolves the app-local cache path used for gateway model metadata during compilation.
pub fn resolve_model_catalog_cache_path(app_root: &str) -> String {
    adam_discover::path::join(&[app_root, ".eve", "cache", "model-catalog.json"])
}

/// Reads and validates the cache file; `None` when missing or malformed.
pub fn read_model_catalog_cache(app_root: &str) -> Option<ModelCatalogCache> {
    let text =
        std::fs::read_to_string(Path::new(&resolve_model_catalog_cache_path(app_root))).ok()?;
    let cache: ModelCatalogCache = serde_json::from_str(&text).ok()?;
    (cache.kind == MODEL_CATALOG_CACHE_KIND && cache.version == MODEL_CATALOG_CACHE_VERSION)
        .then_some(cache)
}

#[derive(Deserialize)]
struct BuiltInModelsFile {
    model: Vec<BuiltInModel>,
}

#[derive(Deserialize)]
struct BuiltInModel {
    id: String,
    context_window_tokens: u64,
    #[serde(default)]
    max_output_tokens: Option<u64>,
}

/// The built-in limits table plus an optional cache snapshot. Never touches the network.
#[derive(Clone, Debug, Default)]
pub struct BuiltInModelCatalog {
    limits_by_id: BTreeMap<String, CompiledRuntimeModelLimits>,
    cache: Option<ModelCatalogCache>,
}

impl BuiltInModelCatalog {
    /// The embedded table only.
    pub fn new() -> Self {
        let file: BuiltInModelsFile =
            toml::from_str(include_str!("../catalog/models.toml")).expect("models.toml parses");
        let limits_by_id = file
            .model
            .into_iter()
            .map(|model| {
                (
                    model.id,
                    CompiledRuntimeModelLimits {
                        context_window_tokens: model.context_window_tokens,
                        max_output_tokens: model.max_output_tokens,
                    },
                )
            })
            .collect();
        Self {
            limits_by_id,
            cache: None,
        }
    }

    /// The embedded table plus the app-local cache file, when present.
    pub fn for_app_root(app_root: &str) -> Self {
        let mut catalog = Self::new();
        catalog.cache = read_model_catalog_cache(app_root);
        catalog
    }

    pub fn with_cache(mut self, cache: ModelCatalogCache) -> Self {
        self.cache = Some(cache);
        self
    }

    pub fn with_limits(
        mut self,
        model_id: impl Into<String>,
        limits: CompiledRuntimeModelLimits,
    ) -> Self {
        self.limits_by_id.insert(model_id.into(), limits);
        self
    }

    pub fn known_model_ids(&self) -> impl Iterator<Item = &str> {
        self.limits_by_id.keys().map(String::as_str)
    }
}

impl ModelCatalog for BuiltInModelCatalog {
    fn get_model_limits(
        &self,
        model_id: &str,
    ) -> Result<Option<CompiledRuntimeModelLimits>, String> {
        if let Some(limits) = self
            .limits_by_id
            .get(model_id)
            .or_else(|| self.limits_by_id.get(normalize_catalog_model_id(model_id)))
        {
            return Ok(Some(*limits));
        }
        let Some(cache) = &self.cache else {
            return Ok(None);
        };
        let Some(model) = find_catalog_model_by_slug(&cache.models, model_id) else {
            return Ok(None);
        };
        Ok(model
            .providers
            .iter()
            .find_map(model_catalog_limits_from_provider))
    }

    fn get_by_provider_model_id(
        &self,
        provider: &str,
        provider_model_id: &str,
    ) -> Result<Option<ProviderModelMatch>, String> {
        let Some(cache) = &self.cache else {
            return Ok(None);
        };
        let Some((model, matched)) = find_catalog_model_by_provider_model_id(
            &cache.models,
            provider,
            &cache.provider_aliases,
            provider_model_id,
        ) else {
            return Ok(None);
        };
        Ok(
            model_catalog_limits_from_provider(matched).map(|limits| ProviderModelMatch {
                slug: model.slug.clone(),
                limits,
            }),
        )
    }
}

/// A catalog that knows nothing; every lookup returns `None`.
#[derive(Clone, Copy, Debug, Default)]
pub struct EmptyModelCatalog;

impl ModelCatalog for EmptyModelCatalog {
    fn get_model_limits(
        &self,
        _model_id: &str,
    ) -> Result<Option<CompiledRuntimeModelLimits>, String> {
        Ok(None)
    }
    fn get_by_provider_model_id(
        &self,
        _provider: &str,
        _provider_model_id: &str,
    ) -> Result<Option<ProviderModelMatch>, String> {
        Ok(None)
    }
}
