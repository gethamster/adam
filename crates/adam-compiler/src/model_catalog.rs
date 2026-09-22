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
    #[serde(deserialize_with = "non_empty_string")]
    pub provider: String,
    #[serde(deserialize_with = "non_empty_string")]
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
    #[serde(deserialize_with = "non_empty_string")]
    pub slug: String,
    /// At least one provider (eve's `z.array(...).min(1)`).
    #[serde(deserialize_with = "non_empty_providers")]
    pub providers: Vec<CatalogModelProvider>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

fn non_empty_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let value = String::deserialize(d)?;
    if value.is_empty() {
        return Err(serde::de::Error::custom("expected a non-empty string"));
    }
    Ok(value)
}

fn non_empty_providers<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Vec<CatalogModelProvider>, D::Error> {
    let providers = Vec::<CatalogModelProvider>::deserialize(d)?;
    if providers.is_empty() {
        return Err(serde::de::Error::custom("expected at least one provider"));
    }
    Ok(providers)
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

/// eve `internal/model-catalog.test.ts` and `compiler/model-catalog.test.ts`. adam never fetches
/// the gateway catalog at compile time (it reads the built-in table plus eve's cache file), so
/// the eve loader cases run against a cache snapshot holding eve's mock catalog; the fetch-only
/// cases ("identifies eve when fetching", "preserves the fetch error", and the
/// `modelCatalogResponseSchema` cases) have no adam counterpart.
#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn mock_models() -> Value {
        json!([
            {
                "slug": "anthropic/claude-opus-4.7",
                "providers": [
                    { "provider": "anthropic", "providerModelId": "claude-opus-4-7",
                      "contextWindowTokens": 200_000, "maxOutputTokens": 32_000 },
                    { "provider": "bedrock", "providerModelId": "anthropic.claude-opus-4-7-v1",
                      "contextWindowTokens": 200_000, "maxOutputTokens": 32_000 }
                ]
            },
            {
                "slug": "openai/gpt-5.4",
                "providers": [{ "provider": "openai", "providerModelId": "gpt-5.4",
                    "contextWindowTokens": 400_000, "maxOutputTokens": 128_000 }]
            },
            {
                "slug": "bfl/flux-pro",
                "providers": [{ "provider": "bfl", "providerModelId": "flux-pro",
                    "contextWindowTokens": 1_000, "maxOutputTokens": 1_000 }]
            },
            {
                "slug": "arcee-ai/trinity-large-thinking",
                "providers": [{ "provider": "arcee-ai", "providerModelId": "trinity-large-thinking",
                    "contextWindowTokens": 262_100, "maxOutputTokens": 80_000 }]
            },
            {
                "slug": "moonshotai/kimi-k2",
                "providers": [{ "provider": "moonshotai", "providerModelId": "kimi-k2",
                    "contextWindowTokens": 131_072, "maxOutputTokens": 131_072 }]
            },
            {
                "slug": "moonshotai/kimi-k2-thinking",
                "providers": [{ "provider": "moonshotai", "providerModelId": "kimi-k2-thinking",
                    "contextWindowTokens": 216_144, "maxOutputTokens": 216_144 }]
            },
            {
                "slug": "example/zero-first-provider",
                "providers": [
                    { "provider": "providerA", "providerModelId": "zero-model",
                      "contextWindowTokens": 0, "maxOutputTokens": 0 },
                    { "provider": "providerB", "providerModelId": "zero-model",
                      "contextWindowTokens": 50_000, "maxOutputTokens": 8_000 }
                ]
            }
        ])
    }

    fn models() -> Vec<CatalogModel> {
        serde_json::from_value(mock_models()).unwrap()
    }

    fn first_provider() -> Value {
        mock_models()[0]["providers"][0].clone()
    }

    /// A loader over eve's mock catalog, without the built-in table so every lookup exercises
    /// the catalog path.
    fn loader() -> BuiltInModelCatalog {
        BuiltInModelCatalog::default().with_cache(ModelCatalogCache {
            fetched_at: "2026-01-01T00:00:00.000Z".into(),
            kind: MODEL_CATALOG_CACHE_KIND.into(),
            models: models(),
            provider_aliases: BTreeMap::from([("blackForestLabs".into(), "bfl".into())]),
            version: MODEL_CATALOG_CACHE_VERSION,
        })
    }

    fn limits(context_window_tokens: u64, max_output_tokens: u64) -> CompiledRuntimeModelLimits {
        CompiledRuntimeModelLimits {
            context_window_tokens,
            max_output_tokens: Some(max_output_tokens),
        }
    }

    fn slug_by_provider(provider: &str, provider_model_id: &str) -> Option<String> {
        loader()
            .get_by_provider_model_id(provider, provider_model_id)
            .unwrap()
            .map(|found| found.slug)
    }

    // ---- internal/model-catalog.test.ts ----

    #[test]
    fn strips_a_trailing_thinking_suffix() {
        assert_eq!(
            normalize_catalog_model_id("anthropic/claude-opus-4.7-thinking"),
            "anthropic/claude-opus-4.7"
        );
    }

    #[test]
    fn leaves_other_ids_untouched() {
        assert_eq!(
            normalize_catalog_model_id("openai/gpt-5.4"),
            "openai/gpt-5.4"
        );
        assert_eq!(
            normalize_catalog_model_id("openai/gpt-5.1-thinking-fast"),
            "openai/gpt-5.1-thinking-fast"
        );
    }

    #[test]
    fn matches_an_exact_slug() {
        let models = models();
        let found = find_catalog_model_by_slug(&models, "anthropic/claude-opus-4.7");
        assert_eq!(
            found.map(|m| m.slug.as_str()),
            Some("anthropic/claude-opus-4.7")
        );
    }

    #[test]
    fn falls_back_to_the_base_model_for_a_gateway_thinking_variant() {
        let models = models();
        let found = find_catalog_model_by_slug(&models, "anthropic/claude-opus-4.7-thinking");
        assert_eq!(
            found.map(|m| m.slug.as_str()),
            Some("anthropic/claude-opus-4.7")
        );
    }

    #[test]
    fn find_resolves_a_model_whose_canonical_slug_ends_in_thinking() {
        let models = models();
        let found = find_catalog_model_by_slug(&models, "arcee-ai/trinity-large-thinking");
        assert_eq!(
            found.map(|m| m.slug.as_str()),
            Some("arcee-ai/trinity-large-thinking")
        );
    }

    #[test]
    fn find_prefers_the_exact_thinking_slug_over_its_base_model() {
        let models = models();
        let found = find_catalog_model_by_slug(&models, "moonshotai/kimi-k2-thinking");
        assert_eq!(
            found.map(|m| m.slug.as_str()),
            Some("moonshotai/kimi-k2-thinking")
        );
    }

    #[test]
    fn returns_undefined_for_an_unknown_slug() {
        assert!(find_catalog_model_by_slug(&models(), "unknown/model").is_none());
    }

    // ---- compiler/model-catalog.test.ts: schemas ----

    #[test]
    fn parses_a_valid_provider_entry() {
        assert!(serde_json::from_value::<CatalogModelProvider>(first_provider()).is_ok());
    }

    #[test]
    fn provider_accepts_extra_fields_via_passthrough() {
        let mut provider = first_provider();
        provider["extra"] = json!("field");
        let parsed: CatalogModelProvider = serde_json::from_value(provider).unwrap();
        assert_eq!(parsed.extra.get("extra"), Some(&json!("field")));
    }

    #[test]
    fn accepts_zero_context_window_tokens_at_schema_level() {
        let mut provider = first_provider();
        provider["contextWindowTokens"] = json!(0);
        assert!(serde_json::from_value::<CatalogModelProvider>(provider).is_ok());
    }

    #[test]
    fn rejects_negative_context_window_tokens() {
        let mut provider = first_provider();
        provider["contextWindowTokens"] = json!(-1);
        assert!(serde_json::from_value::<CatalogModelProvider>(provider).is_err());
    }

    #[test]
    fn parses_a_valid_model_with_multiple_providers() {
        let model: CatalogModel = serde_json::from_value(mock_models()[0].clone()).unwrap();
        assert_eq!(model.providers.len(), 2);
    }

    #[test]
    fn rejects_a_model_with_no_providers() {
        assert!(
            serde_json::from_value::<CatalogModel>(
                json!({ "slug": "test/model", "providers": [] })
            )
            .is_err()
        );
    }

    #[test]
    fn model_accepts_extra_fields_via_passthrough() {
        let mut model = mock_models()[0].clone();
        model["extra"] = json!(true);
        let parsed: CatalogModel = serde_json::from_value(model).unwrap();
        assert_eq!(parsed.extra.get("extra"), Some(&json!(true)));
    }

    // ---- compiler/model-catalog.test.ts: loader ----

    #[test]
    fn resolves_model_limits_by_slug() {
        assert_eq!(
            loader()
                .get_model_limits("anthropic/claude-opus-4.7")
                .unwrap(),
            Some(limits(200_000, 32_000))
        );
    }

    #[test]
    fn returns_null_for_unknown_slug() {
        assert_eq!(loader().get_model_limits("unknown/model").unwrap(), None);
    }

    #[test]
    fn strips_thinking_suffix_from_model_id_before_lookup() {
        assert_eq!(
            loader()
                .get_model_limits("anthropic/claude-opus-4.7-thinking")
                .unwrap(),
            Some(limits(200_000, 32_000))
        );
    }

    #[test]
    fn resolves_a_model_whose_canonical_slug_ends_in_thinking() {
        assert_eq!(
            loader()
                .get_model_limits("arcee-ai/trinity-large-thinking")
                .unwrap(),
            Some(limits(262_100, 80_000))
        );
    }

    #[test]
    fn prefers_the_exact_thinking_slug_over_its_base_model() {
        assert_eq!(
            loader()
                .get_model_limits("moonshotai/kimi-k2-thinking")
                .unwrap(),
            Some(limits(216_144, 216_144))
        );
    }

    #[test]
    fn resolves_by_provider_and_provider_model_id() {
        let found = loader()
            .get_by_provider_model_id("anthropic", "claude-opus-4-7")
            .unwrap()
            .unwrap();
        assert_eq!(found.slug, "anthropic/claude-opus-4.7");
        assert_eq!(found.limits, limits(200_000, 32_000));
    }

    #[test]
    fn strips_dotted_sub_path_from_provider_before_lookup() {
        assert_eq!(
            slug_by_provider("anthropic.messages", "claude-opus-4-7").as_deref(),
            Some("anthropic/claude-opus-4.7")
        );
    }

    #[test]
    fn resolves_provider_alias_before_lookup() {
        assert_eq!(
            slug_by_provider("blackForestLabs", "flux-pro").as_deref(),
            Some("bfl/flux-pro")
        );
    }

    #[test]
    fn resolves_provider_alias_combined_with_dot_stripping() {
        assert_eq!(
            slug_by_provider("blackForestLabs.images", "flux-pro").as_deref(),
            Some("bfl/flux-pro")
        );
    }

    #[test]
    fn returns_null_for_unknown_provider_and_provider_model_id() {
        assert_eq!(slug_by_provider("unknown", "model"), None);
    }

    #[test]
    fn skips_providers_with_zero_context_window_tokens_and_uses_the_next_valid_one() {
        assert_eq!(
            loader()
                .get_model_limits("example/zero-first-provider")
                .unwrap(),
            Some(limits(50_000, 8_000))
        );
    }

    #[test]
    fn skips_providers_with_zero_context_window_tokens_in_get_by_provider_model_id() {
        assert_eq!(slug_by_provider("providerA", "zero-model"), None);
        let found = loader()
            .get_by_provider_model_id("providerB", "zero-model")
            .unwrap()
            .unwrap();
        assert_eq!(found.slug, "example/zero-first-provider");
        assert_eq!(found.limits, limits(50_000, 8_000));
    }

    #[test]
    fn uses_built_in_limits_without_fetching_the_catalog() {
        assert_eq!(
            BuiltInModelCatalog::new()
                .get_model_limits("openai/gpt-5.4")
                .unwrap(),
            Some(limits(400_000, 128_000))
        );
    }

    #[test]
    fn returns_cache_path_under_eve_cache() {
        assert_eq!(
            resolve_model_catalog_cache_path("/app"),
            "/app/.eve/cache/model-catalog.json"
        );
    }
}
