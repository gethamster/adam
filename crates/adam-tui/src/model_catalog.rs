//! The `/model` picker's catalog source: eve's `setup/boxes/select-model.ts`
//! (`modelOptionsFromCatalog`, the featured shortlist and the static fallback) and
//! `setup/boxes/model-capabilities.ts` (`gatewayModelCapabilities`), over the AI Gateway listing
//! [`adam_model::gateway_models`] fetches.
//!
//! eve's `runModelFlow` fetches the listing alongside the authored model (a failed fetch is
//! `undefined`, never an error), builds the picker's rows from it, and resolves every model's
//! capabilities against the same fetched listing. [`ModelCatalogFetch`] is that fetch as an
//! injectable seam (eve's `deps.selectModel.fetchModels`), so a scripted scenario can pin the
//! catalog instead of reaching the network.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_definitions::agent::DEFAULT_AGENT_MODEL_ID;
use adam_model::gateway_models::GatewayCatalogModel;

use crate::model_picker::{ModelCapabilities, ModelChoice, reasoning_levels_for_provider};

/// eve's `WEB_SEARCH_TAG`: the catalog tag every offered model (other than the default) carries.
const WEB_SEARCH_TAG: &str = "web-search";

/// eve's `FEATURED_MODEL_IDS`: the curated shortlist, in display order, that leads the picker.
pub const FEATURED_MODEL_IDS: [&str; 3] = [
    DEFAULT_AGENT_MODEL_ID,
    "anthropic/claude-opus-4.8",
    "openai/gpt-5.5",
];

/// A boxed future returned by a [`ModelCatalogFetch`].
pub type ModelCatalogFuture =
    Pin<Box<dyn Future<Output = Option<Vec<GatewayCatalogModel>>> + Send>>;

/// Where `/model` reads the Gateway listing from (eve's `SelectModelDeps.fetchModels`, with the
/// flow's `.catch(() => undefined)` folded in): `None` means the catalog is unavailable, and the
/// picker then offers eve's static shortlist with unknown capabilities.
pub type ModelCatalogFetch = Arc<dyn Fn() -> ModelCatalogFuture + Send + Sync>;

/// A boxed future returned by a [`HelperModelFetch`].
pub type HelperModelFuture = Pin<Box<dyn Future<Output = Result<Vec<String>, String>> + Send>>;

/// Where `/model` lists the ids a helper connection (`openai-api/…`, `anthropic-api/…`,
/// `chatgpt/…`) can use (eve's `availableHelperModels`). Unlike the Gateway catalog, a failure
/// fails the flow, as eve's does; the message never carries a credential.
pub type HelperModelFetch =
    Arc<dyn Fn(adam_definitions::agent::ModelHelper) -> HelperModelFuture + Send + Sync>;

/// The live helper listing (`adam_model::model_auth::available_models`).
#[must_use]
pub fn live_helper_models() -> HelperModelFetch {
    Arc::new(|helper| {
        Box::pin(async move {
            let ctx = adam_model::model_auth::gateway_credential::ModelAuthContext::process();
            adam_model::model_auth::available_models::available_helper_models(helper, &ctx, None)
                .await
                .map_err(|error| error.to_string())
        })
    })
}

/// Picker choices for a helper connection's model ids: each value carries the helper prefix and
/// each label is the bare id (eve's `{ value: prefix + id, label: id }`).
#[must_use]
pub fn helper_model_choices(
    helper: adam_definitions::agent::ModelHelper,
    ids: &[String],
) -> Vec<ModelChoice> {
    let info = helper.info();
    let provider = match helper {
        adam_definitions::agent::ModelHelper::Chatgpt => "ChatGPT",
        adam_definitions::agent::ModelHelper::Openai => "OpenAI",
        adam_definitions::agent::ModelHelper::Anthropic => "Anthropic",
        adam_definitions::agent::ModelHelper::Openrouter => "OpenRouter",
        adam_definitions::agent::ModelHelper::Tuara => "Tuara",
    };
    ids.iter()
        .map(|id| ModelChoice {
            id: format!("{}{id}", info.prefix),
            name: id.clone(),
            provider: provider.to_string(),
            ..ModelChoice::default()
        })
        .collect()
}

/// The live AI Gateway listing (eve's `fetchGatewayCatalog`); any failure reads as unavailable.
#[must_use]
pub fn live_model_catalog() -> ModelCatalogFetch {
    Arc::new(|| {
        Box::pin(async {
            match adam_model::gateway_models::fetch_gateway_models().await {
                Ok(models) => Some(models),
                Err(error) => {
                    tracing::debug!(%error, "AI Gateway model catalog unavailable; using the shortlist");
                    None
                }
            }
        })
    })
}

/// A fixed catalog, for tests and offline sessions.
#[must_use]
pub fn fixed_model_catalog(models: Option<Vec<GatewayCatalogModel>>) -> ModelCatalogFetch {
    Arc::new(move || {
        let models = models.clone();
        Box::pin(async move { models })
    })
}

/// eve's `PROVIDER_BRANDS`: brand capitalizations first-letter uppercasing cannot produce.
fn provider_label(provider: &str) -> String {
    match provider {
        "" => String::new(),
        "openai" => "OpenAI".to_string(),
        "zai" => "Z.AI".to_string(),
        "xai" => "xAI".to_string(),
        "deepseek" => "DeepSeek".to_string(),
        "moonshotai" => "Moonshot AI".to_string(),
        other => {
            let mut characters = other.chars();
            match characters.next() {
                Some(first) => first.to_uppercase().chain(characters).collect(),
                None => String::new(),
            }
        }
    }
}

fn provider_of(model_id: &str) -> &str {
    model_id.split('/').next().unwrap_or_default()
}

/// eve's `featuredPriority`: position in the curated shortlist, or its length for everything
/// else.
fn featured_priority(id: &str) -> usize {
    FEATURED_MODEL_IDS
        .iter()
        .position(|featured| *featured == id)
        .unwrap_or(FEATURED_MODEL_IDS.len())
}

/// Whether `id` is on eve's curated shortlist (eve's `featured` option flag).
#[must_use]
pub fn is_featured_model(id: &str) -> bool {
    FEATURED_MODEL_IDS.contains(&id)
}

fn fallback_choice(id: &str, name: &str, provider: &str) -> ModelChoice {
    ModelChoice {
        id: id.to_string(),
        name: name.to_string(),
        provider: provider.to_string(),
        ..ModelChoice::default()
    }
}

/// eve's `FALLBACK_MODELS`: the static shortlist offered when the catalog is missing or yields
/// nothing. Capabilities stay unknown — there is no catalog to read them from.
#[must_use]
pub fn fallback_models() -> Vec<ModelChoice> {
    vec![
        fallback_choice(DEFAULT_AGENT_MODEL_ID, "GPT-5.6 Luna Fast", "OpenAI"),
        fallback_choice("anthropic/claude-opus-4.8", "Claude Opus 4.8", "Anthropic"),
        fallback_choice("openai/gpt-5.5", "GPT-5.5", "OpenAI"),
        fallback_choice("google/gemini-3.5", "Gemini 3.5", "Google"),
    ]
}

/// eve's `gatewayModelCapabilities`: capabilities for `model_id` from a fetched catalog, or
/// `None` when the catalog is unavailable or does not list the model — the picker then treats
/// capabilities as unknown.
#[must_use]
pub fn gateway_model_capabilities(
    catalog: Option<&[GatewayCatalogModel]>,
    model_id: Option<&str>,
) -> Option<ModelCapabilities> {
    let catalog = catalog?;
    let model_id = model_id?;
    let model = catalog.iter().find(|entry| entry.id == model_id)?;
    let reasoning = model
        .tags
        .as_ref()
        .is_some_and(|tags| tags.iter().any(|tag| tag == "reasoning"));
    let fast_mode = model
        .pricing
        .as_ref()
        .and_then(|pricing| pricing.service_tiers.as_ref())
        .is_some_and(|tiers| tiers.contains_key("priority"));
    Some(ModelCapabilities {
        reasoning,
        reasoning_levels: if reasoning {
            reasoning_levels_for_provider(model_id).to_vec()
        } else {
            Vec::new()
        },
        fast_mode,
    })
}

/// eve's `modelOptionsFromCatalog`, projected onto the picker's [`ModelChoice`] rows.
///
/// Keeps the default model and filters the rest to language models with the `web-search` tag.
/// The curated shortlist comes first in its own order, followed by the rest newest-first (ties
/// by label, then id; undated models sort after dated ones). Each row carries its capabilities
/// from the same catalog. Falls back to [`fallback_models`] when the catalog is missing or
/// yields nothing.
#[must_use]
pub fn model_choices_from_catalog(catalog: Option<&[GatewayCatalogModel]>) -> Vec<ModelChoice> {
    let Some(entries) = catalog else {
        return fallback_models();
    };
    let mut models: Vec<&GatewayCatalogModel> = entries
        .iter()
        .filter(|model| {
            model.model_type == "language"
                && (model.id == DEFAULT_AGENT_MODEL_ID
                    || model
                        .tags
                        .as_ref()
                        .is_some_and(|tags| tags.iter().any(|tag| tag == WEB_SEARCH_TAG)))
        })
        .collect();
    models.sort_by(|a, b| {
        featured_priority(&a.id)
            .cmp(&featured_priority(&b.id))
            .then_with(|| {
                let a_released = a.released.unwrap_or(f64::NEG_INFINITY);
                let b_released = b.released.unwrap_or(f64::NEG_INFINITY);
                b_released
                    .partial_cmp(&a_released)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| a.name.cmp(&b.name))
            .then_with(|| a.id.cmp(&b.id))
    });
    if models.is_empty() {
        return fallback_models();
    }
    models
        .into_iter()
        .map(|model| ModelChoice {
            id: model.id.clone(),
            name: model.name.clone(),
            provider: provider_label(provider_of(&model.id)),
            capabilities: gateway_model_capabilities(Some(entries), Some(&model.id)),
            ..ModelChoice::default()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model_picker::{ALL_REASONING_LEVELS, ReasoningEffort};
    use adam_model::gateway_models::GatewayCatalogPricing;

    /// eve `runModelFlow`: a helper connection's ids are offered as `prefix + id`, labelled by id.
    #[test]
    fn router_catalog_choices_keep_full_ids_and_separate_provider_names() {
        use adam_definitions::agent::ModelHelper;
        for (helper, prefix, label) in [
            (ModelHelper::Openrouter, "openrouter", "OpenRouter"),
            (ModelHelper::Tuara, "tuara", "Tuara"),
        ] {
            let choices = helper_model_choices(helper, &["openai/gpt-oss-120b".to_string()]);
            assert_eq!(choices[0].id, format!("{prefix}/openai/gpt-oss-120b"));
            assert_eq!(choices[0].name, "openai/gpt-oss-120b");
            assert_eq!(choices[0].provider, label);
        }
    }

    #[test]
    fn offers_helper_connection_models_with_their_prefix() {
        let choices = helper_model_choices(
            adam_definitions::agent::ModelHelper::Anthropic,
            &["claude-sonnet-5".to_string()],
        );
        assert_eq!(choices.len(), 1);
        assert_eq!(choices[0].id, "anthropic-api/claude-sonnet-5");
        assert_eq!(choices[0].name, "claude-sonnet-5");
        assert_eq!(choices[0].provider, "Anthropic");
        assert_eq!(choices[0].known_capabilities(), None);
    }

    fn entry(id: &str) -> GatewayCatalogModel {
        GatewayCatalogModel {
            id: id.to_string(),
            name: id.to_string(),
            model_type: "language".to_string(),
            owned_by: provider_of(id).to_string(),
            released: None,
            tags: None,
            pricing: None,
        }
    }

    fn tagged(id: &str, name: &str, released: Option<f64>, tags: &[&str]) -> GatewayCatalogModel {
        GatewayCatalogModel {
            name: name.to_string(),
            released,
            tags: Some(tags.iter().map(|tag| (*tag).to_string()).collect()),
            ..entry(id)
        }
    }

    /// eve's `select-model.test.ts` `CATALOG`.
    fn catalog() -> Vec<GatewayCatalogModel> {
        vec![
            tagged("zai/glm-4.6", "GLM 4.6", Some(300.0), &["web-search"]),
            tagged(
                "openai/gpt-5-mini",
                "GPT-5 mini",
                Some(200.0),
                &["web-search"],
            ),
            tagged(
                "openai/gpt-5.6-luna-fast",
                "GPT-5.6 Luna Fast",
                Some(100.0),
                &["reasoning"],
            ),
            // Filtered out: not a language model.
            GatewayCatalogModel {
                name: "DALL-E 3".into(),
                model_type: "image".into(),
                ..entry("openai/dall-e-3")
            },
            // Filtered out: missing the web-search tag.
            tagged("google/gemma-2", "Gemma 2", None, &[]),
        ]
    }

    fn ids(choices: &[ModelChoice]) -> Vec<&str> {
        choices.iter().map(|choice| choice.id.as_str()).collect()
    }

    #[test]
    fn filters_sorts_newest_first_behind_the_featured_lead_and_marks_the_shortlist() {
        let choices = model_choices_from_catalog(Some(&catalog()));
        assert_eq!(
            ids(&choices),
            vec![
                "openai/gpt-5.6-luna-fast",
                "zai/glm-4.6",
                "openai/gpt-5-mini"
            ]
        );
        let featured: Vec<&str> = choices
            .iter()
            .filter(|choice| is_featured_model(&choice.id))
            .map(|choice| choice.id.as_str())
            .collect();
        assert_eq!(featured, vec!["openai/gpt-5.6-luna-fast"]);
        assert_eq!(choices[0].provider, "OpenAI");
        assert_eq!(choices[1].provider, "Z.AI");
    }

    #[test]
    fn falls_back_to_the_static_shortlist_without_a_catalog_or_matches() {
        for catalog in [None, Some(Vec::new())] {
            let choices = model_choices_from_catalog(catalog.as_deref());
            let values = ids(&choices);
            assert!(values.contains(&DEFAULT_AGENT_MODEL_ID));
            assert!(values.contains(&"google/gemini-3.5"));
            assert!(choices.iter().all(|choice| choice.capabilities.is_none()));
        }
    }

    #[test]
    fn falls_back_to_the_static_shortlist_when_the_filtered_catalog_is_empty() {
        let catalog = vec![tagged("google/gemma-2", "Gemma 2", None, &[])];
        assert_eq!(
            ids(&model_choices_from_catalog(Some(&catalog))),
            ids(&fallback_models())
        );
    }

    #[test]
    fn orders_the_curated_shortlist_first() {
        let catalog = vec![
            tagged("zai/glm-4.6", "GLM 4.6", Some(300.0), &["web-search"]),
            tagged("openai/gpt-5.5", "GPT-5.5", Some(10.0), &["web-search"]),
            tagged(
                "anthropic/claude-opus-4.8",
                "Claude Opus 4.8",
                Some(20.0),
                &["web-search"],
            ),
            tagged(
                "openai/gpt-5.6-luna-fast",
                "GPT-5.6 Luna Fast",
                Some(1.0),
                &[],
            ),
        ];
        assert_eq!(
            ids(&model_choices_from_catalog(Some(&catalog))),
            vec![
                "openai/gpt-5.6-luna-fast",
                "anthropic/claude-opus-4.8",
                "openai/gpt-5.5",
                "zai/glm-4.6",
            ]
        );
    }

    #[test]
    fn sorts_undated_models_after_dated_models_with_deterministic_ties() {
        let catalog = vec![
            tagged("acme/undated", "Undated", None, &["web-search"]),
            tagged(
                "acme/zeta",
                "Same release Zeta",
                Some(100.0),
                &["web-search"],
            ),
            tagged(
                "acme/alpha",
                "Same release Alpha",
                Some(100.0),
                &["web-search"],
            ),
            tagged("acme/newer", "Newer", Some(200.0), &["web-search"]),
        ];
        assert_eq!(
            ids(&model_choices_from_catalog(Some(&catalog))),
            vec!["acme/newer", "acme/alpha", "acme/zeta", "acme/undated"]
        );
    }

    /// eve's `model-capabilities.test.ts` `CATALOG`.
    fn capability_catalog() -> Vec<GatewayCatalogModel> {
        let mut tiers = std::collections::BTreeMap::new();
        tiers.insert("priority".to_string(), serde_json::json!({}));
        tiers.insert("flex".to_string(), serde_json::json!({}));
        vec![
            GatewayCatalogModel {
                tags: Some(vec!["reasoning".into(), "web-search".into()]),
                pricing: Some(GatewayCatalogPricing {
                    service_tiers: Some(tiers),
                }),
                ..entry("openai/gpt-5.5")
            },
            GatewayCatalogModel {
                tags: Some(vec!["reasoning".into(), "web-search".into()]),
                ..entry("xai/grok-4.5")
            },
            GatewayCatalogModel {
                tags: Some(vec!["reasoning".into()]),
                ..entry("deepseek/deepseek-v4-pro")
            },
            GatewayCatalogModel {
                tags: Some(vec!["web-search".into()]),
                pricing: Some(GatewayCatalogPricing::default()),
                ..entry("xai/grok-4.20-non-reasoning")
            },
        ]
    }

    #[test]
    fn reads_reasoning_from_the_catalog_tag_and_fast_mode_from_the_priority_tier() {
        let catalog = capability_catalog();
        assert_eq!(
            gateway_model_capabilities(Some(&catalog), Some("openai/gpt-5.5")),
            Some(ModelCapabilities {
                reasoning: true,
                reasoning_levels: ALL_REASONING_LEVELS.to_vec(),
                fast_mode: true,
            })
        );
        assert_eq!(
            gateway_model_capabilities(Some(&catalog), Some("xai/grok-4.20-non-reasoning")),
            Some(ModelCapabilities {
                reasoning: false,
                reasoning_levels: Vec::new(),
                fast_mode: false,
            })
        );
    }

    #[test]
    fn narrows_reasoning_levels_per_provider_and_falls_back_to_the_common_core() {
        let catalog = capability_catalog();
        assert_eq!(
            gateway_model_capabilities(Some(&catalog), Some("xai/grok-4.5"))
                .map(|capabilities| capabilities.reasoning_levels),
            Some(vec![ReasoningEffort::Low, ReasoningEffort::High])
        );
        assert_eq!(
            gateway_model_capabilities(Some(&catalog), Some("deepseek/deepseek-v4-pro"))
                .map(|capabilities| capabilities.reasoning_levels),
            Some(vec![
                ReasoningEffort::None,
                ReasoningEffort::Low,
                ReasoningEffort::Medium,
                ReasoningEffort::High,
            ])
        );
    }

    #[test]
    fn returns_none_without_a_catalog_a_model_id_or_a_catalog_entry() {
        let catalog = capability_catalog();
        assert_eq!(
            gateway_model_capabilities(None, Some("openai/gpt-5.5")),
            None
        );
        assert_eq!(gateway_model_capabilities(Some(&catalog), None), None);
        assert_eq!(
            gateway_model_capabilities(Some(&catalog), Some("meta/llama-3.3-70b")),
            None
        );
    }

    #[test]
    fn a_fixed_catalog_resolves_to_what_it_was_given() {
        let fetch = fixed_model_catalog(Some(catalog()));
        let models = futures::executor::block_on(fetch()).expect("catalog");
        assert_eq!(models.len(), catalog().len());
        assert!(futures::executor::block_on(fixed_model_catalog(None)()).is_none());
    }
}
