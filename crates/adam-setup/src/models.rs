//! adam's model catalog for setup-time pickers (eve `setup/gateway-models.ts`).
//!
//! eve fetches the live AI Gateway catalog through the (required) Vercel CLI
//! (`vercel curl .../v1/models`). adam already ships a model catalog
//! (`adam_model`/`adam-compiler`'s built-in model table) reachable without
//! network I/O or a CLI, so this module is a small static table instead of an
//! HTTP call — the ids mirror `adam-compiler`'s `catalog/models.toml` (not
//! imported directly: `adam-setup` does not depend on `adam-compiler`, and the
//! brief forbids adding a new dependency), and `provider`/`tags`/pricing-tier
//! flags are curated to drive [`crate::boxes::select_model`] and
//! [`crate::boxes::model_capabilities`] the way the fetched catalog drove
//! eve's.
//!
//! adapted (Vercel CLI User-Agent identification; adam's catalog needs no
//! network round trip to fetch, so there is no request to attach a header
//! to): "identifies eve on the Vercel-authenticated catalog request".

use std::collections::HashSet;

/// One entry in adam's built-in model catalog (eve `GatewayCatalogModel`,
/// narrowed to the fields the setup pickers use).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogModel {
    /// `provider/model` id, exactly as authored in `agent!`.
    pub id: &'static str,
    pub name: &'static str,
    pub provider: &'static str,
    /// `"language"`/etc; every built-in entry is a language model.
    pub kind: &'static str,
    pub tags: &'static [&'static str],
    /// Relative release order, newest first; used only for sorting.
    pub released: i64,
    /// Whether adam's gateway prices a `priority` service tier for this model.
    pub fast_mode: bool,
}

/// The default model a fresh agent scaffolds with
/// ([`adam_definitions::agent::DEFAULT_AGENT_MODEL_ID`]).
pub const DEFAULT_AGENT_MODEL_ID: &str = adam_definitions::agent::DEFAULT_AGENT_MODEL_ID;

macro_rules! model {
    ($id:literal, $name:literal, $provider:literal, $released:literal, [$($tag:literal),* $(,)?], $fast:literal) => {
        CatalogModel {
            id: $id,
            name: $name,
            provider: $provider,
            kind: "language",
            tags: &[$($tag),*],
            released: $released,
            fast_mode: $fast,
        }
    };
}

/// adam's built-in model catalog, newest first within each provider.
pub const BUILTIN_CATALOG: &[CatalogModel] = &[
    model!(
        "openai/gpt-5.6-luna-fast",
        "GPT-5.6 Luna Fast",
        "openai",
        11,
        ["web-search", "reasoning"],
        true
    ),
    model!(
        "openai/gpt-5.6-luna",
        "GPT-5.6 Luna",
        "openai",
        10,
        ["web-search", "reasoning"],
        true
    ),
    model!(
        "openai/gpt-5.6",
        "GPT-5.6",
        "openai",
        9,
        ["web-search", "reasoning"],
        true
    ),
    model!(
        "openai/gpt-5.5",
        "GPT-5.5",
        "openai",
        8,
        ["web-search", "reasoning"],
        true
    ),
    model!(
        "openai/gpt-5.4",
        "GPT-5.4",
        "openai",
        7,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "openai/gpt-5.4-mini",
        "GPT-5.4 Mini",
        "openai",
        6,
        ["web-search"],
        false
    ),
    model!(
        "anthropic/claude-opus-5",
        "Claude Opus 5",
        "anthropic",
        12,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "anthropic/claude-opus-4.7",
        "Claude Opus 4.7",
        "anthropic",
        5,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "anthropic/claude-sonnet-5",
        "Claude Sonnet 5",
        "anthropic",
        13,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "anthropic/claude-sonnet-4.5",
        "Claude Sonnet 4.5",
        "anthropic",
        4,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "anthropic/claude-haiku-4.5",
        "Claude Haiku 4.5",
        "anthropic",
        3,
        ["web-search"],
        false
    ),
    model!(
        "google/gemini-3-pro",
        "Gemini 3 Pro",
        "google",
        14,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "google/gemini-2.5-pro",
        "Gemini 2.5 Pro",
        "google",
        2,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "google/gemini-2.5-flash",
        "Gemini 2.5 Flash",
        "google",
        1,
        ["web-search"],
        false
    ),
    model!(
        "xai/grok-4",
        "Grok 4",
        "xai",
        0,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "deepseek/deepseek-v3.2",
        "DeepSeek V3.2",
        "deepseek",
        0,
        ["web-search", "reasoning"],
        false
    ),
    model!(
        "meta/llama-4-maverick",
        "Llama 4 Maverick",
        "meta",
        0,
        ["web-search"],
        false
    ),
];

/// Brand capitalizations first-letter uppercasing cannot produce (eve
/// `PROVIDER_BRANDS`).
const PROVIDER_BRANDS: &[(&str, &str)] = &[
    ("openai", "OpenAI"),
    ("zai", "Z.AI"),
    ("xai", "xAI"),
    ("deepseek", "DeepSeek"),
    ("moonshotai", "Moonshot AI"),
];

/// The display label for a provider slug (eve `providerLabel`).
pub fn provider_label(provider: &str) -> String {
    if provider.is_empty() {
        return String::new();
    }
    if let Some((_, brand)) = PROVIDER_BRANDS.iter().find(|(slug, _)| *slug == provider) {
        return (*brand).to_string();
    }
    let mut chars = provider.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

/// Looks up one catalog entry by id.
pub fn find_model(id: &str) -> Option<&'static CatalogModel> {
    BUILTIN_CATALOG.iter().find(|model| model.id == id)
}

/// Known catalog ids, for validating a `--model` flag before scaffolding
/// without a network round trip (eve `fetchGatewayModelIds`, whose Vercel CLI
/// fetch adam replaces with this offline lookup — always `Some`, since the
/// built-in table needs no network to be unreachable).
pub fn fetch_gateway_model_ids() -> Option<HashSet<String>> {
    Some(
        BUILTIN_CATALOG
            .iter()
            .map(|model| model.id.to_string())
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_built_in_model_has_a_provider_prefixed_id() {
        for model in BUILTIN_CATALOG {
            assert!(
                model.id.starts_with(&format!("{}/", model.provider)),
                "{}",
                model.id
            );
        }
    }

    #[test]
    fn labels_known_provider_brands_and_capitalizes_the_rest() {
        assert_eq!(provider_label("openai"), "OpenAI");
        assert_eq!(provider_label("xai"), "xAI");
        assert_eq!(provider_label("zai"), "Z.AI");
        assert_eq!(provider_label("anthropic"), "Anthropic");
        assert_eq!(provider_label(""), "");
    }

    #[test]
    fn identifies_adam_on_the_offline_catalog_lookup() {
        let ids = fetch_gateway_model_ids().expect("a catalog");
        assert!(ids.contains(DEFAULT_AGENT_MODEL_ID));
        assert!(find_model(DEFAULT_AGENT_MODEL_ID).is_some());
        assert!(find_model("nonexistent/model").is_none());
    }
}
