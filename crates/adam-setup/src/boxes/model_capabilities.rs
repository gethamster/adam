//! What a model supports, resolved before the model menu paints so
//! unsupported controls never present as available (eve
//! `setup/boxes/model-capabilities.ts`).

use crate::models::{BUILTIN_CATALOG, CatalogModel};

/// A concrete reasoning-effort level — every choice except the provider
/// default (eve `ReasoningLevel`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReasoningLevel {
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
}

impl ReasoningLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
        }
    }
}

/// Every effort level adam can author, offered when capabilities are unknown
/// (eve `ALL_REASONING_LEVELS`).
pub const ALL_REASONING_LEVELS: &[ReasoningLevel] = &[
    ReasoningLevel::None,
    ReasoningLevel::Minimal,
    ReasoningLevel::Low,
    ReasoningLevel::Medium,
    ReasoningLevel::High,
    ReasoningLevel::Xhigh,
];

const GOOGLE_REASONING_LEVELS: &[ReasoningLevel] = &[
    ReasoningLevel::None,
    ReasoningLevel::Low,
    ReasoningLevel::Medium,
    ReasoningLevel::High,
];

const XAI_REASONING_LEVELS: &[ReasoningLevel] = &[ReasoningLevel::Low, ReasoningLevel::High];

const DEFAULT_REASONING_LEVELS: &[ReasoningLevel] = &[
    ReasoningLevel::None,
    ReasoningLevel::Low,
    ReasoningLevel::Medium,
    ReasoningLevel::High,
];

/// The catalog's reasoning-level offering for one provider (eve
/// `REASONING_LEVELS_BY_PROVIDER`).
fn reasoning_levels_for_provider(provider: &str) -> &'static [ReasoningLevel] {
    match provider {
        "anthropic" | "openai" => ALL_REASONING_LEVELS,
        "google" => GOOGLE_REASONING_LEVELS,
        "xai" => XAI_REASONING_LEVELS,
        _ => DEFAULT_REASONING_LEVELS,
    }
}

/// What the catalog says a model supports (eve `GatewayModelCapabilities`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelCapabilities {
    /// Whether the model advertises adjustable reasoning (the catalog's
    /// `reasoning` tag).
    pub reasoning: bool,
    /// Effort levels worth offering; empty when reasoning is unsupported.
    pub reasoning_levels: Vec<ReasoningLevel>,
    /// Whether the gateway prices a `priority` service tier (Fast mode).
    pub fast_mode: bool,
}

/// Capabilities for `model_id`, or `None` when the catalog does not list the
/// model — the caller then treats every control as potentially available
/// (eve `gatewayModelCapabilities`).
pub fn model_capabilities(model_id: Option<&str>) -> Option<ModelCapabilities> {
    let model_id = model_id?;
    let model: &CatalogModel = BUILTIN_CATALOG.iter().find(|m| m.id == model_id)?;
    let reasoning = model.tags.contains(&"reasoning");
    Some(ModelCapabilities {
        reasoning,
        reasoning_levels: if reasoning {
            reasoning_levels_for_provider(model.provider).to_vec()
        } else {
            Vec::new()
        },
        fast_mode: model.fast_mode,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_reasoning_from_the_catalog_tag_and_fast_mode_from_the_priority_tier() {
        let capabilities =
            model_capabilities(Some("openai/gpt-5.6-luna-fast")).expect("capabilities");
        assert!(capabilities.reasoning);
        assert_eq!(capabilities.reasoning_levels, ALL_REASONING_LEVELS.to_vec());
        assert!(capabilities.fast_mode);

        let no_reasoning = model_capabilities(Some("meta/llama-4-maverick")).expect("entry");
        assert!(!no_reasoning.reasoning);
        assert!(no_reasoning.reasoning_levels.is_empty());
        assert!(!no_reasoning.fast_mode);
    }

    #[test]
    fn narrows_reasoning_levels_per_provider_and_falls_back_to_the_common_core() {
        assert_eq!(
            model_capabilities(Some("xai/grok-4"))
                .expect("entry")
                .reasoning_levels,
            XAI_REASONING_LEVELS.to_vec()
        );
        assert_eq!(
            model_capabilities(Some("deepseek/deepseek-v3.2"))
                .expect("entry")
                .reasoning_levels,
            DEFAULT_REASONING_LEVELS.to_vec()
        );
    }

    #[test]
    fn returns_none_without_a_model_id_or_a_catalog_entry() {
        assert!(model_capabilities(None).is_none());
        assert!(model_capabilities(Some("meta/llama-3.3-70b")).is_none());
    }
}
