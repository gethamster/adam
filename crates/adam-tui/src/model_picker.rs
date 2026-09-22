//! Port of eve's `cli/dev/tui/model-picker.ts` (and the capability model it reads,
//! `setup/boxes/model-capabilities.ts`): the `/model` picker's request/result types and row
//! builders. `crate::setup_flow_pump` owns the page state machine and paints it.
//!
//! Two eve distinctions this module carries explicitly:
//!
//! - **Provider default vs an explicit effort.** eve's draft reasoning is
//!   `"default" | ReasoningLevel`, where `"default"` removes the authored setting and `"none"` is
//!   an explicit "no reasoning" level. [`ReasoningSetting`] is that union.
//! - **Unknown vs known capabilities.** eve's `capabilitiesFor` returns `undefined` when the
//!   catalog does not list a model, and the picker then only offers to keep or clear what is
//!   already authored. [`ModelSettingsRequest::capabilities_for`] returns `None` in that case and
//!   `Some` (possibly with nothing supported) when the model's capabilities are known.

use crate::setup_panel::SetupPanelOption;

/// A model the picker can offer, projected from `adam-model`'s catalog.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelChoice {
    /// The canonical `provider/model` id.
    pub id: String,
    /// The display name.
    pub name: String,
    /// The provider's display name.
    pub provider: String,
    /// The context window, in tokens.
    pub context_window_tokens: Option<u64>,
    /// Whether the model supports a reasoning effort setting.
    pub supports_reasoning: bool,
    /// Whether the gateway's priority ("fast") tier is available for it.
    pub supports_fast: bool,
    /// What the catalog says the model supports (eve's `GatewayModelCapabilities`). `None` with
    /// both `supports_*` flags false means unknown — the catalog has no entry for it; setting
    /// either flag without this derives known capabilities from them (see
    /// [`ModelChoice::known_capabilities`]).
    pub capabilities: Option<ModelCapabilities>,
}

impl ModelChoice {
    /// This model's capabilities, `None` when they are unknown.
    ///
    /// An explicit [`ModelChoice::capabilities`] wins; otherwise the older `supports_reasoning`/
    /// `supports_fast` flags, when either is set, count as known capabilities with the
    /// provider's reasoning levels ([`reasoning_levels_for_provider`]).
    #[must_use]
    pub fn known_capabilities(&self) -> Option<ModelCapabilities> {
        if let Some(capabilities) = &self.capabilities {
            return Some(capabilities.clone());
        }
        if !self.supports_reasoning && !self.supports_fast {
            return None;
        }
        Some(ModelCapabilities {
            reasoning: self.supports_reasoning,
            reasoning_levels: if self.supports_reasoning {
                reasoning_levels_for_provider(&self.id).to_vec()
            } else {
                Vec::new()
            },
            fast_mode: self.supports_fast,
        })
    }
}

/// What the AI Gateway catalog says a model supports (eve's `GatewayModelCapabilities`),
/// resolved before the picker paints so unsupported controls never present as available.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelCapabilities {
    /// Whether the model advertises adjustable reasoning (the `reasoning` catalog tag).
    pub reasoning: bool,
    /// Effort levels worth offering; empty when reasoning is unsupported.
    pub reasoning_levels: Vec<ReasoningEffort>,
    /// Whether the Gateway prices a `priority` service tier (Fast mode) for the model.
    pub fast_mode: bool,
}

/// Every effort level an agent can author (eve's `ALL_REASONING_LEVELS`).
pub const ALL_REASONING_LEVELS: [ReasoningEffort; 6] = [
    ReasoningEffort::None,
    ReasoningEffort::Minimal,
    ReasoningEffort::Low,
    ReasoningEffort::Medium,
    ReasoningEffort::High,
    ReasoningEffort::XHigh,
];

const DEFAULT_REASONING_LEVELS: [ReasoningEffort; 4] = [
    ReasoningEffort::None,
    ReasoningEffort::Low,
    ReasoningEffort::Medium,
    ReasoningEffort::High,
];

/// eve's `REASONING_LEVELS_BY_PROVIDER`: a best-effort read of the levels each provider's API
/// accepts, keyed on the `provider/` prefix of `model_id`; unknown reasoning-capable providers
/// get the common core every provider maps.
#[must_use]
pub fn reasoning_levels_for_provider(model_id: &str) -> &'static [ReasoningEffort] {
    match model_id.split('/').next().unwrap_or_default() {
        "anthropic" | "openai" => &ALL_REASONING_LEVELS,
        "google" => &DEFAULT_REASONING_LEVELS,
        "xai" => &[ReasoningEffort::Low, ReasoningEffort::High],
        _ => &DEFAULT_REASONING_LEVELS,
    }
}

/// A concrete reasoning effort level (eve's `ReasoningLevel`) — every choice except the provider
/// default, which is [`ReasoningSetting::ProviderDefault`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReasoningEffort {
    /// Explicitly no reasoning.
    #[default]
    None,
    /// The least thinking.
    Minimal,
    /// Low effort.
    Low,
    /// Medium effort.
    Medium,
    /// High effort.
    High,
    /// The most thinking.
    XHigh,
}

impl ReasoningEffort {
    /// The spelling written into `agent.rs`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
        }
    }

    /// Parses [`ReasoningEffort::as_str`]'s spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        ALL_REASONING_LEVELS
            .into_iter()
            .find(|level| level.as_str() == value)
    }

    /// eve's `REASONING_COPY` label.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::None => "None",
            Self::Minimal => "Minimal",
            Self::Low => "Low",
            Self::Medium => "Medium",
            Self::High => "High",
            Self::XHigh => "Extra high",
        }
    }

    /// eve's `REASONING_COPY` hint.
    #[must_use]
    pub fn hint(self) -> &'static str {
        match self {
            Self::None => "No reasoning",
            Self::Minimal => "The least thinking",
            Self::Low => "Less thinking, quicker answers",
            Self::Medium => "Balance thinking and response time",
            Self::High => "More thinking for harder tasks",
            Self::XHigh => "The most thinking, slower answers",
        }
    }
}

/// The picker's reasoning choice (eve's `"default" | ReasoningLevel`): the provider default —
/// no authored setting — or an explicit level, including an explicit
/// [`ReasoningEffort::None`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ReasoningSetting {
    /// Use the model's default reasoning; applying it removes the authored setting.
    #[default]
    ProviderDefault,
    /// An explicit effort level.
    Level(ReasoningEffort),
}

impl ReasoningSetting {
    /// The row value the reasoning page uses (`default` or the level's spelling).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ProviderDefault => "default",
            Self::Level(level) => level.as_str(),
        }
    }

    /// Parses [`ReasoningSetting::as_str`]'s spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        if value == "default" {
            return Some(Self::ProviderDefault);
        }
        ReasoningEffort::parse(value).map(Self::Level)
    }

    /// The explicit level, `None` for the provider default (eve's `reasoning: ReasoningLevel |
    /// null`).
    #[must_use]
    pub fn level(self) -> Option<ReasoningEffort> {
        match self {
            Self::ProviderDefault => None,
            Self::Level(level) => Some(level),
        }
    }
}

impl From<ReasoningEffort> for ReasoningSetting {
    fn from(level: ReasoningEffort) -> Self {
        Self::Level(level)
    }
}

/// Whether `/model` may rewrite the model at all (eve's `ModelSettingsRequest.model`
/// discriminant). A source-backed SDK call (`gateway(...)`, `anthropic(...)`) is not a string
/// literal the source editor can rewrite, so the picker shows it as a single, uneditable row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ModelKind {
    /// The model page offers the real catalog and can be changed.
    #[default]
    Pick,
    /// The model page shows one informational row; only later pages (if any) are live.
    Fixed {
        /// Why it can't be changed, shown under the row.
        reason: String,
    },
}

/// The Gateway service tier an agent's config authors (eve's `GatewayServiceTierState.kind`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ServiceTierKind {
    /// Ordinary throughput.
    #[default]
    Standard,
    /// The Gateway's priority ("fast") tier.
    Priority,
    /// An authored tier string `/model` doesn't recognize and must leave alone — the speed page
    /// never shows, since offering Standard/Fast would silently discard it.
    Custom,
}

/// What `/model` was asked to pick (eve's `ModelSettingsRequest`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelSettingsRequest {
    /// The models to offer, in catalog order.
    pub models: Vec<ModelChoice>,
    /// The currently configured model id.
    pub current_model: Option<String>,
    /// The authored reasoning setting; [`ReasoningSetting::ProviderDefault`] when none is
    /// authored (eve's `reasoning: null`).
    pub current_reasoning: ReasoningSetting,
    /// Whether Fast mode is currently on.
    pub current_fast: bool,
    /// A model id typed as `/model <argument>`, which preselects and may skip the list.
    pub preselect: Option<String>,
    /// Whether the model page is a real catalog pick or a fixed, informational row.
    pub model_kind: ModelKind,
    /// The authored Gateway service tier.
    pub service_tier: ServiceTierKind,
    /// True for a direct external provider, where Gateway tiers (and so the speed page) don't
    /// apply.
    pub external_routing: bool,
    /// Whether the agent config object can carry reasoning/tier edits at all. `false` stops the
    /// picker after the model page, same as eve's `nextStep` returning `undefined` unconditionally.
    pub settings_editable: bool,
}

impl ModelSettingsRequest {
    /// eve's `capabilitiesFor`: the capability lookup over the already-fetched catalog. `None`
    /// means unknown — no model id, a model the catalog does not list, or a listed model without
    /// capability data — and the picker then only offers to keep or clear authored settings.
    #[must_use]
    pub fn capabilities_for(&self, model_id: Option<&str>) -> Option<ModelCapabilities> {
        let model_id = model_id?;
        self.models
            .iter()
            .find(|model| model.id == model_id)
            .and_then(ModelChoice::known_capabilities)
    }

    /// Whether the authored Gateway tier is `priority` (Fast mode on).
    #[must_use]
    pub fn authored_priority(&self) -> bool {
        self.current_fast || self.service_tier == ServiceTierKind::Priority
    }
}

/// What `/model` produced (eve's `ModelSettingsResult`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelSettingsResult {
    /// The chosen model id.
    pub model: String,
    /// The chosen reasoning setting; [`ReasoningSetting::ProviderDefault`] removes it.
    pub reasoning: ReasoningSetting,
    /// Whether Fast mode is on.
    pub fast: bool,
}

/// Which page of the picker is showing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelPickerPhase {
    /// Choosing the model.
    #[default]
    Model,
    /// Choosing the reasoning effort.
    Reasoning,
    /// Choosing the speed tier.
    Speed,
}

/// Builds the rows the model page shows for `request`.
#[must_use]
pub fn model_options(request: &ModelSettingsRequest) -> Vec<SetupPanelOption> {
    if let ModelKind::Fixed { reason } = &request.model_kind {
        let label = request
            .current_model
            .clone()
            .unwrap_or_else(|| "Configured in agent.ts".to_string());
        let mut option = SetupPanelOption::new("fixed", label);
        option.hint = Some(reason.clone());
        return vec![option];
    }
    let mut options: Vec<SetupPanelOption> = request
        .models
        .iter()
        .map(|model| {
            let mut option = SetupPanelOption::new(model.id.clone(), model.name.clone());
            option.hint = Some(model.provider.clone());
            if request.current_model.as_deref() == Some(model.id.as_str()) {
                option.badge = Some("current".to_string());
            }
            option
        })
        .collect();
    // eve's `modelOptions`: a saved model can outlive its catalog listing; Enter must not
    // silently replace it.
    if let Some(current) = &request.current_model
        && !request.models.iter().any(|model| &model.id == current)
    {
        options.insert(
            0,
            SetupPanelOption::new(current.clone(), current.clone()).with_hint("Current model"),
        );
    }
    options
}

/// Builds the rows the reasoning page shows for `model` when its capabilities are known: the
/// provider-default row followed by the levels it supports. Empty when reasoning is unsupported
/// or unknown (the pump then consults [`reasoning_options_for`] with eve's authored-level
/// fallback instead).
#[must_use]
pub fn reasoning_options(model: &ModelChoice) -> Vec<SetupPanelOption> {
    match model.known_capabilities() {
        Some(capabilities) if capabilities.reasoning => {
            reasoning_options_for(&capabilities.reasoning_levels)
        }
        _ => Vec::new(),
    }
}

/// eve's `REASONING_OPTIONS` filtered to `levels`: the `Provider default` row, then each offered
/// level in canonical order. Empty when `levels` is (the reasoning page is skipped then).
#[must_use]
pub fn reasoning_options_for(levels: &[ReasoningEffort]) -> Vec<SetupPanelOption> {
    if levels.is_empty() {
        return Vec::new();
    }
    let mut options = vec![
        SetupPanelOption::new(
            ReasoningSetting::ProviderDefault.as_str(),
            "Provider default",
        )
        .with_hint("Use the model's default reasoning"),
    ];
    options.extend(
        ALL_REASONING_LEVELS
            .into_iter()
            .filter(|level| levels.contains(level))
            .map(|level| {
                SetupPanelOption::new(level.as_str(), level.label()).with_hint(level.hint())
            }),
    );
    options
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_current_model_is_badged() {
        let request = ModelSettingsRequest {
            models: vec![
                ModelChoice {
                    id: "openai/gpt-5".into(),
                    name: "GPT-5".into(),
                    provider: "OpenAI".into(),
                    ..ModelChoice::default()
                },
                ModelChoice {
                    id: "anthropic/claude".into(),
                    name: "Claude".into(),
                    provider: "Anthropic".into(),
                    ..ModelChoice::default()
                },
            ],
            current_model: Some("anthropic/claude".into()),
            ..ModelSettingsRequest::default()
        };
        let options = model_options(&request);
        assert_eq!(options[0].badge, None);
        assert_eq!(options[1].badge.as_deref(), Some("current"));
    }

    #[test]
    fn models_without_reasoning_have_no_reasoning_page() {
        assert!(reasoning_options(&ModelChoice::default()).is_empty());
        // Provider default + the common core for an unrecognised provider.
        assert_eq!(
            reasoning_options(&ModelChoice {
                supports_reasoning: true,
                ..ModelChoice::default()
            })
            .len(),
            5
        );
    }

    #[test]
    fn the_reasoning_page_leads_with_the_provider_default_row() {
        let options = reasoning_options(&ModelChoice {
            id: "openai/gpt-5".into(),
            supports_reasoning: true,
            ..ModelChoice::default()
        });
        let values: Vec<&str> = options.iter().map(|option| option.value.as_str()).collect();
        assert_eq!(
            values,
            [
                "default", "none", "minimal", "low", "medium", "high", "xhigh"
            ]
        );
        assert_eq!(options[0].label, "Provider default");
        assert_eq!(options[1].label, "None");
    }

    #[test]
    fn provider_default_and_explicit_none_are_distinct_settings() {
        assert_ne!(
            ReasoningSetting::ProviderDefault,
            ReasoningSetting::Level(ReasoningEffort::None)
        );
        assert_eq!(
            ReasoningSetting::parse("default"),
            Some(ReasoningSetting::ProviderDefault)
        );
        assert_eq!(
            ReasoningSetting::parse("none"),
            Some(ReasoningSetting::Level(ReasoningEffort::None))
        );
        assert_eq!(ReasoningSetting::ProviderDefault.level(), None);
        assert_eq!(
            ReasoningSetting::default(),
            ReasoningSetting::ProviderDefault
        );
    }

    /// eve's `gatewayModelCapabilities`: per-provider level tables.
    #[test]
    fn reasoning_levels_follow_the_provider() {
        assert_eq!(reasoning_levels_for_provider("anthropic/claude").len(), 6);
        assert_eq!(
            reasoning_levels_for_provider("xai/grok"),
            [ReasoningEffort::Low, ReasoningEffort::High]
        );
        assert_eq!(
            reasoning_levels_for_provider("mistral/large"),
            DEFAULT_REASONING_LEVELS
        );
    }

    #[test]
    fn capabilities_for_distinguishes_unknown_from_known() {
        let request = ModelSettingsRequest {
            models: vec![
                ModelChoice {
                    id: "listed/none".into(),
                    capabilities: Some(ModelCapabilities::default()),
                    ..ModelChoice::default()
                },
                ModelChoice {
                    id: "listed/unknown".into(),
                    ..ModelChoice::default()
                },
            ],
            ..ModelSettingsRequest::default()
        };
        assert_eq!(
            request.capabilities_for(Some("listed/none")),
            Some(ModelCapabilities::default())
        );
        assert_eq!(request.capabilities_for(Some("listed/unknown")), None);
        assert_eq!(request.capabilities_for(Some("unlisted/model")), None);
        assert_eq!(request.capabilities_for(None), None);
    }

    #[test]
    fn a_current_model_missing_from_the_catalog_is_kept_as_the_first_row() {
        let request = ModelSettingsRequest {
            models: vec![ModelChoice {
                id: "openai/gpt-5".into(),
                name: "GPT-5".into(),
                ..ModelChoice::default()
            }],
            current_model: Some("acme/legacy".into()),
            ..ModelSettingsRequest::default()
        };
        let options = model_options(&request);
        assert_eq!(options[0].value, "acme/legacy");
        assert_eq!(options[0].hint.as_deref(), Some("Current model"));
        assert_eq!(options.len(), 2);
    }
}
