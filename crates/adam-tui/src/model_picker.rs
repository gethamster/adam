//! Port of eve's `cli/dev/tui/model-picker.ts`: the `/model` picker's state machine.
//!
//! The request/result types below are the real seam `setup_flow`, `runner` and `setup_commands`
//! program against — not placeholders. [`crate::terminal_renderer`] holds a live
//! `crate::tui_prompter::TuiPrompter` and exposes it as its `setup_flow()`, so a
//! [`ModelSettingsRequest`] issued through [`crate::setup_flow::SetupFlowRenderer::read_model_picker`]
//! really does park on it. What is still missing (a real gap, not this file's concern) is the
//! terminal paint/key-handling code that would read that parked request and answer it from a key
//! press — `terminal_renderer.rs`'s paint loop has no picker-rendering path yet, so a live
//! `/model` invocation would park forever rather than show a picker. See this crate's SetupBridge
//! wiring report for the full accounting.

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
}

/// The reasoning effort levels the picker offers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReasoningEffort {
    /// No reasoning.
    #[default]
    None,
    /// Low effort.
    Low,
    /// Medium effort.
    Medium,
    /// High effort.
    High,
}

impl ReasoningEffort {
    /// The spelling written into `agent.rs`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }
}

/// What `/model` was asked to pick (eve's `ModelSettingsRequest`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelSettingsRequest {
    /// The models to offer, in catalog order.
    pub models: Vec<ModelChoice>,
    /// The currently configured model id.
    pub current_model: Option<String>,
    /// The currently configured reasoning effort.
    pub current_reasoning: ReasoningEffort,
    /// Whether Fast mode is currently on.
    pub current_fast: bool,
    /// A model id typed as `/model <argument>`, which preselects and may skip the list.
    pub preselect: Option<String>,
}

/// What `/model` produced (eve's `ModelSettingsResult`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelSettingsResult {
    /// The chosen model id.
    pub model: String,
    /// The chosen reasoning effort.
    pub reasoning: ReasoningEffort,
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
    request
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
        .collect()
}

/// Builds the rows the reasoning page shows for `model`.
#[must_use]
pub fn reasoning_options(model: &ModelChoice) -> Vec<SetupPanelOption> {
    if !model.supports_reasoning {
        return Vec::new();
    }
    [
        (ReasoningEffort::None, "Off"),
        (ReasoningEffort::Low, "Low"),
        (ReasoningEffort::Medium, "Medium"),
        (ReasoningEffort::High, "High"),
    ]
    .into_iter()
    .map(|(effort, label)| SetupPanelOption::new(effort.as_str(), label))
    .collect()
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
        assert_eq!(
            reasoning_options(&ModelChoice {
                supports_reasoning: true,
                ..ModelChoice::default()
            })
            .len(),
            4
        );
    }
}
