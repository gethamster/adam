//! THE MODEL FLOW behind the dev TUI's `/model` menu (eve
//! `setup/flows/model.ts`).
//!
//! eve's version reads the compiled runtime state (`inspectApplication`),
//! resolves eve's model-helper prefixes (`chatgpt/…`), classifies routing,
//! and reads/writes a Gateway service tier — all machinery that lives across
//! several eve-internal modules this crate does not port (`model-helper.ts`,
//! `classify-model-routing.ts`, `gateway-service-tier.ts`,
//! `inspect-application.ts`; none are in this brief's file list, and none
//! are dependencies of `adam-setup`). What *is* ported, in full, is the
//! flow's shape: load the current model, offer a picker built from
//! [`crate::boxes::select_model`]'s catalog options with
//! [`crate::boxes::model_capabilities`] driving which reasoning/fast-mode
//! controls the picker can even show, and apply one completed draft through
//! [`crate::flows::model_source_change::ModelSourceChange`] — the seam that
//! stands in for eve's `changeAgentModelSettings`.

use async_trait::async_trait;

use crate::boxes::model_capabilities::{ReasoningLevel, model_capabilities};
use crate::boxes::select_model::model_options;
use crate::flows::model_source_change::{
    AgentModelSettingsPatch, ModelSourceChange, PatchField, format_apply_model_settings_outcome,
};
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// What `/model` can offer for the model row: a picker over the catalog, or
/// a fixed, unrewritable value with the reason why (eve
/// `ModelSettingsRequest["model"]`).
#[derive(Debug, Clone, PartialEq)]
pub enum ModelPickerKind {
    Pick {
        options: Vec<crate::ask::SelectOption>,
        current: Option<String>,
    },
    Fixed {
        current: Option<String>,
        reason: String,
    },
}

/// The model picker inputs, resolved before it opens (eve
/// `ModelSettingsRequest`).
#[derive(Debug, Clone, PartialEq)]
pub struct ModelSettingsRequest {
    pub model: ModelPickerKind,
    /// Authored reasoning effort; `None` means the provider default.
    pub reasoning: Option<ReasoningLevel>,
    /// Authored Gateway "Fast mode" (`priority` service tier).
    pub fast_mode: bool,
    /// Whether the picker should even offer reasoning/fast-mode controls
    /// for the current selection.
    pub reasoning_offered: bool,
    pub fast_mode_offered: bool,
}

/// A completed model or setting selection (eve `ModelSettingsResult`). Each
/// field is present only when it differs from the authored value; `Some(None)`
/// for `reasoning` and `Some(false)` for `fast_mode` mean "remove the
/// setting."
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ModelSettingsResult {
    pub model: Option<String>,
    pub reasoning: Option<Option<ReasoningLevel>>,
    pub fast_mode: Option<bool>,
}

/// Renderer-owned model picker; only an interactive caller implements it
/// (eve `ModelSettingsPicker`).
#[async_trait]
pub trait ModelSettingsPicker: Send + Sync {
    async fn pick(
        &self,
        request: &ModelSettingsRequest,
    ) -> SetupResult<Option<ModelSettingsResult>>;
}

/// Outcome of the model flow (eve `ModelFlowResult`, minus the
/// `providerSelection` field a provider sub-flow would add — that flow is
/// [`crate::flows::provider::run_provider_flow`], invoked separately).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelFlowResult {
    Cancelled,
    Done {
        /// Whether authored source actually changed.
        access_changed: bool,
        /// The last apply line, when the model was changed this session.
        model_message: Option<String>,
    },
}

/// THE MODEL FLOW: reads the currently authored model, opens the picker, and
/// applies one completed draft.
pub async fn run_model_flow(
    app_root: &str,
    source_change: &dyn ModelSourceChange,
    picker: &dyn ModelSettingsPicker,
    signal: &Signal,
) -> SetupResult<ModelFlowResult> {
    signal.throw_if_aborted()?;
    let current = source_change
        .read_authored_model_selection(app_root)
        .await?;
    let capabilities = model_capabilities(current.as_deref());
    let request = ModelSettingsRequest {
        model: ModelPickerKind::Pick {
            options: model_options(),
            current: current.clone(),
        },
        reasoning: None,
        fast_mode: capabilities.as_ref().is_some_and(|c| c.fast_mode),
        reasoning_offered: capabilities.as_ref().is_some_and(|c| c.reasoning),
        fast_mode_offered: capabilities.as_ref().is_some_and(|c| c.fast_mode),
    };

    let Some(result) = picker.pick(&request).await? else {
        return Ok(ModelFlowResult::Cancelled);
    };
    signal.throw_if_aborted()?;

    let patch = AgentModelSettingsPatch {
        model: result
            .model
            .map(PatchField::Set)
            .unwrap_or(PatchField::Keep),
        reasoning: match result.reasoning {
            None => PatchField::Keep,
            Some(None) => PatchField::Remove,
            Some(Some(level)) => PatchField::Set(level),
        },
        gateway_service_tier: match result.fast_mode {
            None => PatchField::Keep,
            Some(false) => PatchField::Remove,
            Some(true) => PatchField::Set(()),
        },
    };
    let outcome = source_change
        .update_model_settings(app_root, &patch)
        .await?;
    let access_changed = matches!(
        outcome,
        crate::flows::model_source_change::ApplyModelSettingsOutcome::Changed { .. }
    );
    if let crate::flows::model_source_change::ApplyModelSettingsOutcome::Rejected { message } =
        &outcome
    {
        return Err(SetupError::message(message.clone()));
    }
    Ok(ModelFlowResult::Done {
        access_changed,
        model_message: Some(format_apply_model_settings_outcome(&outcome)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flows::model_source_change::stub::StubSourceChange;

    struct ScriptedPicker(std::sync::Mutex<Option<ModelSettingsResult>>);

    #[async_trait]
    impl ModelSettingsPicker for ScriptedPicker {
        async fn pick(
            &self,
            _request: &ModelSettingsRequest,
        ) -> SetupResult<Option<ModelSettingsResult>> {
            Ok(self.0.lock().expect("lock").take())
        }
    }

    #[tokio::test]
    async fn cancels_when_the_picker_yields_nothing() {
        let source = StubSourceChange::new(Some("openai/gpt-5.6-luna-fast"));
        let picker = ScriptedPicker(std::sync::Mutex::new(None));
        let result = run_model_flow("/app", &source, &picker, &Signal::none())
            .await
            .expect("flow");
        assert_eq!(result, ModelFlowResult::Cancelled);
    }

    #[tokio::test]
    async fn applies_a_completed_model_change() {
        let source = StubSourceChange::new(Some("openai/gpt-5.6-luna-fast"));
        let picker = ScriptedPicker(std::sync::Mutex::new(Some(ModelSettingsResult {
            model: Some("anthropic/claude-opus-5".to_string()),
            ..ModelSettingsResult::default()
        })));
        let result = run_model_flow("/app", &source, &picker, &Signal::none())
            .await
            .expect("flow");
        assert_eq!(
            result,
            ModelFlowResult::Done {
                access_changed: true,
                model_message: Some(
                    "Model changed to anthropic/claude-opus-5. Live on your next prompt."
                        .to_string()
                )
            }
        );
        assert_eq!(
            source
                .read_authored_model_selection("/app")
                .await
                .expect("read"),
            Some("anthropic/claude-opus-5".to_string())
        );
    }

    #[tokio::test]
    async fn reports_no_change_when_the_draft_matches_the_authored_model() {
        let source = StubSourceChange::new(Some("openai/gpt-5.6-luna-fast"));
        let picker = ScriptedPicker(std::sync::Mutex::new(Some(ModelSettingsResult::default())));
        let result = run_model_flow("/app", &source, &picker, &Signal::none())
            .await
            .expect("flow");
        assert_eq!(
            result,
            ModelFlowResult::Done {
                access_changed: false,
                model_message: Some("Model settings are already up to date.".to_string())
            }
        );
    }

    #[tokio::test]
    async fn surfaces_a_rejected_source_edit_as_an_error() {
        let source = StubSourceChange::new(Some("openai/gpt-5.6-luna-fast"))
            .rejecting("could not edit agent.rs");
        let picker = ScriptedPicker(std::sync::Mutex::new(Some(ModelSettingsResult {
            model: Some("anthropic/claude-opus-5".to_string()),
            ..ModelSettingsResult::default()
        })));
        let error = run_model_flow("/app", &source, &picker, &Signal::none())
            .await
            .expect_err("rejected");
        assert!(error.to_string().contains("could not edit agent.rs"));
    }
}
