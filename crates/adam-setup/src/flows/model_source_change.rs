//! Applying a completed `/model` selection to the agent's authored source
//! (eve `setup/flows/model-source-change.ts`).
//!
//! eve rewrites `agent/agent.ts` in place through `createStaticSourceChange`,
//! a source-editing facility that lives in `adam-source-change` — not a
//! dependency of this crate (see the brief). This module is therefore the
//! seam eve's file becomes here: a small [`ModelSourceChange`] trait carrying
//! exactly the three operations the login/model flows need, plus the pure
//! outcome types and one-line formatters that do not need source access at
//! all. A real adapter (constructed elsewhere, over `adam-source-change`)
//! implements the trait in production; [`stub::StubSourceChange`] implements
//! it for this crate's own tests.
//!
//! eve's `validateModelSlug` test file additionally covers a `chatgpt/`-prefixed
//! grammar this crate does not implement, since adam's ChatGPT/Claude
//! subscription rungs are [`crate::provider_settings::ProviderSelection`]
//! values, never a typed `/model` slug prefix — `BUILTIN_CATALOG` has no
//! `chatgpt/`-prefixed entries for [`validate_model_slug`] to recognize. Both
//! cases are adapted with no adam equivalent: "accepts a valid ChatGPT
//! selection without consulting the Gateway catalog"; "rejects a ChatGPT
//! selection whose model is not a bare OpenAI id".

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::SetupResult;
use crate::boxes::model_capabilities::ReasoningLevel;

/// One authored model setting a `/model` edit can change (eve
/// `AgentModelSetting`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AgentModelSetting {
    Model,
    Reasoning,
    GatewayServiceTier,
}

/// One field of a patch: leave it alone, clear it back to the provider
/// default, or set it (eve's `{ kind: "keep" | "remove" | "set", value }`
/// union, generic over the field's value type).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PatchField<T> {
    Keep,
    Remove,
    Set(T),
}

impl<T> PatchField<T> {
    pub fn is_keep(&self) -> bool {
        matches!(self, Self::Keep)
    }
}

/// One completed `/model` draft (eve `AgentModelSettingsPatch`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentModelSettingsPatch {
    pub model: PatchField<String>,
    pub reasoning: PatchField<ReasoningLevel>,
    /// `Set(())` means Fast mode on (`priority`); `Remove` means standard.
    pub gateway_service_tier: PatchField<()>,
}

impl Default for AgentModelSettingsPatch {
    fn default() -> Self {
        Self {
            model: PatchField::Keep,
            reasoning: PatchField::Keep,
            gateway_service_tier: PatchField::Keep,
        }
    }
}

/// The outcome of applying one `/model` draft (eve `ApplyModelSettingsOutcome`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyModelSettingsOutcome {
    Changed {
        changed: Vec<AgentModelSetting>,
        model: Option<String>,
        reasoning: Option<Option<ReasoningLevel>>,
        fast_mode: Option<bool>,
    },
    Unchanged,
    Rejected {
        message: String,
    },
}

/// One line summarizing an [`ApplyModelSettingsOutcome`] (eve
/// `formatApplyModelSettingsOutcome`).
pub fn format_apply_model_settings_outcome(outcome: &ApplyModelSettingsOutcome) -> String {
    match outcome {
        ApplyModelSettingsOutcome::Rejected { message } => message.clone(),
        ApplyModelSettingsOutcome::Unchanged => {
            "Model settings are already up to date.".to_string()
        }
        ApplyModelSettingsOutcome::Changed {
            changed,
            model,
            reasoning,
            fast_mode,
        } => {
            if changed.as_slice() == [AgentModelSetting::Model]
                && let Some(model) = model
            {
                return format!("Model changed to {model}. Live on your next prompt.");
            }
            let labels: Vec<String> = changed
                .iter()
                .map(|setting| match setting {
                    AgentModelSetting::Model => {
                        format!("model {}", model.as_deref().unwrap_or("updated"))
                    }
                    AgentModelSetting::Reasoning => format!(
                        "reasoning {}",
                        reasoning
                            .flatten()
                            .map(ReasoningLevel::as_str)
                            .unwrap_or("provider default")
                    ),
                    AgentModelSetting::GatewayServiceTier => format!(
                        "Fast mode {}",
                        if fast_mode.unwrap_or(false) {
                            "on"
                        } else {
                            "off"
                        }
                    ),
                })
                .collect();
            format!(
                "Model settings updated: {}. Live on your next prompt.",
                labels.join(", ")
            )
        }
    }
}

/// The outcome of applying a model slug to the agent's authored source (eve
/// `ApplyModelOutcome`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyModelOutcome {
    Changed { to: String },
    Unchanged { model: String },
    Rejected { message: String },
}

/// The one-line transcript form of an apply outcome (eve
/// `formatApplyModelOutcome`, the `/model <slug>` reply).
pub fn format_apply_model_outcome(outcome: &ApplyModelOutcome) -> String {
    match outcome {
        ApplyModelOutcome::Changed { to } => {
            format!("Model changed to {to}. Live on your next prompt.")
        }
        ApplyModelOutcome::Unchanged { model } => format!("Model is already `{model}`."),
        ApplyModelOutcome::Rejected { message } => message.clone(),
    }
}

/// Rejects a `/model <slug>` argument that is not a `provider/model` id or a
/// known catalog entry (eve `validateModelSlug`, minus the eve model-helper
/// prefixes — `chatgpt/...` and friends are out of scope here, since adam's
/// ChatGPT/Claude subscription rungs are plain [`crate::provider_settings::ProviderSelection`]
/// values, not slug prefixes).
pub fn validate_model_slug(slug: &str) -> Option<String> {
    if !slug.contains('/') {
        return Some(format!(
            "`{slug}` isn't a provider/model id (e.g. anthropic/claude-sonnet-5)."
        ));
    }
    if matches!(
        adam_definitions::agent::parse_model_helper(slug),
        Some((
            adam_definitions::agent::ModelHelper::Openrouter
                | adam_definitions::agent::ModelHelper::Tuara,
            _
        ))
    ) {
        return None;
    }
    if crate::models::find_model(slug).is_none() {
        return Some(format!(
            "I couldn't confirm `{slug}` in adam's model catalog, so I didn't change agent.rs."
        ));
    }
    None
}

/// Source access the login/model flows need to apply a completed selection
/// (eve `changeAgentModelSettings` / `changeValidatedAgentModel` /
/// `readAuthoredModelSelection`, collapsed onto one seam — the
/// `adam-source-change` implementation is injected by the caller).
#[async_trait]
pub trait ModelSourceChange: Send + Sync {
    /// Applies one completed `/model` draft through a single atomic source
    /// write (eve `changeAgentModelSettings`). Implementations must validate
    /// `patch.model` themselves with [`validate_model_slug`] before writing.
    async fn update_model_settings(
        &self,
        app_root: &str,
        patch: &AgentModelSettingsPatch,
    ) -> SetupResult<ApplyModelSettingsOutcome>;

    /// Applies a selection already confirmed by the provider/catalog picker,
    /// retaining source-edit guards (eve `changeValidatedAgentModel`).
    async fn update_validated_model(
        &self,
        app_root: &str,
        slug: &str,
    ) -> SetupResult<ApplyModelOutcome>;

    /// The model as authored in source, using the same source grammar as
    /// model edits, never a provider endpoint (eve
    /// `readAuthoredModelSelection`).
    async fn read_authored_model_selection(&self, app_root: &str) -> SetupResult<Option<String>>;
}

/// Applies a validated `/model <slug>` change, rejecting first when the slug
/// itself is malformed or unknown (eve `changeAgentModel`).
pub async fn change_agent_model(
    source_change: &dyn ModelSourceChange,
    app_root: &str,
    slug: &str,
) -> SetupResult<ApplyModelOutcome> {
    if let Some(message) = validate_model_slug(slug) {
        return Ok(ApplyModelOutcome::Rejected { message });
    }
    source_change.update_validated_model(app_root, slug).await
}

/// A [`ModelSourceChange`] double for this crate's own tests, backed by an
/// in-memory "authored" model string.
pub mod stub {
    use super::*;
    use std::sync::Mutex;

    /// Records every call and answers from a fixed script, for tests.
    pub struct StubSourceChange {
        authored: Mutex<Option<String>>,
        reject: Option<String>,
    }

    impl StubSourceChange {
        pub fn new(authored: Option<&str>) -> Self {
            Self {
                authored: Mutex::new(authored.map(str::to_string)),
                reject: None,
            }
        }

        #[must_use]
        pub fn rejecting(mut self, message: impl Into<String>) -> Self {
            self.reject = Some(message.into());
            self
        }
    }

    #[async_trait]
    impl ModelSourceChange for StubSourceChange {
        async fn update_model_settings(
            &self,
            _app_root: &str,
            patch: &AgentModelSettingsPatch,
        ) -> SetupResult<ApplyModelSettingsOutcome> {
            if let Some(message) = &self.reject {
                return Ok(ApplyModelSettingsOutcome::Rejected {
                    message: message.clone(),
                });
            }
            let mut changed = Vec::new();
            let mut model = None;
            if let PatchField::Set(value) = &patch.model {
                *self.authored.lock().expect("lock") = Some(value.clone());
                model = Some(value.clone());
                changed.push(AgentModelSetting::Model);
            }
            let mut reasoning = None;
            if !patch.reasoning.is_keep() {
                changed.push(AgentModelSetting::Reasoning);
                reasoning = Some(match &patch.reasoning {
                    PatchField::Set(level) => Some(*level),
                    _ => None,
                });
            }
            let mut fast_mode = None;
            if !patch.gateway_service_tier.is_keep() {
                changed.push(AgentModelSetting::GatewayServiceTier);
                fast_mode = Some(matches!(patch.gateway_service_tier, PatchField::Set(())));
            }
            if changed.is_empty() {
                return Ok(ApplyModelSettingsOutcome::Unchanged);
            }
            Ok(ApplyModelSettingsOutcome::Changed {
                changed,
                model,
                reasoning,
                fast_mode,
            })
        }

        async fn update_validated_model(
            &self,
            _app_root: &str,
            slug: &str,
        ) -> SetupResult<ApplyModelOutcome> {
            if let Some(message) = &self.reject {
                return Ok(ApplyModelOutcome::Rejected {
                    message: message.clone(),
                });
            }
            let mut authored = self.authored.lock().expect("lock");
            if authored.as_deref() == Some(slug) {
                return Ok(ApplyModelOutcome::Unchanged {
                    model: slug.to_string(),
                });
            }
            *authored = Some(slug.to_string());
            Ok(ApplyModelOutcome::Changed {
                to: slug.to_string(),
            })
        }

        async fn read_authored_model_selection(
            &self,
            _app_root: &str,
        ) -> SetupResult<Option<String>> {
            Ok(self.authored.lock().expect("lock").clone())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stub::StubSourceChange;

    #[test]
    fn formats_a_single_model_change_as_the_short_line() {
        let outcome = ApplyModelSettingsOutcome::Changed {
            changed: vec![AgentModelSetting::Model],
            model: Some("anthropic/claude-opus-5".to_string()),
            reasoning: None,
            fast_mode: None,
        };
        assert_eq!(
            format_apply_model_settings_outcome(&outcome),
            "Model changed to anthropic/claude-opus-5. Live on your next prompt."
        );
    }

    #[test]
    fn formats_multiple_changed_settings_together() {
        let outcome = ApplyModelSettingsOutcome::Changed {
            changed: vec![
                AgentModelSetting::Reasoning,
                AgentModelSetting::GatewayServiceTier,
            ],
            model: None,
            reasoning: Some(Some(ReasoningLevel::High)),
            fast_mode: Some(true),
        };
        assert_eq!(
            format_apply_model_settings_outcome(&outcome),
            "Model settings updated: reasoning high, Fast mode on. Live on your next prompt."
        );
    }

    #[test]
    fn formats_unchanged_and_rejected_outcomes() {
        assert_eq!(
            format_apply_model_settings_outcome(&ApplyModelSettingsOutcome::Unchanged),
            "Model settings are already up to date."
        );
        assert_eq!(
            format_apply_model_settings_outcome(&ApplyModelSettingsOutcome::Rejected {
                message: "nope".to_string()
            }),
            "nope"
        );
        assert_eq!(
            format_apply_model_outcome(&ApplyModelOutcome::Unchanged {
                model: "openai/gpt-5.5".to_string()
            }),
            "Model is already `openai/gpt-5.5`."
        );
    }

    #[test]
    fn rejects_a_slug_with_no_provider_prefix_or_an_unknown_model() {
        assert!(validate_model_slug("gpt-5").is_some());
        assert!(validate_model_slug("nonexistent/model").is_some());
        assert!(validate_model_slug("openai/gpt-5.6-luna-fast").is_none());
    }

    #[tokio::test]
    async fn change_agent_model_rejects_before_touching_source() {
        let source = StubSourceChange::new(None);
        let outcome = change_agent_model(&source, "/app", "not-a-slug")
            .await
            .expect("outcome");
        assert!(matches!(outcome, ApplyModelOutcome::Rejected { .. }));
        assert_eq!(
            source
                .read_authored_model_selection("/app")
                .await
                .expect("read"),
            None
        );
    }

    #[tokio::test]
    async fn change_agent_model_writes_a_validated_slug() {
        let source = StubSourceChange::new(None);
        let outcome = change_agent_model(&source, "/app", "openai/gpt-5.6-luna-fast")
            .await
            .expect("outcome");
        assert_eq!(
            outcome,
            ApplyModelOutcome::Changed {
                to: "openai/gpt-5.6-luna-fast".to_string()
            }
        );
    }
}
