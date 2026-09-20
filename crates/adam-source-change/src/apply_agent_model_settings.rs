//! Applies every model-setting change in memory (`source-change/apply-agent-model-settings.ts`).

use adam_definitions::agent::Reasoning;

use crate::agent_config_string_path::{
    AgentConfigStringPathEdit, AgentConfigStringPathPatch, apply_agent_config_string_path,
};
use crate::apply_model_selection::{SourceEdit, apply_model_selection_to_source};

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum FieldPatch<T> {
    #[default]
    Keep,
    Set(T),
    Remove,
}

/// The fast-mode setting path under `adam::agent!`.
pub const GATEWAY_SERVICE_TIER_PATH: [&str; 4] = [
    "model_options",
    "provider_options",
    "gateway",
    "service_tier",
];

#[derive(Clone, Debug, Default)]
pub struct AgentModelSettingsPatch {
    pub model: FieldPatch<String>,
    pub reasoning: FieldPatch<Reasoning>,
    /// `priority` enables fast mode.
    pub gateway_service_tier: FieldPatch<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentModelSetting {
    Model,
    Reasoning,
    FastMode,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentModelSettingsEdit {
    Applied {
        changed: Vec<AgentModelSetting>,
        next_source: String,
    },
    Bail {
        reason: String,
        line: usize,
    },
}

/// Applies every model-setting change in memory; callers own the atomic write.
pub fn apply_agent_model_settings_to_source(
    source: &str,
    patch: &AgentModelSettingsPatch,
) -> AgentModelSettingsEdit {
    let mut next_source = source.to_string();
    let mut changed = Vec::new();
    match &patch.model {
        FieldPatch::Remove => {
            return AgentModelSettingsEdit::Bail {
                reason: "the required `model` property cannot be removed".into(),
                line: 1,
            };
        }
        FieldPatch::Set(model) => match apply_model_selection_to_source(&next_source, model) {
            SourceEdit::Bail { reason, line } => {
                return AgentModelSettingsEdit::Bail { reason, line };
            }
            SourceEdit::Applied {
                next_source: next, ..
            } => {
                if next != next_source {
                    changed.push(AgentModelSetting::Model);
                }
                next_source = next;
            }
        },
        FieldPatch::Keep => {}
    }
    if patch.reasoning != FieldPatch::Keep {
        let string_patch = match &patch.reasoning {
            FieldPatch::Set(reasoning) => AgentConfigStringPathPatch::Set {
                value: reasoning.as_str().to_string(),
            },
            _ => AgentConfigStringPathPatch::Remove { removable: None },
        };
        match apply_agent_config_string_path(&next_source, &["reasoning"], &string_patch) {
            AgentConfigStringPathEdit::Bail { reason, line } => {
                return AgentModelSettingsEdit::Bail { reason, line };
            }
            AgentConfigStringPathEdit::Applied { next_source: next } => {
                if next != next_source {
                    changed.push(AgentModelSetting::Reasoning);
                }
                next_source = next;
            }
        }
    }
    if patch.gateway_service_tier != FieldPatch::Keep {
        let string_patch = match &patch.gateway_service_tier {
            FieldPatch::Set(value) => AgentConfigStringPathPatch::Set {
                value: value.clone(),
            },
            _ => AgentConfigStringPathPatch::Remove {
                removable: Some(|value| value == "priority"),
            },
        };
        match apply_agent_config_string_path(
            &next_source,
            &GATEWAY_SERVICE_TIER_PATH,
            &string_patch,
        ) {
            AgentConfigStringPathEdit::Bail { reason, line } => {
                return AgentModelSettingsEdit::Bail { reason, line };
            }
            AgentConfigStringPathEdit::Applied { next_source: next } => {
                if next != next_source {
                    changed.push(AgentModelSetting::FastMode);
                }
                next_source = next;
            }
        }
    }
    AgentModelSettingsEdit::Applied {
        changed,
        next_source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn applies_all_settings() {
        let source = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";
        let edit = apply_agent_model_settings_to_source(
            source,
            &AgentModelSettingsPatch {
                model: FieldPatch::Set("openai/gpt-5.6".into()),
                reasoning: FieldPatch::Set(Reasoning::High),
                gateway_service_tier: FieldPatch::Set("priority".into()),
            },
        );
        let AgentModelSettingsEdit::Applied {
            changed,
            next_source,
        } = edit
        else {
            panic!()
        };
        assert_eq!(
            changed,
            vec![
                AgentModelSetting::Model,
                AgentModelSetting::Reasoning,
                AgentModelSetting::FastMode
            ]
        );
        assert_eq!(
            next_source,
            "adam::agent! {\n    model: \"openai/gpt-5.6\",\n    reasoning: \"high\",\n    model_options: { provider_options: { gateway: { service_tier: \"priority\" } } },\n}\n"
        );
        let edit = apply_agent_model_settings_to_source(
            &next_source,
            &AgentModelSettingsPatch {
                model: FieldPatch::Keep,
                reasoning: FieldPatch::Remove,
                gateway_service_tier: FieldPatch::Remove,
            },
        );
        let AgentModelSettingsEdit::Applied {
            changed,
            next_source,
        } = edit
        else {
            panic!()
        };
        assert_eq!(
            changed,
            vec![AgentModelSetting::Reasoning, AgentModelSetting::FastMode]
        );
        assert_eq!(
            next_source,
            "adam::agent! {\n    model: \"openai/gpt-5.6\",\n}\n"
        );
    }

    #[test]
    fn refuses_to_remove_model() {
        let edit = apply_agent_model_settings_to_source(
            "adam::agent! { model: \"x\" }",
            &AgentModelSettingsPatch {
                model: FieldPatch::Remove,
                ..Default::default()
            },
        );
        assert!(matches!(edit, AgentModelSettingsEdit::Bail { .. }));
    }
}
