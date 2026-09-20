//! `adam set` (`cli/commands/set.ts`, `setup/flows/model-source-change.ts`).

use adam_definitions::agent::Reasoning;
use adam_discover::DiscoverContext;
use adam_discover::discover_agent::{DiscoverAgentInput, discover_agent};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::DiskProjectSource;
use adam_source_change::{
    AgentModelSetting, AgentModelSettingsPatch, ApplyModelSettingsResult, FieldPatch,
    StaticSourceChange,
};
use anyhow::anyhow;

use crate::init::validate_model_slug;
use crate::project::resolve_project;
use crate::ui::Theme;

/// The outcome of applying model settings to authored source.
pub enum ApplyModelSettingsOutcome {
    Changed {
        changed: Vec<AgentModelSetting>,
        model: Option<String>,
        reasoning: Option<Option<Reasoning>>,
        fast_mode: Option<bool>,
    },
    Unchanged,
    Rejected(String),
}

pub fn format_apply_model_settings_outcome(
    theme: &Theme,
    outcome: &ApplyModelSettingsOutcome,
) -> String {
    match outcome {
        ApplyModelSettingsOutcome::Rejected(message) => message.clone(),
        ApplyModelSettingsOutcome::Unchanged => "Model settings are already up to date.".into(),
        ApplyModelSettingsOutcome::Changed {
            changed,
            model,
            reasoning,
            fast_mode,
        } => {
            if changed.len() == 1
                && changed[0] == AgentModelSetting::Model
                && let Some(model) = model
            {
                return format!(
                    "Model changed to {}. Live on your next prompt.",
                    theme.bold(model)
                );
            }
            let labels: Vec<String> = changed
                .iter()
                .map(|setting| match setting {
                    AgentModelSetting::Model => format!(
                        "model {}",
                        model.clone().unwrap_or_else(|| "updated".into())
                    ),
                    AgentModelSetting::Reasoning => format!(
                        "reasoning {}",
                        reasoning
                            .flatten()
                            .map(|r| r.as_str().to_string())
                            .unwrap_or_else(|| "provider default".into())
                    ),
                    AgentModelSetting::FastMode => {
                        format!(
                            "Fast mode {}",
                            if fast_mode.unwrap_or(false) {
                                "on"
                            } else {
                                "off"
                            }
                        )
                    }
                })
                .collect();
            format!(
                "Model settings updated: {}. Live on your next prompt.",
                labels.join(", ")
            )
        }
    }
}

/// Applies one model-settings draft through a single atomic source write.
pub fn change_agent_model_settings(
    app_root: &str,
    patch: &AgentModelSettingsPatch,
) -> anyhow::Result<ApplyModelSettingsOutcome> {
    if let FieldPatch::Set(model) = &patch.model
        && let Some(rejection) = validate_model_slug(model)
    {
        return Ok(ApplyModelSettingsOutcome::Rejected(rejection));
    }
    let project = resolve_project(app_root)?;
    let grammar = ModuleGrammar::rust();
    let source = DiskProjectSource;
    let _cx = DiscoverContext::new(&source, &grammar);
    let discovered = discover_agent(
        DiscoverAgentInput::new(&project.agent_root, &project.app_root)
            .source(&source)
            .grammar(&grammar),
    )
    .map_err(|error| anyhow!("{error}"))?;
    let change = StaticSourceChange::from_manifest(&discovered.manifest);
    match change.update_model_settings(patch)? {
        ApplyModelSettingsResult::Bail { reason, at } => {
            Ok(ApplyModelSettingsOutcome::Rejected(format!(
                "Couldn't edit {}: {reason}. Change the model settings by hand.",
                at.logical_path
            )))
        }
        ApplyModelSettingsResult::Applied { changed } if changed.is_empty() => {
            Ok(ApplyModelSettingsOutcome::Unchanged)
        }
        ApplyModelSettingsResult::Applied { changed } => Ok(ApplyModelSettingsOutcome::Changed {
            changed,
            model: match &patch.model {
                FieldPatch::Set(model) => Some(model.clone()),
                _ => None,
            },
            reasoning: match &patch.reasoning {
                FieldPatch::Keep => None,
                FieldPatch::Set(reasoning) => Some(Some(*reasoning)),
                FieldPatch::Remove => Some(None),
            },
            fast_mode: match &patch.gateway_service_tier {
                FieldPatch::Keep => None,
                FieldPatch::Set(_) => Some(true),
                FieldPatch::Remove => Some(false),
            },
        }),
    }
}

pub fn run(root: &str, model: Option<String>, reasoning: Option<String>) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    if model.is_none() && reasoning.is_none() {
        eprintln!("Pass --model, --reasoning, or both.");
        return Ok(1);
    }
    let reasoning = match reasoning.as_deref() {
        None => FieldPatch::Keep,
        Some("provider-default") => FieldPatch::Remove,
        Some(value) => FieldPatch::Set(Reasoning::parse(value).ok_or_else(|| {
            anyhow!(
                "invalid --reasoning {value:?}; expected provider-default|none|minimal|low|medium|high|xhigh"
            )
        })?),
    };
    let patch = AgentModelSettingsPatch {
        model: match model {
            Some(model) => FieldPatch::Set(model),
            None => FieldPatch::Keep,
        },
        reasoning,
        gateway_service_tier: FieldPatch::Keep,
    };
    match change_agent_model_settings(root, &patch) {
        Ok(ApplyModelSettingsOutcome::Rejected(message)) => {
            eprintln!("{message}");
            Ok(1)
        }
        Ok(outcome) => {
            println!("{}", format_apply_model_settings_outcome(&theme, &outcome));
            Ok(0)
        }
        Err(error) => {
            eprintln!("Couldn't update model settings: {error}");
            Ok(1)
        }
    }
}
