//! The agent configuration in effect for one step (`execution/effective-agent-config.ts`).
//!
//! A dynamic subagent selection replaces the compiled node's model, reasoning, output schema and
//! compaction model; everything else (tools, instructions, workspace) stays the node's.
//! A local authored invocation may then bind its model to the child session, retaining the target's
//! limits and compaction settings.
//!
//! `execution/effective-agent-config.test.ts`'s one case, "applies the selected subagent model
//! and runtime settings", is ported in this module's tests.

use adam_context::keys::{DYNAMIC_SUBAGENT_AGENT_CONFIG_KEY, DynamicSubagentAgentConfig};
use adam_context::{ContextReader, ContextReaderExt};
use adam_protocol::RunSessionLimits;
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use adam_runtime::runtime_context_keys::CompiledBundle;
use adam_runtime::types::ResolvedAgentDefinition;

use crate::error::{SessionError, SessionResult};

/// The effective runtime configuration of one step.
#[derive(Clone, Debug)]
pub struct EffectiveAgentRuntime {
    /// The authored session usage caps (`resolvedAgent.config.limits`, or the dynamic
    /// selection's `limits`); resolved against inherited caps when the session is created.
    pub limits: Option<RunSessionLimits>,
    pub threshold_percent: Option<f64>,
    pub turn_agent: RuntimeTurnAgent,
}

/// Resolves the effective configuration from the bundle plus any dynamic subagent selection on
/// the context.
pub fn resolve_effective_agent_runtime(
    bundle: &CompiledBundle,
    ctx: &(impl ContextReader + ?Sized),
) -> SessionResult<EffectiveAgentRuntime> {
    resolve_effective_agent_runtime_with_overrides(
        bundle.resolved_agent().config.as_ref(),
        bundle.turn_agent(),
        ctx.get(&DYNAMIC_SUBAGENT_AGENT_CONFIG_KEY),
        ctx.get(&adam_context::keys::AGENT_SESSION_RUNTIME_OVERRIDES_KEY),
    )
}

/// [`resolve_effective_agent_runtime`] against an explicit selection (eve's
/// `resolveEffectiveAgentRuntimeFromConfig`, narrowed the same way eve's own signature is: only
/// `resolvedAgent.config` and `turnAgent`, not the whole bundle).
pub fn resolve_effective_agent_runtime_from_config(
    resolved_agent_config: Option<&ResolvedAgentDefinition>,
    turn_agent: RuntimeTurnAgent,
    config: Option<&DynamicSubagentAgentConfig>,
) -> SessionResult<EffectiveAgentRuntime> {
    let Some(config) = config else {
        if matches!(turn_agent.model, RuntimeTurnAgentModel::ConfigResolver) {
            return Err(SessionError::message(
                "Dynamic subagent execution requires a selected concrete agent config.",
            ));
        }
        return Ok(EffectiveAgentRuntime {
            limits: resolved_agent_config
                .and_then(|config| config.limits.as_ref())
                .map(|limits| RunSessionLimits {
                    max_input_tokens_per_session: limits.max_input_tokens_per_session,
                    max_output_tokens_per_session: limits.max_output_tokens_per_session,
                    max_token_cost_usd_per_session: limits.max_token_cost_usd_per_session,
                }),
            threshold_percent: resolved_agent_config
                .and_then(|config| config.compaction.as_ref())
                .and_then(|compaction| compaction.threshold_percent),
            turn_agent,
        });
    };
    Ok(EffectiveAgentRuntime {
        limits: config.limits.as_ref().map(|limits| RunSessionLimits {
            max_input_tokens_per_session: limits.max_input_tokens_per_session,
            max_output_tokens_per_session: limits.max_output_tokens_per_session,
            max_token_cost_usd_per_session: limits.max_token_cost_usd_per_session,
        }),
        threshold_percent: config
            .compaction
            .as_ref()
            .and_then(|compaction| compaction.threshold_percent),
        turn_agent: RuntimeTurnAgent {
            compaction_model: config
                .compaction
                .as_ref()
                .and_then(|compaction| compaction.model.as_ref())
                .map(|model| model.model.clone()),
            model: RuntimeTurnAgentModel::Static(config.model.model.clone()),
            output_schema: config.output_schema.clone(),
            reasoning: config.reasoning.or(config.model.reasoning),
            ..turn_agent
        },
    })
}

/// Resolves target-owned configuration before applying a session-bound authored override.
pub fn resolve_effective_agent_runtime_with_overrides(
    resolved_agent_config: Option<&ResolvedAgentDefinition>,
    turn_agent: RuntimeTurnAgent,
    config: Option<&DynamicSubagentAgentConfig>,
    overrides: Option<&adam_context::keys::AgentSessionRuntimeOverrides>,
) -> SessionResult<EffectiveAgentRuntime> {
    let effective =
        resolve_effective_agent_runtime_from_config(resolved_agent_config, turn_agent, config)?;
    let Some(overrides) = overrides else {
        return Ok(effective);
    };
    // The override picks the model; the target agent's own cache lifetime still applies unless
    // the override sets one, the same way `reasoning` falls back.
    let target_prompt_cache_ttl = match &effective.turn_agent.model {
        RuntimeTurnAgentModel::Static(model) => model.prompt_cache_ttl,
        _ => None,
    };
    let model = adam_compiler::manifest::CompiledRuntimeModelReference {
        prompt_cache_ttl: overrides
            .model
            .model
            .prompt_cache_ttl
            .or(target_prompt_cache_ttl),
        ..overrides.model.model.clone()
    };
    Ok(EffectiveAgentRuntime {
        turn_agent: RuntimeTurnAgent {
            model: RuntimeTurnAgentModel::Static(model),
            reasoning: overrides.model.reasoning.or(effective.turn_agent.reasoning),
            ..effective.turn_agent
        },
        ..effective
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_compiler::manifest::CompiledRuntimeModelReference;
    use adam_context::keys::{DynamicSubagentCompactionConfig, RuntimeModelReference};
    use adam_definitions::agent::{Limits, Reasoning};
    use adam_protocol::Limit;
    use adam_runtime::skills::AvailableSkillDescription;
    use adam_runtime::turn::PreparedRuntimeTool;
    use adam_runtime::workspace::WorkspaceRuntimeSpec;

    fn model(id: &str) -> CompiledRuntimeModelReference {
        CompiledRuntimeModelReference {
            id: id.into(),
            routing: adam_definitions::agent::ModelRouting::External {
                provider: "test".into(),
            },
            context_window_tokens: None,
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }
    }

    fn tool(name: &str) -> PreparedRuntimeTool {
        serde_json::from_value(serde_json::json!({
            "kind": "authored-tool",
            "name": name,
            "description": "",
            "inputSchema": { "type": "object" },
            "logicalPath": format!("tools/{name}"),
            "owner": { "kind": "application" },
            "sourceId": format!("src-{name}"),
        }))
        .expect("a prepared tool")
    }

    /// Port of eve's "applies the selected subagent model and runtime settings".
    #[test]
    fn applies_the_selected_subagent_model_and_runtime_settings() {
        let tools = vec![tool("search")];
        let turn_agent = RuntimeTurnAgent {
            available_skills: Vec::<AvailableSkillDescription>::new(),
            id: "researcher".into(),
            instructions: vec!["Research carefully.".into()],
            initial_messages: Vec::new(),
            compaction_model: None,
            node_id: None,
            output_schema: None,
            reasoning: None,
            tools: tools.clone(),
            workspace_spec: WorkspaceRuntimeSpec::default(),
            model: RuntimeTurnAgentModel::Static(model("openai/gpt-5.5")),
        };
        // `resolvedAgent.config`: ignored once a dynamic selection is present, so its
        // conflicting `thresholdPercent`/`limits` values must not leak through.
        let resolved_agent_config = ResolvedAgentDefinition {
            name: "researcher".into(),
            description: None,
            default_tools: None,
            compaction: Some(adam_compiler::manifest::CompiledAgentCompactionDefinition {
                model: None,
                threshold_percent: Some(0.9),
            }),
            experimental: None,
            output_schema: None,
            reasoning: None,
            source: None,
            tool: None,
            limits: Some(adam_compiler::manifest::CompiledAgentLimitsDefinition {
                max_input_tokens_per_session: Some(Limit::Value(60_000)),
                max_output_tokens_per_session: None,
                max_token_cost_usd_per_session: None,
                session_timeout_ms: None,
            }),
            model: adam_runtime::types::ResolvedAgentModel::Static(model("researcher-default")),
        };
        let dynamic_config = DynamicSubagentAgentConfig {
            compaction: Some(DynamicSubagentCompactionConfig {
                model: Some(RuntimeModelReference {
                    model: model("anthropic/claude-sonnet-4.5"),
                    reasoning: None,
                }),
                threshold_percent: Some(0.75),
            }),
            description: "Perform deep research.".into(),
            limits: Some(Limits {
                session_timeout_ms: None,
                max_input_tokens_per_session: Some(Limit::Value(120_000)),
                max_output_tokens_per_session: None,
                max_token_cost_usd_per_session: None,
            }),
            model: RuntimeModelReference {
                model: model("anthropic/claude-opus-4.6"),
                reasoning: None,
            },
            output_schema: None,
            reasoning: Some(Reasoning::High),
            tool: None,
        };

        let effective = resolve_effective_agent_runtime_from_config(
            Some(&resolved_agent_config),
            turn_agent,
            Some(&dynamic_config),
        )
        .unwrap();

        assert_eq!(
            effective.limits,
            Some(RunSessionLimits {
                max_input_tokens_per_session: Some(Limit::Value(120_000)),
                max_output_tokens_per_session: None,
                max_token_cost_usd_per_session: None,
            })
        );
        assert_eq!(effective.threshold_percent, Some(0.75));
        assert_eq!(
            effective
                .turn_agent
                .compaction_model
                .as_ref()
                .map(|m| m.id.as_str()),
            Some("anthropic/claude-sonnet-4.5")
        );
        assert!(matches!(
            &effective.turn_agent.model,
            RuntimeTurnAgentModel::Static(m) if m.id == "anthropic/claude-opus-4.6"
        ));
        assert_eq!(effective.turn_agent.reasoning, Some(Reasoning::High));
        assert_eq!(
            effective.turn_agent.instructions,
            vec!["Research carefully.".to_string()]
        );
        assert_eq!(effective.turn_agent.tools, tools);

        // Eve #5087: override the model of static and dynamically selected local agents while
        // retaining the selected target's execution surface and inherited caps.
        let overrides = adam_context::keys::AgentSessionRuntimeOverrides {
            model: RuntimeModelReference {
                model: model("custom/session-model"),
                reasoning: Some(Reasoning::Low),
            },
        };
        for selected in [None, Some(&dynamic_config)] {
            let base = resolve_effective_agent_runtime_from_config(
                Some(&resolved_agent_config),
                effective.turn_agent.clone(),
                selected,
            )
            .unwrap();
            let changed = resolve_effective_agent_runtime_with_overrides(
                Some(&resolved_agent_config),
                effective.turn_agent.clone(),
                selected,
                Some(&overrides),
            )
            .unwrap();
            assert!(
                matches!(&changed.turn_agent.model, RuntimeTurnAgentModel::Static(reference) if reference.id == "custom/session-model")
            );
            assert_eq!(changed.turn_agent.reasoning, Some(Reasoning::Low));
            assert_eq!(
                changed.turn_agent.compaction_model,
                base.turn_agent.compaction_model
            );
            assert_eq!(
                changed.turn_agent.output_schema,
                base.turn_agent.output_schema
            );
            assert_eq!(
                changed.turn_agent.instructions,
                base.turn_agent.instructions
            );
            assert_eq!(changed.turn_agent.tools, base.turn_agent.tools);
            assert_eq!(
                changed.turn_agent.workspace_spec,
                base.turn_agent.workspace_spec
            );
            assert_eq!(changed.limits, base.limits);
            assert_eq!(changed.threshold_percent, base.threshold_percent);
        }
    }

    #[test]
    fn a_model_override_keeps_the_target_agents_prompt_cache_ttl() {
        use adam_definitions::agent::PromptCacheTtl;
        let turn_agent = RuntimeTurnAgent {
            available_skills: Vec::<AvailableSkillDescription>::new(),
            id: "child".into(),
            instructions: Vec::new(),
            initial_messages: Vec::new(),
            compaction_model: None,
            node_id: None,
            output_schema: None,
            reasoning: None,
            tools: Vec::new(),
            workspace_spec: WorkspaceRuntimeSpec::default(),
            model: RuntimeTurnAgentModel::Static(CompiledRuntimeModelReference {
                prompt_cache_ttl: Some(PromptCacheTtl::OneHour),
                ..model("anthropic/claude-opus-5")
            }),
        };
        let overrides = adam_context::keys::AgentSessionRuntimeOverrides {
            model: RuntimeModelReference {
                model: model("anthropic/claude-sonnet-5"),
                reasoning: None,
            },
        };
        let effective = resolve_effective_agent_runtime_with_overrides(
            None,
            turn_agent,
            None,
            Some(&overrides),
        )
        .unwrap();
        let RuntimeTurnAgentModel::Static(selected) = effective.turn_agent.model else {
            panic!("expected a static model");
        };
        assert_eq!(selected.id, "anthropic/claude-sonnet-5");
        assert_eq!(selected.prompt_cache_ttl, Some(PromptCacheTtl::OneHour));
    }
}
