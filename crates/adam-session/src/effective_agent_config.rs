//! The agent configuration in effect for one step (`execution/effective-agent-config.ts`).
//!
//! A dynamic subagent selection replaces the compiled node's model, reasoning, output schema and
//! compaction model; everything else (tools, instructions, workspace) stays the node's.

use adam_context::keys::{DYNAMIC_SUBAGENT_AGENT_CONFIG_KEY, DynamicSubagentAgentConfig};
use adam_context::{ContextReader, ContextReaderExt};
use adam_protocol::RunSessionLimits;
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use adam_runtime::runtime_context_keys::CompiledBundle;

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
    resolve_effective_agent_runtime_from_config(bundle, ctx.get(&DYNAMIC_SUBAGENT_AGENT_CONFIG_KEY))
}

/// [`resolve_effective_agent_runtime`] against an explicit selection.
pub fn resolve_effective_agent_runtime_from_config(
    bundle: &CompiledBundle,
    config: Option<&DynamicSubagentAgentConfig>,
) -> SessionResult<EffectiveAgentRuntime> {
    let turn_agent = bundle.turn_agent();
    let Some(config) = config else {
        if matches!(turn_agent.model, RuntimeTurnAgentModel::ConfigResolver) {
            return Err(SessionError::message(
                "Dynamic subagent execution requires a selected concrete agent config.",
            ));
        }
        return Ok(EffectiveAgentRuntime {
            limits: bundle
                .resolved_agent()
                .config
                .as_ref()
                .and_then(|config| config.limits.as_ref())
                .map(|limits| RunSessionLimits {
                    max_input_tokens_per_session: limits.max_input_tokens_per_session,
                    max_output_tokens_per_session: limits.max_output_tokens_per_session,
                    max_token_cost_usd_per_session: limits.max_token_cost_usd_per_session,
                }),
            threshold_percent: bundle
                .resolved_agent()
                .config
                .as_ref()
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
