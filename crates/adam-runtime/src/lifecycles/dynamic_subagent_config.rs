//! Normalizers for a dynamic subagent resolver's return value
//! (`runtime/subagents/dynamic-agent-config.ts`, `runtime/subagents/dynamic-remote-agent-config.ts`).
//!
//! eve validates an untyped object here (`expectString`, `expectOnlyKnownKeys`, ...). In adam the
//! resolver returns a typed [`DynamicSubagentResult`](adam_definitions::subagent::DynamicSubagentResult), so only the checks that a type cannot
//! express survive: a required description, fields that may not be chosen at runtime, and the
//! "model must be static" rule.

use adam_context::SharedContext;
use adam_context::keys::{
    DynamicRemoteAgentConfig, DynamicSubagentAgentConfig, DynamicSubagentCompactionConfig,
};
use adam_definitions::agent::{AgentDefinition, AgentModel, ModelSelection};
use adam_definitions::subagent::RemoteAgentDefinition;
use adam_model::catalog::RuntimeModelCatalog;
use adam_protocol::routes::EVE_SESSION_ROUTE_PATH;

use crate::BoxError;
use crate::dynamic_remote_credentials::register_remote_agent_definition_credentials;
use crate::model::{SelectionDurability, resolve_runtime_model_selection};

fn message(name: &str) -> String {
    format!(
        "Dynamic subagent \"{name}\" must return define_agent(...), define_remote_agent(...), or null."
    )
}

/// `normalizeDynamicSubagentAgentConfig`.
pub async fn normalize_dynamic_subagent_agent_config(
    catalog: &dyn RuntimeModelCatalog,
    name: &str,
    state: &SharedContext,
    definition: &AgentDefinition,
) -> Result<DynamicSubagentAgentConfig, BoxError> {
    let message = message(name);
    let Some(description) = definition
        .description
        .as_ref()
        .filter(|description| !description.is_empty())
    else {
        return Err(format!("{message} The \"description\" field is required.").into());
    };
    if definition.approval.is_some() {
        return Err(format!("{message} The \"approval\" field cannot be selected at runtime; the root agent's approval applies.").into());
    }
    if definition.build.is_some() {
        return Err(format!("{message} The \"build\" field cannot be selected at runtime.").into());
    }
    if definition.default_tools.is_some() {
        return Err(
            format!("{message} The \"defaultTools\" field cannot be selected at runtime.").into(),
        );
    }
    if definition.experimental.is_some() {
        return Err(
            format!("{message} The \"experimental\" field cannot be selected at runtime.").into(),
        );
    }
    let AgentModel::Static(model) = &definition.model else {
        return Err(format!("{message} The returned \"model\" must be static.").into());
    };

    let model = normalize_durable_model_selection(
        catalog,
        state,
        ModelSelection {
            model: model.clone(),
            reasoning: None,
            model_context_window_tokens: definition.model_context_window_tokens,
            model_options: definition.model_options.clone(),
        },
    )
    .await?;

    let compaction = match &definition.compaction {
        None => None,
        Some(compaction) => {
            let model = match &compaction.model {
                None => None,
                Some(compaction_model) => Some(
                    normalize_durable_model_selection(
                        catalog,
                        state,
                        ModelSelection {
                            model: compaction_model.clone(),
                            reasoning: None,
                            model_context_window_tokens: compaction.model_context_window_tokens,
                            model_options: definition.model_options.clone(),
                        },
                    )
                    .await?,
                ),
            };
            Some(DynamicSubagentCompactionConfig {
                model,
                threshold_percent: compaction.threshold_percent,
            })
        }
    };

    Ok(DynamicSubagentAgentConfig {
        compaction,
        description: description.clone(),
        limits: definition.limits,
        model,
        output_schema: definition.output_schema.clone(),
        reasoning: definition.reasoning,
        tool: definition.tool,
    })
}

async fn normalize_durable_model_selection(
    catalog: &dyn RuntimeModelCatalog,
    state: &SharedContext,
    selection: ModelSelection,
) -> Result<adam_context::keys::RuntimeModelReference, BoxError> {
    let resolved =
        resolve_runtime_model_selection(catalog, SelectionDurability::Durable, selection, state)
            .await?;
    Ok(resolved.reference)
}

/// `normalizeDynamicRemoteAgentConfig`.
///
/// `auth`/`headers` never reach durable state: a definition built by
/// [`define_remote_agent`](adam_definitions::subagent::define_remote_agent) carries its call
/// site's `credentials_step_id`, and the live functions are registered under that id in
/// [`crate::dynamic_remote_credentials`] for dispatch to re-read. A definition with credentials
/// but no step id (assembled by hand) is rejected with eve's message.
pub async fn normalize_dynamic_remote_agent_config(
    name: &str,
    definition: &RemoteAgentDefinition,
) -> Result<DynamicRemoteAgentConfig, BoxError> {
    let message = message(name);
    let url = definition.url.resolve().await?;
    if url.is_empty() {
        return Err(
            format!("{message} The \"url\" field must resolve to a non-empty string.").into(),
        );
    }
    let has_credentials = definition.auth.is_some() || definition.headers.is_some();
    if has_credentials && definition.credentials_step_id.is_none() {
        return Err(format!(
            "{message} Dynamic remote auth and headers must be compiled by adam so credentials stay out of durable workflow state."
        )
        .into());
    }
    let credentials_step_id = register_remote_agent_definition_credentials(definition);
    let path = if definition.path.is_empty() {
        EVE_SESSION_ROUTE_PATH.to_string()
    } else {
        definition.path.clone()
    };
    Ok(DynamicRemoteAgentConfig {
        credentials_step_id,
        description: definition.description.clone(),
        forward_principal: definition.forward_principal,
        output_schema: definition.output_schema.clone(),
        path,
        tool: definition.tool,
        url,
    })
}

/// `isRemoteAgentDefinition`.
pub fn is_remote_agent_definition(
    result: &adam_definitions::subagent::DynamicSubagentResult,
) -> bool {
    matches!(
        result,
        adam_definitions::subagent::DynamicSubagentResult::Remote(_)
    )
}
