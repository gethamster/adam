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
    DynamicSubagentLimits,
};
use adam_definitions::agent::{AgentDefinition, AgentModel, ModelSelection};
use adam_definitions::subagent::RemoteAgentDefinition;
use adam_model::catalog::RuntimeModelCatalog;
use adam_protocol::routes::EVE_SESSION_ROUTE_PATH;

use crate::BoxError;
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
    if definition
        .limits
        .as_ref()
        .is_some_and(|limits| limits.session_usage.is_some())
    {
        return Err(format!("{message} The \"limits.sessionUsage\" field cannot be selected at runtime; the root agent's session usage policy applies.").into());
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
        limits: definition
            .limits
            .as_ref()
            .map(|limits| DynamicSubagentLimits {
                session_timeout_ms: limits.session_timeout_ms,
            }),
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
/// Credential callbacks remain private in the prepared evaluation and never enter durable config.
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
    let path = if definition.path.is_empty() {
        EVE_SESSION_ROUTE_PATH.to_string()
    } else {
        definition.path.clone()
    };
    Ok(DynamicRemoteAgentConfig {
        remote_protocol: definition.remote_protocol,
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

#[cfg(test)]
mod remote_protocol_tests {
    use super::*;
    use adam_definitions::subagent::{RemoteAgentInput, RemoteAgentProtocol, define_remote_agent};

    #[tokio::test]
    async fn dynamic_remote_profile_roundtrips_and_absent_legacy_profile_stays_native() {
        let native = define_remote_agent(RemoteAgentInput {
            url: Some("https://remote.example".into()),
            ..Default::default()
        });
        let config = normalize_dynamic_remote_agent_config("remote", &native)
            .await
            .unwrap();
        let native_wire = serde_json::to_value(&config).unwrap();
        assert!(native_wire.get("remoteProtocol").is_none());
        let old: DynamicRemoteAgentConfig = serde_json::from_value(native_wire.clone()).unwrap();
        assert_eq!(old.remote_protocol, RemoteAgentProtocol::NativeUnversioned);
        assert_eq!(serde_json::to_value(old).unwrap(), native_wire);
        let current = define_remote_agent(RemoteAgentInput {
            url: Some("https://remote.example".into()),
            remote_protocol: RemoteAgentProtocol::Current,
            ..Default::default()
        });
        let config = normalize_dynamic_remote_agent_config("remote", &current)
            .await
            .unwrap();
        assert_eq!(config.remote_protocol, RemoteAgentProtocol::Current);
        assert_eq!(
            serde_json::to_value(&config).unwrap()["remoteProtocol"],
            "current"
        );
    }
}

#[cfg(test)]
mod usage_policy_tests {
    use super::*;
    use adam_definitions::BoxFuture;
    use adam_definitions::agent::{Limits, SessionUsageLimit};
    use adam_model::catalog::RuntimeModelMetadata;
    use adam_model::error::ModelResult;

    struct NoCatalogLookup;

    impl RuntimeModelCatalog for NoCatalogLookup {
        fn get_by_gateway_id(
            &self,
            _model_id: &str,
        ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
            panic!("dynamic usage rejection must precede gateway catalog lookup");
        }

        fn get_by_provider_model_id(
            &self,
            _provider: &str,
            _provider_model_id: &str,
        ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
            panic!("dynamic usage rejection must precede provider catalog lookup");
        }
    }

    #[tokio::test]
    async fn rejects_dynamic_usage_callbacks_and_off_before_model_resolution() {
        for policy in [
            SessionUsageLimit::Off,
            SessionUsageLimit::new(|_| panic!("a rejected policy must not be evaluated")),
        ] {
            let mut definition = AgentDefinition::new("fixture/must-not-resolve");
            definition.description = Some("Dynamic worker".into());
            definition.limits = Some(Limits {
                session_usage: Some(policy),
                session_timeout_ms: Some(adam_protocol::Limit::Value(1_000)),
            });
            let state = adam_context::share(adam_context::ContextContainer::default());
            let error = normalize_dynamic_subagent_agent_config(
                &NoCatalogLookup,
                "worker",
                &state,
                &definition,
            )
            .await
            .expect_err("a dynamic selection cannot replace the root usage policy");
            assert!(error.to_string().contains("limits.sessionUsage"), "{error}");
            assert!(
                error
                    .to_string()
                    .contains("root agent's session usage policy applies"),
                "{error}"
            );
        }
    }
}
