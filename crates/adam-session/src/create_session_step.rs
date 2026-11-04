//! Creating the first session checkpoint (`execution/create-session-step.ts`).
//!
//! Ports every case of eve's `execution/create-session-step.test.ts`. eve mocks
//! `getCompiledRuntimeAgentBundle` to control `resolvedAgent.config.limits`/`turnAgent` and
//! inspects the session `createSessionStep` returns; the tests here call the same two functions
//! that seam replaces (`resolve_authored_session_limits` then [`create_session`]) directly, so
//! no compiled-bundle/context plumbing is needed to exercise the identical resolution and
//! session-creation logic. None are JS/npm/Vercel-only, so none are marked "adapted".

use adam_context::deserialize_context;
use adam_protocol::{JsonObject, RunSessionLimits};
use adam_workflow::{JsonValue, WorkflowCtx};

use crate::durable_session_store::{DurableSessionState, create_durable_session_state};
use crate::effective_agent_config::resolve_effective_agent_runtime;
use crate::error::{SessionError, SessionResult};
use crate::run_session_limits::resolve_inherited_token_limit;
use crate::session::{AuthoredSessionLimits, CreateSessionInput, create_session};

/// Inputs for [`create_session_step`].
#[derive(Clone, Debug)]
pub struct CreateSessionStepInput {
    pub continuation_token: String,
    pub limits: Option<RunSessionLimits>,
    pub root_session_id: Option<String>,
    pub serialized_context: JsonObject,
    pub session_id: String,
    pub output_schema: Option<JsonObject>,
    pub task_id: Option<String>,
}

/// Creates the durable session state for a brand-new session, inside a journaled step so the
/// checkpoint survives replay.
pub async fn create_session_step(
    ctx: &WorkflowCtx,
    input: CreateSessionStepInput,
) -> SessionResult<DurableSessionState> {
    let payload = serde_json::json!({
        "continuationToken": input.continuation_token,
        "limits": input.limits,
        "rootSessionId": input.root_session_id,
        "serializedContext": input.serialized_context,
        "sessionId": input.session_id,
        "outputSchema": input.output_schema,
        "taskId": input.task_id,
    });
    let value = ctx
        .step("createSession", payload, |_step, input| async move {
            create_session_state(input)
                .await
                .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))
        })
        .await?;
    Ok(serde_json::from_value(value)?)
}

async fn create_session_state(input: JsonValue) -> SessionResult<JsonValue> {
    let serialized_context: JsonObject = input
        .get("serializedContext")
        .and_then(|value| value.as_object().cloned())
        .ok_or_else(|| SessionError::message("createSession requires a serialized context."))?;
    let container = deserialize_context(serialized_context).await?;
    let bundle = adam_context::ContextReaderExt::get(
        &container,
        &adam_runtime::runtime_context_keys::BUNDLE_KEY,
    )
    .cloned()
    .ok_or_else(|| SessionError::message("The session context is missing its bundle."))?;
    let effective_agent = resolve_effective_agent_runtime(&bundle, &container)?;
    let limits: Option<RunSessionLimits> = input
        .get("limits")
        .filter(|value| !value.is_null())
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()?;
    let read = |key: &str| {
        input
            .get(key)
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    };
    let session = create_session(
        &CreateSessionInput {
            continuation_token: read("continuationToken").unwrap_or_default(),
            compaction_threshold_percent: effective_agent.threshold_percent,
            root_session_id: read("rootSessionId"),
            session_id: read("sessionId").unwrap_or_default(),
            limits: resolve_authored_session_limits(
                effective_agent.limits.as_ref(),
                limits.as_ref(),
            ),
            output_schema: input
                .get("outputSchema")
                .and_then(|value| value.as_object().cloned()),
            task_id: read("taskId"),
        },
        &effective_agent.turn_agent,
    )?;
    Ok(serde_json::to_value(create_durable_session_state(
        &session,
    ))?)
}

/// Both usage axes resolve tighter-wins against the cap inherited from the delegating parent: a
/// child may narrow what its parent granted, never widen it. Root runs have no inherited limits,
/// so their configured values apply.
fn resolve_authored_session_limits(
    configured: Option<&RunSessionLimits>,
    inherited: Option<&RunSessionLimits>,
) -> AuthoredSessionLimits {
    let configured = AuthoredSessionLimits::from_run_limits(configured);
    let inherited = AuthoredSessionLimits::from_run_limits(inherited);
    AuthoredSessionLimits {
        max_input_tokens_per_session: resolve_inherited_token_limit(
            configured.max_input_tokens_per_session,
            inherited.max_input_tokens_per_session,
        ),
        max_output_tokens_per_session: resolve_inherited_token_limit(
            configured.max_output_tokens_per_session,
            inherited.max_output_tokens_per_session,
        ),
        max_token_cost_usd_per_session: resolve_inherited_token_limit(
            configured.max_token_cost_usd_per_session,
            inherited.max_token_cost_usd_per_session,
        ),
    }
}

#[cfg(test)]
mod tests {
    use adam_compiler::manifest::CompiledRuntimeModelReference;
    use adam_definitions::agent::ModelRouting;
    use adam_harness::types::SessionLimits;
    use adam_protocol::{False, Limit};
    use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
    use adam_runtime::workspace::WorkspaceRuntimeSpec;

    use super::*;
    use crate::session::DEFAULT_ROOT_MAX_INPUT_TOKENS_PER_SESSION;

    fn limits(input: Option<Limit<u64>>) -> RunSessionLimits {
        RunSessionLimits {
            max_input_tokens_per_session: input,
            ..Default::default()
        }
    }

    /// eve's `TestTurnAgent`.
    fn test_turn_agent() -> RuntimeTurnAgent {
        RuntimeTurnAgent {
            available_skills: Vec::new(),
            id: "test-agent".into(),
            instructions: vec!["You are a test assistant.".into()],
            initial_messages: Vec::new(),
            compaction_model: None,
            node_id: None,
            output_schema: None,
            reasoning: None,
            tools: Vec::new(),
            workspace_spec: WorkspaceRuntimeSpec::default(),
            model: RuntimeTurnAgentModel::Static(CompiledRuntimeModelReference {
                id: "test-model".into(),
                routing: ModelRouting::Gateway {
                    target: "test".into(),
                    byok: None,
                },
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            }),
        }
    }

    /// Resolves session limits the way [`create_session_state`] does: `resolve_authored_session_limits`
    /// feeding [`create_session`].
    fn resolved_limits(
        configured: Option<&RunSessionLimits>,
        inherited: Option<&RunSessionLimits>,
        root_session_id: Option<&str>,
    ) -> SessionLimits {
        let session = create_session(
            &CreateSessionInput {
                continuation_token: "token".into(),
                root_session_id: root_session_id.map(str::to_string),
                session_id: "sess".into(),
                limits: resolve_authored_session_limits(configured, inherited),
                ..Default::default()
            },
            &test_turn_agent(),
        )
        .expect("a session");
        session.limits.expect("resolved limits")
    }

    #[test]
    fn root_sessions_apply_the_configured_agent_limits() {
        let resolved = resolve_authored_session_limits(Some(&limits(Some(Limit::Value(1)))), None);
        assert_eq!(resolved.max_input_tokens_per_session, Some(Some(1)));
    }

    #[test]
    fn inherited_caps_bound_the_configured_limits_tighter_wins() {
        let resolved = resolve_authored_session_limits(
            Some(&limits(Some(Limit::Value(50)))),
            Some(&limits(Some(Limit::Value(10)))),
        );
        assert_eq!(resolved.max_input_tokens_per_session, Some(Some(10)));
        let resolved = resolve_authored_session_limits(
            Some(&limits(Some(Limit::Off(False)))),
            Some(&limits(Some(Limit::Value(10)))),
        );
        assert_eq!(resolved.max_input_tokens_per_session, Some(Some(10)));
    }

    #[test]
    fn unconfigured_root_sessions_fall_back_to_the_defaults() {
        let resolved = resolve_authored_session_limits(None, None);
        assert_eq!(resolved, AuthoredSessionLimits::default());
    }

    #[test]
    fn preserves_task_ownership_without_injecting_progress_reporting_instructions() {
        let session = create_session(
            &CreateSessionInput {
                continuation_token: "subagent:test".into(),
                session_id: "sess-child".into(),
                limits: resolve_authored_session_limits(None, None),
                task_id: Some("task-1".into()),
                ..Default::default()
            },
            &test_turn_agent(),
        )
        .expect("a session");

        assert!(!session.agent.system.contains("Background task updates"));
        assert!(!session.agent.system.contains("task_update"));
        assert_eq!(session.task_id, Some("task-1".to_string()));
        assert!(session.state.is_none());
    }

    #[test]
    fn defaults_root_sessions_to_the_root_input_token_budget() {
        let resolved = resolved_limits(None, None, None);
        assert_eq!(
            resolved.max_input_tokens_per_session,
            Some(DEFAULT_ROOT_MAX_INPUT_TOKENS_PER_SESSION)
        );
    }

    #[test]
    fn limits_delegated_subagent_sessions_to_the_inherited_token_budget() {
        let inherited = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Value(3_000_000)),
            max_output_tokens_per_session: Some(Limit::Off(False)),
            ..Default::default()
        };
        let resolved = resolved_limits(None, Some(&inherited), Some("sess-root"));
        assert_eq!(
            resolved,
            SessionLimits {
                max_input_tokens_per_session: Some(3_000_000),
                max_output_tokens_per_session: None,
                max_token_cost_usd_per_session: None,
            }
        );
    }

    #[test]
    fn leaves_delegated_subagent_sessions_uncapped_with_uncapped_inherited_axes() {
        let inherited = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Off(False)),
            max_output_tokens_per_session: Some(Limit::Off(False)),
            ..Default::default()
        };
        let resolved = resolved_limits(None, Some(&inherited), Some("sess-root"));
        assert_eq!(resolved, SessionLimits::default());
    }

    #[test]
    fn caps_configured_child_token_limits_at_the_inherited_token_budget() {
        let configured = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Value(10_000_000)),
            ..Default::default()
        };
        let inherited = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Value(2_000_000)),
            max_output_tokens_per_session: Some(Limit::Off(False)),
            ..Default::default()
        };
        let resolved = resolved_limits(Some(&configured), Some(&inherited), Some("sess-root"));
        assert_eq!(resolved.max_input_tokens_per_session, Some(2_000_000));
    }

    #[test]
    fn caps_a_configured_child_token_cost_limit_at_the_inherited_budget() {
        let configured = RunSessionLimits {
            max_token_cost_usd_per_session: Some(Limit::Value(2.0)),
            ..Default::default()
        };
        let inherited = RunSessionLimits {
            max_token_cost_usd_per_session: Some(Limit::Value(0.75)),
            ..Default::default()
        };
        let resolved = resolved_limits(Some(&configured), Some(&inherited), Some("sess-root"));
        assert_eq!(resolved.max_token_cost_usd_per_session, Some(0.75));
    }

    #[test]
    fn keeps_tighter_configured_child_token_limits_under_inherited_token_budget() {
        let configured = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Value(1_000_000)),
            ..Default::default()
        };
        let inherited = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Value(2_000_000)),
            max_output_tokens_per_session: Some(Limit::Off(False)),
            ..Default::default()
        };
        let resolved = resolved_limits(Some(&configured), Some(&inherited), Some("sess-root"));
        assert_eq!(resolved.max_input_tokens_per_session, Some(1_000_000));
    }

    #[test]
    fn still_applies_inherited_token_budget_when_configured_child_limit_is_false() {
        let configured = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Off(False)),
            ..Default::default()
        };
        let inherited = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Value(500_000)),
            max_output_tokens_per_session: Some(Limit::Off(False)),
            ..Default::default()
        };
        let resolved = resolved_limits(Some(&configured), Some(&inherited), Some("sess-root"));
        assert_eq!(resolved.max_input_tokens_per_session, Some(500_000));
    }

    #[test]
    fn seeds_session_token_limits_from_resolved_agent_config() {
        let configured = RunSessionLimits {
            max_input_tokens_per_session: Some(Limit::Value(200_000)),
            max_output_tokens_per_session: Some(Limit::Value(20_000)),
            max_token_cost_usd_per_session: Some(Limit::Value(1.5)),
        };
        let resolved = resolved_limits(Some(&configured), None, None);
        assert_eq!(
            resolved,
            SessionLimits {
                max_input_tokens_per_session: Some(200_000),
                max_output_tokens_per_session: Some(20_000),
                max_token_cost_usd_per_session: Some(1.5),
            }
        );
    }
}
