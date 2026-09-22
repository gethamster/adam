//! Creating the first session checkpoint (`execution/create-session-step.ts`).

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
    use adam_protocol::{False, Limit};

    use super::*;

    fn limits(input: Option<Limit<u64>>) -> RunSessionLimits {
        RunSessionLimits {
            max_input_tokens_per_session: input,
            ..Default::default()
        }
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
}
