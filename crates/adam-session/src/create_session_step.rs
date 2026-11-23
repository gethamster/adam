//! Creating the first session checkpoint (`execution/create-session-step.ts`).
//!
use adam_context::deserialize_context;
use adam_protocol::{JsonObject, RunSessionLimits};
use adam_workflow::{JsonValue, WorkflowCtx};

use crate::durable_session_store::{DurableSessionState, create_durable_session_state};
use crate::effective_agent_config::resolve_effective_agent_runtime;
use crate::error::{SessionError, SessionResult};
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
    pub pending_history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    pub task_id: Option<String>,
}

/// Creates the durable session state for a brand-new session, inside a journaled step so the
/// checkpoint survives replay.
pub async fn create_session_step(
    ctx: &WorkflowCtx,
    input: CreateSessionStepInput,
) -> SessionResult<DurableSessionState> {
    let mut payload = serde_json::json!({
        "continuationToken": input.continuation_token,
        "limits": input.limits,
        "rootSessionId": input.root_session_id,
        "serializedContext": input.serialized_context,
        "sessionId": input.session_id,
        "outputSchema": input.output_schema,
        "taskId": input.task_id,
    });
    if let Some(history) = input.pending_history.filter(|h| !h.is_empty()) {
        payload["pendingHistory"] = serde_json::to_value(history)?;
    }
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
            limits: AuthoredSessionLimits::from_run_limits(limits.as_ref()),
            output_schema: input
                .get("outputSchema")
                .and_then(|value| value.as_object().cloned()),
            task_id: read("taskId"),
        },
        &effective_agent.turn_agent,
    )?;
    let session = match input.get("pendingHistory").filter(|v| !v.is_null()) {
        None => session,
        Some(history) => {
            let messages: Vec<adam_protocol::SessionHistoryMessage> =
                serde_json::from_value(history.clone())?;
            adam_protocol::validate_session_history(&messages)
                .map_err(|error| SessionError::message(error.to_string()))?;
            if messages.is_empty() {
                session
            } else {
                session.with_state_entry(
                    adam_harness::messages::PENDING_HISTORY_STATE_KEY,
                    history.clone(),
                )
            }
        }
    };
    Ok(serde_json::to_value(create_durable_session_state(
        &session,
    ))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{False, Limit};

    #[test]
    fn absent_runtime_caps_use_the_current_authored_policy() {
        assert!(
            AuthoredSessionLimits::from_run_limits(None)
                .validate()
                .is_ok()
        );
        assert!(
            AuthoredSessionLimits::from_run_limits(Some(&RunSessionLimits::default()))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn declared_retired_caps_require_migration_even_when_false_or_zero() {
        for cap in [Limit::Value(0), Limit::Value(10), Limit::Off(False)] {
            let limits = RunSessionLimits {
                max_input_tokens_per_session: Some(cap),
                ..Default::default()
            };
            let error = AuthoredSessionLimits::from_run_limits(Some(&limits))
                .validate()
                .unwrap_err();
            assert!(error.to_string().contains("limits.session_usage"));
        }
    }
}
