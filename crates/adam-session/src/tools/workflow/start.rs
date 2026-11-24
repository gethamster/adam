//! Starting one durable workflow tool run (`execution/tools/workflow/start.ts`).

use adam_harness::coordination::PendingCoordinationEventMetadata;
use adam_protocol::stable_workflow_names::stable_workflow_id;
use adam_protocol::{
    JsonValue, SessionAuth, SessionTurn, ToolResultActionResult, WorkflowTaskRequest,
    WorkflowToolExecution, WorkflowToolRunOwner,
};
use adam_tasks::workflow_tool_runs::{
    BlockingWorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
    register_workflow_tool_run,
};
use adam_workflow::{StartOptions, WorkflowCtx};

use crate::child_session_runtime::SessionStateTransition;
use crate::durable_session_store::replace_durable_session_snapshot;
use crate::error::SessionResult;
use crate::session::state_cursor::SessionStateCursor;
use crate::tools::workflow::types::{WorkflowToolRunInput, WorkflowToolRunSession};

/// The workflow that owns one authored workflow-tool call.
pub fn workflow_tool_run_workflow_id() -> String {
    stable_workflow_id(adam_protocol::stable_workflow_names::WORKFLOW_TOOL_RUN_WORKFLOW_NAME)
}

/// Inputs for [`start_workflow_task`].
pub struct StartWorkflowTaskInput {
    /// `resolveWorkflowAgentMetadata(ctx)` as the dispatching step saw it; the body reads it
    /// back as `ctx.agents()`.
    pub agents: std::collections::BTreeMap<String, adam_definitions::tool::WorkflowAgentMetadata>,
    pub owner: WorkflowToolRunOwner,
    pub task: WorkflowTaskRequest,
    pub event: PendingCoordinationEventMetadata,
    /// Private original caller of an approved call; outer absence means ordinary admission.
    pub requester: Option<Option<adam_protocol::SessionAuthContext>>,
}

/// Starts one durable workflow task and records it on the owning session.
///
/// Returns a tool result only when the start itself failed: the run reports its own outcome
/// through the owner inbox.
pub async fn start_workflow_task(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    input: StartWorkflowTaskInput,
) -> SessionResult<Option<ToolResultActionResult>> {
    if !input.task.has_valid_admission() {
        return refuse_unadmitted_workflow_task(cursor, &input.task, &input.event)
            .await
            .map(Some);
    }
    let session = cursor.session_state().session().clone();
    let hook_token = ctx.random_id("wtr");
    // eve hands the run the turn's `auth` / `initiatorAuth` / `parentSession` read off the
    // durable context: a body's `ctx.get_token` resolves the requester principal from them.
    let serialized = cursor.serialized_context();
    let channel_context =
        if serialized.contains_key(adam_context::key_names::BUNDLE_CONTEXT_KEY_NAME) {
            let native_context = adam_context::deserialize_context(serialized.clone()).await?;
            Some(Box::new(crate::tools::channel_to::capture(
                &native_context,
                &session.session_id,
                &input.event.turn_id,
                &input.task.call_id,
            )?))
        } else {
            // Scripted/historical starts retain their old operations without acquiring send authority.
            None
        };
    let run_input = WorkflowToolRunInput {
        channel_context,
        agents: input.agents.clone(),
        call_id: input.task.call_id.clone(),
        execute_input: input.task.execute_input.clone(),
        hook_token: hook_token.clone(),
        input: input.task.input.clone(),
        owner: input.owner.clone(),
        session: WorkflowToolRunSession {
            auth: SessionAuth {
                current: input.requester.unwrap_or_else(|| {
                    durable_value(serialized, adam_context::keys::AUTH_KEY.name())
                }),
                initiator: durable_value(serialized, adam_context::keys::INITIATOR_AUTH_KEY.name()),
            },
            id: session.session_id.clone(),
            parent: durable_value(serialized, adam_context::keys::PARENT_SESSION_KEY.name()),
            turn: SessionTurn {
                id: input.event.turn_id.clone(),
                sequence: input.event.sequence,
            },
        },
        step_index: input.event.step_index,
        tool_name: input.task.tool_name.clone(),
        workflow_id: input.task.workflow_id.clone(),
        execution: WorkflowToolExecution::Blocking,
        task_id: None,
        initial_view: None,
        activity_observer: None,
    };
    let native_started =
        crate::session::delivery_publication::workflow_call_publication::publish_started(
            cursor,
            &input.task,
            &run_input,
        )
        .await
        .map_err(crate::session::delivery_publication::workflow_call_publication::boundary)?;
    let payload = serde_json::to_value(&run_input)?;
    let started = ctx
        .step(
            "startWorkflowToolRun",
            payload,
            move |step, input| async move {
                if native_started && step.attempt != 1 {
                    return Err(adam_workflow::StepError::fatal(
                        "A prior native workflow start has an uncertain outcome.",
                    ));
                }
                let handle = step
                    .engine()
                    .start(
                        &crate::tools::workflow::start::workflow_tool_run_workflow_id(),
                        input,
                        StartOptions::default(),
                    )
                    .await
                    .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                Ok(JsonValue::String(handle.run_id().to_string()))
            },
        )
        .await;
    let run_id = match started {
        Ok(value) => value.as_str().unwrap_or_default().to_string(),
        Err(error) => {
            if native_started {
                return Err(
                    crate::session::delivery_publication::workflow_call_publication::boundary(
                        error.into(),
                    ),
                );
            }
            return Ok(Some(ToolResultActionResult {
                parent_call_id: None,
                call_id: input.task.call_id.clone(),
                is_error: Some(true),
                kind: Default::default(),
                output: crate::workflow_errors::normalize_serializable_error(&error),
                tool_name: input.task.tool_name.clone(),
            }));
        }
    };
    let next_state = register_workflow_tool_run(
        session.state.as_ref(),
        BlockingWorkflowToolRun {
            call_id: input.task.call_id.clone(),
            tool_name: input.task.tool_name.clone(),
            origin: WorkflowToolRunOrigin {
                extra: Default::default(),
                turn_id: input.event.turn_id.clone(),
                step_index: input.event.step_index,
            },
            address: WorkflowToolRunAddress {
                extra: Default::default(),
                run_id,
                hook_token,
            },
            extra: Default::default(),
        }
        .into(),
    )
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    let next_session = crate::durable_session_store::DurableSession {
        state: next_state,
        ..session
    };
    let next = replace_durable_session_snapshot(cursor.session_state(), &next_session);
    cursor
        .apply(&SessionStateTransition {
            serialized_context: None,
            session_state: Some(next),
        })
        .await?;
    Ok(None)
}

/// One durable key's value out of a serialized context, when it is present and well-formed.
fn durable_value<T: serde::de::DeserializeOwned>(
    serialized: &adam_protocol::JsonObject,
    name: &str,
) -> Option<T> {
    serialized
        .get(name)
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
}

/// Refusal settles through the ordinary coordination-result path, keeping the original call
/// paired with its not-run result. Release only this call's blocking capacity, never siblings.
pub(crate) async fn refuse_unadmitted_workflow_task(
    cursor: &mut SessionStateCursor,
    task: &WorkflowTaskRequest,
    event: &PendingCoordinationEventMetadata,
) -> SessionResult<ToolResultActionResult> {
    let session = cursor.session_state().session().clone();
    let state = adam_tasks::remove_blocking_workflow_tool_runs(
        session.state.as_ref(),
        &event.turn_id,
        Some(&task.call_id),
    )
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    if state != session.state {
        let next = replace_durable_session_snapshot(
            cursor.session_state(),
            &crate::durable_session_store::DurableSession { state, ..session },
        );
        cursor
            .apply(&SessionStateTransition {
                serialized_context: None,
                session_state: Some(next),
            })
            .await?;
    }
    Ok(ToolResultActionResult {
        parent_call_id: None,
        call_id: task.call_id.clone(),
        is_error: Some(true),
        kind: Default::default(),
        output: serde_json::json!({
            "code":"TOOL_EXECUTION_DENIED",
            "message":"The workflow call was not started because its admission is missing or changed. Request the call again.",
            "tool":{"result":"not_run"}
        }),
        tool_name: task.tool_name.clone(),
    })
}
