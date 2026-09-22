//! The journaled boundary to the child-session runtime.
//!
//! Every [`ChildSessionRuntime`](crate::child_session_runtime::ChildSessionRuntime) call that does
//! work (rehydrating the run context and its compiled bundle, writing the session stream, resuming
//! a hook, starting or cancelling a child, posting a callback) is a `"use step"` function in eve
//! (`cancel-descendant-turns-step.ts`, `terminate-child-sessions-step.ts`,
//! `cancel-indexed-session-tasks-step.ts`, `proxied-deliver-step.ts`,
//! `subagents/parent-notification.ts`, `subagents/callback-step.ts`,
//! `subagents/event-proxy-step.ts`, `execution/tools/subagent/{invoke-step,task-cancel}.ts`). The
//! session workflow body calls them only through the wrappers here, so each runs inside a
//! `ctx.step` whose inputs and outputs are serializable and journaled:
//!
//! * on replay the recorded output is returned and the child call is never re-executed (no
//!   duplicate stream events, hook resumes, child starts or callbacks);
//! * the body never awaits a non-durable future (a cold compiled-bundle cache load, an HTTP
//!   request), which the executor reports as `REPLAY_DIVERGENCE`.
//!
//! Step names follow eve's step functions without the `Step` suffix, the convention the rest of
//! this crate uses (`settleCancelledTurn`, `createSession`, ...).

use std::future::Future;

use adam_harness::proxy_input_requests::AnswerHookRoute;
use adam_protocol::{
    DeliverHookPayload, JsonObject, JsonValue, RuntimeActionRequest, RuntimeActionResult,
    SubagentAuthorizationEventHookPayload, SubagentInputRequestHookPayload,
    TaskAgentRequestDelivery, TaskAuthorizationEventDelivery, TaskInputRequestDelivery, TokenUsage,
    TurnCaller, WorkflowToolAgentRequest, WorkflowToolRequest, WorkflowToolRunRequestMessage,
};
use adam_workflow::{RunWritable, StepError, WorkflowCtx};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;

use crate::child_session_runtime::{
    NotifyTurnCallerInput, RoutedDelivery, SessionStateTransition, SharedChildSessionRuntime,
};
use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};

/// Runs one child-facing call as a journaled step and decodes its recorded output.
///
/// `body` receives the step's own (journaled) input and must derive everything from it plus what
/// it owns; the runtime and any stream handle are captured by the caller's closure.
async fn child_step<T, F, Fut>(
    ctx: &WorkflowCtx,
    name: &str,
    input: JsonValue,
    body: F,
) -> SessionResult<T>
where
    T: DeserializeOwned,
    F: Fn(StepInput) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = SessionResult<JsonValue>> + Send + 'static,
{
    let value = ctx
        .step(name, input, move |_step, input| {
            let future = body(StepInput(input));
            async move {
                future
                    .await
                    .map_err(|error| StepError::fatal(error.to_string()))
            }
        })
        .await?;
    Ok(serde_json::from_value(value)?)
}

/// One step's journaled input, read field by field.
struct StepInput(JsonValue);

impl StepInput {
    fn optional<T: DeserializeOwned>(&self, name: &str) -> SessionResult<Option<T>> {
        self.0
            .get(name)
            .filter(|value| !value.is_null())
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(SessionError::from)
    }

    fn required<T: DeserializeOwned>(&self, name: &str) -> SessionResult<T> {
        self.optional(name)?.ok_or_else(|| {
            SessionError::message(format!("A child-session step input is missing `{name}`."))
        })
    }

    fn context(&self) -> SessionResult<JsonObject> {
        Ok(self.optional("serializedContext")?.unwrap_or_default())
    }

    fn state(&self) -> SessionResult<DurableSessionState> {
        self.required("sessionState")
    }
}

fn to_output<T: Serialize>(value: &T) -> SessionResult<JsonValue> {
    serde_json::to_value(value).map_err(SessionError::from)
}

/// `routeDeliverToChildren` → `routeProxiedDeliverStep`: routes a delivery's input responses to
/// the descendants that asked. Like eve, a session holding no proxied input request skips the
/// step boundary entirely: nothing in the delivery can be addressed to a child.
pub async fn route_deliver_to_children(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    delivery: DeliverHookPayload,
) -> SessionResult<RoutedDelivery> {
    if !session_state.has_proxy_input_requests {
        return Ok(RoutedDelivery::passthrough(delivery));
    }
    let children = children.clone();
    child_step(
        ctx,
        "routeProxiedDeliver",
        json!({
            "delivery": delivery,
            "serializedContext": serialized_context,
            "sessionState": session_state,
        }),
        move |input| {
            let children = children.clone();
            async move {
                let routed = children
                    .route_deliver_to_children(
                        &input.context()?,
                        &input.state()?,
                        input.required("delivery")?,
                    )
                    .await?;
                to_output(&routed)
            }
        },
    )
    .await
}

/// `cancelDescendantTurnsStep`.
pub async fn cancel_descendant_turns(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
) -> SessionResult<()> {
    let children = children.clone();
    child_step(
        ctx,
        "cancelDescendantTurns",
        json!({ "serializedContext": serialized_context, "sessionState": session_state }),
        move |input| {
            let children = children.clone();
            async move {
                children
                    .cancel_descendant_turns(&input.context()?, &input.state()?)
                    .await?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await
}

/// `terminateChildSessionsStep`.
pub async fn terminate_child_sessions(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
) -> SessionResult<()> {
    let children = children.clone();
    child_step(
        ctx,
        "terminateChildSessions",
        json!({ "serializedContext": serialized_context, "sessionState": session_state }),
        move |input| {
            let children = children.clone();
            async move {
                children
                    .terminate_child_sessions(&input.context()?, &input.state()?)
                    .await?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await
}

/// `cancelAllIndexedSessionTasksStep`.
pub async fn cancel_indexed_session_tasks(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
) -> SessionResult<SessionStateTransition> {
    let children = children.clone();
    child_step(
        ctx,
        "cancelAllIndexedSessionTasks",
        json!({ "serializedContext": serialized_context, "sessionState": session_state }),
        move |input| {
            let children = children.clone();
            async move {
                let transition = children
                    .cancel_indexed_session_tasks(&input.context()?, &input.state()?)
                    .await?;
                to_output(&transition)
            }
        },
    )
    .await
}

/// `resolveInitialTurnCallerStep`.
pub async fn resolve_initial_turn_caller(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
) -> SessionResult<Option<TurnCaller>> {
    let children = children.clone();
    child_step(
        ctx,
        "resolveInitialTurnCaller",
        json!({ "serializedContext": serialized_context }),
        move |input| {
            let children = children.clone();
            async move {
                let caller = children
                    .resolve_initial_turn_caller(&input.context()?)
                    .await?;
                to_output(&caller)
            }
        },
    )
    .await
}

/// `bindTurnCallerContextStep`.
pub async fn bind_turn_caller_context(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    caller: &TurnCaller,
    serialized_context: &JsonObject,
) -> SessionResult<JsonObject> {
    let children = children.clone();
    child_step(
        ctx,
        "bindTurnCallerContext",
        json!({ "caller": caller, "serializedContext": serialized_context }),
        move |input| {
            let children = children.clone();
            async move {
                let caller: TurnCaller = input.required("caller")?;
                let bound = children
                    .bind_turn_caller_context(&caller, input.context()?)
                    .await?;
                to_output(&bound)
            }
        },
    )
    .await
}

/// `notifyTurnCallerStep`.
pub async fn notify_turn_caller(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    notify: NotifyTurnCallerInput,
) -> SessionResult<()> {
    let children = children.clone();
    child_step(
        ctx,
        "notifyTurnCaller",
        json!({ "input": notify }),
        move |input| {
            let children = children.clone();
            async move {
                children
                    .notify_turn_caller(input.required("input")?)
                    .await?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await
}

/// `notifyCancelledTaskCallerStep`.
pub async fn notify_cancelled_task_caller(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    caller: Option<TurnCaller>,
    session_id: &str,
    usage: Option<TokenUsage>,
) -> SessionResult<()> {
    let children = children.clone();
    child_step(
        ctx,
        "notifyCancelledTaskCaller",
        json!({ "caller": caller, "sessionId": session_id, "usage": usage }),
        move |input| {
            let children = children.clone();
            async move {
                let session_id: String = input.required("sessionId")?;
                children
                    .notify_cancelled_task_caller(
                        input.optional("caller")?,
                        &session_id,
                        input.optional("usage")?,
                    )
                    .await?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await
}

/// The input both task-run settlement steps share.
fn settlement_input(
    serialized_context: &JsonObject,
    output: &JsonValue,
    is_error: bool,
    usage: Option<&TokenUsage>,
) -> JsonValue {
    json!({
        "serializedContext": serialized_context,
        "output": output,
        "isError": is_error,
        "usage": usage,
    })
}

/// `fireSessionCallbackStep`.
pub async fn fire_session_callback(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    output: &JsonValue,
    is_error: bool,
    usage: Option<&TokenUsage>,
) -> SessionResult<()> {
    let children = children.clone();
    child_step(
        ctx,
        "fireSessionCallback",
        settlement_input(serialized_context, output, is_error, usage),
        move |input| {
            let children = children.clone();
            async move {
                children
                    .fire_session_callback(
                        &input.context()?,
                        input.optional("output")?.unwrap_or(JsonValue::Null),
                        input.optional("isError")?.unwrap_or(false),
                        input.optional("usage")?,
                    )
                    .await?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await
}

/// `notifyDelegatedParentStep`.
pub async fn notify_delegated_parent(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    output: &JsonValue,
    is_error: bool,
    usage: Option<&TokenUsage>,
) -> SessionResult<()> {
    let children = children.clone();
    child_step(
        ctx,
        "notifyDelegatedParent",
        settlement_input(serialized_context, output, is_error, usage),
        move |input| {
            let children = children.clone();
            async move {
                children
                    .notify_delegated_parent(
                        &input.context()?,
                        input.optional("output")?.unwrap_or(JsonValue::Null),
                        input.optional("isError")?.unwrap_or(false),
                        input.optional("usage")?,
                    )
                    .await?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await
}

/// `runProxySubagentEventStep` for a child's (or a workflow tool body's) input request.
pub async fn proxy_subagent_input_request(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    payload: &SubagentInputRequestHookPayload,
    answer_hook: Option<&AnswerHookRoute>,
) -> SessionResult<SessionStateTransition> {
    let children = children.clone();
    child_step(
        ctx,
        "runProxySubagentEvent",
        json!({
            "answerHook": answer_hook,
            "hookPayload": payload,
            "serializedContext": serialized_context,
            "sessionState": session_state,
        }),
        move |input| {
            let children = children.clone();
            async move {
                let payload: SubagentInputRequestHookPayload = input.required("hookPayload")?;
                let answer_hook: Option<AnswerHookRoute> = input.optional("answerHook")?;
                let transition = children
                    .proxy_subagent_input_request(
                        &input.context()?,
                        &input.state()?,
                        &payload,
                        answer_hook.as_ref(),
                    )
                    .await?;
                to_output(&transition)
            }
        },
    )
    .await
}

/// `runProxySubagentEventStep` for a child's (or a workflow tool body's) authorization event.
pub async fn proxy_subagent_authorization_event(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    payload: &SubagentAuthorizationEventHookPayload,
) -> SessionResult<SessionStateTransition> {
    let children = children.clone();
    child_step(
        ctx,
        "runProxySubagentEvent",
        json!({
            "hookPayload": payload,
            "serializedContext": serialized_context,
            "sessionState": session_state,
        }),
        move |input| {
            let children = children.clone();
            async move {
                let payload: SubagentAuthorizationEventHookPayload =
                    input.required("hookPayload")?;
                let transition = children
                    .proxy_subagent_authorization_event(
                        &input.context()?,
                        &input.state()?,
                        &payload,
                    )
                    .await?;
                to_output(&transition)
            }
        },
    )
    .await
}

/// `emitRecordedTaskInputRequestStep`.
pub async fn emit_task_input_request(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    request: &TaskInputRequestDelivery,
) -> SessionResult<SessionStateTransition> {
    let children = children.clone();
    child_step(
        ctx,
        "emitRecordedTaskInputRequest",
        json!({
            "request": request,
            "serializedContext": serialized_context,
            "sessionState": session_state,
        }),
        move |input| {
            let children = children.clone();
            async move {
                let request: TaskInputRequestDelivery = input.required("request")?;
                let transition = children
                    .emit_task_input_request(&input.context()?, &input.state()?, &request)
                    .await?;
                to_output(&transition)
            }
        },
    )
    .await
}

/// `acceptTaskAuthorizationEventStep` + `runProxySubagentEventStep` for an authorization event a
/// background task delivered through its envelope. The acceptance check reads only the session
/// state the step already carries, so both halves share one boundary.
pub async fn apply_task_authorization_event(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    delivery: &TaskAuthorizationEventDelivery,
) -> SessionResult<SessionStateTransition> {
    let children = children.clone();
    child_step(
        ctx,
        "runProxySubagentEvent",
        json!({
            "delivery": delivery,
            "serializedContext": serialized_context,
            "sessionState": session_state,
        }),
        move |input| {
            let children = children.clone();
            async move {
                let delivery: TaskAuthorizationEventDelivery = input.required("delivery")?;
                let transition = children
                    .apply_task_authorization_event(&input.context()?, &input.state()?, &delivery)
                    .await?;
                to_output(&transition)
            }
        },
    )
    .await
}

/// The step an agent request runs under (`applyTaskAgentRequest` dispatches `agent-invoke`
/// through `dispatchTaskAgentInvocationStep` and `agent-settled` through
/// `settleTaskAgentInvocationStep`).
fn agent_request_step_name(request: &WorkflowToolAgentRequest) -> &'static str {
    match request {
        WorkflowToolAgentRequest::AgentInvoke { .. } => "dispatchTaskAgentInvocation",
        WorkflowToolAgentRequest::AgentSettled { .. } => "settleTaskAgentInvocation",
    }
}

/// `applyTaskAgentRequest` for a background task's envelope delivery.
#[allow(clippy::too_many_arguments)]
pub async fn apply_task_agent_request(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    session_writable: &RunWritable,
    delivery: &TaskAgentRequestDelivery,
    turn_id: &str,
    sequence: u64,
) -> SessionResult<SessionStateTransition> {
    let children = children.clone();
    let writable = session_writable.clone();
    child_step(
        ctx,
        agent_request_step_name(&delivery.request),
        json!({
            "delivery": delivery,
            "sequence": sequence,
            "serializedContext": serialized_context,
            "sessionState": session_state,
            "turnId": turn_id,
        }),
        move |input| {
            let children = children.clone();
            let writable = writable.clone();
            async move {
                let delivery: TaskAgentRequestDelivery = input.required("delivery")?;
                let turn_id: String = input.required("turnId")?;
                let transition = children
                    .apply_task_agent_request(
                        &input.context()?,
                        &input.state()?,
                        &writable,
                        &delivery,
                        &turn_id,
                        input.required("sequence")?,
                    )
                    .await?;
                to_output(&transition)
            }
        },
    )
    .await
}

/// `handleWorkflowToolRunRequest` → `applyTaskAgentRequest` for a workflow tool run's own
/// `agent-invoke` / `agent-settled` request.
pub async fn apply_workflow_agent_request(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    session_writable: &RunWritable,
    message: &WorkflowToolRunRequestMessage,
    admitted: bool,
) -> SessionResult<SessionStateTransition> {
    let WorkflowToolRequest::Agent(request) = &message.request else {
        return Ok(SessionStateTransition::default());
    };
    let children = children.clone();
    let writable = session_writable.clone();
    child_step(
        ctx,
        agent_request_step_name(request),
        json!({
            "admitted": admitted,
            "message": message,
            "serializedContext": serialized_context,
            "sessionState": session_state,
        }),
        move |input| {
            let children = children.clone();
            let writable = writable.clone();
            async move {
                let message: WorkflowToolRunRequestMessage = input.required("message")?;
                let transition = children
                    .apply_workflow_agent_request(
                        &input.context()?,
                        &input.state()?,
                        &writable,
                        &message,
                        input.required("admitted")?,
                    )
                    .await?;
                to_output(&transition)
            }
        },
    )
    .await
}

/// `cancelBackgroundAgentTask`: cancels every child turn a background task still claims. eve runs
/// it inside the step that dispatched the task control (`dispatchCoordinationStep` /
/// `cancelAllIndexedSessionTasksStep`); adam dispatches task controls from the body, so the
/// cancellation carries its own boundary.
pub async fn cancel_task_owned_work(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    task_id: &str,
) -> SessionResult<()> {
    let children = children.clone();
    child_step(
        ctx,
        "cancelBackgroundAgentTask",
        json!({
            "serializedContext": serialized_context,
            "sessionState": session_state,
            "taskId": task_id,
        }),
        move |input| {
            let children = children.clone();
            async move {
                let task_id: String = input.required("taskId")?;
                children
                    .cancel_task_owned_work(&input.context()?, &input.state()?, &task_id)
                    .await?;
                Ok(JsonValue::Null)
            }
        },
    )
    .await
}

/// `cancelAgentInvocationOwnerStep` + `releaseAgentInvocationOwnerStep`: cancels every child turn
/// a settled workflow tool run (or background task) still claims, then releases its leases.
pub async fn release_workflow_agent_owner(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    owner_id: &str,
    cancelled: bool,
) -> SessionResult<SessionStateTransition> {
    let input = json!({
        "cancelled": cancelled,
        "ownerId": owner_id,
        "serializedContext": serialized_context,
        "sessionState": session_state,
    });
    let cancel_children = children.clone();
    child_step::<(), _, _>(
        ctx,
        "cancelAgentInvocationOwner",
        input.clone(),
        move |input| {
            let children = cancel_children.clone();
            async move {
                let owner_id: String = input.required("ownerId")?;
                // eve logs and swallows a failed cancellation: the owner's outcome is accepted
                // regardless.
                if let Err(error) = children
                    .cancel_workflow_agent_owner(&input.context()?, &input.state()?, &owner_id)
                    .await
                {
                    tracing::warn!(
                        owner_id = %owner_id,
                        %error,
                        "failed to cancel workflow-owned agent turn"
                    );
                }
                Ok(JsonValue::Null)
            }
        },
    )
    .await?;
    let children = children.clone();
    child_step(ctx, "releaseAgentInvocationOwner", input, move |input| {
        let children = children.clone();
        async move {
            let owner_id: String = input.required("ownerId")?;
            let transition = children
                .release_workflow_agent_owner(
                    &input.context()?,
                    &input.state()?,
                    &owner_id,
                    input.optional("cancelled")?.unwrap_or(false),
                )
                .await?;
            to_output(&transition)
        }
    })
    .await
}

/// The agent-delegation half of `dispatchCoordinationStep`.
pub async fn dispatch_agent_coordination(
    ctx: &WorkflowCtx,
    children: &SharedChildSessionRuntime,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    requests: &[RuntimeActionRequest],
) -> SessionResult<(SessionStateTransition, Vec<RuntimeActionResult>)> {
    let children = children.clone();
    let (transition, results): (SessionStateTransition, Vec<RuntimeActionResult>) = child_step(
        ctx,
        "dispatchAgentCoordination",
        json!({
            "requests": requests,
            "serializedContext": serialized_context,
            "sessionState": session_state,
        }),
        move |input| {
            let children = children.clone();
            async move {
                let requests: Vec<RuntimeActionRequest> = input.required("requests")?;
                let dispatched = children
                    .dispatch_agent_coordination(&input.context()?, &input.state()?, &requests)
                    .await?;
                to_output(&dispatched)
            }
        },
    )
    .await?;
    Ok((transition, results))
}
