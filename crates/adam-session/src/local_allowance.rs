//! Invocation allowance admission inside the existing child turnStep boundary.

use adam_harness::local_allowance::{
    AllowanceAmounts, ChildAllowance, ChildAllowancePhase, RESERVATION_WAIT_KEY,
    activate_child_allowance, close_child_allowance, pause_child_for_allowance,
    read_child_allowance, write_child_allowance,
};
use adam_harness::turn_tag_state::get_session_token_usage;
use adam_harness::types::HarnessSession;
use adam_protocol::{LocalAllowanceCheckpoint, LocalAllowanceDelivery, SessionParent};

use crate::durable_session_store::{read_durable_session, replace_durable_session_snapshot};
use crate::error::{SessionError, SessionResult};
use crate::session::entry_input::WorkflowEntryInput;
use crate::session::pending_turn_state::derive_pending_state;
use crate::session::turn_step_types::{
    DurableStepAction, DurableStepResult, DurableStepResultFields, TurnStepInput,
};
use adam_protocol::WorkflowToolRunRequestMessage;
use adam_workflow::Step;
use adam_workflow::{Engine, StepStatus};

mod legacy;
pub use legacy::reconcile_legacy_allowances;

pub async fn reconcile_parent_snapshot(
    engine: &Engine,
    snapshot: &mut crate::durable_session_store::DurableSessionState,
) -> SessionResult<()> {
    if adam_harness::local_allowance::read_parent_allowances(snapshot.session_state())
        .map_err(accounting_error)?
        .is_none()
    {
        let parent = legacy::budget_session(snapshot)?;
        let reconciled = reconcile_legacy_allowances(engine, &parent).await?;
        snapshot.snapshot.session.state = reconciled.state;
    }
    Ok(())
}

pub enum PreparedAllowanceTurn {
    Ready(TurnStepInput),
    Checkpoint(DurableStepResult),
}

pub fn prepare_allowance_turn(
    mut input: TurnStepInput,
    parent: Option<&SessionParent>,
    local_child: bool,
) -> SessionResult<PreparedAllowanceTurn> {
    let only_delivery = input
        .input
        .as_ref()
        .is_some_and(|payload| payload.control.is_none() && payload.runtime_results.is_none());
    let mut control = None;
    if let Some(delivery) = input
        .input
        .as_mut()
        .and_then(|payload| payload.delivery.as_mut())
    {
        for payload in &mut delivery.payloads {
            if let Some(next) = payload.local_allowance.take()
                && control.replace(next).is_some()
            {
                return Err(SessionError::message(
                    "A turn cannot consume conflicting local allowance controls.",
                ));
            }
        }
        if control.is_some()
            && only_delivery
            && delivery.caller.is_none()
            && delivery
                .payloads
                .iter()
                .all(|payload| *payload == Default::default())
        {
            input.input = None;
        }
    }
    if !local_child {
        if control.is_some() {
            return Err(SessionError::message(
                "A root or remote session cannot accept a local child allowance.",
            ));
        }
        let mut durable = read_durable_session(&input.session_state)?;
        if let Some(state) = durable.state.as_mut() {
            state.remove(RESERVATION_WAIT_KEY);
        }
        input.session_state = replace_durable_session_snapshot(&input.session_state, &durable);
        return Ok(PreparedAllowanceTurn::Ready(input));
    }
    let parent = parent.ok_or_else(|| {
        SessionError::message("A local allowance requires immutable parent lineage.")
    })?;
    let mut durable = read_durable_session(&input.session_state)?;
    let mut session = HarnessSession {
        session_id: durable.session_id.clone(),
        root_session_id: durable.root_session_id.clone(),
        continuation_token: durable.continuation_token.clone(),
        state: durable.state.take(),
        limits: durable.limits,
        history: std::mem::take(&mut durable.history),
        ..Default::default()
    };
    session = session.with_state_entry(RESERVATION_WAIT_KEY, serde_json::Value::Bool(false));
    let mut requested = None;
    match control {
        Some(LocalAllowanceDelivery::Grant { allowance }) => {
            if allowance.identity.parent_session_id != parent.session_id {
                return Err(SessionError::message(
                    "The allowance issuer is not this child's immutable parent.",
                ));
            }
            session = activate_child_allowance(&session, &allowance).map_err(accounting_error)?;
        }
        Some(LocalAllowanceDelivery::Checkpoint { checkpoint }) => {
            if checkpoint.parent_session_id != parent.session_id
                || checkpoint.child_session_id != session.session_id
            {
                return Err(SessionError::message(
                    "Checkpoint control targets another child or parent.",
                ));
            }
            requested = Some(checkpoint.operation_id);
        }
        None => {}
    }
    let previous = read_child_allowance(session.state.as_ref()).map_err(accounting_error)?;
    let mut state = previous.unwrap_or_else(|| {
        let operation_id = adam_harness::handles::operation_id::derive_agent_operation_id(
            &parent.call_id,
            &parent.session_id,
            &parent.turn.id,
        );
        ChildAllowance {
            parent_session_id: parent.session_id.clone(),
            operation_id: operation_id.clone(),
            allowance: None,
            phase: ChildAllowancePhase::AwaitingGrant,
            baseline: get_session_token_usage(&session),
            checkpoint: LocalAllowanceCheckpoint {
                parent_session_id: parent.session_id.clone(),
                child_session_id: session.session_id.clone(),
                operation_id,
                sequence: 0,
            },
            checkpoint_usage: get_session_token_usage(&session),
            nested_outstanding: AllowanceAmounts::default(),
            nested_unknown: false,
            checkpoint_notification: false,
            resume_requested: true,
        }
    });
    if let Some(operation) = requested {
        state.operation_id = operation.clone();
        state.checkpoint.operation_id = operation;
        state.phase = ChildAllowancePhase::AwaitingGrant;
        state.resume_requested = true;
    }
    if state.phase != ChildAllowancePhase::Active {
        state.checkpoint_notification = false;
        let resume = input.input.is_some() || state.resume_requested;
        session = write_child_allowance(&session, &state).map_err(accounting_error)?;
        if input.input.is_none() {
            session = pause_child_for_allowance(&session, resume).map_err(accounting_error)?;
            let state = read_child_allowance(session.state.as_ref())
                .map_err(accounting_error)?
                .ok_or_else(|| {
                    SessionError::message("A checkpoint park lost its allowance binding.")
                })?;
            let mut pending = derive_pending_state(&session);
            pending.allowance_checkpoint = Some(state.checkpoint);
            durable.state = session.state;
            durable.history = session.history;
            return Ok(PreparedAllowanceTurn::Checkpoint(DurableStepResult {
                action: DurableStepAction::Park {
                    pending,
                    settled: None,
                },
                fields: DurableStepResultFields {
                    workflow_agents: Default::default(),
                    background_task_context: None,
                    background_task_state: None,
                    background_tasks: None,
                    serialized_context: input.serialized_context,
                    session_state: replace_durable_session_snapshot(&input.session_state, &durable),
                },
            }));
        }
    }
    durable.state = session.state;
    durable.history = session.history;
    input.session_state = replace_durable_session_snapshot(&input.session_state, &durable);
    Ok(PreparedAllowanceTurn::Ready(input))
}

pub fn finish_allowance_turn(result: &mut DurableStepResult) -> SessionResult<()> {
    let mut durable = read_durable_session(&result.fields.session_state)?;
    let session = HarnessSession {
        session_id: durable.session_id.clone(),
        state: durable.state.clone(),
        limits: durable.limits,
        ..Default::default()
    };
    match &mut result.action {
        DurableStepAction::Done { .. } => {
            durable.state = close_child_allowance(&session)
                .map_err(accounting_error)?
                .state;
            result.fields.session_state =
                replace_durable_session_snapshot(&result.fields.session_state, &durable);
        }
        DurableStepAction::Park {
            pending,
            settled: Some(_),
        } if pending
            .pending_coordination_call_ids
            .as_ref()
            .is_none_or(|ids| ids.is_empty()) =>
        {
            let closed = close_child_allowance(&session).map_err(accounting_error)?;
            if let Some(state) =
                read_child_allowance(closed.state.as_ref()).map_err(accounting_error)?
            {
                pending.allowance_checkpoint = Some(state.checkpoint);
            }
            durable.state = closed.state;
            result.fields.session_state =
                replace_durable_session_snapshot(&result.fields.session_state, &durable);
        }
        DurableStepAction::Park {
            pending,
            settled: None,
        } => {
            if let Some(mut state) =
                read_child_allowance(session.state.as_ref()).map_err(accounting_error)?
                && state.phase == ChildAllowancePhase::AwaitingGrant
            {
                if !state.checkpoint_notification {
                    let paused =
                        pause_child_for_allowance(&session, true).map_err(accounting_error)?;
                    state = read_child_allowance(paused.state.as_ref())
                        .map_err(accounting_error)?
                        .ok_or_else(|| {
                            SessionError::message("The maintenance checkpoint lost its binding.")
                        })?;
                    durable.state = paused.state;
                    result.fields.session_state =
                        replace_durable_session_snapshot(&result.fields.session_state, &durable);
                }
                pending.allowance_checkpoint = Some(state.checkpoint);
            }
        }
        _ => {}
    }
    Ok(())
}

fn accounting_error(error: adam_harness::error::HarnessError) -> SessionError {
    SessionError::message(error.to_string())
}
pub struct CommittedChild {
    pub session: HarnessSession,
    pub allowance: Option<ChildAllowance>,
    pub closed: bool,
    pub boundary_step_id: String,
}

pub async fn committed_child(
    engine: &Engine,
    parent_id: &str,
    child_id: &str,
) -> SessionResult<Option<CommittedChild>> {
    committed_child_at(engine, parent_id, child_id, None).await
}

async fn committed_child_at(
    engine: &Engine,
    parent_id: &str,
    child_id: &str,
    checkpoint: Option<&LocalAllowanceCheckpoint>,
) -> SessionResult<Option<CommittedChild>> {
    let run = engine.store().get_run(child_id).await?;
    let context = run
        .input
        .get("serializedContext")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| SessionError::message("The child has no immutable session context."))?;
    if crate::eve_workflow_attributes::read_parent_session_id(context).as_deref() != Some(parent_id)
    {
        return Err(SessionError::message(
            "A child receipt does not belong to this parent.",
        ));
    }
    let mut steps = engine.store().list_steps(child_id).await?;
    steps.sort_unstable_by(|left, right| right.step_id.cmp(&left.step_id));
    for step in steps {
        if !matches!(step.step_name.as_str(), "turnStep" | "settleCancelledTurn")
            && !(step.step_name == "terminateChildSessions"
                && step
                    .output
                    .as_ref()
                    .is_some_and(|output| output.get("localAllowanceClosure").is_some()))
        {
            continue;
        }
        if step.status != StepStatus::Completed {
            if checkpoint.is_none() {
                return Ok(None);
            }
            continue;
        }
        let output = step.output.as_ref().ok_or_else(|| {
            SessionError::message("A completed child turn has no durable output.")
        })?;
        let (durable, settled) = if step.step_name == "terminateChildSessions" {
            let snapshot = serde_json::from_value(output["localAllowanceClosure"].clone())?;
            (read_durable_session(&snapshot)?, true)
        } else if step.step_name == "settleCancelledTurn" {
            let snapshot = serde_json::from_value(output["sessionState"].clone())?;
            (read_durable_session(&snapshot)?, true)
        } else {
            let result: DurableStepResult = serde_json::from_value(output.clone())?;
            let settled = matches!(
                result.action,
                DurableStepAction::Done { .. }
                    | DurableStepAction::Park {
                        settled: Some(_),
                        ..
                    }
            );
            (read_durable_session(&result.fields.session_state)?, settled)
        };
        if durable.session_id != child_id {
            return Err(SessionError::message(
                "A committed child turn names another session.",
            ));
        }
        let session = HarnessSession {
            session_id: durable.session_id,
            root_session_id: durable.root_session_id,
            continuation_token: durable.continuation_token,
            state: durable.state,
            limits: durable.limits,
            history: durable.history,
            ..Default::default()
        };
        let allowance = read_child_allowance(session.state.as_ref())?;
        let closed = match &allowance {
            Some(state) => {
                if state.parent_session_id != parent_id
                    || state.checkpoint.parent_session_id != parent_id
                    || state.checkpoint.child_session_id != child_id
                    || state.operation_id != state.checkpoint.operation_id
                    || state.allowance.as_ref().is_some_and(|grant| {
                        grant.identity.parent_session_id != parent_id
                            || grant.identity.child_session_id != child_id
                    })
                {
                    return Err(SessionError::message(
                        "A committed child checkpoint changes its immutable binding.",
                    ));
                }
                state.phase != ChildAllowancePhase::Active
            }
            None => settled,
        };
        if let Some(expected) = checkpoint
            && (!closed
                || allowance
                    .as_ref()
                    .is_none_or(|state| state.checkpoint != *expected))
        {
            continue;
        }
        return Ok(Some(CommittedChild {
            session,
            allowance,
            closed,
            boundary_step_id: step.step_id,
        }));
    }
    Ok(None)
}

pub async fn committed_checkpoint(
    engine: &Engine,
    checkpoint: &LocalAllowanceCheckpoint,
) -> SessionResult<CommittedChild> {
    committed_child_at(
        engine,
        &checkpoint.parent_session_id,
        &checkpoint.child_session_id,
        Some(checkpoint),
    )
    .await?
    .ok_or_else(|| SessionError::message("A checkpoint has no matching committed no-spend state."))
}

/// Whether `prior` was closed by a committed settled child turn, so its owner already received
/// that invocation's result and a later resume request is a continuation, not the original work.
pub async fn has_prior_settlement(
    engine: &Engine,
    checkpoint: &LocalAllowanceCheckpoint,
    prior: Option<&adam_protocol::LocalInvocationAllowance>,
) -> SessionResult<bool> {
    let Some(prior) = prior else {
        return Ok(false);
    };
    let steps = engine
        .store()
        .list_steps(&checkpoint.child_session_id)
        .await?;
    for step in steps
        .iter()
        .filter(|step| step.step_name == "turnStep" && step.status == StepStatus::Completed)
    {
        let Some(output) = &step.output else { continue };
        let result: DurableStepResult = serde_json::from_value(output.clone())?;
        if !matches!(
            result.action,
            DurableStepAction::Done { .. }
                | DurableStepAction::Park {
                    settled: Some(_),
                    ..
                }
        ) {
            continue;
        }
        let durable = read_durable_session(&result.fields.session_state)?;
        if read_child_allowance(durable.state.as_ref())?.is_some_and(|state| {
            state.phase == ChildAllowancePhase::Closed
                && state.parent_session_id == checkpoint.parent_session_id
                && state.allowance.as_ref() == Some(prior)
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub async fn closure_receipt(
    engine: &Engine,
    child_id: &str,
    call_id: &str,
) -> SessionResult<Option<LocalAllowanceCheckpoint>> {
    let run = match engine.store().get_run(child_id).await {
        Ok(run) => run,
        Err(adam_workflow::WorldError::RunNotFound(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let original: WorkflowEntryInput = serde_json::from_value(run.input)?;
    let Some(parent_id) =
        crate::eve_workflow_attributes::read_parent_session_id(&original.serialized_context)
    else {
        return Ok(None);
    };
    let child = committed_child(engine, &parent_id, child_id)
        .await?
        .ok_or_else(|| {
            SessionError::message("A local child result has no committed settlement.")
        })?;
    let Some(state) = child.allowance else {
        return Ok(None);
    };
    if !child.closed || state.phase != ChildAllowancePhase::Closed {
        return Err(SessionError::message(
            "A local child cannot complete its caller from a nonterminal allowance checkpoint.",
        ));
    }
    if state
        .allowance
        .as_ref()
        .is_some_and(|allowance| allowance.identity.call_id != call_id)
    {
        return Err(SessionError::message(
            "The closed allowance belongs to another caller invocation.",
        ));
    }
    Ok(Some(state.checkpoint))
}
pub(crate) fn admitted_owner_request(
    steps: &[Step],
    parent_id: &str,
    operation_id: &str,
) -> SessionResult<WorkflowToolRunRequestMessage> {
    for step in steps.iter().rev() {
        if step.step_name != "dispatchTaskAgentInvocation"
            || step
                .input
                .get("admitted")
                .and_then(serde_json::Value::as_bool)
                != Some(true)
        {
            continue;
        }
        let Some(message) = step.input.get("message") else {
            continue;
        };
        let message: WorkflowToolRunRequestMessage = serde_json::from_value(message.clone())?;
        let adam_protocol::WorkflowToolRequest::Agent(
            adam_protocol::WorkflowToolAgentRequest::AgentInvoke { invocation_id, .. },
        ) = &message.request
        else {
            continue;
        };
        let operation = adam_harness::handles::operation_id::derive_agent_operation_id(
            invocation_id,
            parent_id,
            &message.from.turn_id,
        );
        if operation == operation_id {
            return Ok(message);
        }
    }
    Err(SessionError::message(
        "A checkpoint has no matching admitted owner invocation.",
    ))
}

pub(crate) fn admitted_owner_binding(
    steps: &[Step],
    parent_id: &str,
    operation_id: &str,
) -> SessionResult<(String, String)> {
    for step in steps
        .iter()
        .rev()
        .filter(|step| step.step_name == "dispatchTaskAgentInvocation")
    {
        let Some(delivery) = step.input.get("delivery") else {
            continue;
        };
        let delivery: adam_protocol::TaskAgentRequestDelivery =
            serde_json::from_value(delivery.clone())?;
        let adam_protocol::WorkflowToolAgentRequest::AgentInvoke { invocation_id, .. } =
            &delivery.request
        else {
            continue;
        };
        let turn_id = step
            .input
            .get("turnId")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                SessionError::message("The admitted task invocation has no original turn identity.")
            })?;
        if adam_harness::handles::operation_id::derive_agent_operation_id(
            invocation_id,
            parent_id,
            turn_id,
        ) == operation_id
        {
            return Ok((delivery.task_id, delivery.reply_to));
        }
    }
    let message = admitted_owner_request(steps, parent_id, operation_id)?;
    Ok((
        message.from.task_id.unwrap_or(message.from.run_id),
        message.reply_to,
    ))
}

pub async fn owner_invocation_route(
    engine: &Engine,
    parent_id: &str,
    operation_id: &str,
) -> SessionResult<(WorkflowToolRunRequestMessage, String)> {
    let steps = engine.store().list_steps(parent_id).await?;
    let message = admitted_owner_request(&steps, parent_id, operation_id)?;
    let mut after = 0;
    let inbox = loop {
        let page = engine.store().list_events(parent_id, after, 500).await?;
        if page.is_empty() {
            return Err(SessionError::message(
                "The admitted owner request has no durable inbox receipt.",
            ));
        }
        after = page.last().expect("nonempty page").slot;
        let found = page.into_iter().find_map(|event| {
            let adam_workflow::EventData::HookReceived {
                token: Some(token),
                payload,
            } = event.data
            else {
                return None;
            };
            if payload.get("kind").and_then(serde_json::Value::as_str) != Some("request") {
                return None;
            }
            let received: WorkflowToolRunRequestMessage = serde_json::from_value(payload).ok()?;
            (received.from == message.from
                && received.reply_to == message.reply_to
                && received.request == message.request)
                .then_some(token)
        });
        if let Some(inbox) = found {
            break inbox;
        }
    };
    let hook = engine.get_hook_by_token(&inbox).await?;
    if hook.run_id != parent_id {
        return Err(SessionError::message(
            "The checkpoint's recorded inbox is no longer owned by its parent.",
        ));
    }
    Ok((message, inbox))
}

pub async fn notify_checkpoint(
    engine: &Engine,
    checkpoint: &LocalAllowanceCheckpoint,
) -> SessionResult<()> {
    committed_checkpoint(engine, checkpoint).await?;
    let steps = engine
        .store()
        .list_steps(&checkpoint.parent_session_id)
        .await?;
    for step in steps
        .iter()
        .rev()
        .filter(|step| step.step_name == "dispatchTaskAgentInvocation")
    {
        let Some(delivery) = step.input.get("delivery") else {
            continue;
        };
        let mut delivery: adam_protocol::TaskAgentRequestDelivery =
            serde_json::from_value(delivery.clone())?;
        let adam_protocol::WorkflowToolAgentRequest::AgentInvoke { invocation_id, .. } =
            &delivery.request
        else {
            continue;
        };
        let turn_id = step
            .input
            .get("turnId")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                SessionError::message(
                    "The admitted task checkpoint route has no original turn identity.",
                )
            })?;
        if adam_harness::handles::operation_id::derive_agent_operation_id(
            invocation_id,
            &checkpoint.parent_session_id,
            turn_id,
        ) != checkpoint.operation_id
        {
            continue;
        }
        delivery.request = adam_protocol::WorkflowToolAgentRequest::AllowanceCheckpoint {
            checkpoint: checkpoint.clone(),
        };
        let command = adam_protocol::SendCommand {
            payload: adam_protocol::DeliverPayload {
                task: Some(adam_protocol::DeliverTaskEnvelope {
                    agent_requests: Some(vec![delivery]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            task_delivery_id: Some(format!(
                "allowance-checkpoint:{}:{}:{}",
                checkpoint.child_session_id, checkpoint.operation_id, checkpoint.sequence
            )),
            ..Default::default()
        };
        crate::session_inbox::resume::resume_session_inbox(
            engine,
            &crate::session_inbox::resume::SessionAddress::session(&checkpoint.parent_session_id),
            serde_json::to_value(command)?,
        )
        .await?;
        return Ok(());
    }
    let (mut message, inbox) = owner_invocation_route(
        engine,
        &checkpoint.parent_session_id,
        &checkpoint.operation_id,
    )
    .await?;
    message.request = adam_protocol::WorkflowToolRequest::Agent(
        adam_protocol::WorkflowToolAgentRequest::AllowanceCheckpoint {
            checkpoint: checkpoint.clone(),
        },
    );
    let mut payload = serde_json::to_value(message)?;
    payload
        .as_object_mut()
        .expect("request messages serialize as objects")
        .insert("kind".into(), serde_json::Value::String("request".into()));
    engine.resume_hook(&inbox, payload).await?;
    Ok(())
}

pub fn terminal_closure_snapshot(
    context: &adam_protocol::JsonObject,
    snapshot: &crate::durable_session_store::DurableSessionState,
) -> SessionResult<Option<crate::durable_session_store::DurableSessionState>> {
    if crate::eve_workflow_attributes::read_parent_session_id(context).is_none()
        || context
            .get("eve.channel")
            .and_then(|channel| channel.get("kind"))
            .and_then(serde_json::Value::as_str)
            != Some("subagent")
    {
        return Ok(None);
    }
    let mut durable = read_durable_session(snapshot)?;
    let session = HarnessSession {
        session_id: durable.session_id.clone(),
        state: durable.state.clone(),
        limits: durable.limits,
        ..Default::default()
    };
    durable.state = close_child_allowance(&session)
        .map_err(accounting_error)?
        .state;
    Ok(Some(replace_durable_session_snapshot(snapshot, &durable)))
}

/// The checkpoint that the committed `terminateChildSessions` closure snapshot carries. It is
/// derived from the same deterministic inputs as that snapshot, so the workflow body does no I/O.
pub fn terminal_closure_checkpoint(
    context: &adam_protocol::JsonObject,
    snapshot: &crate::durable_session_store::DurableSessionState,
) -> SessionResult<Option<LocalAllowanceCheckpoint>> {
    let Some(closed) = terminal_closure_snapshot(context, snapshot)? else {
        return Ok(None);
    };
    let durable = read_durable_session(&closed)?;
    Ok(read_child_allowance(durable.state.as_ref())
        .map_err(accounting_error)?
        .filter(|state| state.allowance.is_some() && state.phase == ChildAllowancePhase::Closed)
        .map(|state| state.checkpoint))
}

pub async fn send_allowance_control(
    engine: &Engine,
    child_id: &str,
    control: LocalAllowanceDelivery,
    delivery_id: String,
) -> SessionResult<()> {
    let command = adam_protocol::SendCommand {
        delivery_id: Some(delivery_id),
        payload: adam_protocol::DeliverPayload {
            local_allowance: Some(control),
            ..Default::default()
        },
        ..Default::default()
    };
    crate::session_inbox::resume::resume_session_inbox(
        engine,
        &crate::session_inbox::resume::SessionAddress::session(child_id),
        serde_json::to_value(command)?,
    )
    .await?;
    Ok(())
}

pub async fn invocation_request(
    engine: &Engine,
    parent_id: &str,
    operation_id: &str,
) -> SessionResult<(String, String, adam_protocol::InternalAgentInput)> {
    let mut steps = engine.store().list_steps(parent_id).await?;
    steps.sort_unstable_by(|left, right| left.step_id.cmp(&right.step_id));
    for step in steps
        .into_iter()
        .filter(|step| step.step_name == "dispatchTaskAgentInvocation")
    {
        let (owner, reply_to, turn, request) = if step
            .input
            .get("admitted")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
        {
            let message: WorkflowToolRunRequestMessage =
                serde_json::from_value(step.input["message"].clone())?;
            let adam_protocol::WorkflowToolRequest::Agent(request) = message.request else {
                continue;
            };
            (
                message.from.task_id.unwrap_or(message.from.run_id),
                message.reply_to,
                message.from.turn_id,
                request,
            )
        } else if let Some(delivery) = step.input.get("delivery") {
            let delivery: adam_protocol::TaskAgentRequestDelivery =
                serde_json::from_value(delivery.clone())?;
            let turn = step
                .input
                .get("turnId")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| {
                    SessionError::message("A task invocation has no original turn identity.")
                })?;
            (
                delivery.task_id,
                delivery.reply_to,
                turn.to_owned(),
                delivery.request,
            )
        } else {
            continue;
        };
        if let adam_protocol::WorkflowToolAgentRequest::AgentInvoke {
            input,
            invocation_id,
        } = request
            && adam_harness::handles::operation_id::derive_agent_operation_id(
                &invocation_id,
                parent_id,
                &turn,
            ) == operation_id
        {
            return Ok((owner, reply_to, input));
        }
    }
    Err(SessionError::message(
        "No original admitted invocation matches the local child.",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{
        DeliverHookPayload, DeliverPayload, LocalInvocationAllowance, LocalInvocationIdentity,
        SessionTurn,
    };

    fn parent() -> SessionParent {
        SessionParent {
            call_id: "call-1".into(),
            root_session_id: "parent".into(),
            session_id: "parent".into(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
        }
    }

    fn forged(issuer: &str) -> TurnStepInput {
        let grant = LocalInvocationAllowance {
            identity: LocalInvocationIdentity {
                parent_session_id: issuer.into(),
                child_session_id: "child".into(),
                operation_id: "operation".into(),
                owner_id: "owner".into(),
                node_id: "__root__".into(),
                request_fingerprint: "fingerprint".into(),
                call_id: "call-1".into(),
            },
            generation: 1,
            limits: Default::default(),
        };
        TurnStepInput {
            abort: None,
            steering: None,
            input: Some(crate::session::turn_step_types::TurnStepPayload::delivery(
                DeliverHookPayload {
                    payloads: vec![DeliverPayload {
                        local_allowance: Some(LocalAllowanceDelivery::Grant { allowance: grant }),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )),
            serialized_context: Default::default(),
            session_state: crate::durable_session_store::create_durable_session_state(
                &HarnessSession {
                    session_id: "child".into(),
                    ..Default::default()
                },
            ),
        }
    }

    #[test]
    fn a_grant_from_anyone_but_the_immutable_parent_is_rejected() {
        let Err(error) = prepare_allowance_turn(forged("attacker"), Some(&parent()), true) else {
            panic!("a forged issuer must not fund the child");
        };
        assert!(error.to_string().contains("immutable parent"), "{error}");
    }

    #[test]
    fn a_root_or_remote_session_cannot_accept_any_local_grant() {
        assert!(prepare_allowance_turn(forged("parent"), None, false).is_err());
        assert!(prepare_allowance_turn(forged("parent"), Some(&parent()), false).is_err());
    }
}
