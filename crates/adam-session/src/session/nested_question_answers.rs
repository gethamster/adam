//! A forwarded question retires only after its actual local child acknowledges the answer.
use super::delivery_publication::{fact, publish as publish_facts, settlement_fact, step_error};
use super::delivery_settlement::verified_relay_routing_for_run;
use super::delivery_state::{DeliveryOrigin, DeliveryState, invalid, verify_completed};
use super::task_interactions::retained_request;
use super::workflow_authorizations::completed;
use crate::child_session_runtime::{NativeRelayAnswerDisposition, NativeRelayRequest};
use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::AgentHandle;
use adam_protocol::{
    DeliveryOutcome, InputResolutionOutcome, InputResponse, JsonValue, SubagentAuthorizationEvent,
    SubagentAuthorizationEventHookPayload,
};
use adam_workflow::store::{
    SessionCompletedSource, SessionDeliveryConsumption, SessionDeliverySettlement,
    SessionTerminalDelta, SessionTerminalInteraction,
};
use adam_workflow::{StepCtx, StepStatus, WorkflowCtx};

fn source(step: &adam_workflow::Step) -> SessionResult<SessionCompletedSource> {
    Ok(SessionCompletedSource {
        proof: None,
        step_id: step.step_id.clone(),
        input: step.input.clone(),
        output: step.output.clone().ok_or_else(|| invalid())?,
    })
}
fn matching_input(input: &JsonValue, response: &InputResponse) -> SessionResult<bool> {
    let delivery: adam_protocol::DeliverHookPayload =
        serde_json::from_value(input["delivery"].clone())?;
    Ok(delivery
        .payloads
        .iter()
        .flat_map(|p| p.input_responses.iter().flatten())
        .any(|r| r == response))
}
async fn child_ack(
    step: &StepCtx,
    child: &str,
    response: &InputResponse,
) -> SessionResult<(Option<SessionCompletedSource>, bool)> {
    let run = step.engine.store().get_run(child).await?;
    if run.workflow_name != adam_protocol::stable_workflow_names::workflow_entry_workflow_id() {
        return Err(invalid());
    }
    let steps = step.engine.store().list_steps(child).await?;
    let mut found = None;
    let mut pending = false;
    for native in steps
        .iter()
        .filter(|s| s.step_name == "routeProxiedDeliver")
    {
        if !matching_input(&native.input, response)? {
            continue;
        }
        if matches!(native.status, StepStatus::Running | StepStatus::Pending) {
            pending = true;
            continue;
        }
        if native.status != StepStatus::Completed {
            continue;
        }
        let source = source(native)?;
        let Some(routing) =
            verified_relay_routing_for_run(step.engine.store(), child, &source).await?
        else {
            continue;
        };
        if routing.answers.iter().any(|a| {
            a.disposition == NativeRelayAnswerDisposition::Answered
                && a.response == *response
                && a.request.request.request_id == response.request_id
        }) && found.replace(source).is_some()
        {
            return Err(invalid());
        }
    }
    Ok((found, pending))
}
async fn owning_body(
    step: &StepCtx,
    parent: &DurableSessionState,
    event: &SubagentAuthorizationEventHookPayload,
    request: &NativeRelayRequest,
) -> SessionResult<bool> {
    let Some(owner) = request.route.request_owner.as_ref() else {
        return Ok(false);
    };
    if owner.call_id != event.call_id
        || owner.child_session_id != event.child_session_id
        || request.route.input_source != event.input_source
    {
        return Ok(false);
    }
    let handles = read_agent_handles(parent.session_state());
    let roots: Vec<_> = handles
        .iter()
        .filter_map(|h| match h {
            AgentHandle::Claimed {
                identity,
                call_id: Some(call),
                owner_id,
                address,
                ..
            } if call == &event.call_id
                && identity.name == event.subagent_name
                && !address.is_remote()
                && address.session_id() == event.child_session_id =>
            {
                Some(owner_id)
            }
            _ => None,
        })
        .collect();
    let [root] = roots.as_slice() else {
        return Ok(false);
    };
    let run = step.engine.store().get_run(root).await?;
    let input: crate::tools::workflow::WorkflowToolRunInput = serde_json::from_value(run.input)?;
    if run.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
        || input.session.id != step.run_id
        || input.task_id.is_some()
        || input.execution != adam_protocol::WorkflowToolExecution::Blocking
    {
        return Ok(false);
    }
    Ok(
        adam_tasks::workflow_tool_runs::find_blocking_workflow_tool_run(
            parent.session_state(),
            &input.call_id,
            Some(&input.session.turn.id),
        )
        .map_err(|e| SessionError::message(e.to_string()))?
        .is_some_and(|r| r.address.run_id == **root && r.tool_name == input.tool_name),
    )
}
async fn observe(step: &StepCtx, input: &JsonValue) -> SessionResult<JsonValue> {
    let parent: DurableSessionState = serde_json::from_value(input["parentState"].clone())?;
    let proxy: SessionCompletedSource = serde_json::from_value(input["proxy"].clone())?;
    if parent.session_id != step.run_id {
        return Err(invalid());
    }
    super::delivery_state::verify_relay_source(step, &proxy, &["runProxySubagentEvent"]).await?;
    let event: SubagentAuthorizationEventHookPayload =
        serde_json::from_value(proxy.input["hookPayload"].clone())?;
    let SubagentAuthorizationEvent::InputResolved(resolved) = &event.event else {
        return Ok(JsonValue::Null);
    };
    let state = DeliveryState::load(step.engine.store(), &step.run_id)
        .await?
        .ok_or_else(|| invalid())?;
    let mut delta = SessionTerminalDelta::default();
    let mut facts = Vec::new();
    let mut parents = Vec::new();
    let mut children = Vec::new();
    let mut response_deliveries =
        std::collections::BTreeMap::<String, (String, std::collections::BTreeSet<String>)>::new();
    for resolution in &resolved.resolutions {
        if resolution.kind != adam_protocol::InputRequestKind::Question
            || resolution.outcome != InputResolutionOutcome::Answered
        {
            continue;
        }
        let Some(response) = resolution
            .response
            .as_ref()
            .filter(|r| r.request_id == resolution.request_id)
        else {
            return Err(invalid());
        };
        let Some(request) = retained_request(&state, &resolution.request_id)? else {
            continue;
        };
        if request.request.kind != adam_protocol::InputRequestKind::Question
            || request.route.task_id.is_some()
            || request.route.answer_hook.is_some()
            || request.event.turn_id != resolved.turn_id
            || request.event.sequence != resolved.sequence
            || request.event.step_index != resolved.step_index
            || !owning_body(step, &parent, &event, &request).await?
        {
            continue;
        }
        let Some(interaction) = state.terminal.interactions.iter().find(|i| {
            i.interaction_id == resolution.request_id && i.task_id.is_none() && !i.settled
        }) else {
            continue;
        };
        let owner = super::delivery_state::relay_interaction_owner(&state, &request)?
            .ok_or_else(|| invalid())?;
        if owner != interaction.turn_id
            || !state
                .terminal
                .turns
                .iter()
                .any(|t| t.turn_id == owner && !t.settled)
        {
            return Err(invalid());
        }
        let (ack, pending) = child_ack(step, &event.child_session_id, response).await?;
        let Some(ack) = ack else {
            if pending {
                return Ok(serde_json::json!({"pending":true}));
            }
            continue;
        };
        let mut routes = Vec::new();
        for native in state
            .steps
            .iter()
            .filter(|s| s.step_name == "routeProxiedDeliver" && s.status == StepStatus::Completed)
        {
            if !matching_input(&native.input, response)? {
                continue;
            }
            let parent_source = source(native)?;
            let Some(routing) =
                verified_relay_routing_for_run(step.engine.store(), &step.run_id, &parent_source)
                    .await?
            else {
                continue;
            };
            for answer in &routing.answers {
                if answer.disposition == NativeRelayAnswerDisposition::Forwarded
                    && answer.request == request
                    && answer.response == *response
                {
                    routes.push((parent_source.clone(), answer.clone()));
                }
            }
        }
        let [(parent_source, answer)] = routes.as_slice() else {
            if routes.is_empty() {
                continue;
            }
            return Err(invalid());
        };
        facts.push(fact("interaction.settled",serde_json::json!({"interactionId":resolution.request_id,"outcome":"answered","response":response}),Some(&owner))?);
        delta.interactions.push(SessionTerminalInteraction {
            settled: true,
            ..interaction.clone()
        });
        for native in &answer.sources {
            let origin = DeliveryOrigin {
                event_id: native.receipt().receipt_id.clone(),
                payload_index: usize::try_from(native.payload_ordinal()).map_err(|_| invalid())?,
                selected_index: 0,
                response_indices: Vec::new(),
            };
            for id in state.origin_ids(&[origin])? {
                let delivery = state
                    .terminal
                    .deliveries
                    .iter()
                    .find(|d| d.delivery_id == id)
                    .ok_or_else(|| invalid())?;
                if !delivery.admitted {
                    return Err(invalid());
                }
                let response_id = format!(
                    "relay:{}:{}:{}",
                    native.receipt().receipt_id,
                    native.payload_ordinal(),
                    resolution.request_id
                );
                facts.push(fact(
                    "response.settled",
                    serde_json::json!({"responseId":response_id,"outcome":"accepted"}),
                    Some(&owner),
                )?);
                if delivery.kind == adam_workflow::SessionProjectionKind::Respond
                    && delivery.settlement.is_none()
                {
                    let routing: crate::child_session_runtime::NativeRelayRouting =
                        serde_json::from_value(parent_source.output["relayRouting"].clone())?;
                    let expected = &mut response_deliveries
                        .entry(id.clone())
                        .or_insert_with(|| (owner.clone(), Default::default()))
                        .1;
                    for routed in &routing.answers {
                        if routed.sources.iter().any(|origin| {
                            origin.receipt().receipt_id == native.receipt().receipt_id
                                && origin.payload_ordinal() == native.payload_ordinal()
                        }) {
                            expected.insert(routed.response.request_id.clone());
                        }
                    }
                }
            }
        }
        parents.push(parent_source.clone());
        children.push(serde_json::json!({"runId":event.child_session_id,"source":ack}));
    }
    for (id, (owner, expected)) in response_deliveries {
        let delivery = state
            .terminal
            .deliveries
            .iter()
            .find(|d| d.delivery_id == id)
            .ok_or_else(|| invalid())?;
        if delivery.consumed_turn.as_ref().is_some_and(|t| t != &owner) {
            return Err(invalid());
        }
        if delivery.consumed_turn.is_none() {
            delta.consumed.push(SessionDeliveryConsumption {
                delivery_id: id.clone(),
                turn_id: owner.clone(),
            });
            facts.push(fact(
                "delivery.consumed",
                serde_json::json!({"deliveryId":id,"turnId":owner,"parts":[]}),
                Some(&owner),
            )?);
        }
        let settled = |id: &str| {
            delta
                .interactions
                .iter()
                .any(|i| i.interaction_id == id && i.settled)
                || state
                    .terminal
                    .interactions
                    .iter()
                    .any(|i| i.interaction_id == id && i.settled)
        };
        if expected.iter().any(|id| !settled(id)) {
            continue;
        }
        let remaining: Vec<_> = state
            .terminal
            .interactions
            .iter()
            .filter(|i| {
                i.turn_id == owner
                    && i.task_id.is_none()
                    && !i.settled
                    && !settled(&i.interaction_id)
            })
            .map(|i| serde_json::json!({"interactionId":i.interaction_id}))
            .collect();
        if !remaining.is_empty() {
            let decision = SessionDeliverySettlement {
                delivery_id: id,
                outcome: DeliveryOutcome::AwaitingInput,
                turn_id: Some(owner.clone()),
                reason: None,
                error: None,
            };
            facts.push(fact(
                "turn.paused",
                serde_json::json!({"turnId":owner,"awaiting":remaining}),
                Some(&owner),
            )?);
            facts.push(settlement_fact(&decision)?);
            delta.settled.push(decision);
        }
    }
    if facts.is_empty() {
        return Ok(JsonValue::Null);
    }
    Ok(
        serde_json::json!({"facts":facts,"delta":delta,"parents":parents,"children":children,"proxy":proxy}),
    )
}

pub(crate) async fn publish(
    workflow: &WorkflowCtx,
    parent: &DurableSessionState,
    original: &JsonValue,
    recorded: &JsonValue,
) -> SessionResult<()> {
    if original["hookPayload"]["event"]["type"] != "input.resolved" {
        return Ok(());
    }
    let proxy = SessionCompletedSource {
        proof: None,
        step_id: recorded["nativeStepId"]
            .as_str()
            .ok_or_else(|| invalid())?
            .into(),
        input: original.clone(),
        output: recorded.clone(),
    };
    let observed = workflow
        .step(
            "observeNativeNestedQuestionAck",
            serde_json::json!({"parentState":parent,"proxy":proxy}),
            |step, input| async move {
                match observe(&step, &input).await {
                    Ok(value) if value["pending"] == true => {
                        Err(adam_workflow::StepError::retryable(
                            "The native child answer acknowledgement is still completing.",
                            None,
                        ))
                    }
                    Ok(value) => Ok(value),
                    Err(error) => Err(step_error(error)),
                }
            },
        )
        .await?;
    if observed.is_null() {
        return Ok(());
    }
    workflow
        .step(
            "publishNativeNestedQuestionAck",
            observed,
            |step, input| async move {
                let result = async {
                    let state = DeliveryState::load(step.engine.store(), &step.run_id)
                        .await?
                        .ok_or_else(|| invalid())?;
                    let matches: Vec<_> = state
                        .steps
                        .iter()
                        .filter(|s| {
                            s.step_name == "observeNativeNestedQuestionAck"
                                && s.status == StepStatus::Completed
                                && s.output.as_ref() == Some(&input)
                        })
                        .collect();
                    let [observation] = matches.as_slice() else {
                        return Err(invalid());
                    };
                    let observation = completed(&state, &observation.step_id)?;
                    verify_completed(&step.run_id, &observation, &state.steps, &state.events)?;
                    let delta: SessionTerminalDelta =
                        serde_json::from_value(input["delta"].clone())?;
                    let facts: Vec<JsonValue> = serde_json::from_value(input["facts"].clone())?;
                    publish_facts(&step, &input, 0, delta, facts, vec![observation])
                        .await?
                        .ok_or_else(|| invalid())?;
                    Ok(())
                }
                .await;
                result.map(|()| JsonValue::Null).map_err(step_error)
            },
        )
        .await?;
    Ok(())
}

/// A copied resolution cannot retire the legacy proxy before its actual child acknowledges.
pub(crate) async fn admit(
    workflow: &WorkflowCtx,
    parent: &DurableSessionState,
    message: &adam_protocol::WorkflowToolRunRequestMessage,
) -> SessionResult<bool> {
    let adam_protocol::WorkflowToolRequest::Authorization { event } = &message.request else {
        return Ok(true);
    };
    if event.child_session_id == message.from.run_id
        || !matches!(event.event, SubagentAuthorizationEvent::InputResolved(_))
    {
        return Ok(true);
    }
    let result = workflow
        .step(
            "admitNativeNestedQuestionAck",
            serde_json::json!({"parentState":parent,"message":message}),
            |step, input| async move {
                match admission(&step, &input).await {
                    Ok(value) if value["pending"] == true => {
                        Err(adam_workflow::StepError::retryable(
                            "The recorded native child answer is still completing.",
                            None,
                        ))
                    }
                    Ok(value) => Ok(value),
                    Err(error) => Err(step_error(error)),
                }
            },
        )
        .await?;
    Ok(result["kind"] != "refused")
}

async fn admission(step: &StepCtx, input: &JsonValue) -> SessionResult<JsonValue> {
    let parent: DurableSessionState = serde_json::from_value(input["parentState"].clone())?;
    let message: adam_protocol::WorkflowToolRunRequestMessage =
        serde_json::from_value(input["message"].clone())?;
    if parent.session_id != step.run_id {
        return Err(invalid());
    }
    let adam_protocol::WorkflowToolRequest::Authorization { event } = &message.request else {
        return Err(invalid());
    };
    // Compare the same namespace as the original recorded input admission.
    let event = crate::tools::workflow::owner_inbox::workflow_tool_run_authorization_payload(
        &message, event,
    );
    let SubagentAuthorizationEvent::InputResolved(resolved) = &event.event else {
        return Err(invalid());
    };
    let state = DeliveryState::load(step.engine.store(), &step.run_id)
        .await?
        .ok_or_else(|| invalid())?;
    let handles = read_agent_handles(parent.session_state());
    let mut known = false;
    let refused = |reason: &str| serde_json::json!({"kind":"refused","reason":reason});
    for resolution in &resolved.resolutions {
        if resolution.kind != adam_protocol::InputRequestKind::Question
            || resolution.outcome != InputResolutionOutcome::Answered
        {
            continue;
        }
        let Some(request) = retained_request(&state, &resolution.request_id)? else {
            continue;
        };
        if request.route.task_id.is_some() || request.route.answer_hook.is_some() {
            continue;
        }
        let Some(owner) = request.route.request_owner.as_ref() else {
            continue;
        };
        if !handles.iter().any(|h| matches!(h, AgentHandle::Claimed { call_id:Some(call),address,.. }
            if call == &owner.call_id && address.session_id() == owner.child_session_id && !address.is_remote())) { continue; }
        known = true;
        let Some(response) = resolution
            .response
            .as_ref()
            .filter(|r| r.request_id == resolution.request_id)
        else {
            return Ok(refused("response"));
        };
        if request.event.turn_id != resolved.turn_id
            || request.event.sequence != resolved.sequence
            || request.event.step_index != resolved.step_index
            || !owning_body(step, &parent, &event, &request).await?
        {
            return Ok(refused("owner-coordinates"));
        }
        let recorded = adam_tasks::workflow_tool_runs::find_blocking_workflow_tool_run(
            parent.session_state(),
            &message.from.call_id,
            Some(&message.from.turn_id),
        )
        .map_err(|e| SessionError::message(e.to_string()))?;
        if !recorded.is_some_and(|r| {
            r.address.run_id == message.from.run_id && r.tool_name == message.from.tool_name
        }) {
            return Ok(refused("recorded-parent"));
        }
        let run = step.engine.store().get_run(&message.from.run_id).await?;
        let original: crate::tools::workflow::WorkflowToolRunInput =
            serde_json::from_value(run.input)?;
        if original.session.id != step.run_id
            || crate::tools::workflow::body::create_workflow_body_ref(
                &original,
                &message.from.run_id,
            ) != message.from
        {
            return Ok(refused("full-parent"));
        }
        let (ack, pending) = child_ack(step, &event.child_session_id, response).await?;
        if ack.is_none() {
            return Ok(if pending {
                serde_json::json!({"pending":true})
            } else {
                refused("child-ack")
            });
        }
    }
    Ok(serde_json::json!({"kind":if known {"admitted"} else {"legacy"}}))
}
