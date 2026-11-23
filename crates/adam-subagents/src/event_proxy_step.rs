//! Proxying one child event through its parent channel across a durable step boundary
//! (`subagents/event-proxy-step.ts`).

use std::sync::Arc;

use adam_context::keys::{CONTINUATION_TOKEN_KEY, MODE_KEY};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, serialize_context};
use adam_harness::emission::emit_turn_epilogue;
use adam_harness::emission_state::set_harness_emission_state;
use adam_harness::proxy_input_requests::{
    AnswerHookRoute, ProxyInputRequestScope, create_task_input_request_id,
    get_proxy_input_requests, retire_proxy_input_requests, upsert_scoped_proxy_input_requests,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{
    HookPayload, InputRequestKind, JsonObject, RunMode, StreamEventBody,
    SubagentAuthorizationEvent, SubagentAuthorizationEventHookPayload,
    SubagentInputRequestHookPayload,
};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_session::child_session_runtime::SessionStateTransition;
use adam_session::durable_session_store::{DurableSessionState, read_durable_session};
use adam_session::session::event_sink::{
    HookTurnCancellation, NoSessionEventSinkExtensions, SessionEventSinkInput,
    create_session_event_sink_with_source,
};
use adam_workflow::RunWritable;
use parking_lot::Mutex;

use crate::hitl_proxy::{create_proxied_input_requested_event, proxied_input_request_entries};

mod remote_interaction;

/// Emits one proxied child event on the parent's stream and records the routes its answer will
/// take back down.
pub async fn proxy_subagent_event(
    container: ContextContainer,
    session_state: &DurableSessionState,
    session_writable: RunWritable,
    payload: &HookPayload,
    answer_hook: Option<&AnswerHookRoute>,
    task_id: Option<&str>,
    record_proxy_input_requests: bool,
) -> Result<SessionStateTransition, String> {
    proxy_event(
        container,
        session_state,
        session_writable,
        payload,
        answer_hook,
        task_id,
        ProxyRequestRecording {
            enabled: record_proxy_input_requests,
            remote_binding: None,
        },
    )
    .await
}

/// Emits current remote callback facts using the retained invocation's native mirror position.
pub(crate) async fn proxy_remote_interaction(
    container: ContextContainer,
    session_state: &DurableSessionState,
    session_writable: RunWritable,
    payload: &adam_protocol::SubagentInteractionHookPayload,
    binding: &crate::child_binding::RemoteStartBinding,
    answer_hook: Option<&AnswerHookRoute>,
    parent_task_id: Option<&str>,
) -> Result<SessionStateTransition, String> {
    proxy_event(
        container,
        session_state,
        session_writable,
        &HookPayload::SubagentInteraction(payload.clone()),
        answer_hook,
        parent_task_id,
        ProxyRequestRecording {
            enabled: true,
            remote_binding: Some(binding),
        },
    )
    .await
}

struct ProxyRequestRecording<'a> {
    enabled: bool,
    remote_binding: Option<&'a crate::child_binding::RemoteStartBinding>,
}

async fn proxy_event(
    container: ContextContainer,
    session_state: &DurableSessionState,
    session_writable: RunWritable,
    payload: &HookPayload,
    answer_hook: Option<&AnswerHookRoute>,
    task_id: Option<&str>,
    recording: ProxyRequestRecording<'_>,
) -> Result<SessionStateTransition, String> {
    let ProxyRequestRecording {
        enabled: record_proxy_input_requests,
        remote_binding,
    } = recording;
    let mut durable = read_durable_session(session_state).map_err(|error| error.to_string())?;
    let native = HarnessSession {
        session_id: durable.session_id.clone(),
        state: durable.state.clone(),
        ..Default::default()
    };
    if let Ok(native) = adam_session::session::prompt_reconciliation::reconcile_prompt_state(
        &session_writable,
        &native,
    )
    .await
    {
        durable.state = native.state;
    }
    // Resolve native closure ownership before constructing its next-hop publication source.
    let owned_payload;
    let payload = if let HookPayload::SubagentAuthorizationEvent(incoming) = payload {
        let Some(owned) = owned_input_resolution(&durable, incoming, task_id)? else {
            return Ok(SessionStateTransition::default());
        };
        owned_payload = HookPayload::SubagentAuthorizationEvent(owned);
        &owned_payload
    } else {
        payload
    };
    // Unknown old prompt ordering affects only the read/typed shortcut, never verification of
    // an explicitly addressed child event or settlement.
    let mode = container
        .get(&MODE_KEY)
        .copied()
        .unwrap_or(RunMode::Conversation);
    let continuation_token = container
        .get(&CONTINUATION_TOKEN_KEY)
        .cloned()
        .unwrap_or_else(|| durable.continuation_token.clone());
    let bundle = container
        .get(&BUNDLE_KEY)
        .cloned()
        .ok_or_else(|| "The compiled bundle is missing from the run context.".to_string())?;
    let adapter = container
        .get(&adam_runtime::runtime_context_keys::CHANNEL_KEY)
        .cloned()
        .ok_or_else(|| "The channel adapter is missing from the run context.".to_string())?;

    let ctx: SharedContext = Arc::new(Mutex::new(container));
    adam_harness::prompt_selection::publish_prompt_view_in(
        &ctx,
        &HarnessSession {
            session_id: durable.session_id.clone(),
            state: durable.state.clone(),
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())?;
    let input_source = match payload {
        HookPayload::SubagentInputRequest(request) => Some(
            serde_json::to_string(&(
                "relay",
                &request.child_continuation_token,
                &request.input_source,
            ))
            .map_err(|error| error.to_string())?,
        ),
        HookPayload::SubagentAuthorizationEvent(event) => {
            input_resolution_publication_source(&durable, event, task_id)?
        }
        _ => None,
    };
    let sink = create_session_event_sink_with_source(
        SessionEventSinkInput {
            adapter,
            ctx: ctx.clone(),
            agent_id: durable.session_id.clone(),
            agent_name: None,
            hook_registry: Arc::new(bundle.hook_registry().clone()),
            session_writable,
            session_id: durable.session_id.clone(),
            is_first_turn: false,
            extensions: Arc::new(NoSessionEventSinkExtensions),
        },
        HookTurnCancellation::Ineligible,
        input_source,
    );

    // A re-emitted child event is a distinct event on the parent stream, so it gets its own id
    // rather than the child's.
    let emission_state =
        adam_context::emission_state::get_harness_emission_state(durable.state.as_ref());
    let mut next_state = durable.state.clone();
    let call_id = match payload {
        HookPayload::SubagentInteraction(event) => &event.call_id,
        HookPayload::SubagentAuthorizationEvent(event) => &event.call_id,
        HookPayload::SubagentInputRequest(event) => &event.call_id,
        _ => return Err("Only subagent proxy payloads can be re-emitted.".into()),
    };
    let receiving_call_is_open = holds_receiving_call(
        &HarnessSession {
            state: next_state.clone(),
            ..Default::default()
        },
        &emission_state,
        call_id,
        task_id,
    )?;

    match payload {
        HookPayload::SubagentInteraction(payload) => {
            let binding = remote_binding
                .ok_or("Current remote interactions require a retained opening binding.")?;
            let (state, events) = remote_interaction::project(
                &HarnessSession {
                    session_id: durable.session_id.clone(),
                    state: next_state.clone(),
                    ..Default::default()
                },
                payload,
                binding,
                answer_hook,
                task_id,
            )?;
            next_state = state;
            let question_ids: Vec<String> = events
                .iter()
                .filter_map(|event| {
                    if let StreamEventBody::InputRequested(data) = event {
                        Some(&data.requests)
                    } else {
                        None
                    }
                })
                .flatten()
                .filter(|request| request.kind == InputRequestKind::Question)
                .map(|request| request.request_id.clone())
                .collect();
            let opened_display = events.iter().any(|event| {
                matches!(
                    event,
                    StreamEventBody::InputRequested(_) | StreamEventBody::AuthorizationRequired(_)
                )
            });
            for event in events {
                let native = adam_harness::prompt_selection::observe_proxy_prompt_event(
                    &HarnessSession {
                        session_id: durable.session_id.clone(),
                        state: next_state,
                        ..Default::default()
                    },
                    &event,
                )
                .map_err(|e| e.to_string())?;
                next_state = native.state.clone();
                adam_harness::prompt_selection::publish_prompt_view_in(&ctx, &native)
                    .map_err(|e| e.to_string())?;
                // Only an actual child settlement can credit an exact acknowledged answer.
                let settlement = match &event {
                    StreamEventBody::InputResolved(resolved) => {
                        resolved.resolutions.first().and_then(|resolution| {
                            let routes = get_proxy_input_requests(durable.state.as_ref());
                            let route = routes.get(&resolution.request_id)?;
                            let owner = route.remote_interaction.as_ref()?;
                            let settled = payload.events.iter().find_map(|event| match event {
                                adam_protocol::SubagentInteractionEvent::Settled(settled)
                                    if settled.interaction_id == owner.interaction_id =>
                                {
                                    Some(settled)
                                }
                                _ => None,
                            })?;
                            let scope = crate::answer_receipts::ApprovalInteraction::for_route(
                                &durable.session_id,
                                &resolution.request_id,
                                route,
                            )?;
                            let credit = if matches!(
                                settled.outcome.as_str(),
                                "accepted" | "declined" | "invalid"
                            ) {
                                crate::answer_receipts::deciding_remote_answer_credit(
                                    durable.state.as_ref(),
                                    &scope,
                                    settled.cause.as_ref(),
                                )
                            } else {
                                crate::answer_receipts::AnswerCredit::default()
                            };
                            Some((scope, credit))
                        })
                    }
                    _ => None,
                };
                let delivery_ids = settlement
                    .as_ref()
                    .map(|(_, credit)| credit.delivery_ids.clone())
                    .unwrap_or_default();
                let previous = ctx
                    .lock()
                    .get(&adam_context::keys::TURN_DELIVERY_IDS_KEY)
                    .cloned();
                ctx.lock()
                    .set(&adam_context::keys::TURN_DELIVERY_IDS_KEY, delivery_ids);
                let emitted = (sink.handle_event)(event, None).await;
                if let Some(previous) = previous {
                    ctx.lock()
                        .set(&adam_context::keys::TURN_DELIVERY_IDS_KEY, previous);
                } else {
                    ctx.lock()
                        .delete(&adam_context::keys::TURN_DELIVERY_IDS_KEY);
                }
                emitted.map_err(|e| e.to_string())?;
                if let Some((scope, _)) = settlement {
                    next_state =
                        crate::answer_receipts::retire_interaction(next_state.as_ref(), &scope);
                }
            }
            if mode == RunMode::Conversation
                && !receiving_call_is_open
                && !holds_published_question(
                    &HarnessSession {
                        session_id: durable.session_id.clone(),
                        state: next_state.clone(),
                        ..Default::default()
                    },
                    &emission_state.turn_id,
                    &question_ids,
                )?
                && opened_display
                && remote_interaction::is_waiting_on_parent_turn(&emission_state, binding)
                && get_proxy_input_requests(next_state.as_ref())
                    .values()
                    .any(|route| {
                        route.remote_interaction.as_ref().is_some_and(|owner| {
                            owner.call_id == payload.call_id
                                && owner.child_session_id == payload.child_session_id
                        })
                    })
            {
                let advanced = emit_turn_epilogue(
                    &sink.handle_event,
                    &emission_state,
                    mode,
                    &continuation_token,
                )
                .await
                .map_err(|error| error.to_string())?;
                durable.state = next_state.clone();
                next_state = write_emission_state(&durable, &advanced);
            }
        }
        HookPayload::SubagentAuthorizationEvent(event) => {
            if !approval_event_owns_route(&durable, event, task_id) {
                return Ok(SessionStateTransition::default());
            }
            let scope = approval_interaction(&durable, event, task_id);
            let mut proxied = proxied_authorization_event(&event.event, task_id);
            let is_approval = matches!(
                proxied,
                SubagentAuthorizationEvent::ApprovalCandidate(_)
                    | SubagentAuthorizationEvent::ApprovalSettled(_)
            );
            let credit = match &event.event {
                SubagentAuthorizationEvent::ApprovalSettled(settled) => scope
                    .as_ref()
                    .map(|scope| {
                        crate::answer_receipts::deciding_answer_credit(
                            durable.state.as_ref(),
                            scope,
                            settled.deciding_receipt_id.as_deref(),
                        )
                    })
                    .unwrap_or_default(),
                _ => crate::answer_receipts::AnswerCredit::default(),
            };
            if let SubagentAuthorizationEvent::ApprovalSettled(settled) = &mut proxied {
                // A relay exposes its own acknowledged delivery, never a child's identity as
                // if it were a parent receipt. Unknown/ambiguous sources are explicit no credit.
                settled.deciding_receipt_id = credit.parent_receipt_id;
            }
            let previous_ids = if is_approval {
                let mut container = ctx.lock();
                let previous = container
                    .get(&adam_context::keys::TURN_DELIVERY_IDS_KEY)
                    .cloned();
                container.set(
                    &adam_context::keys::TURN_DELIVERY_IDS_KEY,
                    credit.delivery_ids,
                );
                previous
            } else {
                None
            };
            let native_event = StreamEventBody::from(proxied);
            let native = adam_harness::prompt_selection::observe_proxy_prompt_event(
                &HarnessSession {
                    session_id: durable.session_id.clone(),
                    state: next_state.clone(),
                    ..Default::default()
                },
                &native_event,
            )
            .map_err(|e| e.to_string())?;
            next_state = native.state.clone();
            adam_harness::prompt_selection::publish_prompt_view_in(&ctx, &native)
                .map_err(|e| e.to_string())?;
            let emitted = (sink.handle_event)(native_event, None).await;
            if is_approval {
                let mut container = ctx.lock();
                if let Some(previous) = previous_ids {
                    container.set(&adam_context::keys::TURN_DELIVERY_IDS_KEY, previous);
                } else {
                    container.delete(&adam_context::keys::TURN_DELIVERY_IDS_KEY);
                }
            }
            emitted.map_err(|error| error.to_string())?;
            durable.state = next_state.clone();
            next_state = retire_settled_approval(&durable, event, task_id);
            if matches!(event.event, SubagentAuthorizationEvent::ApprovalSettled(_))
                && let Some(scope) = scope.as_ref()
            {
                next_state = crate::answer_receipts::retire_interaction(next_state.as_ref(), scope);
            }
            if mode == RunMode::Conversation
                && !receiving_call_is_open
                && matches!(
                    event.event,
                    SubagentAuthorizationEvent::AuthorizationRequired(_)
                        | SubagentAuthorizationEvent::AuthorizationCompleted(_)
                )
            {
                let advanced = emit_turn_epilogue(
                    &sink.handle_event,
                    &emission_state,
                    mode,
                    &continuation_token,
                )
                .await
                .map_err(|error| error.to_string())?;
                next_state = write_emission_state(&durable, &advanced);
            }
        }
        HookPayload::SubagentInputRequest(request) => {
            if record_proxy_input_requests {
                let previous = HarnessSession {
                    session_id: durable.session_id.clone(),
                    state: next_state.clone(),
                    ..Default::default()
                };
                let owner = adam_protocol::SubagentInputRequestOwner {
                    call_id: request.call_id.clone(),
                    child_session_id: request.child_session_id.clone(),
                    turn_id: request.event.turn_id.clone(),
                };
                let (updated, replaced) = upsert_scoped_proxy_input_requests(
                    &previous,
                    &proxied_input_request_entries(request, task_id, answer_hook),
                    ProxyInputRequestScope {
                        child_continuation_token: &request.child_continuation_token,
                        request_owner: Some(&owner),
                        task_id,
                        input_source: request.input_source.as_deref(),
                    },
                )
                .map_err(|error| error.to_string())?;
                for replacement in
                    adam_harness::proxy_input_requests::proxy_input_request_replacement_events(
                        &previous, &replaced,
                    )
                    .map_err(|error| error.to_string())?
                {
                    (sink.handle_event)(replacement.event, None)
                        .await
                        .map_err(|error| error.to_string())?;
                }
                next_state = updated.state;
                let event = adam_harness::pending_input_batches::PendingInputBatchEvent {
                    sequence: request.event.sequence,
                    step_index: request.event.step_index,
                    turn_id: request.event.turn_id.clone(),
                };
                next_state = adam_harness::clear_context::remember_proxy_coordinates(
                    next_state.as_ref(),
                    &request
                        .event
                        .requests
                        .iter()
                        .map(|r| r.request_id.clone())
                        .collect::<Vec<_>>(),
                    event.clone(),
                )
                .map_err(|e| e.to_string())?;
                let native = HarnessSession {
                    session_id: durable.session_id.clone(),
                    state: next_state.clone(),
                    ..Default::default()
                };
                let native = adam_harness::prompt_selection::record_proxy_requests(
                    &native,
                    &request.event.requests,
                    event,
                )
                .map_err(|error| error.to_string())?;
                next_state = native.state.clone();
                adam_harness::prompt_selection::publish_prompt_view_in(&ctx, &native)
                    .map_err(|e| e.to_string())?;
            }
            (sink.handle_event)(create_proxied_input_requested_event(request), None)
                .await
                .map_err(|error| error.to_string())?;
            let question_ids: Vec<String> = request
                .event
                .requests
                .iter()
                .filter(|request| request.kind == InputRequestKind::Question)
                .map(|request| request.request_id.clone())
                .collect();
            if mode == RunMode::Conversation
                && !receiving_call_is_open
                && !request.event.requests.is_empty()
                && !holds_published_question(
                    &HarnessSession {
                        session_id: durable.session_id.clone(),
                        state: next_state.clone(),
                        ..Default::default()
                    },
                    &emission_state.turn_id,
                    &question_ids,
                )?
            {
                let advanced = emit_turn_epilogue(
                    &sink.handle_event,
                    &emission_state,
                    mode,
                    &continuation_token,
                )
                .await
                .map_err(|error| error.to_string())?;
                durable.state = next_state.clone();
                next_state = write_emission_state(&durable, &advanced);
            }
        }
        _ => return Err("Only subagent proxy payloads can be re-emitted.".into()),
    }

    let mut next_durable = durable;
    next_durable.state = next_state;
    let serialized = {
        let guard = ctx.lock();
        // eve's `reconcileSessionContinuationToken(ctx, scopedSession)`: an alias the channel
        // selected while handling the proxied event becomes the session's current address.
        if let Some(token) = guard.get(&CONTINUATION_TOKEN_KEY)
            && *token != next_durable.continuation_token
        {
            next_durable.continuation_token = token.clone();
        }
        serialize_context(&guard).map_err(|error| error.to_string())?
    };
    Ok(SessionStateTransition {
        serialized_context: Some(serialized),
        session_state: Some(
            adam_session::durable_session_store::replace_durable_session_snapshot(
                session_state,
                &next_durable,
            ),
        ),
    })
}

/// Uses the same parent-visible request namespace as the task's input.requested batch.
fn proxied_authorization_event(
    event: &SubagentAuthorizationEvent,
    task_id: Option<&str>,
) -> SubagentAuthorizationEvent {
    let mut event = event.clone();
    if let Some(task_id) = task_id {
        match &mut event {
            SubagentAuthorizationEvent::InputResolved(data) => {
                for resolution in &mut data.resolutions {
                    resolution.request_id =
                        create_task_input_request_id(task_id, &resolution.request_id);
                    if let Some(response) = &mut resolution.response {
                        response.request_id = resolution.request_id.clone();
                    }
                }
            }
            SubagentAuthorizationEvent::ApprovalCandidate(data) => {
                data.request_id = create_task_input_request_id(task_id, &data.request_id);
            }
            SubagentAuthorizationEvent::ApprovalSettled(data) => {
                data.request_id = create_task_input_request_id(task_id, &data.request_id);
            }
            _ => {}
        }
    }
    event
}

/// Rebinds a child resolution to the exact retained native publication. Public coordinates and
/// optional source text cannot mint an owner, replace an interaction, or decide an approval.
fn owned_input_resolution(
    durable: &adam_session::durable_session_store::DurableSession,
    event: &SubagentAuthorizationEventHookPayload,
    task_id: Option<&str>,
) -> Result<Option<SubagentAuthorizationEventHookPayload>, String> {
    let SubagentAuthorizationEvent::InputResolved(data) = &event.event else {
        return Ok(Some(event.clone()));
    };
    let routes = get_proxy_input_requests(durable.state.as_ref());
    let mut resolved = data.clone();
    resolved.resolutions.retain(|resolution| {
        let id = task_id.map_or_else(
            || resolution.request_id.clone(),
            |task| create_task_input_request_id(task, &resolution.request_id),
        );
        let Some(route) = routes.get(&id) else {
            return false;
        };
        let owner_matches = route.request_owner.as_ref().is_some_and(|owner| {
            owner.call_id == event.call_id
                && owner.child_session_id == event.child_session_id
                && owner.turn_id == data.turn_id
        });
        // A source withdrawal can close an obsolete approval card but cannot approve/deny it.
        let terminal_kind = route.kind != InputRequestKind::ToolApproval
            || resolution.outcome == adam_protocol::InputResolutionOutcome::Ignored;
        let coordinates_match = adam_harness::clear_context::verified_proxy_event_if_recorded(
            durable.state.as_ref(),
            &id,
        )
        .is_ok_and(|original| {
            original.is_some_and(|original| {
                original.sequence == data.sequence
                    && original.step_index == data.step_index
                    && original.turn_id == data.turn_id
            })
        });
        owner_matches
            && coordinates_match
            && terminal_kind
            && route.kind == resolution.kind
            && route.task_id.as_deref() == task_id
            && route.remote_interaction.is_none()
            && event.input_source == route.input_source
    });
    if resolved.resolutions.is_empty() {
        return Ok(None);
    }
    let mut owned = event.clone();
    owned.event = SubagentAuthorizationEvent::InputResolved(resolved);
    Ok(Some(owned))
}

/// The closure has already passed retained-route validation. Preserve its nested source at
/// the next adapter hop, rather than granting source authority to the incoming marker.
fn input_resolution_publication_source(
    durable: &adam_session::durable_session_store::DurableSession,
    event: &SubagentAuthorizationEventHookPayload,
    task_id: Option<&str>,
) -> Result<Option<String>, String> {
    let SubagentAuthorizationEvent::InputResolved(data) = &event.event else {
        return Ok(None);
    };
    let routes = get_proxy_input_requests(durable.state.as_ref());
    let mut source = None;
    for resolution in &data.resolutions {
        let id = task_id.map_or_else(
            || resolution.request_id.clone(),
            |task| create_task_input_request_id(task, &resolution.request_id),
        );
        let route = routes
            .get(&id)
            .ok_or("The native resolution source is unavailable.")?;
        let next = serde_json::to_string(&(
            "relay",
            &route.child_continuation_token,
            &route.input_source,
        ))
        .map_err(|error| error.to_string())?;
        if source.as_ref().is_some_and(|source| source != &next) {
            return Err("The native resolution spans different publication sources.".into());
        }
        source = Some(next);
    }
    Ok(source)
}

/// Admission proves the sender owns a child; this additional check proves its event owns this
/// particular prompt. In particular, another valid remote child cannot close colliding IDs.
fn approval_event_owns_route(
    durable: &adam_session::durable_session_store::DurableSession,
    event: &SubagentAuthorizationEventHookPayload,
    task_id: Option<&str>,
) -> bool {
    let (request_id, turn_id) = match &event.event {
        SubagentAuthorizationEvent::ApprovalCandidate(data) => (&data.request_id, &data.turn_id),
        SubagentAuthorizationEvent::ApprovalSettled(data) => (&data.request_id, &data.turn_id),
        _ => return true,
    };
    let parent_request_id = task_id.map_or_else(
        || request_id.clone(),
        |task_id| create_task_input_request_id(task_id, request_id),
    );
    let entries = get_proxy_input_requests(durable.state.as_ref());
    entries.get(&parent_request_id).is_none_or(|route| {
        route.kind == InputRequestKind::ToolApproval
            && route.task_id.as_deref() == task_id
            && route.request_owner.as_ref().is_some_and(|owner| {
                owner.call_id == event.call_id
                    && owner.child_session_id == event.child_session_id
                    && &owner.turn_id == turn_id
            })
    })
}

fn approval_interaction(
    durable: &adam_session::durable_session_store::DurableSession,
    event: &SubagentAuthorizationEventHookPayload,
    task_id: Option<&str>,
) -> Option<crate::answer_receipts::ApprovalInteraction> {
    let (request_id, turn_id) = match &event.event {
        SubagentAuthorizationEvent::ApprovalCandidate(data) => (&data.request_id, &data.turn_id),
        SubagentAuthorizationEvent::ApprovalSettled(data) => (&data.request_id, &data.turn_id),
        _ => return None,
    };
    let id = task_id.map_or_else(
        || request_id.clone(),
        |task| create_task_input_request_id(task, request_id),
    );
    let routes = get_proxy_input_requests(durable.state.as_ref());
    let route = routes.get(&id)?;
    if route.task_id.as_deref() != task_id
        || !route.request_owner.as_ref().is_some_and(|owner| {
            owner.call_id == event.call_id
                && owner.child_session_id == event.child_session_id
                && &owner.turn_id == turn_id
        })
    {
        return None;
    }
    crate::answer_receipts::ApprovalInteraction::for_route(&durable.session_id, &id, route)
}

/// The caller must first apply the existing native task ownership gate. Receipt reports can
/// only complete a previously saved exact association; they cannot introduce a source.
pub(crate) fn apply_task_answer_receipts(
    session_state: &DurableSessionState,
    delivery: &adam_protocol::TaskAuthorizationEventDelivery,
) -> adam_session::error::SessionResult<DurableSessionState> {
    let mut durable = read_durable_session(session_state)?;
    if delivery.answer_receipts.len() > 64 {
        return Ok(session_state.clone());
    }
    if let Some(scope) =
        approval_interaction(&durable, &delivery.hook_payload, Some(&delivery.task_id))
    {
        for report in &delivery.answer_receipts {
            durable.state = crate::answer_receipts::acknowledge_task_answer(
                durable.state.as_ref(),
                &scope,
                &report.forwarding_id,
                Some(&report.receipt),
            );
        }
    }
    Ok(
        adam_session::durable_session_store::replace_durable_session_snapshot(
            session_state,
            &durable,
        ),
    )
}

/// The child, rather than the forwarding transport, owns the terminal approval decision.
fn retire_settled_approval(
    durable: &adam_session::durable_session_store::DurableSession,
    event: &SubagentAuthorizationEventHookPayload,
    task_id: Option<&str>,
) -> Option<JsonObject> {
    if let SubagentAuthorizationEvent::InputResolved(data) = &event.event {
        let ids = data
            .resolutions
            .iter()
            .map(|resolution| {
                task_id.map_or_else(
                    || resolution.request_id.clone(),
                    |task| create_task_input_request_id(task, &resolution.request_id),
                )
            })
            .collect::<Vec<_>>();
        return retire_proxy_input_requests(
            &HarnessSession {
                state: durable.state.clone(),
                ..Default::default()
            },
            &ids,
        )
        .state;
    }
    let SubagentAuthorizationEvent::ApprovalSettled(data) = &event.event else {
        return durable.state.clone();
    };
    let request_id = task_id.map_or_else(
        || data.request_id.clone(),
        |task_id| create_task_input_request_id(task_id, &data.request_id),
    );
    let entries = get_proxy_input_requests(durable.state.as_ref());
    let Some(route) = entries.get(&request_id) else {
        return durable.state.clone();
    };
    if route.kind != InputRequestKind::ToolApproval
        || route.task_id.as_deref() != task_id
        || !route.request_owner.as_ref().is_some_and(|owner| {
            owner.call_id == event.call_id
                && owner.child_session_id == event.child_session_id
                && owner.turn_id == data.turn_id
        })
    {
        return durable.state.clone();
    }
    retire_proxy_input_requests(
        &HarnessSession {
            state: durable.state.clone(),
            ..Default::default()
        },
        &[request_id],
    )
    .state
}

/// Builds the synthetic proxy payload one task input-request delivery re-emits
/// (`emitRecordedTaskInputRequestStep`). Its routes were committed by a prior step, so the
/// emission never records them again.
pub fn task_input_request_payload(
    request: &adam_protocol::TaskInputRequestDelivery,
) -> Option<SubagentInputRequestHookPayload> {
    let requests: Vec<adam_protocol::InputRequest> = request
        .requests()
        .into_iter()
        .filter_map(|value| serde_json::from_value(value.clone()).ok())
        .collect();
    (!requests.is_empty()).then(|| SubagentInputRequestHookPayload {
        input_source: request.input_source.clone(),
        call_id: request.task_id.clone(),
        child_continuation_token: request.reply_to.clone(),
        child_session_id: request.task_id.clone(),
        child_session_inbox: None,
        event: adam_protocol::SubagentInputRequestEvent {
            requests,
            sequence: request.sequence,
            step_index: request.step_index,
            turn_id: request.turn_id.clone(),
        },
        kind: Default::default(),
        subagent_name: request.task_id.clone(),
    })
}

// A selector only: child admission and callback routing still own authority. An interaction
// cannot finish the parent while its exact admitted receiving call remains unresolved.
fn holds_receiving_call(
    session: &HarnessSession,
    emission: &adam_context::emission_state::HarnessEmissionState,
    call_id: &str,
    task_id: Option<&str>,
) -> Result<bool, String> {
    if task_id.is_some() || emission.turn_id.is_empty() {
        return Ok(false);
    }
    let batch = adam_harness::coordination::get_pending_coordination_batch(session.state.as_ref());
    let Some(batch) = batch else {
        if session
            .state_value(adam_harness::coordination::PENDING_COORDINATION_BATCH_KEY)
            .is_some()
        {
            return Err("The receiving call ownership could not be confirmed.".into());
        }
        return Ok(false);
    };
    Ok(batch.event.turn_id == emission.turn_id
        && batch.event.sequence == emission.sequence
        && (batch.tasks.iter().any(|call| call.call_id == call_id)
            || batch
                .runtime_actions
                .iter()
                .any(|call| call.call_id == call_id)))
}

// A selector only: Session retains the actual ActiveTurn and verifies native publication cuts.
// A proxy callback remains Ineligible even when its new current Question keeps that turn open.
fn holds_published_question(
    session: &HarnessSession,
    turn_id: &str,
    published_question_ids: &[String],
) -> Result<bool, String> {
    if published_question_ids.is_empty() {
        return Ok(false);
    }
    Ok(
        adam_harness::prompt_selection::question_hold_for_turn(session, turn_id)
            .map_err(|error| error.to_string())?
            .is_some_and(|hold| {
                hold.request_ids
                    .iter()
                    .any(|id| published_question_ids.contains(id))
            }),
    )
}

fn write_emission_state(
    durable: &adam_session::durable_session_store::DurableSession,
    state: &adam_context::emission_state::HarnessEmissionState,
) -> Option<JsonObject> {
    let session = HarnessSession {
        session_id: durable.session_id.clone(),
        continuation_token: durable.continuation_token.clone(),
        state: durable.state.clone(),
        ..Default::default()
    };
    set_harness_emission_state(&session, state).state
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod receipt_tests;

#[cfg(test)]
mod held_question_tests {
    use super::*;
    use adam_harness::pending_input_batches::{PendingInputBatchEvent, append_pending_input_batch};
    use serde_json::json;

    fn recorded(kind: InputRequestKind, origin: &str) -> HarnessSession {
        let mut request: adam_protocol::InputRequest = serde_json::from_value(json!({
            "kind":"question", "requestId":"q", "prompt":"q", "allowFreeform":true,
            "action":{"kind":"tool-call","callId":"call","toolName":"ask","input":{}}
        }))
        .unwrap();
        request.kind = kind;
        let session = set_harness_emission_state(
            &HarnessSession::default(),
            &adam_context::emission_state::HarnessEmissionState {
                turn_id: "turn_0".into(),
                ..Default::default()
            },
        );
        // The shared selector also accepts native local rows; callback authority is separate.
        adam_harness::prompt_selection::record_local_requests(&append_pending_input_batch(
            &session,
            Some(PendingInputBatchEvent {
                sequence: 0,
                step_index: 0,
                turn_id: origin.into(),
            }),
            None,
            vec![request],
            None,
            Vec::new(),
        ))
        .unwrap()
    }

    #[test]
    fn only_a_new_recorded_current_question_suppresses_proxy_epilogue() {
        let current = recorded(InputRequestKind::Question, "turn_0");
        assert!(holds_published_question(&current, "turn_0", &["q".into()]).unwrap());
        assert!(!holds_published_question(&current, "turn_0", &["other".into()]).unwrap());
        assert!(!holds_published_question(&current, "turn_0", &[]).unwrap());
        assert!(!holds_published_question(&current, "foreign", &["q".into()]).unwrap());
        let ended = set_harness_emission_state(&current, &Default::default());
        assert!(!holds_published_question(&ended, "", &["q".into()]).unwrap());
        let old = recorded(InputRequestKind::Question, "old");
        assert!(!holds_published_question(&old, "turn_0", &["q".into()]).unwrap());
        for kind in [
            InputRequestKind::ToolApproval,
            InputRequestKind::SessionLimit,
        ] {
            let gate = recorded(kind, "turn_0");
            assert!(!holds_published_question(&gate, "turn_0", &["q".into()]).unwrap());
        }
    }
}
