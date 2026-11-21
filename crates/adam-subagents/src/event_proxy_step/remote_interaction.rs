//! Projects verified current remote facts into native parent events without child turn guesses.

use adam_harness::proxy_input_requests::{
    AnswerHookQuestion, AnswerHookRoute, ProxyInputRequest, get_proxy_input_requests,
    retire_proxy_input_requests, upsert_proxy_input_request_state,
};
use adam_harness::types::{HarnessSession, SessionStateMap};
use adam_protocol::{
    AuthorizationCompletedData, AuthorizationOutcome, AuthorizationRequiredData,
    ConnectionAuthorizationChallenge, InputRequest, InputRequestKind, InputRequestedData,
    InputResolution, InputResolutionOutcome, InputResolvedData, InputResponse,
    RemoteInteractionOpened, RemoteInteractionOwner, RemoteInteractionRequest,
    RemoteInteractionSettled, StreamEventBody, SubagentInteractionEvent,
    SubagentInteractionHookPayload, ToolCallActionRequest,
};

use crate::child_binding::RemoteStartBinding;

/// An injective parent namespace; a child cannot select a sibling's native request id.
pub(super) fn parent_request_id(call: &str, child: &str, interaction: &str) -> String {
    adam_harness::proxy_input_requests::create_remote_input_request_id(call, child, interaction)
}

/// A late child's wait cannot end a newer parent turn or recreate an ended turn.
pub(super) fn is_waiting_on_parent_turn(
    emission: &adam_context::emission_state::HarnessEmissionState,
    binding: &RemoteStartBinding,
) -> bool {
    !emission.turn_id.is_empty()
        && binding.parent_position.as_ref().is_some_and(|position| {
            position.turn_id == emission.turn_id && position.sequence == emission.sequence
        })
}

pub(super) fn project(
    session: &HarnessSession,
    payload: &SubagentInteractionHookPayload,
    binding: &RemoteStartBinding,
    answer_hook: Option<&AnswerHookRoute>,
    parent_task_id: Option<&str>,
) -> Result<(Option<SessionStateMap>, Vec<StreamEventBody>), String> {
    let position = binding
        .parent_position
        .as_ref()
        .filter(|p| !p.turn_id.is_empty())
        .ok_or("The remote invocation has no retained native parent position.")?;
    if !payload.is_valid()
        || binding.protocol_version != Some(3)
        || binding.child_session_id != payload.child_session_id
        || binding.call_id != payload.call_id
        || binding.name != payload.subagent_name
    {
        return Err("The remote interaction does not own this invocation.".into());
    }
    let mut state = session.state.clone();
    let mut events = Vec::new();
    for event in &payload.events {
        let id = match event {
            SubagentInteractionEvent::Opened(opened) => &opened.interaction_id,
            SubagentInteractionEvent::Settled(settled) => &settled.interaction_id,
            SubagentInteractionEvent::ResponseAdmitted(response) => &response.interaction_id,
            SubagentInteractionEvent::ResponseSettled(response) => &response.interaction_id,
        };
        let parent_id = parent_request_id(&payload.call_id, &payload.child_session_id, id);
        let entries = get_proxy_input_requests(state.as_ref());
        let existing = entries.get(&parent_id);
        if let Some(route) = existing {
            let Some(owner) = route.remote_interaction.as_ref() else {
                continue;
            };
            if route.task_id.as_deref() != parent_task_id
                || owner.call_id != payload.call_id
                || owner.child_session_id != payload.child_session_id
                || owner.subagent_name != payload.subagent_name
                || owner.interaction_id != *id
                || owner.parent_position != *position
                || payload.route.as_ref().is_some_and(|hint| {
                    owner.input_source != hint.input_source
                        || owner.child_continuation_token.as_deref()
                            != Some(hint.child_continuation_token.as_str())
                })
            {
                continue;
            }
        }
        match event {
            SubagentInteractionEvent::Opened(opened) => {
                // A repeat must not overwrite the retained request/source or publish another card.
                if existing.is_some()
                    || adam_harness::proxy_input_requests::is_proxy_input_request_retired(
                        &HarnessSession {
                            state: state.clone(),
                            ..session.clone()
                        },
                        &parent_id,
                    )
                    .map_err(|e| e.to_string())?
                {
                    continue;
                }
                let owner = RemoteInteractionOwner {
                    child_continuation_token: payload
                        .route
                        .as_ref()
                        .map(|hint| hint.child_continuation_token.clone()),
                    call_id: payload.call_id.clone(),
                    child_session_id: payload.child_session_id.clone(),
                    subagent_name: payload.subagent_name.clone(),
                    interaction_id: id.clone(),
                    input_source: payload
                        .route
                        .as_ref()
                        .and_then(|hint| hint.input_source.clone()),
                    subject: opened.subject.clone(),
                    origin: opened.origin.clone(),
                    parent_position: position.clone(),
                    request: opened.request.clone(),
                };
                let request = native_request(opened, &parent_id, binding);
                let route = ProxyInputRequest {
                    input_source: None,
                    remote_interaction: Some(owner),
                    request_owner: None,
                    // The owning invocation, never a callback-provided address, routes the answer.
                    child_continuation_token: binding.child_session_id.clone(),
                    child_session_inbox: None,
                    child_request_id: Some(id.clone()),
                    child_response_url: None,
                    task_id: parent_task_id.map(str::to_owned),
                    batch: None,
                    answer_hook: answer_hook.cloned(),
                    kind: request.kind,
                    question: (request.kind == InputRequestKind::Question).then(|| {
                        AnswerHookQuestion {
                            allow_freeform: request.allow_freeform,
                            dismissible: Some(false),
                            options: request.options.clone(),
                        }
                    }),
                };
                let mut child_entries: Vec<_> = entries
                    .into_iter()
                    .filter(|(_, route)| route.child_continuation_token == binding.child_session_id)
                    .collect();
                child_entries.push((parent_id.clone(), route));
                state = upsert_proxy_input_request_state(
                    &child_entries,
                    &binding.child_session_id,
                    state.as_ref(),
                );
                // A malformed occupied state slot cannot be replaced by a guessed route.
                if !get_proxy_input_requests(state.as_ref()).contains_key(&parent_id) {
                    continue;
                }
                let coords = adam_harness::pending_input_batches::PendingInputBatchEvent {
                    sequence: position.sequence,
                    step_index: position.step_index,
                    turn_id: position.turn_id.clone(),
                };
                state = adam_harness::clear_context::remember_proxy_coordinates(
                    state.as_ref(),
                    &[parent_id],
                    coords.clone(),
                )
                .map_err(|e| e.to_string())?;
                state = adam_harness::prompt_selection::record_proxy_requests(
                    &HarnessSession {
                        state,
                        ..session.clone()
                    },
                    std::slice::from_ref(&request),
                    coords,
                )
                .map_err(|e| e.to_string())?
                .state;
                if opened.request.kind == "sign-in" {
                    if let Some(sign_in) = &opened.request.sign_in {
                        events.push(StreamEventBody::AuthorizationRequired(
                            AuthorizationRequiredData {
                                description: opened.request.prompt.clone(),
                                name: sign_in.name.clone(),
                                sequence: position.sequence,
                                step_index: position.step_index,
                                turn_id: position.turn_id.clone(),
                                attempt_id: Some(request.request_id.clone()),
                                // A child-supplied principal is presentation, never a parent reveal grant.
                                principal_id: None,
                                principal_identity: None,
                                authorization: Some(challenge(sign_in)),
                                candidate_id: None,
                                webhook_url: None,
                            },
                        ));
                    }
                    if request.options.as_ref().is_none_or(Vec::is_empty)
                        && request.allow_freeform != Some(true)
                    {
                        continue;
                    }
                }
                events.push(StreamEventBody::InputRequested(InputRequestedData {
                    requests: vec![request],
                    sequence: position.sequence,
                    step_index: position.step_index,
                    turn_id: position.turn_id.clone(),
                }));
            }
            SubagentInteractionEvent::Settled(settled) => {
                let Some(route) = existing else { continue };
                let owner = route.remote_interaction.as_ref().expect("verified above");
                if let Some(sign_in) = owner
                    .request
                    .sign_in
                    .as_ref()
                    .filter(|_| owner.request.kind == "sign-in")
                {
                    events.push(StreamEventBody::AuthorizationCompleted(
                        AuthorizationCompletedData {
                            name: sign_in.name.clone(),
                            outcome: match settled.outcome.as_str() {
                                "accepted" => AuthorizationOutcome::Authorized,
                                "declined" => AuthorizationOutcome::Declined,
                                "expired" => AuthorizationOutcome::TimedOut,
                                _ => AuthorizationOutcome::Failed,
                            },
                            sequence: position.sequence,
                            step_index: position.step_index,
                            turn_id: position.turn_id.clone(),
                            attempt_id: Some(parent_id.clone()),
                            authorization: Some(challenge(sign_in)),
                            candidate_id: None,
                            reason: settled.reason.clone(),
                        },
                    ));
                }
                events.push(StreamEventBody::InputResolved(InputResolvedData {
                    resolutions: vec![InputResolution {
                        kind: route.kind,
                        outcome: resolution_outcome(route.kind, settled),
                        request_id: parent_id.clone(),
                        response: response(settled, &parent_id),
                    }],
                    sequence: position.sequence,
                    step_index: position.step_index,
                    turn_id: position.turn_id.clone(),
                }));
                state = retire_proxy_input_requests(
                    &HarnessSession {
                        state,
                        ..session.clone()
                    },
                    &[parent_id],
                )
                .state;
            }
            // These establish admission association, never native committed receipt/decision credit.
            SubagentInteractionEvent::ResponseAdmitted(_)
            | SubagentInteractionEvent::ResponseSettled(_) => {}
        }
    }
    Ok((state, events))
}

fn native_request(
    opened: &RemoteInteractionOpened,
    id: &str,
    binding: &RemoteStartBinding,
) -> InputRequest {
    let request = &opened.request;
    InputRequest {
        action: ToolCallActionRequest {
            parent_call_id: None,
            call_id: binding.call_id.clone(),
            input: Default::default(),
            kind: Default::default(),
            tool_name: binding.name.clone(),
        },
        allow_freeform: request.allow_freeform,
        display: request
            .display
            .as_ref()
            .and_then(|v| serde_json::from_value(serde_json::json!(v)).ok()),
        kind: match request.kind.as_str() {
            "approval" => InputRequestKind::ToolApproval,
            "budget" => InputRequestKind::SessionLimit,
            _ => InputRequestKind::Question,
        },
        options: request.options.as_ref().map(|options| {
            options
                .iter()
                .map(|option| adam_protocol::InputOption {
                    id: option.id.clone(),
                    label: option.label.clone(),
                    description: option.description.clone(),
                    style: option
                        .style
                        .as_ref()
                        .and_then(|v| serde_json::from_value(serde_json::json!(v)).ok()),
                })
                .collect()
        }),
        prompt: display_prompt(request),
        request_id: id.into(),
    }
}

fn display_prompt(request: &RemoteInteractionRequest) -> String {
    match &request.link {
        Some(link) => format!("{}\n{}", request.prompt, link.url),
        None => request.prompt.clone(),
    }
}

fn challenge(sign_in: &adam_protocol::RemoteSignInChallenge) -> ConnectionAuthorizationChallenge {
    ConnectionAuthorizationChallenge {
        url: sign_in.url.clone(),
        user_code: sign_in.user_code.clone(),
        expires_at: sign_in.expires_at.clone(),
        instructions: sign_in.instructions.clone(),
        display_name: sign_in.display_name.clone(),
    }
}

fn resolution_outcome(
    kind: InputRequestKind,
    settled: &RemoteInteractionSettled,
) -> InputResolutionOutcome {
    match settled.outcome.as_str() {
        "accepted" if kind == InputRequestKind::ToolApproval => InputResolutionOutcome::Approved,
        "accepted" => InputResolutionOutcome::Answered,
        "declined" => InputResolutionOutcome::Denied,
        "invalid" => InputResolutionOutcome::Invalid,
        _ => InputResolutionOutcome::Ignored,
    }
}

fn response(settled: &RemoteInteractionSettled, id: &str) -> Option<InputResponse> {
    let value = settled.response.as_ref()?;
    let option_id = value
        .get("optionId")
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    let text = value
        .get("text")
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    (option_id.is_some() || text.is_some()).then(|| InputResponse {
        option_id,
        text,
        request_id: id.into(),
    })
}

#[cfg(test)]
#[path = "remote_interaction_tests.rs"]
mod tests;
