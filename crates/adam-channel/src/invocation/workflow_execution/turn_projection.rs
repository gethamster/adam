//! Latest-turn projection of the existing native event stream.
use super::*;
use adam_protocol::AuthorizationRequiredData;

enum Settlement {
    Completed,
    Cancelled,
    Failed(AgentInvocationError),
}

impl WorkflowAgentInvocationExecution {
    pub(super) fn project_nonterminal(
        &self,
        invocation_id: String,
        created_at: String,
        expires_at: Option<String>,
        events: &[StreamEvent],
    ) -> AgentInvocation {
        let mut authorizations: Vec<AuthorizationRequiredData> = Vec::new();
        let mut input_batch: Option<PendingInputBatch> = None;
        let mut latest_turn: Option<(String, u64)> = None;
        let mut result: Option<JsonValue> = None;
        let mut structured = false;
        let mut settled = None;
        let mut session_ended = false;
        for event in events {
            let owns = |id: &str, sequence: u64| {
                latest_turn
                    .as_ref()
                    .is_some_and(|(owner, order)| owner == id && *order == sequence)
            };
            let compatible = |id: &str, sequence: u64| latest_turn.is_none() || owns(id, sequence);
            match &event.body {
                StreamEventBody::TurnStarted(data) => {
                    latest_turn = Some((data.turn_id.clone(), data.sequence));
                    authorizations.clear();
                    input_batch = None;
                    result = None;
                    structured = false;
                    settled = None;
                }
                StreamEventBody::InputRequested(data)
                    if compatible(&data.turn_id, data.sequence) =>
                {
                    input_batch = Some(pending_input_batch(event_id(event), data));
                }
                StreamEventBody::InputResolved(data)
                    if compatible(&data.turn_id, data.sequence) =>
                {
                    if let Some(batch) = &input_batch {
                        if data.resolutions.iter().any(|resolution| {
                            batch
                                .raw_request_ids
                                .values()
                                .any(|raw| raw == &resolution.request_id)
                        }) {
                            settled = None;
                        }
                        input_batch = without_resolved(batch, &data.resolutions);
                    }
                }
                StreamEventBody::AuthorizationRequired(data)
                    if compatible(&data.turn_id, data.sequence) =>
                {
                    match authorizations.iter_mut().find(|existing| {
                        existing.name == data.name && existing.attempt_id == data.attempt_id
                    }) {
                        Some(existing) => *existing = data.clone(),
                        None => authorizations.push(data.clone()),
                    }
                }
                StreamEventBody::AuthorizationCompleted(data)
                    if compatible(&data.turn_id, data.sequence) =>
                {
                    if authorizations.iter().any(|existing| {
                        existing.name == data.name && existing.attempt_id == data.attempt_id
                    }) {
                        settled = None;
                    }
                    authorizations.retain(|existing| {
                        existing.name != data.name || existing.attempt_id != data.attempt_id
                    });
                }
                StreamEventBody::MessageCompleted(data)
                    if compatible(&data.turn_id, data.sequence)
                        && !structured
                        && data.finish_reason != AssistantStepFinishReason::ToolCalls =>
                {
                    if let Some(message) = &data.message {
                        result = Some(JsonValue::String(message.clone()));
                    }
                }
                StreamEventBody::ResultCompleted(data)
                    if compatible(&data.turn_id, data.sequence) =>
                {
                    result = Some(data.result.clone());
                    structured = true;
                }
                StreamEventBody::TurnCompleted(data) if owns(&data.turn_id, data.sequence) => {
                    settled = Some(Settlement::Completed)
                }
                StreamEventBody::TurnCancelled(data) if owns(&data.turn_id, data.sequence) => {
                    settled = Some(Settlement::Cancelled)
                }
                StreamEventBody::TurnFailed(data) if owns(&data.turn_id, data.sequence) => {
                    let failure = StreamEvent {
                        body: StreamEventBody::SessionFailed(SessionFailedData {
                            code: data.code.clone(),
                            message: data.message.clone(),
                            details: data.details.clone(),
                            session_id: invocation_id.clone(),
                        }),
                        meta: None,
                    };
                    settled = Some(Settlement::Failed(
                        self.public_invocation_failure(&invocation_id, &[failure]),
                    ));
                }
                StreamEventBody::SessionCompleted => {
                    session_ended = true;
                    if settled.is_none() {
                        settled = Some(Settlement::Completed);
                    }
                }
                StreamEventBody::SessionFailed(data) if data.session_id == invocation_id => {
                    session_ended = true;
                    settled = Some(Settlement::Failed(self.public_invocation_failure(
                        &invocation_id,
                        std::slice::from_ref(event),
                    )));
                }
                _ => {}
            }
            if session_ended {
                break;
            }
        }
        let state = if !session_ended && !authorizations.is_empty() {
            AgentInvocationState::AuthorizationRequired {
                authorizations: authorizations
                    .into_iter()
                    .map(|data| AgentInvocationAuthorizationRequest {
                        authorization: data.authorization,
                        description: data.description,
                        name: data.name,
                        webhook_url: data.webhook_url,
                    })
                    .collect(),
                poll_after_ms: INVOCATION_POLL_AFTER_MS,
                result,
            }
        } else if !session_ended && let Some(batch) = input_batch {
            AgentInvocationState::InputRequired {
                input_requests: batch.requests,
                result,
            }
        } else {
            match settled {
                Some(Settlement::Completed) => AgentInvocationState::Completed { result },
                Some(Settlement::Cancelled) => AgentInvocationState::Cancelled,
                Some(Settlement::Failed(error)) => AgentInvocationState::Failed { error },
                None => AgentInvocationState::Working {
                    poll_after_ms: INVOCATION_POLL_AFTER_MS,
                    result,
                },
            }
        };
        AgentInvocation {
            invocation_id,
            created_at,
            expires_at,
            state,
        }
    }
}
