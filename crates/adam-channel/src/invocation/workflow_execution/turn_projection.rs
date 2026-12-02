//! Latest-turn projection of the existing native event stream.
use super::*;
use adam_protocol::AuthorizationRequiredData;
use std::collections::BTreeSet;

enum Settlement {
    Completed,
    Cancelled,
    Failed(AgentInvocationError),
}

pub(super) struct InvocationProjection {
    pub(super) invocation: AgentInvocation,
    pub(super) session_ended_without_turn_outcome: bool,
}

impl WorkflowAgentInvocationExecution {
    pub(super) fn project_history(
        &self,
        invocation_id: String,
        created_at: String,
        expires_at: Option<String>,
        events: &[StreamEvent],
    ) -> InvocationProjection {
        let mut authorizations: Vec<AuthorizationRequiredData> = Vec::new();
        let mut input_batches = InputBatches::default();
        let mut latest_turn: Option<(String, u64)> = None;
        let mut result: Option<JsonValue> = None;
        let mut structured = false;
        let mut settled = None;
        let mut session_ended = false;
        // Background tasks the latest turn started. Each stays here until a later turn starts,
        // which is the turn that receives its outcome: until then the latest turn's completion is
        // not the invocation's answer.
        let mut background_tasks = BTreeSet::new();
        for event in events {
            let owns = |id: &str, sequence: u64| {
                latest_turn
                    .as_ref()
                    .is_some_and(|(owner, order)| owner == id && *order == sequence)
            };
            let compatible = |id: &str, sequence: u64| latest_turn.is_none() || owns(id, sequence);
            if input_batches.observe(event, latest_turn.as_ref()) {
                settled = None;
            }
            match &event.body {
                StreamEventBody::TurnStarted(data) => {
                    latest_turn = Some((data.turn_id.clone(), data.sequence));
                    background_tasks.clear();
                    authorizations.clear();
                    result = None;
                    structured = false;
                    settled = None;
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
                StreamEventBody::ActionResult(data) if compatible(&data.turn_id, data.sequence) => {
                    if let Some(task) = data.task.as_deref().filter(|task| {
                        task.matches_result(data)
                            && latest_turn
                                .as_ref()
                                .is_some_and(|(owner, _)| owner == &task.owner_turn_id)
                    }) {
                        // A receipt starts the task; its outcome still awaits the next turn.
                        background_tasks.insert(task.task_id.clone());
                    }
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
                StreamEventBody::SessionCompleted => session_ended = true,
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
        let session_ended_without_turn_outcome =
            session_ended && settled.is_none() && result.is_none();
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
        } else if !session_ended && let Some(batch) = input_batches.pending.into_iter().next() {
            AgentInvocationState::InputRequired {
                input_requests: batch.requests,
                result,
            }
        } else {
            match settled {
                Some(Settlement::Completed) if background_tasks.is_empty() => {
                    AgentInvocationState::Completed { result }
                }
                Some(Settlement::Completed) => AgentInvocationState::Working {
                    poll_after_ms: INVOCATION_POLL_AFTER_MS,
                    result,
                },
                Some(Settlement::Cancelled) => AgentInvocationState::Cancelled,
                Some(Settlement::Failed(error)) => AgentInvocationState::Failed { error },
                None if session_ended => AgentInvocationState::Completed { result },
                None => AgentInvocationState::Working {
                    poll_after_ms: INVOCATION_POLL_AFTER_MS,
                    result,
                },
            }
        };
        InvocationProjection {
            invocation: AgentInvocation {
                invocation_id,
                created_at,
                expires_at,
                state,
            },
            session_ended_without_turn_outcome,
        }
    }
}
