//! Exact native calls suspended by an inline sign-in, separate from model history.

use std::collections::{BTreeMap, HashSet};

use adam_context::dynamic_tool_metadata::CurrentDynamicToolMetadata;
use adam_context::keys::AUTH_KEY;
use adam_context::{ContextReaderExt, current_context};
use adam_protocol::{JsonValue, SessionAuthContext};
use serde::{Deserialize, Serialize};

use crate::authorization::{
    AuthorizationChallenge, get_authorization_results, get_pending_authorization,
};
use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::HarnessToolDefinition;
use crate::pending_input_batches::PendingInputBatchEvent;
use crate::step_hooks::StepToolResult;
use crate::types::{HarnessSession, HarnessToolMap, ToolLoopHarnessConfig};

const CALLS: &str = "eve.runtime.signInCalls";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SuspendedCall {
    call_id: String,
    tool_name: String,
    input: JsonValue,
    origin: PendingInputBatchEvent,
    execution_owner: PendingInputBatchEvent,
    authorization_origin: PendingInputBatchEvent,
    publications: BTreeMap<String, Publication>,
    requester: Requester,
    responder: Option<SessionAuthContext>,
    metadata: Option<CurrentDynamicToolMetadata>,
    definition: JsonValue,
    challenges: Vec<AuthorizationChallenge>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Publication {
    AttemptedUnknown,
    Acknowledged,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "auth", rename_all = "camelCase")]
enum Requester {
    Anonymous,
    Authenticated(SessionAuthContext),
}
impl Requester {
    fn capture(auth: Option<SessionAuthContext>) -> Self {
        match auth {
            Some(auth) => Self::Authenticated(auth),
            None => Self::Anonymous,
        }
    }
    fn snapshot(&self) -> Option<SessionAuthContext> {
        match self {
            Self::Anonymous => None,
            Self::Authenticated(auth) => Some(auth.clone()),
        }
    }
}

fn read(session: &HarnessSession) -> HarnessResult<BTreeMap<String, Box<SuspendedCall>>> {
    let calls: BTreeMap<String, Box<SuspendedCall>> = session
        .state_value(CALLS)
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|_| HarnessError::type_error("Invalid retained sign-in calls."))
        })
        .transpose()?
        .unwrap_or_default();
    if calls.iter().any(|(id, call)| {
        id.is_empty()
            || id != &call.call_id
            || call.tool_name.is_empty()
            || call.challenges.is_empty()
            || call
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.base.name != call.tool_name)
    }) {
        return Err(HarnessError::type_error(
            "Invalid retained sign-in call ownership.",
        ));
    }
    Ok(calls)
}

pub(crate) fn binding_fingerprint(
    session: &HarnessSession,
    challenge: &AuthorizationChallenge,
) -> HarnessResult<Option<String>> {
    use sha2::{Digest, Sha256};
    let calls = read(session)?;
    let selected: Vec<_> = calls
        .values()
        .filter(|call| call.challenges.contains(challenge))
        .map(|call| {
            (
                &call.call_id,
                &call.tool_name,
                &call.input,
                &call.origin,
                &call.authorization_origin,
                &call.requester,
                &call.responder,
                &call.metadata,
                &call.definition,
            )
        })
        .collect();
    if selected.is_empty() {
        return Ok(None);
    }
    Ok(Some(hex::encode(Sha256::digest(
        serde_json::to_vec(&selected)
            .map_err(|_| HarnessError::type_error("Invalid captured sign-in binding."))?,
    ))))
}

pub(crate) fn fold_logged_publications(
    state: Option<&crate::types::SessionStateMap>,
    publications: &[crate::authorization::SignInPublicationObservation],
) -> HarnessResult<Option<crate::types::SessionStateMap>> {
    use sha2::{Digest, Sha256};
    let session = HarnessSession {
        state: state.cloned(),
        ..Default::default()
    };
    let mut calls = read(&session)?;
    for publication in publications {
        for call in calls.values_mut() {
            for challenge in &call.challenges {
                if challenge.attempt_id.as_deref() != Some(&publication.attempt_id) {
                    continue;
                }
                let digest = hex::encode(Sha256::digest(serde_json::to_vec(challenge).map_err(
                    |_| HarnessError::type_error("Invalid sign-in challenge binding."),
                )?));
                if digest != publication.challenge_sha256
                    || binding_fingerprint(&session, challenge)? != publication.call_sha256
                {
                    continue;
                }
                let key = crate::authorization::authorization_attempt_key(challenge);
                let status = if publication.acknowledged {
                    Publication::Acknowledged
                } else {
                    Publication::AttemptedUnknown
                };
                if call.publications.get(&key) != Some(&Publication::Acknowledged) {
                    call.publications.insert(key, status);
                }
            }
        }
    }
    Ok(write(&session, calls).state)
}

fn definition(tool: &HarnessToolDefinition) -> JsonValue {
    serde_json::json!({
        "name":tool.name, "inputSchema":tool.input_schema, "outputSchema":tool.output_schema,
        "behavior":tool.behavior, "execution":tool.execution, "nodeId":tool.node_id,
        "workflowId":tool.workflow_id, "frameworkAction":tool.framework_action,
        "runtimeAction":tool.runtime_action,
    })
}

fn write(session: &HarnessSession, calls: BTreeMap<String, Box<SuspendedCall>>) -> HarnessSession {
    if calls.is_empty() {
        session.without_state_entry(CALLS)
    } else {
        session.with_state_entry(
            CALLS,
            serde_json::to_value(calls).expect("typed calls serialize"),
        )
    }
}

pub(crate) fn capture(
    session: &HarnessSession,
    results: &[StepToolResult],
    tools: &HarnessToolMap,
    authored_tools: &HarnessToolMap,
    retained_tools: &HarnessToolMap,
    origin: &PendingInputBatchEvent,
) -> HarnessResult<HarnessSession> {
    let mut calls = read(session)?;
    let context = current_context();
    for result in results {
        let Some(signal) =
            crate::tool_interrupts::read_ambient_tool_interrupt(&result.tool_call_id)
        else {
            continue;
        };
        if result.provider_executed {
            return Err(HarnessError::type_error(
                "A provider call cannot suspend for native sign-in.",
            ));
        }
        // The incoming native execution owns this new interrupt, while a resumed call's
        // original attribution and selected executable remain immutable.
        let execution_owner = origin.clone();
        let previous = calls.get(&result.tool_call_id);
        if previous
            .is_some_and(|call| call.tool_name != result.tool_name || call.input != result.input)
        {
            return Err(HarnessError::type_error(
                "The retained sign-in call changed.",
            ));
        }
        let approval =
            crate::approval_tool_bindings::retained_execution(session, &result.tool_call_id)?;
        let (origin, requester, responder, metadata, selected_definition, publications) =
            if let Some(previous) = previous {
                (
                    previous.origin.clone(),
                    previous.requester.snapshot(),
                    previous.responder.clone(),
                    previous.metadata.clone(),
                    previous.definition.clone(),
                    previous.publications.clone(),
                )
            } else if let Some(approval) = approval {
                let selected = match approval.metadata.as_ref() {
                    Some(_) => retained_tools.get(&result.tool_call_id),
                    None => authored_tools.get(&result.tool_name),
                }
                .ok_or_else(|| HarnessError::type_error("The interrupted tool is unavailable."))?;
                (
                    approval.origin,
                    approval.requester,
                    approval.responder,
                    approval.metadata,
                    definition(selected),
                    BTreeMap::new(),
                )
            } else {
                let selected = tools.get(&result.tool_name).ok_or_else(|| {
                    HarnessError::type_error("The interrupted tool is unavailable.")
                })?;
                let (requester, metadata) = context
                    .as_ref()
                    .map(|context| {
                        let guard = context.lock();
                        (
                            guard.get(&AUTH_KEY).cloned().flatten(),
                            // Static authored tools win over same-name dynamic entries, even
                            // when their serializable definitions happen to be identical.
                            (!authored_tools.contains_key(&result.tool_name))
                                .then(|| {
                                    crate::approval_tool_bindings::capture_tool_metadata(
                                        &guard,
                                        &result.tool_name,
                                    )
                                })
                                .flatten(),
                        )
                    })
                    .unwrap_or_default();
                (
                    origin.clone(),
                    requester,
                    None,
                    metadata,
                    definition(selected),
                    BTreeMap::new(),
                )
            };
        calls.insert(
            result.tool_call_id.clone(),
            Box::new(SuspendedCall {
                call_id: result.tool_call_id.clone(),
                tool_name: result.tool_name.clone(),
                input: result.input.clone(),
                origin,
                authorization_origin: execution_owner.clone(),
                execution_owner,
                publications,
                requester: Requester::capture(requester),
                responder,
                metadata,
                definition: selected_definition,
                challenges: signal.challenges,
            }),
        );
    }
    Ok(write(session, calls))
}

/// Refuses pre-upgrade/malformed ordinary sign-in parks without reconstructing a call from
/// callback labels or asking the model to choose another action.
pub(crate) async fn refuse_missing_calls(
    session: &HarnessSession,
    input: Option<&crate::types::StepInput>,
    config: &ToolLoopHarnessConfig,
) -> HarnessResult<Option<crate::types::StepResult>> {
    let required = crate::authorization::required_signin_calls();
    if required.is_empty() {
        return Ok(None);
    }
    let calls = read(session);
    let missing: Vec<_> = required
        .into_iter()
        .filter(|result| {
            !calls.as_ref().is_ok_and(|calls| {
                calls.values().any(|call| {
                    call.challenges.iter().any(|challenge| {
                        result.name == challenge.name
                            && result.result.attempt_id == challenge.attempt_id
                            && result.result.instance_id == challenge.instance_id
                            && result.result.principal == challenge.principal
                            && result.result.hook_url == challenge.hook_url
                            && result.result.resume == challenge.resume
                    })
                })
            })
        })
        .collect();
    if missing.is_empty() {
        return Ok(None);
    }
    let message =
        "The original call for this sign-in is unavailable. Send a new request to continue.";
    for missing in &missing {
        crate::authorization::report_authorization_completion(
            missing.result.clone(),
            Err(adam_definitions::connection::ConnectionAuthError::Other(
                message.into(),
            )),
        )
        .await?;
    }
    let mut session = session.clone();
    if let Ok(calls) = &calls {
        // A refused legacy callback must not retire another correctly captured attempt in the
        // same delivery. Reinstall only its original private owner, never a public callback label.
        let valid = crate::authorization::required_signin_calls()
            .into_iter()
            .filter(|result| !missing.contains(result));
        for result in valid {
            if let Some(call) = calls.values().find(|call| {
                call.challenges.iter().any(|challenge| {
                    challenge.name == result.name
                        && challenge.attempt_id == result.result.attempt_id
                        && challenge.instance_id == result.result.instance_id
                        && challenge.principal == result.result.principal
                })
            }) {
                let challenges: Vec<_> = call
                    .challenges
                    .iter()
                    .filter(|challenge| challenge.attempt_id == result.result.attempt_id)
                    .cloned()
                    .collect();
                let state = crate::authorization::set_pending_authorization(
                    session.state.as_ref(),
                    &challenges,
                );
                let mut pending = get_pending_authorization(Some(&state)).ok_or_else(|| {
                    HarnessError::type_error("The retained sign-in owner is unavailable.")
                })?;
                for challenge in &challenges {
                    pending.requesters.insert(
                        crate::authorization::authorization_attempt_key(challenge),
                        call.requester.snapshot(),
                    );
                }
                let state = crate::types::write_state_entry(
                    Some(&state),
                    crate::authorization::PENDING_AUTHORIZATION_KEY,
                    serde_json::to_value(pending).expect("typed sign-in owner serializes"),
                );
                session = session.with_state(Some(
                    crate::clear_context::remember_authorization_coordinates(
                        state,
                        &challenges,
                        call.execution_owner.clone(),
                    )?,
                ));
            }
        }
    }
    // No response authorizer or call runs. Keep any unrelated admitted input for its normal owner.
    if let Some(input) = input {
        session = crate::pending_input_batches::queue_deferred_step_input(&session, input);
    }
    let context = current_context();
    if let Some(context) = context {
        let mut context = context.lock();
        let mut remaining = context
            .get(&crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY)
            .cloned()
            .unwrap_or_default();
        remaining.retain(|result| !missing.contains(result));
        context.delete(&crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY);
        if !remaining.is_empty() {
            context.set(
                &crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY,
                remaining,
            );
        }
    }
    let emit = config
        .handle_event
        .as_ref()
        .ok_or_else(|| HarnessError::boundary_hook(HarnessError::message(message)))?;
    let state = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    let state = crate::emission::emit_recoverable_failed_turn(
        emit,
        &state,
        "TOOL_UNAVAILABLE",
        None,
        message,
        &session.continuation_token,
        None,
    )
    .await?;
    Ok(Some(
        crate::types::StepResult::park(crate::emission_state::set_harness_emission_state(
            &session, &state,
        ))
        .with_settled_turn(crate::types::SettledTurn {
            output: JsonValue::String(message.into()),
            is_error: Some(true),
            usage: None,
            notify_caller: None,
        })
        .without_model_call(),
    ))
}

fn has_callback(call: &SuspendedCall) -> bool {
    let results = get_authorization_results();
    call.challenges.iter().any(|challenge| {
        results.iter().any(|result| {
            crate::authorization::is_matched_completion(&result.result)
                && result.name == challenge.name
                && result.result.attempt_id == challenge.attempt_id
                && result.result.instance_id == challenge.instance_id
                && result.result.principal == challenge.principal
                && result.result.hook_url == challenge.hook_url
                && result.result.resume == challenge.resume
        })
    })
}

pub(crate) fn check_admission(session: &HarnessSession) -> HarnessResult<()> {
    if read(session)?.values().any(|call| {
        call.publications
            .values()
            .any(|status| *status == Publication::AttemptedUnknown)
    }) {
        return Err(HarnessError::boundary_hook(HarnessError::message(
            "A sign-in settlement has no confirmed acknowledgement. Model admission is blocked.",
        )));
    }
    Ok(())
}

pub(crate) fn prune(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let mut calls = read(session)?;
    let completed = crate::tool_loop::extract_tool_result_call_ids(&session.history);
    let pending = get_pending_authorization(session.state.as_ref());
    calls.retain(|id, call| {
        call.publications
            .values()
            .any(|status| *status == Publication::AttemptedUnknown)
            || (!completed.contains(id)
                && (has_callback(call)
                    || pending.as_ref().is_some_and(|pending| {
                        call.challenges
                            .iter()
                            .any(|challenge| pending.challenges.contains(challenge))
                    })))
    });
    Ok(write(session, calls))
}

pub(crate) fn rebind_ready(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let mut calls = read(session)?;
    let state = crate::emission_state::get_harness_emission_state(session.state.as_ref());
    for call in calls.values_mut().filter(|call| has_callback(call)) {
        if state.turn_id.is_empty() {
            return Err(HarnessError::type_error(
                "The resumed sign-in execution owner is unavailable.",
            ));
        }
        call.execution_owner = PendingInputBatchEvent {
            turn_id: state.turn_id.clone(),
            sequence: state.sequence,
            step_index: state.step_index,
        };
    }
    Ok(write(session, calls))
}

pub(crate) struct CancelledSignIns {
    pub calls: HashSet<String>,
    pub challenges: Vec<(AuthorizationChallenge, PendingInputBatchEvent)>,
}
pub(crate) fn cancelled(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<CancelledSignIns> {
    let retained = read(session)?;
    let calls: HashSet<_> = retained
        .iter()
        .filter(|(_, call)| {
            !turn_id.is_empty()
                && call.execution_owner.turn_id == turn_id
                && call
                    .challenges
                    .iter()
                    .all(|challenge| challenge.candidate_id.is_none())
        })
        .map(|(id, _)| id.clone())
        .collect();
    if retained.iter().any(|(id, call)| {
        calls.contains(id)
            && call
                .publications
                .values()
                .any(|status| *status == Publication::AttemptedUnknown)
    }) {
        return Err(HarnessError::boundary_hook(HarnessError::message(
            "The cancelled sign-in settlement could not be confirmed.",
        )));
    }
    let mut selected = BTreeMap::new();
    for (id, call) in retained.iter().filter(|(id, _)| calls.contains(*id)) {
        let _ = id;
        for challenge in &call.challenges {
            let key = crate::authorization::authorization_attempt_key(challenge);
            if call.publications.get(&key) == Some(&Publication::Acknowledged)
                || retained
                    .iter()
                    .any(|(id, other)| !calls.contains(id) && other.challenges.contains(challenge))
            {
                continue;
            }
            match selected.insert(key, (challenge.clone(), call.authorization_origin.clone())) {
                Some((previous, origin))
                    if previous != *challenge || origin != call.authorization_origin =>
                {
                    return Err(HarnessError::type_error(
                        "The cancelled sign-in publication owner is ambiguous.",
                    ));
                }
                _ => {}
            }
        }
    }
    Ok(CancelledSignIns {
        calls,
        challenges: selected.into_values().collect(),
    })
}

pub(crate) fn fold_publications(
    state: Option<&crate::types::SessionStateMap>,
    attempted: &[crate::authorization::AuthorizationResult],
    acknowledged: &[crate::authorization::AuthorizationResult],
) -> HarnessResult<Option<crate::types::SessionStateMap>> {
    let session = HarnessSession {
        state: state.cloned(),
        ..Default::default()
    };
    let mut calls = read(&session)?;
    for call in calls.values_mut() {
        for result in attempted {
            for challenge in call.challenges.iter().filter(|challenge| {
                challenge.attempt_id == result.attempt_id
                    && challenge.instance_id == result.instance_id
                    && challenge.principal == result.principal
                    && challenge.hook_url == result.hook_url
                    && challenge.resume == result.resume
            }) {
                let key = crate::authorization::authorization_attempt_key(challenge);
                let status = if acknowledged.contains(result) {
                    Publication::Acknowledged
                } else {
                    Publication::AttemptedUnknown
                };
                if call.publications.get(&key) != Some(&Publication::Acknowledged) {
                    call.publications.insert(key, status);
                }
            }
        }
    }
    Ok(write(&session, calls).state)
}

pub(crate) fn cancelled_publications(
    session: &HarnessSession,
    turn_id: &str,
) -> HarnessResult<Vec<crate::authorization::CancelledSignInPublication>> {
    let selected = cancelled(session, turn_id)?;
    let calls = read(session)?;
    selected
        .challenges
        .into_iter()
        .map(|(challenge, original)| {
            let current = calls
                .values()
                .find(|call| {
                    call.execution_owner.turn_id == turn_id && call.challenges.contains(&challenge)
                })
                .map(|call| call.execution_owner.clone())
                .ok_or_else(|| {
                    HarnessError::type_error("The cancelled sign-in owner is unavailable.")
                })?;
            Ok(crate::authorization::CancelledSignInPublication {
                challenge,
                original,
                current,
            })
        })
        .collect()
}

struct RetiredCalls {
    session: HarnessSession,
    events: Vec<adam_protocol::StreamEventBody>,
}

fn prepare_retired_calls(
    session: &HarnessSession,
    ids: &HashSet<String>,
    reason: &str,
) -> HarnessResult<RetiredCalls> {
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart,
        ToolResultOutput,
    };
    let mut calls = read(session)?;
    let completed = crate::tool_loop::extract_tool_result_call_ids(&session.history);
    let mut history = session.history.clone();
    let mut events = Vec::new();
    for call in calls
        .values()
        .filter(|call| ids.contains(&call.call_id) && !completed.contains(&call.call_id))
    {
        if call
            .publications
            .values()
            .any(|status| *status == Publication::AttemptedUnknown)
        {
            return Err(HarnessError::boundary_hook(HarnessError::message(
                "The stopped sign-in settlement could not be confirmed.",
            )));
        }
        let already_recorded = history.iter().any(|message| matches!(message,
            ModelMessage::Assistant { content: AssistantMessageContent::Parts(parts), .. }
            if parts.iter().any(|part| matches!(part, AssistantContentPart::ToolCall { tool_call_id, .. } if tool_call_id == &call.call_id))
        ));
        if !already_recorded {
            history.push(ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                    tool_call_id: call.call_id.clone(),
                    tool_name: call.tool_name.clone(),
                    input: call.input.clone(),
                    provider_executed: None,
                    provider_options: None,
                }]),
                provider_options: None,
            });
        }
        history.push(ModelMessage::Tool {
            content: vec![ToolContentPart::ToolResult {
                tool_call_id: call.call_id.clone(),
                tool_name: call.tool_name.clone(),
                output: ToolResultOutput::ErrorText {
                    value: reason.into(),
                },
                provider_options: None,
            }],
            provider_options: None,
        });
        events.push(adam_protocol::create_action_result_event(
            None, true, adam_protocol::RuntimeActionResult::ToolResult(adam_protocol::ToolResultActionResult {
                parent_call_id: None, call_id: call.call_id.clone(), is_error: Some(true), kind: Default::default(),
                output: serde_json::json!({"code":"TOOL_EXECUTION_CANCELLED","message":reason,"tool":{"result":"not_run"}}),
                tool_name: call.tool_name.clone(),
            }), call.origin.sequence, call.origin.step_index, call.origin.turn_id.clone(),
        ));
    }
    calls.retain(|id, _| !ids.contains(id));
    let next = write(session, calls)
        .with_history(crate::messages::validate_harness_model_messages(history)?);
    Ok(RetiredCalls {
        session: next,
        events,
    })
}

pub(crate) async fn retire_calls(
    session: &HarnessSession,
    ids: &HashSet<String>,
    emit: Option<&crate::types::HarnessEmitFn>,
    reason: &str,
) -> HarnessResult<HarnessSession> {
    let retired = prepare_retired_calls(session, ids, reason)?;
    if let Some(emit) = emit {
        for event in retired.events {
            emit(event, None).await?;
        }
    }
    Ok(retired.session)
}

pub(crate) async fn retire_attempts(
    session: &HarnessSession,
    attempts: &[String],
    emit: Option<&crate::types::HarnessEmitFn>,
) -> HarnessResult<HarnessSession> {
    let ids = read(session)?
        .values()
        .filter(|call| {
            call.challenges.iter().any(|challenge| {
                attempts.contains(&crate::authorization::authorization_attempt_key(challenge))
            })
        })
        .map(|call| call.call_id.clone())
        .collect();
    retire_calls(
        session,
        &ids,
        emit,
        "The request changed before this call finished.",
    )
    .await
}

pub(crate) fn retire(session: &HarnessSession) -> HarnessSession {
    session.without_state_entry(CALLS)
}

mod prepare;
pub(crate) use prepare::{call_part, prepare};

#[cfg(test)]
mod tests;
