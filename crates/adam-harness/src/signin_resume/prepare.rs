//! Preparation of exact retained callers and captured source definitions.
use super::*;
use crate::model_call::ResumedCall;
use adam_context::keys::{SESSION_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY};
use adam_context::{SharedContext, scoped};
use adam_protocol::AssistantContentPart;

pub(crate) struct PreparedSignInCalls {
    pub calls: Vec<ResumedCall>,
    pub origins: BTreeMap<String, PendingInputBatchEvent>,
    pub tools: HarnessToolMap,
    pub contexts: std::collections::HashMap<String, SharedContext>,
}

fn restore_projection(
    fork: &mut adam_context::ContextContainer,
    call: &SuspendedCall,
    projected: Option<adam_context::keys::Session>,
    approval: Option<&std::sync::Arc<adam_context::approved_call::ApprovedCallBinding>>,
) {
    fork.delete(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY);
    if let Some(approval) = approval {
        fork.set_virtual_context(
            &adam_context::approved_call::APPROVED_CALL_BINDING_KEY,
            approval.clone(),
        );
    }
    fork.set(&AUTH_KEY, call.requester.snapshot());
    if let Some(mut projected) = projected {
        projected.auth.current = call.requester.snapshot();
        projected.turn.id = call.origin.turn_id.clone();
        projected.turn.sequence = call.origin.sequence;
        fork.set_virtual_context(&SESSION_KEY, projected);
    }
}

pub(crate) async fn prepare(
    context: Option<&SharedContext>,
    session: &HarnessSession,
    config: &ToolLoopHarnessConfig,
) -> HarnessResult<PreparedSignInCalls> {
    let mut prepared = PreparedSignInCalls {
        calls: Vec::new(),
        origins: BTreeMap::new(),
        tools: HarnessToolMap::new(),
        contexts: Default::default(),
    };
    let completed: HashSet<_> = crate::tool_loop::extract_tool_result_call_ids(&session.history);
    let mut used_attempts = HashSet::new();
    let callbacks = get_authorization_results();
    let completion_report = crate::authorization::current_completion_report();
    let authorization_scope = crate::authorization::current_native_authorization_scope();
    for (id, call) in read(session)? {
        if completed.contains(&id) || !has_callback(&call) {
            continue;
        }
        let context = context.ok_or_else(|| {
            HarnessError::type_error("The retained sign-in caller scope is unavailable.")
        })?;
        let mut fork = crate::approval_tool_bindings::execution_context(context, session, &id)?
            .lock()
            .fork();
        let approval = call.responder.as_ref().map(|responder| {
            std::sync::Arc::new(adam_context::approved_call::ApprovedCallBinding::new(
                id.clone(),
                responder.clone(),
            ))
        });
        restore_projection(
            &mut fork,
            &call,
            context.lock().get(&SESSION_KEY).cloned(),
            approval.as_ref(),
        );
        if let Some(metadata) = &call.metadata {
            fork.set(
                &STEP_DYNAMIC_TOOL_METADATA_KEY,
                vec![
                    adam_context::dynamic_tool_metadata::PersistedDynamicToolMetadata::Current(
                        metadata.clone(),
                    ),
                ],
            );
        }
        let scope = adam_context::share(fork);
        if let Some(prepare) = &config.prepare_approval_turn {
            scoped(
                scope.clone(),
                prepare(
                    scope.clone(),
                    adam_protocol::TurnStartedData {
                        sequence: call.origin.sequence,
                        turn_id: call.origin.turn_id.clone(),
                        trace: None,
                    },
                ),
            )
            .await?;
        }
        // Original resource preparation may clear temporary context. Restore only the exact
        // native invocation handles and this captured call's original execution projection.
        {
            let mut fork = scope.lock();
            if let Some(report) = &completion_report {
                crate::authorization::restore_completion_report(&mut fork, report.clone());
            }
            if let Some(install) = &authorization_scope {
                crate::authorization::install_native_authorization_scope(
                    &mut fork,
                    install.clone(),
                );
            }
            restore_projection(
                &mut fork,
                &call,
                context.lock().get(&SESSION_KEY).cloned(),
                approval.as_ref(),
            );
        }
        crate::terminal_sign_in::bind_execution_turn(
            &context.lock(),
            &mut scope.lock(),
            &call.execution_owner.turn_id,
        )?;
        let tool = match &call.metadata {
            Some(metadata) => adam_context::with_context(&scope, || {
                crate::dynamic_tools::replay_dynamic_tools(
                    std::slice::from_ref(metadata),
                    &session.session_id,
                    metadata
                        .callback_scope
                        .unwrap_or(adam_context::durable_callbacks::DynamicToolCallbackScope::Turn),
                )
            })?
            .pop(),
            None => config.tools.get(&call.tool_name).cloned(),
        };
        if let Some(tool) = tool.filter(|tool| definition(tool) == call.definition) {
            prepared.tools.insert(
                id.clone(),
                crate::agent_approval::with_agent_approval_on_tool(
                    tool,
                    config.agent_approval.as_ref(),
                ),
            );
        }
        // A missing/mismatched definition remains an unavailable exact call, never falls back by name.
        prepared.contexts.insert(id.clone(), scope);
        prepared.origins.insert(id.clone(), call.origin.clone());
        used_attempts.extend(
            call.challenges
                .iter()
                .filter_map(|challenge| challenge.attempt_id.clone()),
        );
        let sign_ins = callbacks
            .iter()
            .filter(|result| {
                call.challenges.iter().any(|challenge| {
                    result.name == challenge.name
                        && result.result.attempt_id == challenge.attempt_id
                        && result.result.instance_id == challenge.instance_id
                        && result.result.principal == challenge.principal
                        && result.result.hook_url == challenge.hook_url
                        && result.result.resume == challenge.resume
                })
            })
            .map(|result| result.result.clone())
            .collect();
        prepared.calls.push(ResumedCall {
            sign_ins,
            tool_call_id: id,
            tool_name: call.tool_name,
            input: call.input,
        });
    }
    if !prepared.calls.is_empty()
        && let Some(context) = context
    {
        // Every exact caller fork already owns its copy. Retire the parent input now so an
        // unrelated later call cannot complete the same strategy again from stale context.
        let mut context = context.lock();
        let mut remaining = context
            .get(&crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY)
            .cloned()
            .unwrap_or_default();
        remaining.retain(|entry| {
            !entry
                .result
                .attempt_id
                .as_ref()
                .is_some_and(|attempt| used_attempts.contains(attempt))
        });
        context.delete(&crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY);
        if !remaining.is_empty() {
            context.set(
                &crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY,
                remaining,
            );
        }
    }
    Ok(prepared)
}

pub(crate) fn call_part(call: &ResumedCall) -> AssistantContentPart {
    AssistantContentPart::ToolCall {
        tool_call_id: call.tool_call_id.clone(),
        tool_name: call.tool_name.clone(),
        input: call.input.clone(),
        provider_executed: None,
        provider_options: None,
    }
}
