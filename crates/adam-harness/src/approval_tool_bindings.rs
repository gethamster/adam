//! Private per-call dynamic tool descriptors retained while an approved call is still resumable.

use std::collections::{BTreeMap, HashSet};

use adam_context::durable_callbacks::DynamicToolCallbackScope;
use adam_context::dynamic_tool_metadata::{
    CurrentDynamicToolMetadata, PersistedDynamicToolMetadata,
};
use adam_context::keys::{
    AUTH_KEY, SESSION_DYNAMIC_TOOL_METADATA_KEY, SESSION_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY,
    TURN_DYNAMIC_TOOL_METADATA_KEY,
};
use adam_context::{ContextReaderExt, SharedContext, current_context};
use adam_protocol::{
    InputRequest, InputResponse, ModelMessage, SessionAuthContext, TurnStartedData,
};
use serde::{Deserialize, Serialize};

use crate::error::{HarnessError, HarnessResult};
use crate::pending_input_batches::{PendingInputBatch, PendingInputBatchEvent};
use crate::types::{HarnessSession, HarnessToolMap, ToolLoopHarnessConfig};

const APPROVED_BINDINGS: &str = "eve.runtime.approvalToolBindings";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApprovedBinding {
    origin: PendingInputBatchEvent,
    #[serde(default)]
    metadata: Option<CurrentDynamicToolMetadata>,
    #[serde(default)]
    requester: Option<SessionAuthContext>,
    #[serde(default)]
    responder: Option<SessionAuthContext>,
}

/// Captures the exact narrowest dynamic selection that authorized this request.
pub(crate) fn capture(requests: &[InputRequest]) -> BTreeMap<String, CurrentDynamicToolMetadata> {
    let Some(context) = current_context() else {
        return BTreeMap::new();
    };
    let context = context.lock();
    requests
        .iter()
        .filter(|request| crate::input_request_class::is_approval_request(request))
        .filter_map(|request| {
            capture_tool_metadata(&context, &request.action.tool_name)
                .map(|metadata| (request.action.call_id.clone(), metadata))
        })
        .collect()
}

pub(crate) fn capture_tool_metadata(
    context: &adam_context::ContextContainer,
    name: &str,
) -> Option<CurrentDynamicToolMetadata> {
    [
        (
            &STEP_DYNAMIC_TOOL_METADATA_KEY,
            DynamicToolCallbackScope::Step,
        ),
        (
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            DynamicToolCallbackScope::Turn,
        ),
        (
            &SESSION_DYNAMIC_TOOL_METADATA_KEY,
            DynamicToolCallbackScope::Session,
        ),
    ]
    .into_iter()
    .find_map(|(key, scope)| {
        context
            .get(key)
            .and_then(|entries| entries.iter().find(|entry| entry.name() == name))
            .map(|entry| (entry, scope))
    })
    .and_then(|(entry, scope)| match entry {
        PersistedDynamicToolMetadata::Current(metadata) => {
            let mut metadata = metadata.clone();
            metadata.callback_scope = Some(metadata.callback_scope.unwrap_or(scope));
            Some(metadata)
        }
        _ => None,
    })
}

fn read(session: &HarnessSession) -> HarnessResult<BTreeMap<String, ApprovedBinding>> {
    session
        .state_value(APPROVED_BINDINGS)
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|_| HarnessError::type_error("Invalid retained approval tool bindings."))
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(crate) struct RetainedExecution {
    pub origin: PendingInputBatchEvent,
    pub metadata: Option<CurrentDynamicToolMetadata>,
    pub requester: Option<SessionAuthContext>,
    pub responder: Option<SessionAuthContext>,
}

pub(crate) fn retained_execution(
    session: &HarnessSession,
    call_id: &str,
) -> HarnessResult<Option<RetainedExecution>> {
    Ok(read(session)?
        .remove(call_id)
        .map(|binding| RetainedExecution {
            origin: binding.origin,
            metadata: binding.metadata,
            requester: binding.requester,
            responder: binding.responder,
        }))
}

pub(crate) fn retain(
    session: &HarnessSession,
    batch: &PendingInputBatch,
    responses: &[InputResponse],
) -> HarnessResult<HarnessSession> {
    let Some(origin) = &batch.event else {
        return Ok(session.clone());
    };
    let mut bindings = read(session)?;
    for request in &batch.requests {
        if !responses.iter().any(|response| {
            response.request_id == request.request_id
                && response.option_id.as_deref() == Some("approve")
        }) {
            continue;
        }
        bindings
            .entry(request.action.call_id.clone())
            .or_insert_with(|| ApprovedBinding {
                origin: origin.clone(),
                metadata: batch.turn_tools.get(&request.action.call_id).cloned(),
                requester: batch.requester.clone(),
                responder: crate::approval_candidates::verified_approval_responder(
                    session.state.as_ref(),
                    &request.request_id,
                ),
            });
    }
    if bindings.is_empty() {
        return Ok(session.clone());
    }
    let retained = session.with_state_entry(
        APPROVED_BINDINGS,
        serde_json::to_value(bindings).expect("typed bindings serialize"),
    );
    Ok(
        crate::approval_candidates::forget_verified_approval_responders(
            &retained,
            &batch
                .requests
                .iter()
                .map(|request| request.request_id.clone())
                .collect::<Vec<_>>(),
        ),
    )
}

pub(crate) fn prune(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    if session.state_value(APPROVED_BINDINGS).is_none() {
        return Ok(session.clone());
    }
    let mut bindings = read(session)?;
    let mut messages = session.history.clone();
    if let Some(batch) = crate::coordination::get_pending_coordination_batch(session.state.as_ref())
    {
        messages.extend(batch.response_messages);
    }
    let pending: HashSet<_> = crate::model_call::find_approval_resumes(&messages)
        .into_iter()
        .map(|call| call.tool_call_id)
        .collect();
    bindings.retain(|call, _| pending.contains(call));
    let mut state = session.state.clone().unwrap_or_default();
    if bindings.is_empty() {
        state.remove(APPROVED_BINDINGS);
    } else {
        state.insert(
            APPROVED_BINDINGS.into(),
            serde_json::to_value(bindings).expect("typed bindings serialize"),
        );
    }
    Ok(session.with_state(Some(state)))
}

/// The verified requester of one retained approval, including an explicitly absent principal.
/// This private state is never reconstructed from a public approval actor.
pub fn approved_call_requester(
    state: Option<&crate::types::SessionStateMap>,
    history: &[ModelMessage],
    call_id: &str,
) -> HarnessResult<Option<Option<SessionAuthContext>>> {
    // Read the bindings straight from state: callers run this on every publication fold, and a
    // copy of the session's history each time grows with the session.
    if let Some(bindings) = state.and_then(|state| state.get(APPROVED_BINDINGS)) {
        let bindings: BTreeMap<String, ApprovedBinding> = serde_json::from_value(bindings.clone())
            .map_err(|_| HarnessError::type_error("Invalid retained approval tool bindings."))?;
        if let Some(binding) = bindings.get(call_id) {
            return Ok(Some(binding.requester.clone()));
        }
    }
    let batch = crate::coordination::get_pending_coordination_batch(state);
    let responses = batch
        .as_ref()
        .map(|batch| batch.response_messages.as_slice())
        .unwrap_or_default();
    // Approval resumes are read only from a transcript that ends in tool approval responses.
    if !matches!(
        responses.last().or(history.last()),
        Some(ModelMessage::Tool { .. })
    ) {
        return Ok(None);
    }
    let mut messages = history.to_vec();
    messages.extend_from_slice(responses);
    // Legacy approval transcripts carry no verified snapshot. Treat those as unattributed,
    // never as ordinary new calls allowed to inherit the latest caller.
    Ok(crate::model_call::find_approval_resumes(&messages)
        .iter()
        .any(|call| call.tool_call_id == call_id)
        .then_some(None))
}

/// Builds an independent scope for the exact original caller and turn. Authorization factories
/// construct their token capabilities inside this scope, after its principal has been restored.
pub(crate) fn execution_context(
    context: &SharedContext,
    session: &HarnessSession,
    call_id: &str,
) -> HarnessResult<SharedContext> {
    let bindings = read(session)?;
    let binding = bindings.get(call_id);
    // Old approval transcripts without a private capture must never borrow the answerer's auth.
    let requester = binding.and_then(|binding| binding.requester.clone());
    let mut fork = context.lock().fork();
    fork.delete(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY);
    if let Some(responder) = binding.and_then(|binding| binding.responder.clone()) {
        fork.set_virtual_context(
            &adam_context::approved_call::APPROVED_CALL_BINDING_KEY,
            std::sync::Arc::new(adam_context::approved_call::ApprovedCallBinding::new(
                call_id.into(),
                responder,
            )),
        );
    }
    fork.delete(&AUTH_KEY);
    fork.set(&AUTH_KEY, requester.clone());
    if let Some(mut projected) = fork.get(&SESSION_KEY).cloned() {
        projected.auth.current = requester;
        if let Some(binding) = binding {
            projected.turn.id = binding.origin.turn_id.clone();
            projected.turn.sequence = binding.origin.sequence;
        }
        fork.set_virtual_context(&SESSION_KEY, projected);
    }
    Ok(adam_context::share(fork))
}

pub(crate) struct SelectedMetadataScope {
    selected_name: String,
    context: SharedContext,
    previous: Option<Vec<PersistedDynamicToolMetadata>>,
}

pub(crate) fn enter_pending(
    context: &SharedContext,
    session: &HarnessSession,
    request_id: &str,
) -> Option<SelectedMetadataScope> {
    crate::pending_input_batches::get_pending_input_batches(session.state.as_ref())
        .into_iter()
        .find_map(|batch| {
            let request = batch
                .requests
                .iter()
                .find(|request| request.request_id == request_id)?;
            Some(SelectedMetadataScope::enter(
                context,
                batch.turn_tools.get(&request.action.call_id)?,
            ))
        })
}
impl SelectedMetadataScope {
    pub(crate) fn selected_name(&self) -> &str {
        &self.selected_name
    }
    fn enter(context: &SharedContext, metadata: &CurrentDynamicToolMetadata) -> Self {
        let mut guard = context.lock();
        let previous = guard.get(&STEP_DYNAMIC_TOOL_METADATA_KEY).cloned();
        guard.set(
            &STEP_DYNAMIC_TOOL_METADATA_KEY,
            vec![PersistedDynamicToolMetadata::Current(metadata.clone())],
        );
        Self {
            selected_name: metadata.base.name.clone(),
            context: context.clone(),
            previous,
        }
    }
}
impl Drop for SelectedMetadataScope {
    fn drop(&mut self) {
        let mut guard = self.context.lock();
        match self.previous.take() {
            Some(metadata) => {
                guard.set(&STEP_DYNAMIC_TOOL_METADATA_KEY, metadata);
            }
            None => {
                guard.delete(&STEP_DYNAMIC_TOOL_METADATA_KEY);
            }
        }
    }
}

pub(crate) struct PreparedApprovalTools {
    pub tools: HarnessToolMap,
    pub contexts: std::collections::HashMap<String, SharedContext>,
}

/// Reconstructs only approved call IDs; the next model's dynamic tool set stays current.
pub(crate) async fn prepare(
    context: Option<&SharedContext>,
    session: &HarnessSession,
    messages: &[ModelMessage],
    config: &ToolLoopHarnessConfig,
) -> HarnessResult<PreparedApprovalTools> {
    let mut tools = HarnessToolMap::new();
    let mut contexts = std::collections::HashMap::new();
    let bindings = read(session)?;
    for call in crate::model_call::find_approval_resumes(messages) {
        let binding = bindings.get(&call.tool_call_id);
        let metadata = binding.and_then(|binding| binding.metadata.as_ref());
        if metadata.is_some_and(|metadata| metadata.base.name != call.tool_name) {
            return Err(HarnessError::type_error(
                "Retained approval tool identity changed.",
            ));
        }
        let call_context = context
            .map(|context| execution_context(context, session, &call.tool_call_id))
            .transpose()?;
        if let Some(context) = &call_context {
            if let Some(metadata) = metadata {
                context.lock().set(
                    &STEP_DYNAMIC_TOOL_METADATA_KEY,
                    vec![PersistedDynamicToolMetadata::Current(metadata.clone())],
                );
            }
            if let (Some(binding), Some(prepare)) = (binding, &config.prepare_approval_turn) {
                adam_context::scoped(
                    context.clone(),
                    prepare(
                        context.clone(),
                        TurnStartedData {
                            sequence: binding.origin.sequence,
                            turn_id: binding.origin.turn_id.clone(),
                            trace: None,
                        },
                    ),
                )
                .await?;
            }
            contexts.insert(call.tool_call_id.clone(), context.clone());
        }
        let Some(metadata) = metadata else {
            continue;
        };
        let replay = || {
            crate::dynamic_tools::replay_dynamic_tools(
                std::slice::from_ref(metadata),
                &session.session_id,
                metadata
                    .callback_scope
                    .unwrap_or(DynamicToolCallbackScope::Turn),
            )
        };
        let mut restored = match &call_context {
            Some(context) => adam_context::with_context(context, replay),
            None => replay(),
        }?;
        let tool = restored
            .pop()
            .expect("one captured definition produces one tool");
        tools.insert(
            call.tool_call_id,
            crate::agent_approval::with_agent_approval_on_tool(
                tool,
                config.agent_approval.as_ref(),
            ),
        );
    }
    Ok(PreparedApprovalTools { tools, contexts })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::{ContextContainer, share, with_context};
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, JsonValue, ToolResultOutput,
    };
    use serde_json::json;

    fn request() -> InputRequest {
        serde_json::from_value(json!({"action":{"callId":"original-call","input":{},"kind":"tool-call","toolName":"saved"},"kind":"tool-approval","prompt":"Approve?","requestId":"approval-1"})).unwrap()
    }
    fn metadata(value: &str) -> CurrentDynamicToolMetadata {
        serde_json::from_value(json!({"name":"saved","description":"original tool","inputSchema":{"type":"object"},"resolverSlug":"authored","entryKey":"saved","callbacks":{"execute":{"closure":{"captured":value}}}})).unwrap()
    }
    #[test]
    fn capture_respects_scope_and_retained_bindings_retire_with_their_exact_call() {
        let mut context = ContextContainer::new();
        context.set(
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            vec![PersistedDynamicToolMetadata::Current(metadata("original"))],
        );
        let context = share(context);
        let request = request();
        let batch = with_context(&context, || {
            crate::pending_input_batches::append_pending_input_batch(
                &HarnessSession::default(),
                Some(PendingInputBatchEvent {
                    sequence: 0,
                    step_index: 0,
                    turn_id: "turn_0".into(),
                }),
                None,
                vec![request.clone()],
                None,
                Vec::new(),
            )
        });
        let batch =
            crate::pending_input_batches::get_pending_input_batches(batch.state.as_ref()).remove(0);
        assert_eq!(
            batch.turn_tools["original-call"].callbacks.execute.closure["captured"],
            "original"
        );
        let rejected = retain(
            &HarnessSession::default(),
            &batch,
            &[InputResponse {
                request_id: "approval-1".into(),
                option_id: Some("cancel".into()),
                text: None,
            }],
        )
        .unwrap();
        assert!(read(&rejected).unwrap().is_empty());
        let approved = retain(
            &HarnessSession::default(),
            &batch,
            &[InputResponse {
                request_id: "approval-1".into(),
                option_id: Some("approve".into()),
                text: None,
            }],
        )
        .unwrap();
        assert_eq!(read(&approved).unwrap().len(), 1);
        let approved = approved.with_history(vec![
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![
                    AssistantContentPart::ToolCall {
                        tool_call_id: "original-call".into(),
                        tool_name: "saved".into(),
                        input: json!({}),
                        provider_executed: None,
                        provider_options: None,
                    },
                    AssistantContentPart::ToolApprovalRequest {
                        approval_id: "approval-1".into(),
                        tool_call_id: "original-call".into(),
                        is_automatic: None,
                    },
                ]),
                provider_options: None,
            },
            ModelMessage::Tool {
                content: vec![adam_protocol::ToolContentPart::ToolApprovalResponse {
                    approval_id: "approval-1".into(),
                    approved: true,
                    reason: None,
                }],
                provider_options: None,
            },
        ]);
        assert_eq!(read(&prune(&approved).unwrap()).unwrap().len(), 1);
        let mut history = approved.history.clone();
        if let Some(ModelMessage::Tool { content, .. }) = history.last_mut() {
            content.push(adam_protocol::ToolContentPart::ToolResult {
                tool_call_id: "original-call".into(),
                tool_name: "saved".into(),
                output: ToolResultOutput::Json {
                    value: JsonValue::Null,
                },
                provider_options: None,
            });
        }
        assert!(
            prune(&approved.with_history(history))
                .unwrap()
                .state_value(APPROVED_BINDINGS)
                .is_none()
        );
        context.lock().set(
            &STEP_DYNAMIC_TOOL_METADATA_KEY,
            vec![PersistedDynamicToolMetadata::Current(metadata("narrower"))],
        );
        let selected = with_context(&context, || capture(&[request]));
        assert_eq!(
            selected["original-call"].callbacks.execute.closure["captured"],
            "narrower"
        );
        assert_eq!(
            selected["original-call"].callback_scope,
            Some(DynamicToolCallbackScope::Step)
        );
    }
    #[tokio::test]
    async fn concurrent_requester_scopes_keep_distinct_claims_and_leave_receiver_unchanged() {
        let actor = |id: &str| {
            serde_json::from_value::<SessionAuthContext>(json!({
            "attributes":{"private":id},"authenticator":"verified","issuer":format!("issuer-{id}"),
            "principalId":id,"principalType":"user"
        })).unwrap()
        };
        let context = share(ContextContainer::new());
        let mut session = HarnessSession::default();
        for id in ["alice", "carol"] {
            context.lock().set(&AUTH_KEY, Some(actor(id)));
            let mut request = request();
            request.request_id = format!("approval-{id}");
            request.action.call_id = format!("call-{id}");
            let pending = with_context(&context, || {
                crate::pending_input_batches::append_pending_input_batch(
                    &session,
                    Some(PendingInputBatchEvent {
                        sequence: 1,
                        step_index: 0,
                        turn_id: format!("origin-{id}"),
                    }),
                    None,
                    vec![request.clone()],
                    None,
                    Vec::new(),
                )
            });
            let batch =
                crate::pending_input_batches::get_pending_input_batches(pending.state.as_ref())
                    .pop()
                    .unwrap();
            session = retain(
                &session,
                &batch,
                &[InputResponse {
                    request_id: request.request_id,
                    option_id: Some("approve".into()),
                    text: None,
                }],
            )
            .unwrap();
        }
        context.lock().set(&AUTH_KEY, Some(actor("bob")));
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for id in ["alice", "carol"] {
            let scope = execution_context(&context, &session, &format!("call-{id}")).unwrap();
            let expected = actor(id);
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(adam_context::scoped(scope, async move {
                barrier.wait().await;
                tokio::task::yield_now().await;
                assert_eq!(
                    current_context().unwrap().lock().get(&AUTH_KEY),
                    Some(&Some(expected))
                );
            })));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(context.lock().get(&AUTH_KEY), Some(&Some(actor("bob"))));
    }

    #[test]
    fn original_metadata_scope_restores_even_when_dropped_before_completion() {
        let mut context = ContextContainer::new();
        context.set(
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            vec![PersistedDynamicToolMetadata::Current(metadata("new-turn"))],
        );
        let context = share(context);
        {
            let _scope = SelectedMetadataScope::enter(&context, &metadata("original"));
            let current = context
                .lock()
                .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap();
            assert_eq!(current[0].base().description, "original tool");
            if let PersistedDynamicToolMetadata::Current(entry) = &current[0] {
                assert_eq!(entry.callbacks.execute.closure["captured"], "original");
            }
        }
        assert!(
            context
                .lock()
                .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
                .is_none()
        );
        let current = context
            .lock()
            .get(&TURN_DYNAMIC_TOOL_METADATA_KEY)
            .cloned()
            .unwrap();
        if let PersistedDynamicToolMetadata::Current(entry) = &current[0] {
            assert_eq!(entry.callbacks.execute.closure["captured"], "new-turn");
        }
    }
}
