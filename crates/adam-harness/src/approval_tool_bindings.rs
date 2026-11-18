//! Private per-call turn-tool descriptors retained while an approved call is still resumable.

use std::collections::{BTreeMap, HashSet};

use adam_context::durable_callbacks::DynamicToolCallbackScope;
use adam_context::dynamic_tool_metadata::{
    CurrentDynamicToolMetadata, PersistedDynamicToolMetadata,
};
use adam_context::keys::{STEP_DYNAMIC_TOOL_METADATA_KEY, TURN_DYNAMIC_TOOL_METADATA_KEY};
use adam_context::{ContextReaderExt, SharedContext, current_context};
use adam_protocol::{InputRequest, InputResponse, ModelMessage, TurnStartedData};
use serde::{Deserialize, Serialize};

use crate::error::{HarnessError, HarnessResult};
use crate::pending_input_batches::{PendingInputBatch, PendingInputBatchEvent};
use crate::types::{HarnessSession, HarnessToolMap, ToolLoopHarnessConfig};

const APPROVED_BINDINGS: &str = "eve.runtime.approvalToolBindings";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApprovedBinding {
    origin: PendingInputBatchEvent,
    metadata: CurrentDynamicToolMetadata,
}

/// Captures only the turn definition that actually won this request's scope resolution.
pub(crate) fn capture(requests: &[InputRequest]) -> BTreeMap<String, CurrentDynamicToolMetadata> {
    let Some(context) = current_context() else {
        return BTreeMap::new();
    };
    let context = context.lock();
    let step = context
        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap_or_default();
    let turn = context
        .get(&TURN_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap_or_default();
    requests
        .iter()
        .filter(|request| crate::input_request_class::is_approval_request(request))
        .filter(|request| {
            !step
                .iter()
                .any(|entry| entry.name() == request.action.tool_name)
        })
        .filter_map(|request| {
            turn.iter().find_map(|entry| match entry {
                PersistedDynamicToolMetadata::Current(metadata)
                    if metadata.base.name == request.action.tool_name =>
                {
                    Some((request.action.call_id.clone(), metadata.clone()))
                }
                _ => None,
            })
        })
        .collect()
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
        if let Some(metadata) = batch.turn_tools.get(&request.action.call_id) {
            bindings
                .entry(request.action.call_id.clone())
                .or_insert_with(|| ApprovedBinding {
                    origin: origin.clone(),
                    metadata: metadata.clone(),
                });
        }
    }
    if bindings.is_empty() {
        return Ok(session.clone());
    }
    Ok(session.with_state_entry(
        APPROVED_BINDINGS,
        serde_json::to_value(bindings).expect("typed bindings serialize"),
    ))
}

pub(crate) fn prune(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    if session.state_value(APPROVED_BINDINGS).is_none() {
        return Ok(session.clone());
    }
    let mut bindings = read(session)?;
    let pending: HashSet<_> = crate::model_call::find_approval_resumes(&session.history)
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

pub(crate) struct TurnMetadataScope {
    context: SharedContext,
    previous: Option<Vec<PersistedDynamicToolMetadata>>,
}

pub(crate) fn enter_pending(
    context: &SharedContext,
    session: &HarnessSession,
    request_id: &str,
) -> Option<TurnMetadataScope> {
    crate::pending_input_batches::get_pending_input_batches(session.state.as_ref())
        .into_iter()
        .find_map(|batch| {
            let request = batch
                .requests
                .iter()
                .find(|request| request.request_id == request_id)?;
            Some(TurnMetadataScope::enter(
                context,
                batch.turn_tools.get(&request.action.call_id)?,
            ))
        })
}
impl TurnMetadataScope {
    fn enter(context: &SharedContext, metadata: &CurrentDynamicToolMetadata) -> Self {
        let mut guard = context.lock();
        let previous = guard.get(&TURN_DYNAMIC_TOOL_METADATA_KEY).cloned();
        guard.set(
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            vec![PersistedDynamicToolMetadata::Current(metadata.clone())],
        );
        Self {
            context: context.clone(),
            previous,
        }
    }
}
impl Drop for TurnMetadataScope {
    fn drop(&mut self) {
        let mut guard = self.context.lock();
        match self.previous.take() {
            Some(metadata) => {
                guard.set(&TURN_DYNAMIC_TOOL_METADATA_KEY, metadata);
            }
            None => {
                guard.delete(&TURN_DYNAMIC_TOOL_METADATA_KEY);
            }
        }
    }
}

/// Reconstructs only approved call IDs; the next model's dynamic tool set stays current.
pub(crate) async fn prepare(
    context: Option<&SharedContext>,
    session: &HarnessSession,
    messages: &[ModelMessage],
    config: &ToolLoopHarnessConfig,
) -> HarnessResult<HarnessToolMap> {
    let mut tools = HarnessToolMap::new();
    let bindings = read(session)?;
    for call in crate::model_call::find_approval_resumes(messages) {
        let Some(binding) = bindings.get(&call.tool_call_id) else {
            continue;
        };
        if binding.metadata.base.name != call.tool_name {
            return Err(HarnessError::type_error(
                "Retained approval tool identity changed.",
            ));
        }
        let _metadata = context.map(|context| TurnMetadataScope::enter(context, &binding.metadata));
        if let (Some(context), Some(prepare)) = (context, &config.prepare_approval_turn) {
            prepare(
                context.clone(),
                TurnStartedData {
                    sequence: binding.origin.sequence,
                    turn_id: binding.origin.turn_id.clone(),
                    trace: None,
                },
            )
            .await?;
        }
        let mut restored = crate::dynamic_tools::replay_dynamic_tools(
            std::slice::from_ref(&binding.metadata),
            &session.session_id,
            DynamicToolCallbackScope::Turn,
        )?;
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
    Ok(tools)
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
        assert!(
            with_context(&context, || capture(&[request])).is_empty(),
            "a winning step binding must not borrow turn metadata"
        );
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
            let _scope = TurnMetadataScope::enter(&context, &metadata("original"));
            let current = context
                .lock()
                .get(&TURN_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap();
            assert_eq!(current[0].base().description, "original tool");
            if let PersistedDynamicToolMetadata::Current(entry) = &current[0] {
                assert_eq!(entry.callbacks.execute.closure["captured"], "original");
            }
        }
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
