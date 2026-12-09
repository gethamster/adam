//! Data-only recovery of unambiguous historical local calls, never execution or action events.
//!
//! Run the provider repair first, then add unknown-effect local results only when neither
//! history nor a native pending input, workflow run or agent operation owns the call. The
//! insertion list is chronological across both transforms: position owners must apply it
//! once against the original history before replacing that history.
use crate::session_history::SessionHistory;
use std::collections::HashSet;

use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart, ToolResultOutput,
};

use crate::error::{HarnessError, HarnessResult};
use crate::handles::store::{AgentHandle, get_agent_handle_store};
use crate::input_request_resolution::ResolvedInputBatch;
use crate::pending_input_batches::{
    LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY, PendingInputBatch,
    try_get_pending_input_batches,
};
use crate::provider_tool_history::{RepairedToolHistory, repair_deferred_provider_calls};
use crate::types::HarnessSession;

const UNKNOWN_OUTCOME: &str = "The previous attempt ended without a recorded result; execution outcome is unknown; verify external state before repeating side effects.";

fn protected_owner_calls(
    session: &HarnessSession,
    resolved: &[ResolvedInputBatch],
) -> HarnessResult<HashSet<String>> {
    // The general reader intentionally filters malformed old batches. Protection cannot use
    // absence inferred from a decode failure, so validate its active shape before reading.
    let invalid_pending = || {
        HarnessError::type_error(
            "Corrupt pending input owner state; refusing historical call repair.",
        )
    };
    if let Some(raw) = session.state_value(PENDING_INPUT_BATCHES_KEY) {
        serde_json::from_value::<Vec<PendingInputBatch>>(raw.clone())
            .map_err(|_| invalid_pending())?;
    } else if let Some(raw) = session.state_value(LEGACY_PENDING_INPUT_BATCH_KEY) {
        serde_json::from_value::<PendingInputBatch>(raw.clone()).map_err(|_| invalid_pending())?;
    }
    let mut protected: HashSet<String> = try_get_pending_input_batches(session.state.as_ref())?
        .iter()
        .flat_map(|batch| {
            batch
                .requests
                .iter()
                .map(|request| request.action.call_id.clone())
        })
        .collect();
    protected.extend(resolved.iter().flat_map(|batch| {
        batch
            .inputs
            .iter()
            .map(|input| input.request.action.call_id.clone())
    }));
    protected.extend(
        adam_tasks::workflow_tool_runs::get_workflow_tool_runs(session.state.as_ref())?
            .iter()
            .map(|run| run.call_id().to_owned()),
    );
    if let Some(store) = get_agent_handle_store(session.state.as_ref())? {
        for handle in store.handles {
            match handle {
                AgentHandle::Starting { operation, .. }
                | AgentHandle::Running { operation, .. } => {
                    protected.insert(operation.call_id().into());
                }
                AgentHandle::Reserved {
                    call_id: Some(call),
                    ..
                }
                | AgentHandle::Claimed {
                    call_id: Some(call),
                    ..
                } => {
                    protected.insert(call);
                }
                _ => {}
            }
        }
    }
    Ok(protected)
}

pub(crate) fn repair_tool_history(
    messages: impl Into<SessionHistory>,
    ends_request: bool,
    session: &HarnessSession,
    resolved: &[ResolvedInputBatch],
) -> HarnessResult<RepairedToolHistory> {
    let protected = protected_owner_calls(session, resolved)?;
    // Preserve the existing provider policy and its exact tail decision before local repair.
    let provider = repair_deferred_provider_calls(messages, ends_request);
    let mut local = repair_local_calls(&provider.messages, &protected);
    let mut insertions = provider.insertions;
    insertions.append(&mut local.insertions);
    Ok(RepairedToolHistory {
        messages: local.messages,
        insertions,
    })
}

fn repair_local_calls(messages: &SessionHistory, owners: &HashSet<String>) -> RepairedToolHistory {
    let mut protected = crate::tool_loop::extract_tool_result_call_ids(messages);
    protected.extend(owners.iter().cloned());
    let mut seen = HashSet::new();
    for message in messages {
        if let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = message
        {
            for part in parts {
                match part {
                    AssistantContentPart::ToolApprovalRequest { tool_call_id, .. } => {
                        protected.insert(tool_call_id.clone());
                    }
                    AssistantContentPart::ToolCall {
                        tool_call_id,
                        provider_executed,
                        ..
                    } if !seen.insert(tool_call_id.clone()) || *provider_executed == Some(true) => {
                        protected.insert(tool_call_id.clone());
                    }
                    _ => {}
                }
            }
        }
    }
    let mut repaired = messages.clone();
    let mut insertions = Vec::new();
    let mut index = 0;
    while index < repaired.len() {
        let results: Vec<_> = match &repaired[index] {
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => parts
                .iter()
                .filter_map(|part| match part {
                    AssistantContentPart::ToolCall {
                        tool_call_id,
                        tool_name,
                        ..
                    } if !protected.contains(tool_call_id) => Some(ToolContentPart::ToolResult {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        output: ToolResultOutput::ErrorText {
                            value: UNKNOWN_OUTCOME.into(),
                        },
                        provider_options: None,
                    }),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        if !results.is_empty() {
            match repaired.get_mut(index + 1) {
                Some(ModelMessage::Tool { content, .. }) => content.extend(results),
                _ => {
                    repaired.insert(
                        index + 1,
                        ModelMessage::Tool {
                            content: results,
                            provider_options: None,
                        },
                    );
                    insertions.push(index + 1);
                }
            }
        }
        index += 1;
    }
    RepairedToolHistory {
        messages: repaired,
        insertions,
    }
}

#[cfg(test)]
mod tests;
