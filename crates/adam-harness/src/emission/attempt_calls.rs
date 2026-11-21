//! Calls this model attempt actually published, independent of a failed stream consumer.
use std::{collections::BTreeMap, sync::Arc};

use adam_protocol::{
    ActionResultData, ActionResultError, ActionResultStatus, RuntimeActionRequest,
    RuntimeActionResult, StreamEventBody, ToolResultActionResult,
};
use parking_lot::Mutex;

use crate::usage_handoff::{
    ProviderCallDescriptor, ProviderCallLookup, current_session_delivery_sink,
};
use crate::{
    error::{HarnessError, HarnessResult},
    types::HarnessEmitFn,
};

type CallKey = (Option<String>, String);

#[derive(Clone)]
struct AnnouncedCall {
    tool_name: String,
    sequence: u64,
    step_index: u64,
    turn_id: String,
    provider: Option<ProviderCallDescriptor>,
}

/// Runtime-only publication state for one model attempt. It grants no execution authority.
#[derive(Clone, Default)]
pub struct AttemptCalls(Arc<Mutex<BTreeMap<CallKey, AnnouncedCall>>>);

impl AttemptCalls {
    /// Observe the underlying sink, after its acknowledgement, rather than the ordered queue.
    pub fn acknowledged_by(&self, emit: HarnessEmitFn) -> HarnessEmitFn {
        let calls = self.clone();
        Arc::new(move |event, messages| {
            let emit = emit.clone();
            let calls = calls.clone();
            Box::pin(async move {
                emit(event.clone(), messages).await?;
                calls.observe(&event);
                Ok(())
            })
        })
    }

    fn observe(&self, event: &StreamEventBody) {
        let mut calls = self.0.lock();
        match event {
            StreamEventBody::ActionInputAppended(data) => {
                calls
                    .entry((None, data.call_id.clone()))
                    .or_insert_with(|| AnnouncedCall {
                        tool_name: data.tool_name.clone(),
                        sequence: data.sequence,
                        step_index: data.step_index,
                        turn_id: data.turn_id.clone(),
                        provider: None,
                    });
            }
            StreamEventBody::ActionsRequested(data) => {
                // Model-stream requests use parent=None (tool_call_action). Parented nested
                // observations have synthetic parent:sequence IDs and never stream input.
                for action in &data.actions {
                    let name = match action {
                        RuntimeActionRequest::LoadSkill { .. } => "load_skill",
                        RuntimeActionRequest::ToolCall { tool_name, .. }
                        | RuntimeActionRequest::WorkflowToolCall { tool_name, .. } => tool_name,
                        RuntimeActionRequest::SubagentCall { name, .. }
                        | RuntimeActionRequest::RemoteAgentCall { name, .. } => name,
                    };
                    let key = (
                        action.parent_call_id().map(str::to_owned),
                        action.call_id().into(),
                    );
                    let provider = calls.get(&key).and_then(|call| call.provider.clone());
                    calls.insert(
                        key,
                        AnnouncedCall {
                            tool_name: name.into(),
                            sequence: data.sequence,
                            step_index: data.step_index,
                            turn_id: data.turn_id.clone(),
                            provider,
                        },
                    );
                }
            }
            StreamEventBody::ActionResult(data) => {
                calls.remove(&(
                    data.result.parent_call_id().map(str::to_owned),
                    data.result.call_id().into(),
                ));
            }
            _ => {}
        }
    }

    /// Retains a candidate before the queue can commit it without acknowledging its handler.
    pub(crate) fn track_provider(&self, descriptor: ProviderCallDescriptor) {
        let source = descriptor.source();
        let name = match &source.request {
            RuntimeActionRequest::ToolCall { tool_name, .. }
            | RuntimeActionRequest::WorkflowToolCall { tool_name, .. } => tool_name.as_str(),
            RuntimeActionRequest::LoadSkill { .. } => "load_skill",
            RuntimeActionRequest::SubagentCall { name, .. }
            | RuntimeActionRequest::RemoteAgentCall { name, .. } => name.as_str(),
        };
        self.0.lock().insert(
            (
                source.request.parent_call_id().map(str::to_owned),
                source.request.call_id().into(),
            ),
            AnnouncedCall {
                tool_name: name.into(),
                sequence: source.sequence,
                step_index: source.step_index,
                turn_id: source.turn_id.clone(),
                provider: Some(descriptor),
            },
        );
    }

    pub(crate) fn acknowledged_provider(&self, event: &StreamEventBody) {
        self.observe(event);
    }

    /// Transfers calls still owned by an accepted step to their native approval/task owner.
    pub fn retain_step(&self, step: &crate::step_hooks::HarnessStepResult) {
        let mut calls = self.0.lock();
        for part in &step.content {
            if let crate::step_hooks::StepContentPart::ToolApprovalRequest {
                tool_call_id, ..
            } = part
            {
                calls.remove(&(None, tool_call_id.clone()));
            }
        }
        for request in &step.admitted_workflow_tasks {
            calls.remove(&(None, request.call_id.clone()));
        }
    }

    pub fn clear(&self) {
        self.0.lock().clear();
    }

    /// A provider or native inline executor may already have acted. Never claim no effect.
    /// Remove only after the actual sink acknowledges, so a later attempt can retry the rest.
    pub async fn settle(&self, emit: &HarnessEmitFn) -> HarnessResult<()> {
        loop {
            let next = self
                .0
                .lock()
                .first_key_value()
                .map(|(key, call)| (key.clone(), call.clone()));
            let Some(((parent_call_id, call_id), call)) = next else {
                return Ok(());
            };
            let provider_sink = if let Some(descriptor) = &call.provider {
                let sink = current_session_delivery_sink().ok_or_else(|| {
                    HarnessError::message("Native provider-call publication is unavailable.")
                })?;
                match sink
                    .lookup_provider_call(&call_id, parent_call_id.as_deref(), &call.tool_name)
                    .await?
                {
                    ProviderCallLookup::Settled(actual) if actual == *descriptor => {
                        self.0.lock().remove(&(parent_call_id, call_id));
                        continue;
                    }
                    ProviderCallLookup::Absent => {
                        self.0.lock().remove(&(parent_call_id, call_id));
                        continue;
                    }
                    ProviderCallLookup::Pending(actual) if actual == *descriptor => Some(sink),
                    _ => {
                        return Err(HarnessError::message(
                            "The abandoned provider call has no verified native owner.",
                        ));
                    }
                }
            } else {
                None
            };
            let message = "The model attempt ended without a confirmed outcome for this call.";
            let event = StreamEventBody::ActionResult(ActionResultData {
                task: None,
                error: Some(ActionResultError {
                    code: "MODEL_CALL_ATTEMPT_ABANDONED".into(),
                    message: message.into(),
                }),
                presentation: None,
                result: RuntimeActionResult::ToolResult(ToolResultActionResult {
                    call_id: call_id.clone(),
                    parent_call_id: parent_call_id.clone(),
                    is_error: Some(true),
                    kind: Default::default(),
                    output: serde_json::json!({"message":message}),
                    tool_name: call.tool_name,
                }),
                sequence: call.sequence,
                step_index: call.step_index,
                turn_id: call.turn_id,
                status: ActionResultStatus::Failed,
            });
            match (provider_sink, call.provider) {
                (Some(sink), Some(descriptor)) => {
                    sink.emit_provider_call(vec![descriptor], event, None)
                        .await?
                }
                _ => emit(event, None).await?,
            }
            self.0.lock().remove(&(parent_call_id, call_id));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::HarnessError;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn request(ids: &[&str]) -> StreamEventBody {
        serde_json::from_value(serde_json::json!({"type":"actions.requested", "data":{
            "actions":ids.iter().map(|id|serde_json::json!({"kind":"tool-call","callId":id,"toolName":"effect","input":{}})).collect::<Vec<_>>(),
            "sequence":1,"stepIndex":0,"turnId":"turn-1"
        }})).unwrap()
    }
    fn recording(events: Arc<Mutex<Vec<StreamEventBody>>>) -> HarnessEmitFn {
        Arc::new(move |event, _| {
            events.lock().push(event);
            Box::pin(async { Ok(()) })
        })
    }

    #[tokio::test]
    async fn unsettled_calls_are_owned_by_sink_ack_and_partial_settlement_ack_is_not_repeated() {
        let calls = AttemptCalls::default();
        let failing: HarnessEmitFn =
            Arc::new(|_, _| Box::pin(async { Err(HarnessError::message("write unavailable")) }));
        calls.acknowledged_by(failing)(request(&["unacknowledged"]), None)
            .await
            .unwrap_err();
        let events = Arc::new(Mutex::new(Vec::new()));
        calls.settle(&recording(events.clone())).await.unwrap();
        assert!(events.lock().is_empty());
        calls.acknowledged_by(recording(events.clone()))(request(&["a", "b"]), None)
            .await
            .unwrap();
        events.lock().clear();
        let writes = Arc::new(AtomicUsize::new(0));
        let writes_capture = writes.clone();
        let sink = recording(events.clone());
        let partial: HarnessEmitFn = Arc::new(move |event, messages| {
            let index = writes_capture.fetch_add(1, Ordering::SeqCst);
            let sink = sink.clone();
            Box::pin(async move {
                if index == 1 {
                    return Err(HarnessError::message("second settlement write failed"));
                }
                sink(event, messages).await
            })
        });
        calls.settle(&partial).await.unwrap_err();
        calls.settle(&recording(events.clone())).await.unwrap();
        calls.settle(&recording(events.clone())).await.unwrap();
        let events = events.lock();
        assert_eq!(events.len(), 2);
        for (event, expected) in events.iter().zip(["a", "b"]) {
            let StreamEventBody::ActionResult(data) = event else {
                panic!("settlement")
            };
            assert_eq!(data.result.call_id(), expected);
            assert_eq!(
                data.error.as_ref().unwrap().code,
                "MODEL_CALL_ATTEMPT_ABANDONED"
            );
        }
    }

    #[tokio::test]
    async fn completed_result_and_native_pending_approval_are_not_abandoned() {
        let calls = AttemptCalls::default();
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink = calls.acknowledged_by(recording(events.clone()));
        sink(request(&["done", "approval", "unknown"]), None)
            .await
            .unwrap();
        let result = serde_json::from_value(serde_json::json!({"type":"action.result","data":{
            "result":{"kind":"tool-result","callId":"done","toolName":"effect","output":{"effect":"kept"}},
            "status":"completed","sequence":1,"stepIndex":0,"turnId":"turn-1"
        }})).unwrap();
        sink(result, None).await.unwrap();
        let mut step = crate::step_hooks::HarnessStepResult::default();
        step.content
            .push(crate::step_hooks::StepContentPart::ToolApprovalRequest {
                approval_id: "approval-1".into(),
                tool_call_id: "approval".into(),
                is_automatic: None,
            });
        calls.retain_step(&step);
        events.lock().clear();
        calls.settle(&recording(events.clone())).await.unwrap();
        let events = events.lock();
        assert_eq!(events.len(), 1);
        let StreamEventBody::ActionResult(data) = &events[0] else {
            panic!("settlement")
        };
        assert_eq!(data.result.call_id(), "unknown");
    }
}
