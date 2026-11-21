//! The unchanged scripted provider transport used by the actual late-settlement fixture.
use super::*;

fn call(id: &str, name: &str, provider: bool) -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: id.into(),
        tool_name: name.into(),
        input: json!({"query":"original native input"}),
        raw_input: "{ \"query\" : \"original native input\" }".into(),
        provider_executed: provider,
        invalid: None,
        provider_metadata: Some(
            json!({"fixture":{"parentCallId":"untrusted-parent","runId":"untrusted-run"}})
                .as_object()
                .unwrap()
                .clone(),
        ),
    }
}
fn outcome(name: &str, error: bool) -> ModelStreamPart {
    ModelStreamPart::ToolResult {
        tool_call_id: PROVIDER_ID.into(),
        tool_name: name.into(),
        result: json!({"late":if error {"error"} else {"success"}}),
        is_error: error,
    }
}
fn unresolved_provider_id(messages: &[adam_protocol::ModelMessage]) -> String {
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart,
    };
    let mut introduced = std::collections::BTreeSet::new();
    let mut answered = std::collections::BTreeSet::new();
    for message in messages {
        match message {
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => {
                for part in parts {
                    match part {
                        AssistantContentPart::ToolCall {
                            tool_call_id,
                            tool_name,
                            provider_executed: Some(true),
                            ..
                        } if tool_name == PROVIDER_TOOL => {
                            introduced.insert(tool_call_id.clone());
                        }
                        AssistantContentPart::ToolResult { tool_call_id, .. } => {
                            answered.insert(tool_call_id.clone());
                        }
                        _ => {}
                    }
                }
            }
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult { tool_call_id, .. } = part {
                        answered.insert(tool_call_id.clone());
                    }
                }
            }
            _ => {}
        }
    }
    let pending: Vec<_> = introduced.difference(&answered).collect();
    assert_eq!(
        pending.len(),
        1,
        "one canonical unresolved provider call in the real request"
    );
    pending[0].clone()
}

fn finish(reason: FinishReason, input: u64, output: u64) -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: reason,
        usage: ModelUsage {
            input_tokens: input,
            output_tokens: output,
            ..Default::default()
        },
        provider_metadata: None,
    }
}
fn reply() -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::TextStart {
            id: "reply".into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: "reply".into(),
            delta: "LATE-PROVIDER-DONE".into(),
        },
        ModelStreamPart::TextEnd {
            id: "reply".into(),
            provider_metadata: None,
        },
    ]
}
pub(super) struct Model(pub(super) Arc<Scenario>);
impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "anthropic.messages"
    }
    fn model_id(&self) -> &str {
        "late-provider-local-fixture"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        match part {
            ModelStreamPart::Finish { usage, .. } => Some(*usage),
            _ => None,
        }
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let id = adam_context::current_context()
            .unwrap()
            .lock()
            .get(&SESSION_ID_KEY)
            .cloned()
            .unwrap();
        let state = self.0.clone();
        let text = serde_json::to_string(&request.messages).unwrap();
        let index = {
            let mut traces = state.traces.lock().unwrap();
            let trace = traces.entry(id.clone()).or_default();
            let index = trace.calls;
            trace.calls += 1;
            index
        };
        let first = index == 0 && !text.contains("FOREIGN-LATE-ONLY");
        let error = matches!(state.case, Case::Error)
            || (matches!(state.case, Case::RetryError) && index == 1)
            || (matches!(state.case, Case::RetrySuccess) && index > 1);
        let retry = (matches!(state.case, Case::RetrySuccess | Case::RetryError) && index == 1)
            || (matches!(state.case, Case::Abandoned) && index == 0);
        let fresh =
            matches!(state.case, Case::Fresh) && text.contains("FRESH-RAW-REUSE") && index == 2;
        let mut parts = if first && matches!(state.case, Case::LostAck | Case::ColdPending) {
            vec![call(PROVIDER_ID, PROVIDER_TOOL, true)]
        } else if first && matches!(state.case, Case::OldBaseline) {
            reply()
        } else if first {
            vec![
                call(PROVIDER_ID, PROVIDER_TOOL, true),
                call(
                    if matches!(state.case, Case::Collision) {
                        PROVIDER_ID
                    } else {
                        "local-L"
                    },
                    LOCAL_TOOL,
                    false,
                ),
            ]
        } else if fresh {
            vec![call(PROVIDER_ID, PROVIDER_TOOL, true)]
        } else {
            let mut result = outcome(PROVIDER_TOOL, error);
            if matches!(state.case, Case::Fresh)
                && index >= 3
                && let ModelStreamPart::ToolResult { tool_call_id, .. } = &mut result
            {
                *tool_call_id = unresolved_provider_id(&request.messages);
            }
            let mut parts = vec![result];
            parts.extend(reply());
            parts
        };
        let usage = if first {
            (2, 3)
        } else if retry {
            (7, 11)
        } else {
            (13, 17)
        };
        parts.push(finish(
            if (first && !matches!(state.case, Case::OldBaseline)) || fresh {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            usage.0,
            usage.1,
        ));
        if retry {
            parts.push(ModelStreamPart::Error {
                message: "actual local overloaded response after paid terminal result".into(),
                error_type: Some("overloaded_error".into()),
            });
        }
        Box::pin(async move {
            use adam_harness::usage_handoff::{ProviderCallLookup, current_session_delivery_sink};
            let lookup = if let Some(sink) = current_session_delivery_sink() {
                let found = sink
                    .lookup_provider_call(PROVIDER_ID, None, PROVIDER_TOOL)
                    .await
                    .map_err(|error| adam_model::ModelError::other(error.to_string()))?;
                let settled = matches!(&found, ProviderCallLookup::Settled(_));
                match found {
                    ProviderCallLookup::Unavailable => json!({"state":"unavailable"}),
                    ProviderCallLookup::Absent => json!({"state":"absent"}),
                    ProviderCallLookup::Pending(descriptor)
                    | ProviderCallLookup::Settled(descriptor) => {
                        let parent = sink.lookup_provider_call(
                            PROVIDER_ID,
                            Some("foreign-parent"),
                            PROVIDER_TOOL,
                        );
                        let tool = sink.lookup_provider_call(PROVIDER_ID, None, "foreign-tool");
                        assert!(parent.await.is_err());
                        assert!(tool.await.is_err());
                        json!({"state":if settled {"settled"} else {"pending"},"source":descriptor.source(),"owner":descriptor.owner()})
                    }
                }
            } else {
                json!({"state":"unavailable"})
            };
            state
                .lookups
                .lock()
                .unwrap()
                .push(json!({"sessionId":id,"modelCall":index,"lookup":lookup}));
            let source = futures::stream::iter(parts).then(move |part| {
                let state = state.clone();
                let id = id.clone();
                async move {
                    if let ModelStreamPart::Finish { usage, .. } = &part {
                        let mut traces = state.traces.lock().unwrap();
                        let trace = traces.get_mut(&id).unwrap();
                        trace.paid_input += usage.input_tokens;
                        trace.paid_output += usage.output_tokens;
                    }
                    Ok(part)
                }
            });
            Ok(Box::pin(source) as ModelStream)
        })
    }
}

pub(super) async fn assert_local_result_checkpoint_once(host: &Fixture, id: &str) {
    let steps = host.database.list_steps(id).await.unwrap();
    let completed: Vec<_> = steps
        .iter()
        .filter(|step| {
            step.step_name == "turnStep" && step.status == adam_workflow::StepStatus::Completed
        })
        .collect();
    assert!(!completed.is_empty());
    for step in completed {
        let history =
            step.output.as_ref().unwrap()["sessionState"]["snapshot"]["session"]["history"]
                .as_array()
                .unwrap();
        let local: Vec<_> = history
            .iter()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .filter(|part| {
                part["type"] == "tool-result"
                    && part["toolCallId"] == "local-L"
                    && part["toolName"] == LOCAL_TOOL
            })
            .collect();
        assert_eq!(
            local.len(),
            1,
            "the actual completed checkpoint retains one local result"
        );
        assert_eq!(
            local[0]["output"],
            json!({"type":"json","value":{"local":"committed once"}})
        );
    }
}

pub(super) fn assert_no_local_operation(checkpoint: &Value) {
    let history = checkpoint["sessionState"]["snapshot"]["session"]["history"]
        .as_array()
        .unwrap();
    assert!(
        history
            .iter()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .all(|part| part["toolName"] != LOCAL_TOOL),
        "the ambiguous second introduction never becomes local SDK work"
    );
}
