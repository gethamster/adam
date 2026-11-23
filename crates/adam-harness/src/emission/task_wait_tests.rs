//! Pre-wait replies retain root versus delegated presentation without completing the turn.
use super::*;
use crate::execute_tool::{
    HarnessRuntimeActionDefinition, HarnessToolDefinition, PreparedDispatchTarget,
    PreparedToolBehavior, PreparedToolHandling,
};
use adam_context::{ContextContainer, share};
use parking_lot::Mutex;
use serde_json::json;

#[tokio::test]
async fn only_native_root_waits_publish_preceding_text_as_a_reply() {
    for scope in ["root", "child", "callback", "schedule"] {
        for streaming in [false, true] {
            let mut context = ContextContainer::new();
            match scope {
                "child" => {
                    context.set(&adam_context::keys::PARENT_SESSION_KEY,serde_json::from_value(json!({"callId":"parent-call","rootSessionId":"root","sessionId":"parent","turn":{"id":"parent-turn","sequence":0}})).unwrap());
                }
                "callback" => {
                    context.set(&adam_context::keys::SESSION_CALLBACK_KEY,serde_json::from_value(json!({"callId":"parent-call","subagentName":"child","token":"callback","url":"https://parent.example"})).unwrap());
                }
                "schedule" => {
                    context.set(&adam_context::keys::SCHEDULE_ID_KEY, "schedule".into());
                }
                _ => {}
            }
            let events = Arc::new(Mutex::new(Vec::new()));
            let seen = events.clone();
            let emit: HarnessEmitFn = Arc::new(move |event, _| {
                let seen = seen.clone();
                Box::pin(async move {
                    seen.lock().push(event);
                    Ok(())
                })
            });
            let mut definition =
                HarnessToolDefinition::new("task_wait", "Wait", Default::default());
            definition.behavior = Some(PreparedToolBehavior {
                handling: Some(PreparedToolHandling::Dispatch {
                    target: PreparedDispatchTarget::TaskWait,
                }),
                ..Default::default()
            });
            definition.runtime_action = Some(HarnessRuntimeActionDefinition::TaskControl);
            let options = StreamActionEmissionOptions {
                result_origins: Default::default(),
                attempt_calls: None,
                excluded_action_tool_names: Default::default(),
                tools: HarnessToolMap::from_iter([("task_wait".into(), definition)]),
            };
            let mut parts = vec![HarnessStreamPart::TextDelta {
                text: "The work is underway.".into(),
            }];
            if streaming {
                parts.push(HarnessStreamPart::ToolInputStart {
                    id: "wait".into(),
                    tool_name: "task_wait".into(),
                    provider_executed: false,
                });
            }
            parts.push(HarnessStreamPart::ToolCall(
                serde_json::from_value(
                    json!({"toolCallId":"wait","toolName":"task_wait","input":{}}),
                )
                .unwrap(),
            ));
            let state = HarnessEmissionState {
                turn_id: "original".into(),
                ..Default::default()
            };
            adam_context::scoped(
                share(context),
                emit_stream_content(
                    &emit,
                    &state,
                    Box::pin(futures::stream::iter(parts)),
                    Some(&options),
                ),
            )
            .await
            .unwrap();
            let events = events.lock();
            let message = events
                .iter()
                .position(|e| matches!(e, StreamEventBody::MessageCompleted(_)))
                .unwrap();
            let action = events
                .iter()
                .position(|e| matches!(e, StreamEventBody::ActionsRequested(_)))
                .unwrap();
            assert!(message < action);
            let StreamEventBody::MessageCompleted(message) = &events[message] else {
                unreachable!()
            };
            assert_eq!(
                message.finish_reason,
                if scope == "root" {
                    AssistantStepFinishReason::Stop
                } else {
                    AssistantStepFinishReason::ToolCalls
                }
            );
            assert_eq!(message.turn_id, "original");
            assert_eq!(message.message.as_deref(), Some("The work is underway."));
            assert!(!events.iter().any(|e| matches!(
                e,
                StreamEventBody::TurnCompleted(_) | StreamEventBody::SessionWaiting(_)
            )));
        }
    }
}
