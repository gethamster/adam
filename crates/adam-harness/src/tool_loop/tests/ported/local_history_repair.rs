//! #5169: historical repair changes the next prompt, never execution or action settlement.
use super::*;
use crate::turn_client_context::{TurnClientContextState, set_turn_client_context_state};
use adam_protocol::FailureEffect;
use std::sync::atomic::{AtomicUsize, Ordering};

fn call(id: &str) -> JsonValue {
    json!({"type":"tool-call","toolCallId":id,"toolName":"write","input":{}})
}

fn actual_result(id: &str) -> JsonValue {
    json!({"type":"tool-result","toolCallId":id,"toolName":"write","output":{"type":"json","value":{"written":true}}})
}

fn inert_tool(effects: &StdArc<AtomicUsize>) -> HarnessToolDefinition {
    let mut tool =
        HarnessToolDefinition::new("write", "Write once", object(json!({"type":"object"})));
    let effects = effects.clone();
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let effects = effects.clone();
        async move {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Value(json!({"written":true})))
        }
    }));
    tool
}

fn unknown_count(messages: &[ModelMessage]) -> usize {
    serde_json::to_string(messages)
        .unwrap()
        .matches("execution outcome is unknown")
        .count()
}

#[tokio::test]
async fn seeded_missing_and_partial_results_reach_the_model_once_even_after_failed_request_and_reopen()
 {
    for partial in [false, true] {
        for fail_first in [false, true] {
            let effects = StdArc::new(AtomicUsize::new(0));
            let expected = if partial { 1 } else { 2 };
            let model = ScriptedModel::new(move |request, index| {
                assert_eq!(unknown_count(&request.messages), expected);
                let prompt = serde_json::to_string(&request.messages).unwrap();
                assert_eq!(prompt.matches("Fresh request").count(), 1);
                assert_eq!(prompt.matches("Follow up").count(), usize::from(index > 0));
                assert_eq!(prompt.matches("written").count(), usize::from(partial));
                if fail_first && index == 0 {
                    return Err(ModelError::call_failed(
                        "Fixture request did not start",
                        FailureEffect::None,
                        false,
                        None,
                    ));
                }
                Ok(reply(
                    "The previous effect is unknown; check it first.",
                    FinishReason::Stop,
                ))
            });
            let collector = EventCollector::new();
            let tool = inert_tool(&effects);
            let configuration = || {
                scripted_config(
                    RunMode::Conversation,
                    tool_map(vec![tool.clone()]),
                    &model,
                    &collector,
                )
            };
            let mut seed = messages(json!([
                {"role":"user","kind":"user","content":"Prior request"},
                {"role":"assistant","content":[call("missing"),call("sibling")]}
            ]));
            if partial {
                seed.push(
                    serde_json::from_value(
                        json!({"role":"tool","content":[actual_result("sibling")]}),
                    )
                    .unwrap(),
                );
            }
            let session = test_session().with_history(seed);
            let first = ToolLoopHarness::new(configuration())
                .run_step(session, Some(user_input("Fresh request")))
                .await
                .unwrap();
            assert!(first.next.is_park());
            assert_eq!(model.calls(), 1);
            assert_eq!(unknown_count(&first.session.history), expected);
            assert_eq!(collector.types().contains(&"turn.failed"), fail_first);
            let restored: HarnessSession =
                serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap();
            let done = ToolLoopHarness::new(configuration())
                .run_step(restored, Some(user_input("Follow up")))
                .await
                .unwrap();
            assert!(done.next.is_park());
            assert_eq!(model.calls(), 2);
            assert_eq!(
                effects.load(Ordering::SeqCst),
                0,
                "history repair must never execute a call"
            );
            assert_eq!(unknown_count(&done.session.history), expected);
            assert_eq!(
                serde_json::to_string(&done.session.history)
                    .unwrap()
                    .matches("Fresh request")
                    .count(),
                1
            );
            assert!(
                events_of(&collector, "action.result").is_empty(),
                "history repair does not own UI action settlement"
            );
            assert!(events_of(&collector, "actions.requested").is_empty());
        }
    }
}

#[tokio::test]
async fn provider_then_local_repair_keeps_ephemeral_context_at_its_original_boundary() {
    let mut provider = call("provider");
    provider["providerExecuted"] = json!(true);
    let history = messages(json!([
        {"role":"assistant","content":[call("missing")]},
        {"role":"user","kind":"user","content":"Prior request"},
        {"role":"assistant","content":[provider,call("second-missing")]},
        {"role":"user","kind":"user","content":"Owned request"}
    ]));
    let session = test_session().with_history(history);
    let session = set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            session_started: true,
            sequence: 1,
            step_index: 1,
            turn_id: "repair-turn".into(),
            ..Default::default()
        },
    );
    let session = crate::turn_input::admit(&session, "repair-turn", 3, &session.history[3..]);
    let session = set_turn_client_context_state(
        &session,
        &TurnClientContextState {
            insertion_index: 1,
            messages: vec!["Ephemeral page".into()],
            turn_id: "repair-turn".into(),
        },
    );
    let effects = StdArc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(|request, _| {
        assert_eq!(unknown_count(&request.messages), 3);
        assert!(matches!(&request.messages[1], ModelMessage::Tool { .. }));
        assert!(
            serde_json::to_string(&request.messages[2])
                .unwrap()
                .contains("Ephemeral page")
        );
        assert!(
            serde_json::to_string(&request.messages[3])
                .unwrap()
                .contains("Prior request")
        );
        Err(ModelError::call_failed(
            "Fixture request did not start",
            FailureEffect::None,
            false,
            None,
        ))
    });
    let collector = EventCollector::new();
    let result = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inert_tool(&effects)]),
        &model,
        &collector,
    ))
    .run_step(session, None)
    .await
    .unwrap();
    assert!(result.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let durable = serde_json::to_string(&result.session.history).unwrap();
    assert!(!durable.contains("Ephemeral page"));
    assert_eq!(unknown_count(&result.session.history), 3);
    let restored: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&result.session).unwrap()).unwrap();
    let refused = crate::turn_input::without_refused_input(&restored, "repair-turn");
    let refused = serde_json::to_string(&refused.history).unwrap();
    assert!(
        !refused.contains("Owned request"),
        "private input positions survive both repairs and a failed request"
    );
    assert!(refused.contains("Prior request"));
    assert!(events_of(&collector, "action.result").is_empty());
}
