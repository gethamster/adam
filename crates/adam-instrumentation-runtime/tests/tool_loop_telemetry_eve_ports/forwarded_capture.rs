//! Capture ceilings do not redact actual model inputs, tool execution or provider usage.
use super::*;
use adam_instrumentation::lifecycle::InstrumentationActionOutput;
use adam_protocol::instrumentation::{ForwardedTraceAssertion, TraceContentCeiling};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn forwarded_capture_preserves_real_model_prompts_tool_results_and_usage() {
    let mut reference_requests = None;
    for has_otel in [false, true] {
        for (inputs, outputs) in [(false, false), (false, true), (true, false), (true, true)] {
            let ctx = instrumentation_context(
                None,
                ChannelAudience::Public,
                ConversationEnvironment::Production,
            );
            let mut seed = trace_seed(record(true, true));
            seed.forwarded_trace_policy = Some(ForwardedTraceAssertion {
                ceiling: TraceContentCeiling {
                    record_inputs: inputs,
                    record_outputs: outputs,
                },
                origin_audience: ChannelAudience::Public,
            });
            ctx.lock().set(&SESSION_TRACE_SEED_KEY, seed);
            let (provider, captured) = recording_provider(
                "ceiling-model",
                &[
                    InstrumentationEventKind::ModelCallStarted,
                    InstrumentationEventKind::ModelCallCompleted,
                    InstrumentationEventKind::ActionStarted,
                    InstrumentationEventKind::ActionCompleted,
                ],
                Some(policy(emit(true, true))),
            );
            let runtime = runtime(
                has_otel.then(|| otel(true, true, Some(policy(emit(true, true))))),
                Some(providers(vec![provider])),
                Vec::new(),
            );
            let effects = Arc::new(AtomicUsize::new(0));
            let executed = effects.clone();
            let mut tool=HarnessToolDefinition::new("private_tool","Preserve real input",json!({"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false}).as_object().unwrap().clone());
            tool.execute = Some(HarnessToolDefinition::execute_fn(move |input, _| {
                let executed = executed.clone();
                async move {
                    assert_eq!(input, json!({"value":"private tool argument"}));
                    executed.fetch_add(1, Ordering::SeqCst);
                    Ok(ToolOutcome::Value(json!("private tool result")))
                }
            }));
            let tools = [("private_tool".to_string(), tool)]
                .into_iter()
                .collect::<HarnessToolMap>();
            let model = MockModel::respond(|request| {
                let first = request.tool_results.is_empty();
                MockModelResponse {
                    text: (!first).then(|| "private model answer".into()),
                    tool_calls: if first {
                        vec![MockModelToolCall {
                            id: Some("ceiling-call".into()),
                            ..MockModelToolCall::new(
                                "private_tool",
                                json!({"value":"private tool argument"}),
                            )
                        }]
                    } else {
                        Vec::new()
                    },
                    usage: Some(adam_model::mock::MockModelUsage {
                        input_tokens: Some(5),
                        output_tokens: Some(7),
                    }),
                }
            });
            let mut session = test_session();
            session.agent.system = "private system instructions".into();
            let mut pending_input = message("private model input");
            let mut total_calls = 0;
            let mut usage = Vec::new();
            let mut parked = false;
            for _ in 0..4 {
                let scope = begin_step(
                    runtime.clone(),
                    &ctx,
                    pending_input.is_some(),
                    session.state.clone(),
                )
                .await;
                let run = run_step(
                    &scope,
                    &ctx,
                    session,
                    pending_input.take(),
                    model.clone(),
                    tools.clone(),
                )
                .await;
                total_calls += run.result.model_calls();
                for event in &run.events {
                    if let StreamEventBody::StepCompleted(data) = event {
                        let value = data.usage.as_ref().expect("actual provider usage");
                        usage.push((value.input_tokens, value.output_tokens));
                    }
                }
                if has_otel {
                    for (_, telemetry) in &run.attempts {
                        let value = telemetry.as_ref().unwrap();
                        assert_eq!(
                            (
                                value["recordInputs"].as_bool(),
                                value["recordOutputs"].as_bool()
                            ),
                            (Some(inputs), Some(outputs))
                        );
                    }
                } else {
                    assert!(
                        run.attempts
                            .iter()
                            .all(|(_, telemetry)| telemetry.is_none())
                    );
                }
                let is_continue = run.result.next.is_continue();
                parked = run.result.next.is_park();
                session = run.result.session;
                if !is_continue {
                    break;
                }
            }
            assert!(parked);
            assert_eq!(total_calls, 2);
            assert_eq!(effects.load(Ordering::SeqCst), 1);
            assert_eq!(usage, vec![(Some(5), Some(7)); 2]);
            let requests = model.calls();
            assert_eq!(requests.len(), 2);
            assert!(
                requests[0]
                    .messages
                    .iter()
                    .any(|message| message.text.contains("private model input"))
            );
            assert!(
                requests[0]
                    .messages
                    .iter()
                    .any(|message| message.text.contains("private system instructions"))
            );
            assert!(
                requests[0]
                    .tools
                    .iter()
                    .any(|tool| tool.name == "private_tool")
            );
            assert_eq!(requests[1].tool_results.len(), 1);
            assert_eq!(
                requests[1].tool_results[0].output,
                json!("private tool result")
            );
            if let Some(reference) = &reference_requests {
                assert_eq!(
                    &requests, reference,
                    "capture flags cannot alter the actual prompt/tool/provider path"
                );
            } else {
                reference_requests = Some(requests);
            }
            let history = serde_json::to_string(&session.history).unwrap();
            assert!(history.contains("private model input"));
            assert!(history.contains("private tool result"));
            assert!(history.contains("private model answer"));
            let rows = captured.lock();
            assert_eq!(
                rows.len(),
                6,
                "actual producer kinds: {:?}",
                rows.iter()
                    .map(InstrumentationEvent::kind)
                    .collect::<Vec<_>>()
            );
            for event in rows.iter() {
                match event {
                    InstrumentationEvent::ModelCallStarted(event) => {
                        // This native producer has no model-content snapshot, even when allowed.
                        assert!(event.input.is_none());
                    }
                    InstrumentationEvent::ModelCallCompleted(event) => {
                        assert!(event.content.is_none());
                        assert_eq!(event.usage.input_tokens, Some(5));
                        assert_eq!(event.usage.output_tokens, Some(7));
                    }
                    InstrumentationEvent::ActionStarted(event) => {
                        assert_eq!(
                            event.input,
                            inputs.then(|| json!({"value":"private tool argument"}))
                        );
                        assert_eq!(event.call_id, "ceiling-call");
                    }
                    InstrumentationEvent::ActionCompleted(event) => {
                        assert_eq!(
                            event.output,
                            InstrumentationActionOutput::Result {
                                output: outputs.then(|| json!("private tool result"))
                            }
                        );
                    }
                    _ => panic!("unexpected capture event"),
                }
            }
        }
    }
}
