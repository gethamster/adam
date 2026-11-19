//! Actual runtime/provider/attempt binding and durable-context reconstruction; no exporters.
use super::*;
use adam_instrumentation::channel_delivery::{
    ChannelDeliveryMetadata, ChannelDeliveryPayload, settle_channel_deliveries,
};
use adam_instrumentation::lifecycle::InstrumentationChannelDeliveryOutcome;

fn bounded_context(inputs: bool, outputs: bool) -> SharedContext {
    let ctx = create_context(ChannelAudience::Public);
    let mut trace = seed(Some(record(true, true)), 1);
    trace.forwarded_trace_policy = Some(ForwardedTraceAssertion {
        ceiling: TraceContentCeiling {
            record_inputs: inputs,
            record_outputs: outputs,
        },
        origin_audience: ChannelAudience::Public,
    });
    ctx.lock().set(&SESSION_TRACE_SEED_KEY, trace);
    ctx
}

async fn publish_private_model_events(scope: &InstrumentationStepScope) {
    let attempt = InstrumentationAttemptScope {
        channel_audience: Some(ChannelAudience::Public),
        attempt_id: "ceiling-attempt".into(),
        attempt_index: 0,
        function_id: None,
        root_session_id: None,
        session_id: "session-1".into(),
        step_index: 0,
        turn_id: "turn-1".into(),
    };
    scope
        .hooks()
        .publish(InstrumentationEvent::ModelCallStarted(
            InstrumentationModelCallStartedEvent {
                idempotency_key: "ceiling-model".into(),
                input: Some(InstrumentationModelInput {
                    instructions: Some(json!("private instructions")),
                    messages: vec![json!({"role":"user","content":"private user input"})],
                }),
                model: InstrumentationModelRef {
                    model_id: "test".into(),
                    provider: "test".into(),
                },
                runtime_context: None,
                scope: attempt.clone(),
            },
        ))
        .await;
    let event:InstrumentationEvent=serde_json::from_value(json!({"type":"model.call.completed","idempotencyKey":"ceiling-model","scope":attempt,"content":[{"type":"text","text":"private output"}],"finishReason":"stop","usage":{}})).unwrap();
    scope.hooks().publish(event).await;
}

#[tokio::test]
async fn forwarded_capture_bounds_authored_providers_and_no_otel_runtime_input() {
    for otel in [false, true] {
        for (inputs, outputs) in [(false, false), (false, true), (true, false), (true, true)] {
            let ctx = bounded_context(inputs, outputs);
            let events = Recorded::default();
            let traces = Arc::default();
            let runtime = Runtime {
                hooks: Some(hooks(&events, &traces)),
                runtime_context_resolvers: vec![message_count_resolver()],
                ..Default::default()
            }
            .build();
            if !otel {
                runtime.set_otel_settings(None);
            }
            let execution = bind(&ctx, Some(runtime)).unwrap();
            let scope = execution
                .prepare_execution()
                .begin_step(step_input(true))
                .await;
            assert_eq!(scope.hooks().captures_inputs, Some(inputs));
            assert_eq!(scope.hooks().captures_outputs, Some(outputs));
            assert_eq!(scope.captures_model_input(), inputs);
            assert_eq!(
                resolve_message_count(&scope),
                json!(usize::from(inputs)),
                "otel={otel},inputs={inputs},outputs={outputs}"
            );
            let adapter = HarnessStepInstrumentation::new(scope.clone());
            let attempt = adapter
                .prepare_attempt(PrepareAttemptInput {
                    attempt_index: 0,
                    runtime_context: JsonObject::new(),
                    step_index: 0,
                    turn_id: "turn-1".into(),
                })
                .unwrap();
            if otel {
                assert_eq!(content_of(attempt.telemetry()), (inputs, outputs));
            } else {
                assert!(
                    attempt.telemetry().is_none(),
                    "a content ceiling does not enable OpenTelemetry"
                );
            }
            publish_private_model_events(&scope).await;
            let recorded = events.lock().clone();
            assert_eq!(recorded.len(), 2);
            let started = serde_json::to_value(&recorded[0]).unwrap();
            let completed = serde_json::to_value(&recorded[1]).unwrap();
            assert_eq!(
                started.get("input").is_some_and(|value| !value.is_null()),
                inputs
            );
            assert_eq!(
                completed
                    .get("content")
                    .is_some_and(|value| !value.is_null()),
                outputs
            );
            scope.finish();
        }
    }
}

#[tokio::test]
async fn forwarded_capture_survives_cold_context_and_malformed_present_assertions() {
    for otel in [false, true] {
        for (raw, expected) in [
            (None, (true, true)),
            (Some(Value::Null), (false, false)),
            (Some(json!({"originAudience":"public"})), (false, false)),
            (
                Some(
                    json!({"ceiling":{"recordInputs":false,"recordOutputs":true},"originAudience":"public"}),
                ),
                (false, true),
            ),
            (
                Some(
                    json!({"ceiling":{"recordInputs":true,"recordOutputs":false},"originAudience":"public"}),
                ),
                (true, false),
            ),
        ] {
            let context = create_context(ChannelAudience::Public);
            let mut raw_seed = serde_json::to_value(seed(Some(record(true, true)), 1)).unwrap();
            if let Some(raw) = raw {
                raw_seed["forwardedTracePolicy"] = raw;
            }
            let cold = reload_with_seed(&context, raw_seed).await;
            let runtime = Runtime {
                hooks: Some(quiet_hooks()),
                runtime_context_resolvers: vec![message_count_resolver()],
                ..Default::default()
            }
            .build();
            if !otel {
                runtime.set_otel_settings(None);
            }
            let execution = bind(&cold, Some(runtime)).unwrap();
            let scope = execution
                .prepare_execution()
                .begin_step(step_input(false))
                .await;
            assert_eq!(
                (
                    scope.hooks().captures_inputs,
                    scope.hooks().captures_outputs
                ),
                (Some(expected.0), Some(expected.1))
            );
            assert_eq!(
                resolve_message_count(&scope),
                json!(usize::from(expected.0))
            );
            if otel {
                assert_eq!(content_of(scope.telemetry(&JsonObject::new())), expected);
            } else {
                assert!(scope.telemetry(&JsonObject::new()).is_none());
            }
            scope.finish();
        }
    }
}

#[tokio::test]
async fn forwarded_capture_applies_to_real_runtime_channel_start_and_error_terminal() {
    for (inputs, outputs) in [(false, false), (false, true), (true, false), (true, true)] {
        let ctx = bounded_context(inputs, outputs);
        let events = Recorded::default();
        let runtime = Runtime {
            hooks: Some(hooks(&events, &Arc::default())),
            ..Default::default()
        }
        .build();
        runtime.set_otel_settings(None);
        let execution = bind(&ctx, Some(runtime)).unwrap();
        let active = execution
            .start_channel_deliveries(
                "turn-1",
                0,
                &[ChannelDeliveryMetadata {
                    delivery_id: "ceiling-delivery".into(),
                    channel_kind: "channel:test".into(),
                    channel_name: "test".into(),
                    request_id: None,
                    request_trace_context: None,
                    payload: Some(ChannelDeliveryPayload {
                        message: Some(json!("private delivery input")),
                        ..Default::default()
                    }),
                }],
            )
            .await;
        assert_eq!(active.len(), 1);
        let bound = execution.bind_hooks(&execution.read_session_context());
        settle_channel_deliveries(
            &bound,
            &active,
            TraceCaptureContext::new("test-agent", &conversation(ChannelAudience::Public)),
            InstrumentationChannelDeliveryOutcome::Failed,
            true,
            Some(json!({"message":"private delivery error"})),
            Some("test-error".into()),
        )
        .await;
        let rows = events.lock();
        assert_eq!(rows.len(), 2);
        let start = serde_json::to_value(&rows[0]).unwrap();
        let terminal = serde_json::to_value(&rows[1]).unwrap();
        assert_eq!(
            start.get("input").is_some_and(|value| !value.is_null()),
            inputs
        );
        assert_eq!(
            terminal.get("error").is_some_and(|value| !value.is_null()),
            outputs
        );
        assert_eq!(terminal["errorCode"], "test-error");
    }
}

#[tokio::test]
async fn forwarded_capture_narrows_an_already_bound_runtime_provider_without_reexecuting_policy() {
    let ctx = bounded_context(false, false);
    let events = Recorded::default();
    let traces = Arc::default();
    let prebound = hooks(&events, &traces)
        .for_trace(
            TraceCaptureContext::new("original", &conversation(ChannelAudience::Public)),
            Default::default(),
        )
        .unwrap();
    assert_eq!(traces.lock().len(), 1);
    let runtime = Runtime {
        hooks: Some(prebound),
        ..Default::default()
    }
    .build();
    runtime.set_otel_settings(None);
    let execution = bind(&ctx, Some(runtime)).unwrap();
    let scope = execution
        .prepare_execution()
        .begin_step(step_input(false))
        .await;
    assert_eq!(scope.hooks().captures_inputs, Some(false));
    assert_eq!(scope.hooks().captures_outputs, Some(false));
    publish_private_model_events(&scope).await;
    let rows = events.lock();
    assert_eq!(rows.len(), 2);
    assert!(
        serde_json::to_value(&rows[0])
            .unwrap()
            .get("input")
            .is_none()
    );
    assert!(
        serde_json::to_value(&rows[1])
            .unwrap()
            .get("content")
            .is_none()
    );
    assert_eq!(traces.lock().len(), 1);
    scope.finish();
}

#[tokio::test]
async fn forwarded_capture_follows_initialized_parent_assertions_through_cold_child_hops() {
    let _serial = GLOBAL_RUNTIME.lock().await;
    for otel in [false, true] {
        reset_instrumentation_runtime();
        let events = Recorded::default();
        let runtime = Runtime {
            hooks: Some(hooks(&events, &Arc::default())),
            ..Default::default()
        }
        .seeding()
        .register();
        if !otel {
            runtime.set_otel_settings(None);
        }
        let mut parent = seed(Some(record(true, true)), 1);
        parent.forwarded_trace_policy = Some(ForwardedTraceAssertion {
            ceiling: TraceContentCeiling {
                record_inputs: false,
                record_outputs: true,
            },
            origin_audience: ChannelAudience::Public,
        });
        for _ in 0..2 {
            let child = create_context(ChannelAudience::Public);
            child.lock().set(&PARENT_TRACE_CONTEXT_KEY, parent.clone());
            initialize_session_instrumentation("child", &mut child.lock());
            let data = serialize_context(&child.lock()).unwrap();
            let cold = share(deserialize_context(data).await.unwrap());
            let execution = bind(&cold, Some(runtime.clone())).unwrap();
            let scope = execution
                .prepare_execution()
                .begin_step(step_input(false))
                .await;
            assert_eq!(scope.hooks().captures_inputs, Some(false));
            assert_eq!(scope.hooks().captures_outputs, Some(true));
            publish_private_model_events(&scope).await;
            scope.finish();
            parent = trace_seed(&cold).unwrap();
            assert_eq!(
                parent.forwarded_trace_policy.unwrap().ceiling,
                TraceContentCeiling {
                    record_inputs: false,
                    record_outputs: true
                }
            );
        }
        let rows = events.lock();
        let starts = rows
            .iter()
            .filter_map(|event| {
                if let InstrumentationEvent::ModelCallStarted(event) = event {
                    Some(event)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        let ends = rows
            .iter()
            .filter_map(|event| {
                if let InstrumentationEvent::ModelCallCompleted(event) = event {
                    Some(event)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(starts.len(), 2);
        assert!(starts.iter().all(|event| event.input.is_none()));
        assert_eq!(ends.len(), 2);
        assert!(ends.iter().all(|event| event.content.is_some()));
    }
    reset_instrumentation_runtime();
}
