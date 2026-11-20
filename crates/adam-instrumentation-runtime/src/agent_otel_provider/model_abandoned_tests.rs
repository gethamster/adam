//! A cut model ends before step failure drains the enclosing owner.
use super::*;
use adam_instrumentation::lifecycle::{
    InstrumentationModelCallAbandonedEvent, InstrumentationModelRef, InstrumentationOperationRef,
    InstrumentationStepAttemptFailedEvent, model_call_idempotency_key,
};
use adam_instrumentation::trace_policy::TraceCaptureContext;
use adam_tracing::agent_trace_state::InMemoryAgentTraceStateStore;
use opentelemetry::trace::{Status, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};

#[tokio::test]
async fn abandoned_model_span_is_not_failed_or_given_zero_usage_by_later_step_failure() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
        .build();
    let store = Arc::new(InMemoryAgentTraceStateStore::new());
    store
        .set_turn(
            "session",
            "turn",
            AgentTurnTraceState {
                caller: None,
                channel_delivery: None,
                context: span_context_from_parts(
                    "11111111111111111111111111111111",
                    "1111111111111111",
                    1,
                ),
                current_principal: None,
                initiator_principal: None,
                parent_lineage: None,
                model_usage: None,
                root_session_id: "session".into(),
                sequence: 0,
                start_time_ms: 0.0,
                subagent_name: None,
                terminal: None,
            },
        )
        .await;
    let otel = create_agent_otel_instrumentation(AgentOtelInstrumentationInput {
        environment: ConversationEnvironment::Production,
        record_inputs: false,
        record_outputs: false,
        framework_version: "test".into(),
        id_generator: Arc::new(AgentSpanIdGenerator::new()),
        samples_trace: None,
        state_store: store.clone(),
        tracer: provider.tracer("model-abandoned"),
        trace_policy: Some(Arc::new(|_| {
            Ok(TracePolicyDecision::Emit {
                record_inputs: false,
                record_outputs: false,
            })
        })),
    });
    let hooks = otel_hook_hooks(otel.hook)
        .for_trace(TraceCaptureContext::default(), Default::default())
        .unwrap();
    let scope = InstrumentationAttemptScope {
        channel_audience: Some(ChannelAudience::Public),
        attempt_id: "native-attempt".into(),
        attempt_index: 0,
        function_id: None,
        root_session_id: Some("session".into()),
        session_id: "session".into(),
        step_index: 3,
        turn_id: "turn".into(),
    };
    hooks
        .publish(InstrumentationEvent::StepAttemptStarted(
            InstrumentationStepAttemptStartedEvent {
                idempotency_key: attempt_idempotency_key(&scope),
                operation: InstrumentationOperationRef {
                    model_id: "test-model".into(),
                    operation_id: "ai.streamText".into(),
                    provider: "test".into(),
                },
                runtime_context: None,
                scope: scope.clone(),
            },
        ))
        .await;
    let model_key = model_call_idempotency_key(&scope, scope.step_index);
    hooks
        .publish(InstrumentationEvent::ModelCallStarted(
            InstrumentationModelCallStartedEvent {
                idempotency_key: model_key.clone(),
                input: None,
                model: InstrumentationModelRef {
                    model_id: "test-model".into(),
                    provider: "test".into(),
                },
                runtime_context: None,
                scope: scope.clone(),
            },
        ))
        .await;
    hooks
        .publish(InstrumentationEvent::ModelCallAbandoned(
            InstrumentationModelCallAbandonedEvent {
                idempotency_key: model_key,
                scope: scope.clone(),
            },
        ))
        .await;
    provider.force_flush().unwrap();
    let before = exporter.get_finished_spans().unwrap();
    assert_eq!(before.len(), 1, "only the model has settled");
    assert_eq!(before[0].name.as_ref(), "chat test-model");
    assert_eq!(before[0].status, Status::Unset);
    assert!(
        before[0]
            .events
            .iter()
            .any(|event| event.name == "model.abandoned")
    );
    assert!(
        !before[0]
            .attributes
            .iter()
            .any(|attribute| attribute.key.as_str().contains("usage"))
    );
    assert!(
        store
            .get_turn("session", "turn")
            .await
            .unwrap()
            .model_usage
            .is_none()
    );
    hooks
        .publish(InstrumentationEvent::StepAttemptFailed(
            InstrumentationStepAttemptFailedEvent {
                error: Some(serde_json::json!({"message":"native writer failed"})),
                idempotency_key: attempt_idempotency_key(&scope),
                scope,
            },
        ))
        .await;
    provider.force_flush().unwrap();
    let after = exporter.get_finished_spans().unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].span_context, before[0].span_context);
    assert_eq!(after[0].status, Status::Unset);
    assert!(
        after[1]
            .events
            .iter()
            .any(|event| event.name == "step.failed")
    );
    assert!(matches!(after[1].status, Status::Error { .. }));
}
