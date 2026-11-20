//! Model abandonment releases its own provider state before the enclosing failed step.
use super::*;
use crate::lifecycle::*;
use crate::state::{InstrumentationStateOwner, instrumentation_state_slot};
use crate::trace_policy::TracePolicyDecision;
use adam_context::{ContextContainer, scoped, share};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn abandoned_model_handler_reads_then_releases_only_its_terminal_state() {
    let seen = Arc::new(AtomicUsize::new(0));
    let capture = seen.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, ctx| {
        let capture = capture.clone();
        Box::pin(async move {
            assert!(matches!(event, InstrumentationEvent::ModelCallAbandoned(_)));
            assert_eq!(ctx.state.get(), Some(json!({"started":true})));
            capture.fetch_add(1, Ordering::SeqCst);
        })
    });
    let hooks = create_instrumentation_hooks(
        vec![InstrumentationProviderDefinition {
            name: "capture".into(),
            trace_policy: Some(Arc::new(|_| {
                Ok(TracePolicyDecision::Emit {
                    record_inputs: false,
                    record_outputs: false,
                })
            })),
            events: [(InstrumentationEventKind::ModelCallAbandoned, handler)].into(),
            ..Default::default()
        }]
        .into(),
        Default::default(),
    )
    .for_trace(Default::default(), Default::default())
    .unwrap();
    let scope: InstrumentationAttemptScope = serde_json::from_value(json!({
        "attemptId":"native-attempt", "attemptIndex":0,
        "sessionId":"session", "turnId":"turn", "stepIndex":3
    }))
    .unwrap();
    scoped(share(ContextContainer::new()), async {
        let model = instrumentation_state_slot(
            "capture",
            "model-key",
            InstrumentationStateOwner {
                attempt_id: Some(scope.attempt_id.clone()),
                ..Default::default()
            },
        );
        let sibling = instrumentation_state_slot(
            "capture",
            "sibling-key",
            InstrumentationStateOwner {
                attempt_id: Some(scope.attempt_id.clone()),
                ..Default::default()
            },
        );
        let other = instrumentation_state_slot(
            "capture",
            "other-key",
            InstrumentationStateOwner {
                attempt_id: Some("other-attempt".into()),
                ..Default::default()
            },
        );
        model.set(Some(json!({"started":true})));
        sibling.set(Some(json!("pending sibling")));
        other.set(Some(json!("unrelated")));
        hooks
            .publish(InstrumentationEvent::ModelCallAbandoned(
                InstrumentationModelCallAbandonedEvent {
                    idempotency_key: "model-key".into(),
                    scope: scope.clone(),
                },
            ))
            .await;
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        assert_eq!(model.get(), None);
        assert_eq!(sibling.get(), Some(json!("pending sibling")));
        assert_eq!(other.get(), Some(json!("unrelated")));
        hooks
            .publish(InstrumentationEvent::StepAttemptFailed(
                InstrumentationStepAttemptFailedEvent {
                    error: None,
                    idempotency_key: "step-key".into(),
                    scope,
                },
            ))
            .await;
        assert_eq!(sibling.get(), None);
        assert_eq!(other.get(), Some(json!("unrelated")));
    })
    .await;
}
