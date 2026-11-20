//! An abandoned model is a distinct terminal with no fabricated result or usage.
use super::*;
use crate::content::without_instrumentation_content;
use serde_json::json;

fn scope() -> InstrumentationAttemptScope {
    InstrumentationAttemptScope {
        channel_audience: None,
        attempt_id: "native-step-attempt".into(),
        attempt_index: 0,
        function_id: None,
        root_session_id: None,
        session_id: "session".into(),
        step_index: 3,
        turn_id: "turn".into(),
    }
}

#[test]
fn abandoned_model_roundtrips_as_its_own_content_free_terminal() {
    let event = InstrumentationEvent::ModelCallAbandoned(InstrumentationModelCallAbandonedEvent {
        idempotency_key: "model:native-step-attempt:3".into(),
        scope: scope(),
    });
    let wire = serde_json::to_value(&event).unwrap();
    assert_eq!(wire["type"], "model.call.abandoned");
    assert_eq!(wire.as_object().unwrap().len(), 3);
    assert!(wire.get("usage").is_none());
    assert!(wire.get("error").is_none());
    assert_eq!(
        serde_json::from_value::<InstrumentationEvent>(wire).unwrap(),
        event
    );
    assert_eq!(event.kind(), InstrumentationEventKind::ModelCallAbandoned);
    assert_eq!(event.kind().as_str(), "model.call.abandoned");
    assert_eq!(event.idempotency_key(), "model:native-step-attempt:3");
    assert!(event.is_terminal());
    assert!(InstrumentationEventKind::ALL.contains(&event.kind()));
    assert_eq!(without_instrumentation_content(event.clone()), event);
}

#[test]
fn existing_failed_model_shape_and_truthful_step_failure_remain_unchanged() {
    let event = InstrumentationEvent::ModelCallFailed(InstrumentationModelCallFailedEvent {
        error: Some(json!({"message":"failure"})),
        idempotency_key: "model:native-step-attempt:3".into(),
        scope: scope(),
    });
    let wire = serde_json::to_value(&event).unwrap();
    assert_eq!(wire["type"], "model.call.failed");
    assert_eq!(wire["error"], json!({"message":"failure"}));
    assert!(wire.get("outcome").is_none());
    assert_eq!(
        serde_json::from_value::<InstrumentationEvent>(wire).unwrap(),
        event
    );
    assert!(
        InstrumentationEvent::StepAttemptFailed(InstrumentationStepAttemptFailedEvent {
            error: None,
            idempotency_key: "step:native-step-attempt".into(),
            scope: scope(),
        })
        .is_terminal()
    );
}
