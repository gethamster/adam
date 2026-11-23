//! Failed turns settle independently of the native session lifetime.
use super::*;
use adam_channel::session::{SessionHandleMetadata, SessionSendOptions, create_session};

async fn failed_turn_then_healthy_turn(missing_output: bool) {
    let h = harness().await;
    let token = if missing_output {
        "http:native-missing-output"
    } else {
        "http:native-model-failure"
    };
    let message = if missing_output {
        "__native_missing_output__"
    } else {
        "__native_model_failure__"
    };
    let mut input = run_input(message, token);
    if missing_output {
        input.input.output_schema = Some(
            json!({"type":"object","properties":{"count":{"type":"number"}},"required":["count"]})
                .as_object()
                .unwrap()
                .clone(),
        );
    }
    let handle = h.runtime.create_session(input).await.unwrap();
    let id = &handle.session_id;
    drive(&h.engine, id).await;
    let first = recorded_events(&h.runtime, id).await;
    let code = if missing_output {
        "OUTPUT_SCHEMA_NOT_FULFILLED"
    } else {
        "MODEL_CALL_FAILED"
    };
    assert!(
        first
            .iter()
            .any(|event| event["type"] == "turn.failed" && event["data"]["code"] == code),
        "{first:?}"
    );
    assert!(
        first.iter().any(|event| event["type"] == "session.waiting"),
        "{first:?}"
    );
    assert!(
        !first.iter().any(|event| matches!(
            event["type"].as_str(),
            Some("session.failed" | "session.completed")
        )),
        "{first:?}"
    );
    assert!(
        !h.engine
            .store()
            .get_run_metadata(id)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
    assert_eq!(
        owner_of(&h.engine, token).await.as_deref(),
        Some(id.as_str())
    );
    let session = create_session(id, h.runtime.clone(), SessionHandleMetadata::default());
    let delivery = session
        .send_delivery("healthy after failed turn", SessionSendOptions::default())
        .await
        .unwrap();
    assert_eq!(delivery.receipt().session_id, *id);
    drive(&h.engine, id).await;
    let after = recorded_events(&h.runtime, id).await;
    assert!(said(&after, "healthy after failed turn"), "{after:?}");
    assert!(
        after.iter().any(|event| event["type"] == "turn.completed"),
        "{after:?}"
    );
    assert!(
        !h.engine
            .store()
            .get_run_metadata(id)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
    assert_eq!(
        owner_of(&h.engine, token).await.as_deref(),
        Some(id.as_str())
    );
}

#[tokio::test]
async fn a_model_call_failure_settles_only_its_turn_and_preserves_the_session_owner() {
    Box::pin(failed_turn_then_healthy_turn(false)).await;
}

#[tokio::test]
async fn missing_structured_output_fails_only_its_turn_and_the_next_turn_is_schema_free() {
    Box::pin(failed_turn_then_healthy_turn(true)).await;
}
