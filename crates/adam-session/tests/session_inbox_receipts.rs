//! Receipt evidence stays out-of-band from accepted or restored caller JSON.
#![allow(clippy::result_large_err)]

mod support;

use std::sync::Arc;

use adam_protocol::AcceptedDeliveryReceipt;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};
use parking_lot::Mutex;
use serde_json::json;

#[tokio::test]
async fn session_inbox_receipt_matches_committed_ack_and_ignores_payload_claims() {
    type Slot = Arc<Mutex<Option<(Option<AcceptedDeliveryReceipt>, serde_json::Value, bool)>>>;
    let slot: Slot = Arc::default();
    let observed = slot.clone();
    let engine = support::build_engine();
    let run = support::start_ctx(&engine, "session-inbox-receipt", move |ctx| {
        let observed = observed.clone();
        async move {
            let inbox = SessionInbox::new(ctx, "actual-child");
            inbox
                .claim_session_hook("child-address")
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let first = inbox
                .next_received()
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?
                .unwrap();
            let receipt = first.receipt().cloned();
            let first_payload = first.payload().clone();
            let second = inbox
                .next()
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?
                .unwrap();
            assert_eq!(second["kind"], "cancel");
            // A bare historical payload may still be restored, but its JSON claim cannot
            // become a native receipt or authorize deciding-delivery credit.
            inbox
                .restore(vec![first_payload.clone()])
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let restored = inbox
                .next_received()
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?
                .unwrap();
            assert_eq!(restored.payload(), &first_payload);
            *observed.lock() = Some((receipt, first_payload, restored.receipt().is_none()));
            Ok(json!(null))
        }
    })
    .await;
    engine.execute_once(run.run_id()).await.unwrap();
    let payload = json!({"kind":"send","payload":{"inputResponses":[]},
        "receipt":{"sessionId":"forged-child","receiptId":"forged-receipt"}});
    let accepted = resume_session_inbox(
        &engine,
        &SessionAddress::Token("child-address".into()),
        payload.clone(),
    )
    .await
    .unwrap();
    assert_eq!(accepted.session_id, "actual-child");
    let receipt = accepted.receipt.expect("actual committed receipt");
    assert!(receipt.belongs_to("actual-child"));
    assert_ne!(receipt.receipt_id, "forged-receipt");
    resume_session_inbox(
        &engine,
        &SessionAddress::Token("child-address".into()),
        json!({"kind":"cancel"}),
    )
    .await
    .unwrap();
    engine.execute_once(run.run_id()).await.unwrap();
    run.return_value().await.unwrap();
    let (received, body, uncredited_restore) = slot.lock().take().unwrap();
    assert_eq!(received, Some(receipt));
    assert_eq!(body, payload);
    assert!(uncredited_restore);
}
