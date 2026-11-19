//! Actual task-owner delivery results, separate from the parent association codec controls.

use super::*;
use adam_protocol::{AcceptedDeliveryReceipt, InputResponse, TaskAuthorizationEventDelivery};
use adam_session::tasks::child::{DeliverTaskInputOutcome, RemoteTaskInputDelivery};
use adam_workflow::EventData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn approval_request() -> Value {
    json!({
        "kind": "request", "from": from(OWNER_RUN), "replyTo": "child-token",
        "requestOwner": { "callId": "tool-call-1", "childSessionId": "child-session", "turnId": "child-turn" },
        "requestCoordinates": { "turnId": "child-turn", "stepIndex": 1, "sequence": 0 },
        "request": {
            "kind": "tool-approval", "requestId": "approval-1", "prompt": "Approve?",
            "action": { "kind": "tool-call", "callId": "deploy", "toolName": "deploy", "input": {} },
        },
    })
}

fn answer(forwarding_id: &str, remote: bool) -> Value {
    let mut answer = json!({
        "kind": "input-response", "childContinuationToken": "child-token", "taskId": "task-1",
        "forwardingId": forwarding_id,
        "auth": { "attributes": {"proof":"original"}, "authenticator": "test", "principalId": "person", "principalType": "user" },
        "inputResponses": [{ "requestId": "approval-1", "optionId": "approve" }],
    });
    if remote {
        answer["childResponseUrl"] = json!("https://child.example/eve/v1/task-input/retained");
    }
    answer
}

fn authorization_event(settled: bool, deciding_receipt: Option<&str>) -> Value {
    let mut request = authorization_request_from("child", settled, "child-session");
    let data = if settled {
        json!({
            "outcome": "approved", "requestId": "approval-1", "responderPrincipalId": "person",
            "decidingReceiptId": deciding_receipt, "sequence": 0, "stepIndex": 2, "turnId": "child-turn",
        })
    } else {
        json!({
            "candidateId": "candidate-1", "outcome": "rejected", "requestId": "approval-1",
            "responderPrincipalId": "person", "reason": "Another approver is needed",
            "sequence": 0, "stepIndex": 1, "turnId": "child-turn",
        })
    };
    request["request"]["event"]["event"] = json!({
        "type": if settled { "approval.settled" } else { "approval.candidate" }, "data": data,
    });
    request
}

fn notifications(h: &Harness) -> Vec<TaskAuthorizationEventDelivery> {
    h.notification_payloads()
        .into_iter()
        .flat_map(|notification| {
            notification["payload"]["task"]["authorizationEvents"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .map(|event| serde_json::from_value(event).expect("native task event"))
        .collect()
}

async fn child_receipts(h: &Harness) -> Vec<AcceptedDeliveryReceipt> {
    h.world
        .engine
        .store()
        .list_events("sink", 0, 1_000)
        .await
        .expect("read actual committed child events")
        .into_iter()
        .filter_map(|event| match event.data {
            EventData::HookReceived { token, .. }
                if token.as_deref() == Some(&session_inbox_hook_token("child-token")) =>
            {
                AcceptedDeliveryReceipt::new("child-session".into(), event.event_id)
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn answer_receipts_task_reports_the_actual_child_ack_not_its_controller_ack() {
    const ID: &str = "workflow//owner//native-answer-receipts";
    let h = Harness::start(ID, gated_body(ID), "tool").await;
    h.command(ready()).await;
    h.owner_message(approval_request()).await;
    let controller = h
        .world
        .engine
        .resume_hook(TASK_TOKEN, answer("source-a", false))
        .await
        .expect("task controller accepts the parent's answer");
    assert!(child_receipts(&h).await.is_empty());
    assert!(notifications(&h).is_empty());
    h.settle().await;
    let receipts = child_receipts(&h).await;
    assert_eq!(receipts.len(), 1);
    assert_ne!(receipts[0].receipt_id, controller.event.event_id);
    h.owner_message(authorization_event(false, None)).await;
    let candidates = notifications(&h);
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].answer_receipts.len(), 1);
    assert_eq!(candidates[0].answer_receipts[0].forwarding_id, "source-a");
    assert_eq!(candidates[0].answer_receipts[0].receipt, receipts[0]);
    // Reopening the owner from its journal must reuse the delivery step's accepted result.
    h.settle().await;
    h.settle().await;
    assert_eq!(child_receipts(&h).await, receipts);

    // Equal human labels and credentials still have distinct native forwarding operations.
    h.resume(TASK_TOKEN, answer("source-b", false)).await;
    let receipts = child_receipts(&h).await;
    assert_eq!(receipts.len(), 2);
    assert_ne!(receipts[0], receipts[1]);
    let child_messages = h
        .world
        .store
        .resumes_of(&session_inbox_hook_token("child-token"));
    assert_ne!(
        child_messages[0].payload.as_ref().unwrap()["taskDeliveryId"],
        child_messages[1].payload.as_ref().unwrap()["taskDeliveryId"]
    );
    assert!(child_messages.iter().all(|message| {
        message.payload.as_ref().unwrap()["auth"]["principalId"] == "person"
            && message.payload.as_ref().unwrap()["auth"]["attributes"]["proof"] == "original"
    }));
    h.owner_message(authorization_event(true, Some(&receipts[1].receipt_id)))
        .await;
    let settled = notifications(&h).pop().expect("settlement forwarded");
    assert_eq!(settled.answer_receipts.len(), 2);
    assert_eq!(settled.answer_receipts[1].forwarding_id, "source-b");
    assert_eq!(settled.answer_receipts[1].receipt, receipts[1]);
    h.resume(TASK_TOKEN, answer("late", false)).await;
    assert_eq!(
        child_receipts(&h).await,
        receipts,
        "settlement retired the batch"
    );
    h.release(ID).await;
    assert!(h.owner_terminal().await);
}

/// Only this test uses the installed remote transport in this integration-test process.
/// It performs a real child inbox append, then withholds the transport acknowledgement.
struct DelayedChildAck {
    engine: Arc<adam_workflow::Engine>,
    received: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    calls: AtomicUsize,
    receipt: Mutex<Option<AcceptedDeliveryReceipt>>,
}

impl RemoteTaskInputDelivery for DelayedChildAck {
    fn post_input_responses<'a>(
        &'a self,
        _url: &'a str,
        _input_responses: &'a [InputResponse],
    ) -> adam_definitions::BoxFuture<'a, Result<DeliverTaskInputOutcome, String>> {
        Box::pin(async { Err("the owning responder path is required".into()) })
    }

    fn post_input_responses_with_responder<'a>(
        &'a self,
        parent_session_id: &'a str,
        url: &'a str,
        responses: &'a [InputResponse],
        responder: Option<&'a adam_protocol::ResponderIdentity>,
        child_token: &'a str,
        _target: Option<&'a adam_protocol::RemoteWorkflowAnswerTarget>,
    ) -> adam_definitions::BoxFuture<'a, Result<DeliverTaskInputOutcome, String>> {
        Box::pin(async move {
            assert_eq!(parent_session_id, SESSION_ID);
            assert_eq!(url, "https://child.example/eve/v1/task-input/retained");
            assert_eq!(child_token, "child-token");
            assert_eq!(
                responder.expect("accepted native responder").principal_id,
                "person"
            );
            assert_eq!(responses.len(), 1);
            self.calls.fetch_add(1, Ordering::SeqCst);
            let accepted = adam_session::session_inbox::resume::resume_session_inbox(
                &self.engine,
                &adam_session::session_inbox::resume::SessionAddress::Token(child_token.into()),
                json!({ "kind":"send", "payload":{"inputResponses":responses} }),
            )
            .await
            .map_err(|error| error.to_string())?;
            let receipt = accepted.receipt.expect("actual child hook metadata");
            *self.receipt.lock().expect("not poisoned") = Some(receipt.clone());
            self.received.add_permits(1);
            self.release
                .acquire()
                .await
                .expect("release remains open")
                .forget();
            Ok(DeliverTaskInputOutcome::Delivered {
                receipt: Some(receipt),
            })
        })
    }
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "Bounded real-time test driver guards run outside the durable workflow body."
)]
async fn answer_receipts_task_waits_for_downstream_ack_when_settlement_arrives_first() {
    const ID: &str = "workflow//owner//delayed-answer-receipt";
    let h = Harness::start(ID, gated_body(ID), "tool").await;
    h.command(ready()).await;
    h.owner_message(approval_request()).await;
    let remote = Arc::new(DelayedChildAck {
        engine: h.world.engine.clone(),
        received: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
        calls: AtomicUsize::new(0),
        receipt: Mutex::new(None),
    });
    let previous = adam_session::tasks::child::notify::remote_task_input_delivery();
    adam_session::tasks::child::notify::install_remote_task_input_delivery(remote.clone());
    h.world
        .engine
        .resume_hook(TASK_TOKEN, answer("source-race", true))
        .await
        .unwrap();
    let engine = h.world.engine.clone();
    let pumping = tokio::spawn(async move { support::pump(&engine, OWNER_RUN).await });
    tokio::time::timeout(Duration::from_secs(5), remote.received.acquire())
        .await
        .expect("downstream committed before its acknowledgement")
        .expect("receipt semaphore remains open")
        .forget();
    let receipt = remote.receipt.lock().unwrap().clone().unwrap();
    h.world
        .engine
        .resume_hook(
            &owner_channel(),
            authorization_event(true, Some(&receipt.receipt_id)),
        )
        .await
        .expect("child settlement queues before ACK returns");
    assert!(
        notifications(&h).is_empty(),
        "controller acceptance does not credit a child delivery"
    );
    assert_eq!(remote.calls.load(Ordering::SeqCst), 1);
    remote.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), pumping)
        .await
        .expect("owner resumes after exact delivery ACK")
        .expect("owner task did not panic");
    h.settle().await;
    let notifications = notifications(&h);
    assert_eq!(notifications.len(), 1);
    assert_eq!(notifications[0].answer_receipts.len(), 1);
    assert_eq!(
        notifications[0].answer_receipts[0].forwarding_id,
        "source-race"
    );
    assert_eq!(notifications[0].answer_receipts[0].receipt, receipt);
    h.settle().await;
    assert_eq!(
        remote.calls.load(Ordering::SeqCst),
        1,
        "replay does not repeat accepted work"
    );
    assert_eq!(child_receipts(&h).await, vec![receipt]);
    h.release(ID).await;
    assert!(h.owner_terminal().await);
    if let Some(previous) = previous {
        adam_session::tasks::child::notify::install_remote_task_input_delivery(previous);
    }
}
