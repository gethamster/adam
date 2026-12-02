//! Eve #3762 exercises existing approval controls through the native client and translator.

use adam_client::Client;
use adam_client::transport::{Method, ScriptedResponse, ScriptedTransport};
use adam_client::types::ClientOptions;
use adam_protocol::message::{StreamEvent, stamp_test_events};
use adam_tui::client_turns::{ClientTurnSource, EveStreamTranslator, SharedTurnState};
use adam_tui::runner::{AgentTUIInputResponse, AgentTUIStreamEvent, TurnSource};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::sync::Arc;

fn request(kind: &str, id: &str, call: &str) -> Value {
    json!({"type":"input.requested","data":{
        "requests":[{"action":{"callId":call,"kind":"tool-call","toolName":if kind=="question" {"ask_question"} else {"bash"},"input":{}},
            "kind":kind,"prompt":"Approve this action?","requestId":id,
            "options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}]}],
        "sequence":0,"stepIndex":0,"turnId":"turn-3762"
    }})
}

fn waiting() -> Value {
    json!({"type":"session.waiting","data":{"continuationToken":"session-3762","wait":"next-user-message"}})
}

fn candidate(outcome: &str) -> Value {
    json!({"type":"approval.candidate","data":{"candidateId":"candidate-3762","requestId":"approval-3762",
        "responderPrincipalId":"alice","outcome":outcome,"reason":"Wrong responder.",
        "sequence":0,"stepIndex":0,"turnId":"turn-3762"}})
}

fn wire(values: Vec<Value>, prefix: &str) -> Vec<StreamEvent> {
    let bodies = values
        .into_iter()
        .map(|value| serde_json::from_value(value).expect("valid lifecycle event"))
        .collect();
    stamp_test_events(bodies)
        .into_iter()
        .map(|mut event| {
            let meta = event.meta.as_mut().expect("test event metadata");
            meta.id = Some(format!(
                "{prefix}-{}",
                meta.id.as_deref().unwrap_or_default()
            ));
            meta.delivery_ids = Some(vec!["delivery-3762".into()]);
            event
        })
        .collect()
}

#[tokio::test]
async fn refused_response_reoffers_the_same_approval_before_sending_cancel() {
    for outcome in ["rejected", "failed", "timed-out"] {
        let posts = Arc::new(Mutex::new(Vec::<Value>::new()));
        let recorded = posts.clone();
        let selected_outcome = outcome.to_string();
        // Each live stream read serves the next lifecycle phase (the client ends the first at the
        // held request inside the owning turn); a history read from the start with the tail index
        // returns everything served so far.
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let served = Arc::new(Mutex::new(Vec::<StreamEvent>::new()));
        let transport = ScriptedTransport::with_handler(move |transport_request| {
            if transport_request.method == Method::Post {
                recorded.lock().push(
                    serde_json::from_slice(transport_request.body.as_ref().expect("response body"))
                        .unwrap(),
                );
                return ScriptedResponse::json(
                    202,
                    json!({"sessionId":"session-3762","deliveryId":"delivery-3762"}),
                );
            }
            let start = transport_request
                .url
                .split("startIndex=")
                .nth(1)
                .and_then(|rest| rest.split('&').next())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or_default();
            let history_read = start == 0 && transport_request.url.contains("includeTailIndex=1");
            let lines = |events: &[StreamEvent]| -> Vec<String> {
                events
                    .iter()
                    .map(|event| serde_json::to_string(event).unwrap())
                    .collect()
            };
            if history_read && reads.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                let history = lines(&served.lock());
                return ScriptedResponse::ndjson(
                    200,
                    vec![
                        ("x-eve-stream-version".into(), "25".into()),
                        (
                            "x-eve-stream-tail-index".into(),
                            (history.len() as i64 - 1).to_string(),
                        ),
                    ],
                    history.iter().map(String::as_str).collect(),
                );
            }
            let values = match reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => vec![
                    json!({"type":"turn.started","data":{"sequence":0,"turnId":"turn-3762"}}),
                    request("tool-approval", "approval-3762", "call-3762"),
                ],
                1 => vec![
                    candidate("pending"),
                    candidate(&selected_outcome),
                    waiting(),
                ],
                2 => vec![
                    json!({"type":"input.resolved","data":{"resolutions":[{"kind":"tool-approval","outcome":"denied","requestId":"approval-3762","response":{"requestId":"approval-3762","optionId":"cancel"}}],"sequence":0,"stepIndex":0,"turnId":"turn-3762"}}),
                    json!({"type":"approval.settled","data":{"outcome":"cancelled","requestId":"approval-3762","responderPrincipalId":"alice","sequence":0,"stepIndex":0,"turnId":"turn-3762"}}),
                    waiting(),
                ],
                _ => return ScriptedResponse::text(500, "unexpected lifecycle stream offset"),
            };
            let events = wire(values, &format!("offset-{start}"));
            served.lock().extend(events.iter().cloned());
            let lines = lines(&events);
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                lines.iter().map(String::as_str).collect(),
            )
        });
        let client = Client::with_transport(
            ClientOptions::new("https://agent.example"),
            Arc::new(transport),
            Arc::new(adam_client::clock::TokioSleeper),
        );
        let source = ClientTurnSource::new(client, Arc::new(adam_tui::env::ManualSleeper), true);
        source.resume("session-3762").unwrap();
        let first = source.send("Prepare an action").await.unwrap();
        assert!(first.iter().any(|event|matches!(event,AgentTUIStreamEvent::ToolApprovalRequest {approval_id,..} if approval_id=="approval-3762")));
        assert_eq!(source.pending_input().approvals.len(), 1);
        let refused = source
            .respond(vec![AgentTUIInputResponse {
                request_id: "approval-3762".into(),
                option_id: Some("approve".into()),
                text: None,
            }])
            .await
            .unwrap();
        let pending = source.pending_input();
        assert_eq!(
            pending.approvals.len(),
            1,
            "a refused response must retain the existing control"
        );
        assert_eq!(pending.approvals[0].approval_id, "approval-3762");
        assert!(refused.iter().any(|event|matches!(event,AgentTUIStreamEvent::ToolApprovalRequest {approval_id,..} if approval_id=="approval-3762")),"the same request is offered after refusal");
        source
            .respond(vec![AgentTUIInputResponse {
                request_id: pending.approvals[0].approval_id.clone(),
                option_id: Some("cancel".into()),
                text: None,
            }])
            .await
            .unwrap();
        assert!(source.pending_input().is_empty());
        let posts = posts.lock();
        assert_eq!(posts.len(), 3);
        assert_eq!(
            posts[1]["inputResponses"],
            json!([{"requestId":"approval-3762","optionId":"approve"}])
        );
        assert_eq!(
            posts[2]["inputResponses"],
            json!([{"requestId":"approval-3762","optionId":"cancel"}])
        );
    }
}

#[test]
fn authoritative_settlement_retires_only_matching_tui_approval_and_question_controls() {
    for terminal in ["approval.settled", "input.resolved"] {
        let state: SharedTurnState = Arc::default();
        let mut translator = EveStreamTranslator::new(state.clone(), true);
        for event in wire(
            vec![
                request("tool-approval", "approval-3762", "call-3762"),
                request("tool-approval", "other-approval", "other-call"),
                request("question", "question-3762", "question-call"),
            ],
            "pending",
        ) {
            translator.push(&event);
        }
        assert_eq!(state.lock().pending.approvals.len(), 2);
        let settled = if terminal == "approval.settled" {
            json!({"type":terminal,"data":{"outcome":"cancelled","requestId":"approval-3762","responderPrincipalId":"alice","sequence":0,"stepIndex":0,"turnId":"turn-3762"}})
        } else {
            json!({"type":terminal,"data":{"resolutions":[{"kind":"tool-approval","outcome":"denied","requestId":"approval-3762"},{"kind":"question","outcome":"answered","requestId":"question-3762","response":{"requestId":"question-3762","optionId":"approve"}}],"sequence":0,"stepIndex":0,"turnId":"turn-3762"}})
        };
        for event in wire(vec![settled], "settled") {
            translator.push(&event);
        }
        let pending = state.lock().pending.clone();
        assert_eq!(
            pending.approvals.len(),
            1,
            "{terminal} retires the named approval"
        );
        assert_eq!(pending.approvals[0].approval_id, "other-approval");
        assert_eq!(
            pending.questions.len(),
            usize::from(terminal == "approval.settled"),
            "only resolved questions retire"
        );
    }
}
