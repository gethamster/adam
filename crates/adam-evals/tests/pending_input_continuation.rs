//! Public EvalSession + Client HTTP journey: pending requests survive partial answer turns.
//!
//! This uses a private scripted HTTP target speaking native v25 Session events. It verifies
//! real eval/client parsing, correlation and assertion scopes, not a Session backend producer.

#[path = "pending_input_continuation/transport.rs"]
mod transport;

use std::sync::Arc;
use std::time::Duration;

use adam_client::transport::{Method, ScriptedResponse};
use adam_client::types::SendTurnOptions;
use adam_evals::assertions::EvalAssertions;
use adam_evals::conformance::testing::{event, input_request, session_started, session_waiting};
use adam_evals::testing::{
    accepted_response, eval_context_over, stream_response, stream_response_for, with_delivery_id,
};
use adam_evals::types::{EvalOutcome, EvalTaskResult};
use adam_evals::{EvalContext, EvalTurn};
use adam_protocol::input::{InputRequest, InputResponse};
use adam_protocol::message::{
    AssistantStepFinishReason, EVE_STREAM_TAIL_INDEX_HEADER, InputRequestedData, InputResolution,
    InputResolutionOutcome, InputResolvedData, MessageCompletedData, StreamEvent, StreamEventBody,
    TurnCompletedData, TurnStartedData,
};
use transport::{Gate, Reply, Target, gated_response};

const SESSION: &str = "pending-session";
const ORIGINAL: &str = "original-input-turn";
const A: &str = "request-A";
const B: &str = "request-B";

fn started(turn: &str, sequence: u64) -> StreamEvent {
    event(StreamEventBody::TurnStarted(TurnStartedData {
        turn_id: turn.into(),
        sequence,
        trace: None,
    }))
}

fn completed(turn: &str, sequence: u64) -> StreamEvent {
    event(StreamEventBody::TurnCompleted(TurnCompletedData {
        turn_id: turn.into(),
        sequence,
    }))
}

fn resolved(request_id: &str, turn_id: &str) -> StreamEvent {
    event(StreamEventBody::InputResolved(InputResolvedData {
        turn_id: turn_id.into(),
        sequence: 1,
        step_index: 0,
        resolutions: vec![InputResolution {
            kind: adam_protocol::input::InputRequestKind::ToolApproval,
            outcome: InputResolutionOutcome::Approved,
            request_id: request_id.into(),
            response: Some(answer(request_id)),
        }],
    }))
}

fn answer(request: &str) -> InputResponse {
    InputResponse {
        request_id: request.into(),
        option_id: Some("approve".into()),
        text: None,
    }
}

fn request_ids(requests: &[InputRequest]) -> Vec<&str> {
    requests
        .iter()
        .map(|request| request.request_id.as_str())
        .collect()
}

fn historical(events: &[StreamEvent]) -> ScriptedResponse {
    stream_response(events).header(
        EVE_STREAM_TAIL_INDEX_HEADER,
        (events.len() as i64 - 1).to_string(),
    )
}

async fn assert_turn_assertions(context: &EvalContext, turn: &EvalTurn, pending: bool) {
    // The Rust public assertion API records scoped assertions; there is no EvalTurn.expect.
    turn.parked();
    turn.succeeded();
    let assertions = context
        .collector()
        .finalize(&EvalTaskResult::default())
        .await;
    let scores: Vec<_> = assertions[assertions.len() - 2..]
        .iter()
        .map(|assertion| assertion.score)
        .collect();
    assert_eq!(
        scores,
        if pending {
            vec![1.0, 0.0]
        } else {
            vec![0.0, 1.0]
        }
    );
    if pending {
        let failure = assertions.last().unwrap().message.as_deref().unwrap();
        assert!(failure.contains("parked"));
        assert!(!failure.contains("0 unanswered"));
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounded native host wait outside workflow bodies"
)]
async fn reached(gate: &Gate) {
    tokio::time::timeout(Duration::from_secs(5), gate.reached.notified())
        .await
        .unwrap();
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native host waits outside workflow bodies"
)]
async fn partial_answers_keep_cumulative_requests_until_their_native_resolution() {
    let initial = vec![
        session_started(),
        started(ORIGINAL, 0),
        event(StreamEventBody::InputRequested(InputRequestedData {
            requests: vec![
                input_request(A, "call-A", "tool-A"),
                input_request(B, "call-B", "tool-B"),
            ],
            sequence: 0,
            step_index: 0,
            turn_id: ORIGINAL.into(),
        })),
        session_waiting(),
    ];
    let initial = with_delivery_id(&initial, "delivery-initial");
    let first = Arc::new(Gate::default());
    let second = Arc::new(Gate::default());
    // Both attempted retargetings precede actual A resolution. The client must filter the
    // foreign delivery; eval's native pending owner must ignore the wrong original turn.
    let mut invalid = with_delivery_id(&[resolved(B, ORIGINAL)], "foreign-delivery");
    invalid.extend(with_delivery_id(
        &[resolved(B, "wrong-original-turn")],
        "delivery-A",
    ));
    let accepted_a = with_delivery_id(&[resolved(A, ORIGINAL)], "delivery-A");
    let epilogue_a = with_delivery_id(
        &[
            started("response-turn-A", 1),
            completed("response-turn-A", 1),
            session_waiting(),
        ],
        "delivery-A",
    );
    let mut history_after_a = initial.clone();
    history_after_a.extend(invalid.clone());
    history_after_a.extend(accepted_a.clone());
    history_after_a.extend(epilogue_a.clone());
    let final_b = vec![
        resolved(B, ORIGINAL),
        started("response-turn-B", 2),
        event(StreamEventBody::MessageCompleted(MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some("Both requests are resolved.".into()),
            sequence: 2,
            step_index: 0,
            turn_id: "response-turn-B".into(),
        })),
        completed("response-turn-B", 2),
        session_waiting(),
    ];
    let target = Target::new(vec![
        Reply::immediate(
            Method::Post,
            false,
            accepted_response(SESSION, "delivery-initial"),
        ),
        Reply::immediate(Method::Get, false, stream_response(&initial)),
        Reply::immediate(
            Method::Post,
            false,
            accepted_response(SESSION, "delivery-A"),
        ),
        Reply::immediate(Method::Get, true, historical(&initial)),
        gated_response(
            stream_response(&invalid),
            stream_response(&accepted_a),
            stream_response(&epilogue_a),
            first.clone(),
            second.clone(),
        ),
        Reply::immediate(
            Method::Post,
            false,
            accepted_response(SESSION, "delivery-B"),
        ),
        Reply::immediate(Method::Get, true, historical(&history_after_a)),
        Reply::immediate(
            Method::Get,
            false,
            stream_response_for(&final_b, "delivery-B"),
        ),
    ]);
    let context = eval_context_over(target.clone());
    let initial_turn = tokio::time::timeout(
        Duration::from_secs(5),
        context.send_text("Answer both requests."),
    )
    .await
    .unwrap()
    .unwrap();
    let session = initial_turn.session.clone();
    assert_eq!(request_ids(&session.pending_input_requests()), [A, B]);
    assert_eq!(request_ids(&initial_turn.input_requests), [A, B]);
    assert_turn_assertions(&context, &initial_turn, true).await;

    let live = session
        .start_respond(vec![answer(A)], SendTurnOptions::default())
        .await
        .unwrap();
    assert_eq!(
        request_ids(&session.pending_input_requests()),
        [A, B],
        "HTTP Accepted alone grants no resolution"
    );
    reached(&first).await;
    assert_eq!(
        request_ids(&session.pending_input_requests()),
        [A, B],
        "foreign delivery and wrong original turn retire neither request"
    );
    assert!(live.events().iter().all(|event| {
        event
            .meta
            .as_ref()
            .and_then(|meta| meta.delivery_ids.as_ref())
            .is_none_or(|ids| !ids.iter().any(|id| id == "foreign-delivery"))
    }));
    assert!(live.events().iter().any(|event| matches!(&event.body, StreamEventBody::InputResolved(data) if data.turn_id == "wrong-original-turn")));
    first.release.notify_one();
    reached(&second).await;
    assert!(
        live.events().iter().any(|event| matches!(
            &event.body,
            StreamEventBody::InputResolved(data) if data.turn_id == ORIGINAL
                && data.resolutions.iter().any(|resolution| resolution.request_id == A)
        )),
        "the real stream reached A's authoritative resolution before its epilogue"
    );
    // The public pending accessor is committed at EvalLiveTurn's completed boundary;
    // observing a live event does not introduce a new midstream projection contract.
    second.release.notify_one();
    let partial = tokio::time::timeout(Duration::from_secs(5), live.result())
        .await
        .unwrap()
        .unwrap();
    // Status reflects this turn's own events, which completed; B stays pending and is reported
    // through the turn's input requests and the parked assertion below.
    assert_eq!(partial.status, EvalOutcome::Completed);
    assert_eq!(request_ids(&partial.input_requests), [B]);
    assert_eq!(request_ids(&session.pending_input_requests()), [B]);
    assert!(
        partial
            .events
            .iter()
            .all(|event| !matches!(event.body, StreamEventBody::InputRequested(_))),
        "B was not reannounced"
    );
    assert_turn_assertions(&context, &partial, true).await;

    let final_turn = tokio::time::timeout(Duration::from_secs(5), session.respond_all("approve"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_turn.status, EvalOutcome::Completed);
    assert!(final_turn.input_requests.is_empty());
    assert!(session.pending_input_requests().is_empty());
    assert_turn_assertions(&context, &final_turn, false).await;
    let history = session.snapshot();
    assert_eq!(
        request_ids(&history.derived.input_requests),
        [A, B],
        "historical DerivedFacts keeps all seen requests"
    );
    assert!(!history.derived.parked);
    let posts: Vec<_> = target
        .requests()
        .into_iter()
        .filter(|request| request.method == Method::Post)
        .map(|request| serde_json::from_slice::<serde_json::Value>(&request.body.unwrap()).unwrap())
        .collect();
    assert_eq!(posts.len(), 3);
    assert_eq!(
        posts[1]["inputResponses"],
        serde_json::json!([{"requestId":A,"optionId":"approve"}])
    );
    assert_eq!(
        posts[2]["inputResponses"],
        serde_json::json!([{"requestId":B,"optionId":"approve"}]),
        "respond_all sends only still-pending B"
    );
    target.assert_finished();
}
