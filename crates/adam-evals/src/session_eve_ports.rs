//! 1:1 ports of eve's `evals/session.test.ts` ("eval judge input"). eve mocks `evaluate` and
//! reads the `state.input` it was called with; adam drives the real judge against a
//! deterministic evaluation model that records the state it was asked to grade.

use std::sync::{Arc, Mutex};

use adam_client::transport::ScriptedTransport;
use adam_client::types::{CreateSessionOptions, SendTurnOptions};
use adam_model::evaluate::EvaluationAnswer;
use adam_protocol::JsonValue;
use adam_protocol::input::InputResponse;
use adam_protocol::user_content::{UserContent, UserContentPart};
use indexmap::IndexMap;

use crate::EvalContext;
use crate::conformance::testing::*;
use crate::mock_evaluation_model::mock_evaluation_model;
use crate::session::EvalSession;
use crate::testing::{
    SCRIPTED_DELIVERY_ID, accepted_response, eval_context_over, stream_response_for,
};
use crate::types::{EvalTaskResult, JudgeOpts};

struct Setup {
    context: EvalContext,
    session: EvalSession,
    states: Arc<Mutex<Vec<JsonValue>>>,
}

async fn setup() -> Setup {
    let history = Mutex::new(Vec::new());
    let transport = Arc::new(ScriptedTransport::with_handler(move |request| {
        if request.url.contains("/stream") {
            if request.url.contains("includeTailIndex=1") {
                let history = history.lock().unwrap();
                return stream_response_for(&history, SCRIPTED_DELIVERY_ID).header(
                    adam_protocol::message::EVE_STREAM_TAIL_INDEX_HEADER,
                    (history.len() as i64 - 1).to_string(),
                );
            }
            let events = [
                turn_started(0),
                message_completed("Done."),
                turn_completed(0),
                session_waiting(),
            ];
            history.lock().unwrap().extend(events.iter().cloned());
            stream_response_for(&events, SCRIPTED_DELIVERY_ID)
        } else {
            accepted_response("session_1", SCRIPTED_DELIVERY_ID)
        }
    }));
    let context = eval_context_over(transport);
    let session = context
        .session(CreateSessionOptions::default())
        .await
        .expect("session");
    Setup {
        context,
        session,
        states: Arc::new(Mutex::new(Vec::new())),
    }
}

impl Setup {
    /// `context.judge(criteria)`, then the recorded `state.input` the judge graded.
    async fn judge_input(&self, criteria: &str) -> JsonValue {
        let states = Arc::clone(&self.states);
        self.context.judge.criteria_with(
            criteria,
            JudgeOpts {
                model: Some(mock_evaluation_model("test", move |request| {
                    states.lock().unwrap().push(request.state.clone());
                    IndexMap::from([(
                        "judgment".to_string(),
                        EvaluationAnswer::Boolean {
                            value: true,
                            reasoning: None,
                        },
                    )])
                })),
                ..JudgeOpts::default()
            },
        );
        self.context
            .collector()
            .finalize(&EvalTaskResult::default())
            .await;
        let state = self.states.lock().unwrap().last().cloned().expect("judged");
        state["input"].clone()
    }
}

#[tokio::test]
async fn preserves_the_latest_prompt_after_operation() {
    for operation in ["respond", "startRespond", "readTurn"] {
        let setup = setup().await;
        setup
            .session
            .send_text("Find Alice's order status.")
            .await
            .unwrap();
        setup
            .session
            .send_text("Find Bob's order status instead.")
            .await
            .unwrap();

        let responses = vec![InputResponse {
            option_id: Some("approve".into()),
            request_id: "approval_1".into(),
            text: None,
        }];
        match operation {
            "startRespond" => {
                setup
                    .session
                    .start_respond(responses, SendTurnOptions::default())
                    .await
                    .unwrap()
                    .result()
                    .await
                    .unwrap();
            }
            "respond" => {
                setup
                    .session
                    .respond(responses, SendTurnOptions::default())
                    .await
                    .unwrap();
            }
            _ => {
                setup.session.read_turn(None).await.unwrap();
            }
        }

        assert_eq!(
            setup.judge_input("answers the user's request").await,
            "Find Bob's order status instead.",
            "{operation}"
        );
    }
}

#[tokio::test]
async fn uses_the_text_supplied_with_a_file_attachment() {
    let setup = setup().await;
    let dir = std::env::temp_dir().join(format!("adam-evals-session-{}", std::process::id()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let path = dir.join("invoice.txt");
    tokio::fs::write(&path, b"invoice").await.unwrap();

    setup
        .session
        .send_file(
            "Summarize Alice's invoice.",
            path.to_str().unwrap(),
            Some("text/plain"),
        )
        .await
        .unwrap();
    let _ = tokio::fs::remove_dir_all(&dir).await;

    assert_eq!(
        setup.judge_input("summarizes the invoice").await,
        "Summarize Alice's invoice."
    );
}

#[tokio::test]
async fn combines_multipart_text_and_clears_the_previous_prompt_for_a_file_only_message() {
    let setup = setup().await;
    let file: UserContentPart = serde_json::from_value(serde_json::json!({
        "type": "file",
        "data": "data:text/plain;base64,SGk=",
        "mediaType": "text/plain",
    }))
    .unwrap();
    let text = |text: &str| -> UserContentPart {
        serde_json::from_value(serde_json::json!({ "type": "text", "text": text })).unwrap()
    };

    setup
        .session
        .send(
            UserContent::Parts(vec![
                text("Review Alice's invoice."),
                file.clone(),
                text("List the line items."),
            ]),
            SendTurnOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        setup.judge_input("lists the line items").await,
        "Review Alice's invoice.\nList the line items."
    );

    setup
        .session
        .send(UserContent::Parts(vec![file]), SendTurnOptions::default())
        .await
        .unwrap();
    assert_eq!(setup.judge_input("describes the attachment").await, "");
}
