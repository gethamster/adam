use super::*;

#[tokio::test]
async fn answering_a_question_finishes_its_tool_work_while_an_old_approval_remains() {
    let mut f = Fixture::new("question-with-old-approval", false);
    f.gate(&["gateA"]).await;
    f.calls(&["ask_question"]);
    f.drive(Some(user_input("Ask a color"))).await;
    f.calls(&["read"]);
    f.answer("Question and read completed");
    let result = f.drive(Some(f.response("ask_question", "red"))).await;
    assert_answer(&result, "Question and read completed");
    assert_eq!(*f.executions.lock(), vec!["read"]);
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
    let prompt = serde_json::to_string(&f.model.requests.lock().last().unwrap().messages).unwrap();
    assert!(prompt.contains("red"));
    assert!(prompt.contains("read-RESULT"));
}

#[tokio::test]
async fn multiple_unanswered_questions_survive_an_unrelated_tool_turn_then_answer_independently() {
    let mut f = Fixture::new("multiple-old-questions", false);
    f.gate(&["gateA"]).await;
    // Construct an old serialized Question precondition at the genuinely completed gate T0.
    // Current runtime fresh Questions stay live; this unit seam does not mint native cuts.
    let completed = events_of(&f.collector, "turn.completed");
    let turn = completed.last().unwrap()["data"]["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    for (id, prompt, choices) in [
        (
            "old-color",
            "Choose color",
            [("red", "Red"), ("blue", "Blue")],
        ),
        (
            "old-size",
            "Choose size",
            [("small", "Small"), ("large", "Large")],
        ),
    ] {
        let input = json!({"prompt":prompt,"options":choices.map(|(id,label)|json!({"id":id,"label":label}))});
        let request: InputRequest = serde_json::from_value(json!({
            "requestId":id,"kind":"question","display":"select","prompt":prompt,
            "options":input["options"],"action":{"kind":"tool-call","callId":id,"toolName":"ask_question","input":input}
        })).unwrap();
        let transcript: Vec<ModelMessage> =
            serde_json::from_value(json!([{"role":"assistant","content":[
                {"type":"tool-call","toolCallId":id,"toolName":"ask_question","input":input}
            ]}]))
            .unwrap();
        f.session = crate::pending_input_batches::append_pending_input_batch(
            &f.session,
            Some(crate::pending_input_batches::PendingInputBatchEvent {
                sequence: 0,
                step_index: 0,
                turn_id: turn.clone(),
            }),
            None,
            vec![request],
            None,
            transcript,
        );
    }
    assert!(
        crate::prompt_selection::current_question_hold(&f.session)
            .unwrap()
            .is_none()
    );
    let color = f.response("ask_question", "red");
    let size = f.pending().last().unwrap().request_id.clone();
    f.answer("A cancelled");
    f.drive(Some(f.response("gateA", "cancel"))).await;
    let resolved_before = events_of(&f.collector, "input.resolved").len();
    f.calls(&["read"]);
    f.answer("Read completed while questions wait");
    let result = f
        .drive(Some(user_input("Read without answering questions")))
        .await;
    assert_answer(&result, "Read completed while questions wait");
    assert_eq!(f.pending().len(), 2);
    assert_eq!(
        events_of(&f.collector, "input.resolved").len(),
        resolved_before
    );
    assert_eq!(*f.executions.lock(), vec!["read"]);
    f.answer("Color answered");
    f.drive(Some(color)).await;
    assert_eq!(f.pending().len(), 1);
    assert_eq!(f.pending()[0].request_id, size);
    f.answer("Size answered");
    f.drive(Some(StepInput {
        input_responses: Some(vec![InputResponse {
            request_id: size,
            option_id: Some("small".into()),
            text: None,
        }]),
        ..Default::default()
    }))
    .await;
    assert!(f.pending().is_empty());
    assert_eq!(*f.executions.lock(), vec!["read"]);
}

#[tokio::test]
async fn a_sole_old_question_keeps_existing_dismiss_and_continue_behavior() {
    let mut f = Fixture::new("sole-question-dismissal", false);
    f.calls(&["ask_question"]);
    f.drive(Some(user_input("Ask a color"))).await;
    f.calls(&["read"]);
    f.answer("Unrelated read completed");
    let result = f.drive(Some(user_input("Read instead of answering"))).await;
    assert_answer(&result, "Unrelated read completed");
    assert!(f.pending().is_empty());
    assert_eq!(*f.executions.lock(), vec!["read"]);
    assert_eq!(events_of(&f.collector, "input.resolved").len(), 1);
}
