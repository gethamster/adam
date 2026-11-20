use super::*;

#[tokio::test]
async fn partial_approval_and_unrelated_text_settle_without_an_extra_model_call() {
    let mut f = Fixture::new("partial-text", false);
    f.gate(&["gateA", "gateB"]).await;
    f.answer("Waiting for B");
    let input = StepInput {
        message: Some(UserContent::text("Explain while B waits")),
        ..f.response("gateA", "approve")
    };
    let result = f.drive(Some(input)).await;
    assert_answer(&result, "Waiting for B");
    assert_eq!(f.model.calls(), 2);
    assert!(f.executions.lock().is_empty());
    assert_eq!(f.pending().len(), 2);
    f.answer("Both approved");
    let result = f.drive(Some(f.response("gateB", "approve"))).await;
    assert_answer(&result, "Both approved");
    assert_eq!(*f.executions.lock(), vec!["gateA", "gateB"]);
    assert_eq!(f.model.calls(), 3);
    assert!(f.pending().is_empty());
}

#[tokio::test]
async fn partial_approval_and_unrelated_tool_finish_then_late_b_executes_once() {
    let mut f = Fixture::new("partial-tool", false);
    f.gate(&["gateA", "gateB"]).await;
    let a = f.response("gateA", "approve");
    let b = f.response("gateB", "approve");
    f.drive(Some(a)).await;
    assert!(f.executions.lock().is_empty());
    f.calls(&["read"]);
    f.answer("Draft ready");
    let result = f.drive(Some(user_input("Read while B waits"))).await;
    assert_answer(&result, "Draft ready");
    assert_eq!(f.model.calls(), 3);
    assert_eq!(*f.executions.lock(), vec!["read"]);
    f.answer("Both approved");
    let result = f.drive(Some(b.clone())).await;
    assert_answer(&result, "Both approved");
    assert_eq!(*f.executions.lock(), vec!["read", "gateA", "gateB"]);
    assert_eq!(f.model.calls(), 4);
    assert!(f.pending().is_empty());
    // A later duplicate cannot run either approved action again.
    f.answer("Stale response acknowledged");
    let stale = StepInput {
        message: Some(UserContent::text("Acknowledge this stale response")),
        ..b
    };
    let result = f.drive(Some(stale)).await;
    assert_answer(&result, "Stale response acknowledged");
    assert_eq!(f.model.calls(), 5);
    assert_eq!(*f.executions.lock(), vec!["read", "gateA", "gateB"]);
}

#[tokio::test]
async fn a_plain_text_followup_completes_without_consuming_an_old_approval() {
    let mut f = Fixture::new("old-approval-text-control", false);
    f.gate(&["gateA"]).await;
    f.answer("Explanation while approval waits");
    let result = f
        .drive(Some(user_input("Explain the proposed change")))
        .await;
    assert_answer(&result, "Explanation while approval waits");
    assert_eq!(f.model.calls(), 2);
    assert!(f.executions.lock().is_empty());
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
}

#[tokio::test]
async fn repeating_a_cancelled_sibling_answer_alone_becomes_new_input_while_a_stays_pending() {
    let mut f = Fixture::new("stale-sibling-answer", false);
    f.gate(&["gateA"]).await;
    f.calls(&["gateB"]);
    f.drive(Some(user_input("Prepare independent B"))).await;
    let b = f.response("gateB", "cancel");
    f.answer("B cancelled");
    f.drive(Some(b.clone())).await;
    f.calls(&["read"]);
    f.answer("Stale answer acknowledged");
    let result = f.drive(Some(b)).await;
    assert_answer(&result, "Stale answer acknowledged");
    assert_eq!(*f.executions.lock(), vec!["read"]);
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
    f.answer("Saved A approved");
    f.drive(Some(f.response("gateA", "approve"))).await;
    assert_eq!(*f.executions.lock(), vec!["read", "gateA"]);
    assert!(f.pending().is_empty());
}

#[tokio::test]
async fn partial_approval_does_not_continue_past_a_new_question() {
    let mut f = Fixture::new("partial-new-question", false);
    f.gate(&["gateA", "gateB"]).await;
    f.drive(Some(f.response("gateA", "approve"))).await;
    f.calls(&["ask_question"]);
    let result = f.step(Some(user_input("Ask which color"))).await;
    assert!(result.next.is_park());
    assert_eq!(f.model.calls(), 2);
    assert_eq!(f.pending().len(), 3);
    assert!(f.executions.lock().is_empty());
    f.answer("Both approved");
    f.drive(Some(f.response("gateB", "approve"))).await;
    assert_eq!(*f.executions.lock(), vec!["gateA", "gateB"]);
    assert_eq!(f.pending()[0].action.tool_name, "ask_question");
}

#[tokio::test]
async fn answers_a_queued_question_after_an_approval_while_its_sibling_waits() {
    let mut f = Fixture::new("approval-and-question", false);
    f.gate(&["gateA"]).await;
    f.calls(&["gateB"]);
    f.drive(Some(user_input("Prepare B"))).await;
    f.calls(&["ask_question"]);
    f.drive(Some(user_input("Ask which color"))).await;
    let started_before = events_of(&f.collector, "turn.started").len();
    let mut input = f.response("gateA", "approve");
    input
        .input_responses
        .as_mut()
        .unwrap()
        .extend(f.response("ask_question", "red").input_responses.unwrap());
    f.answer("A approved");
    f.answer("Color answered");
    let result = f.drive(Some(input)).await;
    assert_answer(&result, "Color answered");
    assert_eq!(*f.executions.lock(), vec!["gateA"]);
    assert_eq!(f.pending()[0].action.tool_name, "gateB");
    assert_eq!(f.model.calls(), 5);
    assert_eq!(events_of(&f.collector, "input.resolved").len(), 2);
    let starts = events_of(&f.collector, "turn.started");
    assert_eq!(
        starts.len() - started_before,
        0,
        "the fresh Question keeps its actual current turn"
    );
    let owner = &starts.last().unwrap()["data"]["turnId"];
    for answer in ["A approved", "Color answered"] {
        let replies: Vec<_> = events_of(&f.collector, "message.completed")
            .into_iter()
            .filter(|event| event["data"]["message"] == answer)
            .collect();
        assert_eq!(replies.len(), 1);
        assert_eq!(&replies[0]["data"]["turnId"], owner);
    }
    assert_eq!(
        &events_of(&f.collector, "turn.completed").last().unwrap()["data"]["turnId"],
        owner
    );
}
