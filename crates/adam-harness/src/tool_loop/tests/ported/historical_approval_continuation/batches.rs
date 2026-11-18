use super::*;

fn responses(mut first: StepInput, second: StepInput) -> StepInput {
    first
        .input_responses
        .as_mut()
        .unwrap()
        .extend(second.input_responses.unwrap());
    first
}

#[tokio::test]
async fn independent_newer_approval_or_cancellation_finishes_while_older_remains_answerable() {
    for option in ["approve", "cancel"] {
        let mut f = Fixture::new(&format!("independent-{option}"), false);
        f.gate(&["gateA"]).await;
        f.calls(&["gateB"]);
        f.drive(Some(user_input("Prepare independent B"))).await;
        f.calls(&["read"]);
        f.answer("B resolved and read completed");
        let result = f.drive(Some(f.response("gateB", option))).await;
        assert_answer(&result, "B resolved and read completed");
        assert_eq!(
            *f.executions.lock(),
            if option == "approve" {
                vec!["gateB", "read"]
            } else {
                vec!["read"]
            }
        );
        assert_eq!(f.pending()[0].action.tool_name, "gateA");
        f.answer("Old A completed");
        f.drive(Some(f.response("gateA", "approve"))).await;
        assert_eq!(
            f.executions.lock().iter().filter(|n| *n == "gateA").count(),
            1
        );
        assert!(f.pending().is_empty());
    }
}

#[tokio::test]
async fn one_delivery_resolves_both_independent_batches_then_its_deferred_message_in_one_turn() {
    let mut f = Fixture::new("independent-both-and-message", false);
    f.gate(&["gateA"]).await;
    f.calls(&["gateB"]);
    f.drive(Some(user_input("Prepare B"))).await;
    let starts = events_of(&f.collector, "turn.started").len();
    f.answer("A approved");
    f.answer("B approved");
    f.calls(&["read"]);
    f.answer("Deferred message completed");
    let input = StepInput {
        message: Some(UserContent::text("Then read")),
        ..responses(
            f.response("gateA", "approve"),
            f.response("gateB", "approve"),
        )
    };
    let result = f.drive(Some(input)).await;
    assert_answer(&result, "Deferred message completed");
    assert_eq!(*f.executions.lock(), vec!["gateA", "gateB", "read"]);
    assert!(f.pending().is_empty());
    assert_eq!(events_of(&f.collector, "turn.started").len() - starts, 1);
}

#[tokio::test]
async fn an_independent_complete_batch_runs_without_spinning_a_partially_answered_batch() {
    let mut f = Fixture::new("complete-and-partial", false);
    f.gate(&["gateA", "gateB"]).await;
    let a = f.response("gateA", "approve");
    let b = f.response("gateB", "approve");
    f.calls(&["gateB"]);
    f.drive(Some(user_input("Prepare independent B"))).await;
    let original_batches = get_pending_input_batches(f.session.state.as_ref());
    assert_eq!(original_batches.len(), 2);
    let partial_batch = original_batches[0].clone();
    let independent_turn = original_batches[1]
        .event
        .as_ref()
        .expect("independent approval batch records its original turn")
        .turn_id
        .clone();
    assert_ne!(
        partial_batch.event.as_ref().unwrap().turn_id,
        independent_turn,
        "partial and independent batches must have distinct original turns"
    );
    let restored_turns = StdArc::new(PlMutex::new(Vec::new()));
    let recorded_turns = restored_turns.clone();
    let mut config = f.harness.config().clone();
    config.prepare_approval_turn = Some(Arc::new(move |_, event| {
        recorded_turns.lock().push(event.turn_id);
        Box::pin(async { Ok(()) })
    }));
    config.resolve_step_dynamic_tools = Some(Arc::new(|_| Box::pin(async { Ok(()) })));
    f.harness = ToolLoopHarness::new(config);
    let independent = f.pending().last().unwrap().request_id.clone();
    let independent = StepInput {
        input_responses: Some(vec![InputResponse {
            request_id: independent,
            option_id: Some("approve".into()),
            text: None,
        }]),
        ..Default::default()
    };
    f.answer("Independent B completed");
    let result = f.drive(Some(responses(a, independent))).await;
    assert_answer(&result, "Independent B completed");
    assert_eq!(
        *restored_turns.lock(),
        vec![independent_turn.clone(), independent_turn],
        "response preparation and isolated execution both restore only the complete batch's origin"
    );
    assert_eq!(
        get_pending_input_batches(f.session.state.as_ref()),
        vec![partial_batch],
        "the partially answered batch keeps its original requests, caller and withheld body"
    );
    assert_eq!(*f.executions.lock(), vec!["gateB"]);
    assert_eq!(f.model.calls(), 3);
    assert_eq!(f.pending().len(), 2);
    f.answer("Both old changes completed");
    f.drive(Some(b)).await;
    assert_eq!(*f.executions.lock(), vec!["gateB", "gateA", "gateB"]);
    assert_eq!(f.model.calls(), 4);
    assert!(f.pending().is_empty());
}

#[tokio::test]
async fn one_batch_accepts_both_approvals_together_without_an_extra_model_call() {
    let mut f = Fixture::new("batch-both", false);
    f.gate(&["gateA", "gateB"]).await;
    let input = responses(
        f.response("gateA", "approve"),
        f.response("gateB", "approve"),
    );
    f.answer("Both approved");
    let result = f.drive(Some(input)).await;
    assert_answer(&result, "Both approved");
    assert_eq!(f.model.calls(), 2);
    assert_eq!(*f.executions.lock(), vec!["gateA", "gateB"]);
    assert!(f.pending().is_empty());
}
