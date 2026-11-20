use super::*;
use crate::input_requests::has_runnable_deferred_step_input;
use crate::pending_input_batches::{
    DEFERRED_STEP_INPUT_KEY, PENDING_INPUT_BATCHES_KEY, queue_deferred_step_input,
};

#[tokio::test]
async fn deferred_partial_answers_wait_but_complete_or_answered_question_batches_are_runnable() {
    let mut f = Fixture::new("runnable-partials", false);
    f.gate(&["gateA", "gateB"]).await;
    let mut partial = f.response("gateA", "approve");
    let queued = queue_deferred_step_input(&f.session, &partial);
    assert!(!has_runnable_deferred_step_input(&queued).unwrap());
    let completed_plain = queue_deferred_step_input(&queued, &f.response("gateB", "approve"));
    assert!(has_runnable_deferred_step_input(&completed_plain).unwrap());
    let response = partial.input_responses.take().unwrap().remove(0);
    let attributed = StepInput {
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(actor("allowed")),
            response,
        }]),
        ..Default::default()
    };
    let queued = queue_deferred_step_input(&f.session, &attributed);
    assert!(!has_runnable_deferred_step_input(&queued).unwrap());
    let combined = StepInput {
        input_responses: f.response("gateB", "approve").input_responses,
        ..attributed
    };
    let queued = queue_deferred_step_input(&f.session, &combined);
    assert!(has_runnable_deferred_step_input(&queued).unwrap());
    f.calls(&["ask_question"]);
    f.drive(Some(user_input("Ask a color"))).await;
    let queued = queue_deferred_step_input(&f.session, &f.response("ask_question", "red"));
    assert!(has_runnable_deferred_step_input(&queued).unwrap());
}

#[test]
fn deferred_nonanswer_work_is_runnable_and_empty_carriers_do_not_spin() {
    let session = test_session();
    assert!(!has_runnable_deferred_step_input(&session).unwrap());
    for input in [
        json!({}),
        json!({"inputResponses":[]}),
        json!({"context":[]}),
        json!({"runtimeActionResults":[]}),
    ] {
        let session = session.with_state_entry(DEFERRED_STEP_INPUT_KEY, input);
        assert!(!has_runnable_deferred_step_input(&session).unwrap());
    }
    for input in [
        json!({"message":""}),
        json!({"context":["context"]}),
        json!({"__eveClientContext":[]}),
        json!({"outputSchema":{}}),
        json!({"runtimeActionResults":[{"kind":"tool-result","callId":"runtime","toolName":"workflow","output":"ready"}]}),
    ] {
        let session = session.with_state_entry(DEFERRED_STEP_INPUT_KEY, input);
        assert!(has_runnable_deferred_step_input(&session).unwrap());
    }
}

#[tokio::test]
async fn scheduling_rejects_duplicate_or_unknown_persisted_request_kinds() {
    let mut f = Fixture::new("runnable-invalid-state", false);
    f.gate(&["gateA"]).await;
    let queued = queue_deferred_step_input(&f.session, &f.response("gateA", "approve"));
    let batches = serde_json::to_value(get_pending_input_batches(queued.state.as_ref())).unwrap();
    let duplicate =
        queued.with_state_entry(PENDING_INPUT_BATCHES_KEY, json!([batches[0], batches[0]]));
    assert!(has_runnable_deferred_step_input(&duplicate).is_err());
    let mut unknown = batches;
    unknown[0]["requests"][0]["kind"] = json!("unknown-request");
    assert!(
        has_runnable_deferred_step_input(
            &queued.with_state_entry(PENDING_INPUT_BATCHES_KEY, unknown)
        )
        .is_err()
    );
}

#[tokio::test]
async fn output_budget_grants_run_once_then_repark_with_and_without_an_older_approval() {
    for pending in [false, true] {
        let mut f = Fixture::new(&format!("budget-grant-{pending}"), false);
        if pending {
            f.gate(&["gateA"]).await;
        } else {
            f.answer("Initial text");
            f.drive(Some(user_input("Hello"))).await;
        }
        let mut config = f.harness.config().clone();
        config.session_usage_limit =
            Some(adam_definitions::agent::SessionUsageLimit::new(|usage| {
                Ok(usage.window.output_tokens >= 1)
            }));
        f.harness = ToolLoopHarness::new(config);
        f.drive(Some(user_input("Read the status"))).await;
        let limit = f.response("session_limit_continuation", "continue");
        if pending {
            let approval_only =
                queue_deferred_step_input(&f.session, &f.response("gateA", "approve"));
            assert!(!has_runnable_deferred_step_input(&approval_only).unwrap());
        }
        let old_id = limit.input_responses.as_ref().unwrap()[0]
            .request_id
            .clone();
        assert!(old_id.ends_with(":usage:0"));
        let queued = queue_deferred_step_input(&f.session, &limit);
        assert!(has_runnable_deferred_step_input(&queued).unwrap());
        f.calls(&["read"]);
        let result = f.drive(Some(limit)).await;
        assert!(result.next.is_park());
        assert_eq!(*f.executions.lock(), vec!["read"]);
        assert_eq!(f.model.calls(), 2);
        let requests = f.pending();
        assert_eq!(requests.len(), if pending { 2 } else { 1 });
        assert!(requests.iter().any(|r| r.request_id.ends_with(":usage:1")));
    }
}

#[tokio::test]
async fn only_answered_question_batches_make_question_only_deferred_responses_runnable() {
    let mut f = Fixture::new("runnable-question", false);
    f.calls(&["ask_question"]);
    f.drive(Some(user_input("Ask a color"))).await;
    let answered = queue_deferred_step_input(&f.session, &f.response("ask_question", "red"));
    assert!(has_runnable_deferred_step_input(&answered).unwrap());
    let unknown = StepInput {
        input_responses: Some(vec![InputResponse {
            request_id: "unknown".into(),
            option_id: Some("red".into()),
            text: None,
        }]),
        ..Default::default()
    };
    let queued = queue_deferred_step_input(&f.session, &unknown);
    assert!(!has_runnable_deferred_step_input(&queued).unwrap());
}

#[tokio::test]
async fn declining_the_session_limit_never_runs_old_approval_or_another_model_call() {
    let mut f = Fixture::new("budget-decline-with-old-approval", false);
    f.gate(&["gateA"]).await;
    let mut config = f.harness.config().clone();
    config.session_usage_limit = Some(adam_definitions::agent::SessionUsageLimit::new(|usage| {
        Ok(usage.window.output_tokens >= 1)
    }));
    f.harness = ToolLoopHarness::new(config);
    f.drive(Some(user_input("Read the status"))).await;
    // The native harness reports this deliberate stop through its typed cancellation error.
    let error = f
        .harness
        .run_step(
            f.session.clone(),
            Some(f.response("session_limit_continuation", "stop")),
        )
        .await
        .unwrap_err();
    assert!(crate::turn_cancellation::is_session_limit_decline(&error));
    assert_eq!(f.model.calls(), 1);
    assert!(f.executions.lock().is_empty());
}
