use super::*;

#[tokio::test]
async fn clear_withdraws_original_approval_and_question_and_cold_answers_cannot_execute() {
    let mut f = Fixture::new("clear-original-requester", true);
    f.calls(&["gateA", "ask_question"]);
    let result = f
        .step_as(
            Some(user_input("private old request")),
            Some(actor("allowed")),
        )
        .await;
    assert!(result.next.is_park());
    let batches = get_pending_input_batches(f.session.state.as_ref());
    assert_eq!(batches.len(), 1);
    let origin = batches[0].event.clone().expect("real emitted origin");
    let response = f.response("gateA", "approve");
    let request_ids: Vec<_> = f.pending().iter().map(|r| r.request_id.clone()).collect();
    let old_calls = f.model.calls();
    f.collector.clear();
    let mut config = request_input_config(RunMode::Conversation, vec![], &f.model, &f.collector);
    config.clear_only = true;
    let cleared = ToolLoopHarness::new(config)
        .run_step(f.session.clone(), None)
        .await
        .unwrap();
    assert!(cleared.next.is_park());
    assert_eq!(
        f.model.calls(),
        old_calls,
        "maintenance has no provider call"
    );
    assert!(cleared.session.history.is_empty());
    assert!(get_pending_input_batches(cleared.session.state.as_ref()).is_empty());
    let events = f.collector.events.lock().clone();
    let resolutions: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::InputResolved(data) => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(resolutions.len(), 1);
    assert_eq!(resolutions[0].turn_id, origin.turn_id);
    assert_eq!(resolutions[0].sequence, origin.sequence);
    assert_eq!(resolutions[0].step_index, origin.step_index);
    assert_eq!(
        resolutions[0]
            .resolutions
            .iter()
            .map(|r| r.request_id.clone())
            .collect::<Vec<_>>(),
        request_ids
    );
    assert!(resolutions[0].resolutions.iter().all(|r| r.outcome
        == adam_protocol::InputResolutionOutcome::Ignored
        && r.response.is_none()));
    assert!(f.collector.types().contains(&"context.cleared"));
    f.session = serde_json::from_slice(&serde_json::to_vec(&cleared.session).unwrap()).unwrap();
    f.answer("fresh reply");
    let response = StepInput {
        message: Some(UserContent::text("fresh request")),
        ..response
    };
    f.drive_as(Some(response), Some(actor("different"))).await;
    assert!(
        f.executions.lock().is_empty(),
        "old consent cannot resume a cleared call"
    );
    assert!(f.authorizations.lock().is_empty());
    let prompt = serde_json::to_string(&f.model.requests.lock().last().unwrap().messages).unwrap();
    assert!(prompt.contains("fresh request"));
    assert!(!prompt.contains("private old request"));
}

#[tokio::test]
async fn clear_refuses_legacy_missing_origin_without_a_false_public_fact_or_history_erasure() {
    let mut f = Fixture::new("clear-unknown-origin", false);
    f.calls(&["gateA"]);
    f.step(Some(user_input("retain request"))).await;
    let mut state = f.session.state.clone().unwrap();
    state[crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY][0]
        .as_object_mut()
        .unwrap()
        .remove("event");
    let session = f.session.with_state(Some(state));
    let history = session.history.clone();
    f.collector.clear();
    let mut config = request_input_config(RunMode::Conversation, vec![], &f.model, &f.collector);
    config.clear_only = true;
    assert!(
        ToolLoopHarness::new(config)
            .run_step(session.clone(), None)
            .await
            .is_err()
    );
    assert_eq!(session.history, history);
    assert!(!f.collector.types().contains(&"context.cleared"));
    assert!(!f.collector.types().contains(&"input.resolved"));
    assert!(f.executions.lock().is_empty());
}
