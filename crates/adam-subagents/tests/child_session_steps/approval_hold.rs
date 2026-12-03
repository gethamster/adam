//! Real Session approval holds, authored work and attributed public responses.
use super::*;

#[tokio::test]
async fn session_approval_retains_its_turn_until_the_authored_workflow_settles() {
    if crate::run_isolated(
        module_path!(),
        "session_approval_retains_its_turn_until_the_authored_workflow_settles",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session) = setup_named(Some(true), true, "approve_person").await;
    let initial = events(&runtime, &session).await;
    let requests: Vec<_> = initial
        .iter()
        .filter(|e| e["type"] == "input.requested")
        .flat_map(|e| e["data"]["requests"].as_array().unwrap())
        .filter(|r| r["kind"] == "tool-approval")
        .collect();
    assert_eq!(requests.len(), 1, "{initial:?}");
    assert!(
        !initial.iter().any(|e| e["type"] == "turn.completed"),
        "approval must keep the original turn live"
    );
    let request_id = requests[0]["requestId"].as_str().unwrap();
    runtime
        .dispatch_session(
            &session,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(actor())),
                payload: DeliverPayload {
                    input_responses: Some(vec![
                        serde_json::from_value(
                            json!({"requestId":request_id,"optionId":"approve"}),
                        )
                        .unwrap(),
                    ]),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    quiesce(&engine).await;
    let waiting = events(&runtime, &session).await;
    assert_eq!(prompts.lock().unwrap().len(), 1);
    let first = question(&waiting, "First question");
    let second = question(&waiting, "Second question");
    answer(&runtime, &session, &first, "first").await;
    answer(&runtime, &session, &second, "second").await;
    quiesce(&engine).await;
    assert_eq!(prompts.lock().unwrap().len(), 2);
    let settled = events(&runtime, &session).await;
    assert_eq!(
        settled
            .iter()
            .filter(|e| e["type"] == "turn.started")
            .count(),
        1
    );
    let turns: std::collections::BTreeSet<_> = settled
        .iter()
        .filter_map(|e| e["data"]["turnId"].as_str())
        .collect();
    assert_eq!(
        turns.len(),
        1,
        "approval, body input and completion belong to one turn"
    );
}

fn approvals(events: &[JsonValue]) -> Vec<String> {
    events
        .iter()
        .filter(|e| e["type"] == "input.requested")
        .flat_map(|e| e["data"]["requests"].as_array().unwrap())
        .filter(|r| r["kind"] == "tool-approval")
        .map(|r| r["requestId"].as_str().unwrap().into())
        .collect()
}
async fn respond(
    runtime: &Arc<SessionRuntime>,
    session: &str,
    request: &str,
    responder: SessionAuthContext,
) {
    runtime
        .dispatch_session(
            session,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(responder)),
                payload: DeliverPayload {
                    input_responses: Some(vec![
                        serde_json::from_value(json!({"requestId":request,"optionId":"approve"}))
                            .unwrap(),
                    ]),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn partial_and_refused_approval_answers_keep_one_owner_and_standing_consent() {
    if crate::run_isolated(
        module_path!(),
        "partial_and_refused_approval_answers_keep_one_owner_and_standing_consent",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session) =
        setup_named_count(Some(true), true, "approve_person", 2).await;
    let initial = events(&runtime, &session).await;
    let requests = approvals(&initial);
    assert_eq!(requests.len(), 2);
    respond(&runtime, &session, &requests[0], actor()).await;
    quiesce(&engine).await;
    assert_eq!(prompts.lock().unwrap().len(), 1);
    let partial = events(&runtime, &session).await;
    assert!(!partial.iter().any(|e| e["type"] == "turn.completed"));
    let wrong = SessionAuthContext {
        principal_id: "other-speaker".into(),
        ..actor()
    };
    respond(&runtime, &session, &requests[1], wrong).await;
    quiesce(&engine).await;
    let refused = events(&runtime, &session).await;
    assert!(!refused.iter().any(|e| e["type"] == "turn.completed"));
    assert_eq!(prompts.lock().unwrap().len(), 1);
    assert!(
        refused
            .iter()
            .any(|e| e["type"] == "approval.candidate" && e["data"]["outcome"] == "rejected"),
        "{refused:?}"
    );
    respond(&runtime, &session, &requests[1], actor()).await;
    quiesce(&engine).await;
    let waiting = events(&runtime, &session).await;
    let questions: Vec<_> = waiting
        .iter()
        .filter(|e| e["type"] == "input.requested")
        .flat_map(|e| e["data"]["requests"].as_array().unwrap())
        .filter(|r| r["kind"] == "question")
        .map(|r| r["requestId"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        questions.len(),
        4,
        "both and only approved invocations start"
    );
    for id in questions {
        answer(&runtime, &session, &id, "answer").await;
    }
    quiesce(&engine).await;
    let completed = events(&runtime, &session).await;
    assert_eq!(
        completed
            .iter()
            .filter(|e| e["type"] == "turn.started")
            .count(),
        1
    );
    for id in requests {
        assert_eq!(
            completed
                .iter()
                .filter(|e| e["type"] == "approval.settled"
                    && e["data"]["requestId"] == id
                    && e["data"]["outcome"] == "approved")
                .count(),
            1
        );
    }
    assert_eq!(prompts.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn owner_steering_and_controls_retire_pending_approval_before_late_answers() {
    if crate::run_isolated(
        module_path!(),
        "owner_steering_and_controls_retire_pending_approval_before_late_answers",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    for command in ["steer", "cancel", "reset"] {
        let (engine, runtime, prompts, session) =
            setup_named(Some(true), true, "approve_person").await;
        let initial = events(&runtime, &session).await;
        let requests = approvals(&initial);
        assert_eq!(requests.len(), 1);
        let action = match command {
            "steer" => SessionCommand::Send(SendCommand {
                auth: Some(Some(actor())),
                payload: DeliverPayload {
                    message: Some(UserContent::text("Change the plan")),
                    ..Default::default()
                },
                ..Default::default()
            }),
            "cancel" => SessionCommand::Cancel(Default::default()),
            _ => SessionCommand::Reset(Default::default()),
        };
        if command == "reset" {
            // Reset ACK waits for inbox release; this fixture drives the Engine explicitly.
            let reset = tokio::spawn({
                let runtime = runtime.clone();
                let session = session.clone();
                async move { runtime.dispatch_session(&session, action).await }
            });
            tokio::time::timeout(Duration::from_secs(15), async {
                while !reset.is_finished() {
                    quiesce(&engine).await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            reset.await.unwrap().unwrap();
        } else {
            runtime.dispatch_session(&session, action).await.unwrap();
        }
        quiesce(&engine).await;
        let settled = events(&runtime, &session).await;
        let resolutions: Vec<_> = settled
            .iter()
            .filter(|e| e["type"] == "input.resolved")
            .flat_map(|e| e["data"]["resolutions"].as_array().unwrap())
            .filter(|r| r["requestId"] == requests[0])
            .collect();
        assert_eq!(resolutions.len(), 1, "{command}: {settled:?}");
        assert_eq!(resolutions[0]["outcome"], "ignored");
        let runs = engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                workflow_name: Some(
                    adam_session::tools::workflow::start::workflow_tool_run_workflow_id(),
                ),
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            runs.data.is_empty(),
            "{command} cannot dispatch unapproved calls"
        );
        let before = prompts.lock().unwrap().len();
        assert_eq!(before, if command == "steer" { 2 } else { 1 });
        if command == "steer" {
            assert!(settled.iter().any(|e| e["type"] == "action.result"
                && e["data"]["result"]["output"]["tool"]["result"] == "not_run"));
        }
        respond(&runtime, &session, &requests[0], actor()).await;
        quiesce(&engine).await;
        assert_eq!(
            prompts.lock().unwrap().len(),
            before,
            "late {command} response cannot open generation"
        );
        assert!(
            CONTROLS.lock().unwrap().is_empty(),
            "no authored executor started"
        );
    }
}

#[tokio::test]
async fn cancellation_preserves_accepted_approval_audit_but_stops_both_unstarted_calls() {
    if crate::run_isolated(
        module_path!(),
        "cancellation_preserves_accepted_approval_audit_but_stops_both_unstarted_calls",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session) =
        setup_named_count(Some(true), true, "approve_person", 2).await;
    let requests = approvals(&events(&runtime, &session).await);
    respond(&runtime, &session, &requests[0], actor()).await;
    quiesce(&engine).await;
    runtime
        .dispatch_session(&session, SessionCommand::Cancel(Default::default()))
        .await
        .unwrap();
    quiesce(&engine).await;
    let settled = events(&runtime, &session).await;
    assert_eq!(prompts.lock().unwrap().len(), 1);
    assert_eq!(
        settled
            .iter()
            .filter(|e| e["type"] == "action.result"
                && e["data"]["result"]["output"]["tool"]["result"] == "not_run")
            .count(),
        2
    );
    for (index, id) in requests.iter().enumerate() {
        let resolutions: Vec<_> = settled
            .iter()
            .filter(|e| e["type"] == "input.resolved")
            .flat_map(|e| e["data"]["resolutions"].as_array().unwrap())
            .filter(|r| r["requestId"] == *id)
            .collect();
        assert_eq!(resolutions.len(), 1);
        assert_eq!(
            resolutions[0]["outcome"],
            if index == 0 { "approved" } else { "ignored" }
        );
        respond(&runtime, &session, id, actor()).await;
        quiesce(&engine).await;
        assert_eq!(
            prompts.lock().unwrap().len(),
            1,
            "neither retained nor late consent starts a cancelled call"
        );
    }
    assert_eq!(
        settled
            .iter()
            .filter(|e| e["type"] == "approval.settled"
                && e["data"]["requestId"] == requests[0]
                && e["data"]["outcome"] == "approved")
            .count(),
        1
    );
    assert!(CONTROLS.lock().unwrap().is_empty());
}

#[tokio::test]
async fn foreign_speaker_text_waits_until_the_approval_owner_finishes() {
    if crate::run_isolated(
        module_path!(),
        "foreign_speaker_text_waits_until_the_approval_owner_finishes",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session) = setup_named(Some(true), true, "approve_person").await;
    let requests = approvals(&events(&runtime, &session).await);
    runtime
        .dispatch_session(
            &session,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(SessionAuthContext {
                    principal_id: "other-speaker".into(),
                    ..actor()
                })),
                payload: DeliverPayload {
                    message: Some(UserContent::text("Foreign queued correction")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    quiesce(&engine).await;
    assert_eq!(prompts.lock().unwrap().len(), 1);
    let held = events(&runtime, &session).await;
    assert!(
        !held
            .iter()
            .any(|e| e["type"] == "input.resolved" || e["type"] == "turn.completed")
    );
    respond(&runtime, &session, &requests[0], actor()).await;
    quiesce(&engine).await;
    let waiting = events(&runtime, &session).await;
    assert_eq!(prompts.lock().unwrap().len(), 1);
    answer(
        &runtime,
        &session,
        &question(&waiting, "First question"),
        "first",
    )
    .await;
    answer(
        &runtime,
        &session,
        &question(&waiting, "Second question"),
        "second",
    )
    .await;
    quiesce(&engine).await;
    {
        let requests = prompts.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(
            !requests[1]
                .user_messages
                .join("\n")
                .contains("Foreign queued correction")
        );
        assert_eq!(
            requests[2]
                .user_messages
                .join("\n")
                .matches("Foreign queued correction")
                .count(),
            1
        );
    }
    let settled = events(&runtime, &session).await;
    assert_eq!(
        settled
            .iter()
            .filter(|e| e["type"] == "turn.started")
            .count(),
        2
    );
}
