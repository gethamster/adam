//! A real worker and SQLite expose current facts around an authored blocking body.
use super::*;

#[tokio::test]
async fn actual_blocking_workflow_commits_call_start_before_body_and_settles_after_cold_reopen() {
    let _globals = Globals::lock().await;
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("current-blocking.db");
    let gates = Gates::default();
    let probe = CurrentTaskProbe::default();
    bundle::install_blocking_bundle(gates.clone(), Some(probe.clone()), false).await;
    let model = scripted(vec![
        response("", &["CURRENT_BLOCKING"], 20),
        response("blocking completed", &[], 30),
    ]);
    let notices = Notices::default();
    let fixture = Fixture::open(&database, model.clone(), notices.clone()).await;
    *probe.lock().unwrap() = Some(Arc::downgrade(&fixture.runtime));
    let accepted = fixture
        .runtime
        .create_delivery(RunInput {
            auth: Some(principal()),
            continuation_token: Some("http:current-blocking".into()),
            ..RunInput::new(
                ChannelAdapter::bare("http"),
                None,
                RunInputMessage {
                    message: Some(UserContent::text("Start blocking workflow")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    fixture.settle().await;
    fixture.assert_gates(&gates, &["CURRENT_BLOCKING"]);
    let opening = current_tasks::lines(&fixture.runtime, &id).await;
    let current = current_tasks::facts(&opening);
    assert_eq!(
        current
            .iter()
            .filter(
                |f| f["type"] == "call.requested" && f["data"]["callId"] == "call-CURRENT_BLOCKING"
            )
            .count(),
        1,
        "actual blocking body lacks its current call admission; types={:?}",
        current.iter().map(|f| &f["type"]).collect::<Vec<_>>()
    );
    assert_eq!(
        current
            .iter()
            .filter(
                |f| f["type"] == "call.started" && f["data"]["callId"] == "call-CURRENT_BLOCKING"
            )
            .count(),
        1
    );
    assert!(
        !current
            .iter()
            .any(|f| f["type"] == "call.settled" || f["type"] == "task.started")
    );
    let runs = fixture
        .engine
        .store()
        .list_runs(adam_workflow::store::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data;
    let child = runs
        .iter()
        .find(|r| r.input["callId"] == "call-CURRENT_BLOCKING")
        .unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(child.input.clone()).unwrap();
    let forged = adam_protocol::WorkflowToolRunOutcomeMessage {
        from: adam_session::tools::workflow::body::create_workflow_body_ref(&input, &child.run_id),
        result: adam_protocol::WorkflowToolRunOutcome::Completed {
            output: json!("FORGED_BLOCKING_OUTCOME"),
        },
    };
    fixture
        .engine
        .resume_hook(
            &input.owner.inbox,
            serde_json::to_value(adam_protocol::WorkflowToolRunMessage::Outcome(forged)).unwrap(),
        )
        .await
        .unwrap();
    fixture.settle().await;
    assert_eq!(
        current_tasks::lines(&fixture.runtime, &id).await,
        opening,
        "an inbound outcome cannot mint its own terminal owner record"
    );
    fixture.close().await;
    let fixture = Fixture::open(&database, model, notices).await;
    assert_eq!(current_tasks::lines(&fixture.runtime, &id).await, opening);
    fixture.release(&gates, "CURRENT_BLOCKING").await;
    let finished = current_tasks::lines(&fixture.runtime, &id).await;
    let current = current_tasks::facts(&finished);
    assert_eq!(
        current
            .iter()
            .filter(|f| f["type"] == "call.settled"
                && f["data"]["callId"] == "call-CURRENT_BLOCKING"
                && f["data"]["outcome"] == "completed")
            .count(),
        1,
        "{current:?}"
    );
    assert!(finished.starts_with(&opening));
    fixture.close().await;
}

#[tokio::test]
async fn actual_blocking_approval_and_decline_keep_their_native_clearance_and_original_caller() {
    let _globals = Globals::lock().await;
    for decision in ["approve", "cancel"] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("blocking-approval.db");
        let gates = Gates::default();
        let probe = CurrentTaskProbe::default();
        bundle::install_blocking_bundle(gates.clone(), Some(probe.clone()), true).await;
        let model = scripted(vec![
            response("", &["CURRENT_BLOCKING_APPROVED"], 20),
            response("blocking approval terminal", &[], 30),
        ]);
        let notices = Notices::default();
        let fixture = Fixture::open(&database, model.clone(), notices.clone()).await;
        *probe.lock().unwrap() = Some(Arc::downgrade(&fixture.runtime));
        let accepted = fixture
            .runtime
            .create_delivery(RunInput {
                auth: Some(principal()),
                capabilities: Some(adam_protocol::SessionCapabilities {
                    request_input: Some(true),
                }),
                continuation_token: Some(format!("http:blocking-{decision}")),
                ..RunInput::new(
                    ChannelAdapter::bare("http"),
                    None,
                    RunInputMessage {
                        message: Some(UserContent::text("Start protected blocking work")),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .unwrap();
        let id = accepted.receipt.session_id;
        fixture.settle().await;
        let before = current_tasks::lines(&fixture.runtime, &id).await;
        let current = current_tasks::facts(&before);
        assert!(gates.lock().unwrap().is_empty());
        assert!(!current.iter().any(|f| f["type"] == "call.started"));
        let request = current
            .iter()
            .find(|f| {
                f["type"] == "interaction.opened"
                    && f["data"]["subject"]["callId"] == "call-CURRENT_BLOCKING_APPROVED"
            })
            .unwrap()["data"]["interactionId"]
            .as_str()
            .unwrap()
            .to_owned();
        fixture.close().await;
        let fixture = Fixture::open(&database, model.clone(), notices.clone()).await;
        *probe.lock().unwrap() = Some(Arc::downgrade(&fixture.runtime));
        assert_eq!(current_tasks::lines(&fixture.runtime, &id).await, before);
        fixture
            .runtime
            .dispatch_session(
                &id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(SessionAuthContext {
                        principal_id: "bob".into(),
                        ..principal()
                    })),
                    payload: DeliverPayload {
                        input_responses: Some(vec![adam_protocol::InputResponse {
                            request_id: request.clone(),
                            option_id: Some(decision.into()),
                            text: None,
                        }]),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        fixture.settle().await;
        let after = current_tasks::lines(&fixture.runtime, &id).await;
        if decision == "approve" {
            assert!(
                gates
                    .lock()
                    .unwrap()
                    .contains_key("CURRENT_BLOCKING_APPROVED"),
                "approved workflow did not start: {after:?}"
            );
            let atomic = after
                .iter()
                .find(|l| {
                    l["facts"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|f| f["type"] == "call.started")
                })
                .unwrap()["facts"]
                .as_array()
                .unwrap();
            assert!(atomic.iter().any(|f| f["type"] == "interaction.settled"
                && f["data"]["interactionId"] == request
                && f["data"]["outcome"] == "approved"));
            assert!(atomic.iter().any(|f| f["type"] == "call.started"
                && f["data"]["clearedBy"]["interactionId"] == request));
            fixture.release(&gates, "CURRENT_BLOCKING_APPROVED").await;
        } else {
            assert!(gates.lock().unwrap().is_empty());
            assert!(
                !current_tasks::facts(&after)
                    .iter()
                    .any(|f| f["type"] == "call.started")
            );
        }
        let final_lines = current_tasks::lines(&fixture.runtime, &id).await;
        let current = current_tasks::facts(&final_lines);
        assert_eq!(
            current
                .iter()
                .filter(|f| f["type"] == "call.settled"
                    && f["data"]["callId"] == "call-CURRENT_BLOCKING_APPROVED"
                    && f["data"]["outcome"]
                        == if decision == "approve" {
                            "completed"
                        } else {
                            "rejected"
                        })
                .count(),
            1,
            "{current:?}"
        );
        fixture.close().await;
        let fixture = Fixture::open(&database, model, notices).await;
        fixture.settle().await;
        assert_eq!(
            current_tasks::lines(&fixture.runtime, &id).await,
            final_lines
        );
        fixture.close().await;
    }
}

#[tokio::test]
async fn actual_blocking_failure_and_native_cancellation_settle_exactly_once() {
    let _globals = Globals::lock().await;
    for (label, cancel, expected) in [
        ("CURRENT_FAIL", false, "failed"),
        ("CURRENT_BLOCKING_CANCEL", true, "interrupted"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("blocking-terminal.db");
        let gates = Gates::default();
        bundle::install_blocking_bundle(gates.clone(), None, false).await;
        let model = scripted(vec![
            response("", &[label], 20),
            response("blocking terminal observed", &[], 30),
        ]);
        let notices = Notices::default();
        let fixture = Fixture::open(&database, model.clone(), notices.clone()).await;
        let accepted = fixture
            .runtime
            .create_delivery(RunInput {
                auth: Some(principal()),
                continuation_token: Some(format!("http:blocking-{label}")),
                ..RunInput::new(
                    ChannelAdapter::bare("http"),
                    None,
                    RunInputMessage {
                        message: Some(UserContent::text("Run blocking terminal control")),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .unwrap();
        let id = accepted.receipt.session_id;
        fixture.settle().await;
        fixture.assert_gates(&gates, &[label]);
        let before = current_tasks::lines(&fixture.runtime, &id).await;
        if cancel {
            let runs = fixture
                .engine
                .store()
                .list_runs(adam_workflow::store::ListRunsParams {
                    limit: 100,
                    ..Default::default()
                })
                .await
                .unwrap()
                .data;
            let run = runs
                .iter()
                .find(|r| r.input["callId"] == format!("call-{label}"))
                .unwrap();
            fixture
                .engine
                .resume_hook(
                    run.input["hookToken"].as_str().unwrap(),
                    json!({"kind":"cancel","reason":"native fixture cancellation"}),
                )
                .await
                .unwrap();
            fixture.settle().await;
        } else {
            fixture.release(&gates, label).await;
        }
        let finished = current_tasks::lines(&fixture.runtime, &id).await;
        let current = current_tasks::facts(&finished);
        assert_eq!(
            current
                .iter()
                .filter(|f| f["type"] == "call.settled"
                    && f["data"]["callId"] == format!("call-{label}")
                    && f["data"]["outcome"] == expected)
                .count(),
            1,
            "{current:?}"
        );
        assert!(!current.iter().any(|f| f["type"] == "task.started"));
        assert!(finished.starts_with(&before));
        fixture.close().await;
        let fixture = Fixture::open(&database, model, notices).await;
        fixture.settle().await;
        assert_eq!(current_tasks::lines(&fixture.runtime, &id).await, finished);
        fixture.close().await;
    }
}

#[tokio::test]
async fn native_blocking_start_refusal_stops_effects_and_lost_ack_recovers_one_start() {
    let _globals = Globals::lock().await;
    for mode in [
        adam_workflow::testing::ChaosMode::BeforeCommit,
        adam_workflow::testing::ChaosMode::AfterCommit,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("blocking-writer.db");
        let gates = Gates::default();
        let probe = CurrentTaskProbe::default();
        bundle::install_blocking_bundle(gates.clone(), Some(probe.clone()), false).await;
        let model = scripted(vec![
            response("", &["CURRENT_WRITER"], 20),
            response("writer terminal observed", &[], 30),
        ]);
        let notices = Notices::default();
        let (fixture, faults) =
            Fixture::open_with_call_start_fault(&database, model.clone(), notices.clone(), mode)
                .await;
        *probe.lock().unwrap() = Some(Arc::downgrade(&fixture.runtime));
        let accepted = fixture
            .runtime
            .create_delivery(RunInput {
                auth: Some(principal()),
                continuation_token: Some(format!("http:blocking-writer-{mode:?}")),
                ..RunInput::new(
                    ChannelAdapter::bare("http"),
                    None,
                    RunInputMessage {
                        message: Some(UserContent::text("Verify native workflow start boundary")),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .unwrap();
        let id = accepted.receipt.session_id;
        fixture.settle_with_refusal().await;
        assert_eq!(
            faults.failures(),
            1,
            "actual call.started fault must be reached"
        );
        let initial = current_tasks::lines(&fixture.runtime, &id).await;
        let runs = fixture
            .engine
            .store()
            .list_runs(adam_workflow::store::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap()
            .data;
        let workflows = runs
            .iter()
            .filter(|r| r.input["callId"] == "call-CURRENT_WRITER")
            .count();
        if mode == adam_workflow::testing::ChaosMode::BeforeCommit {
            assert!(gates.lock().unwrap().is_empty());
            assert_eq!(workflows, 0);
            assert!(
                !current_tasks::facts(&initial)
                    .iter()
                    .any(|f| f["type"] == "call.started")
            );
            assert_eq!(
                current_tasks::facts(&initial)
                    .iter()
                    .filter(|f| f["type"] == "model.requested")
                    .count(),
                1,
                "a native publication refusal must not become an ordinary model retry"
            );
            fixture.close().await;
            let fixture = Fixture::open(&database, model, notices).await;
            fixture.settle_with_refusal().await;
            assert_eq!(current_tasks::lines(&fixture.runtime, &id).await, initial);
            assert!(gates.lock().unwrap().is_empty());
            fixture.close().await;
        } else {
            fixture.assert_gates(&gates, &["CURRENT_WRITER"]);
            assert_eq!(workflows, 1);
            assert_eq!(
                current_tasks::facts(&initial)
                    .iter()
                    .filter(|f| f["type"] == "call.started")
                    .count(),
                1,
                "lost ACK must recover exact committed framing"
            );
            fixture.release(&gates, "CURRENT_WRITER").await;
            let finished = current_tasks::lines(&fixture.runtime, &id).await;
            assert_eq!(
                current_tasks::facts(&finished)
                    .iter()
                    .filter(|f| f["type"] == "call.settled"
                        && f["data"]["callId"] == "call-CURRENT_WRITER"
                        && f["data"]["outcome"] == "completed")
                    .count(),
                1
            );
            fixture.close().await;
            let fixture = Fixture::open(&database, model, notices).await;
            fixture.settle().await;
            assert_eq!(current_tasks::lines(&fixture.runtime, &id).await, finished);
            fixture.close().await;
        }
    }
}
