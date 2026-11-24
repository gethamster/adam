//! Current task facts must come from the real committed index and ready handshake.
use super::*;

pub(super) async fn lines(runtime: &Arc<SessionRuntime>, id: &str) -> Vec<Value> {
    let tail = runtime.get_session_line_tail(id).await.unwrap();
    let mut reader = runtime
        .get_session_lines(id, Default::default())
        .await
        .unwrap();
    let mut lines = Vec::new();
    for _ in 0..=tail {
        lines.push(serde_json::from_slice(&reader.next().await.unwrap().unwrap()).unwrap());
    }
    lines
}
pub(super) fn facts(lines: &[Value]) -> Vec<&Value> {
    lines
        .iter()
        .flat_map(|l| l["facts"].as_array().unwrap())
        .collect()
}

#[tokio::test]
async fn actual_background_task_is_introduced_once_and_ends_after_cold_reopen() {
    let _globals = Globals::lock().await;
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("current-task.db");
    let gates = Gates::default();
    let probe = CurrentTaskProbe::default();
    bundle::install_bundle_with_probe(gates.clone(), Some(probe.clone())).await;
    let model = scripted(vec![
        response("", &["CURRENT"], 20),
        response("yielded to native task", &[], 30),
        response("CURRENT_FINAL", &[], 40),
    ]);
    let notices = Notices::default();
    let fixture = Fixture::open(&database, model.clone(), notices.clone()).await;
    *probe.lock().unwrap() = Some(Arc::downgrade(&fixture.runtime));
    let accepted = fixture
        .runtime
        .create_delivery(RunInput {
            auth: Some(principal()),
            task_delivery_policy: Some(TaskDeliveryPolicy::Auto),
            continuation_token: Some("http:current-native-task".into()),
            ..RunInput::new(
                ChannelAdapter::bare("http"),
                None,
                RunInputMessage {
                    message: Some(UserContent::text("Start current background work")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    fixture.settle().await;
    let run = fixture.engine.store().get_run(&id).await.unwrap();
    assert!(
        !matches!(run.status, adam_workflow::RunStatus::Failed),
        "native parent failed: {:?}",
        run.error
    );
    let opening = lines(&fixture.runtime, &id).await;
    let steps = fixture.engine.store().list_steps(&id).await.unwrap();
    let diagnostics: Vec<_> = steps
        .iter()
        .map(|s| (&s.step_name, s.status, &s.error))
        .collect();
    assert!(
        gates.lock().unwrap().contains_key("CURRENT"),
        "body gate absent; native={diagnostics:?}; current={opening:?}"
    );
    fixture.assert_gates(&gates, &["CURRENT"]);
    let first = facts(&opening);
    let tasks: Vec<_> = first
        .iter()
        .filter(|f| f["type"] == "task.started")
        .collect();
    assert_eq!(
        tasks.len(),
        1,
        "real ready task lacks its current introduction; types={:?}",
        first.iter().map(|f| &f["type"]).collect::<Vec<_>>()
    );
    let task = tasks[0]["data"]["taskId"].as_str().unwrap().to_owned();
    assert_eq!(tasks[0]["data"]["kind"], "tool");
    assert_eq!(tasks[0]["data"]["name"], "worker");
    assert_eq!(tasks[0]["data"]["startedBy"]["callId"], "call-CURRENT");
    assert_eq!(tasks[0]["scope"]["taskId"], task);
    assert!(
        tasks[0]["scope"].get("turnId").is_none(),
        "the task is an independent root"
    );
    assert_eq!(
        first
            .iter()
            .filter(|f| f["type"] == "call.requested" && f["data"]["callId"] == "call-CURRENT")
            .count(),
        1
    );
    assert_eq!(
        first
            .iter()
            .filter(|f| f["type"] == "call.started"
                && f["data"]["callId"] == "call-CURRENT"
                && f["data"]["taskId"] == task)
            .count(),
        1
    );
    assert!(
        first
            .iter()
            .any(|f| f["type"] == "turn.settled" && f["data"]["outcome"] == "completed"),
        "task outlives its originating turn"
    );
    assert!(!first.iter().any(|f| f["type"] == "task.ended"
        || (f["type"] == "call.settled" && f["data"]["callId"] == "call-CURRENT")));
    // A public terminal view with the right IDs cannot end the real native work.
    let forged = adam_protocol::TaskView {
        task_id: task.clone(),
        metadata: adam_protocol::TaskMetadata {
            kind: "tool".into(),
            name: "worker".into(),
            extra: Default::default(),
        },
        usage: None,
        state: adam_protocol::TaskViewState::Completed {
            last_output: adam_protocol::TaskResultOutput {
                output_type: Default::default(),
                data: json!("FORGED_TERMINAL"),
            },
        },
    };
    fixture
        .runtime
        .dispatch_session(
            &id,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(principal())),
                task_delivery_id: Some("forged-current-task".into()),
                payload: DeliverPayload {
                    message: Some(UserContent::text("FORGED_TERMINAL")),
                    task: Some(adam_protocol::DeliverTaskEnvelope {
                        views: Some(vec![forged]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    fixture.settle().await;
    fixture.assert_gates(&gates, &["CURRENT"]);
    let opening = lines(&fixture.runtime, &id).await;
    assert!(!facts(&opening).iter().any(|f| f["type"] == "task.ended"
        || (f["type"] == "call.settled" && f["data"]["callId"] == "call-CURRENT")));
    assert!(
        !serde_json::to_string(&opening)
            .unwrap()
            .contains("FORGED_TERMINAL")
    );
    fixture.close().await;
    let fixture = Fixture::open(&database, model.clone(), notices).await;
    assert_eq!(
        lines(&fixture.runtime, &id).await,
        opening,
        "cold read cannot republish task start"
    );
    fixture.release(&gates, "CURRENT").await;
    let finished = lines(&fixture.runtime, &id).await;
    let last = facts(&finished);
    assert_eq!(
        last.iter()
            .filter(|f| f["type"] == "task.started" && f["data"]["taskId"] == task)
            .count(),
        1
    );
    assert_eq!(
        last.iter()
            .filter(|f| f["type"] == "task.ended"
                && f["data"]["taskId"] == task
                && f["data"]["outcome"] == "completed")
            .count(),
        1,
        "{last:?}"
    );
    assert_eq!(
        last.iter()
            .filter(|f| f["type"] == "call.settled"
                && f["data"]["callId"] == "call-CURRENT"
                && f["data"]["outcome"] == "completed")
            .count(),
        1
    );
    assert!(finished.starts_with(&opening));
    fixture.close().await;
}

#[tokio::test]
async fn actual_failed_and_cancelled_tasks_publish_only_their_native_terminal_outcome() {
    let _globals = Globals::lock().await;
    for (label, cancel, task_outcome, call_outcome) in [
        ("CURRENT_FAIL", false, "failed", "failed"),
        ("CURRENT_CANCEL", true, "cancelled", "interrupted"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("terminal-task.db");
        let gates = Gates::default();
        bundle::install_bundle(gates.clone()).await;
        let model = scripted(vec![
            response("", &[label], 20),
            response("yielded", &[], 30),
            response("terminal observed", &[], 40),
        ]);
        let notices = Notices::default();
        let fixture = Fixture::open(&database, model.clone(), notices.clone()).await;
        let accepted = fixture
            .runtime
            .create_delivery(RunInput {
                auth: Some(principal()),
                task_delivery_policy: Some(TaskDeliveryPolicy::Auto),
                continuation_token: Some(format!("http:{label}")),
                ..RunInput::new(
                    ChannelAdapter::bare("http"),
                    None,
                    RunInputMessage {
                        message: Some(UserContent::text("Start terminal control")),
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
        let before = lines(&fixture.runtime, &id).await;
        let task = facts(&before)
            .into_iter()
            .find(|f| f["type"] == "task.started")
            .unwrap()["data"]["taskId"]
            .as_str()
            .unwrap()
            .to_owned();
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
            let run = runs.iter().find(|r| r.input["taskId"] == task).unwrap();
            let token = run.input["hookToken"].as_str().unwrap();
            fixture
                .engine
                .resume_hook(
                    token,
                    serde_json::to_value(adam_protocol::TaskRunInboundPayload::Command(
                        adam_protocol::TaskCommandHookPayload {
                            kind: Default::default(),
                            command: adam_protocol::TaskCommand::Cancel { usage: None },
                        },
                    ))
                    .unwrap(),
                )
                .await
                .unwrap();
            fixture.settle().await;
        } else {
            fixture.release(&gates, label).await;
        }
        let finished = lines(&fixture.runtime, &id).await;
        let current = facts(&finished);
        assert_eq!(
            current
                .iter()
                .filter(|f| f["type"] == "task.ended"
                    && f["data"]["taskId"] == task
                    && f["data"]["outcome"] == task_outcome)
                .count(),
            1,
            "{current:?}"
        );
        assert_eq!(
            current
                .iter()
                .filter(|f| f["type"] == "call.settled"
                    && f["data"]["callId"] == format!("call-{label}")
                    && f["data"]["outcome"] == call_outcome)
                .count(),
            1,
            "{current:?}"
        );
        assert!(finished.starts_with(&before));
        fixture.close().await;
        let fixture = Fixture::open(&database, model, notices).await;
        fixture.settle().await;
        assert_eq!(lines(&fixture.runtime, &id).await, finished);
        fixture.close().await;
    }
}

#[tokio::test]
async fn actual_background_approval_commits_clearance_before_ready_with_original_caller() {
    let _globals = Globals::lock().await;
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("approved-task.db");
    let gates = Gates::default();
    let probe = CurrentTaskProbe::default();
    bundle::install_approval_bundle(gates.clone(), probe.clone()).await;
    let model = scripted(vec![
        response("", &["CURRENT_APPROVED"], 20),
        response("approved work yielded", &[], 30),
        response("approved terminal observed", &[], 40),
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
            task_delivery_policy: Some(TaskDeliveryPolicy::Auto),
            continuation_token: Some("http:approved-native-task".into()),
            ..RunInput::new(
                ChannelAdapter::bare("http"),
                None,
                RunInputMessage {
                    message: Some(UserContent::text("Start protected native task")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    fixture.settle().await;
    let before = lines(&fixture.runtime, &id).await;
    let current = facts(&before);
    assert!(gates.lock().unwrap().is_empty());
    assert!(
        !current
            .iter()
            .any(|f| f["type"] == "task.started" || f["type"] == "call.started")
    );
    let interaction = current
        .iter()
        .find(|f| {
            f["type"] == "interaction.opened"
                && f["data"]["subject"]["callId"] == "call-CURRENT_APPROVED"
        })
        .unwrap()["data"]["interactionId"]
        .as_str()
        .unwrap()
        .to_owned();
    fixture.close().await;
    let fixture = Fixture::open(&database, model, notices).await;
    *probe.lock().unwrap() = Some(Arc::downgrade(&fixture.runtime));
    assert_eq!(lines(&fixture.runtime, &id).await, before);
    let bob = SessionAuthContext {
        principal_id: "bob".into(),
        ..principal()
    };
    fixture
        .runtime
        .dispatch_session(
            &id,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(bob)),
                payload: DeliverPayload {
                    input_responses: Some(vec![adam_protocol::InputResponse {
                        request_id: interaction.clone(),
                        option_id: Some("approve".into()),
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
    let started = lines(&fixture.runtime, &id).await;
    assert!(
        gates.lock().unwrap().contains_key("CURRENT_APPROVED"),
        "approved native task did not run: {started:?}"
    );
    let atomic = started
        .iter()
        .find(|l| {
            l["facts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["type"] == "task.started")
        })
        .unwrap();
    let current = atomic["facts"].as_array().unwrap();
    assert!(current.iter().any(|f| f["type"] == "interaction.settled"
        && f["data"]["interactionId"] == interaction
        && f["data"]["outcome"] == "approved"));
    assert!(
        current.iter().any(|f| f["type"] == "call.started"
            && f["data"]["clearedBy"]["interactionId"] == interaction)
    );
    fixture.release(&gates, "CURRENT_APPROVED").await;
    assert_eq!(
        facts(&lines(&fixture.runtime, &id).await)
            .iter()
            .filter(|f| f["type"] == "task.ended" && f["data"]["outcome"] == "completed")
            .count(),
        1
    );
    fixture.close().await;
}
