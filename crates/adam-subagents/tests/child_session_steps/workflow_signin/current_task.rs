//! A background workflow's real sign-in outlives its original turn.
use super::*;
use crate::current_task_questions::{facts, lines};
use adam_model::mock::{MockModelResponse, MockModelToolCall};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_signin_has_one_current_opening_and_native_completion_across_reopen() {
    if crate::run_isolated(
        module_path!(),
        "a_task_signin_has_one_current_opening_and_native_completion_across_reopen",
    )
    .await
    {
        return;
    }
    scenario(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_task_cancellation_settles_its_signin_without_a_provider_exchange() {
    if crate::run_isolated(
        module_path!(),
        "native_task_cancellation_settles_its_signin_without_a_provider_exchange",
    )
    .await
    {
        return;
    }
    scenario(true).await;
}
async fn scenario(cancel: bool) {
    let _serial = SERIAL.lock().await;
    let adapter = channel();
    reset_provider();
    CONTROLS.lock().unwrap().clear();
    adam_session::workflow_callback_url::install_deployment_origin("https://fixture.example");
    clear_compiled_runtime_agent_bundle_cache();
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("task-signin.db");
    let (engine, runtime) = harness_with_store(Arc::new(
        adam_workflow::SqliteStore::open(&database).await.unwrap(),
    ))
    .await;
    set_default_child_session_runtime(adam_subagents::runtime::SubagentChildRuntime::new(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled()),
    ));
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let model = MockModel::respond(move |_| {
        if seen.fetch_add(1, Ordering::SeqCst) == 0 {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall::new("signin_background", json!({}))],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("Background sign-in continues")
        }
    });
    install_default_model_resolver(Arc::new(MockResolver(model.clone())));
    let worker = engine.spawn_worker();
    let accepted = runtime
        .create_delivery(RunInput {
            continuation_token: Some("current:task-signin".into()),
            auth: Some(actor()),
            capabilities: Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            }),
            ..RunInput::new(
                adapter,
                None,
                RunInputMessage {
                    message: Some(UserContent::text("Start background sign-in")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    let opening = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let current = lines(&runtime, &id).await;
            if facts(&current).iter().any(|f| f["type"] == "turn.settled") {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if opening.is_err() {
        let runs = engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        eprintln!(
            "opening facts={:?}; runs={:?}; steps={:?}",
            lines(&runtime, &id).await,
            runs.data
                .iter()
                .map(|r| (&r.run_id, r.status, &r.error))
                .collect::<Vec<_>>(),
            engine
                .store()
                .list_steps(&id)
                .await
                .unwrap()
                .iter()
                .map(|s| (&s.step_name, s.status, &s.error))
                .collect::<Vec<_>>()
        );
    }
    let opening = opening.unwrap();
    let task = facts(&opening)
        .into_iter()
        .find(|f| f["type"] == "task.started")
        .unwrap()["data"]["taskId"]
        .as_str()
        .unwrap()
        .to_owned();
    let control = CONTROLS
        .lock()
        .unwrap()
        .iter()
        .find(|(s, _)| s == &id)
        .unwrap()
        .1
        .clone();
    engine
        .resume_hook(
            &control,
            json!({"method":"POST","url":"https://fixture.invalid/signin-now"}),
        )
        .await
        .unwrap();
    let required = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let all = events(&runtime, &id).await;
            if let Some(e) = all.iter().find(|e| e["type"] == "authorization.required") {
                let steps = engine.store().list_steps(&id).await.unwrap();
                if steps.iter().any(|s| {
                    s.step_name == "acceptTaskAuthorizationEvent"
                        && s.status == adam_workflow::StepStatus::Completed
                }) {
                    break e["data"].clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let _published = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let current = lines(&runtime, &id).await;
            if facts(&current)
                .iter()
                .any(|f| f["type"] == "interaction.opened")
                && facts(&current)
                    .iter()
                    .filter(|f| f["type"] == "turn.settled")
                    .count()
                    >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let current = lines(&runtime, &id).await;
    let opened: Vec<_> = facts(&current)
        .into_iter()
        .filter(|f| f["type"] == "interaction.opened")
        .collect();
    assert_eq!(
        opened.len(),
        1,
        "a real task sign-in lacks current introduction: {current:?}"
    );
    assert_eq!(opened[0]["data"]["interactionId"], required["attemptId"]);
    assert_eq!(opened[0]["scope"]["taskId"], task);
    assert!(opened[0]["scope"].get("turnId").is_none());
    assert_eq!(opened[0]["data"]["request"]["kind"], "sign-in");
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 0);
    assert!(private_attempt(&runtime, &id, &required).await.is_some());
    worker.shutdown().await;
    let parked = lines(&runtime, &id).await;
    assert!(
        parked.starts_with(&current),
        "already committed opening prefix must remain immutable"
    );
    let current = parked;
    drop(runtime);
    drop(engine);
    let (engine, runtime) = harness_with_store(Arc::new(
        adam_workflow::SqliteStore::open(&database).await.unwrap(),
    ))
    .await;
    set_default_child_session_runtime(adam_subagents::runtime::SubagentChildRuntime::new(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled()),
    ));
    install_default_model_resolver(Arc::new(MockResolver(model)));
    assert_eq!(lines(&runtime, &id).await, current);
    let worker = engine.spawn_worker();
    assert!(private_attempt(&runtime, &id, &required).await.is_some());
    if cancel {
        let runs = engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        let child = runs
            .data
            .iter()
            .find(|r| r.input["taskId"] == task)
            .unwrap();
        engine
            .resume_hook(
                child.input["hookToken"].as_str().unwrap(),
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
    } else {
        refuse_copied_signins(&engine, &runtime, &id, &task, &required).await;
        callback(&engine, &required).await;
    }
    let finished = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let current = lines(&runtime, &id).await;
            if facts(&current).iter().any(|f| f["type"] == "task.ended") {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let settled: Vec<_> = facts(&finished)
        .into_iter()
        .filter(|f| {
            f["type"] == "interaction.settled"
                && f["data"]["interactionId"] == required["attemptId"]
        })
        .collect();
    assert_eq!(
        settled.len(),
        1,
        "actual sign-in completion must settle exactly once: {finished:?}"
    );
    if cancel {
        assert!(
            matches!(
                settled[0]["data"]["outcome"].as_str(),
                Some("failed" | "withdrawn")
            ),
            "cancellation preserves a native failure reported before task end, or withdraws an otherwise open sign-in"
        );
    } else {
        assert_eq!(settled[0]["data"]["outcome"], "accepted");
    }
    assert_eq!(settled[0]["scope"]["taskId"], task);
    assert!(private_attempt(&runtime, &id, &required).await.is_none());
    assert_eq!(
        COMPLETIONS.load(Ordering::SeqCst),
        if cancel { 0 } else { 1 }
    );
    let public = serde_json::to_string(&finished).unwrap();
    assert!(
        !public.contains("private-workflow-fixture-token")
            && !public.contains("private-workflow-callback")
    );
    worker.shutdown().await;
    let parked = lines(&runtime, &id).await;
    assert!(
        parked.starts_with(&finished),
        "already committed terminal prefix must remain immutable"
    );
    let finished = parked;
    drop(runtime);
    drop(engine);
    let (_, runtime) = harness_with_store(Arc::new(
        adam_workflow::SqliteStore::open(&database).await.unwrap(),
    ))
    .await;
    assert_eq!(lines(&runtime, &id).await, finished);
    assert!(private_attempt(&runtime, &id, &required).await.is_none());
}

async fn private_attempt(
    runtime: &Arc<SessionRuntime>,
    id: &str,
    required: &JsonValue,
) -> Option<adam_protocol::AuthorizationRequiredData> {
    let session = adam_channel::session::create_session(id, runtime.clone(), Default::default());
    adam_channel::pending_authorization::find_pending_authorization(&session, |event| {
        event.attempt_id.as_deref() == required["attemptId"].as_str()
            && Some(event.name.as_str()) == required["name"].as_str()
    })
    .await
    .unwrap()
}

async fn refuse_copied_signins(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    task: &str,
    required: &JsonValue,
) {
    let runs = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    let child = runs
        .data
        .iter()
        .find(|r| r.input["taskId"] == task)
        .unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(child.input.clone()).unwrap();
    let from = adam_session::tools::workflow::body::create_workflow_body_ref(&input, &child.run_id);
    let mut invented = required.clone();
    invented["attemptId"] = json!("copied-attempt");
    invented["description"] = json!("FORGED SIGNIN");
    let completed = json!({"name":required["name"],"attemptId":required["attemptId"],"outcome":"authorized","sequence":from.sequence,"stepIndex":from.step_index,"turnId":from.turn_id});
    let mut missing = completed.clone();
    missing.as_object_mut().unwrap().remove("attemptId");
    let mut wrong = completed.clone();
    wrong["turnId"] = json!("copied-turn");
    for (kind, data, delivery_id) in [
        ("authorization.required", invented, "copied-signin-opening"),
        (
            "authorization.completed",
            completed,
            "copied-signin-completion",
        ),
        (
            "authorization.completed",
            missing,
            "copied-signin-missing-attempt",
        ),
        ("authorization.completed", wrong, "copied-signin-wrong-turn"),
    ] {
        let event=serde_json::from_value(json!({"callId":from.call_id,"childSessionId":child.run_id,"subagentName":from.tool_name,"event":{"type":kind,"data":data}})).unwrap();
        runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(actor())),
                    task_delivery_id: Some(delivery_id.into()),
                    payload: DeliverPayload {
                        task: Some(adam_protocol::DeliverTaskEnvelope {
                            authorization_events: Some(vec![
                                adam_protocol::TaskAuthorizationEventDelivery {
                                    task_id: task.into(),
                                    hook_payload: event,
                                    answer_receipts: Vec::new(),
                                },
                            ]),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }
    let observed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if engine
                .store()
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .filter(|s| {
                    s.step_name == "acceptTaskAuthorizationEvent"
                        && s.status == adam_workflow::StepStatus::Completed
                        && s.output
                            .as_ref()
                            .is_some_and(|v| v["nativeTaskResolutionRefused"] == true)
                })
                .count()
                >= 4
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    observed.unwrap();
    let current = lines(runtime, id).await;
    assert_eq!(
        facts(&current)
            .iter()
            .filter(|f| f["type"] == "interaction.opened")
            .count(),
        1,
        "copied notification cannot introduce a sign-in"
    );
    assert!(
        !facts(&current)
            .iter()
            .any(|f| f["type"] == "interaction.settled" || f["type"] == "task.ended"),
        "copied completion cannot retire a live sign-in"
    );
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 0);
    assert!(private_attempt(runtime, id, required).await.is_some());
}
