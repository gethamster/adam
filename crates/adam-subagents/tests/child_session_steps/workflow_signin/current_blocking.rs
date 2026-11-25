//! Blocking authored workflow sign-ins retain their admitted current call and original turn.
use super::*;
use crate::current_task_questions::{facts, lines};
use adam_model::mock::{MockModelResponse, MockModelToolCall};

async fn wait_events(
    runtime: &Arc<SessionRuntime>,
    id: &str,
    ready: impl Fn(&[JsonValue]) -> bool,
) -> Vec<JsonValue> {
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let all = events(runtime, id).await;
            if ready(&all) {
                return all;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if result.is_err() {
        eprintln!("timed_out_legacy_events={:?}", events(runtime, id).await);
    }
    result.unwrap()
}
async fn wait_open(
    runtime: &Arc<SessionRuntime>,
    id: &str,
    attempt: &JsonValue,
) -> Result<Vec<JsonValue>, tokio::time::error::Elapsed> {
    wait_interaction(runtime, id, attempt, "interaction.opened").await
}
async fn wait_interaction(
    runtime: &Arc<SessionRuntime>,
    id: &str,
    attempt: &JsonValue,
    kind: &str,
) -> Result<Vec<JsonValue>, tokio::time::error::Elapsed> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let current = lines(runtime, id).await;
            if facts(&current)
                .iter()
                .any(|f| f["type"] == kind && f["data"]["interactionId"] == *attempt)
            {
                return current;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_workflow_signins_publish_current_attempts_and_preserve_their_turn_across_reopen()
{
    scenario(false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_blocking_signin_withdraws_only_its_original_owned_attempt() {
    scenario(true, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_workflow_signins_publish_current_attempts_and_preserve_parent_ownership() {
    scenario(false, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_nested_signin_withdraws_its_original_parent_attempt() {
    scenario(true, true).await;
}
async fn scenario(cancel: bool, nested: bool) {
    let _serial = SERIAL.lock().await;
    let adapter = channel();
    reset_provider();
    adam_session::workflow_callback_url::install_deployment_origin("https://fixture.example");
    clear_compiled_runtime_agent_bundle_cache();
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("blocking-signin.db");
    let (engine, runtime) = harness_with_store(Arc::new(
        adam_workflow::SqliteStore::open(&database).await.unwrap(),
    ))
    .await;
    set_default_child_session_runtime(adam_subagents::runtime::SubagentChildRuntime::new(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled()),
    ));
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let model = MockModel::respond(move |request| {
        let phase = seen.fetch_add(1, Ordering::SeqCst);
        if (nested && request.tool_results.is_empty()) || (!nested && phase == 0) {
            let name = if nested
                && !request
                    .user_messages
                    .iter()
                    .any(|m| m.contains("Nested sign-in fixture"))
            {
                "nested_person"
            } else {
                "signin_person"
            };
            MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(name, json!({}))],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("Blocking workflow finished")
        }
    });
    install_default_model_resolver(Arc::new(MockResolver(model.clone())));
    let worker = engine.spawn_worker();
    let accepted = runtime
        .create_delivery(RunInput {
            continuation_token: Some("current:blocking-signin".into()),
            auth: Some(actor()),
            capabilities: Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            }),
            ..RunInput::new(
                adapter,
                None,
                RunInputMessage {
                    message: Some(UserContent::text("Run blocking sign-ins")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let delivery =
        adam_channel::delivery::create_delivery(accepted.clone(), runtime.clone()).unwrap();
    let id = accepted.receipt.session_id;
    let initial = wait_events(&runtime, &id, |all| {
        all.iter()
            .any(|e| e["type"] == "authorization.required" && e["data"]["name"] == "workflow-first")
    })
    .await;
    let first = required(&initial, "workflow-first");
    let opened = wait_open(&runtime, &id, &first["attemptId"]).await;
    if opened.is_err() {
        worker.shutdown().await;
        if nested {
            let runs = engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 100,
                    ..Default::default()
                })
                .await
                .unwrap();
            let mut sources = Vec::new();
            for run in &runs.data {
                let steps = engine.store().list_steps(&run.run_id).await.unwrap();
                sources.push(json!({"run":run.run_id,"workflow":run.workflow_name,"status":run.status,"input":signin_source_summary(&run.input),"steps":steps.iter().map(|step|json!({"name":step.step_name,"status":step.status,"input":signin_source_summary(&step.input),"output":if step.step_name=="startWorkflowToolRun" {step.output.clone().unwrap_or_default()}else{signin_source_summary(step.output.as_ref().unwrap_or(&JsonValue::Null))}})).collect::<Vec<_>>()}));
            }
            eprintln!("nested_current_sources={}", json!(sources));
        }
        panic!(
            "actual blocking workflow sign-in has no current introduction: {:?}",
            lines(&runtime, &id).await
        );
    }
    let opened = opened.unwrap();
    let call = facts(&opened)
        .into_iter()
        .find(|f| f["type"] == "call.started")
        .unwrap()["data"]["callId"]
        .clone();
    let turn = facts(&opened)
        .into_iter()
        .find(|f| f["type"] == "turn.started")
        .unwrap()["data"]["turnId"]
        .clone();
    let interaction = facts(&opened)
        .into_iter()
        .find(|f| {
            f["type"] == "interaction.opened" && f["data"]["interactionId"] == first["attemptId"]
        })
        .unwrap();
    assert_eq!(interaction["scope"]["turnId"], turn);
    assert!(interaction["scope"].get("taskId").is_none());
    assert_eq!(interaction["data"]["subject"]["callId"], call);
    assert!(!facts(&opened).iter().any(|f| f["type"] == "turn.settled"));
    assert_eq!(count.load(Ordering::SeqCst), if nested { 2 } else { 1 });
    let waiting = tokio::time::timeout(
        Duration::from_secs(20),
        delivery.result::<JsonValue>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(waiting.status, adam_protocol::RequestStatus::AwaitingInput);
    assert_eq!(waiting.interactions.len(), 1);
    assert_eq!(
        waiting.interactions[0].interaction_id,
        first["attemptId"].as_str().unwrap()
    );
    drop(delivery);
    refuse_copied_reports(&engine, &runtime, &id, &call, &first, nested).await;
    if cancel {
        let accepted_cancel = runtime
            .dispatch_delivery_session(
                &id,
                adam_channel::delivery::DeliveryCommand::Control {
                    action: adam_channel::delivery::DeliveryControl::Cancel {
                        target: adam_channel::delivery::CancelTarget::Exact(
                            turn.as_str().unwrap().into(),
                        ),
                        task_id: None,
                        tasks: None,
                    },
                    auth: Some(Some(actor())),
                    idempotency_key: None,
                    delivery_id: None,
                    delivery: None,
                },
            )
            .await
            .unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let all = lines(&runtime, &id).await;
                if facts(&all).iter().any(|f| f["type"] == "turn.settled") {
                    break all;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if ended.is_err() {
            let runs = engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 100,
                    ..Default::default()
                })
                .await
                .unwrap();
            let mut steps = Vec::new();
            for run in &runs.data {
                for step in engine.store().list_steps(&run.run_id).await.unwrap() {
                    steps.push(json!({"run":run.run_id,"name":step.step_name,"status":step.status,"error":step.error}));
                }
            }
            eprintln!(
                "cancel_diagnostic={}",
                json!({"receipt":accepted_cancel.receipt,"legacy":events(&runtime,&id).await,"current":lines(&runtime,&id).await,"runs":runs.data.iter().map(|r|json!({"id":r.run_id,"status":r.status,"error":r.error})).collect::<Vec<_>>(),"steps":steps})
            );
        }
        let ended = ended.unwrap();
        let settled = facts(&ended)
            .into_iter()
            .filter(|f| {
                f["type"] == "interaction.settled"
                    && f["data"]["interactionId"] == first["attemptId"]
            })
            .collect::<Vec<_>>();
        let terminal = facts(&ended);
        assert_eq!(
            terminal
                .iter()
                .filter(|f| f["type"] == "turn.settled"
                    && f["data"]["turnId"] == turn
                    && f["data"]["outcome"] == "cancelled")
                .count(),
            1
        );
        assert_eq!(
            terminal
                .iter()
                .filter(|f| f["type"] == "call.settled"
                    && f["data"]["callId"] == call
                    && f["data"]["outcome"] == "interrupted")
                .count(),
            1
        );
        assert_eq!(settled.len(), 1);
        assert!(matches!(
            settled[0]["data"]["outcome"].as_str(),
            Some("withdrawn" | "failed")
        ));
        assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 0);
        assert_eq!(count.load(Ordering::SeqCst), if nested { 2 } else { 1 });
        if nested {
            refuse_retired_nested_report(&engine, &runtime, &id, &first["attemptId"]).await;
            assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 0);
            assert_eq!(count.load(Ordering::SeqCst), 2);
        }
        let session =
            adam_channel::session::create_session(&id, runtime.clone(), Default::default());
        assert!(
            adam_channel::pending_authorization::find_pending_authorization(&session, |e| e
                .attempt_id
                .as_deref()
                == first["attemptId"].as_str())
            .await
            .unwrap()
            .is_none()
        );
        drop(session);
        worker.shutdown().await;
        let ended = lines(&runtime, &id).await;
        drop(runtime);
        drop(engine);
        let (_, runtime) = harness_with_store(Arc::new(
            adam_workflow::SqliteStore::open(&database).await.unwrap(),
        ))
        .await;
        assert_eq!(lines(&runtime, &id).await, ended);
        return;
    }
    callback(&engine, &first).await;
    let next = wait_events(&runtime, &id, |all| {
        all.iter().any(|e| {
            e["type"] == "authorization.required" && e["data"]["name"] == "workflow-second"
        })
    })
    .await;
    let second = required(&next, "workflow-second");
    let before = wait_open(&runtime, &id, &second["attemptId"])
        .await
        .unwrap();
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 1);
    assert_eq!(
        facts(&before)
            .iter()
            .filter(|f| f["type"] == "interaction.settled"
                && f["data"]["interactionId"] == first["attemptId"]
                && f["data"]["outcome"] == "accepted")
            .count(),
        1
    );
    // The parent is held on its native receiving call, outside an active model step.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if !engine
                .store()
                .list_steps(&id)
                .await
                .unwrap()
                .iter()
                .any(|s| {
                    s.step_name == "turnStep" && s.status == adam_workflow::StepStatus::Running
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    worker.shutdown().await;
    let parked = lines(&runtime, &id).await;
    assert!(parked.starts_with(&before));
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
    assert_eq!(lines(&runtime, &id).await, parked);
    let worker = engine.spawn_worker();
    callback(&engine, &second).await;
    let asking = wait_events(&runtime, &id, |all| {
        all.iter()
            .filter(|e| e["type"] == "input.requested")
            .map(|e| e["data"]["requests"].as_array().map_or(0, Vec::len))
            .sum::<usize>()
            >= 2
    })
    .await;
    let a = question(&asking, "Workflow first question");
    let b = question(&asking, "Workflow second question");
    if nested {
        wait_open(&runtime, &id, &json!(a))
            .await
            .expect("nested first question has no current introduction");
        let questions = wait_open(&runtime, &id, &json!(b))
            .await
            .expect("nested second question has no current introduction");
        for id in [&a, &b] {
            assert!(
                facts(&questions)
                    .iter()
                    .any(|f| f["type"] == "interaction.opened"
                        && f["data"]["interactionId"] == *id
                        && f["scope"]["turnId"] == turn)
            );
        }
        assert!(
            !facts(&questions)
                .iter()
                .any(|f| f["type"] == "turn.settled")
        );
    }
    answer(&runtime, &id, &a, "first answer").await;
    let partial = wait_events(&runtime, &id, |all| {
        all.iter().any(|e| e["type"] == "input.resolved")
    })
    .await;
    assert!(!partial.iter().any(|e| e["type"] == "turn.completed"));
    assert_eq!(count.load(Ordering::SeqCst), if nested { 2 } else { 1 });
    answer(&runtime, &id, &b, "second answer").await;
    wait_events(&runtime, &id, |all| {
        all.iter().any(|e| e["type"] == "turn.completed")
    })
    .await;
    let final_lines = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let all = lines(&runtime, &id).await;
            if facts(&all).iter().any(|f| f["type"] == "turn.settled") {
                break all;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        facts(&final_lines)
            .iter()
            .filter(|f| f["type"] == "turn.started")
            .count(),
        1
    );
    assert_eq!(
        facts(&final_lines)
            .iter()
            .filter(|f| f["type"] == "turn.settled")
            .count(),
        1
    );
    assert_eq!(
        facts(&final_lines)
            .iter()
            .filter(|f| f["type"] == "call.settled" && f["data"]["callId"] == call)
            .count(),
        1
    );
    for attempt in [&first["attemptId"], &second["attemptId"]] {
        assert_eq!(
            facts(&final_lines)
                .iter()
                .filter(
                    |f| f["type"] == "interaction.opened" && f["data"]["interactionId"] == *attempt
                )
                .count(),
            1
        );
        assert_eq!(
            facts(&final_lines)
                .iter()
                .filter(|f| f["type"] == "interaction.settled"
                    && f["data"]["interactionId"] == *attempt
                    && f["data"]["outcome"] == "accepted")
                .count(),
            1
        );
    }
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 2);
    assert_eq!(count.load(Ordering::SeqCst), if nested { 4 } else { 2 });
    let public = serde_json::to_string(&final_lines).unwrap();
    assert!(
        !public.contains("private-workflow-fixture-token")
            && !public.contains("private-workflow-callback")
            && !public.contains("idp.example")
    );
    worker.shutdown().await;
    let final_lines = lines(&runtime, &id).await;
    drop(runtime);
    drop(engine);
    let (_, runtime) = harness_with_store(Arc::new(
        adam_workflow::SqliteStore::open(&database).await.unwrap(),
    ))
    .await;
    assert_eq!(lines(&runtime, &id).await, final_lines);
}

async fn refuse_copied_reports(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    call: &JsonValue,
    required: &JsonValue,
    nested: bool,
) {
    let runs = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    let run = runs
        .data
        .iter()
        .find(|r| {
            r.input["callId"] == *call
                && r.input["taskId"].is_null()
                && r.input["session"]["id"] == id
        })
        .unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(run.input.clone()).unwrap();
    let from = adam_session::tools::workflow::body::create_workflow_body_ref(&input, &run.run_id);
    let base = if nested {
        engine
            .store()
            .list_steps(id)
            .await
            .unwrap()
            .iter()
            .find(|s| {
                s.step_name == "admitNativeNestedWorkflowAuthorization"
                    && s.output.as_ref().is_some_and(|o| o["kind"] == "admitted")
            })
            .unwrap()
            .output
            .as_ref()
            .unwrap()["hookPayload"]
            .clone()
    } else {
        json!({"callId":from.call_id,"childSessionId":run.run_id,"subagentName":from.tool_name})
    };
    let mut invented = required.clone();
    invented["attemptId"] = json!("copied-blocking-signin");
    invented["description"] = json!("COPIED OPENING");
    let complete = json!({"name":required["name"],"attemptId":required["attemptId"],"turnId":from.turn_id,"sequence":from.sequence,"stepIndex":from.step_index,"outcome":"authorized"});
    let mut missing = complete.clone();
    missing.as_object_mut().unwrap().remove("attemptId");
    let mut wrong = complete.clone();
    wrong["turnId"] = json!("copied-turn");
    let mut reports = Vec::new();
    for (kind, data) in [
        ("authorization.required", invented),
        ("authorization.completed", complete.clone()),
        ("authorization.completed", missing),
        ("authorization.completed", wrong),
    ] {
        let mut event = base.clone();
        event["event"] = json!({"type":kind,"data":data});
        reports.push((event, from.clone()));
    }
    if nested {
        let mut child = base.clone();
        child["childSessionId"] = json!("copied-child-session");
        reports.push((child, from.clone()));
        let mut name = base.clone();
        name["subagentName"] = json!("copied-child-name");
        reports.push((name, from.clone()));
        let mut parent_run = from.clone();
        parent_run.run_id = "copied-parent-run".into();
        reports.push((base.clone(), parent_run));
        let mut parent_call = from.clone();
        parent_call.call_id = "copied-parent-call".into();
        let mut outcome = base.clone();
        outcome["event"] = json!({"type":"authorization.completed","data":complete});
        reports.push((outcome, parent_call));
    }
    let refusal_count = reports.len();
    for (event, from) in reports {
        let event = serde_json::from_value(event).unwrap();
        let message = adam_protocol::WorkflowToolRunMessage::Request(
            adam_protocol::WorkflowToolRunRequestMessage {
                from,
                input_source: None,
                request_owner: None,
                request_coordinates: None,
                reply_to: "copied-private-ack".into(),
                request: adam_protocol::WorkflowToolRequest::Authorization { event },
            },
        );
        engine
            .resume_hook(&input.owner.inbox, serde_json::to_value(message).unwrap())
            .await
            .unwrap();
    }
    let refused = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if engine
                .store()
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .filter(|s| {
                    s.step_name
                        == if nested {
                            "admitNativeNestedWorkflowAuthorization"
                        } else {
                            "admitNativeWorkflowAuthorization"
                        }
                        && s.status == adam_workflow::StepStatus::Completed
                        && s.output.as_ref().is_some_and(|o| o["kind"] == "refused")
                })
                .count()
                >= refusal_count
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let notices = events(runtime, id).await;
    assert!(
        refused.is_ok(),
        "copied child coordinates or parent identity bypassed native admission; required={}, completed={}",
        notices
            .iter()
            .filter(|e| e["type"] == "authorization.required")
            .count(),
        notices
            .iter()
            .filter(|e| e["type"] == "authorization.completed")
            .count()
    );
    let current = lines(runtime, id).await;
    assert_eq!(
        facts(&current)
            .iter()
            .filter(|f| f["type"] == "interaction.opened")
            .count(),
        1
    );
    assert!(
        !facts(&current)
            .iter()
            .any(|f| f["type"] == "interaction.settled" || f["type"] == "turn.settled")
    );
    let legacy = events(runtime, id).await;
    assert_eq!(
        legacy
            .iter()
            .filter(|e| e["type"] == "authorization.required")
            .count(),
        1
    );
    assert!(
        !legacy
            .iter()
            .any(|e| e["type"] == "authorization.completed")
    );
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 0);
}

fn signin_source_summary(value: &JsonValue) -> JsonValue {
    match value {
        JsonValue::Object(object) => JsonValue::Object(
            object
                .iter()
                .filter(|(key, _)| {
                    matches!(
                        key.as_str(),
                        "type"
                            | "callId"
                            | "childSessionId"
                            | "subagentName"
                            | "turnId"
                            | "sequence"
                            | "stepIndex"
                            | "attemptId"
                            | "name"
                            | "from"
                            | "execution"
                            | "taskId"
                            | "runId"
                            | "kind"
                            | "request"
                            | "inputSource"
                            | "requestOwner"
                            | "requestCoordinates"
                            | "event"
                            | "hookPayload"
                            | "toolName"
                            | "sessionId"
                            | "parentSessionId"
                            | "caller"
                            | "ok"
                            | "owner"
                            | "ownerId"
                            | "parentTurnId"
                            | "agentId"
                            | "turnCaller"
                    )
                })
                .map(|(key, value)| (key.clone(), signin_source_summary(value)))
                .collect(),
        ),
        JsonValue::Array(values) => {
            JsonValue::Array(values.iter().take(32).map(signin_source_summary).collect())
        }
        other => other.clone(),
    }
}

async fn refuse_retired_nested_report(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    attempt: &JsonValue,
) {
    let steps = engine.store().list_steps(id).await.unwrap();
    let refused = |s: &&adam_workflow::Step| {
        s.step_name == "admitNativeNestedWorkflowAuthorization"
            && s.output.as_ref().is_some_and(|o| o["kind"] == "refused")
    };
    let count = steps.iter().filter(refused).count();
    let source = steps
        .iter()
        .find(|s| {
            s.step_name == "admitNativeNestedWorkflowAuthorization"
                && s.output.as_ref().is_some_and(|o| {
                    o["kind"] == "admitted"
                        && o["hookPayload"]["event"]["type"] == "authorization.required"
                })
        })
        .unwrap();
    let mut report: adam_protocol::WorkflowToolRunRequestMessage =
        serde_json::from_value(source.input["message"].clone()).unwrap();
    report.reply_to = "copied-retired-ack".into();
    let run = engine.store().get_run(&report.from.run_id).await.unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(run.input).unwrap();
    engine
        .resume_hook(
            &input.owner.inbox,
            serde_json::to_value(adam_protocol::WorkflowToolRunMessage::Request(report)).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if engine
                .store()
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .filter(refused)
                .count()
                > count
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let snapshot = lines(runtime, id).await;
    let current = facts(&snapshot);
    assert_eq!(
        current
            .iter()
            .filter(|f| f["type"] == "interaction.opened" && f["data"]["interactionId"] == *attempt)
            .count(),
        1
    );
    assert_eq!(current.iter().filter(|f|f["type"]=="interaction.settled" && f["data"]["interactionId"]==*attempt).count(),1);
    assert_eq!(
        events(runtime, id)
            .await
            .iter()
            .filter(|e| e["type"] == "authorization.required" && e["data"]["attemptId"] == *attempt)
            .count(),
        1
    );
}
