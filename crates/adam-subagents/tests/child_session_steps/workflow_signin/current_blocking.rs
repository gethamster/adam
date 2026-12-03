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
    if crate::run_isolated(
        module_path!(),
        "blocking_workflow_signins_publish_current_attempts_and_preserve_their_turn_across_reopen",
    )
    .await
    {
        return;
    }
    scenario(false, false, false, false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_blocking_signin_withdraws_only_its_original_owned_attempt() {
    if crate::run_isolated(
        module_path!(),
        "cancelling_a_blocking_signin_withdraws_only_its_original_owned_attempt",
    )
    .await
    {
        return;
    }
    scenario(true, false, false, false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_workflow_signins_publish_current_attempts_and_preserve_parent_ownership() {
    if crate::run_isolated(
        module_path!(),
        "nested_workflow_signins_publish_current_attempts_and_preserve_parent_ownership",
    )
    .await
    {
        return;
    }
    scenario(false, true, false, false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_nested_signin_withdraws_its_original_parent_attempt() {
    if crate::run_isolated(
        module_path!(),
        "cancelling_a_nested_signin_withdraws_its_original_parent_attempt",
    )
    .await
    {
        return;
    }
    scenario(true, true, false, false, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_question_response_with_both_answers_waits_for_actual_completion() {
    if crate::run_isolated(
        module_path!(),
        "nested_question_response_with_both_answers_waits_for_actual_completion",
    )
    .await
    {
        return;
    }
    scenario(false, true, true, false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_nested_answer_survives_parent_owner_sqlite_reopen() {
    if crate::run_isolated(
        module_path!(),
        "partial_nested_answer_survives_parent_owner_sqlite_reopen",
    )
    .await
    {
        return;
    }
    scenario(false, true, false, true, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_nested_child_has_one_current_opening_and_its_own_call_lifecycle() {
    if crate::run_isolated(
        module_path!(),
        "native_nested_child_has_one_current_opening_and_its_own_call_lifecycle",
    )
    .await
    {
        return;
    }
    scenario(false, true, false, true, true).await;
}
async fn scenario(
    cancel: bool,
    nested: bool,
    together: bool,
    partial_reopen: bool,
    child_facts: bool,
) {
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
    if child_facts {
        controls::assert_child_opened(&engine, &runtime, &id, &turn).await;
        controls::refuse_copied_child_settlements(&engine, &runtime, &id).await;
    }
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
        if child_facts {
            controls::assert_child_lifecycle(&runtime, &id, &turn, &call, "interrupted").await;
        }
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
    install_default_model_resolver(Arc::new(MockResolver(model.clone())));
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
    {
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
    if nested {
        controls::refuse_copied_question_answers(&engine, &runtime, &id, &a, &b).await;
    }
    let (engine, runtime, worker, final_response) = if together {
        let response = controls::current_answers(
            &runtime,
            &id,
            &[(&a, "first answer"), (&b, "second answer")],
        )
        .await;
        (engine, runtime, worker, response)
    } else {
        let first_response = controls::current_answer(&runtime, &id, &a, "first answer").await;
        let partial = wait_events(&runtime, &id, |all| {
            all.iter().any(|e| e["type"] == "input.resolved")
        })
        .await;
        assert!(!partial.iter().any(|e| e["type"] == "turn.completed"));
        assert_eq!(count.load(Ordering::SeqCst), if nested { 2 } else { 1 });
        let current = wait_interaction(&runtime, &id, &json!(a), "interaction.settled").await;
        if current.is_err() {
            controls::dump_question_sources(&engine, &runtime).await;
        }
        let current = current.expect("actual answer has no current settlement");
        assert!(!facts(&current).iter().any(|f| {
            f["type"] == "interaction.settled" && f["data"]["interactionId"] == b
                || f["type"] == "turn.settled"
        }));
        let result = tokio::time::timeout(
            Duration::from_secs(20),
            first_response.result::<JsonValue>(Default::default()),
        )
        .await
        .expect("partial response did not settle")
        .unwrap();
        assert_eq!(result.status, adam_protocol::RequestStatus::AwaitingInput);
        assert_eq!(
            result
                .interactions
                .iter()
                .map(|i| i.interaction_id.as_str())
                .collect::<Vec<_>>(),
            vec![b.as_str()]
        );
        let (engine, runtime, worker) = if partial_reopen {
            worker.shutdown().await;
            let parked = lines(&runtime, &id).await;
            drop(runtime);
            drop(engine);
            let (engine, runtime) = harness_with_store(Arc::new(
                adam_workflow::SqliteStore::open(&database).await.unwrap(),
            ))
            .await;
            set_default_child_session_runtime(adam_subagents::runtime::SubagentChildRuntime::new(
                SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled()),
            ));
            install_default_model_resolver(Arc::new(MockResolver(model.clone())));
            assert_eq!(lines(&runtime, &id).await, parked);
            let worker = engine.spawn_worker();
            (engine, runtime, worker)
        } else {
            (engine, runtime, worker)
        };
        let response = controls::current_answer(&runtime, &id, &b, "second answer").await;
        (engine, runtime, worker, response)
    };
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
    {
        let response = final_response;
        let result = tokio::time::timeout(
            Duration::from_secs(20),
            response.result::<JsonValue>(Default::default()),
        )
        .await
        .expect("final nested response did not finish")
        .unwrap();
        assert_eq!(result.status, adam_protocol::RequestStatus::Completed);
        assert!(result.interactions.is_empty());
    }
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
    for question in [&a, &b] {
        assert_eq!(
            facts(&final_lines)
                .iter()
                .filter(|f| f["type"] == "interaction.settled"
                    && f["data"]["interactionId"] == *question
                    && f["data"]["outcome"] == "answered")
                .count(),
            1
        );
    }
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 2);
    if child_facts {
        controls::assert_child_lifecycle(&runtime, &id, &turn, &call, "completed").await;
        controls::refuse_repeated_child_settlement(&engine, &runtime, &id).await;
    }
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

#[path = "current_blocking/controls.rs"]
mod controls;
use controls::{refuse_copied_reports, refuse_retired_nested_report, signin_source_summary};
