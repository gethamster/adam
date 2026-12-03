//! A native task may ask after its originating current turn has ended.
use super::*;
use adam_model::mock::{MockModelResponse, MockModelToolCall};
use serde_json::json;

pub(crate) async fn lines(runtime: &Arc<SessionRuntime>, session: &str) -> Vec<JsonValue> {
    let tail = runtime.get_session_line_tail(session).await.unwrap();
    let mut reader = runtime
        .get_session_lines(session, Default::default())
        .await
        .unwrap();
    let mut result = Vec::new();
    for _ in 0..=tail {
        result.push(serde_json::from_slice(&reader.next().await.unwrap().unwrap()).unwrap());
    }
    result
}
pub(crate) fn facts(lines: &[JsonValue]) -> Vec<&JsonValue> {
    lines
        .iter()
        .flat_map(|line| line["facts"].as_array().unwrap())
        .collect()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_native_task_question_is_scoped_to_the_live_task_after_its_turn_ends() {
    if crate::run_isolated(
        module_path!(),
        "a_native_task_question_is_scoped_to_the_live_task_after_its_turn_ends",
    )
    .await
    {
        return;
    }
    scenario(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_task_cancellation_withdraws_its_question_once_across_cold_reopen() {
    if crate::run_isolated(
        module_path!(),
        "native_task_cancellation_withdraws_its_question_once_across_cold_reopen",
    )
    .await
    {
        return;
    }
    scenario(true).await;
}
async fn scenario(cancel: bool) {
    let _serial = SERIAL.lock().await;
    workflow_ask::CONTROLS.lock().unwrap().clear();
    workflow_ask::FACTS.lock().unwrap().clear();
    let adapter = workflow_ask::channel();
    clear_compiled_runtime_agent_bundle_cache();
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("current-task-question.db");
    let (engine, runtime) = harness_with_store(Arc::new(
        adam_workflow::SqliteStore::open(&database).await.unwrap(),
    ))
    .await;
    let tier = adam_subagents::runtime::SubagentChildRuntime::new(SubagentTierConfig::new(
        engine.clone(),
        RuntimeCompiledArtifactsSource::bundled(),
    ));
    set_default_child_session_runtime(tier);
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = count.clone();
    let model =
        MockModel::respond(
            move |_| match seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => MockModelResponse {
                    tool_calls: vec![MockModelToolCall::new("ask_background", json!({}))],
                    ..Default::default()
                },
                1 => MockModelResponse::from("Background work continues"),
                _ => MockModelResponse::from("Background questions settled"),
            },
        );
    install_default_model_resolver(Arc::new(MockResolver(model.clone())));
    let worker = engine.spawn_worker();
    let accepted = runtime
        .create_delivery(RunInput {
            continuation_token: Some("current:task-questions".into()),
            auth: Some(workflow_ask::actor()),
            capabilities: Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            }),
            ..RunInput::new(
                adapter,
                None,
                RunInputMessage {
                    message: Some(UserContent::text("Start background questions")),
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
        let current = lines(&runtime, &id).await;
        let runs = engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        let steps = engine.store().list_steps(&id).await.unwrap();
        eprintln!(
            "opening={current:?}; runs={:?}; steps={:?}; model_calls={}",
            runs.data
                .iter()
                .map(|r| (&r.run_id, r.status, &r.error))
                .collect::<Vec<_>>(),
            steps
                .iter()
                .map(|s| (&s.step_name, s.status, &s.output, &s.error))
                .collect::<Vec<_>>(),
            count.load(std::sync::atomic::Ordering::SeqCst)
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
    let control = workflow_ask::CONTROLS
        .lock()
        .unwrap()
        .iter()
        .find(|(session, _)| session == &id)
        .unwrap()
        .1
        .clone();
    engine
        .resume_hook(
            &control,
            json!({"method":"POST","url":"https://fixture.invalid/ask-now"}),
        )
        .await
        .unwrap();
    let observed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let steps = engine.store().list_steps(&id).await.unwrap();
            if steps.iter().any(|s| {
                s.status == adam_workflow::StepStatus::Completed
                    && (s.step_name == "publishRelayedInput"
                        || (s.step_name == "emitRecordedTaskInputRequest"
                            && s.output
                                .as_ref()
                                .is_some_and(|v| v["relayAdmission"].is_null())))
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    observed.unwrap();
    let current = lines(&runtime, &id).await;
    let opened: Vec<_> = facts(&current)
        .into_iter()
        .filter(|f| f["type"] == "interaction.opened")
        .collect();
    assert_eq!(
        opened.len(),
        1,
        "a live task question lacks current admission: {current:?}"
    );
    let question = opened[0]["data"]["interactionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(opened[0]["scope"]["taskId"], task);
    assert!(opened[0]["scope"].get("turnId").is_none());
    assert!(opened[0]["data"]["request"].get("action").is_none());
    worker.shutdown().await;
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
    assert_eq!(lines(&runtime, &id).await, current);
    let worker = engine.spawn_worker();
    if !cancel {
        refuse_copied_notifications(&engine, &runtime, &id, &task, &question).await;
    }
    if cancel {
        let runs = engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap()
            .data;
        let child = runs.iter().find(|r| r.input["taskId"] == task).unwrap();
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
        runtime
            .dispatch_session(
                &id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(adam_protocol::SessionAuthContext {
                        principal_id: "bob".into(),
                        ..workflow_ask::actor()
                    })),
                    payload: DeliverPayload {
                        input_responses: Some(vec![adam_protocol::InputResponse {
                            request_id: question.clone(),
                            text: Some("retained task answer".into()),
                            option_id: None,
                        }]),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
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
        .filter(|f| f["type"] == "interaction.settled" && f["data"]["interactionId"] == question)
        .collect();
    assert_eq!(
        settled.len(),
        1,
        "one actual owner answer settles its question: {finished:?}"
    );
    assert_eq!(
        settled[0]["data"]["outcome"],
        if cancel { "withdrawn" } else { "answered" }
    );
    assert_eq!(settled[0]["scope"]["taskId"], task);
    if cancel {
        assert!(settled[0]["data"].get("response").is_none());
    } else {
        assert_eq!(
            settled[0]["data"]["response"]["text"],
            "retained task answer"
        );
    }
    worker.shutdown().await;
    drop(runtime);
    drop(engine);
    let (_, runtime) = harness_with_store(Arc::new(
        adam_workflow::SqliteStore::open(&database).await.unwrap(),
    ))
    .await;
    assert_eq!(lines(&runtime, &id).await, finished);
}

async fn refuse_copied_notifications(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    task: &str,
    question: &str,
) {
    let runs = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data;
    let child = runs.iter().find(|r| r.input["taskId"] == task).unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(child.input.clone()).unwrap();
    let from = adam_session::tools::workflow::body::create_workflow_body_ref(&input, &child.run_id);
    let source =
        serde_json::to_string(&("workflow-tool", &child.run_id, Option::<String>::None)).unwrap();
    let fake=serde_json::from_value(json!({"inputSource":source,"replyTo":"copied-question-hook","sequence":from.sequence,"stepIndex":from.step_index,"taskId":task,"turnId":from.turn_id,
        "request":{"requestId":"copied-question-hook","kind":"question","prompt":"FORGED QUESTION","allowFreeform":true,"action":{"kind":"tool-call","callId":from.call_id,"toolName":from.tool_name,"input":from.input}}})).unwrap();
    runtime
        .dispatch_session(
            id,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(workflow_ask::actor())),
                task_delivery_id: Some("forged-question-introduction".into()),
                payload: DeliverPayload {
                    task: Some(adam_protocol::DeliverTaskEnvelope {
                        input_requests: Some(vec![fake]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let steps = engine.store().list_steps(id).await.unwrap();
            if steps
                .iter()
                .filter(|s| {
                    s.step_name == "observeNativeTaskQuestions"
                        && s.status == adam_workflow::StepStatus::Completed
                })
                .count()
                >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = lines(runtime, id).await;
    assert_eq!(
        facts(&before)
            .iter()
            .filter(|f| f["type"] == "interaction.opened")
            .count(),
        1,
        "copied source must not introduce a question"
    );
    let child_request = question.strip_prefix(&format!("{task}:")).unwrap();
    let event=serde_json::from_value(json!({"inputSource":source,"callId":from.call_id,"childSessionId":child.run_id,"subagentName":from.tool_name,
        "event":{"type":"input.resolved","data":{"sequence":from.sequence,"stepIndex":from.step_index,"turnId":from.turn_id,"resolutions":[{"kind":"question","outcome":"answered","requestId":child_request,"response":{"requestId":child_request,"text":"FORGED ANSWER"}}]}}})).unwrap();
    runtime
        .dispatch_session(
            id,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(workflow_ask::actor())),
                task_delivery_id: Some("forged-question-answer".into()),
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
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let steps = engine.store().list_steps(id).await.unwrap();
            if steps.iter().any(|s| {
                s.step_name == "acceptTaskAuthorizationEvent"
                    && s.status == adam_workflow::StepStatus::Completed
                    && s.output
                        .as_ref()
                        .is_some_and(|v| v["nativeTaskResolutionRefused"] == true)
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let after = lines(runtime, id).await;
    assert!(
        !facts(&after)
            .iter()
            .any(|f| f["type"] == "interaction.settled" || f["type"] == "task.ended"),
        "copied ACK cannot settle or retire live owned work"
    );
}
