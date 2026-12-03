//! Actual session-owned task waits on the compiled native tool and real background workflow.
use super::*;
use adam_definitions::tool::DispatchAction;
use std::sync::LazyLock;
const WORK: &str = "workflow//session-channel//wait-work";
static RELEASES: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Default::default);

pub(crate) fn compiled_task_wait() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        name: "task_wait".into(),
        source_id: "task_wait".into(),
        logical_path: "tools/task_wait.rs".into(),
        description: adam_tools::tools::task_wait::TASK_WAIT_DESCRIPTION.into(),
        input_schema: Some(adam_tools::tools::task_wait::task_wait_input_schema()),
        behavior: Some(CompiledToolBehavior {
            handling: Some(CompiledToolHandling::Dispatch {
                action: DispatchAction::TaskWait,
            }),
            ..Default::default()
        }),
        has_execute: false,
        ..super::compiled_tool()
    }
}
pub(crate) fn compiled_wait_work() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        name: "wait_work".into(), source_id: "wait_work".into(), logical_path: "tools/wait_work.rs".into(),
        description: "Run an independent background job.".into(),
        execution: Some(adam_compiler::manifest::BackgroundExecution),
        input_schema: Some(json!({"type":"object","properties":{"job":{"type":"string"}},"required":["job"],"additionalProperties":false}).as_object().unwrap().clone()),
        behavior: Some(CompiledToolBehavior { handling: Some(CompiledToolHandling::WorkflowTool { workflow_id: WORK.into() }), ..Default::default() }),
        ..super::compiled_tool()
    }
}
pub(crate) fn wait_work() -> ToolDefinition {
    let body: WorkflowToolExecuteFn = Arc::new(|input, ctx| {
        Box::pin(async move {
            let gate = ctx.create_webhook(WebhookOptions::default())?;
            gate.get_conflict().await?;
            let job = input["job"].as_str().unwrap().to_owned();
            RELEASES
                .lock()
                .unwrap()
                .insert(job.clone(), gate.token().into());
            let abort = ctx.abort().clone();
            tokio::select! {
                biased;
                () = abort.cancelled() => Err(adam_definitions::tool::ToolError::message("cancelled")),
                released = gate.next() => { released?; Ok(ToolOutcome::Value(json!({"job":job,"result":"finished once"}))) }
            }
        })
    });
    adam_session::tools::registry::register_workflow(WORK, body.clone());
    let mut tool = super::tool();
    tool.description = compiled_wait_work().description;
    tool.input_schema = compiled_wait_work().input_schema.unwrap();
    tool.execution = ToolExecution::Background {
        workflow_id: WORK.into(),
        execute: body,
    };
    tool.behavior = compiled_wait_work().behavior;
    tool
}

async fn setup_wait(
    jobs: usize,
    timeout: JsonValue,
) -> (
    Arc<Engine>,
    Arc<SessionRuntime>,
    Prompts,
    String,
    adam_workflow::WorkerHandle,
) {
    RELEASES.lock().unwrap().clear();
    FACTS.lock().unwrap().clear();
    let adapter = channel();
    clear_compiled_runtime_agent_bundle_cache();
    let (engine, runtime) = harness().await;
    set_default_child_session_runtime(adam_subagents::runtime::SubagentChildRuntime::new(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled()),
    ));
    let prompts: Prompts = Arc::default();
    let seen = prompts.clone();
    install_default_model_resolver(Arc::new(MockResolver(MockModel::respond(move |request| {
        let mut seen = seen.lock().unwrap();
        let call = seen.len();
        seen.push(request.clone());
        if call == 0 && jobs > 0 {
            MockModelResponse {
                tool_calls: (0..jobs)
                    .map(|i| MockModelToolCall::new("wait_work", json!({"job":format!("job-{i}")})))
                    .collect(),
                ..Default::default()
            }
        } else if call == usize::from(jobs > 0) {
            MockModelResponse {
                text: Some("I will wait for a useful result.".into()),
                tool_calls: vec![MockModelToolCall {
                    name: "task_wait".into(),
                    input: Some(timeout.clone()),
                    id: Some("wait-original".into()),
                }],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("Wait ended")
        }
    }))));
    let worker = engine.spawn_worker();
    let handle = runtime
        .create_session(RunInput::new(
            adapter,
            Some(actor()),
            RunInputMessage {
                message: Some(UserContent::text("Run the jobs and wait")),
                ..Default::default()
            },
            RunMode::Conversation,
        ))
        .await
        .unwrap();
    let session = handle.session_id.clone();
    drop(handle);
    drive_to(&engine, &prompts, 2).await;
    (engine, runtime, prompts, session, worker)
}
fn wait_result(prompts: &Prompts) -> adam_model::mock::MockModelToolResult {
    prompts
        .lock()
        .unwrap()
        .iter()
        .flat_map(|r| r.tool_results.iter())
        .find(|r| r.name == "task_wait")
        .cloned()
        .expect("native task_wait result")
}
async fn drive_to(engine: &Arc<Engine>, prompts: &Prompts, count: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while prompts.lock().unwrap().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Leave the one real worker in charge through the owner's durable park. Calling
        // execute_once here would explicitly reacquire its lease and interrupt in-flight work.
        let mut previous = None;
        let mut stable = 0;
        loop {
            let runs = engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1000,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(
                runs.data.iter().all(|r| r.status != RunStatus::Failed),
                "{:?}",
                runs.data
            );
            let total = runs.data.iter().map(|r| r.event_count).sum::<u64>();
            if previous == Some(total) {
                stable += 1;
            } else {
                stable = 0;
                previous = Some(total);
            }
            if stable >= 10 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn assert_deadline(engine: &Arc<Engine>, session: &str, milliseconds: i64) {
    let events = adam_workflow::store::load_all_events(engine.store().as_ref(), session)
        .await
        .unwrap();
    let starts: Vec<i64> = events
        .iter()
        .filter_map(|e| match &e.data {
            adam_workflow::model::EventData::StepCompleted {
                step_name: Some(name),
                result,
                ..
            } if name == "startTaskToolCalls" => result.as_i64(),
            _ => None,
        })
        .collect();
    let waits: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.data {
            adam_workflow::model::EventData::WaitCreated { resume_at } => {
                Some(resume_at.timestamp_millis())
            }
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 1, "one journaled call-start across replay");
    assert_eq!(
        waits,
        vec![starts[0] + milliseconds],
        "one stable durable wait deadline"
    );
}
async fn release(engine: &Arc<Engine>, prompts: &Prompts, job: &str) {
    let token = RELEASES.lock().unwrap()[job].clone();
    engine
        .resume_hook(
            &token,
            json!({"method":"POST","url":"https://fixture.invalid/release"}),
        )
        .await
        .unwrap();
    let count = prompts.lock().unwrap().len() + 1;
    drive_to(engine, prompts, count).await;
}
#[tokio::test]
async fn native_task_wait_without_work_returns_original_call_immediately() {
    if crate::run_isolated(
        module_path!(),
        "native_task_wait_without_work_returns_original_call_immediately",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (_engine, runtime, prompts, session, worker) = setup_wait(0, json!({})).await;
    assert_eq!(prompts.lock().unwrap().len(), 2);
    let result = wait_result(&prompts);
    assert_eq!(result.id, "wait-original");
    assert!(!result.is_error);
    assert!(result.output.to_string().contains("No tasks are working"));
    assert!(
        events(&runtime, &session)
            .await
            .iter()
            .any(|e| e["type"] == "turn.completed")
    );
    worker.shutdown().await;
}
#[tokio::test]
async fn native_task_wait_first_result_resumes_same_turn_and_keeps_other_work_alive() {
    if crate::run_isolated(
        module_path!(),
        "native_task_wait_first_result_resumes_same_turn_and_keeps_other_work_alive",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session, worker) = setup_wait(2, json!({})).await;
    assert_eq!(prompts.lock().unwrap().len(), 2);
    assert_deadline(&engine, &session, 1_800_000).await;
    let before = events(&runtime, &session).await;
    let waiting = client_summary(&before);
    assert_eq!(
        waiting.work.waiting,
        Some(adam_client::session_utils::WaitingOn::Work)
    );
    assert_eq!(waiting.work.runtime_calls.len(), 1);
    assert_eq!(waiting.work.runtime_calls[0].call_id, "wait-original");

    assert!(
        !before.iter().any(|e| e["type"] == "turn.completed"),
        "{before:?}"
    );
    drive_to(&engine, &prompts, 2).await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        2,
        "replay cannot duplicate model work"
    );
    release(&engine, &prompts, "job-0").await;
    let result = wait_result(&prompts);
    assert_eq!(result.id, "wait-original");
    assert!(
        result.output.to_string().contains("completed"),
        "{result:?}"
    );
    assert!(
        result
            .output
            .to_string()
            .contains("1 task(s) remain working"),
        "{result:?}"
    );
    assert_eq!(prompts.lock().unwrap().len(), 3);
    let after = events(&runtime, &session).await;
    let settled = client_summary(&after);
    assert!(settled.work.runtime_calls.is_empty());
    assert_eq!(settled.work.waiting, None);

    assert_eq!(
        after
            .iter()
            .filter(|e| e["type"] == "turn.completed")
            .count(),
        1,
        "{after:?}"
    );
    release(&engine, &prompts, "job-1").await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        4,
        "remaining work delivers automatically"
    );
    worker.shutdown().await;
}
#[tokio::test]
async fn native_task_wait_owner_message_interrupts_without_stopping_work() {
    if crate::run_isolated(
        module_path!(),
        "native_task_wait_owner_message_interrupts_without_stopping_work",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session, worker) = setup_wait(1, json!({})).await;
    runtime
        .dispatch_session(
            &session,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(actor())),
                payload: DeliverPayload {
                    message: Some(UserContent::text("Change the plan now")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive_to(&engine, &prompts, 3).await;
    let result = wait_result(&prompts);
    assert!(
        result.output.to_string().contains("new message arrived"),
        "{result:?}"
    );
    assert!(
        prompts
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .user_messages
            .iter()
            .any(|m| m.contains("Change the plan now"))
    );
    release(&engine, &prompts, "job-0").await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        4,
        "interrupt must not cancel task"
    );
    worker.shutdown().await;
}
#[tokio::test]
async fn native_task_wait_timeout_keeps_work_running_and_uses_one_durable_deadline() {
    if crate::run_isolated(
        module_path!(),
        "native_task_wait_timeout_keeps_work_running_and_uses_one_durable_deadline",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, _, prompts, session, worker) = setup_wait(1, json!({"timeoutSeconds":1})).await;
    assert_eq!(prompts.lock().unwrap().len(), 2);
    assert_deadline(&engine, &session, 1000).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    drive_to(&engine, &prompts, 3).await;
    let result = wait_result(&prompts);
    assert!(
        result.output.to_string().contains("Stopped waiting"),
        "{result:?}"
    );
    assert_eq!(prompts.lock().unwrap().len(), 3);
    release(&engine, &prompts, "job-0").await;
    assert_eq!(prompts.lock().unwrap().len(), 4);
    worker.shutdown().await;
}

#[tokio::test]
async fn native_task_wait_keeps_foreign_message_queued_across_replay() {
    if crate::run_isolated(
        module_path!(),
        "native_task_wait_keeps_foreign_message_queued_across_replay",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session, worker) =
        setup_wait(1, json!({"timeoutSeconds":86_400})).await;
    assert_deadline(&engine, &session, 86_400_000).await;
    let mut foreign = actor();
    foreign.principal_id = "foreign-human".into();
    runtime
        .dispatch_session(
            &session,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(foreign)),
                payload: DeliverPayload {
                    message: Some(UserContent::text("Another speaker's later work")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive_to(&engine, &prompts, 2).await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        2,
        "another speaker cannot interrupt this owner's wait"
    );
    assert_deadline(&engine, &session, 86_400_000).await;
    release(&engine, &prompts, "job-0").await;
    {
        let seen = prompts.lock().unwrap();
        assert!(seen.len() >= 3);
        assert!(
            !seen[2]
                .user_messages
                .iter()
                .any(|m| m.contains("Another speaker's later work")),
            "foreign input stays outside this turn"
        );
    }
    worker.shutdown().await;
}
