use super::*;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use futures::StreamExt;
use std::sync::Mutex;

#[path = "request_owner_liveness/request_withdrawal.rs"]
mod request_withdrawal;

#[derive(Clone)]
struct Gate {
    phase: usize,
    session: String,
    turn: String,
    token: String,
}

#[derive(Default)]
struct Observed {
    gates: Mutex<Vec<Gate>>,
}

fn question_tool(observed: Arc<Observed>) -> adam_definitions::tool::ToolDefinition {
    workflow_tool(
        "native-request-owner/questions",
        "Ask after an actual held callback.",
        json!({"type":"object","properties":{},"additionalProperties":false}),
        false,
        Arc::new(move |_, ctx| {
            let observed = observed.clone();
            Box::pin(async move {
                for phase in [1, 2] {
                    let gate = ctx.create_webhook(Default::default())?;
                    gate.get_conflict().await?;
                    {
                        let mut gates = observed.gates.lock().unwrap();
                        if !gates.iter().any(|existing| existing.token == gate.token()) {
                            gates.push(Gate {
                                phase,
                                session: ctx.session().id.clone(),
                                turn: ctx.session().turn.id.clone(),
                                token: gate.token().into(),
                            });
                        }
                    }
                    let abort = ctx.abort();
                    tokio::select! {
                        request = gate.next() => { request?; },
                        _ = abort.cancelled() => return Err(adam_definitions::tool::ToolError::Cancelled),
                    }
                    let answer = ctx
                        .ask(adam_definitions::tool::ToolInputRequest {
                            prompt: format!("Native owner question {phase}"),
                            allow_freeform: Some(true),
                            display: None,
                            options: None,
                        })
                        .await?;
                    assert_eq!(answer.text.as_deref(), Some("continue"));
                }
                let late = ctx.create_webhook(Default::default())?;
                late.get_conflict().await?;
                {
                    let mut gates = observed.gates.lock().unwrap();
                    if !gates.iter().any(|gate| gate.token == late.token()) {
                        gates.push(Gate {
                            phase: 3,
                            session: ctx.session().id.clone(),
                            turn: ctx.session().turn.id.clone(),
                            token: late.token().into(),
                        });
                    }
                }
                Ok(ToolOutcome::Value(json!({"answered":true})))
            })
        }),
    )
}

fn owner_app(observed: Arc<Observed>) -> TestApp {
    let mut agent =
        adam_definitions::agent::AgentDefinition::new(adam_test_runtime::TEST_DEFAULT_MODEL_ID);
    agent.experimental =
        Some(serde_json::from_value(json!({"workflow":{"retention":"default"}})).unwrap());
    let model = MockModel::respond(|request| {
        use adam_context::ContextReaderExt;
        let child = adam_context::current_context().is_some_and(|ctx| {
            ctx.lock()
                .get(&adam_context::keys::PARENT_SESSION_KEY)
                .is_some()
        });
        if child {
            if request
                .tool_results
                .iter()
                .any(|result| result.name == "question" && result.output["answered"] == true)
            {
                return MockModelResponse::from("CHILD_OWNER_DONE");
            }
            // A steering message interrupts the child's unfinished question, so the child asks
            // again with a fresh call.
            let interrupted = request
                .tool_results
                .iter()
                .filter(|result| result.name == "question")
                .count();
            let id = if interrupted == 0 {
                "child-question".to_string()
            } else {
                format!("child-question-{interrupted}")
            };
            return MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: "question".into(),
                    input: Some(json!({})),
                    id: Some(id),
                }],
                ..Default::default()
            };
        }
        let last = request.last_user_message.as_deref().unwrap_or_default();
        let action = if last == "OWNER start" {
            Some((
                "owner-original",
                "agent",
                json!({"message":"CHILD_OWNER original"}),
            ))
        } else if let Some(agent) = last.strip_prefix("OWNER steer ") {
            Some((
                "owner-later",
                "agent",
                json!({"agentId":agent,"message":"CHILD_OWNER later"}),
            ))
        } else if last == "OWNER block" {
            Some(("owner-blocking", "question", json!({})))
        } else {
            None
        };
        if let Some((id, name, input)) = action
            && !request.tool_results.iter().any(|result| result.id == id)
        {
            return MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: name.into(),
                    input: Some(input),
                    id: Some(id.into()),
                }],
                ..Default::default()
            };
        }
        MockModelResponse::from("OWNER_PARENT_READY")
    });
    TestApp::named("native-request-owner-liveness")
        .with_agent(agent)
        .with_model(Arc::new(model))
        .with_tool("question", question_tool(observed))
}

fn directory() -> tempfile::TempDir {
    if let Some(root) = std::env::var_os("ADAM_REQUEST_OWNER_DIAGNOSTIC_OUTPUT") {
        let mut dir = tempfile::Builder::new()
            .prefix("request-owner-")
            .tempdir_in(root)
            .unwrap();
        eprintln!(
            "native_request_owner_SQLite_directory={}",
            dir.path().display()
        );
        dir.disable_cleanup(true);
        dir
    } else {
        tempfile::tempdir().unwrap()
    }
}

fn alice() -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","principalId":"alice","principalType":"user"})).unwrap()
}

async fn start(runtime: &TestRuntime, message: &str) -> String {
    let mut input = RunInput::new(
        adam_channel::ChannelAdapter::bare("http"),
        Some(alice()),
        RunInputMessage {
            message: Some(message.into()),
            ..Default::default()
        },
        adam_protocol::RunMode::Conversation,
    );
    input.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    runtime
        .runtime
        .create_session(input)
        .await
        .unwrap()
        .session_id
}

async fn events(runtime: &TestRuntime, session: &str) -> Vec<Value> {
    runtime
        .runtime
        .get_event_snapshot(session, Default::default())
        .await
        .unwrap()
        .map(|event| serde_json::to_value(event.unwrap()).unwrap())
        .collect()
        .await
}

async fn wait_event(runtime: &TestRuntime, session: &str, after: usize, kind: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(event) = events(runtime, session)
                .await
                .into_iter()
                .skip(after)
                .find(|event| event["type"] == kind)
            {
                return event;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("native {kind} for {session} after {after}"))
}

async fn wait_gate(observed: &Observed, phase: usize, ordinal: usize) -> Gate {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(gate) = observed
                .gates
                .lock()
                .unwrap()
                .iter()
                .filter(|gate| gate.phase == phase)
                .nth(ordinal)
                .cloned()
            {
                return gate;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("actual workflow producer reached its native callback")
}

async fn release(runtime: &TestRuntime, gate: &Gate) -> Result<(), adam_workflow::WorldError> {
    runtime
        .engine
        .resume_hook(
            &gate.token,
            json!({"method":"POST","url":"https://fixture.invalid/release-owner","body":"null"}),
        )
        .await
        .map(|_| ())
}

async fn wait_terminal_producer(runtime: &TestRuntime, gate: &Gate) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let runs = runtime
                .engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1000,
                    ..Default::default()
                })
                .await
                .unwrap();
            let matching: Vec<_> = runs
                .data
                .iter()
                .filter(|run| {
                    run.input["session"]["id"] == gate.session
                        && run.input["session"]["turn"]["id"] == gate.turn
                        && run.input["toolName"] == "question"
                })
                .collect();
            assert!(
                matching.len() <= 1,
                "native producer identity is not ambiguous"
            );
            if matching.first().is_some_and(|run| run.status.is_terminal()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("actual original workflow producer is terminal before the late callback");
}

async fn live_task_after_turn_cleanup(
    runtime: &TestRuntime,
    source: &str,
    task: &str,
    sequence: u64,
) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let steps = runtime.engine.store().list_steps(source).await.unwrap();
            let latest = steps
                .iter()
                .filter(|step| {
                    step.step_name == "turnStep"
                        && step.status == adam_workflow::StepStatus::Completed
                })
                .filter_map(|step| Some((step, step.output.as_ref()?.get("sessionState")?)))
                .max_by_key(|(step, _)| step.updated_at);
            if let Some((_, value)) = latest {
                let state: adam_session::durable_session_store::DurableSessionState =
                    serde_json::from_value(value.clone()).unwrap();
                let session =
                    adam_session::durable_session_store::read_durable_session(&state).unwrap();
                if state.emission_state.sequence >= sequence
                    && adam_harness::coordination::get_pending_coordination_batch(
                        session.state.as_ref(),
                    )
                    .is_none()
                {
                    let owner = adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(
                        session.state.as_ref(),
                        task,
                    )
                    .unwrap()
                    .expect("native task owner survives current-call cleanup");
                    assert_eq!(owner.call_id, "owner-original");
                    assert_eq!(owner.origin.turn_id, "turn_0");
                    assert!(
                        adam_tasks::workflow_tool_runs::read_workflow_task_view(&owner.task)
                            .unwrap()
                            .is_none()
                    );
                    assert!(
                        !runtime
                            .engine
                            .store()
                            .get_run(&owner.address.run_id)
                            .await
                            .unwrap()
                            .status
                            .is_terminal()
                    );
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("committed turn cleanup leaves only the live native task as question authority");
}

async fn task_outcomes(runtime: &TestRuntime, source: &str, task: &str) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let events = events(runtime, source).await;
            let outcomes: Vec<_> = events
                .iter()
                .filter(|event| {
                    event["type"] == "action.result"
                        && event["data"]["task"]["phase"] == "outcome"
                        && event["data"]["task"]["taskId"] == task
                })
                .collect();
            if ["owner-original", "owner-later"].iter().all(|id| {
                outcomes
                    .iter()
                    .any(|event| event["data"]["result"]["callId"] == *id)
            }) {
                for event in outcomes {
                    assert_eq!(event["data"]["task"]["ownerCallId"], "owner-original");
                    assert_eq!(event["data"]["task"]["ownerTurnId"], "turn_0");
                    assert_eq!(event["data"]["status"], "completed");
                }
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("actual serving task settles both native call aliases");
}

async fn send(runtime: &TestRuntime, session: &str, message: &str) {
    runtime
        .runtime
        .dispatch_session(
            session,
            adam_protocol::SessionCommand::Send(adam_protocol::SendCommand {
                auth: Some(Some(alice())),
                payload: adam_protocol::DeliverPayload {
                    message: Some(message.into()),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
}

async fn answer(runtime: &TestRuntime, session: &str, request: &Value) {
    let id = request["data"]["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find(|request| request["kind"] == "question")
        .unwrap()["requestId"]
        .as_str()
        .unwrap();
    runtime
        .runtime
        .dispatch_session(
            session,
            adam_protocol::SessionCommand::Send(adam_protocol::SendCommand {
                auth: Some(Some(alice())),
                payload: adam_protocol::DeliverPayload {
                    input_responses: Some(vec![adam_protocol::InputResponse {
                        request_id: id.into(),
                        option_id: None,
                        text: Some("continue".into()),
                    }]),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_execute_cannot_resume_its_old_question_callback_and_next_input_completes() {
    let directory = directory();
    let store = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("cancelled.sqlite"))
            .await
            .unwrap(),
    );
    let observed = Arc::new(Observed::default());
    let runtime = TestRuntime::start(owner_app(observed.clone()).with_store({
        let store = store.clone();
        move |_| store
    }))
    .await;
    let source = start(&runtime, "OWNER block").await;
    let gate = wait_gate(&observed, 1, 0).await;
    assert_eq!(gate.session, source);
    runtime
        .runtime
        .dispatch_session(
            &source,
            adam_protocol::SessionCommand::Cancel(adam_protocol::CancelCommand {
                turn_id: Some(gate.turn.clone()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    wait_terminal_producer(&runtime, &gate).await;
    assert!(
        release(&runtime, &gate).await.is_err(),
        "late original producer callback cannot reopen the cancelled call"
    );
    let before = events(&runtime, &source).await.len();
    send(&runtime, &source, "OWNER after cancellation").await;
    let ready = wait_event(&runtime, &source, before, "message.completed").await;
    assert!(ready.to_string().contains("OWNER_PARENT_READY"));
    assert!(
        !events(&runtime, &source)
            .await
            .iter()
            .any(|event| event["type"] == "input.requested")
    );
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_task_mirrors_questions_after_original_and_later_steering_calls_reply() {
    let directory = directory();
    let store = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("serving.sqlite"))
            .await
            .unwrap(),
    );
    let observed = Arc::new(Observed::default());
    let runtime = TestRuntime::start(owner_app(observed.clone()).with_store({
        let store = store.clone();
        move |_| store
    }))
    .await;
    let source = start(&runtime, "OWNER start").await;
    let original_gate = wait_gate(&observed, 1, 0).await;
    wait_event(&runtime, &source, 0, "message.completed").await;
    let first = events(&runtime, &source).await;
    let result = first
        .iter()
        .find(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["callId"] == "owner-original"
        })
        .unwrap();
    let agent_id = result["data"]["result"]["output"]["agentId"]
        .as_str()
        .unwrap();
    let task_id = result["data"]["task"]["taskId"].as_str().unwrap();
    let before = first.len();
    send(&runtime, &source, &format!("OWNER steer {agent_id}")).await;
    wait_event(&runtime, &source, before, "message.completed").await;
    let later = events(&runtime, &source).await;
    let receipt = later
        .iter()
        .find(|event| {
            event["type"] == "action.result" && event["data"]["result"]["callId"] == "owner-later"
        })
        .unwrap();
    assert_eq!(receipt["data"]["task"]["taskId"], task_id);
    assert_eq!(receipt["data"]["task"]["ownerCallId"], "owner-original");
    live_task_after_turn_cleanup(&runtime, &source, task_id, 1).await;
    // The steering message reaches the child as its owner's message, which interrupts the
    // child's unfinished blocking question. Its producer ends and its gate closes; the child
    // asks again with a fresh producer, still owned by the same serving task.
    let fresh_gate = wait_gate(&observed, 1, 1).await;
    assert!(
        release(&runtime, &original_gate).await.is_err(),
        "steering interrupts the original producer"
    );
    for phase in [1, 2] {
        let gate = if phase == 1 {
            fresh_gate.clone()
        } else {
            wait_gate(&observed, 2, 0).await
        };
        let before = events(&runtime, &source).await.len();
        if phase == 2 {
            send(&runtime, &source, "OWNER another turn").await;
            wait_event(&runtime, &source, before, "message.completed").await;
            live_task_after_turn_cleanup(&runtime, &source, task_id, 2).await;
        }
        let start = events(&runtime, &source).await.len();
        release(&runtime, &gate).await.unwrap();
        let request = wait_event(&runtime, &source, start, "input.requested").await;
        assert!(
            request
                .to_string()
                .contains(&format!("Native owner question {phase}"))
        );
        answer(&runtime, &source, &request).await;
    }
    task_outcomes(&runtime, &source, task_id).await;
    let final_gate = wait_gate(&observed, 3, 0).await;
    assert!(
        release(&runtime, &final_gate).await.is_err(),
        "ended task producer remains closed"
    );
    let before = events(&runtime, &source).await.len();
    send(&runtime, &source, "OWNER after task").await;
    let ready = wait_event(&runtime, &source, before, "message.completed").await;
    assert!(ready.to_string().contains("OWNER_PARENT_READY"));
    assert!(
        !events(&runtime, &source)
            .await
            .into_iter()
            .skip(before)
            .any(|event| event["type"] == "input.requested")
    );
    runtime.shutdown().await;
}
