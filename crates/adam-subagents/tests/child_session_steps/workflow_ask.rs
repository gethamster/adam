//! Real SessionRuntime, defined native channel adapter, workflow body and input proxy.
use super::*;
use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, ToolDefinition, ToolExecution, ToolInputRequest,
    ToolOutcome, WebhookOptions, WorkflowAskOptions, WorkflowToolExecuteFn,
};
use adam_model::mock::{MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_protocol::{SessionAuthContext, SessionCapabilities, StreamEventBody};
use futures::FutureExt as _;
use serde_json::json;

const WORKFLOW: &str = "workflow//session-channel//ask-person";
const CHANNEL: &str = "workflow-ask-channel";
pub(super) static CONTROLS: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());
pub(super) static FACTS: Mutex<Vec<StreamEventBody>> = Mutex::new(Vec::new());

pub(super) fn compiled_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        available_in_subagents: None,
        behavior: Some(CompiledToolBehavior {
            handling: Some(CompiledToolHandling::WorkflowTool {
                workflow_id: WORKFLOW.into(),
            }),
            ..Default::default()
        }),
        description: "Ask two independent questions.".into(),
        execution: None,
        export_name: None,
        has_execute: true,
        has_model_output_projection: false,
        input_schema: Some(
            json!({"type":"object","properties":{"freeform":{"type":"boolean"}},"additionalProperties":false})
                .as_object()
                .unwrap()
                .clone(),
        ),
        logical_path: "tools/ask_person.rs".into(),
        name: "ask_person".into(),
        output_schema: None,
        requires_approval: false,
        source_id: "ask_person".into(),
        workflow_program: None,
        web_search_layout: false,
    }
}

pub(super) fn compiled_approval_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        name: "approve_person".into(),
        source_id: "approve_person".into(),
        logical_path: "tools/approve_person.rs".into(),
        requires_approval: true,
        ..compiled_tool()
    }
}
pub(super) fn approval_tool() -> ToolDefinition {
    let mut tool = tool();
    use adam_definitions::approval::{Approval, ApprovalResponseDecision};
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(|context| {
            Box::pin(async move {
                Ok(
                    if context.request.principal.as_ref() == Some(&context.responder) {
                        ApprovalResponseDecision::Allowed
                    } else {
                        ApprovalResponseDecision::Rejected {
                            reason: "This request requires its original verified principal.".into(),
                        }
                    },
                )
            })
        })),
    });
    tool
}

pub(super) fn compiled_background_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        name: "ask_background".into(),
        source_id: "ask_background".into(),
        logical_path: "tools/ask_background.rs".into(),
        behavior: None,
        execution: Some(serde_json::from_value(json!("background")).unwrap()),
        ..compiled_tool()
    }
}
pub(super) fn background_tool() -> ToolDefinition {
    tool_with_background(true)
}
pub(super) fn tool() -> ToolDefinition {
    tool_with_background(false)
}
fn tool_with_background(background: bool) -> ToolDefinition {
    let workflow = if background {
        "workflow//session-channel//ask-background"
    } else {
        WORKFLOW
    };
    let body: WorkflowToolExecuteFn = Arc::new(move |input, ctx| {
        Box::pin(async move {
            let freeform = input["freeform"].as_bool().unwrap_or(true);
            let control = ctx.create_webhook(WebhookOptions::default())?;
            control.get_conflict().await?;
            ctx.step(
                "rememberAskControl",
                json!({"session":ctx.session().id,"token":control.token()}),
                Arc::new(|value| {
                    Box::pin(async move {
                        CONTROLS.lock().unwrap().push((
                            value["session"].as_str().unwrap().into(),
                            value["token"].as_str().unwrap().into(),
                        ));
                        Ok(JsonValue::Null)
                    })
                }),
            )
            .await?;
            if background {
                control.next().await?;
                assert_eq!(
                    ctx.session()
                        .auth
                        .current
                        .as_ref()
                        .map(|a| a.principal_id.as_str()),
                    Some("human")
                );
                let answer = ctx
                    .ask(ToolInputRequest {
                        allow_freeform: Some(true),
                        display: None,
                        options: None,
                        prompt: "Task question after turn".into(),
                    })
                    .await?;
                assert_eq!(
                    ctx.session()
                        .auth
                        .current
                        .as_ref()
                        .map(|a| a.principal_id.as_str()),
                    Some("human")
                );
                if answer.status == adam_protocol::ToolInputResponseStatus::Answered {
                    assert_eq!(
                        answer.responder.as_ref().map(|r| r.principal_id.as_str()),
                        Some("bob")
                    );
                }
                return Ok(ToolOutcome::Value(serde_json::to_value(answer).map_err(
                    |error| adam_definitions::ToolError::message(error.to_string()),
                )?));
            }
            let signal = CancelToken::new();
            let first = ctx.ask_with_options(
                ToolInputRequest {
                    allow_freeform: Some(freeform),
                    display: None,
                    options: Some(vec![
                        serde_json::from_value(json!({"id":"yes","label":"Yes"})).unwrap(),
                    ]),
                    prompt: "First question".into(),
                },
                WorkflowAskOptions {
                    signal: Some(signal.clone()),
                },
            );
            let second = ctx.ask(ToolInputRequest {
                allow_freeform: Some(freeform),
                display: None,
                options: Some(vec![
                    serde_json::from_value(json!({"id":"yes","label":"Yes"})).unwrap(),
                ]),
                prompt: "Second question".into(),
            });
            let (first, second) = {
                let asks = futures::future::join(first, second).fuse();
                let control_input = control.next().fuse();
                let aborted = ctx.abort().cancelled().fuse();
                futures::pin_mut!(asks, control_input, aborted);
                futures::select_biased! {
                    answers=asks => answers,
                    event=control_input => {
                        event?;signal.cancel();
                        let answers=asks.await;
                        assert!(!ctx.abort().is_cancelled(),"one question cannot cancel its execution");
                        answers
                    },
                    ()=aborted => asks.await,
                }
            };
            control.dispose();
            Ok(ToolOutcome::Value(
                json!({"first":first?,"second":second?,"executionAborted":ctx.abort().is_cancelled()}),
            ))
        })
    });
    adam_session::tools::registry::register_workflow(workflow, body.clone());
    let mut tool = ToolDefinition::new(
        "Ask two independent questions.",
        json!({"type":"object","properties":{"freeform":{"type":"boolean"}},"additionalProperties":false})
            .as_object()
            .unwrap()
            .clone(),
        Arc::new(|_, _| panic!("workflow must be admitted durably")),
    );
    tool.execution = if background {
        ToolExecution::Background {
            workflow_id: workflow.into(),
            execute: body,
        }
    } else {
        ToolExecution::Workflow {
            workflow_id: workflow.into(),
            execute: body,
        }
    };
    tool.behavior = (!background).then(|| CompiledToolBehavior {
        handling: Some(CompiledToolHandling::WorkflowTool {
            workflow_id: WORKFLOW.into(),
        }),
        ..Default::default()
    });
    tool
}

struct Channel;
impl AdapterBehavior for Channel {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested", "input.resolved"]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        _: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), adam_channel::BoxError>> {
        Box::pin(async move {
            FACTS.lock().unwrap().push(event.clone());
            Ok(())
        })
    }
}
pub(super) fn channel() -> ChannelAdapter {
    let adapter = ChannelAdapter {
        kind: CHANNEL.into(),
        state: None,
        behavior: Arc::new(Channel),
        upload_policy: None,
        activity_presentation: None,
    };
    adam_runtime::compiled_agent_cache::register_framework_adapter(adapter.clone());
    adapter
}
pub(super) fn actor() -> SessionAuthContext {
    serde_json::from_value(
        json!({"attributes":{},"authenticator":"fixture","principalId":"human","principalType":"user"}),
    )
    .unwrap()
}

async fn quiesce(engine: &Arc<Engine>) {
    tokio::time::timeout(Duration::from_secs(60), async {
        for _ in 0..100 {
            let before = engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1000,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(!before.has_more);
            let count: u64 = before.data.iter().map(|run| run.event_count).sum();
            for run in before.data.iter().filter(|run| !run.status.is_terminal()) {
                engine.execute_once(&run.run_id).await.unwrap();
            }
            let after = engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1000,
                    ..Default::default()
                })
                .await
                .unwrap();
            for run in after
                .data
                .iter()
                .filter(|run| run.status == RunStatus::Failed)
            {
                let chunks = engine
                    .store()
                    .stream_chunks(&run.run_id, "default", 0, 1000)
                    .await
                    .unwrap();
                for chunk in chunks.chunks {
                    eprintln!("native_failure_stream={}", String::from_utf8_lossy(&chunk));
                }
                let events =
                    adam_workflow::store::load_all_events(engine.store().as_ref(), &run.run_id)
                        .await
                        .unwrap();
                for event in events {
                    if let adam_workflow::model::EventData::StepFailed { error, .. } = &event.data {
                        eprintln!("native_failed_step={error:?}");
                    }
                }
            }
            assert!(
                after.data.iter().all(|run| run.status != RunStatus::Failed),
                "native owner failed: {:?}",
                after.data
            );
            if after.data.iter().map(|run| run.event_count).sum::<u64>() == count {
                return;
            }
        }
        panic!("native Session/channel did not quiesce");
    })
    .await
    .unwrap();
}
async fn events(runtime: &Arc<SessionRuntime>, session: &str) -> Vec<JsonValue> {
    tokio::time::timeout(Duration::from_secs(3), async {
        runtime
            .get_event_snapshot(session, Default::default())
            .await
            .unwrap()
            .map(|event| serde_json::to_value(event.unwrap()).unwrap())
            .collect()
            .await
    })
    .await
    .unwrap()
}
fn client_summary(events: &[JsonValue]) -> adam_client::session_utils::TurnEventSummary {
    let events: Vec<adam_protocol::StreamEvent> = events
        .iter()
        .cloned()
        .map(|event| serde_json::from_value(event).unwrap())
        .collect();
    adam_client::session_utils::summarize_turn_events(&events)
}
async fn answer(runtime: &Arc<SessionRuntime>, session: &str, request: &str, text: &str) {
    let result = runtime
        .dispatch_session(
            session,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(actor())),
                payload: DeliverPayload {
                    input_responses: Some(vec![
                        serde_json::from_value(json!({"requestId":request,"text":text})).unwrap(),
                    ]),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            result,
            adam_protocol::SessionCommandResult::Send(
                adam_protocol::SessionSendCommandResult::Accepted { .. }
            )
        ),
        "{result:?}"
    );
}
fn question(events: &[JsonValue], prompt: &str) -> String {
    events
        .iter()
        .filter(|e| e["type"] == "input.requested")
        .flat_map(|e| e["data"]["requests"].as_array().unwrap())
        .find(|r| r["prompt"] == prompt)
        .unwrap_or_else(|| panic!("missing {prompt}: {events:?}"))["requestId"]
        .as_str()
        .unwrap()
        .into()
}

type Prompts = Arc<Mutex<Vec<MockModelRequest>>>;
async fn setup(capability: Option<bool>) -> (Arc<Engine>, Arc<SessionRuntime>, Prompts, String) {
    setup_with(capability, true).await
}
async fn setup_with(
    capability: Option<bool>,
    freeform: bool,
) -> (Arc<Engine>, Arc<SessionRuntime>, Prompts, String) {
    setup_named(capability, freeform, "ask_person").await
}
async fn setup_named(
    capability: Option<bool>,
    freeform: bool,
    tool_name: &'static str,
) -> (Arc<Engine>, Arc<SessionRuntime>, Prompts, String) {
    setup_named_count(capability, freeform, tool_name, 1).await
}
async fn setup_named_count(
    capability: Option<bool>,
    freeform: bool,
    tool_name: &'static str,
    count: usize,
) -> (Arc<Engine>, Arc<SessionRuntime>, Prompts, String) {
    CONTROLS.lock().unwrap().clear();
    FACTS.lock().unwrap().clear();
    let adapter = channel();
    clear_compiled_runtime_agent_bundle_cache();
    let (engine, runtime) = harness().await;
    if matches!(tool_name, "signin_person" | "nested_person") {
        // The compiled bundle is installed once; each test owns a fresh provider account.
        workflow_signin::reset_provider();
    }
    // Install the actual tier directly; the unrelated baseline counting decorator does not
    // implement question withdrawal. All owner/proxy/channel operations here are production.
    let tier = adam_subagents::runtime::SubagentChildRuntime::new(SubagentTierConfig::new(
        engine.clone(),
        RuntimeCompiledArtifactsSource::bundled(),
    ));
    set_default_child_session_runtime(tier);
    let prompts: Arc<Mutex<Vec<MockModelRequest>>> = Arc::default();
    let seen = prompts.clone();
    install_default_model_resolver(Arc::new(MockResolver(MockModel::respond(move |request| {
        seen.lock().unwrap().push(request.clone());
        if request.tool_results.is_empty() {
            MockModelResponse {
                tool_calls: vec![
                    MockModelToolCall::new(
                        if tool_name == "nested_person"
                            && request
                                .user_messages
                                .iter()
                                .any(|message| message.contains("Nested sign-in fixture"))
                        {
                            "signin_person"
                        } else {
                            tool_name
                        },
                        json!({"freeform":freeform})
                    );
                    count
                ],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("Both questions settled")
        }
    }))));
    let handle = runtime
        .create_session(RunInput {
            continuation_token: Some(format!("ask-channel:{capability:?}")),
            capabilities: capability.map(|value| SessionCapabilities {
                request_input: Some(value),
            }),
            ..RunInput::new(
                adapter,
                Some(actor()),
                RunInputMessage {
                    message: Some(UserContent::text("Ask both questions")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let session = handle.session_id.clone();
    drop(handle);
    quiesce(&engine).await;
    (engine, runtime, prompts, session)
}

async fn race(answer_first: bool) {
    let (engine, runtime, prompts, session) = setup(Some(true)).await;
    let initial = events(&runtime, &session).await;
    let first = question(&initial, "First question");
    let second = question(&initial, "Second question");
    assert_ne!(first, second);
    assert_eq!(prompts.lock().unwrap().len(), 1);
    let control = CONTROLS
        .lock()
        .unwrap()
        .iter()
        .find(|(id, _)| id == &session)
        .unwrap()
        .1
        .clone();
    if answer_first {
        answer(&runtime, &session, &first, "first answer").await;
    }
    engine
        .resume_hook(
            &control,
            json!({"method":"POST","url":"https://fixture.invalid/cancel-one"}),
        )
        .await
        .unwrap();
    if !answer_first {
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
        assert_eq!(runs.data.len(), 1);
        // Commit withdrawal on the owning Session inbox before its late answer delivery.
        engine.execute_once(&runs.data[0].run_id).await.unwrap();
        answer(&runtime, &session, &first, "late first answer").await;
    }
    quiesce(&engine).await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        1,
        "a genuine/late question answer cannot steer generation"
    );
    let remaining = client_summary(&events(&runtime, &session).await);
    assert_eq!(
        remaining.work.waiting,
        Some(adam_client::session_utils::WaitingOn::Interaction)
    );
    assert_eq!(remaining.input_requests.len(), 1);
    assert_eq!(remaining.input_requests[0].request_id, second);
    answer(&runtime, &session, &second, "second answer").await;
    quiesce(&engine).await;
    {
        let recorded = prompts.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        let output = &recorded[1]
            .tool_results
            .iter()
            .find(|r| r.name == "ask_person")
            .unwrap()
            .output;
        assert_eq!(output["second"]["text"], "second answer");
        assert_eq!(output["second"]["responder"]["principalId"], "human");
        if answer_first {
            assert_eq!(output["first"]["text"], "first answer");
            assert_eq!(output["first"]["responder"]["principalId"], "human");
        } else {
            assert_eq!(output["first"], json!({"status":"cancelled"}));
        }
    }
    let final_events = events(&runtime, &session).await;
    // Read the committed stream up to the last human settlement before its receiving
    // call returns. No synthetic waiting boundary is needed to retain that call.
    let last_answer = final_events
        .iter()
        .rposition(|event| event["type"] == "input.resolved")
        .unwrap();
    let receiving = client_summary(&final_events[..=last_answer]);
    assert!(receiving.input_requests.is_empty());
    assert_eq!(
        receiving.work.waiting,
        Some(adam_client::session_utils::WaitingOn::Work)
    );
    assert_eq!(receiving.work.runtime_calls.len(), 1);
    let settled = client_summary(&final_events);
    assert!(settled.work.runtime_calls.is_empty());
    assert_eq!(settled.work.waiting, None);

    for id in [&first, &second] {
        let resolutions: Vec<_> = final_events
            .iter()
            .filter(|e| e["type"] == "input.resolved")
            .flat_map(|e| e["data"]["resolutions"].as_array().unwrap())
            .filter(|r| r["requestId"] == **id)
            .collect();
        assert_eq!(
            resolutions.len(),
            1,
            "one owner settlement per question: {final_events:?}"
        );
    }
    assert_eq!(
        FACTS
            .lock()
            .unwrap()
            .iter()
            .filter(|e| matches!(e, StreamEventBody::InputRequested(_)))
            .count(),
        2
    );
    quiesce(&engine).await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        2,
        "replay cannot call the model again"
    );
}

#[tokio::test]
async fn session_channel_orders_question_answers_and_individual_withdrawals() {
    if crate::run_isolated(
        module_path!(),
        "session_channel_orders_question_answers_and_individual_withdrawals",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    race(true).await;
    race(false).await;
}

#[tokio::test]
async fn session_channel_steering_withdraws_asks_and_resumes_the_same_turn() {
    if crate::run_isolated(
        module_path!(),
        "session_channel_steering_withdraws_asks_and_resumes_the_same_turn",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime, prompts, session) = setup_with(Some(true), false).await;
    let initial = events(&runtime, &session).await;
    let first = question(&initial, "First question");
    let second = question(&initial, "Second question");
    for text in ["First correction", "Second correction"] {
        runtime
            .dispatch_session(
                &session,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(actor())),
                    payload: DeliverPayload {
                        message: Some(UserContent::text(text)),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }
    quiesce(&engine).await;
    {
        let prompts = prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2);
        let output = &prompts[1]
            .tool_results
            .iter()
            .find(|r| r.name == "ask_person")
            .unwrap()
            .output;
        assert_eq!(output["first"], json!({"status":"cancelled"}));
        assert_eq!(output["second"], json!({"status":"cancelled"}));
        assert_eq!(output["executionAborted"], true);
        let texts = prompts[1]
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(texts.matches("First correction").count(), 1);
        assert_eq!(texts.matches("Second correction").count(), 1);
    }
    let settled = events(&runtime, &session).await;
    assert!(!settled.iter().any(|e| e["type"] == "turn.cancelled"));
    assert_eq!(
        settled
            .iter()
            .filter(|e| e["type"] == "turn.started")
            .count(),
        1
    );
    for id in [&first, &second] {
        let resolutions: Vec<_> = settled
            .iter()
            .filter(|e| e["type"] == "input.resolved")
            .flat_map(|e| e["data"]["resolutions"].as_array().unwrap())
            .filter(|r| r["requestId"] == **id)
            .collect();
        assert_eq!(resolutions.len(), 1);
        assert_eq!(resolutions[0]["outcome"], "ignored");
    }
    let journal = adam_workflow::store::load_all_events(engine.store().as_ref(), &session)
        .await
        .unwrap();
    assert_eq!(journal.iter().filter(|e|matches!(&e.data,adam_workflow::model::EventData::StepCreated {step_name,..} if step_name=="interruptWorkflowToolRun")).count(),1);
    quiesce(&engine).await;
    assert_eq!(prompts.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn session_channel_without_input_capability_returns_unavailable_without_questions() {
    if crate::run_isolated(
        module_path!(),
        "session_channel_without_input_capability_returns_unavailable_without_questions",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    for capability in [None, Some(false)] {
        let (engine, runtime, prompts, session) = setup(capability).await;
        {
            let prompts = prompts.lock().unwrap();
            assert_eq!(prompts.len(), 2);
            let output = &prompts[1]
                .tool_results
                .iter()
                .find(|r| r.name == "ask_person")
                .unwrap()
                .output;
            assert_eq!(output["first"], json!({"status":"unavailable"}));
            assert_eq!(output["second"], json!({"status":"unavailable"}));
            assert_eq!(output["executionAborted"], false);
        }
        let settled = events(&runtime, &session).await;
        assert!(
            !settled
                .iter()
                .any(|e| e["type"] == "input.requested" || e["type"] == "input.resolved")
        );
        assert!(FACTS.lock().unwrap().is_empty());
        quiesce(&engine).await;
        assert_eq!(prompts.lock().unwrap().len(), 2);
    }
}

#[path = "approval_hold.rs"]
mod approval_hold;

#[path = "workflow_signin.rs"]
mod workflow_signin;
pub(super) fn compiled_signin_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    workflow_signin::compiled_tool()
}
pub(super) fn signin_tool() -> ToolDefinition {
    workflow_signin::tool()
}
pub(super) fn compiled_background_signin_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    workflow_signin::background_compiled_tool()
}
pub(super) fn background_signin_tool() -> ToolDefinition {
    workflow_signin::background_tool()
}

#[path = "task_wait.rs"]
mod task_wait;
pub(super) use task_wait::{compiled_task_wait, compiled_wait_work, wait_work};

#[path = "nested_child.rs"]
mod nested_child;
pub(super) use nested_child::{compiled_nested_tool, nested_tool};
