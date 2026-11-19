//! Native ownership, cancellation and checkpoints with a recording child transport and mock model.
use super::*;

use adam_context::ContextContainer;
use adam_context::emission_state::HarnessEmissionState;
use adam_harness::ToolLoopHarness;
use adam_harness::emission_state::set_harness_emission_state;
use adam_harness::types::{CompactionConfig, SessionAgent, StepInput, ToolLoopHarnessConfig};
use adam_model::mock::{MockModel, MockModelResponse};
use adam_protocol::{RunMode, StreamEventBody, UserContent};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_session::durable_session_store::read_durable_session;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin,
};
use adam_workflow::{Engine, EngineConfig, SqliteStore, WorkflowRegistry};

async fn cancellation_context() -> JsonObject {
    support::bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    let mut context = ContextContainer::new();
    context.set(&BUNDLE_KEY, bundle);
    context.set(
        &CHANNEL_KEY,
        adam_channel::adapter::ChannelAdapter::bare("http"),
    );
    adam_context::serialize_context(&context).unwrap()
}

fn question(kind: &str) -> WorkflowToolRunMessage {
    let input = json!({
        "action":{"callId":"call","toolName":"agent","input":{},"kind":"tool-call"},
        "kind":"question","prompt":"Continue?","requestId":"answer-hook",
        "allowFreeform":true,
    });
    let request = match kind {
        "ask" => json!({"kind":"ask","request":{"prompt":"Continue?","allowFreeform":true}}),
        "input" => input.clone(),
        "input-batch" => json!({"kind":"input-batch","requests":[input]}),
        _ => unreachable!(),
    };
    WorkflowToolRunMessage::Request(
        serde_json::from_value(json!({
            "from":{"callId":"call","toolName":"agent","execution":"blocking",
                "input":{},"runId":"run","sequence":0,"stepIndex":0,"turnId":"turn"},
            "replyTo":"answer-hook","request":request,
        }))
        .unwrap(),
    )
}

#[tokio::test]
async fn cancelled_run_questions_leave_no_orphan_and_next_message_completes() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("late-questions.sqlite");
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        store,
        WorkflowRegistry::new(),
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("late-questions")
        },
    );
    let context = cancellation_context().await;
    let initial = set_harness_emission_state(
        &blocking_run(),
        &HarnessEmissionState {
            session_started: true,
            turn_id: "turn".into(),
            sequence: 3,
            step_index: 0,
            assistant_output_started: None,
        },
    );
    let initial = create_durable_session_state(&initial);
    let (_, result) = support::run_ctx_on(&engine, "late-questions", move |ctx| {
        let initial = initial.clone();
        let context = context.clone();
        async move {
            let children = RecordingChildren::default();
            let mut before = SessionStateCursor::new(
                SessionInbox::new(ctx.clone(), "parent-session"),
                ctx.writable(None),
                context.clone(),
                initial,
            );
            for kind in ["ask", "input", "input-batch"] {
                handle_workflow_tool_run_message(&ctx, &mut before, &children, &question(kind))
                    .await
                    .map_err(|error| WorkflowError::failed(error.to_string()))?;
            }
            assert_eq!(*children.input_requests.lock().unwrap(), 3);
            assert!(before.session_state().has_proxy_input_requests);
            let settled = adam_session::settle_cancelled_turn_step::settle_cancelled_turn_step(
                &ctx,
                &context,
                before.session_state(),
                &ctx.writable(None),
            )
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let state = settled
                .transition
                .session_state
                .expect("cancelled checkpoint");
            let mut cursor = SessionStateCursor::new(
                SessionInbox::new(ctx.clone(), "parent-session"),
                ctx.writable(None),
                context,
                state,
            );
            for kind in ["ask", "input", "input-batch"] {
                handle_workflow_tool_run_message(&ctx, &mut cursor, &children, &question(kind))
                    .await
                    .map_err(|error| WorkflowError::failed(error.to_string()))?;
            }
            assert_eq!(*children.input_requests.lock().unwrap(), 3);
            assert!(!cursor.session_state().has_proxy_input_requests);
            ctx.step(
                "checkpointAfterLateQuestions",
                serde_json::to_value(cursor.session_state()).unwrap(),
                |_step, state| async move { Ok(state) },
            )
            .await
        }
    })
    .await;
    let saved: DurableSessionState = serde_json::from_value(result.unwrap()).unwrap();
    let stream = engine
        .store()
        .stream_chunks("late-questions", "default", 0, 100)
        .await
        .unwrap();
    let events: Vec<serde_json::Value> = stream
        .chunks
        .iter()
        .map(|bytes| serde_json::from_slice(bytes).unwrap())
        .collect();
    assert!(events.iter().any(|event| event["type"] == "turn.cancelled"));
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "input.requested")
    );
    drop(engine);
    let reopened = SqliteStore::open(database).await.unwrap();
    use adam_workflow::WorldStore;
    let checkpoint = reopened
        .list_steps("late-questions")
        .await
        .unwrap()
        .into_iter()
        .find(|step| step.step_name == "checkpointAfterLateQuestions")
        .unwrap();
    let restored: DurableSessionState = serde_json::from_value(checkpoint.output.unwrap()).unwrap();
    assert_eq!(restored, saved);
    let durable = read_durable_session(&restored).unwrap();
    let session = HarnessSession {
        session_id: durable.session_id,
        continuation_token: durable.continuation_token,
        history: durable.history,
        state: durable.state,
        compaction: CompactionConfig {
            threshold: 100_000,
            ..Default::default()
        },
        agent: SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: support::bundle::model_reference("mock/late-question"),
                reasoning: None,
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    let observed = Arc::new(Mutex::new(Vec::new()));
    let events = observed.clone();
    let model = MockModel::respond(|_| MockModelResponse::from("Recovered normally."));
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        Default::default(),
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
        }),
    );
    config.handle_event = Some(Arc::new(move |event, _| {
        events.lock().unwrap().push(event);
        Box::pin(async { Ok(()) })
    }));
    let mut context = ContextContainer::new();
    context.set(&adam_context::keys::AUTH_KEY, None);
    context.set(&adam_context::keys::INITIATOR_AUTH_KEY, None);
    context.set(
        &adam_context::keys::SESSION_ID_KEY,
        session.session_id.clone(),
    );
    let context = adam_context::share(context);
    let projection =
        adam_context::session_provider::derive_session(&context, session.state.as_ref()).unwrap();
    context
        .lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, projection);
    let result = adam_context::scoped(
        context,
        ToolLoopHarness::new(config).run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::text("Continue with a new message.")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert!(
        !adam_harness::proxy_input_requests::has_proxy_input_requests(
            result.session.state.as_ref()
        )
    );
    assert!(observed.lock().unwrap().iter().any(|event| matches!(event,
        StreamEventBody::MessageCompleted(data) if data.message.as_deref() == Some("Recovered normally.")
    )));
}

fn background_state(terminal: bool) -> DurableSessionState {
    let mut task = WorkflowTaskPayload::new(
        "task",
        adam_protocol::TaskMetadata {
            kind: "tool".into(),
            name: "agent".into(),
            extra: JsonObject::new(),
        },
        TaskAgentDispatchContext::anonymous(),
    );
    task.outcome = terminal.then(|| json!({"status":"cancelled"}));
    let state = register_workflow_tool_run(
        None,
        WorkflowToolRun::Background(BackgroundWorkflowToolRun {
            call_id: "call".into(),
            tool_name: "agent".into(),
            origin: WorkflowToolRunOrigin {
                turn_id: "turn".into(),
                step_index: 0,
                extra: JsonObject::new(),
            },
            address: WorkflowToolRunAddress {
                run_id: "run".into(),
                hook_token: "control".into(),
                extra: JsonObject::new(),
            },
            task,
            extra: JsonObject::new(),
        }),
    )
    .unwrap();
    let session = HarnessSession {
        state,
        ..blocking_run()
    };
    let session = set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            turn_id: "newer-turn".into(),
            session_started: true,
            ..Default::default()
        },
    );
    create_durable_session_state(&session)
}

#[tokio::test]
async fn only_live_recorded_background_owners_can_introduce_questions() {
    let (_, result) = support::run_ctx("background-question-ownership", move |ctx| async move {
        for terminal in [false, true] {
            let children = RecordingChildren::default();
            let mut cursor = SessionStateCursor::new(
                SessionInbox::new(ctx.clone(), "parent-session"),
                ctx.writable(None),
                JsonObject::new(),
                background_state(terminal),
            );
            let WorkflowToolRunMessage::Request(mut request) = question("ask") else {
                unreachable!()
            };
            request.from.task_id = Some("task".into());
            request.from.execution = adam_protocol::WorkflowToolExecution::Background;
            for field in ["run", "call", "turn", "tool", "task"] {
                let mut wrong = request.clone();
                match field {
                    "run" => wrong.from.run_id = "replacement".into(),
                    "call" => wrong.from.call_id = "replacement".into(),
                    "turn" => wrong.from.turn_id = "newer-turn".into(),
                    "tool" => wrong.from.tool_name = "replacement".into(),
                    "task" => wrong.from.task_id = Some("replacement".into()),
                    _ => unreachable!(),
                }
                handle_workflow_tool_run_message(
                    &ctx,
                    &mut cursor,
                    &children,
                    &WorkflowToolRunMessage::Request(wrong),
                )
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            }
            assert_eq!(*children.input_requests.lock().unwrap(), 0);
            handle_workflow_tool_run_message(
                &ctx,
                &mut cursor,
                &children,
                &WorkflowToolRunMessage::Request(request),
            )
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
            assert_eq!(
                *children.input_requests.lock().unwrap(),
                usize::from(!terminal)
            );
            assert_eq!(cursor.session_state().has_proxy_input_requests, !terminal);
        }
        Ok(json!(null))
    })
    .await;
    result.unwrap();
}

#[tokio::test]
async fn ended_run_can_still_forward_and_acknowledge_authorization_cleanup() {
    let (_, result) = support::run_ctx("ended-run-auth-cleanup", |ctx| async move {
        let hook = ctx.create_hook(adam_workflow::HookOptions {
            token:Some("ended-auth-reply".into()), ..Default::default()
        });
        hook.get_conflict().await?;
        let session = HarnessSession {state:None,..blocking_run()};
        let mut cursor = SessionStateCursor::new(
            SessionInbox::new(ctx.clone(), "parent-session"),ctx.writable(None),
            JsonObject::new(),create_durable_session_state(&session),
        );
        let children = RecordingChildren::default();
        let WorkflowToolRunMessage::Request(mut request) = question("ask") else { unreachable!() };
        request.reply_to = "ended-auth-reply".into();
        request.request = adam_protocol::WorkflowToolRequest::Authorization {
            event:serde_json::from_value(json!({
                "callId":"call","childSessionId":"run","subagentName":"agent",
                "event":{"type":"authorization.completed","data":{
                    "name":"account","outcome":"declined","sequence":1,"stepIndex":0,"turnId":"turn",
                }},
            })).unwrap(),
        };
        handle_workflow_tool_run_message(&ctx,&mut cursor,&children,&WorkflowToolRunMessage::Request(request))
            .await.map_err(|error| WorkflowError::failed(error.to_string()))?;
        assert_eq!(*children.authorization_events.lock().unwrap(),1);
        assert_eq!(*children.input_requests.lock().unwrap(),0);
        assert!(!cursor.session_state().has_proxy_input_requests);
        assert_eq!(hook.next().await?, json!(null));
        Ok(json!(null))
    }).await;
    result.unwrap();
}

#[tokio::test]
async fn cleared_task_requests_cannot_reintroduce_questions_authorization_or_agent_work() {
    let (_, result) = support::run_ctx("cleared-task-requests", |ctx| async move {
        let mut session = read_durable_session(&background_state(true)).unwrap();
        session.state = adam_tasks::workflow_tool_runs::discard_task_results_for_clear(session.state.as_ref())
            .map_err(|e| WorkflowError::failed(e.to_string()))?;
        let durable = adam_session::durable_session_store::replace_durable_session_snapshot(
            &background_state(true), &session,
        );
        let durable: DurableSessionState = serde_json::from_slice(&serde_json::to_vec(&durable).unwrap()).unwrap();
        let before = durable.clone();
        let mut cursor = SessionStateCursor::new(SessionInbox::new(ctx.clone(), "parent-session"),
            ctx.writable(None), JsonObject::new(), durable);
        let children = RecordingChildren::default();
        for kind in ["ask", "input", "input-batch", "authorization", "agent"] {
            let WorkflowToolRunMessage::Request(mut request) = question("ask") else { unreachable!() };
            request.from.task_id = Some("task".into());
            request.from.execution = adam_protocol::WorkflowToolExecution::Background;
            match kind {
                "ask" => {},
                "input" | "input-batch" => {
                    let WorkflowToolRunMessage::Request(other) = question(kind) else { unreachable!() };
                    request.request = other.request;
                },
                "authorization" => request.request = adam_protocol::WorkflowToolRequest::Authorization {
                    event: serde_json::from_value(json!({"callId":"call","childSessionId":"run","subagentName":"agent",
                        "event":{"type":"authorization.completed","data":{"name":"account","outcome":"declined","sequence":1,"stepIndex":0,"turnId":"turn"}}})).unwrap(),
                },
                "agent" => request.request = serde_json::from_value(json!({"kind":"agent-settled","result":{
                    "callId":"call","kind":"subagent-result","origin":"child","subagentName":"agent","output":"late",
                    "outcome":{"kind":"parked","result":{"kind":"succeeded","output":"late"},
                    "usageDelta":{"inputTokens":2,"outputTokens":3,"cacheReadTokens":0,"cacheWriteTokens":0}}}})).unwrap(),
                _ => unreachable!(),
            }
            let result = handle_workflow_tool_run_message(&ctx, &mut cursor, &children,
                &WorkflowToolRunMessage::Request(request)).await.map_err(|e| WorkflowError::failed(e.to_string()))?;
            assert!(matches!(result, WorkflowMessageOutcome::None));
            assert_eq!(cursor.session_state(), &before);
        }
        assert_eq!(*children.authorization_events.lock().unwrap(), 0);
        assert_eq!(*children.input_requests.lock().unwrap(), 0);
        assert_eq!(*children.agent_requests.lock().unwrap(), 0);
        assert_eq!(*children.cancels.lock().unwrap(), 0);
        assert_eq!(*children.releases.lock().unwrap(), 0);
        Ok(json!(null))
    }).await;
    result.unwrap();
}
