use super::*;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{
    ToolInputRequest, ToolInputResponseStatus, ToolOutcome, WorkflowAskOptions,
};
use adam_session::tools::workflow::owner_inbox::{
    workflow_tool_run_authorization_payload, workflow_tool_run_request_to_input_request_payload,
};
use adam_session::tools::workflow::workflow::resume_hook_step;
use adam_workflow::{Engine, EngineConfig, HookOptions, RunStatus, StartOptions, WorkflowRegistry};

#[tokio::test]
async fn cancelling_one_published_ask_withdraws_only_that_question_before_owner_ack() {
    for execution in ["blocking", "background"] {
        cancellation_case(execution).await;
    }
}

async fn cancellation_case(execution: &'static str) {
    let registry = WorkflowRegistry::new();
    let abort = CancelToken::new();
    let first_completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed_first = first_completed.clone();
    let cancel_first = abort.clone();
    registry.register_fn("workflow//tests//askOwner", move |ctx, _| {
        let cancel_first = cancel_first.clone();
        Box::pin(async move {
            let inbox = ctx.create_hook(HookOptions {
                token: Some("ask-owner".into()),
                ..Default::default()
            });
            let mut state = parent_state();
            let mut questions = Vec::new();
            loop {
                let message: adam_protocol::WorkflowToolRunMessage =
                    serde_json::from_value(inbox.next().await?).unwrap();
                let adam_protocol::WorkflowToolRunMessage::Request(message) = message else {
                    panic!("expected a request")
                };
                let (payload, withdrawing) = match &message.request {
                    adam_protocol::WorkflowToolRequest::Ask { .. } => (
                        HookPayload::SubagentInputRequest(
                            workflow_tool_run_request_to_input_request_payload(&message).unwrap(),
                        ),
                        false,
                    ),
                    adam_protocol::WorkflowToolRequest::Authorization { event } => (
                        HookPayload::SubagentAuthorizationEvent(
                            workflow_tool_run_authorization_payload(&message, event),
                        ),
                        true,
                    ),
                    _ => panic!("unexpected owner request"),
                };
                let next = ctx
                    .step(
                        "applyAskOwnerInput",
                        json!({"state":state,"payload":payload}),
                        |step, input| async move {
                            let state = serde_json::from_value(input["state"].clone()).unwrap();
                            let payload = serde_json::from_value(input["payload"].clone()).unwrap();
                            let next = proxy_subagent_event(
                                context_for(Arc::new(SourceObserver { fail_close: false }), false)
                                    .await,
                                &state,
                                step.writable(None).map_err(|error| {
                                    adam_workflow::StepError::fatal(error.to_string())
                                })?,
                                &payload,
                                None,
                                None,
                                true,
                            )
                            .await
                            .map_err(adam_workflow::StepError::fatal)?;
                            Ok(serde_json::to_value(next.session_state.unwrap_or(state)).unwrap())
                        },
                    )
                    .await?;
                state = serde_json::from_value(next).unwrap();
                let routes = get_proxy_input_requests(state.session_state());
                if !withdrawing {
                    questions.push(message.reply_to);
                    assert_eq!(routes.len(), questions.len());
                    if questions.len() == 2 {
                        cancel_first.cancel();
                    }
                    continue;
                }
                assert_eq!(questions.len(), 2);
                assert_eq!(message.reply_to, questions[0]);
                assert!(!routes.contains_key(&questions[0]));
                assert!(routes.contains_key(&questions[1]));
                // Actual publication and retained-route retirement finish before acknowledging.
                let release = ctx.create_hook(HookOptions {
                    token: Some("ask-withdrawal-ack-ready".into()),
                    ..Default::default()
                });
                release.next().await?;
                release.dispose();
                resume_hook_step(&ctx, &questions[0], JsonValue::Null).await?;
                resume_hook_step(&ctx, &questions[1], json!({"text":"second answer"})).await?;
                inbox.dispose();
                return Ok(json!({"withdrawn":questions[0],"remaining":questions[1]}));
            }
        })
    });
    crate::workflow_delegate::install_workflow_agent_delegate();
    let body_id = "workflow//tests//twoAsksBody";
    adam_session::tools::registry::register_workflow(
        body_id,
        Arc::new(move |_, ctx| {
            let abort = abort.clone();
            let first_completed = observed_first.clone();
            Box::pin(async move {
                let request = || ToolInputRequest {
                    allow_freeform: Some(true),
                    display: None,
                    options: None,
                    prompt: "Continue?".into(),
                };
                let first = async {
                    let result = ctx
                        .ask_with_options(
                            request(),
                            WorkflowAskOptions {
                                signal: Some(abort),
                            },
                        )
                        .await;
                    first_completed.store(true, std::sync::atomic::Ordering::Release);
                    result
                };
                let (first, second) = futures::join!(first, ctx.ask(request()));
                assert_eq!(first.unwrap().status, ToolInputResponseStatus::Cancelled);
                assert_eq!(second.unwrap().text.as_deref(), Some("second answer"));
                assert!(
                    !ctx.abort().is_cancelled(),
                    "individual cancellation leaves execution active"
                );
                Ok(ToolOutcome::Value(
                    json!({"first":"cancelled","second":"second answer"}),
                ))
            })
        }),
    );
    registry.register_fn("workflow//tests//twoAsks", move |ctx, _| {
        Box::pin(async move {
            let input = serde_json::from_value(json!({
                "callId":"call-1","execution":execution,"input":{},"hookToken":"unused",
                "owner":{"inbox":"ask-owner"},"workflowId":body_id,"stepIndex":0,"toolName":"linear",
                "session":{"id":"parent-session","auth":{"current":null,"initiator":null},
                    "turn":{"id":"child-turn","sequence":0}}
            })).unwrap();
            let result = adam_session::tools::workflow::body::execute_workflow_body(&ctx, &input, CancelToken::new()).await;
            match result.outcome {
                adam_protocol::WorkflowToolRunOutcome::Completed { output } => Ok(output),
                other => Err(adam_workflow::WorkflowError::failed(format!("unexpected body outcome: {other:?}"))),
            }
        })
    });
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let owner = engine
        .start(
            "workflow//tests//askOwner",
            JsonValue::Null,
            StartOptions {
                run_id: Some("parent-session".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let asks = engine
        .start(
            "workflow//tests//twoAsks",
            JsonValue::Null,
            StartOptions {
                run_id: Some("child-session".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for _ in 0..10 {
        for run in [&owner, &asks] {
            if !run.status().await.unwrap().is_terminal() {
                engine.execute_once(run.run_id()).await.unwrap();
            }
        }
    }
    assert!(!first_completed.load(std::sync::atomic::Ordering::Acquire));
    assert!(!asks.status().await.unwrap().is_terminal());
    engine
        .resume_hook("ask-withdrawal-ack-ready", JsonValue::Null)
        .await
        .unwrap();
    for _ in 0..10 {
        for run in [&owner, &asks] {
            if !run.status().await.unwrap().is_terminal() {
                engine.execute_once(run.run_id()).await.unwrap();
            }
        }
    }
    assert_eq!(owner.status().await.unwrap(), RunStatus::Completed);
    assert_eq!(asks.status().await.unwrap(), RunStatus::Completed);
    assert_eq!(
        asks.return_value().await.unwrap(),
        json!({"first":"cancelled","second":"second answer"})
    );
    let chunks = engine
        .store()
        .stream_chunks("parent-session", "default", 0, 100)
        .await
        .unwrap();
    let bytes = chunks.chunks.concat();
    let text = String::from_utf8(bytes).unwrap();
    assert_eq!(text.matches("\"type\":\"input.resolved\"").count(), 1);
    assert!(text.contains("\"outcome\":\"ignored\""));
}
