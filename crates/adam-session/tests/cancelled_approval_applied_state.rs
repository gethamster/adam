//! Applied approval decisions and effects survive cancellation before the first model checkpoint.
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::keys::{AUTH_KEY, INITIATOR_AUTH_KEY, SESSION_ID_KEY, SESSION_KEY};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, share};
use adam_definitions::approval::Approval;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::ToolOutcome;
use adam_harness::pending_input_batches::{get_deferred_step_input, get_pending_input_batches};
use adam_harness::types::{
    CompactionConfig, HarnessEmitFn, HarnessSession, HarnessToolMap, SessionAgent,
    SessionToolDefinition, StepInput, ToolLoopHarnessConfig,
};
use adam_harness::{HarnessToolDefinition, ToolLoopHarness};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::{
    InputResponse, ModelMessage, RunMode, StreamEventBody, ToolContentPart, ToolResultOutput,
    UserContent,
};
use adam_session::cancelled_model_call_batch::create_cancelled_model_call_batch_result;
use adam_session::durable_session_store::read_durable_session;
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::Notify;

fn context() -> SharedContext {
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&INITIATOR_AUTH_KEY, None);
    ctx.set(&SESSION_ID_KEY, "applied-approval".into());
    let ctx = share(ctx);
    let session = adam_context::session_provider::derive_session(&ctx, None).unwrap();
    ctx.lock().set_virtual_context(&SESSION_KEY, session);
    ctx
}

fn session(tools: &HarnessToolMap) -> HarnessSession {
    HarnessSession {
        session_id: "applied-approval".into(),
        continuation_token: "applied:resume".into(),
        compaction: CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..Default::default()
        },
        agent: SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: support::bundle::model_reference("mock/test"),
                reasoning: None,
            }),
            tools: tools
                .values()
                .map(|tool| SessionToolDefinition {
                    name: tool.name.clone(),
                    description: tool.description.clone(),
                    input_schema: Some(tool.input_schema.clone()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn model(names: &[&str], calls: Arc<AtomicUsize>) -> MockModel {
    let names: Vec<String> = names.iter().map(|name| (*name).into()).collect();
    MockModel::respond(move |request| {
        calls.fetch_add(1, Ordering::SeqCst);
        if request.tool_results.is_empty() {
            MockModelResponse {
                text: None,
                tool_calls: names
                    .iter()
                    .map(|name| MockModelToolCall {
                        name: name.clone(),
                        id: Some(format!("call-{name}")),
                        input: Some(json!({})),
                    })
                    .collect(),
                usage: None,
            }
        } else {
            MockModelResponse::from("Continued safely")
        }
    })
}

fn harness(
    mode: RunMode,
    tools: HarnessToolMap,
    model: MockModel,
    abort: Option<CancelToken>,
    emit: Option<HarnessEmitFn>,
) -> ToolLoopHarness {
    let mut config = ToolLoopHarnessConfig::new(
        mode,
        tools,
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
        }),
    );
    config.abort = abort;
    config.handle_event = emit;
    ToolLoopHarness::new(config)
}

fn answers(session: &HarnessSession, option: &str, message: &str) -> StepInput {
    StepInput {
        input_responses: Some(
            get_pending_input_batches(session.state.as_ref())
                .into_iter()
                .flat_map(|batch| {
                    batch.requests.into_iter().map(|request| InputResponse {
                        request_id: request.request_id,
                        option_id: Some(option.into()),
                        text: None,
                    })
                })
                .collect(),
        ),
        message: Some(UserContent::text(message)),
        ..Default::default()
    }
}

async fn cancelled(
    ctx: &SharedContext,
    initial: &HarnessSession,
    input: &StepInput,
) -> HarnessSession {
    let before = adam_context::serialize_context(&ctx.lock()).unwrap();
    let result = create_cancelled_model_call_batch_result(&before, None, ctx, initial, Some(input))
        .await
        .unwrap();
    let durable: adam_session::session::turn_step_types::DurableStepResult =
        serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
    let saved = read_durable_session(&durable.fields.session_state).unwrap();
    HarnessSession {
        history: saved.history,
        state: saved.state,
        output_schema: saved.output_schema,
        ..initial.clone()
    }
}

fn results(session: &HarnessSession) -> Vec<(String, ToolResultOutput)> {
    session
        .history
        .iter()
        .flat_map(|message| match message {
            ModelMessage::Tool { content, .. } => content
                .iter()
                .filter_map(|part| match part {
                    ToolContentPart::ToolResult {
                        tool_call_id,
                        output,
                        ..
                    } => Some((tool_call_id.clone(), output.clone())),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        })
        .collect()
}

fn text_count(session: &HarnessSession, text: &str) -> usize {
    serde_json::to_string(&session.history)
        .unwrap()
        .matches(text)
        .count()
}

#[tokio::test]
async fn published_denial_and_one_queued_message_survive_cancellation_without_restoring_consent() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        let effects = Arc::new(AtomicUsize::new(0));
        let count = effects.clone();
        let mut tool = HarnessToolDefinition::new(
            "publish",
            "Publish",
            json!({"type":"object","properties":{}})
                .as_object()
                .unwrap()
                .clone(),
        );
        tool.approval = Some(Approval::always());
        tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async { Ok(ToolOutcome::Value(json!("effect"))) }
        }));
        let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
        let ctx = context();
        let calls = Arc::new(AtomicUsize::new(0));
        let model = model(&["publish"], calls.clone());
        let parked = adam_context::scoped(
            ctx.clone(),
            harness(mode, tools.clone(), model.clone(), None, None).run_step(
                session(&tools),
                Some(StepInput {
                    message: Some(UserContent::text("start")),
                    ..Default::default()
                }),
            ),
        )
        .await
        .unwrap()
        .session;
        assert_eq!(get_pending_input_batches(parked.state.as_ref()).len(), 1);
        let abort = CancelToken::new();
        let token = abort.clone();
        let events = Arc::new(Mutex::new(Vec::new()));
        let observed = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            if matches!(&event, StreamEventBody::ActionResult(_)) {
                token.cancel();
            }
            observed.lock().push(event);
            Box::pin(async { Ok(()) })
        });
        let answer = answers(&parked, "cancel", "queued-follow-up-once");
        let interrupted = adam_context::scoped(
            ctx.clone(),
            harness(mode, tools.clone(), model.clone(), Some(abort), Some(emit))
                .run_step(parked.clone(), Some(answer.clone())),
        )
        .await;
        assert!(
            interrupted.is_err(),
            "expected cancellation, got {interrupted:?}"
        );
        assert!(
            events
                .lock()
                .iter()
                .any(|event| matches!(event, StreamEventBody::InputResolved(_)))
        );
        assert!(
            events
                .lock()
                .iter()
                .any(|event| matches!(event, StreamEventBody::ActionResult(_)))
        );
        let saved = cancelled(&ctx, &parked, &answer).await;
        assert!(get_pending_input_batches(saved.state.as_ref()).is_empty());
        assert!(get_deferred_step_input(&saved).is_none());
        assert_eq!(text_count(&saved, "queued-follow-up-once"), 1);
        assert!(
            results(&saved)
                .iter()
                .any(|(_, output)| matches!(output, ToolResultOutput::ExecutionDenied { .. }))
        );
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "denial cancellation cannot admit another model"
        );
        // Reopen the durable cancellation result, then inspect the very first real request.
        let reopened: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed_requests = requests.clone();
        let resumed_model = MockModel::respond(move |request| {
            observed_requests.lock().push(request.clone());
            MockModelResponse::from("Continued safely")
        });
        let resumed_events = Arc::new(Mutex::new(Vec::new()));
        let observed_events = resumed_events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            observed_events.lock().push(event);
            Box::pin(async { Ok(()) })
        });
        let resumed = adam_context::scoped(
            context(),
            harness(mode, tools, resumed_model, None, Some(emit)).run_step(
                reopened,
                Some(StepInput {
                    message: Some(UserContent::text("next input")),
                    ..Default::default()
                }),
            ),
        )
        .await
        .unwrap();
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert!(get_pending_input_batches(resumed.session.state.as_ref()).is_empty());
        assert_eq!(text_count(&resumed.session, "queued-follow-up-once"), 1);
        assert_eq!(text_count(&resumed.session, "next input"), 1);
        assert!(get_deferred_step_input(&resumed.session).is_none());
        let requests = requests.lock();
        assert_eq!(
            requests.len(),
            1,
            "no preliminary reply to the cancelled call"
        );
        assert_eq!(requests[0].last_user_message.as_deref(), Some("next input"));
        assert_eq!(
            requests[0]
                .user_messages
                .iter()
                .filter(|message| message.as_str() == "next input")
                .count(),
            1
        );
        assert_eq!(
            resumed_events
                .lock()
                .iter()
                .filter(|event| matches!(event, StreamEventBody::StepStarted(_)))
                .count(),
            1
        );
        assert!(
            results(&resumed.session)
                .iter()
                .any(|(_, output)| matches!(output, ToolResultOutput::ExecutionDenied { .. }))
        );
    }
}

#[tokio::test]
async fn cancelled_approval_tail_positive_approval_finishes_once_before_the_next_model_request() {
    let requester = adam_protocol::SessionAuthContext {
        authenticator: "fixture".into(),
        issuer: None,
        principal_id: "alice".into(),
        principal_type: "user".into(),
        attributes: Default::default(),
        subject: None,
    };
    let ctx = context();
    ctx.lock().set(&AUTH_KEY, Some(requester.clone()));
    let native_session = adam_context::session_provider::derive_session(&ctx, None).unwrap();
    ctx.lock().set_virtual_context(&SESSION_KEY, native_session);
    let effects = Arc::new(AtomicUsize::new(0));
    let executed = effects.clone();
    let original = requester.clone();
    let mut tool = HarnessToolDefinition::new(
        "publish",
        "Publish",
        json!({"type":"object","properties":{}})
            .as_object()
            .unwrap()
            .clone(),
    );
    tool.approval = Some(Approval::always());
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        assert_eq!(
            adam_context::current_context()
                .unwrap()
                .lock()
                .get(&AUTH_KEY)
                .cloned()
                .flatten(),
            Some(original.clone())
        );
        executed.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!("approved effect"))) }
    }));
    let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    let calls = Arc::new(AtomicUsize::new(0));
    let parked = adam_context::scoped(
        ctx.clone(),
        harness(
            RunMode::Task,
            tools.clone(),
            model(&["publish"], calls.clone()),
            None,
            None,
        )
        .run_step(
            session(&tools),
            Some(StepInput {
                message: Some(UserContent::text("start")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap()
    .session;
    assert_eq!(
        get_pending_input_batches(parked.state.as_ref())[0].requester,
        Some(requester.clone())
    );
    let reopened: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&parked).unwrap()).unwrap();
    let mut input = answers(&reopened, "approve", "approved follow-up");
    input.attributed_input_responses = input.input_responses.take().map(|responses| {
        responses
            .into_iter()
            .map(|response| adam_protocol::AttributedInputResponse {
                response,
                auth: Some(requester.clone()),
                source_delivery_id: None,
            })
            .collect()
    });
    let after_effect = effects.clone();
    let requests = Arc::new(AtomicUsize::new(0));
    let observed = requests.clone();
    let model = MockModel::respond(move |request| {
        assert_eq!(
            after_effect.load(Ordering::SeqCst),
            1,
            "approved work precedes the provider"
        );
        let index = observed.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            request.last_user_message.as_deref(),
            Some(if index == 0 {
                "start"
            } else {
                "approved follow-up"
            })
        );
        assert_eq!(
            request
                .user_messages
                .iter()
                .filter(|text| text.as_str() == "approved follow-up")
                .count(),
            usize::from(index > 0)
        );
        MockModelResponse::from("Approved work completed")
    });
    let resumed = adam_context::scoped(
        ctx.clone(),
        harness(RunMode::Task, tools.clone(), model.clone(), None, None)
            .run_step(reopened, Some(input)),
    )
    .await
    .unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    assert!(get_pending_input_batches(resumed.session.state.as_ref()).is_empty());
    assert!(get_deferred_step_input(&resumed.session).is_some());
    let followup = adam_context::scoped(
        ctx,
        harness(RunMode::Task, tools, model, None, None).run_step(resumed.session, None),
    )
    .await
    .unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert!(get_deferred_step_input(&followup.session).is_none());
    assert_eq!(text_count(&followup.session, "approved follow-up"), 1);
}

// Wall-clock bounds apply to this live harness fixture, outside any durable workflow body.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn completed_sibling_and_started_effect_survive_abort_and_late_completion_cannot_rebind() {
    let fast = Arc::new(AtomicUsize::new(0));
    let slow = Arc::new(AtomicUsize::new(0));
    let projections = Arc::new(AtomicUsize::new(0));
    let fast_done = Arc::new(Notify::new());
    let slow_started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let late_done = Arc::new(Notify::new());
    let mut tools = HarnessToolMap::new();
    for name in ["fast", "slow"] {
        let mut tool = HarnessToolDefinition::new(
            name,
            name,
            json!({"type":"object","properties":{}})
                .as_object()
                .unwrap()
                .clone(),
        );
        tool.approval = Some(Approval::always());
        let (fast, slow, started, release) = (
            fast.clone(),
            slow.clone(),
            slow_started.clone(),
            release.clone(),
        );
        tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
            let (started, release) = (started.clone(), release.clone());
            if name == "fast" {
                fast.fetch_add(1, Ordering::SeqCst);
            } else {
                slow.fetch_add(1, Ordering::SeqCst);
            }
            async move {
                if name == "slow" {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(ToolOutcome::Value(
                    json!({"private":"never-copy-raw", "name":name}),
                ))
            }
        }));
        let projected = projections.clone();
        let late = late_done.clone();
        tool.to_model_output = Some(Arc::new(move |_| {
            projected.fetch_add(1, Ordering::SeqCst);
            if name == "slow" {
                late.notify_one();
            }
            Box::pin(
                async move { Ok(json!({"type":"text","value":format!("safe-{name}-result")})) },
            )
        }));
        tools.insert(name.into(), tool);
    }
    let ctx = context();
    let calls = Arc::new(AtomicUsize::new(0));
    let model = model(&["fast", "slow"], calls.clone());
    let parked = adam_context::scoped(
        ctx.clone(),
        harness(RunMode::Task, tools.clone(), model.clone(), None, None).run_step(
            session(&tools),
            Some(StepInput {
                message: Some(UserContent::text("start")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap()
    .session;
    let abort = CancelToken::new();
    let signal = abort.clone();
    let fast_notice = fast_done.clone();
    let emit: HarnessEmitFn = Arc::new(move |event, _| {
        if matches!(&event, StreamEventBody::ActionResult(data) if data.result.call_id() == "call-fast")
        {
            fast_notice.notify_one();
        }
        Box::pin(async { Ok(()) })
    });
    let answer = answers(&parked, "approve", "approved-queued-once");
    let work = tokio::spawn(adam_context::scoped(ctx.clone(), {
        let parked = parked.clone();
        let answer = answer.clone();
        let tools = tools.clone();
        let model = model.clone();
        async move {
            harness(RunMode::Task, tools, model, Some(signal), Some(emit))
                .run_step(parked, Some(answer))
                .await
        }
    }));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        fast_done.notified().await;
        slow_started.notified().await;
    })
    .await
    .expect("both effects admitted and fast result published");
    abort.cancel();
    let interrupted = tokio::time::timeout(std::time::Duration::from_secs(5), work)
        .await
        .expect("ordinary cancellation returns promptly")
        .unwrap();
    assert!(interrupted.is_err());
    let saved = cancelled(&ctx, &parked, &answer).await;
    assert!(get_pending_input_batches(saved.state.as_ref()).is_empty());
    assert_eq!(text_count(&saved, "approved-queued-once"), 1);
    assert!(
        !serde_json::to_string(&saved)
            .unwrap()
            .contains("never-copy-raw")
    );
    let outputs = results(&saved);
    assert!(outputs.iter().any(|(id, output)| id == "call-fast"
        && matches!(output, ToolResultOutput::Text {value} if value == "safe-fast-result")));
    assert!(outputs.iter().any(|(id, output)| id == "call-slow" && matches!(output, ToolResultOutput::ErrorText {value} if value.contains("may have run"))));
    let resumed = adam_context::scoped(
        ctx.clone(),
        harness(RunMode::Task, tools, model, None, None).run_step(
            saved,
            Some(StepInput {
                message: Some(UserContent::text("new input")),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(fast.load(Ordering::SeqCst), 1);
    assert_eq!(slow.load(Ordering::SeqCst), 1);
    assert_eq!(text_count(&resumed.session, "approved-queued-once"), 1);
    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(5), late_done.notified())
        .await
        .unwrap();
    assert_eq!(
        projections.load(Ordering::SeqCst),
        2,
        "one model projection per completed effect"
    );
    let current = adam_harness::applied_session::read(&ctx).unwrap().0;
    assert!(!results(&current).iter().any(|(id, output)| id == "call-slow" && matches!(output, ToolResultOutput::Text { value } if value == "safe-slow-result")), "late old completion cannot mutate a new invocation");
}
