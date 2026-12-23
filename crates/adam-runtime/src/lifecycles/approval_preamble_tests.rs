//! #3902/#3903 on the current function-form instruction and exact approved-call capture path.
use super::*;
use crate::lifecycles::dynamic_instruction_lifecycle::{
    EvaluateDynamicInstructionsInput, evaluate_dynamic_instructions,
};
use crate::lifecycles::memory_event_lifecycle::with_owned_context;
use crate::lifecycles::test_support::instructions_resolver;
use adam_definitions::context::CancelToken;
use adam_definitions::instructions::{InstructionsDefinition, InstructionsRole};
use adam_definitions::memory::{
    MemoryDefinition, MemoryProvider, MemoryRecallMessage, MemoryRecallResult,
    MemoryScopeDefinition, MemoryTurnStartedContext,
};
use adam_harness::types::{HarnessEmitFn, StepResult};

const PRIOR_INSTRUCTION: &str = "Previously committed user instruction.";
const INSTRUCTION: &str = "Current date and time: 2026-09-28T00:00:00.000Z (UTC).";

struct Recall {
    nonempty: bool,
    calls: Arc<AtomicUsize>,
}
impl MemoryProvider for Recall {
    fn recall_turn_started(
        &self,
        _context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let messages = self
            .nonempty
            .then(|| MemoryRecallMessage {
                content: "Remembered context".into(),
                id: Some("memory-1".into()),
            })
            .into_iter()
            .collect();
        Box::pin(async move { Ok(Some(messages)) })
    }
}

fn memory_preamble(
    ctx: SharedContext,
    nonempty: bool,
    fail: bool,
) -> (HarnessEmitFn, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let memories = vec![adam_memory::ResolvedMemoryDefinition::new(
        "memory/profile.rs",
        "profile",
        MemoryDefinition {
            description: None,
            namespace: None,
            provider: Arc::new(Recall {
                nonempty,
                calls: calls.clone(),
            }),
            scope: MemoryScopeDefinition::Static("user-1".into()),
            visibility: None,
        },
    )];
    let emit: HarnessEmitFn = Arc::new(move |event, _| {
        let ctx = ctx.clone();
        let memories = memories.clone();
        Box::pin(async move {
            if let StreamEventBody::TurnStarted(started) = event {
                with_owned_context(&ctx, |mut owned| async move {
                    let result =
                        adam_memory::dispatch_memory_turn_started(adam_memory::TurnStartedInput {
                            abort: CancelToken::new(),
                            app_root: "/app",
                            ctx: &mut owned,
                            event: &started,
                            memories: &memories,
                            node_id: "__root__",
                            channel_kind: None,
                            instrumentation: None,
                        })
                        .await;
                    (owned, result)
                })
                .await
                .map_err(|error| HarnessError::message(error.to_string()))?;
                if fail {
                    return Err(HarnessError::boundary_hook(HarnessError::message(
                        "Preamble failed.",
                    )));
                }
            }
            Ok(())
        })
    });
    (emit, calls)
}

struct Fixture {
    ctx: SharedContext,
    session: HarnessSession,
    config: ToolLoopHarnessConfig,
    model: MockModel,
    executions: Arc<Mutex<Vec<(String, JsonValue)>>>,
    order: Order,
    recalls: Arc<AtomicUsize>,
    instructions: Arc<AtomicUsize>,
}

async fn fixture(nonempty: bool, response_authorized: bool, fail: bool, reject: bool) -> Fixture {
    let session_id = next_session_id();
    let ctx = approval_context(&session_id);
    let order = Order::default();
    let executions = Arc::new(Mutex::new(Vec::new()));
    let generation = Arc::new(Mutex::new("A".to_string()));
    let ordinary_order = order.clone();
    let ordinary_calls = executions.clone();
    let ordinary_generation = generation.clone();
    let resolver = tool_resolver("preamble", move |_| {
        let prefix = ordinary_generation.lock().clone();
        let mut definition = stamped_bash_tool(&prefix, &ordinary_order, &ordinary_calls);
        if reject {
            let reject_response: ResponseCallback = Arc::new(|_, _| {
                Box::pin(async {
                    Ok(ApprovalResponseDecision::Rejected {
                        reason: "Not permitted.".into(),
                    })
                })
            });
            definition
                .durable_callbacks
                .as_mut()
                .unwrap()
                .approval_response = Some(StampedDurableDynamicCallback::new(
                reject_response,
                json!({"version":format!("{prefix}-response")})
                    .as_object()
                    .unwrap()
                    .clone(),
            ));
        }
        Ok(DynamicToolResult::Map(
            [("bash".into(), Arc::new(definition))]
                .into_iter()
                .collect(),
        ))
    });
    evaluate_at(
        &ctx,
        std::slice::from_ref(&resolver),
        StepStartedData {
            model_id: "test/model".into(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".into(),
        },
    )
    .await
    .unwrap();
    let session: HarnessSession = scoped(ctx.clone(), async {
        let mut session = pending_approval_session(&session_id, response_authorized);
        session.history.push(ModelMessage::framework_user(
            adam_protocol::UserMessageKind::ContextInstruction,
            PRIOR_INSTRUCTION.to_string(),
        ));
        serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap()
    })
    .await;
    assert_eq!(
        get_pending_input_batches(session.state.as_ref())[0]
            .turn_tools
            .len(),
        1
    );
    *generation.lock() = "B".into();

    let model = MockModel::respond(|_| MockModelResponse::from("The command completed."));
    let mut config = mock_config(model.clone());
    let restorers = vec![resolver.clone()];
    config.prepare_approval_turn = Some(Arc::new(move |ctx, _| {
        let resolvers = restorers.clone();
        Box::pin(async move {
            restore_dynamic_tools(RestoreDynamicToolsInput {
                ctx: &ctx,
                resolvers: &resolvers,
            })
            .await
            .map_err(HarnessError::from_box)
        })
    }));
    let restorers = vec![resolver.clone()];
    config.resolve_step_dynamic_tools = Some(Arc::new(move |input| {
        let resolvers = restorers.clone();
        Box::pin(async move {
            restore_dynamic_tools(RestoreDynamicToolsInput {
                ctx: &input.ctx,
                resolvers: &resolvers,
            })
            .await
            .map_err(HarnessError::from_box)
        })
    }));
    let instructions = Arc::new(AtomicUsize::new(0));
    let instruction_calls = instructions.clone();
    let instruction = instructions_resolver("timestamp", move |_| {
        instruction_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Some(InstructionsDefinition {
            content: INSTRUCTION.into(),
            role: Some(InstructionsRole::User),
        }))
    });
    config.prepare_dynamic_definitions = Some(Arc::new(move |input| {
        let tools = vec![resolver.clone()];
        let instructions = vec![instruction.clone()];
        Box::pin(async move {
            evaluate_at(&input.ctx, &tools, input.step)
                .await
                .map_err(HarnessError::from_box)?;
            evaluate_dynamic_instructions(EvaluateDynamicInstructionsInput {
                ctx: &input.ctx,
                resolvers: &instructions,
                messages: &input.messages,
                channel_kind: None,
            })
            .await
            .map_err(HarnessError::from_box)
        })
    }));
    let (emit, recalls) = memory_preamble(ctx.clone(), nonempty, fail);
    config.handle_event = Some(emit);
    Fixture {
        ctx,
        session,
        config,
        model,
        executions,
        order,
        recalls,
        instructions,
    }
}

async fn settle(f: &Fixture, decision: &str) -> StepResult {
    let harness = ToolLoopHarness::new(f.config.clone());
    let mut result = scoped(
        f.ctx.clone(),
        harness.run_step(f.session.clone(), Some(respond(decision))),
    )
    .await
    .unwrap();
    for _ in 0..6 {
        if !matches!(result.next, StepNext::Continue) {
            return result;
        }
        result = scoped(f.ctx.clone(), harness.run_step(result.session, None))
            .await
            .unwrap();
    }
    panic!("approval resume did not settle");
}

#[tokio::test]
async fn approval_resume_keeps_new_recalls_separate_and_evaluates_instructions_at_actual_model_call()
 {
    for response_authorized in [false, true] {
        for nonempty in [false, true] {
            for decision in ["approve", "cancel"] {
                let f = fixture(nonempty, response_authorized, false, false).await;
                let result = settle(&f, decision).await;
                assert_eq!(f.recalls.load(Ordering::SeqCst), 1);
                assert_eq!(f.instructions.load(Ordering::SeqCst), 1);
                let calls = f.model.calls();
                assert_eq!(calls.len(), 1);
                let prompt = &calls[0];
                let text = prompt
                    .messages
                    .iter()
                    .map(|message| message.text.as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                assert!(text.contains(PRIOR_INSTRUCTION));
                assert!(text.contains(INSTRUCTION));
                assert_eq!(text.contains("Remembered context"), nonempty);
                let executions = f.executions.lock().clone();
                if decision == "approve" {
                    assert_eq!(
                        executions,
                        vec![("call-1".into(), json!({"command":"pwd"}))]
                    );
                    assert!(
                        f.order
                            .lock()
                            .iter()
                            .any(|entry| entry == "execute:A-execute")
                    );
                    assert!(
                        !f.order
                            .lock()
                            .iter()
                            .any(|entry| entry == "execute:B-execute")
                    );
                    assert!(
                        prompt
                            .tool_results
                            .iter()
                            .any(|result| result.id == "call-1"
                                && result.name == "bash"
                                && result.output.to_string().contains("/workspace"))
                    );
                } else {
                    assert!(executions.is_empty());
                }
                let retained = serde_json::to_string(&result.session.history).unwrap();
                assert!(retained.contains(INSTRUCTION));
                assert_eq!(retained.contains("Remembered context"), nonempty);
            }
        }
    }
}

#[tokio::test]
async fn failing_preamble_retains_new_recalls_and_committed_instructions_without_the_pending_response()
 {
    for response_authorized in [false, true] {
        for nonempty in [false, true] {
            let f = fixture(nonempty, response_authorized, true, false).await;
            let result = settle(&f, "approve").await;
            assert_eq!(f.recalls.load(Ordering::SeqCst), 1);
            assert_eq!(
                f.instructions.load(Ordering::SeqCst),
                0,
                "no current instruction evaluation before a model call"
            );
            assert!(f.model.calls().is_empty());
            assert!(f.executions.lock().is_empty());
            assert_eq!(
                result.session.history[..f.session.history.len()],
                f.session.history[..]
            );
            let added = &result.session.history[f.session.history.len()..];
            assert_eq!(added.len(), usize::from(nonempty));
            assert!(
                added
                    .iter()
                    .all(|message| matches!(message, ModelMessage::User { .. }))
            );
            let history = serde_json::to_string(&result.session.history).unwrap();
            assert!(history.contains(PRIOR_INSTRUCTION));
            assert_eq!(history.contains("Remembered context"), nonempty);
            assert!(!history.contains(INSTRUCTION));
            assert!(!history.contains("tool-approval-response"));
        }
    }
}

#[tokio::test]
async fn denied_approval_response_preserves_pending_request_and_never_executes_or_runs_preamble() {
    for nonempty in [false, true] {
        let f = fixture(nonempty, true, false, true).await;
        let result = settle(&f, "approve").await;
        assert!(f.executions.lock().is_empty());
        assert!(f.model.calls().is_empty());
        assert_eq!(f.recalls.load(Ordering::SeqCst), 0);
        assert_eq!(f.instructions.load(Ordering::SeqCst), 0);
        assert_eq!(result.session.history, f.session.history);
        assert!(
            get_pending_input_batches(result.session.state.as_ref())
                .iter()
                .any(|batch| batch
                    .requests
                    .iter()
                    .any(|request| request.request_id == "approval-1"))
        );
    }
}
