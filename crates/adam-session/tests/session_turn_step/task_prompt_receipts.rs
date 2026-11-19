//! Native inbox receipts survive a visible task-dependent approval while another control waits.
use super::*;
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_definitions::tool::ToolOutcome;
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::coordination::{get_pending_coordination_batch, has_pending_coordination_batch};
use adam_harness::execute_tool::HarnessRuntimeActionDefinition;
use adam_harness::pending_input_batches::{
    get_deferred_step_input, get_pending_input_batches, queue_deferred_step_input,
};
use adam_harness::{HarnessToolDefinition, HarnessToolMap, ToolLoopHarness, ToolLoopHarnessConfig};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::{AcceptedDeliveryReceipt, DeliverHookPayload, RuntimeActionResult};
use adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
use adam_session::session::input_queue::{SessionInputQueue, TurnSelection};
use adam_session::session::next_input::{NextTurnInstruction, NextTurnOptions, next_turn_delivery};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step_types::RuntimeActionResultStepInput;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowError, WorkflowRegistry};

#[derive(Default)]
struct Audit {
    models: AtomicUsize,
    effects: AtomicUsize,
    policies: Mutex<Vec<(Option<SessionAuthContext>, SessionAuthContext)>>,
    prompts: Mutex<Vec<String>>,
}

fn native_runner(audit: Arc<Audit>) -> HarnessStepRunner {
    script_call(move |mut call| {
        let audit = audit.clone();
        async move {
            let mut guarded =
                HarnessToolDefinition::new("guarded", "Publish after approval", Default::default());
            let effects = audit.clone();
            guarded.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
                let effects = effects.clone();
                async move {
                    effects.effects.fetch_add(1, Ordering::SeqCst);
                    Ok(ToolOutcome::Value(json!("published")))
                }
            }));
            let policies = audit.clone();
            guarded.approval = Some(Approval::Configured {
                request: Approval::always().request_policy().clone(),
                response: Some(Arc::new(move |ctx| {
                    policies
                        .policies
                        .lock()
                        .push((ctx.request.principal.clone(), ctx.responder.clone()));
                    Box::pin(async move {
                        assert_eq!(ctx.responder, correction_auth());
                        Ok(ApprovalResponseDecision::Allowed)
                    })
                })),
            });
            let mut task =
                HarnessToolDefinition::new("worker", "Independent workflow", Default::default());
            task.workflow_id = Some("workflow//tests//promptReceiptWorker".into());
            let mut control = HarnessToolDefinition::new(
                "task_cancel",
                "Native task control",
                Default::default(),
            );
            control.runtime_action = Some(HarnessRuntimeActionDefinition::TaskControl);
            let tools = HarnessToolMap::from_iter([
                ("guarded".into(), guarded),
                ("worker".into(), task),
                ("task_cancel".into(), control),
            ]);
            call.session.agent.tools = tools
                .values()
                .map(|tool| adam_harness::types::SessionToolDefinition {
                    name: tool.name.clone(),
                    description: tool.description.clone(),
                    input_schema: Some(tool.input_schema.clone()),
                    ..Default::default()
                })
                .collect();
            call.session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
                model: support::bundle::model_reference("task-prompt/receipt"),
                reasoning: None,
            });
            call.session.compaction.threshold = 100_000;
            let observed = audit.clone();
            let model: adam_model::SharedModel = Arc::new(MockModel::respond(move |request| {
                let index = observed.models.fetch_add(1, Ordering::SeqCst);
                observed.prompts.lock().push(
                    request
                        .messages
                        .iter()
                        .map(|m| m.text.as_str())
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
                if index == 0 {
                    MockModelResponse {
                        tool_calls: ["guarded", "worker", "task_cancel"]
                            .into_iter()
                            .map(|name| MockModelToolCall {
                                id: Some(format!("call-{name}")),
                                ..MockModelToolCall::new(name, json!({}))
                            })
                            .collect(),
                        ..Default::default()
                    }
                } else {
                    MockModelResponse::from("all coordinated")
                }
            }));
            let mut config = ToolLoopHarnessConfig::new(
                RunMode::Conversation,
                tools,
                ToolLoopHarnessConfig::resolve_model_fn(move |_, _| {
                    let model = model.clone();
                    async move { Ok(model) }
                }),
            );
            config.handle_event = Some(call.handle_event);
            config.history_view = Some(call.history_view);
            Box::pin(ToolLoopHarness::new(config).run_step(call.session, call.input))
                .await
                .map_err(|e| Box::new(e) as BoxError)
        }
    })
}

fn result(call: &str, name: &str) -> RuntimeActionResult {
    serde_json::from_value(json!({"kind":"tool-result","callId":call,"toolName":name,"output":format!("finished-{name}")})).unwrap()
}

fn runtime_input(results: Vec<RuntimeActionResult>) -> TurnStepPayload {
    TurnStepPayload {
        runtime_results: Some(RuntimeActionResultStepInput {
            results,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Capture from the actual inbox pump; no receipt-shaped JSON or public constructor is used.
async fn admitted_answer(request: &str) -> (TurnStepPayload, AcceptedDeliveryReceipt) {
    let selected = Arc::new(std::sync::Mutex::new(None));
    let capture = selected.clone();
    let engine = Arc::new(Engine::new(
        Arc::new(MemoryStore::new()),
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("task-prompt-receipt"),
    ));
    engine.registry().register_fn(
        "workflow//tests//taskPromptOriginalAnswer",
        move |ctx, _| {
            let capture = capture.clone();
            Box::pin(async move {
                let inbox = SessionInbox::new(ctx.clone(), "parent-session");
                inbox
                    .claim_session_hook("task-prompt-answer")
                    .await
                    .map_err(|e| WorkflowError::failed(e.to_string()))?;
                let mut cursor = SessionStateCursor::new(
                    inbox.clone(),
                    ctx.writable(None),
                    JsonObject::new(),
                    create_durable_session_state(&HarnessSession {
                        session_id: "parent-session".into(),
                        continuation_token: "task-prompt-answer".into(),
                        ..Default::default()
                    }),
                );
                let mut queue = SessionInputQueue::new();
                let instruction = inbox
                    .with_pump(next_turn_delivery(
                        &ctx,
                        &inbox,
                        &mut cursor,
                        &mut queue,
                        &RootOnlyChildSessionRuntime,
                        &ctx.run_id(),
                        &NextTurnOptions::default(),
                    ))
                    .await
                    .map_err(|e| WorkflowError::failed(e.to_string()))?;
                let NextTurnInstruction::Turn(selection) = instruction else {
                    return Err(WorkflowError::failed("native answer was not selected"));
                };
                *capture.lock().unwrap() = Some(selection);
                Ok(JsonValue::Null)
            })
        },
    );
    let run = engine
        .start(
            "workflow//tests//taskPromptOriginalAnswer",
            JsonValue::Null,
            Default::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let delivery:DeliverHookPayload=serde_json::from_value(json!({"kind":"deliver","auth":correction_auth(),"deliveryId":"task-approval-source",
        "deliveryMetadata":[{"payloadIndex":0,"channelKind":"test","channelName":"task-receipt","deliveryId":"task-approval-source"}],
        "payloads":[{"inputResponses":[{"requestId":request,"optionId":"approve"}]}]
    })).unwrap();
    let ack = resume_session_inbox(
        &engine,
        &SessionAddress::Token("task-prompt-answer".into()),
        serde_json::to_value(delivery).unwrap(),
    )
    .await
    .unwrap();
    let receipt = ack.receipt.expect("committed native receipt");
    engine.drive(run.run_id()).await.unwrap();
    let selection: TurnSelection = selected.lock().unwrap().take().unwrap();
    assert!(!selection.receipt_evidence.is_empty());
    (
        TurnStepPayload {
            delivery: Some(selection.delivery),
            receipt_evidence: selection.receipt_evidence,
            ..Default::default()
        },
        receipt,
    )
}

async fn phase(
    previous: Option<&DurableStepResult>,
    input: TurnStepPayload,
    audit: Arc<Audit>,
) -> (DurableStepResult, Vec<JsonValue>) {
    let (context, state) = if let Some(previous) = previous {
        (
            previous.fields.serialized_context.clone(),
            previous.fields.session_state.clone(),
        )
    } else {
        let adapter = adam_runtime::compiled_agent_cache::framework_adapters()
            .into_iter()
            .find(|a| a.kind == "http")
            .expect("native HTTP adapter");
        (
            serialized_context_with_channel(adapter).await,
            durable_state(&HarnessSession {
                session_id: "parent-session".into(),
                ..stub_session()
            }),
        )
    };
    let mut step = Step::new(context, state, native_runner(audit));
    step.input = Some(input);
    let (result, events) = turn_step_with_events(step).await;
    (result.unwrap(), events)
}

fn harness_snapshot(result: &DurableStepResult) -> HarnessSession {
    let durable = &result.fields.session_state.snapshot.session;
    HarnessSession {
        session_id: durable.session_id.clone(),
        state: durable.state.clone(),
        history: durable.history.clone(),
        ..Default::default()
    }
}

// Establish unrelated queued work using its native owner, independently of the foreign
// responder's answer. A button responder cannot inject context into the original caller's turn.
fn with_queued_context(result: DurableStepResult) -> DurableStepResult {
    let queued = queue_deferred_step_input(
        &harness_snapshot(&result),
        &StepInput {
            context: Some(vec!["queued-after-task-approval".into()]),
            ..Default::default()
        },
    );
    let durable = adam_session::durable_session_store::DurableSession {
        state: queued.state,
        ..result.fields.session_state.snapshot.session.clone()
    };
    DurableStepResult {
        fields: adam_session::session::turn_step_types::DurableStepResultFields {
            session_state: adam_session::durable_session_store::replace_durable_session_snapshot(
                &result.fields.session_state,
                &durable,
            ),
            ..result.fields.clone()
        },
        ..result
    }
}

#[tokio::test]
async fn task_ready_approval_keeps_native_receipt_until_runtime_sibling_completes_warm_and_cold() {
    for cold in [false, true] {
        let audit = Arc::new(Audit::default());
        let (initial, initial_events) = phase(
            None,
            deliver(
                json!({"auth":original_auth(),"payloads":[{"message":"start coordinated work"}]}),
            ),
            audit.clone(),
        )
        .await;
        assert_eq!(audit.models.load(Ordering::SeqCst), 1);
        assert_eq!(audit.effects.load(Ordering::SeqCst), 0);
        let initial_session = &initial.fields.session_state.snapshot.session;
        let coordination = get_pending_coordination_batch(initial_session.state.as_ref())
            .expect("native task/control batch");
        assert_eq!(coordination.tasks.len(), 1);
        assert_eq!(coordination.runtime_actions.len(), 1);
        assert!(
            !initial_events
                .iter()
                .any(|e| e["type"] == "input.requested")
        );
        let (ready, ready_events) = phase(
            Some(&initial),
            runtime_input(vec![result("call-worker", "worker")]),
            audit.clone(),
        )
        .await;
        assert_eq!(
            ready_events
                .iter()
                .filter(|e| e["type"] == "input.requested")
                .count(),
            1
        );
        assert_eq!(audit.models.load(Ordering::SeqCst), 1);
        assert!(audit.policies.lock().is_empty());
        let ready = with_queued_context(ready);
        let requests =
            get_pending_input_batches(ready.fields.session_state.snapshot.session.state.as_ref());
        let request = requests[0].requests[0].request_id.clone();
        let (answer, receipt) = admitted_answer(&request).await;
        let (held, held_events) = phase(Some(&ready), answer, audit.clone()).await;
        assert_eq!(audit.models.load(Ordering::SeqCst), 1);
        assert_eq!(audit.effects.load(Ordering::SeqCst), 0);
        assert!(audit.policies.lock().is_empty());
        assert!(!held_events.iter().any(|e| e["type"] == "approval.settled"));
        let held_session = &held.fields.session_state.snapshot.session;
        assert!(has_pending_coordination_batch(held_session.state.as_ref()));
        let approvals = get_approval_audit_state(held_session.state.as_ref());
        assert_eq!(approvals.active_candidates.len(), 1);
        assert_eq!(
            approvals.active_candidates[0].receipt_id.as_deref(),
            Some(receipt.receipt_id.as_str())
        );
        assert_eq!(approvals.active_candidates[0].responder, correction_auth());
        let deferred = get_deferred_step_input(&harness_snapshot(&held))
            .expect("native attributed answer retained");
        assert_eq!(
            deferred.context,
            Some(vec!["queued-after-task-approval".into()])
        );
        let wrappers = deferred
            .attributed_input_responses
            .as_ref()
            .expect("original responder wrappers");
        assert_eq!(wrappers.len(), 1);
        assert_eq!(wrappers[0].auth, Some(correction_auth()));
        assert_eq!(
            wrappers[0].source_delivery_id.as_deref(),
            Some("channel:task-approval-source")
        );
        let held = if cold {
            serde_json::from_value(serde_json::to_value(held).unwrap()).unwrap()
        } else {
            held
        };
        let (finished, events) = phase(
            Some(&held),
            // Coordination consumes a complete result cohort. Re-supplying known result
            // data does not dispatch or execute the task a second time.
            runtime_input(vec![
                result("call-worker", "worker"),
                result("call-task_cancel", "task_cancel"),
            ]),
            audit.clone(),
        )
        .await;
        assert!(!finished.is_park());
        assert_eq!(audit.models.load(Ordering::SeqCst), 2);
        assert_eq!(audit.effects.load(Ordering::SeqCst), 1);
        assert_eq!(
            *audit.policies.lock(),
            vec![(Some(original_auth()), correction_auth())]
        );
        let settlements = get_approval_audit_state(
            finished
                .fields
                .session_state
                .snapshot
                .session
                .state
                .as_ref(),
        )
        .settlements;
        assert_eq!(settlements.len(), 1);
        assert_eq!(
            settlements[0].deciding_receipt_id.as_deref(),
            Some(receipt.receipt_id.as_str())
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| e["type"] == "approval.settled")
                .count(),
            1
        );
        assert_eq!(audit.prompts.lock().len(), 2);
        assert_eq!(
            get_deferred_step_input(&harness_snapshot(&finished))
                .unwrap()
                .context,
            Some(vec!["queued-after-task-approval".into()])
        );
        let history = serde_json::to_value(&finished.fields.session_state.snapshot.session.history)
            .unwrap()
            .to_string();
        assert_eq!(history.matches("finished-worker").count(), 1);
        assert_eq!(history.matches("finished-task_cancel").count(), 1);
        let (followup, _) = phase(
            Some(&finished),
            deliver(
                json!({"auth":original_auth(),"payloads":[{"message":"continue queued work"}]}),
            ),
            audit.clone(),
        )
        .await;
        assert_eq!(audit.models.load(Ordering::SeqCst), 3);
        assert_eq!(audit.effects.load(Ordering::SeqCst), 1);
        assert_eq!(audit.policies.lock().len(), 1);
        assert_eq!(
            audit.prompts.lock()[2]
                .matches("queued-after-task-approval")
                .count(),
            1
        );
        assert!(get_deferred_step_input(&harness_snapshot(&followup)).is_none());
    }
}
