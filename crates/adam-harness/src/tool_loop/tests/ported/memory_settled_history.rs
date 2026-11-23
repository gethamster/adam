//! Native completion supplies the settled owning history to out-of-band memory lifecycles.
use super::*;
use crate::background_tools::{
    BACKGROUND_TOOL_EXECUTOR_KEY, BackgroundExecutableTool, BackgroundToolCallBatch,
    BackgroundToolExecutor,
};
use crate::execute_tool::{ToolExecuteOptions, ToolExecutionMode};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

type Observed = StdArc<PlMutex<Vec<(StreamEventBody, Option<Vec<ModelMessage>>)>>>;

fn observe(config: &mut ToolLoopHarnessConfig) -> Observed {
    let observed: Observed = StdArc::default();
    let recorded = observed.clone();
    let original = config.handle_event.clone().unwrap();
    config.handle_event = Some(Arc::new(move |event, messages| {
        let original = original.clone();
        recorded.lock().push((event.clone(), messages.clone()));
        Box::pin(async move { original(event, messages).await })
    }));
    observed
}

fn completions(observed: &Observed) -> Vec<Vec<ModelMessage>> {
    observed
        .lock()
        .iter()
        .filter_map(|(event, history)| {
            if !matches!(event, StreamEventBody::TurnCompleted(_)) {
                return None;
            }
            let wire = serde_json::to_value(event).unwrap();
            assert!(
                wire.get("history").is_none() && wire.get("messages").is_none(),
                "history remains out of the public wire event"
            );
            Some(
                history
                    .clone()
                    .expect("actual native TurnCompleted must carry settled history"),
            )
        })
        .collect()
}

fn assert_completion(observed: &Observed, result: &StepResult) -> Vec<ModelMessage> {
    let completed = completions(observed);
    assert_eq!(
        completed.len(),
        1,
        "one completion of the actual current turn; continue={} park={} turn={} events={:?}",
        result.next.is_continue(),
        result.next.is_park(),
        crate::emission_state::get_harness_emission_state(result.session.state.as_ref()).turn_id,
        observed
            .lock()
            .iter()
            .map(|(event, _)| {
                serde_json::to_value(event).unwrap()["type"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(
        completed[0], result.session.history,
        "the event snapshot is the owning session, including persistence done before capture"
    );
    for (event, messages) in observed.lock().iter() {
        if matches!(
            event,
            StreamEventBody::SessionWaiting(_)
                | StreamEventBody::SessionCompleted
                | StreamEventBody::ResultCompleted(_)
        ) {
            assert!(
                messages.is_none(),
                "only TurnCompleted gains the completion history"
            );
        }
    }
    completed[0].clone()
}

fn config(
    mode: RunMode,
    tools: HarnessToolMap,
    model: &StdArc<ScriptedModel>,
) -> (ToolLoopHarnessConfig, Observed, StdArc<EventCollector>) {
    let collector = EventCollector::new();
    let mut config = scripted_config(mode, tools, model, &collector);
    let observed = observe(&mut config);
    (config, observed, collector)
}

async fn finish_step(harness: &ToolLoopHarness, mut result: StepResult) -> StepResult {
    for _ in 0..6 {
        if !result.next.is_continue() {
            return result;
        }
        result = harness.run_step(result.session, None).await.unwrap();
    }
    panic!("actual native completion did not settle within its bounded tool loop")
}

fn text_of(history: &[ModelMessage]) -> String {
    serde_json::to_string(history).unwrap()
}

#[tokio::test]
async fn ordinary_prose_conversation_and_task_capture_the_actual_assistant_response() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        let model = ScriptedModel::new(|_, index| {
            assert_eq!(index, 0);
            Ok(reply("settled prose marker", FinishReason::Stop))
        });
        let (config, observed, collector) = config(mode, HarnessToolMap::new(), &model);
        let result = ToolLoopHarness::new(config)
            .run_step(test_session(), Some(user_input("retain the actual reply")))
            .await
            .unwrap();
        let history = assert_completion(&observed, &result);
        assert!(text_of(&history).contains("settled prose marker"));
        assert!(matches!(
            history.last(),
            Some(ModelMessage::Assistant { .. })
        ));
        assert_eq!(model.calls(), 1);
        assert_eq!(
            collector.types().contains(&"session.completed"),
            mode == RunMode::Task
        );
    }
}

#[tokio::test]
async fn structured_conversation_and_task_persist_json_assistant_before_completion_capture() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        let effects = StdArc::new(PlMutex::new(0));
        let model = ScriptedModel::new(|_, index| {
            assert_eq!(index, 0);
            Ok(vec![
                tool_call("effect", "bash", json!({})),
                tool_call("final", "final_output", json!({"title":"persisted marker"})),
                finish(FinishReason::ToolCalls, usage(2, 1)),
            ])
        });
        let (config, observed, collector) = config(
            mode,
            tool_map(vec![bash_tool(json!("effect once"), &effects)]),
            &model,
        );
        let mut session = test_session();
        session.output_schema = Some(object(
            json!({"type":"object","properties":{"title":{"type":"string"}},"required":["title"]}),
        ));
        let result = ToolLoopHarness::new(config)
            .run_step(session, Some(user_input("return structured output")))
            .await
            .unwrap();
        let captured = assert_completion(&observed, &result);
        assert_eq!(
            captured,
            vec![
                ModelMessage::user_text("return structured output"),
                ModelMessage::assistant_text("{\"title\":\"persisted marker\"}")
            ],
            "structured persistence precedes the completion callback"
        );
        assert_eq!(
            *effects.lock(),
            1,
            "history capture cannot replay the actual inline effect"
        );
        assert_eq!(events_of(&collector, "action.result").len(), 1);
        assert_eq!(model.calls(), 1);
    }
}

#[tokio::test]
async fn actual_approval_request_and_approved_or_declined_work_keep_their_settled_history() {
    adam_context::scoped(test_context(), async {
        for decision in ["approve", "cancel"] {
            let effects = StdArc::new(PlMutex::new(0));
            let mut tool = bash_tool(json!("approved-effect-marker"), &effects);
            tool.approval = Some(Approval::always());
            let model = ScriptedModel::new(|_, index| {
                Ok(if index == 0 {
                    vec![
                        tool_call("guarded-call", "bash", json!({})),
                        finish(FinishReason::ToolCalls, usage(1, 1)),
                    ]
                } else {
                    reply("decision settled marker", FinishReason::Stop)
                })
            });
            let (config, observed, collector) =
                config(RunMode::Conversation, tool_map(vec![tool]), &model);
            let harness = ToolLoopHarness::new(config);
            let parked = harness
                .run_step(test_session(), Some(user_input("prepare guarded work")))
                .await
                .unwrap();
            assert!(completions(&observed).is_empty());
            assert!(
                crate::prompt_selection::current_approval_hold(&parked.session)
                    .unwrap()
                    .is_some()
            );
            let batch = crate::pending_input_batches::get_pending_input_batches(
                parked.session.state.as_ref(),
            );
            assert!(text_of(&batch[0].response_messages).contains("guarded-call"));
            assert_eq!(events_of(&collector, "input.requested").len(), 1);
            assert_eq!(*effects.lock(), 0);
            let request = pending_ids(&parked.session).into_iter().next().unwrap();
            observed.lock().clear();
            let next = harness
                .run_step(parked.session, Some(respond_to(&request, decision)))
                .await
                .unwrap();
            let result = finish_step(&harness, next).await;
            let history = assert_completion(&observed, &result);
            assert!(text_of(&history).contains("guarded-call"));
            assert!(pending_ids(&result.session).is_empty());
            assert_eq!(*effects.lock(), if decision == "approve" { 1 } else { 0 });
            if decision == "approve" {
                assert!(text_of(&history).contains("approved-effect-marker"));
            }
            assert!(events_of(&collector, "input.resolved").iter().any(|event| {
                event["data"]["resolutions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["requestId"] == request)
            }));
        }
    })
    .await;
}

#[tokio::test]
async fn actual_question_park_and_answer_completion_supply_the_owning_history() {
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call(
                    "question-call",
                    "ask_question",
                    json!({"prompt":"Choose one","options":[{"id":"red","label":"Red"}]}),
                ),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            reply("question answer persisted", FinishReason::Stop)
        })
    });
    let (mut config, observed, collector) = config(
        RunMode::Conversation,
        tool_map(vec![question_tool()]),
        &model,
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let harness = ToolLoopHarness::new(config);
    let parked = harness
        .run_step(test_session(), Some(user_input("ask a question")))
        .await
        .unwrap();
    assert!(
        completions(&observed).is_empty(),
        "a fresh held Question has not settled owning history"
    );
    assert!(
        crate::prompt_selection::current_question_hold(&parked.session)
            .unwrap()
            .is_some()
    );
    assert_eq!(events_of(&collector, "input.requested").len(), 1);
    assert_eq!(pending_ids(&parked.session), ids(&["question-call"]));
    observed.lock().clear();
    let resumed = harness
        .run_step(parked.session, Some(respond_to("question-call", "red")))
        .await
        .unwrap();
    let result = finish_step(&harness, resumed).await;
    let history = assert_completion(&observed, &result);
    assert!(text_of(&history).contains("question answer persisted"));
    assert!(pending_ids(&result.session).is_empty());
    assert_eq!(events_of(&collector, "input.resolved").len(), 1);
    assert_eq!(model.calls(), 2);
}

#[tokio::test]
async fn resolved_real_coordination_retains_the_external_result_before_completion() {
    adam_context::scoped(test_context(), async {
    let effects = StdArc::new(PlMutex::new(0));
    let mut guarded = bash_tool(json!("not approved"), &effects);
    guarded.approval = Some(Approval::always());
    let mut workflow = HarnessToolDefinition::new(
        "workflow",
        "Native deferred work",
        object(json!({"type":"object"})),
    );
    workflow.workflow_id = Some("memory-settled-workflow".into());
    let model = ScriptedModel::new(|_, index| {
        assert_eq!(
            index, 0,
            "resolved coordination closes without an extra model call"
        );
        Ok(vec![
            tool_call("workflow-call", "workflow", json!({})),
            tool_call("still-guarded-call", "bash", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ])
    });
    let (config, observed, collector) = config(
        RunMode::Conversation,
        tool_map(vec![workflow, guarded]),
        &model,
    );
    let harness = ToolLoopHarness::new(config);
    let parked = harness
        .run_step(test_session(), Some(user_input("run deferred work")))
        .await
        .unwrap();
    let batch = crate::coordination::get_pending_coordination_batch(parked.session.state.as_ref())
        .expect("the actual model call persists its owning coordination batch");
    assert_eq!(batch.tasks.len(), 1);
    observed.lock().clear();
    let result = harness.run_step(parked.session,Some(StepInput {
        runtime_action_results:Some(vec![serde_json::from_value(json!({"kind":"tool-result","callId":batch.tasks[0].call_id,"toolName":batch.tasks[0].tool_name,"output":{"marker":"actual-runtime-result"}})).unwrap()]),
        ..Default::default()
    })).await.unwrap();
    assert!(completions(&observed).is_empty(), "the parallel approval still holds this turn");
    assert!(crate::prompt_selection::current_approval_hold(&result.session).unwrap().is_some());
    assert!(text_of(&result.session.history).contains("actual-runtime-result"));
    assert!(
        crate::coordination::get_pending_coordination_batch(result.session.state.as_ref())
            .is_none()
    );
    assert_eq!(events_of(&collector, "action.result").len(), 1);
    assert!(
        !pending_ids(&result.session).is_empty(),
        "the actual parallel approval remains open after coordination result publication"
    );
    assert_eq!(*effects.lock(), 0);
    assert_eq!(model.calls(), 1);
    }).await;
}

#[tokio::test]
async fn restricted_followup_keeps_approval_held_and_input_deferred_until_completion() {
    adam_context::scoped(test_context(), async {
    let effects = StdArc::new(PlMutex::new(0));
    let mut guarded = bash_tool(json!("not approved"), &effects);
    guarded.approval = Some(Approval::always());
    let model = ScriptedModel::new(|_, index| {
        assert_eq!(
            index, 0,
            "restricted deferred message must not invoke the model"
        );
        Ok(vec![
            tool_call("still-guarded", "bash", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ])
    });
    let (mut config, observed, _) = config(RunMode::Conversation, tool_map(vec![guarded]), &model);
    config.input_text_policy = crate::types::InputTextPolicy::DelegatedMessages;
    let harness = ToolLoopHarness::new(config);
    let first = harness
        .run_step(
            test_session(),
            Some(user_input("prepare pending human approval")),
        )
        .await
        .unwrap();
    assert!(completions(&observed).is_empty());
    let held_history = first.session.history.clone();
    let pending = pending_ids(&first.session);
    observed.lock().clear();
    let result = harness
        .run_step(
            first.session,
            Some(user_input("deferred restricted followup")),
        )
        .await
        .unwrap();
    assert!(completions(&observed).is_empty());
    assert_eq!(result.session.history, held_history);
    assert!(crate::prompt_selection::current_approval_hold(&result.session).unwrap().is_some());
    let captured = result.session.history.clone();
    assert_eq!(pending_ids(&result.session), pending);
    assert_eq!(
        crate::pending_input_batches::get_deferred_step_input(&result.session)
            .unwrap()
            .message,
        Some("deferred restricted followup".into())
    );
    assert!(
        !text_of(&captured).contains("deferred restricted followup"),
        "completion must not substitute the ephemeral preamble request for settled owning history"
    );
    assert_eq!(model.calls(), 1);
    assert_eq!(*effects.lock(), 0);
    }).await;
}

#[tokio::test]
async fn inline_authorization_interrupt_captures_interrupt_history_including_completed_sibling() {
    let signal = crate::authorization::request_authorization(vec![serde_json::from_value(json!({
        "name":"protected","attemptId":"memory-auth-attempt","challenge":{"url":"https://signin.fixture/start","instructions":"Sign in"},
        "hookUrl":"https://callback.fixture/authorization","resume":{"nonce":"retained-resume"},
    })).unwrap()]);
    let protected_effects = StdArc::new(AtomicUsize::new(0));
    let count = protected_effects.clone();
    let returned = signal.clone();
    let mut protected = HarnessToolDefinition::new(
        "protected",
        "Needs sign in",
        object(json!({"type":"object"})),
    );
    protected.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        let signal = returned.clone();
        async move { Ok(ToolOutcome::Authorization(signal)) }
    }));
    let sibling_effects = StdArc::new(PlMutex::new(0));
    let model = ScriptedModel::new(|_, index| {
        assert_eq!(index, 0);
        Ok(vec![
            tool_call("completed-sibling", "bash", json!({})),
            tool_call("authorization-call", "protected", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ])
    });
    let (config, observed, collector) = config(
        RunMode::Conversation,
        tool_map(vec![
            bash_tool(json!("completed-sibling-marker"), &sibling_effects),
            protected,
        ]),
        &model,
    );
    let harness = ToolLoopHarness::new(config);
    let result = adam_context::scoped(
        test_context(),
        harness.run_step(
            test_session(),
            Some(user_input("finish sibling then sign in")),
        ),
    )
    .await
    .unwrap();
    assert!(
        completions(&observed).is_empty(),
        "an unresolved sign-in has not completed owning history"
    );
    assert!(
        crate::prompt_selection::current_authorization_hold(&result.session)
            .unwrap()
            .is_some()
    );
    let captured = result.session.history.clone();
    assert!(
        text_of(&captured).contains("completed-sibling-marker"),
        "the base session is stale: interrupt.history owns this completed sibling result"
    );
    assert!(
        !text_of(&captured).contains("authorization-call"),
        "unsettled authorization call remains under the native sign-in owner"
    );
    let pending =
        crate::authorization::get_pending_authorization(result.session.state.as_ref()).unwrap();
    assert_eq!(pending.challenges, signal.challenges);
    assert_eq!(protected_effects.load(Ordering::SeqCst), 1);
    assert_eq!(*sibling_effects.lock(), 1);
    assert_eq!(events_of(&collector, "authorization.required").len(), 1);
    assert_eq!(
        events_of(&collector, "action.result").len(),
        1,
        "only the completed sibling reports an action result"
    );
    assert_eq!(model.calls(), 1);
}

#[tokio::test]
async fn native_usage_limit_holds_history_until_an_owned_continue_completes_the_turn() {
    let model = hello_model();
    let (mut config, observed, collector) =
        config(RunMode::Conversation, HarnessToolMap::new(), &model);
    config.session_usage_limit = input_limit_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    )
    .session_usage_limit;
    let harness = ToolLoopHarness::new(config);
    let result = harness
        .run_step(
            create_limit_reached_session(),
            Some(user_input("held limited input")),
        )
        .await
        .unwrap();
    assert!(result.next.is_park());
    assert!(completions(&observed).is_empty());
    assert!(text_of(&result.session.history).contains("held limited input"));
    assert_eq!(events_of(&collector, "input.requested").len(), 1);
    assert_eq!(pending_ids(&result.session), ids(&[LIMIT_REQUEST_ID]));
    assert_eq!(model.calls(), 0);
    let result = harness
        .run_step(result.session, Some(respond("continue", LIMIT_REQUEST_ID)))
        .await
        .unwrap();
    let captured = assert_completion(&observed, &result);
    assert!(text_of(&captured).contains("held limited input"));
    assert_eq!(model.calls(), 1);
}

#[derive(Default)]
struct PendingExecutor {
    pending: AtomicBool,
    admitted: AtomicUsize,
}
impl BackgroundToolExecutor for PendingExecutor {
    fn has_pending_tasks(&self) -> bool {
        self.pending.load(Ordering::SeqCst)
    }
    fn execute(
        &self,
        batch: BackgroundToolCallBatch,
        _: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        _: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        assert!(
            batch
                .calls()
                .iter()
                .any(|call| call.call_id == options.tool_call_id)
        );
        self.admitted.fetch_add(1, Ordering::SeqCst);
        self.pending.store(true, Ordering::SeqCst);
        Box::pin(async { Ok(json!({"status":"working","taskId":"actual-background-admission"})) })
    }
}

#[tokio::test]
async fn deferred_task_structured_completion_has_persisted_history_and_does_not_end_pending_work() {
    let mut background = HarnessToolDefinition::new(
        "background",
        "Native background work",
        object(json!({"type":"object"})),
    );
    background.workflow_id = Some("memory-settled-background".into());
    background.execution = Some(ToolExecutionMode::Background);
    background.execute = Some(HarnessToolDefinition::execute_fn(|_, _| async {
        panic!("background work must be admitted by its actual executor")
    }));
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call("background-call", "background", json!({})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            vec![
                tool_call(
                    "interim-final",
                    "final_output",
                    json!({"summary":"interim persisted marker"}),
                ),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        })
    });
    let (config, observed, collector) = config(RunMode::Task, tool_map(vec![background]), &model);
    let harness = ToolLoopHarness::new(config);
    let executor = StdArc::new(PendingExecutor::default());
    let context = test_context();
    context.lock().set(
        &BACKGROUND_TOOL_EXECUTOR_KEY,
        executor.clone() as StdArc<dyn BackgroundToolExecutor>,
    );
    let mut session = test_session();
    session.output_schema = Some(object(
        json!({"type":"object","properties":{"summary":{"type":"string"}},"required":["summary"]}),
    ));
    let first = adam_context::scoped(
        context.clone(),
        harness.run_step(session, Some(user_input("start pending background work"))),
    )
    .await
    .unwrap();
    assert!(first.next.is_continue());
    assert_eq!(executor.admitted.load(Ordering::SeqCst), 1);
    let result = adam_context::scoped(context, harness.run_step(first.session, None))
        .await
        .unwrap();
    let captured = assert_completion(&observed, &result);
    assert!(
        matches!(captured.last(),Some(ModelMessage::Assistant {content:adam_protocol::AssistantMessageContent::Text(text),..}) if text == "{\"summary\":\"interim persisted marker\"}")
    );
    assert!(
        result.next.is_park(),
        "Task completion is deferred while admitted work remains"
    );
    assert!(!collector.types().contains(&"session.completed"));
    assert!(executor.has_pending_tasks());
    assert_eq!(executor.admitted.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 2);
}

#[tokio::test]
async fn quiet_root_stop_supplies_actual_history_without_inventing_an_assistant_message() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        let model = ScriptedModel::new(|_, index| {
            assert_eq!(index, 0);
            Ok(vec![finish(FinishReason::Stop, usage(3, 0))])
        });
        let (config, observed, collector) = config(mode, HarnessToolMap::new(), &model);
        let harness = ToolLoopHarness::new(config);
        let result = adam_context::scoped(
            test_context(),
            harness.run_step(test_session(), Some(user_input("No response required"))),
        )
        .await
        .unwrap();
        assert_eq!(
            assert_completion(&observed, &result),
            vec![ModelMessage::user_text("No response required")]
        );
        assert!(events_of(&collector, "message.completed").is_empty());
        assert_eq!(model.calls(), 1);
    }
}

#[tokio::test]
async fn public_four_argument_epilogue_retains_its_legacy_absent_history_contract() {
    let model = hello_model();
    let (config, observed, _) = config(RunMode::Conversation, HarnessToolMap::new(), &model);
    crate::emission::emit_turn_epilogue(
        config.handle_event.as_ref().unwrap(),
        &HarnessEmissionState {
            session_started: true,
            turn_id: "legacy-external-turn".into(),
            ..Default::default()
        },
        RunMode::Conversation,
        "legacy-token",
    )
    .await
    .unwrap();
    let records = observed.lock();
    assert_eq!(records.len(), 2);
    assert!(records.iter().all(|(_, messages)| messages.is_none()));
}
