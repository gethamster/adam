//! Steering withdraws superseded approvals through the native harness and durable input path.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::approval::Approval;
use adam_definitions::tool::ToolOutcome;
use adam_harness::ToolLoopHarness;
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::input_requests::resolve_pending_input;
use adam_harness::pending_input_batches::{
    PendingInputBatchEvent, append_pending_input_batch, get_pending_input_batches,
};
use adam_harness::types::{
    CompactionConfig, HarnessSession, HarnessToolMap, SessionAgent, SessionToolDefinition,
    StepInput, ToolLoopHarnessConfig,
};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::{InputRequest, InputResponse, RunMode, UserContent};
use serde_json::json;

fn cold(session: &HarnessSession) -> HarnessSession {
    serde_json::from_slice(&serde_json::to_vec(session).unwrap()).unwrap()
}

fn text(message: &str) -> StepInput {
    StepInput {
        message: Some(UserContent::text(message)),
        ..Default::default()
    }
}

fn approve(id: &str) -> InputResponse {
    InputResponse {
        request_id: id.into(),
        option_id: Some("approve".into()),
        text: None,
    }
}

async fn advance(
    harness: &ToolLoopHarness,
    session: HarnessSession,
    input: StepInput,
) -> HarnessSession {
    let mut context = adam_context::ContextContainer::new();
    context.set(
        &adam_context::keys::SESSION_KEY,
        adam_context::keys::Session {
            auth: Default::default(),
            parent: None,
            session_id: session.session_id.clone(),
            turn: adam_protocol::SessionTurn {
                id: "turn_0".into(),
                sequence: 0,
            },
        },
    );
    adam_context::scoped(
        adam_context::share(context),
        advance_scoped(harness, session, input),
    )
    .await
}

async fn advance_scoped(
    harness: &ToolLoopHarness,
    session: HarnessSession,
    input: StepInput,
) -> HarnessSession {
    let mut step = harness.run_step(cold(&session), Some(input)).await.unwrap();
    for _ in 0..12 {
        if step.next.is_park() {
            return step.session;
        }
        step = harness.run_step(cold(&step.session), None).await.unwrap();
    }
    panic!("native harness did not settle bounded fixture");
}

#[tokio::test]
async fn steering_retires_the_call_so_typed_and_button_approvals_cannot_run_it() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let model = Arc::new(MockModel::respond(move |_| {
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "publish".into(),
                    input: Some(json!({})),
                    id: Some("old-publish".into()),
                }],
                usage: None,
            }
        } else {
            MockModelResponse::from("Here is the requested reply.")
        }
    }));
    let executions = Arc::new(AtomicUsize::new(0));
    let count = executions.clone();
    let mut tool = HarnessToolDefinition::new(
        "publish",
        "Publish",
        json!({"type":"object"}).as_object().unwrap().clone(),
    )
    .with_execute(HarnessToolDefinition::execute_fn(move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!({"published":true}))) }
    }));
    tool.approval = Some(Approval::always());
    let config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::from_iter([("publish".into(), tool)]),
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(model as adam_model::SharedModel) })
        }),
    );
    let harness = ToolLoopHarness::new(config);
    let session = HarnessSession {
        session_id: "steering-approval".into(),
        continuation_token: "fixture".into(),
        compaction: CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..Default::default()
        },
        agent: SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: adam_compiler::manifest::CompiledRuntimeModelReference {
                    id: "mock/test".into(),
                    routing: adam_definitions::agent::ModelRouting::External {
                        provider: "mock".into(),
                    },
                    context_window_tokens: None,
                    max_output_tokens: None,
                    provider_options: None,
                    prompt_cache_ttl: None,
                    source: None,
                },
                reasoning: None,
            }),
            tools: vec![SessionToolDefinition {
                name: "publish".into(),
                description: "Publish".into(),
                input_schema: Some(json!({"type":"object"}).as_object().unwrap().clone()),
                ..Default::default()
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let waiting = advance(&harness, session, text("Publish this.")).await;
    let batches = get_pending_input_batches(waiting.state.as_ref());
    assert_eq!(batches.len(), 1);
    let old_request = batches[0].requests[0].request_id.clone();
    let steered = advance(
        &harness,
        waiting,
        text("Ignore that and say hello instead."),
    )
    .await;
    assert!(get_pending_input_batches(steered.state.as_ref()).is_empty());
    assert!(
        serde_json::to_string(&steered.history)
            .unwrap()
            .contains("Ignored because the user continued without responding.")
    );
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    let typed = advance(&harness, steered, text("approve")).await;
    let before_button = calls.load(Ordering::SeqCst);
    let button = advance(
        &harness,
        typed,
        StepInput {
            input_responses: Some(vec![approve(&old_request)]),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        before_button,
        "a stale answer to a retired approval is not a message and asks the model nothing"
    );
    let replied = advance(&harness, button, text("What is next?")).await;
    assert_eq!(
        executions.load(Ordering::SeqCst),
        0,
        "superseded call never executes"
    );
    assert!(get_pending_input_batches(replied.state.as_ref()).is_empty());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "the first message, steering, the typed text and the next message receive model replies"
    );
    assert!(
        serde_json::to_string(&replied.history)
            .unwrap()
            .contains("Here is the requested reply.")
    );
    let history = serde_json::to_value(&replied.history).unwrap();
    assert_eq!(
        history.as_array().unwrap().last().unwrap()["role"],
        "assistant"
    );
    assert_eq!(
        history.as_array().unwrap().last().unwrap()["content"][0]["text"],
        "Here is the requested reply."
    );
    assert!(
        history
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["role"] == "user" && message["content"] == "What is next?")
    );
}

fn request(id: &str) -> InputRequest {
    serde_json::from_value(json!({"action":{"callId":format!("call-{id}"),"input":{},"kind":"tool-call","toolName":"publish"},"allowFreeform":false,"display":"confirmation","kind":"tool-approval","options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],"prompt":"Publish?","requestId":id})).unwrap()
}

fn pending(ids: &[&str]) -> HarnessSession {
    append_pending_input_batch(
        &HarnessSession::default(),
        Some(PendingInputBatchEvent {
            sequence: 1,
            step_index: 0,
            turn_id: "original".into(),
        }),
        None,
        ids.iter().map(|id| request(id)).collect(),
        None,
        Vec::new(),
    )
}

#[test]
fn steering_with_partial_answers_withdraws_missing_siblings_and_keeps_the_accepted_answer() {
    let session = pending(&["accepted", "unanswered"]);
    let input = StepInput {
        input_responses: Some(vec![approve("accepted")]),
        ..text("Do something else.")
    };
    let resolved = resolve_pending_input(
        false,
        None,
        None,
        None,
        false,
        &cold(&session),
        Some(&input),
    )
    .unwrap();
    assert!(get_pending_input_batches(resolved.session.state.as_ref()).is_empty());
    assert_eq!(resolved.rejected_actions.len(), 1);
    assert_eq!(
        resolved.rejected_actions[0].results[0].call_id,
        "call-unanswered"
    );
    assert_eq!(
        resolved.rejected_actions[0].results[0].output["approval"]["status"],
        "ignored"
    );
    assert_eq!(
        resolved.rejected_actions[0].results[0].output["tool"]["result"],
        "not_run"
    );
    let wire = serde_json::to_string(&resolved.messages).unwrap();
    assert!(wire.contains("\"approvalId\":\"accepted\",\"approved\":true"));
    assert!(wire.contains("\"type\":\"execution-denied\""));
    assert!(!wire.contains("\"approvalId\":\"unanswered\""));
}

#[test]
fn policy_joined_message_keeps_its_same_wait_until_the_actual_answer_arrives() {
    let session = pending(&["joined"]);
    let joined = resolve_pending_input(
        true,
        None,
        None,
        None,
        false,
        &session,
        Some(&text("Additional context for the same operation.")),
    )
    .unwrap();
    assert_eq!(
        get_pending_input_batches(joined.session.state.as_ref())[0].requests[0].request_id,
        "joined"
    );
    assert!(joined.rejected_actions.is_empty());
    let accepted = resolve_pending_input(
        true,
        None,
        None,
        None,
        false,
        &cold(&joined.session),
        Some(&StepInput {
            input_responses: Some(vec![approve("joined")]),
            ..Default::default()
        }),
    )
    .unwrap();
    assert!(get_pending_input_batches(accepted.session.state.as_ref()).is_empty());
    assert!(
        serde_json::to_string(&accepted.messages)
            .unwrap()
            .contains("\"approved\":true")
    );
}

#[test]
fn one_steering_message_withdraws_unanswered_approvals_from_every_pending_batch() {
    let session = append_pending_input_batch(
        &pending(&["first"]),
        Some(PendingInputBatchEvent {
            sequence: 2,
            step_index: 0,
            turn_id: "second-turn".into(),
        }),
        None,
        vec![request("second")],
        None,
        Vec::new(),
    );
    let result = resolve_pending_input(
        false,
        None,
        None,
        None,
        false,
        &cold(&session),
        Some(&text("Never mind those operations.")),
    )
    .unwrap();
    assert!(get_pending_input_batches(result.session.state.as_ref()).is_empty());
    assert_eq!(result.rejected_actions.len(), 2);
    assert_eq!(result.resolved_inputs.len(), 2);
    assert_eq!(result.rejected_actions[0].event.turn_id, "original");
    assert_eq!(result.rejected_actions[1].event.turn_id, "second-turn");
    assert!(result.rejected_actions.iter().all(|batch| {
        batch.results[0].output["tool"]["result"] == "not_run"
            && batch.results[0].output["approval"]["status"] == "ignored"
    }));
}
