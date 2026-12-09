//! `harness/tool-loop-generate-approval-resume.integration.test.ts`, ported 1:1 on the scripted
//! model (eve drives the real AI SDK against `MockLanguageModelV4`).
//!
//! `harness/ai-sdk-approval-resume.integration.test.ts` is **adapted** (no dedicated adam port).
//! Its one case, "streams a cross-invocation result and includes it in call-wide response
//! messages", drives the raw AI SDK 7 `ToolLoopAgent` class directly (`agent.stream()`, a zod
//! schema, `toModelOutput`) rather than anything under eve's own `#harness/*`; adam has no `ai`
//! package dependency and no `ToolLoopAgent`. The equivalent approval-resume streaming contract
//! for adam's own harness is this file's port of the sibling
//! `tool-loop-generate-approval-resume.integration.test.ts`.

use super::*;

type Executions = StdArc<PlMutex<Vec<(JsonValue, String)>>>;

fn pending_request(call_id: &str, command: &str, approval_id: &str) -> adam_protocol::InputRequest {
    serde_json::from_value(json!({
        "action": {
            "callId": call_id,
            "input": { "command": command },
            "kind": "tool-call",
            "toolName": "bash",
        },
        "allowFreeform": false,
        "display": "confirmation",
        "kind": "tool-approval",
        "options": [{ "id": "approve", "label": "Yes" }, { "id": "cancel", "label": "No" }],
        "prompt": "Approve tool call: bash",
        "requestId": approval_id,
    }))
    .unwrap()
}

fn gated_call(call_id: &str, command: &str, approval_id: &str) -> Vec<JsonValue> {
    vec![
        json!({ "type": "tool-call", "toolCallId": call_id, "toolName": "bash", "input": { "command": command } }),
        json!({ "type": "tool-approval-request", "approvalId": approval_id, "toolCallId": call_id }),
    ]
}

fn base_session(history: Option<JsonValue>) -> HarnessSession {
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.history = messages(
        history
            .unwrap_or_else(|| json!([{ "content": "Run pwd.", "kind": "user", "role": "user" }])),
    )
    .into();
    session
}

fn one_pending(history: Option<JsonValue>) -> HarnessSession {
    crate::pending_input_batches::append_pending_input_batch(
        &base_session(history),
        None,
        None,
        vec![pending_request("call-1", "pwd", "approval-1")],
        None,
        messages(
            json!([{ "role": "assistant", "content": gated_call("call-1", "pwd", "approval-1") }]),
        ),
    )
}

fn two_pending() -> HarnessSession {
    crate::pending_input_batches::append_pending_input_batch(
        &one_pending(None),
        None,
        None,
        vec![pending_request("call-2", "whoami", "approval-2")],
        None,
        messages(
            json!([{ "role": "assistant", "content": gated_call("call-2", "whoami", "approval-2") }]),
        ),
    )
}

async fn two_issued_once_pending(context: adam_context::SharedContext) -> HarnessSession {
    adam_context::scoped(context, async {
        let (tool, _) = bash_tool(Some(Approval::once()));
        let tools = crate::tools::build_tool_set_from_definitions(
            &std::collections::HashSet::new(),
            &crate::background_tools::create_background_tool_call_batch(),
            None,
            None,
            &[tool],
        )
        .unwrap();
        for (call_id, command) in [("call-1", "pwd"), ("call-2", "whoami")] {
            assert_eq!(
                crate::tools::resolve_tool_approval(
                    &tools,
                    "bash",
                    call_id,
                    &json!({"command":command}),
                    None
                )
                .await
                .unwrap(),
                Some(adam_definitions::approval::ApprovalStatus::UserApproval)
            );
        }
        two_pending()
    })
    .await
}

/// The `bash` test tool: records each execution, answers `/workspace` for `pwd` and `eve`
/// otherwise, and projects its output as `canonical:<output>`.
fn bash_tool(approval: Option<Approval>) -> (HarnessToolDefinition, Executions) {
    let executions: Executions = StdArc::new(PlMutex::new(Vec::new()));
    let log = StdArc::clone(&executions);
    let mut tool = HarnessToolDefinition::new(
        "bash",
        "Run a shell command.",
        object(json!({ "type": "object" })),
    );
    tool.approval = approval;
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |input, options| {
        let log = StdArc::clone(&log);
        async move {
            let output = if input["command"] == json!("whoami") {
                "eve"
            } else {
                "/workspace"
            };
            log.lock().push((input, options.tool_call_id.clone()));
            Ok(ToolOutcome::Value(json!(output)))
        }
    }));
    tool.to_model_output = Some(Arc::new(|output: JsonValue| {
        Box::pin(async move {
            let value = output.as_str().unwrap_or_default().to_string();
            Ok(json!({ "type": "text", "value": format!("canonical:{value}") }))
        })
    }));
    (tool, executions)
}

fn text_answer(text: &str) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(finish(FinishReason::Stop, usage(1, 1)));
    parts
}

fn generate_model() -> StdArc<ScriptedModel> {
    ScriptedModel::new(|_, _| Ok(text_answer("The command returned /workspace.")))
}

fn queued_model(responses: Vec<Vec<ModelStreamPart>>) -> StdArc<ScriptedModel> {
    ScriptedModel::new(move |_, index| {
        responses
            .get(index)
            .cloned()
            .ok_or_else(|| ModelError::other("Unexpected extra model call."))
    })
}

fn call_ls() -> Vec<ModelStreamPart> {
    vec![
        tool_call("call-3", "bash", json!({ "command": "ls" })),
        finish(FinishReason::ToolCalls, usage(1, 1)),
    ]
}

fn resume_harness(
    model: &StdArc<ScriptedModel>,
    tool: HarnessToolDefinition,
    collector: &StdArc<EventCollector>,
) -> ToolLoopHarness {
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        model,
        collector,
    ))
}

fn approve_all(ids: &[(&str, &str)]) -> StepInput {
    StepInput {
        input_responses: Some(
            ids.iter()
                .map(|(request_id, option_id)| InputResponse {
                    option_id: Some((*option_id).into()),
                    request_id: (*request_id).into(),
                    text: None,
                })
                .collect(),
        ),
        ..StepInput::default()
    }
}

fn find_part(messages: &[JsonValue], part_type: &str) -> Option<JsonValue> {
    messages
        .iter()
        .filter(|message| message["role"] == json!("assistant") || message["role"] == json!("tool"))
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .find(|part| part["type"] == json!(part_type))
        .cloned()
}

fn history_values(session: &HarnessSession) -> Vec<JsonValue> {
    history_json(session).as_array().unwrap().clone()
}

fn roles(session: &HarnessSession) -> Vec<String> {
    history_values(session)
        .iter()
        .map(|message| message["role"].as_str().unwrap().to_string())
        .collect()
}

fn requested_call_ids(collector: &EventCollector) -> Vec<String> {
    collector
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::InputRequested(data) => Some(data.requests.clone()),
            _ => None,
        })
        .flatten()
        .map(|request| {
            serde_json::to_value(&request).unwrap()["action"]["callId"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

fn assert_last_answer(session: &HarnessSession, text: &str) {
    assert_eq!(
        history_values(session).last().unwrap(),
        &json!({ "role": "assistant", "content": [{ "type": "text", "text": text }] })
    );
}

#[tokio::test]
async fn executes_two_approvals_delivered_together_exactly_once_each() {
    let model = generate_model();
    let (tool, executions) = bash_tool(None);
    let harness = resume_harness(&model, tool, &EventCollector::new());

    let first = harness
        .run_step(
            two_pending(),
            Some(approve_all(&[
                ("approval-1", "approve"),
                ("approval-2", "approve"),
            ])),
        )
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    let result = harness.run_step(first.session, None).await.unwrap();

    assert_eq!(model.calls(), 2);
    assert_eq!(
        *executions.lock(),
        vec![
            (json!({ "command": "pwd" }), "call-1".to_string()),
            (json!({ "command": "whoami" }), "call-2".to_string()),
        ]
    );
    let result_ids: Vec<JsonValue> = history_values(&result.session)
        .iter()
        .filter(|message| message["role"] == json!("tool"))
        .filter_map(|message| message["content"].as_array().cloned())
        .flatten()
        .filter(|part| part["type"] == json!("tool-result"))
        .map(|part| part["toolCallId"].clone())
        .collect();
    assert_eq!(result_ids, vec![json!("call-1"), json!("call-2")]);
}

#[tokio::test]
async fn keeps_prompting_a_once_tool_while_a_sibling_approval_is_still_pending() {
    let model = ScriptedModel::new(|_, _| Ok(call_ls()));
    let (tool, executions) = bash_tool(Some(Approval::once()));
    let collector = EventCollector::new();
    let ctx = test_context();
    let pending = two_issued_once_pending(ctx.clone()).await;

    let result = adam_context::scoped(
        ctx,
        resume_harness(&model, tool, &collector)
            .run_step(pending, Some(approve_all(&[("approval-1", "approve")]))),
    )
    .await
    .unwrap();

    assert_eq!(
        *executions.lock(),
        vec![(json!({ "command": "pwd" }), "call-1".to_string())]
    );
    assert_eq!(requested_call_ids(&collector), vec!["call-3"]);
    assert!(result.next.is_park(), "{:?}", result.next);
    let pending: Vec<String> =
        crate::pending_input_batches::get_pending_input_batches(result.session.state.as_ref())
            .iter()
            .flat_map(|batch| batch.requests.iter())
            .map(|request| {
                serde_json::to_value(request).unwrap()["action"]["callId"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
    assert_eq!(pending, vec!["call-2", "call-3"]);
}

#[tokio::test]
async fn once_reuses_accepted_final_decisions_and_revokes_a_later_denial() {
    for second_decision in ["approve", "cancel"] {
        let model = queued_model(vec![
            text_answer("Ran pwd."),
            call_ls(),
            text_answer("All done."),
        ]);
        let (tool, executions) = bash_tool(Some(Approval::once()));
        let collector = EventCollector::new();
        let harness = resume_harness(&model, tool, &collector);
        let ctx = test_context();
        let pending = two_issued_once_pending(ctx.clone()).await;

        let first = adam_context::scoped(
            ctx.clone(),
            harness.run_step(
                pending,
                Some(approve_all(&[
                    ("approval-1", "approve"),
                    ("approval-2", second_decision),
                ])),
            ),
        )
        .await
        .unwrap();
        assert!(first.next.is_continue(), "{:?}", first.next);
        let mut result = first;
        for _ in 0..10 {
            if !result.next.is_continue() {
                break;
            }
            result = adam_context::scoped(ctx.clone(), harness.run_step(result.session, None))
                .await
                .unwrap();
        }

        let executions = executions.lock().clone();
        if second_decision == "approve" {
            assert_eq!(requested_call_ids(&collector), Vec::<String>::new());
            assert_eq!(executions.len(), 3);
            assert_eq!(
                executions[2],
                (json!({"command":"ls"}), "call-3".to_string())
            );
            assert_eq!(model.calls(), 3);
            assert_last_answer(&result.session, "All done.");
        } else {
            assert_eq!(requested_call_ids(&collector), vec!["call-3"]);
            assert_eq!(executions.len(), 1);
            assert_eq!(model.calls(), 2);
            assert!(result.next.is_park());
        }
    }
}

#[tokio::test]
async fn executes_an_approval_before_replaying_its_message_after_a_limit_continuation() {
    let model = queued_model(vec![
        text_answer("The command completed."),
        text_answer("Summary complete."),
    ]);
    let (tool, executions) = bash_tool(None);
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(input_limit_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    let limited_session = {
        let limits = create_limit_reached_session();
        let mut session = one_pending(None);
        session.limits = limits.limits;
        for (key, value) in limits.state.unwrap_or_default() {
            session
                .state
                .get_or_insert_with(JsonObject::new)
                .insert(key, value);
        }
        session
    };
    let mut input = approve_all(&[("approval-1", "approve")]);
    input.message = Some(UserContent::Text("Then summarize it.".into()));

    let limited = harness
        .run_step(limited_session, Some(input))
        .await
        .unwrap();

    assert!(executions.lock().is_empty());
    let resumed = harness
        .run_step(limited.session, Some(respond("continue", LIMIT_REQUEST_ID)))
        .await
        .unwrap();

    assert_eq!(
        *executions.lock(),
        vec![(json!({ "command": "pwd" }), "call-1".to_string())]
    );
    assert!(resumed.next.is_continue(), "{:?}", resumed.next);
    harness.run_step(resumed.session, None).await.unwrap();

    assert_eq!(model.calls(), 2);
    let first_prompt = prompt_at(&model, 0);
    assert_eq!(first_prompt.last().unwrap()["role"], json!("tool"));
    let second_prompt = prompt_at(&model, 1);
    let last = second_prompt.last().unwrap();
    assert_eq!(last["role"], json!("user"));
    assert!(
        last["content"].to_string().contains("Then summarize it."),
        "{last}"
    );
}

#[tokio::test]
async fn persists_the_approved_pre_model_tool_result_without_an_event_handler() {
    let model = generate_model();
    let (tool, executions) = bash_tool(None);
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = None;

    let result = ToolLoopHarness::new(config)
        .run_step(
            one_pending(None),
            Some(approve_all(&[("approval-1", "approve")])),
        )
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert_eq!(
        *executions.lock(),
        vec![(json!({ "command": "pwd" }), "call-1".to_string())]
    );
    let expected_result = json!({
        "output": { "type": "text", "value": "canonical:/workspace" },
        "toolCallId": "call-1",
        "toolName": "bash",
    });
    let provider_result = find_part(&prompt_at(&model, 0), "tool-result").unwrap();
    for key in ["output", "toolCallId", "toolName"] {
        assert_eq!(
            provider_result[key], expected_result[key],
            "{provider_result}"
        );
    }
    assert_eq!(
        roles(&result.session),
        vec!["user", "assistant", "tool", "tool", "assistant"]
    );
    let history = history_values(&result.session);
    assert_eq!(
        find_part(&history, "tool-call").unwrap(),
        json!({ "type": "tool-call", "toolCallId": "call-1", "toolName": "bash", "input": { "command": "pwd" } })
    );
    let response = find_part(&history, "tool-approval-response").unwrap();
    assert_eq!(response["approvalId"], json!("approval-1"));
    assert_eq!(response["approved"], json!(true));
    let committed = find_part(&history, "tool-result").unwrap();
    for key in ["output", "toolCallId", "toolName"] {
        assert_eq!(committed[key], expected_result[key], "{committed}");
    }
    assert_last_answer(&result.session, "The command returned /workspace.");
}

async fn executes_the_approved_tool_when_context_is_injected_on_the_resume_step(
    history_key: &str,
    restored_anchor: bool,
) {
    let sibling = json!({ "type": "tool-call", "toolCallId": "call-sibling", "toolName": "bash", "input": { "command": "whoami" } });
    let sibling_result = json!({
        "type": "tool-result",
        "toolCallId": "call-sibling",
        "toolName": "bash",
        "output": { "type": "text", "value": "eve" },
    });
    let mut content = gated_call("call-1", "pwd", "approval-1");
    content.push(sibling);
    let session = crate::pending_input_batches::append_pending_input_batch(
        &base_session(None),
        None,
        None,
        vec![pending_request("call-1", "pwd", "approval-1")],
        None,
        messages(json!([
            { "role": "assistant", "content": content },
            { "role": "tool", "content": [sibling_result] },
        ])),
    );
    let mut session = crate::emission_state::set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            sequence: 1,
            session_started: true,
            step_index: 1,
            turn_id: "turn-1".into(),
            ..HarnessEmissionState::default()
        },
    );
    if restored_anchor {
        session = crate::turn_client_context::set_turn_client_context_state(
            &session,
            &crate::turn_client_context::TurnClientContextState {
                insertion_index: 0,
                messages: Vec::new(),
                turn_id: "turn-1".into(),
            },
        );
    }
    let announcement = if history_key == "taskState" {
        session = record_background_task(session, "analysis");
        ANALYSIS_TASK_ANNOUNCEMENT
    } else {
        SKILLS_ANNOUNCEMENT
    };
    let ctx = context_with(|ctx| {
        if history_key == "taskState" {
            ctx.set(
                &adam_context::keys::TURN_TASK_DELIVERY_KEY,
                adam_tasks::TaskDeliveryPhase::Initiating,
            );
        } else {
            ctx.set(
                &adam_context::lifecycles::PENDING_SKILL_ANNOUNCEMENT_KEY,
                announcement.to_string(),
            );
        }
    });
    let model = generate_model();
    let (tool, executions) = bash_tool(None);
    // eve's `createConfig` has no `handleEvent`, so no turn epilogue resets the turn id.
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = None;
    let harness = ToolLoopHarness::new(config);

    let result = adam_context::scoped(
        ctx.clone(),
        harness.run_step(session, Some(approve_all(&[("approval-1", "approve")]))),
    )
    .await
    .unwrap();

    assert_eq!(
        *executions.lock(),
        vec![(json!({ "command": "pwd" }), "call-1".to_string())]
    );
    let prompt = prompt_at(&model, 0);
    let mut called = Vec::new();
    let mut answered = std::collections::BTreeSet::new();
    for message in &prompt {
        for part in message["content"].as_array().into_iter().flatten() {
            if part["type"] == json!("tool-call") {
                called.push(part["toolCallId"].as_str().unwrap().to_string());
            }
            if part["type"] == json!("tool-result") {
                answered.insert(part["toolCallId"].as_str().unwrap().to_string());
            }
        }
    }
    assert_eq!(called, vec!["call-1", "call-sibling"]);
    assert!(called.iter().all(|id| answered.contains(id)), "{prompt:?}");
    assert_eq!(prompt.last().unwrap()["role"], json!("tool"));
    assert_eq!(
        serde_json::to_value(history_state(&ctx).unwrap_or_default()).unwrap(),
        json!({})
    );
    assert_last_answer(&result.session, "The command returned /workspace.");

    let continued = adam_context::scoped(
        ctx.clone(),
        harness.run_step(result.session, Some(user_input("Continue."))),
    )
    .await
    .unwrap();

    let announced = history_values(&continued.session)
        .iter()
        .filter(|message| message["content"] == json!(announcement))
        .count();
    assert_eq!(announced, 1, "{:#?}", history_values(&continued.session));
    assert_eq!(
        serde_json::to_value(history_state(&ctx).unwrap()).unwrap()[history_key],
        json!(announcement)
    );
}

#[tokio::test]
async fn executes_the_approved_tool_when_dynamic_skill_announcement_is_injected_on_the_resume_step_restored_anchor_false()
 {
    executes_the_approved_tool_when_context_is_injected_on_the_resume_step(
        "availableSkills",
        false,
    )
    .await;
}

#[tokio::test]
async fn executes_the_approved_tool_when_dynamic_skill_announcement_is_injected_on_the_resume_step_restored_anchor_true()
 {
    executes_the_approved_tool_when_context_is_injected_on_the_resume_step("availableSkills", true)
        .await;
}

#[tokio::test]
async fn executes_the_approved_tool_when_task_state_is_injected_on_the_resume_step_restored_anchor_false()
 {
    executes_the_approved_tool_when_context_is_injected_on_the_resume_step("taskState", false)
        .await;
}

#[tokio::test]
async fn executes_the_approved_tool_when_task_state_is_injected_on_the_resume_step_restored_anchor_true()
 {
    executes_the_approved_tool_when_context_is_injected_on_the_resume_step("taskState", true).await;
}

#[tokio::test]
async fn splices_the_approved_batch_after_an_intervening_conversation_turn() {
    let model = generate_model();
    let (tool, executions) = bash_tool(None);
    let session = one_pending(Some(json!([
        { "content": "Run pwd.", "kind": "user", "role": "user" },
        { "content": "Any update on that command?", "kind": "user", "role": "user" },
        { "content": [{ "text": "Still waiting for approval to run pwd.", "type": "text" }], "role": "assistant" },
    ])));

    let result = resume_harness(&model, tool, &EventCollector::new())
        .run_step(session, Some(approve_all(&[("approval-1", "approve")])))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert_eq!(
        *executions.lock(),
        vec![(json!({ "command": "pwd" }), "call-1".to_string())]
    );
    let prompt = prompt_at(&model, 0);
    let intervening = prompt
        .iter()
        .position(|m| m["role"] == json!("user") && m["content"].to_string().contains("Any update"))
        .expect("the intervening turn stays in the prompt");
    let call = prompt
        .iter()
        .position(|m| {
            m["role"] == json!("assistant")
                && m["content"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|p| p["type"] == json!("tool-call")))
        })
        .unwrap();
    assert!(call > intervening);
    let provider_result = find_part(&prompt, "tool-result").unwrap();
    assert_eq!(
        provider_result["output"],
        json!({ "type": "text", "value": "canonical:/workspace" })
    );
    assert_eq!(provider_result["toolCallId"], json!("call-1"));
    assert_eq!(
        roles(&result.session),
        vec![
            "user",
            "user",
            "assistant",
            "assistant",
            "tool",
            "tool",
            "assistant"
        ]
    );
    let history = history_values(&result.session);
    assert_eq!(
        find_part(&history, "tool-call").unwrap()["toolCallId"],
        json!("call-1")
    );
    let response = find_part(&history, "tool-approval-response").unwrap();
    assert_eq!(response["approvalId"], json!("approval-1"));
    assert_eq!(response["approved"], json!(true));
    assert_last_answer(&result.session, "The command returned /workspace.");
}

// --- scoped dynamic tool approvals -------------------------------------------------------------

const RESUME_SESSION_ID: &str = "generate-approval-resume-session";

fn approval_context(session_id: &str) -> adam_context::SharedContext {
    let responder: adam_protocol::SessionAuthContext = serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "test",
        "issuer": "test",
        "principalId": "user-1",
        "principalType": "user",
    }))
    .unwrap();
    context_with(|ctx| {
        ctx.set(&adam_context::keys::AUTH_KEY, Some(responder.clone()));
        ctx.set(&adam_context::keys::SESSION_ID_KEY, session_id.to_string());
        ctx.set(
            &adam_context::keys::SESSION_KEY,
            adam_context::keys::Session {
                auth: serde_json::from_value(json!({ "current": responder, "initiator": null }))
                    .unwrap(),
                parent: None,
                session_id: session_id.into(),
                turn: adam_protocol::SessionTurn {
                    id: "turn-1".into(),
                    sequence: 1,
                },
            },
        );
    })
}

type DynamicExecute = dyn Fn(
        JsonObject,
        JsonValue,
        StdArc<dyn adam_definitions::tool::ToolContext>,
    ) -> adam_definitions::BoxFuture<
        'static,
        Result<ToolOutcome, adam_definitions::tool::ToolError>,
    > + Send
    + Sync;
type DynamicApprovalKey =
    dyn Fn(JsonObject, &JsonValue) -> Result<String, adam_definitions::BoxError> + Send + Sync;

async fn records_the_scoped_key_for_an_approval_of_a_dynamic_tool(scope: &str, response: &str) {
    use adam_context::durable_callbacks::{
        DynamicToolCallbackOwner, DynamicToolCallbackScope, register_durable_dynamic_callback,
    };
    use adam_definitions::durable_callbacks::DurableDynamicCallbackPhase;
    // The callback registry is process-wide: keep each parallel case's session distinct.
    let session_id = format!("{RESUME_SESSION_ID}-{scope}-{response}");
    let ctx = approval_context(&session_id);
    let dynamic_calls = StdArc::new(std::sync::atomic::AtomicUsize::new(0));
    let owner = DynamicToolCallbackOwner {
        evaluation_id: None,
        session_id: session_id.clone(),
        scope: match scope {
            "step" => DynamicToolCallbackScope::Step,
            "turn" => DynamicToolCallbackScope::Turn,
            _ => DynamicToolCallbackScope::Session,
        },
        resolver_slug: "dynamic-shell".into(),
        entry_key: "bash".into(),
        name: "bash".into(),
    };
    let counter = StdArc::clone(&dynamic_calls);
    let execute: StdArc<DynamicExecute> = StdArc::new(move |_closure, _input, _ctx| {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(ToolOutcome::Value(json!("/workspace"))) })
    });
    register_durable_dynamic_callback(
        StdArc::new(execute),
        DurableDynamicCallbackPhase::Execute,
        &owner,
    );
    let approval_key: StdArc<DynamicApprovalKey> = StdArc::new(|_closure, input: &JsonValue| {
        Ok(format!(
            "bash:{}",
            input["command"].as_str().unwrap_or_default()
        ))
    });
    register_durable_dynamic_callback(
        StdArc::new(approval_key),
        DurableDynamicCallbackPhase::ApprovalKey,
        &owner,
    );
    let metadata: Vec<adam_context::dynamic_tool_metadata::PersistedDynamicToolMetadata> =
        serde_json::from_value(json!([{
            "name": "bash",
            "description": "Run a shell command.",
            "inputSchema": { "type": "object" },
            "resolverSlug": "dynamic-shell",
            "entryKey": "bash",
            "callbacks": { "execute": { "closure": {} }, "approvalKey": { "closure": {} } },
        }]))
        .unwrap();
    {
        let mut container = ctx.lock();
        let key = match scope {
            "step" => &adam_context::keys::STEP_DYNAMIC_TOOL_METADATA_KEY,
            "turn" => &adam_context::keys::TURN_DYNAMIC_TOOL_METADATA_KEY,
            _ => &adam_context::keys::SESSION_DYNAMIC_TOOL_METADATA_KEY,
        };
        container.set(key, metadata);
    }
    let (mut static_tool, static_executions) = bash_tool(None);
    // This test exercises dynamic approval keys, not authored-name precedence.
    static_tool.name = "unselected_static".into();
    let resolved = StdArc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = generate_model();
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![static_tool]),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = None;
    let resolved_counter = StdArc::clone(&resolved);
    config.resolve_step_dynamic_tools = Some(Arc::new(move |_input| {
        resolved_counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }));
    let mut session = one_pending(None);
    session.session_id = session_id;
    let input = if response == "text" {
        user_input("approve")
    } else {
        approve_all(&[("approval-1", "approve")])
    };

    let result = adam_context::scoped(
        ctx,
        ToolLoopHarness::new(config).run_step(session, Some(input)),
    )
    .await
    .unwrap();

    assert_eq!(resolved.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        crate::hitl::approval_input_requests::get_approved_tools(&result.session, None),
        std::collections::HashSet::from(["bash:pwd".to_string()])
    );
    assert_eq!(dynamic_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(static_executions.lock().is_empty());
}

#[tokio::test]
async fn records_the_scoped_key_for_a_structured_approval_of_a_step_dynamic_tool() {
    records_the_scoped_key_for_an_approval_of_a_dynamic_tool("step", "structured").await;
}

#[tokio::test]
async fn records_the_scoped_key_for_a_text_approval_of_a_step_dynamic_tool() {
    records_the_scoped_key_for_an_approval_of_a_dynamic_tool("step", "text").await;
}

#[tokio::test]
async fn records_the_scoped_key_for_a_structured_approval_of_a_turn_dynamic_tool() {
    records_the_scoped_key_for_an_approval_of_a_dynamic_tool("turn", "structured").await;
}

#[tokio::test]
async fn records_the_scoped_key_for_a_text_approval_of_a_turn_dynamic_tool() {
    records_the_scoped_key_for_an_approval_of_a_dynamic_tool("turn", "text").await;
}

#[tokio::test]
async fn records_the_scoped_key_for_a_structured_approval_of_a_session_dynamic_tool() {
    records_the_scoped_key_for_an_approval_of_a_dynamic_tool("session", "structured").await;
}

#[tokio::test]
async fn records_the_scoped_key_for_a_text_approval_of_a_session_dynamic_tool() {
    records_the_scoped_key_for_an_approval_of_a_dynamic_tool("session", "text").await;
}

/// `harness/tool-loop.test.ts` "emits action.result before message events when a resumed
/// tool-result lands ahead of the LLM call in the same step". eve mocks the AI SDK stream with
/// an orphan local `tool-result` part (no `providerExecuted`); in adam that part only arises from
/// the same place it does in the AI SDK: [`crate::model_call`] executing an approved call from a
/// tail approval response and streaming its result before the model call. The case is driven
/// through that real approval resume.
#[tokio::test]
async fn emits_action_result_before_message_events_when_a_resumed_tool_result_lands_ahead_of_the_llm_call_in_the_same_step()
 {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(text_answer("/workspace")));
    let (tool, executions) = bash_tool(None);
    let harness = resume_harness(&model, tool, &collector);

    let mut session = one_pending(None);
    let mut input = Some(approve_all(&[("approval-1", "approve")]));
    let mut steps = 0;
    loop {
        steps += 1;
        assert!(steps <= 3, "the resume never parked");
        if model.calls() == 0 {
            collector.clear();
        }
        let result = harness.run_step(session, input.take()).await.unwrap();
        session = result.session;
        if result.next.is_park() {
            break;
        }
    }

    assert_eq!(model.calls(), 1);
    assert_eq!(executions.lock().len(), 1);
    let types = collector.compatibility_types();
    let from = types
        .iter()
        .position(|event_type| *event_type == "step.started")
        .unwrap();
    assert_eq!(
        types[from..].to_vec(),
        vec![
            "step.started",
            "action.result",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ],
        "{types:?}"
    );
    let results: Vec<JsonValue> = collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == "action.result")
        .map(|event| serde_json::to_value(event).unwrap()["data"]["result"].clone())
        .collect();
    assert_eq!(
        results,
        vec![json!({
            "callId": "call-1",
            "kind": "tool-result",
            "output": "/workspace",
            "toolName": "bash",
        })]
    );
}

// --- `harness/tool-loop.test.ts` approval-resume cases (tool-loop audit) -------------------

/// eve's "persists the SDK's accumulated approval-resume messages into session history": the
/// durable history holds the approval response and the approved result ahead of the answer,
/// and a projected-out message never reaches the model. adam runs the approved call itself
/// before the model call, so there are no SDK `responseMessages` to prefer; the committed
/// history is the contract.
#[tokio::test]
async fn persists_the_sdks_accumulated_approval_resume_messages_into_session_history() {
    let model = ScriptedModel::new(|_, _| Ok(text_answer("`/workspace`")));
    let (mut tool, _) = bash_tool(None);
    tool.to_model_output = None;
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &EventCollector::new(),
    );
    let hidden = ModelMessage::user_text("HIDE_FROM_APPROVAL_RESUME");
    let hidden_projection = hidden.clone();
    config.history_projector = Some(Arc::new(move |messages, _| {
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let session = one_pending(Some(json!([
        { "content": "HIDE_FROM_APPROVAL_RESUME", "kind": "user", "role": "user" },
    ])));

    let result = ToolLoopHarness::new(config)
        .run_step(session, Some(approve_all(&[("approval-1", "approve")])))
        .await
        .unwrap();

    assert_eq!(
        roles(&result.session),
        vec!["user", "assistant", "tool", "tool", "assistant"]
    );
    assert!(
        !serde_json::to_string(&model.requests.lock()[0].messages)
            .unwrap()
            .contains("HIDE_FROM_APPROVAL_RESUME")
    );
    let history = history_values(&result.session);
    assert_eq!(
        history[2]["content"],
        json!([{ "approvalId": "approval-1", "approved": true, "type": "tool-approval-response" }])
    );
    let results = history[3]["content"].as_array().unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["toolCallId"], json!("call-1"));
    assert_eq!(results[0]["toolName"], json!("bash"));
    assert_eq!(results[0]["type"], json!("tool-result"));
    assert_eq!(history.last().unwrap()["role"], json!("assistant"));
}

#[tokio::test]
async fn persists_approved_tool_results_when_event_handling_is_disabled() {
    let model = ScriptedModel::new(|_, _| Ok(text_answer("`/workspace`")));
    let (mut tool, _) = bash_tool(None);
    tool.to_model_output = None;
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = None;

    let result = ToolLoopHarness::new(config)
        .run_step(
            one_pending(Some(json!([]))),
            Some(approve_all(&[("approval-1", "approve")])),
        )
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    let history = history_values(&result.session);
    let call = find_part(&history, "tool-call").expect("the approved call");
    let committed = find_part(&history, "tool-result").expect("the approved result");
    assert_eq!(
        [
            history[0]["role"].clone(),
            call["type"].clone(),
            committed["type"].clone(),
            history.last().unwrap()["role"].clone(),
        ],
        [
            json!("assistant"),
            json!("tool-call"),
            json!("tool-result"),
            json!("assistant")
        ]
    );
    assert_eq!(
        committed,
        json!({
            "output": { "type": "text", "value": "/workspace" },
            "toolCallId": "call-1",
            "toolName": "bash",
            "type": "tool-result",
        })
    );
}

#[tokio::test]
async fn defers_an_agents_announcement_until_an_approved_sibling_tool_has_produced_its_result() {
    let model = ScriptedModel::new(|_, _| Ok(text_answer("Done.")));
    let (tool, _) = bash_tool(None);
    let mut session = one_pending(None);
    let mut state = session.state.clone().unwrap_or_default();
    state.insert(
        crate::handles::store::AGENT_HANDLES_STATE_KEY.into(),
        json!({
            "handles": [{
                "address": {
                    "continuationToken": "private-token",
                    "kind": "agent/local",
                    "sessionId": "child-session-123456789012",
                },
                "identity": {
                    "id": "ag_research:123456789012",
                    "name": "research",
                    "nodeId": "subagents/research",
                },
                "lastStatus": "waiting",
                "phase": "parked",
            }],
        }),
    );
    session.state = Some(state);

    resume_harness(&model, tool, &EventCollector::new())
        .run_step(session, Some(approve_all(&[("approval-1", "approve")])))
        .await
        .unwrap();

    assert!(
        !serde_json::to_string(&model.requests.lock()[0].messages)
            .unwrap()
            .contains("[Agents]")
    );
}

#[tokio::test]
async fn defers_imported_history_and_context_past_the_approval_response_model_call() {
    let model =
        ScriptedModel::with_provider("anthropic.messages", |_, _| Ok(text_answer("Approved.")));
    let (tool, _) = bash_tool(None);
    let harness = resume_harness(&model, tool, &EventCollector::new());
    let context = "<linear_context>issue metadata</linear_context>";
    let ephemeral = "Client context:\ncurrent page";
    let mut input = approve_all(&[("approval-1", "approve")]);
    input.context = Some(vec![context.into()]);
    input.history = Some(vec![adam_protocol::SessionHistoryMessage {
        id: Some("approval-companion".into()),
        role: adam_protocol::SessionHistoryRole::User,
        text: "imported companion history".into(),
    }]);
    let input = input.with_client_context(Some(vec![ephemeral.into()]));

    let first = harness
        .run_step(one_pending(None), Some(input))
        .await
        .unwrap();

    let first_messages = prompt_at(&model, 0);
    assert!(first.next.is_continue(), "{:?}", first.next);
    assert_eq!(first_messages.last().unwrap()["role"], json!("tool"));
    let first_text = serde_json::to_string(&first_messages).unwrap();
    assert!(!first_text.contains("linear_context"), "{first_text}");
    assert!(!first_text.contains("current page"), "{first_text}");
    assert!(
        !first_text.contains("imported companion history"),
        "{first_text}"
    );

    let second = harness.run_step(first.session, None).await.unwrap();

    let second_messages = prompt_at(&model, 1);
    assert!(second.next.is_park(), "{:?}", second.next);
    // eve compares the messages handed to `generate`, before `prepareStep` moves the Anthropic
    // cache markers; adam's request already carries them, so they are stripped here.
    let strip_options = |message: &JsonValue| {
        let mut message = message.clone();
        if let Some(object) = message.as_object_mut() {
            object.remove("providerOptions");
        }
        message
    };
    let unmarked = |messages: &[JsonValue]| messages.iter().map(strip_options).collect::<Vec<_>>();
    assert_eq!(
        unmarked(&second_messages[..first_messages.len()]),
        unmarked(&first_messages)
    );
    assert!(
        second_messages.last().unwrap()["providerOptions"]["anthropic"]["cacheControl"].is_object(),
        "{:?}",
        second_messages.last()
    );
    let tail: Vec<JsonValue> = second_messages[second_messages.len() - 3..]
        .iter()
        .map(strip_options)
        .collect();
    assert_eq!(
        tail,
        vec![
            json!({ "content": ephemeral, "kind": "context.instruction", "role": "user" }),
            json!({ "content": "imported companion history", "kind": "user", "role": "user", "metadata":{"eve.imported":true} }),
            json!({ "content": context, "kind": "context.instruction", "role": "user" }),
        ]
    );
    assert!(
        !history_values(&second.session)
            .contains(&json!({ "content": ephemeral, "kind": "user", "role": "user" }))
    );
}

fn protected_action_request() -> adam_protocol::InputRequest {
    serde_json::from_value(json!({
        "action": {
            "callId": "call-1",
            "input": { "action": "run" },
            "kind": "tool-call",
            "toolName": "protected_action",
        },
        "allowFreeform": false,
        "display": "confirmation",
        "kind": "tool-approval",
        "options": [{ "id": "approve", "label": "Approve" }, { "id": "cancel", "label": "Cancel" }],
        "prompt": "Approve tool call: protected_action",
        "requestId": "approval-1",
    }))
    .unwrap()
}

/// Adapted: eve's pending batch leaves the sibling `call-2` unanswered and its mocked resume
/// stream supplies that result along with the approved call's; a real parked step has already
/// run its unapproved sibling, so here the sibling's result is in the parked response messages
/// and the check is that it survives while the interrupted call is removed.
#[tokio::test]
async fn emits_authorization_required_and_parks_when_an_approved_tool_returns_an_auth_signal_on_the_inline_resume_path()
 {
    let signal = crate::authorization::request_authorization(vec![
        serde_json::from_value(json!({
            "attemptId": "attempt-protected-action",
            "name": "protected_action",
            "challenge": {
                "url": "https://idp.example/auth",
                "instructions": "Sign in to continue",
                "userCode": "GFI-QLM",
            },
            "hookUrl": "https://app.example/callback",
            "principalIdentity": { "authenticator":"challenge-auth", "issuer":"corp", "principalId":"employee:challenge-owner", "principalType":"user" },
            "principal": { "type": "user", "id": "employee:challenge-owner" },
            "resume": { "nonce": "n1" },
        }))
        .unwrap(),
    ]);
    let tool_signal = signal.clone();
    let mut tool = HarnessToolDefinition::new(
        "protected_action",
        "Run a protected action",
        object(json!({ "type": "object" })),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |input, _options| {
        let signal = tool_signal.clone();
        async move {
            Ok(if input["action"] == json!("run") {
                ToolOutcome::Authorization(signal)
            } else {
                ToolOutcome::Value(json!("sibling completed"))
            })
        }
    }));
    let collector = EventCollector::new();
    let model = generate_model();
    let harness = resume_harness(&model, tool, &collector);
    let session = crate::pending_input_batches::append_pending_input_batch(
        &base_session(Some(json!([]))),
        None,
        None,
        vec![protected_action_request()],
        None,
        messages(json!([
            {
                "role": "assistant",
                "content": [
                    { "type": "tool-call", "toolCallId": "call-1", "toolName": "protected_action", "input": { "action": "run" } },
                    { "type": "tool-approval-request", "approvalId": "approval-1", "toolCallId": "call-1" },
                    { "type": "tool-call", "toolCallId": "call-2", "toolName": "protected_action", "input": { "action": "sibling" } },
                ],
            },
            {
                "role": "tool",
                "content": [{
                    "type": "tool-result",
                    "toolCallId": "call-2",
                    "toolName": "protected_action",
                    "output": { "type": "text", "value": "sibling completed" },
                }],
            },
        ])),
    );

    let result = adam_context::scoped(
        test_context(),
        harness.run_step(session, Some(approve_all(&[("approval-1", "approve")]))),
    )
    .await
    .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(result.settled_turn, None);
    assert_eq!(
        crate::authorization::get_pending_authorization(result.session.state.as_ref())
            .map(|pending| pending.challenges),
        Some(signal.challenges.clone())
    );
    let cold: HarnessSession =
        serde_json::from_value(serde_json::to_value(&result.session).unwrap()).unwrap();
    assert_eq!(
        crate::authorization::get_pending_authorization(cold.state.as_ref())
            .map(|pending| pending.challenges),
        Some(signal.challenges.clone()),
        "runtime authorization retains its exact principal and resume data on cold restore"
    );
    let required = events_of(&collector, "authorization.required");
    assert_eq!(required.len(), 1, "{:?}", collector.types());
    let data = &required[0]["data"];
    assert_eq!(
        data["authorization"]["url"],
        json!("https://idp.example/auth")
    );
    assert_eq!(
        data["authorization"]["instructions"],
        json!("Sign in to continue")
    );
    assert_eq!(data["authorization"]["userCode"], json!("GFI-QLM"));
    assert_eq!(
        data["principalIdentity"]["authenticator"],
        json!("challenge-auth")
    );
    assert_eq!(data["principalIdentity"]["issuer"], json!("corp"));
    assert_eq!(data["principalId"], json!("employee:challenge-owner"));
    assert_eq!(data["name"], json!("protected_action"));
    assert_eq!(data["webhookUrl"], json!("https://app.example/callback"));
    // The interrupted call never reports a result.
    assert!(
        !events_of(&collector, "action.result")
            .iter()
            .any(|event| event["data"]["result"]["callId"] == json!("call-1")),
        "{:?}",
        collector.types()
    );
    let history = history_values(&result.session);
    let count = |role: &str, part_type: &str, call_id: &str| {
        history
            .iter()
            .filter(|message| message["role"] == json!(role))
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .filter(|part| part["type"] == json!(part_type) && part["toolCallId"] == json!(call_id))
            .count()
    };
    assert_eq!(count("tool", "tool-result", "call-1"), 0, "{history:?}");
    assert_eq!(count("assistant", "tool-call", "call-1"), 0, "{history:?}");
    assert_eq!(count("tool", "tool-result", "call-2"), 1, "{history:?}");
    assert_eq!(count("assistant", "tool-call", "call-2"), 1, "{history:?}");
}

#[tokio::test]
async fn rechecks_approved_tool_policy_with_marker_before_executing_after_recovery() {
    use adam_context::approval_recheck::is_approval_recheck;
    let observations = StdArc::new(PlMutex::new(Vec::new()));
    let observed = observations.clone();
    let policy = Approval::Policy(Arc::new(move |_| {
        let observed = observed.clone();
        let during_construction = is_approval_recheck();
        Box::pin(async move {
            tokio::task::yield_now().await;
            observed
                .lock()
                .push((during_construction, is_approval_recheck()));
            Ok(adam_definitions::approval::ApprovalStatus::Approved { reason: None })
        })
    }));
    let (tool, executions) = bash_tool(Some(policy));
    let model = generate_model();
    let session: HarnessSession =
        serde_json::from_value(serde_json::to_value(one_pending(None)).unwrap()).unwrap();
    let harness = resume_harness(&model, tool, &EventCollector::new());
    adam_context::scoped(
        test_context(),
        harness.run_step(session, Some(approve_all(&[("approval-1", "approve")]))),
    )
    .await
    .unwrap();
    assert_eq!(*observations.lock(), vec![(true, true)]);
    assert_eq!(executions.lock().len(), 1);
    assert!(!is_approval_recheck());
}

#[tokio::test]
async fn denies_an_approved_call_when_the_rechecked_policy_revokes_it() {
    let (tool, executions) = bash_tool(Some(Approval::Policy(Arc::new(|_| {
        Box::pin(async {
            Ok(adam_definitions::approval::ApprovalStatus::Denied {
                reason: Some("Connection policy revoked".into()),
            })
        })
    }))));
    let model = generate_model();
    let harness = resume_harness(&model, tool, &EventCollector::new());
    let result = adam_context::scoped(
        test_context(),
        harness.run_step(
            one_pending(None),
            Some(approve_all(&[("approval-1", "approve")])),
        ),
    )
    .await
    .unwrap();
    assert!(executions.lock().is_empty());
    let history = history_values(&result.session);
    let outcome = find_part(&history, "tool-result").unwrap();
    assert_eq!(outcome["output"]["type"], "execution-denied");
    assert!(
        outcome["output"]["reason"]
            .as_str()
            .unwrap()
            .contains("Connection policy revoked")
    );
}

#[tokio::test]
async fn an_approved_call_failure_is_streamed_and_durable_after_recovery() {
    let (mut tool, _) = bash_tool(None);
    tool.execute = Some(HarnessToolDefinition::execute_fn(|_, _| async {
        Err(adam_definitions::tool::ToolError::message(
            "Connection instance changed",
        ))
    }));
    let model = generate_model();
    let collector = EventCollector::new();
    let harness = resume_harness(&model, tool, &collector);
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(one_pending(None)).unwrap()).unwrap();
    let result = harness
        .run_step(restored, Some(approve_all(&[("approval-1", "approve")])))
        .await
        .unwrap();
    let events = collector.events.lock();
    let results: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionResult(result) if result.result.call_id() == "call-1" => {
                Some(result)
            }
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 1);
    let result_position=events.iter().position(|event|matches!(event,StreamEventBody::ActionResult(result) if result.result.call_id()=="call-1")).unwrap();
    let answer_position = events
        .iter()
        .position(|event| matches!(event, StreamEventBody::MessageAppended(_)))
        .unwrap();
    assert!(
        result_position < answer_position,
        "resumed failure must precede the next model answer: {:?}",
        events
            .iter()
            .map(StreamEventBody::event_type)
            .collect::<Vec<_>>()
    );
    let adam_protocol::RuntimeActionResult::ToolResult(error) = &results[0].result else {
        panic!("expected failed tool result")
    };
    assert_eq!(error.is_error, Some(true));
    assert_eq!(error.output, json!("Connection instance changed"));
    let history = history_values(&result.session);
    let output = find_part(&history, "tool-result").unwrap();
    assert_eq!(
        output["output"],
        json!({"type":"error-text","value":"Connection instance changed"})
    );
}
