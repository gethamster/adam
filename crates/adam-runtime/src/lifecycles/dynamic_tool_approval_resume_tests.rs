//! Pending approvals retain their exact opening dynamic evaluation while newer model calls
//! advertise a different contribution; restoration reuses saved observations without producers.
use super::{
    EvaluateDynamicToolsInput, RestoreDynamicToolsInput, evaluate_dynamic_tools,
    restore_dynamic_tools,
};
use crate::lifecycles::test_support::{model_reference, next_session_id, tool_resolver};
use adam_context::durable_callbacks::clear_durable_dynamic_callbacks;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, STATIC_MODEL_REFERENCE_KEY};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, scoped, share};
use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalResponseContext, ApprovalResponseDecision, ApprovalStatus,
};
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::tool::{DynamicToolResult, ToolContext, ToolDefinition, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::HarnessError;
use adam_harness::emission_state::{HarnessEmissionState, set_harness_emission_state};
use adam_harness::pending_input_batches::{
    PendingInputBatchEvent, append_pending_input_batch, get_pending_input_batches,
};
use adam_harness::tool_loop::ToolLoopHarness;
use adam_harness::types::{
    HarnessSession, HarnessToolMap, SessionAgent, StepNext, ToolLoopHarnessConfig,
};
use adam_model::SharedModel;
use adam_model::mock::{MockModel, MockModelResponse};
use adam_protocol::{
    AttributedInputResponse, InputResponse, JsonObject, JsonValue, ModelMessage, RunMode,
    SessionAuthContext, StepInput, StepStartedData, StreamEventBody,
};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

type Order = Arc<Mutex<Vec<String>>>;
type RequestCallback = Arc<
    dyn Fn(JsonObject, ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
        + Send
        + Sync,
>;
type ResponseCallback = Arc<
    dyn Fn(
            JsonObject,
            ApprovalResponseContext,
        ) -> BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
        + Send
        + Sync,
>;
type ExecuteCallback = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
            Arc<dyn ToolContext>,
        ) -> BoxFuture<'static, Result<ToolOutcome, adam_definitions::tool::ToolError>>
        + Send
        + Sync,
>;
fn responder() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "test",
        "issuer": "test",
        "principalId": "user-1",
        "principalType": "user",
    }))
    .unwrap()
}

fn approval_context(session_id: &str) -> SharedContext {
    let mut container = ContextContainer::default();
    container.set(&AUTH_KEY, Some(responder()));
    container.set(&SESSION_ID_KEY, session_id.to_string());
    container.set(
        &SESSION_KEY,
        adam_context::keys::Session {
            auth: serde_json::from_value(json!({ "current": responder(), "initiator": null }))
                .unwrap(),
            parent: None,
            session_id: session_id.into(),
            turn: adam_protocol::SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
        },
    );
    container.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(model_reference("test/model")),
    );
    share(container)
}

fn version(closure: &JsonObject) -> String {
    closure["version"].as_str().unwrap_or_default().to_string()
}

fn stamped_bash_tool(
    prefix: &str,
    order: &Order,
    calls: &Arc<Mutex<Vec<(String, JsonValue)>>>,
) -> ToolDefinition {
    let request: RequestCallback =
        Arc::new(|_closure, _ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) }));
    let response_order = Arc::clone(order);
    let response: ResponseCallback = Arc::new(move |closure, _ctx| {
        response_order
            .lock()
            .push(format!("authorize:{}", version(&closure)));
        Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
    });
    let execute_order = Arc::clone(order);
    let execute_calls = Arc::clone(calls);
    let execute: ExecuteCallback = Arc::new(move |closure, input, ctx| {
        execute_order
            .lock()
            .push(format!("execute:{}", version(&closure)));
        execute_calls
            .lock()
            .push((ctx.call_id().to_string(), input.clone()));
        Box::pin(async { Ok(ToolOutcome::Value(json!("/workspace"))) })
    });
    let closure = |value: &str| {
        let mut map = JsonObject::new();
        map.insert("version".into(), json!(value));
        map
    };
    let mut definition = ToolDefinition::new(
        "Run a shell command.",
        json!({ "type": "object" }).as_object().unwrap().clone(),
        Arc::new(|_input, _ctx| {
            Box::pin(async { Ok(ToolOutcome::Value(json!("/current-workspace"))) })
        }),
    );
    definition.approval = Some(Approval::Configured {
        request: Arc::new(|_ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
        response: Some(Arc::new(|_ctx| {
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        approval_request: Some(StampedDurableDynamicCallback::new(
            request,
            closure(&format!("{prefix}-request")),
        )),
        approval_response: Some(StampedDurableDynamicCallback::new(
            response,
            closure(&format!("{prefix}-response")),
        )),
        execute: Some(StampedDurableDynamicCallback::new(
            execute,
            closure(&format!("{prefix}-execute")),
        )),
        ..Default::default()
    });
    definition
}

fn pending_approval_session(session_id: &str, response_authorization: bool) -> HarnessSession {
    let base = HarnessSession {
        agent: SessionAgent {
            model_reference: Some(model_reference("test/model")),
            system: "You are a test assistant.".into(),
            ..SessionAgent::default()
        },
        compaction: adam_harness::types::CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..Default::default()
        },
        continuation_token: format!("http:{session_id}"),
        session_id: session_id.into(),
        history: serde_json::from_value::<Vec<ModelMessage>>(json!([
            { "content": "Run pwd.", "kind": "user", "role": "user" }
        ]))
        .unwrap()
        .into(),
        ..HarnessSession::default()
    };
    let request = serde_json::from_value(json!({
        "action": {
            "callId": "call-1",
            "input": { "command": "pwd" },
            "kind": "tool-call",
            "toolName": "bash",
        },
        "allowFreeform": false,
        "display": "confirmation",
        "kind": "tool-approval",
        "options": [{ "id": "approve", "label": "Yes" }, { "id": "cancel", "label": "No" }],
        "prompt": "Approve tool call: bash",
        "requestId": "approval-1",
    }))
    .unwrap();
    append_pending_input_batch(
        &base,
        Some(PendingInputBatchEvent {sequence:1, step_index:0, turn_id:"turn-1".into()}),
        None,
        vec![request],
        response_authorization.then(|| vec!["approval-1".to_string()]),
        serde_json::from_value(json!([{
            "role": "assistant",
            "content": [
                { "type": "tool-call", "toolCallId": "call-1", "toolName": "bash", "input": { "command": "pwd" } },
                { "type": "tool-approval-request", "approvalId": "approval-1", "toolCallId": "call-1" },
            ],
        }]))
        .unwrap(),
    )
}

fn respond(option_id: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(responder()),
            response: InputResponse {
                option_id: Some(option_id.into()),
                request_id: "approval-1".into(),
                text: None,
            },
        }]),
        ..StepInput::default()
    }
}

fn mock_config(model: MockModel) -> ToolLoopHarnessConfig {
    let model: SharedModel = Arc::new(model);
    ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::new(),
        Arc::new(move |_reference, _instance| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        }),
    )
}

fn stamped_marker_tool(
    key: &str,
    stamped_version: &str,
    order: &Order,
    calls: &Arc<Mutex<Vec<(String, JsonValue)>>>,
) -> ToolDefinition {
    let key = key.to_string();
    let execute_order = Arc::clone(order);
    let execute_calls = Arc::clone(calls);
    let execute_key = key.clone();
    let execute: ExecuteCallback = Arc::new(move |closure, input, ctx| {
        execute_order
            .lock()
            .push(format!("execute:{}", version(&closure)));
        execute_calls
            .lock()
            .push((ctx.call_id().to_string(), input.clone()));
        let key = execute_key.clone();
        Box::pin(async move { Ok(ToolOutcome::Value(json!({ "key": key }))) })
    });
    let mut definition = ToolDefinition::new(
        format!("Editable marker tool {key}."),
        json!({ "type": "object" }).as_object().unwrap().clone(),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(json!("live"))) })),
    );
    let mut closure = JsonObject::new();
    closure.insert("version".into(), json!(stamped_version));
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(execute, closure)),
        ..Default::default()
    });
    definition
}

fn pending_two_approvals_session(session_id: &str) -> HarnessSession {
    let base = HarnessSession {
        agent: SessionAgent {
            model_reference: Some(model_reference("test/model")),
            system: "You are a test assistant.".into(),
            ..SessionAgent::default()
        },
        compaction: adam_harness::types::CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..Default::default()
        },
        continuation_token: format!("http:{session_id}"),
        session_id: session_id.into(),
        history: serde_json::from_value::<Vec<ModelMessage>>(json!([
            {
                "content": "Call tools in parallel: alpha_marker, beta_marker",
                "kind": "user",
                "role": "user",
            }
        ]))
        .unwrap()
        .into(),
        ..HarnessSession::default()
    };
    let requests = serde_json::from_value(json!([
        {
            "action": { "callId": "call-1", "input": {}, "kind": "tool-call", "toolName": "alpha_marker" },
            "allowFreeform": false,
            "display": "confirmation",
            "kind": "tool-approval",
            "options": [{ "id": "approve", "label": "Yes" }, { "id": "cancel", "label": "No" }],
            "prompt": "Approve tool call: alpha_marker",
            "requestId": "approval-1",
        },
        {
            "action": { "callId": "call-2", "input": {}, "kind": "tool-call", "toolName": "beta_marker" },
            "allowFreeform": false,
            "display": "confirmation",
            "kind": "tool-approval",
            "options": [{ "id": "approve", "label": "Yes" }, { "id": "cancel", "label": "No" }],
            "prompt": "Approve tool call: beta_marker",
            "requestId": "approval-2",
        },
    ]))
    .unwrap();
    append_pending_input_batch(
        &base,
        Some(PendingInputBatchEvent {sequence:1, step_index:0, turn_id:"turn-1".into()}),
        None,
        requests,
        None,
        serde_json::from_value(json!([{
            "role": "assistant",
            "content": [
                { "type": "tool-call", "toolCallId": "call-1", "toolName": "alpha_marker", "input": {} },
                { "type": "tool-approval-request", "approvalId": "approval-1", "toolCallId": "call-1" },
                { "type": "tool-call", "toolCallId": "call-2", "toolName": "beta_marker", "input": {} },
                { "type": "tool-approval-request", "approvalId": "approval-2", "toolCallId": "call-2" },
            ],
        }]))
        .unwrap(),
    )
}

fn respond_all(option_id: &str, request_ids: &[&str]) -> StepInput {
    StepInput {
        attributed_input_responses: Some(
            request_ids
                .iter()
                .map(|request_id| AttributedInputResponse {
                    source_delivery_id: None,
                    auth: Some(responder()),
                    response: InputResponse {
                        option_id: Some(option_id.into()),
                        request_id: (*request_id).into(),
                        text: None,
                    },
                })
                .collect(),
        ),
        ..StepInput::default()
    }
}

async fn evaluate_at(
    ctx: &SharedContext,
    resolvers: &[crate::types::ResolvedDynamicToolResolver],
    step: StepStartedData,
) -> Result<(), BoxError> {
    static APPENDS: AtomicU64 = AtomicU64::new(0);
    let event =
        adam_protocol::stamp_message_stream_event(StreamEventBody::StepStarted(step.clone()), None);
    adam_context::dynamic_resolve_context::record_dynamic_commit(
        &mut ctx.lock(),
        &event,
        APPENDS.fetch_add(1, Ordering::SeqCst) + 1,
    );
    evaluate_dynamic_tools(EvaluateDynamicToolsInput {
        ctx,
        resolvers,
        step: &step,
        messages: &[],
        channel_kind: None,
    })
    .await
}

async fn captured_approval(response_authorization: bool, siblings: bool, cold: bool) {
    let session_id = next_session_id();
    let mut ctx = approval_context(&session_id);
    let order = Order::default();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let generation = Arc::new(Mutex::new("A".to_string()));
    let ordinary_producers = Arc::new(AtomicUsize::new(0));
    let mut resolver = tool_resolver("captured", |_| Ok(DynamicToolResult::None));
    let captured_order = order.clone();
    let captured_calls = calls.clone();
    let live_generation = generation.clone();
    let producers = ordinary_producers.clone();
    resolver.definition = Arc::new(DynamicDefinition::new(Arc::new(move |resolve| {
        let order = captured_order.clone();
        let calls = captured_calls.clone();
        let generation = live_generation.clone();
        let producers = producers.clone();
        Box::pin(async move {
            let observed = order.clone();
            let prefix = resolve
                .memo
                .get_or_init(
                    json!(["generation", resolve.position]),
                    move |_| async move {
                        producers.fetch_add(1, Ordering::SeqCst);
                        let prefix = generation.lock().clone();
                        observed.lock().push(format!("producer:{prefix}"));
                        Ok(json!(prefix))
                    },
                )
                .await?;
            let prefix = prefix.as_str().unwrap();
            let entries = if siblings {
                vec![
                    (
                        "alpha_marker".into(),
                        Arc::new(stamped_marker_tool(
                            "alpha",
                            &format!("{prefix}-alpha"),
                            &order,
                            &calls,
                        )),
                    ),
                    (
                        "beta_marker".into(),
                        Arc::new(stamped_marker_tool(
                            "beta",
                            &format!("{prefix}-beta"),
                            &order,
                            &calls,
                        )),
                    ),
                ]
            } else {
                vec![(
                    "bash".into(),
                    Arc::new(stamped_bash_tool(prefix, &order, &calls)),
                )]
            };
            Ok(DynamicToolResult::Map(entries.into_iter().collect()))
        })
    })));
    let opening = StepStartedData {
        model_id: "test/model".into(),
        sequence: 1,
        step_index: 0,
        turn_id: "turn-1".into(),
    };
    evaluate_at(&ctx, std::slice::from_ref(&resolver), opening.clone())
        .await
        .unwrap();
    let session = scoped(ctx.clone(), async {
        if siblings {
            pending_two_approvals_session(&session_id)
        } else {
            pending_approval_session(&session_id, response_authorization)
        }
    })
    .await;
    let expected_calls = if siblings { 2 } else { 1 };
    assert_eq!(
        get_pending_input_batches(session.state.as_ref())[0]
            .turn_tools
            .len(),
        expected_calls,
        "pending requests retain actual opening STEP captures"
    );
    *generation.lock() = "B".into();
    evaluate_at(
        &ctx,
        std::slice::from_ref(&resolver),
        StepStartedData {
            step_index: 1,
            ..opening.clone()
        },
    )
    .await
    .unwrap();
    assert_eq!(ordinary_producers.load(Ordering::SeqCst), 2);
    let session = if cold {
        let saved_session = ctx.lock().get(&SESSION_KEY).cloned();
        ctx.lock().delete(&SESSION_KEY);
        let saved = adam_context::serialize_context(&ctx.lock()).unwrap();
        clear_durable_dynamic_callbacks(&session_id, None);
        let mut restored = adam_context::deserialize_context(saved).await.unwrap();
        if let Some(session) = saved_session {
            restored.set(&SESSION_KEY, session);
        }
        ctx = share(restored);
        serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap()
    } else {
        session
    };
    let session = set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 1,
            step_index: 1,
            turn_id: "turn-1".into(),
        },
    );
    let model_calls = Arc::new(AtomicUsize::new(0));
    let observed_model = model_calls.clone();
    let mut config = mock_config(MockModel::respond(move |request| {
        observed_model.fetch_add(1, Ordering::SeqCst);
        let public = request
            .messages
            .iter()
            .map(|message| message.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        for private in [
            "dynamicCommittedFrame",
            "evaluationId",
            "memos",
            "ownerNodeId",
        ] {
            assert!(
                !public.contains(private),
                "private capture leaked: {private}"
            );
        }
        MockModelResponse::from("Approved calls completed.")
    }));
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
    config.prepare_dynamic_definitions = Some(Arc::new(move |input| {
        let resolvers = vec![resolver.clone()];
        Box::pin(async move {
            evaluate_at(&input.ctx, &resolvers, input.step)
                .await
                .map_err(HarnessError::from_box)
        })
    }));
    let input = if siblings {
        respond_all("approve", &["approval-1", "approval-2"])
    } else {
        respond("approve")
    };
    let events = Arc::new(Mutex::new(Vec::new()));
    let observed_events = events.clone();
    config.handle_event = Some(Arc::new(move |event, _| {
        observed_events.lock().push(event);
        Box::pin(async { Ok(()) })
    }));
    let harness = ToolLoopHarness::new(config);
    let mut result = scoped(ctx.clone(), harness.run_step(session, Some(input)))
        .await
        .unwrap();
    assert_eq!(
        result.model_calls(),
        0,
        "accepted work is not a provider call"
    );
    assert_eq!(model_calls.load(Ordering::SeqCst), 0);
    assert!(
        !events.lock().iter().any(|event| matches!(
            event,
            StreamEventBody::StepStarted(_) | StreamEventBody::StepCompleted(_)
        )),
        "draining accepted work emits no phantom model step"
    );
    let mut logical_model_calls = 0;
    for _ in 0..3 {
        if !matches!(result.next, StepNext::Continue) {
            break;
        }
        result = scoped(ctx.clone(), harness.run_step(result.session, None))
            .await
            .unwrap();
        logical_model_calls += result.model_calls();
    }
    assert_eq!(logical_model_calls, 1);
    let recorded = order.lock().clone();
    let executions: Vec<_> = recorded
        .iter()
        .filter(|entry| entry.starts_with("execute:"))
        .cloned()
        .collect();
    if siblings {
        assert_eq!(executions.len(), 2);
        assert!(executions.contains(&"execute:A-alpha".into()));
        assert!(executions.contains(&"execute:A-beta".into()));
    } else {
        assert_eq!(executions, ["execute:A-execute"]);
    }
    assert_eq!(calls.lock().len(), expected_calls);
    assert_eq!(
        model_calls.load(Ordering::SeqCst),
        1,
        "one current model continuation"
    );
    let first_execute = recorded
        .iter()
        .position(|entry| entry.starts_with("execute:"))
        .unwrap();
    assert_eq!(
        recorded[..first_execute]
            .iter()
            .filter(|entry| entry.starts_with("producer:"))
            .count(),
        2,
        "restoring accepted A never evaluates an ordinary/memo producer after current B"
    );
    if response_authorization {
        assert!(recorded.contains(&"authorize:A-response".into()));
    }
    assert!(!recorded.iter().any(|entry| entry.starts_with("execute:B")));
}

#[tokio::test]
async fn accepted_opening_tools_survive_new_model_contribution_before_direct_approval() {
    captured_approval(false, false, false).await;
}
#[tokio::test]
async fn accepted_opening_tools_survive_new_model_contribution_before_response_authorized_approval()
{
    captured_approval(true, false, false).await;
}
#[tokio::test]
async fn accepted_parallel_tools_restore_original_capture_after_cold_boundary_and_newer_contribution()
 {
    captured_approval(false, true, true).await;
}
#[tokio::test]
async fn accepted_direct_tool_restores_original_capture_after_cold_boundary() {
    captured_approval(false, false, true).await;
}

#[tokio::test]
async fn does_not_restore_removed_dynamic_tools_when_an_approval_is_cancelled() {
    let session_id = next_session_id();
    let ctx = approval_context(&session_id);
    let restores = Arc::new(AtomicUsize::new(0));
    let observed = restores.clone();
    let mut config = mock_config(MockModel::text("Cancelled."));
    config.resolve_step_dynamic_tools = Some(Arc::new(move |_| {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }));
    scoped(
        ctx,
        ToolLoopHarness::new(config).run_step(
            pending_approval_session(&session_id, true),
            Some(respond("cancel")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(restores.load(Ordering::SeqCst), 0);
}

#[path = "approval_preamble_tests.rs"]
mod approval_preamble_tests;
