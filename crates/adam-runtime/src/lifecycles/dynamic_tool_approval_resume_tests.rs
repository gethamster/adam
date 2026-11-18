//! The dynamic-tool blocks of `harness/tool-loop-generate-approval-resume.integration.test.ts`
//! that drive the real runtime lifecycle (`dispatchDynamicToolEvent` and
//! `preparePersistedStepDynamicToolMetadata`) through the tool-loop harness. The harness-only
//! blocks live in `adam-harness/src/tool_loop/tests/ported/approval_resume.rs`.

use std::sync::Arc;

use adam_context::dynamic_tool_metadata::PersistedDynamicToolMetadata;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, scoped, share};
use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalResponseContext, ApprovalResponseDecision, ApprovalStatus,
};
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::DynamicEvent;
use adam_definitions::tool::{DynamicToolResult, ToolContext, ToolDefinition, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::HarnessError;
use adam_harness::emission_state::{HarnessEmissionState, set_harness_emission_state};
use adam_harness::pending_input_batches::append_pending_input_batch;
use adam_harness::tool_loop::ToolLoopHarness;
use adam_harness::types::{
    HarnessSession, HarnessToolMap, ResolveStepDynamicToolsInput, SessionAgent, StepNext,
    ToolLoopHarnessConfig,
};
use adam_model::SharedModel;
use adam_model::mock::MockModel;
use adam_protocol::{
    AttributedInputResponse, InputResponse, JsonObject, JsonValue, ModelMessage, RunMode,
    SessionAuthContext, StepInput, StreamEventBody,
};
use parking_lot::Mutex;
use serde_json::json;

use super::{
    DispatchDynamicToolEventInput, StepDynamicToolsInput, dispatch_dynamic_tool_event,
    prepare_persisted_step_dynamic_tool_metadata,
};
use crate::lifecycles::test_support::{model_reference, next_session_id, tool_resolver};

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
    share(container)
}

fn version(closure: &JsonObject) -> String {
    closure["version"].as_str().unwrap_or_default().to_string()
}

/// A `bash` tool whose three durable callbacks record `execute:`/`authorize:` with the closure
/// version they were handed; the live closures carry `current-*` versions.
fn stamped_bash_tool(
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
            closure("current-request"),
        )),
        approval_response: Some(StampedDurableDynamicCallback::new(
            response,
            closure("current-response"),
        )),
        execute: Some(StampedDurableDynamicCallback::new(
            execute,
            closure("current-execute"),
        )),
        ..Default::default()
    });
    definition
}

/// eve's `OldSourceOffsetDynamicToolMetadata`: every callback still carries its `stepId`.
fn old_source_offset_metadata(
    callbacks: JsonValue,
    description: &str,
    resolver_slug: &str,
) -> Vec<PersistedDynamicToolMetadata> {
    serde_json::from_value(json!([{
        "callbacks": callbacks,
        "description": description,
        "entryKey": "bash",
        "inputSchema": { "type": "object" },
        "name": "bash",
        "resolverSlug": resolver_slug,
    }]))
    .unwrap()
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
        .unwrap(),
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
        None,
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

async fn keeps_a_migrated_step_callback_binding_through_approval(response_authorization: bool) {
    let session_id = next_session_id();
    let ctx = approval_context(&session_id);
    let order: Order = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let resolved = Arc::new(Mutex::new(0usize));
    let handler_order = Arc::clone(&order);
    let handler_calls = Arc::clone(&calls);
    let handler_resolved = Arc::clone(&resolved);
    let resolver = tool_resolver(
        "legacy",
        &[DynamicEvent::StepStarted],
        move |event: JsonValue, _ctx| {
            *handler_resolved.lock() += 1;
            handler_order.lock().push(format!(
                "resolve:{}:{}",
                event["data"]["turnId"].as_str().unwrap_or("undefined"),
                event["data"]["stepIndex"]
            ));
            let mut tools = std::collections::BTreeMap::new();
            tools.insert(
                "bash".to_string(),
                Arc::new(stamped_bash_tool(&handler_order, &handler_calls)),
            );
            Ok(DynamicToolResult::Map(tools))
        },
    );
    ctx.lock().set(
        &STEP_DYNAMIC_TOOL_METADATA_KEY,
        old_source_offset_metadata(
            json!({
                "approvalRequest": {
                    "closure": { "version": "persisted-request" },
                    "stepId": "eve:dynamic-tool//old/approval-request/0-100",
                },
                "approvalResponse": {
                    "closure": { "version": "persisted-response" },
                    "stepId": "eve:dynamic-tool//old/approval-response/0-100",
                },
                "execute": {
                    "closure": { "version": "persisted-execute" },
                    "stepId": "eve:dynamic-tool//old/execute/0-100",
                },
            }),
            "Old shell tool.",
            "legacy",
        ),
    );

    let mut config = mock_config(
        MockModel::text("The command completed.").with_model_id("generate-approval-resume-model"),
    );
    let event_ctx = ctx.clone();
    let event_resolvers = vec![resolver.clone()];
    let event_order = Arc::clone(&order);
    config.handle_event = Some(Arc::new(
        move |event: StreamEventBody, messages: Option<Vec<ModelMessage>>| {
            let ctx = event_ctx.clone();
            let resolvers = event_resolvers.clone();
            let order = Arc::clone(&event_order);
            Box::pin(async move {
                dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
                    ctx: &ctx,
                    resolvers: &resolvers,
                    event: &event,
                    messages: messages.as_deref().unwrap_or_default(),
                    channel_kind: None,
                })
                .await
                .map_err(HarnessError::from_box)?;
                if matches!(event, StreamEventBody::StepStarted(_)) {
                    let metadata = ctx
                        .lock()
                        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
                        .cloned()
                        .unwrap_or_default();
                    let value = serde_json::to_value(&metadata).unwrap();
                    order.lock().push(format!(
                        "step.started:{}",
                        value[0]["callbacks"]["execute"]["closure"]["version"]
                            .as_str()
                            .unwrap_or("undefined")
                    ));
                }
                Ok(())
            })
        },
    ));
    let step_resolvers = vec![resolver];
    config.resolve_step_dynamic_tools =
        Some(Arc::new(move |input: ResolveStepDynamicToolsInput| {
            let resolvers = step_resolvers.clone();
            Box::pin(async move {
                prepare_persisted_step_dynamic_tool_metadata(StepDynamicToolsInput {
                    ctx: &input.ctx,
                    resolvers: &resolvers,
                    event: &input.event,
                    messages: &input.messages,
                    channel_kind: None,
                })
                .await
                .map_err(HarnessError::from_box)
            })
        }));
    let session = set_harness_emission_state(
        &pending_approval_session(&session_id, response_authorization),
        &HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 1,
            step_index: 1,
            turn_id: "turn-1".into(),
        },
    );
    let harness = ToolLoopHarness::new(config);

    let first = scoped(
        ctx.clone(),
        harness.run_step(session, Some(respond("approve"))),
    )
    .await
    .unwrap();
    if response_authorization {
        assert!(
            matches!(first.next, StepNext::Continue),
            "response authorization schedules a continuation: {:?}",
            first.next
        );
        scoped(ctx.clone(), harness.run_step(first.session, None))
            .await
            .unwrap();
    } else {
        assert!(
            !matches!(first.next, StepNext::Continue),
            "{:?}",
            first.next
        );
    }

    let expected: Vec<&str> = if response_authorization {
        vec![
            "resolve:turn-1:1",
            "authorize:persisted-response",
            "step.started:persisted-execute",
            "execute:persisted-execute",
        ]
    } else {
        vec![
            "resolve:turn-1:1",
            "step.started:persisted-execute",
            "execute:persisted-execute",
        ]
    };
    assert_eq!(*order.lock(), expected);
    assert_eq!(*resolved.lock(), 1);
    assert_eq!(
        *calls.lock(),
        vec![("call-1".to_string(), json!({ "command": "pwd" }))]
    );
    let metadata = ctx
        .lock()
        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        serde_json::to_value(&metadata).unwrap()[0]["callbacks"]["execute"],
        json!({ "closure": { "version": "persisted-execute" } })
    );
}

#[tokio::test]
async fn keeps_a_migrated_step_callback_binding_through_direct_approval() {
    keeps_a_migrated_step_callback_binding_through_approval(false).await;
}

#[tokio::test]
async fn keeps_a_migrated_step_callback_binding_through_response_authorized_approval() {
    keeps_a_migrated_step_callback_binding_through_approval(true).await;
}

/// One of `dynamic-tool-source-edit.scenario.test.ts`'s two marker tools: its stamped execute
/// closure records its own key and generation tag, so running the wrong tool's closure or the
/// rebuilt-after-restart resolver's live closure (instead of the persisted one) is directly
/// observable in `order`.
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

/// eve's `OldSourceOffsetDynamicToolMetadata` for one of the two marker tools, keyed by `name` and
/// `resolverSlug` so it only ever converts against that same tool's live entry
/// (`to_current_dynamic_tool_metadata_list` matches on both).
fn old_source_offset_marker_metadata(
    name: &str,
    persisted_version: &str,
) -> PersistedDynamicToolMetadata {
    serde_json::from_value(json!({
        "callbacks": {
            "execute": {
                "closure": { "version": persisted_version },
                "stepId": format!("eve:dynamic-tool//old/execute/{name}"),
            },
        },
        "description": format!("Editable marker tool {name}."),
        "entryKey": name,
        "inputSchema": { "type": "object" },
        "name": name,
        "resolverSlug": "editable",
    }))
    .unwrap()
}

/// Two approvals parked in one batch, mirroring the eve scenario's "Call tools in parallel:
/// alpha_marker, beta_marker".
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
        .unwrap(),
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
        None,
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

/// Ports `eve/test/scenarios/dynamic-tool-source-edit.scenario.test.ts`'s "keeps parked approvals
/// on their owning generation under the same tool identity": two dynamic tools built from a
/// shared factory are called in parallel and park awaiting approval; the factory is then edited
/// (a rebuild that would stamp new, "current-execute" closures) before both approvals are
/// resolved. eve asserts both executions still ran the pre-edit code and shared one OS process;
/// adam is single-process, so the translated invariant is that resuming never re-invokes the
/// live/rebuilt resolver's closures and each parked call runs only its own tool's persisted
/// closure — never the other tool's, and never the live one.
#[tokio::test]
async fn keeps_parked_approvals_on_their_owning_generation_under_the_same_tool_identity() {
    let session_id = next_session_id();
    let ctx = approval_context(&session_id);
    let order: Order = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let resolved = Arc::new(Mutex::new(0usize));

    let handler_order = Arc::clone(&order);
    let handler_calls = Arc::clone(&calls);
    let handler_resolved = Arc::clone(&resolved);
    let resolver = tool_resolver(
        "editable",
        &[DynamicEvent::StepStarted],
        move |_event: JsonValue, _ctx| {
            *handler_resolved.lock() += 1;
            let mut tools = std::collections::BTreeMap::new();
            tools.insert(
                "alpha_marker".to_string(),
                Arc::new(stamped_marker_tool(
                    "alpha",
                    "current-execute-alpha",
                    &handler_order,
                    &handler_calls,
                )),
            );
            tools.insert(
                "beta_marker".to_string(),
                Arc::new(stamped_marker_tool(
                    "beta",
                    "current-execute-beta",
                    &handler_order,
                    &handler_calls,
                )),
            );
            Ok(DynamicToolResult::Map(tools))
        },
    );

    ctx.lock().set(
        &STEP_DYNAMIC_TOOL_METADATA_KEY,
        vec![
            old_source_offset_marker_metadata("alpha_marker", "persisted-execute-alpha"),
            old_source_offset_marker_metadata("beta_marker", "persisted-execute-beta"),
        ],
    );

    let mut config = mock_config(
        MockModel::text("Both tools ran.").with_model_id("dynamic-tool-source-edit-model"),
    );
    let event_ctx = ctx.clone();
    let event_resolvers = vec![resolver.clone()];
    config.handle_event = Some(Arc::new(
        move |event: StreamEventBody, messages: Option<Vec<ModelMessage>>| {
            let ctx = event_ctx.clone();
            let resolvers = event_resolvers.clone();
            Box::pin(async move {
                dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
                    ctx: &ctx,
                    resolvers: &resolvers,
                    event: &event,
                    messages: messages.as_deref().unwrap_or_default(),
                    channel_kind: None,
                })
                .await
                .map_err(HarnessError::from_box)
            })
        },
    ));
    let step_resolvers = vec![resolver];
    config.resolve_step_dynamic_tools =
        Some(Arc::new(move |input: ResolveStepDynamicToolsInput| {
            let resolvers = step_resolvers.clone();
            Box::pin(async move {
                prepare_persisted_step_dynamic_tool_metadata(StepDynamicToolsInput {
                    ctx: &input.ctx,
                    resolvers: &resolvers,
                    event: &input.event,
                    messages: &input.messages,
                    channel_kind: None,
                })
                .await
                .map_err(HarnessError::from_box)
            })
        }));

    let session = set_harness_emission_state(
        &pending_two_approvals_session(&session_id),
        &HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 1,
            step_index: 1,
            turn_id: "turn-1".into(),
        },
    );
    let harness = ToolLoopHarness::new(config);

    scoped(
        ctx,
        harness.run_step(
            session,
            Some(respond_all("approve", &["approval-1", "approval-2"])),
        ),
    )
    .await
    .unwrap();

    let executed = order.lock().clone();
    assert!(
        executed.contains(&"execute:persisted-execute-alpha".to_string()),
        "alpha_marker did not run its own persisted closure: {executed:?}"
    );
    assert!(
        executed.contains(&"execute:persisted-execute-beta".to_string()),
        "beta_marker did not run its own persisted closure: {executed:?}"
    );
    assert!(
        !executed
            .iter()
            .any(|entry| entry.contains("current-execute")),
        "a parked call ran the rebuilt/live resolver's closure instead of its persisted one: {executed:?}"
    );
    assert_eq!(*resolved.lock(), 1);
    let mut recorded_calls: Vec<String> = calls
        .lock()
        .iter()
        .map(|(call_id, _)| call_id.clone())
        .collect();
    recorded_calls.sort();
    assert_eq!(
        recorded_calls,
        vec!["call-1".to_string(), "call-2".to_string()]
    );
}

#[tokio::test]
async fn does_not_resolve_removed_dynamic_tools_when_an_approval_is_cancelled() {
    let session_id = next_session_id();
    let ctx = approval_context(&session_id);
    ctx.lock().set(
        &STEP_DYNAMIC_TOOL_METADATA_KEY,
        old_source_offset_metadata(
            json!({
                "execute": {
                    "closure": { "version": "persisted-execute" },
                    "stepId": "eve:dynamic-tool//old/execute/0-100",
                },
            }),
            "Removed shell tool.",
            "removed",
        ),
    );
    let resolved = Arc::new(Mutex::new(0usize));
    let counter = Arc::clone(&resolved);
    let mut config = mock_config(MockModel::text("The command returned /workspace."));
    config.resolve_step_dynamic_tools =
        Some(Arc::new(move |input: ResolveStepDynamicToolsInput| {
            *counter.lock() += 1;
            Box::pin(async move {
                prepare_persisted_step_dynamic_tool_metadata(StepDynamicToolsInput {
                    ctx: &input.ctx,
                    resolvers: &[],
                    event: &input.event,
                    messages: &input.messages,
                    channel_kind: None,
                })
                .await
                .map_err(HarnessError::from_box)
            })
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

    assert_eq!(*resolved.lock(), 0);
}
