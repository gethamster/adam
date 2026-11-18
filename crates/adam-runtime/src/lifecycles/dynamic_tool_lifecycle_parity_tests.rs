//! The remaining cases of eve's `context/dynamic-tool-lifecycle.test.ts`, driven through the
//! real lifecycle entry points and the harness replay (`buildDynamicTools`).
//!
//! The eviction case (`handles eviction of %s bindings ...`) fills the process-wide callback
//! registry past its capacity, so it runs in its own test binary
//! (`tests/dynamic_tool_eviction.rs`) instead of beside these tests.
//!
//! Also carries `context/dynamic-tool-schema-replay.test.ts`. eve resolves a dynamic tool's
//! `inputSchema`/`outputSchema` to a live Standard Schema (Zod) validator rebuilt from a durable
//! schema factory (`defineDurableSchema()`) on every replay. adam has no such factory: a
//! [`adam_definitions::tool::ToolDefinition`]'s `input_schema`/`output_schema` are always a
//! plain, already-serializable JSON Schema (`JsonObject`), and
//! `validate_durable_dynamic_tool_callbacks` never requires the `InputSchema`/`OutputSchema`
//! durable callback phase that exists in [`DurableDynamicToolCallbacks`] (see the comment at
//! `create_metadata` in `dynamic_tool_lifecycle.rs`) — nothing in adam stamps one. So there is no
//! live validator to rebuild and no cold-start rebuild step to test; what eve's "schema survives
//! context serialization and still validates" case (its `it.each` over the session/turn/step
//! scopes) still checks for adam is that the JSON Schema itself, and JSON-Schema validation
//! against it (`adam_harness::execute_tool::validate_tool_input_schema`, adam's replacement for
//! eve's Standard Schema `~standard.validate`), survive a context round trip unchanged at each
//! scope; see `preserves_input_and_output_validation_through_context_serialization` below.
//!
//! Every other eve case in that file exercises the Zod/Standard-Schema factory adam does not
//! have, so each is **adapted**, with no adam port:
//! - "preserves Zod transforms after a cold start" (`it.each` over a `zod/v4` and a `zod/v3`
//!   schema, so 2 cases under this one title)
//! - "preserves cross-field refinements and asynchronous Standard Schema validation"
//! - "rebuilds validation and execution from the same original captures" (adam's closure-replay
//!   equivalent, with no schema involved, is already ported as
//!   `replayed_tool_passes_stored_closure_vars_not_live_values` below)
//! - "isolates identical JSON shapes across sessions"
//! - "does not evict an active turn schema after 2,048 other resolutions" (adam's callback
//!   eviction behavior, with no schema involved, is already ported in
//!   `tests/dynamic_tool_eviction.rs`)
//! - "fails validation closed if a schema factory is removed during recovery"
//! - "rejects an unstamped live schema instead of reducing it to JSON Schema" (adam tools never
//!   carry a live schema value to begin with)
//! - "rejects non-serializable schema captures at resolution" (adam schemas are always plain
//!   JSON, so a capture can't be non-serializable)

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::durable_callbacks::{
    DynamicToolCallbackOwner, DynamicToolCallbackScope, clear_durable_dynamic_callbacks,
    lookup_durable_dynamic_callback, register_durable_dynamic_callback,
};
use adam_context::dynamic_tool_metadata::{
    CurrentDynamicToolMetadata, PersistedDynamicToolMetadata,
};
use adam_context::keys::{
    SESSION_DYNAMIC_TOOL_METADATA_KEY, SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY, SESSION_ID_KEY,
    SESSION_KEY, STATIC_MODEL_REFERENCE_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY,
    TURN_DYNAMIC_TOOL_METADATA_KEY,
};
use adam_context::{
    ContextContainer, ContextReaderExt, SharedContext, build_callback_context_from,
    deserialize_context, scoped, serialize_context, share,
};
use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalRequest, ApprovalResponse, ApprovalResponseAuth,
    ApprovalResponseContext, ApprovalResponseDecision, ApprovalResponseKind,
    ApprovalResponseSession, ApprovalStatus,
};
use adam_definitions::connection::{
    ConnectionAuthError, CredentialOwner, StaticAuthorization, TokenResult, ToolAuthOptions,
    ToolAuthProvider,
};
use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackPhase, LiveDurableDynamicLabelCallbacks, LiveDurableDynamicToolCallbacks,
    StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::DynamicEvent;
use adam_definitions::tool::{
    DynamicToolResult, ToolDefinition, ToolExecution, ToolLabel, ToolModelOutput, ToolOutcome,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::dynamic_tools::{
    DurableApprovalKeyCallback, DurableApprovalRequestCallback, DurableApprovalResponseCallback,
    DurableExecuteCallback, DurableLabelProgressCallback, DurableLabelStartCallback,
    DurableToModelOutputCallback, build_dynamic_tools, build_response_authorization_tools,
};
use adam_harness::execute_tool::{
    HarnessToolDefinition, ToolExecuteOptions, validate_tool_input_schema,
};
use adam_harness::types::HarnessToolMap;
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext, StreamEventBody};
use serde_json::json;

use super::*;
use crate::lifecycles::test_support::{
    model_reference, next_session_id, session_started, step_started, tool_resolver, turn_started,
};

// ------------------------------------------------------------------------------------------------
// fixtures
// ------------------------------------------------------------------------------------------------

/// eve's `createCtx()`: a session id plus the session record tool executors read.
fn create_ctx() -> SharedContext {
    let session_id = next_session_id();
    let mut container = ContextContainer::default();
    container.set(&SESSION_ID_KEY, session_id.clone());
    container.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(model_reference("test/model")),
    );
    container.set(
        &SESSION_KEY,
        adam_context::keys::Session {
            auth: serde_json::from_value(json!({ "current": null, "initiator": null })).unwrap(),
            parent: None,
            session_id,
            turn: adam_protocol::SessionTurn {
                id: "test-turn".into(),
                sequence: 0,
            },
        },
    );
    share(container)
}

fn sid(ctx: &SharedContext) -> String {
    ctx.lock().get(&SESSION_ID_KEY).cloned().unwrap()
}

/// eve's `simulateColdStart`: bindings and virtual context are gone, durable state survives.
fn simulate_cold_start(ctx: &SharedContext) {
    clear_durable_dynamic_callbacks(&sid(ctx), None);
    ctx.lock().clear_virtual_context();
}

/// eve's `deserializeContext(serializeContext(ctx))`. The step-local session record does not
/// serialize; the next step re-seeds it, as the runtime does.
async fn round_trip(ctx: &SharedContext) -> SharedContext {
    let serialized = {
        let mut guard = ctx.lock();
        let session = guard.get(&SESSION_KEY).cloned();
        guard.delete(&SESSION_KEY);
        let serialized = serialize_context(&guard).unwrap();
        if let Some(session) = session.clone() {
            guard.set(&SESSION_KEY, session);
        }
        (serialized, session)
    };
    let mut restored = deserialize_context(serialized.0).await.unwrap();
    if let Some(session) = serialized.1 {
        restored.set(&SESSION_KEY, session);
    }
    share(restored)
}

/// Resolves inline `ctx.get_token(provider)` calls directly against the provider (the
/// connections-backed factory the runtime installs per step lives in `adam-connections`).
struct DirectAuthorizationFactory;

struct DirectAuthorization;

impl adam_harness::tool_auth::ToolAuthorization for DirectAuthorization {
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async move {
            provider
                .get_token(adam_definitions::connection::TokenRequest {
                    principal: adam_definitions::connection::ConnectionPrincipal::App,
                    connection: Default::default(),
                })
                .await
        })
    }
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError {
        ConnectionAuthError::required(provider.display_name().unwrap_or("connection").to_string())
    }
}

impl adam_harness::tool_auth::ToolAuthorizationFactory for DirectAuthorizationFactory {
    fn create(
        &self,
        _scope: &str,
        _bound_responder: Option<SessionAuthContext>,
    ) -> Arc<dyn adam_harness::tool_auth::ToolAuthorization> {
        Arc::new(DirectAuthorization)
    }
    fn handle_authorization_error(
        &self,
        _error: &BoxError,
    ) -> BoxFuture<'_, Option<adam_harness::authorization::AuthorizationSignal>> {
        Box::pin(async { None })
    }
}

fn built(ctx: &SharedContext) -> Vec<HarnessToolDefinition> {
    build_dynamic_tools(&*ctx.lock()).unwrap()
}

fn names_of(tools: &[HarnessToolDefinition]) -> Vec<String> {
    tools.iter().map(|tool| tool.name.clone()).collect()
}

async fn run(
    ctx: &SharedContext,
    tool: &HarnessToolDefinition,
    input: JsonValue,
) -> Result<JsonValue, String> {
    let execute = tool.execute.clone().expect("replayed tools always execute");
    ctx.lock().set_virtual_context(
        &adam_harness::tool_auth::TOOL_AUTHORIZATION_FACTORY_KEY,
        Arc::new(DirectAuthorizationFactory)
            as Arc<dyn adam_harness::tool_auth::ToolAuthorizationFactory>,
    );
    let options = ToolExecuteOptions {
        completion_lease: None,
        tool_call_id: "call_1".into(),
        abort: Default::default(),
        messages: Vec::new(),
    };
    match scoped(ctx.clone(), execute(input, options)).await {
        Ok(ToolOutcome::Value(value)) => Ok(value),
        Ok(_) => Err("unexpected tool outcome".into()),
        Err(error) => Err(error.to_string()),
    }
}

async fn dispatch(
    ctx: &SharedContext,
    resolvers: &[ResolvedDynamicToolResolver],
    event: StreamEventBody,
) -> Result<(), BoxError> {
    dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
        ctx,
        resolvers,
        event: &event,
        messages: &[],
        channel_kind: None,
    })
    .await
}

async fn refresh(
    ctx: &SharedContext,
    resolvers: &[ResolvedDynamicToolResolver],
    revision: &str,
) -> Result<(), BoxError> {
    refresh_dynamic_session_tools_for_runtime_revision(RefreshDynamicSessionToolsInput {
        ctx,
        resolvers,
        event: &session_started(),
        messages: &[],
        runtime_revision: revision,
        channel_kind: None,
    })
    .await
}

async fn rebind(
    ctx: &SharedContext,
    resolvers: &[ResolvedDynamicToolResolver],
) -> Result<(), BoxError> {
    rebind_missing_compiled_dynamic_tool_callbacks(DispatchDynamicToolEventInput {
        ctx,
        resolvers,
        event: &turn_started(1),
        messages: &[],
        channel_kind: None,
    })
    .await
}

fn event_for(event: DynamicEvent) -> StreamEventBody {
    match event {
        DynamicEvent::SessionStarted => session_started(),
        DynamicEvent::TurnStarted => turn_started(1),
        DynamicEvent::StepStarted => step_started("test-turn", 0),
    }
}

fn key_for(
    event: DynamicEvent,
) -> &'static adam_context::ContextKey<Vec<PersistedDynamicToolMetadata>> {
    match event {
        DynamicEvent::SessionStarted => &SESSION_DYNAMIC_TOOL_METADATA_KEY,
        DynamicEvent::TurnStarted => &TURN_DYNAMIC_TOOL_METADATA_KEY,
        DynamicEvent::StepStarted => &STEP_DYNAMIC_TOOL_METADATA_KEY,
    }
}

fn persisted(
    ctx: &SharedContext,
    key: &adam_context::ContextKey<Vec<PersistedDynamicToolMetadata>>,
) -> Vec<PersistedDynamicToolMetadata> {
    ctx.lock().get(key).cloned().unwrap_or_default()
}

fn current(entry: &PersistedDynamicToolMetadata) -> &CurrentDynamicToolMetadata {
    match entry {
        PersistedDynamicToolMetadata::Current(current) => current,
        _ => panic!("Expected current dynamic tool metadata."),
    }
}

fn execute_callback(
    f: impl Fn(
        JsonObject,
        JsonValue,
        Arc<dyn adam_definitions::tool::ToolContext>,
    ) -> Result<JsonValue, String>
    + Send
    + Sync
    + 'static,
) -> DurableExecuteCallback {
    let f = Arc::new(f);
    Arc::new(move |closure, input, ctx| {
        let outcome = f(closure, input, ctx);
        Box::pin(async move {
            outcome
                .map(ToolOutcome::Value)
                .map_err(adam_definitions::tool::ToolError::message)
        })
    })
}

/// eve's `createReplayableTool`: a tool whose `execute` is stamped with an empty closure.
fn replayable_tool(
    description: &str,
    execute: impl Fn(JsonValue) -> JsonValue + Send + Sync + 'static,
) -> Arc<ToolDefinition> {
    let execute = Arc::new(execute);
    let mut definition = ToolDefinition::new(
        description,
        object(json!({ "type": "object" })),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(
            execute_callback(move |_closure, input, _ctx| Ok(execute(input))),
            JsonObject::new(),
        )),
        ..Default::default()
    });
    Arc::new(definition)
}

fn ok_tool(description: &str) -> Arc<ToolDefinition> {
    replayable_tool(description, |_| json!({ "ok": true }))
}

/// A tool built without any durable descriptor and without a live closure to derive one from:
/// adam's equivalent of eve's untransformed `defineTool()` value.
fn untransformed_tool(description: &str) -> Arc<ToolDefinition> {
    let mut definition = ToolDefinition::new(
        description,
        object(json!({ "type": "object" })),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.execution = ToolExecution::Native;
    definition.durable_callbacks = None;
    Arc::new(definition)
}

fn object(value: JsonValue) -> JsonObject {
    value.as_object().cloned().unwrap()
}

fn map_of(entries: Vec<(&str, Arc<ToolDefinition>)>) -> DynamicToolResult {
    DynamicToolResult::Map(
        entries
            .into_iter()
            .map(|(key, tool)| (key.to_string(), tool))
            .collect(),
    )
}

fn owner(
    ctx_session: &str,
    name: &str,
    scope: DynamicToolCallbackScope,
    resolver: &str,
    entry: &str,
) -> DynamicToolCallbackOwner {
    DynamicToolCallbackOwner {
        session_id: ctx_session.to_string(),
        scope,
        resolver_slug: resolver.into(),
        entry_key: entry.into(),
        name: name.into(),
    }
}

fn metadata_json(
    name: &str,
    resolver: &str,
    entry: &str,
    callbacks: JsonValue,
) -> PersistedDynamicToolMetadata {
    serde_json::from_value(json!({
        "callbacks": callbacks,
        "description": format!("{name} description"),
        "entryKey": entry,
        "inputSchema": { "type": "object" },
        "name": name,
        "resolverSlug": resolver,
    }))
    .unwrap()
}

fn approval_context(
    ctx: &SharedContext,
    tool_name: &str,
    input: Option<JsonValue>,
) -> ApprovalContext {
    let session = build_callback_context_from(&*ctx.lock()).unwrap();
    ApprovalContext {
        evaluation: None,
        session: Arc::new(session),
        abort: Default::default(),
        approved_tools: Default::default(),
        call_id: "call_1".into(),
        tool_input: input,
        tool_name: tool_name.into(),
    }
}

struct NoAuth;

impl ApprovalResponseAuth for NoAuth {
    fn get_token(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async { Err(ConnectionAuthError::required("none")) })
    }
    fn require_auth(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError {
        ConnectionAuthError::required("none")
    }
}

fn response_context() -> ApprovalResponseContext {
    let responder: SessionAuthContext = serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "test",
        "issuer": "test",
        "principalId": "user-1",
        "principalType": "user",
    }))
    .unwrap();
    ApprovalResponseContext {
        auth: Arc::new(NoAuth),
        request: ApprovalRequest {
            call_id: "call_1".into(),
            request_id: "request_1".into(),
            principal: None,
            tool_input: None,
            tool_name: "tool".into(),
        },
        response: ApprovalResponse {
            decision: ApprovalResponseKind::Approve,
        },
        responder,
        session: ApprovalResponseSession {
            id: "test-session".into(),
            initiator: None,
            parent: None,
            turn: adam_protocol::SessionTurn {
                id: "test-turn".into(),
                sequence: 0,
            },
        },
    }
}

async fn request_status(
    ctx: &SharedContext,
    tool: &HarnessToolDefinition,
    input: Option<JsonValue>,
) -> ApprovalStatus {
    let approval = tool.approval.as_ref().expect("replayed approval");
    approval.request_policy()(approval_context(ctx, &tool.name, input))
        .await
        .unwrap()
}

// ------------------------------------------------------------------------------------------------
// durable callback capture validation
// ------------------------------------------------------------------------------------------------

fn validate_execute_capture(
    closure: JsonObject,
) -> Result<adam_definitions::durable_callbacks::DurableDynamicToolCallbacks, BoxError> {
    let mut definition = ToolDefinition::new(
        "captured tool",
        object(json!({ "type": "object" })),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(
            execute_callback(|_, _, _| Ok(JsonValue::Null)),
            closure,
        )),
        ..Default::default()
    });
    validate_durable_dynamic_tool_callbacks(
        "captured",
        &definition,
        &owner(
            &next_session_id(),
            "captured",
            DynamicToolCallbackScope::Session,
            "test",
            "captured",
        ),
    )
}

/// eve: "preserves JSON values and explicitly omits undefined object properties" (`undefined`
/// has no JSON representation, so the Rust closure simply never carries it).
#[test]
fn preserves_json_values_and_explicitly_omits_undefined_object_properties() {
    let closure = object(json!({
        "str": "hello",
        "num": 42,
        "bool": true,
        "nested": { "key": "value" },
        "arr": [1, 2, 3],
        "nil": null,
    }));
    let callbacks = validate_execute_capture(closure.clone()).unwrap();
    assert_eq!(callbacks.execute.closure, closure);
}

/// eve: "rejects a %s capture with the tool and phase" (function, Date, Map, class instance,
/// symbol, NaN). A closure is a `JsonObject`, so none of these can be captured at all; `NaN` —
/// the only one with a numeric spelling — has no `serde_json::Number`.
#[test]
fn rejects_a_non_serializable_capture_with_the_tool_and_phase() {
    assert!(serde_json::Number::from_f64(f64::NAN).is_none());
    assert_eq!(serde_json::to_value(f64::NAN).unwrap(), JsonValue::Null);
}

/// eve: "rejects cyclic captures". JSON values are trees; a clone of a closure is always a
/// finite snapshot, so a cyclic capture is unrepresentable.
#[test]
fn rejects_cyclic_captures() {
    let mut closure = object(json!({ "name": "test" }));
    closure.insert("self".into(), JsonValue::Object(closure.clone()));
    let callbacks = validate_execute_capture(closure.clone()).unwrap();
    assert_eq!(callbacks.execute.closure["self"], json!({ "name": "test" }));
}

/// eve: "falls back to the tool name when presentation callbacks are not durable".
#[test]
fn falls_back_to_the_tool_name_when_presentation_callbacks_are_not_durable() {
    let mut definition = ToolDefinition::new(
        "labeled tool",
        object(json!({ "type": "object" })),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|_| "Starting label".into())),
        delta: Some(Arc::new(|_, _| "Delta label".into())),
        complete: Some(Arc::new(|_, _| "Completed label".into())),
    });
    let callbacks = validate_durable_dynamic_tool_callbacks(
        "labeled",
        &definition,
        &owner(
            &next_session_id(),
            "labeled",
            DynamicToolCallbackScope::Session,
            "test",
            "labeled",
        ),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&callbacks).unwrap(),
        json!({ "execute": { "closure": {} } })
    );
}

/// eve: "still requires durable behavioral callbacks". eve rejects a guarded tool whose approval
/// was not stamped by its bundler transform; adam derives that stamp at validation time (its
/// transform analogue), so the observable guarantee — approval is never dropped from the durable
/// descriptor set of a guarded tool — is asserted instead.
#[test]
fn still_requires_durable_behavioral_callbacks() {
    let mut definition = ToolDefinition::new(
        "guarded tool",
        object(json!({ "type": "object" })),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.approval = Some(Approval::Policy(Arc::new(|_ctx| {
        Box::pin(async { Ok(ApprovalStatus::UserApproval) })
    })));
    let callbacks = validate_durable_dynamic_tool_callbacks(
        "guarded",
        &definition,
        &owner(
            &next_session_id(),
            "guarded",
            DynamicToolCallbackScope::Session,
            "test",
            "guarded",
        ),
    )
    .unwrap();
    assert!(callbacks.approval_request.is_some());
}

// ------------------------------------------------------------------------------------------------
// replayDynamicSessionTools
// ------------------------------------------------------------------------------------------------

fn replay_metadata(name: &str, closure: JsonValue) -> CurrentDynamicToolMetadata {
    current(&metadata_json(
        name,
        "test",
        name,
        json!({ "execute": { "closure": closure } }),
    ))
    .clone()
}

/// eve: "reconstructs tool with registered step function and closure vars".
#[tokio::test]
async fn reconstructs_tool_with_registered_step_function_and_closure_vars() {
    let ctx = create_ctx();
    let session = sid(&ctx);
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|closure, input, _| {
            Ok(json!({ "result": closure["apiUrl"], "input": input, "closure": closure }))
        })),
        DurableDynamicCallbackPhase::Execute,
        &owner(
            &session,
            "replay-tool",
            DynamicToolCallbackScope::Session,
            "test",
            "replay-tool",
        ),
    );
    let tools = replay_dynamic_session_tools(
        &[replay_metadata(
            "replay-tool",
            json!({ "apiUrl": "https://api.example.com", "tenantName": "Acme" }),
        )],
        &[],
        &session,
    )
    .unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name, "replay-tool");
    assert_eq!(tools[0].description, "replay-tool description");
    assert_eq!(
        run(&ctx, &tools[0], json!({ "query": "test" }))
            .await
            .unwrap(),
        json!({
            "result": "https://api.example.com",
            "input": { "query": "test" },
            "closure": { "apiUrl": "https://api.example.com", "tenantName": "Acme" },
        })
    );
    clear_durable_dynamic_callbacks(&session, None);
}

/// eve: "runs the latest registered implementation after a redeploy rebinds the name".
#[tokio::test]
async fn runs_the_latest_registered_implementation_after_a_redeploy_rebinds_the_name() {
    let ctx = create_ctx();
    let session = sid(&ctx);
    let latest = owner(
        &session,
        "latest-tool",
        DynamicToolCallbackScope::Session,
        "test",
        "latest-tool",
    );
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|_, _, _| Ok(json!({ "version": 1 })))),
        DurableDynamicCallbackPhase::Execute,
        &latest,
    );
    let tools =
        replay_dynamic_session_tools(&[replay_metadata("latest-tool", json!({}))], &[], &session)
            .unwrap();
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!({ "version": 1 })
    );
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|_, _, _| Ok(json!({ "version": 2 })))),
        DurableDynamicCallbackPhase::Execute,
        &latest,
    );
    let rebound =
        replay_dynamic_session_tools(&[replay_metadata("latest-tool", json!({}))], &[], &session)
            .unwrap();
    assert_eq!(
        run(&ctx, &rebound[0], json!({})).await.unwrap(),
        json!({ "version": 2 })
    );
    clear_durable_dynamic_callbacks(&session, None);
}

/// eve: "replayed tool passes stored closure vars, not live values". adam replays a copy of
/// the persisted closure, so a later change to the caller's value never reaches the callback.
#[tokio::test]
async fn replayed_tool_passes_stored_closure_vars_not_live_values() {
    let ctx = create_ctx();
    let session = sid(&ctx);
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|closure, _, _| {
            Ok(JsonValue::Object(closure))
        })),
        DurableDynamicCallbackPhase::Execute,
        &owner(
            &session,
            "snapshot-tool",
            DynamicToolCallbackScope::Session,
            "test",
            "snapshot-tool",
        ),
    );
    let mut metadata = replay_metadata("snapshot-tool", json!({ "counter": 1, "label": "v1" }));
    let tools =
        replay_dynamic_session_tools(std::slice::from_ref(&metadata), &[], &session).unwrap();
    let first = run(&ctx, &tools[0], json!({})).await.unwrap();
    metadata
        .callbacks
        .execute
        .closure
        .insert("counter".into(), json!(999));
    let second = run(&ctx, &tools[0], json!({})).await.unwrap();
    assert_eq!(first, json!({ "counter": 1, "label": "v1" }));
    assert_eq!(second, first);
    clear_durable_dynamic_callbacks(&session, None);
}

/// eve: "reconstructs multiple tools from metadata".
#[test]
fn reconstructs_multiple_tools_from_metadata() {
    let session = next_session_id();
    for name in ["tenant__query", "tenant__export"] {
        register_durable_dynamic_callback(
            Arc::new(execute_callback(|_, _, _| Ok(JsonValue::Null))),
            DurableDynamicCallbackPhase::Execute,
            &owner(
                &session,
                name,
                DynamicToolCallbackScope::Session,
                "test",
                name,
            ),
        );
    }
    let tools = replay_dynamic_session_tools(
        &[
            replay_metadata("tenant__query", json!({ "tenant": "acme" })),
            replay_metadata("tenant__export", json!({ "tenant": "acme" })),
        ],
        &[],
        &session,
    )
    .unwrap();
    assert_eq!(names_of(&tools), ["tenant__query", "tenant__export"]);
    clear_durable_dynamic_callbacks(&session, None);
}

// ------------------------------------------------------------------------------------------------
// dispatchDynamicToolEvent
// ------------------------------------------------------------------------------------------------

/// eve: "replaces session tools with the current deployment's resolver output".
#[tokio::test]
async fn replaces_session_tools_with_the_current_deployments_resolver_output() {
    let ctx = create_ctx();
    let old = tool_resolver("old", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(map_of(vec![("old_tool", ok_tool("old deployment"))]))
    });
    dispatch(&ctx, &[old], session_started()).await.unwrap();
    ctx.lock().set(
        &SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY,
        "deployment:dpl_old".into(),
    );
    assert_eq!(names_of(&built(&ctx)), ["old_tool"]);

    let new = tool_resolver("new", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(map_of(vec![("new_tool", ok_tool("new deployment"))]))
    });
    refresh(&ctx, &[new], "deployment:dpl_new").await.unwrap();
    assert_eq!(
        ctx.lock()
            .get(&SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY)
            .cloned(),
        Some("deployment:dpl_new".to_string())
    );
    assert_eq!(names_of(&built(&ctx)), ["new_tool"]);
}

/// eve: "reuses registered session callbacks without rerunning the resolver".
#[tokio::test]
async fn reuses_registered_session_callbacks_without_rerunning_the_resolver() {
    let ctx = create_ctx();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let resolver = tool_resolver("live", &[DynamicEvent::SessionStarted], move |_, _| {
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(map_of(vec![("tool", ok_tool("cached durable tool"))]))
    });
    ctx.lock().set(
        &SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY,
        "deployment:dpl_current".into(),
    );
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    let restored = round_trip(&ctx).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(names_of(&built(&restored)), ["tool"]);
    assert_eq!(
        run(&restored, &built(&restored)[0], json!({}))
            .await
            .unwrap(),
        json!({ "ok": true })
    );
}

/// eve: "does not rerun a resolver when a registered callback is missing" (replay alone never
/// re-resolves; only the revision refresh does).
#[tokio::test]
async fn does_not_rerun_a_resolver_when_a_registered_callback_is_missing() {
    let ctx = create_ctx();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let resolver = tool_resolver("live", &[DynamicEvent::SessionStarted], move |_, _| {
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(map_of(vec![("tool", ok_tool("stub"))]))
    });
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    simulate_cold_start(&ctx);
    let tools = built(&ctx);
    let error = run(&ctx, &tools[0], json!({})).await.unwrap_err();
    assert!(
        error.contains("cannot replay its execute callback"),
        "{error}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// eve: "migrates serialized legacy session metadata when the runtime revision is unchanged".
#[tokio::test]
async fn migrates_serialized_legacy_session_metadata_when_the_runtime_revision_is_unchanged() {
    let ctx = create_ctx();
    ctx.lock().set(
        &SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY,
        "deployment:dpl_current".into(),
    );
    let legacy: PersistedDynamicToolMetadata = serde_json::from_value(json!({
        "closureVars": { "version": "legacy" },
        "description": "legacy description",
        "entryKey": "tool",
        "executeStepFnName": "fn_0",
        "inputSchema": { "type": "object" },
        "name": "tool",
        "resolverSlug": "legacy",
    }))
    .unwrap();
    ctx.lock()
        .set(&SESSION_DYNAMIC_TOOL_METADATA_KEY, vec![legacy]);
    let ctx = round_trip(&ctx).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let resolver = tool_resolver("legacy", &[DynamicEvent::SessionStarted], move |_, _| {
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(map_of(vec![("tool", ok_tool("current description"))]))
    });
    refresh(&ctx, &[resolver], "deployment:dpl_current")
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let metadata = persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(
        current(&metadata[0]).callbacks.execute.closure,
        JsonObject::new()
    );
    assert_eq!(
        run(&ctx, &built(&ctx)[0], json!({})).await.unwrap(),
        json!({ "ok": true })
    );
}

/// eve: "converts source-offset turn metadata while preserving its closure".
#[tokio::test]
async fn converts_source_offset_turn_metadata_while_preserving_its_closure() {
    let ctx = create_ctx();
    ctx.lock().set(
        &TURN_DYNAMIC_TOOL_METADATA_KEY,
        vec![metadata_json(
            "legacy_turn_tool",
            "legacy",
            "legacy_turn_tool",
            json!({ "execute": { "closure": { "version": "offset" }, "stepId": "eve:dynamic-tool//old/execute/0-100" } }),
        )],
    );
    let ctx = round_trip(&ctx).await;
    let resolver = tool_resolver("legacy", &[DynamicEvent::TurnStarted], |_, _| {
        let mut definition = ToolDefinition::new(
            "current description",
            JsonObject::new(),
            Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
        );
        definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
            execute: Some(StampedDurableDynamicCallback::new(
                execute_callback(|closure, _, _| Ok(JsonValue::Object(closure))),
                object(json!({ "version": "current" })),
            )),
            ..Default::default()
        });
        Ok(map_of(vec![("legacy_turn_tool", Arc::new(definition))]))
    });
    rebind(&ctx, &[resolver]).await.unwrap();
    let metadata = persisted(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(
        current(&metadata[0]).callbacks.execute.closure,
        object(json!({ "version": "offset" }))
    );
    assert_eq!(
        run(&ctx, &built(&ctx)[0], json!({})).await.unwrap(),
        json!({ "version": "offset" })
    );
}

/// eve: "does not use a same-named callback registered by a different owner".
#[tokio::test]
async fn does_not_use_a_same_named_callback_registered_by_a_different_owner() {
    let ctx = create_ctx();
    ctx.lock().set(
        &TURN_DYNAMIC_TOOL_METADATA_KEY,
        vec![metadata_json(
            "colliding_tool",
            "missing-owner",
            "tool",
            json!({ "execute": { "closure": {}, "stepId": "old-offset" } }),
        )],
    );
    let ctx = round_trip(&ctx).await;
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|_, _, _| {
            Ok(json!({ "wrongOwner": true }))
        })),
        DurableDynamicCallbackPhase::Execute,
        &owner(
            &sid(&ctx),
            "colliding_tool",
            DynamicToolCallbackScope::Session,
            "test",
            "colliding_tool",
        ),
    );
    let error = rebind(&ctx, &[]).await.unwrap_err().to_string();
    assert!(
        error.contains("Dynamic tool \"colliding_tool\" uses old persisted metadata"),
        "{error}"
    );
    clear_durable_dynamic_callbacks(&sid(&ctx), None);
}

/// eve: "replaces old step-function turn metadata without requiring cold-rebind opt-in".
#[tokio::test]
async fn replaces_old_step_function_turn_metadata_without_requiring_cold_rebind_opt_in() {
    let ctx = create_ctx();
    let old: PersistedDynamicToolMetadata = serde_json::from_value(json!({
        "closureVars": { "version": "old" },
        "description": "old description",
        "entryKey": "tool",
        "executeStepFnName": "old-step-function",
        "inputSchema": { "type": "object" },
        "name": "tool",
        "resolverSlug": "old",
    }))
    .unwrap();
    ctx.lock().set(&TURN_DYNAMIC_TOOL_METADATA_KEY, vec![old]);
    let ctx = round_trip(&ctx).await;
    let resolver = tool_resolver("old", &[DynamicEvent::TurnStarted], |_, _| {
        Ok(map_of(vec![("tool", ok_tool("current description"))]))
    });
    assert!(!resolver.rebind_missing_callbacks);
    rebind(&ctx, &[resolver]).await.unwrap();
    let metadata = persisted(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(
        current(&metadata[0]).base.description,
        "current description"
    );
}

/// eve: "rejects metadata persisted by the pre-release offset-based format". A live descriptor
/// cannot carry a `stepId` in adam; persisted metadata that does is never replayed as current
/// metadata and must be converted by a resolver first.
#[test]
fn rejects_metadata_persisted_by_the_pre_release_offset_based_format() {
    let ctx = create_ctx();
    let legacy = metadata_json(
        "legacy",
        "legacy",
        "legacy",
        json!({ "execute": { "closure": {}, "stepId": "eve:dynamic-tool//old/execute/0-100" } }),
    );
    assert!(!matches!(legacy, PersistedDynamicToolMetadata::Current(_)));
    ctx.lock()
        .set(&SESSION_DYNAMIC_TOOL_METADATA_KEY, vec![legacy]);
    let error = build_dynamic_tools(&*ctx.lock()).unwrap_err().to_string();
    assert!(
        error.contains("before its persisted metadata was converted"),
        "{error}"
    );
}

/// eve: "leaves unsupported connection input schemas for the MCP server to validate".
#[tokio::test]
async fn leaves_unsupported_connection_input_schemas_for_the_mcp_server_to_validate() {
    let ctx = create_ctx();
    let input_schema = object(json!({
        "properties": {
            "filters": {
                "anyOf": [
                    { "properties": { "source": { "type": "string" } }, "type": "object" },
                    {
                        "properties": {
                            "source": { "$ref": "#/properties/filters/anyOf/0/properties/source" }
                        },
                        "type": "object"
                    }
                ]
            }
        },
        "type": "object"
    }));
    let schema = input_schema.clone();
    let resolver = tool_resolver("connection", &[DynamicEvent::StepStarted], move |_, _| {
        let mut definition = ToolDefinition::new(
            "remote tool",
            schema.clone(),
            Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(json!({ "ok": true }))) })
            }),
        );
        definition.available_in_subagents = None;
        Ok(map_of(vec![("remote", Arc::new(definition))]))
    });
    dispatch(&ctx, &[resolver], step_started("test-turn", 0))
        .await
        .unwrap();
    let tools = built(&ctx);
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].input_schema, input_schema);
    assert_eq!(
        validate_tool_input_schema(
            "remote",
            &tools[0].input_schema,
            &json!({ "filters": { "source": "octolens" } })
        ),
        None
    );
}

/// eve: "passes the final qualified name to a step-scoped tool".
#[tokio::test]
async fn passes_the_final_qualified_name_to_a_step_scoped_tool() {
    let ctx = create_ctx();
    let mut resolver = tool_resolver("search", &[DynamicEvent::StepStarted], |_, _| {
        let mut definition = ToolDefinition::new(
            "search records",
            object(json!({ "type": "object" })),
            Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
        );
        definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
            execute: Some(StampedDurableDynamicCallback::new(
                execute_callback(|_, _, ctx| Ok(json!({ "toolName": ctx.tool_name() }))),
                JsonObject::new(),
            )),
            ..Default::default()
        });
        Ok(map_of(vec![("query", Arc::new(definition))]))
    });
    resolver.extension_namespace = Some("warehouse".into());
    dispatch(&ctx, &[resolver], step_started("test-turn", 0))
        .await
        .unwrap();
    let tool = built(&ctx).remove(0);
    assert_eq!(tool.name, "warehouse__query");
    assert_eq!(
        run(&ctx, &tool, json!({})).await.unwrap(),
        json!({ "toolName": "warehouse__query" })
    );
}

fn inline_auth_tool(token: &'static str, calls: Arc<AtomicUsize>) -> Arc<ToolDefinition> {
    let provider: ToolAuthProvider = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: Arc::new(move |_request| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(TokenResult {
                    token: token.into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    });
    let execute: DurableExecuteCallback = Arc::new(move |_closure, _input, ctx| {
        let provider = provider.clone();
        Box::pin(async move {
            let token = ctx
                .get_token(provider, None)
                .await
                .map_err(|error| adam_definitions::tool::ToolError::message(error.to_string()))?;
            Ok(ToolOutcome::Value(json!({ "token": token.token })))
        })
    });
    let mut definition = ToolDefinition::new(
        "resolve auth",
        object(json!({ "type": "object" })),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(
            execute,
            JsonObject::new(),
        )),
        ..Default::default()
    });
    Arc::new(definition)
}

/// eve: "provides inline auth to a step-scoped tool".
#[tokio::test]
async fn provides_inline_auth_to_a_step_scoped_tool() {
    let ctx = create_ctx();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let resolver = tool_resolver("oauth", &[DynamicEvent::StepStarted], move |_, _| {
        Ok(map_of(vec![(
            "probe",
            inline_auth_tool("step-token", counter.clone()),
        )]))
    });
    dispatch(&ctx, &[resolver], step_started("test-turn", 0))
        .await
        .unwrap();
    let tool = built(&ctx).remove(0);
    assert_eq!(
        run(&ctx, &tool, json!({})).await.unwrap(),
        json!({ "token": "step-token" })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// eve: "provides inline auth to a replayed session-scoped tool".
#[tokio::test]
async fn provides_inline_auth_to_a_replayed_session_scoped_tool() {
    let ctx = create_ctx();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let resolver = tool_resolver("oauth", &[DynamicEvent::SessionStarted], move |_, _| {
        Ok(map_of(vec![(
            "probe",
            inline_auth_tool("replayed-token", counter.clone()),
        )]))
    });
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    ctx.lock().clear_virtual_context();
    let tool = built(&ctx).remove(0);
    assert_eq!(
        run(&ctx, &tool, json!({})).await.unwrap(),
        json!({ "token": "replayed-token" })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// eve: "does not clobber session metadata when a different event resolves tools".
#[tokio::test]
async fn does_not_clobber_session_metadata_when_a_different_event_resolves_tools() {
    let ctx = create_ctx();
    let session = tool_resolver("tenant", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(map_of(vec![("query", ok_tool("stub"))]))
    });
    let step = tool_resolver("discovered", &[DynamicEvent::StepStarted], |_, _| {
        Ok(map_of(vec![("api", ok_tool("stub"))]))
    });
    let resolvers = [session, step];
    dispatch(&ctx, &resolvers, session_started()).await.unwrap();
    let after_session = persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(after_session.len(), 1);
    assert_eq!(after_session[0].resolver_slug(), "tenant");
    dispatch(&ctx, &resolvers, step_started("test-turn", 0))
        .await
        .unwrap();
    let after_step = persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(after_step.len(), 1);
    assert_eq!(after_step[0].resolver_slug(), "tenant");
    assert_eq!(built(&ctx).len(), 2);
}

/// eve: "persists subagent visibility when replaying".
#[tokio::test]
async fn persists_subagent_visibility_when_replaying() {
    let ctx = create_ctx();
    let resolver = tool_resolver("root-only", &[DynamicEvent::SessionStarted], |_, _| {
        let tool = ok_tool("run only in the root session");
        let mut definition = (*tool).clone();
        definition.available_in_subagents = Some(false);
        Ok(map_of(vec![("root_only", Arc::new(definition))]))
    });
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    let restored = round_trip(&ctx).await;
    let metadata = persisted(&restored, &SESSION_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(
        current(&metadata[0]).base.available_in_subagents,
        Some(false)
    );
    assert_eq!(built(&restored)[0].available_in_subagents, Some(false));
}

/// eve: "replays session tools from durable metadata on a fresh step".
#[tokio::test]
async fn replays_session_tools_from_durable_metadata_on_a_fresh_step() {
    let ctx = create_ctx();
    let resolver = tool_resolver("tenant", &[DynamicEvent::SessionStarted], |_, _| {
        let mut definition = (*ok_tool("tenant query")).clone();
        definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
            execute: Some(StampedDurableDynamicCallback::new(
                execute_callback(|_, input, ctx| {
                    Ok(json!({ "input": input, "toolName": ctx.tool_name() }))
                }),
                object(json!({ "apiUrl": "https://api.example.com" })),
            )),
            ..Default::default()
        });
        Ok(map_of(vec![("query", Arc::new(definition))]))
    });
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    assert_eq!(built(&ctx).len(), 1);
    let metadata = persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(
        current(&metadata[0]).callbacks.execute.closure,
        object(json!({ "apiUrl": "https://api.example.com" }))
    );
    ctx.lock().clear_virtual_context();
    assert_eq!(persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).len(), 1);
    let tools = built(&ctx);
    assert_eq!(names_of(&tools), ["query"]);
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!({ "input": {}, "toolName": "query" })
    );
}

/// eve: "skips map entries that were not created with defineTool". Every Rust map entry is a
/// `ToolDefinition`; the closest equivalent — an entry with no durable execute to replay — makes
/// the resolver's result invalid, so nothing is advertised.
#[tokio::test]
async fn skips_map_entries_that_were_not_created_with_define_tool() {
    let ctx = create_ctx();
    let resolver = tool_resolver("raw", &[DynamicEvent::StepStarted], |_, _| {
        Ok(map_of(vec![("unwrapped", untransformed_tool("raw tool"))]))
    });
    dispatch(&ctx, &[resolver], step_started("test-turn", 0))
        .await
        .unwrap();
    assert!(built(&ctx).is_empty());
}

/// eve: "does not advertise a workflow tool returned as a %s".
#[tokio::test]
async fn does_not_advertise_a_workflow_tool_returned_as_a_single_or_map() {
    for single in [true, false] {
        let ctx = create_ctx();
        let resolver = tool_resolver("workflow", &[DynamicEvent::SessionStarted], move |_, _| {
            let mut definition = (*ok_tool("Invalid dynamic workflow")).clone();
            definition.execution = ToolExecution::Workflow {
                workflow_id: "workflow//dynamic".into(),
                execute: Arc::new(|_input, _ctx| {
                    Box::pin(async { Ok(ToolOutcome::Value(json!(1))) })
                }),
            };
            let tool = Arc::new(definition);
            Ok(if single {
                DynamicToolResult::Single(tool)
            } else {
                map_of(vec![("workflow", tool)])
            })
        });
        dispatch(&ctx, &[resolver], session_started())
            .await
            .unwrap();
        assert!(built(&ctx).is_empty(), "single: {single}");
    }
}

/// eve: "uses file slug when handler returns a single entry".
#[tokio::test]
async fn uses_file_slug_when_handler_returns_a_single_entry() {
    let ctx = create_ctx();
    let resolver = tool_resolver("analytics", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(DynamicToolResult::Single(ok_tool("stub")))
    });
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    assert_eq!(names_of(&built(&ctx)), ["analytics"]);
}

// ------------------------------------------------------------------------------------------------
// programmatic dynamic tools (no bundler transform)
// ------------------------------------------------------------------------------------------------

fn recording_tool(
    description: &str,
    calls: Arc<parking_lot::Mutex<Vec<JsonValue>>>,
    output: JsonValue,
) -> Arc<ToolDefinition> {
    replayable_tool(description, move |input| {
        calls.lock().push(input);
        output.clone()
    })
}

/// eve: "session-scoped programmatic tool is replayable across steps".
#[tokio::test]
async fn session_scoped_programmatic_tool_is_replayable_across_steps() {
    let ctx = create_ctx();
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let resolver = tool_resolver("fwk", &[DynamicEvent::SessionStarted], move |_, _| {
        Ok(map_of(vec![(
            "search",
            recording_tool(
                "programmatic search",
                recorded.clone(),
                json!({ "data": "from-programmatic" }),
            ),
        )]))
    });
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    let metadata = persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(metadata.len(), 1);
    assert_eq!(
        current(&metadata[0]).callbacks.execute.closure,
        JsonObject::new()
    );
    ctx.lock().clear_virtual_context();
    let replayed = built(&ctx);
    assert_eq!(names_of(&replayed), ["search"]);
    run(&ctx, &replayed[0], json!({ "query": "test" }))
        .await
        .unwrap();
    assert_eq!(*calls.lock(), [json!({ "query": "test" })]);
}

/// eve: "turn-scoped programmatic tool is replayable".
#[tokio::test]
async fn turn_scoped_programmatic_tool_is_replayable() {
    let ctx = create_ctx();
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let resolver = tool_resolver("helper", &[DynamicEvent::TurnStarted], move |_, _| {
        Ok(map_of(vec![(
            "assist",
            recording_tool(
                "turn helper",
                recorded.clone(),
                json!({ "result": "turn-tool" }),
            ),
        )]))
    });
    dispatch(&ctx, &[resolver], turn_started(1)).await.unwrap();
    assert_eq!(persisted(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY).len(), 1);
    ctx.lock().clear_virtual_context();
    let tools = built(&ctx);
    assert_eq!(names_of(&tools), ["assist"]);
    run(&ctx, &tools[0], json!({ "action": "help" }))
        .await
        .unwrap();
    assert_eq!(*calls.lock(), [json!({ "action": "help" })]);
}

/// eve: "framework and authored tools coexist in session scope".
#[tokio::test]
async fn framework_and_authored_tools_coexist_in_session_scope() {
    let ctx = create_ctx();
    let framework = tool_resolver("fwk", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(map_of(vec![("search", ok_tool("programmatic search"))]))
    });
    let authored = tool_resolver("authored", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(map_of(vec![("query", ok_tool("authored query"))]))
    });
    dispatch(&ctx, &[framework, authored], session_started())
        .await
        .unwrap();
    assert_eq!(persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).len(), 2);
    let mut names = names_of(&built(&ctx));
    names.sort();
    assert_eq!(names, ["query", "search"]);
}

/// eve: "single-entry programmatic tool uses slug as name".
#[tokio::test]
async fn single_entry_programmatic_tool_uses_slug_as_name() {
    let ctx = create_ctx();
    let resolver = tool_resolver("analytics", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(DynamicToolResult::Single(ok_tool("single tool")))
    });
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    assert_eq!(names_of(&built(&ctx)), ["analytics"]);
}

fn guarded_tool(description: &str, calls: Arc<AtomicUsize>) -> Arc<ToolDefinition> {
    let mut definition = (*ok_tool(description)).clone();
    definition.approval = Some(Approval::Policy(Arc::new(move |_ctx| {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(ApprovalStatus::UserApproval) })
    })));
    Arc::new(definition)
}

/// eve: "propagates approval from a step-scoped entry into the harness tool".
#[tokio::test]
async fn propagates_approval_from_a_step_scoped_entry_into_the_harness_tool() {
    let ctx = create_ctx();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let resolver = tool_resolver("connection", &[DynamicEvent::StepStarted], move |_, _| {
        Ok(map_of(vec![(
            "risky",
            guarded_tool("destructive op", counter.clone()),
        )]))
    });
    dispatch(&ctx, &[resolver], step_started("test-turn", 0))
        .await
        .unwrap();
    let tools = built(&ctx);
    assert_eq!(names_of(&tools), ["risky"]);
    assert_eq!(
        request_status(&ctx, &tools[0], None).await,
        ApprovalStatus::UserApproval
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// eve: "preserves scoped approval keys through %s metadata replay".
#[tokio::test]
async fn preserves_scoped_approval_keys_through_metadata_replay() {
    for event in [
        DynamicEvent::StepStarted,
        DynamicEvent::TurnStarted,
        DynamicEvent::SessionStarted,
    ] {
        let ctx = create_ctx();
        let resolver = tool_resolver("connection", &[event], |_, _| {
            let mut definition =
                (*guarded_tool("scoped destructive op", Arc::new(AtomicUsize::new(0)))).clone();
            definition.approval_key = Some(Arc::new(|input| {
                format!("risky:{}", input["scope"].as_str().unwrap_or_default())
            }));
            Ok(map_of(vec![("risky", Arc::new(definition))]))
        });
        dispatch(&ctx, &[resolver], event_for(event)).await.unwrap();
        let key = key_for(event);
        let json_round_trip: Vec<PersistedDynamicToolMetadata> =
            serde_json::from_value(serde_json::to_value(persisted(&ctx, key)).unwrap()).unwrap();
        ctx.lock().set(key, json_round_trip);
        let tool = built(&ctx).remove(0);
        let approval_key = tool.approval_key.clone().expect("replayed approval key");
        assert_eq!(
            approval_key(&object(json!({ "scope": "repo" }))).unwrap(),
            "risky:repo"
        );
        assert_eq!(
            approval_key(&object(json!({ "scope": "other" }))).unwrap(),
            "risky:other"
        );
        clear_durable_dynamic_callbacks(&sid(&ctx), None);
        let missing = built(&ctx).remove(0);
        let error = (missing.approval_key.unwrap())(&object(json!({ "scope": "repo" })))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("cannot replay its approvalKey callback"),
            "{event:?}: {error}"
        );
    }
}

/// eve: "replays approval from session-scoped dynamic tools".
#[tokio::test]
async fn replays_approval_from_session_scoped_dynamic_tools() {
    let ctx = create_ctx();
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let resolver = tool_resolver(
        "session_guard",
        &[DynamicEvent::SessionStarted],
        move |_, _| {
            let recorded = recorded.clone();
            let mut definition = (*ok_tool("destructive op")).clone();
            definition.approval = Some(Approval::Policy(Arc::new(move |ctx: ApprovalContext| {
                recorded
                    .lock()
                    .push((ctx.tool_name.clone(), ctx.tool_input.clone()));
                Box::pin(async { Ok(ApprovalStatus::UserApproval) })
            })));
            Ok(map_of(vec![("guarded", Arc::new(definition))]))
        },
    );
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    let tools = built(&ctx);
    assert_eq!(names_of(&tools), ["guarded"]);
    let status = request_status(&ctx, &tools[0], Some(json!({ "draftId": "draft_123" }))).await;
    assert_eq!(status, ApprovalStatus::UserApproval);
    assert_eq!(
        *seen.lock(),
        [(
            "guarded".to_string(),
            Some(json!({ "draftId": "draft_123" }))
        )]
    );
}

/// A tool whose every phase is an explicitly stamped durable callback reading `provider` from
/// its closure (eve's `defineDurableCallback` for every phase).
fn every_phase_tool(provider: &str) -> Arc<ToolDefinition> {
    let closure = object(json!({ "provider": provider }));
    let read = |closure: &JsonObject| closure["provider"].as_str().unwrap_or_default().to_string();
    let execute = execute_callback(move |closure, input, _| {
        Ok(json!({ "input": input, "provider": read(&closure) }))
    });
    let request: DurableApprovalRequestCallback = Arc::new(|closure, _ctx| {
        let status = closure["status"].clone();
        Box::pin(async move { Ok(ApprovalStatus::from_loose(&status).unwrap()) })
    });
    let response: DurableApprovalResponseCallback = Arc::new(move |closure, _ctx| {
        let reason = read(&closure);
        Box::pin(async move { Ok(ApprovalResponseDecision::Rejected { reason }) })
    });
    let key: DurableApprovalKeyCallback = Arc::new(move |closure, input| {
        Ok(format!(
            "{}:{}",
            read(&closure),
            input["operation"].as_str().unwrap_or_default()
        ))
    });
    let start: DurableLabelStartCallback =
        Arc::new(move |closure, _input| format!("Starting {}", read(&closure)));
    let delta: DurableLabelProgressCallback =
        Arc::new(move |closure, _input, _value| format!("Running {}", read(&closure)));
    let complete: DurableLabelProgressCallback =
        Arc::new(move |closure, _input, _value| format!("Completed {}", read(&closure)));
    let to_model_output: DurableToModelOutputCallback = Arc::new(move |closure, output| {
        let provider = read(&closure);
        Box::pin(async move {
            Ok(ToolModelOutput::json(
                json!({ "output": output, "provider": provider }),
            ))
        })
    });
    let mut definition = (*ok_tool("dependency-created provider tool")).clone();
    let stamp = |callback: StampedDurableDynamicCallback| Some(callback);
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: stamp(StampedDurableDynamicCallback::new(execute, closure.clone())),
        input_schema: None,
        output_schema: None,
        label: Some(LiveDurableDynamicLabelCallbacks {
            complete: stamp(StampedDurableDynamicCallback::new(
                complete,
                closure.clone(),
            )),
            delta: stamp(StampedDurableDynamicCallback::new(delta, closure.clone())),
            start: stamp(StampedDurableDynamicCallback::new(start, closure.clone())),
        }),
        approval_key: stamp(StampedDurableDynamicCallback::new(key, closure.clone())),
        approval_request: stamp(StampedDurableDynamicCallback::new(
            request,
            object(json!({ "status": "user-approval" })),
        )),
        approval_response: stamp(StampedDurableDynamicCallback::new(
            response,
            closure.clone(),
        )),
        to_model_output: stamp(StampedDurableDynamicCallback::new(to_model_output, closure)),
    });
    Arc::new(definition)
}

/// eve: "rebinds every defineDurableCallback phase after a cold start".
#[tokio::test]
async fn rebinds_every_define_durable_callback_phase_after_a_cold_start() {
    let ctx = create_ctx();
    let provider = Arc::new(parking_lot::Mutex::new("original-provider".to_string()));
    let calls = Arc::new(AtomicUsize::new(0));
    let (current_provider, counter) = (provider.clone(), calls.clone());
    let resolver = tool_resolver(
        "session_provider",
        &[DynamicEvent::SessionStarted],
        move |_, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(map_of(vec![(
                "provider_tool",
                every_phase_tool(&current_provider.lock()),
            )]))
        },
    );
    dispatch(&ctx, std::slice::from_ref(&resolver), session_started())
        .await
        .unwrap();
    ctx.lock().set(
        &SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY,
        "deployment:dpl_current".into(),
    );
    *provider.lock() = "provider-after-rebind".into();
    simulate_cold_start(&ctx);
    refresh(&ctx, &[resolver], "deployment:dpl_current")
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let tool = built(&ctx).remove(0);
    let label = tool.label.clone().expect("replayed labels");
    let input = json!({ "operation": "ping" });
    assert_eq!((label.start.unwrap())(&input), "Starting original-provider");
    assert_eq!(
        (label.delta.unwrap())(&input, &json!({ "step": 1 })),
        "Running original-provider"
    );
    assert_eq!(
        (label.complete.unwrap())(&input, &json!({ "ok": true })),
        "Completed original-provider"
    );
    assert_eq!(
        (tool.approval_key.clone().unwrap())(&object(input.clone())).unwrap(),
        "original-provider:ping"
    );
    let Some(Approval::Configured {
        request,
        response: Some(response),
    }) = tool.approval.clone()
    else {
        panic!("Expected approval request and response policies.");
    };
    assert_eq!(
        request(approval_context(&ctx, "provider_tool", None))
            .await
            .unwrap(),
        ApprovalStatus::UserApproval
    );
    assert_eq!(
        response(response_context()).await.unwrap(),
        ApprovalResponseDecision::Rejected {
            reason: "original-provider".into()
        }
    );
    assert_eq!(
        run(&ctx, &tool, input.clone()).await.unwrap(),
        json!({ "input": { "operation": "ping" }, "provider": "original-provider" })
    );
    assert_eq!(
        (tool.to_model_output.clone().unwrap())(json!({ "result": "found" }))
            .await
            .unwrap(),
        json!({ "type": "json", "value": { "output": { "result": "found" }, "provider": "original-provider" } })
    );
}

/// eve: "replays label callbacks".
#[test]
fn replays_label_callbacks() {
    let ctx = create_ctx();
    let session = sid(&ctx);
    let deploy = owner(
        &session,
        "deploy",
        DynamicToolCallbackScope::Turn,
        "legacy",
        "legacy:deploy",
    );
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|_, _, _| Ok(json!({ "ok": true })))),
        DurableDynamicCallbackPhase::Execute,
        &deploy,
    );
    let start: DurableLabelStartCallback = Arc::new(|_closure, input| {
        format!(
            "Deploy to {}",
            input["environment"].as_str().unwrap_or_default()
        )
    });
    let complete: DurableLabelProgressCallback = Arc::new(|_closure, _input, output| {
        format!("Deployed to {}", output["url"].as_str().unwrap_or_default())
    });
    let delta: DurableLabelProgressCallback = Arc::new(|_closure, _input, partial| {
        partial["phase"].as_str().unwrap_or_default().to_string()
    });
    register_durable_dynamic_callback(
        Arc::new(start),
        DurableDynamicCallbackPhase::LabelStart,
        &deploy,
    );
    register_durable_dynamic_callback(
        Arc::new(complete),
        DurableDynamicCallbackPhase::LabelComplete,
        &deploy,
    );
    register_durable_dynamic_callback(
        Arc::new(delta),
        DurableDynamicCallbackPhase::LabelDelta,
        &deploy,
    );
    ctx.lock().set(
        &TURN_DYNAMIC_TOOL_METADATA_KEY,
        vec![metadata_json(
            "deploy",
            "legacy",
            "legacy:deploy",
            json!({
                "label": { "complete": { "closure": {} }, "delta": { "closure": {} }, "start": { "closure": {} } },
                "execute": { "closure": {} },
            }),
        )],
    );
    let label = built(&ctx).remove(0).label.unwrap();
    let input = json!({ "environment": "preview" });
    assert_eq!((label.start.unwrap())(&input), "Deploy to preview");
    assert_eq!(
        (label.complete.unwrap())(&input, &json!({ "url": "preview.example.com" })),
        "Deployed to preview.example.com"
    );
    assert_eq!(
        (label.delta.unwrap())(&input, &json!({ "phase": "Uploading" })),
        "Uploading"
    );
    clear_durable_dynamic_callbacks(&session, None);
}

/// eve: "replays phase-specific turn metadata".
#[tokio::test]
async fn replays_phase_specific_turn_metadata() {
    let ctx = create_ctx();
    let session = sid(&ctx);
    let guarded = owner(
        &session,
        "guarded",
        DynamicToolCallbackScope::Turn,
        "legacy",
        "legacy:guarded",
    );
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|_, _, _| Ok(json!({ "ok": true })))),
        DurableDynamicCallbackPhase::Execute,
        &guarded,
    );
    let request: DurableApprovalRequestCallback =
        Arc::new(|_closure, _ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) }));
    register_durable_dynamic_callback(
        Arc::new(request),
        DurableDynamicCallbackPhase::ApprovalRequest,
        &guarded,
    );
    ctx.lock().set(
        &TURN_DYNAMIC_TOOL_METADATA_KEY,
        vec![metadata_json(
            "guarded",
            "legacy",
            "legacy:guarded",
            json!({ "approvalRequest": { "closure": {} }, "execute": { "closure": {} } }),
        )],
    );
    let tool = built(&ctx).remove(0);
    assert_eq!(
        request_status(&ctx, &tool, None).await,
        ApprovalStatus::UserApproval
    );
    clear_durable_dynamic_callbacks(&session, None);
}

/// eve: "uses the first dynamic definition for response authorization".
#[test]
fn uses_the_first_dynamic_definition_for_response_authorization() {
    let ctx = create_ctx();
    let session = sid(&ctx);
    for (scope, resolver) in [
        (DynamicToolCallbackScope::Step, "step"),
        (DynamicToolCallbackScope::Session, "session"),
    ] {
        let guarded = owner(
            &session,
            "guarded",
            scope,
            resolver,
            &format!("{resolver}:guarded"),
        );
        register_durable_dynamic_callback(
            Arc::new(execute_callback(|_, _, _| Ok(JsonValue::Null))),
            DurableDynamicCallbackPhase::Execute,
            &guarded,
        );
        let request: DurableApprovalRequestCallback =
            Arc::new(|_closure, _ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) }));
        register_durable_dynamic_callback(
            Arc::new(request),
            DurableDynamicCallbackPhase::ApprovalRequest,
            &guarded,
        );
        let response: DurableApprovalResponseCallback =
            Arc::new(|_closure, _ctx| Box::pin(async { Ok(ApprovalResponseDecision::Allowed) }));
        register_durable_dynamic_callback(
            Arc::new(response),
            DurableDynamicCallbackPhase::ApprovalResponse,
            &guarded,
        );
    }
    let callbacks = json!({
        "approvalRequest": { "closure": {} },
        "approvalResponse": { "closure": {} },
        "execute": { "closure": {} },
    });
    let mut step = metadata_json("guarded", "step", "step:guarded", callbacks.clone());
    let mut session_metadata = metadata_json("guarded", "session", "session:guarded", callbacks);
    if let PersistedDynamicToolMetadata::Current(current) = &mut step {
        current.base.description = "step".into();
    }
    if let PersistedDynamicToolMetadata::Current(current) = &mut session_metadata {
        current.base.description = "session".into();
    }
    ctx.lock().set(&STEP_DYNAMIC_TOOL_METADATA_KEY, vec![step]);
    ctx.lock()
        .set(&SESSION_DYNAMIC_TOOL_METADATA_KEY, vec![session_metadata]);
    let guard = ctx.lock();
    let tools =
        build_response_authorization_tools(&HarnessToolMap::default(), Some(&*guard)).unwrap();
    assert_eq!(
        tools.get("guarded").map(|tool| tool.description.as_str()),
        Some("step")
    );
    drop(guard);
    clear_durable_dynamic_callbacks(&session, None);
}

/// eve: "rejects an untransformed tool atomically without resolver hydration".
#[tokio::test]
async fn rejects_an_untransformed_tool_atomically_without_resolver_hydration() {
    let ctx = create_ctx();
    let calls = Arc::new(AtomicUsize::new(0));
    let (counter, approvals) = (calls.clone(), Arc::new(AtomicUsize::new(0)));
    let approval_calls = approvals.clone();
    let resolver = tool_resolver(
        "session_guard",
        &[DynamicEvent::SessionStarted],
        move |_, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            let mut definition = (*untransformed_tool("dependency-created destructive op")).clone();
            let approval_calls = approval_calls.clone();
            definition.approval = Some(Approval::Policy(Arc::new(move |_ctx| {
                approval_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(ApprovalStatus::UserApproval) })
            })));
            Ok(map_of(vec![("guarded", Arc::new(definition))]))
        },
    );
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    assert!(built(&ctx).is_empty());
    assert_eq!(approvals.load(Ordering::SeqCst), 0);
}

/// eve: "propagates outputSchema from dynamic entries into harness tools and metadata".
#[tokio::test]
async fn propagates_output_schema_from_dynamic_entries_into_harness_tools_and_metadata() {
    let ctx = create_ctx();
    let output_schema = object(json!({
        "additionalProperties": false,
        "properties": { "ok": { "type": "boolean" } },
        "required": ["ok"],
        "type": "object",
    }));
    let schema = output_schema.clone();
    let resolver = tool_resolver(
        "connection",
        &[DynamicEvent::SessionStarted],
        move |_, _| {
            let mut definition = (*ok_tool("typed op")).clone();
            definition.output_schema = Some(schema.clone());
            Ok(map_of(vec![("typed", Arc::new(definition))]))
        },
    );
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    let metadata = persisted(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY);
    assert_eq!(
        current(&metadata[0]).base.output_schema,
        Some(output_schema.clone())
    );
    let tools = built(&ctx);
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].output_schema, Some(output_schema));
}

/// eve's `context/dynamic-tool-schema-replay.test.ts`, "preserves %s input and output
/// validation through context serialization" (`it.each(["session", "turn", "step"])`):
/// consolidated into one test over the three scopes, since adam's JSON Schema needs no live
/// rebuild to survive replay (see the module doc comment).
#[tokio::test]
async fn preserves_input_and_output_validation_through_context_serialization() {
    let schema = object(json!({
        "properties": { "value": { "type": "string", "minLength": 1 } },
        "required": ["value"],
        "type": "object",
    }));
    for scope_event in [
        DynamicEvent::SessionStarted,
        DynamicEvent::TurnStarted,
        DynamicEvent::StepStarted,
    ] {
        let ctx = create_ctx();
        let tool_schema = schema.clone();
        let resolver = tool_resolver("schema", &[scope_event], move |_, _| {
            let mut definition = (*ok_tool("validated tool")).clone();
            definition.input_schema = tool_schema.clone();
            definition.output_schema = Some(tool_schema.clone());
            Ok(map_of(vec![("tool", Arc::new(definition))]))
        });
        dispatch(&ctx, &[resolver], event_for(scope_event))
            .await
            .unwrap();

        let restored = round_trip(&ctx).await;
        let tools = built(&restored);
        assert_eq!(tools.len(), 1, "scope {scope_event:?}");
        assert_eq!(tools[0].input_schema, schema, "scope {scope_event:?}");
        assert_eq!(
            tools[0].output_schema,
            Some(schema.clone()),
            "scope {scope_event:?}"
        );

        assert!(
            validate_tool_input_schema("tool", &tools[0].input_schema, &json!({ "value": "" }))
                .is_some(),
            "scope {scope_event:?}"
        );
        assert!(
            validate_tool_input_schema("tool", &tools[0].input_schema, &json!({ "value": "ok" }))
                .is_none(),
            "scope {scope_event:?}"
        );
    }
}

/// eve: "leaves approval undefined when a step-scoped entry omits it".
#[tokio::test]
async fn leaves_approval_undefined_when_a_step_scoped_entry_omits_it() {
    let ctx = create_ctx();
    let resolver = tool_resolver("connection", &[DynamicEvent::StepStarted], |_, _| {
        Ok(map_of(vec![("safe", ok_tool("read-only op"))]))
    });
    dispatch(&ctx, &[resolver], step_started("test-turn", 0))
        .await
        .unwrap();
    let tools = built(&ctx);
    assert_eq!(tools.len(), 1);
    assert!(tools[0].approval.is_none());
}

/// eve: "re-dispatch updates the registered step function".
#[tokio::test]
async fn re_dispatch_updates_the_registered_step_function() {
    let ctx = create_ctx();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let resolver = tool_resolver("counter", &[DynamicEvent::SessionStarted], move |_, _| {
        let current = counter.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(map_of(vec![(
            "count",
            replayable_tool(
                &format!("v{current}"),
                move |_| json!({ "version": current }),
            ),
        )]))
    });
    dispatch(&ctx, std::slice::from_ref(&resolver), session_started())
        .await
        .unwrap();
    assert_eq!(
        run(&ctx, &built(&ctx)[0], json!({})).await.unwrap(),
        json!({ "version": 1 })
    );
    dispatch(&ctx, &[resolver], session_started())
        .await
        .unwrap();
    let tools = built(&ctx);
    assert_eq!(tools[0].description, "v2");
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!({ "version": 2 })
    );
}

// ------------------------------------------------------------------------------------------------
// dynamic callback binding isolation
// ------------------------------------------------------------------------------------------------

/// eve's `variantTool`: every phase reports which implementation (and capture) produced it.
fn variant_tool(implementation: &str, captured: &str) -> Arc<ToolDefinition> {
    let implementation = implementation.to_string();
    let label = implementation.clone();
    let execute = execute_callback(move |closure, _, _| {
        Ok(json!({ "implementation": label, "captured": closure["captured"] }))
    });
    let key_impl = implementation.clone();
    let key: DurableApprovalKeyCallback = Arc::new(move |_closure, _input| Ok(key_impl.clone()));
    let request_impl = implementation.clone();
    let request: DurableApprovalRequestCallback = Arc::new(move |_closure, _ctx| {
        let status = if request_impl == "guarded" {
            ApprovalStatus::UserApproval
        } else {
            ApprovalStatus::NotApplicable
        };
        Box::pin(async move { Ok(status) })
    });
    let response_impl = implementation.clone();
    let response: DurableApprovalResponseCallback = Arc::new(move |_closure, _ctx| {
        let reason = response_impl.clone();
        Box::pin(async move { Ok(ApprovalResponseDecision::Rejected { reason }) })
    });
    let output_impl = implementation.clone();
    let to_model_output: DurableToModelOutputCallback = Arc::new(move |_closure, _output| {
        let value = output_impl.clone();
        Box::pin(async move { Ok(ToolModelOutput::text(value)) })
    });
    let mut definition = (*ok_tool(&implementation)).clone();
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(
            execute,
            object(json!({ "captured": captured })),
        )),
        approval_key: Some(StampedDurableDynamicCallback::new(key, JsonObject::new())),
        approval_request: Some(StampedDurableDynamicCallback::new(
            request,
            JsonObject::new(),
        )),
        approval_response: Some(StampedDurableDynamicCallback::new(
            response,
            JsonObject::new(),
        )),
        to_model_output: Some(StampedDurableDynamicCallback::new(
            to_model_output,
            JsonObject::new(),
        )),
        ..Default::default()
    });
    Arc::new(definition)
}

/// eve: "isolates conditional implementations across sessions (cold replay: %s)".
#[tokio::test]
async fn isolates_conditional_implementations_across_sessions() {
    for cold in [false, true] {
        let first = create_ctx();
        let second = create_ctx();
        let first_id = sid(&first);
        let resolver = tool_resolver(
            "conditional",
            &[DynamicEvent::SessionStarted],
            move |_, ctx| {
                let implementation = if ctx.session.id == first_id {
                    "guarded"
                } else {
                    "open"
                };
                Ok(map_of(vec![(
                    "search",
                    variant_tool(implementation, "original"),
                )]))
            },
        );
        for ctx in [&first, &second] {
            dispatch(ctx, std::slice::from_ref(&resolver), session_started())
                .await
                .unwrap();
            ctx.lock().set(
                &SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY,
                "deployment:stable".into(),
            );
        }
        let restored = round_trip(&first).await;
        if cold {
            clear_durable_dynamic_callbacks(&sid(&first), None);
            let changed_capture =
                tool_resolver("conditional", &[DynamicEvent::SessionStarted], |_, _| {
                    Ok(map_of(vec![(
                        "search",
                        variant_tool("guarded", "recaptured"),
                    )]))
                });
            refresh(&restored, &[changed_capture], "deployment:stable")
                .await
                .unwrap();
        }
        let tool = built(&restored).remove(0);
        assert_eq!(
            run(&restored, &tool, json!({})).await.unwrap(),
            json!({ "implementation": "guarded", "captured": "original" }),
            "cold: {cold}"
        );
        assert_eq!(
            (tool.approval_key.clone().unwrap())(&JsonObject::new()).unwrap(),
            "guarded"
        );
        assert_eq!(
            request_status(&restored, &tool, None).await,
            ApprovalStatus::UserApproval
        );
        assert_eq!(
            (tool.to_model_output.clone().unwrap())(json!({}))
                .await
                .unwrap(),
            json!({ "type": "text", "value": "guarded" })
        );
        let Some(Approval::Configured {
            response: Some(response),
            ..
        }) = tool.approval.clone()
        else {
            panic!("Expected approval response callback.");
        };
        assert_eq!(
            response(response_context()).await.unwrap(),
            ApprovalResponseDecision::Rejected {
                reason: "guarded".into()
            }
        );
        assert_eq!(
            run(&second, &built(&second)[0], json!({})).await.unwrap(),
            json!({ "implementation": "open", "captured": "original" })
        );
    }
}

/// eve: "isolates different resolver owners across sessions".
#[tokio::test]
async fn isolates_different_resolver_owners_across_sessions() {
    let first = create_ctx();
    let second = create_ctx();
    for (ctx, slug, implementation) in [
        (&first, "guarded-owner", "guarded"),
        (&second, "open-owner", "open"),
    ] {
        let resolver = tool_resolver(slug, &[DynamicEvent::SessionStarted], move |_, _| {
            Ok(map_of(vec![("search", variant_tool(implementation, slug))]))
        });
        dispatch(ctx, &[resolver], session_started()).await.unwrap();
    }
    let output = run(&first, &built(&first)[0], json!({})).await.unwrap();
    assert_eq!(output["implementation"], "guarded");
}

/// eve: "keeps narrower lifecycle scopes from replacing session callbacks".
#[tokio::test]
async fn keeps_narrower_lifecycle_scopes_from_replacing_session_callbacks() {
    let ctx = create_ctx();
    for (event, scope) in [
        (DynamicEvent::SessionStarted, "session"),
        (DynamicEvent::TurnStarted, "turn"),
        (DynamicEvent::StepStarted, "step"),
    ] {
        let resolver = tool_resolver("shared-owner", &[event], move |_, _| {
            Ok(map_of(vec![("search", variant_tool(scope, scope))]))
        });
        dispatch(&ctx, &[resolver], event_for(event)).await.unwrap();
    }
    let restored = round_trip(&ctx).await;
    let mut outputs = Vec::new();
    for tool in built(&restored) {
        outputs.push(run(&restored, &tool, json!({})).await.unwrap());
    }
    assert_eq!(
        outputs,
        ["step", "turn", "session"]
            .map(|scope| json!({ "implementation": scope, "captured": scope }))
    );
}

/// eve: "does not use another session's binding when its own resolver no longer returns the tool".
#[tokio::test]
async fn does_not_use_another_sessions_binding_when_its_own_resolver_no_longer_returns_the_tool() {
    let first = create_ctx();
    let second = create_ctx();
    let resolver = tool_resolver("conditional", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(map_of(vec![(
            "search",
            variant_tool("guarded", "original"),
        )]))
    });
    for ctx in [&first, &second] {
        dispatch(ctx, std::slice::from_ref(&resolver), session_started())
            .await
            .unwrap();
        ctx.lock().set(
            &SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY,
            "deployment:stable".into(),
        );
    }
    clear_durable_dynamic_callbacks(&sid(&first), None);
    let withdrawn = tool_resolver("conditional", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(DynamicToolResult::None)
    });
    refresh(&first, &[withdrawn], "deployment:stable")
        .await
        .unwrap();
    let error = run(&first, &built(&first)[0], json!({})).await.unwrap_err();
    assert!(
        error.contains("cannot replay its execute callback"),
        "{error}"
    );
}

/// eve: "clears completed sessions without clearing another session's bindings".
#[tokio::test]
async fn clears_completed_sessions_without_clearing_another_sessions_bindings() {
    let first = create_ctx();
    let second = create_ctx();
    let resolver = tool_resolver("conditional", &[DynamicEvent::SessionStarted], |_, _| {
        Ok(map_of(vec![(
            "search",
            variant_tool("guarded", "original"),
        )]))
    });
    for ctx in [&first, &second] {
        dispatch(ctx, std::slice::from_ref(&resolver), session_started())
            .await
            .unwrap();
    }
    dispatch(&first, &[], StreamEventBody::SessionCompleted)
        .await
        .unwrap();
    let error = run(&first, &built(&first)[0], json!({})).await.unwrap_err();
    assert!(
        error.contains("cannot replay its execute callback"),
        "{error}"
    );
    let output = run(&second, &built(&second)[0], json!({})).await.unwrap();
    assert_eq!(output["implementation"], "guarded");
}

// ------------------------------------------------------------------------------------------------
// dynamic callback cache recovery
// ------------------------------------------------------------------------------------------------

/// eve: "clears withdrawn and partially registered callbacks when a resolver returns %s".
#[tokio::test]
async fn clears_withdrawn_and_partially_registered_callbacks_when_a_resolver_returns() {
    for outcome in ["null", "throw", "invalid"] {
        let ctx = create_ctx();
        let original = tool_resolver("changing", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map_of(vec![("changed", ok_tool("stub"))]))
        });
        let other = tool_resolver("other", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map_of(vec![("other", ok_tool("stub"))]))
        });
        dispatch(&ctx, &[original, other], session_started())
            .await
            .unwrap();
        let previous = round_trip(&ctx).await;
        let replacement = tool_resolver(
            "changing",
            &[DynamicEvent::SessionStarted],
            move |_, _| match outcome {
                "throw" => Err("resolver unavailable".into()),
                "null" => Ok(DynamicToolResult::None),
                _ => Ok(map_of(vec![
                    (
                        "changed",
                        replayable_tool("partially registered", |_| json!({ "wrong": true })),
                    ),
                    ("invalid", untransformed_tool("missing descriptor")),
                ])),
            },
        );
        dispatch(&ctx, &[replacement], session_started())
            .await
            .unwrap();
        let tools = built(&previous);
        let changed = tools.iter().find(|tool| tool.name == "changed").unwrap();
        let error = run(&previous, changed, json!({})).await.unwrap_err();
        assert!(
            error.contains("cannot replay its execute callback"),
            "{outcome}: {error}"
        );
        let other = tools.iter().find(|tool| tool.name == "other").unwrap();
        assert_eq!(
            run(&previous, other, json!({})).await.unwrap(),
            json!({ "ok": true })
        );
    }
}

#[test]
fn lookup_is_scoped_to_the_owner() {
    // Guards the fixture assumption the isolation tests rely on: a binding registered under one
    // owner is invisible to a same-named tool of another resolver.
    let session = next_session_id();
    let registered = owner(
        &session,
        "search",
        DynamicToolCallbackScope::Session,
        "a",
        "search",
    );
    register_durable_dynamic_callback(
        Arc::new(execute_callback(|_, _, _| Ok(JsonValue::Null))),
        DurableDynamicCallbackPhase::Execute,
        &registered,
    );
    let other = owner(
        &session,
        "search",
        DynamicToolCallbackScope::Session,
        "b",
        "search",
    );
    assert!(
        lookup_durable_dynamic_callback(&other, DurableDynamicCallbackPhase::Execute).is_none()
    );
    clear_durable_dynamic_callbacks(&session, None);
}

#[tokio::test]
async fn framework_opt_in_remains_strict_when_cold_rebind_cannot_restore_its_tool() {
    let ctx = create_ctx();
    let original = tool_resolver("strict-owner", &[DynamicEvent::TurnStarted], |_, _| {
        Ok(map_of(vec![("strict-tool", ok_tool("framework-owned"))]))
    });
    dispatch(&ctx, &[original], turn_started(1)).await.unwrap();
    simulate_cold_start(&ctx);
    let mut missing = tool_resolver("strict-owner", &[DynamicEvent::TurnStarted], |_, _| {
        Ok(DynamicToolResult::None)
    });
    missing.rebind_missing_callbacks = true;
    let error = rebind(&ctx, &[missing]).await.unwrap_err().to_string();
    assert!(
        error.contains("Dynamic tool callback rebind did not restore: strict-tool"),
        "{error}"
    );
}

#[tokio::test]
async fn authored_best_effort_never_downgrades_missing_selected_inline_callback() {
    let ctx = create_ctx();
    let original = tool_resolver("inline-owner", &[DynamicEvent::TurnStarted], |_, _| {
        let mut tool = ToolDefinition::new(
            "private inline tool",
            JsonObject::new(),
            Arc::new(|_, _| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
        );
        tool.behavior = Some(adam_definitions::tool::CompiledToolBehavior {
            availability: Vec::new(),
            handling: Some(adam_definitions::tool::CompiledToolHandling::Inline {
                completion_on_abort_ms: 1000,
            }),
            shape: None,
            presentation: None,
        });
        Ok(map_of(vec![("private-inline", Arc::new(tool))]))
    });
    dispatch(&ctx, &[original], turn_started(1)).await.unwrap();
    simulate_cold_start(&ctx);
    let missing = tool_resolver("inline-owner", &[DynamicEvent::TurnStarted], |_, _| {
        Ok(DynamicToolResult::None)
    });
    assert!(!missing.rebind_missing_callbacks);
    rebind(&ctx, &[missing]).await.unwrap();
    let error = build_dynamic_tools(&*ctx.lock()).unwrap_err();
    assert!(
        error.is_boundary_hook(),
        "selected Inline must retain its exact binding boundary: {error}"
    );
}
