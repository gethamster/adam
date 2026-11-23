//! eve `execution/session/turn-step.test.ts` (`describe("runProxySubagentEventStep")`),
//! `subagents/auth-proxy.integration.test.ts` (`describe("subagent authorization proxy")`), and
//! `subagents/hitl-proxy.integration.test.ts` (`describe("subagent HITL proxy → Slack-style
//! text-approve regression (Finding #1)")`).
//!
//! eve's step deserializes the context against a mocked bundle; here the context is handed to
//! [`proxy_subagent_event`] already hydrated, with a real minimal compiled bundle, and the
//! session stream is a real run stream on a `MemoryStore`.
//!
//! eve splits `emitProxiedInputRequest` (adapter emission + mode-gated epilogue) out of
//! `runProxySubagentEventStep` (context (de)serialization); `proxy_subagent_event` collapses both
//! into one function, so `turn-step.test.ts`'s
//! "persists adapter-state mutations from the input.requested handler onto the returned
//! serializedContext" below already exercises the same mode-gated persistence
//! `hitl-proxy.integration.test.ts`'s "persists adapter-state mutations across a
//! serialize/deserialize boundary so text replies resolve against the cached batch" checks at
//! eve's lower layer; that eve case's cached-batch text-reply resolution is exercised separately
//! by `hitl_proxy::tests` (`routeDeliverPayload`) and `adam_harness::proxy_input_requests::tests`
//! (multi-child upsert), which is also where
//! `hitl-proxy.integration.test.ts`'s "proxies two descendants' HITL batches through the parent
//! and routes each response back to the matching child" lands.

use super::*;

mod ask_withdrawal;
use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::keys::{
    AUTH_KEY, CONTINUATION_HOOK_TOKENS_KEY, SESSION_ID_KEY, SESSION_KEY, SESSION_TRACE_SEED_KEY,
    Session,
};
use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_protocol::{
    ApprovalCandidateData, ApprovalCandidateOutcome, ApprovalSettledData, ApprovalSettledOutcome,
    AuthorizationCompletedData, AuthorizationOutcome, AuthorizationRequiredData,
    ConnectionAuthorizationChallenge, JsonValue, SessionAuth, SessionTurn,
    SubagentAuthorizationEventHookPayload,
};
use adam_runtime::hook_registry::{RuntimeHookRegistry, create_runtime_hook_registry};
use adam_runtime::runtime_context_keys::{CHANNEL_KEY, CompiledBundle};
use adam_runtime::types::ResolvedHookDefinition;
use adam_session::durable_session_store::create_durable_session_state;
use adam_workflow::{MemoryStore, WorldStore};
use serde_json::json;
use std::collections::BTreeMap;

/// eve's caching adapter: its `input.requested` handler appends to `pendingRequests`.
struct Caching;

impl AdapterBehavior for Caching {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let data = serde_json::to_value(event)?;
            let mut state = ctx.state.lock();
            let mut pending = state
                .get("pendingRequests")
                .and_then(|value| value.as_array().cloned())
                .unwrap_or_default();
            pending.push(json!({
                "requests": data["data"]["requests"],
                "turnId": data["data"]["turnId"],
            }));
            state.insert("pendingRequests".into(), JsonValue::Array(pending));
            Ok(())
        })
    }
}

/// eve's aliasing adapter: its `input.requested` handler selects two continuation aliases.
pub(super) struct Aliasing;

impl AdapterBehavior for Aliasing {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            ctx.session
                .continuation()
                .expect("a continuation")
                .alias("proxy-first")?;
            ctx.session
                .continuation()
                .expect("a continuation")
                .alias("proxy-second")?;
            Ok(())
        })
    }
}

/// eve's `buildSerializedContextForAdapter(adapter, { acceptedForwardedTracePolicy })`.
pub(super) async fn context_for(
    behavior: Arc<dyn AdapterBehavior>,
    accepted_forwarded_trace_policy: bool,
) -> ContextContainer {
    let bundle = crate::test_support::bundle_with(None, None, Default::default()).await;
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle);
    ctx.set(
        &CHANNEL_KEY,
        ChannelAdapter {
            kind: "thread-context".into(),
            state: None,
            behavior,
            upload_policy: None,
            activity_presentation: None,
        },
    );
    if accepted_forwarded_trace_policy {
        ctx.set(
            &SESSION_TRACE_SEED_KEY,
            serde_json::from_value(json!({
                "decision": { "action": "record", "recordInputs": false, "recordOutputs": true },
                "forwardedTracePolicy": {
                    "ceiling": { "recordInputs": false, "recordOutputs": true },
                    "originAudience": "private",
                },
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            }))
            .expect("trace seed"),
        );
    }
    ctx.set(&CONTINUATION_TOKEN_KEY, "http:proxy-test".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "parent-session".to_string());
    ctx
}

/// eve's `rehydrateContext`: rebuilds the context a later step would deserialize, carrying
/// forward the channel adapter's persisted state and the continuation token a prior handler
/// selected. Direct construction (rather than a real serialize/deserialize round trip) sidesteps
/// the bundled-compiled-artifacts scope the generic `BUNDLE_KEY` codec needs, which is unrelated
/// to what this test exercises.
async fn context_continuing(
    behavior: Arc<dyn AdapterBehavior>,
    state: JsonValue,
    continuation_token: &str,
) -> ContextContainer {
    let bundle = crate::test_support::bundle_with(None, None, Default::default()).await;
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle);
    ctx.set(
        &CHANNEL_KEY,
        ChannelAdapter {
            kind: "thread-context".into(),
            state: state.as_object().cloned(),
            behavior,
            upload_policy: None,
            activity_presentation: None,
        },
    );
    ctx.set(&CONTINUATION_TOKEN_KEY, continuation_token.to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "parent-session".to_string());
    ctx
}

/// eve's `buildHookPayload()`.
fn hook_payload() -> HookPayload {
    serde_json::from_value(json!({
        "callId": "call-1",
        "childContinuationToken": "subagent:parent-session:call-1",
        "childSessionId": "child-session",
        "event": {
            "requests": [{
                "action": {
                    "callId": "tool-call-1",
                    "input": {},
                    "kind": "tool-call",
                    "toolName": "dangerous_tool",
                },
                "kind": "tool-approval",
                "options": [
                    { "id": "approve", "label": "Approve" },
                    { "id": "cancel", "label": "Cancel" },
                ],
                "prompt": "Approve?",
                "requestId": "req-1",
            }],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "child-turn",
        },
        "kind": "subagent-input-request",
        "subagentName": "linear",
    }))
    .expect("hook payload")
}

fn parent_state() -> DurableSessionState {
    create_durable_session_state(&HarnessSession {
        continuation_token: "http:proxy-test".into(),
        session_id: "parent-session".into(),
        ..Default::default()
    })
}

async fn written_events(store: &Arc<MemoryStore>) -> usize {
    let mut count = 0;
    for stream in store.list_streams("parent-session").await.expect("streams") {
        let chunks = store
            .stream_chunks("parent-session", &stream, 0, 10_000)
            .await
            .expect("chunks");
        for chunk in chunks.chunks {
            count += String::from_utf8_lossy(&chunk)
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
        }
    }
    count
}

/// eve: "persists adapter-state mutations from the input.requested handler onto the returned
/// serializedContext".
#[tokio::test]
async fn persists_adapter_state_mutations_from_the_input_requested_handler_onto_the_returned_serializedcontext()
 {
    let store = Arc::new(MemoryStore::new());
    let transition = proxy_subagent_event(
        context_for(Arc::new(Caching), true).await,
        &parent_state(),
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &hook_payload(),
        None,
        None,
        true,
    )
    .await
    .expect("proxied");
    let serialized = transition.serialized_context.expect("serialized context");
    let channel = &serialized["eve.channel"];
    assert_eq!(channel["kind"], "thread-context");
    let pending = channel["state"]["pendingRequests"]
        .as_array()
        .expect("pending requests");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["turnId"], "child-turn");
    assert_eq!(pending[0]["requests"][0]["requestId"], "req-1");
    let seed = &serialized["eve.sessionTraceSeed"];
    assert_eq!(
        seed["decision"],
        json!({ "action": "record", "recordInputs": false, "recordOutputs": true })
    );
    assert_eq!(
        seed["forwardedTracePolicy"],
        json!({
            "ceiling": { "recordInputs": false, "recordOutputs": true },
            "originAudience": "private",
        })
    );
    assert!(
        transition
            .session_state
            .expect("session state")
            .has_proxy_input_requests
    );
    // `input.requested`, then the `turn.completed` + `session.waiting` boundary pair.
    assert_eq!(written_events(&store).await, 3);
}

/// eve: "returns every continuation address claimed by the input.requested handler".
#[tokio::test]
async fn returns_every_continuation_address_claimed_by_the_input_requested_handler() {
    let store = Arc::new(MemoryStore::new());
    let transition = proxy_subagent_event(
        context_for(Arc::new(Aliasing), false).await,
        &parent_state(),
        RunWritable::new(store, "parent-session".into(), None),
        &hook_payload(),
        None,
        None,
        true,
    )
    .await
    .expect("proxied");
    assert_eq!(
        transition
            .session_state
            .expect("session state")
            .continuation_token,
        "http:proxy-second"
    );
    let serialized = transition.serialized_context.expect("serialized context");
    assert_eq!(
        serialized[CONTINUATION_TOKEN_KEY.name()],
        json!("http:proxy-second")
    );
    assert_eq!(
        serialized[CONTINUATION_HOOK_TOKENS_KEY.name()],
        json!(["http:proxy-test", "http:proxy-first", "http:proxy-second"])
    );
}

/// eve: "in task mode, skips the `turn.completed` + `session.waiting` boundary so scheduled
/// chains do not fake a wait".
#[tokio::test]
async fn in_task_mode_skips_the_turn_completed_session_waiting_boundary() {
    let store = Arc::new(MemoryStore::new());
    let mut ctx = context_for(Arc::new(Caching), false).await;
    ctx.set(&MODE_KEY, RunMode::Task);
    proxy_subagent_event(
        ctx,
        &parent_state(),
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &hook_payload(),
        None,
        None,
        true,
    )
    .await
    .expect("proxied");
    // Scheduled-task roots must not emit `session.waiting`: a proxied HITL there signals an
    // impending `SUBAGENT_EXECUTION_FAILED`, not a client-facing park.
    assert_eq!(event_types(&store).await, vec!["input.requested"]);
}

// -- `subagents/auth-proxy.integration.test.ts` (`describe("subagent authorization proxy")`) --

/// eve's authorizationAdapter: caches the pending authorization name and aliases the
/// continuation on `authorization.required`; records the settled outcome on
/// `authorization.completed`.
struct AuthorizingAliasing;

impl AdapterBehavior for AuthorizingAliasing {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["authorization.required", "authorization.completed"]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            match event {
                StreamEventBody::AuthorizationRequired(data) => {
                    ctx.state
                        .lock()
                        .insert("pendingName".into(), json!(data.name));
                    ctx.session
                        .continuation()
                        .expect("a continuation")
                        .alias("auth-thread")?;
                }
                StreamEventBody::AuthorizationCompleted(data) => {
                    let mut state = ctx.state.lock();
                    state.remove("pendingName");
                    state.insert("outcome".into(), json!(data.outcome));
                }
                _ => {}
            }
            Ok(())
        })
    }
}

fn authorization_hook_payload(event: adam_protocol::SubagentAuthorizationEvent) -> HookPayload {
    HookPayload::SubagentAuthorizationEvent(SubagentAuthorizationEventHookPayload {
        input_source: None,
        call_id: "call-child".into(),
        child_session_id: "child-session".into(),
        event,
        kind: Default::default(),
        subagent_name: "researcher".into(),
    })
}

async fn event_types(store: &Arc<MemoryStore>) -> Vec<String> {
    let mut types = Vec::new();
    for stream in store.list_streams("parent-session").await.expect("streams") {
        let chunks = store
            .stream_chunks("parent-session", &stream, 0, 10_000)
            .await
            .expect("chunks");
        for chunk in chunks.chunks {
            for line in String::from_utf8_lossy(&chunk).lines() {
                if line.trim().is_empty() {
                    continue;
                }
                let value: JsonValue = serde_json::from_str(line).expect("event json");
                types.push(value["type"].as_str().expect("type field").to_string());
            }
        }
    }
    types
}

/// eve: "preserves approval candidate and settlement events".
#[tokio::test]
async fn preserves_approval_candidate_and_settlement_events() {
    let store = Arc::new(MemoryStore::new());
    let candidate = authorization_hook_payload(
        adam_protocol::SubagentAuthorizationEvent::ApprovalCandidate(ApprovalCandidateData {
            candidate_id: "candidate-1".into(),
            outcome: ApprovalCandidateOutcome::Pending,
            request_id: "approval-1".into(),
            responder_principal_id: "slack:T1:U1".into(),
            reason: None,
            sequence: 0,
            step_index: 1,
            turn_id: "child-turn".into(),
        }),
    );
    let settled = authorization_hook_payload(
        adam_protocol::SubagentAuthorizationEvent::ApprovalSettled(ApprovalSettledData {
            deciding_receipt_id: None,
            outcome: ApprovalSettledOutcome::Approved,
            request_id: "approval-1".into(),
            responder_principal_id: "slack:T1:U1".into(),
            sequence: 0,
            step_index: 2,
            turn_id: "child-turn".into(),
        }),
    );

    proxy_subagent_event(
        context_for(Arc::new(Aliasing), false).await,
        &parent_state(),
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &candidate,
        None,
        None,
        false,
    )
    .await
    .expect("candidate proxied");
    proxy_subagent_event(
        context_for(Arc::new(Aliasing), false).await,
        &parent_state(),
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &settled,
        None,
        None,
        false,
    )
    .await
    .expect("settled proxied");

    // Neither event is `authorization.required`/`authorization.completed`, so neither gets the
    // `turn.completed` + `session.waiting` epilogue pair eve reserves for those two.
    assert_eq!(
        event_types(&store).await,
        vec!["approval.candidate", "approval.settled"]
    );
}

#[tokio::test]
async fn child_settlement_retires_only_its_approval_and_closes_the_parent_visible_id() {
    use adam_harness::proxy_input_requests::{PROXY_INPUT_REQUESTS_KEY, get_proxy_input_requests};
    for task_id in [None, Some("task-1")] {
        for outcome in [
            ApprovalSettledOutcome::Approved,
            ApprovalSettledOutcome::Cancelled,
        ] {
            let request_id = task_id.map_or_else(
                || "approval-1".to_string(),
                |task_id| format!("{task_id}:approval-1"),
            );
            let mut routes = serde_json::Map::new();
            routes.insert(
                request_id.clone(),
                json!({
                    "childContinuationToken": "child-token",
                    "childSessionInbox": { "sessionId": "child-session" },
                    "childRequestId": task_id.map(|_| "approval-1"),
                    "requestOwner": { "callId": "call-child", "childSessionId": "child-session", "turnId": "child-turn" },
                    "kind": "tool-approval", "taskId": task_id,
                }),
            );
            routes.insert(
                "unrelated".into(),
                json!({
                    "childContinuationToken": "other-child", "kind": "tool-approval",
                }),
            );
            let before = create_durable_session_state(&HarnessSession {
                continuation_token: "http:proxy-test".into(),
                session_id: "parent-session".into(),
                state: Some(
                    json!({ PROXY_INPUT_REQUESTS_KEY: routes })
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            });
            let store = Arc::new(MemoryStore::new());
            let candidate = authorization_hook_payload(
                SubagentAuthorizationEvent::ApprovalCandidate(ApprovalCandidateData {
                    candidate_id: "candidate-refused".into(),
                    outcome: ApprovalCandidateOutcome::Rejected,
                    request_id: "approval-1".into(),
                    responder_principal_id: "refused-user".into(),
                    reason: Some("This person cannot approve.".into()),
                    sequence: 0,
                    step_index: 1,
                    turn_id: "child-turn".into(),
                }),
            );
            let refused = proxy_subagent_event(
                context_for(Arc::new(Aliasing), false).await,
                &before,
                RunWritable::new(store.clone(), "parent-session".into(), None),
                &candidate,
                None,
                task_id,
                true,
            )
            .await
            .expect("candidate re-emitted");
            let refused = refused.session_state.expect("durable state");
            assert!(get_proxy_input_requests(refused.session_state()).contains_key(&request_id));
            let settled = authorization_hook_payload(SubagentAuthorizationEvent::ApprovalSettled(
                ApprovalSettledData {
                    outcome,
                    deciding_receipt_id: None,
                    request_id: "approval-1".into(),
                    responder_principal_id: "permitted-user".into(),
                    sequence: 0,
                    step_index: 2,
                    turn_id: "child-turn".into(),
                },
            ));
            let closed = proxy_subagent_event(
                context_for(Arc::new(Aliasing), false).await,
                &refused,
                RunWritable::new(store.clone(), "parent-session".into(), None),
                &settled,
                None,
                task_id,
                true,
            )
            .await
            .expect("settlement re-emitted")
            .session_state
            .expect("durable state");
            let remaining = get_proxy_input_requests(closed.session_state());
            assert!(!remaining.contains_key(&request_id));
            assert!(remaining.contains_key("unrelated"));
            // Task controls were published under the namespaced input.requested id; the
            // definitive event must use that same id to close the channel's controls.
            for stream in store.list_streams("parent-session").await.expect("streams") {
                let chunks = store
                    .stream_chunks("parent-session", &stream, 0, 10_000)
                    .await
                    .expect("chunks");
                for chunk in chunks.chunks {
                    for line in String::from_utf8_lossy(&chunk)
                        .lines()
                        .filter(|line| !line.trim().is_empty())
                    {
                        let event: JsonValue = serde_json::from_str(line).expect("event");
                        assert_eq!(event["data"]["requestId"], request_id);
                    }
                }
            }
        }
    }
}

/// eve: "preserves required/completed events as standalone parent turns".
#[tokio::test]
async fn preserves_required_completed_events_as_standalone_parent_turns() {
    let store = Arc::new(MemoryStore::new());
    let required = authorization_hook_payload(
        adam_protocol::SubagentAuthorizationEvent::AuthorizationRequired(
            AuthorizationRequiredData {
                principal_identity: Some(adam_protocol::AuthorizationPrincipalIdentity {
                    authenticator: "child-auth".into(),
                    issuer: Some("child-issuer".into()),
                    principal_id: "employee:child-owner".into(),
                    principal_type: "user".into(),
                }),
                principal_id: Some("employee:child-owner".into()),
                description: "Authorization required for linear".into(),
                name: "linear".into(),
                sequence: 0,
                step_index: 1,
                turn_id: "child-turn".into(),
                attempt_id: None,
                authorization: Some(ConnectionAuthorizationChallenge {
                    url: Some("https://idp.example/authorize".into()),
                    user_code: None,
                    expires_at: None,
                    instructions: Some("Sign in to continue.".into()),
                    display_name: Some("Linear".into()),
                }),
                candidate_id: None,
                webhook_url: Some(
                    "https://eve.example/connections/linear/callback/child-session%3Aauth".into(),
                ),
            },
        ),
    );

    let required_transition = proxy_subagent_event(
        context_for(Arc::new(AuthorizingAliasing), false).await,
        &parent_state(),
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &required,
        None,
        None,
        false,
    )
    .await
    .expect("required proxied");

    let chunks = store
        .stream_chunks("parent-session", &adam_workflow::stream_name(None), 0, 1)
        .await
        .unwrap();
    let written: JsonValue = serde_json::from_slice(&chunks.chunks[0]).unwrap();
    assert_eq!(
        written["data"]["principalId"],
        json!("employee:child-owner")
    );
    assert_eq!(
        written["data"]["principalIdentity"],
        json!({"authenticator":"child-auth","issuer":"child-issuer","principalId":"employee:child-owner","principalType":"user"})
    );

    let required_session_state = required_transition
        .session_state
        .expect("session state advances");
    assert_eq!(
        required_session_state.continuation_token,
        "http:auth-thread"
    );
    let serialized_required = required_transition
        .serialized_context
        .expect("serialized context");
    assert_eq!(
        serialized_required[CONTINUATION_TOKEN_KEY.name()],
        json!("http:auth-thread")
    );
    assert_eq!(
        serialized_required[CHANNEL_KEY.name()],
        json!({ "kind": "thread-context", "state": { "pendingName": "linear" } })
    );

    let completed = authorization_hook_payload(
        adam_protocol::SubagentAuthorizationEvent::AuthorizationCompleted(
            AuthorizationCompletedData {
                name: "linear".into(),
                outcome: AuthorizationOutcome::Authorized,
                sequence: 0,
                step_index: 2,
                turn_id: "child-turn".into(),
                attempt_id: None,
                authorization: None,
                candidate_id: None,
                reason: None,
            },
        ),
    );
    let rehydrated_ctx = context_continuing(
        Arc::new(AuthorizingAliasing),
        serialized_required[CHANNEL_KEY.name()]["state"].clone(),
        "http:auth-thread",
    )
    .await;
    let completed_transition = proxy_subagent_event(
        rehydrated_ctx,
        &required_session_state,
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &completed,
        None,
        None,
        false,
    )
    .await
    .expect("completed proxied");

    let serialized_completed = completed_transition
        .serialized_context
        .expect("serialized context");
    assert_eq!(
        serialized_completed[CHANNEL_KEY.name()],
        json!({ "kind": "thread-context", "state": { "outcome": "authorized" } })
    );

    assert_eq!(
        event_types(&store).await,
        vec![
            "authorization.required",
            "turn.completed",
            "session.waiting",
            "authorization.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
}

// ---------------------------------------------------------------------------------------------
// eve: "dispatches the parent input hook once after %s channel delivery" (proxied delivery)
// ---------------------------------------------------------------------------------------------

/// eve's `input-hook-parity` adapter: its `input.requested` handler records that the channel ran,
/// so the test can assert it runs before the authored hook registry.
struct InputHookParity {
    order: Mutex<Vec<&'static str>>,
}

impl AdapterBehavior for InputHookParity {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        self.order.lock().push("channel");
        Box::pin(async { Ok(()) })
    }
}

/// The shared bundle with its hook registry replaced (eve's `createRuntimeHookRegistry`).
async fn bundle_with_hook_registry(registry: RuntimeHookRegistry) -> CompiledBundle {
    let base = crate::test_support::bundle_with(None, None, Default::default()).await;
    let root = &base.node;
    let node = adam_runtime::graph::ResolvedRuntimeAgentNode {
        approval: None,
        session_usage_limit: root.session_usage_limit.clone(),
        agent: root.agent.clone(),
        channels: root.channels.clone(),
        hook_registry: registry,
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    };
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph: base.graph.clone(),
            module_map: base.module_map.clone(),
            node_id: base.node_id.clone(),
            node: Arc::new(node),
        },
    )
}

/// The hook subscriber for "dispatches the parent input hook once after %s channel delivery":
/// asserts the parent session identity and the re-emitted event's correlation fields, then
/// records its own call onto the shared order log.
fn input_hook_parity_hook(parity: Arc<InputHookParity>) -> HookHandler {
    Arc::new(move |event, hook_ctx| {
        let parity = parity.clone();
        Box::pin(async move {
            assert_eq!(hook_ctx.session.session().id, "parent-session");
            match &event.body {
                StreamEventBody::InputRequested(data) => {
                    assert_eq!(data.sequence, 0);
                    assert_eq!(data.step_index, 0);
                    assert_eq!(data.turn_id, "child-turn");
                    assert_eq!(data.requests.len(), 1);
                    assert_eq!(data.requests[0].request_id, "req-1");
                }
                other => panic!("expected input.requested, got {other:?}"),
            }
            parity.order.lock().push("hook");
            Ok(())
        })
    })
}

fn input_hook_parity_registry(parity: Arc<InputHookParity>) -> RuntimeHookRegistry {
    let mut events: BTreeMap<HookEventKey, HookHandler> = BTreeMap::new();
    events.insert(
        HookEventKey::Event("input.requested"),
        input_hook_parity_hook(parity),
    );
    create_runtime_hook_registry(&[ResolvedHookDefinition {
        slug: "audit".into(),
        definition: Arc::new(HookDefinition { events }),
        source: ModuleSourceRef::new("hooks/audit.ts", "hooks/audit.ts"),
    }])
}

/// eve's `buildSerializedContextForAdapter(adapter, { hookRegistry })`, hydrated with a virtual
/// `SESSION_KEY` since `proxy_subagent_event` dispatches hooks without a provider scope of its
/// own (unlike the real `turnStep` path, which runs the harness step inside one).
async fn context_for_input_hook_parity(
    parity: Arc<InputHookParity>,
    registry: RuntimeHookRegistry,
) -> ContextContainer {
    let bundle = bundle_with_hook_registry(registry).await;
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle);
    ctx.set(
        &CHANNEL_KEY,
        ChannelAdapter {
            kind: "input-hook-parity".into(),
            state: None,
            behavior: parity,
            upload_policy: None,
            activity_presentation: None,
        },
    );
    ctx.set(&CONTINUATION_TOKEN_KEY, "http:proxy-test".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "parent-session".to_string());
    ctx.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth::default(),
            parent: None,
            session_id: "parent-session".into(),
            turn: SessionTurn {
                id: "child-turn".into(),
                sequence: 0,
            },
        },
    );
    ctx
}

/// eve: "dispatches the parent input hook once after %s channel delivery" (proxied delivery
/// through `runProxySubagentEventStep`). The direct half of this `it.each` is
/// `dispatches_the_parent_input_hook_once_after_direct_channel_delivery` in
/// `adam-session/tests/session_turn_step.rs` — both paths funnel through the same
/// `create_session_event_sink`, so this asserts the guarantee holds for the proxied entry point.
#[tokio::test]
async fn dispatches_the_parent_input_hook_once_after_proxied_channel_delivery() {
    let parity = Arc::new(InputHookParity {
        order: Mutex::new(Vec::new()),
    });
    let container =
        context_for_input_hook_parity(parity.clone(), input_hook_parity_registry(parity.clone()))
            .await;
    let store = Arc::new(MemoryStore::new());
    proxy_subagent_event(
        container,
        &parent_state(),
        RunWritable::new(store, "parent-session".into(), None),
        &hook_payload(),
        None,
        None,
        false,
    )
    .await
    .expect("proxied");
    assert_eq!(*parity.order.lock(), vec!["channel", "hook"]);
}

/// Durable proxy receivers rebuild authored callback metadata from their own seeds; child
/// correlation stays on the forwarded event and the parent's epilogue keeps its original turn.
#[tokio::test]
async fn hydrated_proxy_hooks_preserve_receiving_session_and_epilogue_context() {
    for subscription in ["typed", "wildcard"] {
        for fails in [false, true] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let expected_auth: SessionAuth = serde_json::from_value(json!({
                "current": { "attributes": {}, "authenticator": "oidc",
                    "principalId": "receiver", "principalType": "user" },
                "initiator": { "attributes": {}, "authenticator": "oidc",
                    "principalId": "initiator", "principalType": "user" }
            }))
            .expect("auth seeds");
            let expected_parent: adam_protocol::SessionParent = serde_json::from_value(json!({
                "callId": "ancestor-call", "rootSessionId": "root-session",
                "sessionId": "ancestor-session", "turn": { "id": "ancestor-turn", "sequence": 3 }
            }))
            .expect("parent seed");
            let hook: HookHandler = {
                let calls = calls.clone();
                let auth = expected_auth.clone();
                let parent = expected_parent.clone();
                Arc::new(move |event, hook_ctx| {
                    let calls = calls.clone();
                    let auth = auth.clone();
                    let parent = parent.clone();
                    Box::pin(async move {
                        let session = hook_ctx.session.session();
                        assert_eq!(session.id, "parent-session");
                        assert_eq!(session.auth, auth);
                        assert_eq!(session.parent.as_ref(), Some(&parent));
                        assert_eq!(session.turn.id, "receiving-turn");
                        assert_eq!(session.turn.sequence, 7);
                        let value = serde_json::to_value(&event.body)?;
                        let event_type = value["type"].as_str().expect("event type").to_owned();
                        match &event.body {
                            StreamEventBody::InputRequested(data) => {
                                assert_eq!(data.turn_id, "child-turn");
                                assert_eq!(data.sequence, 0);
                            }
                            StreamEventBody::TurnCompleted(data) => {
                                assert_eq!(data.turn_id, "receiving-turn");
                                assert_eq!(data.sequence, 7);
                            }
                            StreamEventBody::SessionWaiting(data) => {
                                assert_eq!(data.continuation_token, "proxy-test");
                            }
                            other => panic!("unexpected proxy event: {other:?}"),
                        }
                        calls.lock().push(event_type);
                        if fails {
                            return Err(std::io::Error::other("proxy subscriber failed").into());
                        }
                        Ok(())
                    })
                })
            };
            let events = if subscription == "typed" {
                BTreeMap::from([
                    (HookEventKey::Event("input.requested"), hook.clone()),
                    (HookEventKey::Event("turn.completed"), hook.clone()),
                    (HookEventKey::Event("session.waiting"), hook),
                ])
            } else {
                BTreeMap::from([(HookEventKey::Wildcard, hook)])
            };
            let registry = create_runtime_hook_registry(&[ResolvedHookDefinition {
                slug: "proxy-session-audit".into(),
                definition: Arc::new(HookDefinition { events }),
                source: ModuleSourceRef::new("hooks/proxy.ts", "hooks/proxy.ts"),
            }]);
            let mut container = context_for(Arc::new(Caching), false).await;
            container.set(&BUNDLE_KEY, bundle_with_hook_registry(registry).await);
            container.set(&AUTH_KEY, expected_auth.current);
            container.set(
                &adam_context::keys::INITIATOR_AUTH_KEY,
                expected_auth.initiator,
            );
            container.set(&adam_context::keys::PARENT_SESSION_KEY, expected_parent);
            let emission = adam_context::emission_state::HarnessEmissionState {
                session_started: true,
                sequence: 7,
                step_index: 2,
                turn_id: "receiving-turn".into(),
                ..Default::default()
            };
            let state = set_harness_emission_state(
                &HarnessSession {
                    continuation_token: "http:proxy-test".into(),
                    session_id: "parent-session".into(),
                    ..Default::default()
                },
                &emission,
            );
            assert!(container.get(&SESSION_KEY).is_none());
            let container = crate::runtime::hydrate_event_context(container, state.state.as_ref())
                .expect("receiving seeds hydrate");
            let store = Arc::new(MemoryStore::new());
            let result = proxy_subagent_event(
                container,
                &create_durable_session_state(&state),
                RunWritable::new(store.clone(), "parent-session".into(), None),
                &hook_payload(),
                None,
                None,
                true,
            )
            .await;
            if fails {
                let error = result.expect_err("authored error propagates");
                assert!(error.contains("proxy subscriber failed"), "{error}");
                assert_eq!(*calls.lock(), vec!["input.requested"]);
                assert_eq!(written_events(&store).await, 1);
            } else {
                let transition = result.expect("proxy succeeds");
                assert!(
                    !transition
                        .serialized_context
                        .expect("serialized context")
                        .contains_key(SESSION_KEY.name())
                );
                assert_eq!(
                    *calls.lock(),
                    vec!["input.requested", "turn.completed", "session.waiting"]
                );
                assert_eq!(written_events(&store).await, 3);
            }
        }
    }
}

#[test]
fn approval_settlement_cannot_retire_another_child_or_non_approval_route() {
    use adam_harness::proxy_input_requests::PROXY_INPUT_REQUESTS_KEY;
    let payload = authorization_hook_payload(SubagentAuthorizationEvent::ApprovalSettled(
        ApprovalSettledData {
            deciding_receipt_id: None,
            outcome: ApprovalSettledOutcome::Approved,
            request_id: "approval-1".into(),
            responder_principal_id: "user-1".into(),
            sequence: 0,
            step_index: 1,
            turn_id: "child-turn".into(),
        },
    ));
    let HookPayload::SubagentAuthorizationEvent(event) = payload else {
        unreachable!()
    };
    for (kind, child_id) in [
        ("question", "child-session"),
        ("tool-approval", "another-child"),
    ] {
        let session = HarnessSession {
            state: Some(
                json!({ PROXY_INPUT_REQUESTS_KEY: { "approval-1": {
                "kind": kind, "childContinuationToken": "child-token",
                "childSessionInbox": { "sessionId": child_id },
            } } })
                .as_object()
                .unwrap()
                .clone(),
            ),
            ..Default::default()
        };
        let durable = read_durable_session(&create_durable_session_state(&session)).unwrap();
        assert_eq!(
            retire_settled_approval(&durable, &event, None),
            durable.state
        );
    }
}

#[tokio::test]
async fn another_remote_child_cannot_settle_a_colliding_request_even_in_the_same_task() {
    use adam_harness::proxy_input_requests::{PROXY_INPUT_REQUESTS_KEY, get_proxy_input_requests};
    for task_id in [None, Some("task-1")] {
        let request_id =
            task_id.map_or_else(|| "shared".to_owned(), |task| format!("{task}:shared"));
        let before = create_durable_session_state(&HarnessSession {
            continuation_token: "http:proxy-test".into(), session_id: "parent-session".into(),
            state: Some(json!({ PROXY_INPUT_REQUESTS_KEY: { (request_id.clone()): {
                "childContinuationToken": "remote-a-token", "kind": "tool-approval",
                "childRequestId": task_id.map(|_| "shared"), "taskId": task_id,
                "requestOwner": { "callId": "call-a", "childSessionId": "remote-a", "turnId": "turn-a" },
            } } }).as_object().unwrap().clone()),
            ..Default::default()
        });
        let store = Arc::new(MemoryStore::new());
        // Admission accepts several valid children. No local inbox exists on a remote route:
        // the saved child/call/turn must bind the particular prompt and its channel controls.
        for (call, child, turn) in [
            ("call-b", "remote-b", "turn-b"),
            ("call-b", "remote-a", "turn-a"),
            ("call-a", "remote-a", "stale-turn"),
        ] {
            let event =
                HookPayload::SubagentAuthorizationEvent(SubagentAuthorizationEventHookPayload {
                    input_source: None,
                    call_id: call.into(),
                    child_session_id: child.into(),
                    subagent_name: "researcher".into(),
                    kind: Default::default(),
                    event: SubagentAuthorizationEvent::ApprovalSettled(ApprovalSettledData {
                        deciding_receipt_id: None,
                        outcome: ApprovalSettledOutcome::Approved,
                        request_id: "shared".into(),
                        responder_principal_id: "user-1".into(),
                        sequence: 0,
                        step_index: 1,
                        turn_id: turn.into(),
                    }),
                });
            let transition = proxy_subagent_event(
                context_for(Arc::new(Aliasing), false).await,
                &before,
                RunWritable::new(store.clone(), "parent-session".into(), None),
                &event,
                None,
                task_id,
                true,
            )
            .await
            .expect("foreign event ignored");
            assert!(transition.session_state.is_none());
            assert_eq!(
                written_events(&store).await,
                0,
                "foreign settlement must not close channel controls"
            );
        }
        let owned =
            HookPayload::SubagentAuthorizationEvent(SubagentAuthorizationEventHookPayload {
                input_source: None,
                call_id: "call-a".into(),
                child_session_id: "remote-a".into(),
                subagent_name: "researcher".into(),
                kind: Default::default(),
                event: SubagentAuthorizationEvent::ApprovalSettled(ApprovalSettledData {
                    deciding_receipt_id: None,
                    outcome: ApprovalSettledOutcome::Approved,
                    request_id: "shared".into(),
                    responder_principal_id: "user-1".into(),
                    sequence: 0,
                    step_index: 1,
                    turn_id: "turn-a".into(),
                }),
            });
        let closed = proxy_subagent_event(
            context_for(Arc::new(Aliasing), false).await,
            &before,
            RunWritable::new(store.clone(), "parent-session".into(), None),
            &owned,
            None,
            task_id,
            true,
        )
        .await
        .expect("owning child settles")
        .session_state
        .unwrap();
        assert!(!get_proxy_input_requests(closed.session_state()).contains_key(&request_id));
        assert_eq!(written_events(&store).await, 1);
    }
}

struct ObservesNativeHead;
impl AdapterBehavior for ObservesNativeHead {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested", "session.waiting"]
    }
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let head = ctx
                .session
                .next_prompt()?
                .expect("actual pending native child head");
            let mut state = ctx.state.lock();
            state
                .entry("heads")
                .or_insert_with(|| json!([]))
                .as_array_mut()
                .unwrap()
                .push(json!(head.request_id));
            Ok(())
        })
    }
}

#[tokio::test]
async fn actual_proxy_callback_observes_global_head_before_publication_and_after_checkpoint_reopen()
{
    let store = Arc::new(MemoryStore::new());
    let writer = RunWritable::new(store, "parent-session".into(), None);
    let first = proxy_subagent_event(
        context_for(Arc::new(ObservesNativeHead), false).await,
        &parent_state(),
        writer.clone(),
        &hook_payload(),
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let serialized = first.serialized_context.unwrap();
    assert_eq!(
        serialized["eve.channel"]["state"]["heads"],
        json!(["req-1", "req-1"])
    );
    let reopened: DurableSessionState =
        serde_json::from_value(serde_json::to_value(first.session_state.unwrap()).unwrap())
            .unwrap();
    let mut later = hook_payload();
    if let HookPayload::SubagentInputRequest(ref mut request) = later {
        request.call_id = "call-2".into();
        request.child_session_id = "second-child".into();
        request.child_continuation_token = "subagent:parent-session:call-2".into();
        request.event.turn_id = "second-child-turn".into();
        request.event.requests[0].request_id = "req-2".into();
        request.event.requests[0].action.call_id = "second-tool-call".into();
    }
    // This fresh context has no old public prompt view. The native checkpoint alone restores
    // the first child's head before either callback for the second child's event runs.
    let context = context_continuing(
        Arc::new(ObservesNativeHead),
        serialized["eve.channel"]["state"].clone(),
        &reopened.continuation_token,
    )
    .await;
    let next = proxy_subagent_event(context, &reopened, writer, &later, None, None, true)
        .await
        .unwrap();
    assert_eq!(
        next.serialized_context.unwrap()["eve.channel"]["state"]["heads"],
        json!(["req-1", "req-1", "req-1", "req-1"])
    );
    let native = next.session_state.unwrap();
    assert_eq!(
        adam_harness::proxy_input_requests::get_proxy_input_requests(native.session_state()).len(),
        2
    );
}

struct SourceObserver {
    fail_close: bool,
}
impl AdapterBehavior for SourceObserver {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested", "input.resolved"]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            if self.fail_close && matches!(event, StreamEventBody::InputResolved(_)) {
                return Err(adam_channel::adapter::ChannelBoundaryError::new(
                    "replacement publication refused",
                )
                .into());
            }
            ctx.state
                .lock()
                .entry("sources")
                .or_insert_with(|| json!([]))
                .as_array_mut()
                .unwrap()
                .push(json!({"type":event.event_type(),"source":ctx.input_source,"event":event}));
            Ok(())
        })
    }
}

fn source_payload(source: &str, id: &str) -> HookPayload {
    let mut payload = hook_payload();
    if let HookPayload::SubagentInputRequest(request) = &mut payload {
        request.input_source = Some(source.into());
        request.event.requests[0].request_id = id.into();
    }
    payload
}

#[tokio::test]
async fn independent_sources_survive_restore_and_failed_replacement_publication() {
    let store = Arc::new(MemoryStore::new());
    let writer = RunWritable::new(store.clone(), "parent-session".into(), None);
    let first = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &parent_state(),
        writer.clone(),
        &source_payload("alice", "a"),
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let a = first.session_state.unwrap();
    let second = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &a,
        writer.clone(),
        &source_payload("bob", "b"),
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let cold: DurableSessionState =
        serde_json::from_value(serde_json::to_value(second.session_state.unwrap()).unwrap())
            .unwrap();
    let before = adam_harness::proxy_input_requests::get_proxy_input_requests(cold.session_state());
    assert_eq!(before.len(), 2);
    let replacement = source_payload("alice", "a2");
    let failed = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: true }), false).await,
        &cold,
        writer.clone(),
        &replacement,
        None,
        None,
        true,
    )
    .await;
    assert!(failed.is_err());
    assert_eq!(
        adam_harness::proxy_input_requests::get_proxy_input_requests(cold.session_state()),
        before
    );
    let next = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &cold,
        writer,
        &replacement,
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let callbacks = &next.serialized_context.as_ref().unwrap()["eve.channel"]["state"]["sources"];
    assert_eq!(callbacks[0]["type"], "input.resolved");
    assert_eq!(callbacks[1]["type"], "input.requested");
    assert_eq!(callbacks[0]["source"], callbacks[1]["source"]);
    let nested: serde_json::Value =
        serde_json::from_str(callbacks[1]["source"].as_str().unwrap()).unwrap();
    assert_eq!(
        nested,
        json!(["relay", "subagent:parent-session:call-1", "alice"])
    );
    let after = adam_harness::proxy_input_requests::get_proxy_input_requests(
        next.session_state.as_ref().unwrap().session_state(),
    );
    assert!(!after.contains_key("a"));
    assert!(after.contains_key("a2"));
    assert_eq!(after["b"], before["b"]);
}

#[tokio::test]
async fn native_source_resolution_closes_only_its_retained_prompt() {
    let store = Arc::new(MemoryStore::new());
    let writer = RunWritable::new(store.clone(), "parent-session".into(), None);
    let first = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &parent_state(),
        writer.clone(),
        &source_payload("alice", "a"),
        None,
        None,
        true,
    )
    .await
    .unwrap();
    // Feed the actual first-hop publication into an ancestor's retained native route.
    let first_publication =
        &first.serialized_context.as_ref().unwrap()["eve.channel"]["state"]["sources"][0];
    let nested_source = first_publication["source"].as_str().unwrap().to_owned();
    let mut ancestor_request = source_payload(&nested_source, "a");
    if let HookPayload::SubagentInputRequest(request) = &mut ancestor_request {
        request.call_id = "outer-call".into();
        request.child_session_id = "parent-session".into();
        request.child_continuation_token = "outer-child-token".into();
        let StreamEventBody::InputRequested(data) =
            serde_json::from_value(first_publication["event"].clone()).unwrap()
        else {
            panic!("native input publication")
        };
        request.event = adam_protocol::SubagentInputRequestEvent {
            requests: data.requests,
            sequence: data.sequence,
            step_index: data.step_index,
            turn_id: data.turn_id,
        };
    }
    let ancestor_writer =
        RunWritable::new(Arc::new(MemoryStore::new()), "parent-session".into(), None);
    let ancestor = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &parent_state(),
        ancestor_writer.clone(),
        &ancestor_request,
        None,
        None,
        true,
    )
    .await
    .unwrap()
    .session_state
    .unwrap();
    let second = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &first.session_state.unwrap(),
        writer.clone(),
        &source_payload("bob", "b"),
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let retained = second.session_state.unwrap();
    let close = adam_protocol::SubagentAuthorizationEventHookPayload {
        input_source: Some("alice".into()),
        call_id: "call-1".into(),
        child_session_id: "child-session".into(),
        event: SubagentAuthorizationEvent::InputResolved(adam_protocol::InputResolvedData {
            sequence: 0,
            step_index: 0,
            turn_id: "child-turn".into(),
            resolutions: vec![adam_protocol::InputResolution {
                kind: InputRequestKind::ToolApproval,
                request_id: "a".into(),
                outcome: adam_protocol::InputResolutionOutcome::Ignored,
                response: None,
            }],
        }),
        kind: Default::default(),
        subagent_name: "linear".into(),
    };
    for change in ["source", "child", "kind", "approval", "coordinates"] {
        let mut foreign = close.clone();
        match change {
            "source" => foreign.input_source = Some("bob".into()),
            "child" => foreign.child_session_id = "other-child".into(),
            _ => {
                if let SubagentAuthorizationEvent::InputResolved(data) = &mut foreign.event {
                    match change {
                        "kind" => data.resolutions[0].kind = InputRequestKind::Question,
                        "approval" => {
                            data.resolutions[0].outcome =
                                adam_protocol::InputResolutionOutcome::Approved
                        }
                        _ => data.step_index += 1,
                    }
                }
            }
        }
        let ignored = proxy_subagent_event(
            context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
            &retained,
            writer.clone(),
            &HookPayload::SubagentAuthorizationEvent(foreign),
            None,
            None,
            true,
        )
        .await
        .unwrap();
        assert!(ignored.session_state.is_none(), "{change}");
    }
    let closed = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &retained,
        writer.clone(),
        &HookPayload::SubagentAuthorizationEvent(close.clone()),
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let published = &closed.serialized_context.as_ref().unwrap()["eve.channel"]["state"]["sources"];
    assert_eq!(
        published.as_array().unwrap().last().unwrap()["source"],
        serde_json::to_value(
            serde_json::to_string(&json!(["relay", "subagent:parent-session:call-1", "alice"]))
                .unwrap()
        )
        .unwrap()
    );
    let mut ancestor_close = close.clone();
    ancestor_close.call_id = "outer-call".into();
    ancestor_close.child_session_id = "parent-session".into();
    ancestor_close.input_source = Some(nested_source.clone());
    ancestor_close.event = SubagentAuthorizationEvent::try_from(
        serde_json::from_value::<StreamEventBody>(
            published.as_array().unwrap().last().unwrap()["event"].clone(),
        )
        .unwrap(),
    )
    .unwrap();
    let ancestor_close = HookPayload::SubagentAuthorizationEvent(ancestor_close);
    assert!(
        proxy_subagent_event(
            context_for(Arc::new(SourceObserver { fail_close: true }), false).await,
            &ancestor,
            ancestor_writer.clone(),
            &ancestor_close,
            None,
            None,
            true,
        )
        .await
        .is_err()
    );
    assert!(
        adam_harness::proxy_input_requests::get_proxy_input_requests(ancestor.session_state())
            .contains_key("a")
    );
    let ancestor_closed = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &ancestor,
        ancestor_writer,
        &ancestor_close,
        None,
        None,
        true,
    )
    .await
    .unwrap();
    assert!(
        adam_harness::proxy_input_requests::get_proxy_input_requests(
            ancestor_closed
                .session_state
                .as_ref()
                .unwrap()
                .session_state()
        )
        .is_empty()
    );
    assert_eq!(
        ancestor_closed.serialized_context.as_ref().unwrap()["eve.channel"]["state"]["sources"][0]
            ["source"],
        serde_json::to_string(&json!(["relay", "outer-child-token", nested_source])).unwrap()
    );
    let state = closed.session_state.unwrap();
    let routes =
        adam_harness::proxy_input_requests::get_proxy_input_requests(state.session_state());
    assert!(!routes.contains_key("a"));
    assert!(routes.contains_key("b"));
    let duplicate = proxy_subagent_event(
        context_for(Arc::new(SourceObserver { fail_close: false }), false).await,
        &state,
        writer,
        &HookPayload::SubagentAuthorizationEvent(close),
        None,
        None,
        true,
    )
    .await
    .unwrap();
    assert!(duplicate.session_state.is_none());
}
