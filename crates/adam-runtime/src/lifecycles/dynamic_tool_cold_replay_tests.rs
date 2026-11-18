//! Every callback phase restores from its original ordinary evaluation after the live registry
//! is cleared. The memo producer supplies opening observations once; restored callback bodies
//! use fresh process-local services while their closure values keep the accepted snapshot.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::durable_callbacks::clear_durable_dynamic_callbacks;
use adam_context::keys::{SESSION_ID_KEY, SESSION_KEY, STATIC_MODEL_REFERENCE_KEY};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, scoped, share};
use adam_definitions::BoxFuture;
use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalRequest, ApprovalResponse, ApprovalResponseAuth,
    ApprovalResponseContext, ApprovalResponseDecision, ApprovalResponseKind,
    ApprovalResponseSession, ApprovalStatus,
};
use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::tool::{
    DynamicToolResult, ToolDefinition, ToolError, ToolModelOutput, ToolOutcome,
};
use adam_harness::dynamic_tools::{
    DurableApprovalRequestCallback, DurableApprovalResponseCallback, DurableExecuteCallback,
    DurableToModelOutputCallback, build_dynamic_tools,
};
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext};
use parking_lot::Mutex;
use serde_json::json;

use super::{
    EvaluateDynamicToolsInput, RestoreDynamicToolsInput, evaluate_dynamic_tools,
    restore_dynamic_tools,
};
use crate::lifecycles::test_support::{
    model_reference, next_session_id, step_started_data, tool_resolver,
};

fn object(value: JsonValue) -> JsonObject {
    value.as_object().cloned().unwrap()
}

/// eve's `createCtx()`.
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

/// eve's server crash: bindings are gone, durable state (persisted metadata) survives.
fn simulate_cold_start(ctx: &SharedContext) {
    clear_durable_dynamic_callbacks(&sid(ctx), None);
}

fn built(ctx: &SharedContext) -> Vec<adam_harness::execute_tool::HarnessToolDefinition> {
    build_dynamic_tools(&*ctx.lock()).unwrap()
}

fn find<'a>(
    tools: &'a [adam_harness::execute_tool::HarnessToolDefinition],
    name: &str,
) -> &'a adam_harness::execute_tool::HarnessToolDefinition {
    tools
        .iter()
        .find(|tool| tool.name == name)
        .unwrap_or_else(|| panic!("expected a tool named {name}"))
}

async fn run(
    ctx: &SharedContext,
    tool: &adam_harness::execute_tool::HarnessToolDefinition,
    input: JsonValue,
) -> JsonValue {
    let execute = tool.execute.clone().expect("replayed tools always execute");
    let options = ToolExecuteOptions {
        completion_lease: None,
        tool_call_id: "call_1".into(),
        abort: Default::default(),
        messages: Vec::new(),
    };
    match scoped(ctx.clone(), execute(input, options)).await {
        Ok(ToolOutcome::Value(value)) => value,
        Ok(_) => panic!("unexpected non-value tool outcome"),
        Err(error) => panic!("unexpected execute error: {error}"),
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

fn approval_context(ctx: &SharedContext, tool_name: &str) -> ApprovalContext {
    let session = adam_context::build_callback_context_from(&*ctx.lock()).unwrap();
    ApprovalContext {
        evaluation: None,
        session: Arc::new(session),
        abort: Default::default(),
        approved_tools: Default::default(),
        call_id: "call_1".into(),
        tool_input: None,
        tool_name: tool_name.into(),
    }
}

fn response_context() -> ApprovalResponseContext {
    ApprovalResponseContext {
        auth: Arc::new(NoAuth),
        request: ApprovalRequest {
            call_id: "call_1".into(),
            request_id: "request_1".into(),
            principal: Some(requester()),
            tool_input: None,
            tool_name: "tool".into(),
        },
        response: ApprovalResponse {
            decision: ApprovalResponseKind::Approve,
        },
        responder: responder(),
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

fn requester() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {"workspace": "original-workspace"},
        "authenticator": "test", "issuer": "https://original-issuer.test",
        "principalId": "original-requester", "principalType": "user"
    }))
    .unwrap()
}

/// A callback-phase marker: eve's `writeMarker(phase, key, extra)`, kept in memory instead of on
/// disk. `generation` is read live inside the callback body (eve's ambient `process.pid`).
#[derive(Clone, Debug, Default, PartialEq)]
struct Marker {
    generation: usize,
    service_created_in_generation: Option<usize>,
    suffix: Option<usize>,
}

type Markers = Arc<Mutex<BTreeMap<(&'static str, String), Marker>>>;
type Services = Arc<Mutex<BTreeMap<String, usize>>>;

fn record(markers: &Markers, phase: &'static str, key: &str, marker: Marker) {
    markers.lock().insert((phase, key.to_string()), marker);
}

fn marker(markers: &Markers, phase: &'static str, key: &str) -> Marker {
    markers
        .lock()
        .get(&(phase, key.to_string()))
        .cloned()
        .unwrap_or_else(|| panic!("no {phase} marker recorded for {key}"))
}

/// eve's `createDurableMarkerTool(key)`: closes over the resolver-run-time generation (the
/// `EVE_SCHEMA_TEST_SUFFIX` stand-in, baked into the durable closure) and registers `key` in the
/// shared `services` map (eve's module-level `services` Map), stamped with the same generation.
fn durable_marker_tool(
    key: &'static str,
    generation: &Arc<AtomicUsize>,
    captured_generation: usize,
    services: &Services,
    markers: &Markers,
) -> Arc<ToolDefinition> {
    let baked_generation = generation.load(Ordering::SeqCst);
    services.lock().insert(key.to_string(), baked_generation);
    let closure = object(json!({ "suffix": captured_generation }));

    let request: DurableApprovalRequestCallback = {
        let generation = Arc::clone(generation);
        let markers = markers.clone();
        Arc::new(move |_closure, _ctx| {
            record(
                &markers,
                "approval-request",
                key,
                Marker {
                    generation: generation.load(Ordering::SeqCst),
                    ..Default::default()
                },
            );
            Box::pin(async move { Ok(ApprovalStatus::UserApproval) })
        })
    };
    let response: DurableApprovalResponseCallback = {
        let generation = Arc::clone(generation);
        let markers = markers.clone();
        Arc::new(move |_closure, ctx| {
            assert_eq!(ctx.request.principal, Some(requester()));
            assert_eq!(ctx.responder, responder());
            record(
                &markers,
                "approval-response",
                key,
                Marker {
                    generation: generation.load(Ordering::SeqCst),
                    ..Default::default()
                },
            );
            Box::pin(async move { Ok(ApprovalResponseDecision::Allowed) })
        })
    };
    let execute: DurableExecuteCallback = {
        let generation = Arc::clone(generation);
        let services = services.clone();
        let markers = markers.clone();
        Arc::new(move |closure, _input, _ctx| {
            let generation = Arc::clone(&generation);
            let services = services.clone();
            let markers = markers.clone();
            Box::pin(async move {
                let Some(service_generation) = services.lock().get(key).copied() else {
                    return Err(ToolError::message(format!(
                        "Missing live marker service for {key}."
                    )));
                };
                let suffix = closure["suffix"].as_u64().map(|value| value as usize);
                let live_generation = generation.load(Ordering::SeqCst);
                record(
                    &markers,
                    "execute",
                    key,
                    Marker {
                        generation: live_generation,
                        service_created_in_generation: Some(service_generation),
                        suffix,
                    },
                );
                Ok(ToolOutcome::Value(json!({
                    "key": key,
                    "rawSecret": format!("raw-secret-{key}"),
                    "suffix": suffix,
                })))
            })
        })
    };
    let to_model_output: DurableToModelOutputCallback = {
        let generation = Arc::clone(generation);
        let markers = markers.clone();
        Arc::new(move |_closure, _output| {
            record(
                &markers,
                "projection",
                key,
                Marker {
                    generation: generation.load(Ordering::SeqCst),
                    ..Default::default()
                },
            );
            Box::pin(async move { Ok(ToolModelOutput::text(format!("projected-{key}"))) })
        })
    };

    let mut definition = ToolDefinition::new(
        format!("Durable marker tool {key}."),
        object(json!({ "type": "object" })),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.approval = Some(Approval::Configured {
        request: Arc::new(|_ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
        response: Some(Arc::new(|_ctx| {
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        approval_request: Some(StampedDurableDynamicCallback::new(request, closure.clone())),
        approval_response: Some(StampedDurableDynamicCallback::new(
            response,
            closure.clone(),
        )),
        execute: Some(StampedDurableDynamicCallback::new(execute, closure)),
        to_model_output: Some(StampedDurableDynamicCallback::new(
            to_model_output,
            JsonObject::new(),
        )),
        ..Default::default()
    });
    Arc::new(definition)
}

/// eve: "resumes every callback phase from an imported factory in a fresh process".
#[tokio::test]
async fn restores_every_callback_phase_from_saved_evaluation_after_live_registry_loss() {
    let ctx = create_ctx();
    let generation = Arc::new(AtomicUsize::new(1));
    let services: Services = Arc::new(Mutex::new(BTreeMap::new()));
    let markers: Markers = Arc::new(Mutex::new(BTreeMap::new()));
    let resolver_runs: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));

    let producers = Arc::new(AtomicUsize::new(0));
    let resolver = {
        let generation = Arc::clone(&generation);
        let services = services.clone();
        let markers = markers.clone();
        let resolver_runs = Arc::clone(&resolver_runs);
        let producers = producers.clone();
        let mut resolver = tool_resolver("durable_dynamic", |_| Ok(DynamicToolResult::None));
        resolver.definition = Arc::new(DynamicDefinition::new(Arc::new(move |ctx| {
            let generation = generation.clone();
            let services = services.clone();
            let markers = markers.clone();
            let resolver_runs = resolver_runs.clone();
            let producers = producers.clone();
            Box::pin(async move {
                resolver_runs.lock().push(generation.load(Ordering::SeqCst));
                let observed = generation.clone();
                let captured = ctx
                    .memo
                    .get_or_init(json!(["generation", ctx.session.id]), move |_| async move {
                        producers.fetch_add(1, Ordering::SeqCst);
                        Ok(json!(observed.load(Ordering::SeqCst)))
                    })
                    .await?
                    .as_u64()
                    .unwrap() as usize;
                Ok(DynamicToolResult::Map(BTreeMap::from([
                    (
                        "guarded_marker".into(),
                        durable_marker_tool("guarded", &generation, captured, &services, &markers),
                    ),
                    (
                        "companion_marker".into(),
                        durable_marker_tool(
                            "companion",
                            &generation,
                            captured,
                            &services,
                            &markers,
                        ),
                    ),
                ])))
            })
        })));
        resolver
    };
    evaluate_dynamic_tools(EvaluateDynamicToolsInput {
        ctx: &ctx,
        resolvers: std::slice::from_ref(&resolver),
        step: &step_started_data("test-turn", 0),
        messages: &[],
        channel_kind: None,
    })
    .await
    .unwrap();
    assert_eq!(
        *resolver_runs.lock(),
        vec![1],
        "one ordinary evaluation at opening"
    );
    assert_eq!(producers.load(Ordering::SeqCst), 1);

    // "Call tools in parallel: guarded_marker, companion_marker": both approval requests fire
    // before the crash.
    let tools = built(&ctx);
    for name in ["guarded_marker", "companion_marker"] {
        let tool = find(&tools, name);
        let approval = tool.approval.as_ref().expect("replayed approval");
        approval.request_policy()(approval_context(&ctx, name))
            .await
            .unwrap();
    }
    let first_request_generation = marker(&markers, "approval-request", "guarded").generation;
    assert_eq!(first_request_generation, 1);

    // The crashed server released its state record; the new process starts with a changed
    // environment (eve's `EVE_SCHEMA_TEST_SUFFIX: ":changed"`).
    generation.store(2, Ordering::SeqCst);
    simulate_cold_start(&ctx);
    restore_dynamic_tools(RestoreDynamicToolsInput {
        ctx: &ctx,
        resolvers: std::slice::from_ref(&resolver),
    })
    .await
    .unwrap();
    assert_eq!(
        *resolver_runs.lock(),
        vec![1, 2, 2],
        "each missing accepted entry restores its own saved evaluation"
    );
    assert_eq!(
        producers.load(Ordering::SeqCst),
        1,
        "restoration never reruns the memo producer"
    );

    let resumed = built(&ctx);
    for name in ["guarded_marker", "companion_marker"] {
        let tool = find(&resumed, name);
        let Some(Approval::Configured {
            response: Some(response),
            ..
        }) = tool.approval.clone()
        else {
            panic!("expected a configured response policy for {name}");
        };
        response(response_context()).await.unwrap();
        run(&ctx, tool, json!({})).await;
        (tool.to_model_output.clone().unwrap())(JsonValue::Null)
            .await
            .unwrap();
    }

    for key in ["guarded", "companion"] {
        let response = marker(&markers, "approval-response", key);
        let execute = marker(&markers, "execute", key);
        let projection = marker(&markers, "projection", key);

        assert_ne!(
            response.generation, first_request_generation,
            "{key}: response ran in the fresh process"
        );
        assert_eq!(
            execute.generation, response.generation,
            "{key}: execute ran in the same fresh process as the response"
        );
        assert_eq!(
            execute.service_created_in_generation,
            Some(execute.generation),
            "{key}: the marker service was (re)created in the same restart cycle as execute"
        );
        assert_eq!(
            execute.suffix,
            Some(1),
            "{key}: execute still reads the pre-restart closure"
        );
        assert_eq!(
            projection.generation, execute.generation,
            "{key}: projection ran in the same fresh process as execute"
        );
    }
}
