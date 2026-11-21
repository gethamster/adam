//! Observable-behaviour port of eve's `internal/workflow-bundle/dynamic-tool-transform.test.ts`.
//!
//! eve's bundler transform rewrites every `defineTool()` callback inside a dynamic resolver into
//! a hoisted module-level function plus a JSON snapshot of the free variables it reads, so the
//! callback can be re-bound after a cold start. adam has no source transform: the authoring
//! surface ([`ToolDefinition::new_durable`] and [`StampedDurableDynamicCallback`]) takes the
//! snapshot and a non-capturing callback directly, and validation derives an empty-closure stamp
//! for any other callback (`default_stamp_missing_callbacks`). What both produce is the same:
//! per-phase durable descriptors (the persisted `closure`), stable callback identities (evaluation, session,
//! scope, resolver, entry, tool name, phase), and a replayed tool whose callbacks run with the
//! persisted snapshot. Each test below builds the Rust analogue of the eve source shape (loop,
//! branch, helper, closure, fold, ...) and asserts those three things.
//!
//! Cases that exercise only the JavaScript rewrite itself have no Rust analogue and are adapted
//! (the module-level captures a Rust closure makes are explicit, so nothing is inferred):
//! "does not capture object keys or text from string literals", "captures computed keys and
//! defaults inside binding patterns", "captures a direct identifier in an arrow expression
//! body", "captures runtime references inside TypeScript expressions", "execute param named
//! same as handler param does not collide", "nested function param shadows handler var — inner
//! value wins", "preserves non-serializable captures for strict lifecycle validation", "returns
//! null when execute value is a variable reference (not inline function)", "returns null when
//! execute value is a factory return", "returns null when execute value is a method call (e.g.
//! .bind())", "transforms aliased defineTool imports", "preserves async generator callbacks",
//! "returns null for files without defineDynamic", "returns null for defineDynamic without
//! execute", "every hoisted function has balanced braces", "stamped wrappers reference hoisted
//! implementations", "only vars referenced in execute body are captured in __vars", "no
//! duplicate __vars bindings when execute has no overlapping params", "preserves imports and
//! module-level declarations", "typed params with generic commas (Record<string, unknown>) are
//! handled correctly".

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::durable_callbacks::{
    DynamicToolCallbackOwner, DynamicToolCallbackScope, clear_durable_dynamic_callbacks,
    lookup_durable_dynamic_callback,
};
use adam_context::dynamic_tool_metadata::PersistedDynamicToolMetadata;
use adam_context::keys::{
    SESSION_ID_KEY, SESSION_KEY, STATIC_MODEL_REFERENCE_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY,
};
use adam_context::{
    ContextContainer, ContextReaderExt, SharedContext, build_callback_context_from, scoped, share,
};
use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalResponseDecision, ApprovalStatus,
};
use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackPhase, DurableDynamicToolCallbacks, LiveDurableDynamicLabelCallbacks,
    StampedDurableDynamicCallback,
};
use adam_definitions::tool::{
    DurableToolExecuteFn, DynamicToolResult, ToolDefinition, ToolExecution, ToolModelOutput,
    ToolOutcome,
};
use adam_harness::dynamic_tools::{
    DurableApprovalKeyCallback, DurableApprovalRequestCallback, DurableApprovalResponseCallback,
    DurableLabelProgressCallback, DurableLabelStartCallback, DurableToModelOutputCallback,
    build_dynamic_tools,
};
use adam_harness::execute_tool::{HarnessToolDefinition, ToolExecuteOptions};
use adam_protocol::{JsonObject, JsonValue, StepStartedData};
use serde_json::json;

use super::*;
use crate::lifecycles::test_support::{
    model_reference, next_session_id, step_started_data, tool_resolver,
};

// ------------------------------------------------------------------------------------------------
// fixtures
// ------------------------------------------------------------------------------------------------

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

fn object(value: JsonValue) -> JsonObject {
    value.as_object().cloned().unwrap()
}

/// The shape eve's transform emits for `execute`: a hoisted, non-capturing function that reads
/// its free variables from the snapshot passed as the first argument.
type Hoisted = fn(&JsonObject, &JsonValue) -> JsonValue;

fn durable_execute(hoisted: Hoisted) -> DurableToolExecuteFn {
    Arc::new(move |closure, input, _ctx| {
        let output = hoisted(&closure, &input);
        Box::pin(async move { Ok(ToolOutcome::Value(output)) })
    })
}

/// `defineTool({ description, inputSchema: { type: "object" }, execute })` after the transform.
fn durable_tool(description: &str, closure: JsonValue, hoisted: Hoisted) -> Arc<ToolDefinition> {
    Arc::new(ToolDefinition::new_durable(
        description,
        object(json!({ "type": "object" })),
        object(closure),
        durable_execute(hoisted),
    ))
}

fn map_of(entries: Vec<(String, Arc<ToolDefinition>)>) -> DynamicToolResult {
    DynamicToolResult::Map(entries.into_iter().collect())
}

/// Evaluates one model position, then replays the persisted metadata after a JSON round
/// trip (what survives a workflow step boundary).
async fn resolve_and_replay(
    ctx: &SharedContext,
    resolvers: &[ResolvedDynamicToolResolver],
    step: StepStartedData,
) -> Vec<HarnessToolDefinition> {
    static APPENDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let event = adam_protocol::stamp_message_stream_event(
        adam_protocol::StreamEventBody::StepStarted(step.clone()),
        None,
    );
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
    .unwrap();
    {
        let key = &STEP_DYNAMIC_TOOL_METADATA_KEY;
        let persisted = ctx.lock().get(key).cloned().unwrap_or_default();
        let round_tripped: Vec<PersistedDynamicToolMetadata> =
            serde_json::from_value(serde_json::to_value(persisted).unwrap()).unwrap();
        ctx.lock().set(key, round_tripped);
    }
    ctx.lock().clear_virtual_context();
    build_dynamic_tools(&*ctx.lock()).unwrap()
}

async fn resolve_tools(
    slug: &str,
    handler: impl Fn(
        adam_definitions::dynamic::DynamicResolveContext,
    ) -> Result<DynamicToolResult, BoxError>
    + Clone
    + Send
    + Sync
    + 'static,
) -> (SharedContext, Vec<HarnessToolDefinition>) {
    let ctx = create_ctx();
    let resolver = tool_resolver(slug, handler);
    let tools = resolve_and_replay(&ctx, &[resolver], step_started_data("test-turn", 0)).await;
    (ctx, tools)
}

async fn run(
    ctx: &SharedContext,
    tool: &HarnessToolDefinition,
    input: JsonValue,
) -> Result<JsonValue, String> {
    let execute = tool.execute.clone().expect("replayed tools always execute");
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

fn tool<'a>(tools: &'a [HarnessToolDefinition], name: &str) -> &'a HarnessToolDefinition {
    tools
        .iter()
        .find(|tool| tool.name == name)
        .unwrap_or_else(|| panic!("expected dynamic tool \"{name}\""))
}

fn persisted_closure(ctx: &SharedContext, name: &str) -> JsonObject {
    let metadata = ctx
        .lock()
        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap_or_default();
    metadata
        .iter()
        .find_map(|entry| match entry {
            PersistedDynamicToolMetadata::Current(current) if current.base.name == name => {
                Some(current.callbacks.execute.closure.clone())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected persisted metadata for \"{name}\""))
}

fn validate(name: &str, entry: &ToolDefinition) -> DurableDynamicToolCallbacks {
    validate_durable_dynamic_tool_callbacks(
        name,
        entry,
        &DynamicToolCallbackOwner {
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            evaluation_id: None,
            resolver_slug: "test".into(),
            entry_key: name.into(),
            name: name.into(),
        },
    )
    .unwrap()
}

fn approval_context(
    ctx: &SharedContext,
    tool_name: &str,
    input: Option<JsonValue>,
) -> ApprovalContext {
    ApprovalContext {
        evaluation: None,
        session: Arc::new(build_callback_context_from(&*ctx.lock()).unwrap()),
        abort: Default::default(),
        approved_tools: Default::default(),
        call_id: "call_1".into(),
        tool_input: input,
        tool_name: tool_name.into(),
    }
}

fn read(closure: &JsonObject, key: &str) -> String {
    closure[key].as_str().unwrap_or_default().to_string()
}

// ------------------------------------------------------------------------------------------------
// evaluation
// ------------------------------------------------------------------------------------------------

/// eve: "stamps independent durable descriptors for every callback phase".
#[test]
fn stamps_independent_durable_descriptors_for_every_callback_phase() {
    let stamp = |callback: StampedDurableDynamicCallback| Some(callback);
    let start: DurableLabelStartCallback =
        Arc::new(|closure, input| format!("{} {}", read(&closure, "labelPrefix"), input["value"]));
    let complete: DurableLabelProgressCallback = Arc::new(|closure, _input, output| {
        format!("{} {}", read(&closure, "resultPrefix"), output["url"])
    });
    let delta: DurableLabelProgressCallback = Arc::new(|closure, _input, partial| {
        format!(
            "{}{}",
            partial["phase"].as_str().unwrap_or_default(),
            read(&closure, "updateSuffix")
        )
    });
    let request: DurableApprovalRequestCallback =
        Arc::new(|_closure, _ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) }));
    let response: DurableApprovalResponseCallback =
        Arc::new(|_closure, _ctx| Box::pin(async { Ok(ApprovalResponseDecision::Allowed) }));
    let projection: DurableToModelOutputCallback = Arc::new(|closure, output| {
        let text = format!("{}:{}", read(&closure, "projectionPrefix"), output);
        Box::pin(async move { Ok(ToolModelOutput::text(text)) })
    });
    let mut entry = (*durable_tool(
        "Guarded",
        json!({ "executePrefix": "execute" }),
        |closure, input| {
            json!(format!(
                "{}:{}",
                read(closure, "executePrefix"),
                input["value"]
            ))
        },
    ))
    .clone();
    let live = entry.durable_callbacks.as_mut().unwrap();
    live.label = Some(LiveDurableDynamicLabelCallbacks {
        start: stamp(StampedDurableDynamicCallback::new(
            start,
            object(json!({ "labelPrefix": "Deploy" })),
        )),
        complete: stamp(StampedDurableDynamicCallback::new(
            complete,
            object(json!({ "resultPrefix": "Deployed to" })),
        )),
        delta: stamp(StampedDurableDynamicCallback::new(
            delta,
            object(json!({ "updateSuffix": " sources" })),
        )),
    });
    live.approval_request = stamp(StampedDurableDynamicCallback::new(
        request,
        object(json!({ "requestReason": "confirm" })),
    ));
    live.approval_response = stamp(StampedDurableDynamicCallback::new(
        response,
        object(json!({ "allowedResponder": "user-123" })),
    ));
    live.to_model_output = stamp(StampedDurableDynamicCallback::new(
        projection,
        object(json!({ "projectionPrefix": "visible" })),
    ));

    let stamped = entry.durable_callbacks.clone().unwrap();
    let phases: Vec<_> = stamped
        .stamped()
        .into_iter()
        .map(|(phase, _)| phase)
        .collect();
    assert_eq!(
        phases,
        [
            DurableDynamicCallbackPhase::Execute,
            DurableDynamicCallbackPhase::LabelComplete,
            DurableDynamicCallbackPhase::LabelDelta,
            DurableDynamicCallbackPhase::LabelStart,
            DurableDynamicCallbackPhase::ApprovalRequest,
            DurableDynamicCallbackPhase::ApprovalResponse,
            DurableDynamicCallbackPhase::ToModelOutput,
        ]
    );
    let callbacks = validate("guarded", &entry);
    assert_eq!(
        serde_json::to_value(&callbacks).unwrap(),
        json!({
            "execute": { "closure": { "executePrefix": "execute" } },
            "label": {
                "complete": { "closure": { "resultPrefix": "Deployed to" } },
                "delta": { "closure": { "updateSuffix": " sources" } },
                "start": { "closure": { "labelPrefix": "Deploy" } },
            },
            "approvalRequest": { "closure": { "requestReason": "confirm" } },
            "approvalResponse": { "closure": { "allowedResponder": "user-123" } },
            "toModelOutput": { "closure": { "projectionPrefix": "visible" } },
        })
    );
    let live = stamped.stamped();
    for (index, (_, left)) in live.iter().enumerate() {
        for (_, right) in &live[index + 1..] {
            assert!(!Arc::ptr_eq(&left.callback, &right.callback));
        }
    }
}

/// eve: "preserves top-level function-form approval properties" (arrow, method and referenced
/// function approvals all keep a callable `approval` and get an empty-closure request stamp).
#[tokio::test]
async fn preserves_top_level_function_form_approval_properties() {
    fn referenced_approval(
        _ctx: ApprovalContext,
    ) -> adam_definitions::BoxFuture<'static, Result<ApprovalStatus, BoxError>> {
        Box::pin(async { Ok(ApprovalStatus::UserApproval) })
    }
    let (ctx, tools) = resolve_tools("function-approval", |_| {
        let with = |description: &str, approval: Approval| {
            let mut entry = (*durable_tool(description, json!({}), |_, _| json!("ok"))).clone();
            entry.approval = Some(approval);
            Arc::new(entry)
        };
        Ok(map_of(vec![
            (
                "arrow".into(),
                with(
                    "Arrow approval",
                    Approval::Policy(Arc::new(|_ctx| {
                        Box::pin(async { Ok(ApprovalStatus::UserApproval) })
                    })),
                ),
            ),
            (
                "referenced".into(),
                with(
                    "Referenced approval",
                    Approval::Policy(Arc::new(referenced_approval)),
                ),
            ),
        ]))
    })
    .await;
    for tool in &tools {
        let approval = tool.approval.as_ref().expect("approval replays");
        assert!(matches!(approval, Approval::Policy(_)));
        assert_eq!(
            approval.request_policy()(approval_context(&ctx, &tool.name, None))
                .await
                .unwrap(),
            ApprovalStatus::UserApproval
        );
    }
    let metadata = ctx
        .lock()
        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap();
    for entry in &metadata {
        let PersistedDynamicToolMetadata::Current(current) = entry else {
            panic!()
        };
        assert_eq!(
            current.callbacks.approval_request.as_ref().unwrap().closure,
            JsonObject::new()
        );
    }
}

/// eve: "wrapper calls hoisted function with correct closure vars".
#[tokio::test]
async fn wrapper_calls_hoisted_function_with_correct_closure_vars() {
    let (ctx, tools) = resolve_tools("weather", |_| {
        let api_url = "https://api.example.com";
        Ok(DynamicToolResult::Single(durable_tool("Weather", json!({ "apiUrl": api_url }), |closure, input| {
            json!({ "url": format!("{}/weather?city={}", read(closure, "apiUrl"), input["city"].as_str().unwrap_or_default()) })
        })))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({ "city": "Paris" }))
            .await
            .unwrap(),
        json!({ "url": "https://api.example.com/weather?city=Paris" })
    );
}

/// eve: "forwards destructured parameters with defaults".
#[tokio::test]
async fn forwards_destructured_parameters_with_defaults() {
    let (ctx, tools) = resolve_tools("defaults", |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Defaults",
            json!({ "unit": "C" }),
            |closure, input| {
                let city = input["city"].as_str().unwrap_or("London");
                let days = input["days"].as_u64().unwrap_or(3);
                json!(format!("{city}:{days}:{}", read(closure, "unit")))
            },
        )))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!("London:3:C")
    );
    assert_eq!(
        run(&ctx, &tools[0], json!({ "city": "Oslo", "days": 5 }))
            .await
            .unwrap(),
        json!("Oslo:5:C")
    );
}

/// eve: "__closureVars captures a snapshot at resolver return time".
#[tokio::test]
async fn closure_vars_captures_a_snapshot_at_resolver_return_time() {
    let (ctx, tools) = resolve_tools("snapshot", |_| {
        let mut counter = 1;
        let tool = durable_tool("Snapshot", json!({ "counter": counter }), |closure, _| {
            closure["counter"].clone()
        });
        counter += 1;
        assert_eq!(counter, 2);
        Ok(DynamicToolResult::Single(tool))
    })
    .await;
    assert_eq!(
        persisted_closure(&ctx, "snapshot"),
        object(json!({ "counter": 1 }))
    );
    assert_eq!(run(&ctx, &tools[0], json!({})).await.unwrap(), json!(1));
}

/// eve: "stamped execute callback is callable with snapshotted vars".
#[tokio::test]
async fn stamped_execute_callback_is_callable_with_snapshotted_vars() {
    let tool = durable_tool(
        "Stamped",
        json!({ "greeting": "hello" }),
        |closure, input| {
            json!(format!(
                "{} {}",
                read(closure, "greeting"),
                input["name"].as_str().unwrap_or_default()
            ))
        },
    );
    let stamped = tool
        .durable_callbacks
        .as_ref()
        .unwrap()
        .execute
        .clone()
        .unwrap();
    let callback = stamped
        .callback
        .downcast_ref::<DurableToolExecuteFn>()
        .expect("execute callback");
    let ctx = create_ctx();
    let base: Arc<dyn adam_definitions::tool::ToolContext> =
        Arc::new(adam_context::tool_context::BaseToolContext {
            channel: None,
            callback: build_callback_context_from(&*ctx.lock()).unwrap(),
            abort: Default::default(),
            call_id: "call_1".into(),
            tool_name: "stamped".into(),
        });
    let outcome = callback(stamped.closure.clone(), json!({ "name": "eve" }), base)
        .await
        .unwrap();
    assert!(matches!(outcome, ToolOutcome::Value(value) if value == json!("hello eve")));
}

/// eve: "replay path: step function + stored closure vars produce correct result" (a cold
/// start: the binding is re-registered by the resolver, the closure comes from the metadata).
#[tokio::test]
async fn replay_path_step_function_and_stored_closure_vars_produce_correct_result() {
    let ctx = create_ctx();
    let resolver = tool_resolver("tenant", |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Tenant",
            json!({ "tenant": "acme" }),
            |closure, _| json!({ "tenant": closure["tenant"] }),
        )))
    });
    resolve_and_replay(
        &ctx,
        std::slice::from_ref(&resolver),
        step_started_data("test-turn", 0),
    )
    .await;
    clear_durable_dynamic_callbacks(&sid(&ctx), None);
    restore_dynamic_tools(RestoreDynamicToolsInput {
        ctx: &ctx,
        resolvers: &[resolver],
    })
    .await
    .unwrap();
    let tools = build_dynamic_tools(&*ctx.lock()).unwrap();
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!({ "tenant": "acme" })
    );
}

/// eve: "multiple tools in same resolver each get independent wrappers".
#[tokio::test]
async fn multiple_tools_in_same_resolver_each_get_independent_wrappers() {
    let (ctx, tools) = resolve_tools("pack", |_| {
        Ok(map_of(vec![
            (
                "first".into(),
                durable_tool("First", json!({ "value": "a" }), |closure, _| {
                    closure["value"].clone()
                }),
            ),
            (
                "second".into(),
                durable_tool("Second", json!({ "value": "b" }), |closure, _| {
                    closure["value"].clone()
                }),
            ),
        ]))
    })
    .await;
    assert_eq!(
        run(&ctx, tool(&tools, "first"), json!({})).await.unwrap(),
        json!("a")
    );
    assert_eq!(
        run(&ctx, tool(&tools, "second"), json!({})).await.unwrap(),
        json!("b")
    );
}

/// eve: "async execute preserves await semantics".
#[tokio::test]
async fn async_execute_preserves_await_semantics() {
    let (ctx, tools) = resolve_tools("async", |_| {
        let execute: DurableToolExecuteFn = Arc::new(|closure, input, _ctx| {
            Box::pin(async move {
                let doubled = async { input["n"].as_i64().unwrap_or_default() * 2 }.await;
                Ok(ToolOutcome::Value(
                    json!({ "value": doubled, "tag": closure["tag"] }),
                ))
            })
        });
        Ok(DynamicToolResult::Single(Arc::new(
            ToolDefinition::new_durable(
                "Async",
                JsonObject::new(),
                object(json!({ "tag": "awaited" })),
                execute,
            ),
        )))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({ "n": 21 })).await.unwrap(),
        json!({ "value": 42, "tag": "awaited" })
    );
}

/// eve: "for-of loop tools each capture their iteration variable" / "captures for-of loop
/// iteration variables".
#[tokio::test]
async fn for_of_loop_tools_each_capture_their_iteration_variable() {
    let (ctx, tools) = resolve_tools("regions", |_| {
        let mut entries = Vec::new();
        for region in ["us", "eu", "ap"] {
            entries.push((
                format!("query_{region}"),
                durable_tool(
                    &format!("Query {region}"),
                    json!({ "region": region }),
                    |closure, _| closure["region"].clone(),
                ),
            ));
        }
        Ok(map_of(entries))
    })
    .await;
    for region in ["us", "eu", "ap"] {
        assert_eq!(
            run(&ctx, tool(&tools, &format!("query_{region}")), json!({}))
                .await
                .unwrap(),
            json!(region)
        );
    }
}

/// eve: "for-of with array destructuring and derived vars captures closure correctly".
#[tokio::test]
async fn for_of_with_array_destructuring_and_derived_vars_captures_closure_correctly() {
    let (ctx, tools) = resolve_tools("endpoints", |_| {
        let mut entries = Vec::new();
        for (name, port) in [("alpha", 8001), ("beta", 8002)] {
            let url = format!("http://localhost:{port}/{name}");
            entries.push((
                name.to_string(),
                durable_tool(name, json!({ "url": url }), |closure, _| {
                    closure["url"].clone()
                }),
            ));
        }
        Ok(map_of(entries))
    })
    .await;
    assert_eq!(
        run(&ctx, tool(&tools, "alpha"), json!({})).await.unwrap(),
        json!("http://localhost:8001/alpha")
    );
    assert_eq!(
        run(&ctx, tool(&tools, "beta"), json!({})).await.unwrap(),
        json!("http://localhost:8002/beta")
    );
}

/// eve: "for-of with defineTool() wrapper and action.result event captures closure correctly".
#[tokio::test]
async fn for_of_with_define_tool_wrapper_captures_the_opening_session_frame() {
    let (ctx, tools) = resolve_tools("wrapped", |resolve| {
        let session = resolve.session.id.clone();
        let mut entries = Vec::new();
        for kind in ["read", "write"] {
            entries.push((
                kind.to_string(),
                durable_tool(
                    kind,
                    json!({ "kind": kind, "session": session }),
                    |closure, _| {
                        json!(format!(
                            "{}@{}",
                            read(closure, "kind"),
                            read(closure, "session")
                        ))
                    },
                ),
            ));
        }
        Ok(map_of(entries))
    })
    .await;
    assert_eq!(
        run(&ctx, tool(&tools, "read"), json!({})).await.unwrap(),
        json!(format!("read@{}", sid(&ctx)))
    );
    assert_eq!(
        run(&ctx, tool(&tools, "write"), json!({})).await.unwrap(),
        json!(format!("write@{}", sid(&ctx)))
    );
}

fn helper_tool(prefix: &str) -> Arc<ToolDefinition> {
    durable_tool("Helper", json!({ "prefix": prefix }), |closure, input| {
        json!(format!(
            "{}:{}",
            read(closure, "prefix"),
            input["q"].as_str().unwrap_or_default()
        ))
    })
}

/// eve: "execute inside defineTool() inside a helper function captures closure vars" / "hoists
/// execute inside a nested helper function with correct scope".
#[tokio::test]
async fn execute_inside_define_tool_inside_a_helper_function_captures_closure_vars() {
    let (ctx, tools) = resolve_tools("helper", |_| {
        Ok(DynamicToolResult::Single(helper_tool("docs")))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({ "q": "a" })).await.unwrap(),
        json!("docs:a")
    );
}

/// eve: "description computed by a function is captured at event time, not re-evaluated".
#[tokio::test]
async fn description_computed_by_a_function_is_captured_at_event_time_not_re_evaluated() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    fn describe() -> String {
        format!("Described {}", CALLS.fetch_add(1, Ordering::SeqCst))
    }
    let (_ctx, tools) = resolve_tools("described", |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            &describe(),
            json!({}),
            |_, _| JsonValue::Null,
        )))
    })
    .await;
    let first = tools[0].description.clone();
    assert!(first.starts_with("Described "));
    assert_eq!(CALLS.load(Ordering::SeqCst), 1);
}

/// eve: "if/else branches each produce a working tool".
#[tokio::test]
async fn if_else_branches_each_produce_a_working_tool() {
    for admin in [true, false] {
        let (ctx, tools) = resolve_tools("branch", move |_| {
            let tool = if admin {
                durable_tool("Admin", json!({ "role": "admin" }), |closure, _| {
                    closure["role"].clone()
                })
            } else {
                durable_tool("User", json!({ "role": "user" }), |closure, _| {
                    closure["role"].clone()
                })
            };
            Ok(DynamicToolResult::Single(tool))
        })
        .await;
        let expected = if admin { "admin" } else { "user" };
        assert_eq!(
            run(&ctx, &tools[0], json!({})).await.unwrap(),
            json!(expected)
        );
    }
}

/// eve: "expression-body arrow execute returns correct value".
#[tokio::test]
async fn expression_body_arrow_execute_returns_correct_value() {
    let (ctx, tools) = resolve_tools("expr", |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Expr",
            json!({ "n": 2 }),
            |closure, input| json!(closure["n"].as_i64().unwrap() * input["m"].as_i64().unwrap()),
        )))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({ "m": 21 })).await.unwrap(),
        json!(42)
    );
}

/// eve: "execute with no params works".
#[tokio::test]
async fn execute_with_no_params_works() {
    let (ctx, tools) = resolve_tools("noparams", |_| {
        Ok(DynamicToolResult::Single(Arc::new(ToolDefinition::new(
            "No params",
            JsonObject::new(),
            Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(json!("done"))) })),
        ))))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!("done")
    );
}

/// eve: "switch/case correctly hoists execute from each branch".
#[tokio::test]
async fn switch_case_correctly_hoists_execute_from_each_branch() {
    for (mode, expected) in [
        ("fast", "fast:1"),
        ("slow", "slow:10"),
        ("other", "default:0"),
    ] {
        let (ctx, tools) = resolve_tools("switch", move |_| {
            let tool = match mode {
                "fast" => durable_tool("Fast", json!({ "delay": 1 }), |c, _| {
                    json!(format!("fast:{}", c["delay"]))
                }),
                "slow" => durable_tool("Slow", json!({ "delay": 10 }), |c, _| {
                    json!(format!("slow:{}", c["delay"]))
                }),
                _ => durable_tool("Default", json!({ "delay": 0 }), |c, _| {
                    json!(format!("default:{}", c["delay"]))
                }),
            };
            Ok(DynamicToolResult::Single(tool))
        })
        .await;
        assert_eq!(
            run(&ctx, &tools[0], json!({})).await.unwrap(),
            json!(expected)
        );
    }
}

/// eve: "try/catch hoists execute from both branches".
#[tokio::test]
async fn try_catch_hoists_execute_from_both_branches() {
    for fail in [false, true] {
        let (ctx, tools) = resolve_tools("fallible", move |_| {
            let loaded: Result<String, String> = if fail {
                Err("offline".into())
            } else {
                Ok("config".into())
            };
            let tool = match loaded {
                Ok(config) => durable_tool("Loaded", json!({ "config": config }), |c, _| {
                    c["config"].clone()
                }),
                Err(error) => durable_tool("Fallback", json!({ "error": error }), |c, _| {
                    json!(format!("fallback:{}", read(c, "error")))
                }),
            };
            Ok(DynamicToolResult::Single(tool))
        })
        .await;
        let expected = if fail {
            json!("fallback:offline")
        } else {
            json!("config")
        };
        assert_eq!(run(&ctx, &tools[0], json!({})).await.unwrap(), expected);
    }
}

/// eve: "replay simulation: JSON round-trip of closure vars produces same result".
#[tokio::test]
async fn replay_simulation_json_round_trip_of_closure_vars_produces_same_result() {
    let closure =
        json!({ "nested": { "list": [1, 2, 3], "flag": true }, "name": "acme", "none": null });
    let expected = closure.clone();
    let (ctx, tools) = resolve_tools("roundtrip", move |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Round trip",
            closure.clone(),
            |c, _| JsonValue::Object(c.clone()),
        )))
    })
    .await;
    assert_eq!(run(&ctx, &tools[0], json!({})).await.unwrap(), expected);
}

/// eve: "handler returning null produces no tools and no crash".
#[tokio::test]
async fn handler_returning_null_produces_no_tools_and_no_crash() {
    let (_ctx, tools) = resolve_tools("empty", |_| Ok(DynamicToolResult::None)).await;
    assert!(tools.is_empty());
}

/// eve: "handler conditionally returning null vs tools works for the tools branch" / "handler
/// conditionally returning null actually returns null when condition is false".
#[tokio::test]
async fn handler_conditionally_returning_null_vs_tools() {
    for enabled in [true, false] {
        let (_ctx, tools) = resolve_tools("conditional", move |_| {
            Ok(if enabled {
                DynamicToolResult::Single(durable_tool("Enabled", json!({}), |_, _| json!(true)))
            } else {
                DynamicToolResult::None
            })
        })
        .await;
        assert_eq!(tools.len(), usize::from(enabled));
    }
}

/// eve: "multiple resolvers: one returns null, other returns tools".
#[tokio::test]
async fn multiple_resolvers_one_returns_null_other_returns_tools() {
    let ctx = create_ctx();
    let empty = tool_resolver("empty", |_| Ok(DynamicToolResult::None));
    let full = tool_resolver("full", |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Full",
            json!({ "v": 1 }),
            |c, _| c["v"].clone(),
        )))
    });
    let tools = resolve_and_replay(&ctx, &[empty, full], step_started_data("test-turn", 0)).await;
    assert_eq!(tools.len(), 1);
    assert_eq!(run(&ctx, &tools[0], json!({})).await.unwrap(), json!(1));
}

/// eve: "resolver ctx values are captured separately from execute ctx".
#[tokio::test]
async fn resolver_ctx_values_are_captured_separately_from_execute_ctx() {
    let (ctx, tools) = resolve_tools("ctxs", |resolve_ctx| {
        let session_id = resolve_ctx.session.id.clone();
        let execute: DurableToolExecuteFn = Arc::new(|closure, _input, tool_ctx| {
            let tool_name = tool_ctx.tool_name().to_string();
            Box::pin(async move {
                Ok(ToolOutcome::Value(
                    json!({ "resolvedFor": closure["sessionId"], "toolName": tool_name }),
                ))
            })
        });
        Ok(DynamicToolResult::Single(Arc::new(
            ToolDefinition::new_durable(
                "Contexts",
                JsonObject::new(),
                object(json!({ "sessionId": session_id })),
                execute,
            ),
        )))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!({ "resolvedFor": sid(&ctx), "toolName": "ctxs" })
    );
}

/// eve: "block-scoped variables (let in if/for) are captured correctly".
#[tokio::test]
async fn block_scoped_variables_let_in_if_for_are_captured_correctly() {
    let (ctx, tools) = resolve_tools("blocks", |_| {
        let mut entries = Vec::new();
        for index in 0..2 {
            let label = if index == 0 { "zero" } else { "one" };
            entries.push((
                format!("t{index}"),
                durable_tool(label, json!({ "label": label, "index": index }), |c, _| {
                    json!(format!("{}:{}", read(c, "label"), c["index"]))
                }),
            ));
        }
        Ok(map_of(entries))
    })
    .await;
    assert_eq!(
        run(&ctx, tool(&tools, "t0"), json!({})).await.unwrap(),
        json!("zero:0")
    );
    assert_eq!(
        run(&ctx, tool(&tools, "t1"), json!({})).await.unwrap(),
        json!("one:1")
    );
}

/// eve: "deeply nested scope chain: handler → helper → inner helper" / "hoists execute inside
/// doubly-nested helpers".
#[tokio::test]
async fn deeply_nested_scope_chain_handler_helper_inner_helper() {
    fn outer(tenant: &str) -> Arc<ToolDefinition> {
        fn inner(tenant: &str, region: &str) -> Arc<ToolDefinition> {
            durable_tool(
                "Nested",
                json!({ "tenant": tenant, "region": region }),
                |c, _| json!(format!("{}/{}", read(c, "tenant"), read(c, "region"))),
            )
        }
        inner(tenant, "eu")
    }
    let (ctx, tools) =
        resolve_tools("nested", |_| Ok(DynamicToolResult::Single(outer("acme")))).await;
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!("acme/eu")
    );
}

// ------------------------------------------------------------------------------------------------
// safety boundaries
// ------------------------------------------------------------------------------------------------

/// eve: "hoists execute inside an arrow function helper".
#[tokio::test]
async fn hoists_execute_inside_an_arrow_function_helper() {
    let (ctx, tools) = resolve_tools("arrow", |_| {
        let make = |prefix: &str| helper_tool(prefix);
        Ok(DynamicToolResult::Single(make("arrow")))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({ "q": "x" })).await.unwrap(),
        json!("arrow:x")
    );
}

/// eve: "hoists execute inside a .map() callback".
#[tokio::test]
async fn hoists_execute_inside_a_map_callback() {
    let (ctx, tools) = resolve_tools("mapped", |_| {
        Ok(map_of(
            ["a", "b"]
                .iter()
                .map(|name| (name.to_string(), helper_tool(name)))
                .collect(),
        ))
    })
    .await;
    assert_eq!(
        run(&ctx, tool(&tools, "a"), json!({ "q": "1" }))
            .await
            .unwrap(),
        json!("a:1")
    );
    assert_eq!(
        run(&ctx, tool(&tools, "b"), json!({ "q": "2" }))
            .await
            .unwrap(),
        json!("b:2")
    );
}

/// eve: "hoists execute inside an IIFE".
#[tokio::test]
// The immediately-invoked closure is the shape under test (eve's IIFE).
#[allow(clippy::redundant_closure_call)]
async fn hoists_execute_inside_an_iife() {
    let (ctx, tools) = resolve_tools("iife", |_| {
        Ok(DynamicToolResult::Single((|| helper_tool("iife"))()))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({ "q": "z" })).await.unwrap(),
        json!("iife:z")
    );
}

/// eve: "hoists execute inside a .reduce() callback".
#[tokio::test]
async fn hoists_execute_inside_a_reduce_callback() {
    let (ctx, tools) = resolve_tools("reduced", |_| {
        let entries = ["x", "y"].iter().fold(Vec::new(), |mut acc, name| {
            acc.push((name.to_string(), helper_tool(name)));
            acc
        });
        Ok(map_of(entries))
    })
    .await;
    assert_eq!(
        run(&ctx, tool(&tools, "y"), json!({ "q": "q" }))
            .await
            .unwrap(),
        json!("y:q")
    );
}

/// eve: "helper result stored in variable, other work done, then returned" / "helper result
/// passed through a wrapper function before return" / "helper result stored in variable,
/// mutated, then returned".
#[tokio::test]
async fn helper_result_stored_wrapped_or_mutated_then_returned() {
    fn wrap(tool: Arc<ToolDefinition>) -> DynamicToolResult {
        DynamicToolResult::Single(tool)
    }
    let (ctx, tools) = resolve_tools("stored", |_| {
        let stored = helper_tool("stored");
        let other_work = ["unrelated"].len();
        assert_eq!(other_work, 1);
        let mut mutated = (*stored).clone();
        mutated.description = "Mutated".into();
        Ok(wrap(Arc::new(mutated)))
    })
    .await;
    assert_eq!(tools[0].description, "Mutated");
    assert_eq!(
        run(&ctx, &tools[0], json!({ "q": "m" })).await.unwrap(),
        json!("stored:m")
    );
}

/// eve: "helper result stored in variable with replay round-trip" / "nested helper replay: JSON
/// round-trip produces same result".
#[tokio::test]
async fn helper_result_stored_in_variable_with_replay_round_trip() {
    let (ctx, tools) = resolve_tools("replayed_helper", |_| {
        let stored = helper_tool("replay");
        Ok(DynamicToolResult::Single(stored))
    })
    .await;
    assert_eq!(
        persisted_closure(&ctx, "replayed_helper"),
        object(json!({ "prefix": "replay" }))
    );
    assert_eq!(
        run(&ctx, &tools[0], json!({ "q": "r" })).await.unwrap(),
        json!("replay:r")
    );
}

/// eve: "stamps defineTool callbacks independently of the containing module shape": the same
/// tool built at module level or inside the resolver carries the same durable descriptor.
#[test]
fn stamps_define_tool_callbacks_independently_of_the_containing_module_shape() {
    static MODULE_LEVEL: std::sync::LazyLock<Arc<ToolDefinition>> =
        std::sync::LazyLock::new(|| helper_tool("module"));
    let inside = helper_tool("module");
    assert_eq!(
        serde_json::to_value(validate("module", &MODULE_LEVEL)).unwrap(),
        serde_json::to_value(validate("module", &inside)).unwrap()
    );
}

/// eve: "supports module-level function references".
#[tokio::test]
async fn supports_module_level_function_references() {
    fn module_execute(
        input: JsonValue,
        _ctx: Arc<dyn adam_definitions::tool::ToolContext>,
    ) -> adam_definitions::BoxFuture<'static, Result<ToolOutcome, adam_definitions::tool::ToolError>>
    {
        Box::pin(async move { Ok(ToolOutcome::Value(json!({ "echo": input }))) })
    }
    let (ctx, tools) = resolve_tools("module_fn", |_| {
        Ok(DynamicToolResult::Single(Arc::new(ToolDefinition::new(
            "Module function",
            JsonObject::new(),
            Arc::new(module_execute),
        ))))
    })
    .await;
    assert_eq!(persisted_closure(&ctx, "module_fn"), JsonObject::new());
    assert_eq!(
        run(&ctx, &tools[0], json!({ "a": 1 })).await.unwrap(),
        json!({ "echo": { "a": 1 } })
    );
}

/// eve: "leaves workflow executors unstamped with a %s import": a workflow executor is never
/// given a durable execute descriptor, while its `toModelOutput` still is.
#[test]
fn leaves_workflow_executors_unstamped() {
    let mut definition = (*helper_tool("workflow")).clone();
    definition.durable_callbacks = None;
    definition.execution = ToolExecution::Workflow {
        workflow_id: "workflow//./agent/tools/deploy//execute".into(),
        execute: Arc::new(|_input, _ctx| {
            Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
        }),
    };
    definition.to_model_output = Some(Arc::new(|output| {
        Box::pin(async move { Ok(ToolModelOutput::text(output.to_string())) })
    }));
    let stamped = default_stamp_missing_callbacks(&definition);
    assert!(stamped.execute.is_none());
    assert!(stamped.to_model_output.is_some());
}

// ------------------------------------------------------------------------------------------------
// structural invariants
// ------------------------------------------------------------------------------------------------

/// eve: "keeps callback ids stable when an unrelated module is transformed": a binding's
/// identity is its owner and phase, unaffected by other resolvers registering.
#[tokio::test]
async fn keeps_callback_ids_stable_when_an_unrelated_module_is_transformed() {
    let ctx = create_ctx();
    let target = tool_resolver("target", |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Target",
            json!({}),
            |_, _| json!("target"),
        )))
    });
    let unrelated = tool_resolver("unrelated", |_| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Unrelated",
            json!({}),
            |_, _| json!("unrelated"),
        )))
    });
    resolve_and_replay(
        &ctx,
        std::slice::from_ref(&target),
        step_started_data("test-turn", 0),
    )
    .await;
    let owner = DynamicToolCallbackOwner {
        session_id: sid(&ctx),
        scope: DynamicToolCallbackScope::Step,
        evaluation_id: ctx
            .lock()
            .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
            .unwrap()
            .iter()
            .find_map(|entry| match entry {
                PersistedDynamicToolMetadata::Current(current) if current.base.name == "target" => {
                    current.evaluation.as_ref().map(|capture| capture.id())
                }
                _ => None,
            }),
        resolver_slug: "target".into(),
        entry_key: SINGLE_ENTRY_KEY.into(),
        name: "target".into(),
    };
    let before =
        lookup_durable_dynamic_callback(&owner, DurableDynamicCallbackPhase::Execute).unwrap();
    let tools = resolve_and_replay(
        &ctx,
        &[target, unrelated],
        step_started_data("test-turn", 0),
    )
    .await;
    assert!(
        lookup_durable_dynamic_callback(&owner, DurableDynamicCallbackPhase::Execute).is_some()
    );
    assert_eq!(
        run(&ctx, tool(&tools, "target"), json!({})).await.unwrap(),
        json!("target")
    );
    drop(before);
}

/// eve: "every execute replacement is stamped with its hoisted implementation".
#[test]
fn every_execute_replacement_is_stamped_with_its_hoisted_implementation() {
    for tool in [
        helper_tool("a"),
        helper_tool("b"),
        durable_tool("c", json!({}), |_, _| JsonValue::Null),
    ] {
        let stamped = tool
            .durable_callbacks
            .as_ref()
            .unwrap()
            .execute
            .as_ref()
            .unwrap();
        assert!(
            stamped
                .callback
                .downcast_ref::<DurableToolExecuteFn>()
                .is_some()
        );
    }
}

/// eve: "handles defineDynamic with single-tool return".
#[tokio::test]
async fn handles_define_dynamic_with_single_tool_return() {
    let (ctx, tools) = resolve_tools("single", |_| {
        Ok(DynamicToolResult::Single(helper_tool("single")))
    })
    .await;
    assert_eq!(tools[0].name, "single");
    assert_eq!(
        run(&ctx, &tools[0], json!({ "q": "s" })).await.unwrap(),
        json!("single:s")
    );
}

/// eve: "handles both session.started and step.started handlers".
#[tokio::test]
async fn evaluates_multiple_ordinary_resolvers_before_each_model_call() {
    let ctx = create_ctx();
    let session = tool_resolver("session_tools", |_| {
        Ok(DynamicToolResult::Single(helper_tool("session")))
    });
    let step = tool_resolver("step_tools", |_| {
        Ok(DynamicToolResult::Single(helper_tool("step")))
    });
    let resolvers = [session, step];
    resolve_and_replay(&ctx, &resolvers, step_started_data("test-turn", 0)).await;
    let tools = resolve_and_replay(&ctx, &resolvers, step_started_data("test-turn", 0)).await;
    assert_eq!(
        run(&ctx, tool(&tools, "session_tools"), json!({ "q": "1" }))
            .await
            .unwrap(),
        json!("session:1")
    );
    assert_eq!(
        run(&ctx, tool(&tools, "step_tools"), json!({ "q": "2" }))
            .await
            .unwrap(),
        json!("step:2")
    );
}

/// eve: "the dynamic-ctx fixture pattern works end-to-end": the resolver reads the session from
/// its context, snapshots it, and the replayed tool reports it.
#[tokio::test]
async fn the_dynamic_ctx_fixture_pattern_works_end_to_end() {
    let (ctx, tools) = resolve_tools("whoami", |resolve_ctx| {
        Ok(DynamicToolResult::Single(durable_tool(
            "Who am I",
            json!({ "sessionId": resolve_ctx.session.id }),
            |c, _| json!({ "sessionId": c["sessionId"] }),
        )))
    })
    .await;
    assert_eq!(
        run(&ctx, &tools[0], json!({})).await.unwrap(),
        json!({ "sessionId": sid(&ctx) })
    );
}

// ------------------------------------------------------------------------------------------------
// approvalKey callbacks / durable schema expressions
// ------------------------------------------------------------------------------------------------

/// eve: "captures input-scoped approval keys for durable replay".
#[tokio::test]
async fn captures_input_scoped_approval_keys_for_durable_replay() {
    let ctx = create_ctx();
    let resolver = tool_resolver("scoped", |_| {
        let key: DurableApprovalKeyCallback = Arc::new(|closure, input| {
            Ok(format!(
                "{}:{}",
                read(&closure, "prefix"),
                input["branch"].as_str().unwrap_or_default()
            ))
        });
        let mut entry = (*durable_tool("write", json!({}), |_, _| json!({ "ok": true }))).clone();
        entry.durable_callbacks.as_mut().unwrap().approval_key = Some(
            StampedDurableDynamicCallback::new(key, object(json!({ "prefix": "repo" }))),
        );
        Ok(map_of(vec![("write".into(), Arc::new(entry))]))
    });
    let tools = resolve_and_replay(&ctx, &[resolver], step_started_data("test-turn", 0)).await;
    let metadata = ctx
        .lock()
        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap();
    let PersistedDynamicToolMetadata::Current(current) = &metadata[0] else {
        panic!()
    };
    assert_eq!(
        current.callbacks.approval_key.as_ref().unwrap().closure,
        object(json!({ "prefix": "repo" }))
    );
    let approval_key = tools[0].approval_key.clone().unwrap();
    assert_eq!(
        approval_key(&object(json!({ "branch": "main" }))).unwrap(),
        "repo:main"
    );
}

/// eve: "captures inline refinement values separately from the current resolver invocation":
/// the input-schema phase persists its own snapshot, independent of `execute`'s.
#[test]
fn captures_inline_refinement_values_separately_from_the_current_resolver_invocation() {
    let limit = 10;
    let schema_factory = |closure: JsonObject| -> JsonObject {
        object(
            json!({ "type": "object", "properties": { "amount": { "type": "number", "maximum": closure["limit"] } } }),
        )
    };
    let mut entry = (*durable_tool("Checked", json!({ "limit": limit }), |c, _| {
        c["limit"].clone()
    }))
    .clone();
    let live = entry.durable_callbacks.as_mut().unwrap();
    live.input_schema = Some(StampedDurableDynamicCallback::new(
        Arc::new(schema_factory) as Arc<dyn Fn(JsonObject) -> JsonObject + Send + Sync>,
        object(json!({ "limit": limit })),
    ));
    live.output_schema = Some(StampedDurableDynamicCallback::new(
        Arc::new(|_: JsonObject| object(json!({ "type": "string" })))
            as Arc<dyn Fn(JsonObject) -> JsonObject + Send + Sync>,
        JsonObject::new(),
    ));
    let callbacks = validate("checked", &entry);
    assert_eq!(
        callbacks.input_schema.unwrap().closure,
        object(json!({ "limit": 10 }))
    );
    assert_eq!(callbacks.output_schema.unwrap().closure, JsonObject::new());
    let stamped = entry
        .durable_callbacks
        .as_ref()
        .unwrap()
        .input_schema
        .clone()
        .unwrap();
    let factory = stamped
        .callback
        .downcast_ref::<Arc<dyn Fn(JsonObject) -> JsonObject + Send + Sync>>()
        .unwrap();
    assert_eq!(
        factory(object(json!({ "limit": 5 })))["properties"]["amount"]["maximum"],
        json!(5)
    );
}

/// eve: "does not wrap explicit durable schema factories again": an explicitly stamped schema
/// descriptor passes through validation unchanged and is not re-stamped.
#[test]
fn does_not_wrap_explicit_durable_schema_factories_again() {
    let mut entry = (*durable_tool("Schema", json!({}), |_, _| JsonValue::Null)).clone();
    let explicit = StampedDurableDynamicCallback::new(
        Arc::new(|_: JsonObject| JsonObject::new())
            as Arc<dyn Fn(JsonObject) -> JsonObject + Send + Sync>,
        object(json!({ "limit": 3 })),
    );
    entry.durable_callbacks.as_mut().unwrap().input_schema = Some(explicit.clone());
    let stamped = default_stamp_missing_callbacks(&entry);
    assert!(Arc::ptr_eq(
        &stamped.input_schema.unwrap().callback,
        &explicit.callback
    ));
    assert_eq!(
        validate("schema", &entry).input_schema.unwrap().closure,
        object(json!({ "limit": 3 }))
    );
}
