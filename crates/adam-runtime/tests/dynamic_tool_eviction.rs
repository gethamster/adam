//! eve `context/dynamic-tool-lifecycle.test.ts`: "handles eviction of %s bindings without
//! calling another session's implementation".
//!
//! The case fills the process-wide durable-callback registry past its 1,024-session capacity,
//! which would evict the bindings of unrelated tests running concurrently in the library test
//! binary, so it lives in its own test binary for current per-model Step owners.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::durable_callbacks::{
    DynamicToolCallbackOwner, DynamicToolCallbackScope, clear_durable_dynamic_callbacks,
    register_durable_dynamic_callback,
};
use adam_context::keys::{
    RuntimeModelReference, SESSION_ID_KEY, SESSION_KEY, STATIC_MODEL_REFERENCE_KEY,
};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, scoped, share};
use adam_definitions::agent::StaticModel;
use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackPhase, LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{DynamicToolResult, ToolDefinition, ToolOutcome};
use adam_harness::dynamic_tools::{DurableExecuteCallback, build_dynamic_tools};
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_protocol::{JsonObject, JsonValue, StepStartedData};
use adam_runtime::lifecycles::dynamic_tool_lifecycle::{
    EvaluateDynamicToolsInput, RestoreDynamicToolsInput, evaluate_dynamic_tools,
    restore_dynamic_tools,
};
use adam_runtime::types::ResolvedDynamicToolResolver;
use serde_json::json;

fn create_ctx(session_id: &str) -> SharedContext {
    let mut container = ContextContainer::default();
    container.set(&SESSION_ID_KEY, session_id.to_string());
    container.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(RuntimeModelReference {
            model: CompiledRuntimeModelReference {
                id: "test/model".into(),
                routing: StaticModel::Id("test/model".into()).routing(),
                context_window_tokens: Some(128_000),
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            },
            reasoning: None,
        }),
    );
    container.set(
        &SESSION_KEY,
        adam_context::keys::Session {
            auth: serde_json::from_value(json!({ "current": null, "initiator": null })).unwrap(),
            parent: None,
            session_id: session_id.to_string(),
            turn: adam_protocol::SessionTurn {
                id: "test-turn".into(),
                sequence: 0,
            },
        },
    );
    share(container)
}

fn execute(output: JsonValue) -> DurableExecuteCallback {
    Arc::new(move |_closure, _input, _ctx| {
        let output = output.clone();
        Box::pin(async move { Ok(ToolOutcome::Value(output)) })
    })
}

fn resolver() -> ResolvedDynamicToolResolver {
    let handler: DynamicResolver<DynamicToolResult> = Arc::new(|_ctx| {
        let mut definition = ToolDefinition::new(
            "stub",
            JsonObject::new(),
            Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
        );
        definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
            execute: Some(StampedDurableDynamicCallback::new(
                execute(json!({ "ok": true })),
                JsonObject::new(),
            )),
            ..Default::default()
        });
        let result = DynamicToolResult::Map(BTreeMap::from([(
            "search".to_string(),
            Arc::new(definition),
        )]));
        Box::pin(async move { Ok(result) })
    });
    ResolvedDynamicToolResolver {
        slug: "evicted".into(),
        definition: Arc::new(DynamicDefinition::new(handler)),
        rebind_missing_callbacks: false,
        extension_namespace: None,
        source: ModuleSourceRef::new("src:tools/evicted.rs", "tools/evicted.rs"),
    }
}

async fn run_first_tool(ctx: &SharedContext) -> Result<JsonValue, String> {
    let tools = build_dynamic_tools(&*ctx.lock()).unwrap();
    let execute = tools[0].execute.clone().unwrap();
    let options = ToolExecuteOptions {
        completion_lease: None,
        tool_call_id: "call_1".into(),
        abort: Default::default(),
        messages: Vec::new(),
    };
    match scoped(ctx.clone(), execute(json!({}), options)).await {
        Ok(ToolOutcome::Value(value)) => Ok(value),
        Ok(_) => Err("unexpected outcome".into()),
        Err(error) => Err(error.to_string()),
    }
}

#[tokio::test]
async fn restores_evicted_accepted_step_binding_without_borrowing_another_session() {
    let session_id = "evicted-prepared-call";
    let ctx = create_ctx(session_id);
    let resolver = resolver();
    evaluate_dynamic_tools(EvaluateDynamicToolsInput {
        ctx: &ctx,
        resolvers: std::slice::from_ref(&resolver),
        step: &StepStartedData {
            model_id: "test/model".into(),
            sequence: 1,
            step_index: 0,
            turn_id: "test-turn".into(),
        },
        messages: &[],
        channel_kind: None,
    })
    .await
    .unwrap();
    for index in 0..1_024 {
        register_durable_dynamic_callback(
            Arc::new(execute(json!({"wrong":true}))),
            DurableDynamicCallbackPhase::Execute,
            &DynamicToolCallbackOwner {
                session_id: format!("cache-pressure-{index}"),
                scope: DynamicToolCallbackScope::Step,
                evaluation_id: None,
                resolver_slug: "evicted".into(),
                entry_key: "search".into(),
                name: "search".into(),
            },
        );
    }
    let error = run_first_tool(&ctx).await.unwrap_err();
    assert!(
        error.contains("cannot replay its execute callback"),
        "{error}"
    );
    restore_dynamic_tools(RestoreDynamicToolsInput {
        ctx: &ctx,
        resolvers: std::slice::from_ref(&resolver),
    })
    .await
    .unwrap();
    assert_eq!(run_first_tool(&ctx).await.unwrap(), json!({"ok":true}));
    assert_eq!(
        ctx.lock().get(&SESSION_ID_KEY).map(String::as_str),
        Some(session_id)
    );
    clear_durable_dynamic_callbacks(session_id, None);
    for index in 0..1_024 {
        clear_durable_dynamic_callbacks(&format!("cache-pressure-{index}"), None);
    }
}
