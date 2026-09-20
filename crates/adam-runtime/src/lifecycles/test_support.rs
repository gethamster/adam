//! Shared fixtures for the lifecycle dispatcher tests (eve's per-test-file `createTestContext`
//! helpers, collected in one place).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::{RuntimeModelReference, SESSION_ID_KEY, STATIC_MODEL_REFERENCE_KEY};
use adam_context::{ContextContainer, SharedContext, share};
use adam_definitions::agent::StaticModel;
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolveContext};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{DynamicToolResult, ToolContext, ToolDefinition, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_model::ModelResult;
use adam_model::catalog::{RuntimeModelCatalog, RuntimeModelMetadata};
use adam_protocol::{
    JsonObject, JsonValue, SessionStartedData, StepStartedData, StreamEventBody, TurnStartedData,
};

use crate::types::{
    ResolvedDynamicInstructionsResolver, ResolvedDynamicSkillResolver, ResolvedDynamicToolResolver,
};

/// Durable dynamic callbacks are registered in a process-wide registry keyed by session id, so
/// every test context gets its own id.
pub fn next_session_id() -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    format!("session-{}", NEXT.fetch_add(1, Ordering::SeqCst))
}

/// A shared context seeded with the durable keys every resolve context needs.
pub fn test_context() -> SharedContext {
    let mut container = ContextContainer::default();
    container.set(&SESSION_ID_KEY, next_session_id());
    container.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(model_reference("test/model")),
    );
    share(container)
}

/// The session id seeded on a test context.
pub fn session_id_of(ctx: &SharedContext) -> String {
    use adam_context::ContextReaderExt;
    ctx.lock().get(&SESSION_ID_KEY).cloned().unwrap_or_default()
}

pub fn model_reference(id: &str) -> RuntimeModelReference {
    RuntimeModelReference {
        model: CompiledRuntimeModelReference {
            id: id.to_string(),
            routing: StaticModel::Id(id.to_string()).routing(),
            context_window_tokens: Some(128_000),
            max_output_tokens: None,
            provider_options: None,
            source: None,
        },
        reasoning: None,
    }
}

pub fn session_started() -> StreamEventBody {
    StreamEventBody::SessionStarted(SessionStartedData {
        invocation: None,
        runtime: None,
        trace: None,
    })
}

pub fn turn_started(sequence: u64) -> StreamEventBody {
    StreamEventBody::TurnStarted(TurnStartedData {
        sequence,
        turn_id: format!("turn_{sequence}"),
        trace: None,
    })
}

pub fn step_started_data(turn_id: &str, step_index: u64) -> StepStartedData {
    StepStartedData {
        model_id: "test/model".into(),
        sequence: 1,
        step_index,
        turn_id: turn_id.to_string(),
    }
}

pub fn step_started(turn_id: &str, step_index: u64) -> StreamEventBody {
    StreamEventBody::StepStarted(step_started_data(turn_id, step_index))
}

pub fn source(logical_path: &str) -> ModuleSourceRef {
    ModuleSourceRef::new(format!("src:{logical_path}"), logical_path)
}

/// Builds a `dynamic!({ events })` definition whose every listed event runs `handler`.
pub fn dynamic_definition<R: Send + 'static>(
    events: &[DynamicEvent],
    handler: impl Fn(JsonValue, DynamicResolveContext) -> Result<R, BoxError>
    + Clone
    + Send
    + Sync
    + 'static,
) -> Arc<DynamicDefinition<R>> {
    let mut map: BTreeMap<DynamicEvent, adam_definitions::dynamic::DynamicResolver<R>> =
        BTreeMap::new();
    for event in events {
        let handler = handler.clone();
        map.insert(
            *event,
            Arc::new(move |value, ctx| {
                let outcome = handler(value, ctx);
                Box::pin(async move { outcome })
            }),
        );
    }
    Arc::new(DynamicDefinition::new(map))
}

pub fn tool_resolver(
    slug: &str,
    events: &[DynamicEvent],
    handler: impl Fn(JsonValue, DynamicResolveContext) -> Result<DynamicToolResult, BoxError>
    + Clone
    + Send
    + Sync
    + 'static,
) -> ResolvedDynamicToolResolver {
    ResolvedDynamicToolResolver {
        slug: slug.to_string(),
        event_names: events.iter().map(|e| e.as_str().to_string()).collect(),
        definition: dynamic_definition(events, handler),
        rebind_missing_callbacks: false,
        extension_namespace: None,
        source: source(&format!("tools/{slug}.rs")),
    }
}

pub fn instructions_resolver(
    slug: &str,
    events: &[DynamicEvent],
    handler: impl Fn(
        JsonValue,
        DynamicResolveContext,
    ) -> Result<adam_definitions::instructions::DynamicInstructionsResult, BoxError>
    + Clone
    + Send
    + Sync
    + 'static,
) -> ResolvedDynamicInstructionsResolver {
    ResolvedDynamicInstructionsResolver {
        slug: slug.to_string(),
        event_names: events.iter().map(|e| e.as_str().to_string()).collect(),
        definition: dynamic_definition(events, handler),
        source: source(&format!("instructions/{slug}.rs")),
    }
}

pub fn skill_resolver(
    slug: &str,
    events: &[DynamicEvent],
    handler: impl Fn(
        JsonValue,
        DynamicResolveContext,
    ) -> Result<adam_definitions::skill::DynamicSkillResult, BoxError>
    + Clone
    + Send
    + Sync
    + 'static,
) -> ResolvedDynamicSkillResolver {
    ResolvedDynamicSkillResolver {
        slug: slug.to_string(),
        event_names: events.iter().map(|e| e.as_str().to_string()).collect(),
        definition: dynamic_definition(events, handler),
        extension_namespace: None,
        source: source(&format!("skills/{slug}.rs")),
    }
}

/// The live `execute` callback signature a replayed dynamic tool downcasts to.
pub type ExecuteCallback = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
            Arc<dyn ToolContext>,
        ) -> BoxFuture<'static, Result<ToolOutcome, adam_definitions::tool::ToolError>>
        + Send
        + Sync,
>;

/// A dynamic tool whose `execute` is stamped as a durable callback carrying `closure`.
pub fn dynamic_tool(description: &str, closure: JsonObject) -> Arc<ToolDefinition> {
    let execute: ExecuteCallback = Arc::new(|closure, input, _ctx| {
        Box::pin(async move {
            Ok(ToolOutcome::Value(serde_json::json!({
                "closure": closure,
                "input": input,
            })))
        })
    });
    let mut definition = ToolDefinition::new(
        description,
        JsonObject::new(),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(execute, closure)),
        ..Default::default()
    });
    Arc::new(definition)
}

/// A catalog that answers every lookup with a fixed window; dynamic model selections in the
/// tests always carry their own `model_context_window_tokens`, so this is only a backstop.
pub struct TestCatalog;

impl RuntimeModelCatalog for TestCatalog {
    fn get_by_gateway_id(
        &self,
        model_id: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        let resolved = RuntimeModelMetadata {
            context_window_tokens: 128_000,
            max_output_tokens: None,
            resolved_model_id: model_id.to_string(),
        };
        Box::pin(async move { Ok(Some(resolved)) })
    }
    fn get_by_provider_model_id(
        &self,
        provider: &str,
        provider_model_id: &str,
    ) -> BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        let resolved = RuntimeModelMetadata {
            context_window_tokens: 128_000,
            max_output_tokens: None,
            resolved_model_id: format!("{provider}/{provider_model_id}"),
        };
        Box::pin(async move { Ok(Some(resolved)) })
    }
}
