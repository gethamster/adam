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
    ResolvedAgent, ResolvedAgentMetadata, ResolvedDynamicInstructionsResolver,
    ResolvedDynamicSkillResolver, ResolvedDynamicToolResolver, ResolvedSandboxDefinition,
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
            prompt_cache_ttl: None,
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

/// A bundle with just enough structure to exercise code that only reads `adapter_registry`,
/// `turn_agent()`, or `node_id`; the graph/module-map internals are unused placeholders.
pub fn minimal_compiled_bundle() -> crate::compiled_agent_cache::CompiledRuntimeAgentBundle {
    use crate::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
    use crate::graph::{ResolvedAgentGraphBundle, ResolvedRuntimeAgentNode};
    use crate::sandbox_registry::{RuntimeRegisteredSandbox, RuntimeSandboxRegistry};
    use crate::workspace::WorkspaceRuntimeSpec;
    use adam_channel::registry::{create_runtime_adapter_registry, default_framework_adapters};
    use adam_discover::diagnostics::DiscoverDiagnosticsSummary;

    let workspace_root = adam_compiler::manifest::CompiledWorkspaceResourceRoot::default();
    let sandbox_definition = ResolvedSandboxDefinition {
        backend: None,
        bootstrap: None,
        on_session: None,
        description: None,
        inherits_parent: false,
        revalidation_key: None,
        source_hash: None,
        source: ModuleSourceRef::new("src:sandbox", "sandbox"),
    };
    let agent = ResolvedAgent {
        channels: vec![],
        config: None,
        connections: vec![],
        dynamic_connection_resolvers: vec![],
        dynamic_instructions_resolvers: vec![],
        dynamic_skill_resolvers: vec![],
        dynamic_tool_resolvers: vec![],
        metadata: ResolvedAgentMetadata {
            agent_root: "/tmp/app".into(),
            app_root: "/tmp/app".into(),
            diagnostics_summary: DiscoverDiagnosticsSummary {
                errors: 0,
                warnings: 0,
            },
        },
        instructions: vec![],
        sandbox: sandbox_definition.clone(),
        workspace_resource_root: workspace_root.clone(),
        hooks: vec![],
        memories: vec![],
        skills: vec![],
        tools: vec![],
        workspace_spec: WorkspaceRuntimeSpec {
            root_entries: vec![],
        },
    };
    let turn_agent = RuntimeTurnAgent {
        available_skills: vec![],
        id: "test-agent".into(),
        instructions: vec![],
        initial_messages: vec![],
        compaction_model: None,
        node_id: None,
        output_schema: None,
        reasoning: None,
        tools: vec![],
        workspace_spec: WorkspaceRuntimeSpec {
            root_entries: vec![],
        },
        model: RuntimeTurnAgentModel::Static(model_reference("test/model").model),
    };
    let node = Arc::new(ResolvedRuntimeAgentNode {
        approval: None,
        agent,
        channels: vec![],
        hook_registry: Default::default(),
        node_id: "root".into(),
        sandbox_registry: parking_lot::RwLock::new(RuntimeSandboxRegistry {
            sandbox: RuntimeRegisteredSandbox {
                definition: sandbox_definition,
                workspace_resource_root: workspace_root,
                inheritance: None,
            },
        }),
        source_id: None,
        subagent_registry: Default::default(),
        tool_registry: Default::default(),
        turn_agent: parking_lot::RwLock::new(turn_agent),
    });
    let mut nodes_by_node_id = std::collections::HashMap::new();
    nodes_by_node_id.insert("root".to_string(), Arc::clone(&node));

    crate::compiled_agent_cache::CompiledRuntimeAgentBundle {
        adapter_registry: Arc::new(
            create_runtime_adapter_registry(&default_framework_adapters(), &[]).unwrap(),
        ),
        compiled_artifacts_source: crate::artifacts_source::RuntimeCompiledArtifactsSource::bundled(
        ),
        graph: ResolvedAgentGraphBundle {
            module_map: Default::default(),
            nodes_by_node_id,
            root: Arc::clone(&node),
        },
        module_map: Default::default(),
        node_id: None,
        node,
    }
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
