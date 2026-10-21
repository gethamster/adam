//! The framework source registry (`framework/sources/registry.ts`): eve's default agent,
//! sandbox, tools and channels composed at the `framework-default` layer.

use std::sync::Arc;

use adam_compiler::compile_err;
use adam_compiler::error::CompileResult;
use adam_compiler::framework_sources::create_framework_registry;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::source_graph::{AgentSourceRegistry, ProgrammaticNamespaceLoader};
use adam_context::context_key;
use adam_definitions::agent::{AgentDefinition, DEFAULT_AGENT_MODEL_ID};
use adam_definitions::dynamic::{
    DynamicDefinition, DynamicEvent, DynamicResolveContext, DynamicResolver,
};
use adam_definitions::sandbox::{OwnSandboxDefinition, SandboxDefinition};
use adam_definitions::tool::{DynamicToolResult, ToolError, ToolExecuteFn, WebSearchProvider};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_protocol::JsonValue;

use crate::tools;

/// The adam version stamped into framework source revisions.
pub const FRAMEWORK_VERSION: &str = env!("CARGO_PKG_VERSION");

/// An executor for native tools, which the harness never invokes directly.
pub fn unreachable_execute(name: &str) -> ToolExecuteFn {
    let name = name.to_string();
    Arc::new(move |_input, _ctx| {
        let name = name.clone();
        Box::pin(async move {
            Err(ToolError::message(format!(
                "The framework \"{name}\" tool has no inline executor; the runtime handles it."
            )))
        })
    })
}

/// The default agent config eve bakes in when `agent.*` is absent.
pub fn default_agent() -> Export {
    Export::Agent(Arc::new(AgentDefinition::new(DEFAULT_AGENT_MODEL_ID)))
}

/// The default sandbox (`defineSandbox({})`): the runtime substitutes the default backend.
pub fn default_sandbox() -> Export {
    Export::Sandbox(Arc::new(SandboxDefinition::Own(OwnSandboxDefinition {
        backend: None,
        description: None,
        on_session: None,
        bootstrap: None,
        revalidation_key: None,
    })))
}

/// The export for one framework slot path (`tools/bash`, `agent`, ...). Channel slots resolve
/// to `None` here; the channel tier supplies `channels/eve` and `channels/home`.
pub fn framework_slot_export(slot: &str) -> Option<Export> {
    Some(match slot {
        "agent" => default_agent(),
        "sandbox" => default_sandbox(),
        "tools/bash" => Export::Tool(Arc::new(tools::bash())),
        "tools/read_file" => Export::Tool(Arc::new(tools::read_file())),
        "tools/write_file" => Export::Tool(Arc::new(tools::write_file())),
        "tools/todo" => Export::Tool(Arc::new(tools::todo())),
        "tools/web_fetch" => Export::Tool(Arc::new(tools::web_fetch())),
        "tools/load_skill" => Export::Tool(Arc::new(tools::load_skill())),
        "tools/connection_search" => Export::DynamicTools(Arc::new(tools::connection_search())),
        "tools/connection_tools" => Export::DynamicTools(Arc::new(tools::connection_tools())),
        "tools/ask_question" => Export::Tool(Arc::new(tools::ask_question())),
        "tools/task_cancel" => Export::Tool(Arc::new(tools::task_cancel())),
        "tools/web_search" => Export::WebSearch(WebSearchProvider::Exa),
        "tools/agent" => Export::Tool(Arc::new(tools::agent())),
        "tools/glob" => Export::Tool(Arc::new(tools::glob())),
        "tools/grep" => Export::Tool(Arc::new(tools::grep())),
        _ => return None,
    })
}

/// Resolves a framework slot loader, consulting `channels` for the channel slots.
pub fn framework_slot_loader(
    slot: &str,
    channels: &dyn Fn(&str) -> Option<Export>,
) -> Option<ProgrammaticNamespaceLoader> {
    let export = framework_slot_export(slot).or_else(|| channels(slot))?;
    Some(loader_for(export))
}

/// Wraps a side-effect-free export in a namespace loader.
pub fn loader_for(export: Export) -> ProgrammaticNamespaceLoader {
    Arc::new(move |_context| Ok(ModuleNamespace::default_export(export.clone())))
}

/// Produces the memory-derived tools for the current turn; bound by the memory tier.
pub trait MemoryToolsResolver: Send + Sync {
    fn resolve(
        &self,
        slot: &str,
        event: JsonValue,
        ctx: DynamicResolveContext,
    ) -> BoxFuture<'static, Result<DynamicToolResult, BoxError>>;
}

context_key!(
    transient
    /// The memory tools resolver the runtime bound for the current step.
    pub static MEMORY_TOOLS_RESOLVER_KEY: Arc<dyn MemoryToolsResolver> = "eve.internal.memoryToolsResolver"
);

/// The memory wrapper template loader (`eve:memory-wrapper`): a `turn.started` dynamic tool
/// resolver with callback rebinding, anchored on the selected memory export.
pub fn memory_wrapper_template_loader() -> ProgrammaticNamespaceLoader {
    Arc::new(|context| {
        let slot = context
            .parameters
            .get("slot")
            .and_then(JsonValue::as_str)
            .map(str::to_string);
        let logical_path = context
            .parameters
            .get("memoryLogicalPath")
            .and_then(JsonValue::as_str);
        let export_name = context
            .parameters
            .get("memoryExportName")
            .and_then(JsonValue::as_str);
        let dependency = context.dependencies.get("memory");
        let (Some(slot), Some(logical_path), Some(export_name), Some(dependency)) =
            (slot, logical_path, export_name, dependency)
        else {
            return Err(compile_err!(
                "The compiled memory wrapper binding is missing its selected memory source."
            ));
        };
        let selected = dependency
            .get(export_name)
            .map(|value| value.materialize())
            .transpose()?;
        if !matches!(selected, Some(Export::Memory(_))) {
            return Err(compile_err!(
                "Expected the memory export \"{export_name}\" from \"{logical_path}\" to be created with defineMemory()."
            ));
        }
        let resolver: DynamicResolver<DynamicToolResult> = Arc::new(move |event, ctx| {
            let slot = slot.clone();
            Box::pin(async move {
                let Some(memory_tools) = adam_context::get_context(&MEMORY_TOOLS_RESOLVER_KEY)?
                else {
                    return Ok(DynamicToolResult::None);
                };
                memory_tools.resolve(&slot, event, ctx).await
            })
        });
        let mut events = std::collections::BTreeMap::new();
        events.insert(DynamicEvent::TurnStarted, resolver);
        Ok(ModuleNamespace::default_export(Export::DynamicTools(
            Arc::new(DynamicDefinition::new(events).with_callback_rebind()),
        )))
    })
}

/// Builds the framework registry with real tool definitions. `channels` supplies the
/// `channels/eve` and `channels/home` exports from the channel tier.
pub fn framework_registry(
    extension: &str,
    channels: &dyn Fn(&str) -> Option<Export>,
) -> CompileResult<AgentSourceRegistry> {
    create_framework_registry(
        FRAMEWORK_VERSION,
        extension,
        &|slot| framework_slot_loader(slot, channels),
        memory_wrapper_template_loader(),
    )
}
