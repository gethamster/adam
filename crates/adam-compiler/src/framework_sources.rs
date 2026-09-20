//! The framework source registry shape (`framework/sources/registry.ts`).
//!
//! The compiler knows the ids, revision scheme, module paths and template of the framework
//! defaults; the crate that owns the default implementations (`adam`) binds loaders to them.

use crate::error::CompileResult;
use crate::source_graph::{
    AgentSourceRegistry, ProgrammaticAgentModule, ProgrammaticAgentSource,
    ProgrammaticNamespaceLoader, SourceApplyTo, create_agent_source_registry,
};

pub const FRAMEWORK_DEFAULTS_ID: &str = "eve:defaults";
pub const FRAMEWORK_ROOT_DEFAULTS_ID: &str = "eve:root-defaults";
pub const MEMORY_WRAPPER_TEMPLATE_ID: &str = "eve:memory-wrapper";
pub const DEFAULT_SANDBOX_SEMANTIC_REVISION: &str = "eve:default-sandbox:v1";
/// Logical path of the memory wrapper template module (extension appended per grammar).
pub const MEMORY_WRAPPER_TEMPLATE_SLOT: &str = "tools/memory-wrapper";

/// Slot paths (without extension) applied to every local node, in registration order.
pub const LOCAL_DEFAULT_SLOTS: &[&str] = &[
    "agent",
    "sandbox",
    "tools/bash",
    "tools/read_file",
    "tools/write_file",
    "tools/todo",
    "tools/web_fetch",
    "tools/load_skill",
    "tools/connection_search",
    "tools/ask_question",
    "tools/task_cancel",
    "tools/web_search",
];

/// Slot paths applied to the root node only.
pub const ROOT_DEFAULT_SLOTS: &[&str] = &["tools/agent", "channels/eve", "channels/home"];

/// The revision every framework source carries for one framework build.
pub fn framework_revision(version: &str) -> String {
    format!("adam@{version}:compiled-manifest-v50")
}

/// Builds the framework registry; `resolve` returns the namespace loader for one slot path
/// (`tools/bash`, `agent`, ...), and `template` loads the memory wrapper template.
pub fn create_framework_registry(
    version: &str,
    extension: &str,
    resolve: &dyn Fn(&str) -> Option<ProgrammaticNamespaceLoader>,
    template: ProgrammaticNamespaceLoader,
) -> CompileResult<AgentSourceRegistry> {
    let revision = framework_revision(version);
    let module = |slot: &str| -> CompileResult<ProgrammaticAgentModule> {
        let loader = resolve(slot)
            .ok_or_else(|| compile_err!("The framework registry has no loader for \"{slot}\"."))?;
        let mut module = ProgrammaticAgentModule::new(format!("{slot}{extension}"), loader);
        if slot == "sandbox" {
            module = module.with_semantic_revision(DEFAULT_SANDBOX_SEMANTIC_REVISION);
        }
        Ok(module)
    };
    let local_defaults = ProgrammaticAgentSource {
        id: FRAMEWORK_DEFAULTS_ID.to_string(),
        modules: LOCAL_DEFAULT_SLOTS
            .iter()
            .map(|slot| module(slot))
            .collect::<CompileResult<Vec<_>>>()?,
        revision: revision.clone(),
    };
    let root_defaults = ProgrammaticAgentSource {
        id: FRAMEWORK_ROOT_DEFAULTS_ID.to_string(),
        modules: ROOT_DEFAULT_SLOTS
            .iter()
            .map(|slot| module(slot))
            .collect::<CompileResult<Vec<_>>>()?,
        revision: revision.clone(),
    };
    let memory_wrapper = ProgrammaticAgentSource {
        id: MEMORY_WRAPPER_TEMPLATE_ID.to_string(),
        modules: vec![ProgrammaticAgentModule::new(
            format!("{MEMORY_WRAPPER_TEMPLATE_SLOT}{extension}"),
            template,
        )],
        revision,
    };
    let mut registry = create_agent_source_registry(
        vec![
            (SourceApplyTo::AllLocalNodes, local_defaults),
            (SourceApplyTo::Root, root_defaults),
        ],
        vec![memory_wrapper],
    )?;
    registry.framework = true;
    Ok(registry)
}
