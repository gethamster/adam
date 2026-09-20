//! Runtime-owned sandbox registry (`runtime/sandbox/registry.ts`).

use adam_compiler::manifest::CompiledWorkspaceResourceRoot;

use crate::types::ResolvedSandboxDefinition;

/// Parent-owned sandbox identity used by a child that selects `parent.sandbox`.
#[derive(Clone, Debug)]
pub struct RuntimeSandboxInheritance {
    pub definition: ResolvedSandboxDefinition,
    pub node_id: String,
    pub workspace_resource_root: CompiledWorkspaceResourceRoot,
}

/// Resolved sandbox tracked by the registry. The framework `bash` tool targets it implicitly.
#[derive(Clone, Debug)]
pub struct RuntimeRegisteredSandbox {
    pub definition: ResolvedSandboxDefinition,
    pub workspace_resource_root: CompiledWorkspaceResourceRoot,
    pub inheritance: Option<RuntimeSandboxInheritance>,
}

/// Every agent owns exactly one sandbox.
#[derive(Clone, Debug)]
pub struct RuntimeSandboxRegistry {
    pub sandbox: RuntimeRegisteredSandbox,
}

/// Builds the registry for one selected compiled sandbox.
pub fn create_runtime_sandbox_registry(
    sandbox: ResolvedSandboxDefinition,
    workspace_resource_root: CompiledWorkspaceResourceRoot,
) -> Result<RuntimeSandboxRegistry, crate::BoxError> {
    if sandbox.inherits_parent
        && (workspace_resource_root.content_hash.is_some()
            || !workspace_resource_root.root_entries.is_empty())
    {
        return Err(format!(
            "Sandbox \"{}\" selects parent.sandbox but has managed workspace resources. Remove the child workspace or give the child its own sandbox.",
            sandbox.source.logical_path
        )
        .into());
    }
    Ok(RuntimeSandboxRegistry {
        sandbox: RuntimeRegisteredSandbox {
            definition: sandbox,
            workspace_resource_root,
            inheritance: None,
        },
    })
}
