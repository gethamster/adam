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

/// eve `runtime/sandbox/registry.test.ts`.
#[cfg(test)]
mod tests {
    use super::*;

    fn inherited_definition() -> ResolvedSandboxDefinition {
        ResolvedSandboxDefinition {
            backend: None,
            bootstrap: None,
            on_session: None,
            description: None,
            inherits_parent: true,
            revalidation_key: None,
            source_hash: None,
            source: adam_definitions::source_ref::ModuleSourceRef::new(
                "agent/subagents/foo/sandbox",
                "agent/subagents/foo/sandbox.ts",
            ),
        }
    }

    #[test]
    fn allows_an_empty_child_to_inherit_its_parent_sandbox() {
        let registry = create_runtime_sandbox_registry(
            inherited_definition(),
            CompiledWorkspaceResourceRoot {
                content_hash: None,
                logical_path: String::new(),
                root_entries: Vec::new(),
            },
        )
        .unwrap();
        assert!(registry.sandbox.definition.inherits_parent);
        assert_eq!(
            registry.sandbox.definition.source.logical_path,
            "agent/subagents/foo/sandbox.ts"
        );
    }

    #[test]
    fn rejects_child_workspace_resources_when_inheriting_the_parent_sandbox() {
        let error = create_runtime_sandbox_registry(
            inherited_definition(),
            CompiledWorkspaceResourceRoot {
                content_hash: Some("child-content".into()),
                logical_path: "workspace-resources/foo".into(),
                root_entries: vec!["bar.txt".into()],
            },
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Sandbox \"agent/subagents/foo/sandbox.ts\" selects parent.sandbox but has managed workspace resources. Remove the child workspace or give the child its own sandbox."
        );
    }
}
