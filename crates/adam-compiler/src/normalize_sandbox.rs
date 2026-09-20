//! Compiles one sandbox module (`compiler/normalize-sandbox.ts`).

use adam_definitions::Export;
use adam_definitions::sandbox::{SandboxBackendSource, SandboxDefinition};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::project_source::ProjectSource;
use sha2::{Digest, Sha256};

use crate::error::CompileResult;
use crate::manifest::CompiledSandboxDefinition;
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, ModuleBackedDefinitionLoadOptions,
    load_module_backed_definition, shape_message,
};
use crate::source_graph::AgentSourceBacking;

pub fn compile_sandbox_definition(
    _agent_root: &str,
    source: &ModuleSourceRef,
    options: &ModuleBackedDefinitionLoadOptions<'_>,
    project_source: &dyn ProjectSource,
) -> CompileResult<CompiledSandboxDefinition> {
    let message = shape_message("sandbox", source);
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: options.binding,
        display_path: None,
        kind: "sandbox",
        load_namespace: options.load_namespace,
        source,
    })?;
    let Some(Export::Sandbox(definition)) = loaded else {
        return Err(compile_err!("{message}"));
    };
    let (inherits_parent, own) = match &*definition {
        SandboxDefinition::Parent(_) => (true, None),
        SandboxDefinition::Own(own) => (false, Some(own)),
    };
    if let Some(own) = own
        && own.revalidation_key.is_some()
        && own.bootstrap.is_none()
    {
        return Err(compile_err!(
            "{message} The \"revalidationKey\" field can only be set when \"bootstrap\" is set."
        ));
    }
    let revalidation_key = match own.and_then(|own| own.revalidation_key.as_ref()) {
        None => None,
        Some(revalidation_key) => {
            let resolved = revalidation_key().map_err(|error| {
                compile_err!(
                    "{message} Failed to execute the \"revalidationKey\" function from \"{}\": {error}",
                    source.logical_path
                )
            })?;
            if resolved.trim().is_empty() {
                return Err(compile_err!(
                    "{message} The \"revalidationKey\" function must return a non-empty string."
                ));
            }
            Some(resolved)
        }
    };
    Ok(CompiledSandboxDefinition {
        backend_name: own
            .and_then(|own| own.backend.as_ref())
            .map(|backend| match backend {
                SandboxBackendSource::Value(backend) => backend.name().to_string(),
                SandboxBackendSource::Factory(factory) => factory().name().to_string(),
            }),
        description: own.and_then(|own| own.description.clone()),
        inherits_parent: inherits_parent.then_some(true),
        export_name: source.export_name.clone(),
        logical_path: source.logical_path.clone(),
        revalidation_key,
        source_hash: resolve_sandbox_source_hash(&options.binding.backing, project_source)?,
        source_id: source.source_id.clone(),
        source_kind: Default::default(),
    })
}

fn resolve_sandbox_source_hash(
    backing: &AgentSourceBacking,
    project_source: &dyn ProjectSource,
) -> CompileResult<String> {
    match backing {
        AgentSourceBacking::Programmatic {
            revision,
            semantic_revision,
            ..
        } => Ok(hex::encode(Sha256::digest(
            semantic_revision.as_deref().unwrap_or(revision).as_bytes(),
        ))),
        AgentSourceBacking::Filesystem { source_path, .. } => {
            let content = project_source.read_text_file(source_path)?;
            Ok(hex::encode(Sha256::digest(content.as_bytes())))
        }
        AgentSourceBacking::Resource { source_path } => Err(compile_err!(
            "Sandbox source \"{source_path}\" is not module-backed."
        )),
    }
}
