//! `define_sandbox`: the authored sandbox definition builder (`shared/sandbox-definition.ts`).
//!
//! `SandboxDefinition`, `OwnSandboxDefinition` and friends already live in `adam-definitions`
//! (the shared contract layer, `shared/sandbox-{definition,backend,session,network-policy}.ts`);
//! this is the ergonomic constructor authored `agent/sandbox.rs` slot modules call, mirroring
//! `defineSandbox({...})`. It validates the bootstrap/revalidation-key coupling the same way
//! `SandboxDefinition::validate` does, and reports it as a `Result` so slot modules (whose
//! `__adam_default()` returns a plain `Export`, per the plan's compiler contract) can `.expect()`
//! or `?` it during compilation.

use adam_definitions::sandbox::{
    OwnSandboxDefinition, SandboxBackendSource, SandboxBootstrapFn, SandboxDefinition,
    SandboxOnSessionFn, SandboxParentFn, SandboxRevalidationKeyFn,
};

use crate::lazy_backend::lazy_backend;

/// Input to [`define_sandbox`]. `backend: None` defers to
/// [`crate::backend_registry::default_backend`] at runtime, matching eve substituting
/// `defaultSandbox()` when the authored `backend` field is omitted.
#[derive(Clone, Default)]
pub struct DefineSandboxInput {
    pub backend: Option<SandboxBackendSource>,
    pub description: Option<String>,
    pub on_session: Option<SandboxOnSessionFn>,
    pub bootstrap: Option<SandboxBootstrapFn>,
    /// Only valid together with `bootstrap`; see [`SandboxDefinition::validate`].
    pub revalidation_key: Option<SandboxRevalidationKeyFn>,
}

/// Builds an independent sandbox definition (`agent/sandbox.rs`, or `agent/sandbox/sandbox.rs`
/// paired with an authored `sandbox/workspace/` subtree). Each agent, and each subagent, owns
/// exactly one sandbox unless it opts into a parent's via [`define_inherited_sandbox`].
///
/// A `backend` factory is wrapped in [`lazy_backend`] (eve's `normalizeSandboxDefinition` does
/// the same), so downstream consumers see one memoized backend: the factory runs once, on first
/// access, and every caller shares its backend-internal state.
pub fn define_sandbox(input: DefineSandboxInput) -> Result<SandboxDefinition, String> {
    // Only a backend value is checked eagerly; a factory stays unresolved until first use.
    if let Some(SandboxBackendSource::Value(backend)) = &input.backend
        && backend.name().is_empty()
    {
        return Err(
            "The \"backend\" value must expose a non-empty string \"name\" identifier.".into(),
        );
    }
    let backend = input.backend.map(|backend| match backend {
        SandboxBackendSource::Factory(factory) => {
            SandboxBackendSource::Value(lazy_backend(move || factory()))
        }
        value @ SandboxBackendSource::Value(_) => value,
    });
    let definition = SandboxDefinition::Own(OwnSandboxDefinition {
        backend,
        description: input.description,
        on_session: input.on_session,
        bootstrap: input.bootstrap,
        revalidation_key: input.revalidation_key,
    });
    definition.validate()?;
    Ok(definition)
}

/// Builds a sandbox definition that selects an ancestor's durable sandbox instead of owning one
/// (subagents that intentionally share their parent's sandbox rather than getting their own
/// workspace and skill seeds).
pub fn define_inherited_sandbox(select: SandboxParentFn) -> SandboxDefinition {
    SandboxDefinition::Parent(select)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_a_minimal_own_definition() {
        let definition = define_sandbox(DefineSandboxInput {
            description: Some("test sandbox".into()),
            ..Default::default()
        })
        .unwrap();
        match definition {
            SandboxDefinition::Own(own) => {
                assert_eq!(own.description.as_deref(), Some("test sandbox"));
                assert!(own.backend.is_none());
                assert!(own.bootstrap.is_none());
            }
            SandboxDefinition::Parent(_) => panic!("expected an owned definition"),
        }
    }

    #[test]
    fn rejects_revalidation_key_without_bootstrap() {
        let error = define_sandbox(DefineSandboxInput {
            revalidation_key: Some(std::sync::Arc::new(|| Ok("key".to_string()))),
            ..Default::default()
        })
        .unwrap_err();
        assert!(error.contains("bootstrap"));
    }
}
