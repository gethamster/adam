//! The retired scaffold sandbox (`self-modification/sandbox.ts`).
//!
//! Inert, like [`crate::agent`]: the live sandbox is
//! [`crate::extension::subagents::agent::sandbox`].

use std::sync::Arc;

use adam_definitions::sandbox::{SandboxBackend, SandboxBackendSource, SandboxDefinition};
use adam_sandbox::{DefineSandboxInput, define_sandbox};

use crate::SelfModificationError;
use crate::config::SelfModificationConfig;

/// Options retained for source compatibility with the retired scaffold.
#[derive(Clone, Default)]
pub struct SelfModificationSandboxOptions {
    pub backend: Option<Arc<dyn SandboxBackend>>,
    pub config: Option<SelfModificationConfig>,
}

/// The retired scaffold never selects or provisions a backend.
#[deprecated(note = "Deployed self-modification is disabled in the retired scaffold.")]
pub fn select_deployed_self_modification_backend(
    configured: Option<Arc<dyn SandboxBackend>>,
) -> Result<Arc<dyn SandboxBackend>, SelfModificationError> {
    configured.ok_or_else(|| {
        SelfModificationError::new(
            "Deployed self-modification is disabled in the retired scaffold.",
        )
    })
}

/// An inert sandbox definition: no backend, no session hook.
#[deprecated(note = "The scaffolded sandbox is inert; use the packaged extension.")]
pub fn define_self_modification_sandbox(
    _options: SelfModificationSandboxOptions,
) -> SandboxDefinition {
    define_sandbox(DefineSandboxInput::default())
        .expect("an empty sandbox definition is always valid")
}

/// True when this definition carries neither a backend nor a session hook.
pub fn is_inert(definition: &SandboxDefinition) -> bool {
    match definition {
        SandboxDefinition::Own(own) => {
            own.on_session.is_none()
                && own.bootstrap.is_none()
                && !matches!(
                    own.backend,
                    Some(SandboxBackendSource::Value(_) | SandboxBackendSource::Factory(_))
                )
        }
        SandboxDefinition::Parent(_) => false,
    }
}

#[cfg(test)]
mod tests {
    #![allow(deprecated)]
    use super::*;

    #[test]
    fn returns_an_inert_sandbox_definition() {
        let definition = define_self_modification_sandbox(SelfModificationSandboxOptions {
            config: Some(SelfModificationConfig::default()),
            ..Default::default()
        });
        assert!(is_inert(&definition));
    }

    #[test]
    fn does_not_select_or_provision_a_backend() {
        let error = match select_deployed_self_modification_backend(None) {
            Ok(backend) => panic!("expected a refusal, got the {} backend", backend.name()),
            Err(error) => error,
        };
        assert_eq!(
            error.to_string(),
            "Deployed self-modification is disabled in the retired scaffold."
        );
    }

    #[test]
    fn preserves_explicitly_typed_options_for_compatibility() {
        let definition =
            define_self_modification_sandbox(SelfModificationSandboxOptions::default());
        assert!(is_inert(&definition));
    }
}
