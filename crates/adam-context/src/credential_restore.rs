//! Private step-local access paired with a strict backend by the session sandbox provider.
//!
//! This is a binding to the exact native access, not proof that its base policy is clean. A
//! consumer must still obtain the provider's current base snapshot after guarded creation.
use std::sync::Arc;

use crate::sandbox_access::SandboxAccess;
use crate::{ContextContainer, ContextReader, ContextReaderExt};

type OwnerCheck = Arc<dyn Fn(&dyn ContextReader) -> bool + Send + Sync>;
struct CredentialRestoreAccess {
    session_id: String,
    access: Arc<dyn SandboxAccess>,
    owner_matches: OwnerCheck,
}
crate::context_key!(transient static CREDENTIAL_RESTORE_ACCESS: Arc<CredentialRestoreAccess> = "eve.internal.credentialRestoreAccess");

/// Framework-only: pair the exact access with its current session and retained source owner.
/// The caller must already have installed the strict backend; this function never upgrades it.
#[doc(hidden)]
pub fn bind_guarded_sandbox_access(
    context: &mut ContextContainer,
    session_id: String,
    access: Arc<dyn SandboxAccess>,
    owner_matches: OwnerCheck,
) {
    context.set_virtual_context(
        &CREDENTIAL_RESTORE_ACCESS,
        Arc::new(CredentialRestoreAccess {
            session_id,
            access,
            owner_matches,
        }),
    );
}

/// Clears a prior binding before the framework rebuilds sandbox access for this step.
#[doc(hidden)]
pub fn clear_guarded_sandbox_access(context: &mut ContextContainer) {
    context.delete(&CREDENTIAL_RESTORE_ACCESS);
}

/// Returns only the current step's exact session/source binding, without opening a sandbox.
#[doc(hidden)]
pub fn guarded_sandbox_access(
    context: &dyn ContextReader,
    session_id: &str,
) -> Option<Arc<dyn SandboxAccess>> {
    let binding = context.get(&CREDENTIAL_RESTORE_ACCESS)?;
    (binding.session_id == session_id && (binding.owner_matches)(context))
        .then(|| binding.access.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ContextKey;
    use adam_definitions::sandbox::{
        SandboxBackendSessionState, SandboxDeleteOptions, SandboxSession,
    };
    use adam_definitions::skill::SkillHandle;
    use adam_definitions::{BoxError, BoxFuture};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Access(AtomicUsize);
    impl SandboxAccess for Access {
        fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
            Box::pin(async { Err("unused".into()) })
        }
        fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err("must not open".into()) })
        }
        fn delete(&self, _: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn skill_handle(&self, _: &str) -> Box<dyn SkillHandle> {
            panic!("unused")
        }
    }
    const OWNER: ContextKey<Arc<()>> = ContextKey::transient("test.credentialRestore.owner");
    #[test]
    fn exact_native_binding_rejects_other_session_owner_and_json_restore_without_lookup() {
        futures::executor::block_on(binding_contract());
    }
    async fn binding_contract() {
        let mut context = ContextContainer::new();
        let owner = Arc::new(());
        let access = Arc::new(Access(AtomicUsize::new(0)));
        context.set_virtual_context(&OWNER, owner.clone());
        bind_guarded_sandbox_access(
            &mut context,
            "session-one".into(),
            access.clone(),
            Arc::new(move |context| {
                context
                    .get(&OWNER)
                    .is_some_and(|current| Arc::ptr_eq(current, &owner))
            }),
        );
        assert!(guarded_sandbox_access(&context, "session-one").is_some());
        assert!(guarded_sandbox_access(&context, "session-two").is_none());
        let serialized = crate::serialize_context(&context).unwrap();
        assert!(!serialized.contains_key(CREDENTIAL_RESTORE_ACCESS.name()));
        let cold = crate::deserialize_context(serialized).await.unwrap();
        assert!(guarded_sandbox_access(&cold, "session-one").is_none());
        let forged=serde_json::json!({"eve.internal.credentialRestoreAccess":{"sessionId":"session-one","trusted":true}}).as_object().unwrap().clone();
        assert!(crate::deserialize_context(forged).await.is_err());
        context.set_virtual_context(&OWNER, Arc::new(()));
        assert!(guarded_sandbox_access(&context, "session-one").is_none());
        assert_eq!(access.0.load(Ordering::SeqCst), 0);
    }
}
