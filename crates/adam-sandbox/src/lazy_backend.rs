//! Wraps a backend-producing factory in a [`SandboxBackend`] proxy that invokes the factory
//! exactly once, on first access to `name`, either create method, or `prewarm`. Subsequent accesses
//! return the same cached underlying backend (`execution/sandbox/lazy-backend.ts`).
//!
//! Used by [`crate::backend_registry::default_backend`] for availability-conditional selection,
//! and by the authored-definition normalizer when an author passes a factory to
//! `SandboxDefinition.backend` (`SandboxBackendSource::Factory`), so the factory runs at first
//! use rather than at definition-build time while still preserving backend-internal state (a
//! prewarmed-templates cache, for example) across every framework call.

use std::sync::{Arc, Mutex, OnceLock};

use adam_definitions::BoxFuture;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxCredentialRestoreRequirement,
};

type Factory = Box<dyn FnOnce() -> Arc<dyn SandboxBackend> + Send>;

/// A [`SandboxBackend`] that defers construction of the real backend to first use.
pub struct LazyBackend {
    factory: Mutex<Option<Factory>>,
    resolved: OnceLock<Arc<dyn SandboxBackend>>,
}

impl LazyBackend {
    fn resolve(&self) -> &Arc<dyn SandboxBackend> {
        self.resolved.get_or_init(|| {
            let factory = self
                .factory
                .lock()
                .expect("lazy backend factory mutex poisoned")
                .take()
                .expect("lazy backend factory already consumed");
            factory()
        })
    }
}

/// Builds a [`SandboxBackend`] that resolves `factory` at most once, on first use.
pub fn lazy_backend<F>(factory: F) -> Arc<dyn SandboxBackend>
where
    F: FnOnce() -> Arc<dyn SandboxBackend> + Send + 'static,
{
    Arc::new(LazyBackend {
        factory: Mutex::new(Some(Box::new(factory))),
        resolved: OnceLock::new(),
    })
}

impl SandboxBackend for LazyBackend {
    fn name(&self) -> &str {
        self.resolve().name()
    }

    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, adam_definitions::BoxError>> {
        self.resolve().create(input)
    }

    fn create_with_credential_restore_requirement(
        &self,
        input: SandboxBackendCreateInput,
        requirement: SandboxCredentialRestoreRequirement,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, adam_definitions::BoxError>> {
        self.resolve()
            .create_with_credential_restore_requirement(input, requirement)
    }

    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, adam_definitions::BoxError>> {
        self.resolve().prewarm(input)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_definitions::sandbox::SandboxBackendRuntimeContext;

    use super::*;

    struct CountingBackend {
        name: &'static str,
    }
    impl SandboxBackend for CountingBackend {
        fn name(&self) -> &str {
            self.name
        }
        fn create(
            &self,
            _input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, adam_definitions::BoxError>>
        {
            Box::pin(async { Err("unimplemented".into()) })
        }
        fn prewarm(
            &self,
            _input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, adam_definitions::BoxError>>
        {
            Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: false }) })
        }
    }

    struct GuardedBackend;
    impl SandboxBackend for GuardedBackend {
        fn name(&self) -> &str {
            "guarded"
        }
        fn create(
            &self,
            _input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, adam_definitions::BoxError>>
        {
            panic!("guarded lookup must never fall back to ordinary create")
        }
        fn create_with_credential_restore_requirement(
            &self,
            _input: SandboxBackendCreateInput,
            requirement: SandboxCredentialRestoreRequirement,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, adam_definitions::BoxError>>
        {
            assert_eq!(
                requirement,
                SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms
            );
            Box::pin(async { Err("guard-forwarded".into()) })
        }
        fn prewarm(
            &self,
            _input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, adam_definitions::BoxError>>
        {
            Box::pin(async { Err("unused".into()) })
        }
    }

    fn guard_input() -> SandboxBackendCreateInput {
        SandboxBackendCreateInput {
            template_key: None,
            session_key: "guard".into(),
            existing_metadata: None,
            tags: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: "/app".into(),
            },
        }
    }

    #[tokio::test]
    async fn forwards_guard_requirement_without_ordinary_fallback() {
        let backend = lazy_backend(|| Arc::new(GuardedBackend));
        let result = backend
            .create_with_credential_restore_requirement(
                guard_input(),
                SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms,
            )
            .await;
        let Err(error) = result else {
            panic!("fixture must report guard delegation")
        };
        assert_eq!(error.to_string(), "guard-forwarded");
    }

    #[tokio::test]
    async fn unsupported_guard_fails_without_ordinary_create() {
        // CountingBackend's ordinary path reports a distinct error; the inherited guard cannot call it.
        let backend = lazy_backend(|| {
            Arc::new(CountingBackend {
                name: "unsupported",
            })
        });
        let result = backend
            .create_with_credential_restore_requirement(
                guard_input(),
                SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms,
            )
            .await;
        let Err(error) = result else {
            panic!("unsupported guard must fail")
        };
        assert!(
            error
                .to_string()
                .contains("cannot verify credential-safe restoration")
        );
    }

    #[test]
    fn resolves_factory_once() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let backend = lazy_backend(move || {
            calls2.fetch_add(1, Ordering::SeqCst);
            Arc::new(CountingBackend { name: "picked" }) as Arc<dyn SandboxBackend>
        });
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.name(), "picked");
        assert_eq!(backend.name(), "picked");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn delegates_prewarm_and_create() {
        let backend = lazy_backend(|| Arc::new(CountingBackend { name: "x" }));
        let result = backend
            .prewarm(SandboxBackendPrewarmInput {
                template_key: "t".into(),
                bootstrap: None,
                log: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
                seed_files: vec![],
            })
            .await
            .unwrap();
        assert!(!result.reused);

        let create_err = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "s".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
            })
            .await;
        assert!(create_err.is_err());
    }
}
