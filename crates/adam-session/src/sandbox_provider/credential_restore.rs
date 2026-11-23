//! A private runtime requirement chosen from the resolved channel, never from backend tags.
use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxCredentialRestoreRequirement, SandboxTerminalCleanupInput,
};
use adam_definitions::{BoxError, BoxFuture};

/// Resolve the native origin from the retained definition, never from its route-derived alias.
pub(super) fn github_source_id(
    bundle: &adam_runtime::runtime_context_keys::CompiledBundle,
    adapter: &adam_channel::adapter::ChannelAdapter,
) -> Option<String> {
    github_source_id_from(&bundle.node.channels, adapter)
}

fn github_source_id_from(
    channels: &[adam_runtime::types::ResolvedChannelDefinition],
    adapter: &adam_channel::adapter::ChannelAdapter,
) -> Option<String> {
    let origin = crate::channel_source::resolve_channel_origin(channels, adapter)?;
    (origin.native_kind == "github").then_some(origin.source.source_id)
}

pub(super) fn guard_backend(backend: Arc<dyn SandboxBackend>) -> Arc<dyn SandboxBackend> {
    Arc::new(CredentialRestoreGuardBackend(backend))
}
struct CredentialRestoreGuardBackend(Arc<dyn SandboxBackend>);
impl SandboxBackend for CredentialRestoreGuardBackend {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn supports_terminal_lookup(&self) -> bool {
        self.0.supports_terminal_lookup()
    }
    fn lookup_terminal_state<'a>(
        &'a self,
        session_id: &'a str,
        session_key: &'a str,
    ) -> BoxFuture<
        'a,
        Result<Option<adam_definitions::sandbox::SandboxBackendSessionState>, BoxError>,
    > {
        self.0.lookup_terminal_state(session_id, session_key)
    }
    fn cleanup_terminal(
        &self,
        input: SandboxTerminalCleanupInput,
    ) -> BoxFuture<'_, Result<adam_protocol::JsonValue, BoxError>> {
        self.0.cleanup_terminal(input)
    }
    fn acknowledge_terminal_cleanup(
        &self,
        input: SandboxTerminalCleanupInput,
        receipt: adam_protocol::JsonValue,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.acknowledge_terminal_cleanup(input, receipt)
    }
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.0.create_with_credential_restore_requirement(
            input,
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms,
        )
    }
    fn create_with_credential_restore_requirement(
        &self,
        input: SandboxBackendCreateInput,
        requirement: SandboxCredentialRestoreRequirement,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.0
            .create_with_credential_restore_requirement(input, requirement)
    }
    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        self.0.prewarm(input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::sandbox::SandboxBackendRuntimeContext;
    use parking_lot::Mutex;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct RecordedBackend {
        creates: AtomicUsize,
        guarded: Mutex<
            Vec<(
                SandboxBackendCreateInput,
                SandboxCredentialRestoreRequirement,
            )>,
        >,
        prewarms: AtomicUsize,
    }
    impl SandboxBackend for RecordedBackend {
        fn name(&self) -> &str {
            "recorded"
        }
        fn create(
            &self,
            _: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            self.creates.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err("ordinary-create".into()) })
        }
        fn create_with_credential_restore_requirement(
            &self,
            input: SandboxBackendCreateInput,
            requirement: SandboxCredentialRestoreRequirement,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            self.guarded.lock().push((input, requirement));
            Box::pin(async { Err("guarded-create".into()) })
        }
        fn prewarm(
            &self,
            input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
            assert_eq!(input.template_key, "template");
            self.prewarms.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: true }) })
        }
    }
    fn input(tag: &str) -> SandboxBackendCreateInput {
        SandboxBackendCreateInput {
            template_key: Some("template".into()),
            session_key: "session".into(),
            existing_metadata: Some(json!({"opaque":"retained"}).as_object().unwrap().clone()),
            tags: Some(std::collections::BTreeMap::from([(
                "channel".into(),
                tag.into(),
            )])),
            runtime_context: SandboxBackendRuntimeContext {
                app_root: "/app".into(),
            },
        }
    }
    #[tokio::test]
    async fn strict_backend_preserves_tags_and_delegates_name_prewarm_and_both_create_methods() {
        let inner = Arc::new(RecordedBackend::default());
        let backend = guard_backend(inner.clone());
        assert_eq!(backend.name(), "recorded");
        assert!(backend.create(input("slack")).await.is_err());
        assert!(
            backend
                .create_with_credential_restore_requirement(
                    input("other"),
                    SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms
                )
                .await
                .is_err()
        );
        assert_eq!(inner.creates.load(Ordering::SeqCst), 0);
        {
            let inputs = inner.guarded.lock();
            assert_eq!(inputs.len(), 2);
            assert_eq!(inputs[0].0.session_key, "session");
            assert_eq!(
                inputs[0].0.existing_metadata.as_ref().unwrap()["opaque"],
                "retained"
            );
            assert_eq!(inputs[0].0.tags.as_ref().unwrap()["channel"], "slack");
            assert_eq!(
                inputs[0].1,
                SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms
            );
        }
        let result = backend
            .prewarm(SandboxBackendPrewarmInput {
                template_key: "template".into(),
                bootstrap: None,
                log: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: "/app".into(),
                },
                seed_files: vec![],
            })
            .await
            .unwrap();
        assert!(result.reused);
        assert_eq!(inner.prewarms.load(Ordering::SeqCst), 1);
    }
    fn resolved_channel(
        kind: &str,
        alias: &str,
        source: &str,
    ) -> adam_runtime::types::ResolvedChannelDefinition {
        use adam_channel::define_channel::{ChannelDefinition, define_channel};
        let native = define_channel(ChannelDefinition::<()>::new(vec![]).kind_hint(kind));
        let mut resolved = adam_channel::resolved::framework_channel_definition(
            alias,
            adam_definitions::channel::ChannelRouteMethod::Post,
            "/fixture",
            adam_channel::routes::route_handler(|_, _| async {
                Ok(adam_channel::http::ChannelResponse::ok_json(
                    &serde_json::json!({}),
                ))
            }),
            format!("channels/{alias}.rs"),
            source,
        );
        let mut adapter = native.adapter.clone();
        adapter.kind = format!("channel:{alias}");
        resolved.definition = Some(native);
        resolved.adapter = Some(adapter);
        resolved
    }

    #[test]
    fn native_origin_requires_exact_source_behavior_and_does_not_infer_from_route_alias() {
        let github = resolved_channel("github", "remote_git", "source:remote");
        let adapter = github.adapter.as_ref().unwrap().clone();
        assert_eq!(
            github_source_id_from(std::slice::from_ref(&github), &adapter).as_deref(),
            Some("source:remote")
        );
        let named_github = resolved_channel("slack", "github", "source:other");
        assert!(
            github_source_id_from(
                std::slice::from_ref(&named_github),
                named_github.adapter.as_ref().unwrap()
            )
            .is_none()
        );
        let other_behavior = resolved_channel("github", "remote_git", "source:remote");
        assert!(
            github_source_id_from(
                std::slice::from_ref(&github),
                other_behavior.adapter.as_ref().unwrap()
            )
            .is_none()
        );
        let mut ambiguous = github.clone();
        ambiguous.source_id = "different-source".into();
        assert!(github_source_id_from(&[github.clone(), ambiguous], &adapter).is_none());
        assert_eq!(
            github_source_id_from(&[github.clone(), github], &adapter).as_deref(),
            Some("source:remote")
        );
    }
    struct UnsupportedBackend(AtomicUsize);
    impl SandboxBackend for UnsupportedBackend {
        fn name(&self) -> &str {
            "old"
        }
        fn create(
            &self,
            _: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err("must not reach legacy create".into()) })
        }
        fn prewarm(
            &self,
            _: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
            Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: false }) })
        }
    }
    #[tokio::test]
    async fn unsupported_guard_refuses_without_falling_back_to_ordinary_create() {
        let inner = Arc::new(UnsupportedBackend(AtomicUsize::new(0)));
        assert!(
            guard_backend(inner.clone())
                .create(input("github"))
                .await
                .is_err()
        );
        assert_eq!(inner.0.load(Ordering::SeqCst), 0);
    }
}
