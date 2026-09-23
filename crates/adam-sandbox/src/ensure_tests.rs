//! Port of `execution/sandbox/ensure.test.ts` (`describe("ensureSandboxAccess")`).
//!
//! eve's `ensureSandboxAccess` resolves the backend, template key and session key from the
//! runtime sandbox registry itself; adam's caller (`adam-session`'s sandbox provider) resolves
//! them and hands them in, so these cases drive [`ensure_sandbox_access`] with the already
//! resolved inputs eve's registry would have produced. eve's mocked prewarm collaborators
//! (`waitForDevelopmentSandboxPrewarm`, `waitForSandboxTemplatePrewarmLock`,
//! `prewarmAppSandboxes`) are the `before_templated_create` and `on_template_missing` hooks.
//!
//! Not ported here: "derives an inherited sandbox from the parent owner identity" — the parent
//! definition and node selection happen in `adam-session`'s `build_ensure_input`, over a compiled
//! bundle.

use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::BoxStream;
use adam_definitions::context::SessionAuth;
use adam_definitions::sandbox::{
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxCommandResult,
    SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions,
    SandboxRunOptions, SandboxSpawnOptions,
};
use adam_protocol::SessionTurn;
use bytes::Bytes;
use parking_lot::Mutex as SyncMutex;

use super::*;

fn session_info() -> SessionInfo {
    SessionInfo {
        id: "session_1".into(),
        auth: SessionAuth::default(),
        turn: SessionTurn {
            id: "turn_1".into(),
            sequence: 0,
        },
        parent: None,
    }
}

struct MockSession;
impl SandboxSession for MockSession {
    fn id(&self) -> &str {
        "sbx_session_auth"
    }
    fn resolve_path(&self, path: &str) -> String {
        path.to_string()
    }
    fn run(
        &self,
        _options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async { Err("unused".into()) })
    }
    fn spawn(
        &self,
        _options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("unused".into()) })
    }
    fn read_file(
        &self,
        _path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_binary_file(&self, _path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_text_file(
        &self,
        _options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn write_file(
        &self,
        _path: &str,
        _content: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_binary_file(
        &self,
        _path: &str,
        _content: Bytes,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_text_file(
        &self,
        _path: &str,
        _content: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn remove_path(
        &self,
        _options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

/// One created handle's recorded calls.
#[derive(Default)]
struct HandleCalls {
    delete: AtomicUsize,
    stop: AtomicUsize,
}

struct MockHandle {
    session_key: String,
    calls: Arc<HandleCalls>,
    fail_delete: bool,
}
impl SandboxBackendHandle for MockHandle {
    fn session(&self) -> Arc<dyn SandboxSession> {
        Arc::new(MockSession)
    }
    fn use_session(
        &self,
        _options: Option<adam_protocol::JsonValue>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
        Box::pin(async { Ok(Arc::new(MockSession) as Arc<dyn SandboxSession>) })
    }
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        let session_key = self.session_key.clone();
        Box::pin(async move {
            Ok(SandboxBackendSessionState {
                backend_name: "test".into(),
                metadata: serde_json::Map::new(),
                session_key,
            })
        })
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.calls.delete.fetch_add(1, Ordering::SeqCst);
        let fail = self.fail_delete;
        Box::pin(async move {
            if fail {
                Err("provider unreachable".into())
            } else {
                Ok(())
            }
        })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.calls.stop.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

/// eve's `createBackend()`: records every `create` input and the calls on every handle.
#[derive(Default)]
struct MockBackend {
    creates: SyncMutex<Vec<SandboxBackendCreateInput>>,
    handles: SyncMutex<Vec<Arc<HandleCalls>>>,
    /// Errors the next `create` calls fail with, in order.
    failures: SyncMutex<Vec<BoxError>>,
    fail_delete: bool,
}
impl MockBackend {
    fn create_count(&self) -> usize {
        self.creates.lock().len()
    }
}
impl SandboxBackend for MockBackend {
    fn name(&self) -> &str {
        "test"
    }
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.creates.lock().push(input.clone());
        let failure = {
            let mut failures = self.failures.lock();
            (!failures.is_empty()).then(|| failures.remove(0))
        };
        let calls = Arc::new(HandleCalls::default());
        self.handles.lock().push(calls.clone());
        let fail_delete = self.fail_delete;
        Box::pin(async move {
            if let Some(error) = failure {
                return Err(error);
            }
            Ok(Box::new(MockHandle {
                session_key: input.session_key,
                calls,
                fail_delete,
            }) as Box<dyn SandboxBackendHandle>)
        })
    }
    fn prewarm(
        &self,
        _input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: false }) })
    }
}

fn input(backend: Arc<MockBackend>) -> EnsureSandboxAccessInput {
    EnsureSandboxAccessInput {
        backend,
        template_key: None,
        session_key: "eve-sbx-ses-test-key".into(),
        app_root: "/app".into(),
        owns_sandbox: true,
        tags: None,
        state: None,
        on_session: None,
        session: session_info(),
        on_template_missing: None,
        before_templated_create: None,
        run_on_session_step: None,
    }
}

/// A counting `on_session` hook that records the session id it saw.
fn counting_on_session(calls: Arc<SyncMutex<Vec<String>>>) -> SandboxOnSessionFn {
    Arc::new(move |ctx| {
        let calls = calls.clone();
        Box::pin(async move {
            calls.lock().push(ctx.session.id.clone());
            Ok(())
        })
    })
}

fn counting_hook(calls: Arc<AtomicUsize>) -> OnTemplateMissingFn {
    Arc::new(move || {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    })
}

fn missing_template() -> SandboxTemplateNotProvisionedError {
    SandboxTemplateNotProvisionedError {
        backend_name: "test".into(),
        template_key: "missing-template".into(),
    }
}

#[tokio::test]
async fn waits_for_background_dev_prewarm_before_creating_a_templated_sandbox() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let released = Arc::new(tokio::sync::Mutex::new(Some(released)));
    let waited = Arc::new(AtomicUsize::new(0));
    let mut input = input(backend.clone());
    input.template_key = Some("eve-sbx-tpl-test".into());
    let waited_in_hook = waited.clone();
    input.before_templated_create = Some(Arc::new(move || {
        let released = released.clone();
        let waited = waited_in_hook.clone();
        Box::pin(async move {
            waited.fetch_add(1, Ordering::SeqCst);
            if let Some(released) = released.lock().await.take() {
                let _ = released.await;
            }
            Ok(())
        })
    }));
    let access = ensure_sandbox_access(input);
    let get = tokio::spawn({
        let access = access.clone();
        async move {
            access
                .get()
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        }
    });
    while waited.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(backend.create_count(), 0);
    release.send(()).unwrap();
    get.await.unwrap().unwrap();
    assert_eq!(backend.create_count(), 1);
}

#[tokio::test]
async fn prewarms_and_retries_once_when_a_templated_sandbox_is_missing_at_first_use() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    backend.failures.lock().push(Box::new(missing_template()));
    let prewarms = Arc::new(AtomicUsize::new(0));
    let mut input = input(backend.clone());
    input.template_key = Some("missing-template".into());
    input.on_template_missing = Some(counting_hook(prewarms.clone()));
    ensure_sandbox_access(input).get().await.unwrap();
    assert_eq!(prewarms.load(Ordering::SeqCst), 1);
    assert_eq!(backend.create_count(), 2);
}

/// A backend error that wraps the typed error, as a separately built copy of a backend (eve's
/// "dev-runtime copy" whose error class is a different constructor) surfaces it.
#[derive(Debug)]
struct WrappedBackendError(SandboxTemplateNotProvisionedError);
impl std::fmt::Display for WrappedBackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "backend create failed")
    }
}
impl std::error::Error for WrappedBackendError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

#[tokio::test]
async fn prewarms_and_retries_when_a_dev_runtime_copy_reports_a_missing_template() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    backend
        .failures
        .lock()
        .push(Box::new(WrappedBackendError(missing_template())));
    let prewarms = Arc::new(AtomicUsize::new(0));
    let mut input = input(backend.clone());
    input.template_key = Some("missing-template".into());
    input.on_template_missing = Some(counting_hook(prewarms.clone()));
    ensure_sandbox_access(input).get().await.unwrap();
    assert_eq!(prewarms.load(Ordering::SeqCst), 1);
    assert_eq!(backend.create_count(), 2);
}

#[tokio::test]
async fn opens_dev_snapshot_artifact_sandboxes_with_the_authored_app_root() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let waited = Arc::new(AtomicUsize::new(0));
    let mut input = input(backend.clone());
    // The authored app root, not the dev runtime's snapshot copy of it.
    input.app_root = "/authored/app".into();
    input.template_key = Some("eve-sbx-tpl-test".into());
    input.before_templated_create = Some(counting_hook(waited.clone()));
    ensure_sandbox_access(input).get().await.unwrap();
    assert_eq!(waited.load(Ordering::SeqCst), 1);
    assert_eq!(
        backend.creates.lock()[0].runtime_context,
        SandboxBackendRuntimeContext {
            app_root: "/authored/app".into()
        }
    );
}

#[tokio::test]
async fn runs_on_session_inside_the_active_eve_context() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let seen = Arc::new(SyncMutex::new(Vec::new()));
    let wrapped = Arc::new(AtomicUsize::new(0));
    let mut input = input(backend);
    input.on_session = Some(counting_on_session(seen.clone()));
    let wrapped_in_step = wrapped.clone();
    input.run_on_session_step = Some(Arc::new(move |callback| {
        let wrapped = wrapped_in_step.clone();
        Box::pin(async move {
            wrapped.fetch_add(1, Ordering::SeqCst);
            callback.await
        })
    }));
    ensure_sandbox_access(input).get().await.unwrap();
    assert_eq!(wrapped.load(Ordering::SeqCst), 1);
    assert_eq!(seen.lock().clone(), vec!["session_1".to_string()]);
}

#[tokio::test]
async fn reattaches_with_persisted_metadata_and_skips_on_session_when_the_session_key_matches() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let seen = Arc::new(SyncMutex::new(Vec::new()));
    let mut first_input = input(backend.clone());
    first_input.on_session = Some(counting_on_session(seen.clone()));
    let first = ensure_sandbox_access(first_input);
    first.get().await.unwrap();
    first.capture_state().await.unwrap();
    let state = first.snapshot().await;
    assert_eq!(seen.lock().len(), 1);

    let mut second_input = input(backend.clone());
    second_input.on_session = Some(counting_on_session(seen.clone()));
    second_input.state = Some(state);
    ensure_sandbox_access(second_input).get().await.unwrap();

    assert_eq!(seen.lock().len(), 1);
    assert_eq!(
        backend.creates.lock()[1].existing_metadata,
        Some(serde_json::Map::new())
    );
}

#[tokio::test]
async fn re_runs_on_session_and_drops_stale_metadata_when_the_session_key_rotates() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let seen = Arc::new(SyncMutex::new(Vec::new()));
    let mut input = input(backend.clone());
    input.on_session = Some(counting_on_session(seen.clone()));
    let mut metadata = serde_json::Map::new();
    metadata.insert("sandboxName".into(), "stale".into());
    input.state = Some(SandboxState {
        initialized: true,
        session: Some(SandboxBackendSessionState {
            backend_name: "test".into(),
            metadata,
            session_key: "eve-sbx-ses-test-stale-key".into(),
        }),
    });
    ensure_sandbox_access(input).get().await.unwrap();
    assert_eq!(seen.lock().len(), 1);
    assert_eq!(backend.creates.lock()[0].existing_metadata, None);
}

#[tokio::test]
async fn does_not_pass_bootstrap_or_seed_files_to_runtime_create() {
    // `SandboxBackendCreateInput` has no bootstrap or seed-file fields at all: a templated create
    // carries only the keys, the reattach metadata, the tags and the runtime context.
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let mut input = input(backend.clone());
    input.template_key = Some("eve-sbx-tpl-test".into());
    ensure_sandbox_access(input).get().await.unwrap();
    let SandboxBackendCreateInput {
        template_key,
        session_key,
        existing_metadata,
        tags,
        runtime_context,
    } = backend.creates.lock()[0].clone();
    assert_eq!(template_key.as_deref(), Some("eve-sbx-tpl-test"));
    assert_eq!(session_key, "eve-sbx-ses-test-key");
    assert_eq!(existing_metadata, None);
    assert_eq!(tags, None);
    assert_eq!(runtime_context.app_root, "/app");
}

#[tokio::test]
async fn passes_a_null_template_key_for_sandboxes_with_no_bootstrap_or_seed_files() {
    // The key itself is derived by `adam-runtime` (`create_runtime_sandbox_template_plan` is
    // `None` without bootstrap or workspace content); a templated wait never runs for it.
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let waited = Arc::new(AtomicUsize::new(0));
    let mut input = input(backend.clone());
    input.before_templated_create = Some(counting_hook(waited.clone()));
    ensure_sandbox_access(input).get().await.unwrap();
    assert_eq!(backend.creates.lock()[0].template_key, None);
    assert_eq!(waited.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn passes_runtime_tags_to_the_sandbox_backend() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let tags: SandboxBackendTags = [
        ("agent", "weather-agent"),
        ("channel", "http"),
        ("sessionId", "session_1"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    let mut input = input(backend.clone());
    input.tags = Some(tags.clone());
    ensure_sandbox_access(input).get().await.unwrap();
    assert_eq!(backend.creates.lock()[0].tags, Some(tags));
}

#[tokio::test]
async fn tracks_created_handles_for_server_shutdown() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    crate::active_handles::clear_active_sandbox_handles_for_test();
    let backend = Arc::new(MockBackend::default());
    ensure_sandbox_access(input(backend)).get().await.unwrap();
    assert_eq!(crate::active_handles::count_active_sandbox_handles(), 1);
    crate::active_handles::shutdown_active_sandbox_handles(None).await;
    assert_eq!(crate::active_handles::count_active_sandbox_handles(), 0);
}

#[tokio::test]
async fn delegates_authored_stops_to_the_backend_handle() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    ensure_sandbox_access(input(backend.clone()))
        .stop()
        .await
        .unwrap();
    assert_eq!(backend.handles.lock()[0].stop.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn deletes_the_sandbox_and_reprovisions_a_fresh_handle_on_the_next_access() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend::default());
    let seen = Arc::new(SyncMutex::new(Vec::new()));
    let mut input = input(backend.clone());
    input.on_session = Some(counting_on_session(seen.clone()));
    let access = ensure_sandbox_access(input);

    access
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
    assert_eq!(
        access.snapshot().await,
        SandboxState {
            initialized: false,
            session: None,
        }
    );
    access.get().await.unwrap();

    assert_eq!(backend.create_count(), 2);
    assert_eq!(seen.lock().len(), 2);
    assert_eq!(backend.handles.lock()[0].delete.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn preserves_the_current_handle_and_state_when_deletion_fails() {
    let _guard = crate::active_handles::registry_test_lock().lock().await;
    let backend = Arc::new(MockBackend {
        fail_delete: true,
        ..Default::default()
    });
    let access = ensure_sandbox_access(input(backend.clone()));

    let error = access
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("provider unreachable"));
    access.get().await.unwrap();

    assert_eq!(backend.create_count(), 1);
    access.capture_state().await.unwrap();
    let state = access.snapshot().await;
    assert!(state.initialized);
    assert_eq!(state.session.unwrap().backend_name, "test");
}

#[tokio::test]
async fn rejects_deletion_from_a_session_that_does_not_own_the_shared_sandbox() {
    let backend = Arc::new(MockBackend::default());
    let mut input = input(backend.clone());
    input.owns_sandbox = false;
    let error = ensure_sandbox_access(input)
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Only the owning session can delete a shared sandbox")
    );
    assert_eq!(backend.create_count(), 0);
}
