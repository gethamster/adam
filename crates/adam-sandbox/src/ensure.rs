//! Creates or reattaches the live sandbox for one step execution, returning a
//! [`SandboxAccess`] suitable for installing under `adam_context::SANDBOX_KEY`
//! (`execution/sandbox/ensure.ts`).
//!
//! This is the per-process live-handle cache: [`InstalledSandboxAccess`] holds at most one live
//! [`SandboxBackendHandle`] per sandbox, created lazily and rehydrated from `state` (the
//! persisted [`SandboxState`]) when the durable session reattaches after a restart. Unlike eve,
//! which walks the compiled agent graph and the runtime sandbox registry inline
//! (`RuntimeSandboxRegistry`, `createRuntimeSandboxKeys`, `createRuntimeSandboxTemplatePlan` —
//! all `adam-compiler`/`adam-runtime` types `adam-sandbox` must not depend on), this module takes
//! the already-resolved backend, template key and session key as input; the caller (adam-session,
//! composing with adam-runtime) is responsible for that resolution and for retrying prewarm on
//! [`SandboxTemplateNotProvisionedError`] via the optional `on_template_missing` hook.
//!
//! `InstalledSandboxAccess`'s internal `create_handle` tracks a freshly created handle with
//! [`track_active_sandbox_handle`] only once its `on_session` hook (if any) has succeeded,
//! matching eve's `resolveHandle`: a setup failure must not leave a handle counted as active when
//! it was never installed into the slot (`execution/sandbox/ensure.test.ts`'s "retries session
//! setup after a selector failure").

use std::sync::{Arc, Weak};

use adam_context::sandbox_access::SandboxAccess;
use adam_definitions::context::SessionInfo;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    SandboxBackendSessionState, SandboxBackendTags, SandboxDeleteOptions, SandboxOnSessionFn,
    SandboxSession, SandboxSessionContext, SandboxTemplateNotProvisionedError,
};
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture};
use tokio::sync::Mutex;

use crate::active_handles::{track_active_sandbox_handle, untrack_active_sandbox_handle};
use crate::skills::SandboxSkillHandle;
use crate::state::SandboxState;

/// A hook run when `backend.create()` reports the requested template was never provisioned
/// (typically: prewarm the compiled graph's templates, then let `ensure_sandbox_access` retry
/// `create()` once more), mirroring eve's `createBackendHandleWithPrewarmRetry`.
pub type OnTemplateMissingFn =
    Arc<dyn Fn() -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// Wraps invocation of the sandbox's `on_session` hook, for a caller (adam-session) that needs
/// to run it inside a durable workflow step. Defaults to calling the hook directly.
pub type RunOnSessionStepFn = Arc<
    dyn Fn(BoxFuture<'static, Result<(), BoxError>>) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// The `use(options?)` closure a bootstrap/on_session context hands authored code, matching
/// `SandboxSessionContext::use_session`'s field type.
type UseSessionFn = Arc<
    dyn Fn(
            Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
        + Send
        + Sync,
>;

pub struct EnsureSandboxAccessInput {
    pub backend: Arc<dyn SandboxBackend>,
    /// `None` means prewarm was intentionally skipped for this sandbox (no bootstrap, no seed
    /// files); backends open a fresh session from their default base runtime in that case.
    pub template_key: Option<String>,
    pub session_key: String,
    pub app_root: String,
    /// Whether this durable session owns the sandbox lifecycle; only the owner may `delete()` a
    /// shared sandbox.
    pub owns_sandbox: bool,
    pub tags: Option<SandboxBackendTags>,
    /// Persisted state from a previous step, if any (reattach).
    pub state: Option<SandboxState>,
    pub on_session: Option<SandboxOnSessionFn>,
    pub session: SessionInfo,
    pub on_template_missing: Option<OnTemplateMissingFn>,
    /// Awaited before every templated `create()` (a `template_key` is set): waits out a
    /// background development prewarm and any other process's in-flight prewarm of the same
    /// template (`waitForDevelopmentSandboxPrewarm` + `waitForSandboxTemplatePrewarmLock`), so a
    /// session never opens from a half-built template.
    pub before_templated_create: Option<OnTemplateMissingFn>,
    pub run_on_session_step: Option<RunOnSessionStepFn>,
}

/// Creates the [`SandboxAccess`] that runs the lazy create/reattach dance for one sandbox across
/// the steps of a durable session.
pub fn ensure_sandbox_access(input: EnsureSandboxAccessInput) -> Arc<InstalledSandboxAccess> {
    let (initialized, persisted_session) = match input.state {
        Some(state) => (state.initialized, state.session),
        None => (false, None),
    };
    Arc::new_cyclic(
        |weak: &Weak<InstalledSandboxAccess>| InstalledSandboxAccess {
            backend: input.backend,
            template_key: input.template_key,
            session_key: input.session_key,
            app_root: input.app_root,
            owns_sandbox: input.owns_sandbox,
            tags: input.tags,
            on_session: input.on_session,
            session: input.session,
            on_template_missing: input.on_template_missing,
            before_templated_create: input.before_templated_create,
            run_on_session_step: input.run_on_session_step,
            self_ref: weak.clone(),
            slot: Mutex::new(Slot {
                initialized,
                persisted_session,
                handle: None,
                explicitly_deleted: false,
            }),
        },
    )
}

struct Slot {
    initialized: bool,
    persisted_session: Option<SandboxBackendSessionState>,
    handle: Option<Arc<dyn SandboxBackendHandle>>,
    /// Only a successful owning delete can authorize clearing an earlier durable checkpoint.
    explicitly_deleted: bool,
}

/// The per-process live-handle cache for one sandbox, rehydrated per step from persisted state.
pub struct InstalledSandboxAccess {
    backend: Arc<dyn SandboxBackend>,
    template_key: Option<String>,
    session_key: String,
    app_root: String,
    owns_sandbox: bool,
    tags: Option<SandboxBackendTags>,
    on_session: Option<SandboxOnSessionFn>,
    session: SessionInfo,
    on_template_missing: Option<OnTemplateMissingFn>,
    before_templated_create: Option<OnTemplateMissingFn>,
    run_on_session_step: Option<RunOnSessionStepFn>,
    self_ref: Weak<InstalledSandboxAccess>,
    slot: Mutex<Slot>,
}

impl InstalledSandboxAccess {
    /// The full `{initialized, session}` durable record eve's `SandboxState` carries, for a
    /// caller (adam-session) that persists that wrapper shape on the harness session. The
    /// `adam_context::SandboxAccess::capture_state` trait method only returns the inner
    /// `SandboxBackendSessionState`; this inherent method exposes the `initialized` flag eve's
    /// wrapper also tracks.
    pub async fn snapshot(&self) -> SandboxState {
        let slot = self.slot.lock().await;
        SandboxState {
            initialized: slot.initialized,
            session: slot.persisted_session.clone(),
        }
    }

    async fn get_handle(&self) -> Result<Arc<dyn SandboxBackendHandle>, BoxError> {
        let mut slot = self.slot.lock().await;
        self.get_or_create_handle(&mut slot).await
    }

    async fn get_or_create_handle(
        &self,
        slot: &mut Slot,
    ) -> Result<Arc<dyn SandboxBackendHandle>, BoxError> {
        if let Some(handle) = &slot.handle {
            return Ok(handle.clone());
        }
        let handle = self.create_handle(slot).await?;
        slot.handle = Some(handle.clone());
        slot.explicitly_deleted = false;
        Ok(handle)
    }

    async fn create_handle(
        &self,
        slot: &mut Slot,
    ) -> Result<Arc<dyn SandboxBackendHandle>, BoxError> {
        // A persisted record only reattaches when it names the sandbox this input derives; a
        // rotated backend or session key means a fresh sandbox, so per-session initialization
        // (`on_session`) must run again even though the durable state says it already did.
        let reattach = slot
            .persisted_session
            .as_ref()
            .filter(|persisted| {
                persisted.backend_name == self.backend.name()
                    && persisted.session_key == self.session_key
            })
            .cloned();
        if self.template_key.is_some()
            && let Some(wait) = &self.before_templated_create
        {
            wait().await?;
        }
        if reattach.is_none() {
            slot.initialized = false;
        }

        let mut tags = self.tags.clone().unwrap_or_default();
        tags.remove("adam.ownerTurnSequence");
        if self.owns_sandbox {
            tags.insert(
                "adam.ownerTurnSequence".into(),
                self.session.turn.sequence.to_string(),
            );
        }
        let create_input = SandboxBackendCreateInput {
            template_key: self.template_key.clone(),
            session_key: self.session_key.clone(),
            existing_metadata: reattach.map(|r| r.metadata),
            tags: Some(tags),
            runtime_context: SandboxBackendRuntimeContext {
                app_root: self.app_root.clone(),
            },
        };

        let handle: Arc<dyn SandboxBackendHandle> =
            Arc::from(self.create_with_retry(create_input).await?);

        if !slot.initialized {
            if let Some(on_session) = &self.on_session {
                let handle_for_use = handle.clone();
                let use_session: UseSessionFn = Arc::new(move |options| {
                    let handle = handle_for_use.clone();
                    Box::pin(async move { handle.use_session(options).await })
                });
                let ctx = SandboxSessionContext {
                    session: self.session.clone(),
                    use_session,
                };
                let fut: BoxFuture<'static, Result<(), BoxError>> = on_session(ctx);
                // Tracked only once setup succeeds (below), matching eve's
                // `resolveHandle`: a setup failure must not leave a handle counted as
                // active when it was never installed into the slot (`execution/sandbox/
                // ensure.test.ts`'s "retries session setup after a selector failure").
                match &self.run_on_session_step {
                    Some(wrap) => wrap(fut).await?,
                    None => fut.await?,
                }
            }
            slot.initialized = true;
        }

        track_active_sandbox_handle(self.backend.name(), &self.session_key, handle.clone());

        Ok(handle)
    }

    async fn create_with_retry(
        &self,
        input: SandboxBackendCreateInput,
    ) -> Result<Box<dyn SandboxBackendHandle>, BoxError> {
        match self.backend.create(input.clone()).await {
            Ok(handle) => Ok(handle),
            Err(error) => {
                let should_retry = input.template_key.is_some()
                    && self.on_template_missing.is_some()
                    && is_template_not_provisioned(error.as_ref());
                if !should_retry {
                    return Err(error);
                }
                let recover = self.on_template_missing.as_ref().expect("checked above");
                recover().await?;
                self.backend.create(input).await
            }
        }
    }
}

/// `SandboxTemplateNotProvisionedError.is`: the typed error anywhere in the error's source chain,
/// so a backend (or a copy of one loaded by a dev runtime) that wraps it is still recognized.
fn is_template_not_provisioned(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(candidate) = current {
        if candidate.is::<SandboxTemplateNotProvisionedError>() {
            return true;
        }
        current = candidate.source();
    }
    false
}

impl SandboxAccess for InstalledSandboxAccess {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async move {
            self.capture_state_for_commit().await?.ok_or_else(|| {
                "the sandbox was deleted this step; no reconnect record remains".into()
            })
        })
    }

    fn capture_state_for_commit(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxBackendSessionState>, BoxError>> {
        Box::pin(async move {
            let mut slot = self.slot.lock().await;
            if let Some(handle) = slot.handle.clone() {
                let captured = handle.capture_state().await?;
                slot.persisted_session = Some(captured.clone());
                return Ok(Some(captured));
            }
            if slot.explicitly_deleted {
                return Ok(None);
            }
            slot.persisted_session.clone().map(Some).ok_or_else(|| {
                "the sandbox was never accessed this step; nothing to capture".into()
            })
        })
    }

    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        Box::pin(async move { Ok(Some(self.get_handle().await?.session())) })
    }

    fn supports_delete(&self) -> bool {
        true
    }

    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if !self.owns_sandbox {
                return Err(
                    "Only the owning session can delete a shared sandbox. Delete it from the parent session instead."
                        .into(),
                );
            }
            // Keep deletion and forgetting the slot together: another access must not reuse a
            // handle being deleted or have its newly opened replacement cleared here.
            let mut slot = self.slot.lock().await;
            let handle = self.get_or_create_handle(&mut slot).await?;
            handle.delete(options).await?;
            untrack_active_sandbox_handle(self.backend.name(), &self.session_key, &handle);
            slot.handle = None;
            slot.initialized = false;
            slot.persisted_session = None;
            slot.explicitly_deleted = true;
            Ok(())
        })
    }

    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move { self.get_handle().await?.stop().await })
    }

    fn skill_handle(&self, identifier: &str) -> Box<dyn SkillHandle> {
        let access = self
            .self_ref
            .upgrade()
            .expect("InstalledSandboxAccess outlives every skill handle it hands out");
        Box::new(SandboxSkillHandle {
            name: identifier.to_string(),
            get_session: Arc::new(move || {
                let access = access.clone();
                Box::pin(async move { access.get_handle().await.map(|handle| handle.session()) })
            }),
        })
    }
}

#[cfg(test)]
mod tests {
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
            id: "sess-1".into(),
            auth: SessionAuth::default(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
            parent: None,
        }
    }

    struct FakeSession(&'static str);
    impl SandboxSession for FakeSession {
        fn id(&self) -> &str {
            self.0
        }
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn run(
            &self,
            _options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            Box::pin(async {
                Ok(SandboxCommandResult {
                    exit_code: 0,
                    stdout: String::new(),
                    stderr: String::new(),
                })
            })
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
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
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
            _data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn write_binary_file(
            &self,
            _path: &str,
            _data: Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            _text: String,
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

    struct FakeHandle {
        shutdown_calls: Arc<AtomicUsize>,
    }
    impl SandboxBackendHandle for FakeHandle {
        fn session(&self) -> Arc<dyn SandboxSession> {
            Arc::new(FakeSession("fake"))
        }
        fn use_session(
            &self,
            _options: Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
            Box::pin(async { Ok(Arc::new(FakeSession("fake")) as Arc<dyn SandboxSession>) })
        }
        fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
            Box::pin(async {
                Ok(SandboxBackendSessionState {
                    backend_name: "fake".into(),
                    metadata: serde_json::Map::new(),
                    session_key: "sk".into(),
                })
            })
        }
        fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    struct FakeBackend {
        create_calls: Arc<AtomicUsize>,
    }
    impl SandboxBackend for FakeBackend {
        fn name(&self) -> &str {
            "fake"
        }
        fn create(
            &self,
            _input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            self.create_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(Box::new(FakeHandle {
                    shutdown_calls: Arc::new(AtomicUsize::new(0)),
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

    fn base_input(backend: Arc<dyn SandboxBackend>) -> EnsureSandboxAccessInput {
        EnsureSandboxAccessInput {
            backend,
            template_key: None,
            session_key: "sess-key".into(),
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

    #[tokio::test]
    async fn get_creates_the_handle_exactly_once_across_repeated_calls() {
        let _guard = crate::active_handles::registry_test_lock().lock().await;
        let create_calls = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(FakeBackend {
            create_calls: create_calls.clone(),
        });
        let access = ensure_sandbox_access(base_input(backend));
        access.get().await.unwrap();
        access.get().await.unwrap();
        assert_eq!(create_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn on_session_runs_once_then_is_skipped_on_later_gets() {
        let _guard = crate::active_handles::registry_test_lock().lock().await;
        let create_calls = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(FakeBackend {
            create_calls: create_calls.clone(),
        });
        let on_session_calls = Arc::new(SyncMutex::new(0usize));
        let on_session_calls2 = on_session_calls.clone();
        let mut input = base_input(backend);
        input.on_session = Some(Arc::new(move |_ctx| {
            let calls = on_session_calls2.clone();
            Box::pin(async move {
                *calls.lock() += 1;
                Ok(())
            })
        }));
        let access = ensure_sandbox_access(input);
        access.get().await.unwrap();
        access.get().await.unwrap();
        assert_eq!(*on_session_calls.lock(), 1);
    }

    #[tokio::test]
    async fn delete_requires_ownership() {
        let backend = Arc::new(FakeBackend {
            create_calls: Arc::new(AtomicUsize::new(0)),
        });
        let mut input = base_input(backend);
        input.owns_sandbox = false;
        let access = ensure_sandbox_access(input);
        let error = access.delete(SandboxDeleteOptions::default()).await;
        assert!(error.is_err());
    }

    #[tokio::test]
    async fn delete_resets_the_slot_so_a_later_get_recreates() {
        let _guard = crate::active_handles::registry_test_lock().lock().await;
        let create_calls = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(FakeBackend {
            create_calls: create_calls.clone(),
        });
        let access = ensure_sandbox_access(base_input(backend));
        access.get().await.unwrap();
        access
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        access.get().await.unwrap();
        assert_eq!(create_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn capture_state_falls_back_to_persisted_session_without_a_live_handle() {
        let backend = Arc::new(FakeBackend {
            create_calls: Arc::new(AtomicUsize::new(0)),
        });
        let mut input = base_input(backend);
        input.state = Some(SandboxState {
            initialized: true,
            session: Some(SandboxBackendSessionState {
                backend_name: "fake".into(),
                metadata: serde_json::Map::new(),
                session_key: "sess-key".into(),
            }),
        });
        let access = ensure_sandbox_access(input);
        let captured = access.capture_state().await.unwrap();
        assert_eq!(captured.session_key, "sess-key");
    }

    #[tokio::test]
    async fn capture_state_errors_when_nothing_was_ever_captured() {
        let backend = Arc::new(FakeBackend {
            create_calls: Arc::new(AtomicUsize::new(0)),
        });
        let access = ensure_sandbox_access(base_input(backend));
        assert!(access.capture_state().await.is_err());
    }

    #[tokio::test]
    async fn skill_handle_resolves_the_live_session_lazily() {
        let backend = Arc::new(FakeBackend {
            create_calls: Arc::new(AtomicUsize::new(0)),
        });
        let access = ensure_sandbox_access(base_input(backend));
        let handle = access.skill_handle("greeter");
        assert_eq!(handle.name(), "greeter");
    }
}

#[cfg(test)]
#[path = "ensure_tests.rs"]
mod ensure_tests;
