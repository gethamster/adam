//! `context/accessors.integration.test.ts`, `context/build-base-tool-context.integration.test.ts`,
//! `context/run-step.ts` provider lifecycle, and the session provider.
//!
//! adapted (`context/build-base-tool-context.integration.test.ts`, `context/accessors.integration.test.ts`):
//! "forwards the configured environment", "accepts the configured sandbox environment", "rejects a
//! sandbox environment that is not active for the session" all exercise eve's `SandboxEnvironment`
//! identity matching (`getSandbox(environment)` rejecting a mismatched environment), which only
//! `VercelSandbox` produces. adam's `SandboxAccess` has no environment concept and no Vercel Sandbox
//! backend (see the already-adapted "prefers Vercel Sandbox when deploying on Vercel" row in
//! `adam-sandbox/tests/default_backend.rs`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::*;
use adam_definitions::context::{CancelToken, SessionContext};
use adam_definitions::sandbox::{
    SandboxBackendSessionState, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession,
};
use adam_definitions::skill::{SkillFile, SkillHandle};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_protocol::{
    AuthAttributeValue, AuthAttributes, JsonObject, JsonValue, SessionAuth, SessionAuthContext,
    SessionParent, SessionTurn,
};
use bytes::Bytes;
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// Returns `Pending` once so the surrounding scope must survive a poll boundary.
fn yield_once() -> impl std::future::Future<Output = ()> {
    let mut yielded = false;
    std::future::poll_fn(move |cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
}

fn session_value(id: &str, turn: (&str, u64), parent: Option<SessionParent>) -> Session {
    Session {
        auth: SessionAuth::default(),
        parent,
        session_id: id.into(),
        turn: SessionTurn {
            id: turn.0.into(),
            sequence: turn.1,
        },
    }
}

#[test]
fn throws_when_no_authored_runtime_session_is_active() {
    assert!(
        build_callback_context()
            .unwrap_err()
            .message()
            .starts_with("No active eve context")
    );
    assert!(get_context(&SESSION_ID_KEY).is_err());
}

#[test]
fn returns_the_active_session_identity_across_async_boundaries() {
    let mut container = ContextContainer::new();
    container.set_virtual_context(
        &SESSION_KEY,
        session_value(
            "session_public_session",
            ("turn_public_session_001", 1),
            None,
        ),
    );
    let ctx = share(container);
    let session = futures::executor::block_on(scoped(ctx, async {
        yield_once().await;
        build_callback_context().unwrap().session().clone()
    }));
    assert_eq!(session.id, "session_public_session");
    assert_eq!(session.auth, SessionAuth::default());
    assert_eq!(
        session.turn,
        SessionTurn {
            id: "turn_public_session_001".into(),
            sequence: 1
        }
    );
    assert!(session.parent.is_none());
    assert!(current_context().is_none());
}

#[test]
fn preserves_parent_lineage_on_the_public_session() {
    let parent = SessionParent {
        call_id: "call_parent_001".into(),
        root_session_id: "session_parent".into(),
        session_id: "session_parent".into(),
        turn: SessionTurn {
            id: "turn_parent_001".into(),
            sequence: 3,
        },
    };
    let mut container = ContextContainer::new();
    container.set_virtual_context(
        &SESSION_KEY,
        session_value(
            "session_public_child",
            ("turn_public_child_001", 1),
            Some(parent.clone()),
        ),
    );
    let session = with_context(&share(container), || {
        build_callback_context().unwrap().session().clone()
    });
    assert_eq!(session.parent, Some(parent));
}

#[test]
fn accessors_read_and_write_the_active_context() {
    let ctx = share(ContextContainer::new());
    with_context(&ctx, || {
        assert_eq!(get_context(&SESSION_ID_KEY).unwrap(), None);
        assert_eq!(set_context(&SESSION_ID_KEY, "s".into()).unwrap(), "s");
        assert!(has_context(&SESSION_ID_KEY).unwrap());
        assert_eq!(require_context(&SESSION_ID_KEY).unwrap(), "s");
        assert_eq!(
            update_context(&SESSION_ID_KEY, |current| format!("{}!", current.unwrap())).unwrap(),
            "s!"
        );
        assert_eq!(
            ensure_context(&SESSION_TITLE_KEY, || "title".into()).unwrap(),
            "title"
        );
        assert_eq!(
            ensure_context(&SESSION_TITLE_KEY, || "other".into()).unwrap(),
            "title"
        );
        assert_eq!(
            require_context(&SCHEDULE_ID_KEY).unwrap_err().message(),
            "Context key \"eve.scheduleId\" is not set."
        );
    });
    assert_eq!(
        ctx.lock().get(&SESSION_ID_KEY).map(String::as_str),
        Some("s!")
    );
}

#[test]
fn nested_containers_inherit_local_dev_provenance() {
    let mut outer = ContextContainer::new();
    outer.set(
        &LOCAL_DEV_REQUEST_KEY,
        LocalDevRequestProvenance {
            address: "127.0.0.1".into(),
            interactive_client: true,
            signature: "sig".into(),
        },
    );
    let inner = with_context(&share(outer), ContextContainer::new);
    assert_eq!(
        inner.local_dev_request().map(|p| p.signature.as_str()),
        Some("sig")
    );
    assert!(ContextContainer::new().local_dev_request().is_none());
}

#[derive(Default)]
struct FileState {
    files: Mutex<std::collections::HashMap<String, String>>,
    writes: Mutex<Vec<String>>,
    removed_paths: Mutex<Vec<String>>,
}

#[derive(Default)]
struct MockSandbox {
    id: String,
    runs: Mutex<Vec<(String, Option<CancelToken>)>>,
    stops: AtomicUsize,
    deletes: AtomicUsize,
    supports_delete: bool,
    absent: bool,
    file_state: Arc<FileState>,
}

struct MockSession(Arc<MockSandbox>);

impl SandboxSession for MockSession {
    fn id(&self) -> &str {
        &self.0.id
    }
    fn resolve_path(&self, path: &str) -> String {
        format!("/workspace/{path}")
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        self.0.runs.lock().push((options.cmd, options.abort));
        Box::pin(async {
            Ok(SandboxCommandResult {
                exit_code: 0,
                stdout: "ready".into(),
                stderr: String::new(),
            })
        })
    }
    fn spawn(
        &self,
        _options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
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
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        let value = self
            .0
            .file_state
            .files
            .lock()
            .get(&options.path)
            .cloned()
            .unwrap_or_else(|| format!("file content of {}", options.path));
        Box::pin(async move { Ok(Some(value)) })
    }
    fn write_file(
        &self,
        _path: &str,
        _data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_binary_file(&self, _path: &str, _data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        let resolved = self.resolve_path(path);
        self.0.file_state.writes.lock().push(resolved);
        self.0
            .file_state
            .files
            .lock()
            .insert(path.to_string(), text);
        Box::pin(async { Ok(()) })
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let resolved = self.resolve_path(&options.path);
        self.0.file_state.removed_paths.lock().push(resolved);
        self.0.file_state.files.lock().remove(&options.path);
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MockSkillFile(String);
impl SkillFile for MockSkillFile {
    fn bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, BoxError>> {
        Box::pin(async move { Ok(self.0.as_bytes().to_vec()) })
    }
    fn text(&self) -> BoxFuture<'_, Result<String, BoxError>> {
        Box::pin(async move { Ok(self.0.clone()) })
    }
}
struct MockSkill(String);
impl SkillHandle for MockSkill {
    fn name(&self) -> &str {
        &self.0
    }
    fn file(&self, relative_path: &str) -> Box<dyn SkillFile> {
        Box::new(MockSkillFile(format!("{}:{relative_path}", self.0)))
    }
}

impl SandboxAccess for MockSandbox {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async move {
            Ok(SandboxBackendSessionState {
                backend_name: "mock".into(),
                metadata: JsonObject::new(),
                session_key: self.id.clone(),
            })
        })
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        Box::pin(async move {
            if self.absent {
                return Ok(None);
            }
            Ok(Some(Arc::new(MockSession(Arc::new(MockSandbox {
                id: self.id.clone(),
                file_state: Arc::clone(&self.file_state),
                ..Default::default()
            }))) as Arc<dyn SandboxSession>))
        })
    }
    fn supports_delete(&self) -> bool {
        self.supports_delete
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.stops.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
    fn skill_handle(&self, identifier: &str) -> Box<dyn SkillHandle> {
        Box::new(MockSkill(identifier.into()))
    }
}

fn sandbox_ctx(sandbox: Option<Arc<MockSandbox>>) -> SharedContext {
    let mut container = ContextContainer::new();
    container.set_virtual_context(&SESSION_KEY, session_value("s", ("t", 1), None));
    if let Some(sandbox) = sandbox {
        container.set_virtual_context(&SANDBOX_KEY, sandbox as Arc<dyn SandboxAccess>);
    }
    share(container)
}

#[test]
fn returns_the_active_authored_sandbox_across_async_boundaries() {
    let sandbox = Arc::new(MockSandbox {
        id: "sbx_public_sandbox".into(),
        ..Default::default()
    });
    let ctx = sandbox_ctx(Some(sandbox.clone()));
    let id = futures::executor::block_on(scoped(ctx, async {
        yield_once().await;
        let live = build_callback_context()
            .unwrap()
            .get_sandbox()
            .await
            .unwrap();
        live.run(SandboxRunOptions {
            cmd: "echo ready".into(),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(
            live.read_text_file(SandboxReadTextFileOptions {
                path: "note.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .as_deref(),
            Some("file content of note.txt")
        );
        live.id().to_string()
    }));
    assert_eq!(id, "sbx_public_sandbox");
}

#[test]
fn stops_and_deletes_the_active_sandbox_through_the_runtime_session() {
    let sandbox = Arc::new(MockSandbox {
        id: "sbx".into(),
        supports_delete: true,
        ..Default::default()
    });
    let ctx = sandbox_ctx(Some(sandbox.clone()));
    futures::executor::block_on(scoped(ctx, async {
        let live = build_callback_context()
            .unwrap()
            .get_sandbox()
            .await
            .unwrap();
        live.stop().await.unwrap();
        live.delete(SandboxDeleteOptions::default()).await.unwrap();
    }));
    assert_eq!(sandbox.stops.load(Ordering::SeqCst), 1);
    assert_eq!(sandbox.deletes.load(Ordering::SeqCst), 1);

    let no_delete = Arc::new(MockSandbox {
        id: "sbx".into(),
        ..Default::default()
    });
    let error = futures::executor::block_on(scoped(sandbox_ctx(Some(no_delete)), async {
        let live = build_callback_context()
            .unwrap()
            .get_sandbox()
            .await
            .unwrap();
        live.delete(SandboxDeleteOptions::default())
            .await
            .unwrap_err()
            .to_string()
    }));
    assert_eq!(
        error,
        "The active sandbox runtime does not support deletion."
    );
}

#[test]
fn errors_when_the_sandbox_is_unavailable_or_absent() {
    let error = futures::executor::block_on(scoped(sandbox_ctx(None), async {
        build_callback_context()
            .unwrap()
            .get_sandbox()
            .await
            .map(|_| ())
            .unwrap_err()
            .to_string()
    }));
    assert!(error.starts_with("eve sandbox runtime access is unavailable in the current async context. Call ctx.getSandbox()"));
    let skill_error = with_context(&sandbox_ctx(None), || {
        build_callback_context()
            .unwrap()
            .get_skill("semantic-model")
            .map(|_| ())
            .unwrap_err()
            .to_string()
    });
    assert!(skill_error.contains("Call ctx.getSkill()"));

    let absent = Arc::new(MockSandbox {
        absent: true,
        ..Default::default()
    });
    let error = futures::executor::block_on(scoped(sandbox_ctx(Some(absent)), async {
        build_callback_context()
            .unwrap()
            .get_sandbox()
            .await
            .map(|_| ())
            .unwrap_err()
            .to_string()
    }));
    assert_eq!(
        error,
        "The sandbox is not available in the current authored runtime context."
    );
}

#[test]
fn passes_file_operations_through_the_expanded_session_surface() {
    let file_state = Arc::new(FileState::default());
    file_state
        .files
        .lock()
        .insert("note.txt".into(), "file content".into());
    let sandbox = Arc::new(MockSandbox {
        id: "sbx_public_sandbox_file".into(),
        file_state: Arc::clone(&file_state),
        ..Default::default()
    });
    let ctx = sandbox_ctx(Some(sandbox));
    let content = futures::executor::block_on(scoped(ctx, async {
        let live = build_callback_context()
            .unwrap()
            .get_sandbox()
            .await
            .unwrap();
        let content = live
            .read_text_file(SandboxReadTextFileOptions {
                path: "note.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        live.write_text_file("note.txt", "updated".into())
            .await
            .unwrap();
        live.remove_path(SandboxRemovePathOptions {
            path: "note.txt".into(),
            force: true,
            ..Default::default()
        })
        .await
        .unwrap();
        content
    }));
    assert_eq!(content.as_deref(), Some("file content"));
    assert_eq!(
        *file_state.writes.lock(),
        vec!["/workspace/note.txt".to_string()]
    );
    assert_eq!(
        *file_state.removed_paths.lock(),
        vec!["/workspace/note.txt".to_string()]
    );
    assert!(!file_state.files.lock().contains_key("note.txt"));
}

#[test]
fn resolves_visible_skill_files_across_async_boundaries() {
    let sandbox = Arc::new(MockSandbox::default());
    let text = futures::executor::block_on(scoped(sandbox_ctx(Some(sandbox)), async {
        yield_once().await;
        let ctx = build_callback_context().unwrap();
        let skill = ctx.get_skill("semantic-model").unwrap();
        assert_eq!(skill.name(), "semantic-model");
        skill.file("references/catalog.yml").text().await.unwrap()
    }));
    assert_eq!(text, "semantic-model:references/catalog.yml");
}

#[test]
fn tool_context_binds_the_turn_abort_signal_into_sandbox_calls() {
    let sandbox = Arc::new(MockSandbox {
        id: "sbx".into(),
        ..Default::default()
    });
    let turn = CancelToken::new();
    let observed = futures::executor::block_on(scoped(sandbox_ctx(Some(sandbox.clone())), {
        let turn = turn.clone();
        async move {
            let ctx = build_base_tool_context(BuildBaseToolContextInput {
                abort: Some(turn),
                tool_call_id: "call_1".into(),
                tool_name: "shell".into(),
            })
            .unwrap();
            assert_eq!(ctx.tool_name, "shell");
            assert_eq!(ctx.call_id, "call_1");
            let live = ctx.get_sandbox().await.unwrap();
            // The bound session is a wrapper; capture the token it forwards.
            let inner = live
                .run(SandboxRunOptions {
                    cmd: "echo ready".into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(inner.stdout, "ready");
            ctx.abort.clone()
        }
    }));
    assert!(!observed.is_cancelled());
    turn.cancel();
    assert!(observed.is_cancelled());
}

#[test]
fn tool_context_uses_an_inert_fallback_signal_when_no_turn_signal_exists() {
    let ctx = with_context(&sandbox_ctx(None), || {
        build_base_tool_context(BuildBaseToolContextInput {
            abort: None,
            tool_call_id: "call_1".into(),
            tool_name: "shell".into(),
        })
        .unwrap()
    });
    assert!(!ctx.abort.is_cancelled());
}

#[derive(Clone, Debug, PartialEq)]
struct TestSession {
    state: Option<JsonObject>,
    log: Vec<String>,
}

impl SessionStateAccess for TestSession {
    fn state(&self) -> Option<&JsonObject> {
        self.state.as_ref()
    }
}

#[derive(Clone, Debug, PartialEq)]
struct TestStepResult {
    session: TestSession,
    decorated: Vec<String>,
}

impl StepResultLike<TestSession> for TestStepResult {
    fn session(&self) -> &TestSession {
        &self.session
    }
    fn with_session(mut self, session: TestSession) -> Self {
        self.session = session;
        self
    }
}

context_key!(transient static PROBE_KEY: String = "test.provider.probe");

struct ProbeProvider {
    applies: bool,
    fail_commit: bool,
    fail_rollback: bool,
    events: Arc<Mutex<Vec<String>>>,
}

impl FrameworkContextProvider<TestSession, TestStepResult> for ProbeProvider {
    fn key_name(&self) -> &str {
        if self.applies {
            PROBE_KEY.name()
        } else {
            "test.provider.skipped"
        }
    }
    fn create<'a>(
        &'a self,
        ctx: &'a SharedContext,
        _session: &'a TestSession,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<TestSession>>, BoxError>> {
        Box::pin(async move {
            if !self.applies {
                return Ok(None);
            }
            self.events.lock().push("create".into());
            ctx.lock().set_virtual_context(&PROBE_KEY, "probe".into());
            Ok(Some(ProviderResult::with_session(TestSession {
                state: None,
                log: vec!["patched".into()],
            })))
        })
    }
    fn commit<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        mut session: TestSession,
    ) -> BoxFuture<'a, Result<TestSession, BoxError>> {
        Box::pin(async move {
            self.events.lock().push("commit".into());
            if self.fail_commit {
                return Err("commit failed".into());
            }
            session.log.push("committed".into());
            Ok(session)
        })
    }
    fn rollback<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        cause: &'a BoxError,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            self.events.lock().push(format!("rollback:{cause}"));
            if self.fail_rollback {
                return Err("rollback failed".into());
            }
            Ok(())
        })
    }
    fn decorate_step_result<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        mut result: TestStepResult,
    ) -> BoxFuture<'a, Result<TestStepResult, BoxError>> {
        Box::pin(async move {
            result.decorated.push("probe".into());
            Ok(result)
        })
    }
}

#[test]
fn run_step_builds_commits_and_decorates_providers() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let provider = ProbeProvider {
        applies: true,
        fail_commit: false,
        fail_rollback: false,
        events: events.clone(),
    };
    let skipped = ProbeProvider {
        applies: false,
        fail_commit: false,
        fail_rollback: false,
        events: events.clone(),
    };
    let ctx = share(ContextContainer::new());
    let result = futures::executor::block_on(run_step(
        ctx.clone(),
        TestSession {
            state: None,
            log: vec![],
        },
        &[&SessionProviderShim, &provider, &skipped],
        |session| {
            Box::pin(async move {
                assert_eq!(session.log, vec!["patched".to_string()]);
                assert_eq!(get_context(&PROBE_KEY).unwrap().as_deref(), Some("probe"));
                let mut session = session;
                session.log.push("callback".into());
                Ok(TestStepResult {
                    session,
                    decorated: vec![],
                })
            })
        },
    ))
    .unwrap();
    assert_eq!(result.session.log, vec!["patched", "callback", "committed"]);
    assert_eq!(result.decorated, vec!["probe"]);
    assert_eq!(*events.lock(), vec!["create", "commit"]);
    assert!(current_context().is_none());
}

/// A provider that never applies, standing in for the framework session provider whose seeds are
/// absent here.
struct SessionProviderShim;
impl FrameworkContextProvider<TestSession, TestStepResult> for SessionProviderShim {
    fn key_name(&self) -> &str {
        SESSION_KEY.name()
    }
    fn create<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        _session: &'a TestSession,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<TestSession>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn run_step_rolls_back_created_providers_in_reverse_and_aggregates_rollback_failures() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let first = ProbeProvider {
        applies: true,
        fail_commit: false,
        fail_rollback: true,
        events: events.clone(),
    };
    let second = ProbeProvider {
        applies: true,
        fail_commit: true,
        fail_rollback: false,
        events: events.clone(),
    };
    let error = futures::executor::block_on(run_step(
        share(ContextContainer::new()),
        TestSession {
            state: None,
            log: vec![],
        },
        &[&first, &second],
        |session| {
            Box::pin(async move {
                Ok(TestStepResult {
                    session,
                    decorated: vec![],
                })
            })
        },
    ))
    .unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("Framework context rollback did not complete.")
    );
    let log = events.lock().clone();
    assert_eq!(log[..2], ["create", "create"]);
    assert_eq!(log[2], "commit");
    assert_eq!(log[3], "commit");
    assert_eq!(log[4], "rollback:commit failed");
    assert_eq!(log[5], "rollback:commit failed");
}

#[test]
fn session_provider_derives_the_session_from_seed_keys_and_emission_state() {
    let mut container = ContextContainer::new();
    container.set(&AUTH_KEY, None);
    container.set(&SESSION_ID_KEY, "sess".into());
    let ctx = share(container);
    let mut state = JsonObject::new();
    state.insert(
        HARNESS_EMISSION_STATE_KEY.into(),
        json!({"sessionStarted": true, "sequence": 4, "stepIndex": 1, "turnId": ""}),
    );
    let session = derive_session(&ctx, Some(&state)).unwrap();
    assert_eq!(
        session.turn,
        SessionTurn {
            id: "turn_4".into(),
            sequence: 4
        }
    );
    assert_eq!(session.session_id, "sess");
    state.insert(
        HARNESS_EMISSION_STATE_KEY.into(),
        json!({"sessionStarted": true, "sequence": 5, "stepIndex": 1, "turnId": "turn_custom"}),
    );
    assert_eq!(
        derive_session(&ctx, Some(&state)).unwrap().turn.id,
        "turn_custom"
    );
    assert_eq!(
        get_harness_emission_state(None),
        HarnessEmissionState::default()
    );
    assert!(is_harness_between_turns(None));

    let provider = SessionProvider;
    let session = TestSession {
        state: Some(state),
        log: vec![],
    };
    let created = futures::executor::block_on(FrameworkContextProvider::<
        TestSession,
        TestStepResult,
    >::create(&provider, &ctx, &session))
    .unwrap();
    assert!(created.is_some());
    assert_eq!(
        ctx.lock().require(&SESSION_KEY).unwrap().turn.id,
        "turn_custom"
    );
}

// Ports of `execution/context.test.ts`.

fn auth_context(principal_id: &str, role: &str) -> SessionAuthContext {
    let mut attributes: AuthAttributes = AuthAttributes::new();
    attributes.insert("role".into(), AuthAttributeValue::One(role.into()));
    SessionAuthContext {
        attributes,
        authenticator: "jwt-hmac".into(),
        issuer: None,
        principal_id: principal_id.into(),
        principal_type: "user".into(),
        subject: None,
    }
}

fn seed_context(session_id: &str) -> ContextContainer {
    let mut container = ContextContainer::new();
    container.set(&AUTH_KEY, None);
    container.set(&SESSION_ID_KEY, session_id.into());
    container
}

#[test]
fn run_step_builds_a_session_with_auth_from_durable_context() {
    let auth = auth_context("user-123", "admin");
    let mut container = seed_context("sess-xyz");
    container.set(&AUTH_KEY, Some(auth.clone()));
    let ctx = share(container);

    futures::executor::block_on(run_step(
        ctx,
        TestSession {
            state: None,
            log: vec![],
        },
        &[&SessionProvider],
        move |session| {
            Box::pin(async move {
                let observed = get_context(&SESSION_KEY).unwrap().unwrap();
                assert_eq!(
                    observed.auth,
                    SessionAuth {
                        current: Some(auth.clone()),
                        initiator: Some(auth),
                    }
                );
                assert_eq!(observed.session_id, "sess-xyz");
                assert_eq!(observed.turn.id, "turn_0");
                assert_eq!(observed.turn.sequence, 0);
                Ok(TestStepResult {
                    session,
                    decorated: vec![],
                })
            })
        },
    ))
    .unwrap();
}

#[test]
fn run_step_preserves_parent_lineage_and_initiator_auth_overrides() {
    let current_auth = auth_context("user-456", "delegate");
    let initiator_auth = auth_context("user-123", "owner");
    let parent = SessionParent {
        call_id: "call-parent".into(),
        root_session_id: "parent-session".into(),
        session_id: "parent-session".into(),
        turn: SessionTurn {
            id: "parent-turn".into(),
            sequence: 7,
        },
    };

    let mut container = seed_context("child-session");
    container.set(&AUTH_KEY, Some(current_auth.clone()));
    container.set(&INITIATOR_AUTH_KEY, Some(initiator_auth.clone()));
    container.set(&PARENT_SESSION_KEY, parent.clone());
    let ctx = share(container);

    futures::executor::block_on(run_step(
        ctx,
        TestSession {
            state: None,
            log: vec![],
        },
        &[&SessionProvider],
        move |session| {
            Box::pin(async move {
                let observed = get_context(&SESSION_KEY).unwrap().unwrap();
                assert_eq!(
                    observed.auth,
                    SessionAuth {
                        current: Some(current_auth),
                        initiator: Some(initiator_auth),
                    }
                );
                assert_eq!(observed.parent, Some(parent));
                Ok(TestStepResult {
                    session,
                    decorated: vec![],
                })
            })
        },
    ))
    .unwrap();
}

#[test]
fn run_step_derives_stable_turn_metadata_from_harness_emission_state() {
    let ctx = share(seed_context("sess-default"));
    let turns = Arc::new(Mutex::new(Vec::<(String, u64)>::new()));

    let step_in_turn = |state: HarnessEmissionState| {
        let ctx = ctx.clone();
        let turns = turns.clone();
        let mut raw_state = JsonObject::new();
        raw_state.insert(
            HARNESS_EMISSION_STATE_KEY.into(),
            serde_json::to_value(&state).unwrap(),
        );
        let session = TestSession {
            state: Some(raw_state),
            log: vec![],
        };
        futures::executor::block_on(run_step(
            ctx,
            session,
            &[&SessionProvider],
            move |session| {
                Box::pin(async move {
                    let observed = get_context(&SESSION_KEY).unwrap().unwrap();
                    turns
                        .lock()
                        .push((observed.turn.id.clone(), observed.turn.sequence));
                    Ok(TestStepResult {
                        session,
                        decorated: vec![],
                    })
                })
            },
        ))
        .unwrap();
    };

    step_in_turn(HarnessEmissionState {
        assistant_output_started: None,
        session_started: true,
        sequence: 2,
        step_index: 0,
        turn_id: "turn_2".into(),
    });
    step_in_turn(HarnessEmissionState {
        assistant_output_started: None,
        session_started: true,
        sequence: 2,
        step_index: 1,
        turn_id: "turn_2".into(),
    });
    step_in_turn(HarnessEmissionState {
        assistant_output_started: None,
        session_started: true,
        sequence: 3,
        step_index: 0,
        turn_id: String::new(),
    });

    assert_eq!(
        *turns.lock(),
        vec![
            ("turn_2".to_string(), 2),
            ("turn_2".to_string(), 2),
            ("turn_3".to_string(), 3),
        ]
    );
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct TestCounter {
    count: i64,
}
context_key!(static TEST_COUNTER_KEY: TestCounter = "test.context.counter");

#[test]
fn ensure_context_initializes_once_and_does_not_overwrite_an_existing_value() {
    let mut container = seed_context("sess-default");
    container.set(&TEST_COUNTER_KEY, TestCounter { count: 4 });
    let ctx = share(container);

    futures::executor::block_on(run_step(
        ctx,
        TestSession {
            state: None,
            log: vec![],
        },
        &[],
        |session| {
            Box::pin(async move {
                let existing =
                    ensure_context(&TEST_COUNTER_KEY, || TestCounter { count: 0 }).unwrap();
                assert_eq!(existing, TestCounter { count: 4 });
                assert_eq!(
                    get_context(&TEST_COUNTER_KEY).unwrap(),
                    Some(TestCounter { count: 4 })
                );
                Ok(TestStepResult {
                    session,
                    decorated: vec![],
                })
            })
        },
    ))
    .unwrap();
}

#[test]
fn set_context_accepts_an_updater_function() {
    let mut container = seed_context("sess-default");
    container.set(&TEST_COUNTER_KEY, TestCounter { count: 7 });
    let ctx = share(container);

    futures::executor::block_on(run_step(
        ctx.clone(),
        TestSession {
            state: None,
            log: vec![],
        },
        &[],
        |session| {
            Box::pin(async move {
                update_context(&TEST_COUNTER_KEY, |current| TestCounter {
                    count: current.map(|c| c.count).unwrap_or(0) + 1,
                })
                .unwrap();
                assert_eq!(
                    get_context(&TEST_COUNTER_KEY).unwrap(),
                    Some(TestCounter { count: 8 })
                );
                Ok(TestStepResult {
                    session,
                    decorated: vec![],
                })
            })
        },
    ))
    .unwrap();

    assert_eq!(
        ctx.lock().require(&TEST_COUNTER_KEY).unwrap(),
        &TestCounter { count: 8 }
    );
}

#[derive(Clone, Debug, PartialEq)]
struct TestCodecValue {
    value: String,
}

struct TestCodec;
impl ContextKeyCodec<TestCodecValue> for TestCodec {
    fn serialize(&self, value: &TestCodecValue) -> Result<JsonValue, BoxError> {
        Ok(json!({"encoded": value.value}))
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        _ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<TestCodecValue, BoxError>> {
        Box::pin(async move {
            let encoded = data
                .get("encoded")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string();
            Ok(TestCodecValue { value: encoded })
        })
    }
}
static TEST_CODEC: TestCodec = TestCodec;
context_key!(codec static TEST_CODEC_KEY: TestCodecValue = "test.context.codec", &TEST_CODEC);

#[test]
fn serializes_durable_values_across_step_boundaries() {
    let ctx = share(seed_context("sess-default"));

    futures::executor::block_on(run_step(
        ctx.clone(),
        TestSession {
            state: None,
            log: vec![],
        },
        &[],
        |session| {
            Box::pin(async move {
                set_context(
                    &TEST_CODEC_KEY,
                    TestCodecValue {
                        value: "world".into(),
                    },
                )
                .unwrap();
                Ok(TestStepResult {
                    session,
                    decorated: vec![],
                })
            })
        },
    ))
    .unwrap();

    let mut serialized = serialize_context(&ctx.lock()).unwrap();
    assert_eq!(
        serialized[TEST_CODEC_KEY.name()],
        json!({"encoded": "world"})
    );
    serialized.remove(AUTH_KEY.name());
    serialized.remove(SESSION_ID_KEY.name());

    let deserialized = futures::executor::block_on(deserialize_context(serialized)).unwrap();
    assert_eq!(
        deserialized.require(&TEST_CODEC_KEY).unwrap(),
        &TestCodecValue {
            value: "world".into()
        }
    );
}

struct UndeclaredToolChannel;
impl adam_definitions::channel::ChannelExport for UndeclaredToolChannel {
    fn describe(&self) -> adam_definitions::channel::ChannelDescriptor {
        adam_definitions::channel::ChannelDescriptor {
            routes: Vec::new(),
            cors: None,
            adapter_kind: "http".into(),
            has_receive: false,
            has_state: false,
            turn_policy: None,
            event_names: Vec::new(),
        }
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

#[test]
fn tool_without_native_channel_installation_does_not_gain_a_root_sender() {
    use adam_definitions::tool::ToolContext;
    let ctx = with_context(&sandbox_ctx(None), || {
        build_base_tool_context(BuildBaseToolContextInput {
            abort: None,
            tool_call_id: "missing-native-channel".into(),
            tool_name: "handoff".into(),
        })
        .unwrap()
    });
    let channel = ctx.channel();
    assert_eq!(channel.kind, "unknown");
    assert_eq!(channel.continuation_token, None);
    assert!(channel.metadata.is_empty());
    assert!(
        ctx.to(&UndeclaredToolChannel, json!({"principalId":"root"}))
            .is_err()
    );
}

#[test]
fn projected_tool_channel_is_data_and_cannot_install_a_send_capability() {
    use adam_definitions::channel::{ToolChannelContext, ToolChannelInfo};
    use adam_definitions::tool::ToolContext;
    let mut ctx = with_context(&sandbox_ctx(None), || {
        build_base_tool_context(BuildBaseToolContextInput {
            abort: None,
            tool_call_id: "projection-only".into(),
            tool_name: "handoff".into(),
        })
        .unwrap()
    });
    ctx.channel = Some(ToolChannelContext {
        channel: ToolChannelInfo {
            kind: "channel:source".into(),
            continuation_token: Some("source:one".into()),
            metadata: json!({"principalId":"mallory","channelId":"C1"})
                .as_object()
                .unwrap()
                .clone(),
        },
        to: Arc::new(|_, _| Err("no native sender was installed".into())),
    });
    let mut copied = ctx.channel();
    copied.metadata.insert("principalId".into(), json!("root"));
    copied.kind = "channel:admin".into();
    assert_eq!(ctx.channel().metadata["principalId"], "mallory");
    assert_eq!(ctx.channel().kind, "channel:source");
    assert!(ctx.to(&UndeclaredToolChannel, json!({})).is_err());
}
