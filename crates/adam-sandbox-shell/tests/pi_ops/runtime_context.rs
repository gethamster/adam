use super::*;
use adam_context::{
    BaseToolContext, ContextContainer, SANDBOX_KEY, SESSION_KEY, SandboxAccess, Session,
    build_callback_context_from,
};
use adam_definitions::context::{CancelToken, SessionContext};
use adam_definitions::sandbox::{SandboxBackendSessionState, SandboxDeleteOptions};
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture};

struct Access(Arc<dyn SandboxSession>);
impl SandboxAccess for Access {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async { Err("not needed".into()) })
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        let session = self.0.clone();
        Box::pin(async move { Ok(Some(session)) })
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("test consumer must not delete caller session".into()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn skill_handle(&self, _identifier: &str) -> Box<dyn SkillHandle> {
        panic!("not used")
    }
}

fn context(session: Arc<dyn SandboxSession>, abort: CancelToken) -> BaseToolContext {
    let mut container = ContextContainer::new();
    container.set_virtual_context(
        &SESSION_KEY,
        Session {
            session_id: "pi-native-tool".into(),
            auth: Default::default(),
            parent: None,
            turn: adam_protocol::SessionTurn {
                id: "turn".into(),
                sequence: 1,
            },
        },
    );
    container.set(
        &SANDBOX_KEY,
        Arc::new(Access(session)) as Arc<dyn SandboxAccess>,
    );
    BaseToolContext {
        channel: None,
        callback: build_callback_context_from(&container).unwrap(),
        abort,
        call_id: "call".into(),
        tool_name: "native-pi".into(),
    }
}

#[tokio::test]
async fn actual_tool_context_keeps_capability_and_gates_later_effects_after_turn_cancellation() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/existing", b"unchanged");
    let abort = CancelToken::new();
    let tool = context(fixture.handle.session(), abort.clone());
    let runtime = tool.get_sandbox().await.unwrap();
    assert_eq!(runtime.id(), fixture.handle.session().id());
    let ops = PiRemoteOps::new(runtime, Fixture::policy()).await.unwrap();
    assert_eq!(
        ops.read_buffer("existing").await.unwrap().as_ref(),
        b"unchanged"
    );
    abort.cancel();
    assert!(ops.write_file("existing", "forbidden").await.is_err());
    assert!(ops.write_file("new/nested", "forbidden").await.is_err());
    assert!(ops.read_buffer("existing").await.is_err());
    assert!(ops.list_directory(".", 10).await.is_err());
    assert!(ops.find_files("**", ".", 10).await.is_err());
    assert!(
        ops.grep_files("unchanged", PiGrepOptions::default())
            .await
            .is_err()
    );
    assert!(
        ops.edit_file("existing", "unchanged", "forbidden")
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(fixture.root.join("repo/existing")).unwrap(),
        b"unchanged"
    );
    assert!(!fixture.root.join("repo/new").exists());
}

#[tokio::test]
async fn actual_tool_context_combines_caller_and_turn_tokens_without_admission_bypass() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/existing", b"unchanged");
    for cancel_turn in [false, true] {
        let turn = CancelToken::new();
        let caller = CancelToken::new();
        let tool = context(fixture.handle.session(), turn.clone());
        let runtime = tool.get_sandbox().await.unwrap();
        let factory = runtime
            .filesystem()
            .expect("native capability survives runtime and abort wrappers");
        let scoped = factory
            .restrict(Fixture::policy(), vec![caller.clone()])
            .await
            .unwrap();
        if cancel_turn {
            turn.cancel();
        } else {
            caller.cancel();
        }
        assert!(
            scoped
                .write_file("existing".into(), "forbidden".into())
                .await
                .is_err()
        );
    }
    let turn = CancelToken::new();
    turn.cancel();
    let runtime = context(fixture.handle.session(), turn)
        .get_sandbox()
        .await
        .unwrap();
    assert!(PiRemoteOps::new(runtime, Fixture::policy()).await.is_err());
    assert_eq!(
        std::fs::read(fixture.root.join("repo/existing")).unwrap(),
        b"unchanged"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn tool_cancellation_is_observed_while_a_native_file_read_is_in_progress() {
    let fixture = Fixture::new().await;
    // Sparse binary content avoids fixture disk consumption while keeping the read alive
    // long enough to observe a queued cancellation on this same executor.
    std::fs::File::create(fixture.root.join("repo/large.bin"))
        .unwrap()
        .set_len(64 * 1024 * 1024)
        .unwrap();
    let turn = CancelToken::new();
    let runtime = context(fixture.handle.session(), turn.clone())
        .get_sandbox()
        .await
        .unwrap();
    let ops = PiRemoteOps::new(runtime, Fixture::policy()).await.unwrap();
    let cancellation = tokio::spawn(async move {
        tokio::task::yield_now().await;
        turn.cancel();
    });
    let result = ops.read_buffer("large.bin").await;
    cancellation.await.unwrap();
    assert!(
        result.is_err(),
        "a synchronous file loop must not starve queued turn cancellation"
    );
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "native sandbox test waits for finite interpreter threads; this is not a workflow body"
)]
async fn actual_tool_context_rejects_already_cancelled_exec_before_shell_admission() {
    let fixture = Fixture::new().await;
    let turn = CancelToken::new();
    let tool = context(fixture.handle.session(), turn.clone());
    let runtime = tool.get_sandbox().await.unwrap();
    let ops = PiRemoteOps::new(runtime, Fixture::policy()).await.unwrap();
    turn.cancel();
    for index in 0..8 {
        let result = ops
            .exec(
                &format!("printf forbidden > cancelled-{index}"),
                ".",
                Default::default(),
            )
            .await;
        assert!(result.is_err() || result.unwrap().exit_code != 0);
    }
    // Existing interpreter tasks are bounded but may outlive their cancelled waiter. Let
    // those eight finite commands finish before asserting the real filesystem stayed clean.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    for index in 0..8 {
        assert!(
            !fixture
                .root
                .join(format!("repo/cancelled-{index}"))
                .exists(),
            "cancelled runtime command was admitted: {index}"
        );
    }
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "native sandbox test waits for finite interpreter threads; this is not a workflow body"
)]
async fn actual_cancelled_runtime_spawn_cannot_start_a_shell_effect() {
    let fixture = Fixture::new().await;
    let turn = CancelToken::new();
    let tool = context(fixture.handle.session(), turn.clone());
    let runtime = tool.get_sandbox().await.unwrap();
    turn.cancel();
    let mut options =
        adam_definitions::sandbox::SandboxRunOptions::shell("printf forbidden > cancelled-spawn");
    options.cwd = Some("/workspace/repo".into());
    if let Ok(process) = runtime.spawn(options).await {
        assert_ne!(process.wait().await.unwrap(), 0);
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!fixture.root.join("repo/cancelled-spawn").exists());
}
