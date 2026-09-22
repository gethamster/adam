//! Port of eve's `execution/sandbox/abort-bound-session.test.ts` ("bindSandboxAbortSignal").
//!
//! adam's sandbox file reads and writes other than `read_text_file` / `remove_path` take no
//! per-call options (no abort), so the binding applies to the operations that accept one:
//! `run`, `spawn`, `read_text_file`, `remove_path` and `delete`. The listener-accumulation case
//! is not representable: a [`CancelToken`] is polled, it registers no listeners on its parents.

use std::sync::{Arc, Mutex};

use adam_context::bind_sandbox_abort_signal;
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{
    RuntimeSandboxSession, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;

type Calls = Arc<Mutex<Vec<(&'static str, Option<CancelToken>)>>>;

struct RecordingSession {
    calls: Calls,
}

impl RecordingSession {
    fn record(&self, method: &'static str, abort: Option<CancelToken>) {
        self.calls.lock().unwrap().push((method, abort));
    }
}

impl SandboxSession for RecordingSession {
    fn id(&self) -> &str {
        "sbx_recording"
    }
    fn resolve_path(&self, path: &str) -> String {
        format!("/workspace/{path}")
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        self.record("run", options.abort);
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
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        self.record("spawn", options.abort);
        Box::pin(async { Err("spawn is unused in this test".into()) })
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
        self.record("readTextFile", options.abort);
        Box::pin(async { Ok(None) })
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
    fn write_text_file(&self, _path: &str, _text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.record("removePath", options.abort);
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

impl RuntimeSandboxSession for RecordingSession {
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.record("delete", options.abort);
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

fn recording() -> (Arc<dyn RuntimeSandboxSession>, Calls) {
    let calls: Calls = Arc::default();
    (
        Arc::new(RecordingSession {
            calls: Arc::clone(&calls),
        }),
        calls,
    )
}

fn operation_token(calls: &Calls, index: usize) -> CancelToken {
    calls.lock().unwrap()[index]
        .1
        .clone()
        .expect("the bound session injects a token")
}

#[test]
fn injects_the_bound_signal_into_every_io_method_by_default() {
    futures::executor::block_on(async {
        let (session, calls) = recording();
        let signal = CancelToken::new();
        let bound = bind_sandbox_abort_signal(session, signal.clone());

        bound
            .run(SandboxRunOptions::shell("echo hi"))
            .await
            .unwrap();
        assert!(
            bound
                .spawn(SandboxRunOptions::shell("sleep 1"))
                .await
                .is_err()
        );
        bound
            .read_text_file(SandboxReadTextFileOptions {
                path: "a.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        bound
            .remove_path(SandboxRemovePathOptions {
                path: "a.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        bound.delete(SandboxDeleteOptions::default()).await.unwrap();

        let methods: Vec<&str> = calls.lock().unwrap().iter().map(|(m, _)| *m).collect();
        assert_eq!(
            methods,
            vec!["run", "spawn", "readTextFile", "removePath", "delete"]
        );
        let tokens: Vec<CancelToken> = (0..methods.len())
            .map(|index| operation_token(&calls, index))
            .collect();
        for token in &tokens {
            assert!(!token.is_cancelled());
        }
        // Every operation runs under its own token, distinct from the bound one.
        token_distinct(&tokens, &signal);
    });
}

/// Cancelling one per-operation token affects neither the bound token nor the others.
fn token_distinct(tokens: &[CancelToken], bound: &CancelToken) {
    for (index, token) in tokens.iter().enumerate() {
        token.cancel();
        assert!(!bound.is_cancelled());
        for (other_index, other) in tokens.iter().enumerate() {
            if other_index > index {
                assert!(!other.is_cancelled());
            }
        }
    }
}

#[test]
fn propagates_the_bound_abort_signal_to_a_default_operation_signal() {
    futures::executor::block_on(async {
        let (session, calls) = recording();
        let controller = CancelToken::new();
        let bound = bind_sandbox_abort_signal(session, controller.clone());

        bound
            .run(SandboxRunOptions::shell("echo hi"))
            .await
            .unwrap();
        let operation = operation_token(&calls, 0);
        controller.cancel();
        assert!(operation.is_cancelled());
    });
}

#[test]
fn composes_a_call_level_signal_with_the_bound_signal_instead_of_replacing_it() {
    futures::executor::block_on(async {
        let (session, calls) = recording();
        let bound_controller = CancelToken::new();
        let bound = bind_sandbox_abort_signal(session, bound_controller.clone());

        let call_controller = CancelToken::new();
        let mut options = SandboxRunOptions::shell("echo hi");
        options.abort = Some(call_controller.clone());
        bound.run(options).await.unwrap();
        let composed = operation_token(&calls, 0);
        assert!(!composed.is_cancelled());
        call_controller.cancel();
        assert!(composed.is_cancelled());
        assert!(!bound_controller.is_cancelled());

        let mut options = SandboxRunOptions::shell("echo again");
        options.abort = Some(CancelToken::new());
        bound.run(options).await.unwrap();
        let second = operation_token(&calls, 1);
        assert!(!second.is_cancelled());
        bound_controller.cancel();
        assert!(second.is_cancelled());
    });
}

#[test]
fn passes_non_io_members_through_unchanged() {
    let (session, _calls) = recording();
    let bound = bind_sandbox_abort_signal(session, CancelToken::new());
    assert_eq!(bound.id(), "sbx_recording");
    assert_eq!(
        bound.resolve_path("nested/file.txt"),
        "/workspace/nested/file.txt"
    );
}
