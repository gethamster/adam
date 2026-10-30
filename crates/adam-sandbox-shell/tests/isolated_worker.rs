//! End-to-end regressions for the confined worker and the existing public APIs.

// These integration checks exercise real process deadlines, outside workflow replay.
#![allow(clippy::disallowed_methods)]

use std::future::Future;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendRuntimeContext, SandboxRunOptions,
};
use adam_sandbox_shell::{ShellBackend, ShellInterpreter, shell_quote::shell_quote};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};

// Referencing this target makes Cargo build the installed-helper path for a custom host
// without the early re-exec hook. Its sibling location is discovered without changing env.
const HELPER: &str = env!("CARGO_BIN_EXE_adam-shell-worker");

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("isolated worker operation exceeded its outer timeout")
}

async fn command(
    interpreter: &ShellInterpreter,
    script: impl Into<String>,
) -> (i32, Vec<u8>, Vec<u8>) {
    let mut options = SandboxRunOptions::shell(script);
    options.timeout_ms = Some(5_000);
    let process = bounded(interpreter.run(options)).await.unwrap();
    let stdout: Vec<_> = process.stdout().try_collect().await.unwrap();
    let stderr: Vec<_> = process.stderr().try_collect().await.unwrap();
    (
        process.wait().await.unwrap(),
        stdout.concat(),
        stderr.concat(),
    )
}

#[cfg(unix)]
#[tokio::test]
async fn outside_files_cannot_be_read_sourced_or_changed() {
    assert!(std::path::Path::new(HELPER).is_file());
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let secret = outside.path().join("secret");
    let script = outside.path().join("startup.sh");
    let created = outside.path().join("created");
    std::fs::write(&secret, b"private sentinel\n").unwrap();
    std::fs::write(&script, b"printf 'private source sentinel'\n").unwrap();
    std::os::unix::fs::symlink(&secret, root.path().join("escape")).unwrap();
    std::os::unix::fs::symlink(&script, root.path().join("escape.sh")).unwrap();
    let interpreter = bounded(ShellInterpreter::new(root.path(), &Default::default()))
        .await
        .unwrap();
    let secret_path = shell_quote(secret.to_str().unwrap());
    let script_path = shell_quote(script.to_str().unwrap());
    let created_path = shell_quote(created.to_str().unwrap());
    for script in [
        format!("IFS= read -r stolen < {secret_path}"),
        format!("printf changed > {secret_path}"),
        format!("printf changed >> {secret_path}"),
        format!("printf changed > {created_path}"),
        format!("source {script_path}"),
        "cat escape".into(),
        "IFS= read -r stolen < escape".into(),
        "printf changed > escape".into(),
        "source escape.sh".into(),
    ] {
        let (code, stdout, stderr) = command(&interpreter, &script).await;
        assert_ne!(code, 0, "outside operation succeeded: {script}");
        for output in [&stdout, &stderr] {
            assert!(
                !String::from_utf8_lossy(output).contains("private sentinel"),
                "{script}"
            );
            assert!(
                !String::from_utf8_lossy(output).contains("private source sentinel"),
                "{script}"
            );
        }
        assert_eq!(std::fs::read(&secret).unwrap(), b"private sentinel\n");
        assert!(!created.exists(), "outside file created by {script}");
    }
    interpreter.shutdown().await;
}

#[tokio::test]
async fn completed_commands_preserve_state_and_exact_output_bytes() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("nested")).unwrap();
    let interpreter = bounded(ShellInterpreter::new(root.path(), &Default::default()))
        .await
        .unwrap();
    assert_eq!(
        command(&interpreter, "cd nested; export PERSISTED=value; greet() { printf '%s' \"$PERSISTED\"; }; printf ready > completed").await.0,
        0
    );
    assert_eq!(
        std::fs::read(root.path().join("nested/completed")).unwrap(),
        b"ready"
    );
    let (code, stdout, stderr) = command(
        &interpreter,
        "greet; printf '\\000\\377\\n'; printf 'err\\000\\376\\n' >&2; printf retained > after",
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(stdout, b"value\0\xff\n");
    assert_eq!(stderr, b"err\0\xfe\n");
    assert_eq!(
        std::fs::read(root.path().join("nested/after")).unwrap(),
        b"retained"
    );
    interpreter.shutdown().await;
}

#[tokio::test]
async fn coprocess_and_nested_background_work_finish_before_next_command() {
    let root = tempfile::tempdir().unwrap();
    let interpreter = bounded(ShellInterpreter::new(root.path(), &Default::default()))
        .await
        .unwrap();
    let (code, output, _) = command(
        &interpreter,
        "coproc { printf 'hi\\n'; }; read -r line <&\"${COPROC[0]}\"; printf '%s' \"$line\"",
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(output, b"hi");
    for script in ["printf first &", "(printf first &)"] {
        let (code, output, _) = command(&interpreter, script).await;
        assert_eq!(code, 0);
        assert_eq!(output, b"first");
        assert_eq!(command(&interpreter, "printf second").await.1, b"second");
    }
    let mut options = SandboxRunOptions::shell("(while :; do :; done &) ; :");
    options.timeout_ms = Some(100);
    assert_eq!(
        bounded(interpreter.run(options))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap(),
        124
    );
    assert!(
        interpreter
            .run(SandboxRunOptions::shell("printf later"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn timeout_cancellation_and_stop_are_terminal() {
    for cancel in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let interpreter = bounded(ShellInterpreter::new(root.path(), &Default::default()))
            .await
            .unwrap();
        let token = CancelToken::new();
        let mut options = SandboxRunOptions::shell("while :; do :; done");
        if cancel {
            options.abort = Some(token.clone());
        } else {
            options.timeout_ms = Some(100);
        }
        let run = interpreter.run(options);
        let trigger = async {
            if cancel {
                tokio::time::sleep(Duration::from_millis(100)).await;
                token.cancel();
            }
        };
        let (process, ()) = bounded(async { tokio::join!(run, trigger) }).await;
        assert_eq!(
            process.unwrap().wait().await.unwrap(),
            if cancel { 130 } else { 124 }
        );
        assert!(
            bounded(interpreter.run(SandboxRunOptions::shell("printf unexpected")))
                .await
                .is_err()
        );
        bounded(interpreter.shutdown()).await;
    }

    let root = tempfile::tempdir().unwrap();
    let interpreter = bounded(ShellInterpreter::new(root.path(), &Default::default()))
        .await
        .unwrap();
    bounded(interpreter.shutdown()).await;
    assert!(
        bounded(interpreter.run(SandboxRunOptions::shell("printf unexpected")))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn native_file_and_spawn_streams_preserve_payload_across_many_frames() {
    let directory = tempfile::tempdir().unwrap();
    let handle = bounded(ShellBackend.create(SandboxBackendCreateInput {
        template_key: None,
        session_key: "streaming-worker".into(),
        existing_metadata: None,
        tags: None,
        runtime_context: SandboxBackendRuntimeContext {
            app_root: directory.path().to_str().unwrap().into(),
        },
    }))
    .await
    .unwrap();
    let session = handle.session();
    let payload = Bytes::from(
        (0..2 * 1024 * 1024 + 17)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let chunks = payload
        .chunks(32 * 1024)
        .map(Bytes::copy_from_slice)
        .map(Ok)
        .collect::<Vec<_>>();
    bounded(session.write_file("payload", futures::stream::iter(chunks).boxed()))
        .await
        .unwrap();
    let stored: Vec<_> = bounded(session.read_file("payload"))
        .await
        .unwrap()
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(stored.concat(), payload);
    let mut options = SandboxRunOptions::shell("cat payload");
    options.timeout_ms = Some(5_000);
    let process = bounded(session.spawn(options)).await.unwrap();
    let stdout = process.stdout().try_collect::<Vec<_>>();
    let stderr = process.stderr().try_collect::<Vec<_>>();
    let (stdout, stderr, code) =
        bounded(async { tokio::try_join!(stdout, stderr, process.wait()) })
            .await
            .unwrap();
    assert_eq!(code, 0);
    assert_eq!(stdout.concat(), payload);
    assert!(stderr.is_empty());
    bounded(handle.stop()).await.unwrap();
    assert!(
        bounded(session.spawn(SandboxRunOptions::shell("printf unexpected")))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn public_run_caps_capture_while_spawn_can_stream_larger_output() {
    let directory = tempfile::tempdir().unwrap();
    let handle = bounded(ShellBackend.create(SandboxBackendCreateInput {
        template_key: None,
        session_key: "capture-budget".into(),
        existing_metadata: None,
        tags: None,
        runtime_context: SandboxBackendRuntimeContext {
            app_root: directory.path().to_str().unwrap().into(),
        },
    }))
    .await
    .unwrap();
    let session = handle.session();
    let payload = Bytes::from(vec![b'x'; 512 * 1024]);
    bounded(session.write_file(
        "payload",
        futures::stream::once(async { Ok(payload) }).boxed(),
    ))
    .await
    .unwrap();
    let script = "for n in {1..129}; do cat payload; done";
    let mut options = SandboxRunOptions::shell(script);
    options.timeout_ms = Some(60_000);
    let streamed = session.spawn(options.clone()).await.unwrap();
    let stdout =
        streamed.stdout().try_fold(
            0usize,
            |count, bytes| async move { Ok(count + bytes.len()) },
        );
    let stderr = streamed.stderr().try_collect::<Vec<_>>();
    let (bytes, stderr, code) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::try_join!(stdout, stderr, streamed.wait())
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(bytes, 129 * 512 * 1024);
    assert!(stderr.is_empty());
    assert_eq!(code, 0);
    let error = tokio::time::timeout(Duration::from_secs(60), session.run(options))
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("64 MiB"), "{error}");
    assert!(
        session
            .run(SandboxRunOptions::shell("printf later"))
            .await
            .is_err()
    );
    bounded(handle.stop()).await.unwrap();
}
