//! Real pipes and child lifetime, rather than a captured-command string assertion.
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use adam_definitions::sandbox::SandboxProcess;
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;
use tokio::io::AsyncReadExt;

use super::capture::capture_search;
use super::{CommandInput, command_options};

struct Child {
    child: tokio::sync::Mutex<tokio::process::Child>,
    stdout: Mutex<Option<tokio::process::ChildStdout>>,
    stderr: Mutex<Option<tokio::process::ChildStderr>>,
    reaped: Arc<AtomicBool>,
    broken_stdout: bool,
}

fn bytes<R: tokio::io::AsyncRead + Unpin + Send + 'static>(
    reader: R,
) -> BoxStream<'static, Result<Bytes, BoxError>> {
    futures::stream::try_unfold(reader, |mut reader| async move {
        let mut chunk = vec![0; 4096];
        let n = reader.read(&mut chunk).await?;
        chunk.truncate(n);
        Ok::<_, BoxError>((n > 0).then_some((Bytes::from(chunk), reader)))
    })
    .boxed()
}

impl SandboxProcess for Child {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        if self.broken_stdout {
            futures::stream::once(async { Err("synthetic reader failure".into()) }).boxed()
        } else {
            bytes(self.stdout.lock().take().unwrap())
        }
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        bytes(self.stderr.lock().take().unwrap())
    }
    fn write_stdin(&self, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async {
            let status = self.child.lock().await.wait().await?;
            self.reaped.store(true, Ordering::SeqCst);
            Ok(status.code().unwrap_or(-1))
        })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            self.child.lock().await.start_kill()?;
            Ok(())
        })
    }
}

async fn spawn(script: &str, broken_stdout: bool) -> (Box<dyn SandboxProcess>, Arc<AtomicBool>) {
    let mut command = tokio::process::Command::new("sh");
    command.arg("-c").arg(script);
    spawn_command(command, broken_stdout)
}

fn spawn_command(
    mut command: tokio::process::Command,
    broken_stdout: bool,
) -> (Box<dyn SandboxProcess>, Arc<AtomicBool>) {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let reaped = Arc::new(AtomicBool::new(false));
    let handle = Child {
        stdout: Mutex::new(child.stdout.take()),
        stderr: Mutex::new(child.stderr.take()),
        child: tokio::sync::Mutex::new(child),
        reaped: reaped.clone(),
        broken_stdout,
    };
    (Box::new(handle), reaped)
}

#[tokio::test]
async fn drains_diagnostic_flood_before_useful_match_and_keeps_only_8192_bytes() {
    let (child, reaped) = spawn("i=0; while [ $i -lt 20000 ]; do printf 'diagnostic 0123456789\\n' >&2; i=$((i+1)); done; printf 'a:1:needle\\n'; exit 2", false).await;
    let result = tokio::time::timeout(Duration::from_secs(10), capture_search(child, 100))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.stdout, "a:1:needle\n");
    assert_eq!(result.exit_code, 2);
    assert_eq!(result.stderr.len(), 8192);
    assert!(!result.fenced);
    assert!(reaped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn result_budget_stops_and_reaps_actual_unbounded_producer() {
    let (child, reaped) = spawn("while :; do printf 'a:1:needle\\n'; done", false).await;
    let result = tokio::time::timeout(Duration::from_secs(5), capture_search(child, 3))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.stdout.lines().count(), 3);
    assert!(result.fenced);
    assert!(reaped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn reader_failure_and_dropped_capture_both_terminate_and_reap_the_child() {
    for broken in [true, false] {
        let (child, reaped) = spawn("while :; do :; done", broken).await;
        if broken {
            assert!(capture_search(child, 3).await.is_err());
        } else {
            assert!(
                tokio::time::timeout(Duration::from_millis(25), capture_search(child, 3))
                    .await
                    .is_err()
            );
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while !reaped.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("owned child must be reaped after cancellation or read failure");
    }
}

#[tokio::test]
async fn actual_gnu_compatible_search_uses_one_global_budget_and_literal_argv() {
    let root = std::env::temp_dir().join(format!("adam-grep-argv-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    for index in 0..250 {
        std::fs::write(root.join(format!("match-{index:03}.ts")), "needle\n").unwrap();
    }
    let input = CommandInput {
        context_lines: 0,
        effective_limit: 3,
        glob: Some("*.ts"),
        ignore_case: false,
        literal: true,
        normalized_path: root.to_str().unwrap(),
        pattern: "needle",
    };
    for ripgrep in [false, true] {
        let options = command_options(&input, ripgrep);
        let mut command = tokio::process::Command::new(&options.cmd);
        command.args(&options.args);
        let (process, reaped) = spawn_command(command, false);
        let result = capture_search(process, 3).await.unwrap();
        assert_eq!(result.stdout.lines().count(), 3);
        assert!(result.stdout.lines().all(|line| line.contains(":1:needle")));
        assert!(result.fenced);
        assert!(reaped.load(Ordering::SeqCst));
    }
    let pattern = "$(printf SHOULD_NOT_EXECUTE)'literal";
    let path = root.join("-notes.txt");
    std::fs::write(&path, format!("{pattern}\n")).unwrap();
    for ripgrep in [false, true] {
        let options = command_options(
            &CommandInput {
                normalized_path: path.to_str().unwrap(),
                pattern,
                glob: None,
                ..input
            },
            ripgrep,
        );
        assert_eq!(options.cmd, if ripgrep { "rg" } else { "grep" });
        assert!(options.shell_command().is_none());
        let mut command = tokio::process::Command::new(&options.cmd);
        command.args(&options.args);
        let (process, _) = spawn_command(command, false);
        let result = capture_search(process, 3).await.unwrap();
        assert!(result.stdout.contains(pattern));
        assert!(result.stdout.starts_with(&format!("{}:1:", path.display())));
        assert_eq!(result.exit_code, 0);
    }
    let binary = root.join("data.bin");
    std::fs::write(&binary, b"needle\n\0binary\n").unwrap();
    // The source change qualifies GNU-compatible binary skipping. ripgrep's
    // inherited explicit-binary-file diagnostic behavior is outside that claim.
    {
        let options = command_options(
            &CommandInput {
                normalized_path: binary.to_str().unwrap(),
                glob: None,
                ..input
            },
            false,
        );
        let mut command = tokio::process::Command::new(&options.cmd);
        command.args(&options.args);
        let (process, reaped) = spawn_command(command, false);
        let result = capture_search(process, 3).await.unwrap();
        assert!(result.stdout.is_empty(), "binary content must be skipped");
        assert_eq!(result.exit_code, 1);
        assert!(reaped.load(Ordering::SeqCst));
    }
    // Actual traversal diagnostics and useful matches coexist; retaining stderr
    // must not close its pipe before GNU/BSD grep flushes stdout.
    let mut command = tokio::process::Command::new("grep");
    command.args(["-n", "-H", "-F", "-e", pattern]).arg(&path);
    for index in 0..250 {
        command.arg(root.join(format!("missing-{index}-{}", "x".repeat(50))));
    }
    let (process, _) = spawn_command(command, false);
    let result = capture_search(process, 100).await.unwrap();
    assert!(result.stdout.contains(pattern));
    assert_eq!(result.exit_code, 2);
    assert_eq!(result.stderr.len(), 8192);
}

#[tokio::test]
async fn unterminated_output_has_an_independent_byte_fence_and_is_reaped() {
    let (child, reaped) = spawn(
        "while :; do printf 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'; done",
        false,
    )
    .await;
    let result = capture_search(child, 1000).await.unwrap();
    assert_eq!(
        result.stdout.len(),
        crate::truncate_output::MAX_OUTPUT_BYTES
    );
    assert!(result.fenced);
    assert!(reaped.load(Ordering::SeqCst));
    let invalid_utf8 = vec![0xff; 8192];
    let bounded = super::capture::bounded_utf8(&invalid_utf8, 8192);
    assert!(bounded.len() <= 8192);
    assert!(bounded.ends_with('\u{fffd}'));
}
