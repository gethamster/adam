use super::*;

#[tokio::test]
async fn runs_a_shell_command_and_captures_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
        .await
        .unwrap();
    let process = interpreter
        .run(SandboxSpawnOptions::shell("echo hello"))
        .await
        .unwrap();
    let bytes: Vec<Bytes> = process.stdout().map(|c| c.unwrap()).collect().await;
    let text = String::from_utf8(bytes.concat()).unwrap();
    assert_eq!(text.trim(), "hello");
    assert_eq!(process.wait().await.unwrap(), 0);
}

#[tokio::test]
async fn tracks_working_directory_across_commands() {
    let dir = tempfile::tempdir().unwrap();
    let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
        .await
        .unwrap();
    interpreter
        .run(SandboxSpawnOptions::shell("mkdir sub && cd sub"))
        .await
        .unwrap();
    let process = interpreter
        .run(SandboxSpawnOptions::shell("pwd"))
        .await
        .unwrap();
    let bytes: Vec<Bytes> = process.stdout().map(|c| c.unwrap()).collect().await;
    let text = String::from_utf8(bytes.concat()).unwrap();
    assert!(text.trim().ends_with("/sub"));
}

#[tokio::test]
async fn unsupported_command_reports_a_clear_error_and_exit_127() {
    let dir = tempfile::tempdir().unwrap();
    let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
        .await
        .unwrap();
    let process = interpreter
        .run(SandboxSpawnOptions::shell("totally-not-a-real-command"))
        .await
        .unwrap();
    let code = process.wait().await.unwrap();
    let stderr_bytes: Vec<Bytes> = process.stderr().map(|c| c.unwrap()).collect().await;
    let stderr_text = String::from_utf8(stderr_bytes.concat()).unwrap();
    assert_eq!(code, 127);
    assert!(
        stderr_text.contains("command not found"),
        "stderr was: {stderr_text}"
    );
}

#[tokio::test]
async fn cd_cannot_escape_the_jail() {
    let dir = tempfile::tempdir().unwrap();
    let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
        .await
        .unwrap();
    // `cd`'s failure exit code is asserted on its own command (rather than
    // `cd ... && pwd`, where a failed `cd` would short-circuit `pwd` and never run it).
    let cd_process = interpreter
        .run(SandboxSpawnOptions::shell("cd /../../.."))
        .await
        .unwrap();
    assert_ne!(
        cd_process.wait().await.unwrap(),
        0,
        "cd must report failure"
    );

    let pwd_process = interpreter
        .run(SandboxSpawnOptions::shell("pwd"))
        .await
        .unwrap();
    let bytes: Vec<Bytes> = pwd_process.stdout().map(|c| c.unwrap()).collect().await;
    let text = String::from_utf8(bytes.concat()).unwrap();
    let root = interpreter.jail.root_path.to_string_lossy().into_owned();
    assert_eq!(text.trim(), root, "cd must not leave the jail root");
}

#[tokio::test]
async fn set_via_env_scrubbing_only_exposes_requested_vars() {
    let dir = tempfile::tempdir().unwrap();
    let mut env = std::collections::BTreeMap::new();
    env.insert("MY_VAR".to_string(), "hi".to_string());
    // Attempting to widen the jail through env is silently ignored.
    env.insert(JAIL_ROOT_VAR.to_string(), "/".to_string());
    let interpreter = ShellInterpreter::new(dir.path(), &env).await.unwrap();
    let script = format!("echo \"$MY_VAR:${JAIL_ROOT_VAR}\"");
    let process = interpreter
        .run(SandboxSpawnOptions::shell(script))
        .await
        .unwrap();
    let bytes: Vec<Bytes> = process.stdout().map(|c| c.unwrap()).collect().await;
    let text = String::from_utf8(bytes.concat()).unwrap();
    let root = interpreter.jail.root_path.to_string_lossy().into_owned();
    assert_eq!(text.trim(), format!("hi:{root}"));
}

#[tokio::test]
async fn respects_a_timeout() {
    // A genuinely CPU-bound infinite loop must not outlive its deadline.
    let dir = tempfile::tempdir().unwrap();
    let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
        .await
        .unwrap();
    let mut options = SandboxSpawnOptions::shell("while :; do :; done");
    options.timeout_ms = Some(50);
    let pid = interpreter.worker.lock().await.child.id().unwrap();
    let process = tokio::time::timeout(Duration::from_secs(3), interpreter.run(options))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(process.wait().await.unwrap(), 124);
    assert!(
        interpreter
            .run(SandboxSpawnOptions::shell("echo later"))
            .await
            .is_err()
    );
    #[cfg(unix)]
    // SAFETY: signal 0 only checks whether the already reaped child still exists.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, 0) }, -1);
}

#[tokio::test]
async fn capture_budget_errors_and_reaps_instead_of_truncating_success() {
    let dir = tempfile::tempdir().unwrap();
    let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
        .await
        .unwrap();
    let process = interpreter
        .spawn_with_limit(
            SandboxSpawnOptions::shell("printf 123456789; printf abcdefgh >&2"),
            Some(16),
        )
        .await
        .unwrap();
    let stdout = process.stdout().try_collect::<Vec<_>>();
    let stderr = process.stderr().try_collect::<Vec<_>>();
    let outcome = tokio::time::timeout(Duration::from_secs(3), async {
        futures::try_join!(stdout, stderr, process.wait())
    })
    .await
    .unwrap();
    assert!(outcome.unwrap_err().to_string().contains("capture limit"));
    assert!(
        interpreter
            .run(SandboxSpawnOptions::shell("printf later"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn queued_deadline_cannot_execute_late_or_cancel_the_current_command() {
    let dir = tempfile::tempdir().unwrap();
    let interpreter = ShellInterpreter::new(dir.path(), &Default::default())
        .await
        .unwrap();
    let current = interpreter
        .spawn(SandboxSpawnOptions::shell("while :; do :; done"))
        .await
        .unwrap();
    let mut options = SandboxSpawnOptions::shell("printf late > should-not-exist");
    options.timeout_ms = Some(20);
    let error = tokio::time::timeout(Duration::from_secs(2), interpreter.run(options))
        .await
        .unwrap()
        .err()
        .unwrap();
    assert!(error.to_string().contains("timed out waiting"));
    assert!(!dir.path().join("should-not-exist").exists());
    assert!(!interpreter.dead.load(Ordering::Acquire));
    current.kill().await.unwrap();
}
