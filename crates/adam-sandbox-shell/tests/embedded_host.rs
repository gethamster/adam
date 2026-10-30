//! A custom embedding binary must dispatch workers before normal application startup.

// These integration checks exercise real process deadlines, outside workflow replay.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use adam_definitions::sandbox::SandboxRunOptions;
use adam_sandbox_shell::ShellInterpreter;
use futures::TryStreamExt;

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(code) = adam_sandbox::try_run_worker(&args) {
        std::process::exit(code);
    }
    if args
        .first()
        .is_some_and(|arg| arg == "--private-installation")
    {
        args.remove(0);
    } else if !args.first().is_some_and(|arg| {
        matches!(
            arg.as_str(),
            "--helper-startup-tests"
                | "--untrusted-helper"
                | "--missing-helper"
                | "--parent-waits"
                | "--parent-exits"
        )
    }) {
        // A CI checkout may be shared-writable. Test re-execution from the same
        // private installation boundary required of a custom production host.
        let status = private_installation(&args);
        if !status.success() {
            std::process::exit(status.code().unwrap_or(1));
        }
        return;
    }

    // Re-executing this binary must return through the hook above. Reaching normal startup
    // would otherwise recursively create another application and corrupt the worker protocol.
    assert!(
        !args.iter().any(|arg| arg == "__adam-sandbox-worker"),
        "worker reached normal application startup"
    );
    assert!(adam_sandbox::reexec_enabled());
    println!("custom host application startup");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            #[cfg(unix)]
            {
                if let [mode, root] = args.as_slice()
                    && matches!(mode.as_str(), "--untrusted-helper" | "--missing-helper")
                {
                    rejected_helper_fixture(mode, std::path::Path::new(root)).await;
                    return;
                }
                if args == ["--helper-startup-tests"] {
                    helper_startup_tests().await;
                    return;
                }
            }
            #[cfg(target_os = "macos")]
            if let [mode, root] = args.as_slice()
                && matches!(mode.as_str(), "--parent-waits" | "--parent-exits")
            {
                parent_fixture(mode == "--parent-exits", std::path::Path::new(root)).await;
                unreachable!("the parent fixture must wait or exit without dropping the worker");
            }
            #[cfg(unix)]
            helper_startup_tests().await;
            tokio::time::timeout(Duration::from_secs(20), async {
                let root = tempfile::tempdir().unwrap();
                let interpreter = ShellInterpreter::new(root.path(), &Default::default())
                    .await
                    .unwrap();
                let mut options =
                    SandboxRunOptions::shell("printf embedded > completed; printf worker");
                options.timeout_ms = Some(5_000);
                let process = interpreter.run(options).await.unwrap();
                // The old public API completes before returning, even before output is read.
                assert_eq!(
                    std::fs::read(root.path().join("completed")).unwrap(),
                    b"embedded"
                );
                let output: Vec<_> = process.stdout().try_collect().await.unwrap();
                assert_eq!(output.concat(), b"worker");
                assert_eq!(process.wait().await.unwrap(), 0);
                interpreter.shutdown().await;
            })
            .await
            .expect("embedded worker test exceeded its outer timeout");
            #[cfg(target_os = "macos")]
            for mode in ["--parent-waits", "--parent-exits"] {
                tokio::time::timeout(Duration::from_secs(5), parent_death(mode))
                    .await
                    .unwrap_or_else(|_| panic!("{mode}: worker survived its parent's exit"));
            }
        });
}

fn private_installation(args: &[String]) -> std::process::ExitStatus {
    let mut builder = tempfile::Builder::new();
    builder.prefix("adam-embedded-host-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    // CI owns this private parent and removes it on cancellation too.
    let parent = std::env::var_os("ADAM_TEST_INSTALL_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| "/tmp".into());
    let directory = builder.tempdir_in(parent).unwrap();
    let executable = directory.path().join("embedded-host");
    std::fs::copy(std::env::current_exe().unwrap(), &executable).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(directory.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    std::process::Command::new(executable)
        .arg("--private-installation")
        .args(args)
        // Exercise the early re-exec hook even when the surrounding workspace
        // suite has an explicitly installed helper for its other test binaries.
        .env_remove("ADAM_SHELL_WORKER")
        .status()
        .unwrap()
}

#[cfg(unix)]
async fn rejected_helper_fixture(mode: &str, root: &std::path::Path) {
    if mode == "--missing-helper" {
        let provider = adam_sandbox::registered_backends()
            .find(|provider| provider.name == "shell")
            .expect("the shell backend is linked");
        assert!(
            !(provider.is_available)(),
            "missing helper advertised availability"
        );
    }
    match ShellInterpreter::new(root, &Default::default()).await {
        Ok(interpreter) => {
            interpreter.shutdown().await;
            panic!("{mode}: invalid helper unexpectedly started");
        }
        Err(error) => {
            if mode == "--untrusted-helper" {
                assert!(
                    error.to_string().contains("outside its writable workspace"),
                    "workspace helper was not rejected before launch: {error}"
                );
            }
        }
    }
}

#[cfg(unix)]
async fn helper_startup_tests() {
    use std::os::unix::fs::PermissionsExt;

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("workspace");
    std::fs::create_dir(&root).unwrap();
    let marker = directory.path().join("helper-executed");
    let helper = root.join("adam-shell-worker");
    let marker_arg = adam_sandbox_shell::shell_quote::shell_quote(marker.to_str().unwrap());
    std::fs::write(
        &helper,
        format!("#!/bin/sh\nprintf invoked > {marker_arg}\nexit 99\n"),
    )
    .unwrap();
    std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o700)).unwrap();
    for (mode, candidate) in [
        ("--untrusted-helper", helper),
        ("--missing-helper", root.join("does-not-exist")),
    ] {
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([mode, root.to_str().unwrap()])
            .env("ADAM_SHELL_WORKER", candidate)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap_or_else(|_| panic!("{mode}: helper rejection timed out"))
            .unwrap();
        assert!(status.success(), "{mode}: {status}");
        assert!(
            !marker.exists(),
            "{mode}: workspace helper code was executed"
        );
        println!("{mode}: rejected before helper execution");
    }
}

// macOS reaps these orphan workers through launchd. A Linux test needs its own subreaper
// before it can distinguish a live process from an unreaped orphan using kill(pid, 0).
#[cfg(target_os = "macos")]
async fn parent_fixture(exit_immediately: bool, root: &std::path::Path) {
    use adam_definitions::sandbox::{
        SandboxBackend, SandboxBackendCreateInput, SandboxBackendRuntimeContext,
    };

    let handle = adam_sandbox_shell::ShellBackend
        .create(SandboxBackendCreateInput {
            template_key: None,
            session_key: "parent-death".into(),
            existing_metadata: None,
            tags: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: root.to_str().unwrap().into(),
            },
        })
        .await
        .unwrap();
    let session = handle.session();
    let _process = session
        .spawn(SandboxRunOptions::shell(
            "printf '%s' \"$$\" > worker.pid; while :; do :; done",
        ))
        .await
        .unwrap();
    let pid_file = worker_pid_file(root);
    while read_pid(&pid_file).is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    if exit_immediately {
        // Intentionally bypass Drop and runtime teardown: only parent-death handling can
        // stop the CPU-bound worker after this exit.
        std::process::exit(0);
    }
    std::future::pending::<()>().await;
}

#[cfg(target_os = "macos")]
fn worker_pid_file(root: &std::path::Path) -> std::path::PathBuf {
    root.join(".adam/sandbox/shell/sessions/parent-death/worker.pid")
}

#[cfg(target_os = "macos")]
fn read_pid(path: &std::path::Path) -> Option<libc::pid_t> {
    std::fs::read_to_string(path).ok()?.parse().ok()
}

#[cfg(target_os = "macos")]
async fn parent_death(mode: &str) {
    let root = tempfile::tempdir().unwrap();
    let mut parent = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([mode, root.path().to_str().unwrap()])
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let parent_pid = parent.id().unwrap();
    let pid_file = worker_pid_file(root.path());
    let worker_pid = loop {
        if let Some(pid) = read_pid(&pid_file) {
            break pid;
        }
        if let Some(status) = parent.try_wait().unwrap() {
            if let Some(pid) = read_pid(&pid_file) {
                break pid;
            }
            panic!("{mode}: fixture exited before recording its worker PID: {status}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert!(worker_pid > 1);
    assert_ne!(worker_pid as u32, parent_pid);
    assert_ne!(worker_pid as u32, std::process::id());
    if mode == "--parent-waits" {
        assert!(parent.try_wait().unwrap().is_none());
        // SAFETY: signal 0 only checks the worker PID recorded by this fixture.
        assert_eq!(unsafe { libc::kill(worker_pid, 0) }, 0);
        // This Child is the fixture we just spawned, never a PID discovered from the host.
        parent.kill().await.unwrap();
    } else {
        assert!(parent.wait().await.unwrap().success());
    }
    loop {
        // SAFETY: signal 0 checks the specific worker recorded by our isolated fixture;
        // it does not signal any process or enumerate unrelated host processes.
        if unsafe { libc::kill(worker_pid, 0) } == -1 {
            let error = std::io::Error::last_os_error();
            assert_eq!(error.raw_os_error(), Some(libc::ESRCH), "{mode}: {error}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    println!("{mode}: confined worker exited after parent death");
}
