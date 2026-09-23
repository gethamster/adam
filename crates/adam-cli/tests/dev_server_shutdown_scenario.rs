//! Port of eve's `test/scenarios/dev-server-shutdown.scenario.test.ts` ("eve dev shutdown").
//!
//! The real `adam dev --no-ui` runs against a throwaway agent whose "build" is a stand-in `cargo`
//! (via `CARGO`) reporting the fake worker fixture as the built executable, as
//! `tests/dev_signals.rs` does; no agent crate is compiled. eve's `returns within one second
//! after ${signal}` is one test per signal.

#![cfg(unix)]
// A test binary, not a workflow body; see `fake_worker.rs`'s copy of this note.
#![allow(clippy::disallowed_methods)]

use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

/// A stand-in `cargo`: records that the build started, waits `build_seconds`, then reports the
/// fake worker as the built bin target.
fn write_fake_cargo(dir: &Path, build_seconds: u32) -> PathBuf {
    let worker = env!("CARGO_BIN_EXE_adam-cli-fake-worker");
    let script = dir.join("fake-cargo.sh");
    let started = dir.join("build-started");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\ntouch '{}'\nsleep {build_seconds}\necho '{{\"reason\":\"compiler-artifact\",\"target\":{{\"kind\":[\"bin\"]}},\"executable\":\"{worker}\"}}'\n",
            started.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    script
}

fn write_agent(dir: &Path) {
    std::fs::write(
        dir.join("Cargo.toml"),
        "[package]\nname = \"shutdown-agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.join("agent")).unwrap();
    std::fs::write(dir.join("agent/instructions.md"), "Be brief.\n").unwrap();
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Dev {
    _dir: tempfile::TempDir,
    app_root: PathBuf,
    child: Child,
    port: u16,
}

fn spawn_dev(build_seconds: u32) -> Dev {
    let dir = tempfile::tempdir().unwrap();
    let app_root = std::fs::canonicalize(dir.path()).unwrap();
    write_agent(&app_root);
    let cargo = write_fake_cargo(&app_root, build_seconds);
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_adam"))
        .args(["dev", "--no-ui", "--port", &port.to_string()])
        .current_dir(&app_root)
        .env("CARGO", &cargo)
        .env("ADAM_TELEMETRY_DISABLED", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    Dev {
        _dir: dir,
        app_root,
        child,
        port,
    }
}

fn wait_until(what: &str, dev: &mut Dev, ready: impl Fn(&Dev) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ready(dev) {
        if let Ok(Some(status)) = dev.child.try_wait() {
            panic!("adam dev exited early with {status}");
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// eve's `signalAndAwaitExit`: signals `adam dev` and times its exit, escalating to `SIGKILL`
/// after 10s (`forced_kill`).
fn signal_and_await_exit(dev: &mut Dev, signal: libc::c_int) -> (ExitStatus, Duration, bool) {
    let started = Instant::now();
    // SAFETY: plain `kill(2)` on the child we spawned.
    unsafe {
        libc::kill(dev.child.id() as i32, signal);
    }
    loop {
        if let Some(status) = dev.child.try_wait().unwrap() {
            return (status, started.elapsed(), false);
        }
        if started.elapsed() >= Duration::from_secs(10) {
            let _ = dev.child.kill();
            let status = dev.child.wait().unwrap();
            return (status, started.elapsed(), true);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn returns_within_one_second_after(signal: libc::c_int) {
    let mut dev = spawn_dev(0);
    wait_until("the dev server", &mut dev, |dev| {
        std::net::TcpStream::connect(("127.0.0.1", dev.port)).is_ok()
    });

    let (status, duration, forced_kill) = signal_and_await_exit(&mut dev, signal);

    assert!(!forced_kill);
    assert!(duration < Duration::from_secs(1), "{duration:?}");
    assert_eq!(status.code(), Some(0), "{status}");
    assert_eq!(status.signal(), None);
    assert!(std::net::TcpStream::connect(("127.0.0.1", dev.port)).is_err());
}

#[test]
fn returns_within_one_second_after_sigint() {
    returns_within_one_second_after(libc::SIGINT);
}

#[test]
fn returns_within_one_second_after_sigterm() {
    returns_within_one_second_after(libc::SIGTERM);
}

#[test]
fn returns_within_one_second_when_signalled_during_startup() {
    // The initial build takes 30s; the signal lands while it runs.
    let mut dev = spawn_dev(30);
    wait_until("the initial build", &mut dev, |dev| {
        dev.app_root.join("build-started").exists()
    });

    let (_, duration, forced_kill) = signal_and_await_exit(&mut dev, libc::SIGTERM);

    assert!(!forced_kill);
    assert!(duration < Duration::from_secs(1), "{duration:?}");
}
