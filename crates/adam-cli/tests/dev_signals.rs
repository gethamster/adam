//! `adam dev --no-ui` stops on `SIGTERM` and `SIGHUP` exactly as on Ctrl-C, and its worker does
//! not outlive it.
//!
//! The real `adam` binary runs against a throwaway agent directory whose "build" is a stand-in
//! `cargo` (via `CARGO`) that reports the fake worker fixture as the built executable, so no agent
//! crate is compiled. The worker's pid comes from the supervisor's `.adam/logs/dev.log`.

#![cfg(unix)]
// A test binary, not a workflow body; see `fake_worker.rs`'s copy of this note.
#![allow(clippy::disallowed_methods)]

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn write_fake_cargo(dir: &Path) -> std::path::PathBuf {
    let worker = env!("CARGO_BIN_EXE_adam-cli-fake-worker");
    let script = dir.join("fake-cargo.sh");
    let mut file = std::fs::File::create(&script).unwrap();
    writeln!(
        file,
        "#!/bin/sh\necho '{{\"reason\":\"compiler-artifact\",\"target\":{{\"kind\":[\"bin\"]}},\"executable\":\"{worker}\"}}'"
    )
    .unwrap();
    drop(file);
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    script
}

fn write_agent(dir: &Path) {
    std::fs::write(
        dir.join("Cargo.toml"),
        "[package]\nname = \"signal-agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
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

/// Waits for the supervisor to log generation 0's pid.
fn wait_for_worker_pid(app_root: &Path, supervisor: &mut Child) -> i32 {
    let log = app_root.join(".adam/logs/dev.log");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(text) = std::fs::read_to_string(&log)
            && let Some(pid) = text.lines().find_map(|line| {
                let rest = line.split("generation 0 (pid ").nth(1)?;
                rest.split(')').next()?.parse::<i32>().ok()
            })
        {
            return pid;
        }
        if let Ok(Some(status)) = supervisor.try_wait() {
            panic!("adam dev exited early with {status}");
        }
        assert!(
            Instant::now() < deadline,
            "no worker pid in {}",
            log.display()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn process_exists(pid: i32) -> bool {
    // SAFETY: signal 0 only checks that the pid exists.
    unsafe { libc::kill(pid, 0) == 0 }
}

fn stop_and_assert_worker_gone(signal: libc::c_int) {
    let dir = tempfile::tempdir().unwrap();
    let app_root = std::fs::canonicalize(dir.path()).unwrap();
    write_agent(&app_root);
    let cargo = write_fake_cargo(&app_root);
    let mut supervisor = Command::new(env!("CARGO_BIN_EXE_adam"))
        .args(["dev", "--no-ui", "--port", &free_port().to_string()])
        .current_dir(&app_root)
        .env("CARGO", &cargo)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let worker = wait_for_worker_pid(&app_root, &mut supervisor);
    assert!(process_exists(worker), "worker {worker} should be running");

    // SAFETY: plain `kill(2)` on the supervisor we spawned.
    unsafe {
        libc::kill(supervisor.id() as i32, signal);
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = supervisor.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = supervisor.kill();
            panic!("adam dev did not exit after signal {signal}");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(status.success(), "adam dev exited with {status}");
    // The worker is the supervisor's child and was reaped by its drain.
    let deadline = Instant::now() + Duration::from_secs(5);
    while process_exists(worker) {
        assert!(
            Instant::now() < deadline,
            "worker {worker} outlived adam dev after signal {signal}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn sigterm_stops_adam_dev_and_its_worker() {
    stop_and_assert_worker_gone(libc::SIGTERM);
}

#[test]
fn sighup_stops_adam_dev_and_its_worker() {
    stop_and_assert_worker_gone(libc::SIGHUP);
}
