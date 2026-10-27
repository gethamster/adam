//! Exercise the actual server bootstrap without database or provider settings.
#![allow(clippy::disallowed_methods)] // Real process readiness uses wall-clock deadlines.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam-runs-server"));
    command.env_clear();
    // Preserve only the coverage output location, never ambient runtime credentials.
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
    command
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn unconfigured_binary_is_healthy_but_cannot_admit_work() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bind = listener.local_addr().unwrap();
    drop(listener);
    let mut server = Server(
        binary()
            .env("SYSTEM_SETUP_ONLY", "1")
            .env("ADAM_RUNS_BIND", bind.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    let base = format!("http://{bind}");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "server exited before ready"
            );
            if client.get(format!("{base}/healthz")).send().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let health = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = health.json().await.unwrap();
    assert_eq!(body["component"], "runs");
    assert_eq!(body["configured"], false);
    assert_eq!(body["execution_enabled"], false);
    for path in [
        "/adam/v1/runs/example/feedback",
        "/auth/google",
        "/api/projects",
    ] {
        assert_eq!(
            client
                .post(format!("{base}{path}"))
                .body("{}")
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[cfg(unix)]
    {
        assert!(
            Command::new("/bin/kill")
                .arg("-TERM")
                .arg(server.0.id().to_string())
                .status()
                .unwrap()
                .success()
        );
        let status = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(status) = server.0.try_wait().unwrap() {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(status.success(), "SIGTERM must shut down cleanly: {status}");
    }
}

#[test]
fn ordinary_bootstrap_still_requires_real_configuration() {
    for flag in [None, Some("0")] {
        let mut command = binary();
        command.env("ADAM_RUNS_DATABASE", "");
        if let Some(flag) = flag {
            command.env("SYSTEM_SETUP_ONLY", flag);
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("ADAM_RUNS_DATABASE"));
    }
}

#[test]
fn invalid_setup_flags_and_public_listeners_fail_closed() {
    for (flag, bind) in [("true", "127.0.0.1:0"), ("1", "0.0.0.0:0"), ("1", "[::]:0")] {
        let output = binary()
            .env("SYSTEM_SETUP_ONLY", flag)
            .env("ADAM_RUNS_BIND", bind)
            .output()
            .unwrap();
        assert!(!output.status.success());
    }
}

#[cfg(unix)]
#[test]
fn non_unicode_setup_flag_is_rejected_without_printing_its_contents() {
    use std::os::unix::ffi::OsStringExt;
    let output = binary()
        .env(
            "SYSTEM_SETUP_ONLY",
            std::ffi::OsString::from_vec(vec![0xff]),
        )
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("SYSTEM_SETUP_ONLY must be 0 or 1"));
}
