//! The real Discovery binary must remain observable without inventing identity.
#![allow(clippy::disallowed_methods)] // Real process readiness uses wall-clock deadlines.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_branch-agent"));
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
async fn discovery_starts_without_model_credentials_and_denies_work() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bind = listener.local_addr().unwrap();
    drop(listener);
    let mut server = Server(
        binary()
            .args(["serve", "--bind", &bind.to_string()])
            .env("SYSTEM_SETUP_ONLY", "1")
            .env("ADAM_MODEL_PROVIDER", "chatgpt")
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
                "Discovery exited before ready"
            );
            if client.get(format!("{base}/")).send().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let health = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = health.json().await.unwrap();
    assert_eq!(body["component"], "discovery");
    assert_eq!(body["status"], "setup_required");
    assert_eq!(body["configured"], false);
    for path in ["/invoke", "/channels/eve", "/auth/google", "/api/projects"] {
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
fn unconfigured_workers_and_invocations_are_denied() {
    for command in ["worker", "adam-worker", "invoke", "adam-invoke"] {
        let output = binary()
            .arg(command)
            .env("SYSTEM_SETUP_ONLY", "1")
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("unavailable until tenant setup"));
    }
}

#[test]
fn public_or_invalid_setup_configuration_cannot_start_discovery() {
    for (flag, bind) in [("1", "0.0.0.0:0"), ("1", "[::]:0"), ("true", "127.0.0.1:0")] {
        let output = binary()
            .args(["serve", "--bind", bind])
            .env("SYSTEM_SETUP_ONLY", flag)
            .output()
            .unwrap();
        assert!(!output.status.success());
    }
}

#[test]
fn existing_configured_startup_still_requires_model_authentication() {
    for flag in [None, Some("0")] {
        let mut command = binary();
        command.arg("serve").env("ADAM_MODEL_PROVIDER", "chatgpt");
        if let Some(flag) = flag {
            command.env("SYSTEM_SETUP_ONLY", flag);
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("Adam model configuration:"));
    }
}

#[test]
fn setup_help_uses_the_existing_cli_usage() {
    let output = binary()
        .args(["serve", "--help"])
        .env("SYSTEM_SETUP_ONLY", "1")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("usage: <agent> <command>"));
}
