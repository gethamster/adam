//! JSON-RPC transcript tests for the proxy lifecycle, porting
//! `eve-buzz-acp-adapter/src/proxy.test.ts`.
//!
//! eve's tests fake the `eve acp` child process with a Node `EventEmitter`; Rust has no
//! equivalent mocking path for `tokio::process::Child` (it is a concrete, non-trait type this
//! workspace cannot construct except through a real `spawn`), so these tests instead stand up a
//! tiny scripted `sh` subprocess as the fake backend and drive `adam_acp_buzz::proxy`'s public,
//! transport-agnostic `run_proxy_with_backend` against it via
//! `adam_acp_buzz::proxy::local_backend_from_child` — a real process, but one small and
//! deterministic enough to read as a JSON-RPC transcript.

// Ordinary test code driving real subprocesses and real timeouts, not a workflow body.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;

use adam_acp_buzz::proxy::{
    AcpBackend, ProxyOptions, local_backend_from_child, run_proxy_with_backend,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

/// A duplex pair standing in for Buzz's own stdin/stdout, so the test can write requests and read
/// whatever the proxy sends back.
struct BuzzSide {
    to_proxy: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    from_proxy: tokio::io::ReadHalf<tokio::io::DuplexStream>,
}

fn buzz_side_and_proxy_io() -> (
    BuzzSide,
    Box<dyn tokio::io::AsyncRead + Unpin + Send>,
    Box<dyn tokio::io::AsyncWrite + Unpin + Send>,
) {
    let (buzz, proxy) = tokio::io::duplex(1 << 16);
    let (proxy_read, proxy_write) = tokio::io::split(proxy);
    let (buzz_read, buzz_write) = tokio::io::split(buzz);
    (
        BuzzSide {
            to_proxy: buzz_write,
            from_proxy: buzz_read,
        },
        Box::new(proxy_read),
        Box::new(proxy_write),
    )
}

async fn read_available(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    max_wait: Duration,
) -> String {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    // First read waits up to `max_wait` for the initial byte; once something has arrived, a
    // short quiet period (20ms with nothing new) is treated as "done" rather than waiting out
    // the full `max_wait` again for every follow-up chunk.
    match tokio::time::timeout(max_wait, reader.read(&mut chunk)).await {
        Ok(Ok(n)) if n > 0 => buffer.extend_from_slice(&chunk[..n]),
        _ => return String::new(),
    }
    loop {
        match tokio::time::timeout(Duration::from_millis(20), reader.read(&mut chunk)).await {
            Ok(Ok(n)) if n > 0 => buffer.extend_from_slice(&chunk[..n]),
            _ => break,
        }
    }
    String::from_utf8_lossy(&buffer).to_string()
}

fn default_options(
    input: Box<dyn tokio::io::AsyncRead + Unpin + Send>,
    output: Box<dyn tokio::io::AsyncWrite + Unpin + Send>,
    cwd: std::path::PathBuf,
    environment: HashMap<String, String>,
) -> ProxyOptions {
    ProxyOptions {
        adam_bin: "adam".to_string(),
        buzz_cli: "buzz".to_string(),
        cwd,
        environment,
        input,
        output,
        model_id: None,
        publication_state_directory: std::env::temp_dir().join("adam-acp-buzz-transcript-tests"),
        publish_timeout: Duration::from_secs(1),
        target: None,
    }
}

/// A fake `adam acp` backend that reads one JSON-RPC line, writes it verbatim to `capture_path`
/// (so the test can inspect exactly what the proxy forwarded), answers with a canned
/// `session/new` response, then exits with the given code.
async fn fake_backend_capturing_one_line(
    capture_path: &std::path::Path,
    exit_code: i32,
) -> AcpBackend {
    let script = format!(
        "IFS= read -r line; printf '%s' \"$line\" > {}; printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; exit {exit_code}",
        shell_quote(&capture_path.to_string_lossy())
    );
    let child = Command::new("sh")
        .arg("-c")
        .arg(script)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("sh is available");
    local_backend_from_child(child)
}

/// A fake backend that never answers (used to exercise "backend exits before Buzz's input does").
async fn fake_backend_hanging_then_exiting(exit_code: i32, exit_after: Duration) -> AcpBackend {
    let script = format!("sleep {}; exit {exit_code}", exit_after.as_secs_f64());
    let child = Command::new("sh")
        .arg("-c")
        .arg(script)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("sh is available");
    local_backend_from_child(child)
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[tokio::test]
async fn rejects_a_shared_author_gate_before_spawning_the_backend() {
    let (mut buzz, proxy_input, proxy_output) = buzz_side_and_proxy_io();
    let mut environment = HashMap::new();
    environment.insert("BUZZ_ACP_RESPOND_TO".to_string(), "anyone".to_string());
    let options = default_options(proxy_input, proxy_output, std::env::temp_dir(), environment);

    let result = adam_acp_buzz::proxy::run_proxy(options).await;
    let error = result.expect_err("a shared author gate must be rejected");
    assert!(error.to_string().contains("--allow-shared-principal"));

    // Nothing should have been written back to Buzz.
    let _ = buzz.to_proxy.shutdown().await;
    let leftover = read_available(&mut buzz.from_proxy, Duration::from_millis(50)).await;
    assert!(leftover.is_empty());
}

#[tokio::test]
async fn uses_the_local_application_root_for_new_sessions() {
    let (mut buzz, proxy_input, proxy_output) = buzz_side_and_proxy_io();
    let mut environment = HashMap::new();
    environment.insert("BUZZ_ACP_RESPOND_TO".to_string(), "owner-only".to_string());
    let cwd = std::path::PathBuf::from("/tmp/adam-app");
    let options = default_options(proxy_input, proxy_output, cwd.clone(), environment);

    let capture_dir = tempfile::tempdir().unwrap();
    let capture_path = capture_dir.path().join("forwarded.json");
    let backend = fake_backend_capturing_one_line(&capture_path, 0).await;

    let run = tokio::spawn(run_proxy_with_backend(options, backend));

    buzz.to_proxy
        .write_all(
            br#"{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/buzz-working-directory","mcpServers":[]}}
"#,
        )
        .await
        .unwrap();
    // Read the echoed response, then close Buzz's side so the proxy's input loop ends normally.
    let response = read_available(&mut buzz.from_proxy, Duration::from_secs(2)).await;
    assert!(response.contains("\"id\":1"), "response: {response}");
    buzz.to_proxy.shutdown().await.unwrap();

    let result = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run_proxy_with_backend did not finish")
        .expect("task panicked");
    assert!(result.is_ok(), "run_proxy_with_backend failed: {result:?}");

    let forwarded = std::fs::read_to_string(&capture_path).unwrap();
    let forwarded: serde_json::Value = serde_json::from_str(&forwarded).unwrap();
    assert_eq!(forwarded["method"], "session/new");
    // The proxy overrides `cwd` to the local application root for a local target, discarding
    // whatever Buzz itself sent, matching eve's `runProxy`.
    assert_eq!(forwarded["params"]["cwd"], "/tmp/adam-app");
    assert_eq!(forwarded["params"]["mcpServers"], serde_json::json!([]));
}

#[tokio::test]
async fn ends_and_reports_a_nonzero_exit_when_the_backend_exits_first() {
    let (buzz, proxy_input, proxy_output) = buzz_side_and_proxy_io();
    // Deliberately never close `buzz.to_proxy`: Buzz's input stream stays open, matching eve's
    // "closes and settles its input reader when eve exits first" scenario.
    std::mem::forget(buzz);

    let mut environment = HashMap::new();
    environment.insert("BUZZ_ACP_RESPOND_TO".to_string(), "owner-only".to_string());
    let options = default_options(proxy_input, proxy_output, std::env::temp_dir(), environment);

    let backend = fake_backend_hanging_then_exiting(1, Duration::from_millis(50)).await;
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        run_proxy_with_backend(options, backend),
    )
    .await
    .expect("run_proxy_with_backend did not finish after the backend exited");

    let error = result.expect_err("a nonzero backend exit must surface as an error");
    assert!(
        error.to_string().contains("adam acp exited with status 1"),
        "error: {error}"
    );
}
