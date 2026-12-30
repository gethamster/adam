//! What a parent and the processes it starts share: the same built program again, one phase each,
//! and the loopback service that counts the calls.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::process::Command;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const ROOT_ENV: &str = "ADAM_3763_PROCESS_ROOT";
const PHASE_ENV: &str = "ADAM_3763_PROCESS_PHASE";

pub(super) fn digest(path: &Path) -> String {
    let mut source = std::fs::File::open(path).expect("test binary opens");
    let mut hash = Sha256::new();
    use std::io::Read;
    let mut buffer = [0_u8; 8192];
    loop {
        let count = source.read(&mut buffer).expect("stream binary hash");
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    format!("{:x}", hash.finalize())
}

#[expect(
    clippy::disallowed_methods,
    reason = "native process test host bounds an owned child wait outside durable workflow execution"
)]
pub(super) async fn subprocess(exe: &Path, root: &Path, phase: &str) -> u32 {
    let stdout = std::fs::File::create(root.join(format!("{phase}.stdout"))).unwrap();
    let stderr = std::fs::File::create(root.join(format!("{phase}.stderr"))).unwrap();
    let mut child = Command::new(exe)
        .args([
            "--exact",
            "process_child",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env_clear()
        // The child runs the same unoptimised futures and needs the same thread stack.
        .envs(std::env::var_os("RUST_MIN_STACK").map(|value| ("RUST_MIN_STACK", value)))
        .env(ROOT_ENV, root)
        .env(PHASE_ENV, phase)
        .env("TMPDIR", root)
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn the same already-built integration executable");
    let pid = child.id().expect("owned child PID");
    let status = match tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, child.wait()).await {
        Ok(result) => result.expect("reap child"),
        Err(_) => {
            child.kill().await.expect("kill only this owned child");
            child.wait().await.expect("reap timed-out child");
            panic!("process-cold {phase} exceeded its finite deadline");
        }
    };
    assert_eq!(status.code(), Some(0), "{phase} failed: {:?}", root);
    assert_ne!(
        pid,
        std::process::id(),
        "the phase must be a separate OS process"
    );
    pid
}

pub(super) async fn server(calls: Arc<Mutex<Vec<Value>>>) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(move |request: &Request| {
            let request: Value = serde_json::from_slice(&request.body).expect("fixture JSON-RPC");
            let result = match request["method"].as_str() {
                Some("server/discover") => json!({
                    "capabilities":{"tools":{}}, "supportedVersions":["2026-07-28"],
                    "resultType":"complete", "ttlMs":0, "cacheScope":"private"
                }),
                Some("initialize") => json!({
                    "protocolVersion":"2025-11-25", "capabilities":{"tools":{}},
                    "serverInfo":{"name":"process-cold-notes", "version":"1"}
                }),
                Some("notifications/initialized") => return ResponseTemplate::new(202),
                Some("tools/list") => json!({"tools":[{
                    "name":"save", "description":"Save a note", "inputSchema":{
                        "type":"object", "properties":{"note":{"type":"string"}},
                        "required":["note"], "additionalProperties":false
                    }
                }]}),
                Some("tools/call") => {
                    calls.lock().unwrap().push(request["params"].clone());
                    json!({"content":[{"type":"text", "text":"saved"}], "isError":false})
                }
                other => panic!("unexpected MCP method {other:?}"),
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc":"2.0", "id":request["id"], "result":result
            }))
        })
        .mount(&server)
        .await;
    server
}

/// The private folder and the phase that the owning parent gave this process.
pub(super) fn child_inputs() -> (PathBuf, String) {
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("private fixture root"));
    let phase = std::env::var_os(PHASE_ENV)
        .and_then(|phase| phase.into_string().ok())
        .expect("producer, resumer or reanswer phase");
    (root, phase)
}
