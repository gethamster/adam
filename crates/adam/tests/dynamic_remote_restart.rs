//! Native SQLite child openings retain their observations across actual process exit.
#![allow(clippy::disallowed_methods)]

#[path = "dynamic_remote_restart/authored.rs"]
mod authored;
#[path = "dynamic_remote_restart/fixture.rs"]
mod fixture;

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const ROOT_ENV: &str = "ADAM_REMOTE_COLD_ROOT";
const PHASE_ENV: &str = "ADAM_REMOTE_COLD_PHASE";
type Log = Arc<Mutex<Vec<Value>>>;

fn write(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}
fn read(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}
fn binary_digest() -> String {
    use std::io::Read;
    let mut file = std::fs::File::open(std::env::current_exe().unwrap()).unwrap();
    let mut digest = Sha256::new();
    let mut bytes = [0; 8192];
    loop {
        let count = file.read(&mut bytes).unwrap();
        if count == 0 {
            break;
        }
        digest.update(&bytes[..count]);
    }
    format!("{:x}", digest.finalize())
}

async fn subprocess(root: &Path, phase: &str) -> Value {
    let output = tokio::time::timeout(
        Duration::from_secs(180),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "remote_process_child",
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
            .env("ADAM_DEV", "1")
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{phase}: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report = read(&root.join(format!("{phase}.json")));
    assert_ne!(report["pid"], std::process::id());
    assert_eq!(report["binarySha256"], binary_digest());
    report
}

async fn upstream(State(log): State<Log>, request: Request) -> impl IntoResponse {
    if request.uri().path() == "/capture" {
        return axum::Json(log.lock().unwrap().clone()).into_response();
    }
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
    let path = parts.uri.path().to_string();
    let tenant = if path.starts_with("/a/") { "a" } else { "b" };
    log.lock().unwrap().push(json!({
        "method":parts.method.as_str(),"path":path,
        "authorization":parts.headers.get("authorization").map(|v|v.to_str().unwrap()),
        "opening":parts.headers.get("x-opening").map(|v|serde_json::from_str::<Value>(v.to_str().unwrap()).unwrap()),
        "body":serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null)
    }));
    if parts.method == http::Method::GET {
        return (
            StatusCode::OK,
            [("content-type", "application/x-ndjson")],
            Bytes::from_static(b"fixture-stream\n"),
        )
            .into_response();
    }
    (
        StatusCode::ACCEPTED,
        axum::Json(json!({"ok":true,"sessionId":format!("child-{tenant}"),"status":"accepted"})),
    )
        .into_response()
}

fn observations<'a>(report: &'a Value, kind: &str) -> Vec<&'a Value> {
    report["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["kind"] == kind)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamic_child_openings_survive_sqlite_os_process_restart() {
    let root = tempfile::Builder::new()
        .prefix("adam-remote-cold-")
        .tempdir()
        .unwrap();
    let log: Log = Arc::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server_log = log.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().fallback(upstream).with_state(server_log),
        )
        .await
        .unwrap()
    });
    write(
        &root.path().join("settings.json"),
        &json!({"origin":origin,"case":"restored"}),
    );
    let before = subprocess(root.path(), "produce").await;
    let original_db = root.path().join("original.sqlite");
    std::fs::copy(root.path().join("session.sqlite"), &original_db).unwrap();
    assert_eq!(
        before["openingMemoProducers"], 6,
        "three scoped observations per opening"
    );
    let starts = log.lock().unwrap().clone();
    assert_eq!(starts.len(), 2);
    assert_ne!(starts[0]["opening"], starts[1]["opening"]);
    let mut proofs = Vec::new();
    for case in ["restored", "url", "name", "memo", "source", "truncated"] {
        std::fs::copy(&original_db, root.path().join("session.sqlite")).unwrap();
        write(
            &root.path().join("settings.json"),
            &json!({"origin":origin,"case":case}),
        );
        let boundary = log.lock().unwrap().len();
        let after = subprocess(root.path(), "resume").await;
        assert_ne!(before["pid"], after["pid"]);
        let requests = log.lock().unwrap()[boundary..].to_vec();
        if case == "restored" {
            assert!(
                observations(&after, "credential").len() >= 6,
                "send, answer and proxy each rebuild fresh credentials for both children"
            );
            assert_eq!(after["rejectedCredentials"], 0);
            assert_eq!(after["restorationMemoProducers"], 0);
            for tenant in ["a", "b"] {
                let original = starts
                    .iter()
                    .find(|r| {
                        r["path"]
                            .as_str()
                            .unwrap()
                            .starts_with(&format!("/{tenant}/"))
                    })
                    .unwrap();
                let child_requests: Vec<_> = requests
                    .iter()
                    .filter(|r| {
                        r["path"]
                            .as_str()
                            .unwrap()
                            .starts_with(&format!("/{tenant}/"))
                    })
                    .collect();
                assert!(child_requests.iter().any(|r| r["method"] == "GET"));
                assert!(
                    child_requests
                        .iter()
                        .any(|r| r["path"].as_str().unwrap().contains("task-input"))
                );
                assert!(child_requests.iter().any(|r| r["method"] == "POST"
                    && r["path"] == format!("/{tenant}/eve/v1/session/child-{tenant}")));
                for request in child_requests {
                    assert_eq!(request["opening"], original["opening"], "{case}: {request}");
                    assert!(
                        request["authorization"]
                            .as_str()
                            .unwrap()
                            .starts_with("Bearer fixture-resume-")
                    );
                }
            }
        } else {
            assert!(
                requests.is_empty(),
                "{case} must perform zero upstream requests: {requests:?}"
            );
            assert!(
                observations(&after, "credential").is_empty(),
                "{case} must fail before credential production"
            );
            assert!(
                observations(&after, "memo").is_empty(),
                "restore-only memo never runs a producer"
            );
        }
        for report in [&before, &after] {
            let public = report["parents"].to_string();
            assert!(!public.contains("Bearer fixture-"));
            assert!(!public.contains("remoteChildBindings"));
            assert!(!public.contains("\"capture\""));
        }
        for request in &requests {
            let input = request["body"].to_string();
            assert!(!input.contains("Bearer fixture-"));
            assert!(!input.contains("remoteChildBindings"));
            assert!(!input.contains("\"capture\""));
        }
        proofs.push(json!({"case":case,"resume":after,"upstream":requests}));
        if let Some(path) = std::env::var_os("ADAM_REMOTE_COLD_EVIDENCE") {
            write(
                Path::new(&path),
                &json!({"produce":before,"starts":starts,"proofs":proofs}),
            );
        }
    }
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "owned subprocess invoked by the SQLite process-cold test"]
async fn remote_process_child() {
    let root = std::path::PathBuf::from(std::env::var_os(ROOT_ENV).unwrap());
    let phase = std::env::var(PHASE_ENV).unwrap();
    let settings = read(&root.join("settings.json"));
    let log: Log = Arc::default();
    let report = fixture::run(&root, &phase, &settings, log).await;
    write(&root.join(format!("{phase}.json")), &report);
}
