//! Authored turn tools resume through the native SQLite session after actual process exit.
#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "authored_dynamic_cold_replay/fixture.rs"]
mod fixture;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const ROOT_ENV: &str = "ADAM_AUTHORED_COLD_ROOT";
const PHASE_ENV: &str = "ADAM_AUTHORED_COLD_PHASE";
fn write(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}
fn read(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}
fn digest() -> String {
    use std::io::Read;
    let mut file = std::fs::File::open(std::env::current_exe().unwrap()).unwrap();
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 8192];
    loop {
        let count = file.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    format!("{:x}", hash.finalize())
}
#[expect(
    clippy::disallowed_methods,
    reason = "test host bounds its own subprocess outside durable workflow execution"
)]
async fn child(root: &Path, phase: &str) -> Value {
    let output = tokio::time::timeout(
        crate::drive_limit::DRIVE_LIMIT,
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "authored_process_child",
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
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v)))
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
    assert_eq!(report["binarySha256"], digest());
    report
}
fn observations<'a>(report: &'a Value, kind: &str) -> Vec<&'a Value> {
    report["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] == kind)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authored_callbacks_rebind_best_effort_after_os_exit_without_opt_in() {
    let mut proofs = Vec::new();
    for case in [
        "restored",
        "missing",
        "error",
        "conversation",
        "conversation-missing",
        "between",
    ] {
        let root = tempfile::Builder::new()
            .prefix("adam-authored-cold-")
            .tempdir()
            .unwrap();
        write(&root.path().join("settings.json"), &json!({"case":case}));
        let before = child(root.path(), "produce").await;
        let after = child(root.path(), "resume").await;
        if let Some(path) = std::env::var_os("ADAM_AUTHORED_COLD_EVIDENCE") {
            write(
                Path::new(&path),
                &json!({"completed":proofs,"current":{"case":case,"produce":before,"resume":after}}),
            );
        }
        assert_ne!(before["pid"], after["pid"]);
        assert_eq!(before["sessionId"], after["sessionId"]);
        // Dynamic tools are rebuilt before every model call.
        assert_eq!(
            observations(&before, "resolver").len(),
            observations(&before, "model").len()
        );
        assert_eq!(
            observations(&before, "execute").len(),
            usize::from(case == "between")
        );
        let rebound = observations(&after, "resolver");
        if case == "between" {
            // A cold resume may restore the finished turn's accepted callbacks from their saved
            // frame and memo; the new turn still evaluates its own tools exactly once.
            let original = &observations(&before, "resolver")[0]["turnId"];
            let fresh: Vec<_> = rebound
                .iter()
                .filter(|item| item["turnId"] != *original)
                .collect();
            assert_eq!(fresh.len(), 1, "the new turn evaluates its own tools");
            assert_eq!(rebound.last().unwrap()["turnId"], fresh[0]["turnId"]);
        } else {
            // An approval wait stays inside its owning turn, in task and conversation mode alike:
            // the approved call and the model call after it both run in the original turn.
            assert!(!rebound.is_empty());
            assert!(
                rebound
                    .iter()
                    .all(|item| item["turnId"] == observations(&before, "resolver")[0]["turnId"]),
                "the approved call resumes its owning turn"
            );
        }
        assert_eq!(
            observations(&after, "safe").len(),
            usize::from(case != "between"),
            "an independent tool still executes"
        );
        assert_eq!(
            observations(&after, "model").len(),
            if case == "between" { 1 } else { 2 }
        );
        let executed = observations(&after, "execute");
        if case == "restored" || case == "conversation" {
            assert_eq!(executed.len(), 1);
            assert_eq!(executed[0]["closure"]["captured"], "original");
        } else {
            assert!(executed.is_empty());
        }
        if after["events"].is_null() {
            // The approved task finished, and its terminal commit purged the session's payloads:
            // the observations above are the proof, and the run must have completed, not failed.
            assert_eq!(after["status"], "Completed", "{case}");
            assert!(!case.starts_with("conversation") && case != "between");
            proofs.push(json!({"case":case,"produce":before,"resume":after}));
            continue;
        }
        let prior = before["events"].as_array().unwrap();
        let current = after["events"].as_array().unwrap();
        assert_eq!(&current[..prior.len()], prior);
        assert!(
            !current[prior.len()..]
                .iter()
                .any(|event| event["type"] == "turn.failed" || event["type"] == "session.failed")
        );
        assert!(
            case != "between"
                || current[prior.len()..]
                    .iter()
                    .any(|event| event["type"] == "message.completed"
                        && event["data"]["message"] == "Continuation and next message work.")
        );
        let original_metadata =
            &before["snapshot"]["serializedContext"]["eve.turnDynamicToolMetadata"];
        let resumed_metadata =
            &after["snapshot"]["serializedContext"]["eve.turnDynamicToolMetadata"];
        assert!(
            original_metadata.is_array(),
            "persisted authored metadata present"
        );
        if case != "between" && !case.starts_with("conversation") {
            assert_eq!(
                original_metadata, resumed_metadata,
                "rebind preserves original names and explicit durable closures"
            );
        }
        let next = if case == "between" {
            let next = child(root.path(), "next").await;
            let resolved = observations(&next, "resolver");
            let previous = &rebound.last().unwrap()["turnId"];
            let fresh: Vec<_> = resolved
                .iter()
                .filter(|item| item["turnId"] != *previous)
                .collect();
            assert_eq!(fresh.len(), 1, "the next turn evaluates its own tools");
            assert_eq!(resolved.last().unwrap()["turnId"], fresh[0]["turnId"]);
            assert_eq!(observations(&next, "model").len(), 1);
            Some(next)
        } else {
            None
        };
        proofs.push(json!({"case":case,"produce":before,"resume":after,"next":next}));
    }
    if let Some(path) = std::env::var_os("ADAM_AUTHORED_COLD_EVIDENCE") {
        write(Path::new(&path), &json!({"proofs":proofs}));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "owned child process invoked by the native process-cold test"]
async fn authored_process_child() {
    let root = std::path::PathBuf::from(std::env::var_os(ROOT_ENV).unwrap());
    let phase = std::env::var_os(PHASE_ENV).unwrap().into_string().unwrap();
    let settings = read(&root.join("settings.json"));
    let case = settings["case"].as_str().unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    fixture::install(case, &phase, log.clone()).await;
    let fixture = fixture::Fixture::open(&root.join("session.sqlite")).await;
    let session = if phase == "produce" {
        fixture.produce(case).await
    } else {
        read(&root.join("produce.json"))["sessionId"]
            .as_str()
            .unwrap()
            .to_string()
    };
    if phase == "resume" && case == "between" {
        fixture
            .send(
                &session,
                adam_protocol::DeliverPayload {
                    message: Some(adam_protocol::UserContent::text(
                        "Start a new conversation turn",
                    )),
                    ..Default::default()
                },
            )
            .await;
    } else if phase == "resume" {
        let before = read(&root.join("produce.json"));
        let id = before["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["type"] == "input.requested")
            .flat_map(|event| event["data"]["requests"].as_array().unwrap())
            .find(|request| request["action"]["toolName"] == "saved")
            .unwrap()["requestId"]
            .as_str()
            .unwrap()
            .to_string();
        fixture
            .send(
                &session,
                adam_protocol::DeliverPayload {
                    input_responses: Some(vec![adam_protocol::InputResponse {
                        request_id: id,
                        option_id: Some("approve".into()),
                        text: None,
                    }]),
                    ..Default::default()
                },
            )
            .await;
    } else if phase == "next" {
        fixture
            .send(
                &session,
                adam_protocol::DeliverPayload {
                    message: Some(adam_protocol::UserContent::text("Reply in the next turn")),
                    ..Default::default()
                },
            )
            .await;
    }
    // A completed task-mode session is purged at its terminal commit (explicit-zero retention).
    let (status, purged) = fixture.status(&session).await;
    let (events, snapshot) = if purged {
        (Value::Null, Value::Null)
    } else {
        (
            json!(fixture.events(&session).await),
            fixture.snapshot(&session).await,
        )
    };
    write(
        &root.join(format!("{phase}.json")),
        &json!({"pid":std::process::id(),"binarySha256":digest(),"sessionId":session,"phase":phase,"status":status,"events":events,"snapshot":snapshot,"observations":*log.lock().unwrap()}),
    );
    fixture.close().await;
}
