//! Eve #3763: actual process exit must discard connection callbacks before SQLite resumption.
//! This is a test-only proposal; no custom harness resolver or registry hydration is installed.

#[path = "approval_resource_process_cold/support.rs"]
mod support;
#[path = "approval_resource_process_cold/whole_followthrough.rs"]
mod whole_followthrough;

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use support::{Fixture, install_bundle, install_model, principal, read_json, write_json};
use tokio::process::Command;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const ROOT_ENV: &str = "ADAM_3763_PROCESS_ROOT";
const PHASE_ENV: &str = "ADAM_3763_PROCESS_PHASE";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
struct Settings {
    case: Case,
    // This address belongs only to the parent's loopback MCP fixture.
    endpoint: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Case {
    Same,
    Rejected,
    ChangedInstance,
    ChangedOnReplayTurn,
    MissingConnection,
    MissingPolicy,
}

impl Case {
    fn request_count(self) -> usize {
        if matches!(self, Self::ChangedOnReplayTurn) {
            1
        } else {
            2
        }
    }
}

fn digest(path: &Path) -> String {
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
async fn subprocess(exe: &Path, root: &Path, phase: &str) -> u32 {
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
    let status = match tokio::time::timeout(Duration::from_secs(45), child.wait()).await {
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

fn assert_terminal_candidates(delta: &[Value], requests: &[Value], outcome: &str, reason: &str) {
    for request in requests {
        assert_eq!(
            delta
                .iter()
                .filter(|event| event["type"] == "approval.candidate"
                    && event["data"]["requestId"] == request["requestId"]
                    && event["data"]["responderPrincipalId"] == "bob"
                    && event["data"]["outcome"] == outcome
                    && event["data"]["reason"] == reason)
                .count(),
            1,
            "this answer must reach the current owning authorizer"
        );
    }
}

async fn server(calls: Arc<Mutex<Vec<Value>>>) -> MockServer {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_approval_reconstructs_origin_connections_after_os_process_exit() {
    let exe = std::env::current_exe().expect("integration binary");
    let binary_sha256 = digest(&exe);
    for case in [
        Case::Same,
        Case::Rejected,
        Case::ChangedInstance,
        Case::ChangedOnReplayTurn,
        Case::MissingConnection,
        Case::MissingPolicy,
    ] {
        let cell_root = tempfile::Builder::new()
            .prefix("adam-3763-cell-")
            .tempdir()
            .expect("owned private SQLite/process fixture")
            .keep();
        let root = cell_root.as_path();
        eprintln!("ADAM_3763_RETAINED_CELL={}", root.display());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let server = server(Arc::clone(&calls)).await;
        write_json(
            &root.join("settings.json"),
            &Settings {
                case,
                endpoint: format!("{}/mcp", server.uri()),
            },
        );
        let producer_pid = subprocess(&exe, root, "produce").await;
        let before = read_json(&root.join("produce.json"));
        assert_eq!(before["pid"], producer_pid);
        assert_eq!(before["binarySha256"], binary_sha256);
        assert!(
            calls.lock().unwrap().is_empty(),
            "parking must precede tool service I/O"
        );
        let consumer_pid = subprocess(&exe, root, "resume").await;
        let after = read_json(&root.join("resume.json"));
        assert_ne!(producer_pid, consumer_pid);
        assert_eq!(after["pid"], consumer_pid);
        assert_eq!(after["binarySha256"], binary_sha256);
        assert_eq!(after["samePriorEventPrefix"], true);
        assert_eq!(after["initialBundledArtifactsAbsent"], true);
        assert_eq!(after["sessionId"], before["sessionId"]);
        assert_eq!(after["requestIds"], before["requestIds"]);
        let policies = after["policies"].as_array().unwrap();
        let current = after["events"].as_array().unwrap();
        let prior = before["events"].as_array().unwrap();
        let delta = &current[prior.len()..];
        let pending = after["currentPendingRequests"].as_array().unwrap();
        {
            let wire_calls = calls.lock().unwrap();
            assert!(
                !delta.iter().any(|event| event["type"] == "session.failed"),
                "an unrelated setup/runtime failure cannot satisfy a negative oracle"
            );
            match case {
                Case::Same => {
                    assert!(
                        pending.is_empty(),
                        "both original requests actually settled"
                    );
                    assert_eq!(policies.len(), 2);
                    assert_eq!(after["matchedOriginFrames"], true);
                    assert_eq!(wire_calls.len(), 2);
                    let mut notes: Vec<_> = wire_calls
                        .iter()
                        .map(|call| call["arguments"]["note"].as_str().unwrap())
                        .collect();
                    notes.sort();
                    assert_eq!(notes, ["first", "second"]);
                    for request in before["requests"].as_array().unwrap() {
                        assert_eq!(
                            delta
                                .iter()
                                .filter(|event| event["type"] == "approval.settled"
                                    && event["data"]["requestId"] == request["requestId"])
                                .count(),
                            1
                        );
                        assert_eq!(
                            delta
                                .iter()
                                .filter(|event| event["type"] == "action.result"
                                    && event["data"]["result"]["callId"]
                                        == request["action"]["callId"])
                                .count(),
                            1
                        );
                    }
                    assert!(!delta.iter().any(|event| event["type"] == "session.failed"));
                }
                Case::Rejected => {
                    assert_eq!(policies.len(), 2);
                    assert_eq!(after["matchedOriginFrames"], true);
                    assert!(wire_calls.is_empty());
                    assert_eq!(after["modelCalls"], 0);
                    assert_eq!(
                        after["currentPendingRequests"],
                        before["currentPendingRequests"]
                    );
                    assert!(!delta.iter().any(|event| event["type"] == "turn.started"));
                    assert_terminal_candidates(
                        delta,
                        pending,
                        "rejected",
                        "Only the notes owner can approve.",
                    );
                    assert!(!delta.iter().any(|event| matches!(
                        event["type"].as_str(),
                        Some("approval.settled" | "action.result")
                    )));
                }
                Case::ChangedInstance => {
                    // This fixture replaces the instance before approval preparation. The native
                    // fixed executor must reject its original pin before calling the new policy.
                    assert!(
                        policies.is_empty(),
                        "a replacement instance cannot authorize the original call"
                    );
                    assert!(
                        wire_calls.is_empty(),
                        "a changed instance must never receive execution"
                    );
                    assert_eq!(after["modelCalls"], 0);
                    assert_eq!(
                        after["currentPendingRequests"],
                        before["currentPendingRequests"]
                    );
                    assert_terminal_candidates(
                        delta,
                        pending,
                        "rejected",
                        "The connection for this tool call changed or is unavailable. Request a new tool call and approval.",
                    );
                    assert!(!delta.iter().any(|event| matches!(
                        event["type"].as_str(),
                        Some("approval.settled" | "action.result" | "turn.started")
                    )));
                    let restored: Vec<_> = after["observations"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|entry| entry["kind"] == "resource")
                        .map(|entry| {
                            assert_eq!(entry["phase"], "resume");
                            assert_eq!(entry["current"], json!(principal("alice")));
                            assert_eq!(entry["initiator"], json!(principal("alice")));
                            entry["frame"].clone()
                        })
                        .collect();
                    assert_eq!(
                        json!(restored),
                        before["originFrames"],
                        "both current origin resources were prepared before the identity guard"
                    );
                }
                Case::ChangedOnReplayTurn => {
                    assert!(pending.is_empty(), "the original approval actually settled");
                    assert_eq!(
                        policies.len(),
                        1,
                        "original-identity policy runs before later turn replacement"
                    );
                    assert_eq!(after["matchedOriginFrames"], true);
                    assert_eq!(policies[0]["instanceKey"], "original");
                    assert!(
                        wire_calls.is_empty(),
                        "the replacement instance must receive no execution"
                    );
                    let request = &before["requests"][0];
                    assert_eq!(
                        delta
                            .iter()
                            .filter(|event| event["type"] == "approval.settled"
                                && event["data"]["requestId"] == request["requestId"])
                            .count(),
                        1
                    );
                    assert_eq!(
                        delta
                            .iter()
                            .filter(|event| event["type"] == "input.resolved"
                                && event["data"]["resolutions"].as_array().is_some_and(
                                    |resolutions| resolutions
                                        .iter()
                                        .any(|value| value["requestId"] == request["requestId"])
                                ))
                            .count(),
                        1
                    );
                    let failures: Vec<_> = delta
                        .iter()
                        .filter(|event| {
                            event["type"] == "action.result"
                                && event["data"]["result"]["callId"] == request["action"]["callId"]
                        })
                        .collect();
                    assert_eq!(
                        failures.len(),
                        1,
                        "the exact approved call fails once at the native identity guard"
                    );
                    assert_eq!(failures[0]["data"]["status"], "failed");
                    assert_eq!(failures[0]["data"]["result"]["isError"], true);
                    assert_eq!(
                        failures[0]["data"]["error"]["message"],
                        "The connection for this tool call changed or is unavailable. Request a new tool call and approval."
                    );
                    let observations = after["observations"].as_array().unwrap();
                    let policy_position = observations
                        .iter()
                        .position(|entry| entry["kind"] == "policy")
                        .unwrap();
                    let replacement_position = observations
                        .iter()
                        .position(|entry| {
                            entry["kind"] == "resource"
                                && entry["frame"]["sequence"] == 1
                                && entry["instanceKey"] == "replacement"
                        })
                        .unwrap();
                    assert!(
                        policy_position < replacement_position,
                        "actual origin restoration and policy precede the actual new-turn connection replacement"
                    );
                    assert_eq!(
                        after["modelCalls"], 1,
                        "native failed-tool continuation consumes the exact guarded error once"
                    );
                }
                Case::MissingConnection | Case::MissingPolicy => {
                    let (outcome, reason) = if matches!(case, Case::MissingConnection) {
                        // Native fixed-wrapper guard rejects an unavailable connection; the
                        // discovered-tool missing-authorizer path instead fails the candidate.
                        (
                            "rejected",
                            "The connection for this tool call is unavailable.",
                        )
                    } else {
                        (
                            "failed",
                            "We couldn’t verify your approval. Please try again.",
                        )
                    };
                    assert_terminal_candidates(delta, pending, outcome, reason);
                    assert!(
                        policies.is_empty(),
                        "lost current authorizer cannot reuse an old closure"
                    );
                    assert!(wire_calls.is_empty());
                    assert_eq!(after["modelCalls"], 0);
                    assert_eq!(
                        after["currentPendingRequests"],
                        before["currentPendingRequests"]
                    );
                    assert!(!delta.iter().any(|event| matches!(
                        event["type"].as_str(),
                        Some("approval.settled" | "action.result" | "turn.started")
                    )));
                }
            }
            for policy in policies {
                assert_eq!(
                    policy["phase"], "resume",
                    "producer callback cannot survive exec"
                );
                assert_eq!(policy["requester"], json!(principal("alice")));
                assert_eq!(policy["responder"], json!(principal("bob")));
                assert_eq!(policy["initiator"], json!(principal("alice")));
                assert_eq!(policy["resourceCurrent"], json!(principal("alice")));
                assert_eq!(policy["resourceInitiator"], json!(principal("alice")));
            }
        }
        if matches!(
            case,
            Case::Rejected | Case::MissingConnection | Case::MissingPolicy
        ) {
            // Restore only the fixture's current declared service/policy, then prove the same
            // durable calls remain answerable in another OS process. No checkpoint is edited.
            let again_pid = subprocess(&exe, root, "reanswer").await;
            assert_ne!(again_pid, producer_pid);
            assert_ne!(again_pid, consumer_pid);
            let again = read_json(&root.join("reanswer.json"));
            assert_eq!(again["samePriorEventPrefix"], true);
            assert_eq!(again["requestIds"], before["requestIds"]);
            assert_eq!(again["currentPendingRequests"], json!([]));
            assert_eq!(again["matchedOriginFrames"], true);
            let effects = calls.lock().unwrap();
            assert_eq!(
                effects.len(),
                2,
                "same original calls each become executable once"
            );
            let mut notes: Vec<_> = effects
                .iter()
                .map(|call| call["arguments"]["note"].as_str().unwrap())
                .collect();
            notes.sort();
            assert_eq!(notes, ["first", "second"]);
            for request in before["requests"].as_array().unwrap() {
                let events = again["events"].as_array().unwrap();
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| event["type"] == "approval.settled"
                            && event["data"]["requestId"] == request["requestId"])
                        .count(),
                    1
                );
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| event["type"] == "action.result"
                            && event["data"]["result"]["callId"] == request["action"]["callId"])
                        .count(),
                    1
                );
            }
        }
        // subprocess() has waited for each child; the loopback server is owned by this cell.
        assert_eq!(digest(&exe), binary_sha256);
    }
}

#[test]
#[ignore = "called only by the owning parent with explicit private phase inputs"]
fn process_child() {
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("private fixture root"));
    let phase = std::env::var_os(PHASE_ENV)
        .and_then(|phase| phase.into_string().ok())
        .expect("producer, resumer or reanswer phase");
    if phase.starts_with("whole-") {
        whole_followthrough::process_child(&root, &phase);
        return;
    }
    assert!(matches!(phase.as_str(), "produce" | "resume" | "reanswer"));
    let settings: Settings =
        serde_json::from_value(read_json(&root.join("settings.json"))).expect("bounded settings");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("child runtime");
    runtime.block_on(async {
        let empty = adam_runtime::runtime_session::get_active_runtime_session()
            .compiled_artifacts()
            .is_none();
        assert!(
            empty,
            "fresh process begins before any bundle or callback installation"
        );
        let log = Arc::new(Mutex::new(Vec::new()));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        install_model(&phase, settings.case, Arc::clone(&calls), Arc::clone(&log));
        install_bundle(
            if phase == "reanswer" {
                Case::Same
            } else {
                settings.case
            },
            &phase,
            &settings.endpoint,
            Arc::clone(&log),
        )
        .await;
        let fixture = Fixture::open(&root.join("session.sqlite")).await;
        let before = if phase == "produce" {
            None
        } else {
            Some(read_json(&root.join(if phase == "reanswer" {
                "resume.json"
            } else {
                "produce.json"
            })))
        };
        let session = match &before {
            None => {
                fixture
                    .produce_requests(settings.case.request_count())
                    .await
            }
            Some(prior) => prior["sessionId"].as_str().unwrap().to_owned(),
        };
        let prior_events = fixture.events(&session).await;
        if let Some(prior) = &before {
            assert_eq!(
                json!(prior_events),
                prior["events"],
                "SQLite stream survives OS exit"
            );
            fixture.answer(&session, &prior["requestIds"]).await;
        }
        let events = fixture.events(&session).await;
        let pending = fixture.current_pending(&session).await;
        assert!(!events.iter().any(|event| event["type"] == "session.failed"));
        let requests = support::requests(&events);
        let request_ids: Vec<_> = requests.iter().map(|r| r["requestId"].clone()).collect();
        let policies: Vec<_> = log
            .lock()
            .unwrap()
            .iter()
            .filter(|v| v["kind"] == "policy")
            .cloned()
            .collect();
        let origin_frames = match &before {
            None => log
                .lock()
                .unwrap()
                .iter()
                .filter(|v| v["kind"] == "resource")
                .map(|v| v["frame"].clone())
                .fold(Vec::new(), |mut origins, id| {
                    if !origins.contains(&id) {
                        origins.push(id);
                    }
                    origins
                }),
            Some(prior) => serde_json::from_value(prior["originFrames"].clone()).unwrap(),
        };
        let observed: Vec<_> = policies.iter().map(|v| v["origin"].clone()).collect();
        if phase == "produce" {
            let expected = settings.case.request_count();
            assert_eq!(
                origin_frames.len(),
                expected,
                "each request has its own actual origin turn"
            );
            if expected == 2 {
                assert_ne!(origin_frames[0]["turnId"], origin_frames[1]["turnId"]);
            }
            assert_eq!(requests.len(), expected);
            assert_eq!(
                pending, requests,
                "actual latest committed state owns both requests"
            );
            assert!(policies.is_empty());
            assert_eq!(
                calls.load(std::sync::atomic::Ordering::SeqCst),
                settings.case.request_count()
            );
        }
        let result = json!({
            "pid":std::process::id(), "binarySha256":digest(&std::env::current_exe().unwrap()),
            "initialBundledArtifactsAbsent":empty, "sessionId":session,
            "requests":requests, "requestIds":request_ids, "events":events,
            "currentPendingRequests":pending,
            "originFrames":origin_frames, "policies":policies,
            "matchedOriginFrames":observed == origin_frames,
            "samePriorEventPrefix":before.as_ref().is_none_or(|prior|
                prior["events"] == json!(prior_events)),
            "modelCalls":calls.load(std::sync::atomic::Ordering::SeqCst),
            "observations":*log.lock().unwrap(),
        });
        fixture.close().await;
        write_json(&root.join(format!("{phase}.json")), &result);
    });
}
