//! One session for each case: a process asks for the approval, and another one takes the answer.
use std::path::Path;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::process::{digest, server, subprocess};
use super::support::{
    self, Case, Fixture, install_bundle, install_model, principal, read_json, write_json,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
struct Settings {
    case: Case,
    // This address belongs only to the parent's loopback MCP fixture.
    endpoint: String,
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

pub(super) async fn check(case: Case) {
    let exe = std::env::current_exe().expect("integration binary");
    let binary_sha256 = digest(&exe);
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
                assert!(pending.is_empty(), "the original request actually settled");
                assert_eq!(policies.len(), 1);
                assert_eq!(after["matchedOriginFrames"], true);
                assert_eq!(wire_calls.len(), 1);
                let mut notes: Vec<_> = wire_calls
                    .iter()
                    .map(|call| call["arguments"]["note"].as_str().unwrap())
                    .collect();
                notes.sort();
                assert_eq!(notes, ["first"]);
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
                                && event["data"]["result"]["callId"] == request["action"]["callId"])
                            .count(),
                        1
                    );
                }
                assert!(!delta.iter().any(|event| event["type"] == "session.failed"));
            }
            Case::Rejected => {
                assert_eq!(policies.len(), 1);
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
                // Restoration never installs the replacement under the accepted identity, so
                // the original call's connection is unavailable.
                assert_terminal_candidates(
                    delta,
                    pending,
                    "rejected",
                    "The connection for this tool call is unavailable.",
                );
                assert!(!delta.iter().any(|event| matches!(
                    event["type"].as_str(),
                    Some("approval.settled" | "action.result" | "turn.started")
                )));
                let mut restored: Vec<_> = after["observations"]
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
                // Each preparation pass re-reads the same origin frame.
                restored.dedup();
                assert_eq!(
                    json!(restored),
                    before["originFrames"],
                    "the current origin resource was prepared before the identity guard"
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
            1,
            "the same original call becomes executable once"
        );
        let mut notes: Vec<_> = effects
            .iter()
            .map(|call| call["arguments"]["note"].as_str().unwrap())
            .collect();
        notes.sort();
        assert_eq!(notes, ["first"]);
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

pub(super) fn process_child(root: &Path, phase: &str) {
    assert!(matches!(phase, "produce" | "resume" | "reanswer"));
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
        install_model(phase, settings.case, Arc::clone(&calls), Arc::clone(&log));
        install_bundle(
            if phase == "reanswer" {
                Case::Same
            } else {
                settings.case
            },
            phase,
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
