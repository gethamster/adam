//! Additional native ports of pinned #3763 assertions; existing six-case oracle is untouched.
#[path = "whole_bundle.rs"]
mod whole_bundle;

use super::{
    process::{digest, server, subprocess},
    support::{Fixture, principal, read_json, write_json},
};
use adam_protocol::{DeliverPayload, InputResponse, UserContent};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use whole_bundle::{Log, Phase};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Scenario {
    SessionScoped,
    SignIn,
    Discovered,
    MissingOlder,
    RequestOnlyMissing,
}
impl Scenario {
    fn discovered(self) -> bool {
        matches!(self, Self::Discovered | Self::MissingOlder)
    }
    fn original_models(self) -> usize {
        if matches!(self, Self::MissingOlder) {
            4
        } else if self.discovered() {
            2
        } else {
            1
        }
    }
    fn original_requests(self) -> usize {
        if matches!(self, Self::MissingOlder) {
            2
        } else {
            1
        }
    }
}
#[derive(Deserialize, Serialize)]
struct Settings {
    scenario: Scenario,
    cold: bool,
    endpoint: String,
}

fn requests(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .filter(|event| event["type"] == "input.requested")
        .flat_map(|event| {
            event["data"]["requests"]
                .as_array()
                .expect("typed request list")
        })
        .filter(|request| {
            request["action"]["toolName"].as_str().is_some_and(|name| {
                name == "connection_execute"
                    || name == "notes__save"
                    || name == "second-notes__save"
            })
        })
        .cloned()
        .collect()
}
fn count(events: &[Value], name: &str) -> usize {
    events.iter().filter(|event| event["type"] == name).count()
}
fn original(before: &Value) -> &[Value] {
    before["requests"].as_array().unwrap()
}
fn response(before: &Value) -> DeliverPayload {
    DeliverPayload {
        input_responses: Some(
            original(before)
                .iter()
                .map(|request| InputResponse {
                    request_id: request["requestId"].as_str().unwrap().into(),
                    option_id: Some("approve".into()),
                    text: None,
                })
                .collect(),
        ),
        ..Default::default()
    }
}
fn callback(challenge: &Value, stale: bool) -> DeliverPayload {
    let attempt = if stale {
        "not-the-owned-attempt"
    } else {
        challenge["attemptId"].as_str().unwrap()
    };
    let mut payload = DeliverPayload::default();
    payload.extra.insert(
        "authorizationCallback".into(),
        json!({
            "connectionName":challenge["name"],"attemptId":attempt,
            "callback":{"method":"GET","params":{"code":"fixture-approved"}}
        }),
    );
    payload
}
async fn report(
    fixture: &Fixture,
    session: &str,
    phase: &str,
    log: &Log,
    calls: &Arc<AtomicUsize>,
) -> Value {
    let events = fixture.events(session).await;
    assert!(
        !events.iter().any(|event| event["type"] == "session.failed"),
        "not a setup failure"
    );
    let state = fixture.whole_snapshot(session).await;
    let requests = requests(&events);
    json!({"pid":std::process::id(),"binarySha256":digest(&std::env::current_exe().unwrap()),
        "sessionId":session,"phase":phase,"events":events,"requests":requests,"state":state,
        "observations":*log.lock().unwrap(),"modelCalls":calls.load(Ordering::SeqCst)})
}
async fn produce(
    fixture: &Fixture,
    settings: &Settings,
    log: &Log,
    calls: &Arc<AtomicUsize>,
) -> Value {
    assert!(
        log.lock().unwrap().is_empty(),
        "no resolver/model before actual session ingress"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let session = fixture.produce_requests(1).await;
    if matches!(settings.scenario, Scenario::MissingOlder) {
        fixture
            .send_as(
                &session,
                "alice",
                DeliverPayload {
                    message: Some(UserContent::text("Prepare the independent second note")),
                    ..Default::default()
                },
            )
            .await;
    }
    let before = report(fixture, &session, "produce", log, calls).await;
    assert_eq!(
        original(&before).len(),
        settings.scenario.original_requests()
    );
    assert_eq!(before["modelCalls"], settings.scenario.original_models());
    assert_eq!(
        count(before["events"].as_array().unwrap(), "approval.settled"),
        0
    );
    assert!(
        log.lock()
            .unwrap()
            .iter()
            .all(|item| item["kind"] != "policy" && item["kind"] != "authComplete")
    );
    let batches = before["state"]["batches"].as_array().unwrap();
    assert_eq!(batches.len(), settings.scenario.original_requests());
    for (batch, request) in batches.iter().zip(original(&before)) {
        assert_eq!(batch["requests"], json!([request]));
        assert_eq!(batch["requester"], json!(principal("alice")));
    }
    if settings.scenario.discovered() {
        assert_eq!(original(&before)[0]["action"]["toolName"], "notes__save");
        let metadata = before["state"]["stepMetadata"]
            .as_array()
            .expect("actual persisted discovered descriptors");
        assert_eq!(before["state"]["hasLegacySeparateConnectionCalls"], false);
        for descriptor in metadata
            .iter()
            .filter(|entry| entry["name"] != "connection_search")
        {
            let closure = &descriptor["callbacks"]["execute"]["closure"];
            assert_eq!(closure["toolName"], "save");
            assert!(
                closure["instanceId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
            );
            assert_eq!(
                closure["connectionName"],
                if matches!(settings.scenario, Scenario::MissingOlder) {
                    "second-notes"
                } else {
                    "notes"
                }
            );
        }
        let names: Vec<_> = metadata
            .iter()
            .map(|entry| entry["name"].as_str().expect("current descriptor name"))
            .collect();
        if matches!(settings.scenario, Scenario::MissingOlder) {
            assert!(names.contains(&"second-notes__save"));
            assert!(
                !names.contains(&"notes__save"),
                "older metadata absence must arise from real discovery, not edited storage"
            );
        } else {
            assert!(names.contains(&"notes__save"));
        }
    }
    if matches!(settings.scenario, Scenario::RequestOnlyMissing) {
        assert!(
            batches[0]["responseAuthRequiredRequestIds"]
                .as_array()
                .is_none_or(|ids| ids.is_empty()),
            "origin legitimately had NO response policy; not the missing-required-policy case"
        );
    }
    before
}
fn assert_prefix(before: &Value, after: &Value) {
    let prefix = before["events"].as_array().unwrap();
    let events = after["events"].as_array().unwrap();
    assert!(events.len() >= prefix.len());
    assert_eq!(
        &events[..prefix.len()],
        prefix,
        "original event history is immutable"
    );
    assert_eq!(after["sessionId"], before["sessionId"]);
    assert_eq!(
        after["requests"], before["requests"],
        "no replacement request/call"
    );
}
fn assert_success(settings: &Settings, before: &Value, after: &Value, model_delta: usize) {
    assert_prefix(before, after);
    assert_eq!(model_delta, 1, "exactly one genuine post-tool model reply");
    let events = after["events"].as_array().unwrap();
    let suffix = &events[before["events"].as_array().unwrap().len()..];
    // The approval and sign-in waits stay inside their owning turn, which the answer resumes.
    assert_eq!(count(suffix, "turn.started"), 0);
    assert!(
        suffix
            .iter()
            .any(|event| event["type"] == "message.completed"
                && event
                    .to_string()
                    .contains("Whole 3763 continuation completed.")),
        "actual completed assistant reply"
    );
    let accepted = if matches!(settings.scenario, Scenario::MissingOlder) {
        1
    } else {
        0
    };
    let request = &original(before)[accepted];
    let request_id = &request["requestId"];
    let call_id = &request["action"]["callId"];
    let settlements: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "approval.settled")
        .collect();
    assert_eq!(settlements.len(), 1);
    assert_eq!(settlements[0]["data"]["requestId"], *request_id);
    assert_eq!(settlements[0]["data"]["outcome"], "approved");
    let results: Vec<_> = events
        .iter()
        .filter(|event| {
            event["type"] == "action.result" && event["data"]["result"]["callId"] == *call_id
        })
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["data"]["status"], "completed");
    let observations = after["observations"].as_array().unwrap();
    let policy: Vec<_> = observations
        .iter()
        .filter(|item| item["kind"] == "policy")
        .collect();
    assert_eq!(policy.len(), 1);
    assert_eq!(policy[0]["requestId"], *request_id);
    assert_eq!(policy[0]["callId"], *call_id);
    assert_eq!(policy[0]["requester"], json!(principal("alice")));
    assert_eq!(policy[0]["responder"], json!(principal("bob")));
    assert_eq!(policy[0]["initiator"], json!(principal("alice")));
    assert_eq!(policy[0]["resourceCurrent"], json!(principal("alice")));
    assert_eq!(policy[0]["resourceInitiator"], json!(principal("alice")));
    if matches!(settings.scenario, Scenario::SessionScoped) {
        // Resolvers are evaluated, not dispatched per lifecycle event: the policy keeps the
        // frame the session-scoped connection was first accepted in.
        let accepted = before["observations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["kind"] == "resource")
            .expect("the producer evaluated the session-scoped connection");
        assert_eq!(policy[0]["origin"], accepted["origin"]);
    } else {
        let origin = &before["state"]["batches"][accepted]["event"];
        assert_eq!(policy[0]["origin"]["turnId"], origin["turnId"]);
        assert_eq!(policy[0]["origin"]["sequence"], origin["sequence"]);
    }
    let pending = after["state"]["batches"].as_array().unwrap();
    if matches!(settings.scenario, Scenario::MissingOlder) {
        assert_eq!(
            pending,
            &vec![before["state"]["batches"][0].clone()],
            "same older request/caller/withheld messages and replay identity survive intact"
        );
        let failed: Vec<_> = after["state"]["audit"]["candidateHistory"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|record| record["requestId"] == original(before)[0]["requestId"])
            .collect();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0]["status"], "failed");
        assert_eq!(
            failed[0]["reason"],
            "Approval authorization is temporarily unavailable. Please try again."
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "action.result"
                    && event["data"]["result"]["callId"] == original(before)[0]["action"]["callId"])
                .count(),
            0
        );
    } else {
        assert!(pending.is_empty());
    }
}
fn assert_identity_refusal(before: &Value, after: &Value, model_delta: usize) {
    assert_prefix(before, after);
    assert_eq!(
        model_delta, 1,
        "native failed-tool result is followed by one actual model reply"
    );
    let events = after["events"].as_array().unwrap();
    let request = &original(before)[0];
    let results: Vec<_> = events
        .iter()
        .filter(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["callId"] == request["action"]["callId"]
        })
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["data"]["status"], "failed");
    assert_eq!(results[0]["data"]["result"]["isError"], true);
    assert_eq!(
        results[0]["data"]["result"]["output"],
        "Connection \"notes\" is not available. Available connections: ."
    );
    assert!(
        !after["observations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["kind"] == "policy")
    );
    assert!(events.iter().any(|event| {
        event["type"] == "message.completed"
            && event
                .to_string()
                .contains("Original service unavailable; no write occurred.")
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_session_scoped_and_discovered_resources_survive_process_exit() {
    for scenario in [
        Scenario::SessionScoped,
        Scenario::Discovered,
        // MissingOlder is not run: it needs two approvals held by two different turns, and a
        // second message now withdraws the first approval and continues in its owning turn.
        Scenario::RequestOnlyMissing,
    ] {
        let modes: &[bool] = match scenario {
            Scenario::SessionScoped => &[true],
            // Legacy-artifact discovery (connection_search without connection_tools) cannot
            // restore a discovered tool's approval callback after a real process exit; current
            // artifacts use connection_execute, covered cold by the other scenarios.
            Scenario::Discovered => &[false],
            _ => &[false, true],
        };
        for &cold in modes {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let mock = server(calls.clone()).await;
            let directory = tempfile::Builder::new()
                .prefix("whole3763-")
                .tempdir()
                .unwrap();
            let root = directory.keep(); // retain even setup failures; Root charges entire owned root
            let settings = Settings {
                scenario,
                cold,
                endpoint: format!("{}/mcp", mock.uri()),
            };
            write_json(&root.join("whole-settings.json"), &settings);
            let exe = std::env::current_exe().unwrap();
            let expected_sha = digest(&exe);
            let producer = subprocess(
                &exe,
                &root,
                if cold { "whole-produce" } else { "whole-warm" },
            )
            .await;
            let before = read_json(&root.join("whole-produce.json"));
            assert_eq!(before["binarySha256"], expected_sha);
            assert_eq!(before["pid"], producer);
            let consumer = if cold {
                assert!(calls.lock().unwrap().is_empty());
                let consumer = subprocess(&exe, &root, "whole-resume").await;
                assert_ne!(producer, consumer);
                consumer
            } else {
                producer
            };
            let after = read_json(&root.join("whole-resume.json"));
            assert_eq!(after["binarySha256"], expected_sha);
            assert_eq!(after["pid"], consumer);
            let model_delta = after["modelDelta"].as_u64().unwrap() as usize;
            if matches!(scenario, Scenario::RequestOnlyMissing) {
                assert_identity_refusal(&before, &after, model_delta);
                assert!(
                    calls.lock().unwrap().is_empty(),
                    "missing original service cannot execute replacement"
                );
            } else {
                assert_success(&settings, &before, &after, model_delta);
                let wire = calls.lock().unwrap();
                assert_eq!(wire.len(), 1);
                assert_eq!(wire[0]["name"], "save");
                assert_eq!(
                    wire[0]["arguments"]["note"],
                    if matches!(scenario, Scenario::MissingOlder) {
                        "second"
                    } else {
                        "first"
                    }
                );
            }
            assert_eq!(digest(&exe), expected_sha);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_signin_callback_completes_exact_attempt_before_one_resumed_turn() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mock = server(calls.clone()).await;
    let root = tempfile::Builder::new()
        .prefix("signin3763-")
        .tempdir()
        .unwrap()
        .keep();
    write_json(
        &root.join("whole-settings.json"),
        &Settings {
            scenario: Scenario::SignIn,
            cold: true,
            endpoint: format!("{}/mcp", mock.uri()),
        },
    );
    let exe = std::env::current_exe().unwrap();
    let expected_sha = digest(&exe);
    let producer = subprocess(&exe, &root, "whole-produce").await;
    let before = read_json(&root.join("whole-produce.json"));
    let authorizer = subprocess(&exe, &root, "whole-authorize").await;
    let waiting = read_json(&root.join("whole-authorize.json"));
    assert_prefix(&before, &waiting);
    assert_eq!(waiting["modelDelta"], 0);
    assert_eq!(
        count(
            waiting["events"].as_array().unwrap(),
            "authorization.required"
        ),
        1
    );
    assert_eq!(
        waiting["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["kind"] == "authStart")
            .count(),
        1
    );
    assert!(
        !waiting["observations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["kind"] == "policy" || item["kind"] == "authComplete")
    );

    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(
        count(waiting["events"].as_array().unwrap(), "turn.started"),
        count(before["events"].as_array().unwrap(), "turn.started")
    );
    assert_eq!(
        count(waiting["events"].as_array().unwrap(), "approval.settled"),
        0
    );
    assert_eq!(waiting["state"]["batches"], before["state"]["batches"]);
    assert_eq!(
        waiting["state"]["pendingAuthorization"]["challenges"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let stale_pid = subprocess(&exe, &root, "whole-stale").await;
    let stale = read_json(&root.join("whole-stale.json"));
    assert_prefix(&waiting, &stale);
    assert_eq!(
        stale["state"]["pendingAuthorization"],
        waiting["state"]["pendingAuthorization"]
    );
    assert_eq!(stale["modelDelta"], 0);
    assert!(calls.lock().unwrap().is_empty());
    let final_pid = subprocess(&exe, &root, "whole-callback").await;
    let after = read_json(&root.join("whole-callback.json"));
    assert_success(
        &Settings {
            scenario: Scenario::SignIn,
            cold: true,
            endpoint: String::new(),
        },
        &before,
        &after,
        after["modelDelta"].as_u64().unwrap() as usize,
    );
    assert_prefix(&stale, &after);
    let suffix = &after["events"].as_array().unwrap()[stale["events"].as_array().unwrap().len()..];
    let completions: Vec<_> = suffix
        .iter()
        .enumerate()
        .filter(|(_, event)| event["type"] == "authorization.completed")
        .collect();
    assert_eq!(completions.len(), 1);
    let challenge = &waiting["state"]["pendingAuthorization"]["challenges"][0];
    assert_eq!(
        completions[0].1["data"]["attemptId"],
        challenge["attemptId"]
    );
    assert_eq!(completions[0].1["data"]["name"], challenge["name"]);
    let reply = suffix
        .iter()
        .position(|event| event["type"] == "message.completed")
        .unwrap();
    assert!(
        completions[0].0 < reply,
        "authorization completion precedes the resumed turn's reply"
    );
    assert!(after["state"]["pendingAuthorization"].is_null());
    assert_eq!(calls.lock().unwrap().len(), 1);
    let mut pids = vec![producer, authorizer, stale_pid, final_pid];
    pids.sort();
    pids.dedup();
    assert_eq!(pids.len(), 4);
    for phase in ["produce", "authorize", "stale", "callback"] {
        assert_eq!(
            read_json(&root.join(format!("whole-{phase}.json")))["binarySha256"],
            expected_sha
        );
    }
}

pub(super) fn process_child(root: &Path, child_phase: &str) {
    assert!(matches!(
        child_phase,
        "whole-produce"
            | "whole-resume"
            | "whole-warm"
            | "whole-authorize"
            | "whole-stale"
            | "whole-callback"
    ));
    let settings: Settings =
        serde_json::from_value(read_json(&root.join("whole-settings.json"))).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        assert!(
            adam_runtime::runtime_session::get_active_runtime_session()
                .compiled_artifacts()
                .is_none(),
            "every child begins with no old closures/bundle installed"
        );
        adam_session::workflow_callback_url::install_deployment_origin("http://127.0.0.1:3763");
        let phase: Phase = Arc::new(Mutex::new(
            if matches!(child_phase, "whole-produce" | "whole-warm") {
                "produce".into()
            } else {
                "resume".into()
            },
        ));
        let log: Log = Arc::new(Mutex::new(Vec::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        whole_bundle::install_model(settings.scenario, phase.clone(), log.clone(), calls.clone());
        whole_bundle::install_bundle(
            settings.scenario,
            phase.clone(),
            &settings.endpoint,
            log.clone(),
        )
        .await;
        assert!(
            log.lock().unwrap().is_empty(),
            "bundle resolution alone must not run resources"
        );
        let fixture = Fixture::open(&root.join("session.sqlite")).await;
        let before = if matches!(child_phase, "whole-produce" | "whole-warm") {
            let result = produce(&fixture, &settings, &log, &calls).await;
            write_json(&root.join("whole-produce.json"), &result);
            result
        } else {
            read_json(&root.join("whole-produce.json"))
        };
        let session = before["sessionId"].as_str().unwrap();
        if child_phase == "whole-produce" {
            fixture.close().await;
            return;
        }
        if child_phase != "whole-warm" {
            let expected = if child_phase == "whole-stale" {
                read_json(&root.join("whole-authorize.json"))
            } else if child_phase == "whole-callback" {
                read_json(&root.join("whole-stale.json"))
            } else {
                before.clone()
            };
            assert_eq!(
                json!(fixture.events(session).await),
                expected["events"],
                "SQLite history survives actual process exit"
            );
        }
        *phase.lock().unwrap() = "resume".into();
        let prior_models = calls.load(Ordering::SeqCst);
        if matches!(child_phase, "whole-stale" | "whole-callback") {
            let waiting = read_json(&root.join("whole-authorize.json"));
            fixture
                .send_payload(
                    session,
                    callback(
                        &waiting["state"]["pendingAuthorization"]["challenges"][0],
                        child_phase == "whole-stale",
                    ),
                )
                .await;
        } else if matches!(settings.scenario, Scenario::RequestOnlyMissing) {
            // No response policy delegates approval: use the original verified requester.
            fixture.send_as(session, "alice", response(&before)).await;
        } else {
            fixture.send_payload(session, response(&before)).await;
        }
        let mut result = report(&fixture, session, child_phase, &log, &calls).await;
        result["modelDelta"] = json!(calls.load(Ordering::SeqCst) - prior_models);
        let output_phase = if child_phase == "whole-warm" {
            "whole-resume"
        } else {
            child_phase
        };
        write_json(&root.join(format!("{output_phase}.json")), &result);
        fixture.close().await;
    });
}
