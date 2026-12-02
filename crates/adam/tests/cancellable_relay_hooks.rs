//! Compiled authored hooks through native SessionRuntime, workflow Engine and file-backed SQLite.
//! One installation owns the complete matrix; the only provider and remote peer are local fixtures.
#![allow(clippy::disallowed_methods)]

#[path = "cancellable_relay_hooks/authored.rs"]
mod authored;
#[path = "cancellable_relay_hooks/journeys.rs"]
mod journeys;
#[path = "cancellable_relay_hooks/peer.rs"]
mod peer;
#[path = "cancellable_relay_hooks/runtime.rs"]
mod runtime;

use futures::FutureExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

static INSTALLATION_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[path = "cancellable_relay_hooks/proxy_answer_identity.rs"]
mod proxy_answer_identity;

type Log = Arc<Mutex<Vec<Value>>>;

struct Observations {
    cancel_answers: Mutex<BTreeSet<String>>,
    cancel_reports: Mutex<BTreeSet<String>>,
    hooks: Log,
    models: Log,
    resumed: AtomicUsize,
    report_final: AtomicUsize,
    old_effects: AtomicUsize,
    report_release: tokio::sync::Semaphore,
    report_finish: tokio::sync::Semaphore,
    background_release: tokio::sync::Semaphore,
    background_finish: tokio::sync::Semaphore,
}

impl Default for Observations {
    fn default() -> Self {
        Self {
            cancel_answers: Mutex::default(),
            cancel_reports: Mutex::default(),
            hooks: Arc::default(),
            models: Arc::default(),
            resumed: AtomicUsize::new(0),
            report_final: AtomicUsize::new(0),
            old_effects: AtomicUsize::new(0),
            report_release: tokio::sync::Semaphore::new(0),
            report_finish: tokio::sync::Semaphore::new(0),
            background_release: tokio::sync::Semaphore::new(0),
            background_finish: tokio::sync::Semaphore::new(0),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authored_cancellation_precedes_native_answer_transport_and_waiting_report_result() {
    let _installation = INSTALLATION_LOCK.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let sqlite = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("session.sqlite"))
            .await
            .unwrap(),
    );
    let observed = Arc::new(Observations::default());
    let peer = peer::Peer::start().await;
    let app = authored::app(&peer.origin, observed.clone()).with_store({
        let sqlite = sqlite.clone();
        move |_| sqlite
    });
    let owner = runtime::Owner::start(app).await;
    let fixture = runtime::Fixture::new(&owner);
    let outcome = std::panic::AssertUnwindSafe(async {
        fresh::fresh_conversation_controls(&fixture, &observed).await;
        fresh::provided_questions(&fixture, &observed).await;
        journeys::direct_and_local(&fixture, &observed).await;
        journeys::remote(&fixture, &peer, &observed).await;
        journeys::reports(&fixture, &observed).await;
    })
    .catch_unwind()
    .await;
    if outcome.is_err() {
        let runs = fixture
            .engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap()
            .data;
        for run in runs {
            let steps = fixture
                .engine
                .store()
                .list_steps(&run.run_id)
                .await
                .unwrap();
            eprintln!(
                "PRE_CLOSE_RUN {}",
                json!({"id":run.run_id,"workflow":run.workflow_name,"status":format!("{:?}",run.status),
                "steps":steps.iter().map(|s|json!({"name":s.step_name,"status":format!("{:?}",s.status),"attempt":s.attempt,
                    "outputKind":s.output.as_ref().and_then(|o|o.get("ok")).and_then(|o|o.get("kind"))})).collect::<Vec<_>>() })
            );
        }
        eprintln!("PRE_CLOSE_HOOKS {}", json!(observed.hooks.lock().unwrap_or_else(|error|error.into_inner()).iter().map(|h|json!({
            "session":h["session"],"turn":h["turn"],"subscriber":h["subscriber"],"accepted":h["accepted"],
            "type":h["event"]["type"],"eventTurn":h["event"]["data"]["turnId"],"deliveryIds":h["event"]["meta"]["deliveryIds"]
        })).collect::<Vec<_>>()));
        eprintln!("PRE_CLOSE_MODELS {}", json!(observed.models.lock().unwrap_or_else(|error|error.into_inner()).iter().map(|model|json!({"session":model["session"],"turn":model["turn"],"lastLabel":model["last"],"resultIdentities":model["results"].as_array().map(|results|results.iter().map(|result|json!({"id":result["id"],"name":result["name"],"isError":result["isError"]})).collect::<Vec<_>>())})).collect::<Vec<_>>()));
        eprintln!(
            "PRE_CLOSE_COUNTERS {}",
            json!({"resumed":observed.resumed.load(Ordering::SeqCst),"reportFinal":observed.report_final.load(Ordering::SeqCst),"modelCalls":observed.models.lock().unwrap_or_else(|error|error.into_inner()).len()})
        );
    }
    drop(fixture);
    owner.shutdown().await;
    sqlite.pool().close().await;
    if let Err(error) = outcome {
        let retained = directory.keep();
        eprintln!("QUIESCENT_FAILED_SQLITE {}", retained.display());
        std::panic::resume_unwind(error);
    }
}

mod fresh {
    use super::*;
    use journeys::{cancelled, kind, later_input, request_id, send, settled_producer};
    use runtime::assert_subscribers;
    pub(super) async fn wait_boundary(fixture: &runtime::Fixture, parent: &str, after: usize) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if fixture
                    .events(parent)
                    .await
                    .iter()
                    .skip(after)
                    .any(|event| {
                        matches!(
                            event["type"].as_str(),
                            Some("session.waiting" | "session.completed")
                        )
                    })
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual native turn boundary");
    }
    fn resolutions(events: &[Value], request: &str, outcome: &str) -> usize {
        kind(events, "input.resolved")
            .iter()
            .flat_map(|event| event["data"]["resolutions"].as_array().unwrap().iter())
            .filter(|resolution| {
                resolution["requestId"] == request && resolution["outcome"] == outcome
            })
            .count()
    }
    fn model_calls(observed: &Observations, parent: &str) -> usize {
        observed
            .models
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["session"] == parent)
            .count()
    }
    fn assert_same_turn(events: &[Value], turn: &str) {
        assert_eq!(kind(events, "turn.started").len(), 1);
        assert!(
            kind(events, "turn.completed")
                .iter()
                .all(|event| event["data"]["turnId"] == turn)
        );
    }

    pub(super) async fn fresh_conversation_controls(
        fixture: &runtime::Fixture,
        observed: &Observations,
    ) {
        for typed in [false, true] {
            let parent = fixture
                .create_in_mode(
                    if typed {
                        "open-direct-typed-control"
                    } else {
                        "open-direct-plain-control"
                    },
                    adam_protocol::RunMode::Conversation,
                )
                .await;
            let requested = fixture.wait_event(&parent, "input.requested", 0).await;
            let request = request_id(&requested);
            fixture.assert_held_question(&parent, &request).await;
            let turn = fixture
                .assert_fresh_question(&parent, std::slice::from_ref(&request))
                .await;
            assert_eq!(requested["data"]["turnId"], turn);
            let before = fixture.events(&parent).await.len();
            let effects = observed.resumed.load(Ordering::SeqCst);
            assert_eq!(model_calls(observed, &parent), 1);
            if typed {
                // Structured-only input has no actual user message. Even an armed
                // message hook must not invent one or cancel this answer.
                observed
                    .cancel_answers
                    .lock()
                    .unwrap()
                    .insert(parent.clone());
            }
            send(fixture, &parent, if typed {
            json!({"deliveryId":"fresh-typed-control","inputResponses":[{"requestId":request,"optionId":"yes"}]})
        } else { json!({"deliveryId":"fresh-plain-control","message":"Yes"}) }).await;
            settled_producer(fixture, &parent, "question").await;
            fixture.wait_event(&parent, "turn.completed", before).await;
            wait_boundary(fixture, &parent, before).await;
            let events = fixture.events(&parent).await;
            assert_same_turn(&events, &turn);
            assert_eq!(kind(&events, "turn.completed").len(), 1);
            // Proxied ctx.ask success retires its exact route and settles its original call.
            // Answered InputResolved is the provided ask_question producer's separate contract.
            let original_call = requested["data"]["requests"][0]["action"]["callId"]
                .as_str()
                .unwrap();
            let results: Vec<adam_protocol::ActionResultData> = kind(&events, "action.result")
                .iter()
                .map(|event| serde_json::from_value(event["data"].clone()).unwrap())
                .filter(|data: &adam_protocol::ActionResultData| {
                    data.result.call_id() == original_call
                })
                .collect();
            let [result] = results.as_slice() else {
                panic!("exact original question call settles once")
            };
            assert_eq!(result.status, adam_protocol::ActionResultStatus::Completed);
            assert!(result.error.is_none());
            let steps = fixture.engine.store().list_steps(&parent).await.unwrap();
            let routed = steps
                .iter()
                .rev()
                .find(|step| {
                    step.step_name == "routeProxiedDeliver"
                        && step.status == adam_workflow::StepStatus::Completed
                })
                .unwrap();
            let routed: adam_session::child_session_runtime::RoutedDelivery =
                serde_json::from_value(routed.output.as_ref().unwrap()["ok"].clone()).unwrap();
            let retired = adam_session::durable_session_store::read_durable_session(
                routed
                    .transition()
                    .session_state
                    .as_ref()
                    .expect("exact retired question transition"),
            )
            .unwrap();
            assert!(
                !adam_harness::proxy_input_requests::get_proxy_input_requests(
                    retired.state.as_ref()
                )
                .contains_key(&request)
            );
            assert!(
                observed
                    .models
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|model| model["session"] == parent)
                    .flat_map(|model| model["results"].as_array().unwrap())
                    .any(|raw| raw["id"] == original_call
                        && raw["output"] == *result.result.output())
            );
            assert_eq!(observed.resumed.load(Ordering::SeqCst), effects + 1);
            assert_eq!(
                model_calls(observed, &parent),
                2,
                "one real follow-up provider call"
            );
            assert!(kind(&events, "turn.cancelled").is_empty());
            if typed {
                assert!(kind(&events[before..], "message.received").is_empty());
                assert!(observed.cancel_answers.lock().unwrap().remove(&parent));
                assert!(
                    !observed
                        .hooks
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|hook| { hook["session"] == parent && hook["accepted"] == true })
                );
            } else {
                assert_eq!(
                    kind(&events[before..], "message.received").len(),
                    1,
                    "actual answer publication is not duplicated by a later preamble"
                );
            }
            eprintln!("CASE_COMPLETED fresh Conversation ctx.ask typed={typed} same-T0 once");
        }
    }

    pub(super) async fn provided_questions(fixture: &runtime::Fixture, observed: &Observations) {
        for (label, typed, cancel) in [
            ("plain-cancel", false, true),
            ("plain-control", false, false),
            ("typed-control", true, false),
        ] {
            let parent = fixture
                .create_in_mode(
                    &format!("open-provided-{label}"),
                    adam_protocol::RunMode::Conversation,
                )
                .await;
            let requested = fixture.wait_event(&parent, "input.requested", 0).await;
            let request = request_id(&requested);
            assert_eq!(
                requested["data"]["requests"][0]["action"]["toolName"],
                "ask_question"
            );
            let turn = fixture
                .assert_fresh_question(&parent, std::slice::from_ref(&request))
                .await;
            let before = fixture.events(&parent).await.len();
            if cancel {
                observed
                    .cancel_answers
                    .lock()
                    .unwrap()
                    .insert(parent.clone());
            }
            send(fixture,&parent,if typed {
            json!({"deliveryId":format!("provided-{label}"),"inputResponses":[{"requestId":request,"optionId":"yes"}]})
        } else {json!({"deliveryId":format!("provided-{label}"),"message":"Yes"})}).await;
            let events = if cancel {
                cancelled(fixture, &parent, before).await
            } else {
                fixture.wait_event(&parent, "turn.completed", before).await;
                wait_boundary(fixture, &parent, before).await;
                fixture.events(&parent).await
            };
            assert_same_turn(&events, &turn);
            if cancel {
                assert_eq!(
                    model_calls(observed, &parent),
                    1,
                    "hook abort precedes actual builtin resolver/provider"
                );
                assert_eq!(resolutions(&events, &request, "answered"), 0);
                assert_eq!(resolutions(&events, &request, "ignored"), 1);
                assert_subscribers(observed, &parent, "message.received");
                later_input(fixture, &parent, observed).await;
            } else {
                assert_eq!(model_calls(observed, &parent), 2);
                assert_eq!(resolutions(&events, &request, "answered"), 1);
                assert!(kind(&events, "turn.cancelled").is_empty());
                if !typed {
                    assert_eq!(kind(&events[before..], "message.received").len(), 1);
                    let received = events[before..]
                        .iter()
                        .position(|event| event["type"] == "message.received")
                        .unwrap();
                    let resolved = events[before..]
                        .iter()
                        .position(|event| event["type"] == "input.resolved")
                        .unwrap();
                    assert!(
                        received < resolved,
                        "real MessageReceived precedes native answered resolution"
                    );
                }
            }
            eprintln!("CASE_COMPLETED provided ask_question {label}");
        }
        partial_provided_question(fixture, observed).await;
        old_standing_approval(fixture, observed).await;
    }

    async fn partial_provided_question(fixture: &runtime::Fixture, observed: &Observations) {
        let parent = fixture
            .create_in_mode("open-partial-cancel", adam_protocol::RunMode::Conversation)
            .await;
        let requested = fixture.wait_event(&parent, "input.requested", 0).await;
        let requests: Vec<String> = requested["data"]["requests"]
            .as_array()
            .unwrap()
            .iter()
            .map(|request| request["requestId"].as_str().unwrap().into())
            .collect();
        assert_eq!(requests.len(), 2);
        let turn = fixture.assert_fresh_question(&parent, &requests).await;
        let first = fixture.events(&parent).await.len();
        send(
            fixture,
            &parent,
            json!({"deliveryId":"partial-first-text","message":"Yes"}),
        )
        .await;
        // The actual partial answer must commit a new held step, not merely wait for a poll.
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let steps = fixture.engine.store().list_steps(&parent).await.unwrap();
                if steps
                    .iter()
                    .filter(|step| {
                        step.step_name == "turnStep"
                            && step.status == adam_workflow::StepStatus::Completed
                    })
                    .count()
                    >= 2
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual partial builtin answer checkpoint");
        assert_eq!(
            fixture.assert_fresh_question(&parent, &requests).await,
            turn
        );
        assert_eq!(
            model_calls(observed, &parent),
            1,
            "partial answer retains paid provider work"
        );
        let before = fixture.events(&parent).await.len();
        observed
            .cancel_answers
            .lock()
            .unwrap()
            .insert(parent.clone());
        send(
            fixture,
            &parent,
            json!({"deliveryId":"partial-last-answer","message":"Yes"}),
        )
        .await;
        let events = cancelled(fixture, &parent, before).await;
        assert_same_turn(&events, &turn);
        assert_eq!(model_calls(observed, &parent), 1);
        assert_eq!(resolutions(&events[first..], &requests[1], "answered"), 0);
        for request in &requests {
            assert_eq!(
                resolutions(&events[before..], request, "ignored"),
                1,
                "waiting prepared sibling stays in this question cancellation scope"
            );
            assert_eq!(resolutions(&events[before..], request, "answered"), 0);
        }
        assert!(
            observed
                .models
                .lock()
                .unwrap()
                .iter()
                .filter(|model| model["session"] == parent)
                .all(|model| model["results"].as_array().unwrap().is_empty())
        );
        assert_subscribers(observed, &parent, "message.received");
        later_input(fixture, &parent, observed).await;
        eprintln!("CASE_COMPLETED partial builtin sibling remains scoped through cancellation");
    }

    async fn old_standing_approval(fixture: &runtime::Fixture, observed: &Observations) {
        let parent = fixture
            .create_in_mode("open-old-approval", adam_protocol::RunMode::Conversation)
            .await;
        let old = fixture.wait_event(&parent, "input.requested", 0).await;
        // An approval wait stays inside its owning turn: T0 neither completes nor waits.
        let held = fixture.events(&parent).await;
        assert!(kind(&held, "turn.completed").is_empty());
        assert!(kind(&held, "session.waiting").is_empty());
        let before = held.len();
        send(fixture, &parent, json!({"message":"FRESH-WHILE-APPROVAL"})).await;
        let requested = fixture.wait_event(&parent, "input.requested", before).await;
        let request = request_id(&requested);
        let turn = fixture
            .assert_fresh_question(&parent, std::slice::from_ref(&request))
            .await;
        // The owner's fresh message steers the held turn instead of opening another one.
        assert_eq!(turn, old["data"]["turnId"]);
        // Native defaults withdraw the held T0 approval when the owner steers T0.
        // Configured standing-approval Join semantics are covered by the owning Harness control.
        let before_answer = fixture.events(&parent).await;
        assert_eq!(resolutions(&before_answer, &request_id(&old), "ignored"), 1);
        assert_eq!(
            resolutions(&before_answer, &request_id(&old), "answered"),
            0
        );
        assert!(kind(&before_answer, "approval.settled").is_empty());
        let models = model_calls(observed, &parent);
        let boundary = before_answer.len();
        assert_eq!(observed.old_effects.load(Ordering::SeqCst), 0);
        send(
            fixture,
            &parent,
            json!({"inputResponses":[{"requestId":request,"optionId":"yes"}]}),
        )
        .await;
        fixture
            .wait_event(&parent, "turn.completed", boundary)
            .await;
        wait_boundary(fixture, &parent, boundary).await;
        assert_eq!(model_calls(observed, &parent), models + 1);
        let events = fixture.events(&parent).await;
        assert!(
            kind(&events[boundary..], "turn.completed")
                .iter()
                .all(|event| event["data"]["turnId"] == turn),
            "the genuine answer completes this same steered turn"
        );
        assert_eq!(resolutions(&events, &request, "answered"), 1);
        assert!(kind(&events, "turn.cancelled").is_empty());
        eprintln!(
            "CASE_COMPLETED withdrawn old approval does not revive; steered fresh Question answers once"
        );
    }
}

/// Exact-select this case in a separate native test process. The native owner supplies a
/// read-only authentic old database plus its independently proved original child/module map.
/// No snapshot or transcript is checked in, and the original artifact is never opened writable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires authentic c57 retained history and independently proved original child mapping"]
async fn authentic_legacy_ended_child_adopts_completed_history_without_new_question_hold() {
    use adam_workflow::WorldStore;
    use sha2::{Digest, Sha256};
    let arguments: Vec<_> = std::env::args().collect();
    assert!(arguments.iter().any(|arg|arg=="--exact") && arguments.iter().any(|arg|
        arg=="authentic_legacy_ended_child_adopts_completed_history_without_new_question_hold"),
        "select this ignored case exactly in its own native test process");
    let original = std::path::PathBuf::from(
        std::env::var_os("ADAM_LEGACY_QUESTION_SQLITE")
            .expect("native owner supplies authentic old SQLite path"),
    );
    let expected = std::env::var("ADAM_LEGACY_QUESTION_SHA256")
        .expect("native owner supplies pinned preserved SQLite digest");
    assert_eq!(
        expected,
        "763420b0fd14026c23aa1893f8509e262febdebcf1c9c639173ca3390c6547ac"
    );
    let mapping: Value = serde_json::from_str(
        &std::env::var("ADAM_LEGACY_QUESTION_MAPPING")
            .expect("NOTEXECUTED: proven original child/source/module mapping is required"),
    )
    .unwrap();
    assert_eq!(
        mapping["sourceHead"],
        "c57b4bbb9d1d819f217e4929b0a710e61247537d"
    );
    assert_eq!(
        mapping["sourceMetadataSha256"],
        "91b257d14d4d62283b295961163d0149fd47b8d149c18b2c4a7baa95f1a6d81b"
    );
    let bytes = std::fs::read(&original).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&bytes)), expected);
    let directory = tempfile::tempdir().unwrap();
    let copy = directory.path().join("legacy-copy.sqlite");
    std::fs::write(&copy, &bytes).unwrap();
    let sqlite = Arc::new(adam_workflow::SqliteStore::open(&copy).await.unwrap());
    let observed = Arc::new(Observations::default());
    let app = authored::app("http://unused-legacy-peer.invalid", observed.clone()).with_store({
        let sqlite = sqlite.clone();
        move |_| sqlite
    });
    let artifacts = authored::compile(&app);
    let node_id = mapping["nodeId"]
        .as_str()
        .expect("explicit original child node id");
    let node = artifacts
        .manifest
        .subagents
        .iter()
        .find(|node| node.node_id == node_id)
        .unwrap();
    assert_eq!(node.node_id, "subagents/local");
    assert_eq!(node.name, "local");
    let modules =
        adam_compiler::module_map::create_compiled_module_map_artifact(&artifacts.manifest)
            .unwrap();
    assert!(
        modules.nodes.contains_key(node_id),
        "the actual current validated module map owns this exact node"
    );
    let source = include_str!("cancellable_relay_hooks/authored.rs");
    let body = &source[source.find("fn question(").unwrap()..source.find("fn report(").unwrap()];
    assert_eq!(
        hex::encode(Sha256::digest(body.as_bytes())),
        mapping["questionBodySha256"].as_str().unwrap(),
        "NOTEXECUTED: the original workflow closure must match; do not map changed bodies onto old runs"
    );
    let registration = &source[source.find("    let mut child =").unwrap()
        ..source
            .find("    for name in [\"remote2\", \"remote3\"]")
            .unwrap()];
    assert_eq!(
        hex::encode(Sha256::digest(registration.as_bytes())),
        "010fd1cd3c15aa5eef1a813f8fee258c38c0c9b8b53fdeff17c32d70da196910"
    );
    let child = mapping["childRunId"].as_str().unwrap();
    let old = sqlite.get_run(child).await.unwrap();
    assert_eq!(
        old.input["serializedContext"]["eve.bundle"],
        mapping["bundle"]
    );
    assert_eq!(
        old.input["serializedContext"]["eve.bundle"]["nodeId"],
        node_id
    );
    assert_eq!(child, "wrun_01M7WCTW78E7TVYBX3SSE2Y0DZ");
    assert_eq!(old.status, adam_workflow::RunStatus::Running);
    assert_eq!(old.input["serializedContext"]["eve.mode"], "conversation");
    assert_eq!(
        old.input["serializedContext"]["eve.parentSession"],
        mapping["parentSession"]
    );
    for identity in mapping["toolRuns"].as_array().unwrap() {
        let tool = sqlite
            .get_run(identity["runId"].as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(tool.input["session"]["id"], child);
        assert_eq!(tool.input["session"]["parent"], mapping["parentSession"]);
        for field in ["toolName", "callId", "owner", "hookToken"] {
            assert_eq!(tool.input[field], identity[field]);
        }
        assert_eq!(tool.input["toolName"], "worker");
        assert_eq!(tool.input["callId"], "worker-call");
    }
    let owner = runtime::Owner::open_legacy(app, artifacts).await;
    let current = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::bundled(),
        Some(node_id),
    )
    .await
    .unwrap();
    let worker = current
        .node
        .tool_registry
        .tools_by_name
        .get("worker")
        .unwrap();
    assert_eq!(worker.definition.source.logical_path, "tools/worker.rs");
    assert_eq!(
        worker
            .definition
            .source
            .export_name
            .as_deref()
            .unwrap_or("default"),
        "default"
    );
    assert!(worker.definition.definition.is_some());
    assert!(matches!(
        adam_runtime::resolve_helpers::load_resolved_module_export(
            &current.module_map,
            Some(node_id),
            &worker.definition.source,
            "legacy exact worker"
        )
        .unwrap(),
        adam_definitions::Export::Tool(_)
    ));
    let fixture = runtime::Fixture::new(&owner);
    let before = fixture.events(child).await;
    let question = before
        .iter()
        .find(|event| event["type"] == "input.requested")
        .unwrap();
    let turn = &question["data"]["turnId"];
    assert!(
        before
            .iter()
            .any(|event| event["type"] == "turn.completed" && event["data"]["turnId"] == *turn)
    );
    let steps = fixture.engine.store().list_steps(child).await.unwrap();
    let completed: Vec<_> = steps
        .iter()
        .filter(|step| {
            step.step_name == "turnStep" && step.status == adam_workflow::StepStatus::Completed
        })
        .map(|step| (step.step_id.clone(), step.output.clone()))
        .collect();
    assert!(
        !completed.is_empty(),
        "authentic completed native turn history is required"
    );
    let runs = fixture
        .engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 1000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!runs.has_more);
    let unrelated: BTreeMap<_, _> = runs
        .data
        .iter()
        .filter(|run| run.run_id != child)
        .map(|run| (run.run_id.clone(), run.event_count))
        .collect();
    let private_names = sqlite
        .list_streams(child)
        .await
        .unwrap()
        .into_iter()
        .filter(|name| name != "default")
        .collect::<Vec<_>>();
    let mut private_before = BTreeMap::new();
    for name in &private_names {
        let tail = sqlite.stream_info(child, name).await.unwrap().tail_index;
        let count = usize::try_from(tail + 1).unwrap();
        assert!(count < 10000);
        private_before.insert(
            name.clone(),
            sqlite
                .stream_chunks(child, name, 0, count)
                .await
                .unwrap()
                .chunks,
        );
    }
    // No worker was started. Execute only this actual old child; root/driver closures remain untouched.
    let result = tokio::time::timeout(Duration::from_secs(15), fixture.engine.execute_once(child))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, adam_workflow::ExecutionOutcome::Parked { .. }),
        "{result:?}"
    );
    assert_eq!(
        fixture.events(child).await,
        before,
        "completed history causes no hook backfill or new public hold"
    );
    assert!(observed.hooks.lock().unwrap().is_empty());
    assert!(observed.models.lock().unwrap().is_empty());
    let after = fixture.engine.store().list_steps(child).await.unwrap();
    for (id, output) in completed {
        assert_eq!(
            after.iter().find(|step| step.step_id == id).unwrap().output,
            output,
            "actual old completed step output is adopted unchanged"
        );
    }
    for step in after.iter().filter(|step| step.step_name == "turnStep") {
        if let Some(output) = &step.output {
            let result: adam_session::session::turn_step_types::DurableStepResult =
                serde_json::from_value(output.clone()).unwrap();
            assert!(!matches!(
                result.action,
                adam_session::session::turn_step_types::DurableStepAction::HeldQuestion { .. }
            ));
        }
    }
    assert_eq!(
        sqlite
            .list_streams(child)
            .await
            .unwrap()
            .into_iter()
            .filter(|name| name != "default")
            .collect::<Vec<_>>(),
        private_names
    );
    for (name, original) in private_before {
        let current = sqlite
            .stream_chunks(child, &name, 0, original.len() + 1)
            .await
            .unwrap()
            .chunks;
        assert_eq!(
            current, original,
            "private request/admission state cannot backfill or change"
        );
    }
    for (run, count) in unrelated {
        assert_eq!(
            fixture
                .engine
                .store()
                .get_run(&run)
                .await
                .unwrap()
                .event_count,
            count
        );
    }
    drop(fixture);
    owner.shutdown().await;
    sqlite.pool().close().await;
    assert_eq!(
        hex::encode(Sha256::digest(std::fs::read(&original).unwrap())),
        expected
    );
}
