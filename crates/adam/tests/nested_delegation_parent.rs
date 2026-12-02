//! Native parent consumption of child replies withheld by real nested background workflows.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_definitions::agent::ModelInstance;
use adam_definitions::tool::{
    AgentInput, ToolDefinition, ToolError, ToolExecution, ToolOutcome, WebhookOptions,
};
use adam_model::mock::{
    MockModel, MockModelRequest, MockModelResponse, MockModelToolCall, MockModelUsage,
};
use adam_model::resolve::ModelResolver;
use adam_protocol::{JsonObject, RunMode, SessionCommand, UserContent};
use adam_runtime::RuntimeCompiledArtifactsSource;
use adam_session::session::entry_input::WorkflowEntryResult;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_workflow::{Clock, Engine, EngineConfig, SqliteStore, WorkflowRegistry};
use futures::StreamExt;
use serde_json::{Value, json};

#[path = "nested_delegation_parent/authored.rs"]
mod authored;
#[path = "nested_delegation_parent/fixture.rs"]
mod fixture;
#[path = "nested_delegation_parent/http_host.rs"]
mod http_host;
#[path = "nested_delegation_parent/reports.rs"]
mod reports;
use fixture::Fixture;
use reports::report_tool;

static GLOBALS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const DELEGATE: &str = "workflow//nested-parent//delegate";
const WORKER: &str = "workflow//nested-parent//worker";

fn report_fixture_directory() -> tempfile::TempDir {
    let diagnostics = std::env::var_os("ADAM_OWNED_REPORT_DIAGNOSTIC_OUTPUT");
    let mut builder = tempfile::Builder::new();
    builder.prefix("native-owned-report-");
    let mut directory = match &diagnostics {
        Some(root) => builder.tempdir_in(root),
        None => builder.tempdir(),
    }
    .unwrap();
    if diagnostics.is_some() {
        directory.disable_cleanup(true);
    }
    directory
}

fn retain_peer_diagnostic_markers(output: &std::process::Output) {
    if std::env::var_os("ADAM_OWNED_REPORT_DIAGNOSTIC_OUTPUT").is_some() {
        for line in String::from_utf8_lossy(&output.stderr).lines() {
            if line.starts_with("native_owned_report_SQLite_diagnostics=") {
                eprintln!("{line}");
            }
        }
    }
}

fn eve_channel() -> adam_channel::compiled_channel::Channel {
    let auth = adam_channel_auth::AuthFn::new(|request| async move {
        Ok((request.header("authorization")==Some("Bearer nested-native-fixture")).then(||serde_json::from_value(json!({
            "attributes":{},"authenticator":"native-fixture-header","issuer":"fixture","principalId":"nested-native-forwarder","principalType":"runtime"
        })).unwrap()))
    });
    adam_channel_eve::eve_channel(
        adam_channel_eve::EveChannelInput::new(vec![auth]).trusted_forwarders(Arc::new(
            |forwarder, _| {
                let accepted = forwarder.principal_id == "nested-native-forwarder"
                    && forwarder.authenticator == "native-fixture-header";
                Box::pin(async move { Ok(accepted) })
            },
        )),
    )
}

#[derive(Clone, Default)]
struct Observations {
    gates: Arc<Mutex<BTreeMap<String, String>>>,
    received: Arc<Mutex<Vec<Value>>>,
    report_hooks: Arc<Mutex<Vec<Value>>>,
    report_models: Arc<Mutex<Vec<Value>>>,
    report_finished: Arc<Mutex<Vec<String>>>,
    late_hooks: Arc<Mutex<Vec<Arc<adam_definitions::hook::HookContext>>>>,
}

fn schema() -> JsonObject {
    json!({"type":"object","additionalProperties":false,"properties":{
        "target":{"type":"string"},"terminal":{"type":"boolean"},"label":{"type":"string"},"report":{"type":"string"}}})
    .as_object()
    .unwrap()
    .clone()
}

fn workflow_tool(
    id: &str,
    execute: adam_definitions::tool::WorkflowToolExecuteFn,
    background: bool,
) -> ToolDefinition {
    let mut tool = ToolDefinition::new(
        "Native nested delegation proof",
        schema(),
        Arc::new(|_, _| Box::pin(async { unreachable!("workflow body cannot execute inline") })),
    );
    tool.execution = if background {
        ToolExecution::Background {
            workflow_id: id.into(),
            execute,
        }
    } else {
        ToolExecution::Workflow {
            workflow_id: id.into(),
            execute,
        }
    };
    adam_session::register_workflow_tools([&Arc::new(tool.clone())]);
    tool
}

fn delegate_tool(observations: Observations) -> ToolDefinition {
    workflow_tool(
        DELEGATE,
        Arc::new(move |input, ctx| {
            let observations = observations.clone();
            Box::pin(async move {
                let target = input["target"].as_str().expect("target");
                let agent_id = if input["terminal"] == true {
                    let previous = ctx
                        .agent(
                            target,
                            AgentInput {
                                agent_id: None,
                                message: UserContent::text("CHILD PREVIOUS"),
                                output_schema: None,
                            },
                        )
                        .await?;
                    assert_eq!(previous, json!("PREVIOUS_FINAL"));
                    // The first ctx.agent has returned only AFTER the real parent consumer folded
                    // and acknowledged it. The host supplies the agentId observed on its event.
                    let gate = ctx.create_webhook(WebhookOptions::default())?;
                    gate.get_conflict().await?;
                    observations
                        .gates
                        .lock()
                        .unwrap()
                        .insert("CONTINUE".into(), gate.token().into());
                    Some(
                        gate.next().await?.json()?["agentId"]
                            .as_str()
                            .expect("observed agent id")
                            .to_string(),
                    )
                } else {
                    None
                };
                let received = ctx
                    .agent(
                        target,
                        AgentInput {
                            agent_id,
                            message: UserContent::text(
                                input["report"]
                                    .as_str()
                                    .map(|label| format!("CHILD REPORT {label}"))
                                    .unwrap_or_else(|| "CHILD HELD".into()),
                            ),
                            output_schema: None,
                        },
                    )
                    .await;
                let value = match received {
                    Ok(output) => json!({"ok":true,"output":output}),
                    Err(error) => json!({"ok":false,"error":error.to_string()}),
                };
                let recorded = ctx
                    .step(
                        "recordActualParentReply",
                        value,
                        Arc::new(move |value| {
                            let observations = observations.clone();
                            Box::pin(async move {
                                observations.received.lock().unwrap().push(value.clone());
                                Ok(value)
                            })
                        }),
                    )
                    .await?;
                Ok(ToolOutcome::Value(recorded))
            })
        }),
        false,
    )
}

fn worker_tool(observations: Observations) -> ToolDefinition {
    workflow_tool(
        WORKER,
        Arc::new(move |input, ctx| {
            let observations = observations.clone();
            Box::pin(async move {
                let label = input["label"].as_str().expect("label").to_string();
                let gate = ctx.create_webhook(WebhookOptions::default())?;
                gate.get_conflict().await?;
                observations
                    .gates
                    .lock()
                    .unwrap()
                    .insert(label.clone(), gate.token().into());
                tokio::select! {
                    request=gate.next()=>{request?;Ok(ToolOutcome::Value(json!(format!("{label}_DONE"))))},
                    _=ctx.abort().cancelled()=>Err(ToolError::Cancelled),
                }
            })
        }),
        true,
    )
}

const REPORT: &str = "workflow//nested-parent//owned-report";

fn response(text: &str, labels: &[&str], tokens: u64) -> MockModelResponse {
    MockModelResponse {
        text: (!text.is_empty()).then(|| text.into()),
        tool_calls: labels
            .iter()
            .map(|label| MockModelToolCall {
                name: "worker".into(),
                input: Some(json!({"label":label})),
                id: Some(format!("call-{label}")),
            })
            .collect(),
        usage: Some(MockModelUsage {
            input_tokens: Some(tokens),
            output_tokens: Some(0),
        }),
    }
}

fn model() -> MockModel {
    let held_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    MockModel::respond(move |request: MockModelRequest| {
        if request
            .user_messages
            .iter()
            .any(|message| message.contains("CHILD HELD"))
        {
            let n = held_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return match n {
                0 => response("", &["FIRST", "SECOND"], 60),
                1 => response("CHILD_INTERIM", &[], 90),
                2 => response("", &["THIRD"], 0),
                3 => response("RECEIPT_INTERIM", &[], 0),
                4 => response("CHILD_FINAL", &[], 0),
                _ => panic!("unexpected held child model call {n}: {request:?}"),
            };
        }
        if request
            .user_messages
            .iter()
            .any(|message| message.contains("CHILD PREVIOUS"))
        {
            return response("PREVIOUS_FINAL", &[], 100);
        }
        if request
            .tool_results
            .iter()
            .any(|result| result.id == "outer-delegate")
        {
            return response("PARENT_FINAL", &[], 0);
        }
        let command = request
            .last_user_message
            .as_deref()
            .unwrap()
            .strip_prefix("PARENT ")
            .expect("parent command");
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                name: "delegate".into(),
                input: Some(serde_json::from_str(command).unwrap()),
                id: Some("outer-delegate".into()),
            }],
            ..response("", &[], 0)
        }
    })
}

async fn success(target: &str) {
    let directory = report_fixture_directory();
    let observations = Observations::default();
    authored::install(observations.clone(), None).await;
    let model = model();
    let fixture = Fixture::open(&directory.path().join("parent.sqlite"), model.clone(), None).await;
    let parent = fixture.start(target, false).await;
    fixture
        .wait_gates(&observations, &["FIRST", "SECOND"])
        .await;
    fixture.wait_model_calls(&model, 3).await; // Parent dispatch + two child model calls.
    fixture.assert_pending(&parent).await;
    assert!(observations.received.lock().unwrap().is_empty());
    fixture.release(&observations, "FIRST", Value::Null).await;
    fixture.quiet().await;
    fixture.assert_pending(&parent).await;
    assert!(observations.received.lock().unwrap().is_empty());
    fixture.release(&observations, "SECOND", Value::Null).await;
    fixture.wait_gates(&observations, &["THIRD"]).await;
    fixture.wait_model_calls(&model, 5).await;
    fixture.assert_pending(&parent).await;
    assert!(
        observations.received.lock().unwrap().is_empty(),
        "receipt-spawned work still holds actual parent ctx.agent"
    );
    fixture.release(&observations, "THIRD", Value::Null).await;
    let result = fixture.result(&parent).await;
    assert_eq!(
        result.usage.as_ref().unwrap().input_tokens,
        150,
        "parent folds accumulated child usage once"
    );
    assert_eq!(
        *observations.received.lock().unwrap(),
        vec![json!({"ok":true,"output":"CHILD_FINAL"})]
    );
    let called = fixture.called(&parent).await;
    assert_eq!(called.len(), 1);
    let child = called[0]["childSessionId"].as_str().unwrap();
    assert!(
        fixture.engine.store().get_run(child).await.is_ok(),
        "self/local child is an actual workflow in the owning engine"
    );
    let count = model.calls().len();
    fixture.quiet().await;
    assert_eq!(observations.received.lock().unwrap().len(), 1);
    assert_eq!(model.calls().len(), count);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_parent_waits_for_actual_nested_work_and_folds_the_final_child_delta_once() {
    let _globals = GLOBALS.lock().await;
    success("agent").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declared_local_parent_waits_for_actual_nested_work_and_folds_the_final_child_delta_once() {
    let _globals = GLOBALS.lock().await;
    success("local").await;
}

async fn terminal_local(expire: bool) {
    let directory = report_fixture_directory();
    let path = directory.path().join("terminal-parent.sqlite");
    let observations = Observations::default();
    authored::install(observations.clone(), None).await;
    let model = model();
    let fixture =
        Fixture::open_with_timeout(&path, model.clone(), None, expire.then_some(5000)).await;
    let parent = fixture.start("local", true).await;
    fixture.wait_gates(&observations, &["CONTINUE"]).await;
    let first = fixture.called(&parent).await;
    assert_eq!(first.len(), 1);
    let agent = first[0]["agentId"]
        .as_str()
        .expect("native observed agentId");
    let child = first[0]["childSessionId"].as_str().unwrap().to_string();
    fixture
        .release(&observations, "CONTINUE", json!({"agentId":agent}))
        .await;
    fixture
        .wait_gates(&observations, &["FIRST", "SECOND"])
        .await;
    fixture.wait_model_calls(&model, 4).await;
    let continued = fixture.called(&parent).await;
    assert_eq!(continued.len(), 2);
    assert_eq!(continued[1]["agentId"], first[0]["agentId"]);
    assert_eq!(
        continued[1]["childSessionId"],
        json!(child),
        "continuation must use the actual first child"
    );
    fixture.assert_pending(&parent).await;
    assert!(observations.received.lock().unwrap().is_empty());
    if expire {
        fixture.expire_at_recorded_deadline(&child).await;
    } else {
        fixture
            .runtime
            .dispatch_session(
                &child,
                SessionCommand::Reset(adam_protocol::ResetCommand { reason: None }),
            )
            .await
            .unwrap();
    }
    let result = fixture.result(&parent).await;
    assert_eq!(
        result.usage.as_ref().unwrap().input_tokens,
        250,
        "actual parent folds first100 + only unreported150 on terminal reply"
    );
    let child_result = fixture.result(&child).await;
    assert_eq!(child_result.usage.as_ref().unwrap().input_tokens, 250);
    assert_eq!(child_result.usage_delta.as_ref().unwrap().input_tokens, 150);
    assert_eq!(child_result.is_error, Some(true));
    let received = observations.received.lock().unwrap().clone();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0]["ok"], false);
    assert!(
        received[0]["error"]
            .as_str()
            .unwrap()
            .contains("The session ended before the delegated task completed.")
    );
    let calls = model.calls().len();
    fixture.close().await;
    let reopened = Fixture::open(&path, model.clone(), None).await;
    let replay = reopened.result(&parent).await;
    assert_eq!(replay.usage.as_ref().unwrap().input_tokens, 250);
    reopened.quiet().await;
    assert_eq!(
        *observations.received.lock().unwrap(),
        received,
        "SQLite reopen cannot deliver or fold the terminal child twice"
    );
    assert_eq!(model.calls().len(), calls);
    reopened.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_of_a_real_yielded_child_reaches_the_parent_with_only_unreported_usage() {
    let _globals = GLOBALS.lock().await;
    terminal_local(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expiry_of_a_real_yielded_child_reaches_the_parent_with_only_unreported_usage() {
    let _globals = GLOBALS.lock().await;
    terminal_local(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native subprocess orchestration outside workflow bodies"
)]
async fn remote_parent_waits_for_a_second_native_runtime_and_deduplicates_its_real_callback() {
    let directory = report_fixture_directory();
    let output = tokio::time::timeout(
        Duration::from_secs(90),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "remote_parent_process",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_clear()
            // The child runs the same unoptimised futures and needs the same thread stack.
            .envs(std::env::var_os("RUST_MIN_STACK").map(|value| ("RUST_MIN_STACK", value)))
            .env("ADAM_NESTED_PARENT_CHILD", "1")
            .env("ADAM_DEV", "1")
            .env("TMPDIR", directory.path())
            .envs(
                std::env::var_os("ADAM_OWNED_REPORT_DIAGNOSTIC_OUTPUT")
                    .map(|value| ("ADAM_OWNED_REPORT_DIAGNOSTIC_OUTPUT", value)),
            )
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    retain_peer_diagnostic_markers(&output);
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated development-loopback subprocess; invoked by remote parent proof"]
#[expect(
    clippy::disallowed_methods,
    reason = "test-process isolation sentinel outside workflow bodies"
)]
async fn remote_parent_process() {
    assert_eq!(std::env::var("ADAM_NESTED_PARENT_CHILD").unwrap(), "1");
    let _globals = GLOBALS.lock().await;
    remote_journey(false).await;
    remote_journey(true).await;
}

async fn remote_journey(terminal: bool) {
    let directory = report_fixture_directory();
    let parent_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let parent_origin = format!("http://{}", parent_listener.local_addr().unwrap());
    let peer_origin = format!("http://{}", peer_listener.local_addr().unwrap());
    let observations = Observations::default();
    authored::install(observations.clone(), Some(&peer_origin)).await;
    let model = model();
    let parent_fixture = Fixture::open(
        &directory.path().join("parent.sqlite"),
        model.clone(),
        Some(&parent_origin),
    )
    .await;
    // Do not replace the installed parent tier with the peer engine. The remote child's
    // callback uses the real HTTP client and its own session/task engine owns its work.
    let peer = Fixture::open_peer(&directory.path().join("peer.sqlite"), model.clone()).await;
    let traffic = http_host::Traffic::default();
    let parent_host =
        http_host::HttpHost::start(parent_listener, &parent_fixture, traffic.clone()).await;
    let peer_host =
        http_host::HttpHost::start(peer_listener, &peer, http_host::Traffic::default()).await;
    if terminal {
        let parent = parent_fixture.start("remote", true).await;
        parent_fixture
            .wait_gates(&observations, &["CONTINUE"])
            .await;
        let first = parent_fixture.called(&parent).await;
        assert_eq!(first.len(), 1);
        let agent = first[0]["agentId"]
            .as_str()
            .expect("actual observed remote agentId");
        let child = first[0]["childSessionId"].as_str().unwrap().to_string();
        parent_fixture
            .release(&observations, "CONTINUE", json!({"agentId":agent}))
            .await;
        peer.wait_gates(&observations, &["FIRST", "SECOND"]).await;
        peer.wait_model_calls(&model, 4).await;
        let continued = parent_fixture.called(&parent).await;
        assert_eq!(continued.len(), 2);
        assert_eq!(continued[1]["agentId"], first[0]["agentId"]);
        assert_eq!(continued[1]["childSessionId"], json!(child));
        assert!(parent_fixture.engine.store().get_run(&child).await.is_err());
        assert!(peer.engine.store().get_run(&child).await.is_ok());
        parent_fixture.assert_pending(&parent).await;
        assert_eq!(
            traffic.0.lock().unwrap().len(),
            1,
            "only the already-consumed first100 callback may exist"
        );
        let reset = reqwest::Client::new()
            .post(format!(
                "{peer_origin}{}",
                adam_protocol::routes::create_eve_session_reset_route_path(&child)
            ))
            .bearer_auth("nested-native-fixture")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert!(
            reset.status().is_success(),
            "native peer reset route: {}",
            reset.status()
        );
        let result = parent_fixture.result(&parent).await;
        assert_eq!(result.usage.as_ref().unwrap().input_tokens, 250);
        let child_result: WorkflowEntryResult = serde_json::from_value(
            peer.engine
                .store()
                .get_run(&child)
                .await
                .unwrap()
                .output
                .unwrap(),
        )
        .unwrap();
        assert_eq!(child_result.usage.as_ref().unwrap().input_tokens, 250);
        assert_eq!(child_result.usage_delta.as_ref().unwrap().input_tokens, 150);
        assert_eq!(child_result.is_error, Some(true));
        let received = observations.received.lock().unwrap().clone();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0]["ok"], false);
        assert!(
            received[0]["error"]
                .as_str()
                .unwrap()
                .contains("The session ended before the delegated task completed.")
        );
        assert_eq!(
            traffic.0.lock().unwrap().len(),
            2,
            "one first100 reply and one terminal failure, consumed by actual parent"
        );
        let calls = model.calls().len();
        peer_host.close().await;
        parent_host.close().await;
        peer.close().await;
        parent_fixture.close().await;
        let reopened =
            Fixture::open(&directory.path().join("parent.sqlite"), model.clone(), None).await;
        let reopened_peer =
            Fixture::open_peer(&directory.path().join("peer.sqlite"), model.clone()).await;
        assert_eq!(
            reopened
                .result(&parent)
                .await
                .usage
                .as_ref()
                .unwrap()
                .input_tokens,
            250
        );
        assert_eq!(
            reopened_peer
                .result(&child)
                .await
                .usage_delta
                .as_ref()
                .unwrap()
                .input_tokens,
            150
        );
        reopened.quiet().await;
        assert_eq!(*observations.received.lock().unwrap(), received);
        assert_eq!(model.calls().len(), calls);
        assert_eq!(traffic.0.lock().unwrap().len(), 2);
        reopened_peer.close().await;
        reopened.close().await;
        return;
    }
    let parent = parent_fixture.start("remote", false).await;
    peer.wait_gates(&observations, &["FIRST", "SECOND"]).await;
    peer.wait_model_calls(&model, 3).await;
    parent_fixture.assert_pending(&parent).await;
    assert!(
        traffic.0.lock().unwrap().is_empty(),
        "interim child output cannot become a remote final callback"
    );
    let called = parent_fixture.called(&parent).await;
    assert_eq!(called.len(), 1);
    let child = called[0]["childSessionId"].as_str().unwrap();
    assert!(peer.engine.store().get_run(child).await.is_ok());
    assert!(
        parent_fixture.engine.store().get_run(child).await.is_err(),
        "HTTP must reach a distinct actual native child runtime"
    );
    peer.release(&observations, "FIRST", Value::Null).await;
    peer.quiet().await;
    assert!(observations.received.lock().unwrap().is_empty());
    peer.release(&observations, "SECOND", Value::Null).await;
    peer.wait_gates(&observations, &["THIRD"]).await;
    peer.wait_model_calls(&model, 5).await;
    parent_fixture.assert_pending(&parent).await;
    assert!(traffic.0.lock().unwrap().is_empty());
    peer.release(&observations, "THIRD", Value::Null).await;
    let result = parent_fixture.result(&parent).await;
    assert_eq!(result.usage.as_ref().unwrap().input_tokens, 150);
    assert_eq!(
        *observations.received.lock().unwrap(),
        vec![json!({"ok":true,"output":"CHILD_FINAL"})]
    );
    let callbacks = traffic.0.lock().unwrap().clone();
    assert_eq!(
        callbacks.len(),
        1,
        "actual remote child posts exactly one final callback"
    );
    let calls = model.calls().len();
    let repeated = reqwest::Client::new()
        .post(format!("{parent_origin}{}", callbacks[0].0))
        .json(&callbacks[0].1)
        .send()
        .await
        .unwrap();
    assert!(
        repeated.status().as_u16() == 404,
        "late callback acknowledgement: {}",
        repeated.status()
    );
    parent_fixture.quiet().await;
    assert_eq!(observations.received.lock().unwrap().len(), 1);
    assert_eq!(
        model.calls().len(),
        calls,
        "late real callback cannot wake the model again"
    );
    assert_eq!(
        parent_fixture
            .result(&parent)
            .await
            .usage
            .as_ref()
            .unwrap()
            .input_tokens,
        150
    );
    peer_host.close().await;
    parent_host.close().await;
    peer.close().await;
    parent_fixture.close().await;
}
