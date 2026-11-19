//! Real inbox and SQLite background producers retain one delegated answer across receipt turns.
//! Model responses are deterministic; task dispatch, ready handshakes, body gates, delivery,
//! turn execution, checkpoints, and callback journaling use the native session workflow.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_definitions::agent::ModelInstance;
use adam_definitions::tool::{ToolDefinition, ToolExecution, ToolOutcome, WebhookOptions};
use adam_harness::types::SettledTurn;
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall, MockModelUsage};
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    DeliverPayload, JsonObject, RunMode, SendCommand, SessionAuthContext, SessionCallback,
    SessionCommand, SessionCommandResult, SessionSendCommandResult, TaskDeliveryPolicy, TurnCaller,
    TurnReplyTo, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::child_session_runtime::{
    ChildSessionRuntime, NotifyTurnCallerInput, clear_default_child_session_runtime,
    set_default_child_session_runtime,
};
use adam_session::error::SessionResult;
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, SqliteStore, WorkflowRegistry, WorldStore};
use futures::StreamExt;
use serde_json::{Value, json};

#[path = "nested_delegation_completion/bundle.rs"]
mod bundle;
#[path = "nested_delegation_completion/host.rs"]
mod host;
use host::{Fixture, Globals, Notices};

type Gates = Arc<Mutex<BTreeMap<String, String>>>;

fn schema() -> JsonObject {
    json!({"type":"object","properties":{"label":{"type":"string"}},"required":["label"],"additionalProperties":false})
        .as_object().unwrap().clone()
}

fn background_tool(gates: Gates) -> ToolDefinition {
    let mut tool = ToolDefinition::new(
        "Gated worker",
        schema(),
        Arc::new(|_, _| {
            Box::pin(async { unreachable!("background tool must never execute inline") })
        }),
    );
    tool.execution = ToolExecution::Background {
        workflow_id: "workflow//nested-completion//worker".into(),
        execute: Arc::new(move |input, ctx| {
            let gates = gates.clone();
            Box::pin(async move {
                let label = input["label"].as_str().expect("worker label").to_string();
                let gate = ctx.create_webhook(WebhookOptions::default())?;
                gate.get_conflict().await?;
                gates
                    .lock()
                    .unwrap()
                    .insert(label.clone(), gate.token().into());
                gate.next().await?;
                Ok(ToolOutcome::Value(json!(format!("{label}_DONE"))))
            })
        }),
    };
    adam_session::register_workflow_tools([&Arc::new(tool.clone())]);
    tool
}

fn caller(id: &str) -> TurnCaller {
    TurnCaller {
        activity_observer: None,
        call_id: id.into(),
        subagent_name: "same-agent".into(),
        task_id: None,
        reply_to: TurnReplyTo::Callback {
            token: format!("reply-{id}"),
            url: "https://fixture.invalid/callback".into(),
        },
    }
}

fn principal() -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","issuer":"fixture","principalId":"alice","principalType":"user"})).unwrap()
}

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

fn scripted(responses: Vec<MockModelResponse>) -> MockModel {
    let next = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    MockModel::respond(move |request| {
        let i = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        responses
            .get(i)
            .unwrap_or_else(|| panic!("unexpected model call {i}: {request:?}"))
            .clone()
    })
}

#[tokio::test]
async fn auto_siblings_and_receipt_spawn_keep_the_original_caller_until_all_owned_work_finishes() {
    let _globals = Globals::lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gates = Gates::default();
    bundle::install_bundle(gates.clone()).await;
    let model = scripted(vec![
        response("", &["FIRST", "SECOND"], 20),
        response("A yielded", &[], 30),
        response("", &["THIRD"], 40),
        response("first receipt yielded", &[], 50),
        response("second receipt yielded", &[], 60),
        response("A_FINAL", &[], 50),
        response("B_FINAL", &[], 10),
    ]);
    let notices = Notices::default();
    let fixture = Fixture::open(
        &directory.path().join("auto.db"),
        model.clone(),
        notices.clone(),
    )
    .await;
    let id = fixture
        .start("A", Some(caller("A")), TaskDeliveryPolicy::Auto)
        .await;
    fixture.settle().await;
    fixture.assert_gates(&gates, &["FIRST", "SECOND"]);
    assert!(
        notices.answers().is_empty(),
        "initial task yield must retain A"
    );
    assert_eq!(model.calls().len(), 2);
    let opening_turn = fixture.turn_ids(&id).await;
    assert_eq!(opening_turn.len(), 1);

    // Same principal and same subagent, distinct accepted call identity. This goes through
    // dispatch_session admission and the real inbox while A remains unanswered.
    fixture.send(&id, "B", Some(caller("B"))).await;
    fixture.settle().await;
    assert_eq!(model.calls().len(), 2, "B must stay queued behind held A");
    fixture.release(&gates, "FIRST").await;
    fixture.assert_gates(&gates, &["FIRST", "SECOND", "THIRD"]);
    assert!(
        notices.answers().is_empty(),
        "receipt-spawned work still belongs to A"
    );
    assert_eq!(
        model.calls().len(),
        4,
        "first Auto receipt must run before SECOND completes"
    );
    let receipt_turns = fixture.turn_ids(&id).await;
    assert_eq!(receipt_turns.len(), 2);
    assert_ne!(
        receipt_turns[0], receipt_turns[1],
        "Auto receipt opens a fresh visible turn"
    );
    fixture.assert_task_working(&id, "SECOND").await;
    fixture.assert_task_working(&id, "THIRD").await;

    fixture.release(&gates, "SECOND").await;
    assert!(
        notices.answers().is_empty(),
        "third task prevents A's early reply"
    );
    fixture.release(&gates, "THIRD").await;
    let answers = notices.answers();
    assert_eq!(
        answers
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        ["A", "B"]
    );
    assert_eq!(answers[0].1.output, json!("A_FINAL"));
    assert_eq!(answers[0].1.usage.as_ref().unwrap().input_tokens, 250);
    assert_eq!(answers[1].1.output, json!("B_FINAL"));
    assert_eq!(answers[1].1.usage.as_ref().unwrap().input_tokens, 10);
    let count = model.calls().len();
    fixture.settle().await;
    assert_eq!(
        notices.answers().len(),
        2,
        "journal replay must not reanswer callers"
    );
    assert_eq!(model.calls().len(), count);
    fixture.close().await;
}

#[tokio::test]
async fn cohort_waits_for_both_real_siblings_before_one_final_reply() {
    let _globals = Globals::lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gates = Gates::default();
    bundle::install_bundle(gates.clone()).await;
    let model = scripted(vec![
        response("", &["FIRST", "SECOND"], 20),
        response("yielded", &[], 30),
        response("COHORT_FINAL", &[], 50),
    ]);
    let notices = Notices::default();
    let fixture = Fixture::open(
        &directory.path().join("cohort.db"),
        model.clone(),
        notices.clone(),
    )
    .await;
    let id = fixture
        .start("A", Some(caller("A")), TaskDeliveryPolicy::Cohort)
        .await;
    fixture.settle().await;
    fixture.assert_gates(&gates, &["FIRST", "SECOND"]);
    assert!(notices.answers().is_empty());
    fixture.release(&gates, "FIRST").await;
    assert_eq!(
        model.calls().len(),
        2,
        "Cohort holds the first terminal receipt"
    );
    assert_eq!(fixture.turn_ids(&id).await.len(), 1);
    assert!(notices.answers().is_empty());
    fixture.release(&gates, "SECOND").await;
    let answers = notices.answers();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].0, "A");
    assert_eq!(answers[0].1.output, json!("COHORT_FINAL"));
    assert_eq!(answers[0].1.usage.as_ref().unwrap().input_tokens, 100);
    fixture.close().await;
}

#[tokio::test]
async fn an_unrelated_older_real_task_does_not_hold_a_new_delegated_caller() {
    let _globals = Globals::lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gates = Gates::default();
    bundle::install_bundle(gates.clone()).await;
    let model = scripted(vec![
        response("", &["OLDER"], 10),
        response("older turn settled", &[], 10),
        response("NEW_CALLER_FINAL", &[], 30),
    ]);
    let notices = Notices::default();
    let fixture = Fixture::open(
        &directory.path().join("unrelated.db"),
        model.clone(),
        notices.clone(),
    )
    .await;
    let id = fixture.start("older", None, TaskDeliveryPolicy::Auto).await;
    fixture.settle().await;
    fixture.assert_gates(&gates, &["OLDER"]);
    fixture.send(&id, "new request", Some(caller("NEW"))).await;
    fixture.settle().await;
    fixture.assert_task_working(&id, "OLDER").await;
    let answers = notices.answers();
    assert_eq!(
        answers.len(),
        1,
        "session-global pending work must not hold an unrelated caller"
    );
    assert_eq!(answers[0].0, "NEW");
    assert_eq!(answers[0].1.output, json!("NEW_CALLER_FINAL"));
    fixture.close().await;
}

#[tokio::test]
async fn cancelling_held_a_notifies_only_a_and_allows_queued_same_principal_b() {
    let _globals = Globals::lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gates = Gates::default();
    bundle::install_bundle(gates.clone()).await;
    let model = scripted(vec![
        response("", &["FIRST", "SECOND"], 20),
        response("A yielded", &[], 30),
        response("B_FINAL", &[], 10),
    ]);
    let notices = Notices::default();
    let fixture = Fixture::open(
        &directory.path().join("cancel.db"),
        model.clone(),
        notices.clone(),
    )
    .await;
    let id = fixture
        .start("A", Some(caller("A")), TaskDeliveryPolicy::Auto)
        .await;
    fixture.settle().await;
    fixture.assert_gates(&gates, &["FIRST", "SECOND"]);
    fixture.send(&id, "B", Some(caller("B"))).await;
    fixture.settle().await;
    assert!(notices.answers().is_empty());
    fixture
        .runtime
        .dispatch_session(
            &id,
            SessionCommand::Cancel(adam_protocol::CancelCommand {
                tasks: Some(true),
                ..Default::default()
            }),
        )
        .await
        .expect("cancel real held owner");
    fixture.settle().await;
    assert_eq!(
        notices
            .cancelled()
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        ["A"]
    );
    assert_eq!(notices.cancelled()[0].1.as_ref().unwrap().input_tokens, 50);
    let answers = notices.answers();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].0, "B");
    assert_eq!(answers[0].1.output, json!("B_FINAL"));
    fixture.settle().await;
    assert_eq!(
        notices.cancelled().len(),
        1,
        "cancel replay cannot notify A twice"
    );
    assert_eq!(notices.answers().len(), 1);
    fixture.close().await;
}

async fn terminal_usage_case(expire: bool, leave_a_unanswered: bool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("terminal.db");
    let gates = Gates::default();
    bundle::install_bundle(gates.clone()).await;
    let model = scripted(if leave_a_unanswered {
        vec![
            response("PREVIOUS_FINAL", &[], 100),
            response("", &["FIRST", "SECOND"], 60),
            response("A yielded", &[], 90),
        ]
    } else {
        vec![response("PREVIOUS_FINAL", &[], 100)]
    });
    let notices = Notices::default();
    let fixture = Fixture::open_with_timeout(
        &path,
        model.clone(),
        notices.clone(),
        expire.then_some(1000),
    )
    .await;
    let id = fixture
        .start(
            "previous",
            Some(caller("PREVIOUS")),
            TaskDeliveryPolicy::Auto,
        )
        .await;
    fixture.settle().await;
    assert_eq!(notices.answers().len(), 1);
    assert_eq!(
        notices.answers()[0].1.usage.as_ref().unwrap().input_tokens,
        100
    );
    if leave_a_unanswered {
        fixture.send(&id, "A", Some(caller("A"))).await;
        fixture.settle().await;
        fixture.assert_gates(&gates, &["FIRST", "SECOND"]);
        assert_eq!(
            notices.answers().len(),
            1,
            "A's real nested yield cannot consume its delta"
        );
    }
    if expire {
        fixture.clock.advance(chrono::Duration::milliseconds(1001));
    } else {
        fixture
            .runtime
            .dispatch_session(
                &id,
                SessionCommand::Reset(adam_protocol::ResetCommand { reason: None }),
            )
            .await
            .expect("reset real parked session");
    }
    fixture.settle().await;
    assert_eq!(
        fixture.engine.get_run(&id).status().await.unwrap(),
        adam_workflow::RunStatus::Completed
    );
    let result: adam_session::session::entry_input::WorkflowEntryResult = serde_json::from_value(
        fixture
            .engine
            .get_run(&id)
            .get()
            .await
            .unwrap()
            .output
            .unwrap(),
    )
    .unwrap();
    if leave_a_unanswered {
        let answers = notices.answers();
        assert_eq!(answers.len(), 2);
        assert_eq!(answers[1].0, "A");
        assert_eq!(answers[1].1.is_error, Some(true));
        assert_eq!(
            answers[1].1.output,
            json!("The session ended before the delegated task completed.")
        );
        assert_eq!(
            answers[1].1.usage.as_ref().unwrap().input_tokens,
            150,
            "terminal A reports only usage after PREVIOUS's acknowledged 100"
        );
        assert_eq!(result.usage.as_ref().unwrap().input_tokens, 250);
        assert_eq!(result.usage_delta.as_ref().unwrap().input_tokens, 150);
    } else {
        assert_eq!(
            notices.answers().len(),
            1,
            "already-settled PREVIOUS must never receive a terminal reanswer"
        );
    }
    let calls = model.calls().len();
    let answers = notices.answers().len();
    fixture.close().await;
    // A separately opened SQLite pool and newly constructed engine read durable terminal
    // history; no in-memory SessionRuntime or store survives this boundary.
    let reopened = Fixture::open(&path, model.clone(), notices.clone()).await;
    reopened
        .engine
        .drive(&id)
        .await
        .expect("read terminal SQLite replay");
    reopened.settle().await;
    assert_eq!(
        notices.answers().len(),
        answers,
        "SQLite reopen must not redeliver terminal failure"
    );
    assert_eq!(
        model.calls().len(),
        calls,
        "terminal replay must not evaluate the model again"
    );
    reopened.close().await;
}

#[tokio::test]
async fn reset_reports_only_unreported_usage_for_an_actual_unanswered_nested_producer() {
    let _globals = Globals::lock().await;
    terminal_usage_case(false, true).await;
    terminal_usage_case(false, false).await;
}

#[tokio::test]
async fn expiry_reports_only_unreported_usage_for_an_actual_unanswered_nested_producer() {
    let _globals = Globals::lock().await;
    terminal_usage_case(true, true).await;
    terminal_usage_case(true, false).await;
}
