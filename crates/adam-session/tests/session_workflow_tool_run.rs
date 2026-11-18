//! `execution/session-workflow-tool-run.test.ts`, against
//! `adam_session::session_workflow_tool_run::handle_workflow_tool_run_message` (re-cited from its
//! prior mis-citation to `child_session_runtime.rs`, which holds only the [`ChildSessionRuntime`]
//! seam this file drives with a recording fake).

#[path = "support/mod.rs"]
mod support;

#[path = "session_workflow_tool_run/late_questions.rs"]
mod late_questions;

use std::sync::{Arc, Mutex};

use adam_definitions::BoxFuture;
use adam_harness::types::HarnessSession;
use adam_protocol::{
    JsonObject, RuntimeActionResult, ToolResultActionResult, WorkflowToolRunMessage,
    WorkflowToolRunRequestMessage,
};
use adam_session::child_session_runtime::{ChildSessionRuntime, SessionStateTransition};
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_workflow_tool_run::{
    WorkflowMessageOutcome, handle_workflow_tool_run_message,
};
use adam_tasks::workflow_tool_runs::{WorkflowToolRun, register_workflow_tool_run};
use adam_workflow::{RunWritable, WorkflowError};
use serde_json::json;

fn blocking_run() -> HarnessSession {
    let entry: WorkflowToolRun = serde_json::from_value(json!({
        "lifetime": "turn",
        "callId": "call",
        "toolName": "agent",
        "origin": { "turnId": "turn", "stepIndex": 0 },
        "address": { "runId": "run", "hookToken": "control" },
    }))
    .expect("a workflow tool run");
    let state = register_workflow_tool_run(None, entry)
        .expect("registers")
        .expect("state changed");
    HarnessSession {
        session_id: "parent-session".into(),
        continuation_token: "parent-token".into(),
        state: Some(state),
        ..Default::default()
    }
}

/// Records every child-facing call `handle_workflow_tool_run_message` makes across the
/// session/subagent crate boundary — eve's `vi.mock` of `applyTaskAgentRequest` /
/// `cancelAgentInvocationOwnerStep` / `releaseAgentInvocationOwnerStep`.
#[derive(Default)]
struct RecordingChildren {
    agent_requests: Mutex<usize>,
    cancels: Mutex<usize>,
    releases: Mutex<usize>,
    input_requests: Mutex<usize>,
    authorization_events: Mutex<usize>,
}

impl ChildSessionRuntime for RecordingChildren {
    fn proxy_subagent_authorization_event<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _payload: &'a adam_protocol::SubagentAuthorizationEventHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        *self.authorization_events.lock().unwrap() += 1;
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    fn proxy_subagent_input_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a adam_protocol::SubagentInputRequestHookPayload,
        _answer_hook: Option<&'a adam_harness::proxy_input_requests::AnswerHookRoute>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        *self.input_requests.lock().unwrap() += 1;
        Box::pin(async move {
            let mut session =
                adam_session::durable_session_store::read_durable_session(session_state)?;
            let entries =
                adam_harness::proxy_input_requests::to_proxy_input_request_entries(payload, None);
            session.state = adam_harness::proxy_input_requests::upsert_proxy_input_request_state(
                &entries,
                &payload.child_continuation_token,
                session.state.as_ref(),
            );
            Ok(SessionStateTransition {
                serialized_context: None,
                session_state: Some(
                    adam_session::durable_session_store::replace_durable_session_snapshot(
                        session_state,
                        &session,
                    ),
                ),
            })
        })
    }

    fn apply_workflow_agent_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _session_writable: &'a RunWritable,
        _message: &'a WorkflowToolRunRequestMessage,
        _admitted: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        *self.agent_requests.lock().unwrap() += 1;
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    fn cancel_workflow_agent_owner<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _owner_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        *self.cancels.lock().unwrap() += 1;
        Box::pin(async { Ok(()) })
    }

    fn release_workflow_agent_owner<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _owner_id: &'a str,
        _cancelled: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        *self.releases.lock().unwrap() += 1;
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }
}

/// eve: "settles the agent request once and treats workflow completion as an ordinary tool
/// result". Drives the same `request` (agent-settled) then `outcome` (workflow completion)
/// sequence through one cursor, exactly as eve's test does.
#[tokio::test]
async fn settles_the_agent_request_once_and_treats_workflow_completion_as_an_ordinary_tool_result()
{
    let session_state = create_durable_session_state(&blocking_run());
    let children = Arc::new(RecordingChildren::default());
    let outcome_slot: Arc<Mutex<Option<WorkflowMessageOutcome>>> = Arc::new(Mutex::new(None));

    let request = WorkflowToolRunMessage::Request(
        serde_json::from_value(json!({
            "from": {
                "callId": "call", "toolName": "agent", "execution": "blocking",
                "input": {}, "runId": "run", "sequence": 0, "stepIndex": 0, "turnId": "turn",
            },
            "replyTo": "reply",
            "request": {
                "kind": "agent-settled",
                "result": {
                    "callId": "call",
                    "kind": "subagent-result",
                    "origin": "child",
                    "subagentName": "agent",
                    "output": "done",
                    "outcome": {
                        "kind": "parked",
                        "result": { "kind": "succeeded", "output": "done" },
                        "usageDelta": {
                            "inputTokens": 2, "outputTokens": 3,
                            "cacheReadTokens": 0, "cacheWriteTokens": 0,
                        },
                    },
                },
            },
        }))
        .expect("a workflow-tool-run request message"),
    );
    let outcome_message = WorkflowToolRunMessage::Outcome(
        serde_json::from_value(json!({
            "from": {
                "callId": "call", "toolName": "agent", "execution": "blocking",
                "input": {}, "runId": "run", "sequence": 0, "stepIndex": 0, "turnId": "turn",
            },
            "result": { "status": "completed", "output": "done" },
        }))
        .expect("a workflow-tool-run outcome message"),
    );

    let children_for_body = children.clone();
    let outcome_slot_for_body = outcome_slot.clone();
    let (_engine, result) = support::run_ctx("session-workflow-tool-run", move |ctx| {
        let session_state = session_state.clone();
        let children = children_for_body.clone();
        let outcome_slot = outcome_slot_for_body.clone();
        let request = request.clone();
        let outcome_message = outcome_message.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "parent-session");
            let writable = ctx.writable(None);
            let mut cursor =
                SessionStateCursor::new(inbox, writable, JsonObject::new(), session_state);
            handle_workflow_tool_run_message(&ctx, &mut cursor, children.as_ref(), &request)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let outcome = handle_workflow_tool_run_message(
                &ctx,
                &mut cursor,
                children.as_ref(),
                &outcome_message,
            )
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
            *outcome_slot.lock().unwrap() = Some(outcome);
            Ok(json!(null))
        }
    })
    .await;
    result.expect("handles both messages");

    let outcome = outcome_slot.lock().unwrap().take().expect("an outcome");
    assert_eq!(
        outcome,
        WorkflowMessageOutcome::ToolResult(RuntimeActionResult::ToolResult(
            ToolResultActionResult {
                parent_call_id: None,
                call_id: "call".to_string(),
                is_error: None,
                kind: Default::default(),
                output: json!("done"),
                tool_name: "agent".to_string(),
            }
        ))
    );
    assert_eq!(*children.agent_requests.lock().unwrap(), 1);
    assert_eq!(*children.cancels.lock().unwrap(), 1);
    assert_eq!(*children.releases.lock().unwrap(), 1);
}

async fn report_ownership_case(
    ids: Option<serde_json::Value>,
) -> (
    tempfile::TempDir,
    Arc<adam_workflow::Engine>,
    serde_json::Value,
) {
    let directory = tempfile::tempdir().expect("SQLite fixture directory");
    let store = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("reports.sqlite"))
            .await
            .expect("SQLite store"),
    );
    let engine = adam_workflow::Engine::new(
        store,
        adam_workflow::WorkflowRegistry::new(),
        adam_workflow::EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..adam_workflow::EngineConfig::for_deployment("report-ownership")
        },
    );
    let (_engine, result) = support::run_ctx_on(&engine, "report-ownership", move |ctx| {
        let ids = ids.clone();
        async move {
            let mut context = JsonObject::new();
            if let Some(ids) = ids { context.insert("eve.turnDeliveryIds".into(), ids); }
            let inbox = SessionInbox::new(ctx.clone(), "parent-session");
            let mut cursor = SessionStateCursor::new(inbox, ctx.writable(None), context, create_durable_session_state(&blocking_run()));
            let report = WorkflowToolRunMessage::Report(serde_json::from_value(json!({
                "from": {"callId":"call", "toolName":"agent", "execution":"blocking", "input":{}, "runId":"run", "sequence":0, "stepIndex":0, "turnId":"turn"},
                "update":"approval received",
            })).expect("real workflow report"));
            let children = RecordingChildren::default();
            if let Err(error) = handle_workflow_tool_run_message(&ctx, &mut cursor, &children, &report).await {
                return Ok(json!({"error":error.to_string()}));
            }
            let outcome = WorkflowToolRunMessage::Outcome(serde_json::from_value(json!({
                "from": {"callId":"call", "toolName":"agent", "execution":"blocking", "input":{}, "runId":"run", "sequence":0, "stepIndex":0, "turnId":"turn"},
                "result":{"status":"completed", "output":{"approved":true}},
            })).expect("real workflow outcome"));
            let outcome = handle_workflow_tool_run_message(&ctx, &mut cursor, &children, &outcome).await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let WorkflowMessageOutcome::ToolResult(RuntimeActionResult::ToolResult(result)) = outcome else {
                panic!("recorded blocking workflow must settle as its original tool result");
            };
            assert_eq!(result.call_id, "call");
            assert_eq!(result.output, json!({"approved":true}));
            Ok(json!({"outcome":"completed", "context":cursor.serialized_context()}))
        }
    }).await;
    (
        directory,
        engine,
        result.expect("workflow completes or returns typed preeffect error"),
    )
}

#[tokio::test]
async fn durable_workflow_reports_retain_accepted_response_ownership_before_outcome() {
    for ids in [
        Some(json!(["accepted-answer", "coalesced-answer"])),
        None,
        Some(json!([])),
    ] {
        let (_directory, engine, outcome) = report_ownership_case(ids.clone()).await;
        assert_eq!(outcome["outcome"], "completed");
        let page = engine
            .store()
            .stream_chunks("report-ownership", "default", 0, 100)
            .await
            .expect("committed report stream");
        assert_eq!(page.chunks.len(), 1);
        let event: serde_json::Value =
            serde_json::from_slice(&page.chunks[0]).expect("actual persisted wire event");
        assert_eq!(event["type"], "action.partial");
        assert_eq!(
            event["data"]["result"],
            json!({"callId":"call", "kind":"tool-result", "output":"approval received", "toolName":"agent"})
        );
        assert_eq!(event["data"]["sequence"], 0);
        assert_eq!(event["data"]["stepIndex"], 0);
        assert_eq!(event["data"]["turnId"], "turn");
        match ids {
            Some(ids) if !ids.as_array().unwrap().is_empty() => {
                assert_eq!(event["meta"]["deliveryIds"], ids)
            }
            _ => assert!(event["meta"].get("deliveryIds").is_none()),
        }
        let steps = engine
            .store()
            .list_steps("report-ownership")
            .await
            .expect("durable steps");
        let step = steps
            .iter()
            .find(|step| step.step_name == "emitWorkflowToolRunReport")
            .expect("owning report step");
        assert_eq!(step.status, adam_workflow::StepStatus::Completed);
        assert_eq!(
            step.output, None,
            "typed Option<Value> decodes stored JSON null as None"
        );
        let journal = engine
            .store()
            .list_events("report-ownership", 0, 100)
            .await
            .expect("durable journal");
        let completions: Vec<_> = journal
            .iter()
            .filter(|event| {
                event.correlation_id.as_deref() == Some(step.step_id.as_str())
                    && matches!(&event.data, adam_workflow::EventData::StepCompleted { .. })
            })
            .collect();
        assert_eq!(completions.len(), 1, "exact owning step completed once");
        let adam_workflow::EventData::StepCompleted { step_name, result } = &completions[0].data
        else {
            unreachable!("filtered exact completed event");
        };
        assert_eq!(step_name.as_deref(), Some("emitWorkflowToolRunReport"));
        assert_eq!(
            result,
            &json!(null),
            "raw durable completion result remains JSON null"
        );
        assert_eq!(step.input["type"], "action.partial");
        assert_eq!(step.input["data"]["result"]["output"], "approval received");
        assert!(
            step.input.get("meta").is_none(),
            "step input stays the original event body schema"
        );
    }
}

#[tokio::test]
async fn malformed_report_delivery_ownership_fails_before_step_or_stream_effects() {
    for malformed in [json!("not-an-id-list"), json!([3])] {
        let (_directory, engine, outcome) = report_ownership_case(Some(malformed.clone())).await;
        assert!(
            outcome["error"]
                .as_str()
                .is_some_and(|error| !error.is_empty()),
            "{outcome}"
        );
        assert!(
            engine
                .store()
                .list_streams("report-ownership")
                .await
                .expect("streams")
                .is_empty()
        );
        assert!(
            engine
                .store()
                .list_steps("report-ownership")
                .await
                .expect("steps")
                .is_empty()
        );
    }
}
