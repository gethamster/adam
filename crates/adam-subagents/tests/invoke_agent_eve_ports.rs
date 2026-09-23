//! Port of eve's `execution/tools/subagent/invoke-agent.test.ts` (the routing half; the pure
//! validation cases live beside `invoke_agent` in `src/tools/invoke_agent.rs`).
//!
//! eve mocks `createHook`, `resumeHookStep` and `disposeHook` and scripts the reply iterator.
//! Here the workflow tool run is a real run on an in-memory engine whose body calls
//! [`invoke_agent`]: its reply hook is a real hook the test resumes with each scripted reply,
//! and the owning session's inbox is a real hook held by a collector run that records every
//! message the body sends (eve's `resumeHook` calls on `"owner-inbox"`).
//!
//! Adapted (no Rust equivalent), by eve title:
//! - "rejects %s before creating hooks or dispatching work": `ctx.agent()` / `ctx.ask()` exist only
//!   on `WorkflowToolContext`; an ordinary tool, channel or schedule context has no such method,
//!   and a missing/null context is unrepresentable.
//! - "rejects a non-object output schema (%j)": `InternalAgentInput::output_schema` is a
//!   `JsonObject`, so a `null`/array/string schema cannot reach `validate_agent_input`.
//!
//! One wire difference from eve: for a child that advertises its session inbox, eve's `replyTo`
//! is the physical inbox token (`eve:inbox:v1:eve:session:<id>:inbox`); adam's is the logical
//! session-command token (`eve:session:<id>`), because adam's owner resumes that route through
//! `resume_session_inbox`, which applies the physical wrap itself (see `invoke_agent.rs`).

#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex};

use adam_definitions::context::CancelToken;
use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{InternalAgentInput, JsonObject, JsonValue, UserContent, WorkflowToolRunRef};
use adam_session::tools::workflow::agent_delegate::WorkflowDelegateCall;
use adam_subagents::tools::invoke_agent::{InvokeAgentError, invoke_agent};
use adam_workflow::{
    Engine, EngineConfig, HookOptions, MemoryStore, RunStatus, StartOptions, WorkflowError,
    WorkflowRegistry,
};
use serde_json::json;

const OWNER_INBOX: &str = "owner-inbox";
const OWNER_WORKFLOW: &str = "workflow//tests//ownerInbox";
const RUN_WORKFLOW: &str = "workflow//tests//agentInvocationRun";

fn run_ref(execution: &str, turn_id: &str, step_index: u64) -> WorkflowToolRunRef {
    serde_json::from_value(json!({
        "callId": "call-1",
        "execution": execution,
        "input": { "message": "Find it" },
        "runId": "run-1",
        "sequence": 0,
        "stepIndex": step_index,
        "toolName": "research",
        "turnId": turn_id,
    }))
    .unwrap()
}

fn agent_input(message: &str, output_schema: Option<JsonObject>) -> InternalAgentInput {
    InternalAgentInput {
        agent_id: None,
        message: UserContent::Text(message.into()),
        output_schema,
        target: "research".into(),
    }
}

fn outcome_json(result: Result<JsonValue, InvokeAgentError>) -> JsonValue {
    match result {
        Ok(value) => json!({ "ok": value }),
        Err(InvokeAgentError::Thrown(value)) => json!({ "thrown": value }),
        Err(InvokeAgentError::Message(message)) => json!({ "error": message }),
    }
}

/// One engine holding the owner inbox collector and the run under test.
struct Harness {
    engine: Arc<Engine>,
    owner: Arc<Mutex<Vec<JsonValue>>>,
    owner_run: String,
    run: String,
}

impl Harness {
    /// Starts the owner collector and a run whose body invokes one agent per entry of
    /// `invocations` (concurrently), returning each outcome.
    async fn start(
        from: WorkflowToolRunRef,
        invocations: Vec<InternalAgentInput>,
        abort: CancelToken,
    ) -> Self {
        let owner = Arc::new(Mutex::new(Vec::new()));
        let registry = WorkflowRegistry::new();
        {
            let owner = owner.clone();
            registry.register_fn(OWNER_WORKFLOW, move |ctx, _input| {
                let owner = owner.clone();
                Box::pin(async move {
                    let hook = ctx.create_hook(HookOptions {
                        token: Some(OWNER_INBOX.into()),
                        ..Default::default()
                    });
                    let mut seen = Vec::new();
                    loop {
                        seen.push(hook.next().await?);
                        // Replays re-read the same payloads, so publish the whole list.
                        *owner.lock().unwrap() = seen.clone();
                    }
                })
            });
        }
        registry.register_fn(RUN_WORKFLOW, move |ctx, _input| {
            let from = from.clone();
            let invocations = invocations.clone();
            let abort = abort.clone();
            Box::pin(async move {
                let calls = invocations.into_iter().map(|input| {
                    let ctx = ctx.clone();
                    let from = from.clone();
                    let abort = abort.clone();
                    async move {
                        let call = WorkflowDelegateCall {
                            ctx: &ctx,
                            from: &from,
                            owner_inbox: OWNER_INBOX,
                            reply_to: "unused",
                            abort: &abort,
                        };
                        outcome_json(invoke_agent(call, input, None).await)
                    }
                });
                let outcomes = futures::future::join_all(calls).await;
                Ok::<_, WorkflowError>(JsonValue::Array(outcomes))
            })
        });
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig {
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("build:test")
            },
        );
        let owner_run = engine
            .start(OWNER_WORKFLOW, JsonValue::Null, StartOptions::default())
            .await
            .unwrap()
            .run_id()
            .to_string();
        let run = engine
            .start(RUN_WORKFLOW, JsonValue::Null, StartOptions::default())
            .await
            .unwrap()
            .run_id()
            .to_string();
        let harness = Harness {
            engine,
            owner,
            owner_run,
            run,
        };
        harness.settle().await;
        harness
    }

    /// Executes both runs until neither makes progress.
    async fn settle(&self) {
        for _ in 0..8 {
            for run in [&self.owner_run, &self.run] {
                if !self.status(run).await.is_terminal() {
                    self.engine.execute_once(run).await.unwrap();
                }
            }
        }
    }

    async fn status(&self, run: &str) -> RunStatus {
        self.engine.get_run(run).status().await.unwrap()
    }

    fn owner_messages(&self) -> Vec<JsonValue> {
        self.owner.lock().unwrap().clone()
    }

    /// The reply hooks the run advertised, in request order (`replyTo` of each `agent-invoke`).
    fn reply_tokens(&self) -> Vec<String> {
        self.owner_messages()
            .iter()
            .filter(|message| message["request"]["kind"] == "agent-invoke")
            .map(|message| message["replyTo"].as_str().unwrap().to_string())
            .collect()
    }

    async fn reply(&self, token: &str, payload: JsonValue) {
        self.engine.resume_hook(token, payload).await.unwrap();
        self.settle().await;
    }

    async fn outcomes(&self) -> Option<JsonValue> {
        if self.status(&self.run).await != RunStatus::Completed {
            return None;
        }
        Some(
            self.engine
                .get_run(&self.run)
                .return_value()
                .await
                .unwrap(),
        )
    }

    async fn hook_exists(&self, token: &str) -> bool {
        self.engine.get_hook_by_token(token).await.is_ok()
    }
}

fn usage() -> JsonValue {
    json!({ "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0 })
}

fn child_result(call_id: &str, output: JsonValue, is_error: bool) -> JsonValue {
    let mut result = json!({
        "callId": call_id,
        "kind": "subagent-result",
        "origin": "child",
        "outcome": {
            "kind": "parked",
            "result": if is_error {
                json!({ "kind": "failed", "error": output })
            } else {
                json!({ "kind": "succeeded", "output": output })
            },
            "usageDelta": usage(),
        },
        "output": output,
        "subagentName": "research",
    });
    if is_error {
        result["isError"] = json!(true);
    }
    result
}

fn results(results: Vec<JsonValue>) -> JsonValue {
    json!({ "kind": "runtime-action-result", "results": results })
}

fn settled(call_id: &str) -> JsonValue {
    json!({ "kind": "agent-settled", "callId": call_id })
}

#[tokio::test]
async fn stops_waiting_when_the_workflow_body_is_cancelled() {
    let abort = CancelToken::new();
    let harness = Harness::start(
        run_ref("background", "turn-1", 0),
        vec![agent_input("Find it", None)],
        abort.clone(),
    )
    .await;
    assert_eq!(harness.owner_messages().len(), 1);
    let token = harness.reply_tokens().remove(0);
    assert!(harness.outcomes().await.is_none());

    abort.cancel();
    harness.settle().await;

    let outcomes = harness.outcomes().await.expect("the run settled");
    assert_eq!(
        outcomes,
        json!([{ "error": "The workflow tool run was cancelled." }])
    );
    assert!(!harness.hook_exists(&token).await, "reply hook disposed");
}

#[tokio::test]
async fn sends_the_invocation_through_the_task_owner_after_admission() {
    let output_schema = json!({
        "properties": { "findings": { "items": { "type": "string" }, "type": "array" } },
        "required": ["findings"],
        "type": "object",
    });
    let from = run_ref("background", "turn-1", 0);
    let harness = Harness::start(
        from.clone(),
        vec![agent_input(
            "Find it",
            output_schema.as_object().cloned(),
        )],
        CancelToken::new(),
    )
    .await;
    let token = harness.reply_tokens().remove(0);
    let call_id = format!("call-1:{token}");
    harness
        .reply(
            &token,
            results(vec![child_result(
                &call_id,
                json!({ "findings": ["available"] }),
                false,
            )]),
        )
        .await;
    harness.reply(&token, settled(&call_id)).await;

    assert_eq!(
        harness.outcomes().await,
        Some(json!([{ "ok": { "findings": ["available"] } }]))
    );
    assert_eq!(
        harness.owner_messages()[0],
        json!({
            "kind": "request",
            "from": serde_json::to_value(&from).unwrap(),
            "replyTo": token,
            "request": {
                "input": { "message": "Find it", "outputSchema": output_schema, "target": "research" },
                "invocationId": call_id,
                "kind": "agent-invoke",
            },
        })
    );
}

#[tokio::test]
async fn derives_unique_invocation_ids_for_repeated_parallel_calls() {
    let harness = Harness::start(
        run_ref("blocking", "turn-1", 0),
        vec![agent_input("First", None), agent_input("Second", None)],
        CancelToken::new(),
    )
    .await;
    let tokens = harness.reply_tokens();
    assert_eq!(tokens.len(), 2);
    assert_ne!(tokens[0], tokens[1]);
    let invocation_ids: Vec<String> = harness
        .owner_messages()
        .iter()
        .filter(|message| message["request"]["kind"] == "agent-invoke")
        .map(|message| {
            message["request"]["invocationId"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(
        invocation_ids,
        tokens
            .iter()
            .map(|token| format!("call-1:{token}"))
            .collect::<Vec<_>>()
    );
    for token in &tokens {
        let call_id = format!("call-1:{token}");
        harness
            .reply(
                token,
                results(vec![child_result(&call_id, json!(token), false)]),
            )
            .await;
        harness.reply(token, settled(&call_id)).await;
    }
    assert_eq!(
        harness.outcomes().await,
        Some(json!([{ "ok": tokens[0] }, { "ok": tokens[1] }]))
    );
}

#[tokio::test]
async fn waits_for_agent_calls_inside_a_blocking_workflow_tool() {
    let harness = Harness::start(
        run_ref("blocking", "turn-1", 0),
        vec![agent_input("Find it", None)],
        CancelToken::new(),
    )
    .await;
    let token = harness.reply_tokens().remove(0);
    let call_id = format!("call-1:{token}");
    harness
        .reply(
            &token,
            results(vec![child_result(&call_id, json!("inline"), false)]),
        )
        .await;
    harness.reply(&token, settled(&call_id)).await;

    assert_eq!(harness.outcomes().await, Some(json!([{ "ok": "inline" }])));
    let messages = harness.owner_messages();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0]["from"]["execution"], "blocking");
    assert_eq!(messages[0]["from"]["runId"], "run-1");
    assert_eq!(
        messages[0]["request"],
        json!({
            "input": { "message": "Find it", "target": "research" },
            "invocationId": call_id,
            "kind": "agent-invoke",
        })
    );
}

#[tokio::test]
async fn waits_for_settlement_acknowledgement_before_returning_a_child_result() {
    for is_error in [false, true] {
        let harness = Harness::start(
            run_ref("blocking", "turn-1", 0),
            vec![agent_input("Find it", None)],
            CancelToken::new(),
        )
        .await;
        let token = harness.reply_tokens().remove(0);
        let call_id = format!("call-1:{token}");
        let output = if is_error { "failed" } else { "done" };
        harness
            .reply(
                &token,
                results(vec![child_result(&call_id, json!(output), is_error)]),
            )
            .await;

        // The run reported settlement and is still waiting on its acknowledgement.
        assert!(harness.outcomes().await.is_none());
        assert!(harness.hook_exists(&token).await);
        let messages = harness.owner_messages();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1]["request"]["kind"], "agent-settled");

        harness.reply(&token, settled(&call_id)).await;
        let expected = if is_error {
            json!([{ "thrown": output }])
        } else {
            json!([{ "ok": output }])
        };
        assert_eq!(harness.outcomes().await, Some(expected), "error={is_error}");
        assert!(!harness.hook_exists(&token).await);
    }
}

#[tokio::test]
async fn rejects_dispatch_failures_without_reporting_a_child_settlement() {
    let harness = Harness::start(
        run_ref("blocking", "turn-1", 0),
        vec![agent_input("Find it", None)],
        CancelToken::new(),
    )
    .await;
    let token = harness.reply_tokens().remove(0);
    let call_id = format!("call-1:{token}");
    let failure_output = json!({
        "code": "REMOTE_AGENT_START_FAILED",
        "message": "The remote agent could not be started.",
    });
    harness
        .reply(
            &token,
            results(vec![json!({
                "callId": call_id,
                "isError": true,
                "kind": "subagent-result",
                "origin": "dispatch",
                "output": failure_output,
                "subagentName": "research",
            })]),
        )
        .await;

    assert_eq!(
        harness.outcomes().await,
        Some(json!([{ "thrown": failure_output }]))
    );
    let messages = harness.owner_messages();
    assert_eq!(messages.len(), 1);
    assert!(
        messages
            .iter()
            .all(|message| message["request"]["kind"] != "agent-settled")
    );
}

#[tokio::test]
async fn preserves_child_hitl_coordinates_and_routes_advertised_inboxes() {
    for advertise_inbox in [false, true] {
        let from = run_ref("background", "turn-parent", 0);
        let harness = Harness::start(
            from.clone(),
            vec![agent_input("Find it", None)],
            CancelToken::new(),
        )
        .await;
        let token = harness.reply_tokens().remove(0);
        let call_id = format!("call-1:{token}");
        let child_request = |request_id: &str, step_index: u64| {
            let mut payload = json!({
                "callId": "call-1",
                "childContinuationToken": "child-continuation",
                "childSessionId": "child-1",
                "event": {
                    "requests": [{
                        "action": { "callId": request_id, "input": {}, "kind": "tool-call", "toolName": "approval_gate" },
                        "kind": "tool-approval",
                        "prompt": "Approve?",
                        "requestId": request_id,
                    }],
                    "sequence": 3,
                    "stepIndex": step_index,
                    "turnId": "turn-child",
                },
                "kind": "subagent-input-request",
                "subagentName": "research",
            });
            if advertise_inbox {
                payload["childSessionInbox"] = json!({ "sessionId": "child-1" });
            }
            payload
        };
        harness.reply(&token, child_request("approval-1", 1)).await;
        harness.reply(&token, child_request("approval-2", 2)).await;
        harness
            .reply(
                &token,
                results(vec![child_result(&call_id, json!("done"), false)]),
            )
            .await;
        harness.reply(&token, settled(&call_id)).await;

        assert_eq!(harness.outcomes().await, Some(json!([{ "ok": "done" }])));
        let reply_to = if advertise_inbox {
            session_command_hook_token("child-1")
        } else {
            "child-continuation".to_string()
        };
        let messages = harness.owner_messages();
        for (index, (request_id, step_index)) in
            [("approval-1", 1), ("approval-2", 2)].into_iter().enumerate()
        {
            let message = &messages[index + 1];
            assert_eq!(message["kind"], "request");
            assert_eq!(message["from"], serde_json::to_value(&from).unwrap());
            assert_eq!(message["replyTo"], json!(reply_to), "advertise={advertise_inbox}");
            assert_eq!(message["request"]["kind"], "input-batch");
            assert_eq!(message["request"]["requests"][0]["requestId"], request_id);
            assert_eq!(
                message["requestCoordinates"],
                json!({ "sequence": 3, "stepIndex": step_index, "turnId": "turn-child" })
            );
        }
    }
}

#[tokio::test]
async fn forwards_background_authorization_as_an_owner_authorization_request() {
    let from = run_ref("background", "turn-1", 2);
    let harness = Harness::start(
        from.clone(),
        vec![agent_input("Find it", None)],
        CancelToken::new(),
    )
    .await;
    let token = harness.reply_tokens().remove(0);
    let call_id = format!("call-1:{token}");
    harness
        .reply(
            &token,
            json!({
                "callId": "call-1",
                "childSessionId": "child-1",
                "event": {
                    "data": {
                        "description": "Authorize Linear",
                        "name": "linear",
                        "sequence": 1,
                        "stepIndex": 2,
                        "turnId": "turn-child",
                    },
                    "type": "authorization.required",
                },
                "kind": "subagent-authorization-event",
                "subagentName": "research",
            }),
        )
        .await;
    harness
        .reply(
            &token,
            results(vec![child_result(&call_id, json!("done"), false)]),
        )
        .await;
    harness.reply(&token, settled(&call_id)).await;

    assert_eq!(harness.outcomes().await, Some(json!([{ "ok": "done" }])));
    let messages = harness.owner_messages();
    let authorization = messages
        .iter()
        .find(|message| message["request"]["kind"] == "authorization-request")
        .expect("an authorization request");
    assert_eq!(authorization["from"], serde_json::to_value(&from).unwrap());
    assert_eq!(authorization["replyTo"], json!(token));
    assert_eq!(
        authorization["request"]["event"]["kind"],
        "subagent-authorization-event"
    );
    assert!(messages.iter().all(|message| message["kind"] != "report"));
}
