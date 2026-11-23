//! Ports of `execution/tools/workflow/workflow.test.ts`, `execution/tools/workflow/body.test.ts`
//! and `execution/tools/workflow/start.test.ts`.
//!
//! eve mocks the run's collaborators (`createBlockingWorkflow`, `executeWorkflowBody`,
//! `resumeHookStep`, `sleep`, `startWorkflowOnCurrentDeployment`). adam drives the real
//! workflow-tool run (`workflow_tool_run_workflow`) on an in-memory engine in virtual time: the
//! body is a registered workflow body, cancellation is a `{ kind: "cancel", reason }` resumed
//! onto the run's control hook, and every message the run sends its owner is read back from the
//! store's `hook_received` log for the owner's inbox (held by a sink run).
//!
//! The blocking run in adam has no separate owner inbox between the body and the waiting turn:
//! a body's reports reach the owner directly, so eve's "pending inbox read" cases are ported as
//! reports the body sends while it finishes its cleanup.
//!
//! Adapted: "does not start a body cancelled before its first read". eve hands the run an
//! already-aborted mock signal. A real blocking run is cancelled only by a resume of the control
//! hook the run itself creates, which cannot land before the run starts reading it, so a body
//! is always started first (as eve's own run does when the cancel arrives on its hook).

#[path = "support/mod.rs"]
mod support;

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use adam_definitions::BoxFuture;
use adam_definitions::tool::{
    AgentInput, ToolError, ToolInputRequest, ToolInputResponse, ToolOutcome, WebhookOptions,
    WorkflowToolContext, WorkflowToolExecuteFn, WorkflowWebhook,
};
use adam_protocol::JsonValue;
use adam_session::tools::registry::register_workflow;
use adam_session::tools::workflow::WorkflowToolRunInput;
use adam_session::tools::workflow::agent_delegate::{
    WorkflowAgentDelegate, WorkflowDelegateCall, set_workflow_agent_delegate,
};
use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;
use adam_session::tools::workflow::workflow_tool_run_workflow;
use adam_workflow::{Clock as _, HookOptions, StartOptions, WorkflowError};
use serde_json::{Value, json};
use support::World;

const RUN: &str = "workflow-tool-run";
const CONTROL: &str = "control";
const PARENT: &str = "parent";

/// The release webhook each gated body opened, by workflow id.
static RELEASE_TOKENS: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Default::default);

async fn open_release(
    workflow_id: &str,
    ctx: &Arc<dyn WorkflowToolContext>,
) -> Result<Box<dyn WorkflowWebhook>, ToolError> {
    let webhook = ctx.create_webhook(WebhookOptions::default())?;
    webhook.get_conflict().await?;
    RELEASE_TOKENS
        .lock()
        .unwrap()
        .insert(workflow_id.to_string(), webhook.token().to_string());
    Ok(webhook)
}

fn stream(items: Vec<Result<Value, ToolError>>) -> ToolOutcome {
    ToolOutcome::Stream(Box::pin(futures::stream::iter(items)))
}

struct Harness {
    world: World,
}

impl Harness {
    /// Starts a sink holding the owner's inbox (and any `extra_tokens`), then the run for
    /// `workflow_id` with `execution`.
    async fn start(
        workflow_id: &str,
        body: WorkflowToolExecuteFn,
        execution: &str,
        extra_tokens: &[&str],
    ) -> Self {
        register_workflow(workflow_id, body);
        let world = World::new();
        world
            .engine
            .registry()
            .register_fn(workflow_tool_run_workflow_id(), |ctx, input| {
                Box::pin(workflow_tool_run_workflow(ctx, input))
            });
        let mut tokens = vec![PARENT];
        tokens.extend_from_slice(extra_tokens);
        start_sink(&world, &tokens).await;
        world
            .engine
            .start(
                &workflow_tool_run_workflow_id(),
                run_input(workflow_id, execution),
                StartOptions {
                    run_id: Some(RUN.into()),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("starts the run");
        let harness = Harness { world };
        harness.settle().await;
        harness
    }

    async fn settle(&self) {
        self.world.drive_frozen(RUN, 200).await;
    }

    async fn resume(&self, token: &str, payload: Value) {
        self.world
            .engine
            .resume_hook(token, payload)
            .await
            .expect("resumes the hook");
        self.settle().await;
    }

    async fn cancel(&self) {
        self.resume(CONTROL, json!({ "kind": "cancel", "reason": "stop" }))
            .await;
    }

    async fn release(&self, workflow_id: &str) {
        let token = RELEASE_TOKENS.lock().unwrap()[workflow_id].clone();
        self.resume(
            &token,
            json!({ "method": "POST", "url": "https://example.com/release" }),
        )
        .await;
    }

    /// Every message the owner's inbox received, in order.
    fn delivered(&self) -> Vec<Value> {
        self.world
            .store
            .resumes_of(PARENT)
            .into_iter()
            .filter(|entry| !entry.faulted)
            .filter_map(|entry| entry.payload)
            .collect()
    }

    async fn status(&self) -> adam_workflow::RunStatus {
        self.world
            .engine
            .get_run(RUN)
            .status()
            .await
            .expect("run status")
    }
}

fn run_input(workflow_id: &str, execution: &str) -> Value {
    json!({
        "callId": "call-1",
        "hookToken": CONTROL,
        "input": {},
        "owner": { "inbox": PARENT },
        "session": {
            "auth": { "current": null, "initiator": null },
            "id": "session-1",
            "turn": { "id": "turn-1", "sequence": 0 },
        },
        "stepIndex": 0,
        "toolName": "worker",
        "workflowId": workflow_id,
        "execution": execution,
    })
}

/// A run holding `tokens` open for as long as the test lasts.
async fn start_sink(world: &World, tokens: &[&str]) {
    world
        .engine
        .registry()
        .register_fn("test//sink", |ctx, input| {
            Box::pin(async move {
                let mut hooks = Vec::new();
                for token in input["tokens"].as_array().cloned().unwrap_or_default() {
                    let hook = ctx.create_hook(HookOptions {
                        token: token.as_str().map(str::to_string),
                        ..Default::default()
                    });
                    hook.get_conflict().await?;
                    hooks.push(hook);
                }
                futures::future::join_all(
                    hooks
                        .iter()
                        .map(|hook| async move { while hook.next().await.is_ok() {} }),
                )
                .await;
                Ok::<Value, WorkflowError>(Value::Null)
            })
        });
    world
        .engine
        .start(
            "test//sink",
            json!({ "tokens": tokens }),
            StartOptions {
                run_id: Some("sink".into()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("starts the sink");
    world.drive("sink", 50).await;
}

fn kinds(messages: &[Value]) -> Vec<String> {
    messages
        .iter()
        .map(|message| message["kind"].as_str().unwrap_or_default().to_string())
        .collect()
}

// ---------------------------------------------------------------------------------------------
// workflow.test.ts
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn emits_every_persisted_report_before_the_terminal_outcome() {
    const ID: &str = "workflow//run//reports";
    let body: WorkflowToolExecuteFn = Arc::new(|_input, _ctx| {
        Box::pin(async move { Ok(stream(vec![Ok(json!("halfway")), Ok(json!("done"))])) })
    });
    let h = Harness::start(ID, body, "background", &[]).await;
    assert!(h.status().await.is_terminal());
    let delivered = h.delivered();
    // adam's streaming body reports every item and returns the last one.
    assert_eq!(kinds(&delivered), vec!["report", "report", "outcome"]);
    assert_eq!(delivered[0]["update"], "halfway");
    assert_eq!(delivered[0]["from"]["callId"], "call-1");
    assert_eq!(delivered[0]["from"]["execution"], "background");
    assert_eq!(
        delivered[2]["result"],
        json!({ "status": "completed", "output": "done" })
    );
    assert_eq!(delivered[2]["from"]["execution"], "background");
}

/// A body that runs until released, ignoring its abort, then settles as `status` says.
fn cleanup_body(workflow_id: &'static str, status: &'static str) -> WorkflowToolExecuteFn {
    Arc::new(move |_input, ctx| {
        Box::pin(async move {
            let webhook = open_release(workflow_id, &ctx).await?;
            webhook.next().await?;
            match status {
                "failed" => Err(ToolError::message("failed")),
                "cancelled" => Err(ToolError::message("body cancelled")),
                "throw" => Ok(stream(vec![Err(ToolError::message("cleanup failed"))])),
                _ => Ok(ToolOutcome::Value(json!("late success"))),
            }
        })
    })
}

async fn keeps_cancellation_final_when_cleanup_is(
    workflow_id: &'static str,
    execution: &str,
    status: &'static str,
) {
    let h = Harness::start(
        workflow_id,
        cleanup_body(workflow_id, status),
        execution,
        &[],
    )
    .await;
    assert!(!h.status().await.is_terminal());
    h.cancel().await;
    if status == "blocked" {
        // The cleanup window elapses in durable time; the body never finishes.
        h.world.drive(RUN, 200).await;
    } else {
        h.release(workflow_id).await;
    }
    assert!(h.status().await.is_terminal());
    let delivered = h.delivered();
    assert_eq!(kinds(&delivered), vec!["outcome"], "{delivered:#?}");
    assert_eq!(
        delivered[0]["result"],
        json!({ "status": "cancelled", "reason": "stop" })
    );
}

#[tokio::test]
async fn blocking_keeps_cancellation_final_when_cleanup_is_completed() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//b-completed", "blocking", "completed")
        .await;
}

#[tokio::test]
async fn blocking_keeps_cancellation_final_when_cleanup_is_failed() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//b-failed", "blocking", "failed").await;
}

#[tokio::test]
async fn blocking_keeps_cancellation_final_when_cleanup_is_cancelled() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//b-cancelled", "blocking", "cancelled")
        .await;
}

#[tokio::test]
async fn blocking_keeps_cancellation_final_when_cleanup_is_throw() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//b-throw", "blocking", "throw").await;
}

#[tokio::test]
async fn blocking_keeps_cancellation_final_when_cleanup_is_blocked() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//b-blocked", "blocking", "blocked")
        .await;
}

#[tokio::test]
async fn background_keeps_cancellation_final_when_cleanup_is_completed() {
    keeps_cancellation_final_when_cleanup_is(
        "workflow//run//g-completed",
        "background",
        "completed",
    )
    .await;
}

#[tokio::test]
async fn background_keeps_cancellation_final_when_cleanup_is_failed() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//g-failed", "background", "failed")
        .await;
}

#[tokio::test]
async fn background_keeps_cancellation_final_when_cleanup_is_cancelled() {
    keeps_cancellation_final_when_cleanup_is(
        "workflow//run//g-cancelled",
        "background",
        "cancelled",
    )
    .await;
}

#[tokio::test]
async fn background_keeps_cancellation_final_when_cleanup_is_throw() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//g-throw", "background", "throw").await;
}

#[tokio::test]
async fn background_keeps_cancellation_final_when_cleanup_is_blocked() {
    keeps_cancellation_final_when_cleanup_is("workflow//run//g-blocked", "background", "blocked")
        .await;
}

#[tokio::test]
async fn preserves_the_pending_inbox_read_across_cancellation_and_drains_the_report_before_settling()
 {
    const ID: &str = "workflow//run//cleanup-report";
    // The body observes its abort, then reports its cleanup progress before it ends.
    let body: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move {
            ctx.abort().cancelled().await;
            Ok(stream(vec![Ok(json!("cleanup progress"))]))
        })
    });
    let h = Harness::start(ID, body, "background", &[]).await;
    assert!(h.delivered().is_empty());
    h.cancel().await;
    assert!(h.status().await.is_terminal());
    let delivered = h.delivered();
    assert_eq!(
        kinds(&delivered),
        vec!["report", "outcome"],
        "{delivered:#?}"
    );
    assert_eq!(delivered[0]["update"], "cleanup progress");
    assert_eq!(
        delivered[1]["result"],
        json!({ "status": "cancelled", "reason": "stop" })
    );
}

#[tokio::test]
async fn keeps_waiting_for_the_body_after_the_control_hook_closes() {
    const ID: &str = "workflow//run//control-closed";
    let body: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move {
            let webhook = open_release(ID, &ctx).await?;
            webhook.next().await?;
            Ok(ToolOutcome::Value(json!("done")))
        })
    });
    // Another run already owns the control token, so the run's control hook is closed to it.
    let h = Harness::start(ID, body, "blocking", &[CONTROL]).await;
    assert!(!h.status().await.is_terminal());
    h.release(ID).await;
    assert!(h.status().await.is_terminal());
    let delivered = h.delivered();
    assert_eq!(kinds(&delivered), vec!["outcome"], "{delivered:#?}");
    assert_eq!(
        delivered[0]["result"],
        json!({ "status": "completed", "output": "done" })
    );
}

#[tokio::test]
async fn propagates_terminal_delivery_failure_instead_of_replacing_the_invocation_outcome() {
    const ID: &str = "workflow//run//delivery-failure";
    let body: WorkflowToolExecuteFn =
        Arc::new(|_input, _ctx| Box::pin(async move { Ok(ToolOutcome::Value(json!("done"))) }));
    register_workflow(ID, body);
    let world = World::new();
    world
        .engine
        .registry()
        .register_fn(workflow_tool_run_workflow_id(), |ctx, input| {
            Box::pin(workflow_tool_run_workflow(ctx, input))
        });
    // No run holds the owner's inbox: the completed outcome cannot be delivered.
    world
        .engine
        .start(
            &workflow_tool_run_workflow_id(),
            run_input(ID, "blocking"),
            StartOptions {
                run_id: Some(RUN.into()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("starts the run");
    world.drive(RUN, 400).await;
    let run = world.engine.get_run(RUN);
    assert_eq!(
        run.status().await.expect("status"),
        adam_workflow::RunStatus::Failed
    );
    let error = run.return_value().await.expect_err("the run failed");
    assert!(error.to_string().contains(PARENT), "{error}");
}

// ---------------------------------------------------------------------------------------------
// body.test.ts
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn defaults_agent_metadata_to_an_empty_registry_for_older_workflow_payloads() {
    const ID: &str = "workflow//test//legacy";
    let mut legacy = run_input(ID, "blocking");
    legacy.as_object_mut().unwrap().remove("agents");
    let input: WorkflowToolRunInput =
        serde_json::from_value(legacy).expect("an older payload without agent metadata");
    assert!(input.agents.is_empty());

    let body: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move { Ok(ToolOutcome::Value(json!(ctx.agents().is_empty()))) })
    });
    let h = Harness::start(ID, body, "blocking", &[]).await;
    let delivered = h.delivered();
    assert_eq!(
        delivered[0]["result"],
        json!({ "status": "completed", "output": true })
    );
}

/// Records the context each `ctx.agent()` / `ctx.ask()` was delegated with.
#[derive(Default)]
struct RecordingDelegate {
    calls: Mutex<Vec<Value>>,
}

impl WorkflowAgentDelegate for RecordingDelegate {
    fn agent<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        target: &'a str,
        input: AgentInput,
    ) -> BoxFuture<'a, Result<JsonValue, ToolError>> {
        self.agent_with_options(
            call,
            target,
            input,
            adam_definitions::tool::AgentSessionOptions::default(),
        )
    }
    fn agent_with_options<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        target: &'a str,
        input: AgentInput,
        options: adam_definitions::tool::AgentSessionOptions,
    ) -> BoxFuture<'a, Result<JsonValue, ToolError>> {
        self.calls.lock().unwrap().push(json!({
            "method": "agent",
            "runId": call.from.run_id,
            "replyTo": call.reply_to,
            "ownerInbox": call.owner_inbox,
            "target": target,
            "model": options.model.map(|model| serde_json::to_value(model).unwrap()),
            "message": serde_json::to_value(&input.message).unwrap_or_default(),
        }));
        Box::pin(async { Ok(json!("reviewed")) })
    }

    fn ask<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        request: ToolInputRequest,
    ) -> BoxFuture<'a, Result<ToolInputResponse, ToolError>> {
        self.calls.lock().unwrap().push(json!({
            "method": "ask",
            "runId": call.from.run_id,
            "replyTo": call.reply_to,
            "ownerInbox": call.owner_inbox,
            "prompt": request.prompt,
        }));
        Box::pin(async {
            Ok(serde_json::from_value(json!({ "optionId": "yes" })).expect("an answer"))
        })
    }
}

#[tokio::test]
async fn binds_workflow_only_methods_to_the_run_context() {
    const ID: &str = "workflow//test//execute";
    let delegate = Arc::new(RecordingDelegate::default());
    set_workflow_agent_delegate(delegate.clone());
    let body: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move {
            let agents = serde_json::to_value(ctx.agents()).unwrap_or_default();
            let answer = ctx
                .ask(serde_json::from_value(json!({ "prompt": "Continue?" })).expect("a question"))
                .await?;
            let result = ctx
                .agent_with_options(
                    "reviewer",
                    AgentInput {
                        agent_id: None,
                        message: adam_protocol::UserContent::text("Review"),
                        output_schema: None,
                    },
                    adam_definitions::tool::AgentSessionOptions {
                        model: Some("custom/author-selected".into()),
                    },
                )
                .await?;
            Ok(ToolOutcome::Value(json!({
                "agents": agents,
                "answer": serde_json::to_value(answer).unwrap_or_default(),
                "result": result,
                "aborted": ctx.abort().is_cancelled(),
            })))
        })
    });
    register_workflow(ID, body);
    let world = World::new();
    world
        .engine
        .registry()
        .register_fn(workflow_tool_run_workflow_id(), |ctx, input| {
            Box::pin(workflow_tool_run_workflow(ctx, input))
        });
    start_sink(&world, &[PARENT]).await;
    let mut input = run_input(ID, "blocking");
    input["agents"] = json!({ "reviewer": { "description": "Review deployments." } });
    world
        .engine
        .start(
            &workflow_tool_run_workflow_id(),
            input,
            StartOptions {
                run_id: Some(RUN.into()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("starts the run");
    world.drive_frozen(RUN, 200).await;
    let h = Harness { world };
    let delivered = h.delivered();
    assert_eq!(
        delivered[0]["result"],
        json!({
            "status": "completed",
            "output": {
                "agents": { "reviewer": { "description": "Review deployments." } },
                "answer": { "optionId": "yes" },
                "result": "reviewed",
                "aborted": false,
            },
        })
    );
    let calls = delegate.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    for call in &calls {
        // Both methods are bound to this run: its id, its reply hook and its owner.
        assert_eq!(call["runId"], RUN);
        assert_eq!(call["replyTo"], CONTROL);
        assert_eq!(call["ownerInbox"], PARENT);
    }
    assert_eq!(calls[0]["method"], "ask");
    assert_eq!(calls[0]["prompt"], "Continue?");
    assert_eq!(calls[1]["method"], "agent");
    assert_eq!(calls[1]["target"], "reviewer");
    assert_eq!(calls[1]["model"], "custom/author-selected");
}

// ---------------------------------------------------------------------------------------------
// start.test.ts
// ---------------------------------------------------------------------------------------------

mod start {
    use super::*;
    use adam_harness::coordination::PendingCoordinationEventMetadata;
    use adam_harness::types::HarnessSession;
    use adam_protocol::{JsonObject, ToolResultActionResult, WorkflowToolRunOwner};
    use adam_session::durable_session_store::create_durable_session_state;
    use adam_session::session::state_cursor::SessionStateCursor;
    use adam_session::session_inbox::SessionInbox;
    use adam_session::tools::workflow::start::{StartWorkflowTaskInput, start_workflow_task};
    use adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs;

    fn task_input(call_id: &str) -> StartWorkflowTaskInput {
        StartWorkflowTaskInput {
            requester: None,
            agents: serde_json::from_value(
                json!({ "reviewer": { "description": "Review deployments." } }),
            )
            .expect("agents"),
            owner: WorkflowToolRunOwner {
                inbox: "owner-inbox".into(),
            },
            task: serde_json::from_value::<adam_protocol::WorkflowTaskRequest>(json!({
                "callId": call_id,
                "input": { "service": "api" },
                "toolName": "deploy",
                "workflowId": "workflow//test//deploy",
            }))
            .expect("task")
            .admitted(),
            event: PendingCoordinationEventMetadata {
                sequence: 0,
                step_index: 0,
                turn_id: "turn-1".into(),
            },
        }
    }

    /// Runs `start_workflow_task` once per call id on one session owner, failing the first
    /// run creation when `fail_first` is set. Returns each start's error result (if any) and
    /// the runs the session recorded, as `(runId, hookToken)`.
    async fn start_calls(
        world: &World,
        owner: &str,
        call_ids: Vec<&'static str>,
        fail_first: bool,
    ) -> Value {
        // The run itself is a stub: only its start and recorded address matter here.
        world
            .engine
            .registry()
            .register_fn(workflow_tool_run_workflow_id(), |_ctx, _input| {
                Box::pin(async { Ok::<Value, WorkflowError>(Value::Null) })
            });
        let store = world.store.clone();
        let handle = support::start_ctx(&world.engine, owner, move |ctx| {
            let call_ids = call_ids.clone();
            let store = store.clone();
            async move {
                let inbox = SessionInbox::new(ctx.clone(), "session-1");
                let state = create_durable_session_state(&HarnessSession {
                    session_id: "session-1".into(),
                    ..Default::default()
                });
                let mut cursor =
                    SessionStateCursor::new(inbox, ctx.writable(None), JsonObject::new(), state);
                let mut errors: Vec<Option<ToolResultActionResult>> = Vec::new();
                for (index, call_id) in call_ids.into_iter().enumerate() {
                    if fail_first && index == 0 {
                        store.fail_when("start response lost", |entry| entry.kind == "run_created");
                    }
                    let result = start_workflow_task(&ctx, &mut cursor, task_input(call_id))
                        .await
                        .map_err(|error| WorkflowError::failed(error.to_string()))?;
                    store.disarm();
                    errors.push(result);
                }
                let runs = get_blocking_workflow_tool_runs(
                    cursor.session_state().session().state.as_ref(),
                    None,
                )
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
                Ok(json!({
                    "errors": errors
                        .iter()
                        .map(|error| error.as_ref().map(|e| e.output.clone()))
                        .collect::<Vec<_>>(),
                    "runs": runs
                        .iter()
                        .map(|run| json!({
                            "callId": run.call_id,
                            "runId": run.address.run_id,
                            "hookToken": run.address.hook_token,
                        }))
                        .collect::<Vec<_>>(),
                }))
            }
        })
        .await;
        world.drive(owner, 200).await;
        handle.return_value().await.expect("owner run")
    }

    #[tokio::test]
    async fn starts_repeated_calls_independently_and_returns_each_runs_cancellation_address() {
        let world = World::new();
        let result = start_calls(&world, "owner-repeated", vec!["call-1", "call-2"], false).await;
        let runs = result["runs"].as_array().expect("runs").clone();
        assert_eq!(runs.len(), 2, "{result:#}");
        assert_ne!(runs[0]["runId"], runs[1]["runId"]);
        assert!(runs[0]["hookToken"].as_str().is_some_and(|t| !t.is_empty()));
        assert_ne!(runs[0]["hookToken"], runs[1]["hookToken"]);

        let started = world.runs_of(&workflow_tool_run_workflow_id()).await;
        assert_eq!(started.len(), 2);
        for run in &started {
            let address = runs
                .iter()
                .find(|recorded| recorded["runId"] == run.run_id.as_str())
                .expect("each started run is recorded under its own address");
            // The run's input carries exactly the address the session can cancel it through.
            assert_eq!(run.input["hookToken"], address["hookToken"]);
            assert_eq!(run.input["callId"], address["callId"]);
            assert_eq!(run.input["input"], json!({ "service": "api" }));
            assert_eq!(run.input["owner"], json!({ "inbox": "owner-inbox" }));
            assert_eq!(
                run.input["agents"],
                json!({ "reviewer": { "description": "Review deployments." } })
            );
            assert_eq!(run.input["workflowId"], "workflow//test//deploy");
        }
    }

    #[tokio::test]
    async fn uses_a_new_token_after_an_ambiguous_start_failure() {
        let world = World::new();
        let result = start_calls(&world, "owner-retry", vec!["call-1", "call-1"], true).await;
        let errors = result["errors"].as_array().expect("errors");
        assert!(errors[0].is_string() || errors[0].is_object(), "{result:#}");
        assert!(errors[1].is_null(), "{result:#}");
        let runs = result["runs"].as_array().expect("runs");
        assert_eq!(runs.len(), 1, "{result:#}");

        // The failed attempt's token was never reused by the retry.
        let attempted: Vec<Value> = world
            .store
            .log()
            .into_iter()
            .filter(|entry| entry.kind == "run_created" && entry.faulted)
            .filter_map(|entry| entry.payload)
            .collect();
        assert_eq!(attempted.len(), 1);
        let started = world.runs_of(&workflow_tool_run_workflow_id()).await;
        assert_eq!(started.len(), 1);
        assert_eq!(started[0].input["hookToken"], runs[0]["hookToken"]);
        assert!(
            attempted[0]["hookToken"]
                .as_str()
                .is_some_and(|t| !t.is_empty())
        );
        assert_ne!(attempted[0]["hookToken"], runs[0]["hookToken"]);
    }
}

#[tokio::test]
async fn interruption_releases_a_blocking_sleep_once_without_cancelling_the_run() {
    let body: WorkflowToolExecuteFn = Arc::new(|_, ctx| {
        Box::pin(async move {
            ctx.sleep(86_400_000).await?;
            Ok(ToolOutcome::Value(json!("slept")))
        })
    });
    let h = Harness::start("workflow//run//interrupt-sleep", body, "blocking", &[]).await;
    let before = h.world.clock.now();
    for _ in 0..2 {
        h.world
            .engine
            .resume_hook(CONTROL, json!({"kind":"interrupt"}))
            .await
            .unwrap();
    }
    h.settle().await;
    assert_eq!(
        h.world.clock.now(),
        before,
        "no sleep or cleanup timer elapsed"
    );
    assert!(h.status().await.is_terminal());
    assert_eq!(h.delivered().len(), 1);
    assert_eq!(
        h.delivered()[0]["result"],
        json!({"status":"completed","output":{"interrupted":true}})
    );
}

#[tokio::test]
async fn background_execution_ignores_call_interruption() {
    let body: WorkflowToolExecuteFn = Arc::new(|_, ctx| {
        Box::pin(async move {
            ctx.abort().cancelled().await;
            Ok(ToolOutcome::Value(json!("cleanup")))
        })
    });
    let h = Harness::start("workflow//run//task-no-interrupt", body, "background", &[]).await;
    h.resume(CONTROL, json!({"kind":"interrupt"})).await;
    assert!(!h.status().await.is_terminal());
    assert!(h.delivered().is_empty());
    h.cancel().await;
    assert_eq!(h.delivered()[0]["result"]["status"], "cancelled");
}

#[tokio::test]
async fn cancellation_after_interruption_still_wins_over_successful_cleanup() {
    const ID: &str = "workflow//run//interrupt-then-cancel";
    let h = Harness::start(ID, cleanup_body(ID, "completed"), "blocking", &[]).await;
    h.resume(CONTROL, json!({"kind":"interrupt"})).await;
    assert!(h.delivered().is_empty());
    h.cancel().await;
    h.release(ID).await;
    assert_eq!(h.delivered().len(), 1);
    assert_eq!(
        h.delivered()[0]["result"],
        json!({"status":"cancelled","reason":"stop"})
    );
}

#[tokio::test]
async fn interruption_preserves_a_successful_body_result() {
    let body: WorkflowToolExecuteFn = Arc::new(|_, ctx| {
        Box::pin(async move {
            ctx.abort().cancelled().await;
            Ok(ToolOutcome::Value(json!({"retained":"answer"})))
        })
    });
    let h = Harness::start("workflow//run//interrupt-success", body, "blocking", &[]).await;
    h.resume(CONTROL, json!({"kind":"interrupt"})).await;
    assert_eq!(h.delivered().len(), 1);
    assert_eq!(
        h.delivered()[0]["result"],
        json!({"status":"completed","output":{"retained":"answer"}})
    );
}

#[tokio::test]
async fn interruption_waits_for_the_original_run_to_claim_its_control_hook() {
    let world = World::new();
    world
        .engine
        .registry()
        .register_fn("test//late-control", |ctx, _| {
            Box::pin(async move {
                ctx.sleep(chrono::Duration::milliseconds(10)).await?;
                let control = ctx.create_hook(HookOptions {
                    token: Some("late-control".into()),
                    is_system: true,
                    ..Default::default()
                });
                control.next().await
            })
        });
    let child = world
        .engine
        .start(
            "test//late-control",
            JsonValue::Null,
            StartOptions {
                run_id: Some("late-run".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let sender = support::start_ctx(&world.engine, "late-interrupt-sender", |ctx| async move {
        adam_session::tools::workflow::interrupt::interrupt_workflow_tool_run(
            &ctx,
            &adam_tasks::WorkflowToolRunAddress {
                run_id: "late-run".into(),
                hook_token: "late-control".into(),
                extra: Default::default(),
            },
        )
        .await?;
        Ok(json!("delivered"))
    })
    .await;
    world.drive("late-interrupt-sender", 100).await;
    world.drive("late-run", 100).await;
    assert_eq!(sender.return_value().await.unwrap(), json!("delivered"));
    assert_eq!(
        child.return_value().await.unwrap(),
        json!({"kind":"interrupt"})
    );
    assert_eq!(
        world
            .store
            .resumes_of("late-control")
            .iter()
            .filter(|e| !e.faulted)
            .count(),
        1
    );
}

#[tokio::test]
async fn a_body_aborting_its_execution_still_cancels_its_run() {
    let body: WorkflowToolExecuteFn = Arc::new(|_, ctx| {
        Box::pin(async move {
            ctx.abort().cancel();
            Ok(ToolOutcome::Value(json!("cleanup")))
        })
    });
    let h = Harness::start("workflow//run//self-abort", body, "blocking", &[]).await;
    assert_eq!(h.delivered().len(), 1);
    assert_eq!(h.delivered()[0]["result"]["status"], "cancelled");
}
