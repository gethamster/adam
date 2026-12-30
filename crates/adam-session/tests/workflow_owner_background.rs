//! Port of `execution/tools/workflow/workflow-owner-background.test.ts`.
//!
//! eve mocks the owner's collaborators (`raceChannelReads`, `notifyTaskParent`,
//! `resumeHookStep`, `executeWorkflowBody`) and feeds the run scripted channel reads. adam drives
//! the real background owner run (`workflow_tool_run_workflow`) on an in-memory engine instead:
//! task commands are resumed onto the task inbox hook, owner messages onto the run's owner
//! channel, registered workflow bodies stand in for `executeWorkflowBody`, and a sink run holds
//! the parent session's inbox and every acknowledgement hook so the store's `hook_received` log
//! records what was notified and acknowledged, in order.
//!
//! `execution/tools/workflow/owner-channels.test.ts` (**adapted**, no adam
//! counterpart) unit-tests the mocked `raceChannelReads`/`createChannelReader`
//! primitive itself — an eve-internal fair-race-over-async-iterables
//! scheduler used only inside eve's owner-background loop implementation.
//! adam's owner loop has no equivalent standalone primitive to race: it drives
//! the real run on tokio, and this file's tests exercise the resulting
//! ordering and no-starvation guarantees at the integration level instead.
//! eve's 4 titles: "keeps a read that lands between races for the next race
//! to claim", "claims landed reads in array order so progress precedes an
//! outcome", "returns the extra value when it settles before any channel",
//! "rethrows a failed read from the race that would have claimed it".

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "support/mod.rs"]
mod support;

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use adam_definitions::tool::{
    ToolError, ToolOutcome, WebhookOptions, WorkflowToolContext, WorkflowToolExecuteFn,
    WorkflowWebhook,
};
use adam_protocol::inbox::{
    SESSION_INBOX_SESSION_ID_METADATA_KEY, session_command_hook_token, session_inbox_hook_token,
};
use adam_session::tools::registry::register_workflow;
use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;
use adam_session::tools::workflow::workflow_tool_run_workflow;
use adam_workflow::{HookOptions, StartOptions, WorkflowError};
use serde_json::{Value, json};
use support::World;

#[path = "workflow_owner_background/answer_receipts.rs"]
mod answer_receipts;

const OWNER_RUN: &str = "owner-run";
const TASK_TOKEN: &str = "task-token";
const SESSION_ID: &str = "session-1";

/// The release webhook each gated body opened, by workflow id. A body re-runs on every replay,
/// so it re-records its (replay-stable) token each time.
static RELEASE_TOKENS: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Default::default);

fn parent_token() -> String {
    session_inbox_hook_token(&session_command_hook_token(SESSION_ID))
}

fn owner_channel() -> String {
    format!("{TASK_TOKEN}:owner")
}

/// Opens the body's durable release webhook and records its token.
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

/// A body that runs until the task is cancelled (then fails as cancelled) or until the test
/// releases it (then returns `"done"`).
fn gated_body(workflow_id: &'static str) -> WorkflowToolExecuteFn {
    Arc::new(move |_input, ctx| {
        Box::pin(async move {
            let webhook = open_release(workflow_id, &ctx).await?;
            let abort = ctx.abort().clone();
            tokio::select! {
                biased;
                () = abort.cancelled() => Err(ToolError::message("The workflow tool run was cancelled.")),
                released = webhook.next() => released.map(|_| ToolOutcome::Value(json!("done"))),
            }
        })
    })
}

/// A body that ignores its abort and returns `value` only once released: cancelled work still
/// finishing its cleanup.
fn stubborn_body(workflow_id: &'static str, value: Value) -> WorkflowToolExecuteFn {
    Arc::new(move |_input, ctx| {
        let value = value.clone();
        Box::pin(async move {
            let webhook = open_release(workflow_id, &ctx).await?;
            webhook.next().await?;
            Ok(ToolOutcome::Value(value))
        })
    })
}

/// A body that yields `updates` as progress reports and ends with the last one.
fn reporting_body(updates: Vec<&'static str>) -> WorkflowToolExecuteFn {
    Arc::new(move |_input, _ctx| {
        let updates = updates.clone();
        Box::pin(async move {
            let stream = futures::stream::iter(updates.into_iter().map(|update| Ok(json!(update))));
            Ok(ToolOutcome::Stream(Box::pin(stream)))
        })
    })
}

struct Harness {
    world: World,
}

impl Harness {
    /// Starts the parent/ack sink and the owner run for `workflow_id` with a task of `kind`.
    async fn start(workflow_id: &str, body: WorkflowToolExecuteFn, kind: &str) -> Self {
        register_workflow(workflow_id, body);
        let world = World::new();
        world
            .engine
            .registry()
            .register_fn(workflow_tool_run_workflow_id(), |ctx, input| {
                Box::pin(workflow_tool_run_workflow(ctx, input))
            });
        world
            .engine
            .registry()
            .register_fn("test//sink", |ctx, input| {
                Box::pin(async move {
                    let mut hooks = Vec::new();
                    for spec in input["hooks"].as_array().cloned().unwrap_or_default() {
                        let hook = ctx.create_hook(HookOptions {
                            token: spec["token"].as_str().map(str::to_string),
                            metadata: spec.get("metadata").cloned(),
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
        let mut hooks = vec![
            json!({
                "token": parent_token(),
                "metadata": { SESSION_INBOX_SESSION_ID_METADATA_KEY: SESSION_ID },
            }),
            json!({
                "token": session_inbox_hook_token("child-token"),
                "metadata": { SESSION_INBOX_SESSION_ID_METADATA_KEY: "child-session" },
            }),
        ];
        for token in [
            "ack-a",
            "ack-b",
            "ack-late",
            "ack-child",
            "ack-cleanup",
            "ack-request-1",
            "answer-hook",
        ] {
            hooks.push(json!({ "token": token }));
        }
        world
            .engine
            .start(
                "test//sink",
                json!({ "hooks": hooks }),
                StartOptions {
                    run_id: Some("sink".into()),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("starts the sink");
        world.drive("sink", 50).await;
        // The run's own identity is the `from` its body stamps on every owner-channel message
        // (see `from`); the owner drops messages from any other sender.
        let input = json!({
            "agents": {},
            "callId": "tool-call-1",
            "hookToken": TASK_TOKEN,
            "input": { "message": "authorize" },
            "owner": { "inbox": "unused" },
            "session": {
                "auth": { "current": null, "initiator": null },
                "id": SESSION_ID,
                "turn": { "id": "turn-parent", "sequence": 0 },
            },
            "stepIndex": 0,
            "toolName": "approval-worker",
            "workflowId": workflow_id,
            "execution": "background",
            "taskId": "task-1",
            "initialView": {
                "metadata": { "kind": kind, "name": "approval-worker" },
                "status": "working",
                "taskId": "task-1",
            },
        });
        world
            .engine
            .start(
                &workflow_tool_run_workflow_id(),
                input,
                StartOptions {
                    run_id: Some(OWNER_RUN.into()),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("starts the owner");
        let harness = Harness { world };
        harness.settle().await;
        harness
    }

    async fn settle(&self) {
        self.world.drive_frozen(OWNER_RUN, 200).await;
    }

    async fn command(&self, command: Value) {
        self.resume(
            TASK_TOKEN,
            json!({ "kind": "task-command", "command": command }),
        )
        .await;
    }

    async fn resume(&self, token: &str, payload: Value) {
        self.world
            .engine
            .resume_hook(token, payload)
            .await
            .expect("resumes the hook");
        self.settle().await;
    }

    /// Resumes `workflow_id`'s release webhook.
    async fn release(&self, workflow_id: &str) {
        let token = RELEASE_TOKENS.lock().unwrap()[workflow_id].clone();
        self.resume(
            &token,
            json!({ "method": "POST", "url": "https://example.com/release" }),
        )
        .await;
    }

    async fn owner_message(&self, message: Value) {
        self.resume(&owner_channel(), message).await;
    }

    /// `taskDeliveryId` of every notification the parent received, in order.
    fn notifications(&self) -> Vec<String> {
        self.world
            .store
            .resumes_of(&parent_token())
            .into_iter()
            .filter(|entry| !entry.faulted)
            .map(|entry| {
                entry.payload.as_ref().expect("a payload")["taskDeliveryId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect()
    }

    fn notification_payloads(&self) -> Vec<Value> {
        self.world
            .store
            .resumes_of(&parent_token())
            .into_iter()
            .filter(|entry| !entry.faulted)
            .filter_map(|entry| entry.payload)
            .collect()
    }

    fn acks(&self, token: &str) -> usize {
        self.world.store.resumes_of(token).len()
    }

    /// Log positions of every resume addressed to `token`.
    fn positions(&self, token: &str) -> Vec<usize> {
        self.world
            .store
            .log()
            .iter()
            .enumerate()
            .filter(|(_, entry)| {
                entry.kind == "hook_received"
                    && entry.token.as_deref() == Some(token)
                    && !entry.faulted
            })
            .map(|(index, _)| index)
            .collect()
    }

    async fn owner_terminal(&self) -> bool {
        self.world
            .engine
            .get_run(OWNER_RUN)
            .status()
            .await
            .is_ok_and(|status| status.is_terminal())
    }
}

/// The owner run's own body reference: messages on its owner channel come from its body.
fn from(run_id: &str) -> Value {
    json!({
        "callId": "tool-call-1",
        "execution": "background",
        "input": { "message": "authorize" },
        "runId": run_id,
        "sequence": 0,
        "stepIndex": 0,
        "taskId": "task-1",
        "toolName": "approval-worker",
        "turnId": "turn-parent",
    })
}

fn authorization_request(attempt_id: &str, completed: bool) -> Value {
    authorization_request_from(attempt_id, completed, OWNER_RUN)
}

fn authorization_request_from(attempt_id: &str, completed: bool, child_session_id: &str) -> Value {
    let mut data = json!({
        "attemptId": attempt_id,
        "name": "github",
        "sequence": 0,
        "stepIndex": 0,
        "turnId": "turn-parent",
    });
    let event = if completed {
        data["outcome"] = json!("authorized");
        json!({ "type": "authorization.completed", "data": data })
    } else {
        data["description"] = json!("Sign in");
        json!({ "type": "authorization.required", "data": data })
    };
    json!({
        "kind": "request",
        "from": from(OWNER_RUN),
        "replyTo": format!("ack-{attempt_id}"),
        "request": {
            "kind": "authorization-request",
            "event": {
                "kind": "subagent-authorization-event",
                "callId": "tool-call-1",
                "childSessionId": child_session_id,
                "subagentName": "approval-worker",
                "event": event,
            },
        },
    })
}

fn agent_request(invocation_id: &str) -> Value {
    json!({
        "kind": "request",
        "from": from(OWNER_RUN),
        "replyTo": "agent-reply",
        "request": {
            "input": { "message": "authorize", "target": "approver" },
            "invocationId": invocation_id,
            "kind": "agent-invoke",
        },
    })
}

fn ready() -> Value {
    json!({ "kind": "ready" })
}

fn cancel() -> Value {
    json!({ "kind": "cancel" })
}

#[tokio::test]
async fn forwards_auth_events_before_acknowledging_them() {
    let h = Harness::start(
        "workflow//owner//forward-auth",
        gated_body("workflow//owner//forward-auth"),
        "tool",
    )
    .await;
    h.command(ready()).await;
    h.owner_message(authorization_request("a", false)).await;
    h.owner_message(authorization_request("b", false)).await;
    h.owner_message(authorization_request("a", true)).await;
    h.owner_message(authorization_request("b", true)).await;

    let notified = h.positions(&parent_token());
    assert_eq!(notified.len(), 4);
    let mut acknowledged: Vec<usize> = h
        .positions("ack-a")
        .into_iter()
        .chain(h.positions("ack-b"))
        .collect();
    acknowledged.sort_unstable();
    assert_eq!(acknowledged.len(), 4);
    for (notified, acknowledged) in notified.iter().zip(&acknowledged) {
        assert!(notified < acknowledged, "{notified} < {acknowledged}");
    }
}

#[tokio::test]
async fn keeps_ordinary_input_answerable_when_authorization_completes_with_the_same_request_id() {
    let h = Harness::start(
        "workflow//owner//same-request-id",
        gated_body("workflow//owner//same-request-id"),
        "tool",
    )
    .await;
    h.command(ready()).await;
    let approval = json!({
        "kind": "request",
        "from": from(OWNER_RUN),
        "replyTo": "answer-hook",
        "request": {
            "kind": "tool-approval",
            "requestId": "request-1",
            "prompt": "Approve deployment?",
            "action": { "kind": "tool-call", "callId": "deploy", "toolName": "deploy", "input": {} },
        },
    });
    h.owner_message(approval).await;
    h.owner_message(authorization_request("request-1", false))
        .await;
    h.owner_message(authorization_request("request-1", true))
        .await;
    h.resume(
        TASK_TOKEN,
        json!({
            "kind": "input-response",
            "childContinuationToken": "answer-hook",
            "taskId": "task-1",
            "inputResponses": [{ "requestId": "request-1", "optionId": "approve" }],
        }),
    )
    .await;

    // Delivered exactly once, to the body's own reply hook.
    let answers = h.world.store.resumes_of("answer-hook");
    assert_eq!(answers.len(), 1);
    assert_eq!(
        answers[0].payload.as_ref().unwrap()["optionId"],
        json!("approve")
    );
}

#[tokio::test]
async fn child_approval_remains_deliverable_after_refusal_and_closes_on_settlement() {
    const ID: &str = "workflow//owner//child-approval-refusal";
    let h = Harness::start(ID, gated_body(ID), "tool").await;
    h.command(ready()).await;
    h.owner_message(json!({
        "kind": "request", "from": from(OWNER_RUN), "replyTo": "child-token",
        "requestOwner": { "callId": "tool-call-1", "childSessionId": "child-session", "turnId": "child-turn" },
        "requestCoordinates": { "turnId": "child-turn", "stepIndex": 1, "sequence": 0 },
        "request": {
            "kind": "tool-approval", "requestId": "approval-1", "prompt": "Approve?",
            "action": { "kind": "tool-call", "callId": "deploy", "toolName": "deploy", "input": {} },
        },
    })).await;
    let answer = |person: &str| {
        json!({
            "kind": "input-response", "childContinuationToken": "child-token", "taskId": "task-1",
            "auth": { "attributes": {}, "authenticator": "test", "principalId": person, "principalType": "user" },
            "inputResponses": [{ "requestId": "approval-1", "optionId": "approve" }],
        })
    };
    h.resume(TASK_TOKEN, answer("refused-user")).await;
    let mut rejected = authorization_request_from("child", false, "child-session");
    rejected["request"]["event"]["event"] = json!({
        "type": "approval.candidate", "data": {
            "candidateId": "candidate-1", "outcome": "rejected", "requestId": "approval-1",
            "responderPrincipalId": "refused-user", "reason": "Not permitted", "sequence": 0,
            "stepIndex": 1, "turnId": "child-turn",
        },
    });
    h.owner_message(rejected).await;
    let mut foreign = authorization_request_from("child", true, "another-child");
    foreign["request"]["event"]["callId"] = json!("another-call");
    foreign["request"]["event"]["event"] = json!({
        "type": "approval.settled", "data": { "outcome": "approved", "requestId": "approval-1",
            "responderPrincipalId": "other-user", "sequence": 0, "stepIndex": 2, "turnId": "child-turn" },
    });
    h.owner_message(foreign).await;
    h.resume(TASK_TOKEN, answer("permitted-user")).await;
    let child_token = session_inbox_hook_token("child-token");
    let forwarded = h.world.store.resumes_of(&child_token);
    assert_eq!(
        forwarded.len(),
        2,
        "refusal leaves the approval outstanding"
    );
    let payloads: Vec<_> = forwarded
        .iter()
        .map(|entry| entry.payload.as_ref().unwrap())
        .collect();
    assert_eq!(payloads[0]["auth"]["principalId"], "refused-user");
    assert_eq!(payloads[1]["auth"]["principalId"], "permitted-user");
    assert_ne!(
        payloads[0]["taskDeliveryId"], payloads[1]["taskDeliveryId"],
        "another person's answer must not dedupe against the rejected answer"
    );
    for payload in &payloads {
        assert_eq!(
            payload["payload"]["inputResponses"][0]["requestId"],
            "approval-1"
        );
    }
    let mut settled = authorization_request_from("child", true, "child-session");
    settled["request"]["event"]["event"] = json!({
        "type": "approval.settled", "data": {
            "outcome": "approved", "requestId": "approval-1", "responderPrincipalId": "permitted-user",
            "sequence": 0, "stepIndex": 2, "turnId": "child-turn",
        },
    });
    h.owner_message(settled).await;
    h.resume(TASK_TOKEN, answer("late-user")).await;
    assert_eq!(
        h.world.store.resumes_of(&child_token).len(),
        2,
        "the child settlement ends the task's approval route"
    );
    h.release(ID).await;
    assert!(h.owner_terminal().await);
}

#[tokio::test]
async fn acknowledges_discarded_authorization_prompts_after_cancellation() {
    const ID: &str = "workflow//owner//discarded";
    let h = Harness::start(ID, stubborn_body(ID, json!("late")), "tool").await;
    h.command(ready()).await;
    h.command(cancel()).await;
    h.owner_message(authorization_request("late", false)).await;
    // Not forwarded (the task is already cancelled), but acknowledged.
    assert!(h.notifications().is_empty());
    assert_eq!(h.acks("ack-late"), 1);
    h.release(ID).await;
    assert_eq!(
        h.notifications(),
        vec!["task-1:ready:cancelled".to_string()]
    );
}

#[tokio::test]
async fn forwards_child_agent_auth_without_treating_it_as_the_workflows_own_request() {
    let h = Harness::start(
        "workflow//owner//child-auth",
        gated_body("workflow//owner//child-auth"),
        "tool",
    )
    .await;
    h.command(ready()).await;
    h.owner_message(authorization_request_from("child", false, "child-session"))
        .await;

    assert_eq!(h.notifications().len(), 1);
    assert_eq!(h.acks("ack-child"), 0);
}

#[tokio::test]
async fn does_not_acknowledge_auth_after_failed_forwarding() {
    let h = Harness::start(
        "workflow//owner//failed-forward",
        gated_body("workflow//owner//failed-forward"),
        "tool",
    )
    .await;
    h.command(ready()).await;
    let parent = parent_token();
    h.world.store.fail_when("failed forwarding", move |entry| {
        entry.kind == "hook_received" && entry.token.as_deref() == Some(parent.as_str())
    });
    h.owner_message(authorization_request("a", false)).await;
    assert_eq!(h.acks("ack-a"), 0);
}

#[tokio::test]
async fn forwards_admitted_agent_requests_through_the_tasks_owner_channel() {
    let h = Harness::start(
        "workflow//owner//agent-request",
        gated_body("workflow//owner//agent-request"),
        "tool",
    )
    .await;
    h.command(ready()).await;
    h.owner_message(agent_request("tool-call-1:approver:2"))
        .await;
    assert_eq!(
        h.notifications(),
        vec![format!("task-1:agent:{OWNER_RUN}:tool-call-1:approver:2")]
    );
}

#[tokio::test]
async fn waits_for_agent_settlement_delivery_before_publishing_task_completion() {
    const ID: &str = "workflow//owner//settlement";
    let h = Harness::start(ID, gated_body(ID), "tool").await;
    h.command(ready()).await;
    h.owner_message(json!({
        "kind": "request",
        "from": from(OWNER_RUN),
        "replyTo": "agent-reply",
        "request": {
            "kind": "agent-settled",
            "result": {
                "callId": "nested",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "parked",
                    "result": { "kind": "succeeded", "output": "done" },
                    "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 2, "outputTokens": 3 },
                },
                "output": "done",
                "subagentName": "research",
            },
        },
    }))
    .await;
    assert_eq!(h.notifications().len(), 1);
    h.release(ID).await;
    assert_eq!(
        h.notifications(),
        vec![
            format!("task-1:agent:{OWNER_RUN}:nested:settled"),
            "task-1:ready:completed".to_string(),
        ]
    );
}

#[tokio::test]
async fn does_not_execute_a_workflow_body_before_task_admission() {
    let h = Harness::start(
        "workflow//owner//before-admission",
        gated_body("workflow//owner//before-admission"),
        "tool",
    )
    .await;
    // The body never ran (it would have opened its release webhook), and nothing reached the
    // parent.
    assert!(h.notifications().is_empty());
    assert!(!h.owner_terminal().await);
    assert!(
        !RELEASE_TOKENS
            .lock()
            .unwrap()
            .contains_key("workflow//owner//before-admission")
    );
    h.command(ready()).await;
    assert!(
        RELEASE_TOKENS
            .lock()
            .unwrap()
            .contains_key("workflow//owner//before-admission")
    );
}

/// `it.each(["ready", "reject-dispatch"])("does not start pre-admission cancelled work after %s")`.
#[tokio::test]
async fn does_not_start_pre_admission_cancelled_work_after_ready_or_reject_dispatch() {
    for (index, admission) in [
        ready(),
        json!({ "kind": "reject-dispatch", "data": "step failed" }),
    ]
    .into_iter()
    .enumerate()
    {
        let id: &'static str = if index == 0 {
            "workflow//owner//pre-cancel-ready"
        } else {
            "workflow//owner//pre-cancel-reject"
        };
        let h = Harness::start(id, reporting_body(vec!["must not run"]), "subagent").await;
        h.command(cancel()).await;
        assert!(!h.owner_terminal().await, "a pre-admission cancel waits");
        h.command(admission).await;
        assert!(h.owner_terminal().await);
        // The body never ran (its report would have been forwarded for a subagent task).
        if index == 0 {
            assert_eq!(
                h.notifications(),
                vec!["task-1:ready:cancelled".to_string()]
            );
        } else {
            assert!(h.notifications().is_empty());
        }
    }
}

#[tokio::test]
async fn starts_the_workflow_body_only_after_ready() {
    let h = Harness::start(
        "workflow//owner//after-ready",
        reporting_body(vec!["progress"]),
        "subagent",
    )
    .await;
    assert!(h.notifications().is_empty());
    h.command(ready()).await;
    assert!(h.owner_terminal().await);
    assert_eq!(h.notifications().len(), 2);
}

/// `it.each(["tool", "subagent"])("consumes %s progress and only forwards subagent updates")`.
#[tokio::test]
async fn consumes_tool_and_subagent_progress_and_only_forwards_subagent_updates() {
    for kind in ["tool", "subagent"] {
        let id: &'static str = if kind == "tool" {
            "workflow//owner//progress-tool"
        } else {
            "workflow//owner//progress-subagent"
        };
        let h = Harness::start(id, reporting_body(vec!["progress"]), kind).await;
        h.command(ready()).await;
        let notifications = h.notifications();
        if kind == "subagent" {
            assert_eq!(
                notifications,
                vec![
                    "task-1:update:task-1:0:tool-call-1".to_string(),
                    "task-1:ready:completed".to_string(),
                ]
            );
            let update = &h.notification_payloads()[0];
            assert!(update.to_string().contains("progress"));
        } else {
            assert_eq!(notifications, vec!["task-1:ready:completed".to_string()]);
        }
    }
}

#[tokio::test]
async fn publishes_cancellation_after_the_workflow_body_observes_its_abort() {
    let h = Harness::start(
        "workflow//owner//observes-abort",
        gated_body("workflow//owner//observes-abort"),
        "tool",
    )
    .await;
    h.command(ready()).await;
    h.command(cancel()).await;
    assert_eq!(
        h.notifications(),
        vec!["task-1:ready:cancelled".to_string()]
    );
}

#[tokio::test]
async fn ignores_duplicate_admission_commands_while_cancelled_work_finishes_cleanup() {
    const ID: &str = "workflow//owner//duplicate-admission";
    let h = Harness::start(ID, stubborn_body(ID, json!("cleanup")), "tool").await;
    h.command(ready()).await;
    h.command(cancel()).await;
    h.command(ready()).await;
    h.command(json!({ "kind": "reject-dispatch", "data": "late rejection" }))
        .await;
    h.owner_message(authorization_request("cleanup", true))
        .await;
    assert!(!h.owner_terminal().await);
    h.release(ID).await;

    assert!(h.owner_terminal().await);
    assert_eq!(h.acks("ack-cleanup"), 1);
    let notifications = h.notifications();
    assert_eq!(notifications.len(), 2);
    assert_eq!(notifications[1], "task-1:ready:cancelled");
    let acknowledged = h.positions("ack-cleanup")[0];
    let completed = h.positions(&parent_token())[1];
    assert!(acknowledged < completed);
}

#[tokio::test]
async fn keeps_explicit_cancellation_final_when_the_invocation_completes_late() {
    const ID: &str = "workflow//owner//late-success";
    let h = Harness::start(ID, stubborn_body(ID, json!("late success")), "tool").await;
    h.command(ready()).await;
    h.command(cancel()).await;
    h.release(ID).await;
    assert_eq!(
        h.notifications(),
        vec!["task-1:ready:cancelled".to_string()]
    );
}

/// adam addition (eve's `cleanupDeadline` in `workflow.ts`): cancelled work that never finishes
/// its cleanup gets the cleanup window of durable time, then the run settles as cancelled
/// instead of waiting on the body forever.
#[tokio::test]
async fn settles_cancelled_work_that_never_finishes_cleanup_once_the_cleanup_window_elapses() {
    const ID: &str = "workflow//owner//never-cleans-up";
    let h = Harness::start(ID, stubborn_body(ID, json!("never")), "tool").await;
    h.command(ready()).await;
    h.command(cancel()).await;
    assert!(!h.owner_terminal().await);

    // Let durable time pass: the cleanup deadline fires without the body being released.
    h.world.drive(OWNER_RUN, 200).await;

    assert!(h.owner_terminal().await);
    assert_eq!(
        h.notifications(),
        vec!["task-1:ready:cancelled".to_string()]
    );
}

#[tokio::test]
async fn drains_background_yields_before_delivering_the_return_value_without_progress_notifications()
 {
    let h = Harness::start(
        "workflow//owner//drain",
        reporting_body(vec!["Review the export", "done"]),
        "tool",
    )
    .await;
    h.command(ready()).await;
    assert_eq!(
        h.notifications(),
        vec!["task-1:ready:completed".to_string()]
    );
    let payload = h.notification_payloads()[0].to_string();
    assert!(payload.contains("\"done\""), "{payload}");
}

/// `execution/tools/workflow/workflow.test.ts`: "applies cancellation buffered during the last
/// report delivery before publishing completion". The body's last report and a cancel command
/// land together; the buffered cancel must be applied before the completed outcome is published.
#[tokio::test]
async fn applies_cancellation_buffered_during_the_last_report_delivery_before_publishing_completion()
 {
    const ID: &str = "workflow//owner//buffered-cancel";
    let body: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move {
            let webhook = open_release(ID, &ctx).await?;
            webhook.next().await?;
            let stream = futures::stream::iter([Ok(json!("finished"))]);
            Ok(ToolOutcome::Stream(Box::pin(stream)))
        })
    });
    let h = Harness::start(ID, body, "subagent").await;
    h.command(ready()).await;
    let release = RELEASE_TOKENS.lock().unwrap()[ID].clone();
    h.world
        .engine
        .resume_hook(
            &release,
            json!({ "method": "POST", "url": "https://example.com/release" }),
        )
        .await
        .expect("releases the body");
    h.world
        .engine
        .resume_hook(
            TASK_TOKEN,
            json!({ "kind": "task-command", "command": cancel() }),
        )
        .await
        .expect("buffers the cancel");
    h.settle().await;
    assert!(h.owner_terminal().await);
    let notifications = h.notifications();
    assert_eq!(
        notifications.last().map(String::as_str),
        Some("task-1:ready:cancelled"),
        "{notifications:?}"
    );
    assert!(
        !notifications.iter().any(|id| id.ends_with(":completed")),
        "{notifications:?}"
    );
}
