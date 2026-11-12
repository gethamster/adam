//! Port of eve's `execution/tools/subagent/invoke-step.test.ts`.
//!
//! eve's `dispatchAgentInvocation` prepares its own plan (`prepareOwnerAgentInvocation`, mocked
//! in the test); adam's [`dispatch_agent_invocation`] takes the planned entry, and the task
//! admission eve does inside `dispatchTaskAgentInvocationStep` (creator-context overlay, activity
//! work identity, not-admitted checks) is [`admit_task_agent_invocation`], which the owner runs
//! before planning. Local delivery goes through a recording child runtime instead of the mocked
//! `dispatchToClaimedAgentAddress`; fresh starts go through the `start` seam eve mocks as
//! `startSubagent`.

use std::sync::{Arc, Mutex};

use adam_context::ContextContainer;
use adam_context::keys::{ACTIVITY_OBSERVER_KEY, AUTH_KEY};
use adam_harness::handles::query::read_agent_handles;
use adam_harness::types::HarnessSession;
use adam_protocol::{
    ActivityObserverConfig, JsonObject, JsonValue, RuntimeAgentDispatchRequest, SessionCommand,
    SubagentChildResult, TurnReplyTo,
};
use serde_json::json;

use super::*;
use crate::handle_dispatch::DispatchOutcome;
use crate::test_support::{RecordingRuntimes, bundle_with};
use crate::tools::invoke_preparation::OwnerAgentDispatchPlanEntry;
use crate::tools::start::SubagentStartTarget;

fn action() -> RuntimeAgentDispatchRequest {
    serde_json::from_value(json!({
        "callId": "call-1",
        "description": "Research",
        "input": { "message": "Find it" },
        "kind": "subagent-call",
        "name": "research",
        "nodeId": "subagents/research",
        "subagentName": "research",
    }))
    .unwrap()
}

fn auth(principal_id: &str) -> JsonValue {
    json!({
        "attributes": {},
        "authenticator": "test-idp",
        "principalId": principal_id,
        "principalType": "user",
    })
}

fn identity(id: &str) -> JsonValue {
    json!({ "id": id, "name": "research", "nodeId": "subagents/research" })
}

fn local_address() -> JsonValue {
    json!({ "continuationToken": "child", "kind": "agent/local", "sessionId": "child" })
}

fn available() -> JsonValue {
    json!({ "address": local_address(), "identity": identity("agent-1"), "phase": "available" })
}

fn claimed(owner_id: &str, operation_id: &str) -> JsonValue {
    json!({
        "address": local_address(),
        "callId": "call-1",
        "identity": identity("agent-1"),
        "operationId": operation_id,
        "ownerId": owner_id,
        "phase": "claimed",
    })
}

/// eve's `registerWorkflowToolRun(session, { … task })` entry.
fn task_run(task: JsonValue) -> JsonValue {
    json!({
        "callId": "task-1",
        "toolName": "research",
        "lifetime": "session",
        "origin": { "turnId": "turn-1", "stepIndex": 0 },
        "address": { "runId": "task-run", "hookToken": "task-token" },
        "task": task,
    })
}

fn session(handles: Vec<JsonValue>, runs: Vec<JsonValue>) -> HarnessSession {
    let mut state = json!({ "eve.agent.handles": { "handles": handles } });
    if !runs.is_empty() {
        state["eve.workflowTool"] = json!({ "version": 3, "runs": runs });
    }
    HarnessSession {
        continuation_token: "parent-token".into(),
        session_id: "parent".into(),
        state: state.as_object().cloned(),
        ..Default::default()
    }
}

fn handles(session: &HarnessSession) -> Vec<JsonValue> {
    read_agent_handles(session.state.as_ref())
        .iter()
        .map(|handle| serde_json::to_value(handle).unwrap())
        .collect()
}

fn resume() -> OwnerAgentDispatchPlanEntry {
    OwnerAgentDispatchPlanEntry::Resume {
        action: action(),
        agent_id: "agent-1".into(),
        dynamic_remote_agent: None,
    }
}

fn resume_with_call_id(call_id: &str) -> OwnerAgentDispatchPlanEntry {
    OwnerAgentDispatchPlanEntry::Resume {
        action: serde_json::from_value(json!({
            "callId": call_id,
            "description": "Research",
            "input": { "message": "Find it" },
            "kind": "subagent-call",
            "name": "research",
            "nodeId": "subagents/research",
            "subagentName": "research",
        }))
        .unwrap(),
        agent_id: "agent-1".into(),
        dynamic_remote_agent: None,
    }
}

fn start_local() -> OwnerAgentDispatchPlanEntry {
    OwnerAgentDispatchPlanEntry::Start {
        target: SubagentStartTarget::Local {
            action: action(),
            dynamic_subagent_agent_config: None,
            source: crate::tool::SubagentInputSource::Runtime {
                output_schema: None,
            },
        },
    }
}

fn observer(work_identity: Option<JsonValue>) -> ActivityObserverConfig {
    let mut value = json!({ "sink": { "url": "https://parent.example/activity", "version": 1 } });
    if let Some(identity) = work_identity {
        value["workIdentity"] = identity;
    }
    serde_json::from_value(value).unwrap()
}

fn task_work() -> JsonValue {
    json!({
        "callId": "task-call",
        "id": "work:task",
        "kind": "task",
        "name": "research",
        "parentId": "work:root",
        "rootSessionId": "root-session",
        "rootTurnId": "root-turn",
    })
}

/// The recorded local deliveries and the fresh-start sessions the `start` seam saw.
struct Dispatch {
    runtimes: RecordingRuntimes,
    started: Arc<Mutex<Vec<HarnessSession>>>,
}

impl Dispatch {
    fn new() -> Self {
        Self {
            runtimes: RecordingRuntimes::new("unused", None),
            started: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn sent(&self) -> Vec<(String, SessionCommand)> {
        self.runtimes.runtime.sent.lock().unwrap().clone()
    }

    #[allow(clippy::too_many_arguments)]
    async fn run(
        &self,
        entry: OwnerAgentDispatchPlanEntry,
        session: HarnessSession,
        ctx: &ContextContainer,
        owner_id: &str,
        reply_to: &str,
        task_id: Option<&str>,
        activity_work_identity: Option<adam_protocol::activity::ActivityWorkIdentityV1>,
    ) -> AgentInvocationDispatchResult {
        let bundle = bundle_with(None, None, Default::default()).await;
        let http = crate::http::testing::FakeRemoteHttp::constant(500, "");
        let started = self.started.clone();
        dispatch_agent_invocation(DispatchAgentInvocation {
            local_allowance: None,
            activity_work_identity,
            bundle: &bundle,
            ctx,
            callback_base_url: Some("https://parent.example"),
            entry,
            owner_id,
            reply_to,
            session,
            session_id: "parent",
            turn_id: "turn-1",
            sequence: 1,
            task_id: task_id.map(str::to_string),
            local_runtime: self.runtimes.runtime.clone(),
            http: &http,
            dynamic_credentials: None,
            start: Box::new(move |target, current_session, _mint| {
                let started = started.clone();
                Box::pin(async move {
                    started.lock().unwrap().push(current_session.clone());
                    DispatchOutcome::Called {
                        address: serde_json::from_value(local_address()).unwrap(),
                        call_id: crate::tool::read_dispatch_action(target.action())
                            .0
                            .to_string(),
                        name: "research".into(),
                        session: current_session,
                        tool_name: "research".into(),
                    }
                })
            }),
        })
        .await
    }
}

fn dispatched(result: AgentInvocationDispatchResult) -> (String, HarnessSession) {
    match result {
        AgentInvocationDispatchResult::Dispatched {
            agent_id, session, ..
        } => (agent_id, session),
        other => panic!("expected a dispatch, got {other:?}"),
    }
}

fn sent_caller(command: &SessionCommand) -> adam_protocol::TurnCaller {
    match command {
        SessionCommand::Send(send) => send.caller.clone().expect("a caller"),
        other => panic!("expected a send, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// owner agent invocation dispatch
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn resumes_an_addressed_agent_through_its_owning_task() {
    let dispatch = Dispatch::new();
    let result = dispatch
        .run(
            resume(),
            session(vec![available()], vec![]),
            &ContextContainer::new(),
            "task-1",
            "agent-reply",
            Some("task-1"),
            None,
        )
        .await;
    let (agent_id, session) = dispatched(result);
    assert_eq!(agent_id, "agent-1");
    let handles = handles(&session);
    assert_eq!(handles.len(), 1);
    assert_eq!(handles[0]["identity"], identity("agent-1"));
    assert_eq!(handles[0]["phase"], "claimed");
    assert_eq!(handles[0]["ownerId"], "task-1");

    let sent = dispatch.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "child");
    let caller = sent_caller(&sent[0].1);
    assert_eq!(
        caller.reply_to,
        TurnReplyTo::Hook {
            token: "agent-reply".into()
        }
    );
    assert_eq!(caller.task_id.as_deref(), Some("task-1"));
}

#[tokio::test]
async fn reuses_a_continuation_claim_admitted_before_the_workflow_body_starts() {
    let dispatch = Dispatch::new();
    let admitted = claimed("task-1", "admission-operation");
    let result = dispatch
        .run(
            resume(),
            session(vec![admitted.clone()], vec![]),
            &ContextContainer::new(),
            "task-1",
            "agent-reply",
            Some("task-1"),
            None,
        )
        .await;
    let (_, session) = dispatched(result);
    // The admitted claim is delivered to as-is; no second claim is minted.
    assert_eq!(handles(&session), vec![admitted]);
    assert_eq!(dispatch.sent().len(), 1);
}

#[tokio::test]
async fn reuses_one_handle_across_blocking_invocations_with_the_same_agent_id() {
    let dispatch = Dispatch::new();
    let first = dispatch
        .run(
            resume(),
            session(vec![available()], vec![]),
            &ContextContainer::new(),
            "workflow-run-1",
            "first-reply",
            None,
            None,
        )
        .await;
    let (_, first_session) = dispatched(first);
    let first_handles = handles(&first_session);
    assert_eq!(first_handles[0]["identity"]["id"], "agent-1");
    assert_eq!(first_handles[0]["ownerId"], "workflow-run-1");
    assert_eq!(first_handles[0]["phase"], "claimed");

    // The first invocation settled and released its claim; the second reuses the same handle.
    let second = dispatch
        .run(
            resume(),
            session(vec![available()], vec![]),
            &ContextContainer::new(),
            "workflow-run-1",
            "second-reply",
            None,
            None,
        )
        .await;
    let (agent_id, _) = dispatched(second);
    assert_eq!(agent_id, "agent-1");
    let sent = dispatch.sent();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|(session_id, _)| session_id == "child"));
}

/// eve: "settles each invocation once and ignores an old result after the handle is reused".
/// Drives two full dispatch/settle cycles against the same reusable handle: each cycle's
/// invocation gets its own `callId`, the handle returns to `available` on a parked settlement so
/// the next cycle claims the same underlying handle, a stale settlement replayed against the
/// reused claim never applies, and session usage accumulates across both cycles.
#[tokio::test]
async fn settles_each_invocation_once_and_ignores_a_stale_result_after_the_handle_is_reused() {
    let dispatch = Dispatch::new();
    let mut session_state = session(vec![available()], vec![]);
    let mut previous: Option<(String, SubagentChildResult)> = None;

    for (index, message) in ["first", "second"].into_iter().enumerate() {
        let call_id = format!("workflow-call:{index}");
        let dispatched_result = dispatch
            .run(
                resume_with_call_id(&call_id),
                session_state.clone(),
                &ContextContainer::new(),
                "workflow-run-1",
                &format!("reply-{index}"),
                None,
                None,
            )
            .await;
        let (agent_id, dispatched_session) = dispatched(dispatched_result);
        assert_eq!(agent_id, "agent-1");
        let claimed_handles = handles(&dispatched_session);
        assert_eq!(
            claimed_handles.len(),
            1,
            "the handle is reused, not duplicated"
        );
        assert_eq!(claimed_handles[0]["identity"]["id"], "agent-1");
        assert_eq!(claimed_handles[0]["ownerId"], "workflow-run-1");
        assert_eq!(claimed_handles[0]["phase"], "claimed");

        if let Some((stale_call_id, stale_result)) = previous.clone() {
            let stale = settle_task_agent_invocation(
                "workflow-run-1",
                &stale_result,
                &dispatched_session,
                None,
                false,
            );
            assert!(
                !stale.settled,
                "a stale settlement for {stale_call_id} must not apply after the handle was reused"
            );
            assert_eq!(stale.session, dispatched_session);
        }

        let result: SubagentChildResult = serde_json::from_value(json!({
            "callId": call_id,
            "kind": "subagent-result",
            "origin": "child",
            "outcome": {
                "kind": "parked",
                "result": { "kind": "succeeded", "output": message },
                "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 2, "outputTokens": 3 },
            },
            "output": message,
            "subagentName": "research",
        }))
        .unwrap();
        let settled = settle_task_agent_invocation(
            "workflow-run-1",
            &result,
            &dispatched_session,
            None,
            false,
        );
        assert!(settled.settled);
        match settled.completion.clone().expect("completion") {
            StreamEventBody::SubagentCompleted(data) => {
                assert_eq!(data.call_id, call_id);
                assert_eq!(data.subagent_name, "research");
                assert_eq!(data.output, message);
            }
            other => panic!("unexpected event {other:?}"),
        }

        // Replaying the same settlement once the handle already released is a no-op.
        let duplicate =
            settle_task_agent_invocation("workflow-run-1", &result, &settled.session, None, false);
        assert!(!duplicate.settled);
        assert_eq!(duplicate.session, settled.session);

        let usage = adam_harness::turn_tag_state::get_session_token_usage(&settled.session);
        assert_eq!(usage.input_tokens, 2 * (index as u64 + 1));
        assert_eq!(usage.output_tokens, 3 * (index as u64 + 1));

        let released = handles(&settled.session);
        assert_eq!(released.len(), 1);
        assert_eq!(released[0]["phase"], "available");
        assert_eq!(released[0]["identity"]["id"], "agent-1");

        previous = Some((call_id, result));
        session_state = settled.session;
    }

    let sent = dispatch.sent();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|(session_id, _)| session_id == "child"));
}

#[tokio::test]
async fn resolves_task_activity_for_dispatch_kind_task_kind_observed() {
    let receiving = json!({
        "eve.auth": auth("receiver-current"),
        "eve.initiatorAuth": auth("receiver-initiator"),
        "eve.sessionDynamicSubagentSelections": { "source": "receiver-session" },
        "eve.turnDynamicSubagentSelections": { "source": "receiver-turn" },
        "eve.test": "preserved",
    });
    let receiving = receiving.as_object().unwrap().clone();
    for (resume_dispatch, task_kind, observed) in [
        (false, "subagent", true),
        (true, "subagent", true),
        (false, "tool", true),
        (true, "tool", true),
        (false, "subagent", false),
        (true, "subagent", false),
    ] {
        let label = format!("resume={resume_dispatch} task={task_kind} observed={observed}");
        let indexed = session(
            vec![available()],
            vec![task_run(json!({
                "activityWorkIdentity": task_work(),
                "dispatchContext": {
                    "auth": { "current": auth("creator-current"), "initiator": auth("session-initiator") },
                    "sessionDynamicSubagentSelections": { "source": "creator-session" },
                    "turnDynamicSubagentSelections": { "source": "creator-turn" },
                },
                "metadata": { "kind": task_kind, "name": "research" },
                "taskId": "task-1",
            }))],
        );
        let admission = admit_task_agent_invocation(&indexed, Some("task-1"), &receiving)
            .unwrap_or_else(|error| panic!("{label}: {error}"));
        let TaskAgentInvocationAdmission::Admitted {
            planning_context: Some(planning_context),
            activity_work_identity,
        } = admission
        else {
            panic!("{label}: expected an admitted task invocation");
        };
        // The invocation plans under the creator's snapshot; everything else is preserved.
        let mut expected_planning = receiving.clone();
        expected_planning.insert("eve.auth".into(), auth("creator-current"));
        expected_planning.insert("eve.initiatorAuth".into(), auth("session-initiator"));
        expected_planning.insert(
            "eve.sessionDynamicSubagentSelections".into(),
            json!({ "source": "creator-session" }),
        );
        expected_planning.insert(
            "eve.turnDynamicSubagentSelections".into(),
            json!({ "source": "creator-turn" }),
        );
        assert_eq!(planning_context, expected_planning, "{label}");

        let parent_observer = observed.then(|| {
            observer(Some(json!({
                "id": "work:root",
                "kind": "root-turn",
                "rootSessionId": "root-session",
                "rootTurnId": "root-turn",
            })))
        });
        let task_observer =
            (observed && task_kind == "subagent").then(|| observer(Some(task_work())));
        assert_eq!(
            task_activity_observer(parent_observer.as_ref(), activity_work_identity.as_ref()),
            task_observer,
            "{label}"
        );

        if resume_dispatch {
            let mut ctx = ContextContainer::new();
            if let Some(parent_observer) = parent_observer {
                ctx.set(&ACTIVITY_OBSERVER_KEY, parent_observer);
            }
            ctx.set(
                &AUTH_KEY,
                Some(serde_json::from_value(auth("creator-current")).unwrap()),
            );
            let dispatch = Dispatch::new();
            dispatched(
                dispatch
                    .run(
                        resume(),
                        indexed.clone(),
                        &ctx,
                        "task-1",
                        "agent-reply",
                        Some("task-1"),
                        activity_work_identity,
                    )
                    .await,
            );
            let sent = dispatch.sent();
            let caller = sent_caller(&sent[0].1);
            assert_eq!(caller.activity_observer, task_observer, "{label}");
            match &sent[0].1 {
                SessionCommand::Send(send) => assert_eq!(
                    send.auth,
                    Some(Some(
                        serde_json::from_value(auth("creator-current")).unwrap()
                    )),
                    "{label}"
                ),
                _ => unreachable!(),
            }
        }
    }
}

#[tokio::test]
async fn uses_an_anonymous_tasks_captured_auth_despite_an_authenticated_receiving_turn() {
    let receiving = json!({
        "eve.auth": auth("receiver-current"),
        "eve.initiatorAuth": auth("receiver-initiator"),
        "eve.sessionDynamicSubagentSelections": { "source": "receiver-session" },
        "eve.turnDynamicSubagentSelections": { "source": "receiver-turn" },
    });
    let indexed = session(
        vec![available()],
        vec![task_run(json!({
            "dispatchContext": { "auth": { "current": null, "initiator": auth("session-initiator") } },
            "metadata": { "kind": "subagent", "name": "research" },
            "taskId": "task-1",
        }))],
    );
    let admission =
        admit_task_agent_invocation(&indexed, Some("task-1"), receiving.as_object().unwrap())
            .unwrap();
    assert_eq!(
        admission,
        TaskAgentInvocationAdmission::Admitted {
            planning_context: json!({
                "eve.auth": null,
                "eve.initiatorAuth": auth("session-initiator"),
            })
            .as_object()
            .cloned(),
            activity_work_identity: None,
        }
    );
}

#[tokio::test]
async fn rejects_missing_creator_context_before_dispatching_with_receiver_authentication() {
    let indexed = session(
        vec![available()],
        vec![task_run(json!({
            "metadata": { "kind": "subagent", "name": "research" },
            "taskId": "task-1",
        }))],
    );
    let receiving: JsonObject = json!({ "eve.auth": auth("receiver-current") })
        .as_object()
        .cloned()
        .unwrap();
    let error = admit_task_agent_invocation(&indexed, Some("task-1"), &receiving).unwrap_err();
    assert!(
        error.contains("Corrupt workflow tool run registry"),
        "{error}"
    );
}

#[tokio::test]
async fn starts_a_fresh_agent_with_task_owned_handle_semantics() {
    let reserved = json!({
        "callId": "call-1",
        "identity": { "id": "agent-receipt", "name": "research", "nodeId": "subagents/research" },
        "operationId": "receipt-operation",
        "phase": "reserved",
        "ownerId": "task-1",
    });
    let dispatch = Dispatch::new();
    let result = dispatch
        .run(
            start_local(),
            session(vec![reserved.clone()], vec![]),
            &ContextContainer::new(),
            "task-1",
            "agent-reply",
            Some("task-1"),
            None,
        )
        .await;
    let (agent_id, session) = dispatched(result);
    assert_eq!(agent_id, "agent-receipt");
    // The start saw the receipt's reservation in the current session.
    let started = dispatch.started.lock().unwrap().clone();
    assert_eq!(started.len(), 1);
    assert_eq!(handles(&started[0]), vec![reserved]);
    let handles = handles(&session);
    assert!(
        handles
            .iter()
            .any(|handle| handle["ownerId"] == "task-1" && handle["phase"] == "claimed"),
        "{handles:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// task-owned agent settlement
// ---------------------------------------------------------------------------------------------

fn child_result(kind: &str, result: JsonValue, output: &str) -> SubagentChildResult {
    serde_json::from_value(json!({
        "callId": "call-1",
        "kind": "subagent-result",
        "origin": "child",
        "outcome": {
            "kind": kind,
            "result": result,
            "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 2, "outputTokens": 1 },
        },
        "output": output,
        "subagentName": "research",
    }))
    .unwrap()
}

#[test]
fn applies_a_kind_child_outcome_under_task_kind_ownership() {
    for kind in ["parked", "terminal"] {
        for task_kind in [None, Some("tool"), Some("subagent")] {
            let label = format!("{kind} under {task_kind:?}");
            let runs = match task_kind {
                None => vec![],
                Some(task_kind) => vec![json!({
                    "callId": "call-1",
                    "toolName": "research",
                    "lifetime": "session",
                    "origin": { "turnId": "turn", "stepIndex": 0 },
                    "address": { "runId": "run", "hookToken": "hook" },
                    "task": {
                        "taskId": "task-1",
                        "metadata": { "kind": task_kind, "name": "research" },
                        "dispatchContext": { "auth": { "current": null, "initiator": null } },
                    },
                })],
            };
            let owner = session(vec![claimed("task-1", "operation-1")], runs);
            let settled = settle_task_agent_invocation(
                "task-1",
                &child_result(
                    kind,
                    json!({ "kind": "succeeded", "output": "done" }),
                    "done",
                ),
                &owner,
                task_kind.map(|_| "task-1"),
                false,
            );
            let expected_completion = (task_kind != Some("subagent")).then(|| {
                json!({
                    "type": "subagent.completed",
                    "data": { "callId": "call-1", "subagentName": "research", "output": "done" },
                })
            });
            assert_eq!(
                settled
                    .completion
                    .as_ref()
                    .map(|event| serde_json::to_value(event).unwrap()),
                expected_completion,
                "{label}"
            );
            let handles = handles(&settled.session);
            if kind == "parked" {
                assert_eq!(handles.len(), 1, "{label}");
                assert_eq!(handles[0]["phase"], "available", "{label}");
            } else {
                assert!(handles.is_empty(), "{label}");
            }
        }
    }
}

#[test]
fn releases_every_remaining_claim_for_a_completed_workflow_run() {
    let released = release_agent_invocation_owner(
        "workflow-run-1",
        &session(vec![claimed("workflow-run-1", "operation-1")], vec![]),
        false,
    );
    assert_eq!(handles(&released), vec![available()]);
}

#[test]
fn parks_every_remaining_claim_for_a_cancelled_workflow_run() {
    let released = release_agent_invocation_owner(
        "workflow-run-1",
        &session(vec![claimed("workflow-run-1", "operation-1")], vec![]),
        true,
    );
    assert_eq!(
        handles(&released),
        vec![json!({
            "address": local_address(),
            "identity": identity("agent-1"),
            "lastStatus": "(cancelled)",
            "phase": "parked",
        })]
    );
}

#[test]
fn keeps_a_cancelled_parked_child_resumable_after_settlement() {
    let settled = settle_task_agent_invocation(
        "workflow-run-1",
        &child_result("parked", json!({ "kind": "cancelled" }), "cancelled"),
        &session(vec![claimed("workflow-run-1", "operation-1")], vec![]),
        None,
        false,
    );
    assert!(settled.completion.is_none());
    assert_eq!(
        handles(&settled.session),
        vec![json!({
            "address": local_address(),
            "identity": identity("agent-1"),
            "lastStatus": "(cancelled)",
            "phase": "parked",
        })]
    );
}
