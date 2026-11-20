//! Registry/projection/admission controls; actual dispatched producers live in integration tests.

use std::collections::BTreeSet;

use adam_harness::turn_tag_state::{
    TokenUsageDelta, accumulate_turn_usage, get_turn_usage_state, set_turn_usage_state,
    take_session_usage_delta,
};
use adam_harness::types::{HarnessSession, SettledTurn, StepResult};
use adam_protocol::{DeliverHookPayload, JsonObject, RunMode, TaskDeliveryPolicy, TurnCaller};
use adam_tasks::workflow_tool_runs::{WorkflowToolRun, register_workflow_tool_run};
use serde_json::json;

use super::HeldCaller;
use crate::session::input_queue::{
    SessionInputQueue, SessionInputSelection, TakeNextOptions, TaskCohorts,
};
use crate::session::turn_step_result::resolve_session_step_result_for_turn;

fn caller(id: &str) -> TurnCaller {
    serde_json::from_value(json!({
        "callId":id,"subagentName":"same-agent", "replyTo":{"kind":"hook","token":id}
    }))
    .unwrap()
}

fn add_task(
    session: HarnessSession,
    id: &str,
    origin: &str,
    outcome: Option<&str>,
) -> HarnessSession {
    let mut run: WorkflowToolRun = serde_json::from_value(json!({
        "callId":id,"toolName":"worker","lifetime":"session",
        "origin":{"turnId":origin,"stepIndex":0},
        "address":{"runId":id,"hookToken":id},
        "task":{"taskId":id,"metadata":{"kind":"fixture","name":id},
        "dispatchContext":{"auth":{"current":null,"initiator":null}}}
    }))
    .unwrap();
    if let WorkflowToolRun::Background(run) = &mut run {
        run.task.outcome = outcome.map(|status| {
            json!({
                "status":status,"lastOutput":{"type":"result","data":id}
            })
        });
    }
    HarnessSession {
        state: register_workflow_tool_run(session.state.as_ref(), run).unwrap(),
        ..session
    }
}

fn usage(session: &HarnessSession, input_tokens: u64) -> HarnessSession {
    let next = accumulate_turn_usage(
        get_turn_usage_state(session.state.as_ref()).as_ref(),
        "fixture-turn",
        Some(&TokenUsageDelta {
            input_tokens: Some(input_tokens),
            ..Default::default()
        }),
    );
    set_turn_usage_state(session, &next)
}

fn project(
    session: HarnessSession,
    opening: &str,
    error: bool,
) -> crate::session::turn_step_types::DurableStepResult {
    resolve_session_step_result_for_turn(
        &StepResult::park(session).with_settled_turn(SettledTurn {
            output: json!("answer"),
            is_error: error.then_some(true),
            usage: None,
            notify_caller: None,
        }),
        JsonObject::new(),
        RunMode::Conversation,
        &JsonObject::new(),
        Some(opening),
        true,
    )
    .unwrap()
}

#[test]
fn two_siblings_and_receipt_spawned_work_keep_the_original_owner_and_unreported_usage() {
    let first = usage(&HarnessSession::default(), 100);
    let (_, reported) = take_session_usage_delta(&first);
    let session = usage(&reported, 150);
    let session = add_task(session, "older", "unrelated-old", None);
    let session = add_task(session, "sibling-a", "opening-a", None);
    let session = add_task(session, "sibling-b", "opening-a", None);
    let first = project(session, "opening-a", false);
    assert_eq!(first.settled().unwrap().notify_caller, Some(false));
    assert!(first.settled().unwrap().usage.is_none());

    let mut held = HeldCaller::new(caller("A"), "opening-a".into());
    let mut session = HarnessSession {
        state: first.fields.session_state.session_state().cloned(),
        ..Default::default()
    };
    session.state = Some(held.write(session.state.as_ref()).unwrap());
    // Actual receipt-turn origin differs from the caller's original opening turn.
    held.contributing_turn_ids.insert("receipt-b".into());
    session.state = Some(held.write(session.state.as_ref()).unwrap());
    let session = add_task(session, "sibling-a", "opening-a", Some("completed"));
    let session = add_task(session, "receipt-child", "receipt-b", None);
    let second = project(session, "receipt-b", false);
    assert_eq!(second.settled().unwrap().notify_caller, Some(false));
    let mut session = HarnessSession {
        state: second.fields.session_state.session_state().cloned(),
        ..Default::default()
    };
    session = add_task(session, "sibling-b", "opening-a", Some("completed"));
    let third = project(session, "receipt-c", false);
    assert_eq!(third.settled().unwrap().notify_caller, Some(false));
    let session = HarnessSession {
        state: third.fields.session_state.session_state().cloned(),
        ..Default::default()
    };
    let session = add_task(session, "receipt-child", "receipt-b", Some("completed"));
    let final_result = project(session, "receipt-d", false);
    let settled = final_result.settled().unwrap();
    assert_eq!(settled.notify_caller, Some(true));
    assert_eq!(settled.usage.as_ref().unwrap().input_tokens, 150);
    assert_eq!(
        HeldCaller::read(final_result.fields.session_state.session_state())
            .unwrap()
            .unwrap()
            .caller,
        caller("A")
    );
    let reported = HarnessSession {
        state: final_result.fields.session_state.session_state().cloned(),
        ..Default::default()
    };
    assert_eq!(take_session_usage_delta(&reported).0.input_tokens, 0);
}

#[test]
fn older_unrelated_work_does_not_hold_a_fresh_reply_and_errors_settle_immediately() {
    let session = add_task(HarnessSession::default(), "old", "old-opening", None);
    // Incoming task root is deliberately not a projection input: it cannot attach old work.
    assert_eq!(
        project(session.clone(), "fresh-opening", false)
            .settled()
            .unwrap()
            .notify_caller,
        Some(true)
    );
    assert_eq!(
        project(session, "old-opening", true)
            .settled()
            .unwrap()
            .notify_caller,
        Some(true)
    );
}

fn receipt(task: &str) -> DeliverHookPayload {
    serde_json::from_value(
        json!({"taskDeliveryId":format!("{task}:ready:completed"),"payloads":[]}),
    )
    .unwrap()
}

#[test]
fn held_a_defers_same_agent_different_caller_b_without_cohort_or_coalescing_bypass() {
    for policy in [TaskDeliveryPolicy::Auto, TaskDeliveryPolicy::Cohort] {
        let held = HeldCaller::new(caller("A"), "opening-a".into());
        let owned = BTreeSet::from(["a1:ready:completed".into(), "a2:ready:completed".into()]);
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(receipt("a1"));
        queue.enqueue_delivery(DeliverHookPayload {
            caller: Some(caller("B")),
            ..Default::default()
        });
        queue.enqueue_delivery(receipt("old"));
        queue.enqueue_delivery(receipt("a2"));
        let cohorts = TaskCohorts::from([
            ("a1".into(), "cohort-a".into()),
            ("a2".into(), "cohort-a".into()),
        ]);
        let options = TakeNextOptions {
            task_delivery_policy: Some(policy),
            ..Default::default()
        };
        let Some(SessionInputSelection::Turn(selection)) = queue
            .take_next_for_held_caller(&cohorts, &options, Some(&held), &owned)
            .unwrap()
        else {
            panic!("A receipts remain live")
        };
        assert!(selection.delivery.caller.is_none());
        assert!(!selection.sequences.contains(&1));
        assert!(!selection.sequences.contains(&2));
        assert_eq!(queue.pending_count(), 2);
        assert!(!queue.has_activity_for_held_caller(&held, &owned));
        assert!(
            queue
                .take_next_for_held_caller(&cohorts, &options, Some(&held), &owned)
                .unwrap()
                .is_none()
        );
        // Removing the binding releases B; actual settle/cancel journeys are integration cases.
        let Some(SessionInputSelection::Turn(selection)) = queue
            .take_next_for_held_caller(&cohorts, &options, None, &owned)
            .unwrap()
        else {
            panic!("B released")
        };
        assert_eq!(selection.delivery.caller, Some(caller("B")));
    }
}

#[test]
fn held_binding_roundtrips_and_legacy_state_remains_absent() {
    assert!(HeldCaller::read(None).unwrap().is_none());
    let held = HeldCaller::new(caller("A"), "opening-a".into());
    let state = held.write(None).unwrap();
    let restored = HeldCaller::read(Some(
        &serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap(),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(restored.caller, caller("A"));
    assert_eq!(
        restored.contributing_turn_ids,
        BTreeSet::from(["opening-a".into()])
    );
    assert!(
        HeldCaller::read(super::clear(Some(&state)).as_ref())
            .unwrap()
            .is_none()
    );
}

#[test]
fn exact_recorded_receipts_reject_prefix_aliases_foreign_roots_and_caller_shortcuts() {
    let held = HeldCaller::new(caller("A"), "opening-a".into());
    let session = add_task(
        HarnessSession::default(),
        "task",
        "opening-a",
        Some("completed"),
    );
    let session = add_task(session, "task:foreign", "older", Some("completed"));
    let session = add_task(session, "task:owned", "opening-a", Some("completed"));
    let session = add_task(session, "task-working", "opening-a", None);
    let owned = held.owned_deliveries(session.state.as_ref()).unwrap();
    assert!(held.accepts(&receipt("task"), &owned));
    assert!(held.accepts(&receipt("task:owned"), &owned));
    for id in ["task:foreign", "task-working", "task:owned:other"] {
        let mut foreign = receipt(id);
        assert!(!held.accepts(&foreign, &owned));
        foreign.caller = Some(caller("A"));
        assert!(
            !held.accepts(&foreign, &owned),
            "caller identity cannot bless a foreign receipt"
        );
    }
    let mut mixed = receipt("task");
    mixed.task_delivery_ids = Some(vec![
        "task:ready:completed".into(),
        "task:foreign:ready:completed".into(),
    ]);
    assert!(!held.accepts(&mixed, &owned));
    let mut wrong_caller = receipt("task");
    wrong_caller.caller = Some(caller("B"));
    assert!(!held.accepts(&wrong_caller, &owned));
}

#[test]
fn held_cohort_keeps_own_working_sibling_but_excludes_older_work_in_the_same_global_cohort() {
    let held = HeldCaller::new(caller("A"), "opening-a".into());
    let session = add_task(HarnessSession::default(), "older", "old-opening", None);
    let session = add_task(session, "a1", "opening-a", None);
    let session = add_task(session, "a2", "opening-a", None);
    let session = add_task(session, "a1", "opening-a", Some("completed"));
    let global = adam_tasks::get_session_task_cohort_map(session.state.as_ref()).unwrap();
    assert_eq!(global.get("older"), global.get("a1"));
    assert_eq!(global.get("a1"), global.get("a2"));
    let owned_ids = held.owned_task_ids(session.state.as_ref()).unwrap();
    let mut scoped: TaskCohorts = global.into_iter().collect();
    scoped.retain(|id, _| owned_ids.contains(id));
    assert!(
        scoped.contains_key("a2"),
        "working owned sibling must remain a cohort barrier"
    );
    assert!(!scoped.contains_key("older"));
    let mut queue = SessionInputQueue::new();
    queue.enqueue_delivery(receipt("a1"));
    let options = TakeNextOptions {
        task_delivery_policy: Some(TaskDeliveryPolicy::Cohort),
        ..Default::default()
    };
    assert!(
        queue
            .take_next_for_held_caller(
                &scoped,
                &options,
                Some(&held),
                &held.owned_deliveries(session.state.as_ref()).unwrap()
            )
            .unwrap()
            .is_none()
    );
    let session = add_task(session, "a2", "opening-a", Some("completed"));
    queue.enqueue_delivery(receipt("a2"));
    let Some(SessionInputSelection::Turn(selection)) = queue
        .take_next_for_held_caller(
            &scoped,
            &options,
            Some(&held),
            &held.owned_deliveries(session.state.as_ref()).unwrap(),
        )
        .unwrap()
    else {
        panic!("both owned siblings complete even though older task still works")
    };
    assert_eq!(selection.sequences, vec![0, 1]);
    assert!(
        adam_tasks::has_pending_background_workflow_tool_runs(
            session.state.as_ref(),
            Some("old-opening")
        )
        .unwrap()
    );
}

#[test]
fn task_mode_receipt_yield_keeps_usage_unreported_without_a_conversation_caller_binding() {
    let session = usage(&HarnessSession::default(), 100);
    let (_, session) = take_session_usage_delta(&session);
    let session = usage(&session, 150);
    let session = add_task(session, "working", "task-opening", None);
    let result = StepResult::park(session).with_settled_turn(SettledTurn {
        output: json!("partial receipt"),
        is_error: None,
        usage: None,
        notify_caller: None,
    });
    let durable = resolve_session_step_result_for_turn(
        &result,
        JsonObject::new(),
        RunMode::Task,
        &JsonObject::new(),
        Some("later-receipt"),
        true,
    )
    .unwrap();
    assert_eq!(durable.settled().unwrap().notify_caller, Some(false));
    assert!(durable.settled().unwrap().usage.is_none());
    let session = HarnessSession {
        state: durable.fields.session_state.session_state().cloned(),
        ..Default::default()
    };
    assert_eq!(take_session_usage_delta(&session).0.input_tokens, 150);
}
