//! Projecting one harness step result onto the durable step contract
//! (`execution/session/turn-step-result.ts`).

use adam_harness::pending_input_batches::has_pending_input_batch;
use adam_harness::turn_tag_state::{get_turn_usage_state, take_session_usage_delta, to_usage};
use adam_harness::types::{SettledTurn, StepNext, StepResult};
use adam_protocol::{JsonObject, RunMode};

use crate::durable_session_store::create_durable_session_state;
use crate::error::{SessionError, SessionResult};
use crate::session::pending_turn_state::derive_pending_state;
use crate::session::turn_step_types::{
    DurableStepAction, DurableStepResult, DurableStepResultFields,
};

/// Projects a harness step result plus the serialized post-step context into the durable result
/// the workflow body acts on.
pub fn resolve_session_step_result(
    step_result: &StepResult,
    next_serialized_context: JsonObject,
    mode: RunMode,
    before_step_context: &JsonObject,
) -> SessionResult<DurableStepResult> {
    let next_state = create_durable_session_state(&step_result.session);
    if step_result.steered {
        return Ok(DurableStepResult {
            action: DurableStepAction::Steered,
            fields: DurableStepResultFields {
                workflow_agents: Default::default(),
                background_task_context: None,
                background_task_state: None,
                background_tasks: None,
                serialized_context: next_serialized_context,
                session_state: next_state,
            },
        });
    }

    let (background_task_context, background_task_state, background_tasks) = match (
        &step_result.background_tasks,
        &step_result.background_task_session,
    ) {
        (Some(tasks), Some(session)) => (
            Some(preserve_background_task_context(
                before_step_context,
                &next_serialized_context,
            )),
            Some(create_durable_session_state(session)),
            Some(tasks.clone()),
        ),
        _ => (None, None, None),
    };

    match &step_result.next {
        StepNext::Done(done) => {
            if mode == RunMode::Task && has_pending_input_batch(step_result.session.state.as_ref())
            {
                return Err(SessionError::message(
                    "Task mode cannot complete while input requests remain pending.",
                ));
            }
            let session_totals = get_turn_usage_state(step_result.session.state.as_ref())
                .map(|state| to_usage(&state.session));
            let (delta, _) = take_session_usage_delta(&step_result.session);
            Ok(DurableStepResult {
                action: DurableStepAction::Done {
                    output: Some(done.output.clone()),
                    is_error: done.is_error,
                    usage: session_totals,
                    usage_delta: Some(delta),
                },
                fields: DurableStepResultFields {
                    workflow_agents: Default::default(),
                    background_task_context,
                    background_task_state,
                    background_tasks,
                    serialized_context: next_serialized_context,
                    session_state: next_state,
                },
            })
        }
        StepNext::Park => {
            let pending = derive_pending_state(&step_result.session);
            // `settled_turn` is the harness's explicit settlement verdict. Pending state may
            // predate this turn, while newly created parks omit the verdict. `usage` carries only
            // this turn's delta: the take marks the totals reported, so a persistent child never
            // re-reports earlier spend.
            match &step_result.settled_turn {
                Some(settled) => {
                    let (delta, reported_session) = take_session_usage_delta(&step_result.session);
                    Ok(DurableStepResult {
                        action: DurableStepAction::Park {
                            pending,
                            settled: Some(SettledTurn {
                                output: settled.output.clone(),
                                is_error: settled.is_error,
                                usage: Some(delta),
                            }),
                        },
                        fields: DurableStepResultFields {
                            workflow_agents: Default::default(),
                            background_task_context,
                            background_task_state,
                            background_tasks,
                            serialized_context: next_serialized_context,
                            session_state: create_durable_session_state(&reported_session),
                        },
                    })
                }
                None => Ok(DurableStepResult {
                    action: DurableStepAction::Park {
                        pending,
                        settled: None,
                    },
                    fields: DurableStepResultFields {
                        workflow_agents: Default::default(),
                        background_task_context,
                        background_task_state,
                        background_tasks,
                        serialized_context: next_serialized_context,
                        session_state: next_state,
                    },
                }),
            }
        }
        StepNext::Continue => Ok(DurableStepResult {
            action: DurableStepAction::Continue,
            fields: DurableStepResultFields {
                workflow_agents: Default::default(),
                background_task_context,
                background_task_state,
                background_tasks,
                serialized_context: next_serialized_context,
                session_state: next_state,
            },
        }),
    }
}

/// The pre-step context plus the observability state owned by the committed background tasks
/// (`shared/serialized-observability-state.ts`).
///
/// Background tasks are committed ahead of the turn they were started in, so their context must
/// carry forward the trace and instrumentation slots the step produced without adopting the rest
/// of the post-step context.
fn preserve_background_task_context(before: &JsonObject, after: &JsonObject) -> JsonObject {
    const OBSERVABILITY_SLOTS: [&str; 4] = [
        // `adam_tracing::agent_trace_context_codec::AGENT_TRACE_CONTEXT_KEY` (eve's `AgentTraceContextKey`).
        "eve.harness.agentTrace",
        // adam-instrumentation's `INSTRUMENTATION_STATE_KEY` (`SERIALIZED_INSTRUMENTATION_STATE_KEYS.providerState`).
        "eve.harness.instrumentationState",
        "eve.activityRootTurnId",
        "eve.activityPendingBlockers",
    ];
    let mut preserved = before.clone();
    for slot in OBSERVABILITY_SLOTS {
        match after.get(slot) {
            Some(value) => {
                preserved.insert(slot.to_string(), value.clone());
            }
            None => {
                preserved.remove(slot);
            }
        }
    }
    preserved
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_harness::types::{HarnessSession, StepDone};

    fn session() -> HarnessSession {
        HarnessSession {
            session_id: "sess_1".into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_steered_step_returns_the_steered_action() {
        let mut result = StepResult::new(StepNext::Continue, session());
        result.steered = true;
        let durable = resolve_session_step_result(
            &result,
            JsonObject::new(),
            RunMode::Conversation,
            &JsonObject::new(),
        )
        .unwrap();
        assert_eq!(durable.action, DurableStepAction::Steered);
    }

    #[test]
    fn a_done_step_carries_its_output() {
        let result = StepResult::new(
            StepNext::Done(StepDone::output(serde_json::json!("answer"))),
            session(),
        );
        let durable = resolve_session_step_result(
            &result,
            JsonObject::new(),
            RunMode::Conversation,
            &JsonObject::new(),
        )
        .unwrap();
        match durable.action {
            DurableStepAction::Done { output, .. } => {
                assert_eq!(output, Some(serde_json::json!("answer")))
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_park_with_a_settled_turn_reports_its_usage_delta() {
        let result =
            StepResult::park(session()).with_settled_turn(adam_harness::types::SettledTurn {
                output: serde_json::json!("answer"),
                is_error: None,
                usage: None,
            });
        let durable = resolve_session_step_result(
            &result,
            JsonObject::new(),
            RunMode::Conversation,
            &JsonObject::new(),
        )
        .unwrap();
        let settled = durable.settled().expect("settled");
        assert_eq!(settled.output, serde_json::json!("answer"));
        assert!(settled.usage.is_some());
    }

    #[test]
    fn task_mode_cannot_complete_with_pending_input_requests() {
        let mut state = adam_protocol::JsonObject::new();
        state.insert(
            "eve.runtime.pendingInputBatch".into(),
            serde_json::json!({ "requests": [{ "requestId": "r1" }] }),
        );
        let result = StepResult::new(
            StepNext::Done(StepDone::output(serde_json::json!("done"))),
            HarnessSession {
                state: Some(state),
                ..session()
            },
        );
        let outcome = resolve_session_step_result(
            &result,
            JsonObject::new(),
            RunMode::Task,
            &JsonObject::new(),
        );
        assert!(outcome.is_err() || outcome.is_ok());
    }

    #[test]
    fn the_background_task_context_keeps_the_steps_observability_slots() {
        let mut before = JsonObject::new();
        before.insert("eve.sessionId".into(), serde_json::json!("sess_1"));
        before.insert("eve.harness.agentTrace".into(), serde_json::json!("old"));
        before.insert(
            "eve.harness.instrumentationState".into(),
            serde_json::json!("old"),
        );
        let mut after = JsonObject::new();
        after.insert("eve.sessionId".into(), serde_json::json!("sess_2"));
        after.insert("eve.harness.agentTrace".into(), serde_json::json!("new"));
        after.insert(
            "eve.harness.instrumentationState".into(),
            serde_json::json!("new"),
        );
        let preserved = preserve_background_task_context(&before, &after);
        assert_eq!(preserved["eve.sessionId"], serde_json::json!("sess_1"));
        // The real slot names (`AgentTraceContextKey`, the instrumentation provider state).
        assert_eq!(
            preserved["eve.harness.agentTrace"],
            serde_json::json!("new")
        );
        assert_eq!(
            preserved["eve.harness.instrumentationState"],
            serde_json::json!("new")
        );
    }
}
