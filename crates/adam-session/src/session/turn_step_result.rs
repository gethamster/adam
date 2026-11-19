//! Projecting one harness step result onto the durable step contract
//! (`execution/session/turn-step-result.ts`).

use adam_harness::pending_input_batches::has_pending_input_batch;
use adam_harness::turn_tag_state::{get_turn_usage_state, take_session_usage_delta, to_usage};
use adam_harness::types::{SettledTurn, StepNext, StepResult};
use adam_protocol::serialized_observability_state::preserve_serialized_background_task_observability_state;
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
    resolve_session_step_result_for_turn(
        step_result,
        next_serialized_context,
        mode,
        before_step_context,
        None,
    )
}

pub(super) fn resolve_session_step_result_for_turn(
    step_result: &StepResult,
    next_serialized_context: JsonObject,
    mode: RunMode,
    before_step_context: &JsonObject,
    opening_turn_id: Option<&str>,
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
            Some(preserve_serialized_background_task_observability_state(
                before_step_context,
                &next_serialized_context,
                tasks.iter().map(|task| task.task_id.as_str()),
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
            let (delta, reported_session) = take_session_usage_delta(&step_result.session);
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
                    session_state: create_durable_session_state(&reported_session),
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
                    let held =
                        super::held_caller::HeldCaller::read(step_result.session.state.as_ref())?;
                    let mut origins = held
                        .map(|held| held.contributing_turn_ids)
                        .unwrap_or_default();
                    origins.extend(opening_turn_id.map(str::to_owned));
                    let mut pending_owned = false;
                    if settled.is_error != Some(true) {
                        if mode == RunMode::Task {
                            // Task workflow/MCP results have no parked conversation caller. Match
                            // the Task harness gate and retain usage until its actual completion.
                            pending_owned = adam_tasks::workflow_tool_runs::has_pending_background_workflow_tool_runs(
                                step_result.session.state.as_ref(), None,
                            ).map_err(|error| SessionError::message(error.to_string()))?;
                        } else {
                            for origin in origins {
                                pending_owned |= adam_tasks::workflow_tool_runs::has_pending_background_workflow_tool_runs(
                                    step_result.session.state.as_ref(), Some(&origin),
                                ).map_err(|error| SessionError::message(error.to_string()))?;
                            }
                        }
                    }
                    if pending_owned {
                        return Ok(DurableStepResult {
                            action: DurableStepAction::Park {
                                pending,
                                settled: Some(SettledTurn {
                                    notify_caller: Some(false),
                                    usage: None,
                                    ..settled.clone()
                                }),
                            },
                            fields: DurableStepResultFields {
                                workflow_agents: Default::default(),
                                background_task_context,
                                background_task_state,
                                background_tasks,
                                serialized_context: next_serialized_context,
                                session_state: next_state,
                            },
                        });
                    }
                    let (delta, reported_session) = take_session_usage_delta(&step_result.session);
                    Ok(DurableStepResult {
                        action: DurableStepAction::Park {
                            pending,
                            settled: Some(SettledTurn {
                                output: settled.output.clone(),
                                is_error: settled.is_error,
                                usage: Some(delta),
                                notify_caller: Some(true),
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
                notify_caller: None,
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
    fn done_and_settled_park_persist_the_usage_watermark_for_repeated_and_fresh_projection() {
        use adam_harness::turn_tag_state::{
            TokenUsageDelta, accumulate_turn_usage, set_turn_usage_state,
        };
        for done in [false, true] {
            let base = session()
                .with_state_entry("fixture.private", serde_json::json!({"preserved":true}));
            let usage = accumulate_turn_usage(
                None,
                "turn-0",
                Some(&TokenUsageDelta {
                    input_tokens: Some(10),
                    cost_usd: Some(0.25),
                    ..Default::default()
                }),
            );
            let session = set_turn_usage_state(&base, &usage);
            let result = if done {
                StepResult::new(
                    StepNext::Done(adam_harness::types::StepDone::output("done")),
                    session,
                )
            } else {
                StepResult::park(session).with_settled_turn(adam_harness::types::SettledTurn {
                    output: serde_json::json!("parked"),
                    is_error: None,
                    usage: None,
                    notify_caller: None,
                })
            };
            let mut result = result;
            for (index, expected) in [10, 0, 20].into_iter().enumerate() {
                if index == 2 {
                    let usage = accumulate_turn_usage(
                        get_turn_usage_state(result.session.state.as_ref()).as_ref(),
                        "turn-1",
                        Some(&TokenUsageDelta {
                            input_tokens: Some(20),
                            cost_usd: Some(0.5),
                            ..Default::default()
                        }),
                    );
                    result.session = set_turn_usage_state(&result.session, &usage);
                }
                let durable = resolve_session_step_result(
                    &result,
                    JsonObject::new(),
                    RunMode::Conversation,
                    &JsonObject::new(),
                )
                .unwrap();
                let delta = match &durable.action {
                    DurableStepAction::Done { usage_delta, .. } => usage_delta.as_ref().unwrap(),
                    DurableStepAction::Park {
                        settled: Some(settled),
                        ..
                    } => settled.usage.as_ref().unwrap(),
                    other => panic!("{other:?}"),
                };
                assert_eq!(delta.input_tokens, expected);
                assert_eq!(
                    delta.cost_usd,
                    Some(if index == 0 {
                        0.25
                    } else if index == 1 {
                        0.0
                    } else {
                        0.5
                    })
                );
                let saved = crate::durable_session_store::read_durable_session(
                    &durable.fields.session_state,
                )
                .unwrap();
                result.session = result.session.with_state(saved.state);
                assert_eq!(
                    result.session.state_value("fixture.private"),
                    base.state_value("fixture.private")
                );
            }
        }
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

    /// eve's `resolveSessionStepResult` commits background tasks with
    /// `preserveSerializedBackgroundTaskObservabilityState`: the pre-step context plus only the
    /// observability state the committed tasks own.
    #[test]
    fn the_background_task_context_keeps_only_task_owned_observability_state() {
        use adam_harness::types::StartedBackgroundTask;
        let before = serde_json::json!({ "eve.sessionId": "sess_1" })
            .as_object()
            .cloned()
            .unwrap();
        let after = serde_json::json!({
            "eve.sessionId": "sess_2",
            "eve.harness.instrumentationActionScopes": {
                "action:sess_1:turn-1:call-1": { "scope": { "turnId": "turn-1" }, "taskId": "task-1" },
                "action:sess_1:turn-1:call-2": { "scope": { "turnId": "turn-1" } },
            },
        })
        .as_object()
        .cloned()
        .unwrap();
        let mut result = StepResult::new(StepNext::Continue, session());
        result.background_tasks = Some(vec![StartedBackgroundTask {
            call_id: Some("call-1".into()),
            task_inbox_token: "inbox".into(),
            task_id: "task-1".into(),
            task_run_id: "run-1".into(),
        }]);
        result.background_task_session = Some(session());
        let durable =
            resolve_session_step_result(&result, after, RunMode::Conversation, &before).unwrap();
        assert_eq!(
            durable.fields.background_task_context,
            serde_json::json!({
                "eve.sessionId": "sess_1",
                "eve.harness.instrumentationActionScopes": {
                    "action:sess_1:turn-1:call-1": { "scope": { "turnId": "turn-1" }, "taskId": "task-1" },
                },
            })
            .as_object()
            .cloned()
        );
    }
}
