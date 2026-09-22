//! Publishing helpers for eve-native lifecycle transitions (`instrumentation/native-events.ts`).
//!
//! eve's `native-events.ts` wraps the harness's own `HandleEventFn` and reads runtime-owned types
//! (`RuntimeActionRequest`, `TaskView`, `UnstampedMessageStreamEvent`, ...) that live above this
//! crate in eve's dependency graph. `adam-instrumentation` must not depend on `adam-harness`,
//! `adam-runtime`, or `adam-tasks` (see the crate's module docs), so this module ports eve's
//! *shaping* logic -- idempotency-key correlation, directional redaction, usage projection, the
//! `session.*`/`turn.*` point-event mapping -- as functions over minimal, harness-agnostic inputs.
//! A future `adam-harness` integration calls these from its own `HandleEventFn` wrapper, supplying
//! the concrete runtime types this module cannot see.

use crate::lifecycle::{
    InstrumentationActionFailedEvent, InstrumentationActionKind, InstrumentationActionOutcome,
    InstrumentationActionOutput, InstrumentationActionStartedEvent, InstrumentationAttemptScope,
    InstrumentationEvent, InstrumentationInputAction, InstrumentationInputKind,
    InstrumentationInputOutcome, InstrumentationInputRequest, InstrumentationInputRequestedEvent,
    InstrumentationInputResolvedEvent, InstrumentationInputResponse, InstrumentationParentLineage,
    InstrumentationSessionFailedEvent, InstrumentationSessionSettledEvent,
    InstrumentationSessionStartedEvent, InstrumentationTraceContext,
    InstrumentationTurnFailedEvent, InstrumentationTurnSettledEvent,
    InstrumentationTurnStartedEvent, InstrumentationUsage, action_idempotency_key,
    input_idempotency_key, session_idempotency_key, turn_idempotency_key,
};
use crate::state::{
    InstrumentationActionCorrelation, find_instrumentation_action_scope_for_call,
    remember_instrumentation_action_scope, remember_instrumentation_input_scope,
    take_instrumentation_action_scope_for_call, take_instrumentation_action_scope_for_task,
    take_instrumentation_input_scope,
};

/// The session/turn identity a bound harness carries for the lifetime of one run
/// (`CreateInstrumentationHandleEventInput`, trimmed to the fields `to_lifecycle_event` reads).
#[derive(Clone, Debug, Default)]
pub struct NativeEventScope {
    pub agent_name: Option<String>,
    pub channel_kind: Option<String>,
    pub channel_audience: Option<adam_protocol::ChannelAudience>,
    pub parent_lineage: Option<InstrumentationParentLineage>,
    pub parent_trace_context: Option<InstrumentationTraceContext>,
    pub root_session_id: Option<String>,
    pub schedule_id: Option<String>,
    pub session_id: String,
    pub title: Option<String>,
}

/// The eight `session.*`/`turn.*` transitions `native-events.ts`'s `toLifecycleEvent` maps
/// (`InstrumentationPointEvent`, restricted to the session/turn half this module owns).
pub enum NativeLifecycleTransition {
    SessionStarted,
    SessionCompleted {
        turn_id: Option<String>,
    },
    SessionWaiting {
        turn_id: Option<String>,
    },
    SessionFailed {
        turn_id: Option<String>,
        message: String,
    },
    TurnStarted {
        turn_id: String,
        sequence: u64,
    },
    TurnCompleted {
        turn_id: String,
    },
    TurnCancelled {
        turn_id: String,
    },
    TurnFailed {
        turn_id: String,
        message: String,
    },
}

/// Maps one native session/turn transition to the [`InstrumentationEvent`] eve publishes for it
/// (`toLifecycleEvent`).
pub fn to_lifecycle_event(
    scope: &NativeEventScope,
    transition: NativeLifecycleTransition,
) -> InstrumentationEvent {
    let root_session_id = scope
        .root_session_id
        .clone()
        .unwrap_or_else(|| scope.session_id.clone());
    match transition {
        NativeLifecycleTransition::SessionStarted => {
            InstrumentationEvent::SessionStarted(InstrumentationSessionStartedEvent {
                agent_name: scope.agent_name.clone(),
                channel_audience: scope.channel_audience,
                channel_kind: scope.channel_kind.clone(),
                channel_type: None,
                idempotency_key: session_idempotency_key(&scope.session_id),
                parent_lineage: scope.parent_lineage.clone(),
                parent_trace_context: scope.parent_trace_context.clone(),
                root_session_id,
                schedule_id: scope.schedule_id.clone(),
                session_id: scope.session_id.clone(),
                title: scope.title.clone(),
                trace_seed: None,
            })
        }
        NativeLifecycleTransition::SessionCompleted { turn_id } => {
            InstrumentationEvent::SessionCompleted(InstrumentationSessionSettledEvent {
                idempotency_key: session_idempotency_key(&scope.session_id),
                session_id: scope.session_id.clone(),
                turn_id,
            })
        }
        NativeLifecycleTransition::SessionWaiting { turn_id } => {
            InstrumentationEvent::SessionWaiting(InstrumentationSessionSettledEvent {
                idempotency_key: session_idempotency_key(&scope.session_id),
                session_id: scope.session_id.clone(),
                turn_id,
            })
        }
        NativeLifecycleTransition::SessionFailed { turn_id, message } => {
            InstrumentationEvent::SessionFailed(InstrumentationSessionFailedEvent {
                error: Some(serde_json::json!({"message": message})),
                idempotency_key: session_idempotency_key(&scope.session_id),
                session_id: scope.session_id.clone(),
                turn_id,
            })
        }
        NativeLifecycleTransition::TurnStarted { turn_id, sequence } => {
            InstrumentationEvent::TurnStarted(InstrumentationTurnStartedEvent {
                agent_name: None,
                current_principal: None,
                idempotency_key: turn_idempotency_key(&scope.session_id, &turn_id),
                initiator_principal: None,
                parent_lineage: scope.parent_lineage.clone(),
                parent_trace_context: scope.parent_trace_context.clone(),
                root_session_id,
                sequence,
                session_id: scope.session_id.clone(),
                turn_id,
            })
        }
        NativeLifecycleTransition::TurnCompleted { turn_id } => {
            InstrumentationEvent::TurnCompleted(InstrumentationTurnSettledEvent {
                idempotency_key: turn_idempotency_key(&scope.session_id, &turn_id),
                session_id: scope.session_id.clone(),
                turn_id,
            })
        }
        NativeLifecycleTransition::TurnCancelled { turn_id } => {
            InstrumentationEvent::TurnCancelled(InstrumentationTurnSettledEvent {
                idempotency_key: turn_idempotency_key(&scope.session_id, &turn_id),
                session_id: scope.session_id.clone(),
                turn_id,
            })
        }
        NativeLifecycleTransition::TurnFailed { turn_id, message } => {
            InstrumentationEvent::TurnFailed(InstrumentationTurnFailedEvent {
                error: Some(serde_json::json!({"message": message})),
                idempotency_key: turn_idempotency_key(&scope.session_id, &turn_id),
                session_id: scope.session_id.clone(),
                turn_id,
            })
        }
    }
}

/// One durable action the runtime asked the model to take, projected down to what
/// `publishActionStarts` needs (`RuntimeActionRequest`, trimmed).
pub struct NativeActionRequest {
    pub call_id: String,
    pub input: Option<serde_json::Value>,
    pub is_workflow_tool: bool,
    pub kind: InstrumentationActionKind,
    pub name: String,
}

/// Publishes `action.started` for one admitted action, gated by the trace's captured directions,
/// and remembers its scope for later correlation (`publishActionStarts`, one action at a time).
pub fn action_started_event(
    session_id: &str,
    turn_id: &str,
    scope: InstrumentationAttemptScope,
    action: NativeActionRequest,
    captures_inputs: bool,
) -> InstrumentationEvent {
    let idempotency_key = action_idempotency_key(session_id, turn_id, &action.call_id);
    remember_instrumentation_action_scope(&idempotency_key, scope.clone());
    InstrumentationEvent::ActionStarted(InstrumentationActionStartedEvent {
        call_id: action.call_id,
        idempotency_key,
        input: if captures_inputs { action.input } else { None },
        is_workflow_tool: action.is_workflow_tool.then_some(true),
        kind: action.kind,
        name: action.name,
        scope,
    })
}

/// One settled action result, projected down to what `publishActionTerminal` needs
/// (`RuntimeActionResult`, trimmed).
pub enum NativeActionOutcome {
    Completed {
        output: Option<serde_json::Value>,
        usage: Option<InstrumentationUsage>,
    },
    Settled {
        outcome: InstrumentationActionOutcome,
        error: Option<serde_json::Value>,
        error_code: Option<String>,
    },
}

/// Looks up the action a call started under, without releasing it (`findInstrumentationActionScopeForCall`).
pub fn find_action_correlation(
    session_id: &str,
    call_id: &str,
) -> Option<InstrumentationActionCorrelation> {
    find_instrumentation_action_scope_for_call(session_id, call_id)
}

/// Publishes the terminal for one action already found via [`find_action_correlation`], and
/// releases its correlation (`publishActionTerminal`, minus the background-task receipt check,
/// which belongs to the caller since it needs the task-id derivation this crate cannot see).
pub fn action_terminal_event(
    session_id: &str,
    call_id: &str,
    accepted_at_ms: Option<f64>,
    outcome: NativeActionOutcome,
    captures_outputs: bool,
) -> Option<InstrumentationEvent> {
    let correlation = take_instrumentation_action_scope_for_call(session_id, call_id)?;
    Some(match outcome {
        NativeActionOutcome::Completed { output, usage } => InstrumentationEvent::ActionCompleted(
            crate::lifecycle::InstrumentationActionCompletedEvent {
                accepted_at_ms,
                idempotency_key: correlation.idempotency_key,
                outcome: crate::lifecycle::InstrumentationActionCompletedOutcome::Completed,
                output: InstrumentationActionOutput::Result {
                    output: if captures_outputs { output } else { None },
                },
                scope: correlation.scope,
                usage,
            },
        ),
        NativeActionOutcome::Settled {
            outcome,
            error,
            error_code,
        } => InstrumentationEvent::ActionFailed(InstrumentationActionFailedEvent {
            accepted_at_ms,
            error: if captures_outputs { error } else { None },
            error_code,
            idempotency_key: correlation.idempotency_key,
            outcome,
            scope: correlation.scope,
        }),
    })
}

/// One background task's terminal receipt, projected down to what
/// `publishBackgroundTaskSettlements` needs (`TaskView`, trimmed).
pub enum NativeBackgroundTaskOutcome {
    Completed {
        output: Option<serde_json::Value>,
        usage: Option<InstrumentationUsage>,
    },
    Failed {
        output: Option<serde_json::Value>,
    },
    Cancelled,
}

/// Settles one action whose model-facing result was an admitted background-task receipt
/// (`publishBackgroundTaskSettlements`, one task at a time).
pub fn background_task_settlement_event(
    task_id: &str,
    accepted_at_ms: f64,
    outcome: NativeBackgroundTaskOutcome,
    captures_outputs: bool,
) -> Option<InstrumentationEvent> {
    let correlation = take_instrumentation_action_scope_for_task(task_id)?;
    Some(match outcome {
        NativeBackgroundTaskOutcome::Completed { output, usage } => {
            InstrumentationEvent::ActionCompleted(
                crate::lifecycle::InstrumentationActionCompletedEvent {
                    accepted_at_ms: Some(accepted_at_ms),
                    idempotency_key: correlation.idempotency_key,
                    outcome: crate::lifecycle::InstrumentationActionCompletedOutcome::Completed,
                    output: InstrumentationActionOutput::Result {
                        output: if captures_outputs { output } else { None },
                    },
                    scope: correlation.scope,
                    usage,
                },
            )
        }
        NativeBackgroundTaskOutcome::Failed { output } => {
            InstrumentationEvent::ActionFailed(InstrumentationActionFailedEvent {
                accepted_at_ms: Some(accepted_at_ms),
                error: if captures_outputs { output } else { None },
                error_code: Some("BACKGROUND_TASK_FAILED".to_string()),
                idempotency_key: correlation.idempotency_key,
                outcome: InstrumentationActionOutcome::Failed,
                scope: correlation.scope,
            })
        }
        NativeBackgroundTaskOutcome::Cancelled => {
            InstrumentationEvent::ActionFailed(InstrumentationActionFailedEvent {
                accepted_at_ms: Some(accepted_at_ms),
                error: captures_outputs
                    .then(|| serde_json::json!({"message": "The background task was cancelled."})),
                error_code: Some("BACKGROUND_TASK_CANCELLED".to_string()),
                idempotency_key: correlation.idempotency_key,
                outcome: InstrumentationActionOutcome::Cancelled,
                scope: correlation.scope,
            })
        }
    })
}

/// Token usage, projected from any provider's usage shape (`instrumentationUsage`/`actionUsage`).
pub fn instrumentation_usage(
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
) -> InstrumentationUsage {
    InstrumentationUsage {
        input_token_details: Some(crate::lifecycle::InstrumentationInputTokenDetails {
            cache_read_tokens,
            cache_write_tokens,
        }),
        input_tokens,
        output_tokens,
    }
}

/// One durable input request eve surfaced to the user, projected down to what
/// `publishInputStarts` needs (`ResolvedInputBatch`'s request half, trimmed).
pub struct NativeInputRequest {
    pub request_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub kind: InstrumentationInputKind,
    pub request: InstrumentationInputRequest,
}

/// Publishes `input.requested` and remembers its scope for [`input_resolved_event`]
/// (`publishInputStarts`, one request at a time).
pub fn input_requested_event(
    session_id: &str,
    turn_id: &str,
    scope: InstrumentationAttemptScope,
    request: NativeInputRequest,
    captures_outputs: bool,
) -> InstrumentationEvent {
    let idempotency_key = input_idempotency_key(session_id, turn_id, &request.request_id);
    remember_instrumentation_input_scope(&idempotency_key, scope.clone());
    InstrumentationEvent::InputRequested(InstrumentationInputRequestedEvent {
        action: InstrumentationInputAction {
            call_id: request.call_id,
            name: request.tool_name,
        },
        idempotency_key,
        kind: request.kind,
        request: captures_outputs.then_some(request.request),
        request_id: request.request_id,
        scope,
    })
}

/// Publishes `input.resolved` against its original request scope, released from durable state
/// (`publishInputResolutions`, one resolution at a time).
pub fn input_resolved_event(
    session_id: &str,
    turn_id: &str,
    request_id: &str,
    kind: InstrumentationInputKind,
    outcome: InstrumentationInputOutcome,
    response: Option<InstrumentationInputResponse>,
    captures_inputs: bool,
) -> Option<InstrumentationEvent> {
    let idempotency_key = input_idempotency_key(session_id, turn_id, request_id);
    let scope = take_instrumentation_input_scope(&idempotency_key)?;
    Some(InstrumentationEvent::InputResolved(
        InstrumentationInputResolvedEvent {
            error: None,
            idempotency_key,
            kind,
            outcome,
            request_id: request_id.to_string(),
            response: if captures_inputs { response } else { None },
            scope,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::container::{ContextContainer, scoped, share};

    async fn in_scope<F: std::future::Future>(f: F) -> F::Output {
        scoped(share(ContextContainer::new()), f).await
    }

    fn scope() -> InstrumentationAttemptScope {
        InstrumentationAttemptScope {
            channel_audience: None,
            attempt_id: "a1".into(),
            attempt_index: 0,
            function_id: None,
            root_session_id: None,
            session_id: "s1".into(),
            step_index: 0,
            turn_id: "t1".into(),
        }
    }

    #[test]
    fn session_started_carries_scope_identity() {
        let scope = NativeEventScope {
            session_id: "s1".into(),
            title: Some("hello".into()),
            ..Default::default()
        };
        let event = to_lifecycle_event(&scope, NativeLifecycleTransition::SessionStarted);
        match event {
            InstrumentationEvent::SessionStarted(e) => {
                assert_eq!(e.session_id, "s1");
                assert_eq!(e.root_session_id, "s1");
                assert_eq!(e.title.as_deref(), Some("hello"));
                assert_eq!(e.idempotency_key, "session:s1");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn turn_failed_carries_message_as_error() {
        let scope = NativeEventScope {
            session_id: "s1".into(),
            ..Default::default()
        };
        let event = to_lifecycle_event(
            &scope,
            NativeLifecycleTransition::TurnFailed {
                turn_id: "t1".into(),
                message: "boom".into(),
            },
        );
        match event {
            InstrumentationEvent::TurnFailed(e) => {
                assert_eq!(e.turn_id, "t1");
                assert_eq!(e.idempotency_key, "turn:s1:t1");
                assert_eq!(e.error, Some(serde_json::json!({"message": "boom"})));
            }
            _ => panic!("wrong variant"),
        }
    }

    #[tokio::test]
    async fn action_started_then_completed_round_trips_through_state() {
        in_scope(async {
            let event = action_started_event(
                "s1",
                "t1",
                scope(),
                NativeActionRequest {
                    call_id: "c1".into(),
                    input: Some(serde_json::json!({"q": 1})),
                    is_workflow_tool: false,
                    kind: InstrumentationActionKind::ToolCall,
                    name: "search".into(),
                },
                true,
            );
            let idempotency_key = event.idempotency_key().to_string();
            assert_eq!(idempotency_key, "action:s1:t1:c1");

            let terminal = action_terminal_event(
                "s1",
                "c1",
                Some(42.0),
                NativeActionOutcome::Completed {
                    output: Some(serde_json::json!({"result": true})),
                    usage: None,
                },
                true,
            )
            .expect("correlation was remembered");
            match terminal {
                InstrumentationEvent::ActionCompleted(e) => {
                    assert_eq!(e.idempotency_key, idempotency_key);
                    assert_eq!(e.accepted_at_ms, Some(42.0));
                    assert_eq!(
                        e.output,
                        InstrumentationActionOutput::Result {
                            output: Some(serde_json::json!({"result": true}))
                        }
                    );
                }
                _ => panic!("wrong variant"),
            }

            // The correlation was released: a second terminal finds nothing.
            assert!(
                action_terminal_event(
                    "s1",
                    "c1",
                    None,
                    NativeActionOutcome::Completed {
                        output: None,
                        usage: None
                    },
                    true,
                )
                .is_none()
            );
        })
        .await;
    }

    #[tokio::test]
    async fn input_requested_then_resolved_round_trips_through_state() {
        in_scope(async {
            let event = input_requested_event(
                "s1",
                "t1",
                scope(),
                NativeInputRequest {
                    request_id: "r1".into(),
                    call_id: "c1".into(),
                    tool_name: "ask".into(),
                    kind: InstrumentationInputKind::Question,
                    request: InstrumentationInputRequest {
                        allow_freeform: Some(true),
                        display: None,
                        options: None,
                        prompt: "Continue?".into(),
                    },
                },
                true,
            );
            assert_eq!(event.idempotency_key(), "input:s1:t1:r1");

            let resolved = input_resolved_event(
                "s1",
                "t1",
                "r1",
                InstrumentationInputKind::Question,
                InstrumentationInputOutcome::Answered,
                Some(InstrumentationInputResponse {
                    option_id: None,
                    text: Some("yes".into()),
                }),
                true,
            )
            .expect("scope was remembered");
            match resolved {
                InstrumentationEvent::InputResolved(e) => {
                    assert_eq!(e.request_id, "r1");
                    assert_eq!(e.response.and_then(|r| r.text), Some("yes".to_string()));
                }
                _ => panic!("wrong variant"),
            }
        })
        .await;
    }
}
