//! Settling one cancelled turn (`execution/settle-cancelled-turn-step.ts`).
//!
//! Emits `turn.cancelled` → `session.waiting`, drops the pending coordination state, and persists
//! the between-turns session. Runs in the owner, whose wake sources exclude the cancel hook, so a
//! queued cancel wake cannot re-dispatch it.

use std::sync::Arc;

use std::collections::HashSet;

use adam_context::{ContextReaderExt, deserialize_context, serialize_context, share};
use adam_harness::cancelled_turn_emission::emit_cancelled_turn;
use adam_harness::coordination::{
    commit_cancelled_coordination_batch, get_pending_coordination_batch,
};
use adam_harness::emission_state::{is_harness_between_turns, set_harness_emission_state};
use adam_harness::handles::transitions::{
    abandon_agent_invocation_owners, abandon_running_agent_turns,
};
use adam_harness::proxy_input_requests::{
    clear_all_proxy_input_requests, get_proxy_input_requests, has_proxy_input_requests,
};
use adam_harness::turn_tag_state::{get_turn_usage_state, take_session_usage_delta};
use adam_protocol::{JsonObject, TokenUsage};
use adam_tasks::workflow_tool_runs::{
    get_blocking_workflow_tool_runs, remove_blocking_workflow_tool_runs,
};
use adam_workflow::RunWritable;

use crate::child_session_runtime::SessionStateTransition;
use crate::durable_session_store::{
    DurableSessionState, create_durable_session_state, read_durable_session,
};
use crate::effective_agent_config::resolve_effective_agent_runtime;
use crate::error::{SessionError, SessionResult};
use crate::reconcile_session_continuation_token::reconcile_session_continuation_token;
use crate::session::event_sink::{
    HookTurnCancellation, NoSessionEventSinkExtensions, SessionEventSinkInput,
    create_session_event_sink_with_cancellation,
};
use crate::session::hydrate_durable_session;

/// What the settlement produced.
pub struct CancelledTurnSettleResult {
    pub transition: SessionStateTransition,
    pub usage: Option<TokenUsage>,
}

struct NativeCancelledTurnSettlement {
    transition: SessionStateTransition,
    usage: Option<TokenUsage>,
    turn_id: String,
}

/// Settles the cancelled turn of one session inside a journaled step (`settleCancelledTurnStep`,
/// a `"use step"` function in eve). The settlement rehydrates the full context, compiled bundle
/// included, and writes the session stream: neither may run in the workflow body, where a
/// non-durable await is a replay divergence and a stream write would repeat on every replay.
pub async fn settle_cancelled_turn_step(
    ctx: &adam_workflow::WorkflowCtx,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    session_writable: &RunWritable,
) -> SessionResult<CancelledTurnSettleResult> {
    settle_cancelled_turn_for_owner_step(
        ctx,
        serialized_context,
        session_state,
        session_writable,
        None,
    )
    .await
}

pub(crate) async fn settle_cancelled_turn_for_owner_step(
    ctx: &adam_workflow::WorkflowCtx,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    session_writable: &RunWritable,
    held_signin_turn_id: Option<&str>,
) -> SessionResult<CancelledTurnSettleResult> {
    let writable = session_writable.clone();
    let completion_log = crate::inline_completion::CompletionLog::for_workflow(ctx);
    let input = settlement_input(serialized_context, session_state, held_signin_turn_id);
    let pending = ctx.step("settleCancelledTurn", input.clone(), move |step, input| {
        let writable = writable.clone();
        let completion_log = completion_log.clone();
        async move {
            let writable = step
                .bind_writable(&writable)
                .map_err(adam_workflow::StepError::from)?;
            let fatal = |error: String| adam_workflow::StepError::fatal(error);
            let serialized_context: JsonObject = input
                .get("serializedContext")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| fatal(error.to_string()))?
                .unwrap_or_default();
            let session_state: DurableSessionState = input
                .get("sessionState")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| fatal(error.to_string()))?
                .ok_or_else(|| fatal("settleCancelledTurn requires a session state.".into()))?;
            let settled = settle_cancelled_turn_with_log(
                &serialized_context,
                &session_state,
                &writable,
                Some(&completion_log),
                input
                    .get("heldSignInTurnId")
                    .and_then(adam_protocol::JsonValue::as_str),
            )
            .await
            .map_err(|error| fatal(error.to_string()))?;
            Ok(serde_json::json!({
                "serializedContext": settled.transition.serialized_context,
                "sessionState": settled.transition.session_state,
                "usage": settled.usage,
                "nativeTurnId": settled.turn_id,
            }))
        }
    });
    let step_id = pending.step_id().to_owned();
    let value = pending.await?;
    if crate::session::delivery_publication::enabled(serialized_context) {
        crate::session::cancelled_publication::publish(
            ctx,
            adam_workflow::store::SessionCompletedSource {
                proof: None,
                step_id,
                input,
                output: value.clone(),
            },
        )
        .await?;
    }
    let field = |name: &str| value.get(name).cloned().filter(|value| !value.is_null());
    Ok(CancelledTurnSettleResult {
        transition: SessionStateTransition {
            serialized_context: field("serializedContext")
                .map(serde_json::from_value)
                .transpose()?,
            session_state: field("sessionState")
                .map(serde_json::from_value)
                .transpose()?,
        },
        usage: field("usage").map(serde_json::from_value).transpose()?,
    })
}

fn settlement_input(
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    held_signin_turn_id: Option<&str>,
) -> adam_protocol::JsonValue {
    let mut input = serde_json::json!({
        "serializedContext": serialized_context,
        "sessionState": session_state,
    });
    // Ordinary cancellation must replay against the exact existing two-field step input.
    if let Some(turn_id) = held_signin_turn_id {
        input["heldSignInTurnId"] = serde_json::json!(turn_id);
    }
    input
}

/// Settles the cancelled turn of one session (the body of [`settle_cancelled_turn_step`]).
pub async fn settle_cancelled_turn(
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    session_writable: &RunWritable,
) -> SessionResult<CancelledTurnSettleResult> {
    let settled = settle_cancelled_turn_with_log(
        serialized_context,
        session_state,
        session_writable,
        None,
        None,
    )
    .await?;
    Ok(CancelledTurnSettleResult {
        transition: settled.transition,
        usage: settled.usage,
    })
}

async fn settle_cancelled_turn_with_log(
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    session_writable: &RunWritable,
    completion_log: Option<&crate::inline_completion::CompletionLog>,
    held_signin_turn_id: Option<&str>,
) -> SessionResult<NativeCancelledTurnSettlement> {
    let durable_session = read_durable_session(session_state)?;
    let container = deserialize_context(serialized_context.clone()).await?;
    let adapter = container
        .get(&adam_runtime::runtime_context_keys::CHANNEL_KEY)
        .cloned()
        .ok_or_else(|| SessionError::message("The session context is missing its channel."))?;
    let bundle = container
        .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
        .cloned()
        .ok_or_else(|| SessionError::message("The session context is missing its bundle."))?;
    let effective_agent = resolve_effective_agent_runtime(&bundle, &container)?;
    let mut session = hydrate_durable_session(
        &durable_session,
        &effective_agent.turn_agent,
        effective_agent.threshold_percent,
    )?;
    let ctx = share(container);

    if let Some(log) = completion_log {
        crate::inline_completion::authorization::check_cancellation(log, &session.session_id)
            .await?;
        session = crate::inline_completion::authorization::fold(log, &session).await?;
    }

    let mut emission_state = session_state.emission_state.clone();
    let workflow_turn = if is_harness_between_turns(&session) {
        adam_tasks::workflow_tool_runs::get_unique_blocking_workflow_turn(session.state.as_ref())
            .map_err(|error| SessionError::message(error.to_string()))?
    } else {
        None
    };
    // A descendant HITL wait already streamed this turn's waiting boundary (the proxy epilogue
    // clears the turn id); re-emitting would fabricate a turn id and duplicate the boundary.
    let already_epilogued = is_harness_between_turns(&session)
        && (held_signin_turn_id.is_some()
            || workflow_turn.is_some()
            || has_proxy_input_requests(durable_session.state.as_ref()));
    let owning_turn_id = if let Some(selected) = held_signin_turn_id {
        adam_harness::clear_context::held_signin_cancel_turn(&session, Some(selected))?.ok_or_else(
            || SessionError::message("The held sign-in cancellation owner is no longer available."),
        )?
    } else {
        get_pending_coordination_batch(session.state.as_ref())
            .map(|batch| batch.event.turn_id)
            .or(workflow_turn)
            .unwrap_or_else(|| session_state.emission_state.turn_id.clone())
    };
    // Recheck the exact budget publication inside this journaled, owner-bound settlement.
    // A public pending ID or historical completed turn cannot withdraw a live request.
    if let Some(budget) =
        adam_harness::prompt_selection::session_limit_scope_for_turn(&session, &owning_turn_id)?
        && !crate::session::held_request_admission::request_owners_verified(
            &session,
            &budget.owners,
            session_writable.run_id(),
        )
    {
        return Err(SessionError::message(
            "The cancelled session-limit publication owner is unavailable.",
        ));
    }
    if let Some(approval) =
        adam_harness::prompt_selection::approval_scope_for_turn(&session, &owning_turn_id)?
        && !crate::session::held_request_admission::request_owners_verified(
            &session,
            &approval.owners,
            session_writable.run_id(),
        )
    {
        return Err(SessionError::message(
            "The cancelled approval publication owner is unavailable.",
        ));
    }
    let has_signins =
        adam_harness::clear_context::has_cancelled_signins(&session, &owning_turn_id)?;
    if has_signins && completion_log.is_none() {
        return Err(SessionError::from_box(Box::new(
            adam_harness::HarnessError::boundary_hook(adam_harness::HarnessError::message(
                "The cancelled sign-in publication journal is unavailable.",
            )),
        )));
    }
    if !already_epilogued || has_signins {
        // The durable context omits this virtual projection. Restore it before either append
        // when a callback needs it; seedless historical contexts without subscribers still settle.
        if [
            "authorization.completed",
            "input.resolved",
            "turn.cancelled",
            "session.waiting",
        ]
        .iter()
        .any(|event| !bundle.hook_registry().subscribers(event).is_empty())
        {
            let projection =
                adam_context::session_provider::derive_session(&ctx, session.state.as_ref())
                    .map_err(SessionError::Other)?;
            ctx.lock()
                .set_virtual_context(&adam_context::keys::SESSION_KEY, projection);
        }
        let sink = create_session_event_sink_with_cancellation(
            SessionEventSinkInput {
                adapter,
                ctx: ctx.clone(),
                agent_id: effective_agent.turn_agent.id.clone(),
                agent_name: bundle
                    .resolved_agent()
                    .config
                    .as_ref()
                    .map(|config| config.name.clone()),
                hook_registry: Arc::new(bundle.hook_registry().clone()),
                session_writable: session_writable.clone(),
                session_id: session.session_id.clone(),
                is_first_turn: false,
                extensions: Arc::new(NoSessionEventSinkExtensions),
            },
            HookTurnCancellation::Ineligible,
        );
        let publications =
            adam_harness::authorization::cancelled_signin_publications(&session, &owning_turn_id)?;
        let publishers = publications
            .into_iter()
            .map(|publication| {
                let publisher =
                    crate::inline_completion::authorization::AuthorizationPublisher::new(
                        completion_log
                            .expect("captured sign-ins require native log above")
                            .clone(),
                        session.clone(),
                        publication.current.clone(),
                    );
                (publication, publisher)
            })
            .collect::<Vec<_>>();
        let emit = sink.handle_event.clone();
        let guarded: adam_harness::types::HarnessEmitFn = Arc::new(move |event, messages| {
            let matched =
                if let adam_protocol::StreamEventBody::AuthorizationCompleted(data) = &event {
                    publishers
                        .iter()
                        .find(|(publication, _)| {
                            publication.challenge.attempt_id == data.attempt_id
                                && publication.challenge.name == data.name
                                && publication.original.turn_id == data.turn_id
                                && publication.original.sequence == data.sequence
                                && publication.original.step_index == data.step_index
                        })
                        .map(|(publication, publisher)| {
                            (publication.clone(), publisher.clone(), data.clone())
                        })
                } else {
                    None
                };
            let emit = emit.clone();
            Box::pin(async move {
                match matched {
                    Some((publication, publisher, data)) => {
                        publisher.publish_cancelled(&publication, data, &emit).await
                    }
                    None => emit(event, messages).await,
                }
            })
        });
        session = adam_harness::clear_context::retire_cancelled_approvals(
            &session,
            &owning_turn_id,
            &guarded,
        )
        .await?;
        session = adam_harness::clear_context::retire_cancelled_questions(
            &session,
            &owning_turn_id,
            &guarded,
        )
        .await?;
        for event in cancelled_proxy_question_events(&session, &owning_turn_id)? {
            guarded(event, None).await?;
        }
        session = adam_harness::clear_context::retire_cancelled_signins(
            &session,
            &owning_turn_id,
            &guarded,
        )
        .await?;
        session = adam_harness::clear_context::retire_cancelled_session_limit(
            &session,
            &owning_turn_id,
            &guarded,
        )
        .await?;
        if !already_epilogued {
            emission_state = emit_cancelled_turn(
                &sink.handle_event,
                &emission_state,
                &session.continuation_token,
            )
            .await?;
        }
    }

    // The turn that owned the pending batch is the one whose runs are abandoned here.

    // Descendant cancellation already ran and the cancelled turn's inbox is gone, so a child
    // settlement can never reach this store again: this is the last write that can park
    // turn-owned `running` and workflow-owned `claimed` handles. Without these two calls a
    // cancelled child's handle is stuck reporting `availability="busy"`/`taskStatus="working"`
    // forever, so both the `[Agents]` listing and a later `ctx.agent()` resume of the same
    // agentId see it as still busy instead of `(cancelled)`.
    let workflow_tool_runs =
        get_blocking_workflow_tool_runs(session.state.as_ref(), Some(&owning_turn_id))
            .map_err(|error| SessionError::message(error.to_string()))?;
    let workflow_tool_run_owner_ids: HashSet<String> = workflow_tool_runs
        .iter()
        .map(|run| run.address.run_id.clone())
        .collect();
    session = abandon_agent_invocation_owners(&session, &workflow_tool_run_owner_ids)
        .map_err(|error| SessionError::message(error.to_string()))?;
    session.output_schema = None;
    session = abandon_running_agent_turns(&session)
        .map_err(|error| SessionError::message(error.to_string()))?;
    session = commit_cancelled_coordination_batch(&session)?;
    session = clear_all_proxy_input_requests(&session);
    let state = remove_blocking_workflow_tool_runs(session.state.as_ref(), &owning_turn_id, None)
        .map_err(|error| SessionError::message(error.to_string()))?;
    session = session.with_state(state);
    let session = {
        let guard = ctx.lock();
        reconcile_session_continuation_token(&*guard, &session)
    };
    let session = set_harness_emission_state(&session, &emission_state);
    // Cancellation reports only usage not already delivered to the caller. The caller
    // notification owns advancing the watermark; keep this settlement's state unchanged.
    let usage =
        get_turn_usage_state(session.state.as_ref()).map(|_| take_session_usage_delta(&session).0);
    Ok(NativeCancelledTurnSettlement {
        transition: SessionStateTransition {
            serialized_context: Some(serialize_context(&ctx.lock())?),
            session_state: Some(create_durable_session_state(&session)),
        },
        usage,
        turn_id: owning_turn_id,
    })
}

/// A stopped owner's Question mirrors retire at their recorded native display coordinates.
/// Legacy absence is not a license to infer an event; consent-bearing requests stay separate.
fn cancelled_proxy_question_events(
    session: &adam_harness::types::HarnessSession,
    owning_turn_id: &str,
) -> adam_harness::HarnessResult<Vec<adam_protocol::StreamEventBody>> {
    let mut events = Vec::new();
    for (id, route) in get_proxy_input_requests(session.state.as_ref()) {
        if route.kind != adam_protocol::InputRequestKind::Question {
            continue;
        }
        let Some(origin) = adam_harness::clear_context::verified_proxy_event_if_recorded(
            session.state.as_ref(),
            &id,
        )?
        else {
            continue;
        };
        if origin.turn_id != owning_turn_id {
            continue;
        }
        events.push(adam_protocol::StreamEventBody::InputResolved(
            adam_protocol::InputResolvedData {
                resolutions: vec![adam_protocol::InputResolution {
                    request_id: id,
                    kind: route.kind,
                    outcome: adam_protocol::InputResolutionOutcome::Ignored,
                    response: None,
                }],
                sequence: origin.sequence,
                step_index: origin.step_index,
                turn_id: origin.turn_id,
            },
        ));
    }
    Ok(events)
}

#[cfg(test)]
mod input_tests {
    use super::*;

    #[test]
    fn question_retirement_uses_only_exact_recorded_owner_and_never_approval_or_legacy_coordinates()
    {
        use adam_harness::pending_input_batches::PendingInputBatchEvent;
        use adam_harness::proxy_input_requests::{ProxyInputRequest, upsert_proxy_input_requests};
        let mut session = adam_harness::types::HarnessSession::default();
        for (id, kind, turn) in [
            ("own", "question", "owner"),
            ("foreign", "question", "foreign"),
            ("approval", "tool-approval", "owner"),
        ] {
            let route: ProxyInputRequest = serde_json::from_value(
                serde_json::json!({"childContinuationToken":id,"kind":kind}),
            )
            .unwrap();
            session = upsert_proxy_input_requests(&session, &[(id.into(), route)], id);
            session = session.with_state(
                adam_harness::clear_context::remember_proxy_coordinates(
                    session.state.as_ref(),
                    &[id.into()],
                    PendingInputBatchEvent {
                        sequence: 17,
                        step_index: 4,
                        turn_id: turn.into(),
                    },
                )
                .unwrap(),
            );
        }
        let legacy: ProxyInputRequest = serde_json::from_value(
            serde_json::json!({"childContinuationToken":"legacy","kind":"question"}),
        )
        .unwrap();
        session = upsert_proxy_input_requests(&session, &[("legacy".into(), legacy)], "legacy");
        let events = cancelled_proxy_question_events(&session, "owner").unwrap();
        let [adam_protocol::StreamEventBody::InputResolved(data)] = events.as_slice() else {
            panic!("only exact owning question")
        };
        assert_eq!(
            (data.sequence, data.step_index, data.turn_id.as_str()),
            (17, 4, "owner")
        );
        assert_eq!(data.resolutions.len(), 1);
        assert_eq!(data.resolutions[0].request_id, "own");
        assert_eq!(
            data.resolutions[0].outcome,
            adam_protocol::InputResolutionOutcome::Ignored
        );
        assert!(data.resolutions[0].response.is_none());
        let retired = adam_harness::proxy_input_requests::clear_all_proxy_input_requests(&session);
        assert!(
            cancelled_proxy_question_events(&retired, "owner")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn ordinary_cancellation_preserves_the_existing_durable_step_input() {
        let context = serde_json::json!({"eve.sessionId":"ordinary-session"})
            .as_object()
            .unwrap()
            .clone();
        let state = create_durable_session_state(&adam_harness::types::HarnessSession {
            session_id: "ordinary-session".into(),
            ..Default::default()
        });
        let old_input = serde_json::json!({"serializedContext":context,"sessionState":state});
        let ordinary = settlement_input(&context, &state, None);
        assert_eq!(
            ordinary, old_input,
            "no null owner field may change strict replay input"
        );
        assert!(ordinary.get("heldSignInTurnId").is_none());
        let selected = settlement_input(&context, &state, Some("held-original"));
        assert_eq!(selected["heldSignInTurnId"], "held-original");
        assert_eq!(selected["serializedContext"], ordinary["serializedContext"]);
        assert_eq!(selected["sessionState"], ordinary["sessionState"]);
    }
}
