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
use adam_harness::input_requests::clear_pending_session_limit_prompt;
use adam_harness::proxy_input_requests::{
    clear_all_proxy_input_requests, has_proxy_input_requests,
};
use adam_harness::turn_tag_state::{get_turn_usage_state, to_usage};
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
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};
use crate::session::hydrate_durable_session;

/// What the settlement produced.
pub struct CancelledTurnSettleResult {
    pub transition: SessionStateTransition,
    pub usage: Option<TokenUsage>,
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
    let value = ctx
        .step(
            "settleCancelledTurn",
            settlement_input(serialized_context, session_state, held_signin_turn_id),
            move |_step, input| {
                let writable = writable.clone();
                let completion_log = completion_log.clone();
                async move {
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
                        .ok_or_else(|| {
                            fatal("settleCancelledTurn requires a session state.".into())
                        })?;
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
                    }))
                }
            },
        )
        .await?;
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
    settle_cancelled_turn_with_log(
        serialized_context,
        session_state,
        session_writable,
        None,
        None,
    )
    .await
}

async fn settle_cancelled_turn_with_log(
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    session_writable: &RunWritable,
    completion_log: Option<&crate::inline_completion::CompletionLog>,
    held_signin_turn_id: Option<&str>,
) -> SessionResult<CancelledTurnSettleResult> {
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
    // A descendant HITL wait already streamed this turn's waiting boundary (the proxy epilogue
    // clears the turn id); re-emitting would fabricate a turn id and duplicate the boundary.
    let already_epilogued = is_harness_between_turns(&session)
        && (held_signin_turn_id.is_some()
            || has_proxy_input_requests(durable_session.state.as_ref()));
    let owning_turn_id = if let Some(selected) = held_signin_turn_id {
        adam_harness::clear_context::held_signin_cancel_turn(&session, Some(selected))?.ok_or_else(
            || SessionError::message("The held sign-in cancellation owner is no longer available."),
        )?
    } else {
        get_pending_coordination_batch(session.state.as_ref())
            .map(|batch| batch.event.turn_id)
            .unwrap_or_else(|| session_state.emission_state.turn_id.clone())
    };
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
        let sink = create_session_event_sink(SessionEventSinkInput {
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
        });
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
        session = adam_harness::clear_context::retire_cancelled_signins(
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
    session = clear_pending_session_limit_prompt(&session);
    let state = remove_blocking_workflow_tool_runs(session.state.as_ref(), &owning_turn_id, None)
        .map_err(|error| SessionError::message(error.to_string()))?;
    session = session.with_state(state);
    let session = {
        let guard = ctx.lock();
        reconcile_session_continuation_token(&*guard, &session)
    };
    let session = set_harness_emission_state(&session, &emission_state);
    let usage = get_turn_usage_state(session.state.as_ref()).map(|state| to_usage(&state.session));
    Ok(CancelledTurnSettleResult {
        transition: SessionStateTransition {
            serialized_context: Some(serialize_context(&ctx.lock())?),
            session_state: Some(create_durable_session_state(&session)),
        },
        usage,
    })
}

#[cfg(test)]
mod input_tests {
    use super::*;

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
