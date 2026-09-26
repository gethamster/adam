//! Port of eve's `execution/agent-messaging.scenario.test.ts`: "continues one parked remote agent
//! with its retained conversation".
//!
//! eve spawns two real `eve dev` processes (a parent deployment and a remote deployment) connected
//! over real HTTP and drives two parent turns, asserting on the *remote child's own* event stream:
//! two `turn.started`/`session.waiting` pairs, zero `session.completed`, and a `message.completed`
//! carrying a codeword the child was told to remember on the first exchange and asked to recall on
//! the second. This drives the same real-HTTP `remote-loopback` self-loopback subagent that
//! `remote-principal-forwarding.eval.rs` and `scheduled-remote-completion.eval.rs` already
//! exercise — this fixture's own deployment plays both the parent and remote roles over a real
//! HTTP hop, instead of eve's subprocess-and-HTTP harness. The local-child half of this eve case,
//! "continues one parked child with its retained conversation and terminates it with the parent",
//! is ported directly as `adam-subagents/tests/workflow_agent_invocation.rs`'s
//! `continues_one_parked_child_with_its_retained_conversation_and_terminates_it_with_the_parent`.
//!
//! The dispatching `remote-loopback` tool call is a background action: its `action.result` (a
//! `{status, taskId, agentId}` receipt) lands inside the dispatching turn, but the `subagent.called`
//! event that names the child session follows asynchronously as a self-delivery, sometimes only
//! visible on a later turn boundary of the *same* parent session. [`wait_for_remote_child`] mirrors
//! `remote-principal-forwarding.eval.rs`'s helper of the same name to poll for it.

use adam_client::types::SendTurnOptions;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::message::StreamEventBody;
use adam_protocol::{StreamEvent, UserContent};

const REMOTE_MEMORY_MARKER: &str = "Remote memory continuation check.";
const REMOTE_MEMORY_CODEWORD: &str = "LANTERN-COMET-7319";

fn failed(error: impl std::fmt::Display) -> EvalAbort {
    EvalAbort::failed(error.to_string())
}

fn first_message() -> String {
    format!("{REMOTE_MEMORY_MARKER} Ask remote-loopback to remember a codeword and confirm it stored it.")
}

fn second_message() -> String {
    format!(
        "{REMOTE_MEMORY_MARKER} Continue the same remote-loopback agent and report its recalled codeword."
    )
}

fn subagent_called_child_session_id(events: &[StreamEvent]) -> Option<String> {
    events.iter().find_map(|event| match &event.body {
        StreamEventBody::SubagentCalled(data) if data.name == "remote-loopback" => {
            Some(data.child_session_id.clone())
        }
        _ => None,
    })
}

fn carries_codeword(events: &[StreamEvent]) -> bool {
    events.iter().any(|event| {
        let value = adam::serde_json::to_value(event).unwrap_or_default();
        value.get("type").and_then(|v| v.as_str()) == Some("message.completed")
            && value
                .get("data")
                .and_then(|data| data.get("message"))
                .is_some_and(|message| message.as_str() == Some(REMOTE_MEMORY_CODEWORD))
    })
}

/// Polls the parent session across turn boundaries until it sees `subagent.called` for
/// `remote-loopback`, since the dispatching turn only carries the tool's immediate `working`
/// receipt. Returns the child session id and the parent turn that carried the call.
async fn wait_for_remote_child(
    t: &EvalContext,
    initial_session: EvalSession,
    initial_turn: EvalTurn,
    expected_session_id: Option<&str>,
) -> Result<(String, EvalTurn), EvalAbort> {
    let mut session = initial_session;
    let mut turn = initial_turn;
    for attempt in 0..5 {
        turn.expect_ok().map_err(failed)?;
        if let Some(child_session_id) = subagent_called_child_session_id(&turn.events) {
            if expected_session_id.is_some_and(|expected| expected != child_session_id) {
                return Err(EvalAbort::failed(
                    "The parent turn did not continue the existing remote child.",
                ));
            }
            return Ok((child_session_id, turn));
        }
        if attempt == 4 {
            break;
        }
        let live = t.target().watch_turn(
            &session.session_id(),
            Some(session.client_state().stream_index),
        )?;
        turn = live.result().await?;
        session = live.session().clone();
    }
    Err(EvalAbort::failed(
        "The parent did not call remote-loopback after five turns.",
    ))
}

/// A parked remote agent, addressed by its retained `agentId`, recalls what its first exchange
/// told it.
#[adam::eval(
    description: "A parked remote agent, addressed by its retained agentId, recalls what its first exchange told it."
)]
async fn remote_memory_continuation(t: EvalContext) -> Result<(), EvalAbort> {
    // First exchange: a fresh remote dispatch.
    let first_turn = t.send_text(&first_message()).await?;
    let (child_session_id, first_turn) =
        wait_for_remote_child(&t, first_turn.session.clone(), first_turn, None).await?;

    let child_first = t
        .target()
        .watch_turn(&child_session_id, None)?
        .result()
        .await?;
    child_first.expect_ok().map_err(failed)?;
    let child_event_count = child_first.events.len() as i64;

    // Second exchange: continue the SAME remote child by its agentId.
    let second_turn = first_turn
        .session
        .send(
            UserContent::Text(second_message()),
            SendTurnOptions::default(),
        )
        .await?;
    let (_, _second_turn) = wait_for_remote_child(
        &t,
        first_turn.session.clone(),
        second_turn,
        Some(&child_session_id),
    )
    .await?;

    let child_second = t
        .target()
        .watch_turn(&child_session_id, Some(child_event_count))?
        .result()
        .await?;
    child_second.expect_ok().map_err(failed)?;

    // The child's own stream shows two turns, never a completion — the same shape eve's
    // `expectRetainedChildConversation` and the local-child Rust port both check.
    let child_events: Vec<StreamEvent> = child_first
        .events
        .iter()
        .cloned()
        .chain(child_second.events.iter().cloned())
        .collect();
    let turn_starts = child_events
        .iter()
        .filter(|event| event.event_type() == "turn.started")
        .count();
    let waits = child_events
        .iter()
        .filter(|event| event.event_type() == "session.waiting")
        .count();
    let completions = child_events
        .iter()
        .filter(|event| event.event_type() == "session.completed")
        .count();
    let failures = child_events
        .iter()
        .filter(|event| event.event_type() == "session.failed")
        .count();
    if turn_starts != 2 || waits != 2 || completions != 0 || failures != 0 {
        return Err(EvalAbort::failed(format!(
            "expected two turn.started/session.waiting pairs and no completion or failure on the \
             child's own stream: turn.started={turn_starts}, session.waiting={waits}, \
             session.completed={completions}, session.failed={failures}"
        )));
    }
    if !carries_codeword(&child_events) {
        return Err(EvalAbort::failed(
            "the child's stream never emitted the recalled codeword",
        ));
    }

    t.no_failed_actions();
    t.succeeded();
    Ok(())
}
