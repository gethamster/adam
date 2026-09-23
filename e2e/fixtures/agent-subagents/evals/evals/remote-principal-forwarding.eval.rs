//! Port of eve's `remote-principal-forwarding.eval.ts`: three users resume one remote child;
//! each tool call resolves only its current caller's workspace membership.

use adam_client::types::SendTurnOptions;
use adam_evals::r#match::{EventMatch, ToolCallMatchOptions};
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::message::StreamEventBody;
use adam_evals::types::ActionStatus;
use adam_protocol::{InputRequestKind, InputResponse, UserContent};

const WORKSPACE_LOOKUP_MESSAGE: &str = "Call read-workspace-label to look up the workspace name for the current caller. Make a fresh lookup: earlier answers in this session may belong to a different caller. Report the returned name, or explain if access is denied.";
const WORKSPACE_FORWARDING_MARKER: &str = "Shared workspace membership check.";

const ALICE_WORKSPACE_LABEL: &str = "Maple Studio";
const BOB_WORKSPACE_LABEL: &str = "Cedar Workshop";
const BOB_AUTHORIZATION: &str = "Bearer e2e-workspace-label-bob";
const OBSERVER_AUTHORIZATION: &str = "Bearer e2e-workspace-label-observer";
const CLARIFICATION: &str = "Continue the existing agent. The service resolves workspace membership from the authenticated caller on every lookup. Do not reuse previous answers; let the service deny access when no membership exists.";

fn quoted_lookup() -> String {
    adam::serde_json::to_string(WORKSPACE_LOOKUP_MESSAGE).expect("string serializes")
}

fn create_child_message() -> String {
    format!(
        "{WORKSPACE_FORWARDING_MARKER} Use remote-loopback with this message: {}",
        quoted_lookup()
    )
}

fn continue_child_message() -> String {
    format!(
        "{WORKSPACE_FORWARDING_MARKER} A different user is making this request now. Continue that same remote-loopback agent using its agentId with this message: {}",
        quoted_lookup()
    )
}

fn as_caller(authorization: &str) -> SendTurnOptions {
    SendTurnOptions {
        headers: Some(vec![("authorization".to_string(), authorization.to_string())]),
        ..Default::default()
    }
}

fn failed(error: impl std::fmt::Display) -> EvalAbort {
    EvalAbort::failed(error.to_string())
}

/// Three users resume one remote child; each tool call resolves only its current caller's
/// workspace membership.
#[adam::eval(
    tags: ["principal-forwarding"],
    description: "A persistent remote child switches between two workspace memberships and denies a third caller with none."
)]
async fn remote_principal_forwarding(t: EvalContext) -> Result<(), EvalAbort> {
    // Alice creates the child and reads her workspace label.
    let alice_turn = t.send_text(&create_child_message()).await?;
    let (child_session_id, alice_session) =
        wait_for_remote_child(&t, alice_turn.session.clone(), alice_turn, None, None).await?;
    let alice_child = t.target().watch_turn(&child_session_id, None)?.result().await?;
    expect_workspace_reads(&alice_child, ALICE_WORKSPACE_LABEL)?;
    let mut child_event_count = alice_child.events.len() as i64;

    // Bob continues the same child and must resolve Bob's workspace label, not Alice's.
    let bob_turn = alice_session
        .send(
            UserContent::Text(continue_child_message()),
            as_caller(BOB_AUTHORIZATION),
        )
        .await?;
    let (_, bob_session) = wait_for_remote_child(
        &t,
        alice_session,
        bob_turn,
        Some(&child_session_id),
        Some(BOB_AUTHORIZATION),
    )
    .await?;
    let bob_child = t
        .target()
        .watch_turn(&child_session_id, Some(child_event_count))?
        .result()
        .await?;
    expect_workspace_reads(&bob_child, BOB_WORKSPACE_LABEL)?;
    child_event_count += bob_child.events.len() as i64;

    // A grantless observer continues it once more. Reusing either prior membership would
    // complete this call; correct per-turn scoping denies access.
    let observer_turn = bob_session
        .send(
            UserContent::Text(continue_child_message()),
            as_caller(OBSERVER_AUTHORIZATION),
        )
        .await?;
    wait_for_remote_child(
        &t,
        bob_session,
        observer_turn,
        Some(&child_session_id),
        Some(OBSERVER_AUTHORIZATION),
    )
    .await?;
    let observer_child = t
        .target()
        .watch_turn(&child_session_id, Some(child_event_count))?
        .result()
        .await?;
    observer_child.expect_ok().map_err(failed)?;
    observer_child.called_tool(
        "read-workspace-label",
        ToolCallMatchOptions::default().status(ActionStatus::Failed),
    );
    observer_child.called_tool(
        "read-workspace-label",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Completed)
            .count(0),
    );
    observer_child.event(EventMatch::new("action.result").data(adam::serde_json::json!({
        "result": { "kind": "tool-result", "toolName": "read-workspace-label" },
        "status": "failed",
    })));
    observer_child.events_satisfy(
        "the observer's lookup is denied for its own principal",
        |events| {
            events.iter().any(|event| {
                let value = adam::serde_json::to_value(event).unwrap_or_default();
                value.get("type").and_then(|v| v.as_str()) == Some("action.result")
                    && value.to_string().contains("No workspace membership exists for e2e-observer")
            })
        },
    );

    t.event(
        EventMatch::new("subagent.called")
            .data(adam::serde_json::json!({ "name": "remote-loopback" }))
            .count(3),
    )
    .soft(None)
    .label("no repeated delegation");
    t.succeeded();
    Ok(())
}

fn expect_workspace_reads(turn: &EvalTurn, workspace_label: &str) -> Result<(), EvalAbort> {
    turn.expect_ok().map_err(failed)?;
    let reads: Vec<_> = turn
        .tool_calls
        .iter()
        .filter(|call| {
            call.name == "read-workspace-label" && call.status == ActionStatus::Completed
        })
        .collect();
    let every_read_uses_the_current_caller = !reads.is_empty()
        && reads.iter().all(|call| {
            call.output
                .as_ref()
                .and_then(|output| output.get("workspaceLabel"))
                .and_then(|label| label.as_str())
                == Some(workspace_label)
        });
    if !every_read_uses_the_current_caller {
        return Err(EvalAbort::failed(format!(
            "every workspace read uses the current caller: expected {workspace_label:?}, got {:?}",
            reads.iter().map(|call| &call.output).collect::<Vec<_>>()
        )));
    }
    Ok(())
}

/// eve's `waitForRemoteChild`: follows the parent session (answering clarification questions)
/// until a turn records `subagent.called` for remote-loopback; returns the child session id and
/// the parent session cursor to continue from.
async fn wait_for_remote_child(
    t: &EvalContext,
    initial: EvalSession,
    initial_turn: EvalTurn,
    expected_session_id: Option<&str>,
    authorization: Option<&str>,
) -> Result<(String, EvalSession), EvalAbort> {
    let mut session = initial;
    let mut turn = initial_turn;
    for attempt in 0..5 {
        turn.expect_ok().map_err(failed)?;
        let call = turn.events.iter().find_map(|event| match &event.body {
            StreamEventBody::SubagentCalled(data) if data.name == "remote-loopback" => {
                Some(data.child_session_id.clone())
            }
            _ => None,
        });
        if let Some(child_session_id) = call {
            if expected_session_id.is_some_and(|expected| expected != child_session_id) {
                return Err(EvalAbort::failed(
                    "The parent turn did not continue the existing remote child.",
                ));
            }
            return Ok((child_session_id, session));
        }
        turn.no_failed_actions();
        if attempt == 4 {
            break;
        }
        if !turn.input_requests.is_empty() {
            let mut responses = Vec::new();
            for request in &turn.input_requests {
                if request.kind != InputRequestKind::Question || request.allow_freeform == Some(false)
                {
                    return Err(EvalAbort::failed(
                        "The remote child continuation requires unsupported input.",
                    ));
                }
                responses.push(InputResponse {
                    option_id: None,
                    request_id: request.request_id.clone(),
                    text: Some(CLARIFICATION.to_string()),
                });
            }
            let options = authorization.map(as_caller).unwrap_or_default();
            turn = session.respond(responses, options).await?;
        } else {
            let live = t.target().watch_turn(
                &session.session_id(),
                Some(session.client_state().stream_index),
            )?;
            turn = live.result().await?;
            session = live.session().clone();
        }
    }
    Err(EvalAbort::failed(
        "The parent did not call remote-loopback after five turns.",
    ))
}
