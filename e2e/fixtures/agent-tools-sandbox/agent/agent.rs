//! `agent/agent.ts`: the sandbox-tools smoke fixture. eve wires one programmatic mock
//! (`agent/lib/mock-responder.ts`) shared by every eval, matching an explicit directive in the
//! prompt ("run the bash command `...`", "ask the `X` subagent with message: ...", "load the `X`
//! skill") to the tool call it triggers, then echoing the REAL tool result back as the reply.
//!
//! adam's `mock.json` is a strict ordered queue of fixed replies, not a programmatic responder,
//! so the routing (which tool a directive triggers) is reproduced here as a dynamic model
//! selector — mirroring eve's directive matching, just moved into Rust — while the actual reply
//! text is a per-eval fixed script in `mock.json`. Because this fixture's tokens/paths are fixed
//! constants (not randomly generated), the exact text a real sandbox command will produce is
//! knowable ahead of time, so every wired eval's mock script is scripted with that real content.
use adam::{DynamicResolveContext, ModelMessage, ModelSelection};
use adam_protocol::model_message::{UserMessageContent, UserMessageKind};
use adam_protocol::user_content::UserContentPart;

adam::agent! {
    description: "Exercises sandbox-backed tools (bash, grep, write_file, run_python, network-probe) against a real backend.",
    model: adam::dynamic!(model select_model),
    reasoning: "high",
}

async fn select_model(ctx: DynamicResolveContext) -> Result<ModelSelection, anyhow::Error> {
    // `messages` is the full running history (oldest first), so by the second model call of a
    // turn `.last()` is a tool-result message, not the directive itself; find the most recent
    // *user* message instead so every step of a multi-step script keeps routing to the same
    // scripted mock model.
    let text = ctx
        .messages()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .iter()
        .rev()
        .find_map(user_text)
        .unwrap_or_default();
    let name = if text.contains("Ask the `shared-sandbox` subagent") {
        "sb-subagent-sharing-ask"
    } else if text.contains("child-write.txt") {
        "sb-subagent-sharing-read"
    } else if text.contains("parent-write.txt") {
        "sb-subagent-sharing-write"
    } else if text.contains("smoke-marker.txt") {
        "sb-bootstrap"
    } else if text.contains("session-marker.txt") {
        "sb-session-setup"
    } else if text.contains("hook") {
        "sb-hook-stop"
    } else if text.contains("persist") {
        "sb-session-persistence"
    } else if text.contains("eve-greet") {
        "sb-cli-install"
    } else if text.contains("curl fanout complete") {
        "sb-bash-curl-fanout"
    } else {
        "agent-tools-sandbox"
    };
    Ok(e2e_config::e2e_model_selection(name))
}

/// Text of a genuine, eval-authored user turn — never a framework-inserted `User`-role message
/// (parked-agents announcements, context instructions/state, memory loads, …), which would
/// otherwise win `.rev().find_map(user_text)` once one gets inserted mid-turn and silently
/// misroute a later step of a multi-step script.
fn user_text(message: &ModelMessage) -> Option<String> {
    match message {
        ModelMessage::User {
            content,
            kind: Some(UserMessageKind::User) | None,
            ..
        } => match content {
            UserMessageContent::Text(text) => Some(text.clone()),
            UserMessageContent::Parts(parts) => {
                let mut text = String::new();
                for part in parts {
                    if let UserContentPart::Text {
                        text: part_text, ..
                    } = part
                    {
                        text.push_str(&part_text);
                    }
                }
                Some(text)
            }
        },
        _ => None,
    }
}
