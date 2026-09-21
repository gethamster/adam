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
use adam::{DynamicResolveContext, JsonValue, ModelMessage, ModelSelection, UserMessageContent};
use adam_protocol::user_content::UserContentPart;

adam::agent! {
    description: "Exercises sandbox-backed tools (bash, grep, write_file, run_python, network-probe) against a real backend.",
    model: adam::dynamic!(model {
        "step.started": select_model
    }),
    model_context_window_tokens: 200_000,
    reasoning: "high",
}

async fn select_model(
    _event: JsonValue,
    ctx: DynamicResolveContext,
) -> Result<ModelSelection, anyhow::Error> {
    let text = ctx.messages.last().and_then(user_text).unwrap_or_default();
    let name = if text.contains("smoke-marker.txt") {
        "sb-bootstrap"
    } else if text.contains("session-marker.txt") {
        "sb-session-setup"
    } else if text.contains("hook") {
        "sb-hook-stop"
    } else if text.contains("persist") {
        "sb-session-persistence"
    } else {
        "agent-tools-sandbox"
    };
    Ok(ModelSelection::from(adam::models::mock(name)))
}

fn user_text(message: &ModelMessage) -> Option<String> {
    match message {
        ModelMessage::User { content, .. } => match content {
            UserMessageContent::Text(text) => Some(text.clone()),
            UserMessageContent::Parts(parts) => {
                let mut text = String::new();
                for part in parts {
                    if let UserContentPart::Text { text: part_text, .. } = part {
                        text.push_str(part_text);
                    }
                }
                Some(text)
            }
        },
        _ => None,
    }
}
