//! `agent/agent.ts`: the core session/turn lifecycle smoke fixture.
//!
//! eve wraps its mock model in `defineDynamic({ events: { "step.started": ... } })` to swap the
//! model entirely per step, based on the literal text of a user message anywhere in history:
//! `CHILD_REQUEST` switches to a model that always replies with a `final_output` tool call, and
//! `DISABLED_AGENT_TOOL_REQUEST` switches to a model that asserts the built-in `agent` tool is
//! hidden. Everything else uses the base branching mock (favorite-word recall, `call_child`
//! dispatch, or an echoing fallback).
//!
//! adam's `mock.json` script is an ordered queue rather than eve's programmatic responder, so the
//! base branching logic itself is expressed as a deterministic per-eval script in `mock.json`
//! instead of Rust; this resolver's only job is picking WHICH named mock model a step uses,
//! mirroring eve's dynamic model switch exactly.
use adam::{DynamicResolveContext, ModelMessage, ModelSelection};
use adam_protocol::model_message::UserMessageContent;
use adam_protocol::user_content::UserContentPart;

const DISABLED_AGENT_TOOL_REQUEST: &str = "E2E_DISABLED_ROOT_AGENT_TOOL";
const CHILD_REQUEST: &str =
    "Call final_output exactly once with {\"answer\":\"client-recursion-ok\"}.";

adam::agent! {
    description: "Core session/turn lifecycle smoke fixture.",
    model: adam::dynamic!(model select_model),
    // A dynamic model config does not accept a sibling `model_context_window_tokens`
    // (`adam-definitions::agent::AgentDefinition::validate`'s `DynamicModelMetadata` rule,
    // mirroring eve's type system): a mock instance is not in the gateway catalog, so every
    // branch of `select_model` authors its own context window on the returned `ModelSelection`
    // instead.
    reasoning: "high",
    limits: { session_timeout_ms: 3_600_000 },
}

async fn select_model(ctx: DynamicResolveContext) -> Result<ModelSelection, anyhow::Error> {
    let is_child = ctx
        .messages()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .iter()
        .any(|message| user_text(message).as_deref() == Some(CHILD_REQUEST));
    let is_disabled_probe = ctx
        .messages()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .iter()
        .any(|message| user_text(message).as_deref() == Some(DISABLED_AGENT_TOOL_REQUEST));
    if is_disabled_probe {
        return Ok(ModelSelection {
            model_context_window_tokens: Some(1_000_000),
            ..ModelSelection::from(adam::models::mock("agent-basic-runtime-disabled-tool"))
        });
    }
    if is_child {
        return Ok(ModelSelection {
            model_context_window_tokens: Some(1_000_000),
            ..ModelSelection::from(adam::models::mock("agent-basic-runtime-child"))
        });
    }
    // Route on the *whole* authored history, not only the latest message: once a session's
    // opening message has picked a per-eval script, every later step must keep routing to that
    // same model, even when that step's own last message is a tool result (no user text at
    // all) or a follow-up that doesn't repeat the opening message's distinguishing words (see
    // `route`'s doc comment).
    let history = ctx
        .messages()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .iter()
        .filter_map(user_text)
        .collect::<Vec<_>>()
        .join("\n");
    Ok(ModelSelection {
        model_context_window_tokens: Some(200_000),
        ..ModelSelection::from(adam::models::mock(route(&history)))
    })
}

/// Routes the base (non-child, non-disabled-probe) branch to a per-eval mock model name.
///
/// eve's base model is one programmatic responder shared by every eval, branching on message
/// content. adam's `mock.json` is a strict ordered queue instead, and eval execution order across
/// a run is not guaranteed, so a per-eval model name (each with its own small ordered script)
/// keeps every eval deterministic regardless of run order — mirroring eve's *content-based*
/// branching, just moved from the mock responder into this selector.
///
/// `text` is every authored user message in the session so far, joined by newlines — not just
/// the latest one. A single step's last message can be a tool result (`call_child`'s follow-up
/// model call, after the tool ran) or a later turn that doesn't repeat the opening message's own
/// wording (`multi-turn-session`'s "What is my favorite word?"); routing on the *last* message
/// alone would fall through to the default script mid-eval and answer with "Mock reply." instead
/// of that eval's own script — matching the intermittent "wrong default reply" failures this was
/// fixed for (see `crates/adam/src/models.rs`'s scripted-mock isolation notes).
fn route(text: &str) -> &'static str {
    let latest_user_text = text;
    if latest_user_text.contains("smoke ping") {
        "rt-text-reply"
    } else if latest_user_text.contains("id smoke") {
        "rt-stream-event-ids"
    } else if latest_user_text == "Reply with ready." {
        "rt-boundary-hook-failure"
    } else if latest_user_text.contains("Ready to chat, Alice") {
        "rt-first-chat"
    } else if latest_user_text.contains("depicts a cat") {
        "rt-image-attachment"
    } else if latest_user_text.contains("finished checking the agent details") {
        "rt-inspection-cancellation"
    } else if latest_user_text.contains("marigold")
        || latest_user_text.contains("Bob opened a separate chat")
    {
        "rt-multi-turn-session"
    } else if latest_user_text.contains("warmed up") {
        "rt-session-prewarm"
    } else if latest_user_text.contains("report-ready") {
        "rt-stale-client-cursor"
    } else if latest_user_text.starts_with("Call call_child ") {
        "rt-recursive-client-result"
    } else {
        "agent-basic-runtime"
    }
}

fn user_text(message: &ModelMessage) -> Option<String> {
    match message {
        ModelMessage::User { content, .. } => match content {
            UserMessageContent::Text(text) => Some(text.clone()),
            UserMessageContent::Parts(parts) => {
                let mut text = String::new();
                for part in parts {
                    if let UserContentPart::Text {
                        text: part_text, ..
                    } = part
                    {
                        text.push_str(part_text.as_str());
                    }
                }
                Some(text)
            }
        },
        _ => None,
    }
}
