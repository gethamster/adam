// Skills e2e fixture: static markdown skills, dynamic single/multi skill resolvers, a dynamic
// skill overriding a same-named authored one, dynamic user instructions, and a durable
// prompt-prefix cache regression check that swaps in a second mock model mid-session.
//
// Mirrors eve's `agent/agent.ts`: `defineDynamic({ events: { "step.started": ... } })` on the
// `model` slot picks between the primary mock model and a "prefix" mock model based on whether
// the current turn's messages contain the literal `PREFIX_REQUEST` text
// (`agent/lib/prompt-prefix.ts`'s `PREFIX_REQUEST`, duplicated here — see
// `agent/tools/capture_prompt.rs`'s doc comment on why).
//
// adam's `adam::models::mock(name)` is a purely scripted, per-name reply catalog with no
// programmatic per-request branching (`crates/adam/src/models.rs::mock`), unlike eve's
// `mockModel({ respond })`. Since every eval in this fixture but the dynamic-instructions and
// prompt-prefix ones is tagged `"real-model"` in eve (proving a real model chooses to call
// `load_skill` from a skill's description, not a scripted certainty), a single scripted queue
// cannot serve them all: the same session-relative reply index would need different content per
// eval. So this resolver extends eve's own message-inspecting branch with additional branches,
// each selecting its own named mock queue (`mock.json` holds one script per name) keyed off the
// literal skill-request phrase the eval sends — the same "closest available primitive"
// substitution the prompt-prefix eval itself uses (see `evals/evals/skills/prompt-prefix.eval.rs`
// and `mock.json`), just extended to every skill-loading eval instead of only the prefix one.
// Every mock model still shares the one context-window value eve's `e2eSubagentConfig` resolves
// in mock mode (`MOCK_MODEL_CONTEXT_WINDOW_TOKENS = 1_000_000`), including the explicit
// `modelContextWindowTokens: 1_000_000` eve's `prefixModel` branch passes.
//
// `mock.json`'s `agent-skills-prefix` catalog carries a leading, never-observed padding entry.
// `scripted_model`'s reply index is a pure function of the whole session's authored user-message
// count (`crates/adam/src/models.rs`), not of how many times this particular named queue has
// been called — by the time this queue answers its first call (the `PREFIX_REQUEST` turn), the
// session has already authored one earlier user turn ("Say ready.") that a *different* queue
// (`agent-skills`) answered, so the index this queue sees is already 1, not 0. The padding entry
// absorbs that offset; only entries 1 (the `capture_prompt` tool call) and 2
// (`"prompt-prefix-ok"`) are ever actually selected.

const PREFIX_REQUEST: &str = "Verify the durable prompt prefix.";
const MOCK_MODEL_CONTEXT_WINDOW_TOKENS: u64 = 1_000_000;

fn mock_queue_for(messages: &[adam::ModelMessage]) -> &'static str {
    let requested_prefix_check = messages.iter().any(|message| {
        matches!(
            message,
            adam::ModelMessage::User {
                content: adam_protocol::UserMessageContent::Text(text),
                ..
            } if text == PREFIX_REQUEST
        )
    });
    if requested_prefix_check {
        return "agent-skills-prefix";
    }
    let latest_user_text = messages.iter().rev().find_map(|message| match message {
        adam::ModelMessage::User {
            content: adam_protocol::UserMessageContent::Text(text),
            ..
        } => Some(text.as_str()),
        _ => None,
    });
    match latest_user_text {
        Some(text) if text.contains("echo marker skill") => "agent-skills-echo-marker",
        Some(text) if text.contains("dynamic multi alpha") => "agent-skills-dynamic-multi",
        Some(text) if text.contains("dynamic tenant policy skill") => "agent-skills-dynamic-skill",
        Some(text) if text.contains("house rules") => "agent-skills-house-rules",
        _ => "agent-skills",
    }
}

adam::agent! {
    description: "Loads static and dynamically-resolved skills, honors dynamic user instructions, and swaps to a second mock model to verify the durable prompt prefix.",
    model: adam::dynamic!(model |ctx: adam::DynamicResolveContext| async move {
            Ok::<_, anyhow::Error>(adam::ModelSelection {
                model: adam::models::mock(mock_queue_for(&ctx.messages().await.map_err(anyhow::Error::from_boxed)?)),
                reasoning: ::std::option::Option::None,
                model_context_window_tokens: ::std::option::Option::Some(MOCK_MODEL_CONTEXT_WINDOW_TOKENS),
                model_options: ::std::option::Option::None,
            })
        }),
    reasoning: "high",
}
