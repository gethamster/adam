//! Mirrors eve's `agent/tools/capture_prompt.ts`: a dynamic tool present only during the turn
//! that sends the literal `PREFIX_REQUEST` text, used by the durable prompt-prefix cache
//! regression eval (`evals/evals/skills/prompt-prefix.eval.rs`) to capture the conversation
//! prefix the model saw at that point. `execute` just echoes back its `prefix` input, exactly
//! like eve's `execute: async (input) => input.prefix`.

use std::sync::Arc;

use adam::{
    DynamicResolveContext, DynamicToolResult, JsonObject, JsonValue, ModelMessage, ToolContext,
    ToolDefinition, ToolOutcome,
};
use adam_protocol::UserMessageContent;

/// The literal turn text that triggers the prompt-prefix regression check. Duplicated from
/// `agent/agent.rs`'s copy (eve shares one `agent/lib/prompt-prefix.ts` constant; adam has no
/// demonstrated contract for a plain, export-free helper module under `agent/lib/`, so the tiny
/// constant is authored directly in both slot files that need it instead).
pub const PREFIX_REQUEST: &str = "Verify the durable prompt prefix.";

fn capture_prompt_input_schema() -> JsonObject {
    serde_json::json!({
        "type": "object",
        "properties": {
            "prefix": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "role": {
                            "type": "string",
                            "enum": ["assistant", "system", "tool", "user"]
                        },
                        "text": { "type": "string" }
                    },
                    "required": ["role", "text"]
                }
            }
        },
        "required": ["prefix"]
    })
    .as_object()
    .cloned()
    .expect("object literal")
}

fn capture_prompt_tool() -> Arc<ToolDefinition> {
    Arc::new(ToolDefinition::new(
        "Capture a prompt prefix for the durable cache regression eval.",
        capture_prompt_input_schema(),
        Arc::new(|input: JsonValue, _ctx: Arc<dyn ToolContext>| {
            Box::pin(async move {
                let prefix = input.get("prefix").cloned().unwrap_or(JsonValue::Null);
                Ok(ToolOutcome::from(prefix))
            })
        }),
    ))
}

fn requested_prefix_check(ctx: &DynamicResolveContext) -> bool {
    ctx.messages.iter().any(|message| {
        matches!(
            message,
            ModelMessage::User {
                content: UserMessageContent::Text(text),
                ..
            } if text == PREFIX_REQUEST
        )
    })
}

adam::dynamic!(tools {
    "step.started": |_event, ctx: DynamicResolveContext| async move {
        Ok::<_, anyhow::Error>(if requested_prefix_check(&ctx) {
            DynamicToolResult::Single(capture_prompt_tool())
        } else {
            DynamicToolResult::None
        })
    },
});
