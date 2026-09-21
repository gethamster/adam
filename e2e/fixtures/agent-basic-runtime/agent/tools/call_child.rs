//! `agent/tools/call_child.ts`: a dynamic tool, exposed only while the current turn's user
//! message starts with `"Call call_child "`, that creates a brand-new session on this same
//! running server and returns its structured result. Mirrors eve's `defineDynamic({ events: {
//! "step.started": ... } })` gate exactly.
//!
//! TODO(adam-definitions): `ToolContext` (crates/adam-definitions/src/tool.rs) exposes no way for
//! a running tool to discover the base URL/port of the server it is currently executing inside,
//! so this cannot reliably recurse into *this* session's own address the way eve's tool does via
//! `VERCEL_URL`/`WORKFLOW_LOCAL_BASE_URL` (both Vercel-deployment-specific env vars with no adam
//! analog wired by the dev server or by `adam-evals`' spawned target). Best effort: read an
//! `ADAM_LOCAL_BASE_URL` env var (not set by the eval harness today), falling back to the adam
//! dev-server default port. `runtime/recursive-client-result` is `t.skip`'d for this reason; every
//! other eval never triggers this tool (nothing else sends a `"Call call_child "`-prefixed
//! message), so the stubbed base URL never actually runs there.
use std::sync::Arc;

use adam::serde_json::json;
use adam::{
    DynamicResolveContext, DynamicToolResult, JsonValue, ModelMessage, ToolContext,
    ToolDefinition, ToolError, ToolOutcome, UserContent,
};
use adam_client::Client;
use adam_client::types::{ClientOptions, SendTurnOptions};
use adam_protocol::model_message::UserMessageContent;
use adam_protocol::user_content::UserContentPart;

const CHILD_REQUEST: &str =
    "Call final_output exactly once with {\"answer\":\"client-recursion-ok\"}.";

adam::dynamic!(tools {
    "step.started": call_child_resolver
});

async fn call_child_resolver(
    _event: JsonValue,
    ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let requested = ctx.messages.iter().any(|message| {
        user_text(message)
            .map(|text| text.starts_with("Call call_child "))
            .unwrap_or(false)
    });
    if !requested {
        return Ok(DynamicToolResult::None);
    }
    let input_schema = json!({
        "type": "object",
        "properties": {},
        "additionalProperties": false,
    })
    .as_object()
    .expect("object literal")
    .clone();
    Ok(DynamicToolResult::Single(Arc::new(ToolDefinition::new(
        "Create a session on this fixture and return its structured result.",
        input_schema,
        Arc::new(|_input: JsonValue, _ctx: Arc<dyn ToolContext>| {
            Box::pin(async move { execute().await })
        }),
    ))))
}

/// Reads visible text out of a user-role history message (system/assistant/tool messages never
/// match the `"Call call_child "` gate, so only `User` is handled).
fn user_text(message: &ModelMessage) -> Option<String> {
    match message {
        ModelMessage::User { content, .. } => match content {
            UserMessageContent::Text(text) => Some(text.clone()),
            UserMessageContent::Parts(parts) => {
                let mut text = String::new();
                for part in parts {
                    if let UserContentPart::Text { text: part_text, .. } = part {
                        text.push_str(part_text.as_str());
                    }
                }
                Some(text)
            }
        },
        _ => None,
    }
}

async fn execute() -> Result<ToolOutcome, ToolError> {
    let host = std::env::var("ADAM_LOCAL_BASE_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:3000".to_string());
    let client = Client::new(ClientOptions::new(host));
    let output_schema = json!({
        "type": "object",
        "properties": { "answer": { "type": "string", "const": "client-recursion-ok" } },
        "required": ["answer"],
        "additionalProperties": false,
    })
    .as_object()
    .expect("object literal")
    .clone();
    let created = client
        .sessions
        .create(
            UserContent::Text(CHILD_REQUEST.to_string()),
            SendTurnOptions {
                output_schema: Some(output_schema),
                ..Default::default()
            },
        )
        .await
        .map_err(|error| ToolError::message(error.to_string()))?;
    let result = created
        .response
        .result::<JsonValue>()
        .await
        .map_err(|error| ToolError::message(error.to_string()))?;
    Ok(ToolOutcome::Value(json!({
        "data": result.data,
        "status": format!("{:?}", result.status),
        "sessionId": created.session.session_id(),
    })))
}
