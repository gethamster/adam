//! `agent/tools/call_child.ts`: a dynamic tool, exposed only while the current turn's user
//! message starts with `"Call call_child "`, that creates a brand-new session on this same
//! running server and returns its structured result. Mirrors eve's `defineDynamic({ events: {
//! "step.started": ... } })` gate exactly.
//!
//! Discovers the base URL of the server it is executing inside via the `ADAM_LOCAL_BASE_URL` env
//! var, adam's analog of eve's Vercel-deployment `VERCEL_URL`/`WORKFLOW_LOCAL_BASE_URL` env vars:
//! `crates/adam-host/src/serve.rs` sets it once the listener is bound (falling back to the
//! loopback address for a wildcard bind), and `crates/adam-evals/src/spawn.rs` sets it on the
//! spawned eval target's environment before starting it, since the spawner already knows the
//! bound host/port at that point. `runtime/recursive-client-result` exercises this end to end.
use std::sync::Arc;

use adam::serde_json::json;
use adam::{
    DynamicResolveContext, DynamicToolResult, JsonObject, JsonValue, ModelMessage, ToolContext,
    ToolDefinition, ToolError, ToolOutcome, UserContent,
};
use adam_client::Client;
use adam_client::types::{ClientOptions, SendTurnOptions};
use adam_protocol::model_message::UserMessageContent;
use adam_protocol::user_content::UserContentPart;

const CHILD_REQUEST: &str =
    "Call final_output exactly once with {\"answer\":\"client-recursion-ok\"}.";

adam::dynamic!(tools call_child_resolver);

async fn call_child_resolver(
    ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let requested = ctx
        .messages()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .iter()
        .any(|message| {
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
    // `execute` reads no per-resolve state (it discovers the host from an env var and always
    // sends the same child request), so the durable closure snapshot is empty — matching eve's
    // `dynamic-tool-transform.ts`, which hoists a callback with no referenced free variables
    // into a module-level function stamped with an empty closure.
    Ok(DynamicToolResult::Single(Arc::new(
        ToolDefinition::new_durable(
            "Create a session on this fixture and return its structured result.",
            input_schema,
            JsonObject::new(),
            Arc::new(
                |_closure: JsonObject, _input: JsonValue, _ctx: Arc<dyn ToolContext>| {
                    Box::pin(async move { execute().await })
                },
            ),
        ),
    )))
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
        "status": result.status.as_str(),
        "sessionId": created.session.session_id(),
    })))
}
