//! The four durable-invocation MCP tools (`createInvocationTools` in `public/channels/mcp.ts`):
//! `agent_start`, `agent_get`, `agent_update`, `agent_cancel`. Tool schemas use
//! [`rmcp::model::Tool`] so the wire shape matches the official MCP model types; the actual
//! agent-session work goes through [`crate::invocation`].

use std::sync::Arc;

use rmcp::model::{CallToolResult, ContentBlock, Tool, ToolAnnotations};
use serde_json::{Map as JsonObject, Value as JsonValue, json};

use adam_channel::routes::RouteHandlerArgs;
use adam_protocol::input::InputResponse;
use adam_protocol::{JsonObject as AdamJsonObject, SessionAuthContext};

use crate::invocation::{self, AgentInvocation};

/// Stable, client-actionable reason a tool call was rejected before it could return a result
/// (`McpToolOperationErrorCode`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpToolOperationErrorCode {
    InvalidInput,
    NotFound,
    Conflict,
    Internal,
}

impl McpToolOperationErrorCode {
    fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::Internal => "internal",
        }
    }
    /// Only `conflict` is retryable: the caller re-reads state and tries again.
    fn retryable(self) -> bool {
        matches!(self, Self::Conflict)
    }
}

/// Thrown by tool handlers to produce a structured `isError` result (`McpToolOperationError`).
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct McpToolOperationError {
    pub code: McpToolOperationErrorCode,
    pub message: String,
}

impl McpToolOperationError {
    pub fn new(code: McpToolOperationErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

// Unknown, expired, and foreign-principal invocations all read as not found so the response
// never confirms that another caller's invocation exists.
const INVOCATION_NOT_FOUND: &str =
    "Invocation not found. It may have expired or belong to another caller.";

fn tool_error(
    code: McpToolOperationErrorCode,
    message: &str,
    error_id: Option<&str>,
) -> CallToolResult {
    let text = match error_id {
        Some(id) => format!("{message} (errorId: {id})"),
        None => message.to_string(),
    };
    let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
    result.is_error = Some(true);
    result.structured_content = Some(json!({
        "error": {
            "code": code.as_str(),
            "errorId": error_id,
            "message": message,
            "retryable": code.retryable(),
        }
    }));
    result
}

fn invocation_result(invocation: AgentInvocation) -> CallToolResult {
    let structured = serde_json::to_value(&invocation).unwrap_or(JsonValue::Null);
    let text = serde_json::to_string(&structured).unwrap_or_default();
    let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
    result.structured_content = Some(structured);
    result
}

fn object_schema(properties: JsonValue, required: &[&str]) -> Arc<JsonObject<String, JsonValue>> {
    let schema = json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    });
    Arc::new(schema.as_object().expect("object schema").clone())
}

/// The tool definitions returned from `tools/list` (`createInvocationTools`, minus the
/// public-access caveat text eve appends when the channel has no real auth — adam surfaces that
/// distinction through `agent_description` instead, kept simple here).
pub fn invocation_tools(agent_description: Option<&str>) -> Vec<Tool> {
    let start_description = "Starts durable work and returns an invocation handle immediately. \
        Call once per task; keep invocationId and poll agent_get. Not idempotent: if the response is lost, \
        ask the user before starting again rather than retrying.";
    let description = match agent_description {
        Some(agent_description) => format!("{agent_description} {start_description}"),
        None => start_description.to_string(),
    };

    vec![
        {
            let mut tool = Tool::new(
                "agent_start",
                description,
                object_schema(
                    json!({
                        "message": { "type": "string", "minLength": 1 },
                        "outputSchema": { "type": "object" },
                    }),
                    &["message"],
                ),
            );
            tool.annotations = Some(ToolAnnotations::from_raw(
                None,
                Some(false),
                Some(true),
                Some(false),
                Some(true),
            ));
            tool
        },
        {
            let mut tool = Tool::new(
                "agent_get",
                "Reads complete durable invocation state. Wait at least pollAfterMs between calls. \
                 Terminal statuses are completed, failed, and cancelled. input_required needs agent_update; \
                 authorization_required needs the user to follow the returned authorization.",
                object_schema(
                    json!({ "invocationId": { "type": "string", "minLength": 1 } }),
                    &["invocationId"],
                ),
            );
            tool.annotations = Some(ToolAnnotations::from_raw(
                None,
                Some(true),
                Some(false),
                Some(true),
                Some(false),
            ));
            tool
        },
        {
            let mut tool = Tool::new(
                "agent_update",
                "Answers the pending input batch on an input_required invocation. Include one response per \
                 entry in inputRequests, each keyed by its requestId, in a single call; partial batches are \
                 rejected. Returns the current invocation state; repeating the same accepted answers is safe.",
                object_schema(
                    json!({
                        "invocationId": { "type": "string", "minLength": 1 },
                        "responses": { "type": "array", "minItems": 1, "items": { "type": "object" } },
                    }),
                    &["invocationId", "responses"],
                ),
            );
            tool.annotations = Some(ToolAnnotations::from_raw(
                None,
                Some(false),
                Some(true),
                Some(false),
                Some(true),
            ));
            tool
        },
        {
            let mut tool = Tool::new(
                "agent_cancel",
                "Requests cooperative cancellation of a non-terminal invocation. Cancellation is asynchronous \
                 and can race with completion: poll agent_get until status is terminal (cancelled, completed, \
                 or failed). Safe to call repeatedly.",
                object_schema(
                    json!({ "invocationId": { "type": "string", "minLength": 1 } }),
                    &["invocationId"],
                ),
            );
            tool.annotations = Some(ToolAnnotations::from_raw(
                None,
                Some(false),
                Some(true),
                Some(true),
                Some(false),
            ));
            tool
        },
    ]
}

/// Dispatches one `tools/call` (`callTool`, folding `McpToolOperationError` and unexpected
/// failures into a structured `isError` result rather than a JSON-RPC error).
pub async fn call_tool(
    name: &str,
    arguments: &JsonObject<String, JsonValue>,
    args: &RouteHandlerArgs,
    auth: &SessionAuthContext,
) -> CallToolResult {
    let outcome = match name {
        "agent_start" => call_agent_start(arguments, args, auth).await,
        "agent_get" => call_agent_get(arguments, args).await,
        "agent_update" => call_agent_update(arguments, args).await,
        "agent_cancel" => call_agent_cancel(arguments, args).await,
        other => {
            return tool_error(
                McpToolOperationErrorCode::NotFound,
                &format!("Unknown tool {other:?}."),
                None,
            );
        }
    };
    match outcome {
        Ok(invocation) => invocation_result(invocation),
        Err(error) => match error.downcast::<McpToolOperationError>() {
            Ok(operation_error) => tool_error(operation_error.code, &operation_error.message, None),
            Err(error) => {
                let error_id = uuid::Uuid::new_v4().to_string();
                tracing::error!(error_id, error = %error, "MCP tool call failed");
                tool_error(
                    McpToolOperationErrorCode::Internal,
                    "The server could not complete this tool call.",
                    Some(&error_id),
                )
            }
        },
    }
}

async fn call_agent_start(
    arguments: &JsonObject<String, JsonValue>,
    args: &RouteHandlerArgs,
    auth: &SessionAuthContext,
) -> Result<AgentInvocation, crate::BoxError> {
    let message = arguments
        .get("message")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::InvalidInput,
                "message is required.",
            )) as crate::BoxError
        })?
        .to_string();
    let output_schema: Option<AdamJsonObject> = arguments
        .get("outputSchema")
        .and_then(JsonValue::as_object)
        .cloned();
    invocation::create_invocation(args, auth.clone(), message, output_schema).await
}

async fn call_agent_get(
    arguments: &JsonObject<String, JsonValue>,
    args: &RouteHandlerArgs,
) -> Result<AgentInvocation, crate::BoxError> {
    let invocation_id = required_invocation_id(arguments)?;
    invocation::read_invocation_by_id(args, &invocation_id)
        .await?
        .ok_or_else(|| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::NotFound,
                INVOCATION_NOT_FOUND,
            )) as crate::BoxError
        })
}

async fn call_agent_update(
    arguments: &JsonObject<String, JsonValue>,
    args: &RouteHandlerArgs,
) -> Result<AgentInvocation, crate::BoxError> {
    let invocation_id = required_invocation_id(arguments)?;
    let responses_value = arguments
        .get("responses")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::InvalidInput,
                "responses must be a non-empty array.",
            )) as crate::BoxError
        })?;
    if responses_value.is_empty() {
        return Err(Box::new(McpToolOperationError::new(
            McpToolOperationErrorCode::InvalidInput,
            "responses must be a non-empty array.",
        )));
    }
    let mut responses = Vec::with_capacity(responses_value.len());
    for value in responses_value {
        let response: InputResponse = serde_json::from_value(value.clone()).map_err(|error| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::InvalidInput,
                format!("Invalid input response: {error}"),
            )) as crate::BoxError
        })?;
        responses.push(response);
    }
    invocation::update_invocation(args, &invocation_id, responses)
        .await?
        .ok_or_else(|| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::NotFound,
                INVOCATION_NOT_FOUND,
            )) as crate::BoxError
        })
}

async fn call_agent_cancel(
    arguments: &JsonObject<String, JsonValue>,
    args: &RouteHandlerArgs,
) -> Result<AgentInvocation, crate::BoxError> {
    let invocation_id = required_invocation_id(arguments)?;
    invocation::cancel_invocation(args, &invocation_id)
        .await?
        .ok_or_else(|| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::NotFound,
                INVOCATION_NOT_FOUND,
            )) as crate::BoxError
        })
}

fn required_invocation_id(
    arguments: &JsonObject<String, JsonValue>,
) -> Result<String, crate::BoxError> {
    arguments
        .get("invocationId")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::InvalidInput,
                "invocationId is required.",
            )) as crate::BoxError
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_the_four_invocation_tools_with_valid_schemas() {
        let tools = invocation_tools(None);
        let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_ref()).collect();
        assert_eq!(
            names,
            ["agent_start", "agent_get", "agent_update", "agent_cancel"]
        );
        for tool in &tools {
            assert_eq!(
                tool.input_schema.get("type").and_then(JsonValue::as_str),
                Some("object")
            );
            assert!(tool.annotations.is_some());
        }
    }

    #[test]
    fn agent_start_description_includes_the_agent_description_when_given() {
        let tools = invocation_tools(Some("Answers billing questions."));
        let start = tools
            .iter()
            .find(|tool| tool.name == "agent_start")
            .unwrap();
        assert!(
            start
                .description
                .as_ref()
                .unwrap()
                .starts_with("Answers billing questions.")
        );
    }

    #[test]
    fn required_invocation_id_rejects_missing_or_empty_values() {
        let empty = JsonObject::new();
        assert!(required_invocation_id(&empty).is_err());

        let mut with_blank = JsonObject::new();
        with_blank.insert("invocationId".to_string(), JsonValue::String(String::new()));
        assert!(required_invocation_id(&with_blank).is_err());

        let mut with_value = JsonObject::new();
        with_value.insert(
            "invocationId".to_string(),
            JsonValue::String("inv-1".into()),
        );
        assert_eq!(required_invocation_id(&with_value).unwrap(), "inv-1");
    }

    #[tokio::test]
    async fn unknown_tool_name_returns_a_structured_not_found_error() {
        let args = test_route_args();
        let auth = test_auth();
        let result = call_tool("agent_teleport", &JsonObject::new(), &args, &auth).await;
        assert_eq!(result.is_error, Some(true));
        let structured = result.structured_content.unwrap();
        assert_eq!(structured["error"]["code"], "not_found");
    }

    #[tokio::test]
    async fn agent_start_without_a_message_is_a_structured_invalid_input_error() {
        let args = test_route_args();
        let auth = test_auth();
        let result = call_tool("agent_start", &JsonObject::new(), &args, &auth).await;
        assert_eq!(result.is_error, Some(true));
        let structured = result.structured_content.unwrap();
        assert_eq!(structured["error"]["code"], "invalid_input");
    }

    fn test_auth() -> SessionAuthContext {
        SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test".to_string(),
            issuer: None,
            principal_id: "user-1".to_string(),
            principal_type: "user".to_string(),
            subject: None,
        }
    }

    fn test_route_args() -> RouteHandlerArgs {
        use std::sync::Arc;
        adam_channel::routes::RouteHandlerArgs {
            from: Arc::new(|_address| Err("not wired for this test".into())),
            resolve_session: Arc::new(|_address| Box::pin(async { Ok(None) })),
            attach_session: Arc::new(|_id| unimplemented!("not needed for this test")),
            to: Arc::new(|_channel, _target| unimplemented!("not needed for this test")),
            params: Default::default(),
            wait_until: Arc::new(|_task| {}),
            request_ip: None,
            extensions: Default::default(),
        }
    }
}
