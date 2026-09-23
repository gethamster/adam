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

// Bounds on caller-supplied text. The transport already caps the whole body at
// `MCP_REQUEST_BODY_MAX_BYTES`; these keep individual durable fields sane. Text bounds are
// UTF-8 bytes, matching the transport cap and the docs.
const MAX_MESSAGE_BYTES: usize = 64 * 1_024;
const MAX_RESPONSE_TEXT_BYTES: usize = 16 * 1_024;
const MAX_ID_CHARS: usize = 256;
const MAX_RESPONSES_PER_UPDATE: usize = 64;

const MAX_OUTPUT_SCHEMA_BYTES: usize = 64 * 1_024;
const MAX_OUTPUT_SCHEMA_DEPTH: usize = 32;
const MAX_OUTPUT_SCHEMA_NODES: usize = 2_048;

fn invocation_id_schema() -> JsonValue {
    json!({ "type": "string", "minLength": 1, "maxLength": MAX_ID_CHARS })
}

/// JSON Schema of the MCP input response (`MCP_INPUT_RESPONSE_SCHEMA`).
fn input_response_schema() -> JsonValue {
    json!({
        "type": "object",
        "properties": {
            "optionId": { "type": "string", "maxLength": MAX_ID_CHARS },
            "requestId": { "type": "string", "minLength": 1, "maxLength": MAX_ID_CHARS },
            "text": { "type": "string" },
        },
        "required": ["requestId"],
        "additionalProperties": false,
    })
}

/// JSON Schema of one pending input request (`MCP_INPUT_REQUEST_SCHEMA`).
fn input_request_schema() -> JsonValue {
    json!({
        "type": "object",
        "properties": {
            "action": {
                "type": "object",
                "properties": {
                    "callId": { "type": "string" },
                    "input": { "type": "object", "additionalProperties": {} },
                    "kind": { "const": "tool-call", "type": "string" },
                    "toolName": { "type": "string" },
                },
                "required": ["callId", "input", "kind", "toolName"],
                "additionalProperties": false,
            },
            "allowFreeform": { "type": "boolean" },
            "display": { "type": "string", "enum": ["confirmation", "select", "text"] },
            "kind": { "type": "string" },
            "options": { "type": "array", "items": { "type": "object" } },
            "prompt": { "type": "string" },
            "requestId": { "type": "string" },
        },
        "required": ["action", "kind", "prompt", "requestId"],
        "additionalProperties": false,
    })
}

/// One `status` variant of [`agent_invocation_output_schema`].
fn invocation_variant(status: &str, extra: JsonValue, required: &[&str]) -> JsonValue {
    let mut properties = json!({
        "createdAt": { "type": "string", "format": "date-time" },
        "expiresAt": { "type": "string", "format": "date-time" },
        "invocationId": { "type": "string" },
        "status": { "const": status, "type": "string" },
    });
    if let (Some(target), Some(extra)) = (properties.as_object_mut(), extra.as_object()) {
        target.extend(extra.clone());
    }
    let mut all_required = vec!["createdAt", "invocationId", "status"];
    all_required.extend_from_slice(required);
    json!({
        "type": "object",
        "properties": properties,
        "required": all_required,
        "additionalProperties": false,
    })
}

/// JSON Schema of the invocation state every tool returns (`AGENT_INVOCATION_OUTPUT_SCHEMA`, a
/// discriminated union on `status`).
fn agent_invocation_output_schema() -> Arc<JsonObject<String, JsonValue>> {
    let poll_after_ms = json!({ "type": "integer", "minimum": 0 });
    let result = json!({});
    let authorization = json!({
        "type": "object",
        "properties": {
            "authorization": {
                "type": "object",
                "properties": {
                    "displayName": { "type": "string" },
                    "expiresAt": { "type": "string", "format": "date-time" },
                    "instructions": { "type": "string" },
                    "url": { "type": "string", "format": "uri" },
                    "userCode": { "type": "string" },
                },
                "additionalProperties": false,
            },
            "description": { "type": "string" },
            "name": { "type": "string" },
            "webhookUrl": { "type": "string", "format": "uri" },
        },
        "required": ["description", "name"],
        "additionalProperties": false,
    });
    let schema = json!({
        "type": "object",
        "oneOf": [
            invocation_variant(
                "working",
                json!({ "pollAfterMs": poll_after_ms, "result": result }),
                &["pollAfterMs"],
            ),
            invocation_variant(
                "input_required",
                json!({
                    "inputRequests": {
                        "type": "object",
                        "additionalProperties": input_request_schema(),
                    },
                    "result": result,
                }),
                &["inputRequests"],
            ),
            invocation_variant(
                "authorization_required",
                json!({
                    "authorizations": { "type": "array", "items": authorization, "minItems": 1 },
                    "pollAfterMs": poll_after_ms,
                    "result": result,
                }),
                &["authorizations", "pollAfterMs"],
            ),
            invocation_variant("completed", json!({ "result": result }), &[]),
            invocation_variant(
                "failed",
                json!({
                    "error": {
                        "type": "object",
                        "properties": {
                            "code": { "type": "integer" },
                            "data": {},
                            "message": { "type": "string" },
                        },
                        "required": ["code", "message"],
                        "additionalProperties": false,
                    },
                }),
                &["error"],
            ),
            invocation_variant("cancelled", json!({}), &[]),
        ],
    });
    Arc::new(schema.as_object().expect("object schema").clone())
}

/// The tool definitions returned from `tools/list` (`createInvocationTools`). `public_access`
/// is set when the channel authenticated the anonymous `none()` principal: the invocation ID is
/// then a bearer capability, which the start and get descriptions say.
pub fn invocation_tools(agent_description: Option<&str>, public_access: bool) -> Vec<Tool> {
    let public_handle_description = if public_access {
        " On this public channel, the invocation ID is a bearer capability until workflow retention expires."
    } else {
        ""
    };
    let start_description = format!(
        "Starts durable work and returns an invocation handle immediately. \
        Call once per task; keep invocationId and poll agent_get. Not idempotent: if the response is lost, \
        ask the user before starting again rather than retrying.{public_handle_description}"
    );
    let description = match agent_description {
        Some(agent_description) => format!("{agent_description} {start_description}"),
        None => start_description,
    };
    let output_schema = agent_invocation_output_schema();

    vec![
        {
            let mut tool = Tool::new(
                "agent_start",
                description,
                object_schema(
                    json!({
                        "message": { "type": "string", "minLength": 1 },
                        "outputSchema": { "type": "object", "additionalProperties": {} },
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
            tool.output_schema = Some(output_schema.clone());
            tool
        },
        {
            let mut tool = Tool::new(
                "agent_get",
                format!(
                    "Reads complete durable invocation state. Wait at least pollAfterMs between calls. \
                     Terminal statuses are completed, failed, and cancelled. input_required needs agent_update; \
                     authorization_required needs the user to follow the returned authorization.{public_handle_description}"
                ),
                object_schema(
                    json!({ "invocationId": invocation_id_schema() }),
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
            tool.output_schema = Some(output_schema.clone());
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
                        "invocationId": invocation_id_schema(),
                        "responses": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": MAX_RESPONSES_PER_UPDATE,
                            "items": input_response_schema(),
                        },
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
            tool.output_schema = Some(output_schema.clone());
            tool
        },
        {
            let mut tool = Tool::new(
                "agent_cancel",
                "Requests cooperative cancellation of a non-terminal invocation. Cancellation is asynchronous \
                 and can race with completion: poll agent_get until status is terminal (cancelled, completed, \
                 or failed). Safe to call repeatedly.",
                object_schema(
                    json!({ "invocationId": invocation_id_schema() }),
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
            tool.output_schema = Some(output_schema);
            tool
        },
    ]
}

/// Validates tool arguments against the tool's strict input schema before its handler runs
/// (the MCP SDK's `registerTool` input parsing). Returns the first violation.
fn validate_tool_arguments(
    name: &str,
    arguments: &JsonObject<String, JsonValue>,
) -> Result<(), String> {
    let allowed: &[&str] = match name {
        "agent_start" => &["message", "outputSchema"],
        "agent_get" | "agent_cancel" => &["invocationId"],
        "agent_update" => &["invocationId", "responses"],
        _ => return Ok(()),
    };
    if let Some(key) = arguments
        .keys()
        .find(|key| !allowed.contains(&key.as_str()))
    {
        return Err(format!("Unrecognized key: {key:?}"));
    }
    match name {
        "agent_start" => {
            let message = required_string(arguments, "message")?;
            if message.is_empty() {
                return Err("message: Too small: expected string to have >=1 characters".into());
            }
            if message.len() > MAX_MESSAGE_BYTES {
                return Err(format!(
                    "message: must be at most {MAX_MESSAGE_BYTES} bytes when UTF-8 encoded"
                ));
            }
            if let Some(schema) = arguments.get("outputSchema")
                && !schema.is_object()
            {
                return Err("outputSchema: Invalid input: expected object".into());
            }
        }
        "agent_update" => {
            validate_id(arguments, "invocationId")?;
            let Some(responses) = arguments.get("responses").and_then(JsonValue::as_array) else {
                return Err("responses: Invalid input: expected array".into());
            };
            if responses.is_empty() || responses.len() > MAX_RESPONSES_PER_UPDATE {
                return Err(format!(
                    "responses: expected between 1 and {MAX_RESPONSES_PER_UPDATE} items"
                ));
            }
            for (index, response) in responses.iter().enumerate() {
                validate_input_response(response)
                    .map_err(|error| format!("responses.{index}.{error}"))?;
            }
        }
        _ => validate_id(arguments, "invocationId")?,
    }
    Ok(())
}

fn validate_input_response(response: &JsonValue) -> Result<(), String> {
    let Some(response) = response.as_object() else {
        return Err("Invalid input: expected object".into());
    };
    validate_id(response, "requestId")?;
    if let Some(option_id) = response.get("optionId") {
        let option_id = option_id
            .as_str()
            .ok_or("optionId: Invalid input: expected string")?;
        if option_id.chars().count() > MAX_ID_CHARS {
            return Err(format!(
                "optionId: Too big: expected string to have <={MAX_ID_CHARS} characters"
            ));
        }
    }
    if let Some(text) = response.get("text") {
        let text = text
            .as_str()
            .ok_or("text: Invalid input: expected string")?;
        if text.len() > MAX_RESPONSE_TEXT_BYTES {
            return Err(format!(
                "text: must be at most {MAX_RESPONSE_TEXT_BYTES} bytes when UTF-8 encoded"
            ));
        }
    }
    Ok(())
}

fn required_string<'a>(
    arguments: &'a JsonObject<String, JsonValue>,
    key: &str,
) -> Result<&'a str, String> {
    arguments
        .get(key)
        .and_then(JsonValue::as_str)
        .ok_or_else(|| format!("{key}: Invalid input: expected string"))
}

fn validate_id(arguments: &JsonObject<String, JsonValue>, key: &str) -> Result<(), String> {
    let length = required_string(arguments, key)?.chars().count();
    if length == 0 {
        return Err(format!(
            "{key}: Too small: expected string to have >=1 characters"
        ));
    }
    if length > MAX_ID_CHARS {
        return Err(format!(
            "{key}: Too big: expected string to have <={MAX_ID_CHARS} characters"
        ));
    }
    Ok(())
}

/// The SDK's result for arguments that fail the input schema: an `isError` text result without
/// structured content.
fn input_validation_error(name: &str, message: &str) -> CallToolResult {
    let mut result = CallToolResult::success(vec![ContentBlock::text(format!(
        "Input validation error: Invalid arguments for tool {name}: {message}"
    ))]);
    result.is_error = Some(true);
    result
}

/// Bounds a caller-supplied output schema before it reaches durable work
/// (`validateOutputSchemaComplexity`).
fn validate_output_schema_complexity(schema: &JsonObject<String, JsonValue>) -> Result<(), String> {
    let bytes = serde_json::to_vec(schema).map_or(0, |bytes| bytes.len());
    if bytes > MAX_OUTPUT_SCHEMA_BYTES {
        return Err(format!(
            "outputSchema must be at most {MAX_OUTPUT_SCHEMA_BYTES} bytes."
        ));
    }
    fn visit(value: &JsonValue, depth: usize, nodes: &mut usize) -> Result<(), String> {
        *nodes += 1;
        if *nodes > MAX_OUTPUT_SCHEMA_NODES {
            return Err(format!(
                "outputSchema must contain at most {MAX_OUTPUT_SCHEMA_NODES} nodes."
            ));
        }
        if depth > MAX_OUTPUT_SCHEMA_DEPTH {
            return Err(format!(
                "outputSchema must be at most {MAX_OUTPUT_SCHEMA_DEPTH} levels deep."
            ));
        }
        match value {
            JsonValue::Array(items) => items
                .iter()
                .try_for_each(|item| visit(item, depth + 1, nodes)),
            JsonValue::Object(entries) => entries.iter().try_for_each(|(key, entry)| {
                if key == "$ref"
                    && let Some(reference) = entry.as_str()
                    && !reference.starts_with('#')
                {
                    return Err("outputSchema external $ref values are not supported.".to_string());
                }
                visit(entry, depth + 1, nodes)
            }),
            _ => Ok(()),
        }
    }
    visit(&JsonValue::Object(schema.clone()), 0, &mut 0)
}

/// Dispatches one `tools/call` (`callTool`, folding `McpToolOperationError` and unexpected
/// failures into a structured `isError` result rather than a JSON-RPC error).
pub async fn call_tool(
    name: &str,
    arguments: &JsonObject<String, JsonValue>,
    args: &RouteHandlerArgs,
    auth: &SessionAuthContext,
) -> CallToolResult {
    if let Err(message) = validate_tool_arguments(name, arguments) {
        return input_validation_error(name, &message);
    }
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
    if let Some(schema) = &output_schema {
        validate_output_schema_complexity(schema).map_err(|message| {
            Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::InvalidInput,
                message,
            )) as crate::BoxError
        })?;
    }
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
        let tools = invocation_tools(None, false);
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
        let tools = invocation_tools(Some("Answers billing questions."), false);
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
    async fn agent_start_without_a_message_fails_input_validation() {
        let args = test_route_args();
        let auth = test_auth();
        let result = call_tool("agent_start", &JsonObject::new(), &args, &auth).await;
        assert_eq!(result.is_error, Some(true));
        assert!(result.structured_content.is_none());
        let text = serde_json::to_value(&result.content).unwrap()[0]["text"].clone();
        assert!(
            text.as_str()
                .unwrap()
                .starts_with("Input validation error: Invalid arguments for tool agent_start"),
            "{text}"
        );
    }

    #[test]
    fn output_schema_complexity_rejects_external_refs_depth_and_size() {
        let external = json!({ "$ref": "https://attacker.example/schema.json" });
        assert_eq!(
            validate_output_schema_complexity(external.as_object().unwrap()),
            Err("outputSchema external $ref values are not supported.".to_string())
        );
        let local = json!({ "$ref": "#/definitions/x" });
        assert!(validate_output_schema_complexity(local.as_object().unwrap()).is_ok());
        let mut deep = json!({});
        for _ in 0..40 {
            deep = json!({ "items": deep });
        }
        assert!(validate_output_schema_complexity(deep.as_object().unwrap()).is_err());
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
