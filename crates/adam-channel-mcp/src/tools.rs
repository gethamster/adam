//! The four durable-invocation MCP tools (`createInvocationTools` in `public/channels/mcp.ts`):
//! `agent_start`, `agent_get`, `agent_update`, `agent_cancel`. Tool schemas use
//! [`rmcp::model::Tool`] so the wire shape matches the official MCP model types; the actual
//! agent-session work goes through
//! [`adam_channel::invocation::WorkflowAgentInvocationExecution`].

use std::sync::Arc;

use rmcp::model::{CallToolResult, ContentBlock, Tool, ToolAnnotations};
use serde_json::{Map as JsonObject, Value as JsonValue, json};

use crate::streamable_http_server::{McpServerTool, McpToolContext, define_mcp_tool};
use adam_channel::invocation::{
    AgentInvocation, AgentInvocationMutationResult, InvocationStartError,
    WorkflowAgentInvocationExecution, validate_idempotency_key,
};
use adam_protocol::input::InputResponse;
use adam_protocol::{JsonObject as AdamJsonObject, SessionAuthContext, UserContent};

pub use crate::streamable_http_server::{McpToolOperationError, McpToolOperationErrorCode};

// Unknown, expired, and foreign-principal invocations all read as not found so the response
// never confirms that another caller's invocation exists.
const INVOCATION_NOT_FOUND: &str =
    "Invocation not found. It may have expired or belong to another caller.";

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
        Keep invocationId and poll agent_get. Authenticated callers should persist a unique idempotencyKey \
        before starting and reuse it with identical arguments to recover a lost response. Different arguments conflict. \
        Without a key, ask the user before retrying a lost response.{public_handle_description}"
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
                        "idempotencyKey": { "type": "string", "minLength": 1, "maxLength": 128, "pattern": "^[A-Za-z0-9._:-]+$" },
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
        "agent_start" => &["message", "outputSchema", "idempotencyKey"],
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
            if arguments.contains_key("idempotencyKey") {
                let key = required_string(arguments, "idempotencyKey")?;
                validate_idempotency_key(key).map_err(|error| error.to_string())?;
            }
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

/// The four invocation tools as generic server tools (`createInvocationTools`): each keeps its
/// advertised definition from [`invocation_tools`], checks arguments with the hand-written
/// validator (UTF-8 byte bounds JSON Schema cannot express), and runs its durable operation
/// through the shared [`WorkflowAgentInvocationExecution`].
pub fn invocation_server_tools(
    execution: &WorkflowAgentInvocationExecution,
    agent_description: Option<&str>,
    public_access: bool,
) -> Vec<McpServerTool> {
    invocation_tools(agent_description, public_access)
        .into_iter()
        .map(|definition| {
            let name = definition.name.to_string();
            let validator_name = name.clone();
            let execution = execution.clone();
            define_mcp_tool(definition, move |arguments, context: McpToolContext| {
                let name = name.clone();
                let execution = execution.clone();
                async move {
                    let auth = context.auth.as_ref();
                    let invocation = match name.as_str() {
                        "agent_start" => call_agent_start(&arguments, &execution, auth).await?,
                        "agent_get" => call_agent_get(&arguments, &execution, auth).await?,
                        "agent_update" => call_agent_update(&arguments, &execution, auth).await?,
                        _ => call_agent_cancel(&arguments, &execution, auth).await?,
                    };
                    Ok(invocation_result(invocation))
                }
            })
            .with_input_validator(Arc::new(move |arguments| {
                validate_tool_arguments(&validator_name, arguments)
            }))
        })
        .collect()
}

fn operation_error(code: McpToolOperationErrorCode, message: impl Into<String>) -> crate::BoxError {
    Box::new(McpToolOperationError::new(code, message))
}

/// `requiredInvocation`: unknown, expired and foreign invocations all read as not found.
fn required_invocation(
    invocation: Option<AgentInvocation>,
) -> Result<AgentInvocation, crate::BoxError> {
    invocation
        .ok_or_else(|| operation_error(McpToolOperationErrorCode::NotFound, INVOCATION_NOT_FOUND))
}

/// `requiredMutation`.
fn required_mutation(
    result: AgentInvocationMutationResult,
) -> Result<AgentInvocation, crate::BoxError> {
    match result {
        AgentInvocationMutationResult::Success { invocation } => Ok(invocation),
        AgentInvocationMutationResult::Conflict { message } => Err(operation_error(
            McpToolOperationErrorCode::Conflict,
            format!("{message} Call agent_get to read the current state before answering again."),
        )),
        AgentInvocationMutationResult::NotFound => Err(operation_error(
            McpToolOperationErrorCode::NotFound,
            INVOCATION_NOT_FOUND,
        )),
    }
}

async fn call_agent_start(
    arguments: &JsonObject<String, JsonValue>,
    execution: &WorkflowAgentInvocationExecution,
    auth: Option<&SessionAuthContext>,
) -> Result<AgentInvocation, crate::BoxError> {
    let message = arguments
        .get("message")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            operation_error(
                McpToolOperationErrorCode::InvalidInput,
                "message is required.",
            )
        })?
        .to_string();
    let output_schema: Option<AdamJsonObject> = arguments
        .get("outputSchema")
        .and_then(JsonValue::as_object)
        .cloned();
    if let Some(schema) = &output_schema {
        validate_output_schema_complexity(schema)
            .map_err(|message| operation_error(McpToolOperationErrorCode::InvalidInput, message))?;
    }
    execution
        .create_with_key(
            auth,
            UserContent::text(message),
            output_schema,
            arguments.get("idempotencyKey").and_then(JsonValue::as_str),
        )
        .await
        .map_err(invocation_start_error)
}

fn invocation_start_error(error: crate::BoxError) -> crate::BoxError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error.as_ref());
    while let Some(current) = cause {
        if let Some(start) = current.downcast_ref::<InvocationStartError>() {
            let code = match start {
                InvocationStartError::InvalidKey | InvocationStartError::AuthenticationRequired => {
                    McpToolOperationErrorCode::InvalidInput
                }
                InvocationStartError::Conflict => McpToolOperationErrorCode::Conflict,
                InvocationStartError::Expired => McpToolOperationErrorCode::NotFound,
            };
            return operation_error(code, start.to_string());
        }
        cause = current.source();
    }
    error
}

async fn call_agent_get(
    arguments: &JsonObject<String, JsonValue>,
    execution: &WorkflowAgentInvocationExecution,
    auth: Option<&SessionAuthContext>,
) -> Result<AgentInvocation, crate::BoxError> {
    let invocation_id = required_invocation_id(arguments)?;
    required_invocation(execution.read(auth, &invocation_id).await?)
}

async fn call_agent_update(
    arguments: &JsonObject<String, JsonValue>,
    execution: &WorkflowAgentInvocationExecution,
    auth: Option<&SessionAuthContext>,
) -> Result<AgentInvocation, crate::BoxError> {
    let invocation_id = required_invocation_id(arguments)?;
    let responses_value = arguments
        .get("responses")
        .and_then(JsonValue::as_array)
        .filter(|responses| !responses.is_empty())
        .ok_or_else(|| {
            operation_error(
                McpToolOperationErrorCode::InvalidInput,
                "responses must be a non-empty array.",
            )
        })?;
    let mut responses = Vec::with_capacity(responses_value.len());
    for value in responses_value {
        let response: InputResponse = serde_json::from_value(value.clone()).map_err(|error| {
            operation_error(
                McpToolOperationErrorCode::InvalidInput,
                format!("Invalid input response: {error}"),
            )
        })?;
        responses.push(response);
    }
    required_mutation(execution.update(auth, &invocation_id, &responses).await?)
}

async fn call_agent_cancel(
    arguments: &JsonObject<String, JsonValue>,
    execution: &WorkflowAgentInvocationExecution,
    auth: Option<&SessionAuthContext>,
) -> Result<AgentInvocation, crate::BoxError> {
    let invocation_id = required_invocation_id(arguments)?;
    required_invocation(execution.cancel(auth, &invocation_id).await?)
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
    fn agent_start_accepts_a_bounded_idempotency_key() {
        let args = json!({"message": "build it", "idempotencyKey": "task-123"});
        assert!(validate_tool_arguments("agent_start", args.as_object().unwrap()).is_ok());
        for key in ["", "a b", "a/b", &"a".repeat(129)] {
            let args = json!({"message": "build it", "idempotencyKey": key});
            assert!(validate_tool_arguments("agent_start", args.as_object().unwrap()).is_err());
        }
        let tool = invocation_tools(None, false).remove(0);
        assert_eq!(
            tool.input_schema["properties"]["idempotencyKey"]["maxLength"],
            128
        );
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

    /// Calls one tool through the generic server, as `tools/call` would.
    async fn call_tool(name: &str, arguments: JsonValue) -> CallToolResult {
        use crate::streamable_http_server::{
            McpStreamableHttpServerOptions, create_mcp_streamable_http_server,
        };
        use adam_channel::http::{ChannelRequest, Outcome};
        let server = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
            name: "test".into(),
            version: "0".into(),
            instructions: None,
            tools: invocation_server_tools(&test_execution(), None, false),
            authenticate: Arc::new(|_request| {
                Box::pin(async { Outcome::Value(Some(test_auth())) })
            }),
        })
        .unwrap();
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://agent.example/mcp").unwrap(),
        )
        .with_header("accept", "application/json, text/event-stream")
        .with_header("content-type", "application/json")
        .with_json_body(&json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": { "arguments": arguments, "name": name },
        }));
        // A 2025-era request-bearing POST is answered with one SSE `message` event.
        let body = server.handle(request).await.collect_body().await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        let data = text
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .expect("an SSE data event");
        let body: JsonValue = serde_json::from_str(data).unwrap();
        serde_json::from_value(body["result"].clone()).unwrap()
    }

    #[tokio::test]
    async fn unknown_tool_name_returns_an_is_error_result() {
        let result = call_tool("agent_teleport", json!({})).await;
        assert_eq!(result.is_error, Some(true));
        assert!(result.structured_content.is_none());
        let text = serde_json::to_value(&result.content).unwrap()[0]["text"].clone();
        assert_eq!(text, "MCP error -32602: Tool agent_teleport not found");
    }

    #[tokio::test]
    async fn agent_start_without_a_message_fails_input_validation() {
        let result = call_tool("agent_start", json!({})).await;
        assert_eq!(result.is_error, Some(true));
        assert_eq!(
            result.structured_content.as_ref().unwrap()["error"]["code"],
            "invalid_input"
        );
        let text = serde_json::to_value(&result.content).unwrap()[0]["text"].clone();
        assert!(
            text.as_str()
                .unwrap()
                .starts_with("Invalid arguments for tool agent_start"),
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

    fn test_execution() -> adam_channel::invocation::WorkflowAgentInvocationExecution {
        use adam_channel::invocation::{
            WorkflowAgentInvocationExecution, WorkflowAgentInvocationExecutionInput,
        };
        use adam_channel::route_context::RouteSessionCreator;
        WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
            create_session: Arc::new(RouteSessionCreator::new(|_input| async {
                Err("not wired for this test".into())
            })),
            from: Arc::new(|_address| Err("not wired for this test".into())),
            runs: Arc::new(adam_channel::testing::EmptyInvocationRuns),
        })
    }
}
