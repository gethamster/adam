//! Compiled authored schemas and standalone native invocation, without a conversation loop.
use crate::forwarded_principal::McpRequestPrincipals;
use crate::streamable_http_server::{
    McpCallToolResult, McpServerTool, McpToolOperationError, McpToolOperationErrorCode,
    define_mcp_tool, tool_error,
};
use adam_channel::invoke_tool::{
    AuthoredToolDescription, InvokeToolFailureCode, InvokeToolOptions, InvokeToolRejection,
    InvokeToolResult, RouteAuthoredTools,
};
use adam_protocol::{JsonValue, ToolResultOutput};
use rmcp::model::{CallToolResult, ContentBlock, Tool};
use std::collections::HashSet;

pub(crate) fn create_published_tools(
    service: RouteAuthoredTools,
    mut descriptions: Vec<AuthoredToolDescription>,
    principals: McpRequestPrincipals,
    reserved: &HashSet<String>,
) -> Vec<McpServerTool> {
    descriptions.sort_by(|a, b| a.name.cmp(&b.name));
    let mut published = Vec::with_capacity(descriptions.len());
    for tool in descriptions {
        if reserved.contains(&tool.name) {
            tracing::warn!(tool_name=%tool.name,"MCP does not publish an authored tool whose name is reserved by the channel");
            continue;
        }
        let name = tool.name;
        let mut definition = Tool::new(name.clone(), tool.description, tool.input_schema);
        let has_output_schema = tool.output_schema.is_some();
        definition.output_schema = tool.output_schema.map(std::sync::Arc::new);
        let service = service.clone();
        let principals = principals.clone();
        published.push(define_mcp_tool(definition, move |arguments, context| {
            let service = service.clone();
            let principals = principals.clone();
            let name = name.clone();
            async move {
                let metadata = context.meta.as_ref();
                let transport = adam_protocol::traceparent::parse_traceparent(
                    metadata
                        .and_then(|meta| meta.get("traceparent"))
                        .and_then(JsonValue::as_str),
                );
                let trace_parent = adam_protocol::traceparent::read_agent_dispatch_trace_context(
                    metadata
                        .and_then(|meta| meta.get("tracestate"))
                        .and_then(JsonValue::as_str),
                    transport.as_ref(),
                )
                .or(transport);
                let result = service
                    .invoke(
                        name.clone(),
                        JsonValue::Object(arguments),
                        InvokeToolOptions {
                            auth: principals.current,
                            initiator: Some(Some(principals.initiator)),
                            abort: context.signal,
                            trace_parent,
                        },
                    )
                    .await?;
                to_call_tool_result(&name, result, has_output_schema)
            }
        }));
    }
    published
}

fn to_call_tool_result(
    name: &str,
    result: InvokeToolResult,
    has_output_schema: bool,
) -> Result<McpCallToolResult, crate::BoxError> {
    match result {
        InvokeToolResult::Completed {
            output,
            model_output,
        } => {
            let is_error = matches!(
                model_output,
                ToolResultOutput::ErrorText { .. }
                    | ToolResultOutput::ErrorJson { .. }
                    | ToolResultOutput::ExecutionDenied { .. }
            );
            let text = match model_output {
                ToolResultOutput::Text { value } | ToolResultOutput::ErrorText { value } => value,
                _ => serde_json::to_string(&output)?,
            };
            let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
            if has_output_schema || output.is_object() {
                result.structured_content = Some(output);
            }
            if is_error {
                result.is_error = Some(true);
            }
            Ok(result)
        }
        InvokeToolResult::Rejected(rejection) => {
            let (code, message) = match rejection {
                InvokeToolRejection::ApprovalRequired => (
                    McpToolOperationErrorCode::ApprovalRequired,
                    format!(
                        "The tool \"{name}\" needs a person's approval, which this MCP channel cannot ask for. Call it from a conversation instead."
                    ),
                ),
                InvokeToolRejection::AuthorizationRequired { connections } => (
                    McpToolOperationErrorCode::AuthorizationRequired,
                    format!(
                        "The tool \"{name}\" needs a sign-in to {}, which this MCP channel cannot ask for. Sign in from a conversation, then call it again.",
                        if connections.is_empty() {
                            "its connections".into()
                        } else {
                            connections.join(", ")
                        }
                    ),
                ),
                InvokeToolRejection::Denied { reason } => {
                    (McpToolOperationErrorCode::Denied, reason)
                }
            };
            Err(Box::new(McpToolOperationError::new(code, message)))
        }
        InvokeToolResult::Failed {
            code,
            message,
            error_id,
        } => Ok(tool_error(
            match code {
                InvokeToolFailureCode::InvalidInput => McpToolOperationErrorCode::InvalidInput,
                InvokeToolFailureCode::Internal => McpToolOperationErrorCode::Internal,
            },
            &message,
            error_id.as_deref(),
        )),
    }
}
