//! Direct MCP capabilities reuse Foundry's existing workspace API and authorization.
use crate::agent_access::{FoundryAccess, OPERATIONS};
use adam::channels::mcp::{McpServerTool, define_mcp_tool};
use serde_json::json;

/// `client` is injected by owner-boundary tests; production resolves configuration per call.
pub fn workflow_tool(client: Option<FoundryAccess>) -> McpServerTool {
    let definition = serde_json::from_value(json!({
        "name":"system_workflow",
        "description":"Work directly with your authorized System project through Foundry. Discover shared threads and documents, edit with expectedSequence, and submit revision-bound commands. Mutations require a stable operationId; retry uncertain results with identical arguments. Read current state before changing it. Use decisions.request for human review, acceptance, or release, then decisions.get for the authoritative receipt. Only the assigned person may respond through the authenticated decisionUrl; host tool approval or model prose is not a human response. No model invocation is needed for these operations.",
        "inputSchema":{"type":"object","properties":{
            "operation":{"type":"string","enum":OPERATIONS},
            "arguments":{"type":"object","description":"projects.list, threads.list, documents.list: {}. threads.get: {threadId}. threads.create: {operationId,idea,threadKind?,parentThreadIds?}. threads.command: {threadId,operationId,action,payload,expectedVersion?}. decisions.request: {operationId,threadId,expectedVersion,respondentId,expiresInSeconds?,action:review|accept|release,payload}; expiry is 60–3600 seconds, default 900. decisions.get: {decisionId}. These operations cannot submit a human response. documents.get and documents.checkpoints: {documentId}. documents.edit: {documentId,operationId,expectedSequence,find,replacement}. documents.checkpoint: {documentId,checkpointId} to read, or {documentId,operationId} to create. conversations.get: {conversationId}. conversations.create: {operationId,threadId?}. conversations.message: {conversationId,operationId,text}. Use authoritative IDs and current versions from prior results. The owning Foundry version must implement the selected operation; report rejection honestly."}
        },"required":["operation","arguments"],"additionalProperties":false},
        "annotations":{"title":"System workspace","readOnlyHint":false,"destructiveHint":true,"idempotentHint":false,"openWorldHint":true}
    })).expect("static System workflow tool schema");
    define_mcp_tool(definition, move |arguments, context| {
        let configured = client.clone();
        async move {
            let client = match configured {
                Some(client) => client,
                None => FoundryAccess::configured()?,
            };
            let auth = context
                .auth
                .as_ref()
                .ok_or("Verified agent authorization required")?;
            let operation = arguments
                .get("operation")
                .and_then(serde_json::Value::as_str)
                .ok_or("Missing operation")?;
            let input = arguments
                .get("arguments")
                .cloned()
                .ok_or("Missing arguments")?;
            let (status, body) = client.operation(auth, operation, input).await?;
            // Keep the owner's exact JSON and IDs. HTTP status adds an unambiguous retry class
            // without changing the typed domain payload; rejection is never a successful tool.
            let envelope = json!({"httpStatus":status,"data":body});
            Ok(serde_json::from_value(json!({
                "content":[{"type":"text","text":serde_json::to_string(&envelope)?}],
                "structuredContent":envelope,
                "isError":!(200..300).contains(&status)
            }))?)
        }
    })
}
