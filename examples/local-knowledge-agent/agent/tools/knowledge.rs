//! A bounded qualification tool. The workload has a project grant, never storage credentials.
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Read,
    Write,
    Publish,
}
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub action: Action,
    pub content: Option<String>,
    pub expected_revision: Option<String>,
    pub operation_id: Option<String>,
    pub revision: Option<String>,
}
#[derive(Deserialize)]
struct Connection {
    endpoint: String,
    token: String,
    document_id: String,
}

/// Read published knowledge, write the one local scoped file, or publish its exact bytes.
#[adam::tool]
pub async fn knowledge(
    input: Input,
    context: &dyn ToolContext,
) -> Result<serde_json::Value, anyhow::Error> {
    let path = "/sandbox/knowledge/decision.md";
    scoped_file(
        "write",
        "last-session-id",
        Some(context.session().id.as_bytes()),
    )
    .await?;
    if matches!(input.action, Action::Write) {
        let content = input
            .content
            .ok_or_else(|| anyhow::anyhow!("content required"))?;
        anyhow::ensure!(content.len() <= 128 * 1024, "document exceeds limit");
        scoped_file("write", "knowledge/decision.md", Some(content.as_bytes())).await?;
        return Ok(
            serde_json::json!({"path":path,"bytes":content.len(),"sessionId":context.session().id}),
        );
    }
    let connection: Connection =
        serde_json::from_slice(&tokio::fs::read("/sandbox/connection.json").await?)?;
    anyhow::ensure!(
        connection.endpoint == "https://host.docker.internal:18784",
        "unexpected local fixture endpoint"
    );
    let (operation, body) = match input.action {
        Action::Read => ("read", serde_json::json!({"revision": input.revision})),
        Action::Publish => (
            "publish",
            serde_json::json!({
                "operationId":input.operation_id.ok_or_else(|| anyhow::anyhow!("stable operation ID required"))?,
                "expectedRevision":input.expected_revision,
                "files":[{"id":connection.document_id,"path":"decisions/review.md","content":String::from_utf8(scoped_file("read", "knowledge/decision.md", None).await?)?}]
            }),
        ),
        Action::Write => unreachable!("write returned before opening connection"),
    };
    let ca = reqwest::Certificate::from_pem(&tokio::fs::read("/sandbox/system-ca.pem").await?)?;
    let response = reqwest::Client::builder()
        .add_root_certificate(ca).no_proxy().redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(45)).build()?
        .post(format!("{}/eve/v1/mcp",connection.endpoint))
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", "tools/call")
        .header("mcp-name", "system_workflow")
        .bearer_auth(connection.token).json(&serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "system_workflow",
                "arguments": {"operation": format!("knowledge.{operation}"), "arguments": body},
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities": {},
                    "io.modelcontextprotocol/clientInfo": {"name": "local-knowledge-agent", "version": "0.1.0"}
                }
            }
        })).send().await?;
    let status = response.status();
    let result: serde_json::Value = response.json().await?;
    anyhow::ensure!(
        status.is_success(),
        "System knowledge rejected operation: {status} {result}"
    );
    anyhow::ensure!(
        result.get("error").is_none(),
        "System MCP rejected request: {result}"
    );
    let tool = &result["result"];
    anyhow::ensure!(
        tool["isError"] != true,
        "System MCP tool rejected operation: {tool}"
    );
    let envelope = &tool["structuredContent"];
    let status = envelope["httpStatus"]
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("missing System status"))?;
    anyhow::ensure!(
        (200..300).contains(&status),
        "System operation failed: {envelope}"
    );
    let result = envelope["data"].clone();
    if operation == "publish" {
        scoped_file(
            "write",
            "published-receipt.json",
            Some(&serde_json::to_vec(&result)?),
        )
        .await?;
    }
    Ok(result)
}

async fn scoped_file(operation: &str, path: &str, bytes: Option<&[u8]>) -> anyhow::Result<Vec<u8>> {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;
    let mut child = tokio::process::Command::new("/usr/local/bin/adam-openshell-file")
        .args([operation, path])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow::anyhow!("file stdin missing"))?;
    if let Some(bytes) = bytes {
        stdin.write_all(bytes).await?;
    }
    drop(stdin);
    let output = child.wait_with_output().await?;
    anyhow::ensure!(output.status.success(), "scoped file operation failed");
    Ok(output.stdout)
}
