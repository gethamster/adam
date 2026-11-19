//! Loopback-only native client probe for a pinned external MCP reference server.
use adam_connections::{ConnectionClient, ConnectionToolExecuteOptions, ResolvedConnection};
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, CredentialOwner, McpClientConnectionDefinition,
    StaticAuthorization, TokenResult,
};
use serde_json::json;
use std::sync::Arc;

#[tokio::main]
#[allow(
    clippy::disallowed_methods,
    reason = "Explicit startup inputs for a local reference interoperability fixture"
)]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let address = std::env::args()
        .nth(1)
        .ok_or("pass the loopback reference server URL")?;
    let url = url::Url::parse(&address)?;
    if !matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")) {
        return Err("the reference probe only accepts loopback servers".into());
    }
    let token = std::env::var("ADAM_MCP_TEST_BEARER")?;
    let expect_unauthorized = std::env::var("ADAM_MCP_TEST_EXPECT_UNAUTHORIZED").is_ok();
    let authorization = StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(move |_| {
            let token = token.clone();
            Box::pin(async move {
                Ok(TokenResult {
                    token,
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    };
    let definition = McpClientConnectionDefinition {
        url: address,
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Pinned reference server".into(),
        auth: Some(ConnectionAuthDefinition::Provider(Arc::new(authorization))),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    };
    let client = adam_connections::mcp_client::McpConnectionClient::new(ResolvedConnection::new(
        "reference",
        "Pinned reference server",
        Arc::new(ConnectionDefinition::Mcp(definition)),
    ));
    let tools = match client.get_tool_metadata().await {
        Err(adam_connections::client::ConnectionToolError::Authorization(
            adam_definitions::connection::ConnectionAuthError::Required(_),
        )) if expect_unauthorized => {
            println!("native client reference probe: authorization-required passed");
            return Ok(());
        }
        result => result?,
    };
    assert!(!expect_unauthorized, "unexpected authorization success");
    assert!(tools.iter().any(|tool| tool.name == "echo"));
    let output = client
        .execute_tool(
            "echo",
            json!({"value":42}),
            ConnectionToolExecuteOptions {
                call_id: "reference-call".into(),
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(output["structuredContent"], json!({"value":42}));
    let model = adam_connections::mcp_model_output::mcp_result_model_output(&output);
    assert_eq!(
        model,
        adam_definitions::tool::ToolModelOutput::content(vec![
            adam_definitions::tool::ToolModelOutputPart::text("{\"value\":42}")
        ])
    );
    client.close().await;
    println!(
        "native client reference probe: discovery, headers, call, projection and close passed"
    );
    Ok(())
}
