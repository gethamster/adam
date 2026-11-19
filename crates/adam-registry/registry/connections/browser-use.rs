//! Browser Use (`adam add connection/browser-use`): Run managed browser automation tasks through
//! Browser Use's MCP server.
//!
//! Headers are read from the environment on every request (eve: a `headers` function).

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://api.browser-use.com/v3/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Browser Use: run browser automation tasks, inspect sessions, and manage browser profiles.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: Some(adam::HeadersDefinition::Resolver(std::sync::Arc::new(
            |_ctx| -> adam::BoxFuture<'static, Result<std::collections::BTreeMap<String, String>, adam::BoxError>> {
                Box::pin(async move {
                    let mut headers = std::collections::BTreeMap::new();
                    headers.insert("x-browser-use-api-key".to_string(), std::env::var("BROWSER_USE_API_KEY")?);
                    Ok(headers)
                })
            },
        ))),
        tool_call: None,
        tools: None,
    })
}
