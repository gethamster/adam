//! Notion (`adam add connection/notion`): Search and edit Notion pages and databases over MCP or
//! OpenAPI.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("notion")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `notion` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.notion.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Notion workspace: search and edit pages and databases.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("notion"),
        )),
        // For app-scoped authentication, replace the auth block above with:
        // auth: Some(adam::ConnectionAuthDefinition::Provider(
        //     adam::connections::app_broker_authorization("notion"),
        // )),
        // Notion also supports OpenAPI; see docs/connections/openapi.md for that shape.
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
