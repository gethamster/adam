//! context.dev (`adam add connection/context`): search, scrape, extract, and monitor live web data.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("context")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `context` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.context.dev/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "context.dev: search the live web, scrape and crawl sites, extract structured data, parse files, retrieve brand intelligence, monitor changes, and run batch jobs.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("context"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
