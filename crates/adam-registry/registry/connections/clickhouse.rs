//! ClickHouse (`adam add connection/clickhouse`): Query and explore your ClickHouse Cloud data.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("clickhouse")`): the
//! first tool call runs the consent flow against the server's discovered authorization server and
//! stores each user's own grant under the `clickhouse` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.clickhouse.cloud/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "ClickHouse Cloud: query and explore databases and tables.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("clickhouse"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
