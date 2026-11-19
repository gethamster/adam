//! PlanetScale (`adam add connection/planetscale`): Authenticated access to your PlanetScale
//! Postgres and MySQL databases.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("planetscale")`): the
//! first tool call runs the consent flow against the server's discovered authorization server and
//! stores each user's own grant under the `planetscale` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.pscale.dev/mcp/planetscale".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "PlanetScale: query Postgres and MySQL databases.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("planetscale"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
