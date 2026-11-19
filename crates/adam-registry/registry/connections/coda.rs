//! Coda (`adam add connection/coda`): Create, search, and update docs and tables.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("coda")`): the first tool
//! call runs the consent flow against the server's discovered authorization server and stores each
//! user's own grant under the `coda` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://coda.io/apis/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Coda: create, search, and update docs and tables.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("coda"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
