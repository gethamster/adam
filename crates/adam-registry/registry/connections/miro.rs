//! Miro (`adam add connection/miro`): Access and create content on Miro boards.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("miro")`): the first tool
//! call runs the consent flow against the server's discovered authorization server and stores each
//! user's own grant under the `miro` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.miro.com/".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Miro: read and create content on boards.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("miro"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
