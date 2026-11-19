//! Zomato (`adam add connection/zomato`): Online food ordering and delivery through Zomato.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("zomato")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `zomato` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp-server.zomato.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Zomato: food ordering and delivery.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("zomato"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
