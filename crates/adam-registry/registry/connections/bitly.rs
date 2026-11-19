//! Bitly (`adam add connection/bitly`): Shorten links, generate QR Codes, and track performance.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("bitly")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `bitly` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://api-ssl.bitly.com/v4/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Bitly: shorten links, generate QR Codes, and track link performance.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("bitly"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
