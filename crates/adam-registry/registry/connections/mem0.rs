//! Mem0 (`adam add connection/mem0`): Persistent memory for AI agents and assistants.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("mem0")`): the first tool
//! call runs the consent flow against the server's discovered authorization server and stores each
//! user's own grant under the `mem0` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.mem0.ai/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Mem0: store and retrieve persistent agent memory.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("mem0"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
