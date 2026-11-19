//! TickTick (`adam add connection/ticktick`): Search, create, and manage your tasks and habits in
//! TickTick.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("ticktick")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `ticktick` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.ticktick.com".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "TickTick: tasks, habits, and lists.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("ticktick"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
