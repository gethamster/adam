//! Todoist (`adam add connection/todoist`): Search, complete, and manage your tasks in Todoist.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("todoist")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `todoist` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://ai.todoist.net/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Todoist: search, complete, and manage tasks.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("todoist"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
