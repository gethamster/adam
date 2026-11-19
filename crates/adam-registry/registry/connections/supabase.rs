//! Supabase (`adam add connection/supabase`): Manage databases, authentication, and storage.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("supabase")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `supabase` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.supabase.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Supabase: databases, authentication, and storage.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("supabase"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
