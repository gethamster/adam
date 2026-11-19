//! Razorpay (`adam add connection/razorpay`): Razorpay payments, settlements, and dashboard data.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("razorpay")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `razorpay` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.razorpay.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Razorpay: payments, settlements, and dashboard data.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("razorpay"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
