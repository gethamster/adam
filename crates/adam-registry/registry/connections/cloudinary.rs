//! Cloudinary (`adam add connection/cloudinary`): Manage, transform, and deliver your images and
//! videos.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("cloudinary")`): the
//! first tool call runs the consent flow against the server's discovered authorization server and
//! stores each user's own grant under the `cloudinary` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://asset-management.mcp.cloudinary.com/sse".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Cloudinary: manage, transform, and deliver image and video assets.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("cloudinary"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
