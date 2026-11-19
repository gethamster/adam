//! Hugging Face (`adam add connection/hugging-face`): Access the Hugging Face Hub and thousands of
//! Gradio apps.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("hugging-face")`): the
//! first tool call runs the consent flow against the server's discovered authorization server and
//! stores each user's own grant under the `hugging-face` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://huggingface.co/mcp?login&gradio=none".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Hugging Face: models, datasets, Spaces, and Gradio apps on the Hub.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("hugging-face"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
