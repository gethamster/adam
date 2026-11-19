//! eve's scenario `agent/channels/mcp.ts`: the MCP channel, mounted through the facade
//! (`adam::channels::mcp`, eve's `eve/channels/mcp`), authenticating the principal the
//! `x-test-principal` header names.

use adam::channels::auth::AuthFn;
use adam::channels::mcp::{McpChannelInput, mcp_channel};
use adam_protocol::SessionAuthContext;

fn header_principal() -> AuthFn {
    AuthFn::new(|request: adam::channel::http::ChannelRequest| {
        let principal = request.header("x-test-principal").map(str::to_string);
        async move {
            Ok(principal.map(|principal_id| SessionAuthContext {
                attributes: Default::default(),
                authenticator: "scenario".to_string(),
                issuer: None,
                principal_id,
                principal_type: "user".to_string(),
                subject: None,
            }))
        }
    })
}

adam::export!(
    mcp_channel(McpChannelInput {
        auth: vec![header_principal()],
        route: None,
        agent_name: "mcp-agent-channel".to_string(),
        agent_description: Some("Exercises the durable MCP invocation lifecycle.".to_string()),
        agent: None,
        tools: None,
        trusted_forwarders: None,
        server_version: "0.0.0".to_string(),
    })
    .expect("the MCP channel definition is valid")
    .into_export()
);
