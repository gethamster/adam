use adam::channels::mcp::{McpChannelInput, McpUiResource, mcp_channel_with_tools};

pub fn __adam_default() -> adam::Export {
    mcp_channel_with_tools(McpChannelInput {
        auth: vec![branch_agent::agent_access::channel_auth()],
        route: None,
        agent_name: "System".into(),
        agent_description: Some("Discuss, submit, and follow authorized project work in your organization's System instance. Use system_workflow directly for shared workspace operations; use agent_start for durable delegated work.".into()),
        server_version: env!("CARGO_PKG_VERSION").into(),
    }, Some(McpUiResource::new(
        "ui://system/work.html", "System work", include_str!("../../ui/work.html"),
    ).expect("packaged System MCP App resource")), vec![branch_agent::agent_workflow::workflow_tool(None)])
    .expect("System MCP requires member authorization")
    .into_export()
}
