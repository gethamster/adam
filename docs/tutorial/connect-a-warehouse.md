---
title: "Connect a Warehouse (Optional)"
description: "Optional follow-up to the Build an Agent tutorial. Let each user connect their own warehouse over an OAuth MCP server."
---

Complete [the tutorial with sample data](./first-agent.md) first. When you have a warehouse with an
MCP server, you can connect it to the analytics assistant and let each user sign in through their
browser. That's what a connection is for. It's an MCP server the model reaches through tools, with
auth that adam drives for you.

You can complete the tutorial with the [sample dataset](./query-sample-data.md); interactive OAuth is
only needed for the integration shown on this page.

## Before you start

This integration needs:

- A warehouse account and a working MCP server for that warehouse, with its full endpoint URL.
  adam's OAuth broker (`adam-oauth`) manages credentials; it does not create a warehouse or turn a
  SQL database into an MCP server.
- Permission to authorize that server, with read-only access to the data you want the agent to
  query.
- An authenticated user on the adam session. Complete the route-auth setup in
  [Ship it](./ship-it.md#replace-placeholder_auth) before trying per-user OAuth from a web app.

If you are working through the tutorial for the first time, keep `run_sql` and
[continue to Run analysis](./run-analysis.md). You can add this integration later.

## Implement interactive authorization

adam has no `connect()` one-line shorthand the way eve's Vercel Connect integration does — there is
no managed OAuth service to register a connector with. Instead, implement `Authorization` +
`InteractiveAuthorization` for the connection yourself, against `adam-oauth`'s broker primitives
(`OAuthBroker`, `PendingStore`, discovery/PKCE/DCR) — see
[Interactive OAuth](../connections/overview.md#interactive-oauth) for the trait shapes and the
self-hosted callback mechanics (adam mints the callback URL, parks the turn durably, and resumes
once the token comes back — conceptually identical to eve's flow, just self-hosted instead of
routed through a managed connector).

## Declare the connection

Create `agent/connections/warehouse.rs`. Replace the endpoint URL with your warehouse MCP server's
actual URL, and `WarehouseAuth` with your `Authorization` implementation from the previous step:

```rust title="agent/connections/warehouse.rs"
use std::sync::Arc;
use adam_connections::definitions::mcp::define_mcp_client_connection;
use adam_definitions::connection::{ConnectionAuthDefinition, McpClientConnectionDefinition};

adam::export!(
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://your-warehouse.example/mcp".to_string(),
        description: "The team's data warehouse: run read-only SQL and list tables and columns.".to_string(),
        auth: Some(ConnectionAuthDefinition::Provider(Arc::new(WarehouseAuth::new()))),
        protocol_version_discovery: None,
        forward_principal: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
    .into_export()
);
```

The filename registers the adam connection as `"warehouse"`, with tools named
`warehouse__<tool>`. The remote server determines which tools exist; check its tool inventory and
read-only permissions before using it.

An interactive `Authorization` is user-scoped: each end-user authorizes in their own browser, and
adam resolves that user's token before a tool call. The eve channel's route auth must map the
signed-in app user to a `User` principal. `local_dev()`, a runtime token, or `placeholder_auth()`
cannot supply that identity; those sessions fail with a `principal_required` reason before OAuth
starts. For a shared app credential, see
[app vs. user auth](../connections/overview.md#choose-app-vs-user-auth).

## Deploy and try it

Deploy the updated app so the authenticated web app includes the new connection — see
[Deployment](../guides/deployment/overview.md). Then open the deployment, sign in with the
credentials configured in [Ship it](./ship-it.md#replace-placeholder_auth), and create a new session.
Your local dev server bypasses browser login and uses `local_dev()`; restarting the server alone
does not provide the user identity this connection requires.

From your authenticated app, ask the agent to inspect the warehouse's available tables and then
query a table you have access to. Use the server's schema rather than assuming it has the
tutorial's `orders` and `customers` tables.

If the user has not authorized the connector, the turn parks and the channel shows a sign-in link.
Complete authorization in the browser; after the callback succeeds, the turn resumes and retries
the tool call. Later calls use the existing grant while it remains valid. See
[MCP connection troubleshooting](../connections/mcp.md#troubleshooting) if registration succeeds but
the tool cannot connect.

## The token never reaches the model

Right before each request to the MCP server, adam resolves the bearer and sends it as
`Authorization: Bearer <token>`. The model sees tool names, descriptions, and results. The
credential stays in the app process.

Gate the connection behind approval (`approval: Some(adam::approval::once())`) or narrow which
tools the model sees (a `ToolFilter`) when needed. See [MCP connections](../connections/mcp.md).

→ Return to the tutorial: [Run analysis](./run-analysis.md)

Learn more: [MCP connections](../connections/mcp.md) · [Authentication](../guides/auth-and-route-protection.md)
