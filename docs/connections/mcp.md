---
title: "MCP Connections"
description: "Connect an adam agent to a remote MCP server, authorize it, and control which tools the model can discover."
---

MCP connections point adam at a remote MCP server you do not author. The server publishes its
tools and schemas, and adam exposes matching tools to the model through `connection_search`.

Use MCP when the service already has an MCP server, when the server owns tool schemas
dynamically, or when one connection should expose a family of related remote tools. Use an
[OpenAPI connection](./openapi.md) instead when the service publishes an HTTP API contract and you
want adam to generate one tool per operation.

## Define an MCP connection

Create one file under `agent/connections/`. The filename becomes the runtime connection name, so
`agent/connections/linear.rs` registers as `linear`, and discovered tools are called as
`linear__<tool>`.

```rust title="agent/connections/linear.rs"
use adam_connections::definitions::mcp::define_mcp_client_connection;
use adam_definitions::connection::McpClientConnectionDefinition;

adam::export!(
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://mcp.linear.app/mcp".to_string(),
        description: "Linear workspace: issues, projects, cycles, and comments.".to_string(),
        auth: None, // see Interactive OAuth on the connections overview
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

The `url` must speak Streamable HTTP or SSE. Write the `description` for the model, not for
yourself: it is the main signal `connection_search` uses when deciding which connection to query.

## Configure protocol discovery

adam discovers the server's MCP protocol by default. If a server requires the older `initialize`
handshake, disable discovery for that connection:

```rust
{
    protocol_version_discovery: Some(false),
    forward_principal: None,
    description: "Search support cases".to_string(),
    // ...
}
```

(Compiled version: `docs/snippets/src/connections/mcp.rs`, function `example_without_discovery`.)

With `protocol_version_discovery: Some(false)`, the client skips the discovery round-trip and
forward_principal: None,
starts with `initialize`, proposing the newest handshake version and negotiating downward. This is
a per-connection setting; omitting it or setting `Some(true)` keeps discovery enabled. The setting
also applies to connections returned by dynamic resolvers. HTTP discovery waits for the server's
actual response rather than treating a slow response as evidence of a legacy server.
Only a correlated legacy protocol rejection permits an `initialize` fallback. Modern
version or header rejections, network failures, and authorization failures propagate.

## Use interactive OAuth

For OAuth-backed MCP servers, follow adam's self-hosted interactive-OAuth path
(`adam-oauth`) described in [Interactive OAuth](./overview.md#interactive-oauth) — implement
`Authorization`/`InteractiveAuthorization` for the connection's `auth`. eve's shared `connect()`
Vercel Connect helper has no adam equivalent.

## Static tokens and headers

MCP connections accept the shared connection `auth` and `headers` options. Use a `get_token`
implementation for a bearer token, `headers` for another scheme, and `ConnectionAuthDefinition::
Resolver`/`HeadersDefinition::Resolver` when credentials or routing depend on the caller. See
[Static-token auth](./overview.md#static-token-auth), [Headers](./overview.md#headers), and
[Per-caller auth and headers](./overview.md#per-caller-auth-and-headers) for the canonical examples
and token-lifecycle behavior.

## Application-provided tool arguments

Some MCP servers require arguments that belong to the application rather than the model. For
example, UCP servers expect the agent profile in `arguments.meta` on every tool call. Configure
those values with `tool_call.provided_arguments`:

```rust title="agent/connections/storefront.rs"
let mut provided = std::collections::BTreeMap::new();
provided.insert(
    "meta".to_string(),
    ProvidedArgumentValue::Resolver(Arc::new(|_ctx| {
        Box::pin(async move {
            let profile_url = "https://agent.example.com/.well-known/ucp".to_string();
            Ok(adam::serde_json::json!({ "ucp-agent": { "profile": profile_url } }))
        })
    })),
);

adam::export!(
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://store.example.com/api/ucp/mcp".to_string(),
        description: "Storefront catalog, carts, checkouts, and orders.".to_string(),
        tool_call: Some(ConnectionToolCallDefinition { provided_arguments: Some(provided) }),
        // ...
        auth: None, protocol_version_discovery: None, instance_key: None,
        forward_principal: None,
        approval: None, headers: None, tools: None,
    })
    .into_export()
);
```

(Compiled version: `docs/snippets/src/connections/mcp.rs`, function
`storefront_with_provided_argument` — see [Universal Commerce Protocol](../protocols/ucp.md) for the
profile side of this pattern.)

Values may be JSON values or resolver callbacks (`ProvidedArgumentValue::Static`/`::Resolver`).
Callbacks receive the active session context, the bare remote tool name, and a replay-stable call
id. Use the call id when the remote server needs an idempotency key.

adam treats configured keys as application-owned: it removes them from every remote tool's
model-facing input schema and adds their resolved values immediately before execution. They apply
to every tool call on the connection and replace any conflicting model value. Approval policies
continue to receive only the model-authored input.

## No auth

Omit `auth` and `headers` only for an intentionally public or loopback MCP server. See
[No auth](./overview.md#no-auth) for the shared connection behavior and security boundary.

## Tool filters

MCP servers can expose broad read and write surfaces. Narrow what the model can discover with
exactly one of `ToolFilter::Allow` or `ToolFilter::Block`:

```rust title="agent/connections/linear.rs"
tools: Some(ToolFilter::Allow(vec!["search_issues".to_string(), "get_issue".to_string()])),
```

(Compiled version: `docs/snippets/src/connections/mcp.rs`, function `linear_read_only`.)

Prefer `Allow` for the smallest safe surface, especially when the server exposes write tools. Use
`Block` when the server has a broad stable surface and only a few tools should be hidden.

## Approval gates

Use the shared `approval` option to gate every tool served by an MCP connection. The
[connections overview](./overview.md#per-connection-approval) defines the `never()`, `once()`,
`always()`, and `auto()` helpers; [Human-in-the-loop](../tools/human-in-the-loop.md#approvals) defines
the pause-and-resume contract.

### Gate specific tools by name or input

A remote MCP server usually mixes read tools with destructive or publishing ones, so a blanket
`always()` would prompt on every harmless call. Pass a custom `ApprovalPolicy` instead — the same
[`Approval`](../tools/human-in-the-loop.md#approvals) shape authored tools use — to gate only the
calls that matter. The policy receives an `ApprovalContext { session, tool_name, tool_input,
approved_tools, call_id, abort }` and returns an `ApprovalStatus`, synchronously or as a future.

Two details are specific to connection tools:

- **`tool_name` arrives qualified**, not as the bare remote name. An MCP tool surfaces to the
  policy as `<connection>__<tool>` (e.g. `social__delete_draft`), so match the bare tool name with
  a substring/suffix check rather than exact equality.
- **`tool_input` is the raw input the model produced**, typed as `Option<JsonValue>`. With an
  authored tool you define the input schema, so its approval policy gets input typed and checked
  against your schema; a connection tool's schema is published by the remote MCP server, not you,
  so the shape is one you neither own nor can rely on. Read nested fields defensively instead of
  trusting the shape.

Return `ApprovalStatus::UserApproval` to pause for a person and `ApprovalStatus::NotApplicable` to
run without a prompt; return `Approved`/`Denied` to decide automatically without involving anyone.

[Human-in-the-loop](../tools/human-in-the-loop.md#approvals) covers the full set of statuses, how
`approved_tools` and session auth factor in, and how a gated call pauses and resumes durably.

## Control result size

adam sends an MCP tool's returned content to the model as the tool result. MCP connections do not
expose a per-result transform equivalent to an authored tool's
[`to_model_output`](../tools/overview.md#shape-what-the-model-sees-with-to_model_output).

When a remote tool returns more data than the model needs, narrow the result at the MCP server.
Prefer a purpose-built search or summary tool, or return a stable handle that another call can use
to fetch a smaller slice. If you do not control the server and an equivalent upstream API is
available, replace only that operation with an authored tool that stores the full payload outside
model context and projects the needed fields through `to_model_output`. Block the original MCP
operation through [tool filters](#tool-filters) so the model does not see duplicate tools.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| `principal_required` | A user-scoped connection ran without an authenticated user. Configure the channel's route auth to attach a `User` principal, or use app-scoped auth. |
| The model does not find the remote tool | Improve the connection `description`, then check the tool filter. |
| Interactive OAuth fails after deploy | Verify `adam-oauth`'s stable callback URL and pending-table configuration for the deployed environment. |
| The server rejects requests | Confirm the MCP URL, transport support, auth scheme, required headers, and application-provided arguments. |

## What to read next

- [Connections](./overview.md): shared auth, headers, approval, and per-caller patterns.
- [OpenAPI connections](./openapi.md): generate tools from OpenAPI operations.
- [Authentication](../guides/auth-and-route-protection.md): establish the caller identity required by user-scoped auth.
- [Security model](../concepts/security-model.md): how connection credentials stay out of the model's reach.

## Forward the caller to a trusting receiver

Set `forward_principal: Some(true)` when another Adam MCP channel explicitly trusts this
connection's verified service identity. The receiver's `trusted_forwarders` policy decides
whether that service may assert both the current user and an optional distinct initiator.
Its published authored tools then run as those accepted principals; its durable `agent_*`
operations still belong to the route-authenticated service.

```rust
use std::sync::Arc;
use adam_connections::definitions::mcp::define_mcp_client_connection;
use adam_definitions::connection::{ConnectionAuthDefinition, ConnectionDefinition, McpClientConnectionDefinition};

fn receiver(service_auth: ConnectionAuthDefinition) -> Arc<ConnectionDefinition> {
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://receiver.example.com/eve/v1/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: Some(true),
        description: "Receiver's published authored tools".into(),
        auth: Some(service_auth),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
```

The compile-checked example is `receiver_with_forwarded_caller` in
`docs/snippets/src/connections/mcp.rs`. Existing Rust definition literals must supply the new
optional `forward_principal` field; use `None` to retain the default behavior.

Each actual request reads its retained native requester scope. An identified caller generates
`eve-forwarded-principal`: unpadded base64url of UTF-8 JSON `{ current, initiator? }`, bounded to
16 KiB after encoding. Explicit null or anonymous identity does not restore an older user from
session context; only an absent key can use that context's existing session projection. With no
identified caller, no principal header is generated and ordinary authored headers retain their
established behavior. A generated assertion replaces an authored copy of that header.

Authenticate this connection as the trusted forwarding service. The forwarded header names
the user independently of that service credential; it never carries native approval capability
or the credential itself. MCP redirects remain refused, and oversized generated assertions fail
before an HTTP request is sent. The receiver rejects unsupported, malformed, or untrusted
assertions rather than silently running the tool with the service's access.
