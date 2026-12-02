---
title: "OpenAPI Connections"
description: "Turn an OpenAPI 3.x or Swagger 2.0 document into adam connection tools, authorize calls, and control which operations the model can discover."
---

OpenAPI connections turn an OpenAPI 3.x or Swagger 2.0 document into connection tools, one per
operation. Use OpenAPI when a service publishes an HTTP API contract and you want adam to derive
model-facing tools from that contract.

Use an [MCP connection](./mcp.md) instead when the service already exposes an MCP server, when the
server should own tool schemas dynamically, or when the remote service has richer MCP semantics
than its raw HTTP API.

## Define an OpenAPI connection

Create one file under `agent/connections/`. The filename becomes the runtime connection name, so
`agent/connections/petstore.rs` registers as `petstore`, and generated operation tools are called
as `petstore__<operation>`.

```rust title="agent/connections/petstore.rs"
use adam_connections::definitions::openapi::define_openapi_connection;
use adam_definitions::connection::{OpenApiConnectionDefinition, OpenApiSpecSource};

adam::export!(
    define_openapi_connection(OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Url("https://petstore3.swagger.io/api/v3/openapi.json".to_string()),
        description: "Pet store inventory and orders.".to_string(),
        auth: None, // a getToken-style `Authorization` provider, see the connections overview
        base_url: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: None,
    })
    .into_export()
);
```

(Compiled version: `docs/snippets/src/connections/openapi.rs`, function `petstore_connection`.)

Each operation becomes `<connection>__<operationId>`, for example `petstore__getInventory`. When
an operation has no `operationId`, adam derives a deterministic `<method>_<sanitized-path>` name
instead.

`spec` is `OpenApiSpecSource::Url` (fetched at runtime) or `OpenApiSpecSource::Inline` (a parsed
document, as `adam::JsonValue`). A spec URL must use `https` (plain `http` is allowed only for
loopback hosts such as `localhost` during local development), and adam re-checks the transport
after any redirects. Prefer a URL when the provider owns the contract and updates it; prefer an
inline object for private APIs, generated specs you pin in source control, or small hand-authored
contracts.

## Base URL and servers

adam resolves operation paths against `base_url` when you provide one. Otherwise, it derives the
base URL from the spec:

- OpenAPI 3.x: the first usable `servers` entry
- Swagger 2.0: `schemes`, `host`, and `basePath`

Use `base_url` when the spec is missing server data, points at the wrong environment, uses a
relative server URL you do not want, or needs to be pinned for this agent.

The resolved base URL must use `https` too (loopback hosts may use `http` for local development),
since operation calls carry the connection's credentials.

```rust title="agent/connections/crm.rs"
OpenApiConnectionDefinition {
    spec: OpenApiSpecSource::Url("https://api.example.com/openapi.json".to_string()),
    base_url: Some("https://api.example.com".to_string()),
    description: "CRM accounts, contacts, and opportunities.".to_string(),
    // ...
}
```

(Compiled version: `docs/snippets/src/connections/openapi.rs`, function `crm_connection`.)

## Use interactive OAuth

For an OAuth-backed API, follow adam's self-hosted interactive-OAuth path described in
[Interactive OAuth](./overview.md#interactive-oauth). eve's shared Vercel Connect `connect()` helper
has no adam equivalent.

## Static tokens and headers

OpenAPI connections accept the shared connection `auth` and `headers` options. Use a `get_token`
implementation for a bearer token, `headers` for another scheme or API version, and resolver forms
when credentials or routing depend on the caller. See
[Static-token auth](./overview.md#static-token-auth), [Headers](./overview.md#headers), and
[Per-caller auth and headers](./overview.md#per-caller-auth-and-headers) for the canonical examples
and token-lifecycle behavior.

## Application-provided operation arguments

Some APIs declare operation parameters that should come from the application rather than the
model, such as a tenant or organization ID. Configure those values with
`tool_call.provided_arguments`, exactly as [MCP connections](./mcp.md#application-provided-tool-arguments)
do (`ProvidedArgumentValue::Static`/`::Resolver`). adam removes configured keys from every
operation's model-facing input schema and adds their resolved values immediately before
constructing the HTTP request. Values apply to every operation on the connection and replace any
conflicting model value. The keys correspond to the generated top-level operation inputs: path,
query, header, and cookie parameter names, plus a body key for a request body.

Use `headers` for transport-wide headers that are not operation inputs. Use `provided_arguments`
when the OpenAPI document declares the value as an operation parameter and it should remain
outside model control. Approval policies continue to receive only the model-authored input.

## Operation filters

Most OpenAPI specs describe far more than the model should use. Narrow generated tools with
exactly one of `ToolFilter::Allow` or `ToolFilter::Block` on `operations`:

```rust
operations: Some(ToolFilter::Allow(vec!["getInventory".to_string(), "placeOrder".to_string()])),
```

(Compiled version: `docs/snippets/src/connections/openapi.rs`, function `petstore_connection` —
extend it with this field to try the filter.)

Filters match `operationId`. If an operation does not declare one, use the deterministic name adam
derives from the method and path.

## Path parameters

When an operation path contains dynamic segments, the spec must declare matching OpenAPI path
parameters. adam exposes path, query, header, and cookie parameters as top-level tool inputs, then
substitutes `in: "path"` values into the matching `{name}` placeholder before making the request.

```rust title="agent/connections/cart.rs"
let spec = adam::serde_json::json!({
    "openapi": "3.0.3",
    "info": { "title": "Cart API", "version": "1.0.0" },
    "paths": {
        "/api/{cartId}/items/{itemId}": {
            "get": {
                "operationId": "getCartItem",
                "parameters": [
                    { "name": "cartId", "in": "path", "required": true, "schema": { "type": "string" } },
                    { "name": "itemId", "in": "path", "required": true, "schema": { "type": "string" } },
                ],
                "responses": { "200": { "description": "OK" } },
            },
        },
    },
});

adam::export!(
    define_openapi_connection(OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Inline(spec),
        base_url: Some("https://api.example.com".to_string()),
        description: "Cart and checkout API.".to_string(),
        // ...
        auth: None, instance_key: None, approval: None, headers: None,
        tool_call: None, operations: None,
    })
    .into_export()
);
```

(Compiled version: `docs/snippets/src/connections/openapi.rs`, function `cart_connection` — an
inline spec with a `getCartItem` operation declaring `cartId`/`itemId` path parameters.)

The parameter `name` must exactly match the placeholder inside the path. If the spec omits an
`in: "path"` parameter, the generated tool has no input for that segment and adam cannot fill it
in from query parameters.

## Schema annotations

adam removes `default` and `example` annotations when their values conflict with the declared
schema type. For example, a boolean property with `default: "false"` (a string) loses that
annotation, while `default: false` (a boolean) is retained. This prevents invalid examples from
guiding model input; adam does not coerce annotation values.

## Approval gates

Generated operations can mutate state like authored tools. Use the shared connection `approval`
option for human approval, and combine it with an operation `Allow` filter for the smallest
practical surface. See [Per-connection approval](./overview.md#per-connection-approval) for the
helpers and [Human-in-the-loop](../tools/human-in-the-loop.md#approvals) for policy behavior.

## What to read next

- [Connections](./overview.md): shared auth, headers, approval, and per-caller patterns.
- [MCP connections](./mcp.md): connect to remote MCP servers.
- [Authentication](../guides/auth-and-route-protection.md): establish the caller identity required by user-scoped auth.
- [Security model](../concepts/security-model.md): how connection credentials stay out of the model's reach.
