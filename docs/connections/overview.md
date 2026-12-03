---
title: "Overview"
description: "Expose external MCP and OpenAPI servers to the model, with connection tokens the model never sees."
---

A connection wires an agent into an external server you don't author, either an MCP server
(Linear, GitHub, a warehouse) or any HTTP API with an OpenAPI document. adam handles the parts
you'd otherwise hand-roll, discovering the remote tools, surfacing them to the model, and
brokering auth. To instead let adam communicate with users through an external service, use a
[channel](../channels/overview.md).

Connections live under `agent/connections/`. A static connection's runtime name comes from the
filename, so `agent/connections/linear.rs` registers as `"linear"`. A dynamic connection resolver
can instead resolve a caller-specific connection set at session or turn boundaries. The model
never sees a connection's URL or credentials. It discovers tools through the built-in
`connection_search` and calls them by their qualified name, `<connection>__<tool>` (e.g.
`linear__list_issues`).

## MCP connections

Use an MCP connection when the external service already exposes an MCP server. The server
publishes its tools and schemas, and adam makes the matched tools callable by the model.

Read [MCP connections](./mcp.md) for `define_mcp_client_connection`, transport requirements, and MCP
tool filters.

## OpenAPI connections

Use an OpenAPI connection when the service exposes an OpenAPI 3.x document. adam turns operations
in the document into connection tools, one per operation.

Read [OpenAPI connections](./openapi.md) for `define_openapi_connection`, `base_url`, and operation
filters.

## Dynamic connections

Use `adam::dynamic!(connections |ctx| async move { .. })` when the connection set depends on the authenticated
user, tenant, or another runtime lookup. Return one connection definition, a map of definitions,
or nothing before each model call:

```rust title="agent/connections/accounts.rs"
adam::dynamic!(connections |ctx| async move {
        let accounts = list_accounts(ctx.session_auth_current()).await?;
        let mut map = std::collections::BTreeMap::new();
        for account in accounts {
            map.insert(
                account.slug.clone(),
                adam_connections::definitions::mcp::define_mcp_client_connection(
                    adam_definitions::connection::McpClientConnectionDefinition {
                        url: account.mcp_url.clone(),
                        description: account.description.clone(),
                        instance_key: Some(account.id.clone()),
                        auth: account.auth.clone(),
                        protocol_version_discovery: None,
                        forward_principal: None,
                        approval: None,
                        headers: None,
                        tool_call: None,
                        tools: None,
                    },
                ),
            );
        }
        Ok(adam::DynamicConnectionResult::Map(map))
    });
```

(Illustrative — `adam::DynamicConnectionResult`'s exact variants and the session-context accessor
names are in `adam_definitions`/`adam-context`; the `dynamic!` macro shape itself is verified, see
[Reference: Rust API](../reference/rust-api.md).)

For a single returned definition, the filename supplies the connection name. For a map, each bare
map key becomes a connection name. Every entry must use `define_mcp_client_connection` or
`define_openapi_connection`. Authenticated entries must also set `instance_key` to a stable,
non-secret account or tenant identifier. See
[Dynamic capabilities](../guides/dynamic-capabilities.md#dynamic-connections) for evaluation, scoped memo,
naming, conflicts, and durable recovery behavior.

## Static-token auth

A connection's `auth` field is a `ConnectionAuthDefinition::Provider(Arc<dyn Authorization>)`
(`crates/adam-definitions/src/connection.rs`). `Authorization::get_token` returns a `TokenResult
{ token, expires_at?, provider_subject? }`, and adam sends it as `Authorization: Bearer <token>`
on every request. Because it runs on each connection attempt, you can mint a fresh token from
wherever you keep secrets, including an env var, a secrets manager, an internal vault, or your own
OAuth exchange:

```rust title="agent/connections/linear.rs"
use std::sync::Arc;
use adam_connections::definitions::mcp::define_mcp_client_connection;
use adam_definitions::connection::McpClientConnectionDefinition;

adam::export!(
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://mcp.linear.app/mcp".to_string(),
        description: "Linear workspace.".to_string(),
        auth: None, // build a `ConnectionAuthDefinition::Provider(Arc::new(MyAuth))` here,
                    // implementing `Authorization::get_token` to read `LINEAR_API_TOKEN`.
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

(Compiled version: `docs/snippets/src/connections/overview.rs`, function `linear_connection`.)

Unlike eve, where `auth: { getToken }` is a plain object literal, adam expresses an
`Authorization` strategy as a trait implementation (or a small helper `adam-connections` may ship
for the common getToken-only case — check `crates/adam-connections/src/` for the current
convenience constructor before hand-rolling a struct). If the token has a known TTL, set
`expires_at` (milliseconds since epoch) and adam refreshes ahead of time rather than waiting for a
`401`.

`Authorization::credential_owner()` defaults connections with only `get_token` to
`CredentialOwner::App`: one shared credential keyed across all sessions. Return
`CredentialOwner::User` when each end-user carries their own token.

adam resolves and caches connection tokens per step; they never land in conversation history or
reach the model.

## Choose app vs. user auth

A connection credential can belong to the agent or to the person using it. This choice is separate
from route auth, but user-scoped connection auth depends on route auth: adam can only resolve a
user token when the active session's current auth has `principal_type == User`.

| Credential owner | Use when |
| --- | --- |
| App | The agent should use one shared service, bot, installation, or app credential (`CredentialOwner::App`, the default for a getToken-only strategy). |
| User | Each end-user should authorize and use their own third-party account (`CredentialOwner::User`). |
| User from a job | Background work should use the same user's OAuth grant that started the work — start or resume the session through a channel whose route auth resolved that user. |

`CredentialOwner::User` does not mean "ask any human later." It means "key this credential to the
authenticated user already attached to the adam session." If the run was started by a schedule, a
same-project runtime token, `local_dev()`, or another internal runtime path without an end-user
principal, a user-scoped connection fails with a `principal_required` reason instead of starting
OAuth. In that case, either authenticate the inbound channel as a user or configure the connection
as app-scoped.

## No auth

Leave `auth: None` for servers that need no token, such as a localhost server during development
or a public one:

```rust title="agent/connections/local.rs"
use adam_connections::definitions::mcp::define_mcp_client_connection;
use adam_definitions::connection::McpClientConnectionDefinition;

adam::export!(
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "http://localhost:3001/mcp".to_string(),
        description: "Local dev server.".to_string(),
        auth: None,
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

(Compiled version: `docs/snippets/src/connections/overview.rs`, function `local_dev_connection`.)

Use no-auth connections only for services that are intentionally public, local-only, or otherwise
protected outside adam. Do not use no-auth connections for sensitive third-party services.

## Headers

Use `headers` (a `HeadersDefinition`) when the server wants a non-Bearer scheme (an API-key
header) or extra configuration. Headers stack on top of `auth` and work for both MCP and OpenAPI
connections. `HeadersDefinition::Map` takes static or per-caller-resolved values; `HeadersDefinition
::Resolver` computes the whole map per call — see `crates/adam-definitions/src/connection.rs`.

## Per-caller auth and headers

When credentials or routing depend on the caller, use `ConnectionAuthDefinition::Resolver` (an
async function of the session context returning an `Arc<dyn Authorization>`) instead of
`Provider`, and `HeadersDefinition::Resolver` for headers. adam calls the resolver inside the
active turn and passes the same session context exposed to tools and hooks. Use
`CredentialOwner::User` for per-user tokens so adam rejects unauthenticated callers and keys its
step-local token cache by user. The resolver supplements route auth; it does not authenticate the
inbound request.

## Per-connection approval

To put every tool a connection serves behind a human, set the connection's `approval` field with
the same helpers tools use (`adam::approval::{never, once, always, auto}`):

```rust title="agent/connections/linear.rs"
approval: Some(adam::approval::once()),
```

(Compiled version: `docs/snippets/src/connections/overview.rs`, function
`linear_connection_with_approval`.)

`never()` lets every call through, `once()` asks for approval the first time in a session,
`always()` asks every time, and `auto()` uses an evaluation model to allow routine calls and ask
about dangerous or unclear effects. The pause and resume is the same human-in-the-loop flow
covered in [Tools](../tools/overview.md).

For connection tools that can create, modify, delete, transmit, purchase, message, or access
sensitive data, use approval, allow-lists, or other safeguards appropriate to the action.

## Interactive OAuth

eve uses Vercel Connect (a hosted service) for interactive OAuth: a `connect(connectorUid)`
helper that handles consent, encrypted token storage, and refresh. adam has no Vercel dependency,
by design (the project plan drops it entirely) — instead, **`adam-oauth`** is a self-hosted OAuth
broker: one stable redirect (`<public_url>/eve/v1/oauth/callback`), a `state`-indexed pending
table, PKCE, RFC 9728/8414/7591 discovery and dynamic client registration for MCP servers, and an
encrypted SQLite token vault keyed by session principal (`crates/adam-oauth/src/lib.rs`).

There is no `connect("...")` one-line shorthand yet. To wire a connection to interactive OAuth
today, implement `Authorization` with `interactive()` returning `Some(&self)`, and implement
`InteractiveAuthorization::{start_authorization, complete_authorization}`
(`crates/adam-definitions/src/connection.rs`) against `adam-oauth`'s broker primitives
(`OAuthBroker`, `PendingStore`, `provider_defaults()`). adam mints the callback URL, parks
(durably suspends) the turn, and resumes once the token comes back — the mechanics are the same as
eve's self-hosted `defineInteractiveAuthorization` path (below), just without a Vercel-hosted
alternative sitting alongside it.

### Self-hosted interactive OAuth

eve also supports `defineInteractiveAuthorization` for running your own OAuth server without
Vercel Connect — this is adam's *only* interactive OAuth path (see above), expressed as a trait
implementation rather than a three-method factory object:

```rust
use adam_definitions::connection::{
    Authorization, CompleteAuthorizationRequest, CredentialOwner, InteractiveAuthorization,
    StartedAuthorization, TokenRequest, TokenResult,
};

struct LinearAuth;

impl Authorization for LinearAuth {
    fn credential_owner(&self) -> CredentialOwner {
        CredentialOwner::User
    }
    fn get_token(
        &self,
        request: TokenRequest,
    ) -> adam::futures::future::BoxFuture<'_, Result<TokenResult, adam_definitions::connection::ConnectionAuthError>> {
        // Probed before every tool call. Return a token to run the tool; return
        // `ConnectionAuthError::required(..)` to start the consent flow.
        Box::pin(async move { lookup_cached_token(&request).await })
    }
    fn interactive(&self) -> Option<&dyn InteractiveAuthorization> {
        Some(self)
    }
}

impl InteractiveAuthorization for LinearAuth {
    fn start_authorization(
        &self,
        request: TokenRequest,
        callback_url: String,
    ) -> adam::futures::future::BoxFuture<'_, Result<StartedAuthorization, adam_definitions::connection::ConnectionAuthError>> {
        // Runs in a durable step. Return the user-facing challenge and an optional
        // `resume` value the runtime journals across the park.
        Box::pin(async move { build_started_authorization(&request, &callback_url).await })
    }
    fn complete_authorization(
        &self,
        request: CompleteAuthorizationRequest,
    ) -> adam::futures::future::BoxFuture<'_, Result<TokenResult, adam_definitions::connection::ConnectionAuthError>> {
        // Runs when the provider redirects to the callback URL.
        Box::pin(async move { exchange_code(&request).await })
    }
}
```

(Illustrative — confirm exact field names on `TokenRequest`/`StartedAuthorization`/
`CompleteAuthorizationRequest` against `crates/adam-definitions/src/connection.rs` before relying
on this verbatim; the trait signatures themselves are verified.)

`get_token` runs before every tool call. `start_authorization`'s returned challenge rides along
verbatim on the `authorization.required` event. Its fields (`AuthorizationChallenge` in
`adam_protocol`): a URL for redirect/device flows, a device code, instructions for a no-URL case,
and a display name channels show on the sign-in affordance.

After the callback arrives, the runtime waits for `complete_authorization` to succeed before
publishing an authorized outcome. It resumes the interrupted call with its original arguments
and requester before asking the model for more work. The current tool definition, input schema,
approval policy and cancellation state are checked again. An unavailable call must be requested
again; an unconfirmed completion keeps execution blocked.

### Signaling authorization state

Two error variants drive the consent flow, both on `ConnectionAuthError`
(`crates/adam-definitions/src/connection.rs`):

- `ConnectionAuthError::Required(..)`: the user must authorize. Return it from `get_token` to emit
  `authorization.required` and kick off the flow.
- `ConnectionAuthError::Failed(..)`: authorization failed, carrying a stable machine-readable
  `reason` (e.g. `"access_denied"`) that shows up on the `authorization.completed` event, and a
  `retryable` flag (defaults `true`; set `false` for terminal cases like user denial so the runtime
  stops re-prompting). Callback-completion failures retain this typed disposition while the tool
  receives a safe error message.

A terminal interactive authorization failure (`retryable: false`) is remembered privately for
the current native turn. Another request for the same grant and principal returns its machine
reason without another sign-in prompt. Retryable failures, different principals or issuers,
different grants, and a later turn remain eligible. This records no bearer or provider error
message and does not change the requester. Approval-response candidate sign-in keeps its
existing settlement rules separately from this normal failure memo; explicit approver
credential lookup remains noninteractive.

### Handling a revoked token mid-call

`get_token` only runs *before* a tool call, so a grant revoked while a tool is mid-flight first
surfaces as a downstream `401` inside your `execute`. A plain error there is only a tool error, so
the model sees a failure and the cached bearer sticks around. Instead, call
`ctx.require_auth(provider)` from the tool. adam then evicts the rejected token from its per-step
cache and re-runs the consent flow with a fresh one, exactly as it does for a connection whose
server rejects the bearer.

### Authorization and approval together

A tool can require both sign-in (`auth`) and a human approval. The model's approval gate runs
before the tool's `execute`, so the order the user sees is **approve, then sign in**. adam records
the approval on session state the moment it's granted, and that record survives the sign-in park.
A still-valid approval is retained on resume. Current policy is rechecked before execution; if
it requires fresh human approval, the interrupted call stays blocked and a new call must request
that approval.

## What to read next

- [MCP connections](./mcp.md): connect to remote MCP servers.
- [OpenAPI connections](./openapi.md): generate tools from OpenAPI operations.
- [Tools](../tools/overview.md): authored tools live alongside connection-provided tools; the same approval helpers apply.
- [Security model](../concepts/security-model.md): how connection credentials stay out of the model's reach.
