---
title: "MCP Channel"
description: "Publish an adam agent as an MCP server with auth support."
---

The MCP channel lets clients such as Claude Code delegate durable work to an adam agent through
four tools by default: `agent_start`, `agent_get`, `agent_update`, and `agent_cancel`.
It can also publish eligible compiled authored tools as individual MCP capabilities.

Use an [MCP connection](../connections/mcp.md) instead when your adam agent needs to call someone
else's MCP server.

## Configure the channel

Create `agent/channels/mcp.rs`. Authentication is required explicitly, even during development.
This needs `adam-channel-mcp` and `adam-channel-auth` as direct crate dependencies alongside
`adam` (`crates/adam-channel-mcp/src/channel.rs`'s `McpChannelInput`/`mcp_channel`):

```rust title="agent/channels/mcp.rs"
use adam::channels::auth::local_dev;
use adam::channels::mcp::channel::{McpChannelInput, mcp_channel};

adam::export!(
    mcp_channel(McpChannelInput {
        auth: vec![local_dev()],
        route: None,
        agent_name: "my-agent".to_string(),
        agent_description: None,
        agent: None,
        tools: None,
        trusted_forwarders: None,
        server_version: env!("CARGO_PKG_VERSION").to_string(),
    })
    .expect("mcp_channel requires auth")
    .into_export()
);
```

(Compiled version: `docs/snippets/src/channels/mcp_channel.rs`, function `mcp_channel_dev_only`.)

This accepts a synthetic local principal under `adam dev` / `serve --dev` and rejects all requests
in production. Before deploying, replace it with one of the production authentication modes below.
`local_dev()` checks the running environment, not the request hostname: accessing a production
`serve` process through localhost does not activate it.

`mcp_channel` fails closed: it returns an error when `auth` is empty ("mcpChannel requires auth.
Use none() for explicit public access."), so the channel is built with `.expect(..)` or `?`.
The optional `agent`, `tools`, and `trusted_forwarders` fields are part of `McpChannelInput`;
existing Rust struct literals should add `None` for each to retain their previous behavior.

Unlike eve, `McpChannelInput` also carries `agent_name`, `agent_description`, and `server_version`
directly — adam's channel definition has no access to the compiled manifest at construction time,
so the caller supplies the agent's identity explicitly instead of the channel reading it back out
of runtime context.

### Routes

The default Streamable HTTP endpoint is `/eve/v1/mcp`. Set `route` when the application should
publish it somewhere else:

```rust title="agent/channels/mcp.rs"
let mut input = McpChannelInput { auth: vec![local_dev()], /* .. */ ..base_input };
input.route = Some("/mcp".to_string());
adam::export!(mcp_channel(input).expect("mcp_channel requires auth").into_export());
```

(Compiled version: `docs/snippets/src/channels/mcp_channel.rs`, function
`mcp_channel_with_custom_route`.)

The channel registers `GET`, `POST`, and `DELETE` at the selected route.

## Interactive OAuth

For an MCP client that should open a sign-in flow, configure adam as an OAuth protected resource.
Wrap the access-token verifier in `oauth_resource()`:

```rust title="agent/channels/mcp.rs"
use adam::channels::auth::{OAuthResourceOptions, VerifyOidcConfig, oauth_resource, oidc};
use adam::channels::mcp::channel::{McpChannelInput, mcp_channel};

let issuer = "https://auth.example.com".to_string();
let resource = "https://agent.example.com/eve/v1/mcp".to_string();

let authenticate = oidc(VerifyOidcConfig {
    audiences: vec![resource.clone()],
    issuer: issuer.clone(),
    discovery_url: None,
    clock_skew_seconds: None,
    subjects: None,
    claims: None,
});

let auth = oauth_resource(
    vec![authenticate],
    OAuthResourceOptions {
        metadata_path: None,
        resource: Some(resource),
        scopes: Some(vec!["agent:invoke".to_string()]),
        authorization_servers: vec![issuer],
    },
)?;

adam::export!(
    mcp_channel(McpChannelInput { auth: vec![auth], /* .. */ ..base_input })?.into_export()
);
```

(Compiled version: `docs/snippets/src/channels/mcp_channel.rs`, function
`mcp_channel_with_interactive_oauth`.)

The authorization server identified by `issuer` must issue tokens accepted by the wrapped
verifier. `scopes` advertises what clients should request; the verifier remains responsible for
signature, expiration, audience/resource, and scope enforcement.

`oauth_resource()` does not issue tokens or run an authorization server. It decorates an ordinary
inbound `AuthFn` with OAuth protected-resource metadata so `mcp_channel()` can publish discovery
and add `resource_metadata` to Bearer challenges. Client registration, consent, token issuance,
and authorization-server metadata remain the identity provider's responsibility.

Most hosted MCP clients (Claude, ChatGPT, Grok, and similar) register themselves with the
authorization server through Dynamic Client Registration
([RFC 7591](https://www.rfc-editor.org/rfc/rfc7591)) the first time a user connects. Choose an
issuer that supports it, or pre-register each client with the issuer before the demo. If
registration fails, the client stops before it ever reaches adam.

### Verify the bearer token yourself

Use a custom `AuthFn` when token verification needs application-specific logic — call
`adam::channels::auth::extract_bearer_token` and `adam::channels::auth::verify_oidc` directly instead of
the `oidc()` helper, returning the verified `SessionAuthContext` on success or `None` to let the
auth walk continue; when no strategy accepts the request, adam returns `401`.

You can wrap any strategy in `oauth_resource()`, but the advertised authorization server must
issue tokens that strategy accepts.

### Protected-resource metadata

By default, adam derives the metadata path from the complete MCP resource identifier according to
RFC 9728:

| MCP resource | Protected-resource metadata |
| --- | --- |
| `https://agent.example.com/eve/v1/mcp` | `https://agent.example.com/.well-known/oauth-protected-resource/eve/v1/mcp` |
| `https://agent.example.com/mcp` | `https://agent.example.com/.well-known/oauth-protected-resource/mcp` |

Set `resource` when the public resource identifier cannot be derived from the incoming request.
Set `metadata_path` only when discovery must live at a non-derived location.

The metadata endpoint serves cross-origin `GET`, `HEAD`, and `OPTIONS` requests so browser-hosted
clients can discover the authorization server. MCP protocol requests remain same-origin.

## Other authentication modes

`mcp_channel()` accepts the same inbound auth strategies as other adam channels: basic auth, HMAC
or ECDSA JWTs, generic OIDC, custom `AuthFn` policies, or an ordered list of them
(`adam::channels::auth::AuthList` — a `Vec<AuthFn>`). adam has no Vercel OIDC helper (no Vercel
dependency, by design). These modes do not automatically produce an interactive login unless
wrapped in `oauth_resource()`; configure credentials in the MCP client out of band.

When a protected request has no accepted credentials, adam returns a Bearer challenge. A supplied
Bearer token rejected by every strategy gets `error="invalid_token"`. To report a verified caller
that lacks the necessary scopes, the auth strategy returns a forbidden result with an
`error="insufficient_scope"` Bearer challenge. The MCP channel preserves that challenge and adds
the protected-resource metadata URL.

For the complete strategy and auth-walk model, see
[Authentication](../guides/auth-and-route-protection.md).

### Public access

To intentionally expose the MCP endpoint without authentication, use `none()`:

```rust title="agent/channels/mcp.rs"
use adam::channels::auth::none;
use adam::channels::mcp::channel::{McpChannelInput, mcp_channel};

adam::export!(
    mcp_channel(McpChannelInput { auth: vec![none()], /* .. */ ..base_input })
        .expect("mcp_channel requires auth")
        .into_export()
);
```

(Compiled version: `docs/snippets/src/channels/mcp_channel.rs`, function `mcp_channel_public`.)

This allows anyone to invoke the agent. Every caller shares the anonymous principal, so invocation
IDs become bearer capabilities until workflow retention expires: anyone holding an ID can read,
answer, or cancel that invocation. Use public access only when anonymous invocation is
intentional. For a public demo, prefer [Interactive OAuth](#interactive-oauth) so each caller owns
their own invocations.

## HTTP security

The MCP transport validates the request before authentication:

- Remote endpoints require HTTPS; HTTP is accepted only on loopback.
- `Host` must match the request URL.
- Browser protocol requests must have an exact same-origin `Origin`.

When a gateway or reverse proxy changes the public origin or path, set `resource` explicitly so
metadata and authentication challenges advertise the client-facing MCP resource.

The protected-resource metadata endpoint is intentionally CORS-readable. The MCP transport itself
does not enable cross-origin browser access; place a same-origin backend or authenticated
server-side proxy in front of it when a browser application needs to connect.

The endpoint serves MCP `2026-07-28` with self-contained requests and keeps stateless
compatibility with handshake revisions through `2025-11-25`. Modern clients use
`server/discover` and send the protocol version and client capabilities in each request's
`_meta`, together with matching `MCP-Protocol-Version`, `Mcp-Method`, and applicable
`Mcp-Name` HTTP headers. Header/body disagreement is rejected before a tool runs.
Modern results include `resultType`, server identity metadata, and private cache hints for
catalog and resource reads. Application metadata and client capabilities reach the tool
handler through `McpToolContext`; reserved protocol metadata is kept separate.

Legacy clients still use `initialize`, retain their original SSE response shapes, and do
not receive modern discriminators. Neither path creates an MCP transport session. These
protocol capabilities do not imply support for every optional extension or embedded host UI;
qualify each client and extension separately.

## Invoke the agent

MCP clients receive four tools:

| Tool | Input | Purpose |
| --- | --- | --- |
| `agent_start` | `{ message, outputSchema?, idempotencyKey? }` | Start durable work and immediately return an invocation ID. |
| `agent_get` | `{ invocationId }` | Read the invocation's complete current state. |
| `agent_update` | `{ invocationId, responses }` | Answer the complete pending human-input batch. |
| `agent_cancel` | `{ invocationId }` | Request cooperative cancellation of non-terminal work. |

The server also returns `instructions` from `initialize` and `server/discover` that summarize this
protocol for the connecting model (see the constant string in
`crates/adam-channel-mcp/src/channel.rs`), so a hosted client does not have to infer it from the
tool schemas alone.

`agent_start` creates one task-mode adam session and returns after durable acceptance without
waiting for the session continuation hook to become readable. Keep its `invocationId`, then call
`agent_get` until the invocation reaches a terminal state. While the status is `working`, wait at
least `pollAfterMs` before polling again.

The invocation response is discriminated by `status`:

- `working`: work is active; continue polling according to `pollAfterMs`.
- `input_required`: present `inputRequests`, then send the complete answer batch through
  `agent_update`. A successful update returns the current invocation state.
- `authorization_required`: present the returned sign-in URL, user code, or instructions. The
  connection callback resumes the invocation automatically; continue polling.
- `completed`: consume the optional `result`.
- `failed`: inspect the structured `error`.
- `cancelled`: cancellation reached a terminal state.

A tool result with `isError: true` means the call itself was rejected. A `failed` status means the
call succeeded and the task itself failed. Handle them differently: correct the call in the first
case, report the task failure in the second. Rejected calls carry `structuredContent.error` with a
stable `code`, a short `message`, and `retryable`:

| `code` | Meaning | `retryable` |
| --- | --- | --- |
| `invalid_input` | An argument was rejected, for example an oversized or external `outputSchema`. | `false` |
| `not_found` | The invocation does not exist, has expired, or belongs to another caller. | `false` |
| `conflict` | State changed, or a submission key was reused with different arguments. Read `agent_get` for state conflicts; replay the original arguments for submission conflicts. | `true` |
| `internal` | adam failed; `errorId` correlates with server logs. No details are exposed. | `false` |

Cancellation is cooperative, so call `agent_get` after `agent_cancel` until the state becomes
terminal.

Requests are bounded: the whole MCP request body is limited to 1 MiB, `message` to 64 KiB, each
input-response `text` to 16 KiB (both measured as UTF-8 bytes, not characters), and one
`agent_update` to 64 responses. Optional output schemas are limited to 64 KiB, 32 levels, and 2,048
nodes, and external `$ref` values are rejected. Oversized bodies receive a JSON-RPC `413`;
oversized fields fail input validation before any work starts.

### Durability guarantees

- Once `agent_start` returns, the work is durable. A dropped HTTP connection, a client restart, or
  a closed MCP session does not cancel it. Only `agent_cancel` stops work.
- Authenticated callers can persist a unique `idempotencyKey` before `agent_start`. Repeating
  the same key, `message`, and `outputSchema` returns the current state of the original invocation,
  even after a lost response, concurrent calls, or a server restart. JSON object key order does
  not matter. Keys are scoped to the initiating principal and channel; refreshed credentials
  do not create another task. Keys contain 1–128 ASCII letters, digits, `.`, `_`, `:`, or `-`.
- Reusing a key with different arguments returns `conflict` without starting work. To recover
  the original handle, retry the original arguments and key; use a new key only for a new task.
  Retention expiry returns `not_found` and does not permit the old key to start a replacement.
  The workflow store retains the expired record as a deduplication tombstone.
- Without `idempotencyKey`, `agent_start` retains its original non-idempotent behavior. A lost
  response leaves no handle to check, so ask the user before starting again. Public anonymous
  callers cannot use keyed submissions. Deleting the instance's workflow database removes its
  durable submission history and deduplication guarantees.
- `agent_update` answers one pending batch. Re-sending the same answers after adam has accepted
  them returns the current invocation state; sending different answers for an already-answered
  batch is a conflict.
- `agent_cancel` is cooperative and can race with completion. Poll `agent_get` until the status is
  terminal (`cancelled`, `completed`, or `failed`), not specifically `cancelled`.

## Publish authored tools

Set `tools: Some(true)` to list and call eligible static authored tools alongside the durable
invocation tools. Set `agent: Some(false)` when only the authored tools should be available:

```rust title="agent/channels/mcp.rs"
let mut input = base_input(vec![local_dev()]);
input.agent = Some(false);
input.tools = Some(true);
adam::export!(mcp_channel(input)?.into_export());
```

(Compiled version: `docs/snippets/src/channels/mcp_channel.rs`, function
`mcp_channel_authored_tools_only`.)

`agent` defaults to true and `tools` defaults to false; disabling both is an error. Authored tools
are listed by name with their compiled input and output schemas. Framework, dynamic, delegation,
workflow, provider-handled, and non-executable tools are excluded by the native compiled-tool
eligibility check. While durable invocation tools are enabled, an authored tool cannot shadow
`agent_start`, `agent_get`, `agent_update`, or `agent_cancel`. Host-added service callbacks also
retain their names and route-authenticated ownership.

Every direct call validates its input, runs the original tool and approval policy as its verified
caller, and returns without creating a model conversation or parking for human input. Authored
state starts fresh for each call. A sandbox opened by the call is released when the call ends.
Approval, sign-in, or policy requirements return `approval_required`, `authorization_required`, or
`denied`; they do not grant consent or create a conversational prompt. Call tools that need human
input from a conversation. Successful results preserve custom model output; object outputs and
outputs with an output schema also carry `structuredContent`, including scalar schema outputs.
Caller-keyed persistent tool sessions are outside this one-off invocation contract.

The host binds publication and invocation to the same resolved channel source and live compiled
route. Custom Rust runtimes can implement `Runtime::describe_authored_tools` and
`Runtime::invoke_authored_tool`; their defaults refuse unsupported direct calls. The native owner
and callbacks are not serialized into MCP arguments. Each call gets a fresh context and sandbox
identity. Cancelling or dropping the request stops its call, while the retained native operation
still owns connection disposal and sandbox cleanup; uncertain cleanup is reported as failure.
Direct calls do not receive a durable workflow completion lease.

### Forward verified users

A trusted router can name the user of a published authored-tool call in the
`eve-forwarded-principal` header: unpadded base64url UTF-8 JSON `{ current, initiator? }`, at most
16,384 encoded bytes. Set `trusted_forwarders` to accept only a precisely authenticated router
and the identity types or principals it may assert. The predicate receives the verified route
caller and **both** assertions; when an initiator is omitted, it defaults to the current user.

```rust
input.tools = Some(true);
input.trusted_forwarders = Some(adam_channel::forwarded_principal::trusted_forwarders(
    |forwarder, assertion| async move {
        Ok(forwarder.authenticator == "oidc"
            && forwarder.issuer.as_deref() == Some("https://idp.example.com")
            && forwarder.principal_id == "router-deployment"
            && assertion.principal.as_ref().is_some_and(|principal| {
                principal.current.principal_type == "user"
                    && principal.initiator.principal_type == "user"
            }))
    },
));
```

(Compiled version: `docs/snippets/src/channels/mcp_channel.rs`, function
`mcp_channel_forwarded_tools`.)

Accepted authored calls run with the forwarded current and initiator identities. Both carry
`eve:forwarded-by` stamped from the actual router, overwriting sender-supplied stamps. The durable
`agent_*` tools and host-added service callbacks still run as the route-authenticated caller.
An absent header uses that route caller for both identities. A header without configured trust,
an anonymous router, or a rejected assertion receives `403`; malformed, padded, duplicate, or
oversized headers receive `400` after the trust-presence and router checks. A throwing trust
predicate returns a sanitized `500`. A rejected assertion never falls back to router authority.

An outbound [MCP connection](../connections/mcp.md) must explicitly enable principal forwarding.
Transport authentication still identifies the router; forwarding does not send its credentials
or native approval capabilities as part of the user assertion.

## Invocation ownership

Every MCP operation reruns the configured auth policy. With authenticated policies, an invocation
belongs to the principal that started it; knowing its ID is not sufficient. Bearer tokens are not
stored with the invocation or forwarded to the agent's tools.

With `none()`, every caller shares the anonymous principal, so the random invocation ID becomes a
bearer capability. Keep it out of logs and URLs and treat it as usable until workflow retention
expires. Responses include `expiresAt` when the workflow backend reports a retention deadline.

## What to read next

- [Authentication](../guides/auth-and-route-protection.md): configure inbound route authentication
- [MCP connections](../connections/mcp.md): let an adam agent call another MCP server
- [Sessions, runs & streaming](../concepts/sessions-runs-and-streaming.md): understand the durable sessions behind invocations
