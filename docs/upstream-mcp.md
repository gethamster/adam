# MCP upstream qualification

This record distinguishes the modern wire transport from optional agent-tool,
skill, managed-event, and host UI extensions. Those capabilities require their
own implementation and qualification; an SDK major version is not evidence.

## Modern transport and schema errors

The server accepts MCP `2026-07-28` per-request envelopes alongside the existing
handshake revisions through `2025-11-25`. Modern request metadata and standard
HTTP headers are checked before tool dispatch. Responses carry the modern
complete discriminator, private five-minute catalog/resource cache hints, and
server identity metadata. Legacy responses retain SSE framing and omit modern
fields; non-object structured output is wrapped for legacy consumers only.
Application metadata excludes reserved MCP keys. Authentication still precedes
all transport handling.

Eve [#4329](https://github.com/vercel/eve/pull/4329) is ported: schema-invalid
tool input returns a structured `invalid_input` result without calling the tool.
The modern server follows Eve's dual-era `internal/mcp/streamable-http-server.ts`
and the MCP `2026-07-28` transport contract, including header mismatch errors,
Base64 routing names, nested annotated parameter headers, and modern HTTP 404 for
unknown methods. A future protocol revision is rejected before dispatch.

AI SDK [#22042](https://github.com/vercel/ai/pull/22042) and Eve
[#4334](https://github.com/vercel/eve/pull/4334) establish that an HTTP discovery
probe's latency must not trigger a legacy handshake. Adam's HTTP path now uses
unbounded-by-probe-timeout discovery, propagating transport and modern rejection
errors and allowing initialization only after a correlated legacy rejection.
The existing legacy SSE discovery path remains unchanged. A fake-clock regression
waits 12 seconds for a modern server and observes only discovery and tool listing.
This record does not qualify a stdio MCP transport.

Validation performed:

```sh
CARGO_TARGET_DIR=/Users/andrew/code/adam/target cargo test -p adam-channel-mcp -p adam-connections --lib
CARGO_TARGET_DIR=/Users/andrew/code/adam/target cargo clippy -p adam-channel-mcp -p adam-connections --all-targets -- -D warnings
```

The server suite passed 74 tests and the connection suite passed 357 tests. Meaningful
regressions first reproduced the former HTTP 400 for a valid modern request and
the former HTTP 200 for an unknown modern method.

## External reference clients

Actual Node 24.14.0 clients connected to the Rust
`mcp_reference_server` loopback fixture with an explicit synthetic bearer:

- `@modelcontextprotocol/client@2.0.0`, pinned strictly to `2026-07-28`: discovery,
  tool listing, authenticated tool execution, and close passed.
- The same official client in legacy mode: initialization, listing, execution,
  and close passed with the original handshake wire shape.
- `@ai-sdk/mcp@2.0.80`: `tools()` and the returned tool's `execute()` passed.

The official client's observed modern wire used `server/discover`, `tools/list`,
and `tools/call` with `2026-07-28` metadata. The legacy run used `initialize`,
`notifications/initialized`, `tools/list`, and `tools/call` without modern
request metadata. The echo result independently returned the authenticated
fixture principal and exact submitted argument. Reference packages were installed
with scripts disabled in a temporary directory, outside Adam's product sources.

The fixture binds only loopback and requires `ADAM_MCP_TEST_BEARER` at startup:

```sh
cargo run -p adam-channel-mcp --example mcp_reference_server
```

This is real external-client transport evidence with synthetic local identity.
It does not prove production OAuth, an installed Claude/Codex host, optional MCP
extensions, or the assembled external-client→Adam→Horde delegation journey.

## Callback isolation and request-time credentials

The OAuth callback path binds pending state to the broker scope and exact user
principal before exchange. Consumption uses an atomic constrained delete, and a
rejected code preserves an existing token and client registration. Regressions
cover different principals, wrong-scope error callbacks, mismatched state, and
concurrent legitimate callbacks. Default OAuth and MCP HTTP clients refuse
redirects. This covers the credential-preservation behavior in AI SDK #22055;
the issuer checks in this batch are partial evidence for #20560/#23579, not a
claim that previously stored unbound grants are issuer-qualified.

For Streamable HTTP, bearer and authored headers resolve at every outgoing
request, including reconnect GETs and cancellation/cleanup messages. A rejected
authenticated request retries once after invalidating only its exact bearer;
HTTP 403 is not retried and failed refresh never retries anonymously. The vault
expires rejected access tokens using an encrypted-row compare-and-swap while
retaining refresh grants. A late 401 cannot evict a newer cached token. Public
discovery may proceed without a grant, while actual server 401s still enter the
authorization flow. Legacy HTTP+SSE retains its original request credentials;
request-time refresh on that transport remains unqualified.

The transport worker retains its originating step context. Reusing a client
across a context boundary closes and recreates the session before consulting
cached tools. Complete client operations serialize this boundary, including
close. An independently reviewed regression first reproduced Alice's bearer
being used by Bob, then verified both sequential and concurrent distinct users
and authored header values. Within one context, expired credentials refresh
without a second initialization. These are partial ports of Eve #4415/#4922
and AI SDK #21862; forwarded principals, tool-result authorization metadata,
and full issuer-bound refresh qualification still require separate evidence.

Validation: `cargo test -p adam-connections -p adam-oauth --lib` (362 connection
and 117 OAuth tests), plus `cargo clippy -p adam-connections -p adam-oauth
--all-targets -- -D warnings`. Tests use local TCP and synthetic identity
providers. They establish no production identity-provider or Horde journey.

## Persisted authorization-server binding

AI SDK #20560/#23579 are adapted to native broker credentials: a confidential
static client must declare its registration issuer with
`BrokerConfig::with_client_issuer`, or use application-configured static
endpoints. A previous public or dynamically registered grant cannot bind a
newly configured confidential client. Resource discovery never establishes
ownership of an existing secret. Dynamic registration remains keyed by issuer
and redirect URI.

Successful grants persist both issuer and token endpoint in the encrypted vault.
Refresh checks both before sending credentials, including after broker restart;
a changed token endpoint is rejected even when the issuer string is unchanged.
Pending authorization stores its issuer and validates the callback's optional
`iss`. The broker exposes the typed, nonretryable
`AuthorizationServerMismatch` error for these refusals.

The vault field is optional and omitted for existing unbound records. Those
records remain readable without an invented binding. Expired unbound grants
require explicit application-owned issuer/endpoints before refresh, and old
pending callbacks require static endpoints matching their stored token endpoint.
The additive SQLite migration preserves pending rows. Static endpoint
configuration can recover both prior grants and pending callbacks; resource-only
configuration must establish a new valid grant. Channel/provider credentials
keep their existing serialized shape.

Security review independently reproduced and rejected two bypasses: accepting a
secret with only resource metadata, and adopting a prior public grant as the
issuer binding for a different confidential client. Local synthetic-IdP tests
cover those cases, mismatched registration issuers, changed servers/endpoints,
callback issuers, dynamic refresh after restart, and legacy recovery. OAuth unit
suite: 129 tests; all-target OAuth clippy denies warnings, and Adam/adam-setup
all-target consumer checks qualify the additive token field. This is local
broker qualification; it does not claim a production identity-provider journey.
