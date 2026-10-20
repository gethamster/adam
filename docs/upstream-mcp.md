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
