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

The official [2026-07-28 per-era wire codecs guide](https://ts.sdk.modelcontextprotocol.io/v2/migration/support-2026-07-28#per-era-wire-codecs)
removes `ping` from the modern method registry. Adam's authenticated HTTP handler
now routes a validated modern `ping` through its ordinary unsupported-method
response: HTTP 404 with JSON-RPC `-32601` and the original request identity.
No success discriminator or result metadata is added to that error. Legacy
requests, including every supported negotiated revision, retain HTTP 200 and
the empty SSE-framed result. The modern regression reproduced the prior HTTP 200
before the fix; separate controls preserve authentication before method/header
validation. This is a protocol regression correction, not a newly completed
frozen upstream PR or additional extension/named-client qualification.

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
without a second initialization. These establish request-time credential evidence for Eve #4415/#4922 and AI SDK
#21862. Forwarded principal headers remain separate from credential freshness.
Tool-result authorization metadata and persisted issuer binding have their
additional qualification below.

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


## MCP model projection and native client reference qualification

The MCP portion of Eve #3924 preserves the complete tool result for application
code and channel rendering, including `structuredContent` and `_meta`. Model
projection uses only `content`: text becomes text, images become file parts,
and unsupported blocks remain JSON text. Error results retain the failure
marker. Both immediate discovered tools and their restored durable callbacks
use this projection; OpenAPI projection is unchanged. Completed historical model messages keep their stored projection. Existing
current-format dynamic descriptors with no `to_model_output` reference retain
that absence during rebinding (`to_current_dynamic_tool_metadata`), and
`replay_dynamic_tools` installs a mapper only for a stored reference. Old plain
structured values passed to the new mapper without a content array keep JSON
fallback; this does not assert that an arbitrary old business object containing
its own content array can be distinguished from a fresh MCP envelope.

An explicitly empty content array remains empty for model purposes, even when
structured data exists. Adam represents the empty model output as empty text to
satisfy its existing harness normalizer. Structured-only wire results receive
the upstream JSON-text fallback before typed decoding, which otherwise erases
the difference between absent and explicitly empty content. The normalization
covers Streamable HTTP JSON, POST/GET SSE, and legacy HTTP+SSE, preserves event
IDs, and bounds raw SSE frames before buffering an unterminated event. JSON
bodies are capped at 64 MiB and error envelopes at 64 KiB while streaming, before
retaining the next chunk. Non-JSON remote error bodies are not reflected in model
errors. The stamped mapper retains content-only projection if its live registry
or connection disappears; durable replay cannot downgrade to full envelope JSON.
The
benchmark workflow changes elsewhere in the same upstream PR require a separate
ledger disposition; this batch does not complete that entire PR.

New regressions first failed against the preceding behavior for envelope
preservation, missing model callbacks, empty content accepted by the real
harness normalizer, and explicit empty content protecting structured data.
Validation uses a worktree-local target with debug information and incremental
compilation disabled:

```sh
CARGO_TARGET_DIR="$PWD/target" CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo test -p adam-connections -p adam-tools --lib
CARGO_TARGET_DIR="$PWD/target" CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo clippy -p adam-connections -p adam-tools --all-targets -- -D warnings
```

The isolated unit/integration suites passed 381 connection and 46 tool tests.
These include real local TCP exchanges and durable callback restoration. An
additional regression proves labeled authorization providers preserve exact
rejected-token invalidation rather than evicting a newer grant.

The native Rust client also connected to the official
`@modelcontextprotocol/server@2.0.0`, with its core dependency pinned at 2.0.0,
on Node 24.14.0. The reference handler rejected legacy mode and advertised only
`2026-07-28`. Both JSON and SSE response modes passed discovery, listing,
`tools/call`, exact argument/result checks, model projection, and close. The
observed requests used `server/discover`, `tools/list`, and `tools/call`, carried
`MCP-Protocol-Version: 2026-07-28` and matching routing headers, and never fell
back to `initialize`. An incorrect synthetic bearer produced authorization
required after the bounded retry.

Reproduce by copying `crates/adam-connections/examples/mcp_reference_server.mjs`
into a temporary directory and installing the exact reference version there:

```sh
npm install --ignore-scripts --save-exact @modelcontextprotocol/server@2.0.0
ADAM_MCP_TEST_RESPONSE_MODE=json node mcp_reference_server.mjs
# Repeat with ADAM_MCP_TEST_RESPONSE_MODE=sse.
# Use the loopback REFERENCE_URL printed by the server:
ADAM_MCP_TEST_BEARER=synthetic-reference-test \
  cargo run -p adam-connections --example mcp_reference_client -- REFERENCE_URL
ADAM_MCP_TEST_BEARER=synthetic-invalid-test \
  ADAM_MCP_TEST_EXPECT_UNAUTHORIZED=1 \
  cargo run -p adam-connections --example mcp_reference_client -- REFERENCE_URL
```

All credentials in these fixtures are synthetic and both fixtures bind or accept
only loopback. These tests qualify Adam's native client separately from the
external-client qualification of Adam's server above. They do not qualify a
named installed agent host, optional extensions, production OAuth, or the
external-client through Adam to Horde journey.


## Tool-result authorization challenges

The native MCP client recognizes Eve #4415's error-result convention: only
`isError: true` with a nonempty string or list at `_meta["mcp/www_authenticate"]`
asks for sign-in. Successful results, ordinary tool errors, and empty challenges
remain ordinary results. Public discovery and tools work without a stored grant;
other credential-provider failures propagate before an anonymous request.

A challenged tool call returns authorization required and closes its session and
tool cache. It does not automatically repeat an application effect. Anonymous
challenges invalidate no token. Signed-in challenges invalidate only the bearer
recorded for that actual tools/call attempt; a preceding authenticated 401 retry
records the refreshed bearer instead. Background GET/control requests cannot
replace that identity. Legacy SSE uses its captured original bearer.

Completing an authorization callback also closes a previously anonymous cached
client before further listing. This reloads a private tool catalog even when the
step context itself is unchanged. A real TCP regression first reproduced the
stale anonymous catalog, then passed with fresh authenticated discovery after the
callback. Additional regressions first reproduced unclassified metadata errors,
then covered public execution, protected refusal, caller retry after sign-in,
exact-token invalidation on both transports, and the 401-to-metadata boundary.

The isolated suites pass 388 connection and 46 tool tests; all-target connection
clippy denies warnings. These qualify the transport and registry portions. The
cache-stable framework search/execute API and full parked-turn scenario depend
on Eve #4023's remaining framework/runtime integration and are tracked separately.
No production OAuth or Horde journey is implied.

## Legacy SSE frame allocation boundary

The legacy HTTP+SSE reader now retains at most 64 MiB of raw bytes per event,
including its delimiter, before decoding a complete frame. It checks each byte
before growing its buffer and caps capacity growth at the same limit. Complete
frames reset the count; chunk boundaries can split UTF-8 or LF/CRLF delimiters
without corrupting text. Over-limit or invalid UTF-8 input stops the stream.
Before endpoint discovery the caller receives a bounded protocol error; afterward
closing the incoming channel fails pending rmcp requests rather than waiting for
an unfinished event or EOF. This does not add reconnect or extension support.

Two real loopback regressions first reproduced an over-limit unfinished stream
hanging discovery and a pending receive, then passed after enforcement. Another
runs an actual pending rmcp initialization through the failure; pure decoder
cases cover fragmented delimiters/Unicode, exact-limit completion, and rejection
before retaining another byte. All 396 connection library tests and all-target
connection clippy with denied warnings pass in the isolated MCP target.

## Fixed connection-tool input validation prerequisite

Eve #4023's fixed execute path uses native JSON Schema validation before a
remote effect. The utility follows `packages/eve/src/tools/schema.ts`: validate
original values first, then fill omitted properties through local references,
objects, and array items without mutating input or schema. Missing required
properties still fail when a default exists; explicit null remains explicit;
ambiguous branch defaults are skipped. Format remains an annotation. Draft-04
boolean exclusive bounds, legacy property/schema dependencies, and tuple items
are normalized while retaining simultaneous modern constraints. Unsupported or
unresolvable schemas leave validation to the remote authority without filling
local defaults.

The six `connection_input_tests.rs` regressions include observed failures before
implementation for invalid input, defaults, and mixed legacy schema constraints.
All 66 `adam-tools` library tests and all-target clippy with denied warnings pass
using this worktree's isolated target directory. Runtime's independent source
review found no blocker. Validation error collection stops after 16 errors and
reference/default traversal has depth/cycle guards; validator construction and
schema cloning are not claimed globally allocation-bounded or cached. The fixed
tool call sites, approval pins, and runtime integration remain separate work.

## Fixed connection search and execution tool slice

The framework adds `tools/connection_tools` alongside the existing compiled
`tools/connection_search` path. Its two model definitions do not include the
connection catalog or discovered schemas; registry presence exposes both tools
when the current catalog is empty. Search returns ranked, paged signatures and
an unpaged total. Plain discovery reports sign-in availability without prompting;
explicit sign-in requires one named connection. Pending callbacks are completed
only for targeted connections, and freshly rejected grants stop the prompt loop.
Changed pending instance bindings fail even if the current strategy disappeared.

Execute resolves the exact connection/tool, validates before applying defaults,
and forwards the originating call identity and cancellation token. It converts
MCP results to the programmatic contract from Eve #4023, preserves OpenAPI JSON,
and records nested success/error observations through the context seam. This
contract intentionally differs from the older content-only model projection of
raw MCP envelopes. Authorization-required effects are not automatically retried
or misreported as completed nested failures. Model projection and action labels
carry callbacks with the exact durable replay signatures.

Connection policies receive the qualified target, its actual input, and an
approved-tools view derived from collision-free JSON pair keys. Parked calls
retain their first connection/tool/instance pin. Response validation preserves
the actual responder; rechecks mark missing or changed pins, and execution checks
pins before authorization or remote effects. The pin map retains the upstream
50-entry bound. Native adaptation also retains two serialized callback-phase
provenance flags after configuration removes a policy; they grant no approval.
This fixes an upstream early-return edge: after pin eviction and policy removal,
a restored parked callback must still rebind, mark its missing pin invalid, and
fail before execution. A fresh unconfigured context keeps ordinary approval
controls. The regression first failed at missing callback registration, then
passed through serialized context restoration and a rebuilt factory.

Source behavior is pinned to Eve #4023 commit
`cc14b3d8461fff828a3ff42c6867b8c2ced6cb23`, with explicit sign-in behavior from
#4135 commit `ddc8e12ff9ef613e0a9428e008a16b79bd77561f`. Sixteen fixed-tool
regressions, the new framework-slot test, and the changed-pending-instance test
cover these seams; initial failures preceded implementation for fixed exposure,
search, execution, projection, approval identity, replay provenance, and callback
binding. The isolated complete `adam-tools` and `adam-connections` suites pass
666 tests; both packages pass all-target clippy with denied warnings. Runtime's
independent source review found no blocker in the tool/approval slice, including
the serialized callback-phase adaptation. External JSON Schema retrieval is
explicitly disabled even if a consumer enables additional dependency features.

This is partial upstream coverage. Compiler defaults, runtime catalog
announcements, nested observation emission, actual recovered harness approvals,
and the full parked MCP turn must be integrated and qualified together before
claiming complete #4023/#4415 behavior. No immutable release, consumer adoption,
installed-host journey, production OAuth, or Horde execution is established by
this isolated batch.

## Authorization-server discovery with repeated slashes

AI #22248 (`d8e4b513585309c957e36a5ef407ad772f3f51ab`) and its #22249
backport (`ff05827d59959839b42076574624b27fc64f9605`) prevent an OIDC suffix
path beginning with `//` from replacing the approved authorization-server host.
Adam's prior string concatenation already retained that host, but removed every
trailing slash and therefore fetched the wrong document for an issuer ending in
`//` or `///`. It now removes only one separator, assigns candidate paths on a
parsed origin-root URL, and checks every candidate origin before discovery can
send its first request. Issuers without an HTTP(S) origin fail before I/O. Query
and fragment components never enter the candidate paths.

The source-derived path matrix includes authority-looking paths, userinfo-looking
paths, backslashes, escaped slashes, nondefault ports, and repeated trailing
slashes. A real loopback test first failed to discover the repeated-slash suffix,
then passed and verified the three requests remain on the original server with
no authorization header. A further broker regression completes discovery, PKCE
authorization and code exchange for both public and confidential clients. It
checks the pending and encrypted grant issuer/token-endpoint binding, one exact
token POST, and synthetic credentials only on that token request. Adam retains
its existing HTTP Basic authentication for confidential clients. Five new
regressions and all 134 OAuth tests pass with `cargo test -p adam-oauth --quiet`;
all-target OAuth clippy with denied warnings also passes under the isolated MCP
target/profile settings.

This adapts the origin-preservation fix and backport to Adam's existing discovery
order and exact issuer checks. It does not add AI SDK's separate root-issuer
fallback candidate, redirect handling, DNS pinning, or a production OAuth claim.
The TypeScript changeset/package publication is represented by native Rust code
and qualification rather than an npm package change.

## Legacy SSE startup and reader ownership

AI #21727 (`9384b9251333d7365c0d7a14be48317a0755dd62`) rejects startup when
the stream closes before its endpoint event. Adam already returns a typed
`SseTransportError::Protocol` from the closed endpoint oneshot; a real socket EOF
regression verifies prompt failure. Auditing intentional cancellation exposed a
native task-ownership gap: dropping startup's or the transport's plain join
handle detached an idle reader. A private abort-on-drop owner now stops that
reader in both lifetimes and preserves explicit close/error paths.

Socket regressions first reproduced both detached readers, then passed. The
startup cancellation test uses a private barrier after reader creation and
before awaiting endpoint discovery, so it exercises that ownership gap without
a timing sleep. Disabling abort-on-drop again reproduced its socket-close
failure with the barrier retained. Normal endpoint delivery remains covered by
the connected-drop case and existing transport tests. These changes do not add
reconnection or promise a graceful asynchronous drain on drop. All 400 connection
library tests, nine search-authorization integrations, and 22 tool-authorization
integrations pass; all-target connection clippy with denied warnings also passes
in the isolated MCP target.

## Experimental event signature prerequisite

AI #22155 (`ac505482a6a63df2c357977730fe0823d60f4871`) adds Standard
Webhooks v1 authentication for experimental MCP events. The native reusable
helpers generate 32 OS-random bytes, accept the source's 24–64-byte signing-key
range, and verify HMAC-SHA256 over the exact message ID, timestamp and body bytes.
Timestamp arithmetic rejects overflow and enforces the inclusive five-minute
window; malformed rotation signatures do not mask a later valid signature.
Identity/timestamp duplicate headers fail closed. Decoding is bounded before
allocation, verification uses the cryptographic library's constant-time MAC
comparison, and diagnostics omit keys and body bytes. Body ingestion limits and
durable message deduplication remain responsibilities of the owning handler.

Seven signature regressions cover independent Python-generated synthetic vectors,
clock boundaries, modified bytes/identity/key, missing or ambiguous headers,
malformed and oversized timestamps, rotation, entropy length, unpadded base64,
and random generation. Signature normalization also retains provider-utils'
base64url compatibility without accepting URL-safe signing-secret encodings.
Initial positive/signing tests failed before implementation;
an empty-signature regression separately reproduced configuration decoding before
request authentication and then passed; the source-derived base64url case also
failed before normalization. All 407 connection library tests and
31 connection integrations pass; all-target connection clippy denies warnings.

The checked-in `examples/mcp_event_signature_reference.mjs` was copied into the
existing scratch SDK installation and run with `node`: pinned `@ai-sdk/mcp`
2.0.80 returned 200 for the same valid, rotated and base64url verification vectors and 401
for the invalid signature, without dispatching an event. The shared vectors
verify cryptographic compatibility; they do not establish a mounted native
webhook or a durable subscription journey.

Whole #22155 coverage remains partial: event schemas, direct subscription/store
lifecycle, bounded webhook processing and callbacks are separate work. Managed
adapter context, nullable TTLs, Eve session callbacks/recovery and owning
admission also remain pending. This prerequisite creates no public ingress,
subscription, authorization grant, agent dispatch or advertised server extension.

## Stateful HTTP session lifecycle qualification

Eve #4794 (`932a56169b7ea6bc3780791ece39349309969aef`) and #4797
(`24cf2b848438e8121663811999de3fdbf21ce4f7`) include a real stateful
2025-era server, per-step disposal, bounded session termination, and one inbound
GET stream. Native context disposal is the runtime-owned `34df758` implementation
(canonical integration `f6ad27c7`), rather than TypeScript dependency patching.
The pinned `rmcp` 3.4.0 worker opens its common stream only after the legacy
initialize/initialized exchange and serializes session transitions. Its session
cleanup uses a five-second timeout. A sessionless non-authentication discovery
4xx is converted to a correlated legacy signal by that dependency; a native
loopback regression proves a bare 400 proceeds to initialize on the same HTTP
endpoint without changing production fallback policy.

`mcp_session_lifecycle_tests.rs` verifies two distinct clients terminate two
sessions exactly once, no GET precedes initialization, a live stream remains
single flight after advancing the clock, and a stalled DELETE settles under the
native deadline. The test observes DELETE arrival before advancing five seconds;
it does not assume real network arrival happened within one millisecond of timer
creation. `adam-session/tests/mcp_step_sessions.rs` joins actual framework
compilation and bundle resolution to ConnectionProvider, with_context_scope and
a real TCP server. Success/error/success scopes preserve registry definitions,
create distinct sessions and delete every live session. Removing only the
provider's dispose call reproduced a leaked-session assertion, and restoring it
passed. Its stalled DELETE case also bounds completion of the whole scope.

The reproducible external fixture is
`examples/mcp_stateful_reference_server.mjs`, run beside pinned
`@modelcontextprotocol/server` 2.0.0. The native `mcp_reference_client` example
passed default discovery, tool listing/call, raw/model projection and close
using the synthetic reference bearer. The server recorded discover400,
initialize200, initialized202, one session-bound GET200, list200, call200 and
DELETE200, ending with zero live sessions. The fixture follows the upstream
session router and uses the actual reference SDK transport. It runs only on
loopback, bounds request bodies and creates no real authorization grant.

Focused commands (with the isolated target and debug/incremental settings used
above): `cargo test -p adam-connections --lib session_lifecycle_tests` and
`cargo test -p adam-session --test mcp_step_sessions`. The external check copies
the new `.mjs` fixture beside the existing pinned SDK installation, runs `node
mcp_stateful_reference_server.mjs`, then invokes `cargo run -p adam-connections
--example mcp_reference_client -- <printed-loopback-url>` with
`ADAM_MCP_TEST_BEARER=synthetic-reference-test`.
All 411 connection library tests, 31 connection integrations and both joined
scope tests pass. All-target connection/session clippy with denied warnings also
passes in the isolated MCP target. Independent runtime source review covers the
joined fixture; no installed consumer or paid model was used.

The first qualification established successful initial common-stream ownership
and scope cleanup, but found that the native worker logged an initial optional
GET network failure without retrying it. The follow-on native adaptation below
closes that recovery gap. Package release and installed-consumer qualification
remain separate gates.


## Initial legacy GET recovery

The complete pinned #4794/#4797 diffs add disposal, single-flight inbound streams
and bounded termination; their other runtime edits clarify client/registry
ownership. The TypeScript exact-snippet patch mechanism maps to Adam's pinned
native SDK and source-derived regressions. Native registry definitions remain
session-owned while each scope closes its clients. Reverse provider disposal on
success and failure is supplied by the runtime-owned implementation; its generic
failure-path tests and the joined real-network scope tests establish that seam.

The additional native wrapper now recovers an initial legacy common GET network
failure within the existing SDK-owned stream future. It matches the pinned AI
SDK default of two retries, waiting one second and then 1.5 seconds. Eligibility
requires a session ID, an explicitly negotiated supported legacy protocol and no
Last-Event-ID. A shared single-session claim prevents duplicate initial retry
loops without retaining an unbounded set of server session IDs. No timer or task
is detached. Each attempt retains the existing request-time credential/header
resolution. Only wrapped network request/connect/timeout failures without an
HTTP status retry; builder, authorization and status failures propagate.

Eleven lifecycle tests cover the source scenarios and native boundaries: initial
failure then one attached stream, no repeated initialize/initialized/list POSTs,
the exact two-retry cap, close while a retry wait is armed, close of an attached
stream's actual socket, HTTP401/403/404/405/500 refusal, and modern/resuming GET
isolation. The timer test observes actual retry-future cancellation using a
private per-client test-only drop guard, then advances past retry delays. It
keeps ordinary real-clock DELETE qualification separate from virtual-time I/O.
The original dropped-first-GET test failed before implementation. Wrapping the
retry future in a detached task also failed the cancellation assertion; restoring
inline ownership passed. The joined scope recovery test waits for the second
actual GET before disposal and verifies the same session is then deleted.
Disabling retries reproduced its timeout; restored source passes.

All 418 connection library tests, 31 connection integrations and three joined
scope tests pass; all-target connection/session Clippy denies warnings. Runtime
peer review clears the bounded production retry seam. Existing established-stream
reconnection stays with the pinned SDK; this change introduces no POST/effect
retry, status fallback, modern reconnect extension, public route or agent grant.
The full portable #4794/#4797 behavior is ready for integration disposition;
release and installed consumer gates remain pending.
After the fix, the native reference client also passed the pinned SDK 2.0.0
modern-only server in both JSON and SSE response modes, retaining discovery,
headers, call, projection and close behavior. Both synthetic loopback servers
were stopped after qualification. These probes do not qualify mid-call
notifications, an installed application or authorized Horde execution.


Configured protocol headers are included in the retry boundary. An actual
loopback regression reproduced three GETs after an authored modern-version
override despite legacy negotiated metadata. Classification now records the
final merged headers inside the existing per-attempt send closure; both the
negotiated and actual outbound versions must remain legacy. This adds no second
credential/header resolution and no cross-call observer. The regression now
observes exactly one modern-version request. Authored Last-Event-ID remains a
reserved-header error rejected by the pinned backend before I/O; its negative
control observes zero requests, and explicit resumed GETs retain their prior
retry behavior.

## Remaining source audit after the lifecycle batch

This read-only audit compares the frozen upstream merge commits below with Adam
`322bd251e682a6049c6c8d5fb7067aa44470462d`. It records unfinished work; it
adds no implementation, tests, release qualification or capability advertisement.
The receipts remain `partial`/`pending`. The reviewed scope is the named primary
production diff, unless explicitly stated otherwise. Other changed files,
regressions, documentation and package behavior still need whole-PR review.
Backport titles alone never establish duplicate coverage.

### OAuth target validation and refresh recovery

| PR | Frozen merge commit | Reviewed primary production paths |
| --- | --- | --- |
| AI #21833 | `a9cea742389b987c7e48349defebc967ded1ff3b` | `packages/mcp/src/tool/oauth.ts` |
| AI #21835 | `2b1c2df9a948ee4bd0a0b86706b5a8804ed58610` | `packages/mcp/src/tool/oauth.ts` |
| AI #21862 | `4d0500e320d63aede7db2b7bdcdf96dd04539f70` | `packages/mcp/src/tool/oauth.ts` |
| AI #22065 | `5267a7a5390968e2d70b5d9ea944cd16df8a7d8c` | `packages/mcp/src/tool/oauth.ts` |
| AI #23581 | `b7927f67e1a442485c0d3ab2e4015cece4cbcc15` | `packages/mcp/src/tool/oauth.ts`, `oauth-types.ts` |

The #21833/#21835 MCP callers route metadata and credential requests through
`fetchWithValidatedEndpoint`/`fetchWithValidatedRedirects`, and distinguish the
configured target or trusted local origin from metadata-selected targets. The
shared provider-utils implementation and its complete regressions have not been
reviewed by this slice. Adam's `OAuthBroker::new` disables redirects, and its
issuer/token-endpoint binding prevents credential reassignment; neither supplies
DNS/IP validation and pinning for metadata-selected endpoints. Those native
transport guards and source-derived DNS/loopback regressions remain work.
Dependencies are the shared validated-fetch behavior in each pinned PR, then
native discovery, registration, code exchange and refresh request coverage.
AI #22248/#22249's completed same-origin URL construction does not close this
separate resolved-network-target boundary.

For #21862, `OAuthBroker::invalidate_rejected_token` and
`TokenVault::invalidate_access_token` already compare the rejected access token
and encrypted row before expiry, preserving a newer grant. However,
`OAuthBroker::refresh_token` currently maps a failed refresh to `OAuthError::Token`;
it does not identify an `invalid_grant` refresh generation, atomically invalidate
only that rejected generation and restart authorization. The upstream production
diff supplies that lifecycle as well as the conditional invalidation interface.
The existing CAS regressions therefore support partial coverage only.

The #22065 backport includes the refresh-attempt capture and conditional
invalidation from #21862 in addition to callback-code preservation. Its completion
depends on #21862 and whole-backport qualification. This does not change the
completed AI #22055 callback receipt: the actual native
`failed_callback_code_preserves_existing_tokens_and_client_registration` test
covers that narrower original delta.

The #23581 backport also retains validated authorization-server information
across rejected-refresh invalidation and the authorization retry. Adam's static
client issuer binding and persisted grant provenance are implemented, but the
backport's retry path still depends on #21862, then a regression proving that
invalidation/retry cannot lose the original issuer/token-endpoint binding. It is
not promoted to duplicate coverage from #23579's credential-binding receipt.
Its remaining changed tests/docs require whole-PR review.

### OpenAPI identity and request boundaries

| PR | Frozen merge commit | Reviewed primary production paths |
| --- | --- | --- |
| Eve #4785 | `d8414ad4aed35d90759736c68c9ad600c54aa13f` | `runtime/connections/openapi-operations.ts` |
| Eve #4931 | `0857ff4ecade94f21b7f6a09ef6057a41d10b5cb` | `runtime/connections/openapi-client.ts` |
| Eve #4745 | `57d4272b7a39c6a179c7b88aff3111bafaf99b2c` | `public/definitions/connections/{mcp,openapi}.ts`, `internal/authored-definition/source-identity.ts` |

Eve paths in this table are relative to `packages/eve/src/`. Native
`openapi_operations::sanitize_tool_name` truncates the initial name to 64
characters, but `unique_name` appends `_2` and subsequent suffixes without
reserving space. #4785 truncates the base for each suffix; collision cases at the
limit still need a native regression and implementation.

Native `OpenApiConnectionClient::request` URI-encodes path parameter values and
then parses the assembled URL. It does not reject exact `.`/`..` values, which
URL normalization can interpret as path traversal even when encoded. #4931 adds
that rejection before replacement. Qualification must demonstrate refusal before
HTTP dispatch and retention of ordinary encoded path segments. It depends on the
existing OpenAPI request path, independently of the name-length fix.

`ConnectionDefinition::definition_key` keys MCP definitions only by URL and
OpenAPI definitions by base/spec URL or description fallback. #4745 instead uses
a shared key derived from `[url, description]`, including both definition factories
and the resolver, so same-host connections remain distinct for `toolResultFrom`.
A native adaptation must preserve existing durable identifiers while qualifying
definition resolution and result lookup for two connections sharing one host.
The complete resolver/test delta has not been reviewed here; changing the factory
alone would not establish parity. This identity work depends on the owning
compiler/runtime lookup contract, not on declaring either connection absent.

### Approval metadata and direct client API

| PR | Frozen merge commit | Reviewed primary production paths |
| --- | --- | --- |
| Eve #4596 | `f5e5183ae40287c9c922b6b4591fb36b53950412` | `approval/definition.ts`, `execution/catalog/connection-entry.ts`, public approval exports and compiler compatibility changes |
| AI #21964 | `bba39278b5d5930c5324a39cc6bd9da7e19c09c3` | Complete primary diff, including export, type/runtime regressions, example and docs |
| AI #22484 | `2913c8c22fd3f5dcb6e05f5187d8b50d8243adcc` | `packages/mcp/src/tool/{mcp-client,types}.ts` |
| AI #22513 | `d07f0d5bea11099fd20a482c78c1a80d28f73ecc` | `packages/mcp/src/tool/{mcp-client,types}.ts` |
| AI #22518 | `c87913e46adf3d919618f3b69f868c7cd374d06e` | `packages/mcp/src/tool/{mcp-client,types}.ts` |

#4596 forwards the called tool's server annotations to request-time approval,
leaves them absent when listing fails or the server supplies none, and preserves
the approval-recheck marker. Adam captures `ConnectionToolMetadata.annotations`,
but `ApprovalContext` has no corresponding field and fixed connection approval
does not forward it. This work depends on Eve #4023's catalog/approval seam and
must preserve the current recovered-call recheck behavior. Server annotations
remain untrusted hints, rather than authority. Other changed tests and whole-PR
compatibility behavior remain unqualified.

#21964 exports `MCPClientError` with optional JSON-RPC code and HTTP status, URL
and response body, allowing typed retry classification from the package root.
The complete pinned diff was read; its native regression has not been ported.
Adam publicly exports `ConnectionToolError`, but its variants are authorization
and `Other(BoxError)` rather than a supported typed MCP transport-context API.
The public `mcp_client::read_http_status` helper already extracts a status from
nested errors, but does not expose the full typed context contract. A native
adaptation needs a documented typed interface, bounded/redacted retained context
and a real failed-initialization classification regression. This is separate
from OAuth's typed issuer-mismatch error and must not introduce automatic effect
retries.

#22484 and its #22513/#22518 backports permit direct tool execution without AI
SDK execution options. Adam's `ConnectionClient::execute_tool` still requires a
`ConnectionToolExecuteOptions` argument. Its `Default` implementation makes an
explicit default possible but does not demonstrate the same direct-call surface.
A source-compatible native convenience/API adaptation and call-without-authored-
options regression remain pending. The complete test/type/package deltas of all
three PRs still require reconciliation; their shared production behavior should
be implemented once, then evidenced separately for each frozen source.

### Missing stdio client surface

| PR | Frozen merge commit | Reviewed primary production paths |
| --- | --- | --- |
| AI #21435 | `1ffd453bb3117d67fab41f88f7b8c08daf6cd634` | `packages/mcp/src/tool/mcp-stdio/get-environment.ts` |
| AI #21465 | `86fcba3e32c3e04026e1a59298af826f29f06fd7` | Same environment helper in release-v6 |
| AI #21470 | `98a5ad393cdf3517d1d10a143cddd84c5eb13a80` | Same environment helper in release-v5 |
| AI #19430 | `fce9210c6405c0ad8452fee3f50717e8ea910b97` | `packages/mcp/src/tool/mcp-stdio/{create-child-process,mcp-stdio-transport}.ts`, `mcp-sse-transport.ts` |

Adam's current `McpConnectionClient` creates HTTP and legacy HTTP+SSE sessions;
there is no authored stdio client/process configuration in that surface. The
#21435/#21465/#21470 diffs preserve explicit environment values over inherited
allowlisted defaults, comparing keys case-insensitively on Windows. Missing
stdio support does not make portable environment or process behavior
inapplicable. A native stdio adapter and lifecycle/security contract are the
prerequisite, followed by explicit-environment precedence and platform-specific
key-comparison regressions. The full tests/package diffs remain unreviewed.

#19430 additionally adds opt-in shell configuration (default remains disabled)
and retains SSE HTTP error status/URL/body context. Its production edits were
read, but neither the shell/process adapter nor the complete typed error-body
contract is implemented by the current transport status error. Stdio work depends
on the native adapter prerequisite; the error-context part overlaps #21964 and
must retain bounded ingestion and safe diagnostics. The remaining tests and
whole-PR portable disposition are pending. No process spawning, shell execution,
new endpoint or external qualification occurred during this documentation audit.

## OpenAPI follow-up from candidate 0fabccd5

This isolated follow-up starts from
`0fabccd55d458bf09547b5bc7ddd0f83156540fa`. The earlier remaining-source
inventory describes Adam `322bd251`; the three OpenAPI findings below now have
native implementations and source-derived qualification. The complete immutable
PR diffs were read, including their production changes, regression scenarios,
documentation, npm changesets and TypeScript compatibility metadata:

| Upstream PR | Frozen merge commit | Native disposition |
| --- | --- | --- |
| Eve #4785 | `d8414ad4aed35d90759736c68c9ad600c54aa13f` | Adapted: reserve collision suffix space inside the 64-character tool-name limit. |
| Eve #4931 | `0857ff4ecade94f21b7f6a09ef6057a41d10b5cb` | Adapted: reject resolved path values equal to `.`/`..` before operation dispatch. |
| Eve #4745 | `57d4272b7a39c6a179c7b88aff3111bafaf99b2c` | Adapted: share JSON `[url, description]` fallback correlation across factories and runtime lookup. |

The #4785 unit regression preoccupies the maximum-length base and its `_2`
variant, then checks suffixes `_3` through `_11`. A real OpenAPI client's metadata
also retains three distinct provider-legal names for colliding operation IDs.
Both regressions failed with the original suffix implementation, then passed.
Sanitization and the initial 64-character cap retain their existing behavior.

For #4931, validation runs after `providedArguments` resolves and overrides model
arguments. Direct `.`/`..` values and an asynchronous application-provided `..`
failed the new regressions by reaching a real loopback server before the fix.
They now fail before operation HTTP dispatch. Positive requests retain the exact
encoding of `release.v1/café 100%`, `folder/../item` and `folder/./item`, while
query values equal to `..` remain valid. The error names the parameter, tool and
connection without echoing its supplied value.

For #4745, MCP fallback correlation uses endpoint URL and description; OpenAPI
uses authored `baseUrl` or an empty string plus description. The spec URL is not
an OpenAPI fallback substitute. The existing runtime resolver already registers
`ConnectionDefinition::definition_key()`, and the generic `ToolResultSource`
already accepts both protocols, so no production runtime/protocol change was
needed. A new dedicated runtime test compiles actual framework/module bindings,
resolves the authored connections and narrows historical result wire through
freshly constructed MCP/OpenAPI definitions. Same-host Jira/Confluence copies
match only their own result, and a spec-only OpenAPI copy matches correctly.
Replacing only the tuple method with its original URL-only implementation made
the joined same-host regression fail; restoration passes.

Identical URL/description tuples still become ambiguous rather than selecting
another connection. Explicit source stamps retain precise matching.
`DefinitionKey::connection` keeps its existing URL-only format for callers that
explicitly register/stamp that key; no automatic ambiguous legacy alias is
introduced. Source-derived identifiers, authorization URLs, call IDs, qualified
tool names and serialized result bytes are unchanged. Tests cover explicit
legacy/source registration and round-tripping existing result wire. The pinned
TypeScript epoch/export declarations map to Adam's existing generic Rust API and
its compile/runtime regressions; npm changesets map to this native behavior and
future release notes rather than a second JavaScript publication.

### Separately discovered redirect boundary

Review found that OpenAPI's default reqwest client followed redirects after
attaching credentials and application-provided path/query/body values. This is
an independently discovered native security correction
(`739f07187361506359258094a3aa1e00fcad8a14`), not an implementation credited
to #4785, #4931 or #4745. Both spec fetches and operations now use one
client with redirects disabled. An operation's original 3xx remains its existing
`status`/`statusText`/`body` result; a spec's 3xx fails its existing non-success
check. Same-origin redirects also stop, preventing implicit effect replay or
method rewriting. No operation retry is added.

The original client reproduced a foreign 307 request carrying a synthetic custom
API key and hidden body. A separate restored-source mutation reproduced a foreign
GET whose generated `Referer` contained the source API-key query. Regressions
now cover bearer, custom header and query credentials, authored headers and
provided path/query/body values across same-origin and cross-origin 302/307/308;
each retains exactly one original operation and zero destination requests.
Actual redirected spec loading is also refused before fetching the foreign
document. These are synthetic loopback fixtures, not evidence of exposed live
credentials. The review and tests qualify redirect isolation; they make no broader
claim about DNS pinning or bounded OpenAPI response-body ingestion.

Focused qualification used this worktree's own target with
`CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0`:

```sh
cargo test -p adam-connections -p adam-definitions --lib
cargo test -p adam-runtime --test connection_result_identity
cargo clippy -p adam-connections -p adam-definitions --all-targets -- -D warnings
cargo clippy -p adam-runtime --test connection_result_identity -- -D warnings
```

All 426 connection library tests, 69 definition tests and two joined runtime
identity tests pass. Both scoped Clippy commands deny warnings. Independent
source/security review read the pinned upstream patches and the restored final
native diff and fixtures. New release fields remain unset: integration, protected
CI, immutable publication and consumer qualification are still delivery-owner
gates. Other pending MCP/OAuth/events/skills capabilities are not changed by this
follow-up. No live credential, model, runtime dispatch or public ingress was used.

## OAuth target pinning follow-up (AI #21833 / #21835)

This isolated batch starts from `f97366309a9b02593b5b2d0b4f7502739a0bcf33`.
Both complete immutable backport diffs were reviewed, including MCP production
and regression changes, the shared validated-endpoint/redirect helpers,
connect-time lookup/pinning, real-socket wrapped-fetch tests, runtime selection,
download fixture changes, changesets and deployment-tracer setup:

| Upstream PR | Frozen merge commit | Current whole-PR disposition |
| --- | --- | --- |
| AI #21833 (release-v6) | `a9cea742389b987c7e48349defebc967ded1ff3b` | Partial/pending: native OAuth target transport implemented; general AI/provider downloads still require qualification. |
| AI #21835 (release-v5) | `2b1c2df9a948ee4bd0a0b86706b5a8804ed58610` | Partial/pending: same shared transport, including this branch's credential-endpoint guard/redirect changes; broader downloads remain pending. |

`OAuthHttpClient` owns its native HTTP policy. Before each hop it checks the
HTTP(S) URL, user information, hostname and literal IP. For hostname connections,
a custom reqwest `Resolve` implementation checks **every** address from one OS
lookup and returns exactly that validated answer to the connector. An empty or
mixed public/private answer fails. The original URL remains intact for Host,
TLS hostname and certificate verification; the implementation never rewrites a
hostname URL to an IP or disables certificate checks. Each hop builds its own
client/pool with `no_proxy()` and redirects disabled. A process-isolated proxy
fixture observes one target request and zero proxy requests. The actual HTTP
Host is asserted; this is not a separate external TLS-provider canary.

The native classifier reuses Adam's conservative shared reserved-network policy
and adds the pinned AI source's site-local IPv6 and embedded IPv4-translated
checks. Adam deliberately also rejects its existing documentation, multicast,
transition and reserved ranges, including public-looking addresses inside those
prefixes; this is not a claim that its allowed-address set is byte-for-byte
identical to JavaScript's classifier. Inline `data:` download handling belongs to
the remaining general-download work, not OAuth endpoints.

Only owning application configuration grants access to private origins. The
broker derives exact origins from its authored resource/static endpoints.
Applications configure additional origins with
`OAuthHttpClient::with_configured_origin` and supply that transport through
`OAuthBroker::with_http_transport`; `BrokerConfig` retains its existing source
shape. Origins include scheme, host and
effective port. Unlike the pinned JavaScript local-loopback convenience rule,
a metadata-selected authorization server at another private/loopback port must
be configured explicitly. This is a deliberate tighter native adaptation:
metadata, redirects, pending authorizations and stored credentials never add
trusted origins. A blocked private target reports that its exact origin needs
configuration. Existing same-origin local OAuth works, and regressions prove
that a second private server works only with that explicit grant. Recreating a
broker after removing the extra origin prevents a previously persisted pending
attempt from sending credentials there.

The default broker uses only policy-owned discovery and registration helpers.
OAuth2 code exchange/refresh and OpenID discovery/JWKS use the same transport's
`AsyncHttpClient` implementation. Standalone safe APIs have the
`*_with_transport` suffix, including generic device authorization/polling;
`adam-setup` reexports additive safe RFC 8628 wrappers. Its bespoke subscription
login transports are outside this port. Metadata GETs follow at most ten
redirects, validating every target before I/O and clearing headers when the
origin changes. Credential POSTs reject redirects, including same-origin
302/307/308, without replaying the code, verifier, refresh token or client
metadata. Retained response bodies are capped at 4 MiB before extending the
buffer, including OAuth2, OpenID/JWKS and direct safe helpers. There is no new
retry or request deadline; caller cancellation drops its pending request/DNS
future. This does not claim graceful joining of the OS resolver's internals.

Existing APIs taking an explicit raw `reqwest::Client`, and
`OAuthBroker::with_http_client`, remain source-compatible custom-transport paths.
They execute the supplied client rather than silently ignoring it; a regression
observes its authored default header. They delegate DNS, proxy and redirect
safety to that caller and have **no native target-pinning qualification**. Prefer
`OAuthBroker::with_http_transport` and the safe helpers. The default broker never
falls back to a raw/custom path, and this is not a model-selectable policy option.
The shared body-size cap also applies to the retained compatibility wrappers.

Regression qualification includes actual malicious registration and code/PKCE
journeys, a failed-refresh private target, mixed/empty/private DNS, canonical
literal encodings and IPv6 embedding, per-hop redirects, original Host,
exact-port/scheme trust, OpenID's response-selected JWKS, device helpers,
configured-origin removal and cancellation. The malicious metadata fixture
asserts the exact selected endpoint before making the call. Restoring only the
original broker made both registration and code/PKCE security assertions fail;
removing only the DNS guard made the public-hostname/private-address socket
fixture fail. Removing `no_proxy()` also failed the isolated child by observing
the proxy response instead of the target response. All mutations were restored
before final checks. The implementation is
`93c77631e3f6d80e89ae422d072094de9e1853e5`. All credentials
are synthetic loopback fixtures; no live account or remote model was used.

Focused checks use this worktree's own target with
`CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0`:

```sh
cargo test -p adam-oauth --lib
cargo test -p adam-setup --lib flows::chatgpt_auth
cargo clippy -p adam-oauth -p adam-setup --all-targets -- -D warnings
cargo fmt -p adam-oauth -p adam-setup -- --check
cargo xtask upstream check
```

The 150 OAuth library tests and six scoped setup tests pass. Independent source
and security review examined the full native transport/default callers and the
pinned primary patches. Release and assembled-consumer qualification remain
unset and belong to the integration owner.

Whole AI #21833/#21835 remain pending: this batch does not qualify the default
transport for every AI/provider download surface, JavaScript runtime/global-fetch
wrapper compatibility, or npm/Undici deployment packaging. Rust's policy-owned
transport adapts the OAuth boundary without pretending those other surfaces are
implemented. The separate AI #21862 generation-conditional refresh recovery
and compound #22065/#23581 were not credited to target pinning. Their subsequent
source review and native qualification are recorded below.


## Refresh rejection and concurrent credential replacement

The complete immutable AI #21862
(`4d0500e320d63aede7db2b7bdcdf96dd04539f70`), #22065
(`5267a7a5390968e2d70b5d9ea944cd16df8a7d8c`) and #23581
(`b7927f67e1a442485c0d3ab2e4015cece4cbcc15`) patches were read, including
production code, regression tests, docs, examples and Changesets. #22065 is a
compound release-v6 backport: its callback-code protection and refresh recovery
must both be accounted for. The callback-invalidates-storage behavior appearing
in the older #21862 test is superseded by #22055/#22065; Adam retains the later
behavior rather than restoring that bug.

Rejected-refresh implementation `bd07a8cb44395c667f49365e44c099fcbc3e1fe8`
captures an owned access-token, refresh-token and authorization-server-binding
snapshot before sending the refresh. On a typed OAuth `invalid_grant`, the vault
compares all three against the stored credential at the same scope/principal.
After reading that current encrypted row, its atomic UPDATE also compares the
nonce and ciphertext, so a write between that read and UPDATE defeats retirement.
The original encrypted row is **not** captured before HTTP. Different token or
binding identities survive; an expiry-only change or re-encryption of identical
access/refresh/binding values intentionally remains the same rejected generation.
The existing per-broker single-flight lock reduces duplicate work, while the SQL
predicate supplies cross-broker arbitration independently of that lock.

Retirement removes access/refresh material but retains the validated issuer and
token endpoint in an expired row. It neither inserts a missing row nor changes an
unrelated principal/scope. This reuses the existing encrypted `StoredToken` JSON
fields with empty access, absent refresh and expiry zero; it adds a tombstone-like
internal state, not a new schema/version or credential wire field. A real SQLite
close/reopen fixture starts from old JSON without an authorization-server field,
retires it through authored static endpoints, and verifies the retained issuer
fence after restart. An older field-only reader still decodes the retired JSON as
expired without a refresh token; this does not claim a separately executed old
binary. An unbound legacy grant is retired without inventing an issuer pin or
sending it to a metadata-selected token endpoint.

After the first rejection, the broker rereads storage. A live winner at the same
issuer and token endpoint is returned directly. A genuinely new expired winner
may be refreshed once. A rewrite of the same rejected credentials is never spent
again, even when its new expiry claims it is live. An absent or retired credential
requires sign-in. A changed/missing issuer binding fences recovery before a live
return or another HTTP request. A second new-generation `invalid_grant` returns a
failure and leaves that newer row intact; there is no third refresh attempt or
promise of eventual `Required` in that case. Other provider errors and malformed
responses preserve the stored generation. Callback code errors preserve existing,
newer and absent grants, including a grant saved while that code request was in
flight; they do not automatically retry or create another pending authorization.

This adapts the upstream optional provider invalidation context to Adam's owned
Rust snapshot and encrypted vault, instead of exposing a JavaScript callback API.
The sample in-memory provider's mutable-object hazard becomes an owned-value
regression, with actual independent broker requests sharing the same vault.
AI #21862 and compound #22065 have source-complete native adapted dispositions,
independent of publication. The refreshed grant still undergoes the existing
current authored-origin and issuer checks; recovery does not confer new network
or credential authority. BrokerConfig, explicit custom transport behavior and
existing callback/history identifiers retain their previous interfaces.

AI #23581 stays **partial/pending**. Its retained validated authorization-server
information across invalidation/retry is covered, including same-server fresh
sign-in and rejection of a changed server after reopen. Existing #23579 app-owned
binding of static confidential credentials remains intact. The full backport also
contains `client_secret_post` and custom `addClientAuthentication`/allowlist cases.
Adam's current BasicClient path has no equivalent qualified custom-authentication
handler; these are remaining capabilities, not inapplicable packaging.

A separate native follow-up, `59a5359989ffd7236f81cebe821134467182c3c6`,
also arbitrates successful refresh saves. A delayed successful response may
update only the attempted token/binding identity through
the same encrypted-row conditional UPDATE. It cannot overwrite a completed
callback grant, recreate a deleted row or restore retired credentials. On losing
that save, it rereads a live same-bound winner; an absent or same-bound retired
row returns no token,
changed binding fails, and a newer expired refreshable row returns a failure
without automatically spending another grant. The next ordinary invocation may
resolve that current generation. This extra successful-save fix is not credited
to #21862/#22065, whose reviewed source changes concern failed refresh recovery.

Qualification uses synthetic loopback credentials and actual code/refresh HTTP
requests. The original two-broker refresh-loser and current-rejection tests were
RED before implementation. Removing the encrypted-row SQL predicate makes the
stale-write fixture fail; removing the same-rejected-generation guard spends the
forbidden old refresh token. Both mutations were restored before final checks.
The separate successful-save regression pauses an old successful refresh while
another broker completes a real authorization-code callback, then proves the
callback grant survives and is returned. Deletion, retirement, changed binding
and expired replacement controls assert no implicit second request. These are
native OAuth/SQLite journeys, not live-provider, PostgreSQL or external MCP-client
qualification. Integration, immutable publication and consumer gates remain open
with `release: null`.

The final lane checks pass all 164 OAuth library tests and all-target Clippy.
An independent read-only source/security review cleared the final successful-save
delta and its actual HTTP controls. Replacing its conditional save with the prior
unconditional `vault.put` makes the callback-winner assertion fail; restoration
was verified byte-for-byte before rerunning the full 164 tests and Clippy.

Focused checks (using the lane's own target and debug/incremental settings above):

```sh
cargo test -p adam-oauth --lib
cargo clippy -p adam-oauth --all-targets -- -D warnings
cargo fmt -p adam-oauth -- --check
cargo xtask upstream check
```
