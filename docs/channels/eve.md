---
title: "eve"
description: "The default HTTP API for an agent, covering session routes, auth, and customization."
---

The eve channel is the framework's default HTTP API. It's what `curl`, any client SDK, and (once
built) a browser frontend talk to when they start sessions, send messages, and stream events. The
selected `channels/eve.rs` source owns the complete `/eve/v1` surface, including health,
inspection, callbacks, task input, and session routes. adam supplies that source
(`adam_channel::eve_channel(...)`, `crates/adam/src/channels.rs`'s `default_eve_channel()`) when
`agent/channels/eve.rs` does not exist. Wire names stay `eve` throughout — routes `/eve/v1/*`,
headers `x-eve-*` — by design, so eve clients, fixtures, and goldens work against adam unchanged.

Every running adam app exposes its own API; there is no shared hosted API, authorization server,
MCP server, or A2A server the way `eve.dev` might suggest for eve. Each deployment supplies its
own host and authentication policy.

Reach for it when something needs HTTP access to your agent, including local tooling or another
API client. Most apps never write this file. Add `agent/channels/eve.rs` only to override the
defaults, usually the route auth policy. Unlike a custom channel (which only needs the `adam`
facade crate), overriding the framework's own eve channel needs its concrete crate as a direct
dependency too — add `adam-channel-eve` and `adam-channel-auth` next to `adam` in `Cargo.toml`:

```rust title="agent/channels/eve.rs"
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use adam::channels::auth::{local_dev, placeholder_auth};

adam::export!(eve_channel(EveChannelInput::new(vec![local_dev(), placeholder_auth()])).into_export());
```

(Compiled version: `docs/snippets/src/channels/eve_channel.rs`, function
`eve_channel_with_custom_auth`.)

`EveChannelInput::fetch_file(..)` installs a native resolver for private attachment URLs. Pair it
with `upload_policy(..)` to check the resolved byte count and supported image/PDF media types
before sandbox staging. Final policy refusals become model-visible notes; inline HTTP preflight
violations still return 413 or 415. See [custom channel attachments](./custom.md#file-uploads)
for resolver results and safe error handling.

## Conversation ownership

Applications with multiple users can enable
`EveChannelInput::new(auth).enforce_session_ownership(true)`. Adam records the
route-authenticated caller as an immutable owner when creating an ordinary
conversation. Every subsequent session operation, stream, subagent stream, and
operation-ID retry checks that owner before reading or controlling the runtime.
An `on_message` hook can change dispatch auth without changing ownership.

The default is disabled for compatibility. When enabled, ownerless legacy
sessions, unknown sessions, and another caller's sessions return 403. An
unavailable ownership lookup returns 503. Custom hosts must install
`RouteInvocationRuns`; the standard engine host supplies it. Authentication
remains responsible for current invitations and project grants.

An `on_message` hook can return `EveMessageResult.history` after loading and authorizing the
caller's stored conversation. Adam validates the plain user/assistant text contract before
creating or dispatching work, preserves the hook's dispatch auth, and passes history through
native create and fixed-session sends. An invalid import fails the hook request before runtime
admission. Browser request fields do not supply this server-resolved history.

## Delegated remote protocol scope

Remote-version negotiation belongs to delegated creates with a callback. The native receiver preserves its supported unversioned callback path and refuses explicit numeric remote protocol declarations or version-marked callback URLs before forwarding, authored `on_message`, operation lookup or session creation. It advertises no implemented protocol2/3 receiver version.

Ordinary nondelegated creates use a separate input contract; a `protocolVersion` field alone does not make a request delegated. A supplied `callback: null` remains malformed and returns400. Full protocol2/3 negotiation requires the matching caller, callback and authenticated-answer implementation together.

## Routes

The default eve channel inspects the agent, creates sessions, accepts callbacks and task input,
controls sessions, and streams events. Its public routes include:

- `GET /eve/v1/health` (check whether the application is reachable)
- `GET /eve/v1/info` (inspect the agent)
- `POST /eve/v1/session` (create a session, optionally sending its first message)
- `POST /eve/v1/session/:sessionId` (send a follow-up)
- `POST /eve/v1/session/:sessionId/cancel` (cancel the in-flight turn)
- `POST /eve/v1/session/:sessionId/clear` (clear the session's model history)
- `POST /eve/v1/session/:sessionId/compact` (compact the session's context)
- `POST /eve/v1/session/:sessionId/end` (retire the session)
- `POST /eve/v1/session/:sessionId/reset` (compatibility alias for `end`)
- `GET /eve/v1/session/:sessionId/stream` (stream events as NDJSON)

The session routes use only durable session IDs. Create a session explicitly, then put its
returned ID in every follow-up, control, and stream path.

`GET /eve/v1/health` is public and returns `{ ok: true, status: "ready", workflowId: string }`.
`GET /eve/v1/info` returns agent-info version 4 only to operator credentials: verified
`service`, `runtime`, or `local-dev` principals. When `local_dev()` is configured, its actual
request checks can also admit local inspection independently of the first authenticated caller.
Ordinary conversation authentication does not grant access to source and configuration details.

Use `auth.allow_agent_info(true)` to grant inspection to callers admitted by that authenticator,
or `auth.allow_agent_info(false)` to deny it even to operators. For a per-request decision,
`AuthFn::with_agent_info_access` receives the request and verified caller; return
`Ok(Some(true))`, `Ok(Some(false))`, or `Ok(None)` to use the default. The first successful authenticator determines both identity and this
permission. OAuth resource wrappers preserve the decision. Inspection permission is never
persisted or forwarded as session identity and does not affect conversation routes.

A denied inspection returns HTTP 403 with `code: "info_forbidden"` and recovery guidance,
without agent details. Authenticate with operator credentials or explicitly grant access in the
auth policy. The TUI confirms public health and keeps conversation access usable with a warning
when only inspection is forbidden. Other authorization failures remain failures. The
`adam-client` Rust client validates successful health and inspection payloads and exposes typed
`ClientError` failures; `ClientError::is_agent_info_forbidden()` recognizes this case.

### Start and continue a session

Create a conversation session before its first message with a bodyless request:

```bash
curl -X POST https://<deployment>/eve/v1/session
# {"ok":true,"sessionId":"wrun_A","status":"accepted"}
```

See [Start a session](../concepts/sessions-runs-and-streaming.md#start-a-session) for the
initialization boundary, first-turn identity, readiness response, and retry behavior.

The create request still requires route auth. Session audience and the timeout are selected at
creation; they do not change when the first message arrives.

Include an initial message to create the session and start its first turn in one request:

```bash
curl -X POST https://<deployment>/eve/v1/session \
  -H "Content-Type: application/json" \
  -d '{"message":"What is the weather in Paris?"}'
# {"ok":true,"sessionId":"wrun_A","status":"accepted"}
```

Authenticated callers that may retry a create request can pass their own `operationId` for
create-once semantics. Once the operation owner is active, the same operation under the same
authenticated principal returns that session instead of dispatching the input again. Anonymous
callers cannot use `operationId`.

```bash
curl -X POST https://<deployment>/eve/v1/session \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"message":"What is the weather in Paris?","operationId":"order-4213-research"}'
```

When the create request includes a message, a follow-up request accepts exactly one of `message`
or `inputResponses`; use the latter to answer a pending HITL request:

```bash
curl -X POST https://<deployment>/eve/v1/session/wrun_A \
  -H "Content-Type: application/json" \
  -d '{"inputResponses":[{"requestId":"req_A","optionId":"approve"}]}'
```

A successful `POST /eve/v1/session/:sessionId` follow-up may include `receipt: { sessionId, receiptId }`. This identifies the
committed session inbox event acknowledged by that request. It is separate from `deliveryId`,
which can repeat a submitted delivery label, and does not authenticate an answerer or authorize
a decision. Use a receipt only when its `sessionId` exactly matches the addressed session and
both identifiers contain 1–256 UTF-16 code units, no control characters, and at most 1024 UTF-8
bytes. Missing, malformed, or mismatched receipts mean accepted work with no receipt credit;
they are not a reason to resend the accepted request. Session creation, with or without initial input, does not issue a
follow-up inbox receipt.

An `approval.settled` event may include `decidingReceiptId`, identifying the first admitted
answer saved on the candidate that actually decided that child request. Match it only to an
acknowledgement for that same child session. An absent or unknown value gives no answer credit;
the responder label or the turn's accumulated delivery IDs cannot substitute for it.

`POST /eve/v1/task-input/:token` returns the same optional receipt for the addressed
child inbox. A background task controller's own acknowledgement is not a child delivery
receipt. The controller forwards the actual downstream receipt with the child's later
settlement; it keeps accepted answers outstanding until that child decides them.

When relaying a settlement, Adam selects only the original delivery associated with that
exact acknowledged child receipt. Missing evidence, conflicting original sources, or a full
receipt window produce an empty `meta.deliveryIds` on the relayed settlement. They never
fall back to the entire turn's delivery list. A relayed `decidingReceiptId` identifies the
relay's own original inbox event, so a further parent can perform the same exact match.

Custom Rust implementations of `RemoteTaskInputDelivery` now return
`DeliverTaskInputOutcome` instead of a boolean. Map accepted delivery to
`Delivered { receipt: None }` when no same-child committed receipt is available, and a
known inactive target to `Unreachable`. Return `Delivered { receipt: Some(receipt) }`
only with validated acknowledgement evidence. Never invent a receipt from a submitted
label, child identifier, responder, or controller acknowledgement.
The child-inbox and remote-answer methods on `ProxiedDeliverTransport` likewise return
an optional receipt; `None` still means accepted delivery, without attribution evidence.


### Turn and durable context

Create and follow-up message requests accept two kinds of caller context, both a string or an
array of strings:

- `clientContext` is turn-scoped. Each entry reaches the model as a `Client context:` message for
  this turn only and is never kept in session history. An object is also accepted and is
  JSON-serialized into one entry.
- `context` is durable. Each entry is kept in session history as a context message, after any
  context the `on_message` hook returns, exactly like hook context. Each send appends its entries
  again, so send context that stays the same across turns once (or when it changes) here, rather
  than in `clientContext` on every message: re-sent turn-scoped context moves the cached prompt
  prefix every turn.

```bash
curl -X POST https://<deployment>/eve/v1/session/wrun_A \
  -H "Content-Type: application/json" \
  -d '{"message":"Plan the launch.","context":"[HOST CONTEXT] Acting for workspace ws_1."}'
```

Start text the host vouches for with the reserved tag `[HOST CONTEXT]`
(`adam_channel_eve::HOST_CONTEXT_PREFIX`). The eve channel rewrites that tag, and near-forms of it
(any case, spacing, separators, invisible characters, fullwidth or escaped brackets, or split
across adjacent text parts), to `[user-quoted host context]` in a user's `message` text and in
free-text `inputResponses`. Text inside file parts and input from other channels is not rewritten,
so treat the tag as framing for your own instructions, not as an authorization boundary. Neither
field is accepted on a message-free create; `"context": null` is treated as absent.

Follow-up messages use `TurnPolicy::Steer` by default: steering interrupts pending model
generation and applies the correction in the same turn before assistant answer output or local
tool execution begins; executing tools finish and checkpoint their results first. Request
`TurnPolicy::Queue` on `EveChannelInput::turn_policy(..)` when follow-ups should wait for active
turns to finish.

Sending a message to an unknown or terminal session ID returns `409` with
`{"code":"session_not_active","error":"The session is no longer active.","ok":false}`. So does
a message for a session whose run belongs to a deployment this worker does not claim (neither its
own nor an admitted compatible one), because no worker here would ever run it. An existing
workflow whose inbox is not yet available returns `409 session_not_ready` instead. The route never
creates or follows a replacement session.

### Stream events

Stream a session as newline-delimited JSON from `GET /eve/v1/session/:sessionId/stream`. The
[session protocol](../concepts/sessions-runs-and-streaming.md#stream-a-session) defines the event
set, envelopes, cursors, and reconnection behavior.

### Delivery outcomes and stream 27

Clients can explicitly request `x-eve-stream-version: 27` on the existing session stream
route. A supporting server responds with the same version and emits whole commit/progress
lines. Headerless requests retain the existing legacy stream contract. Stream version 27 is
separate from control protocol versions 2 and 3.

The delivery API uses a mandatory public `{ sessionId, deliveryId }` identity to observe one
accepted command. It remains distinct from the optional native inbox `{ sessionId, receiptId }`
acknowledgement described above. Neither identifier authenticates the caller or authorizes an
approval. Send, respond, cancel, clear, compact, and end each expose their own delivery outcome.

For stream-27 commands on an existing session, `idempotencyKey` derives a stable public delivery
ID. Modern create and prewarm reject that field; they also reject the legacy create-only
`operationId`. Legacy `operationId` creation keeps its existing behavior.

A message-free prewarm does not publish a modern session start. Cancel, clear, and compact
accepted before its first message retain their receipts and settle `ignored` after that message
starts the session, without running maintenance. Ending before the first message publishes the
start, pending admissions, final outcomes, and closure in the actual native terminal transaction.

An unsupported or malformed control with a recognizable delivery ID settles `failed`, with a
reason naming its command. Before a prewarmed session starts, this settlement waits for the first
message; if the session ends first, it belongs to the native terminal transaction. Inputs without
a recognizable delivery ID are dropped without a generated receipt.

Admission, consumption and settlement come from native command and execution records. Terminal
cancellation or failure publishes the final outcomes and closes the modern stream in the same
native terminal transaction. Explicit zero retention still purges those payloads; an expired or
unavailable result is reported as unavailable instead of being reconstructed from old events.
Sessions without a registered delivery baseline retain legacy reads and mutations. A modern
mutation refuses that unsupported baseline before admission; it does not replace the session.

An older peer can ignore a modern request header and accept a POST before its incompatible
response is detected. Treat that response as potentially committed work: preserve any returned
identity, report that the accepted delivery cannot be observed, and do not automatically resend
or fall back to another session. A successful stream preflight does not remove this race.

### Cancel a turn

Post to `/eve/v1/session/:sessionId/cancel` to request cancellation of the active turn. Include
the observed `turnId` to keep a late request from cancelling a newer turn, and `tasks: true` to
also cancel every background task owned by the session. Cancellation is asynchronous; confirm the
turn boundary on the stream as `turn.cancelled` followed by `session.waiting`.

See [Cancel the in-flight turn](../concepts/sessions-runs-and-streaming.md#cancel-the-in-flight-turn)
for response statuses, HTTP status codes, subagent cancellation, and race behavior.

### Clear, compact, and end

- `POST .../clear` removes model-message history while preserving the session ID, system prompt,
  tools, skills, durable state, limits, and sandbox.
- `POST .../compact` summarizes context without sending a user message; it waits for an active
  turn to settle and reports its result on the stream.
- `POST .../end` terminally retires the exact session. The handle and its stream cursor stay
  pinned to that ID; create a new session explicitly for a fresh conversation. The `reset`
  endpoint remains an authenticated compatibility alias and returns the existing `reset`
  status with `previousSessionId` (or `no_active_session`). Neither route follows a replacement
  session or accepts a continuation token. Both accept only an optional nonempty `reason`.

`ClientSession::end` and channel/Slack `end` handles use this retirement operation.
`AgentStore::end` waits for an existing creation attempt, then retains the session's terminal
stream output. The store's local `reset()` still clears its view; it does not end server work.
Eval timeout cleanup ends each distinct owned session with its existing bounded deadline.

See [Compact, clear, and reset](../concepts/sessions-runs-and-streaming.md#compact-clear-and-reset).

## Replace or disable the defaults

An authored `agent/channels/eve.rs` replaces the complete default eve channel. An `eve_channel(..)`
replacement keeps the standard route set with your options; a custom `define_channel(..)`
replacement exposes only the routes you declare. Health, inspection, and callbacks do not reappear
through a hidden host fallback.

Disable the complete surface with `adam::disable_route!()`:

```rust title="agent/channels/eve.rs"
adam::disable_route!();
```

The default home page is a separate `channels/home.rs` source that serves `GET /` and `HEAD /`
(`default_home_channel()` in `crates/adam/src/channels.rs`). Author `agent/channels/home.rs` to
replace it or export `adam::disable_route!()` there to remove it without affecting `/eve/v1`.

## CORS

The eve channel leaves CORS untouched by default. Pass `EveChannelCors::Enabled(true)` to enable
permissive browser CORS with preflight handling, or `EveChannelCors::Options(..)` to narrow
origins, methods, and headers. Route auth still runs on the actual session requests.

Enable or narrow CORS only when browser clients call the channel directly:

```rust title="agent/channels/eve.rs"
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::{
    EveChannelCors, EveChannelCorsOptions, EveChannelInput, EveCorsList, EveCorsOrigin,
};
use adam::channels::auth::{local_dev, placeholder_auth};

adam::export!(
    eve_channel(
        EveChannelInput::new(vec![local_dev(), placeholder_auth()]).cors(EveChannelCors::Options(
            EveChannelCorsOptions {
                origin: Some(EveCorsOrigin::One("https://app.example.com".to_string())),
                allowed_headers: Some(EveCorsList::List(vec![
                    "authorization".to_string(),
                    "content-type".to_string(),
                ])),
                ..Default::default()
            },
        )),
    )
    .into_export()
);
```

(Compiled version: `docs/snippets/src/channels/eve_channel.rs`, function `eve_channel_with_cors`.)

## Authentication

The `auth` list decides who can call `/eve/v1/info` and the session routes. The built-in helpers
in `adam-channel-auth` cover development and trusted infrastructure:

- `local_dev()` accepts requests during local development.
- `placeholder_auth()` returns a setup-focused 401 in production until you swap it for real auth.

adam has no Vercel OIDC helper (no Vercel dependency, by design — see the project plan). eve's
`vercelOidc()` let the local CLI and other internal deployments on the same team reach a deployed
agent; adam's framework default drops that entry and adds a dev-server-flag check instead
(`crates/adam/src/channels.rs`'s `dev_server_auth()`), so a process started with `serve --dev`
trusts a synthetic `local-dev` principal without touching the environment. Neither admits browser
users or external clients in production. For a public app, wire the channel to your own auth (an
API-key verifier, your own OIDC/JWT verification, or any custom `AuthFn` — see
[Auth & route protection](../guides/auth-and-route-protection.md)).

`adam init` scaffolds an `agent/channels/eve.rs` with a production placeholder so you replace it
before going live. Delete the file and adam selects its default channel source with
`[local_dev(), dev_server_auth(), placeholder_auth()]`, which rejects all non-dev-server production
traffic.

## Audience

The eve channel assigns an observability audience when it creates a session. The audience controls
whether instrumentation may capture session content:

| Session creator | Default audience |
| --- | --- |
| Anonymous caller | `unknown` |
| `user`, `service`, or `runtime` principal | `private` |
| Any other principal type | `unknown` |

Anonymous HTTP surfaces are `unknown` by default because reachability does not establish that
their content is safe to record. Authenticated `user`, `service`, and `runtime` sessions are
private because they belong to one identified party. Other authenticated principal types also
remain `unknown`: trace consumers record metadata but omit content by default in preview and
production. Set an explicit `EveChannelInput::audience(ChannelAudience::Public)` only for
intentionally public traffic:

```rust title="agent/channels/eve.rs"
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use adam::channels::auth::{local_dev, placeholder_auth};
use adam_protocol::ChannelAudience;

adam::export!(
    eve_channel(EveChannelInput::new(vec![local_dev(), placeholder_auth()]).audience(ChannelAudience::Public))
        .into_export()
);
```

(Compiled version: `docs/snippets/src/channels/eve_channel.rs`, function
`eve_channel_with_public_audience`.)

`audience` controls observability content capture; it does not change who may call the endpoint.
`auth` still controls access. For a classification that depends on channel state or
application-specific verified data, use `EveChannelInput::audience_classifier(..)`, or a
[custom channel audience](./custom.md#conversation-audience).

## Customization

Use `EveChannelInput::on_message(..)` to add request-specific context before the agent sees the
user message (eve's `onMessage`), and `EveChannelInput::events(..)` to observe stream events from
sessions this channel created:

```rust title="agent/channels/eve.rs"
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::{EveChannelEvents, EveChannelInput, EveMessageContext, EveMessageResult};
use adam::channels::auth::{local_dev, placeholder_auth};

adam::export!(
    eve_channel(
        EveChannelInput::new(vec![local_dev(), placeholder_auth()])
            .on_message(|ctx: EveMessageContext, message| async move {
                let caller_id = ctx
                    .eve
                    .caller
                    .as_ref()
                    .map(|caller| caller.principal_id.clone())
                    .unwrap_or_else(|| "anonymous".to_string());
                let _ = message;
                Ok(EveMessageResult {
                    auth: ctx.eve.caller.clone(),
                    context: Some(vec![format!("HTTP caller {caller_id} sent a message")]),
                    title: None,
                })
            })
            .events(EveChannelEvents::default()),
    )
    .into_export()
);
```

(Compiled version: `docs/snippets/src/channels/eve_channel.rs`, function
`eve_channel_with_on_message`.)

`on_message` must return an `EveMessageResult` carrying `auth`. A successful canonical eve HTTP
message always dispatches and therefore always produces or continues a session.

## Clients

A browser side of this API — eve's `useEveAgent` React hook equivalent — has no adam counterpart
yet; see [Frontend](../guides/frontend/overview.md) for the current state (`adam-axum` exists for
mounting the HTTP surface into an app; no client-side JS/WASM binding exists yet).

For scripts, server-to-server calls, evals, tests, and custom clients, use the
[Client SDK](../guides/client/overview.md) (`adam-client`). It wraps the ID-addressed session routes,
stream cursor, and reconnect loop.

## What to read next

- [Frontend](../guides/frontend/overview.md): embedding the eve channel in a host application
- [Client SDK](../guides/client/overview.md): call the eve channel from Rust
- [Auth & route protection](../guides/auth-and-route-protection.md): the route auth policy
- [Sessions, runs & streaming](../concepts/sessions-runs-and-streaming.md): the routes this channel exposes
