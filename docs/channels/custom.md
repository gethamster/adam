---
title: "Custom Channels"
description: "Author custom HTTP and WebSocket channels with routes, events, metadata, continuation tokens, and file uploads."
---

When adam doesn't ship a channel for your surface, you build one. Custom channels expose HTTP or
WebSocket endpoints, parse incoming requests, start or resume sessions, observe runtime events,
and own delivery back to your platform.

adam has no `channel!` macro yet (see [Reference: Rust API](../reference/rust-api.md)); every example
below is exported with the generic `adam::export!` escape hatch wrapping
`adam::channel::define_channel::define_channel(...)`, exactly like
`e2e/fixtures/hello/agent/channels/webhook.rs`.

## File location and identity

Custom channels live in `agent/channels/` at the root agent or in an [extension](../extensions.md)
mounted there. Local subagents do not declare channels today.

The channel file stem becomes the channel id, so `agent/channels/internal-webhook.rs` is addressed
as `internal-webhook`. Export the channel definition through `adam::export!(...)`.

## Define a channel

Pass the platform's conversation identity to each operation:

```rust title="agent/channels/support.rs"
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::{get, post};
use adam::serde_json::json;

adam::export!(
    define_channel(ChannelDefinition::<()>::new(vec![
        post("/threads/:threadId/messages", |request, args| async move {
            let body: adam::JsonValue = request.json()?;
            let thread_id = args.params.get("threadId").cloned().unwrap_or_default();
            let source = (args.from)(&thread_id)?;

            if body.get("message").and_then(|v| v.as_str()) == Some("/new") {
                let result = source.reset(Some("User requested /new".to_string())).await?;
                return Ok(ChannelResponse::ok_json(&result));
            }

            let message = body.get("message").and_then(|v| v.as_str()).unwrap_or_default();
            let session = source
                .send(message, adam::channel::ChannelSendOptions::with_auth(None))
                .await?;
            Ok(ChannelResponse::ok_json(&json!({ "sessionId": session.id() })))
        }),
        post("/threads/:threadId/cancel", |_request, args| async move {
            let thread_id = args.params.get("threadId").cloned().unwrap_or_default();
            let result = (args.from)(&thread_id)?.cancel(None).await?;
            Ok(ChannelResponse::ok_json(&result))
        }),
        get("/sessions/:sessionId/stream", |_request, args| async move {
            let session_id = args.params.get("sessionId").cloned().unwrap_or_default();
            let handle = (args.attach_session)(&session_id);
            let stream = handle.get_event_stream(Default::default()).await?;
            Ok(ChannelResponse::stream(
                http::StatusCode::OK,
                stream,
            )
            .with_header("content-type", "application/x-ndjson; charset=utf-8"))
        }),
    ]))
    .into_export()
);
```

(A trimmed illustration; field/method names — `ChannelSendOptions`, `Session::id()`,
`get_event_stream` — are verified against `crates/adam-channel/src/{channel_operations,session}.rs`,
but check those files for the exact request/response types your handler needs.)

A route's path is its app URL; the channel filename does not prefix it. The route above answers
at `POST /threads/:threadId/messages`, not `/support/threads/:threadId/messages`. Use a unique
method-and-path pair for each route, and do not use the framework-owned `/eve/v1/*` namespace.

Each route receives a `RouteHandlerArgs` (`crates/adam-channel/src/routes.rs`) with these fields:

- `from`: binds `send`, `respond`, `cancel`, `compact`, `clear`, and `reset` to a channel-local
  continuation address (`ChannelSource`, `channel_operations.rs`).
- `resolve_session`: snapshots the session currently owning a channel-local continuation address.
- `attach_session`: creates an I/O-free handle pinned to one durable session ID.
- `to`: hands work to another authored channel (cross-channel send).
- `params`, `wait_until`, `request_ip`: request metadata and lifetime control.

Event handlers are declared through `ChannelDefinition::events(..)` and receive the event data,
the channel context, and a session-scoped `ctx`. `session.failed` runs outside session context and
receives only the event data and channel, since its event data carries the session ID directly.

## Channel operations and session handles

Channel operations are dynamic: every call targets whichever session currently owns the address.
Only `send()` can create a session when the address is unowned. Cold-start sends return their
accepted candidate without waiting for address ownership. If simultaneous sends race, adam
forwards the losing candidate's message to the winner; resolve the address after startup when you
need a fixed handle to the canonical owner.

When a string message adds a speaker prefix or other model context, set
`ChannelSendOptions.answer_text` to what the person actually typed. Pending prompts match that
raw text while ordinary model input retains the displayed message. The runtime binds the answer
to the accepted delivery's caller; raw text grants no approval authority. Custom response
authorizers and channels that require authenticated controls still apply.

The raw shortcut applies only to string messages. An authored delivery replacement preserves
what the person originally typed unless it explicitly replaces `answer_text`. Replacement text
cannot turn a file or structured input into a typed answer. Combining two messages drops the raw shortcut so one message's answer cannot
stand for the combined input.

An authored `ChannelDefinition::deliver` hook receives `ChannelDelivery`: `message`,
`input_responses`, `context`, `output_schema`, `answer_text`, and the delivery's `state` patch.
It returns
`Option<ChannelDeliveryReplacement>`, containing only those public input fields except `state`.
This replaces the earlier Rust hook signature that returned `StepInput`. Change durable state
through the channel context, and return `Ok(None)` to preserve the original delivery. Return
`Ok(Some(ChannelDeliveryReplacement::default()))` to drop it. A meaningful replacement keeps
the original private answer text and ephemeral client context; an empty replacement drops both.
Set `answer_text: Some(text)` to replace the matching text, including `Some(String::new())`
to answer nothing. Omission preserves the original. This field does not change the displayed
message, caller, response authorization, or durable channel state.

Within an authored event or delivery callback, `channel.session.next_prompt()?` returns the
public `InputRequest` a typed reply addresses: the budget prompt first, then the oldest open
request without an answer already waiting, across local requests and requests forwarded from
children. It returns `None` for a known empty queue and an error when the native read view is
unavailable. Restored sessions use native pending owners and publication order; the display
view does not guess missing child liveness or ordering. Existing private owners without publication
records are reconciled from their own recorded session stream, up to 4 MiB, 4,096 raw chunks and
8,192 records. Missing, ambiguous or unreadable history leaves the read API unavailable; explicit
structured answers retain their existing routing. The view includes the event whose callback is
running and survives provider context refresh. `ChannelEvents::input_resolved` observes the
existing `input.resolved` event alongside `input_requested`, `approval_candidate`,
`approval_settled`, and `session_waiting`; this adds no wire event or protocol version.

A typed reply answers one request. Partial typed question answers retain their original
responder and delivery source while siblings wait, including across checkpoint reopen.
Explicit structured responses keep their own target and precedence. The prompt view is
read-only display metadata: native pending state and the current response authorizer decide
whether a reply may settle a request. Custom channels still own how they show or retry a
prompt; this helper does not install platform prompt rendering.

```rust
use adam::channel::{ChannelDefinition, ChannelDeliveryReplacement, define_channel};

let channel = define_channel(ChannelDefinition::<()>::new(Vec::new()).deliver(|payload, _| async move {
    Ok(Some(ChannelDeliveryReplacement {
        message: Some("Updated display text".into()),
        ..payload.into_replacement()
    }))
}));
```

```rust
let source = (args.from)("thread-123")?;

let session = source.send("Hello", adam::channel::ChannelSendOptions::with_auth(auth)).await?;
source.respond(input_responses, Default::default()).await?;
source.cancel(Some(turn_id)).await?;
source.compact().await?;
source.clear().await?;
source.reset(Some("Start over".to_string())).await?;

let current_session = (args.resolve_session)("thread-123").await?;
```

Native message sends accept `ChannelSendOptions.history` or `SessionSendOptions.history` as
prior conversation. Each `adam::SessionHistoryMessage` has a `user` or `assistant`
role, nonblank plain `text`, and an optional nonempty app-owned `id`. IDs must be unique within
one send; distinct sends can reuse an app ID. JSON imports reject unknown fields, system/tool
roles, and explicit null history. Imports retain their roles and arrive before durable context
and the current message. They persist once in model history, including across approval deferral.
They never answer a prompt, identify a caller, or grant tool approval. Prewarmed runtime imports
wait for the first real message. Authored delivery hooks receive history and can retain it through
`payload.into_replacement()`.

Cross-channel `CrossChannelSendOptions.history` and scheduled `ProactiveSendOptions.history`
forward the same plain conversation through authored receivers and all built-in receivers.
Adam validates it before invoking an authored receiver, including effects performed while
constructing its future. It preserves missing and explicitly empty history separately.

Receipt result and stream reads validate imported history in `delivery.consumed` before
accepting any facts from its stored line. Malformed history rejects the whole observation
line. The public read contract accepts empty text, empty or repeated app IDs, and additional
data properties; roles must be `user` or `assistant`, text must be a string, and a supplied
ID must be a string. A read error does not authorize resending or executing work.

The native built-in runner commits delivery consumption only for input retained by the
adapter. Its `delivery.consumed` fact contains the retained message's public text/file parts
and nonempty imported history. Adapter replacements are reflected in that fact; raw payload
content is not substituted back in. Inline files expose renderable metadata without their
bytes, and absent or empty history is omitted. Each queued payload keeps its own delivery
identity and content. A new public turn starts before its first consumption fact in the same
atomic commit. A payload dropped by the adapter settles as ignored without starting a turn.

This content handoff does not authenticate a caller or authorize an answer. Native source and
publication fences remain required. Custom step runners keep their explicit existing
consumption contract; Adam does not infer adapter content for them. Approval-sensitive
consumption timing and current-client history projection remain incomplete; native content
emission does not establish complete stream-27 parity.

A fixed session handle (`attach_session`) is pinned: every call targets exactly one durable ID. It
never creates, follows, or resolves a replacement.

```rust
let session = (args.attach_session)(&session_id);

session.send("Follow up", Default::default()).await?;
session.respond(input_responses, Default::default()).await?;
session.cancel(Some(turn_id)).await?;
session.compact().await?;
session.clear().await?;
session.reset(Some("Retire this session".to_string())).await?;
session.get_event_stream(StreamOptions { start_index: Some(12) }).await?;
```

Message sends use the channel's turn policy, which defaults to `TurnPolicy::Steer`. Before
assistant answer output or local tool execution begins, steering interrupts pending model
generation and applies the correction in the same turn. Executing tools finish and checkpoint
their results first. After answer output starts, steering waits for the next committed workflow
boundary. Reasoning and search progress do not count as answer output, and interrupted
provider-managed search may run again. The turn ID stays the same.

A sent delivery can interrupt generation before your `deliver` hook runs. If the hook ignores the
correction, adam resumes the original request with its original auth, delivery provenance, and
channel state. Filter events before `send(...)` when they should never interrupt generation.

Set `ChannelDefinition::turn_policy(TurnPolicy::Queue)` when messages should wait for the active
turn to finish, or override one send through `ChannelSendOptions { turn_policy: Some(..), .. }`.
The same override is available on a fixed session's `send(...)` and cross-channel `to(...).send(...)`.
`respond(...)` never steers: it delivers only addressed input responses. Use `cancel()` when you
need to stop work without a replacement message.

Attaching does no lookup. The first operation reports whether the ID is active. Call
`resolve_session(address)` only when you explicitly need to snapshot an address's current owner as
a fixed handle.

## Operation semantics

- `cancel` cooperatively stops the active turn. Confirm it with `turn.cancelled` followed by
  `session.waiting`; the session accepts another message afterward.
- `compact` summarizes model context without adding a synthetic user message. A success emits
  `compaction.requested`, `compaction.completed`, then `session.waiting`.
- `clear` removes model-message history in place. It preserves the system prompt, skills, tools,
  durable state, limits, address ownership, and session sandbox.
- `reset` terminally retires the current session. A later address `send()` creates a fresh
  session; a fixed session handle remains pinned to the retired ID.

Control operations never create a session. Unknown or inactive targets return a benign no-active
status. Authenticate and deduplicate command webhooks before calling `reset`, because a delayed
duplicate can retire a newer address owner.

## CORS

Custom HTTP channels leave CORS untouched unless you opt in. Pass `ChannelCors::Enabled(true)` for
permissive browser access with preflight handling, or `ChannelCors::Options(..)` to narrow
origins, methods, and headers:

```rust
use adam::channel::ChannelCors;
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::routes::post;

adam::export!(
    define_channel(ChannelDefinition::<()>::new(vec![post("/message", |_req, _args| async {
        Ok(adam::channel::http::ChannelResponse::text(http::StatusCode::OK, "ok"))
    })]))
    .cors(ChannelCors::Options(Default::default()))
    .into_export()
);
```

## WebSocket routes

Use `adam::channel::routes::ws(..)` when a custom channel needs a WebSocket endpoint. The route
handler runs once per upgrade request and returns lifecycle hooks for that connection:

```rust
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::routes::ws;

adam::export!(
    define_channel(ChannelDefinition::<()>::new(vec![ws("/voice/ws", |_req, args| async move {
        // Return your connection's message/open/close hooks here; see
        // `crates/adam-channel/src/routes.rs`'s `ws` doc comment for the exact hook shape.
        adam::channel::routes::WebSocketHooks::default()
    })]))
    .into_export()
);
```

`ws()` handlers receive the same `from`, `to`, and `attach_session` operations, `params`,
`wait_until`, and `request_ip` arguments as HTTP route handlers.

### Raw upgrade-server escape hatch

Prefer the `ws()` lifecycle hooks above when you own the WebSocket behavior. adam also ports eve's
narrower escape hatch — `adam::channel::websocket_upgrade::create_websocket_upgrade_route()` — for
when a third-party SDK expects to bind directly to a raw upgrade request/socket instead of adam's
own hook shape (`crates/adam-channel/src/websocket_upgrade.rs`'s `WebSocketUpgradeServer`). Treat
it as a compatibility adapter for libraries with server-binding APIs, not the primary way to build
WebSocket channels.

## Cross-channel hand-off

Route handlers can start or resume an agent session on a different channel via
`(args.to)(channel, target).send(message, options)`. This is an agent hand-off: the message
becomes turn input and invokes the model on the destination channel. Use it when an inbound
request should pivot the conversation, such as an incident webhook that opens an investigation
thread in Slack.

To post a provider notification without starting an agent turn, call the destination provider's
API instead. If that notification must survive process failures, use an application-owned outbox;
see [Durable cross-channel notifications](../patterns/durable-cross-channel-notifications.md).

Semantics:

- The target channel's authored `receive` hook (`ChannelDefinition::receive(..)`) owns the
  continuation-token format and initial state. Callers supply the target to `to(...)`, then the
  message and auth to `send(...)`.
- `auth` flows through to the session's initiator auth so the target's event handlers and the
  agent's tools can read who started the session.
- Calling `to(...).send(...)` does not also start a session on the current channel. The inbound
  channel's response is whatever the route handler returns explicitly.
- `send(...)` is not a direct provider-message API. It supplies input to the agent on the
  destination channel.

## Channel metadata

A channel can project a subset of its adapter state as metadata, available to instrumentation
resolvers, dynamic tool resolvers, and dynamic skill or instruction resolvers. Declare it with
`ChannelDefinition::metadata(..)`:

```rust
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::routes::post;
use adam::serde_json::json;

#[derive(Default, adam::serde::Serialize, adam::serde::Deserialize, Clone)]
struct SupportState {
    topic: Option<String>,
    context_messages: Vec<String>,
    internal_counter: u64,
}

adam::export!(
    define_channel(ChannelDefinition::<()>::new(vec![post(
        "/start",
        |_req, _args| async { Ok(adam::channel::http::ChannelResponse::ok_json(&json!({ "ok": true }))) },
    )]))
    .state(SupportState::default())
    .metadata(|state: &SupportState| {
        json!({ "topic": state.topic, "contextMessages": state.context_messages })
    })
    .into_export()
);
```

The projection is re-evaluated whenever adapter state changes after channel event handlers run.
Dynamic tool resolvers read it through the resolver context's channel metadata. See
[Dynamic capabilities](../guides/dynamic-capabilities.md) for the full consumption pattern.

### Conversation audience

Use `ChannelDefinition::audience(..)` to assign an observability audience. The audience controls
whether instrumentation may capture conversation content. The hook runs after route authentication
and before the session is created — signature and fields verified against
`crates/adam-channel/src/audience.rs`'s `AudienceContext`:

```rust
use adam::channel::ChannelAudience;

fn classify(ctx: &adam::channel::audience::AudienceContext) -> ChannelAudience {
    ChannelAudience::Unknown
    // Read `ctx`'s state/caller fields to classify — see `audience.rs` for the exact shape.
}
```

Return `Public`, `Private`, or `Unknown`. Return `Unknown` when the channel does not have enough
evidence to classify confidently; consumers treat it as non-public. A missing or malformed
classifier also fails closed to `Unknown`.

Classification is fixed when the session is created. Continuation turns from a different caller do
not reclassify an existing session. When a parent dispatches a local subagent, the child inherits
the parent's audience while the framework forwards the parent's custom channel metadata
separately.

## Continuation tokens

Each channel operation accepts a channel-local token. The framework prepends the channel name,
derived from the file stem under `agent/channels/`, before handing the token to the runtime.

Custom channels write their own function that joins the identity fields — the framework derives
nothing for you; the channel owns its token format, the same as eve's
`slackContinuationToken`/`twilioContinuationToken` helpers (adam's equivalents live beside their
channel crates: see `adam-channel-slack`/`adam-channel-twilio`).

When another identity should address a session, add it with
`channel.continuation().alias(raw_token)` (`crates/adam-channel/src/session.rs`'s `alias`). The
runtime preserves the current channel namespace and exposes the new token as the session's
continuation token for later handlers.

Aliasing adds an address to the current session. Earlier addresses continue to resolve to the same
session and accept the same payloads. `reset` terminally retires the current session and makes all
its addresses available to later `send()` calls. `cancel` stops only the active turn and leaves
the session, history, and continuation-token ownership intact.

`ChannelDefinition::context(..)` builds the per-step context handed to every event handler. It
receives the channel's live adapter state and a session handle, and returns the channel-owned
context (thread handles, API clients, late-bound callbacks). Closing over the session handle lets
the factory register callbacks that add an alias later.

Tokens must be nonempty. A session supports up to 256 addresses, including its stable inbox;
repeating an existing alias does not consume another address.

## File uploads

A channel's `send` accepts `impl Into<UserContent>` (`adam_protocol::UserContent`). To include
file attachments, pass a `UserContent` built from parts mixing text and file data:

```rust
use adam_protocol::{UserContent, UserContentPart};

let content = UserContent::parts(vec![
    UserContentPart::text(body_message),
    UserContentPart::file(image_bytes, "image/png"),
]);
source.send(content, Default::default()).await?;
```

For platforms like Slack where files sit behind authenticated URLs, declare `fetch_file` on the
channel definition (`ChannelDefinition::fetch_file(..)`):

```rust
use adam::channel::adapter::FetchFileResult;
use adam::channel::define_channel::{ChannelDefinition, define_channel};

adam::export!(
    define_channel(ChannelDefinition::<()>::new(routes))
        .fetch_file(|url: String, _context| async move {
            if !url.starts_with("https://files.slack.com/") {
                return Ok(None);
            }
            let bytes = reqwest::get(&url).await?.bytes().await?;
            Ok(Some(FetchFileResult::from(bytes.to_vec())))
        })
        .into_export()
);
```

If `fetch_file` returns an error, adam replaces that attachment with a model-visible error note
and continues the turn. Built-in channels include safe details such as the upstream HTTP status.
Custom channel errors use a generic note, while adam keeps the original error in operator logs.
Return `adam::channel::attachment_error("Ask for a smaller file.", Some(cause))` to provide a
model-safe reason and retain a private native cause. The message is shown verbatim; keep URLs,
credentials, and upstream response bodies in the cause.

Set `ChannelDefinition::upload_policy(..)` to limit final file bytes, including files returned by
`fetch_file`. The policy remains active on a channel without delivery or event handlers. Before
writing inline or resolved files to the sandbox, adam checks the actual byte count and verifies
supported image/PDF signatures against the media type. A refusal becomes a model-visible note
and other attachments continue. Omitting the policy preserves the channel's existing behavior.

The framework handles staging bytes to the sandbox and hydrating files
for the model call. See [Inbound attachments](../sandbox.md#inbound-attachments) for the shared
storage, size, and provider-input behavior.

## What to read next

- [Channels overview](./overview.md)
- [Dynamic capabilities](../guides/dynamic-capabilities.md)
- [Auth & route protection](../guides/auth-and-route-protection.md)
- [Durable cross-channel notifications](../patterns/durable-cross-channel-notifications.md): deliver a provider message without starting an agent turn
- [Universal Commerce Protocol (UCP)](../protocols/ucp.md): serve a UCP profile from a custom channel
