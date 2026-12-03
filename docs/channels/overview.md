---
title: "Overview"
description: "How users reach your agent: the channel contract, the base adam HTTP channel, and authoring custom channels."
---

A channel is the edge adapter between a platform and your agent. It does three things:

- Normalizes platform input into a user message.
- Owns the channel-local address that maps a platform conversation to its current durable session.
- Decides delivery, meaning how, where, and whether a response goes back.

adam ships a base HTTP channel plus first-class platform channels, and you can author your own.

After a channel normalizes input, adam runs the same agent runtime regardless of where the message
came from. Tools and instructions do not need channel-specific logic.

## Audience

When a channel creates a session, it assigns an observability audience: `public`, `private`, or
`unknown`. The audience controls trace content capture, not who may call the channel. Each channel
uses the visibility information it has; `unknown` is the safe default when it cannot classify a
conversation.

Route auth controls access and supplies the session principal. See
[Auth & route protection](../guides/auth-and-route-protection.md) for principal types and
authorization. See the [default adam HTTP channel](./eve.md#audience) for its mapping, or
[custom channels](./custom.md#conversation-audience) to classify your own.

## Overlapping messages

Channels default to `TurnPolicy::Steer`. Before assistant answer output or local tool execution
begins, a message can interrupt pending model generation and continue the same turn with the
correction. Executing tools finish and checkpoint their results before steering reaches the next
model call. After answer output starts, steering waits for the next committed workflow boundary.
The turn ID stays the same.

Reasoning and search progress do not count as answer output. Interrupted provider-managed search
may run again; completed local tools are preserved.

Request `TurnPolicy::Queue` on any built-in or custom channel when each turn must finish before
the next message starts — on the framework eve channel, pass it to
`EveChannelInput::new(auth).turn_policy(TurnPolicy::Queue)` (see
[the eve channel](./eve.md#customization)); a custom `ChannelDefinition` accepts the same policy
through its own turn-policy option (see [Custom channels](./custom.md)).

Adjacent queued messages can combine into one turn only when their full auth contexts match,
including identity, issuer, authenticator, and authorization attributes. Their attachments and
context stay in payload order. A different auth context ends the batch; adam does not regroup
messages across intervening senders. Anonymous deliveries stay separate. Turns still share the
session's conversation history.

Cross-channel sends and pure `inputResponses`-style deliveries also accept a per-send turn-policy
override. Pure input-response deliveries answer their pending request without steering. Explicit
cancellation remains the stop-without-replacement operation.

## Pending prompts

The GitHub, Linear, Chat SDK, and Twilio defaults display the same pending prompt selected for a
typed answer. They show one prompt at a time, preserve concurrent sign-in attempts, and advance
after an answer settles. A prompt parked beside workflow tasks becomes visible after those tasks
finish; unrelated runtime controls may still be pending. Answer authorization and tool execution
continue to wait for the complete native coordination result.

Direct Slack, Teams, and Telegram channels can show all open requests through request-specific
controls. Ordinary chat text still answers the selected prompt.

Only an acknowledged send marks a prompt as shown. A definite rejection can be retried on a later
refresh; an uncertain send stays held to avoid duplicate messages. Chunked sends retain positive
acknowledgements and resume at the rejected chunk. This bookkeeping survives channel-state
roundtrips but does not claim exactly-once delivery across a process crash and remote send.

A typed answer preserves sign-ins. A steering message withdraws only sign-ins bound to the exact
turn it ends; older attempts remain available. Custom event handlers retain their existing
precedence over these defaults.

Events rejected before dispatch, such as invalid signatures or filtered mentions, never reach the
active turn. A delivery already sent to the session can interrupt pending generation before the
channel's deliver hook processes it. If that hook ignores the correction, adam resumes the
original request with its original auth, delivery provenance, and channel state.

Each channel has its own provider terms, data flow, auth model, and user-consent expectations.
Before sending non-public, sensitive, regulated, or production data through a channel, confirm
that the channel provider and your configured scopes, signature checks, route auth, and delivery
behavior are appropriate for your use case.

## Where channels live

Channel files live under `agent/channels/` in the root agent or come from an
[extension](../extensions.md) mounted there. The file stem is the channel id: `agent/channels/intake.rs`
is addressed as `intake`. An extension mount prefixes its contributed channel IDs but does not
change their route paths. Local subagents do not declare channels.

```text
agent/
  agent.rs
  channels/
    eve.rs
    slack.rs
    intake.rs
```

Author the file by hand, or install a cataloged channel with `adam add channel/<name>` (or `/add`
in the terminal UI) — see [Add Integrations](../install-integrations.md).

## The eve HTTP channel (default)

The eve channel is the framework's default HTTP session API — the routes `curl` and any client
SDK talk to. Its selected `channels/eve.rs` source owns health, inspection, callbacks, task input,
and the session protocol as one replaceable surface. adam supplies the source when no
`agent/channels/eve.rs` file exists; author that file to replace it, most often to change route
auth. See [HTTP channel](./eve.md) for routes, auth, replacement, and disablement.

## Custom channels

When adam doesn't ship a channel for your surface, build one with
`adam::channel::define_channel::define_channel` (adam has no `channel!` macro yet — see
[Reference: Rust API](../reference/rust-api.md)). A custom channel declares route handlers (`GET`,
`POST`, `PUT`, `PATCH`, `DELETE`, `WS`), an events map, and uses `send(address, input)` to start or
resume a session. See [Custom channels](./custom.md) for the full walkthrough, including WebSocket
routes, cross-channel agent hand-off, channel metadata, address tokens, and file uploads.

A cross-channel send supplies input to the agent and invokes the model on the destination channel.
adam does not currently provide a direct cross-channel provider-message queue. To post without
starting a turn, use the provider API. See
[Durable cross-channel notifications](../patterns/durable-cross-channel-notifications.md) when
delivery also needs application-managed retries and deduplication.

## Relationship to the Chat SDK

eve used a TypeScript "Chat SDK" card-builder library for composing rich Slack messages and as an
adapter layer for other chat platforms (WhatsApp, Messenger, Google Chat, X). adam's equivalent is
the `adam-chat-adapter` crate plus platform-specific adapters (`adam-chat-adapter-linq`,
`adam-chat-adapter-imessage`); see [Chat SDK adapters](./chat-sdk.md). adam's first-class channels
(Slack, Discord, Teams, Telegram, Twilio, GitHub, Linear) use adam-owned runtimes for webhook
handling, verification, event parsing, and thread management directly — the chat-adapter crates
are the exception, for platforms with no first-class adam channel.

## Which channel?

| You want… | Use |
| --- | --- |
| Local tooling, SDK clients, `curl` | [eve HTTP channel](./eve.md) (default) |
| MCP clients delegating durable work | [MCP](./mcp.md) |
| Slack mentions, DMs, buttons | [Slack](./slack.md) |
| iMessage and SMS | [Linq](./linq.md) |
| iMessage | [Photon](./photon.md) |
| Discord slash commands, components | [Discord](./discord.md) |
| Microsoft Teams messages + Adaptive Cards | [Teams](./teams.md) |
| Telegram bot messages | [Telegram](./telegram.md) |
| SMS or speech-transcribed phone calls | [Twilio](./twilio.md) |
| GitHub @mentions, PR review with checkout | [GitHub](./github.md) |
| Linear issue delegation and Agent Sessions | [Linear](./linear.md) |
| Another Chat SDK-supported service | [Chat SDK adapters](./chat-sdk.md) |
| Anything else (internal webhook, WebSocket) | [Custom channel](./custom.md) (`define_channel`, above) |

A web app / browser chat UI is not yet in this table: eve's `useEveAgent` React/Vue/Svelte hooks
have no adam equivalent, and `adam-web` (a Leptos CSR chat UI) does not exist as a crate in this
workspace yet. Drive the eve channel from Rust with the [Client SDK](../guides/client/overview.md)
today, or mount adam inside an existing web app with [`adam-axum`](../guides/frontend/overview.md).

## Disclaimer

As the deployer, it is your responsibility to ensure your agent complies with applicable laws.

Where an adam agent communicates with people, you may be required to disclose that they are
interacting with an automated AI system where law requires it. adam does not add this disclosure
automatically; configure it in your instructions and/or channel responses. See
[Responsible use](../responsible-use.md) for the full deployer responsibilities.

## What to read next

- [eve HTTP channel](./eve.md): the default session API behind SDK clients and `curl`
- [Slack](./slack.md): the most common platform channel, end to end
- [MCP](./mcp.md): expose the agent as a durable invocation service
- [Linq](./linq.md), [Photon](./photon.md), [Discord](./discord.md), [Teams](./teams.md), [Telegram](./telegram.md), [Twilio](./twilio.md), [GitHub](./github.md), and [Linear](./linear.md): the other first-class platform channels
- [Chat SDK adapters](./chat-sdk.md): reach services adam has no first-class channel for
- [Custom channels](./custom.md): build a channel for any surface with `define_channel`
- [Durable cross-channel notifications](../patterns/durable-cross-channel-notifications.md): post to another platform without starting an agent turn

## Shared work with Engage

[Engage](./engage.md) connects shared threads and leased tasks to durable Adam sessions.
The mountable extension supplies scoped conversation/task tools and a pull-based watcher channel.
