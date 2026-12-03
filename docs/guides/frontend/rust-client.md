---
title: "Rust Client (replacing useEveAgent for Vue and Svelte)"
description: "Use the framework-agnostic Rust store or Leptos hook to project sessions and send controls."
---

`adam_client::eve_agent_store::AgentStore` owns a session's message projection and asynchronous commands. Its
`subscribe`/`snapshot` pair lets a Rust application connect that state to its own UI.
`adam_web::use_agent::use_agent` supplies the Leptos browser binding, compiled to WASM, through the same
`AgentBridge` and store.

The Leptos helpers expose the current message tree, events, session, status, and errors, plus
send/respond/cancel and session maintenance controls. JavaScript frameworks can use the
supported `/eve/v1/*` routes and NDJSON protocol directly.

## What the reducer gives you

`adam-client`'s message reducer takes the same event stream documented in
[Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md) and folds it into a
message tree, exactly like eve's client-side reducer: accumulated assistant text and reasoning
from delta events, tool-call blocks that transition from `input-streaming` to `input-available` to
a settled result, and pending human-input requests surfaced separately from ordinary messages. See
[Streaming](../client/streaming.md#accumulate-deltas-or-render-live) for the accumulation pattern in
isolation, and `crates/adam-client/src/eve_agent_store.rs`'s `AgentStore` for the stateful wrapper
that keeps a session's tree up to date as new events arrive.

## Initialize or restore the Rust message view

Start a fresh view with the reducer's `initial()` or `EveMessageData::default()`.
For a saved rendered message list, use `EveMessageData::from_messages(messages)`;
replace older `EveMessageData { messages }` struct literals with this constructor.
It preserves the messages and starts with unknown call lifecycle facts. Rendered tool
outputs, labels, or pending-looking controls do not establish live task ownership.

Keep the complete reducer value in memory, or replay typed server events, to preserve
live approval and background-task state across updates. This source API change does
not change the event wire format or make the rendered message list a durable execution state.

## Session controls during creation

`clear()`, `compact()`, and `end()` on the store, bridge, or Leptos helpers wait for an existing
prewarm or first-send creation attempt. Once accepted, each requested action targets that exact
session ID. A control does not create a session or submit model input. If creation fails, the
control returns that attempt's error. Resetting or detaching the local view abandons its queued
controls; late acceptance cannot attach them to a new conversation.

`cancel()` waits for the submitted turn's identity when needed and keeps its successful
cancellation result for duplicate callers. A failed cancellation can be retried. A message-free
prewarm has no submitted turn, so cancellation returns `NoActiveTurn`.

Store/helper `reset()` clears the local projection and disconnects its transport. `end()` ends
the exact remote session through `ClientSession::reset` and the existing session reset route.
The store retains its session identity and terminal stream output; local state stays available
until the application resets it. Clear and compact also preserve the local stream cursor and
apply the server's events.

## Where UI logic runs

- A Leptos browser app uses `adam_web::use_agent::use_agent` and the existing same-origin browser transport.
- A Rust server or another Rust UI can hold `adam_client::eve_agent_store::AgentStore` and consume its snapshots.
- A JavaScript/TypeScript frontend can call `/eve/v1/*` with its own NDJSON parsing and reducer.

These surfaces share the [session protocol](../../concepts/sessions-runs-and-streaming.md). They do
not add a separate session lifecycle for a framework. Worker restart or admitted compatible
lease takeover keeps the native run and its persistent stream identity.

## What to read next

- [Client SDK overview](../client/overview.md): the full `adam-client` API.
- [Streaming](../client/streaming.md): live event handling and reconnects.
- [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md): the wire protocol, if you build your own reducer.
