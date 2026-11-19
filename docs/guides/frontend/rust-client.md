---
title: "Rust Client (replacing useEveAgent for Vue and Svelte)"
description: "adam has no Vue or Svelte hook; drive the same message-tree model from adam-client instead."
---

eve ships `useEveAgent()` for Vue and Svelte (alongside React), each a thin per-framework wrapper
around the same framework-agnostic store: a reducer that folds the NDJSON event stream into a UI
message tree — participant messages, tool call blocks, reasoning, pending HITL requests — plus
send/cancel/respond actions a component binds to.

adam has that same framework-agnostic core — `adam-client`'s message reducer
(`crates/adam-client/src/message_reducer*.rs`, `eve_agent_store.rs`'s `AgentStore`) — but no Vue or
Svelte (or React) hook layered on top of it, since there is no adam-side JS/WASM client at all.
This page merges eve's two framework-specific pages because, with the hook layer gone, there's
nothing framework-specific left to document twice: both would say the same thing, "use
`adam-client`'s reducer from wherever your UI logic runs."

## What the reducer gives you

`adam-client`'s message reducer takes the same event stream documented in
[Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming) and folds it into a
message tree, exactly like eve's client-side reducer: accumulated assistant text and reasoning
from delta events, tool-call blocks that transition from `input-streaming` to `input-available` to
a settled result, and pending human-input requests surfaced separately from ordinary messages. See
[Streaming](../client/streaming#accumulate-deltas-or-render-live) for the accumulation pattern in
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

## Where UI logic runs today

Since there's no browser-side WASM client, "drive the agent from the UI" currently means one of:

- A Rust web server (using `adam-client`/`AgentStore` to hold conversation state) that renders
  HTML or serializes the message tree to whatever your actual frontend consumes — this is the
  direct Rust-native equivalent of what a Vue/Svelte component's `useEveAgent()` call did
  client-side, just moved server-side.
- A JavaScript/TypeScript frontend that skips adam's client entirely and talks to `/eve/v1/*`
  directly with its own NDJSON parsing and reducer logic, using
  [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming) as the protocol
  reference (the wire format is unchanged from eve, so an existing eve-compatible frontend reducer
  would keep working against an adam backend without modification).

Neither is a drop-in replacement for a `useEveAgent()` hook. If your project specifically needs a
Vue or Svelte component that calls one function and gets reactive state back, that layer doesn't
exist in adam yet.

## What to read next

- [Client SDK overview](../client/overview): the full `adam-client` API.
- [Streaming](../client/streaming): live event handling and reconnects.
- [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming): the wire protocol, if you build your own reducer.
