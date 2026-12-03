---
title: "Continuations"
description: "Persist and restore a ClientSession's cursor across process restarts."
---

adam uses one durable session ID for messages, controls, and streams, exactly like eve. A
`ClientSession` adds a local `stream_index` cursor on top of that ID, so reconnects do not replay
events already consumed by that specific handle.

## `ClientSessionState`

The state is deliberately small — a remote stream cursor, not a transcript. Persist events
separately when the application renders chat history:

```rust
fn describe_state(state: &ClientSessionState) -> String {
    format!("session {} at event {}", state.session_id, state.stream_index)
}
```

(Compiled version: `docs/snippets/src/guides/client/continuations.rs`, function
`describe_state`.)

## Persist state after a turn

Create a session with its first turn, then persist `session.state()` after consuming the response:

```rust
let created = client
    .sessions
    .create(UserContent::text("Create a launch checklist."), SendTurnOptions::default())
    .await?;
let _result = created.response.result::<serde_json::Value>().await?;

let saved = created.session.state();
assert_eq!(saved.session_id, "wrun_1");
assert_eq!(saved.stream_index, 2);
```

(Compiled version: `docs/snippets/src/guides/client/continuations.rs`, test
`read_and_persist_state`.)

## Resume from saved state

Attach a fixed handle to the saved ID and restore its cursor. `attach()` performs no request;
every later operation targets exactly the saved session ID — it never follows or creates a
replacement:

```rust
fn resume_session(client: &Client, saved: ClientSessionState) -> adam_client::session::ClientSession {
    client
        .sessions
        .attach(saved.session_id, Some(saved.stream_index))
        .expect("a non-empty saved session id")
}
```

(Compiled version: `docs/snippets/src/guides/client/continuations.rs`, function
`resume_session`.)

## When a session ends

A session that emits `session.waiting` accepts another message through the same handle. A
terminal or reset session does not — start a fresh conversation explicitly with another
`client.sessions.create(first_turn)` call. The retired handle stays pinned to its old ID; the new
one owns a different ID:

```rust
let reset = session.reset(None).await?;
assert!(matches!(
    reset,
    ResetSessionResult::Reset { previous_session_id } if previous_session_id == "wrun_1"
));

let fresh = client.sessions.create(UserContent::text("Begin again."), SendTurnOptions::default()).await?;
assert_ne!(fresh.session.session_id(), session.session_id());
```

(Compiled version: `docs/snippets/src/guides/client/continuations.rs`, test
`reset_then_create_starts_a_new_session`.)

## Reconnect an existing stream from its saved cursor

`stream()` starts from the handle's saved cursor and advances it as events are read. Use `send()`
for new input; use `stream()` for explicit cursors, tail-relative reads, and bounded catch-up (see
[Streaming](./streaming.md)):

`stream()` is the raw event stream — like eve's `openStream()`, it never stops itself on a
turn/session boundary event. A caller that wants to stop there (rather than reconnect past it)
checks `event.is_current_turn_boundary_event()` itself, exactly as `MessageResponse::events()`
does internally:

```rust
let session = client.sessions.attach("wrun_A", Some(10))?;
let mut stream = session.stream(StreamOptions::default())?;
while let Some(event) = stream.next().await {
    let event = event?;
    if event.is_current_turn_boundary_event() {
        break;
    }
}
assert_eq!(session.state().stream_index, 11);
```

(Compiled version: `docs/snippets/src/guides/client/continuations.rs`, test
`reconnect_an_existing_stream_from_its_saved_cursor`.)

## What to read next

- [Overview](./overview.md): creating a `Client` and its `sessions` entry point.
- [Streaming](./streaming.md): cursor semantics for tail-relative and bounded reads.
- [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md#reconnect-and-rewind): the server-side reconnect contract.
