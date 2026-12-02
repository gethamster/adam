---
title: "Streaming"
description: "Cancel, compact, and clear; render live events vs. aggregated results; reconnect and catch up."
---

## Delivery streams and saved positions

The delivery API explicitly selects session stream version 27. Each durable line contains a
complete commit with its facts, or a progress record. A fact's position is `(line, index)`;
`next_line` advances only after the complete line has been consumed. This includes facts after
`delivery.settled` on the same line, such as `session.ended` or the final output.

Persist `DeliverySessionState` for this API. Its versioned line cursor is distinct from the
legacy `ClientSessionState.stream_index` used below. Reinterpreting a legacy event offset as a
line offset can skip facts. Unknown durable lines still occupy positions; transport heartbeats
and lease notices do not. An interrupted partial line resumes from that line.

Restore saved state through its versioned type:

```rust
pub fn restore_delivery_cursor(
    saved: &str,
) -> Result<adam_protocol::DeliverySessionState, serde_json::Error> {
    serde_json::from_str(saved)
}
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, function
`restore_delivery_cursor`.) A saved legacy cursor does not deserialize into this type.

A delivery reader starts from its own admitting line even when another reader has run ahead.
Stopping a reader does not cancel its delivery. Use the session's cancel command to request
cancellation of running work, then observe that command's delivery outcome.

## Cancel the in-flight turn

Once `send()` is accepted, `response.cancel()` requests cooperative cancellation of that exact
turn. It waits for the stream to identify the turn (`turn.started`) before issuing the cancel
call, so the caller must be consuming the stream concurrently:

```rust
let mut events = created.response.events();
let (cancel_result, drained) = tokio::join!(created.response.cancel(), async {
    let mut count = 0;
    while let Some(event) = events.next().await {
        event?;
        count += 1;
    }
    count
});
assert!(matches!(cancel_result, Ok(CancelTurnResult::Accepted { .. })));
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, test
`cancel_waits_for_the_turn_to_start_then_cancels_it`.)

## Compact and clear

Between turns, `session.compact()` queues context compaction without sending model input.
`session.clear()` removes model-message history while keeping the session and its durable
resources. Both are no-body posts:

```rust
let compaction = session.compact().await?;
let cleared = session.clear().await?;
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, test
`compact_and_clear_are_no_body_posts`.)

See [Compact, clear, and reset](../../concepts/sessions-runs-and-streaming.md#compact-clear-and-reset)
for the semantics each preserves.

## Accumulate deltas, or render live

Accumulate `message.appended` deltas the way the default message reducer does — append each
delta's text in event order:

```rust
fn accumulate_message_deltas(events: &[StreamEvent]) -> String {
    let mut message = String::new();
    for event in events {
        if let StreamEventBody::MessageAppended(data) = &event.body {
            message.push_str(&data.message_delta);
        }
    }
    message
}
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, function
`accumulate_message_deltas`.)

Or render progress live and fall back to the authoritative completed text — `message.completed`
carries the final value for a block and remains the compatibility path for clients that don't
render deltas:

```rust
let mut final_message = None;
let mut events = created.response.events();
while let Some(event) = events.next().await {
    let event = event?;
    if let StreamEventBody::MessageCompleted(data) = &event.body
        && data.finish_reason != AssistantStepFinishReason::ToolCalls
    {
        final_message = data.message.clone();
    }
}
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, test
`stream_events_live_and_render_the_completed_text`.)

## Reconnect policy

Set `stream_reconnect_policy: Some(StreamReconnectPolicy::Disabled)` on `SendTurnOptions` when a
relay or proxy owns the cursor and reconnection policy: one stream GET attempt, returning when
that connection ends, without stopping the server-side turn:

```rust
let mut options = SendTurnOptions::default();
options.stream_reconnect_policy = Some(StreamReconnectPolicy::Disabled);
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, function
`turn_options_without_reconnect`.)

With reconnection enabled (the default), `adam-client` follows eve's reconnect defaults —
idle timeout, retry on specific transient HTTP statuses, bounded retry counts, exponential
backoff — see [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md#start-a-session)
for the exact target values and the note that they need re-verifying against
`crates/adam-client/src/open_stream.rs` directly.

A `409 session_stranded` response ends live stream opening and reconnect attempts immediately.
`ClientError::stranded_session()` returns typed details, including the optional reported
`eve_version`, while preserving the response body and headers. `session_version_unsupported`
also stops stream retries. Bounded recorded-history reads remain available when the server
serves them; creating a replacement session is an explicit action.

## Tail-relative reads

Open a stream manually from a saved cursor, or override it with an explicit `start_index`.
Nonnegative values are absolute event indexes; negative values read relative to the stream's
current tail (`-1` reads the latest event):

```rust
let mut options = StreamOptions::default();
options.start_index = Some(-1);
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, function
`tail_relative_options`.)

## Bounded catch-up

Set `follow: Some(false)` to read from the cursor to the durable tail, then stop instead of
following the live stream. The stored cursor advances past the consumed events, so a follow-up
`stream()`/`send()` picks up exactly where the bounded read ended:

```rust
let mut options = StreamOptions::default();
options.follow = Some(false);
let mut stream = session.stream(options)?;
while let Some(event) = stream.next().await {
    event?;
}
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, test
`bounded_catch_up_reads_to_the_tail_then_stops`.)

## Snapshot without advancing the handle

`session.snapshot(None)` reads the complete event prefix and its matching cursor as one value —
useful for hydrating a server-rendered chat. Unlike `stream()`, it does not advance the
originating `ClientSession`'s own cursor:

```rust
let snapshot = session.snapshot(None).await?;
assert_eq!(snapshot.session.stream_index, 1);
// The originating handle's own cursor is untouched:
assert_eq!(session.state().stream_index, 5);
```

(Compiled version: `docs/snippets/src/guides/client/streaming.rs`, test
`snapshot_reads_the_full_prefix_without_advancing_the_handle`.)

## What to read next

- [Messages](./messages.md): sending turns and answering pending input.
- [Continuations](./continuations.md): persisting and restoring `ClientSessionState`.
- [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md): the wire contract this client wraps.
