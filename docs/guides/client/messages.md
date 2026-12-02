---
title: "Messages"
description: "Send turns, attach files, add ephemeral context, and answer pending input requests."
---

## Send a text turn

```rust
let created = client
    .sessions
    .create(UserContent::text("What is the weather in Brooklyn?"), SendTurnOptions::default())
    .await?;
// Metadata is available as soon as the POST succeeds, before the stream settles.
assert_eq!(created.response.session_id, "sess_1");

let result = created.response.result::<serde_json::Value>().await?;
assert_eq!(result.message.as_deref(), Some("Sunny, 68F."));
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, test
`send_text_returns_the_final_message`.)

`created.response.session_id` is available as soon as the POST succeeds; `result()` aggregates the
stream into a final `MessageResponse`.

## Observe a delivery outcome

The `DeliverySession` API returns a `Delivery` for accepted work. Its receipt contains the exact
`sessionId` and `deliveryId`; it identifies the work to observe and does not grant permission to
answer an approval or control the session. Acceptance alone does not mean the handler finished.

A delivery settles with one outcome: `handled`, `awaiting-input`, `applied`, `ignored`, `refused`,
or `failed`. Its result reports request status separately from `sessionEnded`. For example, an
approval prompt can settle a delivery as `awaiting-input` while its session remains open, and a
cancelled owning turn produces a cancelled request status without a successful business result.
A control command can be applied without producing an assistant reply.

`Delivery.result()` follows that receipt's admitting line through its complete settling line.
It selects reply and structured output from the delivery's owning turn, rather than the last
result anywhere in the session. An absent output and a published JSON `null` remain distinct;
a type-decoding failure is an error. Stream EOF or a waiting event cannot substitute for a
settled outcome.

Decode nullable structured output without discarding that distinction:

```rust
use adam_protocol::{DeliveryReadError, DeliveryResult, OutputPresence};
use serde_json::Value;

#[derive(serde::Deserialize)]
pub struct DeliverySummary {
    pub text: String,
}

pub fn decode_delivery_summary(
    result: &DeliveryResult<Value>,
) -> Result<OutputPresence<Option<DeliverySummary>>, DeliveryReadError> {
    result.data.decode()
}
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, function
`decode_delivery_summary`.) The result is `Absent` for missing output, `Value(None)` for a
published JSON `null`, or `Value(Some(summary))` for a decoded summary. Invalid published data
returns `DeliveryReadError::OutputDecode`.

Delivery reads are reusable: `stream()` and `result()` create independent readers. Cancelling
one reader stops that observation and leaves the accepted work and other readers running.
The existing `MessageResponse` API below keeps its single-consumer behavior.

## In-process channel addresses

A native `ChannelAddress` exposes `send_delivery`, `respond_delivery`, `cancel_delivery`,
`clear_delivery`, `compact_delivery`, and `end_delivery`. A send can create the session when
its address is unowned. Other commands resolve and pin an existing owner. A write-stage error
never causes a fallback send to a successor or a replacement session. Responses use
`SessionRespondOptions`, which has no turn or task policy fields.

`follow_delivery(receipt)` observes the receipt's original session even after the address
has another owner. The address's existing `idempotency_key` keeps its recent queue-deduplication
semantics; it is distinct from a public delivery identity and is not a permanent replay key.

## Ephemeral per-turn context

`SendTurnOptions.client_context` attaches ephemeral context to one turn: never persisted to
durable history, and gone again before the next turn. Strings become a user-role context message,
several become several, and an object is JSON-serialized into one:

```rust
let mut options = SendTurnOptions::default();
options.client_context = Some(adam_protocol::message::ClientContext::Object(
    serde_json::json!({ "route": "/billing", "plan": "pro", "seatsUsed": 4 })
        .as_object().unwrap().clone(),
));
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, function
`turn_with_client_context`.)

## Attachments

Build a message with a text part and a file part from raw bytes — adam's wire serialization
base64-encodes file bytes directly, unlike eve's `data:` URL string convention:

```rust
let content = adam_client::file_parts::create_text_with_file_content(
    "Summarize this report.",
    report_bytes,
    "application/pdf",
    Some("report.pdf".to_string()),
);
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, function
`attachment_message`.)

## Answer a pending input request

Read `input.requested` off the stream, then reply through the same session with `respond()`:

```rust
let mut pending_request_id = None;
let mut events = created.response.events();
while let Some(event) = events.next().await {
    let event = event?;
    if let StreamEventBody::InputRequested(data) = &event.body {
        pending_request_id = data.requests.first().map(|r| r.request_id.clone());
    }
}
let request_id = pending_request_id.expect("input.requested carried a request");

// session.respond([...]) replies on the same durable session ID:
let responses = vec![InputResponse { request_id, option_id: Some("approve".to_string()), text: None }];
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, test
`respond_answers_a_pending_input_request`.)

See [Human-in-the-loop](../../tools/human-in-the-loop.md) for the full pause/resume contract this
answers into.

## Legacy responses: aggregate or stream

A `MessageResponse` is single-use: aggregate it with `result()`, or iterate it with `events()` —
never both on the same response:

```rust
let created = client.sessions.create(UserContent::text("hi"), SendTurnOptions::default()).await?;
let result = created.response.result::<serde_json::Value>().await?;
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, function
`aggregate_vs_stream_are_exclusive`.)

## Error handling

An unknown or terminal session fails fast: a `409` with `code: "session_not_active"` surfaces as a
typed `ClientError` rather than a silently created replacement session:

```rust
fn is_session_not_active(error: &SessionError) -> bool {
    matches!(
        error,
        SessionError::Client(ClientError { status: 409, code: Some(code), .. })
            if code == "session_not_active"
    )
}
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, function
`is_session_not_active`.)

## Cancel the send itself

Pass a per-turn signal to cancel the POST as well as the stream:

```rust
let mut options = SendTurnOptions::default();
options.signal = Some(signal); // a CancelSignal
```

(Compiled version: `docs/snippets/src/guides/client/messages.rs`, function
`turn_options_with_signal`.)

## What to read next

- [Streaming](./streaming.md): cancel a running turn, compact/clear, reconnects.
- [Continuations](./continuations.md): persisting and restoring a session's cursor.
- [Output schema](./output-schema.md): typed structured results.
