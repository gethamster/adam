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

See [Human-in-the-loop](../../tools/human-in-the-loop) for the full pause/resume contract this
answers into.

## Aggregate vs. stream: pick one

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

- [Streaming](./streaming): cancel a running turn, compact/clear, reconnects.
- [Continuations](./continuations): persisting and restoring a session's cursor.
- [Output schema](./output-schema): typed structured results.
