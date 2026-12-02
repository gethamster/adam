---
title: "Output Schema"
description: "Request structured results from adam client turns and read typed data from the completed result."
---

Pass `output_schema` on a client turn (`SendTurnOptions.output_schema: Option<JsonObject>`) when
the caller needs structured data instead of only assistant text. The runtime makes the model
satisfy the schema before the turn settles, then emits the final payload as `result.completed`.

## JSON Schema

`schemars` derives the JSON Schema the same way a tool's `Input`/`Output` does — this is the same
mechanism `#[adam::tool]` uses, applied by hand to a client-side result type:

```rust
use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Debug, Deserialize, JsonSchema)]
struct Summary {
    title: String,
    count: i64,
}

let schema = schemars::schema_for!(Summary);
let output_schema = serde_json::to_value(schema)?.as_object().cloned().expect("object schema");

let mut options = SendTurnOptions::default();
options.output_schema = Some(output_schema);
let created = client.sessions.create(UserContent::text("Summarize this turn."), options).await?;

let result = created.response.result::<Summary>().await?;
println!("{} ({})", result.data.as_ref().map(|s| s.title.as_str()).unwrap_or_default(),
    result.data.as_ref().map(|s| s.count).unwrap_or_default());
```

(Compiled version: `docs/snippets/src/guides/client/output_schema.rs`, struct `Summary` and
function `summary_output_schema`.)

`result.data` is `None` when the turn did not produce a structured result. Unlike eve's client,
which accepts a generic type parameter plus a Zod/Standard-Schema value on `send()`/`create()`
itself and lowers it to JSON Schema for you, adam separates the two: build the `JsonObject`
yourself (with `schemars`, as above, or by hand) and pass it as `output_schema`; `result::<T>()`'s
generic parameter is only about deserializing the *response*, independent of how the schema was
produced. The server is authoritative for validation either way — the client types the result from
your generic, but it doesn't revalidate the streamed payload client-side.

## Stream the result event

If you consume events manually, read `result.completed` and extract it with
`adam_client::output_schema::extract_completed_result`:

```rust
pub fn extract_summary(events: &[adam_protocol::message::StreamEvent]) -> Option<Summary> {
    adam_client::output_schema::extract_completed_result(events)
}
```

(Compiled version: `docs/snippets/src/guides/client/output_schema.rs`, function
`extract_summary`.)

If more than one `result.completed` appears in the consumed event list, this returns the most
recent one — the same rule `response.result::<T>()` uses internally.

## Send payloads with output schema

`output_schema` sits on `SendTurnOptions` alongside `client_context` and `signal` (see
[Messages](./messages.md)), so it composes with those the same way on any `send`/`respond`/`create`
call — including follow-up turns and HITL response turns.

## Per-turn scope

Client `output_schema` is scoped to the turn that sends it. It doesn't become a permanent setting
for the conversation: a follow-up turn that omits it gets an ordinary text result, with `data`
absent, even if the previous turn requested a schema.

For configured output that belongs to the agent or subagent definition itself, see
[Agents](../../agent-config.md) and [Subagents](../../subagents/index.md).

## What to read next

- [Messages](./messages.md): send turns with `create()`/`send()`.
- [Streaming](./streaming.md): handle `result.completed` live.
- [Agents](../../agent-config.md): configured output for function-like invocations.
