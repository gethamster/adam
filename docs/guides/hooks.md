---
title: "Hooks"
description: "Subscribe to runtime stream events from agent/hooks/."
---

Hooks are adam's authored extension points for the runtime event stream. A hook subscribes to
stream events and runs side effects after each event is durably recorded, such as audit logging,
metrics and alerting, or persisting every session and message to your own database for analytics.
Reach for one to observe what the agent does without writing a tool, a context key (a value made
available across a step — see [Session context](./session-context.md)), or a channel event handler
(see [Channels](../channels/overview.md)).

## Define a hook

```rust title="agent/hooks/audit.rs"
adam::hook! {
    "turn.completed": |_event, _ctx| async move { Ok::<(), anyhow::Error>(()) },
}
```

(Real, compiling: `examples/weather-agent/agent/hooks/audit.rs`.)

Several typed subscribers on one file, reading event data:

```rust title="agent/hooks/audit.rs"
use adam::HookContext;
use adam_protocol::{RuntimeActionResult, StreamEventBody};

adam::hook! {
    "session.started": |_event, ctx: HookContext| async move {
        tracing::info!(session_id = %ctx.session.session().id, "session started");
        Ok::<(), anyhow::Error>(())
    },
    "message.completed": |event: adam_protocol::StreamEvent, _ctx| async move {
        let length = match event.body {
            StreamEventBody::MessageCompleted(data) => {
                data.message.map(|message| message.len()).unwrap_or(0)
            }
            _ => 0,
        };
        tracing::info!(length, "model finished");
        Ok::<(), anyhow::Error>(())
    },
}
```

(Compiled version: `docs/snippets/src/guides/hooks.rs`, module `session_and_message_log`.)

The slug is the path-relative basename. `agent/hooks/audit.rs` becomes `"audit"`, and
`agent/hooks/auth/load_profile.rs` becomes `"auth/load_profile"`.

A hook file declares stream-event subscribers, keyed by event type string, with `"*"` matching
every event. Subscribe to any event in the runtime stream vocabulary documented in
[Sessions, runs and streaming](../concepts/sessions-runs-and-streaming.md), including the lifecycle
events `session.started`, `turn.completed`, `message.completed`, `action.partial`, and
`action.result`. Handlers are observe-only. They cannot inject model context. To contribute
runtime model messages, use `dynamic!(instructions |ctx| async move { .. })` in `agent/instructions/`.

## Scope side effects to a channel

A hook under `agent/hooks/` observes matching events from every channel on the root agent. The
`hook!` macro has no channel filter. Use a channel's `events` (`ChannelDefinition::events(..)`)
when a handler assumes a specific platform or should run only for sessions owned by that channel
— see the platform channel pages (e.g. [GitHub](../channels/github.md)) for their `events` builder
shape. A GitHub channel event handler cannot fire for a Slack-owned session, so platform-specific
side effects do not depend on an early-return guard. On a built-in channel, an authored handler
replaces that channel's default handler for the same event key. Check the channel page before
overriding events that deliver replies, progress, errors, or human-input prompts.

Use the channel kind inside a global hook only when the operation is otherwise agent-wide and
conditional handling is intentional. For typed channel metadata in dynamic resolvers or
instrumentation, use the channel-specific accessor documented on that channel's page; see
[OpenTelemetry runtime context](../guides/instrumentation/otel.md#add-runtime-context).

## Hook structure and context

Every handler receives a `HookContext` (`adam_definitions::hook::HookContext`), a superset of the
shared session helpers documented in [Session context](./session-context.md): it wraps a
`SessionContext` plus the current agent's name/node id and the delivering channel's kind and
continuation token.

That means a hook can access the current sandbox and release its backing compute at an
application-defined boundary:

```rust title="agent/hooks/stop_sandbox_after_turn.rs"
use adam::HookContext;

adam::hook! {
    "turn.completed": |_event, ctx: HookContext| async move {
        let sandbox = ctx.session.get_sandbox().await?;
        sandbox.stop().await?;
        Ok::<(), anyhow::Error>(())
    },
}
```

(Compiled version: `docs/snippets/src/guides/hooks.rs`, module `stop_sandbox_after_turn`.)

Every built-in backend stops its underlying compute while preserving the durable session and
filesystem for the next callback. A hook failure, including a failed stop, follows the normal
[hook failure behavior](#what-happens-when-a-hook-throws).

### Narrowing tool results

eve's `toolResultFrom` narrows an `action.result` event to a specific authored tool or MCP
connection by keying off the imported tool/connection definition's identity, and returns typed
output. adam has no equivalent helper yet: match on `RuntimeActionResult::ToolResult` and compare
`tool_name` against the string `#[adam::tool]` derives from the file path instead:

```rust title="agent/hooks/audit.rs"
const GET_WEATHER_TOOL_NAME: &str = "get-weather";

adam::hook! {
    "action.result": |event: adam_protocol::StreamEvent, _ctx| async move {
        if let StreamEventBody::ActionResult(data) = event.body
            && let RuntimeActionResult::ToolResult(result) = data.result
            && result.tool_name == GET_WEATHER_TOOL_NAME
            && result.is_error != Some(true)
        {
            tracing::info!(output = %result.output, "weather tool result");
        }
        Ok::<(), anyhow::Error>(())
    },
}
```

(Compiled version: `docs/snippets/src/guides/hooks.rs`, module `narrow_tool_result`.)

This is untyped compared to eve's `toolResultFrom` (which types `output` as the tool's exact
output type via the imported definition) — you get the raw `output` JSON value and compare a
string constant. A future `adam-tools` helper may close this gap; check
`crates/adam-definitions/src/tool.rs`/`adam-tools` for one before assuming this string-matching
approach is the final answer.

### Persist events to your own database

Every event carries a `meta` envelope with `meta.id`, a unique, sortable identifier for that
event. It makes a natural primary key for an events table:

```rust title="agent/hooks/persist_events.rs"
adam::hook! {
    "*": |event: adam_protocol::StreamEvent, ctx: HookContext| async move {
        let event_id = event.id().unwrap_or_default().to_string();
        let session_id = ctx.session.session().id.clone();
        let event_type = event.event_type();
        // A real implementation would insert (event_id, session_id, event_type, ..) with
        // `on conflict (event_id) do nothing`.
        tracing::debug!(event_id, session_id, event_type, "persisting event");
        Ok::<(), anyhow::Error>(())
    },
}
```

(Compiled version: `docs/snippets/src/guides/hooks.rs`, module `persist_events`.)

`meta.id` is stable for the life of the persisted event, so a consumer that re-reads the stream
can ingest the same event twice safely. It is not a retry guard for the hook itself: if a step is
interrupted and re-runs, the turn re-emits its events as *new* events with new ids, and your hook
runs again for each one.

What to key on instead depends on what you are protecting:

- **A side effect that must happen once per turn or step** — a charge, an email, a ticket — keys
  well on the coordinates in the event data (`turnId`, `stepIndex`, `sequence`). A retry restores
  those from the step's input, so the second attempt computes the same key and your gate holds.
- **Stored content should not key on those coordinates.** The retry re-invokes the model, so one
  coordinate can carry different text on each attempt. A conflict key on
  `(turn_id, step_index, sequence)` would keep the abandoned attempt and drop the one that
  finished. Key on `meta.id`, and accept that an interrupted turn leaves both attempts in the
  table.

Behind that split is an asymmetry worth knowing: durable history keeps only the attempt that
completed, while the event stream keeps every attempt, and no field marks which is which. Hooks
are at-least-once, and no key collapses a retry.

See [the event envelope](../concepts/sessions-runs-and-streaming.md#the-event-envelope) for the full
contract.

## Execution order

When a stream event fires, three things happen in order:

1. Emit. The channel event handler runs, the event is stamped with its `meta` envelope, then it is
   written to the durable stream.
2. Hooks. Stream-event hooks fire (typed handlers first, then the `"*"` wildcard). Return values
   are ignored.
3. Dynamic tool resolvers. Resolvers subscribed to the event type run and update the tool set.

Hooks always run after the event is durably recorded, so if a hook errors, the stream stays
consistent. The persisted event and every hook observe the same `meta.id`.

## What happens when a hook throws

A returned error propagates through the emit composer and surfaces as `turn.failed`. In a
conversation session, this includes handlers for `turn.started` and the first `step.started` of a
model call: the failed turn ends with `session.waiting`, and the next message can start another
turn. Task-mode boundary failures remain terminal. If a hook subscribed to a failure-cascade event
also errors, it escalates to `session.failed`. For belt-and-suspenders semantics inside a hook,
handle expected errors explicitly inside the async block rather than letting them propagate. adam
treats a returned hook error as a real failure.

## Subagent isolation

Subagents may carry their own `agent/hooks/` directory. Subagent hooks fire only inside the
subagent scope. Parent-agent hooks do not fire for subagent turns, and subagent hooks see only the
subagent's own context.

## Hook vs tool vs provider

| Need | Use |
| --- | --- |
| Observe runtime events (audit, metrics, alerting) | a hook (or a channel event handler) |
| Provide structured input to the model on demand | a tool |
| Make a value available across the entire step | a context key |
| Subscribe to platform-specific events | a channel event handler |

Stream-event hooks and channel event handlers are structurally identical. Choose the channel event
handler when you are authoring channel-specific behavior, and choose a hook when you are authoring
agent-level behavior that should fire across every channel. Both fire when both are registered.

## What to read next

- [Tools](../tools/overview.md)
- [Context control](../concepts/context-control.md)
- [Session context](./session-context.md)
- [Sessions, runs and streaming](../concepts/sessions-runs-and-streaming.md)
