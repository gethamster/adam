---
title: "Build a Memory Provider"
description: "Implement the recall, capture, and tools contract so any store or memory service can back an adam memory slot."
---

A memory provider is a value that implements the `MemoryProvider` trait
(`adam_memory::definitions::MemoryProvider`, re-exported from
`adam_definitions::memory`): a required `recall_turn_started` method, and
optional `recall_compaction_completed`, `capture_turn_completed`,
`capture_compaction_requested`, and `tools` methods. adam calls those methods
at fixed points in the agent lifecycle and passes each one a locked scope key,
the projected conversation, and a stable operation ID. Anything that can read
and write under that key can be a provider. Package one as a library crate
that exports a provider constructor, or write one directly inside an agent.

```rust
pub struct NotesMemoryProvider {
    notes: Arc<NotesDb>,
}

pub fn notes_memory(notes: Arc<NotesDb>) -> NotesMemoryProvider {
    NotesMemoryProvider { notes }
}

impl MemoryProvider for NotesMemoryProvider {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        let notes = Arc::clone(&self.notes);
        Box::pin(async move {
            let query = context
                .turn
                .input
                .iter()
                .filter_map(|message| message_text(message))
                .collect::<Vec<_>>()
                .join(" ");
            let rows = notes.search(&context.operation.scope.key, &query, 5);
            Ok(Some(
                rows.into_iter()
                    .map(|(id, text)| MemoryRecallMessage {
                        id: Some(id),
                        content: text,
                    })
                    .collect(),
            ))
        })
    }

    fn capture_turn_completed(
        &self,
        context: MemoryTurnCompletedContext,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let notes = Arc::clone(&self.notes);
        Box::pin(async move {
            for message in &context.operation.messages {
                if let Some(text) = message_text(message) {
                    notes.ingest(&context.operation.scope.key, &context.operation.operation_id, text);
                }
            }
            Ok(())
        })
    }

    fn tools(
        &self,
        context: MemoryToolsContext,
    ) -> BoxFuture<'_, Result<Option<MemoryToolSet>, BoxError>> {
        let notes = Arc::clone(&self.notes);
        let key = context.scope.key;
        Box::pin(async move {
            let mut tools = MemoryToolSet::new();
            let execute_notes = Arc::clone(&notes);
            let execute_key = key.clone();
            let execute: ToolExecuteFn = Arc::new(move |input, _ctx| {
                let notes = Arc::clone(&execute_notes);
                let key = execute_key.clone();
                Box::pin(async move {
                    let id = input
                        .get("id")
                        .and_then(JsonValue::as_str)
                        .ok_or_else(|| ToolError::InvalidInput("expected a string \"id\"".into()))?;
                    notes.delete(&key, id);
                    Ok(ToolOutcome::Value(serde_json::json!({ "deleted": true })))
                })
            });
            tools.insert(
                "forget".to_string(),
                MemoryToolDefinition {
                    approval: None,
                    description: "Delete a remembered note by its ID.".to_string(),
                    execute,
                    input_schema: forget_input_schema(),
                    output_schema: None,
                    to_model_output: None,
                },
            );
            Ok(Some(tools))
        })
    }

    fn has_capture(&self) -> bool {
        true
    }

    fn has_tools(&self) -> bool {
        true
    }
}
```

Bind the provider to a slot like any other:

```rust
adam::memory!(MemoryDefinition {
    description: Some("Notes the caller has asked the agent to remember.".into()),
    namespace: None,
    provider: Arc::new(notes_memory(Arc::new(NotesDb::default()))),
    scope: MemoryScopeDefinition::Resolver(Arc::new(|ctx| {
        let value = by_principal(&ctx).map(MemoryScopeValue::One);
        Box::pin(async move { Ok(value) })
    })),
    visibility: None,
});
```

The model sees the tool as `notes__forget`, and the slot description is
prepended to its description. The complete, compiling source for both
snippets above is
[`docs/snippets/src/memory/custom_provider.rs`](/docs/snippets/src/memory/custom_provider.rs).

## The provider contract

`MemoryProvider` has three surfaces. Leave the default (no-op) implementation
for any method the provider does not need; `file_memory()`, for example,
implements recall and tools but no capture (`has_capture()` returns `false`).

| Surface                                   | Methods                                                                | Responsibility                                           |
| ------------------------------------------ | ------------------------------------------------------------------------ | ---------------------------------------------------------- |
| Recall                                     | `recall_turn_started` (required), `recall_compaction_completed`          | Return messages to place in model context                  |
| Capture                                    | `capture_turn_completed`, `capture_compaction_requested`                 | Observe settled history and write to the store              |
| Tools                                      | `tools`                                                                 | Return model-facing operations bound to the locked scope    |

A provider also implements `has_compaction_recall`, `has_capture`, and
`has_tools` to declare which optional methods it actually uses — the default
`false` matches the default no-op method bodies.

### Operation context

Every recall/capture method receives a `MemoryOperationContext` (nested inside
the phase-specific context, e.g. `MemoryTurnStartedContext.operation`):

| Field         | Meaning                                                                                                    |
| -------------- | ------------------------------------------------------------------------------------------------------------- |
| `scope.key`    | Opaque, versioned digest of the namespace and scope. Use it as the partition key for every read and write.   |
| `scope.namespace` | The resolved namespace string                                                                              |
| `scope.value`  | The resolved scope string or tuple (`MemoryScopeValue::One`/`Many`)                                            |
| `slot`         | The path-derived memory slot                                                                                  |
| `messages`     | Projected conversation history for this phase (`Vec<ModelMessage>`)                                            |
| `operation_id` | Stable for this operation and slot across retries. Use it as an idempotency key.                                  |
| `abort`        | Cancellation for the operation (`CancelToken`)                                                                 |
| `session`      | `Arc<dyn SessionContext>`: session ID, authentication, and other session fields                                |

Phase-specific fields:

- `MemoryTurnStartedContext` and `MemoryTurnCompletedContext` add `turn: MemoryTurnContext`
  with the turn `id`, `input` messages, and `sequence`.
- `MemoryCompactionRequestedContext` adds `compaction_model_id` and
  `usage_input_tokens`; `turn` is `Option::None` for standalone compaction.
- `MemoryCompactionCompletedContext` adds `compaction_model_id`; `turn` may be `None`.

`tools()` receives a `MemoryToolsContext` with `scope`, `slot`, `turn`, and a
`resolve: DynamicResolveContext` for the ordinary dynamic-resolve context.

Turn callback IDs retain the session, sequence, turn, phase, and slot identity.
Compaction callback IDs belong to a native accepted compaction opening, with a
distinct ID for each phase and slot. Two compactions in the same turn have
different openings. Each compaction keeps one opening throughout summary
generation. Capture and completion keep the same locked target and caller.

The native session accepts that opening before capture. If a physical attempt
retries, a callback may run again with the same operation ID. Providers must
still implement their own idempotency: the opening does not make an external
write atomic with the session journal or replay a prior callback result.
Direct compaction lifecycle calls without a live native opening refuse before
invoking a capture or compaction recall callback. Serialized prepared context
cannot restore that authority. Providers without those optional callbacks do
not require a compaction opening.

### Recall results

A recall method returns `Result<Option<Vec<MemoryRecallMessage>>, BoxError>`.
Each message has `content` and an optional `id`:

```rust
Ok(Some(vec![
    MemoryRecallMessage { id: Some("preferred-language".into()), content: "The user prefers Spanish.".into() },
    MemoryRecallMessage { id: None, content: "A relevant note without a stable identity.".into() },
]))
```

adam adds each message to model context as a user-role message attributed to
the slot. Provider content is never promoted to system instructions.

Use a stable `id` for replaceable facts. A later message with the same ID in
the same slot, namespace, and scope supersedes the earlier one; identical
content is a no-op. Messages without an ID accumulate, even when their content
repeats. Omitting an earlier ID from a later result does not delete it; recall
cannot retract, only supersede.

### Tools

`tools()` returns `Ok(Some(tools))` where `tools: MemoryToolSet`
(`BTreeMap<String, MemoryToolDefinition>`), or `Ok(None)`. adam qualifies each
key as `<slot>__<key>`; the qualified name must start with a letter, contain
only letters, digits, underscores, or dashes, and be at most 64 characters.
`MemoryToolDefinition`'s `approval`, `output_schema`, and `to_model_output`
fields work as they do for authored tools (`ToolDefinition`).

A tool closes over the locked scope for the current turn (`context.scope.key`
captured into the tool's `execute` closure), so it cannot be redirected to
another tenant or caller by the model. adam keeps each tool callback replayable
after a process restart or redeployment.

## Lifecycle

| Phase                  | Method                            | `messages` contains                                        |
| ------------------------ | ------------------------------------ | -------------------------------------------------------------- |
| `turn.started`          | `recall_turn_started`               | History before recall; the new delivery is in `turn.input`      |
| `turn.completed`        | `capture_turn_completed`            | Settled history after a successful turn                         |
| `compaction.requested`  | `capture_compaction_requested`      | History before the checkpoint changes                            |
| `compaction.completed`  | `recall_compaction_completed`       | The checkpoint plus canonical recalled records                    |

At turn start, adam resolves and locks the scope for every active slot before
any recall runs. All slots see the same pre-recall history, and adam commits
their validated results atomically.

During compaction, adam excludes recalled records from the summarizer, keeps
the latest value for each keyed record plus every unkeyed record, and then
calls `recall_compaction_completed` against the new checkpoint. This keeps
provider content attributable and prevents a summary from turning it into
ordinary conversation history. If raw superseded records exceed 512 entries or
256 KiB, adam canonicalizes them without waiting for the normal token
threshold; this changes session history only, not the provider's store.

Clearing a session removes its history, recalled records, locked scopes, and
replay bookkeeping. It does not touch the provider's store; a later turn
recalls the same data again.

## Failure behavior

- A failing or invalid `recall_turn_started` fails the turn before the model
  call. No slot's recall results are committed. If the turn's cancellation
  token is already cancelled, adam treats the error as cancellation and
  continues with any queued follow-up.
- A failing `capture_compaction_requested` leaves history unchanged.
- A failing `recall_compaction_completed` fails an automatic turn. For
  standalone compaction, adam logs the error and returns the session to
  waiting, because the checkpoint has already been written.
- An invalid or failing `tools()` result is logged and omitted for that turn.
- A failing `capture_turn_completed` is logged after the response and does
  not rewrite the completed turn.

## Requirements

Providers must:

- Partition every read and write by `scope.key`. For semantic retrieval,
  include the key in the query itself, not as a filter after a global search.
- Treat `operation_id` as an idempotency key. adam may replay a method with the
  same ID; replaying a recall with a different result is an error.
- Enforce their own size and retention policies. adam does not truncate or
  expire provider content.
- Treat recalled content as user-controlled data.

adam enforces these limits on the values it passes to and receives from a
provider:

| Value                                  | Limit             |
| ----------------------------------------- | -------------------- |
| Namespace                                | 1,024 UTF-8 bytes     |
| Each scope component                     | 1,024 UTF-8 bytes     |
| Scope tuple                              | 16 components         |
| Combined canonical namespace and scope    | 4,096 bytes           |
| Recall message `id`                      | 1,024 UTF-8 bytes     |

## What to read next

- [Memory overview](./overview.md): slots, scope, namespace, and visibility.
- [File memory](./file.md): the built-in provider as a reference implementation.
- [Multi-tenant memory](../patterns/multi-tenant-memory.md): scope any provider by authenticated tenant and caller.
