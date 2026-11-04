---
title: "Instructions"
description: "Add system context or durable user context with instructions.md or instructions.rs."
---

Instructions add context without waiting for a person or channel to send it. Use system-role instructions for the agent's identity and standing rules. Use user-role instructions for application context that should become part of the durable conversation, such as an imported brief or retrieved memory.

## Author instructions

At minimum, instructions are a markdown file at the agent root. Whatever you write is the prompt:

```md title="agent/instructions.md"
You are a concise assistant. Use tools when they are available.
```

Keep this file to stable behavior such as identity, tone, and standing rules. This is what both real example projects in this repo use — see [`e2e/fixtures/hello/agent/instructions.md`](https://github.com/gethamster/adam/blob/main/e2e/fixtures/hello/agent/instructions.md) and [`examples/weather-agent/agent/instructions.md`](https://github.com/gethamster/adam/blob/main/examples/weather-agent/agent/instructions.md).

## Markdown vs the `instructions!` macro

A static system prompt belongs in markdown (`agent/instructions.md`). Switch to a Rust module (`agent/instructions.rs`) when you need typed composition, shared code, build-time values, or a user-role message.

The macro's bare form takes a plain string expression and produces system-role instructions:

```rust title="agent/instructions.rs"
adam::instructions!("You are a concise assistant. Use tools when they are available.");
```

The struct form takes `content` and an optional `role`:

```rust title="agent/instructions.rs"
adam::instructions! {
    content: "The caller's support tier is gold; prioritize accordingly.",
    role: "user",
}
```

`role` is either `"system"` or `"user"` and defaults to `"system"`. A `defineInstructions`-shaped `{ markdown: ... }` form does not exist in adam; the two macro forms above (bare string, or `{ content, role }`) are the whole surface. Blank content contributes no context.

A module-backed definition runs once at compile time and its resolved content and role are stored in the compiled manifest; it is not a runtime entry unless it is [dynamic](#dynamic-instructions).

## System and user roles

System-role instructions stay outside conversation history and are included on every model call. Existing sessions pick up the current compiled system instructions when a deployment or local development generation changes.

Static user-role instructions are appended to a new session's history once, in source order. They remain pinned in that durable history: refreshing an existing session does not append them again or replace them with a newer build's value.

## Split instructions across a directory

For more than one file, add an `agent/instructions/` directory. adam reads its entries non-recursively and accepts both `.md` files and `.rs` modules (an `.rs` file can wrap `adam::instructions!` or `adam::dynamic!(instructions { .. })`). Static entries apply in alphabetical order by filename: system entries compose in that order, and user entries enter new-session history in that order.

A flat `agent/instructions.md` (or `.rs`) at the agent root and the directory can coexist. The root file's content comes first, then the sorted directory entries. You cannot author both `instructions.md` and `instructions.rs` at the root; that pairing is a compile error.

## Instructions vs skills

Instructions and [skills](./skills.md) both feed text into the model's context. The difference is timing:

|                          | Loaded                                             | Use for                                                  |
| ------------------------ | --------------------------------------------------- | ---------------------------------------------------------- |
| System-role instructions | Outside history on every model call                 | Permanent identity and standing rules                    |
| User-role instructions   | Once at their static or dynamic lifecycle boundary  | Application context that belongs in conversation history |
| `agent/skills/*`         | On demand, when the model calls `load_skill`        | Optional procedures that should not bloat every turn      |

Keep instructions short and stable. Long or situational procedures belong in [skills](./skills.md), where they only enter context when the request calls for them.

Static instructions never run code at runtime. When you need typed executable behavior, reach for a [tool](./tools.md).

## Dynamic instructions

To resolve instructions from session context (auth, tenant, channel, or external data), use `adam::dynamic!(instructions { .. })`. Instruction resolvers support `session.started` and `turn.started`, not `step.started`, and may return nothing to contribute.

A dynamic system result applies at its lifecycle scope. A dynamic user result is appended to durable history at that boundary: session results before turn results, and both before the current delivery. Completed durable steps are replay-safe, so parking, resuming, or replaying one does not append the message again.

The `messages` snapshot passed to a `session.started` resolver includes static user instructions. A `turn.started` resolver additionally sees user instructions produced at `session.started`. Other dynamic capability resolvers keep their existing snapshots.

See [Dynamic capabilities](./guides/dynamic-capabilities.md) for examples and failure behavior.

## History controls and prompt caching

[Compaction](./concepts/sessions-runs-and-streaming.md#compact-clear-and-reset) treats user-role instructions like ordinary conversation history, so a summary may replace their original text. Clear removes them with the rest of model-message history and does not rerun static or dynamic instructions. System-role instructions remain because they are outside history.

Keep system-role content stable and place it before frequently changing context when practical. adam sends the static base prompt as the first system block, with its own cache breakpoint on the direct Anthropic path, and puts turn-scoped dynamic system instructions, pending-approval notes and retry notes in a second block after it, so they never change the cached base prompt. That gives providers the best opportunity to reuse a prompt prefix, but cache behavior and billing remain provider-specific. User-role instructions preserve the normal append-only message prefix. Framework announcements about available skills and background tasks are retained in user-role history: changed snapshots append after earlier steps instead of replacing the context sent with those steps. Unchanged announcements are skipped until history is cleared or compacted. adam does not promise a cache hit.

## Disclaimer

As the deployer, it is your responsibility to ensure your agent complies with applicable laws.

Where an adam agent communicates with people, you may be required to disclose that they are interacting with an automated AI system where law requires it. adam does not add this disclosure automatically; configure it in your instructions and/or channel responses.

## What to read next

- [Tools](./tools.md): typed actions, the next capability to add
- [Context control](./concepts/context-control.md): all the levers for what the model sees
- [Skills](./skills.md): on-demand procedures, the counterpart to always-on instructions
- [Memory](./memory.md): provider-backed context that outlives a session, recalled before each turn
