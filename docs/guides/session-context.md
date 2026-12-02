---
title: "Session Context"
description: "Use ctx.session() and runtime accessors inside adam-managed execution."
---

adam passes a runtime `ctx` to tool executors, hook handlers, channel event handlers, and
connection auth and header resolvers. Use it to inspect the active session and reach resources
bound to that execution. `ctx: &dyn ToolContext` in a tool, `ctx: HookContext` in a hook — both
implement `SessionContext` (`crates/adam-definitions/src/context.rs`).

| Accessor | Provides | Full guide |
| --- | --- | --- |
| `ctx.session()` | Session identity, turn metadata, auth, and parent lineage | This page |
| `ctx.get_sandbox()` | The current agent's live sandbox handle | [Sandbox](../sandbox.md) |
| `ctx.get_skill(identifier)` | A handle for a skill visible to the current agent | [Skills](../skills.md#read-skill-files-at-runtime) |
| `adam_context::context_key!` | Durable typed state shared by runtime code in one session | [State](../concepts/state.md) |

These APIs work only during adam-managed runtime execution. Calling them outside a tool, hook, or
other framework-managed callback returns an error rather than panicking (`ensure_context`/
`update_context`/`set_context`; `get_sandbox`/`get_skill` similarly error rather than being
callable at module-evaluation time in the first place, since they're methods on a trait object
you only ever receive from inside a callback).

## `ctx.session()`

`ctx.session()` describes the durable session and active turn:

```rust title="agent/tools/who_called_me.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub session_id: String,
    pub turn_id: String,
    pub turn_sequence: u64,
    pub current_caller: Option<String>,
    pub initiator: Option<String>,
    pub parent_session_id: Option<String>,
    pub parent_call_id: Option<String>,
}

/// Return the active session metadata.
#[adam::tool]
pub async fn who_called_me(_input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let session = ctx.session();
    Ok(Output {
        session_id: session.id.clone(),
        turn_id: session.turn.id.clone(),
        turn_sequence: session.turn.sequence,
        current_caller: session.auth.current.as_ref().map(|auth| auth.principal_id.clone()),
        initiator: session.auth.initiator.as_ref().map(|auth| auth.principal_id.clone()),
        parent_session_id: session.parent.as_ref().map(|parent| parent.session_id.clone()),
        parent_call_id: session.parent.as_ref().map(|parent| parent.call_id.clone()),
    })
}
```

(Compiled version: `docs/snippets/src/guides/session_context.rs`, module `who_called_me`.)

Public fields on `SessionInfo` (`crates/adam-definitions/src/context.rs`) include:

- `id`: the durable session ID.
- `turn.id`: the current turn ID.
- `turn.sequence`: the turn's position in the session.
- `auth.current`: the caller for the active inbound turn.
- `auth.initiator`: the caller that started the session.
- `parent`: the parent call, session, root session, and turn for a child subagent session.

Unprotected agents expose `auth.current` and `auth.initiator` as `None`. Top-level schedule
sessions use the framework app principal. See
[Authentication](./auth-and-route-protection.md#what-reaches-ctxsessionauth) for how inbound identity
becomes session auth.

## `ctx.get_sandbox()`

Call `ctx.get_sandbox()` when authored runtime code needs filesystem or process access in the
current agent's sandbox:

```rust
let sandbox = ctx.get_sandbox().await?;
let result = sandbox.run(adam::SandboxRunOptions::shell("cargo test")).await?;
```

(Compiled version: `docs/snippets/src/guides/session_context.rs`, function `run_in_sandbox`.)

The accessor is asynchronous because adam may need to bind or restore the sandbox. A subagent sees
its own sandbox, not its parent's. The returned handle also exposes `stop()` and `delete()`; see
[Sandbox lifecycle](../sandbox.md#lifecycle) for their behavior.

## `ctx.get_skill(identifier)`

Call `ctx.get_skill(identifier)` to read a packaged skill's supporting files:

```rust
let skill = ctx.get_skill("research")?;
let notes = skill.file("references/checklist.md").text().await?;
```

(Compiled version: `docs/snippets/src/guides/session_context.rs`, function
`read_skill_checklist`.)

The accessor is synchronous; file content is read lazily from the active sandbox. Visibility
follows the current agent. See [Skills](../skills.md#read-skill-files-at-runtime) for the complete
handle behavior.

## Custom state with a context key

Use `adam_context::context_key!` for durable per-session values that tools, hooks, and channel
handlers share. Unlike the `ctx` accessors above, declare the key at module scope with
`adam_context::context_key!`, then read and write it through `ensure_context`/`update_context`/
`set_context` — those free functions still require active adam execution. See
[State](../concepts/state.md) for the read, update, reset, and subagent-isolation model.

## Where these APIs work

Runtime context is available:

- inside `#[adam::tool]`'s `execute(input, ctx)`;
- inside connection `auth` and `headers` resolvers;
- inside channel and agent hook callbacks that receive the full runtime `ctx`;
- after asynchronous boundaries within the same authored execution chain.

Runtime context is not available during top-level module evaluation, build scripts, or discovery.
Declare reusable definitions and context keys at module scope, but call their context-dependent
functions only from an adam-managed callback.

## How it works

adam establishes the managed context before invoking authored runtime code and keeps it available
across asynchronous work in that execution chain (`adam_context::scoped`, backed by
`tokio::task_local`). The framework binds durable session data and step-local resources, then
commits mutable state at the step boundary. Authored code uses the public accessors rather than
managing this lifecycle.

## What to read next

- [State](../concepts/state.md): durable typed values scoped to one session.
- [Sandbox](../sandbox.md): runtime filesystem and process access.
- [Skills](../skills.md): load procedures and read packaged skill files.
- [Sessions, runs, and streaming](../concepts/sessions-runs-and-streaming.md): the durable session and event contract.
