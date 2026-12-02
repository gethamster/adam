---
title: "Subagents"
description: "Delegate work to root-agent copies or declared specialists with their own tools and sandbox."
---

adam supports two ways to delegate work: the root-only built-in `agent` tool, which starts or
continues a copy of the root agent, and declared subagents, which are specialists with their own
directories. Use a subagent to run independent work in parallel, narrow the available tools, or
give a task to a specialist. `crates/adam-subagents/src/lib.rs` implements the dispatch model
(local, remote, workspace) this whole page describes.

## Completion batching

Overlapping background work owned by a session forms a cohort. Tasks launched in later user turns
join the open cohort while earlier work is still pending or its terminal results await delivery.
adam holds completion, failure, and cancellation notifications until every task in that cohort is
terminal, then delivers all outcomes together in one parent turn. This includes cohorts where
every task failed or was cancelled. Partial settlements do not invoke the parent model. Work
started after the cohort settles forms a new cohort. No configuration or debounce timer is
required.

User messages, input requests, and authorization events are handled without waiting for the
cohort. Failure and cancellation update task lifecycle state immediately; their automatic
conversational report waits for the cohort. Child lifecycle events are processed before terminal
delivery so usage accounting and handle cleanup stay ordered. To follow work in progress,
subscribe to the child session streams.

### Delegated replies that start background work

A delegated conversation keeps its original caller waiting when a successful turn starts
background work that has not finished. A task receipt can start another turn, and work launched
by that turn belongs to the same unanswered reply. Under automatic delivery, an individual
sibling's result does not complete that reply while another owned task is still working.
Older tasks from an unrelated turn do not hold a fresh reply. Task-mode runs also wait for their
background work without requiring a schedule.

While that reply is held, a different delegated caller waits in the existing input queue.
Authorization resumes, answers to pending requests, controls and the held caller's recorded
task receipts remain actionable. Completion or cancellation releases the held caller before the
next delegated caller starts. A failure settles the held caller immediately.

Usage stays unreported across these yielded turns. The final reply reports the usage since the
previous caller settlement once. If the session ends before the held reply completes, it returns
an error instead of an empty successful answer, with that remaining usage delta. This does not
recover a caller that has already settled or change the supported remote-session protocol.

## The built-in `agent` tool

The root session receives `agent` by default. The model calls it to delegate a task to a new copy
of the root agent or continue an existing copy. Its input:

```json
{
  "message": "...",        // everything the child needs; it does not see the parent's history
  "agentId": "...",        // optional: continue or steer an existing child
  "outputSchema": { }       // optional: require structured output for this turn
}
```

The copy uses the root's instructions, connections, auth, and sandbox. It receives the same tools
except for the root-only `agent`, and starts with fresh conversation history and fresh state. Its
file writes are immediately visible to the root. The built-in `agent` always runs in the
background and needs no configuration: each call returns `{ status: "working", taskId, agentId }`,
then task notifications wake the parent with completion, failure, or cancellation. Give parallel
children non-overlapping write scopes.

`agent` is intentionally root-only. Copies created by it cannot call `agent`, and declared
subagents never receive the built-in tool. If a stale or forced recursive call reaches execution,
adam rejects it instead of starting another child session.

The parent transfers data to the child through the `message` input it gives the subagent. Do not
include sensitive data in a subagent request unless that child and its inherited tools,
connections, sandbox, and telemetry path are appropriate for that data.

To prevent the root session from delegating to a fresh copy of itself, set `tool: false` on the
root agent:

```rust title="agent/agent.rs"
adam::agent! {
    model: "anthropic/claude-opus-4.8",
    tool: false,
}
```

You can also export `adam::disable_tool!()` from `agent/tools/agent.rs`. Any authored tool at that
path replaces the model-facing framework tool and takes priority over `tool: false`. Tool
composition does not change the callable-agent registry: a workflow in a top-level root session
can still invoke the root copy with `ctx.agent("agent", ...)` and read its description from
`ctx.agents.agent`.

## Declared subagents

A declared subagent lives under `agent/subagents/<id>/` and uses the same `adam::agent!` macro as
the root. Its location under `subagents/` is the only thing that marks it as a subagent. Declare
one when the child needs a clearly different prompt, role, or tool surface.

```rust title="agent/subagents/researcher/agent.rs"
use adam::{AgentDefinition, DynamicResolveContext, DynamicSubagentResult};

adam::dynamic!(subagent |ctx: DynamicResolveContext| async move {
    let enabled = ctx.session.auth.current.as_ref()
        .and_then(|auth| auth.attributes.get("research"))
        == Some(&adam_protocol::AuthAttributeValue::One("true".to_string()));
    if !enabled {
        return Ok::<_, anyhow::Error>(DynamicSubagentResult::None);
    }
    let mut agent = AgentDefinition::new("anthropic/claude-opus-4.8");
    agent.description = Some("Investigate ambiguous questions before the parent responds.".into());
    Ok(DynamicSubagentResult::Local(agent))
});
```

The function runs before each model call. `DynamicSubagentResult::None` removes the subagent’s
description and tool definition from the model-visible surface. The declared subagent filesystem
is always compiled; a returned configuration supplies its runtime behavior. See
[Dynamic capabilities](../guides/dynamic-capabilities.md#dynamic-subagents) for the immutable frame,
scoped memo, and restoration contract.

Minimum files:

```text
agent/subagents/researcher/
├── agent.rs             # required
├── instructions.md      # or instructions.rs, optional
├── tools/                # optional, its own tools
├── extensions/            # optional, mounted only into this subagent
├── skills/                # optional, its own skills
├── sandbox/                # optional, its own sandbox + workspace seed
└── subagents/                # optional, nested subagents
```

The root agent does not receive the extension's tools, skills, instructions, connections, or
hooks from a subagent-scoped extension mount.

`schedules/` is not supported inside a declared subagent. Schedules are root-only.

## The isolation boundary

A declared subagent inherits nothing from the root's authored slots. Discovery treats its
directory as its own agent root, so it has only the instructions, tools, connections, skills,
sandbox, hooks, and nested subagents authored under `agent/subagents/<id>/`. For a slot with a
framework default, adam selects that source when the subagent does not author a replacement; it
never inherits the root's authored version.

| Slot | Root built-in `agent` tool | Declared subagent |
| --- | --- | --- |
| Instructions | Inherited (copy of the agent) | Own `instructions.{md,rs}`, optional |
| Tools | Inherited except root-only | Own `tools/` |
| Connections | Inherited | Own `connections/` |
| Skills | Inherited | Own `skills/` |
| Sandbox | Shared with parent | Own `sandbox/`, else framework default |
| Hooks | Inherited | Own `hooks/` |
| Extensions | Inherited contributions | Own `extensions/` |
| State | Fresh | Fresh |
| Channels | Root-only | Root-only |
| Schedules | Root-only | Root-only |

For a declared subagent this means authoring or mounting anything the child needs. When two
subagents need the same procedure, package the skill in a workspace extension and mount that
extension in each subagent. Share typed helpers through a `lib/` module. The sandbox does not
inherit from the parent; adam selects the default sandbox source unless the subagent authors
`subagents/<id>/sandbox.rs` or seeds files via `subagents/<id>/sandbox/workspace/`.

The root built-in `agent` tool is the exception. Its children share the root's sandbox and tools
because they are copies of the same agent working on the same files.

Durable session state is never shared, for either kind. Each child starts with fresh durable
state.

## What the parent sees

adam lowers every tool-enabled subagent visible to the current agent (the root built-in copy,
declared, or [remote](../guides/remote-agents.md)) into a model-visible tool with the same
`{ message, agentId?, outputSchema? }` shape. The parent packs `message` with everything the child
needs, since the child never sees the parent's history. Set `outputSchema` to require structured
output for that turn; the child remains available for follow-up messages afterward.

Declared subagents can call nested subagents defined under their own directories. adam does not
apply a separate depth limit; nesting ends where the authored directory tree ends. The built-in
`agent` follows the stricter root-only rule above.

A directly declared subagent's tool name is the bare path-derived name, with no prefix.
`agent/subagents/researcher/` registers as the tool `researcher`. A subagent supplied by a mounted
extension includes the mount namespace, such as `crm__reviewer`. The model, approvals, logs, and
evals reference the resulting name.

By default, a subagent named `researcher` collides with an authored tool named `researcher`. Set
the subagent's `tool` to `false` when the authored tool intentionally wraps that subagent; the
authored tool becomes the model-facing capability while `ctx.agent("researcher", ...)` continues
to address the child. A same-named `adam::disable_tool!()` removes the model-facing capability
entirely. Other static and active dynamic collisions remain errors.

Do not rely on subagent delegation by itself as an approval boundary. Put sensitive tools behind
`approval`, connection approval, route/session authorization, or other controls wherever those
tools can be called.

Each delegated subagent spins up its own child session and stream. The parent stream carries the
control-plane events `subagent.called` and `subagent.completed`, plus interactive
`input.requested`, `authorization.required`, and `authorization.completed` events proxied from
descendants so the root channel can prompt the user. To follow the child's other progress, read
the child session id off `subagent.called`'s data and subscribe at
`GET /eve/v1/session/:childSessionId/stream`.

Both blocking and background invocations emit `subagent.called` after dispatch and
`subagent.completed` after the parent records successful completion. Completion carries the
actual output and identifies the same invocation by `callId`; the child session can remain
available for reuse. A background working receipt is returned as an `action.result` tool output
and does not emit completion. Background completion events do not wait for the cohort report.
Failure and cancellation are not successful completion; task notifications retain those outcomes.

A background task that was already admitted survives cancellation of the turn that started it;
background work that has not yet been admitted is rejected with the cancelled step. Use
`task_cancel` to stop an admitted task. Cancellation delivers the task's final notification to an
active parent even if the task must be stopped forcibly. Parent-session finalization cancels
remaining live tasks.

## Agent messaging

A child parks after answering instead of terminating, keeping its session and conversation
history alive. A failed child turn can also leave the child parked — its latest status shows the
error and the parent may message it again. Pass a parked child's `agentId` to the same subagent
tool with a new `message` to continue that session. Omitting `agentId` (or passing an empty string
or null) always starts a new child, and an `agentId` that matches no known agent falls back to
starting a new child rather than failing. Passing a known `agentId` through a different subagent
tool fails with `AGENT_MISMATCH`.

To steer a running background child, call the same subagent tool with its `agentId` and the
updated `message`. Before answer output or local tool execution begins, steering interrupts the
child's pending model generation and applies the update in the same turn. Executing tools finish
and checkpoint their results first; after answer output starts, steering waits for the next
committed workflow boundary. The receipt retains the same `agentId` and `taskId`; steering does
not cancel the task, replace its completion callback, or undo tool side effects that have already
occurred.

A child that is still starting, or is owned by a blocking workflow invocation rather than an
admitted background task, continues to return `AGENT_BUSY`. Delivery failures are reported to the
caller; adam does not start a replacement child session to hide them.

Whenever the set of parked (resumable) children changes, adam appends a framework-injected note to
the conversation — labeled `[Agents]` and carrying an `<agents>` block — listing each child's
`agentId`, name, and latest status. The static system prompt tells the model the note is injected
by adam, not written by the user. The note is appended only when the listing changes (an
append-only design that preserves the provider prompt cache), the most recent note is
authoritative, and children that are starting or running do not appear until they park again.

The parent holds agent handles only for its session lifetime. When the parent session ends, adam
terminates local children and sends authenticated reset requests for remote children. Remote reset
is best-effort: an unreachable deployment may retain the parked child until its own session
deadline. For [remote agents](../guides/remote-agents.md), upgrade both deployments before relying on
continuation or reset behavior introduced by a newer adam version.

## When to split

Split out a subagent when the task needs a different prompt or specialist role, a narrower tool
surface, or its own runtime context. Don't reach for one when a [skill](../skills.md) would do. If
the agent can keep its identity and needs only an optional procedure, a skill is the lighter
choice.

## What to read next

- [Remote agents](../guides/remote-agents.md): call another adam deployment as a subagent.
- [Workflows as tools](../tools/workflows.md): `ctx.agent`/`ctx.agents` from inside a workflow tool.
