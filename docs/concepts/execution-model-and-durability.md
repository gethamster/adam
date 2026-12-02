---
title: "Execution Model and Durability"
description: "How an adam session runs. Durable conversations, turns that checkpoint at steps, and parked work that resumes later."
---

An adam session is a durable conversation. It can run for days and survives process restarts. Across changed deployments, retain a worker for the original build or explicitly admit reviewed compatible builds. You write the capabilities (tools, instructions, channels) and adam runs the loop.

## Sessions, turns, and steps

Work nests in three levels:

- **session**: the whole durable conversation or task. It's long-lived and can span many requests over days or weeks without losing context.
- **turn**: one user message and all the work it triggers (model calls, tool calls, reasoning) until the agent produces its response.
- **step**: a durable checkpoint inside a turn. By default, it contains one model call and the inline tool calls that follow it.

Every session runs as one durable workflow, built on adam's own Rust-native durable workflow engine, `adam-workflow` (adam's replacement for eve's `@workflow/*` World, keeping the same durable model — see its crate doc comment for the full design). The session workflow executes each turn and checkpoints progress at step boundaries. Your code runs inside a managed step, so tools, the sandbox, and subagents feel synchronous even though the session underneath them is durable.

The experimental
[`experimental.workflow.model_calls_per_step`](../agent-config.md#experimental-workflow-durability)
agent setting can group several sequential model-and-tool cycles into one
durable step. This reduces checkpoint overhead but makes the entire group one
replay unit.

`adam-workflow` is not tied to any hosting platform. Every run owns an append-only, slot-addressed event log (`run_*`, `step_*`, `hook_*`, `wait_*`, `attr_set`) and named per-run byte streams; a workflow body is an ordinary `async fn` over a `WorkflowCtx`, and every effect it performs (steps, hooks, sleeps, attributes, streams) is journaled. Steps run at least once and are memoized by correlation id, so a body replayed from its log observes exactly the sequence it observed live. Stores implement a common `WorldStore` trait: `MemoryStore` serves tests and development (`ADAM_STORE=memory`), and `SqliteStore` is the durable default (`adam dev`/`adam start`, `ADAM_DB` overrides the path). The SQLite file is the harness's execution journal: memoized steps, paused sessions, stream chunks and run leases. adam has no server database. A host that needs durable records, such as conversation transcripts, copies them out of the session stream into its own store.

Keep secrets and deployment-specific options (connection strings, credentials) in runtime environment variables, not in `agent.rs`.

adam is designed to be self-hosted: a single static binary plus its SQLite journal, with no dependency on a specific hosting platform. `adam-workflow`'s streams outlive the run that wrote them, so a session keeps its original event stream. A worker process owns a session through a native store lease. After that lease lapses, another worker admitted for the run's deployment can resume its journal.

Each native lease acquisition has a generation. Live same-worker reentry keeps it; reacquiring an expired or released lease creates a new generation. Executor journal mutations carry that generation, and step outcomes also carry the exact running attempt. `StepCtx::bind_writable` binds a stream handle to that owner; clones retain the original owner. `MemoryStore` and `SqliteStore` check the live lease and attempt atomically with each guarded mutation. Ownership loss ends the stale execution without writing another failure or releasing its successor's lease. This does not deduplicate an append whose acknowledgment was lost.

Unbound stream handles and control cancellation retain their existing authority. Custom `WorldStore` implementations must migrate the generation-aware lease methods and implement `create_event_owned`, `stream_write_owned`, and `stream_close_owned` atomically. Their defaults refuse guarded execution before the step body runs; forwarding wrappers must preserve the owner. Existing SQLite rows acquire a generation on a legitimate claim after the old lease expires or is released. Quiesce older workers before relying on these checks: an older binary can still issue unguarded mutations, so mixed-version fencing is not guaranteed.

## Production deployment compatibility

Production workers claim their own exact deployment by default. A deployment ID combines the compiled source graph hash and the executable's SHA-256 content digest. Moving or copying an identical immutable executable with the same compiled snapshot preserves its deployment ID. The change from earlier path/mtime fingerprints requires retaining an old worker or admitting the prior deployment explicitly once.

When the native workflow and application contracts are compatible, set `ADAM_COMPATIBLE_DEPLOYMENTS_JSON='["build:previous-deployment-id"]'` on the replacement worker. This operator-owned array admits at most 32 distinct exact deployment IDs, each at most 128 ASCII identifier bytes. Invalid configuration fails startup. Workers rotate among their current deployment and the listed deployments through the same native lease checks, preserving the original run IDs, deployment IDs, inputs, and event history. Unlisted deployments remain with their original workers. A message sent through the replacement by session ID to a session of an unlisted deployment is refused with `409 session_not_active` before anything is enqueued, so the caller can start a new session instead of waiting for a run no worker there claims. A message sent by continuation token is not refused: it is forwarded into that session's inbox, where it waits for a worker of its deployment. Production authentication stays enabled; `--dev` is not a production migration mechanism.

Every worker records the deployments it claims in the store about once a minute. When no live worker has claimed a run's deployment for `ADAM_RETIRE_UNCLAIMED_RUNS_AFTER_SECONDS` (default 86400, one day; `off` disables it), and the run itself has been idle that long, the sweeper cancels it with the reason `deployment retired`. The session ends visibly: its history stays readable, a message sent to it by session ID is refused with `409 session_not_active`, and its continuation token starts a new session, so a message no longer waits for a worker that will never come. A deployment kept running beside its replacement keeps its runs, because its own workers keep recording their claims. Nothing is retired while no worker at all records its claims. Adoption itself is unchanged: only the listed deployments are taken over.

Review durable workflow operation order, step and hook identities, serialized state, tool behavior, channel adapters, and live authorization before admitting a prior deployment. Admission does not verify compatibility automatically. Bundled references resolve the new binary's constructors, so a compiled manifest alone cannot restore old Rust tool implementations. If compatibility is uncertain or fails, keep the original immutable binary and compiled snapshot running until its sessions finish.

Package the executable with its `.adam/compile` snapshot and use `ADAM_FROZEN_ARTIFACTS=1` to serve that snapshot even when the binary's original authored tree still exists. Frozen startup requires a successful compile with matching manifest, module-map, and metadata digests, and resolves required module bindings against the binary's linked constructors. Missing, invalid, or mixed artifacts fail startup; it does not fall back to compiling changed live sources. Without this option, startup retains its normal behavior of compiling when the authored tree is present. Keep the packaged snapshot immutable and retain it with the executable for restarts.

## Agent loop and sandbox

An adam agent spans two execution environments with different responsibilities:

- **App runtime**: the agent loop runs as a durable workflow here. Model calls, tool executors, hooks, instrumentation, and connection clients also run here with full access to the process environment.
- **Sandbox**: the isolated side. The model runs shell commands and accesses files here through the default `bash`, `read_file`, and `write_file` tools and any opt-in sandbox tools such as `glob` and `grep`.

App-side code reaches the sandbox through `ctx.get_sandbox()`. The default `bash`, `read_file`, and `write_file` tools use it, as do opt-in framework tools such as `glob` and `grep`. Authored tools can use it when they need isolated filesystem or process access.

The [sandbox](../sandbox.md) owns the per-session filesystem and processes. Authored skills are materialized under `$HOME/.agents/skills`, and `agent/sandbox/workspace/**` seeds `/workspace`. The loop and sandbox have decoupled lifetimes: the durable workflow can park or restart independently, while the app runtime opens or reuses sandbox compute only when code needs it.

This split gives the agent a real filesystem and process environment without putting credentials or trusted integration code in model-controlled compute. The workflow can park without holding sandbox compute, while sandbox capacity and backends can change independently of durable orchestration. Because access flows through app-side tools, sandbox work gets the same approval and instrumentation path as any other tool call.

Provider keys, tool secrets, and MCP, OpenAPI, and connection credentials stay in the app runtime. When a sandbox process needs authenticated network access, [credential brokering](./security-model.md#credential-brokering) is designed to handle the request without exposing the credential to the process; see [Sandbox](../sandbox.md) for exactly how far that wiring has landed in this workspace today.

## Resuming after a crash

Crash the process, hit a timeout, or restart mid-turn, and the run picks up from the last completed step rather than replaying the whole turn. Completed steps never re-run; adam replays the recorded result. A step interrupted mid-execution re-runs, so make non-idempotent side effects like charges or emails idempotent, or gate them with approval. Whatever that step already wrote to the session stream stays there, and the re-run emits its events again under new ids, so a stream consumer sees both attempts — see [the event envelope](./sessions-runs-and-streaming.md#the-event-envelope).

A step that sends something outside the system that the destination cannot recognise as a repeat (post a comment, push, raise a change, send a message) can instead be marked once-only, with `ctx.step_once(...)` or `StepOptions::once_only()`. Its attempt is on the journal before its body runs, and it gets exactly one attempt. If a resume finds it started with no recorded result, adam does not run it again: the step fails with the code `STEP_INTERRUPTED` and a message saying it may or may not have happened, and `WorkflowError::is_interrupted()` lets the workflow (or the tool that ran it) tell a person or the model to check before trying again. When the destination honours an idempotency key, prefer the key and keep the step repeatable. eve has no equivalent; the rule follows AgentRun's recovery journal and its receipts model, whose invariants `crates/adam-workflow/tests/once_only_steps.rs` checks as property tests.

With `experimental.workflow.model_calls_per_step` greater than `1`, an
interrupted durable step can also repeat earlier model calls and inline tool
executions from the same batch. Approval, input, blocking coordination, and
background-task boundaries still force a checkpoint before adam waits or
acknowledges the work.

If a Session stream write fails, the native step stops using that writer and retries with a
fresh sink. Verified usage observations cross the retry separately from model lifecycle
settlement: a provider Finish can be paid even when the completion write is cut. Native
instrumentation reports the cut model as abandoned under its original step-attempt key,
then reports the replacement model under a distinct key. Unknown usage or effects remain
unknown; a private inline ACK does not reconstruct a lost tool result.

When native turn-step retries are exhausted, both Conversation and Task owners
can settle an eligible turn with a fixed `TURN_FAILED` message and a diagnostic
ID. The accepted input and completed model phases remain available for the next
message. A concurrent stop takes precedence and cancels without that failure.
Recovery requires the original private applied-state receipt and current native
write ownership. A complete current local question batch can be withdrawn only
when its full caller, prompt origins and native publication owners match that
failed attempt. Withdrawal uses the existing ignored resolution and closed
prompt records. A stop during withdrawal preserves the committed cleanup
without publishing turn failure; an uncertain withdrawal callback refuses
further model admission.

Recovery still refuses maintenance controls, approval or sign-in owners, proxy
requests, runtime work, malformed or historical consent records, and an
already-published terminal outcome whose completion cannot be recovered safely.
These conditions never grant permission to run another model call.

Steering can interrupt pending model generation before assistant output begins.
An executing tool finishes safely, then the batch yields before another model
call so the owner can apply accepted steering within the same turn.

Durability itself needs no configuration. adam owns the workflow lifecycle, and
sessions are durable by default; checkpoint batching is an explicit
experimental opt-in.

For ordinary tools, adam manages the workflow around your executor. Use [`#[adam::workflow_tool]`](../tools/workflows.md) when your own tool body needs durable waits, such as a timer, webhook, or human answer. Two surfaces give your own code session data: tools read the current session's metadata (id, turn, auth, parent lineage) via `ctx.session()`, and [`adam_context::context_key!`](./state.md) reads or writes session-scoped durable state. See [State](./state.md) for the read/write model.

## Parked work

Some work has to wait, including a human approving a [tool](../tools) or an interactive OAuth sign-in for a [connection](../connections). At those points the turn parks durably. The workflow suspends and holds no compute until the input it's waiting on arrives, even if that's much later. When it does, the conversation picks up exactly where it left off.

Background execution is a separate choice about result delivery. A background workflow tool
returns a task receipt so the parent turn can continue; the tool's workflow may then run or
suspend independently. A default workflow tool can suspend too, with its original tool call
still pending. Declare background work with `#[adam::workflow_tool(background)]`; `#[adam::tool]` always executes
inside its initiating step.

An awaited workflow operation provides the durable wait. See [background execution](../tools/overview.md#background-execution) and
[workflow suspension](../tools/workflows.md#how-suspension-works) for the execution and result rules.

## Message delivery and steering

adam does not maintain a durable FIFO queue of user messages for a session. An
ID-addressed HTTP delivery and a channel-address delivery both target the
session's current command inbox; neither is a general message queue.

Only one active session can own a channel continuation token. A channel-created
session claims both its stable session-ID inbox and its initial channel address
before processing the first turn, and fails creation if another run already
owns the channel address. Aliasing adds another continuation address to the
same session; every previously claimed address remains active until the session
ends or resets. An ID-only HTTP session has the stable inbox and no channel
continuation address. When cold starts race for the same address, the losing
candidate forwards its accepted message to the owner and exits.

Channel delivery attempts to resume the address before creating a session.
After the workflow accepts the delivery, adam resolves the stable session ID for
the returned handle. That identity lookup does not block workflow resumption.
ID-addressed delivery already knows the session ID and needs no hook metadata
lookup. An ambiguous delivery failure does not trigger session creation.

When a session is waiting, a delivery through its ID or any claimed channel address wakes it and starts the next turn. Message sends default to `TurnPolicy::Steer`. Before assistant output begins, the session owner signals pending model generation to stop, then applies the correction within the same turn and with the same turn ID. This includes model requests that perform provider-managed search before answering; interrupted search work may run again. Reasoning and search progress do not count as assistant output.

An executing adam tool finishes and commits its result before steering reaches the next model request. Steering does not cancel the turn or its background tasks. After assistant output starts, steering applies at the next committed workflow boundary and preserves streamed text. A message that reaches the boundary after the turn has settled starts another turn.

Once adam publishes an input request or begins publishing turn completion or failure, adam finishes committing that boundary before applying new messages.

`TurnPolicy::Queue` preserves the message until the active turn settles. If several deliveries are ready when the owner checks, adam may fold adjacent messages into the next turn while preserving their arrival order. Pure `inputResponses` deliveries do not steer; they remain available to the pending request they address.

Every built-in and custom channel accepts a default turn policy, and imperative message sends can override it. The policy is part of the same durable delivery command as the message, so concurrent senders cannot separate replacement ownership from cancellation intent. Separate sessions still run independently.

### Native delivery receipts

`HookHandle::next_received()` reads the same ordered hook delivery as `next()` and
also exposes its committed event ID and registered hook metadata. Both consume the
same operation; choosing the richer view does not allocate another step or hook.
Replay retains the historical hook metadata even when the current body declares
new metadata. `next()` continues to return the payload alone.

`SessionInbox::next_received()` keeps that evidence beside the caller payload.
A JSON field named `receipt` cannot supply it. Restoring bare payloads retains their
input and leaves their receipt unknown. `AcceptedDeliveryReceipt` contains
`sessionId` and `receiptId`; both must have 1–256 UTF-16 code units, at most 1,024
UTF-8 bytes, and no control characters. Consumers validate the acknowledged session
against the captured child. This records acceptance; it does not authorize an
answer or identify which response the child ultimately applied.

## Subagents

A turn can hand work off to a [subagent](../subagents). Each subagent gets its own context and its own durable session; a declared subagent also gets its own sandbox, skills, and state. Nothing crosses the boundary implicitly.

## How adam orders session history

Conversation history within a session is append-only. Static user-role instructions lead fresh-session history. Dynamic user-role instructions land at their session or turn boundary before the current delivery. Turns follow in order, and the tool calls inside a turn (plus their results) keep their order too. Read a session back and you see messages in the order they happened.

## What to read next

- [Sessions and streaming](./sessions-runs-and-streaming.md): the handles you hold and the event stream you watch.
- [Security model](./security-model.md): the trust boundaries the runtime enforces.
- [State](./state.md): durable per-session memory that persists across step boundaries.
