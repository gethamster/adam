---
title: "Sessions, Runs & Streaming"
description: "The ID-addressed session contract: messages, controls, the NDJSON event stream, and reconnecting."
---

Every adam app speaks the same stable HTTP API to a [durable session](./execution-model-and-durability.md).
This page is the contract you hold: the handles you get back, the events you stream, and how to
reconnect. Wire names stay `eve` throughout (routes `/eve/v1/*`, headers `x-eve-*`) by design, so
eve clients, fixtures, and goldens work against adam unchanged — see the project plan.

## Identity by surface

The HTTP API and `adam-client` use one durable `sessionId` for messages, controls, and streams.
Every operation targets that exact session; none follows or creates a replacement implicitly.

The session ID identifies the workflow run (`adam-workflow`) that owns its journal and event
stream. After a process restart, an admitted compatible worker resumes that same run through its
SQLite lease. The run, inbox ownership, stream identity, and absolute stream positions stay fixed.
Production admits the current deployment and explicitly configured compatible prior deployments.
Stream namespaces belong to a run; adam does not support caller-assigned session IDs or globally
addressed streams.

Authored channels also have channel-local continuation tokens. A token addresses whichever session
currently owns a platform conversation, such as a Slack thread. That identity stays behind the
channel boundary and is never accepted or returned by the eve HTTP session API. See
[Custom channels](../channels/custom.md#channel-operations-and-session-handles).

Sessions complete after 30 idle days by default; configure `limits.session_timeout_ms` in
`agent.rs`, or set it to `false` to disable expiration. Settled turns restart the idle window;
process restarts recover that activity and its stored idle deadline through durable replay.
Active turns and
pending human input can finish before expiration. At expiration, adam emits `session.completed`
and releases the session's continuation addresses so the next qualifying channel message starts
fresh. Stored session data is not deleted. See [Agents](../agent-config.md#runtime-limits).

Drive these routes with [the Client SDK](../guides/client/overview.md) (`adam-client`), the Leptos
`adam_web::use_agent::use_agent` binding, or direct HTTP calls. The store and Leptos helpers expose
`clear()`, `compact()`, and `end()` while a session is being created: they wait for that creation
attempt and target its accepted ID. A failed or abandoned attempt cannot redirect the control to
a later session. `cancel()` keeps the submitted turn's exact cancellation guard.

Store/helper `reset()` clears local state and transport. Their `end()` terminally retires the
remote session through the existing fixed-session reset operation and retains its terminal
stream output. See [Rust frontend client](../guides/frontend/rust-client.md).

## Start a session

Create and park a conversation session before its first turn by omitting `message`:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session
```

adam starts the durable workflow, establishes its inbox, and waits for the first message before
running session-scoped initialization or emitting `session.started`. The first message sent to the
returned `sessionId` remains `turn_0`. Message-free creation supports conversation mode only and
does not accept turn-scoped `clientContext`, durable `context`, `outputSchema`, callbacks, or activity observers.

To create the session and start its first turn in one request, include the message:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session \
  -H 'content-type: application/json' \
  -d '{"message":"Summarize the latest forecast."}'
```

In both forms, adam responds with `202` and the durable `sessionId` in the JSON body and
`x-eve-session-id` header as soon as the workflow engine accepts the run. The command inbox can
still be starting at that point. An immediate follow-up can return `409 session_not_ready`; retry
that code with bounded backoff. `adam-client` retries sends for up to 20 seconds and respects the
caller's cancellation signal (eve's reconnect defaults — idle 15s, retry on 404/409/425/500/502/
503/504, 12 open retries / 5 idle retries, exponential backoff to 5s — are the target `adam-client`
ports; confirm the constants are actually wired against `crates/adam-client/src/open_stream.rs`
before relying on the exact numbers). Do not wait for `session.waiting` on a prewarmed session:
initialization and its first events require a message.

## Stream a session

```bash
curl http://127.0.0.1:3000/eve/v1/session/<sessionId>/stream
```

The stream is newline-delimited JSON (NDJSON), one event per line:

| Event | Meaning |
| --- | --- |
| `session.started` | A durable session was created; carries `trace` when the runtime is traced. |
| `turn.started` | A new turn began; carries the active `trace` when the runtime is traced. |
| `message.received` | Input reached a turn; carries flattened text plus structured text/file parts. Task-authored input sets `data.kind` to `execution.background_task`. |
| `step.started` | A model step began. |
| `action.input.appended` | A raw tool-input text delta and its tool-call identity. |
| `actions.requested` | The model requested one or more actions, including tool calls; calls stream before execution. |
| `action.partial` | A locally executed tool generator yielded a preliminary output snapshot. |
| `action.result` | A tool call returned. |
| `input.requested` | The run paused for human input ([HITL](../tools/human-in-the-loop.md) approval or `ask_question`); carries `requests`. |
| `input.resolved` | The server accepted terminal human-input outcomes; carries `resolutions` with responses when provided. |
| `subagent.called` | A subagent was delegated; carries `childSessionId` to attach to. |
| `subagent.completed` | The parent recorded a successful subagent invocation result; carries the actual output. |
| `reasoning.appended` | A reasoning text delta. |
| `reasoning.completed` | The finalized reasoning block. |
| `message.appended` | An assistant text delta. |
| `message.completed` | A finalized assistant text block. |
| `result.completed` | The finalized structured result for a turn that requested an output schema; carries `result`. |
| `compaction.requested` | Context-window compaction began; carries `modelId`, `sessionId`, `turnId`, `usageInputTokens`. |
| `compaction.completed` | A compaction checkpoint was written to durable history. |
| `authorization.required` | A connection needs OAuth; carries `name`, `description`, and an `authorization` challenge. |
| `authorization.completed` | A connection's authorization resolved; carries `outcome`. |
| `step.completed` | A model step finished; carries `finishReason` and usage. |
| `step.failed` | A model step failed; carries `{ code, message, details? }`. |
| `turn.completed` | The turn finished. |
| `turn.failed` | The turn failed; carries `{ code, message, details?, failure? }`. |
| `turn.cancelled` | The turn was cancelled before finishing; always followed by `session.waiting`. |
| `session.waiting` | The session parked and is ready for the next message. |
| `session.failed` | The session failed. |
| `session.completed` | The session reached a terminal end. |

This is the same 34-variant event union eve ships (`protocol/message.ts`, ported verbatim into
`adam-protocol`'s event union — see the project plan). The optional `data.trace` on session and
turn starts contains W3C trace coordinates: `traceId`, `spanId`, and `traceFlags`. Use it to
correlate stream consumers such as eval reporters with an observability backend. An
uninstrumented target omits it.

`reasoning.appended`, `message.appended`, and `action.input.appended` stream incremental output as
it arrives. Each append stores only its new text in `reasoningDelta`, `messageDelta`, or
`inputTextDelta`. Accumulate the deltas in stream order when you need the text so far. When the
durable stream writer is busy, adam may coalesce adjacent deltas for the same event type, stream
coordinates, and tool `callId`. The resulting text and event ordering stay the same.

The default client reducer (`adam-client`'s message reducer) accumulates assistant text,
reasoning, and streamed tool input. A raw consumer can append each delta to its local accumulator.
If it reconnects without that state, it must replay the earlier events or wait for
`message.completed` or `reasoning.completed`. Those completed events carry the authoritative value
for each finalized block and remain the compatibility path for clients that do not render
incremental streaming.

If a model provider fails after partial output and adam retries the call, the durable stream keeps
events from both attempts. When the failed attempt emitted only deltas, a later completed event
lets replaceable projections converge on the successful attempt. A completed block does not mean
the provider attempt itself later succeeded; removing abandoned completed blocks would require
attempt identity, which these events do not carry.

The client validates the `x-eve-stream-version` header on every connection. It normalizes v21–v24
cumulative message and reasoning appends, plus v24 offset-based tool-input appends, to the v25
delta-only contract (`adam_protocol::message_version`). This lets a reconnect cross deployments
without changing the reducer input. A current server performs the same normalization when
replaying a session written by an earlier deployment. A missing or unsupported version, or an
append whose fields do not match its declared version, fails instead of being interpreted as a
current event.

When a streamed tool input becomes a validated call, its `action.input.appended` events precede
the matching `actions.requested` event. The default client reducer projects the potentially
incomplete JSON as a `dynamic-tool` part with `state: "input-streaming"` and cumulative text in
`inputText`. `actions.requested` replaces that part with `state: "input-available"` and the
validated `input`. Excluded internal actions never publish their input stream.

`action.partial` carries one complete preliminary output snapshot from an authored streaming tool.
A later partial for the same `callId` replaces it, and `action.result` is the final snapshot. When
the durable writer is busy, adam may keep only the newest adjacent partial for a call. Treat
partials as last-write-wins: a durable step can retry and replay overlapping event runs.
Provider-executed tool progress and MCP progress notifications are not projected as
`action.partial` events.

Note: consider the privacy, confidentiality, and user-experience implications for displaying,
storing, or transmitting reasoning events in your application.

`message.completed` can fire more than once in a turn: the agent often emits interim assistant
text before a tool call. To tell tool-call narration from a terminal reply, check
`message.completed.data.finishReason`. `step.completed.data.finishReason` mirrors the step
outcome, and that kept step's usage lives on `step.completed`. Session totals also count usage
reported by a typed provider finish for discarded retries, filtered answers and interrupted
calls. An unreported or unobserved attempt adds no estimated spend. Settled-turn usage and
terminal `usage_delta` report only amounts not already acknowledged by the durable session
watermark; terminal `usage` retains the session totals.

The native Session turn boundary preserves observed ordinary-call and in-turn summary usage
from failed durable attempts separately from the public event stream. Before retrying, it
verifies and restores prior contributions without counting them again; a missing or uncertain
usage handoff blocks new provider admission.

When a task explicitly requires conditional delivery and there is nothing new to report, the agent
can finish with exactly `<eve-empty-delivery/>`. adam emits `message.completed` with
`message: null` for that intentional silence. The marker must be the entire response, apart from
surrounding whitespace; the HTML-escaped form `&lt;eve-empty-delivery/&gt;` is also accepted. A
response that quotes the marker in prose or code is delivered normally.

A delegated subagent publishes progress on its own child-session stream. The parent emits
`subagent.called` with a `childSessionId`, which a client uses to attach. Both blocking and
background calls emit `subagent.completed` with the actual output after the parent records a
successful outcome. A background working receipt is an `action.result` tool output; it does not
emit completion. Completion does not mean that the reusable child session has ended. Background
task terminal outcomes also arrive as task-triggered `message.received` notifications with
`data.kind: "execution.background_task"`. The default frontend reducer retains these events in
`events` but does not project their runtime-authored text as participant messages.

`step.failed` and `turn.failed` carry `{ code, message, details? }` for the failed fragment or
turn, and `session.failed` is the terminal session-level variant. `turn.cancelled` is not a
failure: the cancelled turn ends without any failure event, `session.waiting` follows, and the
session accepts the next message normally. Whatever the turn streamed before cancellation stays on
the stream. Durable history keeps the accepted user input and previously settled work, but
discards incomplete assistant output and unfinished tool state. When a turn requested an output
schema, the finalized payload lands on `result.completed` as `data.result` before the turn
boundary. `authorization.required` carries the sign-in challenge (`data.authorization` may include
`url`, `userCode`, `expiresAt`, `instructions`), and `authorization.completed` carries
`data.outcome` (`"authorized" | "declined" | "failed" | "timed-out"`).

A failed model call does not end a turn. adam sends a throttled, overloaded or unreachable call
again up to three times. When those retries are used up, and for an empty reply or a call whose
outcome is unknown, adam reissues the step: a new model call on the same conversation that ends
with a framework note (`kind: "execution.retry"`) saying that the earlier call gave no reply and
that the work before it stands. The note is on the wire only, not in durable history. Reissues
share one budget for the turn: five recovered failures, or three minutes of waiting in total,
with pauses that grow from two seconds and follow the failure's retry hint. Cancellation and
steering end a pause at once. Each reissue is logged with the failure's code, and the reissued
attempt carries the same code as `eve.retry.reason` in its runtime context.

When the budget is used up, a conversation emits `step.failed`, `turn.failed` and
`session.waiting`, and accepts the next message. A refusal of the request itself (an invalid
request, a configuration fault) is not reissued, because the same call fails the same way; it
stops the turn the same way. A failed model call never emits `session.failed` in a conversation.
A task run has nobody to ask: it fails with the failure as its output, and `session.failed`
closes the run. A decision that only a person can make (a spent budget, a refused admission)
is never reissued.

A turn can also fail while it prepares any of its model calls: the agent cannot choose the
model (`MODEL_SELECTION_FAILED`, failure code `model_choice_failed`), or cannot write its own
skill files to its sandbox (`SANDBOX_PREPARATION_FAILED`, `sandbox_files_not_written`). In a
conversation only that turn fails, with the same three events. The results of tools that
already ran stay in the history, and the person can send a message to continue. adam does not
try another model. eve ends the session here.

Accepted turn input and model-facing announcements join the authoritative session history before
provider work. If recovery is exhausted or a call is declined without starting, the failed turn
retains that input once; the next message can continue from it after the workflow checkpoint is
reopened. The existing durable step journals its input before executing its body and checkpoints
the returned session afterward; each prompt does not create a separate storage flush.

`turn.failed` carries the typed failure as `data.failure`, beside `code`, `message` and
`details`, which are unchanged:

```json
{
  "success": false,
  "code": "model_call_outcome_unknown",
  "reason": "The reply to a model call did not arrive.",
  "effect": "unknown",
  "retryable": true,
  "retryAfterMs": 2000,
  "next": "The work done before the call stands. Send a message to continue."
}
```

`code` is from a closed set (`adam_protocol::FailureCode`), and `reason` and `next` are fixed
sentences for the code: no provider name or upstream text is in them. The one exception is
`model_call_rejected`: a client error from the route to the model that is not a refusal (a
relay's bare 403, an unknown model). Its `reason` names the status with its standard phrase,
for example `Model call failed: HTTP 403 Forbidden from the model route.`, and `upstreamStatus`
carries the number. Only a provider's own content or policy refusal (`cyber_policy`,
`bio_policy`, `content_policy_violation`, a usage-policy `invalid_prompt`, Azure
`content_filter`, Anthropic's output content filter, OpenRouter moderation) is
`model_request_refused`. A request that does not fit in the model's context, by adam's own
estimate or by the server's answer, is `conversation_too_long`. It is `model_context_too_small`
when the agent's instructions, tools and memory fill the context by themselves, so that a new
conversation does not fit either. `effect` says whether the call happened: `none`, `unknown` or `done`. A model client states it with
`adam_model::ModelError::CallFailed { message, effect, retryable, retry_after_ms }`, so the
harness does not infer it from an HTTP status. `message` there is diagnostic text for logs.

One model call can run tools before it ends: calls the person approved run before the provider
is asked, and inline tools run while the reply streams. When the call fails after such a tool
ran, the step keeps what the provider completed (the tool calls and their results), and the
failure counts against the turn's budget. The next model call reads the results, so no tool runs
a second time.

Known `cyber_policy`, `bio_policy`, and content-filter refusals replace only the refused turn's
framework-owned input with one explanatory history note. Prior messages and completed tool calls
and results remain. Caller-supplied turn tags alone never authorize history removal. A filtered
reply after an inline tool finishes preserves that result, so continuing does not repeat the tool.

A provider response ending with `content-filter` fails with `MODEL_CALL_FAILED`,
`details.semanticErrorId: "model-response-content-filtered"`, and
`details.finishReason: "content-filter"`. Details also include the gateway `generationId` when
available. adam does not retry the filtered response or emit `message.completed` for its partial
text; deltas already streamed remain visible. Conversation sessions wait for another user message,
while task-mode runs return a failed result.

A trusted runtime can refuse a model request before admission with
`adam_model::ModelError::AdmissionRefused { reason, message, retryable }`. The required
`message` is diagnostic text supplied by the embedding application: `Display`, harness error
readers, and failure-event `message` preserve it unchanged, independently of the stable
machine `reason`. In conversation mode this
emits `step.failed`, then `turn.failed`, then `session.waiting`, preserving
`code: "MODEL_CALL_FAILED"`. Both failure events include `details.personFacingReason` (the
runtime-authored machine reason code, not permission to display provider text) and
`details.retryable` (the supplied boolean), not a duplicate diagnostic message. Existing readers
can continue reading the failure-event `message`. UI-specific messaging may key only on
`details.personFacingReason`, never infer admission from diagnostic or provider text.
A refusal is never automatically retried inside
the model-call loop, even when
`retryable` is `true`; that flag describes whether a later request may succeed. The same
session can accept another user message. Task-mode durable retry policy is unchanged.
Only the typed refusal supplies these two top-level detail fields: HTTP statuses (including
409), provider response bodies, provider JSON metadata, and matching error text do not
grant permission to populate them.

## The event envelope

Alongside `type` and `data`, every event carries a `meta` envelope:

```json
{
  "type": "message.completed",
  "data": {
    "message": "Sunny and 72°F.",
    "finishReason": "stop",
    "sequence": 0,
    "stepIndex": 0,
    "turnId": "turn_0"
  },
  "meta": { "id": "evt_01KYJBZA88B4M9XN3RTC5FDGHJ", "at": "2026-07-27T18:04:11.912Z" }
}
```

- **`meta.id`** uniquely identifies the event. It is an `evt_`-prefixed [ULID](https://github.com/ulid/spec):
  a millisecond timestamp followed by random bits, so ids are broadly time-ordered.
- **`meta.at`** is the ISO-8601 time the event was emitted.
- **`meta.deliveryIds`**, when present, identifies the accepted messages that own the turn.
  `POST /eve/v1/session/:sessionId` returns its `deliveryId`, allowing clients to skip earlier
  turns when resuming from an old cursor. Coalesced messages share the same turn events.

`meta.id` is stable. adam mints it once, when the event is written to the durable stream, and
stores it with the event. Reconnecting from a cursor, rewinding to `startIndex=0`, or replaying a
finished session all return the same id for the same event.

That makes it the key for ingesting a stream into a database without duplicating rows when you
re-read it:

```sql
insert into agent_events (id, session_id, type, data, emitted_at)
values ($1, $2, $3, $4, $5)
on conflict (id) do nothing;
```

Because ids lead with a timestamp, a `primary key (id)` stays roughly append-ordered and keeps
inserts clustered.

**What the id covers.** Reconnecting is not the only way the same event reaches you twice. Keying
on `meta.id` is what makes ingestion correct in all of these:

- Reconnecting mid-turn and overlapping events you already handled.
- Rewinding with `startIndex=0`, or reading back from the tail with a negative `startIndex`.
- Restoring a saved event log that overlaps the prefix the live stream replays.

**What it does not cover: a retried step re-emits under new ids.** adam runs each durable step a
bounded number of times (the model-call recovery pipeline). If a step is interrupted partway — a
crash, a timeout, a model error it retries through — whatever it already wrote stays on the
stream, and the new attempt emits its own events with their own ids. Both attempts carry the same
`turnId`, `stepIndex`, and `sequence`, because the retry restores that state from the step's
input, but they are distinct events and no field records which attempt finished.

Replaying a *completed* step is a different thing and emits nothing at all: adam serves the
recorded result from its journal without re-running the body. Crash recovery, redeploys, and
resuming a parked turn therefore add nothing to the stream. Only an interrupted step re-runs.

Three more things to know:

- **Ids are time-ordered, not a total order.** The turn steps of one session can run in different
  processes, each generating ids from its own clock and its own random bits. Two events emitted in
  the same millisecond by different steps may sort either way, and clock skew between machines can
  invert neighbours. Record your own ingestion sequence, or read the stream in order and store the
  index, when you need an exact ordering to page against — do not use `where id > $cursor` as a
  lossless cursor. The stream itself is authoritative: `startIndex` is an absolute event count.
- **Ids identify events, not intent.** Two events with identical payloads — the `step.failed` →
  `turn.failed` → `session.failed` cascade, or two identical text deltas in one step — are distinct
  events with distinct ids. Deduplicate on `meta.id` only; matching on content would drop real
  data.
- **A subagent's event is re-emitted, not shared.** When a parent forwards a child's event onto
  its own stream, the parent's copy is a separate event with its own id. Correlate the two streams
  through `subagent.called.data.childSessionId`.

Authored [hooks](../guides/hooks.md) receive the same envelope, but observe each event as it is
emitted rather than as it is read — so a hook sees a retry as new events, and `meta.id` is a key
for a stored row rather than a retry guard. Two things a hook does not have to defend against: a
turn that parks for human input resumes without re-emitting anything it already sent, and a
retried turn dispatch cannot double-stream a turn, because one session owner executes it.

## Send a follow-up message

Once the session is waiting (you'll see `session.waiting`), POST your follow-up to its
ID-addressed messages endpoint:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session/<sessionId> \
  -H 'content-type: application/json' \
  -d '{"message":"Now send the short version."}'
```

The follow-up reuses the same durable session: same history, same state. A follow-up accepts
exactly one of `message` or `inputResponses`. Use structured responses to answer one or more
pending human-input requests by ID:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session/<sessionId> \
  -H 'content-type: application/json' \
  -d '{"inputResponses":[{"requestId":"req_A","optionId":"approve"}]}'
```

Message sends default to `"steer"` (`TurnPolicy::Steer`). Before assistant output begins, adam
interrupts pending model generation and continues the same turn with the correction. Reasoning and
provider search progress do not count as assistant output. An executing tool finishes safely, and
its result is preserved before the correction reaches the next model call. After assistant output
starts, steering applies at the next committed workflow boundary; text already streamed remains
visible. Channels and `adam-client` sends can select `TurnPolicy::Queue` when the active turn
should finish first. Structured `inputResponses` answer their addressed requests.

If the session is waiting on a human-in-the-loop approval, respond with the channel's Approve or
Cancel controls. Text messages do not decide an approval; unrelated text starts an ordinary turn
while the approval stays pending and answerable. A later structured `inputResponses` answer keyed
by its `requestId` still resumes the original tool call, even after intervening turns.

With one question-only batch, an exact option match or permitted freeform response answers
`ask_question`. Any other follow-up marks the question unanswered and starts the new turn. With
several approval or question batches pending, adam does not guess which batch plain text
addresses: the message starts an ordinary turn and the batches stay open. Use structured responses
to target requests unambiguously.

A structured response matches any currently pending request by ID, not only the newest batch. It
becomes stale only after that request was answered, cleared, or cancelled. adam delivers a stale
response to the model as a new user message, and the model decides whether the old selection still
matters. A stale approval never authorizes the earlier tool call; the model must request the
action and approval again if they are still needed.

One delivery can answer requests from several batches. adam resumes approval-bearing batches in
durable order and carries later answers forward until each batch can resume.

Multiple steering messages retain their durable arrival order and may be folded into one input at
the next boundary. A message accepted after turn settlement starts the next turn. See
[message delivery and steering](./execution-model-and-durability.md#message-delivery-and-steering).

## Cancel the in-flight turn

POST to the session's cancel endpoint to stop the turn that is currently running. The body is
optional; pass `turnId` (stamped on every turn-scoped stream event) to scope the cancel to the
turn you observed:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session/<sessionId>/cancel
# {"ok":true,"sessionId":"<sessionId>","status":"accepted"}
```

By default, background tasks that were already admitted survive initiating-turn cancellation. Pass
`tasks: true` to cancel every background task owned by the session as well. This works while the
session is parked, so you can stop background work without resetting the session:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session/<sessionId>/cancel \
  -H 'content-type: application/json' \
  -d '{"tasks":true}'
```

`"accepted"` means the live session durably queued the request; cancellation completes
asynchronously. Confirm turn cancellation on the stream as `turn.cancelled` followed by
`session.waiting`. Inspect task state in a later turn to confirm task cancellation. The session
then accepts the next message normally. Background work that has not yet been admitted is rejected
with the cancelled step. Each cancelled child reports its own boundary on its child-session
stream. A live but already-parked session returns `"accepted"`; plain cancellation is a no-op
there, while `tasks: true` still cancels indexed tasks. `"no_active_turn"` means the session or
channel address is unknown or terminal. Both statuses are success, so clients can fire and forget.
See the [eve channel](../channels/eve.md) for the full route contract.

The HTTP route returns `202` for `"accepted"` and `200` for `"no_active_turn"`. Only the accepted
result includes `sessionId`.

Custom channel routes request the same cancellation through `from(address).cancel()` or
`attach_session(session_id).cancel()`. See
[custom channels](../channels/custom.md#channel-operations-and-session-handles).

## Compact, clear, and reset

All session controls are ID-addressed and accept no continuation token:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session/<sessionId>/compact
curl -X POST http://127.0.0.1:3000/eve/v1/session/<sessionId>/clear
curl -X POST http://127.0.0.1:3000/eve/v1/session/<sessionId>/reset \
  -H 'content-type: application/json' \
  -d '{"reason":"Start over"}'
```

Compaction summarizes context without adding a user message. User-role instructions are ordinary
history and may be represented by the summary; system-role instructions remain outside it.
Attributed [memory](../memory/overview.md) records are excluded from the summary, canonicalized, and
recalled again after the checkpoint. If a turn is active, adam queues the request until that turn
settles. A successful compaction emits `compaction.requested` and `compaction.completed`, followed
by `session.waiting`; if summarization fails before a checkpoint, the session returns to waiting
with its previous history.
Compaction opens only when a summary can start or a concrete history change is ready. A blocked
summary admission does not fabricate a compaction opening or a summary call.

Clear removes model-message history in place, including static and dynamic user-role instructions
and recalled memory records, while preserving the session identity, system-role instructions,
tools, skills, application-defined durable state, limits, and sandbox. It clears framework memory
locks and replay bookkeeping but does not delete data from a provider's external store. It does
not rerun instruction definitions or resolvers. Clear interrupts the active turn, cancels its
owned work and session tasks, and discards their unread deliveries before erasing history.
Recorded task outcomes and status remain available; late task reports, results, and automatic
continuations cannot repopulate the cleared conversation. Unrelated later user input remains queued.
Open input requests are withdrawn with `ignored` and no answer; sign-in requests are declined,
using their original request coordinates. Clear refuses when required cleanup or old request
provenance cannot be verified, including historical proxy/sign-in records without that provenance.
Only successful cleanup emits `context.cleared`, followed by `session.waiting`. Clear does not
undo already completed external effects or acknowledge uncertain inline cleanup.

Reset terminally retires the exact session ID. A reset ID never becomes a new session; create
another session explicitly for a fresh conversation. Compact, clear, and reset return
`"no_active_session"` when the target is already inactive.

## Reconnect and rewind

The stream is durable. Every event is recorded before a step completes, so consumers can reconnect
from their cursor when an HTTP connection ends. A nonnegative `startIndex` is an absolute event
count: use it to pick up where you dropped off or pass `0` to rewind to the start.

When automatic reconnection is enabled and `startIndex` is nonnegative, `adam-client` requests
renewable leases over that durable stream. A server that supports leases sends transport
heartbeats during quiet periods, then ends the response so the client reconnects from its current
cursor. This bounds server-side stream readers even when a host does not report that the client
disconnected. The lease renewal and heartbeats are transport details: they do not stop the run or
appear as session events. Tail-relative reads and streams with reconnection disabled do not
request leases.

If a reconnect overlaps events you already handled, [`meta.id`](#the-event-envelope) identifies
the duplicates: it is unchanged across reconnects and rewinds, so a consumer keyed on it can
replay safely.

```bash
curl "http://127.0.0.1:3000/eve/v1/session/<sessionId>/stream?startIndex=<count>"
```

A negative `startIndex` reads relative to the stream's current tail. For example, `-1` reads the
latest event, which is normally `session.waiting` for a resumable session:

```bash
curl "http://127.0.0.1:3000/eve/v1/session/<sessionId>/stream?startIndex=-1"
```

Because a tail-relative position does not resolve to an absolute consumed-event count, client tail
reads do not automatically reconnect or advance the stored cursor.

For a catch-up read that stops instead of following the live stream, pass `includeTailIndex=1`.
The response then carries the `x-eve-stream-tail-index` header: the zero-based index of the last
durably recorded event, or `-1` before the first. Read from your cursor until it passes that tail,
then disconnect — reconnecting from the updated cursor if the connection drops first:

```bash
curl -i "http://127.0.0.1:3000/eve/v1/session/<sessionId>/stream?startIndex=<count>&includeTailIndex=1"
# x-eve-stream-tail-index: <tail>
```

The lookup is opt-in; requests without the parameter get no header. `adam-client` wraps this into
its non-following stream mode.

## Request structured output

Pass `outputSchema` on the turn's create/send input when you need a structured result. An
agent's declared schema or Task mode alone does not activate structured output. The accepted
schema stays in effect across continuations of that turn, including a later durable step.

## Use the client from Rust

For scripts, server-to-server calls, tests, evals, and custom UIs, `adam-client` wraps these
routes in a typed client so you don't hand-roll the POST and NDJSON stream loop.

Start with the [Client SDK](../guides/client/overview.md) guide. It covers basic usage, sending
messages, session state, streaming, and per-turn `outputSchema` results.

## Inspect the agent over HTTP

`GET /eve/v1/info` returns agent-info version 4, a JSON inspection snapshot of the effective
compiled agent. It reports the selected config; active tools, instructions, memory slots, skills,
channels, schedules, sandbox, connections, hooks, and instrumentation with explicit source
ownership; dynamic resolvers separately from their session-specific output; local and remote
agents in separate collections; prepared built-in effects; and shadowed or disabled source
diagnostics. Memory tool wrappers include their selected memory-source dependency. Channel routes
appear in the same effective order used by the HTTP host. Static instructions remain an ordered
array whose entries expose `content` and `role`.

The info route belongs to the selected `channels/eve.rs` source and uses its resolved auth policy.
Without an authored replacement, adam selects the default channel source with local development
access and the production placeholder (`[local_dev(), dev_server_auth(), placeholder_auth()]` —
see [the eve channel](../channels/eve.md#authentication); adam has no Vercel OIDC entry, since it has
no Vercel dependency). Replacing or disabling that source replaces or removes the info route too;
no native fallback serves it.

```bash
curl http://127.0.0.1:3000/eve/v1/info
```

With the default auth chain, a dev-server flag takes precedence for a process started with
`serve --dev`, and everything else is rejected until you configure real production auth. See
[Auth & route protection](../guides/auth-and-route-protection.md).

## Dispatch order

Every stream event runs four steps, in this order:

1. **Channel handler**: the channel's event handler runs and can mutate adapter state.
2. **Metadata projection**: the framework re-evaluates the channel's `metadata` projection and
   stores the result.
3. **Hooks**: authored [hooks](../guides/hooks.md) subscribed to the event fire.
4. **Dynamic resolvers**: [dynamic](../guides/dynamic-capabilities.md) tool, skill, and instruction
   resolvers fire, with the freshly projected channel metadata from step 2 already available.

The order is structural, not incidental. By the time a resolver or hook reads channel metadata,
the channel has already updated its state and the projection is current.

## What to read next

- [Execution model & durability](./execution-model-and-durability.md): what makes a session durable and how parked work resumes.
- [Channels](../channels/overview.md): how platform addresses map to durable sessions.
- [Client SDK](../guides/client/overview.md): call these routes from Rust.
- [Frontend](../guides/frontend/overview.md): embedding adam in a host application (no browser hook yet).
