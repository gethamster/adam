---
title: "Default Harness"
description: "How adam manages model context and compaction during an agent turn."
---

The default harness is adam's built-in agent loop. It manages model calls, compaction, and tool execution. Review the model-facing defaults and available opt-ins in [Built-in tools](./built-in-tools.md). To see how turns checkpoint and resume, read [Execution model and durability](./execution-model-and-durability.md).

## Quiet completion

A root session can finish a model call with a successful `Stop` and no visible
text or tool call. The harness records the normal completion and usage without
retrying or inventing a message. Parent-session and callback-only delegated
sessions still recover or report an error for an empty response so their caller
receives an outcome. Output-schema requirements and pending-work gates continue
to apply in both cases.

## Pending approvals

By default, a new human message that does not answer an approval steers the
conversation away from unanswered operations. The harness withdraws those
approvals and records their calls as not run before preparing the next model
request. Later approval text or an old Approve button cannot resume those calls.
An accepted answer in the same delivery still applies to its own operation.

Native embedders can deliberately keep a conversation in the same approval wait
by setting `ToolLoopHarnessConfig::approval_wait_message_policy` to
`adam_harness::ApprovalWaitMessagePolicy::Join`. The default is `Withdraw`.
Managed session execution carries the same runtime-owned setting from
`adam_session::session::turn_step::TurnStepDependencies` through
`CreateExecutionNodeStepInput` to the harness. `Join` preserves pending requests
while independent conversation continues; it does not change who may answer
them or bypass response authorization. This setting is not a client input field
or an authored agent configuration property. Task-mode message deferral remains
separate: a message queued behind an approval keeps waiting for its answer.

## Cancellation and native cleanup

Cancellation before a completed model checkpoint retains framework-applied
approval decisions, consumed answers, safe completed sibling results and
interrupted started calls. A deferred message is preserved once. It does not
merge speculative provider output or let a late old call modify a newer turn.

Framework integrations that must finish cleanup can select the closed
`CompiledToolHandling::Inline` policy with `completion_on_abort_ms` from 1 to
60,000. Ordinary tools keep prompt cancellation; only selected calls hold it
until their completion or deadline. This is native behavior, not a new
`/eve/v1` client execution mode. Older metadata readers reject the selected
policy rather than silently discard it.

Managed session execution writes a private completion record before a selected
executor runs. Normal model calls and compaction summaries remain blocked while
an operation lacks acknowledgement, including after restart or removal of its
mounted tool. Only the exact retained native lease can acknowledge completion;
there is no HTTP acknowledgement-by-ID API. Public streams, model requests and
serialized context do not carry the private journal.

A timeout or unconfirmed cleanup keeps the record pending. A safe failed or
parked turn may checkpoint so an owning cleanup hook can retry and acknowledge
later, but model admission stays blocked. Lost cold resource capabilities stay
unsupported and fail closed; the journal does not transfer ownership or infer
successful cleanup from an empty live registry. Standalone native harnesses
must supply a session-owned journal for selected tools.

## Deferred provider tool results

A provider can call a server tool beside a local tool and return its server result
in the next response. During that continuation, the request ends on the local
tool results. New steering text, delivery context, client context, and catalog
announcements wait for that response. They resume afterward even if the provider
did not return the deferred result. Accepted human answers and their native
receipt evidence are handled immediately; they are not stored as deferred
steering data.

Retry guidance joins system instructions while that result is pending, and
compaction preserves the call/result boundary. Once a new turn or intervening
response makes a deferred result unavailable, the harness repairs the historical
mixed call with an unknown-outcome result. It preserves recorded results and
pending approval ownership, executes no tool, and emits no additional action
settlement. Verify external state before repeating an operation with an unknown
outcome.

## Compaction

The harness keeps a long session from overflowing the model's context window. Before comparing the conversation with `threshold_percent` (`0.9` by default), it adds the estimated fixed envelope of the checkpoint prompt used for compaction. It then summarizes the older turns and keeps going. The prompt asks the compaction model to distinguish completed progress and decisions from remaining work and to retain the constraints, preferences, data, and references needed to continue. When adam compacts again, it passes the previous checkpoint separately and without the transcript's per-message truncation, then replaces it with the updated checkpoint. The summary uses the active turn model unless you override it. Tune when and how it kicks in under [`compaction`](../agent-config.md#compaction) in `agent.rs`:

```rust title="agent/agent.rs"
adam::agent! {
    model: "anthropic/claude-opus-4.8",
    compaction: {
        threshold_percent: 0.75,
    },
}
```

(Compiled version: `docs/snippets/src/concepts/default_harness.rs`, module `compaction_threshold`.)

Before summarizing, adam tries to shorten oversized tool results in older history.
It checks whether that reduction is sufficient using the last provider-reported
input token count plus an estimate of new messages. A smaller character estimate
alone cannot satisfy compaction triggered by a higher provider count. If trimming
cannot free enough space, adam summarizes the older history.

Compaction also preserves the framework's own tool state automatically. It resets read-before-write tracking (so a write afterward re-reads the file whose read evidence was summarized away) and re-injects the active todo list, so the model keeps its task list across the summary. There is no per-tool hook to configure.

Reported usage from a completed in-turn summary counts toward session usage even
if the summary is blank, later validation fails, or cancellation follows. Failed
or unfinished summary calls without a reported result add no estimated spend.
A summary failure preserves the input and ends the turn through the existing
session failure policy; conversation sessions can continue with a new message.

First-class [memory](../memory) participates in a separate lifecycle. adam asks
providers to capture before compaction, excludes attributed recalled records
from the summarizer, keeps their canonical latest values, and recalls again
after the checkpoint.

Clients and channels can also request compaction between turns. Call
`ClientSession::compact()` (`adam-client`), a channel route's compact endpoint, or the
equivalent session-control call for an attached session. The request does not append a
user message; if a turn is running, adam queues it until that turn settles. A successful
manual compaction emits the same `compaction.requested` and `compaction.completed`
events as automatic compaction, followed by `session.waiting`.

To discard model-message history instead of summarizing it, call the corresponding
`clear()` method on any of those handles. Clearing preserves the session identity,
system prompt, configured tools and skills, durable state, limits, and sandbox.
It removes recalled memory records and framework memory bookkeeping, but it
does not delete data from a memory provider's external store.
Its stream boundary is `context.cleared` followed by `session.waiting`.

## What to read next

- [Built-in tools](./built-in-tools.md): review the default and opt-in framework tools and configure the model-facing tool set
- [Execution model and durability](./execution-model-and-durability.md): understand how turns checkpoint and resume
- [Context control](./context-control.md): choose what the model sees and when
- [Memory](../memory): connect scoped, cross-session context to the harness lifecycle
