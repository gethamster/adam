---
title: "Default Harness"
description: "How adam manages model context and compaction during an agent turn."
---

The default harness is adam's built-in agent loop. It manages model calls, compaction, and tool execution. Review the model-facing defaults and available opt-ins in [Built-in tools](./built-in-tools). To see how turns checkpoint and resume, read [Execution model and durability](./execution-model-and-durability).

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

## Compaction

The harness keeps a long session from overflowing the model's context window. Before comparing the conversation with `threshold_percent` (`0.9` by default), it adds the estimated fixed envelope of the checkpoint prompt used for compaction. It then summarizes the older turns and keeps going. The prompt asks the compaction model to distinguish completed progress and decisions from remaining work and to retain the constraints, preferences, data, and references needed to continue. When adam compacts again, it passes the previous checkpoint separately and without the transcript's per-message truncation, then replaces it with the updated checkpoint. The summary uses the active turn model unless you override it. Tune when and how it kicks in under [`compaction`](../agent-config#compaction) in `agent.rs`:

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

- [Built-in tools](./built-in-tools): review the default and opt-in framework tools and configure the model-facing tool set
- [Execution model and durability](./execution-model-and-durability): understand how turns checkpoint and resume
- [Context control](./context-control): choose what the model sees and when
- [Memory](../memory): connect scoped, cross-session context to the harness lifecycle
