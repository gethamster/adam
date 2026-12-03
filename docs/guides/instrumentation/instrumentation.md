---
title: "Instrumentation"
description: "Configure lifecycle instrumentation, handle runtime events, and control the content each destination receives."
---

Add lifecycle instrumentation as files under `agent/instrumentation/`. Each file handles adam
runtime events independently (`adam-instrumentation`, `crates/adam-instrumentation/src/lifecycle.rs`'s
`InstrumentationEvent`/`InstrumentationEventKind` — a real, substantial port of eve's event union).
Configure trace exporters and shared span settings with the
[built-in OpenTelemetry APIs](./otel.md).

## Add instrumentation

The filename identifies the instrumentation slot. A lifecycle-event file's `__adam_default()` must
produce `Export::Instrumentation` via `adam::instrumentation!(..)`, which wraps
`adam_instrumentation::provider::define_instrumentation(InstrumentationProviderDefinition { .. })`
— or `adam::disable_instrumentation!()` to turn a slot off:

```text
agent/instrumentation/
  audit.rs  # lifecycle instrumentation
```

```rust title="agent/instrumentation/audit.rs"
use std::collections::HashMap;
use adam_instrumentation::lifecycle::{InstrumentationEventKind, InstrumentationProviderDefinition};

adam::instrumentation!(InstrumentationProviderDefinition {
    name: "audit".to_string(),
    state_namespace: None,
    trace_policy: None,
    events: {
        let mut events = HashMap::new();
        // Record action timing and identity without receiving tool arguments or results —
        // confirm the exact handler closure signature and `ctx.state` accessor against
        // `crates/adam-instrumentation/src/lifecycle.rs`'s `InstrumentationEventHandler` type
        // before relying on this shape verbatim; it's illustrative, not compile-checked.
        events.insert(InstrumentationEventKind::StepAttemptStarted, /* handler */ todo!());
        events
    },
    flush: None,
    shutdown: None,
});
```

`InstrumentationProviderDefinition`'s `state_namespace` field is JSON storage scoped to this file
and operation, corresponding to eve's `ctx.state`; it survives durable suspension and is released
after the terminal event.

## Control inputs and outputs

Each provider's `trace_policy` (`Option<TraceCapturePolicy>`) decides whether that provider
receives a trace and which input/output directions it may capture. A dropped trace sends no
events to that provider. An explicit `TracePolicyDecision::Emit` selects its directions;
without a policy, the audience/environment default applies:

| Environment | Audience | Content |
| --- | --- | --- |
| Development | Any | Inputs and outputs |
| Preview or production | `public` | Inputs and outputs |
| Preview or production | `private` or `unknown` | Metadata only |

A forwarded trace content ceiling narrows every provider's own decision in each direction.
A downstream policy cannot restore input or output capture declined by an earlier hop.
Declining both directions still permits metadata events when the provider admits the trace.
Without a forwarded ceiling, an explicit authored content policy keeps its existing behavior,
including private content opt-in. OpenTelemetry's process policy and live-delivery audience
rules remain separate local restrictions.

When a native session resumes, its accepted capture ceiling also bounds retained trace state
and live tool spans. Declined arguments, results, and error details are removed before reuse or
export, while operation and span identities stay stable. A later broader handoff cannot restore
a capture direction already declined for that session. Other sessions retain their own policies.

The same directional ceiling applies to default runtime-context capture without OpenTelemetry.
Capture restrictions affect instrumentation only: actual model prompts, tool arguments/results,
provider usage, and durable conversation history keep their normal behavior. A ceiling never
enables OpenTelemetry or grants a local provider more capture than its policy permits.

Inputs include model prompts, tool arguments, channel input, and user responses. Outputs include
model responses, tool results, requests for user input, model provider metadata, and error
details. Content the policy excludes is unavailable to the handler — this is enforced by
`without_instrumentation_content` stripping the event before your handler ever sees it, not a
convention your handler has to honor itself.

The channel assigns the audience once when it creates the session. It controls content capture,
not access. See [Audience](../../channels/overview.md#audience) for how the channel derives
`public`, `private`, and `unknown`.

## Redact fields

Lifecycle events are immutable snapshots. Copy the fields you need into a destination-specific
payload and redact that copy before sending it — the same pattern as eve, unchanged conceptually.
Prefer excluding an entire content direction (via `trace_policy`) when the destination does not
need it at all; use field-level redaction only when the destination needs part of that content.

## Lifecycle events

Instrumentation can handle session, channel delivery, step-attempt, model-call, memory-operation,
and input-request events (`InstrumentationEventKind`, see the full list in
`crates/adam-instrumentation/src/lifecycle.rs`). Start and terminal events share an idempotency
key, which can serve as a destination row ID.

Native Session model keys include the Workflow run, step and attempt identity, so a durable
retry opens a distinct model lifecycle. If a public stream write cuts a started model before
its completion is accepted, the native cut path publishes `model.call.abandoned` under the
original model key before `step.attempt.failed` closes the failed step, including when retries
exhaust. Verified retry metadata prevents settling that key again. The replacement model
has its own key and normal completion. A paid provider Finish retains its observed usage;
it does not establish that the model completion was published.

Verify the exact event-kind names against that enum before porting eve-specific event-name
references (`action.*`/`tool.call.*`) verbatim — adam's naming (`step.attempt.*`, `model.call.*`,
`memory.operation.*`, and so on) tracks the same lifecycle but the exact vocabulary should be
double-checked rather than assumed identical to eve's.

Handlers from different files run concurrently and are failure-isolated (adam-instrumentation's
`Dispatcher`, `crates/adam-instrumentation/src/dispatch.rs`). Do not depend on execution order. Use
`flush` to drain buffered records and `shutdown` to release resources.

## What to read next

- [Migrate instrumentation](./migration.md): background on the eve migration this page's structure descends from.
- [OpenTelemetry](./otel.md): configure OTel destinations and managed exports.
- [Terminal UI](../dev-tui.md): inspect local traces (once wired into `adam dev`).
- [Hooks](../hooks.md): react to runtime events outside the instrumentation lifecycle.
