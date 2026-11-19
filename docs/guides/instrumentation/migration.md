---
title: "Migrate Instrumentation"
description: "adam has no legacy single-file instrumentation API to migrate from."
---

eve's version of this page walks a migration from a deprecated single-file `agent/instrumentation.ts`
(with a `setup`/`registerOTel` shape and `experimental.instrumentationProviders` on `agent.ts`) to
the current `agent/instrumentation/` directory-of-files shape.

adam is a fresh port targeting eve's *current* instrumentation API only — there was never an
`agent/instrumentation.rs` single-file predecessor to migrate away from, and adam's `agent!` macro
has no `experimental.instrumentation_providers`-equivalent field to remove. This page intentionally
does not carry over eve's migration-specific content: if you're setting up instrumentation on adam
for the first time, go straight to [Instrumentation](./instrumentation) and [OpenTelemetry](./otel)
— there's nothing to migrate from.

## Rust trace binding

Native callers of `InstrumentationHooks::for_trace` pass the trace context and an
`InstrumentationTraceBindingOptions` value. Use `Default::default()` when no upstream ceiling
exists. To bind forwarded capture limits, pass the ceiling from the resolved session trace
policy:

```rust
let hooks = root.for_trace(
    trace,
    adam_instrumentation::InstrumentationTraceBindingOptions {
        ceiling: forwarded_policy.map(|policy| policy.ceiling),
    },
);
```

These options are native binding input, not new serialized metadata or capture permission.
Runtime-managed instrumentation supplies them automatically; authored instrumentation handlers
keep the same callback shape. An already-bound publisher only narrows its existing directions;
rebinding does not re-evaluate its policies or restore content removed by an earlier binding.

## What to read next

- [Instrumentation](./instrumentation): add lifecycle instrumentation under `agent/instrumentation/`.
- [OpenTelemetry](./otel): configure OTel destinations and exporters.
