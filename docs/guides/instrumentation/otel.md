---
title: "OpenTelemetry"
description: "Configure the process-wide OpenTelemetry pipeline and per-destination export policies."
---

`adam-tracing` (`crates/adam-tracing/src/otel_declaration.rs`) is the OpenTelemetry authoring
surface for `agent/instrumentation/`. Two halves, because OpenTelemetry has two: `otel(options)`
is the settings a process can only hold one of; an `otel_integration(name, options)` declaration is
a destination, of which there may be as many as there are files.

## Process-wide settings

Export `otel(OtelOptions { .. })` from `agent/instrumentation/otel.rs`. Omitting the file is the
common case: adam registers the pipeline for whatever destinations are declared beside it, and
this only names what those destinations share:

```rust title="agent/instrumentation/otel.rs"
use adam_tracing::otel_declaration::{OtelOptions, otel};

adam::export!(otel(OtelOptions {
    function_id: Some("support-agent".to_string()),
    trace_channel_requests: true,
    trace_policy: None,     // process-wide trace/content decision — see Instrumentation
    resource: Default::default(),
    sampler: None,
}));
```

`function_id` sets the function identifier attached to telemetry spans (`ai.telemetry.functionId`),
defaulting to the agent name. `trace_channel_requests` emits an adam-owned HTTP `SERVER` span
around each channel request. `resource` merges extra resource attributes into adam's own (which
already carries the service name). `sampler` is head sampling — `AlwaysOn`, `AlwaysOff`,
`TraceIdRatio(f64)`, or `ParentBased(Box<Sampler>)` — and is global: it decides whether a span is
created at all, thinning both adam's own local trace store and every integration's exporters. To
thin one backend only, filter in that destination's export policy instead.

## Destinations

Export one `otel_integration(name, OtelIntegrationOptions { .. })` per destination:

```rust title="agent/instrumentation/honeycomb.rs"
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

adam::export!(otel_integration("honeycomb", OtelIntegrationOptions {
    export_policy: vec![/* SpanExportPolicy entries — redact/inputs/outputs per span */],
    span_processors: vec![/* an OTLP HTTP/proto exporter's SpanProcessor, wrapped in an Arc */],
    metric_readers_reserved: 0,
    runtime_context: None,
}));
```

The export policy wraps every processor in that destination, including ones you supplied: they are
this destination, and nothing beneath the policy sees what it removes. This folds together eve's
separate `otelIntegration()`/`managedOtelIntegration()` constructors into one, since adam has no
managed backend of its own that would need the distinct "managed" body eve's version has.

The destination policy preserves whatever content restriction it declares even if the shared
process-wide policy in `otel()` is widened later. Add another file for each additional
destination; adam combines them into one pipeline.

### What's intentionally not ported

Per `crates/adam-tracing/src/otel_declaration.rs`'s own doc comments:

- eve's `instrumentations: readonly Instrumentation[]` (Node.js auto-instrumentation patches for
  HTTP/DNS/fs) has no Rust equivalent and is intentionally omitted — there's no Node module system
  to patch.
- `metricReaders` is deferred: `metric_readers_reserved` is a reserved field, but the meter
  provider wiring to actually use it isn't implemented yet.

## Add runtime context

A destination's `runtime_context` callback contributes fields merged into telemetry spans for each
model call — which agent, session, and turn a call belongs to
(`InstrumentationRuntimeContextInput { agent_name, session_id, turn_id }`). It's synchronous: the
harness collects from every destination before the model call, matching eve's
`events["step.started"]` contribution point folded into the destination declaration itself rather
than a separate lifecycle-event file.

## Local trace store

adam records local traces under `.adam/traces/v1/` (mirroring eve's `.eve/traces/`) regardless of
whether an OTel destination is configured — see [Terminal UI](../dev-tui.md#logs-and-traces) for
viewing them (once wired into `adam dev`) and [CLI reference](../../reference/cli.md) for the
retention environment variables' adam equivalents, which should be confirmed against
`adam-tracing`'s local store module before relying on eve's exact `EVE_TRACES*` variable names.

## What to read next

- [Instrumentation](./instrumentation.md): lifecycle event handlers and the trace-policy content model.
- [Migrate instrumentation](./migration.md): why there's nothing to migrate from on adam.
- [Security model](../../concepts/security-model.md): the trust-boundary context this content policy protects.
