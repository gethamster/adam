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
for the first time, go straight to [Instrumentation](./instrumentation.md) and [OpenTelemetry](./otel.md)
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

## Abandoned native models

`InstrumentationEvent::ModelCallAbandoned` and `InstrumentationEventKind::ModelCallAbandoned`
add the instrumentation-only `model.call.abandoned` terminal. Its payload contains the original
scope and idempotency key, with no invented result, error or usage. Add the new arm to exhaustive
Rust matches and update instrumentation decoders before consuming the new tag. Existing event
payloads and supported `/eve/v1` Session/client events keep their shapes; provider handler maps
remain opt-in. Step failures continue to use the existing `StepAttemptFailed` event.

Native Session attempt IDs now qualify model keys by the actual Workflow step and attempt.
Direct Harness callers retain their existing identity behavior. Verified legacy private usage
receipts remain readable and retain their paid totals; their absent model lifecycle metadata
is unknown, so adam does not invent historical abandoned models from those receipts.

## OTLP export without variables

This applies to versions after 0.1.30.

- **Removed** from `adam_tracing::exporters`: `OtlpExporterPreset`, `otlp_preset`, `datadog_preset`,
  `braintrust_preset` and `build_otlp_span_exporter`. Use `otlp_integration`, or
  `otlp_http_proto_span_processor` for your own destination. See
  [OpenTelemetry](./otel.md#send-traces-to-an-otlp-backend).
- **New error type:** `otlp_http_proto_span_processor` returns `OtlpConfigError` in its `Result`. A
  URL or header that cannot be used is logged and sends nothing; it does not return an error.
- **No longer built as literals:** `OtelIntegration` and `OtelPipeline`. Use `otel_integration` and
  `collect_otel_pipeline`.
- **Variables:** `OTEL_*` variables no longer change adam's traces, and the exporter no longer uses
  `HTTP_PROXY`, `HTTPS_PROXY` or `ALL_PROXY`. Read a variable in your own instrumentation file if
  you want it to count. The OpenTelemetry SDK still reads its sampler, span limit and `OTEL_BSP_*`
  variables, but adam replaces the values. `SSL_CERT_FILE` and `SSL_CERT_DIR` still change which
  servers the exporter trusts.
- **Service name:** exported spans now carry `service.name`: the one from `OtlpSettings`, then the
  one from `otel()`, then the agent name. Before, they carried none, so a backend that showed them
  under a name of its own, such as `unknown_service`, now shows this one.

## What to read next

- [Instrumentation](./instrumentation.md): add lifecycle instrumentation under `agent/instrumentation/`.
- [OpenTelemetry](./otel.md): configure OTel destinations and exporters.
