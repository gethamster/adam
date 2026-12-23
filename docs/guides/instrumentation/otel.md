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
around each channel request. `resource` merges extra resource attributes into adam's own, and its
`service.name` replaces the agent name as the default service name. `sampler` is head sampling —
`AlwaysOn`, `AlwaysOff`, `TraceIdRatio(f64)`, or `ParentBased(Box<Sampler>)` — and is global: it
decides whether a span is created at all, thinning both adam's own local trace store and every
integration's exporters. To thin one backend only, filter in that destination's export policy
instead.

## Send traces to an OTLP backend

The agent needs the `adam-tracing` crate from the same source as its `adam` dependency. Copy the
`adam` line in `Cargo.toml` and change the name:

```toml title="Cargo.toml"
[dependencies]
adam = { git = "https://github.com/gethamster/adam", tag = "v<version>" }
adam-tracing = { git = "https://github.com/gethamster/adam", tag = "v<version>" }
```

Then declare the destination. `endpoint` is the full traces URL, used as it is:

```rust title="agent/instrumentation/otlp.rs"
use adam_tracing::exporters::{OtlpSettings, otlp_integration};

adam::export!(otlp_integration("otlp", OtlpSettings {
    service_name: Some("support-agent".into()),
    endpoint: Some("https://otlp.example.com/v1/traces".into()),
    headers: vec![("authorization".into(), "Bearer <token>".into())],
}));
```

To choose the destination when the agent starts, read your own variables in the same file:

```rust title="agent/instrumentation/otlp.rs"
use adam_tracing::exporters::{OtlpSettings, otlp_integration};

fn otlp() -> adam::Export {
    let var = |name: &str| std::env::var(name).ok();
    otlp_integration("otlp", OtlpSettings {
        service_name: var("OTEL_SERVICE_NAME"),
        endpoint: var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .filter(|base| !base.trim().is_empty())
            .map(|base| format!("{}/v1/traces", base.trim().trim_end_matches('/'))),
        headers: var("OTLP_TOKEN")
            .map(|token| ("authorization".to_string(), format!("Bearer {token}")))
            .into_iter()
            .collect(),
    })
}

adam::export!(otlp());
```

Build once, then set the variables and start. A new destination needs a restart, not a build:

```bash
adam build --release
export OTEL_EXPORTER_OTLP_ENDPOINT=https://otlp.example.com
export OTLP_TOKEN=<token>
adam start --release --no-build
```

- **Service name:** `service_name`, then the `service.name` of `otel()`, then the agent name.
- **No endpoint:** nothing is sent. An endpoint or header that cannot be used is logged as an
  error, and the agent starts without this destination.
- **Content:** prompts, answers, tool arguments and tool results are always removed. Tool names,
  model ids, token counts, and the ids of the session, turn and user are sent.
- **Variables:** adam reads no `OTEL_*` variable for its traces, so one has an effect only where
  your file reads it, as above. Proxy variables such as `HTTPS_PROXY` have no effect either, so the
  agent needs a direct route to the backend. `SSL_CERT_FILE` and `SSL_CERT_DIR` do change which
  servers the exporter trusts.
- **Transport:** OTLP over HTTP with protobuf. Use the backend's HTTP port (usually 4318), not its
  gRPC port.
- **Known limits:** a batch that fails is logged and not sent again, also after a 429 or 503. A
  request holds up to 512 spans and has no limit in bytes. Spans are sent every 5 seconds. When a
  session ends and when the agent stops, it waits up to 3 seconds for the rest. Spans that are not
  sent when the agent stops are lost.

## Destinations

`otlp_integration` is a ready-made destination. For your own span processor or export policy,
export one `otel_integration(name, OtelIntegrationOptions { .. })` per destination:

```rust title="agent/instrumentation/collector.rs"
use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn collector() -> adam::Export {
    let processor = otlp_http_proto_span_processor("http://localhost:4318/v1/traces", []);
    otel_integration(
        "collector",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: processor.into_iter().collect(),
            ..Default::default()
        },
    )
}

adam::export!(collector());
```

**Without an `export_policy`, a destination made with `otel_integration` receives content.** In
development, and on channels with a public audience, spans then carry prompts, tool arguments and
tool results. Keep `redact_content_export_policy()` unless the backend may store them.

As above, a URL or header that cannot be used is logged, and the agent starts without sending.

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
