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

## What to read next

- [Instrumentation](./instrumentation): add lifecycle instrumentation under `agent/instrumentation/`.
- [OpenTelemetry](./otel): configure OTel destinations and exporters.
