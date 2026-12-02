---
title: "CLI Telemetry"
description: "adam collects no CLI telemetry, by design."
---

eve's CLI phones usage data home to Vercel by default (command run, outcome, setup/onboarding
timing, and random session/installation/project identifiers — never prompts, agent files, URLs,
headers, error messages, environment variables, file paths, or file contents), with
`eve telemetry disable`/`EVE_TELEMETRY_DISABLED=1` to opt out and `EVE_TELEMETRY_DEBUG=1` to
inspect the batch before it's sent.

adam has no CLI telemetry collection at all, by design: the project plan drops every Vercel
dependency (self-hosted deploy, no Vercel-hosted service to report to), and `adam-cli` makes no
telemetry network calls and generates no installation or session identifiers. Running `adam`
commands never makes an outbound network request on its own behalf.

For compatibility with scripts written against eve, `adam telemetry status|enable|disable` exist
and record a machine-level preference in `~/.adam/telemetry.json`, so a check gets a truthful
answer. The preference has no other effect, and eve's hidden `flush` command is accepted as a
no-op.

This intentionally departs from a straight port: eve's telemetry pipeline exists to help Vercel
improve a hosted product; adam has no equivalent operator to send data to, and self-hosted tooling
should not phone home by default. If a future adam release adds opt-in usage reporting, it will be
documented here and will default to off.

## Agent-level tracing is a different, unrelated concept

Don't confuse CLI telemetry (this page) with the agent's own observability: `adam-instrumentation`
and `adam-tracing` give an *agent* structured OpenTelemetry traces of its own sessions, turns,
tool calls, and model usage — that's authored per-agent via `agent/instrumentation/<name>.rs` and
is about your agent's runtime behavior, not about the `adam` CLI's own usage. See
[Instrumentation](../guides/instrumentation/instrumentation.md) and
[OpenTelemetry](../guides/instrumentation/otel.md).

## Read next

- [Instrumentation](../guides/instrumentation/instrumentation.md): the agent-level tracing this page
  is not about.
- [CLI reference](./cli.md): the full `adam-cli` command surface.
