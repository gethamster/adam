---
title: "Your First Agent"
description: "Scaffold the analytics assistant, give it an analyst persona, run it, and ask a question."
---

This tutorial constructs one app end to end: a data analytics assistant. You ask in natural
language, and over eight steps it learns to query sample data, run analysis in a sandbox,
remember your team's metric definitions, and refuse to exceed your query budget without asking.

Step 1 gets it talking. In Step 3 you create a small local dataset that you use throughout the
tutorial. You can complete the tutorial without a warehouse. [Connect a warehouse](./connect-a-warehouse.md)
is an optional follow-up once your agent works.

## Prerequisites

- Rust (stable, matching `rust-toolchain.toml`) and Cargo.
- A working model credential, configured through [Getting Started](../getting-started.md). Keep the
  model and credential you already tested there.

If you have not run adam before, complete [Getting Started](../getting-started.md) first. Without a
credential, "Run the agent" below fails when the runtime tries to reach the model.

## Scaffold the agent

```bash
adam init analytics-assistant
cd analytics-assistant
```

The command writes the starter agent (including `agent/channels/eve.rs` if you want to override
the default HTTP channel — most projects don't need to). `init` creates the
`analytics-assistant/` directory, so `cd` into it before running further commands. adam has no
deploy tooling to invoke here (see [Deployment](../guides/deployment/overview.md)); `init` is
non-interactive and doesn't offer to start a dev server the way eve's does.

## Keep your configured model

`agent/agent.rs` holds the model and config. Use the same model and credentials that worked in
Getting Started. The tutorial does not require switching providers.

## Give it an analyst persona

`agent/instructions.md` is the always-on system prompt. Replace the starter text with a standing
identity for a data analyst:

```md
You are a senior data analyst. You answer questions about the team's data.

- Prefer exact numbers to hand-waving. If you can compute it, compute it.
- State the assumptions behind any number you report (date range, filters, grain).
- Use the tools available to you rather than guessing. If you cannot answer from
  the data, say so plainly.
```

Instructions are identity and standing rules. On-demand procedures belong in skills (Step 6), and
actions belong in tools (Step 3). See [Instructions](../instructions.md).

## Run the agent

```bash
adam build --release
./target/release/analytics-assistant serve
```

adam has no interactive dev TUI wired up yet (see [Terminal UI](../guides/dev-tui.md)), so for now,
send your first question with the [Client SDK](../guides/client/overview.md) or `curl`:

```bash
curl -X POST http://127.0.0.1:3000/eve/v1/session \
  -H 'content-type: application/json' \
  -d '{"message":"What'\''s a good way to measure week-over-week retention?"}'
```

You get a reply that follows the analyst persona. It can't see your data yet (that comes in Step
3). First, a look at what happened under the hood.

→ Next: [How it runs](./how-it-runs.md)

Learn more: [Getting Started](../getting-started.md) · [Instructions](../instructions.md)
