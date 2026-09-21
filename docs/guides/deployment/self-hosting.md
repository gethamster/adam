---
title: "Self-Hosting"
description: "Run an adam agent binary with your own process manager, proxy, and durable storage."
---

Self-hosting is not one option among several for adam — it's the only deployment story, by
design. You run the compiled agent binary's `serve` subcommand and choose the infrastructure that
stores workflow state and executes sandbox sessions.

## Build and start the service

Build the agent, then start the generated binary:

```bash
adam build --release
PORT=3000 ./target/release/<bin> serve --bind 0.0.0.0:3000
```

(`crates/adam-cli/src/build.rs` prints the built binary's path; `crates/adam/src/serve.rs`
implements the `serve` subcommand's real flags — confirm the exact `--bind`/`--port`/`PORT`
precedence there, since `adam-cli`'s own `start`/`dev` wrap the same binary rather than
reimplementing it, per [CLI reference](../../reference/cli).)

Run this process under the same process manager or container platform you use for other Rust
services. Configure TLS, scaling, restarts, and log collection in that platform.

## Configure model access and route auth

Set the direct provider's API key environment variable (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`,
...) to use a direct provider helper, or point `adam::models::gateway(base_url, model,
api_key_env)` at any OpenAI-compatible gateway. See [Agents](../../agent-config#set-the-model) for
both forms.

Don't rely on `local_dev()`/`placeholder_auth()` as production authentication. Configure Basic
auth, JWT verification, generic OpenID Connect, or a custom `AuthFn` that your host can validate.
See [Auth & route protection](../auth-and-route-protection).

## Persist workflow state

`adam-workflow`'s default `SqliteStore` persists run state to a database file (check
`crates/adam-workflow/src/` for the exact default path under `.adam/`, and whether it's
configurable via an environment variable or CLI flag). Mount that file's directory on persistent
storage so runs survive process and container replacement.

If `PostgresStore` is available in this workspace (`crates/adam-workflow/src/`), it's the option
for multi-worker deployments; SQLite is a single-process store. Confirm current support before
planning a multi-instance deployment around it — the project plan calls this out as a Phase 7
item, so it may not be wired up yet.

Unlike eve, which layers its own durable engine on top of a separate `@workflow/*` SDK package
(with a pluggable "world" abstraction and its own protocol-version compatibility story), adam owns
its durable engine directly (`adam-workflow`) — there's no separate SDK package to version-match
or "world" package to install.

## Select a sandbox backend

adam's default backend chain is docker → microvm (not yet implemented — see
[Sandbox](../../sandbox)) → shell (a pure-Rust bash interpreter, no container runtime needed). You
can instead select a specific backend explicitly, or a `process` backend (host subprocess in a
scratch directory) for development only (`ADAM_SANDBOX=process` or under `adam dev`). See
[Sandbox](../../sandbox) for backend configuration and selection order.

## Configure proxy routes

Forward the runtime route prefix through your reverse proxy or ingress:

- `/eve/` serves health, sessions, streams, channels, tools, subagents, and — unlike eve, which
  needs a second `/.well-known/workflow/` prefix for its separate Workflow SDK's callback
  webhooks — adam's own callback, connection-callback, task-input, and cron routes all live under
  `/eve/v1/*` too (`crates/adam-host/src/`), since `adam-workflow` is an in-process engine with no
  separate webhook surface to route around. One prefix is enough.

## Run workspace members

An agent workspace (multiple agent crates in one repo) doesn't require any special deploy
handling — each member is its own ordinary cargo binary. Build each from its own directory:

```bash
(cd agents/support && cargo build --release)
(cd agents/research && cargo build --release)
```

Start each built agent in a separate terminal, or configure these commands in your process
manager:

```bash
./agents/support/target/release/support-agent serve --bind 127.0.0.1:3001
./agents/research/target/release/research-agent serve --bind 127.0.0.1:3002
```

For example, this Caddy configuration gives each agent its own origin:

```text
support.example.com {
    reverse_proxy 127.0.0.1:3001
}

research.example.com {
    reverse_proxy 127.0.0.1:3002
}
```

Apply the authentication, persistent storage, and sandbox configuration above to each member. If
agents delegate to one another, configure an explicit remote or workspace subagent transport with
the peer's URL and credentials — see [Subagents](../../subagents/index#remote-and-workspace-subagents)
and [Remote agents](../remote-agents). Ensure callback URLs are reachable from the services that
call them.

### Add a peer frontend

A frontend is another service managed by your host, not by the agent binary's `serve` subcommand.
Build and start it using its own framework's commands, and either mount adam into it directly with
[`adam-axum`](../frontend/overview) (same process) or point it at the agent's URL over the network
and configure [CORS](../../channels/eve#cors) for that deployment.

## Run schedules

`adam-host`'s in-process `croner` scheduler runs alongside the HTTP server inside the same `serve`
process — there's no separate scheduled-task runner to start, unlike eve's Nitro schedule runner
being one of several Nitro subsystems.

## Verify the service

Check the health route after your proxy and authentication configuration are active:

```bash
curl https://your-agent.example.com/eve/v1/health
```

Then send a real turn with the [Client SDK](../client/overview) or `curl` against the deployed
URL.

## Continue configuring production

- [Auth & route protection](../auth-and-route-protection): configure the host's route policy.
- [Instrumentation](../instrumentation/instrumentation): export traces and diagnose runtime failures.
- [Sandbox](../../sandbox): select and secure a sandbox backend.
