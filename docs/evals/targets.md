---
title: "Targets"
description: "Point evals at a local dev server or a deployment with the same eval files."
---

An eval target is always an HTTP URL. A hand-written `evals/` package binary spawns a local server by default (`adam_evals::spawn::spawn_target`, given a `SpawnTargetOptions`), while passing `RunOptions.url` runs against an existing server or deployment instead. The same eval files work for both, which is what makes evals usable as end-to-end tests in CI.

The runner polls `/eve/v1/health`, verifies `/eve/v1/info`, and exposes the live target as `t.target()` inside the eval function.

## Target helpers

```rust
#[adam::eval]
async fn heartbeat(t: EvalContext) -> Result<(), EvalAbort> {
    let dispatched = t.target().dispatch_schedule("heartbeat").await?;
    t.target().attach_session(&dispatched.session_ids[0], None).await?;
    t.succeeded();
    t.called_tool("send_report", ToolCallMatchOptions::default());
    Ok(())
}
```

- `t.target().fetch(path, method, body)` performs an authenticated fetch against the target, useful for channel and webhook ingress. See [Authentication](#authentication) for how the runner authenticates.
- `t.target().dispatch_schedule(id)` triggers a schedule through the dev-only schedule route and returns a `ScheduleDispatchResult { schedule_id, session_ids }`. It works only against a target with dev routes enabled (a locally spawned target, or a deployment running in development mode), and returns `Err(EvalAbort)` otherwise.
- `t.target().attach_session(session_id, start_index)` consumes one turn from a session created outside the eval, by a channel or a schedule, so its events feed the run-level assertions. `start_index` skips events before that position, so a session already partway through its stream resumes from where you left off rather than replaying from the start. The attached session stays bound to that exact id, so `session.send_text(...)` and `session.respond(...)` continue it after the turn parks (`session.waiting`).
- `t.target().watch_turn(session_id, start_index)` starts consuming an externally-created turn immediately and returns an `EvalLiveTurn`. Use `wait_for_event(...)` to coordinate with mid-turn work, `cancel()` to request cancellation, and `result()` to consume through the boundary. The live turn's `.session()` is the attached `EvalSession` for follow-up sends after settlement.

Sessions attached this way are full `EvalSession`s: you can keep driving them and assert directly on that session (`session.succeeded()`, `session.called_tool(...)`, both from the `EvalAssertions` trait). Aggregate assertions on `t` continue to read the whole run, including every attached session.

For session creation and message delivery, use the [drive API](./cases.md#the-drive-api). `t.session(options)` creates a session without a first message; call `session.send(...)`/`session.send_text(...)` or `session.start(...)` on the returned handle to use it. `t.send(...)`/`t.send_text(...)` create a new session with its first message. These helpers handle the session protocol, retries, and event collection for the eval.

## Local vs. remote

The one adam-specific wrinkle: eve's local target is its own dev server, `createDevelopmentServer(appRoot, { host, port: 0 })`, running in-process inside the eval runner's own Node process. adam has no equivalent in-process server — an adam agent is a separate compiled binary — so `adam_evals::spawn` builds (when asked, via `SpawnTargetOptions.cargo_package`) and starts that binary's `serve` subcommand as a **child process** on an ephemeral port (`SpawnTargetOptions.port: 0` picks a free one), health-waits it through the `adam-client` health/info routes, and kills it when the returned `SpawnedTarget` is dropped or `shutdown()`'d:

```rust
// Build first, then start it:
let options = SpawnTargetOptions::new(app_root).cargo_package("weather-agent");
// Or start an already-built binary directly:
let options = SpawnTargetOptions::new(app_root).binary(built_binary_path);
```

`SpawnTargetOptions` also carries `serve_args` (defaults to `["serve"]`), `host` (defaults to `127.0.0.1`), extra `env`, and `health_timeout`. The server reads `ADAM_EVALUATION=1` and `ADAM_EVALUATION_RUN_ID` from its environment so application code can detect it is under an eval run, mirroring eve's `EVE_EVALUATION_ENV_FLAG`/`EVE_EVALUATION_RUN_ID_ENV`.

## Authentication

Local targets send no auth: the runner owns the dev server it spawns. For a remote target (`RunOptions.url`), authentication is a placeholder in this workspace today — there is no adam equivalent yet to eve's Vercel-OIDC-credential resolution (`VERCEL_ORG_ID`/`VERCEL_PROJECT_ID`, `.vercel/project.json`, and the Protection Bypass for Automation header), since adam's deploy story is a self-hosted single static binary plus SQLite/Postgres rather than a Vercel deployment. An explicit bearer override, analogous to eve's `EVE_EVAL_AUTH_TOKEN`, is the natural fit once a deploy target exists to authenticate against; until then, treat a remote `--url`-equivalent target as reachable over plain HTTP, or front it with your own auth at the network layer.

`t.target().fetch(path, method, body)` carries whatever credentials the client was constructed with, so channel and webhook ingress you exercise through it authenticates the same way the session protocol does.

## What to read next

- [Running evals](./running.md): `RunOptions.url`/`RunOptions.spawn` and the rest of the runner in practice
- [Schedules](../schedules.md): the surface `dispatch_schedule` drives
