---
title: "Sandbox"
description: "The agent's isolated bash environment, including built-in file tools, a seeded /workspace, backends, lifecycle, and network policy."
---

The sandbox is the agent's isolated bash environment: a filesystem rooted at `/workspace` where it can run shell commands, execute scripts, and read or write files without ever touching your app runtime. Every adam agent has exactly one. The default `bash`, `read_file`, and `write_file` tools target it; you can also add the framework's `glob` and `grep` tools or access it from authored code.

A working sandbox exists by default, with nothing to author. adam selects a framework-provided empty `define_sandbox` source for each local agent; `agent/sandbox.rs` replaces that source (there is no separate folder-layout indirection file — see [Seeding `/workspace`](#seeding-workspace) below for how seed files attach). Override it only to add setup, seed files, pick a backend, or lock down the network.

The default sandbox is not a substitute for configuring network policy, credentials, retention, deletion, or other controls your application requires.

## Using the sandbox

The model already has shell and file access through the default tools:

| Tool                       | Does                                |
| ---------------------------| -------------------------------------|
| `bash`                     | run a shell command in the sandbox  |
| `read_file` / `write_file` | read/write files under `/workspace` |

These tools run with `/workspace` as the working directory. Any authored runtime function (a tool, a hook, a model callback) can get a live sandbox handle with `ctx.get_sandbox()`:

```rust title="agent/tools/run_analysis.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RunAnalysisInput {
    /// Python script to run.
    pub script: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RunAnalysisOutput {
    pub stdout: String,
}

/// Run a Python analysis script and return its output.
#[adam::tool]
pub async fn run_analysis(
    input: RunAnalysisInput,
    ctx: &dyn ToolContext,
) -> Result<RunAnalysisOutput, anyhow::Error> {
    let sandbox = ctx
        .get_sandbox()
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    sandbox
        .write_text_file("analysis/run.py", input.script)
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let result = sandbox
        .run(adam::SandboxRunOptions {
            cmd: "python".to_string(),
            args: vec!["analysis/run.py".to_string()],
            ..Default::default()
        })
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    if result.exit_code != 0 {
        anyhow::bail!(
            "Analysis failed (exit {}): {}",
            result.exit_code,
            if result.stderr.is_empty() { &result.stdout } else { &result.stderr }
        );
    }
    Ok(RunAnalysisOutput { stdout: result.stdout })
}
```

`ctx.get_sandbox()` takes no arguments, is async, and only works inside authored runtime execution.

`sandbox.run()` resolves with a `SandboxCommandResult { exit_code, stdout, stderr }` when the process exits, including a nonzero exit. Check `exit_code` before reporting success or using generated files. Return an `Err` from a tool to report a failed operation to the model, and error from `bootstrap` to prevent adam from caching an incomplete setup. The built-in `bash` tool returns all three fields so the model can interpret command results itself.

`/workspace` is one namespace across every backend, so `/workspace/foo` points at the same file whether the backend is Docker, the dev process backend, or the pure-Rust shell backend. When you need to interpolate a path into a generated command, `sandbox.resolve_path("repo/build.py")` anchors a relative path to its absolute `/workspace/repo/build.py` form.

The handle does more than `run` and `write_text_file`. In every method, relative paths resolve from `/workspace` and absolute paths pass through untouched:

| Method                                    | Does                                                                                             |
| -------------------------------------------| ---------------------------------------------------------------------------------------------------|
| `run(options)`                             | run one command, block until it exits, return `SandboxCommandResult { exit_code, stdout, stderr }` |
| `spawn(options)`                           | launch a long-running process (server, watcher) and return a `Box<dyn SandboxProcess>` handle      |
| `read_text_file` / `write_text_file`       | read/write a UTF-8 file; `read_text_file` supports 1-based line ranges                             |
| `read_binary_file` / `write_binary_file`   | read/write raw bytes (images, archives, anything non-text)                                          |
| `read_file` / `write_file`                 | stream a file in/out as bytes                                                                       |
| `remove_path(options)`                     | delete one file or directory; `force` ignores missing paths, `recursive` removes non-empty dirs     |
| `resolve_path(path)`                       | anchor a relative path to its absolute `/workspace/...` form                                         |
| `set_network_policy(policy)`               | change egress policy mid-turn (backend-dependent; see [Network policy](#network-policy))            |

Since `run` blocks until the command exits, use `spawn` when the process should keep running while the agent does other work:

```rust
let sandbox = ctx.get_sandbox().await?;
let server = sandbox
    .spawn(adam::SandboxSpawnOptions {
        cmd: "python".to_string(),
        args: vec!["-m".to_string(), "http.server".to_string(), "8000".to_string()],
        ..Default::default()
    })
    .await?;
// ...do other work against the server...
server.kill().await?;
```

A `Box<dyn SandboxProcess>` exposes `stdout`/`stderr` byte streams, `wait()` (resolves with the exit code), and `kill()` (idempotent).

`sandbox.id()` is a stable per-session identifier that persists across reconnects to the same logical session. Use it as the cache key for per-session state that must outlive individual step executions.

The option types (`SandboxRunOptions`, `SandboxSpawnOptions`, `SandboxReadTextFileOptions`, `SandboxRemovePathOptions`, and so on) are re-exported at the top of the `adam` facade crate, alongside `SandboxSession`, `RuntimeSandboxSession`, and `SandboxProcess`.

## Seeding `/workspace`

Mount authored files into the sandbox at session start by placing them under `agent/sandbox/workspace/`:

```text
agent/
  sandbox.rs                ← optional override (see below)
  sandbox/
    workspace/
      schema.sql              ← lands at /workspace/schema.sql
      scripts/run.sh          ← lands at /workspace/scripts/run.sh
```

Every file under `sandbox/workspace/` mirrors into the sandbox cwd with its structure intact, and adam lists the top-level entries to the model in the prompt automatically. `agent/skills/` files are materialized separately under `$HOME/.agents/skills/`, so `agent/sandbox/workspace/skills/...` is an ordinary workspace subtree when you choose to author one.

## Overriding the sandbox

To add setup, seed files, or pick a backend, author `agent/sandbox.rs` calling `adam_sandbox::define_sandbox`:

```rust title="agent/sandbox.rs"
adam::sandbox!(
    adam_sandbox::define_sandbox(adam_sandbox::DefineSandboxInput {
        description: Some("deny-all by default".to_string()),
        on_session: Some(::std::sync::Arc::new(|ctx: adam::SandboxSessionContext| {
            Box::pin(async move {
                (ctx.use_session)(Some(adam::serde_json::json!({
                    "networkPolicy": "deny-all",
                })))
                .await?;
                Ok(())
            })
        })),
        ..Default::default()
    })
    .expect("valid sandbox definition")
);
```

Omit `backend` and the runtime falls back to [`adam_sandbox::default_backend`](#backends). `on_session`'s context carries a `use_session` callback — eve's `use(opts)` — that returns the live `Arc<dyn SandboxSession>`; call it with a JSON options object (`{ "networkPolicy": ... }`, matching the wire shape of `SandboxNetworkPolicy`) to open or reconfigure the session's sandbox.

### Sharing a parent's sandbox

Pass an owned `DefineSandboxInput` to `define_sandbox` to give an agent or subagent an independent sandbox (the form above). Use `adam_sandbox::define_inherited_sandbox` to opt a declared subagent into sharing its parent's live sandbox instead:

```rust title="agent/subagents/reviewer/sandbox.rs"
adam::sandbox!(adam_sandbox::define_inherited_sandbox(::std::sync::Arc::new(
    |ctx: adam::SandboxParentDefinitionContext| {
        Box::pin(async move {
            ctx.parent
                .map(|reference| reference.sandbox)
                .ok_or_else(|| "reviewer must run as a child".into())
        })
    }
)));
```

The parent and child then see the same files, processes, `/workspace`, and sandbox home. Nested children that also select the parent's sandbox keep using the same owning sandbox rather than creating another one. The owning sandbox's `bootstrap` and `on_session` hooks remain authoritative; the child cannot add its own sandbox hooks or backend configuration.

An inheriting child must not declare managed files under its own `sandbox/workspace/` or `skills/` directories. adam rejects that configuration before execution. Remove the child resources when the shared workspace is sufficient, or give the child its own sandbox when it needs independently seeded files or skills.

The built-in `agent` self-delegation path continues to share the root agent's sandbox automatically.

## Backends

The backend decides where the sandbox runs. Per the project's plan (decision 10), adam does not carry over eve's hosted Vercel Sandbox or the microsandbox VM backend — those require a platform adam doesn't target. Instead adam ships local backends that register themselves into an availability-aware selection chain:

| Backend    | Runs the sandbox                                                                                          |
| ---------- | ------------------------------------------------------------------------------------------------------------ |
| `docker`   | locally in a Docker container, via the `bollard` client talking to the Docker daemon.                       |
| `microvm`  | a lightweight local VM backend — designed in the plan, **not yet built** (no `adam-sandbox-microvm` crate exists in this workspace as of this writing; re-verify).                        |
| `shell`    | locally in a pure-Rust bash interpreter (`brush-shell`'s core plus a POSIX builtin surface adam supplies) over a virtual, in-memory filesystem — no daemon, no real binaries, no network isolation. adam's dependency-free fallback, the counterpart to eve's `just-bash`. |
| `process`  | a host subprocess jailed to a scratch directory under `.adam/sandbox/<appRoot>/sessions/<sessionKey>`, with `cap-std`-enforced path jailing. Selected only via `ADAM_SANDBOX=process` or automatically under `adam dev`; a deliberately lower-trust fallback, not a production sandbox. |

With `backend` omitted, `adam_sandbox::default_backend` resolves in priority order: **docker (100) → microvm (90) → shell (10)** among whichever concrete backend crates are actually linked into the binary and report themselves available; `process` is excluded from that normal chain entirely and is used only when forced (`ADAM_SANDBOX=process`) or as a last resort under `adam dev` when nothing else is available. `ADAM_SANDBOX=<name>` forces a specific registered backend regardless of availability ranking, and fails loudly if that backend's crate isn't linked in.

On the process backend, command execution runs via `tokio::process` with the child's environment scrubbed to an explicit allow-list plus your overrides. On Docker, containers run against the `adam-sandbox-base` image over the Docker daemon. Consult each backend crate's own configuration for image, environment, and pull-policy options (`adam-sandbox-docker`, `adam-sandbox-shell`, `adam-sandbox-process`) — they are real, substantial crates, not stubs, but their authored-facing option types are still settling; read the crate source directly rather than relying on secondhand field names here.

## Lifecycle

There are two hooks, scoped differently:

- **`bootstrap`** is template-scoped and runs once when the template is built. Put reusable setup here that every later session inherits, such as installing dependencies or seeding files. If external inputs affect what bootstrap produces, set a `revalidation_key` closure so adam knows when to rebuild the template (authored sandbox source and seed contents are already tracked for you). A `revalidation_key` is only valid paired with `bootstrap` — `adam_sandbox::define_sandbox` returns an error otherwise.
- **`on_session`** is durable-session-scoped and runs once per session (and again if a sandbox definition change replaces the session's sandbox). Put per-session setup here, including network policy and one-time markers. Its context carries the active session's info and the `use_session` callback described above.

If you require a network policy or other configuration for every session, configure it in `on_session`; do not rely on bootstrap-only configuration.

Sessions are persistent. Authored runtime callbacks can stop compute sooner through the handle returned by `ctx.get_sandbox()`:

```rust
let sandbox = ctx.get_sandbox().await?;
sandbox.stop().await?;
```

Treat the stop as the end of sandbox work in the current callback; on the next callback, `ctx.get_sandbox()` reopens the same session state. No separate reconnect step is needed.

### Delete a sandbox

Permanently delete the current session sandbox from an authored runtime callback:

```rust
let sandbox = ctx.get_sandbox().await?;
sandbox.delete(Default::default()).await?;
```

adam stops compute first, deletes the physical sandbox and its disposable backend state, and clears the saved reconnect state. It preserves reusable template state that contains `bootstrap` and seeded workspace files.

The durable adam session remains active. The next call to `ctx.get_sandbox()` provisions a fresh workspace from the current sandbox definition and runs `on_session` again. Files and other workspace changes from the deleted sandbox are not restored.

When the adam server stops, no sandbox compute outlives it — `adam dev`/`adam start` stop the sandboxes they started on shutdown. Session state persists across the stop; the next server start reattaches each durable session from its stopped container or filesystem state where the backend supports it.

## Network policy

Egress rules go in `on_session`'s options, or are changed mid-turn with `sandbox.set_network_policy(...)`. There are two forms today:

```rust
adam::SandboxNetworkPolicy::ALLOW_ALL; // default
adam::SandboxNetworkPolicy::DENY_ALL;  // block all egress

adam::SandboxNetworkPolicy::Allow {
    allow: ::std::collections::BTreeMap::from([
        ("github.com".to_string(), vec![adam::DomainRule::default()]),
    ]),
};
```

Default egress is allow-all. For non-public, sensitive, regulated, or production workloads, configure deny-all or an explicit allow-list before running untrusted tools or handling sensitive data.

**Where adam's network policy currently differs from eve's.** eve's domain-level allow-lists and per-domain credential brokering (a `transform` that injects a header at the firewall so a secret never enters the sandbox process) work on the Vercel and microsandbox backends, while eve's Docker backend only distinguishes allow-all from deny-all, and just-bash rejects `set_network_policy` outright. adam's plan (decision 10) closes that gap by giving *every* local backend a shared TLS-terminating egress proxy crate, `adam-sandbox-egress` — it implements the CA/certificate-resolver machinery and a policy evaluator for exactly this per-domain allow/deny-and-transform shape, so the eventual behavior is domain-level policy and credential brokering everywhere, not just on hosted backends. As of this snapshot, `adam-sandbox-egress` exists as a real, substantial crate but is **not yet wired into** `adam-sandbox-docker` or `adam-sandbox-shell` — re-check `crates/adam-sandbox-docker/src` and `crates/adam-sandbox-shell/src` for `adam_sandbox_egress` usage before relying on domain-level enforcement; until that wiring lands, treat Docker and shell as allow-all/deny-all only, same as eve's Docker backend today.

## Credential brokering

Once `adam-sandbox-egress` is wired into the local backends, the plan is to keep eve's shape: a network policy's per-domain `transform` injects credentials at the firewall, so a header can authenticate egress to a host while the secret stays out of the sandbox process entirely — `DomainRule { transform: Some(vec![HeaderTransform { headers }]) }` per domain, exactly the type shape shown in [Network policy](#network-policy) above with a `transform` populated. Until the wiring lands, do not depend on this for production secret hygiene on the Docker or shell backends.

## What to read next

- [Subagents](./subagents): each subagent gets its own sandbox, independent of its parent, unless it explicitly inherits one.
- [Tools](./tools.md): authored tools run in the app runtime (full process environment); only sandbox tools run in the sandbox.
- [Security model](./concepts/security-model.md): the app-runtime/sandbox trust boundary in full.
