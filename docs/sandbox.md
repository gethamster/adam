---
title: "Sandbox"
description: "The agent's isolated bash environment, including built-in file tools, a seeded /workspace, backends, lifecycle, and network policy."
---

The sandbox is the agent's isolated bash environment: a filesystem rooted at `/workspace` where it can run shell commands, execute scripts, and read or write files without ever touching your app runtime. Every adam agent has exactly one. The default `bash`, `read_file`, and `write_file` tools target it; you can also add the framework's `glob` and `grep` tools or access it from authored code.

The framework provides a default sandbox definition, with nothing to author. adam selects an empty `define_sandbox` source for each local agent; `agent/sandbox.rs` replaces that source (there is no separate folder-layout indirection file — see [Seeding `/workspace`](#seeding-workspace) below for how seed files attach). A live sandbox requires an available backend. Override the definition only to add setup, seed files, pick a backend, or lock down the network.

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

Captured stdout and stderr share a 64 MiB byte budget. Exceeding it returns an explicit error and triggers process cleanup; a cleanup failure is also reported. Use `spawn` and consume its byte streams for larger output. Native file streams have no command-capture limit.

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
| `shell`    | a persistent Rust Bash interpreter (`brush-shell`'s core plus Adam's builtins) in an OS-confined worker over a real workspace directory. It runs no native programs and has no external network access. It requires the host and helper setup below. |
| `process`  | a host subprocess jailed to a scratch directory under `.adam/sandbox/<appRoot>/sessions/<sessionKey>`, with `cap-std`-enforced path jailing. Selected only via `ADAM_SANDBOX=process` or automatically under `adam dev`; a deliberately lower-trust fallback, not a production sandbox. |

With `backend` omitted, `adam_sandbox::default_backend` resolves in priority order: **docker (100) → microvm (90) → shell (10)** among whichever concrete backend crates are actually linked into the binary and report themselves available; `process` is excluded from that normal chain entirely and is used only when forced (`ADAM_SANDBOX=process`) or as a last resort under `adam dev` when nothing else is available. `ADAM_SANDBOX=<name>` forces a specific registered backend regardless of availability ranking. Forcing `shell` does not bypass its confinement checks: startup fails if its crate, trusted worker or required OS capability is unavailable.

Published Adam builds target Linux and macOS on x86_64 and ARM64. The shell worker requires user, mount, network and IPC namespaces plus seccomp on Linux, or the system Seatbelt launcher (`sandbox-exec`) on macOS. An outer container or sandbox may prohibit these operations. Availability is verified by starting a confined worker, and failure never falls back to execution in the host process. Other platforms have no qualified shell worker or unconfined fallback; this is not a claim of Windows or other-Unix execution support.

The official CLI and standard Adam entry points dispatch their worker before normal application startup. A custom embedding must call `adam_sandbox::try_run_worker` at the start of `main` and exit when it returns a worker status, or install the matching `adam-shell-worker` beside its executable or select it with `ADAM_SHELL_WORKER`. Build that helper with `cargo build -p adam-sandbox-shell --bin adam-shell-worker`. The helper must be outside the writable workspace, owned by the host user or root, and installed in directories that other users cannot replace. Ambient `PATH` is not searched for worker code.

Successful shell commands retain cwd, variables, aliases and functions in the worker. Timeout, cancellation and stop terminate that worker; its handle rejects later commands, while workspace files remain available for a subsequent session. Bare background jobs belong to their originating command and finish before that command completes. They do not continue across requests. On macOS, a regular file's `test -x` result reflects Seatbelt's execution denial even when its stored mode retains executable bits.

On the process backend, command execution runs via `tokio::process` with the child's environment scrubbed to an explicit allow-list plus your overrides. Network policies are enforced per command with the host's own sandboxing; see [Network policy on the process backend](#network-policy-on-the-process-backend).

On Docker, containers run over the Docker daemon from the `adam-sandbox-base` image (build it with `docker build -t adam-sandbox-base:latest sandbox/`) unless you pick another one. SDK processes running as the same host user serialize opens for the same daemon and session key through initialization. They reuse the existing workspace and its original image and environment; changing the requested template does not replace a container already found by that key. Existing credential ownership and restore checks still apply. Select the Docker backend with options from `agent/sandbox.rs` through `adam_sandbox_docker::docker(...)`, the counterpart of eve's `docker(opts)`:

```rust
backend: Some(adam::SandboxBackendSource::Value(adam_sandbox_docker::docker(
    adam_sandbox_docker::DockerSandboxCreateOptions {
        image: Some("ghcr.io/acme/agent-tools:1.4".to_string()),
        env: Some([("TZ".to_string(), "UTC".to_string())].into()),
        pull_policy: Some(adam_sandbox_docker::DockerSandboxPullPolicy::IfNotPresent),
        network_policy: Some(adam::SandboxNetworkPolicy::DENY_ALL),
        workspace_volume: false,
        shared_state_directory: None,
    },
))),
```

| Option           | Default                  | Does                                                                                              |
| ---------------- | ------------------------ | ------------------------------------------------------------------------------------------------- |
| `image`          | `adam-sandbox-base:latest` | base image for templates and sessions; it must provide `bash` (framework setup creates `/workspace`) |
| `env`            | none                     | environment baked into every container the backend creates                                         |
| `pull_policy`    | `IfNotPresent`           | `IfNotPresent` pulls a missing image, `Always` pulls before every template build, `Never` fails when it is missing. The local `adam-sandbox-base` image is never pulled |
| `network_policy` | allow-all                | the policy new containers start with; a domain allow-list is enforced as described in [Network policy](#network-policy) |
| `workspace_volume` | `false` | creates an owned named workspace volume for provider-isolated credential commands; source ownership stays with the creating backend instance unless a shared state directory is selected |
| `shared_state_directory` | none | explicit same-host shared Docker authority; requires `workspace_volume: true` and an existing operator-owned canonical private directory with mode `0700` |

With `workspace_volume: true`, an eligible numeric non-root image can open a provider-owned credential command session with separate process/network namespaces and private control storage. The immutable authored image supplies its tools; the model sandbox supplies only the shared workspace. Isolated bootstrap and cleanup use absolute trusted programs with shell startup and loader hooks disabled, including inherited image environment settings. Parent policy changes reach existing credential children, and ephemeral credential overlays are excluded from captured base state.

Opt-in sources remain bound to their creating backend generation for their entire lifetime. Another SDK instance or restarted process cannot reopen, change policy, stop, or delete them. Keep `workspace_volume: false` for sessions that require cross-instance reconnection. Existing containers are never migrated. The optional Git tools remain guarded until their command and cancellation boundaries are qualified.

For independent SDK processes on the same Linux or macOS host, `shared_state_directory: Some(path)` selects one operator trust domain. Every participating process must use that same canonical private directory and Docker daemon. Keep it outside every sandbox mount; it is native provider state, not application or model workspace data. Its identity is bound to the host and daemon. The provider refuses unknown/unrecorded sources, changed resource generations and unproven routes; selecting a directory cannot adopt an existing ordinary sandbox.

The private records retain current base policy, exact resource generations and workspace fences. They never retain leased overlay rules, credentials, placeholders or workflow completion authority. Shared mode rejects base header transforms. Domain restrictions remain enforced, and leased credential overlays remain in live proxy memory. The existing isolated-command control volume holds the common Git lease lock. A new lease verifies that actual lock owner, positively revokes a stale predecessor's exact relay and then installs its own overlay. After revocation, an older worker can use only the provider's closed native lock-release controls. New ordinary commands and file operations are refused, as are credential installation and workspace mutation. Revoking the relay terminates its network path; it does not undo previously admitted local processes or effects.

Source policy changes revoke foreign credential routes rather than silently leaving their previous policy active. Revoked workers remain local cleanup resources until their exact handles close. Shared source stop/delete requires every credential child to close first. A workspace mutation is refused while any other possible writer remains; its native pause generation fences all other participating SDKs' source commands, child creation, credential installation and lifecycle changes. Unknown cleanup preserves the fence and fails closed. Operator state corruption, unavailable state storage, source/pause uncertainty and host/daemon identity changes require reconciliation; the provider never takes over by trusting captured policy or a matching label alone. Default isolated sources retain their original ownership behavior.

Template-affecting options are hashed into the template image name, so changing them builds a fresh template. The host-only shared state directory does not alter template contents. Commands run under a small wrapper that records the process id, so `kill()` and an aborted run stop the whole process tree inside the container, not just the local `docker exec` client. Template images are tracked with per-app usage markers under `.adam/cache/sandbox/docker/templates/`; `DockerBackend::prune_templates` (or `adam_sandbox_docker::prune_docker_sandbox_templates`) removes templates outside the five most recently used and not used in the last 15 minutes, keeping any that a container still uses.

The shell and process backends keep their templates as directories (`.adam/sandbox/shell/templates/` and `.adam/sandbox/templates/`). As in eve's just-bash backend, a template is built in a `<name>.<unique>.tmp` sibling and renamed into place, so a failed build never leaves a half-built template behind, and reusing a template marks it as used. `adam dev` prunes both directories in the background at startup with the same rule as Docker (the five most recently used and anything used in the last 15 minutes survive), and removes leftover `.tmp` builds older than 15 minutes (`adam_sandbox::local_template_prune::prune_local_template_directories`).

adam prewarms every node's sandbox template when the server boots, in the background. A session that reaches a node before its template is ready builds that template on first use; the two paths share a cross-process lock, so a template is never built twice.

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

### Terminal session cleanup

Session completion, expiration and failure attempt state-only cleanup of the owning
sandbox. Borrowed parent sandboxes are skipped. Without captured sandbox state,
an explicitly retained provider may resolve an initialized resource by the current
runtime session key. Shared Docker requires its existing private creation authority
and exact owner; lookup never creates a binding from public labels. Default and
factory backend selections do not authorize this lookup. Cleanup runs after the
existing terminal notifications, including when a
notification fails, so their journaled operation positions remain stable on replay.
Cleanup failure preserves the original terminal result or error. The native workflow run,
outer and embedded session checkpoint IDs, and serialized session context must
name the same owner before any lookup or cleanup step is admitted. Missing or
conflicting identity cannot delete a resource or commit a cleared checkpoint.

The initial implementation supports an explicitly selected Docker backend with
existing shared authority and recorded workspace/control creation generations.
It uses the captured physical target and private provider proof without creating,
starting or warming compute, or running `on_session`. It never enables shared
mode implicitly or selects a replacement default backend.

A completed cleanup record remains until the cleanup result is acknowledged and
the cleared sandbox checkpoint is saved. A separate step then retires that exact
proof. Ordinary step retries and unfinished-run replay can continue partial
cleanup. If retries are exhausted, the unresolved target is reported and the
session may finish; completed workflow histories are not reopened automatically.
Lookup resolution is journaled before cleanup, so replay after proof retirement
uses the original immutable target. Native qualification covers an independent SDK
process initializing the resource before any parent checkpoint, followed by real
terminal finalization and post-ACK workflow park/replay. The workflow store in that
check is in memory; operating-system restart of the workflow is not established.
Live runtime keys hash the full owner session ID within the provider application
namespace, independently of template content, node/source identity and generator
version. Prepared template keys still change with their content. Checkpointed
resource keys from previous derivation remain pinned to the same matching owner
and backend, preserving the existing physical resource and initialization state.
Changing the backend selects its new namespace; a foreign or empty checkpoint
identity does not authorize reattachment. Historical resources created before
this derivation change without any checkpoint are not discovered by guessing old
keys.

Nonshared restart cleanup, legacy resources without creation generations,
already-missing resources without private cleanup proof, and stale checkpoints
after explicit deletion remain unsupported. Custom backends must implement
`SandboxBackend::cleanup_terminal` and `acknowledge_terminal_cleanup`; their default
implementations report unsupported cleanup and never fall back to ordinary create.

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

**Where adam's network policy differs from eve's.** eve enforces domain-level allow-lists and per-domain credential brokering (a `transform` that injects a header at the firewall, so a secret never enters the sandbox process) only on the Vercel and microsandbox backends. eve's Docker backend rejects a domain-level policy, and just-bash rejects `set_network_policy` outright. adam's plan (decision 10) gives the local backends a shared TLS-terminating egress proxy, `adam-sandbox-egress`, instead.

On **Docker** that proxy is wired in. When a session's policy is an allow-list, adam moves the container onto its own internal Docker network, which has no route out. The only other container on that network is a small relay, and the relay only forwards to a per-session egress proxy running in the adam process. The proxy checks every request against the policy:

- Listed hosts are reachable over HTTP and HTTPS. HTTPS is re-encrypted with a per-backend CA, which adam installs at `/etc/adam-egress/ca.pem`.
- Every other host gets `403`.
- A process that ignores the injected `HTTP_PROXY`/`HTTPS_PROXY` variables has no route anywhere.

The relay authenticates to the proxy with a per-session random token, so other containers on the host cannot use a session's proxy. Switching back to allow-all or deny-all removes the relay and the network. A stopped session is parked on the deny network. It gets its proxy back when it reopens: the active allow-list is saved in the session's reconnect state.

Match a host by its exact name, or use the `"*"` key as a catch-all rule. An empty allow-list denies everything.

The **shell** backend runs no real binaries and has no network access, so there is nothing to route. Like eve's just-bash backend, it rejects `set_network_policy`.

### Network policy on the process backend

eve has no host-process backend; its only in-process local backend, just-bash, rejects network policies. adam's process backend runs real host binaries, so it enforces the policy with the operating system where it can. Where it cannot, it fails closed.

| Policy     | macOS                                                               | Linux                                          | Other hosts |
| ---------- | ------------------------------------------------------------------- | ---------------------------------------------- | ----------- |
| allow-all  | unrestricted                                                        | unrestricted                                   | unrestricted |
| deny-all   | each command runs under a `sandbox-exec` profile that denies all IP traffic | each command runs in an empty network namespace (`unshare --user --map-current-user --net`) | refused |
| allow-list | a per-session egress proxy on loopback, and a `sandbox-exec` profile that lets the command reach only that proxy port | refused | refused |

How the macOS allow-list works:

- The proxy is the same `adam-sandbox-egress` proxy the Docker backend uses. It returns `403` for any host not on the list, over HTTP and at `CONNECT` for HTTPS, and applies per-domain `transform` headers.
- Commands get `HTTP_PROXY`/`HTTPS_PROXY` (with an empty `NO_PROXY`), plus `SSL_CERT_FILE`, `CURL_CA_BUNDLE`, `REQUESTS_CA_BUNDLE`, `GIT_SSL_CAINFO` and `NODE_EXTRA_CA_CERTS`. These point at the session's CA bundle under `.adam/sandbox/egress/`, outside `/workspace`.
- The proxy listens on a host loopback port, which any local process could connect to. So it requires HTTP Basic proxy credentials, a per-session random password carried in the proxy URL, and answers `407` without them. The credentials are stripped before a request goes upstream.
- A command that ignores the proxy variables cannot connect anywhere else. The profile also blocks the `mDNSResponder` socket, so DNS lookups cannot be used to leak data.
- Unix-domain sockets otherwise stay open for local IPC.

Refused means the policy cannot be enforced on this host. `set_network_policy` returns an error that says so. The policy is still recorded, and every later command in the session fails with the same error until the policy changes to one the host can enforce. A session reopened with a recorded policy is treated the same way. Linux cannot enforce an allow-list for these reasons:

- An empty network namespace cannot reach a proxy on the host's loopback. Bridging the two needs a relay inside the namespace, such as `slirp4netns`, `pasta` or `socat`.
- seccomp cannot inspect the address a `connect(2)` call targets. It can only block IP sockets outright, which the namespace already does.

**Best-effort mode.** To run a refused policy anyway, opt in with `ADAM_SANDBOX_NETWORK_BEST_EFFORT=1`, or build the backend with `ProcessBackend::new().with_best_effort_network(true)`. The command then runs with the proxy variables only. Clients that honour `HTTP(S)_PROXY` are held to the policy, and anything that ignores them is not. A deny-all in this mode is a proxy that denies every host. Best-effort mode never weakens a policy the host can enforce.

Other limits:

- `sandbox-exec` is deprecated by Apple but still shipped. If adam itself already runs inside a macOS sandbox that forbids nesting, each command fails rather than running unconfined.
- The policy lives in the adam process. `stop` and server shutdown stop the session's proxy, and the next command restarts it.
- The active policy is saved in the session's reconnect state (`networkPolicy`), so a reopened session gets it back.

## Credential brokering

A network policy's per-domain `transform` injects credentials at the proxy, so a header can authenticate egress to a host while the secret stays out of the sandbox process entirely. Configure it per domain as `DomainRule { transform: Some(vec![HeaderTransform { headers }]) }`, the type shape shown in [Network policy](#network-policy) above with a `transform` populated. This works on the Docker backend, and on the process backend wherever an allow-list runs through the proxy. The header is added only to requests that pass through the proxy, so it applies only to allow-listed hosts. In process-backend best-effort mode, a client that bypasses the proxy also bypasses the injection. The shell backend has no network access at all.

## What to read next

- [Subagents](./subagents): each subagent gets its own sandbox, independent of its parent, unless it explicitly inherits one.
- [Tools](./tools/overview.md): authored tools run in the app runtime (full process environment); only sandbox tools run in the sandbox.
- [Security model](./concepts/security-model.md): the app-runtime/sandbox trust boundary in full.
