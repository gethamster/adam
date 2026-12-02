---
title: "CLI"
description: "Reference for every adam CLI command: init, set, info, build, start, dev, invoke, logs, traces, link, deploy, eval, channels, extension, registry, integration, and telemetry — plus the compiled agent binary's own subcommands."
---

adam has two command layers, because adam has no bundler hiding the distinction the way eve's
Nitro host does:

1. **`adam`** (the `adam-cli` crate): development-time tooling — scaffolding, building,
   inspecting, running, evaluating, and deploying your agent crate. It shells out to `cargo` and
   to your agent's own built binary.
2. **The compiled agent binary itself** (what `adam build` produces — e.g.
   `target/release/my-agent`): its own small subcommand set, from `adam::main!()`
   (`crates/adam/src/entry.rs`). This is what actually serves `/eve/v1/*`.

Relevant `adam` commands run from the application root or any directory beneath it; `--cwd DIR`
is a global flag that overrides directory inference. Running `adam` with no command runs
`adam dev` inside an adam project, and `adam init` otherwise.

## Commands

| Command | Description |
| --- | --- |
| `adam` | Initialize the current directory, or start development when it is already an adam project |
| `adam init [target]` | Create a new agent, or add an agent to an existing crate |
| `adam info` | Print the resolved application: discovered capabilities, routes, artifact paths, and diagnostics |
| `adam build` | Build the agent binary and freeze its compiled manifest |
| `adam start` | Build the agent and serve it in the foreground |
| `adam dev` | Start the local dev server (file watcher, hot rebuild) and open the terminal UI |
| `adam dev <url>` | Connect the UI to an existing server URL instead of booting a local server |
| `adam invoke [prompt]` | Run one turn without a terminal UI and print a resumable JSON result |
| `adam acp [url]` | Serve the local application or an existing server URL as an ACP v1 agent over stdio |
| `adam logs [logid]` / `adam logs ls` | Print or list `adam dev` diagnostic logs |
| `adam traces [trace]` / `adam traces ls` | Show or list locally captured agent traces |
| `adam link` | Link the directory to a Docker, systemd, Fly.io or SSH deploy target |
| `adam deploy` | Deploy the agent to the linked target (links first if needed) |
| `adam eval` | Run evals against the local app or a remote target |
| `adam channels list` | List user-authored channels |
| `adam extension init [target]` / `adam extension build` | Create or build an extension crate |
| `adam set` | Change the root agent's model and reasoning effort |
| `adam add <item>` | Install an item from the official or a configured registry |
| `adam registry <command>` | Add registry mappings and list, search, or show catalog items |
| `adam integration setup <kind>` / `adam integration list` | Run or list built-in integration setup flows |
| `adam telemetry <command>` | Show, enable, or disable the CLI telemetry preference |

## `adam init`

```bash
adam init [target] [--model <provider/model-id>] [--reasoning <effort>] [--name <name>] [--adam-path <dir>] [--channel-web] [-n] [-y]
adam init --non-interactive --answer 'init-target="subdirectory"' --answer 'init-target-name="my-agent"'
```

Creates a new agent crate or adds an agent to an existing crate. Always installs dependencies
(`cargo fetch`). New projects also initialize Git.

| Target | What happens |
| --- | --- |
| `adam init my-agent` | Creates an agent crate in `my-agent/` |
| `adam init` or `adam init .` in an empty directory | Creates an agent crate in the current directory |
| `adam init` or `adam init .` in a non-empty directory with no `Cargo.toml` | Asks whether to use the directory anyway or create a named subdirectory; refuses when non-interactive unless `--answer` supplies the choice |
| `adam init` or `adam init .` in an existing crate | Adds `agent/` plus missing dependencies. Requires `Cargo.toml` and no existing `agent/` files |
| `adam init path/to/crate` | Adds an agent to the existing crate at `path/to/crate` |
| Any target that is already an adam project | Refuses, and tells you to run `adam dev` from that directory instead |

`--channel-web` (eve's `--channel-web-nextjs`) also scaffolds the Web Chat client crate under
`web/`; it is refused when adding an agent to an existing crate (run `adam integration setup web`
afterwards instead).

Use `-n` or `--non-interactive` to finish initialization without opening the terminal UI,
even in an interactive terminal. Dependency installation and new-project Git initialization still run.
Answer init's questions with `--non-interactive` and repeatable
`--answer key=<JSON value>`. Values are JSON, so quote strings. The keys are `init-target`
(`"subdirectory"` or `"current-directory"`) and `init-target-name` (the subdirectory name);
any other key is refused. An answer that fails validation, or a required question left
unanswered, prints a `blocked` NDJSON event naming the question on stderr and exits 2. eve's
`init` has no `--answer`; this is an adam addition.

A target counts as an existing adam project when it is itself an agent root, when it has a
project marker (`Cargo.toml` or `adam.toml`) plus an `agent/` agent root, or when it has a
`Cargo.toml` plus an `agents/<name>/` workspace entry. Directories holding only environment
metadata (`.git`, `.gitignore`, `.vscode`, `.idea`, `.DS_Store`, and similar) count as empty.

For an existing crate, adam never overwrites files the crate owns. It writes `build.rs` only when
there is none, leaves `src/main.rs` alone, and prints any wiring still needed as `Next:` lines.
It reports `Created …`, `Added dependencies: …`, and `Updated …` lines and warns when it had to
raise `rust-version`. It does not initialize Git. If `cargo fetch` fails, the agent files stay in
place: resolve the cargo error and run `cargo fetch` in the crate; do not rerun `adam init`.

For a fresh project, a failed scaffold or install is cleaned up: a directory `adam init` created
is removed, and a directory that already existed is restored to its original entries. The error
shows the tail of cargo's output and the command to retry. A Git failure is reported as a warning;
if only the initial commit failed, the repository and staged files are kept.

After scaffolding in an interactive terminal, adam opens the terminal UI directly (`adam dev`,
with `--onboard` for a fresh project). Non-interactive runs (`-n`, `--non-interactive`,
`--yes`, or no terminal) print next steps and return. Coding-agent invocations (detected from
environment markers such as
`CLAUDECODE`, `CODEX_SANDBOX`, or `CURSOR_AGENT`) print a ready summary and the dev handoff
instructions instead.

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--model <model>` | string | `openai/gpt-5.6-luna-fast` | Set the root agent's model. |
| `--reasoning <effort>` | enum | provider default | `none`, `minimal`, `low`, `medium`, `high`, or `xhigh`. `provider-default` leaves the field unauthored. |
| `--name <name>` | string | target directory name | Package name. |
| `--adam-path <dir>` | string (env `ADAM_LOCAL_PATH`) | none | Use path dependencies on a local adam checkout instead of the git dependencies pinned to this CLI's release tag, for fresh and existing crates. |
| `-n`, `--non-interactive` | flag | off | Initialize and install dependencies without starting development. |
| `-y`, `--yes` | flag | off | Skip interactive prompts; refuse instead of guessing where a prompt is required. |

eve's `--channel-web-nextjs` has no adam counterpart; add a web channel with `adam add` instead.

## `adam extension`

Commands for reusable [extension](../extensions.md) crates. An extension declares its authoring and
distribution roots in `Cargo.toml`:

```toml
[package.metadata.adam.extension]
source = "extension"
dist = "dist/extension"
```

### `adam extension init`

```bash
adam extension init [target]
```

Creates a new extension crate in `target` (or the current directory) and prints next steps
instead of starting `adam dev`.

### `adam extension build`

```bash
adam extension build
```

Mirrors the discoverable source tree into the configured dist root and writes the compatibility
manifest (`dist/extension/_manifest.json`) that consuming agents read at build time. Cargo
compiles the Rust itself; there is no transpilation step.

## Set model settings

Change the root agent's model and reasoning effort without opening the dev TUI:

```bash
adam set --model openai/gpt-5.6-sol --reasoning high
```

Pass either flag by itself to change one setting. When you pass both, adam writes them to
`agent/agent.rs` in one source edit. `--reasoning` accepts `provider-default`, `none`, `minimal`,
`low`, `medium`, `high`, or `xhigh`; `provider-default` removes the authored `reasoning` field.

The command uses the same model ID validation and source editor (`adam-source-change`) as
`/model` in the local dev TUI. It does not configure model credentials. `--model` cannot rewrite a
model defined with `adam::dynamic!`, an environment lookup, or another computed expression; change
those models in `agent.rs`.

## Registry items

```bash
adam add channel/slack
adam add extension/agent-browser --overwrite
adam add channel/slack --skip-install
adam registry add @acme=https://example.com/r/{name}.json
adam registry list [--registry <source>] [--json]
adam registry search browser [--registry <source>] [--limit <n>] [--json]
adam registry view @acme/my-extension [--json]
adam integration list [--json]
adam integration setup slack [--non-interactive --answer 'key=<JSON value>' ...] [--force] [-y]
```

`adam add` installs a registry item (relative addresses use the official adam registry): it checks
the item's adam-version requirement, adds its crate dependencies to `Cargo.toml`, writes its files
transactionally (`--overwrite` replaces existing ones), and lists any setup flows the item
declares. Run those with `adam integration setup <kind>`; `/add` in the terminal UI runs them for
you. `--skip-setup` installs without listing the declared setup, and `--skip-install` lists it again
without reinstalling the files. `--non-interactive`, `--answer key=<JSON value>` (which requires
`--non-interactive`) and `-y` are accepted for eve compatibility; adam does not yet run a registry
item's declared setup commands itself. `adam registry add` (alias `add-mapping`) records a namespace
mapping in `Cargo.toml`; `adam registry view` (alias `show`) prints one item's manifest; `--limit`
accepts 1 to 100.
`adam integration setup <kind>` runs a built-in setup flow directly; with `--non-interactive`,
supply answers with repeatable `--answer key=<JSON value>` (`mode="portable"`,
`enabled=true`, `events=["issues","pull_request"]`). A bare string is refused: quote it. `-y`
takes each question's detected or recommended value; `--force` alone overwrites files the setup
already wrote. A non-interactive run prints one NDJSON event: `completed` on stdout, or on stderr a
`blocked` event (exit 2) naming the question to answer (`input_required`, with an
`invalid_answer` issue when a supplied answer failed validation) or the missing prerequisite
(`prerequisite_required`). Do not put secrets in command-line answers; secret questions read their
environment variable instead.

The managed channel setups (`discord`, `teams`, `github`, `linq` and `photon` managed, and `slack`
managed) end with an authorize step where eve provisions a Vercel Connect connector. adam
validates the credentials against the provider where eve does (Discord's bot token, a Linq partner
token, a Photon project), then stores them in the agent's encrypted vault (`.adam/oauth.db`, keyed
by `ADAM_OAUTH_SECRET` or the generated `.adam/oauth.secret`). For an immutable application
package, set `ADAM_OAUTH_STATE_DIR` to an absolute private directory outside the application tree.
The deployment stores `oauth.db` and `oauth.secret` there, reusing the same encryption key on
restart. The directory must have no group/other permissions and must not traverse symlinks;
relative paths, application-tree paths, and symlinked database/key files are rejected. Unset
retains the existing `.adam/` location; changing the setting does not migrate existing credentials. The generated
`agent/channels/<provider>.rs` reads each value with
`adam::channels::credential("<provider>").value("<ENV_VAR>")`, which falls back to the environment
variable of the same name, so a deployment without the vault can set `DISCORD_BOT_TOKEN` and
similar variables directly. `ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION=1` skips every provider call
the setup makes with the credentials. It exists for tests and offline runs with fake credentials.

## `adam info`

```bash
adam info [--json] [--no-build]
```

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--json` | flag | off | Output as JSON |
| `--no-build` | flag | off | Skip `cargo build` and use the existing binary and artifacts |

Run this first when something behaves unexpectedly. It confirms a file was discovered, lists the
active surface from the compiled manifest (`.adam/compile/compiled-agent-manifest.json`), and
surfaces discovery diagnostics, all faster than booting the dev server.

## `adam build`

```bash
adam build [--release]
```

Runs `cargo build` for the agent crate, then freezes the compiled manifest (the binary's own
`adam-compile`) and prints the built executable's path and the compiled manifest's path.

## `adam start`

```bash
adam start [--release] [--host <host>] [--port <port>] [--bind <host:port>] [--no-build] [--no-schedules]
```

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--release` | flag | off | Build with the release profile |
| `--host <host>` | string | loopback | Host interface to bind |
| `--port <port>` | number | `$PORT`, then 3000 | Port to listen on |
| `--bind <host:port>` | string | none | Bind address; overrides `--host` and `--port` |
| `--no-build` | flag | off | Skip `cargo build` and freezing the compiled manifest; run the already-built binary as-is |

Builds the agent, then replaces itself with the built binary's own `serve` subcommand (on Unix, so `SIGTERM` reaches the server and drains it).

## `adam dev`

```bash
adam dev [options]
adam dev https://your-agent.example.com
```

Without a URL, `adam dev` builds the agent and supervises it: a public reverse proxy in front of
the current worker, a file watcher whose debounced batches are classified as unchanged, runtime,
or structural changes, and — for structural changes — a candidate worker that is built,
health-checked, and swapped in before the old one drains. Worker and supervisor output goes to
`.adam/logs/`. Pass a bare URL and the UI connects to that server instead of booting a local one
(same as `--url`), which lets you smoke-test a deployment.

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--host <host>` | string | all interfaces | Host interface to bind |
| `--port <port>` | number | `$PORT`, then 2000 | Port to listen on |
| `-u, --url <url>` | string | none | Connect to an existing server URL instead of starting one |
| `-H, --header <header>` | string | none | Request header for a URL target, in `Name: value` form; repeat for multiple headers |
| `--no-ui` | flag | UI on | Start the server without an interactive UI |
| `--name <name>` | string | package name | Title shown in the terminal UI |
| `--input <text>` | string | none | Pre-fill the prompt input |
| `--tools <mode>` | enum | `auto-collapsed` | Tool-call rendering: `full` \| `collapsed` \| `auto-collapsed` \| `hidden` |
| `--reasoning <mode>` | enum | `auto-collapsed` | Reasoning rendering: `full` \| `collapsed` \| `auto-collapsed` \| `hidden` |
| `--subagents <mode>` | enum | `full` | Subagent-section rendering: `full` \| `collapsed` \| `auto-collapsed` \| `hidden` |
| `--connection-auth <mode>` | enum | `full` | Connection-authorization rendering: `full` \| `collapsed` \| `auto-collapsed` \| `hidden` |
| `--assistant-response-stats <mode>` | enum | `tokensPerSecond` | Assistant header statistic: `tokens` \| `tokensPerSecond` |
| `--context-size <tokens>` | number | none | Model context window size, shown as a usage percentage |
| `--logs <mode>` | enum | `stderr` | Server/agent logs to show: `all` \| `stderr` \| `sandbox` \| `none` |

A fresh `adam init` opens the UI with the hidden `--onboard` flag, which reuses an available model
connection or opens `/login`. Use `/model` to change models and settings, and `/add` to install an
addition. See [Terminal UI](../guides/dev-tui.md) for commands, keys, and credentials.

For a URL target protected by HTTP Basic auth, put the credentials in the URL; for bearer tokens or
custom schemes, pass explicit headers with `-H`:

```bash
adam dev https://user:pass@your-agent.example.com
adam dev https://your-agent.example.com -H 'Authorization: Bearer your_token_here'
```

`adam acp [url] [-H <header>...]` reserves stdin and stdout for newline-delimited JSON-RPC and
sends diagnostics to stderr. Without a URL, it supervises a local development server for the life
of the connection; with a URL, it bridges ACP to that server's HTTP API. See
[Agent Client Protocol (ACP)](../protocols/acp.md).

### `adam invoke`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `[prompt]` | string | none | Prompt, follow-up, or answer to a pending input |
| `-u, --url <url>` | string | local | Invoke an existing server |
| `-H, --header <header>` | string | none | Request header for a URL target; repeatable |
| `--resume` | flag | off | Read a previous resumable result from stdin |
| `--json-schema` | flag | off | Print the result JSON Schema and exit |

Use `adam invoke` to submit a turn without opening the TUI. It emits JSON after the invocation
completes or reaches a blocking input or authorization event.

```bash
adam invoke "Summarize station telemetry"
result=$(adam invoke "Deploy the application")
printf '%s' "$result" | adam invoke --resume "approve"
adam invoke --json-schema
```

`--resume` reads a complete previous result from stdin. Supply text for a `ready` follow-up or a
pending input; a `running` or `authorization-required` result is resumed without text; a `failed`
result cannot be resumed. Paused invocations (`input-required`, `authorization-required`) exit `3`.
eve's `--scope` (a Vercel team) has no adam counterpart.

## `adam logs`

```bash
adam logs            # print the most recent diagnostic log
adam logs ls         # list logs, most recent first (--json for machine-readable output)
adam logs <logid>    # print a specific log
adam logs --dump     # prepend the log's environment dump
adam logs --events   # interleave session events from the local workflow store
```

Each `adam dev` process writes diagnostic logs under `.adam/logs/`: the supervisor's transaction
log and every worker generation's stdout/stderr, regardless of what the transcript shows.

## `adam traces`

```bash
adam traces ls              # list traces, most recent first
adam traces ls --json       # machine-readable trace summaries
adam traces                 # show the most recent span tree
adam traces <trace>         # show one span tree
adam traces --verbose       # expand every span with all attributes and events
adam traces --json          # dump the full trace as JSON
```

Reads the local trace segments under `.adam/traces/v1`, so `adam dev` need not be running. See
[OpenTelemetry](../guides/instrumentation/otel.md) for capture and retention settings.

## `adam link`

```bash
adam link [--target docker|systemd|fly|ssh]
adam link --non-interactive --target <kind> --project <name> [--answer 'key=<JSON value>' ...]
```

Links the current directory to a self-hosted deploy target by writing `adam.toml [deploy]`. adam
has no Vercel dependency: eve's Vercel project becomes a named deployment on one of the built-in
targets (Docker, systemd, Fly.io, SSH). Interactively, `adam link` runs the same target and
deployment pickers as onboarding; an already-linked directory first shows its current link.

Without a terminal, pass `--non-interactive` with `--project <name>` (eve's
`--project <name-or-id>`) and `--target` (optional once the directory is linked). The target's
link questions take `--answer` values or their recommended defaults: `deploy.docker.image`,
`deploy.docker.port`, `deploy.systemd.unit`/`.path`/`.user`, `deploy.fly.app`/`deploy.fly.region`,
`deploy.ssh.host`/`deploy.ssh.path`. Unknown keys are refused, and a required question with no
answer (the SSH host) prints a `blocked` NDJSON event and exits 2. eve's `--team` has no adam
equivalent. `adam link` refuses outside an agent and on one member of an `agents/` workspace (link
from the workspace root), and without a terminal it refuses unless `--non-interactive` is set.
See [Deployment](../guides/deployment/overview.md).

## `adam deploy`

```bash
adam deploy
adam deploy --non-interactive --yes
```

Deploys the agent to the linked target, linking first when needed. Both targets build the release
binary locally, then hand off to the platform tool (`docker build`, `systemctl`) rather than
starting a system service on your behalf. For CI or an agent, pass `--non-interactive --yes`;
`--yes` explicitly confirms the deployment, and an unlinked directory is refused before any
effect.

## `adam eval`

```bash
adam eval [evalId...] [--url <url>] [options]
```

Builds the sibling `evals/` package and runs all discovered evals when no eval ids are given; ids
match exactly or by directory prefix (`adam eval weather` runs everything under `evals/weather/`).
Exits `0` when every eval passed its checks, `1` when any eval failed (a failed check, an execution
error, or a `--strict` threshold miss), and `2` on configuration errors.

Without `--url`, the eval runner starts its own local server on a free port. Each target owns
`.adam/eval-servers/<run id>/`: its execution journal, compiled runtime artifacts, local traces
and process ownership record stay separate from an active `adam dev` session for the same app.
The authored application and its credential root remain unchanged. The runner sets
`ADAM_DEV_STATE_DIR` for this development-only storage override; normal servers without the
override and production servers retain their existing paths.

Normal teardown waits for the child process and its process group to stop before removing that
target's state. An uncertain shutdown retains the directory and reports the cleanup failure.
A later local eval may reclaim fully recorded abandoned state only when its runner, child and
process group are gone. Live processes, incomplete startup records and unknown ownership are
preserved. `--url` connects to the supplied target without allocating local server state.

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--url <url>` | string | none | Remote agent URL (skip local host startup) |
| `--tag <tag>` | string | none | Run only evals carrying a tag (repeatable) |
| `--exclude-tag <tag>` | string | none | Skip evals carrying a tag (repeatable) |
| `--strict` | flag | off | Below-threshold scores also fail the exit code |
| `--list` | flag | off | Print evals selected by the tag filters, without running them |
| `--timeout <ms>` | number | none | Per-eval timeout in milliseconds |
| `--max-concurrency <n>` | number | 8 | Max concurrent eval executions |
| `--json` | flag | off | Output results as JSON |
| `--junit <path>` | string | none | Write JUnit XML results to a file |
| `--skip-report` | flag | off | Skip eval-defined reporters (e.g. Braintrust) |
| `--verbose` | flag | off | Stream per-eval logs and workflow run IDs to stdout |

See [Evals](../evals/overview.md) for authoring evals.

## `adam channels list`

```bash
adam channels list [--json]
```

Lists the user-authored channels under `agent/channels/`: a flat `<name>.rs` module, or a `<name>/`
folder with a `connection.rs`. The framework-supplied default `eve` channel is not listed. `--json`
prints `{ "channels": [...] }`; with none, it prints a hint to run `adam add <channel>`.

## `adam telemetry`

```bash
adam telemetry status|enable|disable
```

Records a machine-level preference in `~/.adam/telemetry.json`. adam ships no analytics backend,
so nothing is sent either way; see [CLI telemetry](./telemetry.md).

## The compiled agent binary's own subcommands

Every agent binary built with `adam::main!()` accepts these (`crates/adam/src/entry.rs`):

```text
<agent-binary> serve [--dev] [--port N] [--host HOST] [--bind HOST:PORT] [--app-root DIR]
<agent-binary> adam-worker
<agent-binary> adam-compile [START_PATH]
<agent-binary> adam-info
<agent-binary> adam-invoke MESSAGE
```

| Subcommand | What it does |
| --- | --- |
| `serve [--dev]` | Stands up the full HTTP deployment: compiled artifacts, durable store, session runtime, worker, cron. `--dev`/`--development` marks the process as a development server (the framework `channels/eve` auth defaults trust a synthetic `local-dev` principal only in this mode). `--host` (default loopback) and `--port` (default `$PORT`, then 3000) set the listen address in either order, and `--bind HOST:PORT` overrides both (`ADAM_BIND` is the environment form); `--cwd`/`--app-root` sets the app root. |
| `adam-worker` | Runs the durable worker with no HTTP listener. |
| `adam-compile [START_PATH]` | Writes the compiled manifest under `.adam/compile/` (defaults to the agent's own root when `START_PATH` is omitted) and prints its path. See [Project Structure](../concepts/project-structure.md) for the two-tier model. |
| `adam-info` | Prints every linked slot (`logical_path`, export kind, source path) and every embedded resource (markdown, skill packages, workspace files), one line per entry. |
| `adam-invoke MESSAGE` | Runs one session in-process against `MESSAGE` and prints its NDJSON stream, without starting a server. |

`adam start` builds your agent, then runs the built binary's `serve` subcommand with your flags
translated through; `adam dev` runs `serve --dev` workers behind its supervisor.

## Recommended loop

1. Edit files under `agent/`.
2. `adam info` to confirm discovery or read diagnostics.
3. `adam dev` while iterating locally.
4. `adam build --release` before shipping.
5. `adam start --release` to smoke-test the built output locally.

## What to read next

- [Agent Files](./agent-files.md): what `adam info` discovers.
- [Reference: Rust API](./rust-api.md): the macros these commands compile.
- [Deployment](../guides/deployment/overview.md): `adam build`, `adam start`, and `adam deploy` in production.
