---
title: "CLI"
description: "Reference for the adam-cli development commands and the compiled agent binary's own subcommands."
---

adam splits eve's single `eve` CLI into two layers, because adam has no bundler hiding the
distinction the way eve's Nitro host does:

1. **`adam-cli`** (the `adam` binary you install): development-time tooling — scaffolding,
   building, inspecting, and running your agent crate. It shells out to `cargo` and to your
   agent's own built binary.
2. **The compiled agent binary itself** (what `adam build`/`adam start`/`adam dev` produce and
   run — e.g. `target/release/my-agent`): its own small subcommand set, from `adam::main!()`
   (`crates/adam/src/entry.rs`). This is what actually serves `/eve/v1/*`.

`adam-cli` commands run from the application root or any directory beneath it (`--cwd DIR` is a
global flag on every subcommand, and overrides directory inference).

## `adam-cli` commands

| Command | Description |
| --- | --- |
| `adam` (bare) | Prints a usage line. Unlike eve, there is no dispatch-to-`init`-or-`dev` default yet — check `crates/adam-cli/src/main.rs` if this matters to you, it may have changed. |
| `adam init [target] [--model M] [--reasoning R] [--name NAME] [--adam-path DIR]` | Create a new agent, or add one to an existing project directory |
| `adam build [--release]` | Build the current adam application (`cargo build`, then freeze the compiled manifest) |
| `adam info [--json] [--no-build]` | Print resolved application information |
| `adam start [--release] [--port N] [--bind HOST:PORT] [--no-build]` | Build the agent and serve it in the foreground |
| `adam dev [--port N] [--bind HOST:PORT] [--no-build]` | Build the agent and serve it as a development server |
| `adam set [--model M] [--reasoning R]` | Change root agent model settings |

### Not yet implemented in `adam-cli`

eve's CLI has a larger surface. These commands have no `adam-cli` subcommand yet — some have a
real library crate behind them already (noted below), some don't:

| eve command | adam status |
| --- | --- |
| `eve deploy`, `eve link` | No deploy tooling yet (no docker/systemd/fly/ssh targets); see [Deployment](../guides/deployment/overview). |
| `eve eval` | The eval runner exists as a library (`adam-evals`); no `adam eval` subcommand wires it up yet. Run evals via `cargo test` on a sibling `evals/` package today. |
| `eve acp [url]` | `adam-acp` implements the protocol as a library (`adam_acp::run_acp`); no `adam acp` subcommand yet. |
| `eve logs`, `eve logs ls` | No adam equivalent yet. |
| `eve traces`, `eve traces ls` | `adam-tracing` has a local trace store; no `adam traces` viewer subcommand yet. |
| `eve telemetry <command>` | Not applicable — adam collects no CLI telemetry by design; see [CLI telemetry](./telemetry). |
| `eve channels list` | No adam equivalent yet. |
| `eve extension init`, `eve extension build` | `adam-extension` implements both as library functions (`init_extension`, `build_extension`); no CLI subcommand yet. |
| `eve add <item>`, `eve registry <command>` | `adam-registry` implements install/search/list/show as library functions; no CLI subcommand yet. |
| `eve integration setup <kind>` | No adam equivalent yet (part of the not-yet-built `adam-setup` interactive flows). |
| `eve invoke` | No adam equivalent yet; the compiled binary's own `adam-invoke` subcommand (below) covers the "run one turn without a server" case today. |

## The compiled agent binary's own subcommands

Every agent binary built with `adam::main!()` accepts these (`crates/adam/src/entry.rs`):

```text
<agent-binary> serve [--dev] [--port N] [--bind HOST:PORT] [--app-root DIR]
<agent-binary> adam-worker
<agent-binary> adam-compile [START_PATH]
<agent-binary> adam-info
<agent-binary> adam-invoke MESSAGE
```

| Subcommand | What it does |
| --- | --- |
| `serve [--dev]` | Stands up the full HTTP deployment: compiled artifacts, durable store, session runtime, worker, cron. `--dev`/`--development` marks the process as a development server (the framework `channels/eve` auth defaults trust a synthetic `local-dev` principal only in this mode). `--bind`/`--host` and `--port` set the listen address; `--cwd`/`--app-root` sets the app root. |
| `adam-worker` | Runs the durable worker with no HTTP listener. |
| `adam-compile [START_PATH]` | Writes the compiled manifest under `.adam/compile/` (defaults to the agent's own root when `START_PATH` is omitted) and prints its path. This is Tier 2 compilation — see [Project Structure](../concepts/project-structure) for the two-tier model. |
| `adam-info` | Prints every linked slot (`logical_path`, export kind, source path) and every embedded resource (markdown, skill packages, workspace files), one line per entry. |
| `adam-invoke MESSAGE` | Runs one session in-process against `MESSAGE` and prints its NDJSON stream, without starting a server. |

`adam start`/`adam dev` (the `adam-cli` layer) build your agent, then exec the built binary's own
`serve` subcommand with the flags you passed translated through — `adam dev` adds `--dev`.

## `adam init`

```bash
adam init [target] [--model <provider/model-id>] [--reasoning <effort>] [--name <name>] [--adam-path <dir>]
```

Creates a new agent app or adds an agent to an existing project directory. Always non-interactive
(the interactive onboarding wizard eve ships is not built yet — see the note on
[getting started](../getting-started)).

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--model <model>` | string | `DEFAULT_AGENT_MODEL_ID` (see `adam_definitions::agent`) | Set the root agent's model. |
| `--reasoning <effort>` | enum | provider default | `none`, `minimal`, `low`, `medium`, `high`, or `xhigh`. `provider-default` leaves the field unauthored. |
| `--name <name>` | string | target directory name | Package name. |
| `--adam-path <dir>` | string (env `ADAM_PATH`) | none | Use path dependencies on an adam checkout instead of published crates — useful before `adam` is published. |
| `-y`, `--yes` | flag | off | Accepted for compatibility with eve's flag; has no effect (adam init has no prompts to skip). |

`adam init` writes `Cargo.toml` (with `[package.metadata.adam]` marking the crate as an adam
application root), `build.rs` (`adam_build::agent()`), `src/main.rs` (`adam::main!();`),
`agent/agent.rs` (an `adam::agent!` block with your `--model`/`--reasoning`), `agent/instructions.md`,
a `.gitignore` (`target`, `.env*`, `.adam`, `.DS_Store`), a `README.md`, and an `AGENTS.md` file
oriented at coding agents working in the project.

## `adam set`

```bash
adam set --model openai/gpt-5.6-sol --reasoning high
```

Changes the root agent's model and reasoning effort without a running dev server. Pass either flag
by itself to change one setting. `adam set` uses `adam-source-change`'s AST-surgical editor (`syn`
span-based literal replacement) to rewrite `agent/agent.rs` in place — the same mechanism eve's
`/model` TUI picker and `eve set` use. It bails rather than guessing when the model expression is
computed (an environment lookup, a `dynamic!` resolver) instead of a literal.

## `adam build`

```bash
adam build [--release]
```

Runs `cargo build` for the agent crate, then compiles the manifest (`adam-compile`) and prints the
built executable's path and the compiled manifest's path.

## `adam start` / `adam dev`

```bash
adam start [--release] [--port <n>] [--bind <host:port>] [--no-build]
adam dev [--port <n>] [--bind <host:port>] [--no-build]
```

Builds the agent (unless `--no-build`), then execs the built binary's own `serve` subcommand in
the foreground; `adam dev` adds `--dev`. `--bind` overrides `--port` when both are given. Unlike
eve's `eve dev`, there is no supervisor loop yet (file watcher, rebuild transaction, process swap,
embedded TUI) — `adam dev` today is closer to eve's `eve start` with the dev-auth flag set; check
`crates/adam-cli/src/start.rs`, this is an early implementation and likely to grow.

## `adam info`

```bash
adam info [--json] [--no-build]
```

| Flag | Type | Default | Description |
| --- | --- | --- | --- |
| `--json` | flag | off | Output as JSON |
| `--no-build` | flag | off | Skip `cargo build` and use the existing binary and artifacts |

Prints the resolved application: discovered capabilities and routes from the compiled manifest
(`.adam/compile/compiled-agent-manifest.json`), compile status, and artifact paths. Run this first
when something behaves unexpectedly — it's faster than booting the dev server.

## Recommended loop

1. Edit files under `agent/`.
2. `adam info` to confirm discovery or read diagnostics.
3. `adam dev` while iterating locally.
4. `adam build --release` before shipping.
5. `adam start --release` to smoke-test the built output locally.

## Read next

- [Agent Files](./agent-files): what `adam info` discovers.
- [Reference: Rust API](./rust-api): the macros these commands compile.
- [Deployment](../guides/deployment/overview): `adam build` and `adam start` in production.
