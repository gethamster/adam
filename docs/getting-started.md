---
title: "Getting Started"
description: "Create an adam project, configure model credentials, and run your first agent."
contentType: "How-to"
---

## Prerequisites

You need:

- A recent stable Rust toolchain (`rustup show` to check; adam targets edition 2024)
- Cargo, which the Rust toolchain includes
- A credential for the model your agent uses

Connect a ChatGPT subscription, a Claude subscription, or a model API key in the terminal UI with `/login`, or set a provider key such as `ANTHROPIC_API_KEY` or `OPENAI_API_KEY` in your environment. adam has no hosted account to sign in to.

Choose a model, provider, and channel that meet your data-processing and compliance requirements.

## Create a project

Start with one agent in `agent/`.

Run `adam init` with a project name:

```bash
cargo install adam-cli # once, or use a checkout's `cargo run -p adam-cli --`
adam init my-agent
```

The command creates the project, installs dependencies (`cargo fetch`), initializes Git, and opens the terminal UI (`adam dev --onboard`). adam reuses an available model connection or opens `/login`. Channel and integration setup is optional; use `/add` when you need it.

The project looks like this:

```text
my-agent/
├── Cargo.toml           # adam + build-dependency adam-build, [package.metadata.adam]
├── build.rs             # adam_build::agent();
├── src/main.rs          # adam::main!();
├── agent/
│   ├── agent.rs         # adam::agent! { model: "...", ... }
│   └── instructions.md
├── README.md
├── AGENTS.md
├── CLAUDE.md
└── .gitignore
```

If scaffolding or the dependency install fails, `adam init` cleans up after itself: a directory it created is removed, and a directory that already existed is restored to what it held before. The error names the failing step, shows the tail of cargo's output, and prints the command to retry. Inside a Cargo workspace, it also reminds you that the shared workspace files may need attention.

When a coding agent runs `adam init` (detected from environment markers such as `CLAUDECODE`, `CURSOR_AGENT`, or `REPL_ID`), adam prints a ready summary and the next steps for the coding agent instead of opening the terminal UI. Non-interactive runs (`--yes`, or no terminal) print the same next steps and return.

To add adam to a crate that already has a `Cargo.toml`, run this command from its root before you create any `agent/` files:

```bash
adam init .
```

or pass the path: `adam init path/to/crate`. adam checks for conflicts before writing anything, then adds `agent/agent.rs` and `agent/instructions.md`, and `build.rs` when the crate has none. It adds the missing `adam`, `anyhow`, `schemars`, `serde`, and `serde_json` dependencies, puts `adam-build` under `[build-dependencies]`, and adds the `[package.metadata.adam]` marker. It never overwrites files the crate already owns: when `build.rs` or `src/main.rs` already exist, it prints the wiring they still need as `Next:` lines. It reports what changed (`Created …`, `Added dependencies: …`, `Updated …`), runs `cargo fetch`, and does not initialize Git. If the install fails, the agent files stay in place; fix the cargo error and run `cargo fetch` rather than rerunning `adam init`. Interactive runs then open `adam dev`.

`adam init` refuses a target that is already an adam project — a directory that is itself an agent root, a crate with an `agent/` agent root, or a Cargo workspace with `agents/<name>/` agents — and tells you to run `adam dev` there instead. In a non-empty directory that is not a crate, an interactive run asks whether to use the directory anyway or create a subdirectory; a non-interactive run refuses rather than guessing.

### Customize initialization

To initialize the agent with a different model or reasoning effort, pass `--model` or `--reasoning`:

```bash
adam init my-agent --model openai/gpt-5.6 --reasoning high
```

Omitting `--model` uses the framework default, `openai/gpt-5.6-luna-fast`. `--name` sets the package name independently of the target directory, and `--adam-path DIR` (or `ADAM_LOCAL_PATH`) points `Cargo.toml` at a local adam checkout with path dependencies instead of the default git dependencies pinned to the CLI's release tag (`adam = { git = "https://github.com/gethamster/adam", tag = "vX.Y.Z" }`) — useful when developing against adam itself. The repository is private, so building with the default dependencies needs GitHub read access; see [Install](../README.md#install). It works for both fresh and existing crates.

## Run the agent

The terminal UI opens after interactive initialization. To return later, enter the project and run:

```bash
cd my-agent
adam dev
```

`adam dev` builds the agent, serves it on `http://localhost:2000` (or `$PORT`) behind a local proxy, and opens the terminal UI, where each message you type runs a turn against that server and streams the reply back. It watches your files: edits under `agent/` are classified and, when they need a rebuild, a new worker is built, health-checked, and swapped in without dropping the session. Edit `agent/instructions.md` to change the agent's behavior and `agent/agent.rs` to configure its model. See [Terminal UI](./guides/dev-tui.md) for commands and keys, and `adam dev --no-ui` to serve without the UI.

To check what adam discovered without starting a server:

```bash
adam info
```

`adam info` prints the resolved configuration — model, tools, channels, schedules — and discovery diagnostics (add `--json` for machine-readable output). `adam build --release` and `adam start --release` build and serve the release binary; talk to it over HTTP at the [eve channel](./channels/eve.md) routes (`/eve/v1/session`, kept verbatim from eve — see the [README](./README.md#adam-vs-eve-in-one-paragraph)), or through whatever channel you've configured.

## Organize your project

See [Project Structure](./concepts/project-structure.md) when adding another root agent or deciding where a frontend belongs. The [Agent Files reference](./reference/agent-files.md) lists supported files and discovery rules.

## Install manually

If you do not want to use the scaffold, add the runtime dependencies to `Cargo.toml` yourself:

```toml
[dependencies]
adam = "0.1"
anyhow = "1"
schemars = { version = "1", features = ["preserve_order"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"

[build-dependencies]
adam-build = "0.1"

[package.metadata.adam]
```

Then create `build.rs`:

```rust title="build.rs — e2e/fixtures/hello/build.rs"
fn main() {
    adam_build::agent();
}
```

and `src/main.rs`:

```rust title="src/main.rs — e2e/fixtures/hello/src/main.rs"
adam::main!();
```

`adam::main!()` and the `build.rs` linkage are the one part of an agent crate that `docs/snippets` (this repo's compile-checked doc-sample crate) cannot exercise directly — it expands to code generated by `adam_build::agent()` into `OUT_DIR`, which only exists in a crate with that exact `build.rs`. `cargo test -p hello-agent` (or `-p weather-agent`) is the real compile gate for this shape; see [`e2e/fixtures/hello`](https://github.com/andrewsomervell/adam/tree/main/e2e/fixtures/hello) for the smallest complete, passing example.

Then create `agent/instructions.md` and, when you need runtime configuration, `agent/agent.rs`.

## Continue with the tutorial

The [Tutorial](./tutorial/first-agent.md) builds a data analytics agent step by step. It adds tools, state, sandboxed analysis, reusable skills, and human approval.

After the tutorial, continue with the task you need:

| Goal                                                               | Read                                                                                                          |
| ------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Give the model some code it can run                                  | [Tools](./tools)                                                                                              |
| Connect the agent to an external MCP or OpenAPI service               | [Connections](./connections)                                                                                  |
| Communicate with users through Slack, Discord, or another platform    | [Channels](./channels/overview.md)                                                                             |
| Embed adam's HTTP surface in an existing app                          | [Frontend](./guides/frontend/overview.md)                                                                      |
| Test agent behavior                                                    | [Evals](./evals/overview.md)                                                                                   |
| Secure and deploy the agent                                            | [Authentication](./guides/auth-and-route-protection.md), then [Deployment](./guides/deployment/overview.md)    |

Read [Execution Model and Durability](./concepts/execution-model-and-durability.md) for the mental model behind sessions, turns, durable steps, and parked work.
