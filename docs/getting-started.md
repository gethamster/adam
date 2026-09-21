---
title: "Getting Started"
description: "Create an adam project, configure model credentials, and run your first agent."
contentType: "How-to"
---

## Prerequisites

You need:

- A recent stable Rust toolchain (`rustup show` to check; adam targets edition 2024)
- Cargo, which the Rust toolchain includes
- A credential for the model your agent uses (an `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, or a gateway key, set as an environment variable)

Choose a model, provider, and channel that meet your data-processing and compliance requirements.

> eve's `npx eve@latest init` runs an interactive terminal UI that signs you into a model provider and opens a chat composer. adam's `adam init` is non-interactive today: it scaffolds the project and prints next steps, but there is no `/login`, no interactive model picker, and no `/add` integration browser yet (see [Add Integrations](./install-integrations.md)). Set your provider's API key as an environment variable before you run the agent.

## Create a project

Start with one agent in `agent/`.

Run `adam init` with a project name:

```bash
cargo install adam-cli # once, or use a checkout's `cargo run -p adam-cli --`
adam init my-agent
```

This creates `my-agent/` with:

```text
my-agent/
├── Cargo.toml
├── build.rs
├── src/main.rs          # adam::main!();
├── agent/
│   ├── agent.rs          # adam::agent! { model: "...", ... }
│   └── instructions.md
├── README.md
├── AGENTS.md
├── CLAUDE.md
└── .gitignore
```

and initializes a Git repository if none exists yet. It does not install anything or open a chat session — there is no package manager step, since `adam` links against Cargo's registry (or a local `adam` checkout) like any other Rust dependency.

To add adam to a project that already has a `Cargo.toml`, run this command from its root before you create any `agent/` files:

```bash
adam init .
```

adam writes `agent/agent.rs`, `agent/instructions.md`, and `build.rs` (if missing) without changing files the project already owns, and prints the dependencies to add to `Cargo.toml` yourself: `adam`, `adam-build` (as a `[build-dependencies]` entry), `schemars`, `serde`, and `serde_json`, plus the `[package.metadata.adam]` marker that tells `adam-discover` this crate is an application root.

### Customize initialization

To initialize the agent with a different model or reasoning effort, pass `--model` or `--reasoning`:

```bash
adam init my-agent --model openai/gpt-5.6 --reasoning high
```

Omitting `--model` uses the framework default, `openai/gpt-5.6-luna-fast`. `--name` sets the crate/package name independently of the target directory, and `--adam-path DIR` points `Cargo.toml` at a local adam checkout with path dependencies instead of the published crates — useful when developing against adam itself.

## Run the agent

Enter the project, build it, and inspect what it serves:

```bash
cd my-agent
adam build
adam info
```

`adam build` compiles the agent binary. `adam info` prints the resolved configuration — model, tools, channels, schedules — without starting a server (add `--json` for machine-readable output).

Start serving:

```bash
adam start
```

or, for the development profile:

```bash
adam dev
```

Both build the agent, freeze its compiled manifest, and run the binary's own `serve` entry point in the foreground; `adam dev` passes `--dev` through. Talk to it over HTTP at the [wire protocol](./reference/protocol.md) routes (`/eve/v1/session`, kept verbatim from eve — see the [README](./README.md#adam-vs-eve-in-one-paragraph)), or through whatever channel you've configured.

> **Where eve's file-watching dev server and TUI compare.** eve's `npm run dev` opens an interactive terminal UI and reloads on every source change. adam's `adam dev` today builds once and serves the result in the foreground — it does not watch files or reload on edit, and it does not yet mount a chat TUI. Restart `adam dev` after editing `agent/instructions.md` or `agent/agent.rs` to pick up the change. The supervising watch/reload/TUI layer is a known gap, not a permanent design choice.

Edit `agent/instructions.md` to change the agent's behavior and `agent/agent.rs` to configure its model, then rebuild.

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
