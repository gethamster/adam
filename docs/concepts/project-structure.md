---
title: "Project Structure"
description: "Start with one agent, keep application code beside it, and split into a workspace only when you need separately addressable agents."
---

Start with one root agent in `agent/`. A root agent accepts requests through its own HTTP API or channels; it can have many tools, skills, and subagents. Keep other application files outside `agent/`.

| When you need…                                                         | Structure                                          |
| ------------------------------------------------------------------------- | ----------------------------------------------------- |
| One agent                                                                | `agent/` beside the rest of your crate                |
| A specialist that an agent delegates to                                 | `agent/subagents/<name>/` inside that agent           |
| Several separately addressable agents sharing a package and deployment  | `agents/<name>/agent/` in an adam agent workspace     |
| Separate dependencies, versions, or release schedules                   | Separate agent crates or projects                     |

Every root agent can have [declared subagents](../subagents/index.md#declared-subagents) with their own prompts, tools, and sandboxes. These specialists have no separate channel endpoint and do not inherit the parent's authored capabilities. Use a [skill](../skills.md) instead when you only need an optional procedure.

## One agent

`e2e/fixtures/hello` is the smallest real example — one tool, one channel, a mock model:

```text
hello/
├── Cargo.toml
├── build.rs
├── src/
│   └── main.rs
├── agent/
│   ├── agent.rs
│   ├── instructions.md
│   ├── channels/
│   │   └── webhook.rs
│   └── tools/
│       └── echo.rs
├── mock.json
└── tests/
    └── http_session.rs
```

`examples/weather-agent` is a fuller layout — one tool, one hook, one schedule, one skill, and one subagent:

```text
weather-agent/
├── Cargo.toml
├── build.rs
├── src/
│   └── main.rs
├── agent/
│   ├── agent.rs
│   ├── instructions.md
│   ├── hooks/
│   │   └── audit.rs
│   ├── schedules/
│   │   └── weekly.md
│   ├── skills/
│   │   └── forecasting/
│   │       └── SKILL.md
│   ├── subagents/
│   │   └── researcher/
│   │       ├── agent.rs
│   │       └── instructions.md
│   └── tools/
│       └── get_weather.rs
└── tests/
    └── compile.rs
```

Both are ordinary Cargo binary crates. `Cargo.toml` declares `[package.metadata.adam]` (the marker `adam-discover` uses to recognize an agent application root — see [Agent Files](../reference/agent-files.md#project-markers-and-ignored-directories)), depends on `adam` and `adam-build`, and `src/main.rs` is exactly:

```rust title="e2e/fixtures/hello/src/main.rs"
adam::main!();
```

`build.rs` links the discovered `agent/` files into the binary:

```rust title="e2e/fixtures/hello/build.rs"
fn main() {
    adam_build::agent();
}
```

(These two files show verbatim because `adam::main!()` expands to `include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"))`, which only exists in a crate whose `build.rs` ran `adam_build::agent()` — it cannot be exercised from a plain library crate like `docs-snippets`. `cargo test -p hello-agent` and `cargo test -p weather-agent` are the real compile gate for this shape, not `docs-snippets`.)

Create the agent with [Getting Started](../getting-started.md). The [Agent Files reference](../reference/agent-files.md) lists supported paths. Keep agent-only helpers in `agent/lib/`; share reusable capabilities through [extensions](../extensions.md).

## Several root agents

Use an adam agent workspace when, for example, clients need to address support and research separately:

```text
project/
├── Cargo.toml
├── build.rs
├── src/
│   └── main.rs
└── agents/
    ├── support/
    │   └── agent/
    └── research/
        └── agent/
```

`adam-discover` resolves this as an `AgentWorkspace`: it walks `agents/`, and a directory is a member when it has an `agent/` subdirectory (or flat agent files directly inside it) *and no `Cargo.toml` of its own* — adding one excludes that directory from workspace discovery, the same rule eve applies to `package.json`. Member directory names identify them in the public routes. Unlike a package-manager workspace, this layout does not give members separate dependency or version boundaries; they share one crate, one `Cargo.toml`, and one build.

adam's CLI does not yet scaffold or select workspace members the way eve's does. There is no `adam init --agents support,research` and no `--agent <name>` flag on `adam dev`/`adam build`/`adam info` (`adam-cli` implements exactly `init`, `build`, `start`, `dev`, `info`, `set` today — see the [CLI reference](../reference/cli.md)). Until that scaffolding lands, build the `agents/<name>/` layout by hand and point `--cwd` at the workspace root; `adam-discover`'s `AgentWorkspace`/`AgentWorkspaceMember` types (`crates/adam-discover/src/project_context.rs`) already resolve the structure, which is what `adam info` and the compiler consume.

## Independent releases

Use separate crates or projects when agents need independent dependencies or releases, even within the same repository. These are not adam agent-workspace members. Share capabilities through [extensions](../extensions.md); delegate across deployments with [remote agents](../guides/remote-agents.md).

## Add a second root agent

To convert a single-agent project into a workspace, move the original agent from the project root:

```bash
mkdir -p agents/support
mv agent agents/support/agent
```

Move its `evals/` directory, if present, to `agents/support/evals/`. Keep `Cargo.toml`, dependencies, environment files, and any peer application at the project root. Do not leave a root `agent/` directory: adam treats a project with `agent/` as single-agent even when `agents/` also exists (`is_workspace_owned_agent_root` in `adam-discover` only classifies `agents/<name>/` entries; a root `agent/` is resolved as the standalone case first).

Then add the second agent directory under `agents/` the same way, and inspect discovery:

```bash
adam info --cwd .
```

## What to read next

- [Agent Files](../reference/agent-files.md): every supported path under `agent/`, and how names are derived from them.
- [Getting Started](../getting-started.md): scaffold a new project with `adam init`.
- [CLI reference](../reference/cli.md): the `adam` dev-tooling subcommands and the compiled agent binary's own subcommands.
