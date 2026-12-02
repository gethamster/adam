---
title: "Agent Files"
description: "Look up agent directory slots, path-derived names, subagent files, and filesystem discovery rules."
---

adam builds an agent from files under its agent directory. Each supported path determines how
adam loads the file. For recommended project layouts and when to split agents, read
[Project Structure](../concepts/project-structure.md).

## Agent directory layout

In a single-agent project, the agent directory is `agent/`. In an adam agent workspace, each
member has an `agents/<name>/agent/` directory. A minimal root agent needs an instructions source;
`agent.rs` is optional when the default configuration is sufficient.

```text
agent/
├── agent.rs
├── instructions.md
├── instrumentation/
├── channels/
├── connections/
├── extensions/
├── hooks/
├── skills/
├── lib/
├── memory.rs (or memory/)
├── sandbox.rs (or sandbox/)
├── tools/
├── schedules/
└── subagents/
```

Add only the files you need. Framework defaults use the same slots, so a file at the same path
replaces the default when adam compiles the agent (`adam-compiler`'s composition algebra — see the
project plan's layer ordering: `framework-default < extension-package < extension-override <
application`). Evals live beside `agent/`, not inside it (a sibling `evals/` package).

## Naming from paths

adam derives capability names from file paths — identity is never an authored field (a `name` key
on any `adam::*!` macro is a compile error, enforced in `crates/adam-macros/src/config.rs`):

| Path | Resolves to |
| --- | --- |
| `agent/tools/get_weather.rs` | tool `get_weather` |
| `agent/connections/linear.rs` | connection `linear` |
| `agent/skills/summarize.md` | skill `summarize` |
| `agent/subagents/researcher/agent.rs` | subagent `researcher` |

A nested tool path collapses with `-`: `agent/tools/billing/refund.rs` → tool `billing-refund`. A
standalone root agent uses its crate name (from `Cargo.toml`, `-` kept as-is), or its app directory
name when no name is set. An adam workspace member uses its directory name under `agents/`. A
local subagent uses its directory name under `subagents/`.

## Agent files and directories

Paths below are relative to the agent directory. Root agents can use every path; subagents can use
paths marked **Yes**.

| Path | Purpose | Available to subagents | Notes |
| --- | --- | --- | --- |
| `agent.rs` | Runtime config | Yes | Model, model options, limits, and experimental settings via `adam::agent!`. See [Agents](../agent-config.md). |
| `instructions.md` / `instructions.rs` / `instructions/` | Base system prompt | Yes | A flat file or directory of `.md` and `.rs` files. Required on the root, optional on subagents. See [Instructions](../instructions.md). |
| `instrumentation/` | Telemetry providers and destinations | No | One path-named provider per file, via `adam::instrumentation!`. See [Instrumentation](../guides/instrumentation/instrumentation.md). |
| `channels/` | HTTP and messaging entry points | No | See [Channels](../channels/overview.md). |
| `connections/` | External MCP and OpenAPI services | Yes | Static files define path-named connections via `adam::connection!`; dynamic sources can resolve caller-specific connections via `adam::dynamic!(connections |ctx| async move { .. })`. |
| `extensions/` | Mounted reusable capabilities | Yes | File mounts via `adam::mount!`. See [Extensions](../extensions.md). |
| `hooks/` | Lifecycle and stream-event subscribers | Yes | Module-backed only (`adam::hook!`); recursive directories are supported. |
| `skills/` | On-demand procedures and capability packs | Yes | Flat Markdown (`SKILL.md`/`<name>.md`) or `adam::skill!`-backed skills. |
| `lib/` | Shared authored helper code | Yes | Import-only; not copied into the sandbox. |
| `memory.rs` or `memory/<name>.rs` | Cross-session memory | Yes | Provider-backed slots via `adam::memory!`. See [Memory](../memory/overview.md). |
| `sandbox.rs` or `sandbox/sandbox.rs` | The agent's sandbox | Yes | The framework default applies when neither is authored, via `adam::sandbox!`. |
| `sandbox/workspace/**` | Files seeded into the sandbox | Yes | Mirrored into `/workspace/` when a session starts. |
| `tools/` | Typed executable integrations | Yes | Module-backed only (`#[adam::tool]`/`#[adam::workflow_tool]`). |
| `schedules/` | Recurring jobs | No | `adam::schedule!` modules or Markdown prompts with `cron` frontmatter; recursive nesting is supported. |
| `subagents/` | Specialist child agents | Yes | Local directories, `adam::subagent_remote!`, or `adam::subagent_workspace!`; nested subagents are supported. |

An extension mounted from its own package resolves against that package's
manifest before dependency lookup. Cargo package names normalize `-` to `_` for
crate paths. Built-in extension subpaths keep their declared distribution root;
they do not require a second installed copy of the package. The compatibility
discovery grammar also recognizes compiled JavaScript default-export bindings
without importing or executing those modules.

## Colocated tests

Automatic source discovery skips `*.test.rs`, `*.spec.rs`, and exact `__tests__/`
directories. The JavaScript/TypeScript discovery grammar applies the same rule
to its supported module extensions. Test modules do not become tools,
connections, skills, or other definitions. Explicit imports, sandbox workspace
files, and packaged skill resources remain available.


## Files available in the sandbox

Agent source files are not automatically available to shell commands. Put files to copy into the
sandbox's `/workspace/` under `agent/sandbox/workspace/`. Skill runtime files are seeded separately
under `$HOME/.agents/skills/`, with `/workspace/skills/` as a fallback. See
[Sandbox](../sandbox.md) and [Skills](../skills.md).

## Local subagents

A local declared subagent lives at `agent/subagents/<name>/`:

```text
agent/subagents/researcher/
├── agent.rs                # required; must include description
├── instructions.md         # optional
├── tools/
└── subagents/
```

It uses the same `adam::agent!` macro as the root and supports the slots marked **Yes** above.
Channels, schedules, and instrumentation are root-only. A declared subagent does not inherit its
parent's authored slots; see [Subagents](../subagents/index.md#the-isolation-boundary) for defaults
and isolation behavior.

## Flat layout

adam also supports agent files directly in the app root, without an `agent/` directory:

```text
my-agent/
├── Cargo.toml    # [package.metadata.adam]
├── agent.rs
├── instructions.md
├── tools/
└── skills/
```

Workspace members can also use flat agent files directly under `agents/<name>/`. Prefer the nested
layouts in [Project Structure](../concepts/project-structure.md) to keep application files separate
from agent definitions.

## Project markers and ignored directories

`adam-discover`'s Rust grammar (`crates/adam-discover/src/module_grammar.rs`,
`ModuleGrammar::rust()`) resolves a project root by either `Cargo.toml` or `adam.toml` (eve's
grammar looks for `package.json` or `vercel.json`). Discovery never descends into: `.adam`,
`.devtools`, `.eve`, `node_modules`, `target` (eve's equivalent list is `.devtools`, `.eve`,
`.next`, `.output`, `.vercel`, `node_modules` — adam adds `.adam` and `target` in their place,
since there is no bundler output or Vercel directory to skip and cargo needs its own build
directory skipped instead). Only `.rs` is a recognized module extension (eve recognizes `.cts`,
`.mts`, `.cjs`, `.mjs`, `.ts`, `.js`, in that precedence order); adam does not have an equivalent
of eve's `.d.ts`/`.map` ignoring, since Rust has no declaration-file convention.

## Debug file discovery

Run `adam info` from the agent's app directory. It lists the discovered files and diagnostics.
adam also writes inspectable artifacts under `.adam/`: `.adam/discovery/agent-discovery-manifest.json`
and `.adam/discovery/diagnostics.json`; see the [CLI reference](./cli.md#adam-info).

## Read next

- [Project Structure](../concepts/project-structure.md): recommended layouts and when to split agents.
- [Reference: Rust API](./rust-api.md): every macro that authors a slot in this table.
- [CLI reference](./cli.md): `adam info`'s output in detail.
