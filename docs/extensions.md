---
title: "Extensions"
description: "Package reusable adam capabilities and mount them as Cargo crates."
---

Extensions package adam tools, channels, connections, skills, schedules, subagents, instruction fragments, and hooks. An author builds an extension crate; each agent that uses it declares the crate as a Cargo dependency and mounts it. The crate can be published to crates.io or kept private inside a Cargo workspace.

Ready-made extensions can also be distributed through the catalog. See [Add Integrations](./install-integrations.md) to discover one; this page explains how extension crates are authored, mounted, configured, and overridden.

This enables sharing many different capability sets. A browser extension might include several tools for navigating a site. A self-improving extension could pair hooks with dynamic instructions.

## Author: create an extension

### Create the crate

An extension is an ordinary Cargo library crate that uses the same file conventions as an agent for its contributions, plus one marker in `Cargo.toml`:

```text
acme-crm/
  Cargo.toml
  build.rs
  src/lib.rs               ← adam::extension!();
  extension/
    tools/search.rs
    channels/webhook.rs
    connections/api.rs
    skills/triage/SKILL.md
    schedules/sync.rs
    subagents/reviewer/agent.rs
    instructions.md
    hooks/audit.rs
```

```toml title="Cargo.toml"
[package]
name = "acme-crm"
version = "0.1.0"
edition = "2024"

[package.metadata.adam.extension]
source = "extension"
dist = "dist/extension"

[dependencies]
adam = "0.1"

[build-dependencies]
adam-build = "0.1"
```

`src/lib.rs` is `adam::extension!();` — no arguments, just like `adam::main!()` for an agent binary. Like `main!()`, it expands to code included from `OUT_DIR`, so it only compiles inside a crate whose `build.rs` runs `adam_build::extension()`; `docs/snippets` (this repo's compile-checked doc-sample crate) cannot exercise it directly for the same reason it can't exercise `adam::main!()` — see [Getting Started](./getting-started.md#install-manually). Treat this fenced block as a description of the real shape, verified against the macro's own source and `adam_build`'s codegen, not as a compiling doctest.

Each listed slot accepts the same authored forms as its agent counterpart. Static and dynamic tools, connections, skills, and instructions all work in an extension: `extension/instructions.rs` is as valid as `extension/instructions.md`, and `extension/connections/` can contain a `dynamic!(connections { .. })` resolver.

Names come from paths, so call the tool `search`, not `crm_search`; the consumer's mount adds the `crm__` prefix. The same prefix applies to channel, schedule, and parent-visible subagent IDs, while channel route paths and schedule cron expressions stay unchanged. Keep shared code in ordinary Rust modules under `extension/`.

The extension root cannot declare agent configuration, instrumentation,
[memory](./memory.md), a sandbox, or nested extensions. Those agent-level concerns
belong to the consuming application. A subagent contributed under
`extension/subagents/` owns its own agent configuration, memory, and sandbox
like any other [declared subagent](./subagents.md).

### Add configuration and contributions

Give consumers a typed config by defining a plain struct with `serde`/`schemars` derives, and writing its JSON Schema to `adam-extension.schema.json` at the crate root (read by `adam_build` and stored on the generated `ExtensionPackage.config_schema`, the compiled analogue of eve's `defineExtension({ config: z.object(...) })`):

```rust
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
pub struct CrmConfig {
    pub api_key: String,
    #[serde(default = "default_base_url")]
    pub base_url: String,
}

fn default_base_url() -> String {
    "https://api.acme.example".to_string()
}
```

```rust title="adam-extension.schema.json is generated from this at build time"
pub fn crm_config_schema() -> schemars::Schema {
    schemars::schema_for!(CrmConfig)
}
```

When the runtime loads the consuming agent it validates each mount's configuration against `adam-extension.schema.json` (applying schema `default`s; an invalid config fails boot with `Invalid extension config: <path>: <message>`) and binds it under the extension's package namespace. Contributions read it back with `crate::PACKAGE.config::<Config>()` (eve's `extension.config`), which returns the mount's typed value, or the type's serde defaults when nothing is mounted. If no configuration is needed, omit `adam-extension.schema.json` and let `mount!(crm_extension)` take no config argument.

`defineState`'s automatic per-extension scoping has no adam equivalent yet; namespace any durable state key yourself (for example, prefix it with your crate name) until that lands.

### Add a subagent

Author a subagent under `extension/subagents/<id>/` using the same files as a subagent declared by an agent. Mounting the extension as `crm` exposes `extension/subagents/reviewer/` to the consuming agent node as `crm__reviewer`. The subagent's own tools, connections, skills, hooks, instructions, sandbox, and nested subagents remain isolated inside its node and keep their path-derived names.

### Build

An extension crate compiles like any other Rust crate — `cargo build`. `adam_extension::build_extension` is the library function a future `adam extension build` CLI subcommand will call (it writes `dist/extension/_manifest.json`, a compatibility manifest read by `adam-discover` at consume time); there is no `adam extension init`/`adam extension build` CLI subcommand yet, matching the CLI gap described in [Add Integrations](./install-integrations.md). Unlike eve, there is no separate source-transformation/transpilation step: Rust compiles directly through the normal Cargo dependency graph, so the "build" story is mostly Cargo's own — the missing piece is only the compatibility-manifest step, not compilation itself.

Consumers add the crate as a normal Cargo dependency; there is nothing analogous to publishing a separate `dist/` tree of runnable source, since Cargo already ships and compiles the crate's actual source.

## Consumer: install and mount an extension

A mount gives the extension's contributions a namespace. Updating the crate version updates the mounted extension; nothing is copied into the consumer's agent.

### Install the crate

Add the extension to `Cargo.toml` like any other dependency:

```toml
[dependencies]
acme-crm = "0.1"
```

### Mount it

Create a file under `agent/extensions/`. Its filename becomes the mount namespace:

```rust title="agent/extensions/crm.rs"
adam::mount!(acme_crm, CrmConfig {
    api_key: std::env::var("CRM_API_KEY").expect("CRM_API_KEY is required"),
    base_url: "https://api.acme.example".to_string(),
});
```

`mount!(package)` mounts an extension with no configuration; `mount!(package, Config { .. })` mounts one with a typed config value, which `adam::__private::mount_with_config` serializes onto the mounted extension for validation against the crate's declared schema. Set `CRM_API_KEY` in the consumer's environment before running the agent.

The mount adds `crm__` to named contributions: `tools/search.rs` becomes `crm__search`, `channels/webhook.rs` becomes `crm__webhook`, `schedules/sync.rs` becomes `crm__sync`, `connections/api.rs` becomes `crm__api`, and `subagents/reviewer/` becomes `crm__reviewer`. Channels keep their declared route paths, and schedules keep their cron expressions.

For an extension with no configuration, mount its package directly:

```rust title="agent/extensions/gizmo.rs"
adam::mount!(acme_gizmo);
```

The same mount shape works with a crates.io dependency, a workspace dependency, or a path dependency.

### Use an extension in a workspace

A workspace extension is a regular extension crate kept in the same Cargo workspace as its consumers. It is useful when several agents need the same capabilities, or when a private capability should evolve alongside the agents that use it.

For example, a Cargo workspace can keep one extension next to two independently deployable agents:

```text
acme-agents/
├── Cargo.toml               (workspace members: ["packages/*", "agents/*"])
├── packages/
│   └── shared-capabilities/
│       ├── Cargo.toml
│       └── extension/
│           ├── tools/
│           ├── skills/
│           └── hooks/
└── agents/
    ├── support/
    │   ├── Cargo.toml
    │   └── agent/extensions/shared.rs
    └── operations/
        ├── Cargo.toml
        └── agent/extensions/shared.rs
```

Each consuming agent declares its own workspace dependency:

```toml title="agents/support/Cargo.toml"
[dependencies]
shared-capabilities = { path = "../../packages/shared-capabilities" }
```

Then each agent mounts the crate:

```rust title="agents/support/agent/extensions/shared.rs"
adam::mount!(shared_capabilities);
```

The mount is intentionally per agent. Each consumer chooses its own mount namespace and, for a configured extension, passes its own configuration. For example, `shared.rs` contributes `shared__search`, while mounting the same crate as `company.rs` in another agent contributes `company__search`.

`adam dev`'s file-watching rebuild-on-edit behavior for a source-backed workspace extension (eve's `eve dev` rebuilding a mounted extension automatically when its source changes) has no adam counterpart yet — see the `adam dev`/watch-mode gap noted in [Getting Started](./getting-started.md#run-the-agent). Rebuild the workspace yourself (`cargo build`) after an extension edit and restart `adam dev`/`adam start`.

### Override a contribution

Use a directory mount to keep overrides beside the mount declaration:

```text
agent/extensions/crm/
  crm.rs
  tools/search.rs
```

A same-named consumer channel, tool, connection, skill, schedule, or subagent wins. To adjust an extension tool, import its definition and wrap it with different options — the exact ergonomics for re-exporting and adjusting one field of an extension's tool definition are still settling in `adam-macros`/`adam-extension`; check `crates/adam-extension/src/contract.rs` for the current override contract before relying on field-level details here.

To remove an extension tool, use `adam::disable_tool!();` in its matching slot:

```rust title="agent/extensions/crm/tools/search.rs"
adam::disable_tool!();
```

Hooks and instruction fragments are additive, so they cannot be replaced. To replace a dynamic tool, use a dynamic definition in the same slot; dynamic tools win over same-named static tools at runtime. `disable_tool!()` removes either kind.

You can also place an override in the corresponding agent-root slot by using the final qualified name. For example, `agent/tools/crm__search.rs` replaces `tools/search.rs` from the extension crate or its directory override. Application sources have the highest precedence, so an agent-root override wins when both forms exist.

### Compatibility

At build time, adam checks the extension's generated compatibility manifest (`_manifest.json`, produced by `adam_extension::build_extension`) against `ExtensionCapabilityRequirements` — currently `{ extension: 1, tool: 1 }` format versions. If the extension needs an unsupported capability contract, upgrade adam or install a compatible extension release.

## What to read next

- [Tools](./tools.md): static tools, approval, and tool output
- [Dynamic capabilities](./guides/dynamic-capabilities.md): dynamic connections, tools, skills, and instructions
- [Instructions](./instructions.md): static and Rust-authored instructions
- [Skills](./skills.md): package procedures and supporting files
- [Connections](./connections.md): integrate external services
- [Channels](./channels/overview.md): receive messages and expose routes
- [Schedules](./schedules.md): run the agent on a cron cadence
- [Subagents](./subagents.md): delegate to declared specialists
- [Hooks](./guides/hooks.md): observe agent events
