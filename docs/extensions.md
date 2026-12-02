---
title: "Extensions"
description: "Package reusable adam capabilities and mount them as Cargo crates."
---

Extensions package adam tools, channels, connections, skills, schedules, subagents, instruction fragments, and hooks. An author builds an extension crate; each agent that uses it declares the crate as a Cargo dependency and mounts it. The crate can be published to crates.io or kept private inside a Cargo workspace.

Ready-made extensions can also be distributed through the catalog. See [Add Integrations](./install-integrations.md) to discover one; this page explains how extension crates are authored, mounted, configured, and overridden.

The experimental native [GitHub integration](./guides/github.md) documents its typed authorization configuration and current sandbox support boundary.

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

Each listed slot accepts the same authored forms as its agent counterpart. Static and dynamic tools, connections, skills, and instructions all work in an extension: `extension/instructions.rs` is as valid as `extension/instructions.md`, and `extension/connections/` can contain a `dynamic!(connections |ctx| async move { .. })` resolver.

Names come from paths, so call the tool `search`, not `crm_search`; the consumer's mount adds the `crm__` prefix. The same prefix applies to channel, schedule, and parent-visible subagent IDs, while channel route paths and schedule cron expressions stay unchanged. Keep shared code in ordinary Rust modules under `extension/`.

The extension root cannot declare agent configuration, instrumentation,
[memory](./memory/overview.md), or a sandbox. Those agent-level concerns belong to the consuming
application. An extension can mount another extension under its own `extensions/`
directory. Names include the full mount ancestry: an inner `search` tool mounted as
`crm` then `inner` becomes `crm__inner__search`. Discovery rejects cyclic mount
ancestry and ancestry deeper than 64 levels. A subagent contributed under
`extension/subagents/` owns its own agent configuration, memory, and sandbox
like any other [declared subagent](./subagents/index.md).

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

When the runtime loads the consuming agent, it validates each mount's configuration against `adam-extension.schema.json`, fills in schema `default`s (nested ones too), and binds the result to that logical mount in the resolved agent bundle. Each mount in the root agent or a subagent has independent configuration, even when the same package is mounted more than once. An extension-owned subagent inherits the configuration of the mount that contributed it. An invalid config fails boot with eve's message, listing every issue: `Invalid extension config: <path>: <message>; ...`. A schema that does not compile is also rejected. JSON Schema validation is always synchronous, so eve's rule that config schemas must validate synchronously holds automatically.

Contributions, including schedule handlers, read the validated configuration through the crate's generated `PACKAGE` static — adam's form of eve's `import extension from "../extension"; extension.config`. Defaults have already been applied:

```rust title="extension/extension.rs"
/// The configuration the consuming agent bound at its mount site.
pub fn config() -> Result<std::sync::Arc<CrmConfig>, adam::ExtensionConfigError> {
    crate::PACKAGE.config::<CrmConfig>()
}
```

```rust title="extension/tools/search.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub query: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub query: String,
    pub base_url: String,
    pub authenticated: bool,
}

/// Search the CRM.
#[adam::tool]
pub async fn search(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let config = crate::extension::config()?;
    Ok(Output { query: input.query, base_url: config.base_url.clone(), authenticated: !config.api_key.is_empty() })
}
```

`PACKAGE.config::<C>()` returns the executing source's nearest enclosing mount of that package. It preserves the original typed value, including live callbacks; a different compatible `C` is deserialized from validated JSON. Nested contributions can read their own package configuration and their enclosing packages' configuration. Directory overrides retain the configuration of the mount they override.

Read configuration inside a runtime callback, such as tool execution, a hook, a connection resolver, or a dynamic definition's `SessionStarted` resolver. Export constructors can run during compilation, before runtime binding. Access outside an executing mounted source returns an error; it never selects another mount or falls back to an ambient package value. Scopes remain attached across asynchronous polls, streamed tool output, and cold callback reconstruction. Mounted channels retain their configuration in HTTP and WebSocket routes, later WebSocket hooks, receive and delivery callbacks, attachment fetching, and activity rendering. Deferred route work submitted through `wait_until` retains the same mount after the response returns. Typed values and credentials stay live; callback descriptors retain source identities.

`PACKAGE` and `mount!` exist in a crate whose `build.rs` runs `adam_build::extension()`. These two blocks are compile-checked by the `e2e/fixtures/toolkit-extension` crate (`extension/extension.rs`, `extension/tools/toolkit_lookup.rs`) rather than `docs/snippets`. Code that only has a tool context can use `adam_extension::ExtensionConfigAccess::extension_config::<C>(namespace)`, which reads the same scoped binding. Explicit per-call context overrides remain available through that accessor.

If no configuration is needed, omit `adam-extension.schema.json` and let `mount!(crm_extension)` take no config argument.

`defineState`'s automatic per-extension scoping has no adam equivalent yet; namespace any durable state key yourself (for example, prefix it with your crate name) until that lands.

### Add a subagent

Author a subagent under `extension/subagents/<id>/` using the same files as a subagent declared by an agent. Mounting the extension as `crm` exposes `extension/subagents/reviewer/` to the consuming agent node as `crm__reviewer`. The subagent's own tools, connections, skills, hooks, instructions, sandbox, and nested subagents remain isolated inside its node and keep their path-derived names.

### Build

`adam extension init [target]` scaffolds a new extension crate, and `adam extension build`, run from the crate, mirrors the discoverable source tree under `source` into the `dist` root declared in `[package.metadata.adam.extension]` and writes `dist/extension/_manifest.json`, the compatibility manifest `adam-discover` reads when a consumer builds. Compilation itself is ordinary Cargo — there is no transpilation step — but a consuming agent's build reads the extension's `dist/`, so run `adam extension build` before building a consumer from a fresh checkout. (In this repository, `cargo run -p xtask -- prepare-extensions` does that for every extension fixture under `e2e/fixtures/`, in dependency order; `xtask e2e`, `conformance`, and `ci` run it automatically.)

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

`adam extension build` records the exact Adam producer version and distribution generation in format 3 of `_manifest.json`. The published `builtWithEve` field carries that native producer version; `contractMajor` is currently 0. A consuming Adam release must be at least as new by semantic version precedence and explicitly support that generation. Build against the oldest release you support, then test the same distribution on newer consumers.

Discovery checks this metadata before loading authored extension code. Epoch-based formats 1 and 2 require rebuilding and republishing; unsupported generations or newer producers report upgrade/rebuild guidance. Package peer ranges do not override this admission. `build.externalDependencies` remains part of the distribution contract.

## What to read next

- [Tools](./tools/overview.md): static tools, approval, and tool output
- [Dynamic capabilities](./guides/dynamic-capabilities.md): dynamic connections, tools, skills, and instructions
- [Instructions](./instructions.md): static and Rust-authored instructions
- [Skills](./skills.md): package procedures and supporting files
- [Connections](./connections/overview.md): integrate external services
- [Channels](./channels/overview.md): receive messages and expose routes
- [Schedules](./schedules.md): run the agent on a cron cadence
- [Subagents](./subagents/index.md): delegate to declared specialists
- [Hooks](./guides/hooks.md): observe agent events
