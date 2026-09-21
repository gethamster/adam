---
title: "Add Integrations"
description: "Discover and install extensions and other integrations from adam's official catalog and third-party sources."
contentType: "How-to"
---

adam keeps eve's registry item format — a Cargo-flavored [shadcn registry](https://ui.shadcn.com/docs/registry) shape (`RegistryItem`: `name`, `type`, `dependencies` as crate specs instead of npm packages, `files[].target`, a `meta.adam` block for compatibility and setup hooks) — and a real, substantial library, `adam-registry`, that implements item resolution, dependency-spec editing, and a transactional install (`adam_registry::add::add_item`). **What is missing is the `adam-cli` subcommand that calls it.** `adam-cli` implements `init`, `build`, `start`, `dev`, `info`, and `set` today; it does not yet implement `add`, `registry list|search|view|add`, or `extension init|build`. This page documents both halves honestly: the real library and format, and the CLI gap you work around until it lands.

## Install an integration today

There is no `adam add` yet. Install an integration the way you'd add any other Rust dependency, then wire it into an agent slot by hand:

1. Add the integration's crate to `Cargo.toml` (for example `adam-channel-slack`, `adam-connections`, or a third-party crate).
2. Write the matching slot file under `agent/channels/`, `agent/connections/`, `agent/instrumentation/`, or `agent/extensions/`, calling into that crate's API — [Channels](./channels/overview.md) shows the `adam::export!`-based pattern channels use today (there is no `channel!` macro yet), and [Extensions](./extensions.md) shows `adam::mount!` for a packaged extension crate.
3. Set any required environment variables (API keys, webhook secrets) before running the agent.

Browse what's cataloged with `adam_catalog::catalog()` (real, compiled from `crates/adam-catalog/catalog.toml`, 93 entries: 28 channels, 45 connections, 8 extensions, 8 instrumentation, 4 memory — kept in step with eve's own catalog entry-for-entry):

```rust
pub fn channel_slugs() -> Vec<&'static str> {
    adam_catalog::catalog()
        .channels()
        .map(|entry| entry.slug.as_str())
        .collect()
}

pub fn describe(slug: &str) -> Option<&'static str> {
    adam_catalog::catalog()
        .get(slug)
        .map(|entry| entry.tagline.as_str())
}
```

`catalog().channels()` / `.connections()` / `.extensions()` / `.instrumentation()` / `.memory()` iterate one kind; `.get(slug)` looks up a single entry, and each entry carries its `slug`, human `name`, `kind`, one-line `tagline`, `surfaces` (which install/discovery surfaces it supports today), and, for connections, its `ConnectionIdentity` (MCP or OpenAPI transport). This is the same data a future `adam registry list`/`search`/`view` would read from — it's just not wired to the CLI yet.

## What `adam-registry` already does

`adam_registry::add::add_item(options)` is a complete port of eve's `installRegistryItem` core logic (address resolution, `meta.adam.requires` semver compatibility check against the host adam version, dependency-spec editing into `Cargo.toml`, a transactional file install, and surfacing any `declared_setups` for the caller to run) minus the interactive prompter/wizard layer — that belongs to `adam-setup`, whose `SetupBox`/`Asker`/`Prompter`/runner architecture exists (`crates/adam-setup/src/{step,ask,prompter,runner,env,cli}.rs`) but has no concrete integration flows (login, provider, model, Slack app provisioning, ...) wired up yet, and `adam-cli init` does not call into it.

Concretely, once a CLI subcommand exists to drive it, the shape will match eve closely:

```bash
adam add channel/linear
adam add extension/agent-browser
adam add instrumentation/braintrust
adam add memory/file
```

`AddOptions { overwrite, host_adam_version }` and `AddOutcome { installed_files, added_dependencies, declared_setups }` are the real Rust types the future subcommand will pass and read; if you're comfortable calling a library crate directly from your own tooling in the meantime, `adam-registry` is production-quality code you can depend on today, even without a CLI front end.

## Registry item format

An adam registry item is the same document shape as an eve one, with `dependencies` written as Cargo specs instead of npm ones:

```json title="registry.json"
{
  "$schema": "https://ui.shadcn.com/schema/registry.json",
  "name": "acme",
  "homepage": "https://registry.acme.com",
  "items": [
    {
      "name": "analytics",
      "type": "registry:item",
      "title": "Acme Analytics",
      "description": "Add Acme analytics tools to an adam agent.",
      "dependencies": ["acme-adam-analytics@^1"],
      "files": [
        {
          "path": "registry/analytics.rs",
          "type": "registry:file",
          "target": "agent/extensions/analytics.rs"
        }
      ],
      "meta": {
        "adam": {
          "requires": ">=0.1.0"
        }
      }
    }
  ]
}
```

`files[].target` is relative to the root of the adam project that installs the item, exactly as in eve. `meta.adam.requires` is a semver range checked against the host adam version; `meta.adam.setup` declares setup commands (`{ package, bin, args }`) a future CLI runs after install, mirroring eve's declared setup flows. `meta.adam.install` is kept as a raw JSON passthrough for round-tripping — cargo has no equivalent of pnpm's "approve build scripts" gate (`build.rs` always runs), so adam-registry does not enforce or prompt for it; that's a deliberate, documented scope cut, not an oversight.

## Choose trusted sources

Integrations can add dependencies and write files. Add sources you trust, inspect an integration's registry item before installing it, and review the resulting project diff before you run the agent — same guidance as eve, and it matters just as much here: a Cargo dependency runs its `build.rs` unconditionally, and generated agent slot files run inside your process, not a sandbox.

## What to read next

- [Extensions](./extensions.md): configure and override mounted extension crates with `adam::mount!`
- [Channels](./channels/overview.md): the `adam::export!`-based pattern channel integrations use until `channel!` exists
- [Responsible use](./responsible-use.md): safeguards to review before installing anything with production access
