---
title: "Add Integrations"
description: "Discover and install extensions and other integrations from adam's official catalog and third-party sources."
contentType: "How-to"
---

adam keeps eve's registry item format — a Cargo-flavored [shadcn registry](https://ui.shadcn.com/docs/registry) shape (`RegistryItem`: `name`, `type`, `dependencies` as crate specs instead of npm packages, `files[].target`, a `meta.adam` block for compatibility and setup hooks) — implemented by the `adam-registry` crate and driven from the CLI and the terminal UI.

## Install an integration

In `adam dev`, run `/add` to open one searchable catalog of channels, connections, extensions, and integrations; select an item to install it and run its setup. From a shell, pass an item address:

```bash
adam add channel/linear
adam add extension/agent-browser
adam add instrumentation/braintrust
adam add memory/file
```

`adam add` resolves the address (relative addresses use the official adam registry, which is built into the CLI: its index and item files come from `crates/adam-registry/registry/`, so it works offline and always matches the CLI version; set `ADAM_DEV_OFFICIAL_REGISTRY_URL` to an `https://` registry or a local directory in the same layout to override it), checks the item's `meta.adam.requires` adam-version range, adds its crate dependencies to `Cargo.toml`, installs its files transactionally (pass `--overwrite` to replace existing files), and lists any setup flows the item declares. Run a declared flow with `adam integration setup <kind>`, adding `--non-interactive` and repeatable `--answer key=value` in CI; `adam integration list` shows the built-in flows. Do not put secrets in command-line answers; use the integration's documented environment variable.

Browse and search catalogs with `adam registry`:

```bash
adam registry list [--registry <source>] [--json]
adam registry search browser [--registry <source>] [--limit <n>] [--json]
adam registry view @acme/my-extension [--json]
adam registry add @acme=https://example.com/r/{name}.json
```

You can still install an integration by hand: add its crate to `Cargo.toml`, write the matching slot file under `agent/channels/`, `agent/connections/`, `agent/instrumentation/`, or `agent/extensions/` ([Channels](./channels/overview.md) and [Extensions](./extensions.md) show the patterns), and set any required environment variables.

The official catalog is also available as data through `adam_catalog::catalog()` (compiled from `crates/adam-catalog/catalog.toml`, 93 entries: 28 channels, 45 connections, 8 extensions, 8 instrumentation, 4 memory — kept in step with eve's own catalog entry-for-entry):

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

`catalog().channels()` / `.connections()` / `.extensions()` / `.instrumentation()` / `.memory()` iterate one kind; `.get(slug)` looks up a single entry, and each entry carries its `slug`, human `name`, `kind`, one-line `tagline`, `surfaces` (which install/discovery surfaces it supports today), and, for connections, its `ConnectionIdentity` (MCP or OpenAPI transport).

To drive installs from your own tooling, call `adam_registry::add::add_item` directly: `AddOptions { overwrite, host_adam_version }` in, `AddOutcome { installed_files, added_dependencies, declared_setups }` out.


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

`files[].target` is relative to the root of the adam project that installs the item, exactly as in eve. `meta.adam.requires` is a semver range checked against the host adam version; `meta.adam.setup` declares setup commands (`{ package, bin, args }`) that `adam add` reports and `/add` runs after install, mirroring eve's declared setup flows. `meta.adam.install` is kept as a raw JSON passthrough for round-tripping — cargo has no equivalent of pnpm's "approve build scripts" gate (`build.rs` always runs), so adam-registry does not enforce or prompt for it; that's a deliberate, documented scope cut, not an oversight.

## Choose trusted sources

Integrations can add dependencies and write files. Add sources you trust, inspect an integration's registry item before installing it, and review the resulting project diff before you run the agent — same guidance as eve, and it matters just as much here: a Cargo dependency runs its `build.rs` unconditionally, and generated agent slot files run inside your process, not a sandbox.

## What to read next

- [Extensions](./extensions.md): configure and override mounted extension crates with `adam::mount!`
- [Channels](./channels/overview.md): the `adam::export!`-based pattern channel integrations use until `channel!` exists
- [Responsible use](./responsible-use.md): safeguards to review before installing anything with production access
