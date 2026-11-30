# adam

`adam` is a Rust reimplementation of Vercel's [eve](https://github.com/vercel/eve) agent framework, targeting full
feature parity: the same durable session model, the same `/eve/v1` wire protocol, the same channels, connections,
sandboxing, evals, and tracing — as a single self-hosted binary instead of a Node/TypeScript service.

- **No TypeScript or JavaScript in the source tree.** Everything is Rust, one crate per eve component (see the
  [crate map](#crate-map) below). The one JS-shaped artifact is `adam-web`'s `wasm-bindgen` glue, which is a build
  output of compiling Rust to WASM, not carried-over TypeScript.
- **Wire-compatible with eve clients.** Routes stay at `/eve/v1/*`, headers stay `x-eve-*`, context keys stay
  `eve.*`, hook tokens stay `eve:inbox:v1:...`, and manifest `kind` strings are unchanged, so eve's recorded
  fixtures, its client SDKs, and any existing eve-speaking integration keep working against an adam server.
- **Self-hosted, single binary.** `adam build` / `adam start` produce one compiled binary that serves the agent;
  there is no separate build service, no Vercel-specific deploy path required (Docker and systemd are the built-in
  `adam link`/`adam deploy` targets), and durable session/workflow state lives in SQLite (default) or Postgres
  instead of a hosted "World".
- **Own durable workflow engine (`adam-workflow`)**, replay-based like eve's `@workflow/*` "World", backing
  sessions, workflow-tool runs, subagent execution, and the other ~59 step bodies eve implements over its hosted
  workflow platform.

See [`docs/PLAN.md`](docs/PLAN.md) for the full design (global decisions, crate-by-crate eve source mapping) and
[`docs/PARITY.md`](docs/PARITY.md) for a feature-by-feature parity checklist against eve, including open gaps.

## Install

adam is distributed from its GitHub repository, [`gethamster/adam`](https://github.com/gethamster/adam), which is
private: you need read access to it, both to download the CLI and for `cargo` to fetch the adam crates a generated
project depends on.

### 1. Download the CLI

Each `vX.Y.Z` tag publishes a GitHub Release with an `adam` binary for `aarch64-apple-darwin`,
`x86_64-apple-darwin`, `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, plus SHA-256 sums. With the
[GitHub CLI](https://cli.github.com/) (which handles the private-repo auth):

```bash
VERSION=v0.1.0                       # the release you want
TARGET=aarch64-apple-darwin          # or x86_64-apple-darwin, x86_64-unknown-linux-gnu, aarch64-unknown-linux-gnu
gh release download "$VERSION" --repo gethamster/adam --pattern "adam-$VERSION-$TARGET.tar.gz*"
shasum -a 256 -c "adam-$VERSION-$TARGET.tar.gz.sha256"
tar -xzf "adam-$VERSION-$TARGET.tar.gz"
install -m 0755 "adam-$VERSION-$TARGET/adam" ~/.local/bin/adam   # any directory on your PATH
adam --version
```

Or build it from a checkout: `cargo install --locked --path crates/adam-cli`.

### 2. Let cargo read the private repository

`adam init` writes git dependencies pinned to the CLI's own release tag:

```toml
[dependencies]
adam = { git = "https://github.com/gethamster/adam", tag = "v0.1.0" }

[build-dependencies]
adam-build = { git = "https://github.com/gethamster/adam", tag = "v0.1.0" }
```

`cargo` must be able to clone that repository. The simplest setup uses your existing git credentials: tell cargo
to fetch through the `git` CLI and make sure `git clone https://github.com/gethamster/adam` works (for example
after `gh auth setup-git`):

```toml
# ~/.cargo/config.toml
[net]
git-fetch-with-cli = true
```

(or `export CARGO_NET_GIT_FETCH_WITH_CLI=true`). In CI, use a token with read access to the repository — a
fine-grained personal access token with *Contents: read* on `gethamster/adam`, or a GitHub App token — and rewrite
GitHub URLs to carry it for the build step only, without writing it to disk:

```bash
export CARGO_NET_GIT_FETCH_WITH_CLI=true
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0="url.https://x-access-token:${GITHUB_TOKEN}@github.com/.insteadOf"
export GIT_CONFIG_VALUE_0="https://github.com/"
cargo build --release --locked
```

On GitHub Actions the workflow's own `GITHUB_TOKEN` only reads the repository it runs in, so a project that lives
in another repository needs one of the tokens above, stored as an Actions secret.

### 3. Create a project

```bash
adam init my-agent
```

The official registry that `adam add` and the `/add` panel install from is built into the CLI, so browsing and
installing registry items works offline and always matches the CLI version. `ADAM_DEV_OFFICIAL_REGISTRY_URL`
points it at a hosted registry (an `https://` URL) or a local registry directory (a path) instead.

To develop against a local adam checkout instead of a release, set `ADAM_LOCAL_PATH` (or pass `--adam-path`):
`adam init` and `adam extension init` then write `{ path = "<checkout>/crates/..." }` dependencies.

```bash
ADAM_LOCAL_PATH=~/code/adam adam init my-agent
```

### Docker builds

The `Dockerfile` that `adam deploy` generates fetches the adam crates inside the build, reading a GitHub token
from a [BuildKit secret](https://docs.docker.com/build/building/secrets/) named `github_token`. The secret is
mounted only into the `cargo build` step and never lands in an image layer, the build cache, or a git config file:

```bash
GITHUB_TOKEN=... docker build --secret id=github_token,env=GITHUB_TOKEN -t my-agent .
GITHUB_TOKEN=... docker compose build        # compose.yaml forwards the same secret
flyctl deploy --build-secret github_token="$GITHUB_TOKEN"
```

In CI, pass the same secret from the CI secret store, for example with `docker/build-push-action`:
`secrets: github_token=${{ secrets.ADAM_REPO_TOKEN }}`.

## Quick start

```bash
# Create a new agent: scaffolds the crate, runs `cargo fetch`, initializes Git,
# then opens the terminal UI (`/login` connects a model if none is ready).
# `adam init .` adds an agent to an existing crate instead.
adam init my-agent
cd my-agent

# Later: the dev server with file watcher, hot rebuild, and terminal UI
adam dev

# Or run without the interactive UI
adam dev --no-ui

# Build a release binary
adam build --release

# Build and serve it in the foreground
adam start --release

# Invoke the agent from a script, no terminal UI
adam invoke "hello"

# Run its evals
adam eval

# Inspect local traces / logs
adam traces
adam logs
```

Other `adam` subcommands: `set` (change the root agent's model/reasoning), `channels` (manage user-authored
channels), `extension` (package a reusable extension), `add` / `registry` (install from the adam registry),
`integration` (set up a connection/channel integration), `link` / `deploy` (wire up and deploy to Docker or
systemd), `acp` (serve the agent over Agent Client Protocol v1 on stdio), `telemetry` (enable/disable CLI
telemetry), `info` (print resolved app info).

The compiled agent binary itself (built by `adam build`) is a separate program from the `adam` CLI, with its own
subcommands: `serve` (run the HTTP host), `adam-worker` (background worker), `adam-invoke` (headless invocation),
`adam-compile` (freeze the compiled manifest), `adam-info`.

## Crate map

One crate per eve component (`crates/*`); descriptions below are each crate's own `Cargo.toml` description.

**Foundations & authoring**
- `adam-protocol` — wire vocabulary of the `/eve/v1` protocol: stream events (v25), commands, actions, routes, NDJSON framing.
- `adam-definitions` — authored definition types: agents, tools, channels, skills, schedules, connections, memory, sandboxes, extensions, the linked manifest.
- `adam-discover` — filesystem discovery for adam agents: scans an authored agent directory into the versioned discovery manifest.
- `adam-compiler` — composes discovered and framework sources into the versioned compiled agent manifest.
- `adam-macros` — authoring macros (`#[tool]`, `agent!`, `channel!`, `skill!`, `dynamic!`, `main!`, …) that expand to `__adam_default() -> adam::Export`.
- `adam-build` — build-script support: runs discovery over `agent/`, links slot modules, embeds markdown/skill/workspace resources.
- `adam-catalog` — canonical identity registry for adam integrations (channels, connections, extensions, instrumentation, memory).
- `adam-conformance-tests` — checks the exported protocol event inventory.

**Runtime core**
- `adam-workflow` — durable, replay-based workflow engine: journaled steps, hooks, sleeps and per-run streams over a pluggable store (memory, SQLite, Postgres).
- `adam-context` — keyed durable and virtual execution context: typed context keys, ambient scope, serialization at step boundaries.
- `adam-tasks` — executor-neutral task kernel: status transitions, task ids, inbox tokens, workflow tool run registry, delivery policy.
- `adam-session` — the durable session tier: session entry workflow, inbox, input admission/steering, turn loop and turn step, timeouts, workflow-tool runs.
- `adam-harness` — the one-model-step harness: tool set assembly, streaming model calls with inline tool execution, approvals/HITL parks, session limits, compaction, recovery.
- `adam-runtime` — resolves the compiled manifest into the runtime-owned agent graph: tool/hook/subagent/sandbox/channel registries, prompt composition, model resolution.
- `adam-model` — streaming language-model client: Anthropic Messages, OpenAI Chat/Responses, OpenAI-compatible gateways, mock models, pricing, the auto model router.
- `adam-tools` — framework tools with eve's schemas: bash, read_file, write_file, glob, grep, todo, web_fetch, web_search, load_skill, ask_question, sleep, agent, agent_router, connection_search, task_cancel, workflow.
- `adam-workflow-program` — the provided `workflow` tool's generated-program runtime: a side-effect-free JavaScript sandbox (QuickJS via `rquickjs`) that parks on host bridge calls, plus the signed continuation and durable program loop.
- `adam-subagents` — subagent dispatch, HITL proxy and child-session runtime.
- `adam-memory` — memory providers, `MemoryDocumentBackend` (in-memory/lazy/fs/sqlite/object_store), memory lifecycle dispatchers.

**Host & channels**
- `adam-host` — the axum HTTP host: `/eve/v1` routes, channel route plan, workspace mounts, cron scheduler, dev routes, health/info.
- `adam-axum` — embeds an adam agent's router inside an existing axum/tower application.
- `adam-channel` — channel runtime surface: route handlers, adapters with durable state, sessions, cross-channel delivery, the `Runtime` ingress trait.
- `adam-channel-auth` — route-level HTTP auth: Basic, HMAC/ECDSA JWTs, OIDC + JWKS, Vercel OIDC, IP allow lists.
- `adam-channel-eve` — the canonical eve HTTP channel: session create/send/cancel/compact/clear/reset/stream routes.
- `adam-channel-slack`, `adam-channel-discord`, `adam-channel-github`, `adam-channel-teams`, `adam-channel-telegram`,
  `adam-channel-linear`, `adam-channel-twilio`, `adam-channel-chat`, `adam-channel-linq`, `adam-channel-photon`,
  `adam-channel-mcp` — one channel adapter each, ported from `public/channels/*`.
- `adam-chat-adapter`, `adam-chat-adapter-linq`, `adam-chat-adapter-imessage` — the `ChatAdapter` trait family backing the chat-sdk-style channels.

**Connections, OAuth, sandboxing**
- `adam-connections` — MCP client and OpenAPI connection clients, per-session connection registry, scoped authorization with interactive OAuth park/resume.
- `adam-oauth` — OAuth broker: stable callback redirect, PKCE, RFC 9728/8414/7591 discovery + DCR, encrypted SQLite token vault, single-flight refresh.
- `adam-sandbox` — sandbox lifecycle orchestration: backend registry, live-handle cache, workspace/skills seeding, template prewarm.
- `adam-sandbox-docker`, `adam-sandbox-microvm`, `adam-sandbox-shell`, `adam-sandbox-process`, `adam-sandbox-egress` — concrete sandbox backends (docker → microvm → shell chain, `process` for dev) and the shared TLS egress proxy.

**Tooling & ops**
- `adam-cli` — the `adam` command line: every eve CLI command, including the `dev` supervisor.
- `adam-tui` — the `adam dev` terminal UI: transcript, line editor, slash commands, pickers, HITL panels, trace viewer, setup wizard.
- `adam-client` — Rust client SDK for eve's `/eve/v1` HTTP surface (NDJSON parsing, reconnect/resume, message reducer), with a `wasm` feature.
- `adam-web` — Leptos CSR chat UI compiled to WASM.
- `adam-evals` — the eve eval framework in Rust: assertions, scores, LLM-as-judge, console/JUnit/Braintrust/Datadog reporters, deterministic mock model.
- `adam-tracing` — OpenTelemetry integration: content-filtering/agent-trace span processors, local trace store with retention.
- `adam-instrumentation` / `adam-instrumentation-runtime` — the instrumentation event bus and its process-level runtime wiring.
- `adam-setup` — interactive/headless setup wizard: boxes, flows, integration codegen, scaffold, deploy targets, `link`.
- `adam-self-modification` — the agent editing its own source: sandboxed git workspace, cargo validation, GitHub draft-PR publisher.
- `adam-source-change` — AST-guided edits of an agent's `agent.rs` for `adam set --model` and the TUI model picker.
- `adam-registry` — shadcn-style registry client (`adam add`, `adam registry`).
- `adam-extension` — producer-side extension packaging (`adam extension init|build`).
- `adam-acp` / `adam-acp-buzz` — Agent Client Protocol v1 stdio bridge, and the Buzz-specific ACP proxy.
- `adam` — the facade crate: authoring types, macros, framework tools, model helpers, and the binary entry point every adam agent crate depends on.

## Releasing

Releases are cut by pushing a `vX.Y.Z` tag; `.github/workflows/release.yml` then builds the `adam` CLI for the four
supported targets and publishes a GitHub Release with the tarballs and SHA-256 sums. The tag is also what generated
projects depend on (`tag = "v<CLI version>"`), so every workspace crate version must equal the tag:

1. Set `[workspace.package] version = "X.Y.Z"` in the root `Cargo.toml` and merge it to `main`.
2. Check the versions against the tag: `cargo run -p xtask -- check-release-version --tag vX.Y.Z` (the workflow's
   first job runs the same check and stops the release on a mismatch).
3. `git tag vX.Y.Z && git push origin vX.Y.Z`.

A tag with a pre-release suffix (`v0.2.0-rc.1`) publishes a pre-release.

## Gates

Use the checks relevant to the changed behavior:

```bash
cargo run -p xtask -- prepare-extensions  # (re)build extension fixtures' dist/ after editing their source
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
cargo run -p xtask -- check-deps      # import-direction guard
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo test -p docs-snippets           # compile-checks every Rust sample in docs/
cargo run -p xtask -- e2e             # builds every e2e/fixtures/* agent and runs its evals
cargo run -p xtask -- e2e --fixture agent-tools   # one fixture (repeatable; also for `conformance`)
cargo run -p xtask -- soak --minutes 5
cargo run -p xtask -- ci              # all of the above in CI order (.github/workflows/ci.yml mirrors it)
```

`xtask prepare-extensions` runs `adam extension build` for every extension fixture under `e2e/fixtures/` (in
dependency order) so consuming fixtures find their gitignored `dist/`; `e2e`, `conformance`, and `ci` run it
automatically. An extension fixture's build script also builds a missing `dist/` itself, so a fresh clone's
`cargo check --workspace` works without it. It never rebuilds an existing `dist/`, so rerun `prepare-extensions`
after editing an extension's source. To run one fixture's evals by hand, run its evals binary from the fixture directory with a fresh
store: `cd e2e/fixtures/<fixture> && ADAM_DB=/tmp/<fixture>.db cargo run -q -p <fixture>-evals`. Run fixtures one
at a time; concurrent runs starve each other into timeouts.

For a single crate during development, prefer the scoped forms (`cargo check -p <crate>`, `cargo test -p <crate>`,
`cargo clippy -p <crate> --all-targets -- -D warnings`) — the full workspace is large (140+ members, including about
40 fixture crates).

### Build economy

`target/` grows fast with this many fixture crates. The root `Cargo.toml` sets `debug = "line-tables-only"` for the
dev and test profiles, so backtraces still resolve without full DWARF. On top of that:

- Set `CARGO_INCREMENTAL=0` for one-shot or automated builds; incremental caches are the largest part of `target/`.
  (`.cargo/config.toml` leaves incremental on, because fixture-eval loops rely on fast rebuilds.)
- `rm -rf target/debug/incremental` is always safe; it deletes only incremental caches.
- Between fixture sweeps, `cargo clean -p <fixture>-agent` rather than a workspace-wide `cargo clean`.
- A killed build can leave an idle `rustc` holding the build lock; find it with `ps aux | grep rustc` and kill it.

Porting tests: eve's own tests are ported 1:1 as Rust tests alongside each feature rather than re-derived, so a
failing adam test should point at a concrete eve behavior that broke.

## Documentation

- [`docs/`](docs) — the public docs shipped to agent authors (project structure, getting started, tools, channels,
  connections, skills, memory, evals, protocols, guides, patterns, reference).
- [`docs/PLAN.md`](docs/PLAN.md) — the design plan: eve architecture notes, the crate map with eve source mappings,
  and the 14 global decisions that resolve cross-cutting questions (build.rs-based authoring, the durable workflow
  engine, sandbox backend chain, OAuth broker, wire-name preservation, import-direction guards, …).
- [`docs/PARITY.md`](docs/PARITY.md) — feature-by-feature parity checklist against eve: what's ported, what's
  partial (with the exact gap), what's missing, and what's in progress.
- [Historical porting handoff](https://github.com/gethamster/oss-adam/blob/f03866d7/HANDOFF.md) — retained evidence from the completed porting campaign.

## License

Hamster-authored work and modifications are source-available under the
[Apache License 2.0 with Commons Clause License Condition v1.0](LICENSE).
The Commons Clause restricts selling the software as defined in that license;
this combination is not an OSI-approved open source license. Separately licensed
upstream and third-party materials retain their existing licenses and notices:
Adam began as a Rust port of Vercel's [eve](https://github.com/vercel/eve), and
[NOTICE](NOTICE) credits eve and the other upstream projects ported here.
Licenses already granted for earlier versions remain in effect.
