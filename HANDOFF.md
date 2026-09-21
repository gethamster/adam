# adam handoff — status as of 2026-09-20

`adam` is a Rust reimplementation of Vercel's `eve` agent framework (https://github.com/vercel/eve), built in this
cargo workspace to the plan in `docs/PLAN.md` (copied from the original plan file). Non-negotiable constraints from
the project owner: **full feature parity with eve, zero TypeScript in the repo, wire names stay `eve`**
(`/eve/v1/*`, `x-eve-*`, context keys `eve.*`, workflow ids `workflow//eve//…`), self-hosted single binary with
SQLite or Postgres, one crate per eve component.

There is **no git remote**; the repository lives at `/Users/andrew/code/adam` (55 commits on `main`). The eve
reference checkout used for porting was a scratchpad clone; re-clone with
`git clone --depth 1 https://github.com/vercel/eve.git` and set `ADAM_EVE_CLONE` for the tests that gate on it.

## Gates (run these; all were green for every committed crate at commit time)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
cargo run -p xtask -- check-deps      # import-direction guard (decision 14 in docs/PLAN.md)
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo run -p xtask -- e2e             # builds every e2e/fixtures/* agent and runs its evals
cargo run -p xtask -- soak --minutes 5
cargo run -p xtask -- ci              # all of the above in CI order (.github/workflows/ci.yml mirrors it)
```

Notes: builds are large (60 crates); the shared `target/` reached 225 GB during parallel work — `cargo clean` is
safe when nothing else is building. clippy.toml bans wall-clock/sleep/env/random calls outside injected seams;
crates that must touch them carry a justified crate-level `#![allow(clippy::disallowed_methods)]`.

## Done (committed, tests + clippy green)

| Area | Crates | Notes |
|---|---|---|
| Wire + authoring | adam-protocol, adam-definitions, adam-catalog, adam-discover, adam-compiler, adam-macros, adam-build, adam-source-change, adam-tools | Protocol v25 union, discovery v15, compiled manifest v50 with goldens; `#[adam::tool]`, `agent!`, `channel!`, … expand to `__adam_default()`; build.rs links slots. |
| Engine + context | adam-workflow, adam-context, adam-tasks | Replay-based durable engine; MemoryStore, SqliteStore (BEGIN IMMEDIATE), PostgresStore (SKIP LOCKED + LISTEN/NOTIFY); retention sweeper; cooperative worker stop; chaos tests; `xtask soak`. |
| Model | adam-model | Streaming Anthropic/OpenAI/Gemini/gateway clients, MockModel + scripted mock catalog (`ADAM_MOCK_SCRIPT`), pricing, auto router. |
| Harness | adam-harness | Full `harness/*` port (532 tests): tool loop, ordered emission, approvals/HITL parks, session limits, compaction, recovery, background tools, dynamic tools, agent handles. |
| Runtime + session + host | adam-runtime (incl. `lifecycles/`), adam-session, adam-host, adam-channel, adam-channel-auth, adam-channel-eve, adam-axum, adam (facade) | `serve`/`adam-worker`/`adam-invoke`/`adam-info`; Phase 3 gate proven: `POST /eve/v1/session` → leased v25 NDJSON with the exact eve event sequence, send/cancel/reset/clear/compact, `?startIndex=-1`, CORS preflight from the route plan, session timeout, SIGKILL-mid-turn recovery on SQLite. Sandbox rehydrated per step; memory lifecycle proven end to end; instrumentation runtime installed at boot. |
| Subagents + connections | adam-subagents, adam-connections, adam-oauth | Local/remote dispatch, HITL proxy, callback + task-input routes, MCP client (SSE fallback), OpenAPI toolsets, scoped auth, OAuth broker with PKCE/DCR/vault. **Boot wiring into `serve` is in flight (see below).** |
| Channels | eve, discord, telegram, twilio, teams, github, linear, slack (438 tests), chat (+ Chat SDK adapter tier), linq, photon/iMessage, mcp | All ported file-for-file with signature/HITL/attachment tests. |
| Sandbox | adam-sandbox, -docker, -process, -shell (brush-core bash), -egress (TLS proxy + CA), -microvm (Firecracker) | Backend registry docker → microvm → shell; `process` under `--dev`. |
| Memory | adam-memory | file memory v1, backends in-memory/lazy/fs/sqlite/object_store, lifecycle dispatchers, memory tools via dynamic-tool resolver. |
| Observability | adam-instrumentation, adam-tracing, adam-instrumentation-runtime | 30-tag event union, dispatcher, OTel processors/exporters, local `.adam/traces` store, eve span tree verified by test. |
| Tooling | adam-client (+ wasm feature), adam-cli (every eve command + `dev` supervisor with proxy/watcher/rebuild swap), adam-tui (ratatui port; 27 scenario snapshots on disk), adam-evals (full assertion API, reporters, runner, golden conformance), adam-acp, adam-acp-buzz, adam-registry, adam-extension, adam-setup (wizard, flows, integrations codegen, deploy targets), adam-self-modification, adam-web (Leptos CSR UI; `trunk build` in crates/adam-web) | |
| Docs + gates | docs/ (92 pages, snippets compile-checked in `docs/snippets`), deny.toml, `.github/workflows/ci.yml`, adam-conformance-tests (schema drift), security test sweep | |

## In flight at handoff (files on disk, may not be green; see the WIP checkpoint commit)

1. **Facade integration (crates/adam/src/serve.rs, adam-host, adam-session, e2e/fixtures/{subagent,connections})** —
   wiring `adam_subagents::runtime::install_subagent_runtime`, `dynamic_subagent_tools_fn`, the callback/task-input
   route handlers and the remote stream-headers resolver; building the `ConnectionRegistry` from resolved
   connections and installing `install_connection_registry` / `install_tool_authorization_factory` per step; mounting
   the connection callback and `/eve/v1/oauth/callback` routes with the broker/vault under `.adam/`;
   `ADAM_STORE=postgres://…` + `Engine::run_sweeper` at boot; `set_local_dev_capability` for self-modification.
   Also owed from this slice: **the session send route must return the delivery id** (`adam-client` fails a second
   `send` with "Message route did not return a delivery id"), and **`register_workflow_tools` is never called at boot**
   (every `#[adam::workflow_tool]` call fails "not registered as a workflow in this deployment").
2. **Dynamic-resolver boot gaps** — fixed on branch `claude/sleepy-chandrasekhar-fa93eb`: the step context scope
   wiped the (virtual) connection registry before the first model call, so `connection_search` never resolved
   (`ConnectionProvider` in adam-session now installs it inside the scope, eve's `connectionProvider`); the event
   sink swallowed lifecycle errors, hiding the real `dynamic!(model {…})` failure (now propagated, and the
   `eve-mock` instance is accepted at durable scopes); `CALLBACK_BASE_URL_KEY` was never set (installed from
   `serve` via `workflow_callback_url::install_deployment_origin`); `WorkflowBodyContext::get_token`/`require_auth`
   run eve's step.ts sign-in loop (`tools/workflow/step_auth.rs`) with the owner proxying `authorization-request`.
   Proof: `agent-workflow-tools` evals `connection-search.authorization` + `step-auth.*` and `agent-dynamic-model-session`.
3. **adam-setup** — last pass in progress: Slack `chooseConnector` port into `prepare_slack_setup` and exercising the
   `select_app`/`await_choice` interactive race branches with the ~16 interactive eve scenarios; then fmt/clippy/tests.
4. **adam-tui** — 27 scenario snapshots were being regenerated (`tests/snapshots/*.snap`); `run_loop.rs`,
   `screen.rs`, `terminal_renderer.rs`, `mock.rs` have uncommitted edits. Re-run `cargo test -p adam-tui` and accept or
   fix snapshots with `cargo insta`.
5. **e2e fixtures + conformance** — 31 fixture dirs exist (all 28 eve capability agents re-authored plus hello, memory,
   subagent, connections) with ~170 `*.eval.rs` files. Known state: `agent-tools-hitl`, `agent-tools-hitl-openai`,
   `agent-background-tools`, `agent-skills`, `agent-router` evals were mid-verification; many evals are
   `t.skip`/`#[ignore]` pending items 1–2 above (each skip names the missing feature). `e2e/matrix.toml` and
   `xtask e2e`/`xtask conformance` exist; goldens exist only for agent-router and agent-skills. The eval spawner now
   starts targets with `serve --dev` (commit 0118edb) — remove per-fixture `agent/channels/eve.rs` auth workarounds
   that exist only for the old 401. `e2e/fixtures/agent-agent-tool-controls` has a missing
   `use adam_evals::EvalAssertions;` that breaks the matrix run.

## Left to do after the in-flight items land

- Re-enable the two `#[ignore]`d docs snippet tests (`docs/snippets/src/guides/client/{continuations,streaming}.rs`)
  against the settled adam-client API; rustdoc gate on the late crates (tui, setup, web, slack, microvm, fixtures).
- Wire adam-cli's `SetupBridge`/`TuiBridge` defaults to adam-setup and adam-tui (two `Box::new(...)` sites in
  `crates/adam-cli/src/main.rs`); add the TUI-only `dev` flags and `invoke --resume/--json-schema`; interactive `init`.
- Slack socket-mode feature (Phase 7 optional); `adam-tracing` durable `AgentTraceStateStore` beyond in-memory.
- Postgres e2e (`ADAM_TEST_POSTGRES_URL`) run of the fixtures; nightly real-model eval job (secrets).
- Parity checklist pass over the plan's "Everything else eve ships" list; README at repo root.
- Housekeeping: `cargo clean` (target dir is huge), remove `target/*-verify` scratch target dirs left by agents.

## Conventions the next person should keep

- Commit per crate/milestone once `cargo test -p`, `clippy -D warnings`, `fmt` and `check-deps` pass; trailer
  `Co-Authored-By: Claude Fable 5.1 <noreply@anthropic.com>` was used for the AI-authored commits.
- New crate dirs must get `Cargo.toml` + `src/lib.rs` (or `main.rs`) first — a half-scaffolded member breaks
  `cargo metadata` for the whole workspace.
- Agents/automation: one worker per crate, no nested fan-out, foreground builds; more than ~6 concurrent cargo
  processes only serialize on the target-dir lock.
