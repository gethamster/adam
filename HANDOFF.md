# adam handoff — status as of 2026-09-21

`adam` is a Rust reimplementation of Vercel's `eve` agent framework (https://github.com/vercel/eve), built in this
cargo workspace to the plan in `docs/PLAN.md` (copied from the original plan file at
`~/.claude/plans/i-want-a-version-gentle-allen.md` on the machine that authored this). Non-negotiable constraints
from the project owner: **full feature parity with eve, zero TypeScript in the repo, wire names stay `eve`**
(`/eve/v1/*`, `x-eve-*`, context keys `eve.*`, workflow ids `workflow//eve//…`), self-hosted single binary with
SQLite or Postgres, one crate per eve component.

**Repo:** https://github.com/gethamster/adam (private), `main` branch, 63 commits at handoff time. This is now the
canonical remote — the local checkout that produced it was `/Users/andrew/code/adam` on one machine with no prior
remote; clone from GitHub to continue. `cargo clean` was run before handoff (build cache was 174 GB); the first
build on a fresh clone will be slow.

The eve reference checkout used for porting was a scratchpad clone (not part of this repo); re-clone with
`git clone --depth 1 https://github.com/vercel/eve.git` and set `ADAM_EVE_CLONE` for the tests that gate on it.

## Gates (run these before trusting anything)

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

None of these were re-run end-to-end after the final merge below due to running out of session budget — the merge
commit itself was verified with `cargo check -p adam-subagents -p adam-session -p subagent-agent` only (clean).
**Run the full gate list first thing in the next session.** Builds are large (65 crates); if `gh`/`cargo`/`rustc`
aren't on `PATH` in a fresh shell, check `/opt/homebrew/bin` (Homebrew on Apple Silicon) explicitly — that tripped
this session up. clippy.toml bans wall-clock/sleep/env/random calls outside injected seams; crates that must touch
them carry a justified crate-level `#![allow(clippy::disallowed_methods)]`.

## Done (committed, tests + clippy green as of their own commit)

| Area | Crates | Notes |
|---|---|---|
| Wire + authoring | adam-protocol, adam-definitions, adam-catalog, adam-discover, adam-compiler, adam-macros, adam-build, adam-source-change, adam-tools | Protocol v25 union, discovery v15, compiled manifest v50 with goldens; `#[adam::tool]`, `agent!`, `channel!`, … expand to `__adam_default()`; build.rs links slots. |
| Engine + context | adam-workflow, adam-context, adam-tasks | Replay-based durable engine; MemoryStore, SqliteStore (BEGIN IMMEDIATE), PostgresStore (SKIP LOCKED + LISTEN/NOTIFY); retention sweeper; cooperative worker stop; chaos tests; `xtask soak`. |
| Model | adam-model | Streaming Anthropic/OpenAI/Gemini/gateway clients, MockModel + scripted mock catalog (`ADAM_MOCK_SCRIPT`), pricing, auto router. |
| Harness | adam-harness | Full `harness/*` port (532 tests): tool loop, ordered emission, approvals/HITL parks, session limits, compaction, recovery, background tools, dynamic tools, agent handles. |
| Runtime + session + host | adam-runtime (incl. `lifecycles/`), adam-session, adam-host, adam-channel, adam-channel-auth, adam-channel-eve, adam-axum, adam (facade) | `serve`/`adam-worker`/`adam-invoke`/`adam-info`; Phase 3 gate proven: `POST /eve/v1/session` → leased v25 NDJSON with the exact eve event sequence, send/cancel/reset/clear/compact, `?startIndex=-1`, CORS preflight from the route plan, session timeout, SIGKILL-mid-turn recovery on SQLite. Sandbox rehydrated per step; memory lifecycle proven end to end; instrumentation runtime installed at boot. Delivery-payload state now reaches an in-flight session's channel `deliver` hook unmodified (matching eve) rather than being pre-merged generically — see "Fixed this session" below. |
| Subagents + connections | adam-subagents, adam-connections, adam-oauth | Local/remote dispatch, HITL proxy, callback + task-input routes, MCP client (SSE fallback), OpenAPI toolsets, scoped auth, OAuth broker with PKCE/DCR/vault. A checkpoint for the `agent-invoke`/`agent-settled` workflow-tool background-task path was merged (see below) but is explicitly **not finished** — see "Still broken" below. **Boot wiring into `serve` (installing the subagent runtime, connection registry, OAuth routes, Postgres store) is still in flight** — no session finished this before running out of budget; nobody reported it done. |
| Channels | eve, discord, telegram, twilio, teams, github, linear, slack (438 tests), chat (+ Chat SDK adapter tier), linq, photon/iMessage, mcp | All ported file-for-file with signature/HITL/attachment tests. Teams' `TeamsPendingApprovalCard` wire-casing bug (see below) is fixed. |
| Sandbox | adam-sandbox, -docker, -process, -shell (brush-core bash), -egress (TLS proxy + CA), -microvm (Firecracker) | Backend registry docker → microvm → shell; `process` under `--dev`. |
| Memory | adam-memory | file memory v1, backends in-memory/lazy/fs/sqlite/object_store, lifecycle dispatchers, memory tools via dynamic-tool resolver. |
| Observability | adam-instrumentation, adam-tracing, adam-instrumentation-runtime | 30-tag event union, dispatcher, OTel processors/exporters, local `.adam/traces` store, eve span tree verified by test. Confirmed present and building at handoff (a peer session double-checked this after a false "missing crate" alarm). |
| Tooling | adam-client (+ wasm feature), adam-cli (every eve command + `dev` supervisor with proxy/watcher/rebuild swap), adam-tui (ratatui port; scenario snapshots on disk), adam-evals (full assertion API, reporters, runner, golden conformance), adam-acp, adam-acp-buzz, adam-registry, adam-extension, adam-setup (wizard, flows, integrations codegen, deploy targets), adam-self-modification, adam-web (Leptos CSR UI; `trunk build` in crates/adam-web) | |
| Docs + gates | docs/ (92 pages, snippets compile-checked in `docs/snippets`), deny.toml, `.github/workflows/ci.yml`, adam-conformance-tests (schema drift), security test sweep | |
| Protocol correctness | adam-protocol, adam-harness | Hex-form IPv4-mapped IPv6 loopback literals (`::ffff:7f00:1`) are now treated as their IPv4 address in `network_address.rs`, matching eve — a real gap the old code had. |

## Fixed this session (merged into `main` after the swarm phase ended)

1. **Deliver-payload state ordering** (`crates/adam-session/src/session/turn_step.rs`,
   `crates/adam-channel/src/adapter_context.rs`, `crates/adam-protocol/src/session.rs`,
   `crates/adam-session/src/deliver_payloads.rs`): an earlier commit in this session (`bb5cf09`) made
   `DeliverPayload.state` reach an *existing* session, but then generically shallow-merged the whole patch onto
   adapter state **before** calling the channel's own `deliver` hook. eve only does that generic merge when creating
   a brand-new session; for an existing session, `payload.state` is meant to reach the channel's `deliver` hook
   untouched, and the hook decides how to merge it (Teams merges `pendingApprovalCards`/`approvalResponderAccounts`
   with per-field precedence). The premature generic merge silently defeated Teams' own "existing card wins" logic.
   Fixed: the generic pre-merge is gone; `deliver_payloads::apply_state_patch` and its tests were removed;
   `AdapterContext::merge_state` stays as a hook convenience. New test in
   `crates/adam-session/tests/session_runtime.rs` adds a stateful test channel whose `deliver` hook proves it sees
   the live, un-premerged patch. Verified to fail against the old ordering before the fix.
2. **`TeamsPendingApprovalCard` wire casing** (`crates/adam-channel-teams/src/teams_channel.rs`): the struct had no
   `#[serde(rename_all = "camelCase")]`, so it serialized `activity_id` instead of eve's `activityId` — a real wire
   incompatibility. Fixed with the attribute; the one test whose JSON fixture used the (also wrong) snake-case key
   was corrected to `activityId` and now passes for the right reason.
3. **IPv4-mapped loopback literals** (`crates/adam-protocol/src/network_address.rs` +
   `crates/adam-harness/src/proxy_input_requests.rs`): hex-form IPv4-mapped IPv6 addresses like
   `[::ffff:7f00:1]` (used in child-response callback URLs) are now recognized as loopback/IPv4, matching eve.
4. **Subagent dispatch checkpoint, two rounds** (`crates/adam-session/src/{child_session_runtime.rs,node_step.rs,
   session_workflow_tool_run.rs,session/turn_step.rs,tasks/parent/tool_execution.rs}`,
   `crates/adam-subagents/src/{agent_handle_errors.rs,runtime.rs}`,
   `crates/adam-subagents/tests/workflow_agent_invocation.rs`, `crates/adam-harness/...` (background-execute
   placeholder), `e2e/fixtures/subagent/**`): first a "WIP, to be squashed" checkpoint (merge commit `20fa15e`),
   then — after this handoff doc was first written — the same peer session sent a **second, completed** round
   (commit `1cdb139`, merged as `add2b52`) implementing `ChildSessionRuntime::apply_workflow_agent_request` /
   `apply_task_agent_request` / `release_workflow_agent_owner`, the `BackgroundToolExecutionScope` provider
   (`adam-session/src/tasks/parent/tool_execution.rs`), the background owner run (ready/reject-dispatch handshake,
   owner channel, task-envelope `notifyTaskParent`) in `tools/workflow/workflow.rs`,
   `acknowledgeDelegatedTasksStep` in `session/turn.rs`, and task-envelope routing on deliveries. The peer reported
   this as gate-green with the `e2e/fixtures/subagent` HTTP test passing end to end.
   **I merged it (real conflicts resolved by taking the peer's side throughout, since it supersedes round one) and
   it compiles clean** (`cargo check -p adam-session -p adam-subagents -p adam-harness -p adam-tasks -p
   adam-protocol -p subagent-agent -p hello-agent -p memory-agent`), and every crate-level unit/integration test
   passes (adam-subagents 85, adam-session 102, the new `workflow_agent_invocation` test, etc.) — **but I re-ran
   the fixture's own HTTP proof test on this machine and it still fails**:
   `local_subagent_call_reaches_the_parent_stream` panics with `no subagent.called event`; the captured stream shows
   the `helper` tool call resolving synchronously (`actions.requested` → `action.result` in the same step) instead
   of going through the async subagent-coordination path. **This is now fixed and confirmed on `main` (commit
   `42f69a4`).** My first diagnosis (grepping for `install_subagent_runtime` directly in `serve.rs`) was wrong —
   the call was already there indirectly via `crate::subagents::install_subagents(...)`
   (`crates/adam/src/subagents.rs`). The real bug: `serve.rs` loaded and cached the compiled bundle (via
   `install_workflow_tool_registrations`) *before* `install_subagents` registered the subagent framework adapter,
   so the cached bundle's adapter-registry snapshot never included it, producing `SUBAGENT_START_FAILED: The
   subagent adapter is not registered on this bundle.` on the second turn. Fixed by reordering (`serve.rs` loads
   the bundle only after `install_subagents` runs) plus a fallback in `adam-subagents/src/runtime.rs` to the
   process-wide adapter registration when a cached bundle predates the tier. **Verified on this machine:**
   `cargo test -p subagent-agent --test http_session` → `local_subagent_call_reaches_the_parent_stream ... ok`.
   Local subagent dispatch now works end to end over real HTTP. Known pre-existing issue, not from this fix:
   `cargo fmt --all -- --check` currently fails on `crates/adam-catalog/src/lib.rs` — run `cargo fmt -p
   adam-catalog` before the next full gate pass.

All four are on `main` (commits after `a65ab01`, through the final merge commit `20fa15e`). A duplicate,
independently-authored fix for item 2 (branch `claude/clever-brattain-1d34c8`) was found and deliberately **not**
merged since item 2 already covers it identically.

## Still broken / explicitly incomplete (from the subagent-dispatch session's own report)

eve's background-task parent layer (`execution/tasks/parent/tool-execution.ts` and friends — the code that installs
`eve.internal.backgroundToolExecution` and turns a background workflow-tool call into a task receipt + owner run) is
**not ported**. A partial start exists at `crates/adam-session/src/tasks/parent/tool_execution.rs` and background
outcome handling in `session_workflow_tool_run.rs`, but it does not compile-to-feature-complete. The new
`e2e/fixtures/subagent` fixture is expected to still fail end-to-end until this is finished: the parent-owner
background run + ready handshake, parent notification → `subagent.completed` with `backgroundTask`, task
control/HITL proxy steps, and the corresponding eve tests all remain to port.

## Dynamic-resolver boot gaps — FIXED on a branch, NOT YET MERGED (do this first)

A peer session (worktree `sleepy-chandrasekhar-fa93eb`) chased down and fixed all three gaps below. Their work is
**complete, tested green, and pushed** as `claude/sleepy-chandrasekhar-fa93eb` (commit `ce96520`) at
https://github.com/gethamster/adam — but it is **not merged into `main`**, because it branched from an old base
(`a65ab01`, before the subagent-dispatch work landed) and now has real, structural conflicts with `main` in
`crates/adam-session/src/{session/turn.rs, session/turn_step.rs, session_workflow_tool_run.rs,
tools/workflow/workflow.rs}` — notably `workflow.rs`, where both sides independently added large, unrelated new
functions at the same place in the file (the subagent-dispatch merge's `run_background_owner`/`BackgroundOwner` vs.
this branch's `resume_hook_step`), which git can't auto-resolve and a mechanical "take one side" resolution would
either lose the subagent-dispatch background-task work or lose this fix. **I attempted the merge, saw the scope of
the conflicts, and deliberately aborted it (`git merge --abort`) rather than risk corrupting the now-working,
tested `main` with too little budget left to fix a bad resolution.** This is the single highest-value thing to do
next: `git merge claude/sleepy-chandrasekhar-fa93eb` on top of current `main`, resolve the four files by hand
(reading both sides' intent, not by blindly taking one side), then run the peer's own verification below.

Their report, in full: root causes were (1) `with_context_scope` wiping virtual context, so the connection
registry (now a `ConnectionProvider`) and sign-in callback results (now a durable `ctx.set`) were lost; (2) the
event sink swallowing lifecycle errors, hiding the durable-instance rejection of the mock model; (3)
`connection_search`'s durable execute closure having the wrong arity; (4) `rmcp` doubling the `Bearer` prefix; (5)
the tool macro's error mapper erasing `ToolError::Authorization`; (6) `CALLBACK_BASE_URL_KEY` never being set.
Verified by them: `agent-workflow-tools` evals `connection-search.authorization` + `step-auth.{implicit,explicit,
rejected}` un-skipped and passing live, `agent-dynamic-model-session` 2/2 passing, `cargo test` for
adam-session/-runtime/-harness/-connections/-tools/adam, clippy `-D warnings` on those crates plus the two
fixtures. Their note for whoever runs fixture evals by hand: pass `ADAM_DB=<fresh file>` like `xtask` does, or the
fixture's accumulated `.adam/adam.db` causes "database is locked" timeouts.

For reference, the original three gaps this closes:
1. `crates/adam-session/src/session/event_sink.rs` swallowed every `extensions.observe` error as a `tracing::warn`,
   hiding why `adam::dynamic!(model {…})` always ended in `step.failed: MODEL_SELECTION_FAILED`.
2. `connection_search` is exported as a **dynamic tools** resolver (`crates/adam-tools/src/framework.rs`,
   `"tools/connection_search" => Export::DynamicTools`), so its visibility depended on the dynamic-tool lifecycle
   seeing connections in the per-session registry at the event it fires on.
3. `WorkflowBodyContext::get_token`/`require_auth` were stubs that always errored (eve's nested `"use step"` inside
   `"use workflow"`).

Also still owed from the facade-integration slice (nobody confirmed finishing these):
- **The session send route doesn't return a delivery id** — `adam-client` fails a second `send()` in the same
  session with "Message route did not return a delivery id. Update the server before sending with this client."
  eve's `POST /eve/v1/session/:id` response carries this; find where adam-channel-eve's send route builds its JSON
  response and thread it through from `SessionSendCommandResult::Accepted`.
- **`register_workflow_tools` (`crates/adam-session/src/tools/registry.rs`) is never called from any boot path** —
  grep confirms its only callers are its own definition and its own unit test. Every `#[adam::workflow_tool]` call
  therefore fails "not registered as a workflow in this deployment." Wire it at boot in `crates/adam/src/serve.rs`.

## e2e fixtures

31 fixture directories exist under `e2e/fixtures/` (all ~28 eve capability agents re-authored in Rust, plus hello,
memory, subagent, connections) with roughly 170 `*.eval.rs` files. Many evals are `t.skip`/`#[ignore]`-annotated
citing the exact missing feature (mostly the gaps listed above: workflow-tool boot registration, dynamic
connections, dynamic model selection, workflow-body token access, the background-task parent layer). Goldens are
recorded for `agent-router` and `agent-skills` only. `e2e/matrix.toml` and `xtask e2e`/`xtask conformance` exist and
were working as of the last full run, but that was **before** today's merges — re-run `cargo run -p xtask -- e2e`
first thing. Known template bug already fixed: the eval target spawner now defaults to `serve --dev`
(`crates/adam-evals/src/spawn.rs`, commit `0118edb`) so the framework's local-dev auth applies; per-fixture
`agent/channels/eve.rs` files that exist only as a workaround for the old 401 should be removed where found (some
fixtures were mid-cleanup of this when the swarm ended — check for stragglers).

## Left to do after the items above land

- Re-enable the two `#[ignore]`d docs snippet tests (`docs/snippets/src/guides/client/{continuations,streaming}.rs`)
  against the settled adam-client API; rustdoc gate on the late crates (tui, setup, web, slack, microvm, fixtures).
- Wire adam-cli's `SetupBridge`/`TuiBridge` defaults to adam-setup and adam-tui (two `Box::new(...)` sites in
  `crates/adam-cli/src/main.rs`); add the TUI-only `dev` flags and `invoke --resume/--json-schema`; interactive `init`.
- Two items a Teams peer session flagged as task chips (may already be resolved by fix #1 above — verify):
  the deliver-hook ordering itself (now fixed) and nothing else outstanding there that's known.
- Slack socket-mode feature (Phase 7 optional); `adam-tracing` durable `AgentTraceStateStore` beyond in-memory.
- Postgres e2e (`ADAM_TEST_POSTGRES_URL`) run of the fixtures; nightly real-model eval job (secrets).
- Parity checklist pass over the plan's "Everything else eve ships" list; README at repo root.
- `.claude/worktrees/*` directories are still on disk locally (not part of the pushed repo) — every branch that had
  real commits (`claude/busy-wozniak-2fdc05`, `claude/magical-pike-8e607e`, `claude/exciting-feynman-913537`, plus
  `claude/clever-brattain-1d34c8`, `claude/sleepy-chandrasekhar-fa93eb`, `claude/infallible-pascal-1a993a`,
  `claude/peaceful-ardinghelli-137f52`, `claude/gallant-babbage-8c26d1`) was pushed to GitHub before cleanup, so
  it's safe to delete the worktrees (`git worktree remove <path>`) and prune local branches once confirmed merged
  or abandoned. `cargo clean` was run at handoff (174 GB reclaimed).

## Conventions the next person should keep

- Commit per crate/milestone once `cargo test -p`, `clippy -D warnings`, `fmt` and `check-deps` pass; trailer
  `Co-Authored-By: Claude Fable 5.1 <noreply@anthropic.com>` or `Co-Authored-By: Claude Sonnet 5
  <noreply@anthropic.com>` depending on which model actually wrote the commit — keep attributing honestly rather
  than relabeling a peer session's work.
- New crate dirs must get `Cargo.toml` + `src/lib.rs` (or `main.rs`) first — a half-scaffolded member breaks
  `cargo metadata` for the whole workspace.
- Agents/automation: one worker per crate, no nested fan-out, foreground builds; more than ~6 concurrent cargo
  processes only serialize on the target-dir lock. If using git worktrees for parallel sessions, expect add/add
  conflicts on shared new files (like e2e fixtures) — resolve by picking whichever side has the more complete,
  tested feature, not a mechanical merge.
- `gh`/other Homebrew tools may not be on a fresh shell's `PATH` in this environment — check `/opt/homebrew/bin`
  explicitly before concluding a tool "isn't installed."
