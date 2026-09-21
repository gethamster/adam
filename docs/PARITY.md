# Parity checklist: adam vs eve

Status of adam's feature parity against Vercel's `eve` (https://github.com/vercel/eve), checked against
`docs/PLAN.md`'s "Everything else eve ships" list and eve's top-level `packages/eve/src/*` module tree /
`package.json` exports.

**Methodology.** Six parity-audit passes were run in parallel against the eve reference clone
(`packages/eve/src/**`), each grepping the corresponding adam crate(s) for stub markers (`todo!`, `unimplemented!`,
"not yet", "stub", "placeholder", `#[ignore]`, hardcoded empty returns) and spot-checking function-level coverage.
One pass (CLI + TUI) completed with full file:line evidence and is reproduced in detail below. The remaining passes
(channels; connections/OAuth/setup/self-modification; evals/tracing/client-SDK/sandbox; runtime core
session/harness/tasks/subagents/workflow; authoring-layer definitions/discover/compiler/macros/build) were still
running when this document was finalized under a budget deadline — **those rows are filled from `HANDOFF.md`'s own
detailed status notes plus a direct grep sweep of the relevant crates done in this pass**, not from a completed
independent audit with full spot-checked evidence. Anywhere that distinction matters, the "evidence" column says so
explicitly (`HANDOFF.md`-sourced vs. directly verified). Do not treat "in progress" or "partial" rows sourced from
`HANDOFF.md` as independently re-verified — a follow-up parity pass should re-run the channels / connections /
evals-tracing-client-sandbox / runtime-core / authoring-layer audits to completion.

Status legend: **ported** (real, verified implementation) · **partial** (real but with a named gap) ·
**in progress** (another agent is actively working this area per the orchestrator's brief — not "missing") ·
**missing** · **adapted** (eve does this differently; adam's equivalent is an intentional, sanctioned divergence,
e.g. self-host deploy targets replacing Vercel-specific flows).

## CLI + dev supervisor (fully audited)

| eve feature | adam crate/path | status | evidence |
|---|---|---|---|
| `init` | `crates/adam-cli/src/init.rs` | partial | Non-interactive scaffold only; eve's interactive onboarding wizard (login/provider/model/channels) is deferred to the setup tier — `init.rs:1-4`. |
| `dev [url]` supervisor (watch/rebuild/swap) | `crates/adam-cli/src/dev/{mod.rs,classify.rs,coordinator.rs,debounce.rs}` | ported | `classify.rs:2-13,39-80` (`RebuildOutcome` unchanged/runtime/structural); `coordinator.rs:171-243` (candidate build → health check → swap → drain); `debounce.rs:13,17` (120ms debounce / 160ms write-stability, matching eve's chokidar config). |
| `dev` interactive TUI | `crates/adam-tui` (not linked from `adam-cli`) | **missing (wiring)** | `adam-cli/src/main.rs:396-397` always constructs `PlainTerminalTuiBridge` (a scrolling log view); no reference to `adam_tui::run_tui`/`Runner` anywhere under `crates/adam-cli`, even though `adam-tui`'s own renderer (`runner.rs`, `terminal_renderer.rs`) is functionally complete. |
| `build` | `crates/adam-cli/src/build.rs` | ported | `main.rs:463`. |
| `start` | `crates/adam-cli/src/start.rs` | ported | `main.rs:555-565`. |
| `deploy` | `crates/adam-cli/src/deploy.rs` + `SetupBridge` | adapted | Docker/systemd targets only (Vercel-specific deploy flow intentionally replaced per `docs/PLAN.md`); `bridge.rs:1-11`. |
| `link` | `main.rs:474-495` | ported | |
| `eval` | `crates/adam-cli/src/eval.rs` | ported | |
| `acp [url]` | `crates/adam-cli/src/acp.rs` | ported | `main.rs:526`. |
| `logs show\|ls` | `crates/adam-cli/src/logs.rs` | ported | `main.rs:533-541`. |
| `traces [id]\|ls` | `crates/adam-cli/src/traces.rs` | ported | `main.rs:542-552`. |
| `info` | `crates/adam-cli/src/info.rs` | ported | |
| `set` | `crates/adam-cli/src/set.rs` | ported | 174-line implementation. |
| `channels list` | `crates/adam-cli/src/channels.rs` | ported | |
| `extension init\|build` | `crates/adam-cli/src/extension_cmd.rs` | ported | |
| `add` / `registry add\|list\|search\|view` | `crates/adam-cli/src/registry_cmd.rs` | ported | `main.rs:574-595`. |
| `integration setup <kind>` | `crates/adam-cli/src/integration.rs` | ported | |
| `integration connect <slug> <service>` (Vercel Connect) | — | adapted/missing | No CLI-driven Vercel Connect OAuth step; `integration.rs:6-9`. Reasonable given adam has no Vercel-hosted broker, but a real command-surface gap vs. eve. |
| `invoke [prompt]` | `crates/adam-cli/src/invoke.rs` | partial | Missing `--resume` and `--json-schema`; prints a simplified `{sessionId,status,events}` instead of eve's resumable `InvokeResult` — `invoke.rs:5-9`, `main.rs:261-270`. |
| `telemetry status\|enable\|disable\|flush` | `crates/adam-cli/src/telemetry.rs` | ported | |
| TUI: slash commands / typeahead | `crates/adam-tui/src/{prompt_commands,command_typeahead}.rs` | ported (crate-internal) | Exercised by `scenarios.rs`. |
| TUI: model/provider pickers | `crates/adam-tui/src/{model_picker,provider_picker}.rs` | partial | "STUB CONTRACT" seam awaiting `adam-setup` backing — `model_picker.rs:3`, `provider_picker.rs:4`. |
| TUI: HITL approval panels | `crates/adam-tui/src/question_panel.rs` | ported | `scenarios.rs:442-508`. |
| TUI: subagent panes | `crates/adam-tui/src/subagent_pump.rs` | ported | `scenarios.rs:596-741`. |
| TUI: todo panel | `crates/adam-tui/src/todo_panel.rs` | ported | |
| TUI: trace viewer | `crates/adam-tui/src/traces/*` | ported | `scenarios.rs:839-922`. |
| TUI: MCP status | `crates/adam-tui/src/mcp_connection_status.rs` | ported | |
| TUI: remote auth | `crates/adam-tui/src/{remote_auth,remote_startup}.rs` | ported | |
| TUI: embedded setup wizard / `/deploy` | `crates/adam-tui/src/{setup_flow,setup_panel,setup_commands,prompt_command_handler}.rs` | partial | Depends on the same `adam-setup` seam as the pickers — `prompt_command_handler.rs:12` ("`crate::runner` is still a stub"). |
| TUI scenario tests vs eve's 18 scripted scenarios | `crates/adam-tui/tests/scenarios.rs` | ported (comparable) | ~35 scenario tests covering loglevel/rebuild/HITL/subagents/traces/queue/transcript. |

No `todo!()`/`unimplemented!()`/`#[ignore]` found in `adam-cli` or `adam-tui` non-test code; hits under those
markers were either doc comments describing the deliberate bridge-seam design or test-only mock structs.

## Everything else eve ships — summary (partial audit; see Methodology)

| eve area (docs/PLAN.md "Everything else eve ships") | adam crate(s) | status | evidence |
|---|---|---|---|
| Channels (slack/github/teams/telegram/discord/linear/twilio/chat-sdk/linq/photon, `auth.ts`, `mcp.ts`, `upload-policy.ts`) | `adam-channel-*`, `adam-chat-adapter*`, `adam-channel-auth`, `adam-channel-mcp` | ported, with named seams | HANDOFF.md: "all ported file-for-file with signature/HITL/attachment tests" (438 tests) and Teams' `TeamsPendingApprovalCard` wire-casing bug already fixed. Direct grep in this pass found stub/placeholder markers in `adam-channel-discord/src/{channel,hitl}.rs`, `adam-channel-slack/src/{card,hitl,slack_channel}.rs` + `chat_adapter_slack/blocks.rs`, `adam-channel-teams/src/hitl.rs`, `adam-channel-telegram/src/hitl.rs`, `adam-channel-twilio/src/twilio_channel.rs`, `adam-channel-auth/src/auth.rs`, `adam-channel-mcp/src/tools.rs`, `adam-channel/src/session.rs` — **not yet individually triaged real-gap-vs-benign in this pass**; flag for the follow-up audit. |
| Connections (MCP client + SSE fallback, OpenAPI toolset, scoped auth/token eviction, interactive OAuth) | `adam-connections`, `adam-oauth` | ported, with dynamic-resolver gaps fixed | HANDOFF.md "Dynamic-resolver boot gaps — FIXED, merged into main (commit 38d0dd8)": `connection_search` dynamic-tool visibility, `WorkflowBodyContext::get_token`/`require_auth` stubs, and the ALS-context-wiping bug are all resolved and verified with live evals. `adam-connections/src/openapi_spec.rs` has a stub/placeholder marker not yet triaged in this pass. |
| Catalog (`packages/eve-catalog`) | `adam-catalog` | ported | TOML-driven registry per `docs/PLAN.md` decision; not independently re-verified for completeness of entries in this pass. |
| Setup (interactive onboarding, Vercel deploy, Slack provisioning, integration codegen) | `adam-setup` | in progress / adapted | Large crate; this pass's grep found many stub/placeholder-tagged files (`ask/*`, `boxes/select_model.rs`, `cli/*`, `deploy/{docker,ssh}.rs`, `flows/registry_session.rs`, `integrations/{photon,shopify,web}/setup*.rs`, `prompter/mod.rs`, `registry_setup/*`, `scaffold/**`, `slack/slackbot.rs`) — this crate is one of the areas HANDOFF.md and the orchestrator's brief flag as still-settling; treat every "partial" implied here as unverified pending a dedicated audit. Vercel REST project/deploy is intentionally replaced by Docker/systemd (adapted, not missing). |
| Self-modification (edit own source, GitHub PR publisher) | `adam-self_modification` | ported (per HANDOFF.md) | Listed as done in HANDOFF.md's crate table; not independently re-verified in this pass. |
| Source-change (AST edits for `set --model`) | `adam-source-change` | ported (per HANDOFF.md) | Listed done; not independently re-verified in this pass. |
| ACP (stdio bridge) | `adam-acp`, `adam-acp-buzz` | ported (per HANDOFF.md) | Not independently re-verified in this pass. |
| Evals (assertions, reporters, mock model, conformance) | `adam-evals` | ported, one open marker | HANDOFF.md: "full assertion API, reporters, runner, golden conformance." `adam-evals/src/conformance.rs` has a stub/placeholder marker not yet triaged. |
| Tracing/instrumentation (OTel spans, redaction, trace store, Datadog) | `adam-tracing`, `adam-instrumentation`, `adam-instrumentation-runtime` | partial | HANDOFF.md explicitly lists "adam-tracing durable `AgentTraceStateStore` beyond in-memory" as still to do — the local `.adam/traces` store exists but durable/cross-restart state is the named gap. |
| Client SDK (+ react/vue/svelte) | `adam-client` (wasm feature), `adam-web` (Leptos) | adapted, partial | HANDOFF.md: two `#[ignore]`d docs snippet tests (`docs/snippets/src/guides/client/{continuations,streaming}.rs`) await re-enabling against the settled client API — named gap. React/vue/svelte equivalents are intentionally replaced by `adam-web` (Leptos/WASM), an architectural adaptation, not a missing feature, assuming `adam-web` covers the same `useAgent`-style consumption surface (not independently re-verified this pass). |
| Sandbox (docker/microvm/shell/process backends, workspace seeding, skills mount) | `adam-sandbox*` | ported, one seam | HANDOFF.md: "Backend registry docker → microvm → shell; `process` under `--dev`." `adam-sandbox/src/active_handles.rs` has a stub/placeholder marker not yet triaged. eve's `vercel`/`just-bash` backend names are intentionally not carried over (adapted). Sandbox fixture bootstrap is separately flagged by the orchestrator's brief as an area another agent is actively porting — **in progress**, not missing. |
| Registry (`eve add`), extension packaging, buzz-acp-adapter | `adam-registry`, `adam-extension`, `adam-acp-buzz` | ported, minor markers | `adam-registry/src/{config,search}.rs` and `adam-extension/src/{ast_scan,capability_requirements}.rs` have stub/placeholder markers not yet triaged. |
| Session/execution engine (turn loop, durable step contract, inbox) | `adam-session` | ported, one boundary-case marker | HANDOFF.md: "Phase 3 gate proven" end-to-end NDJSON session lifecycle, SIGKILL-mid-turn recovery verified. `adam-session/src/node_step.rs` has a stub/placeholder marker not yet triaged. |
| Harness (tool loop, approvals/HITL, compaction, recovery, background/dynamic tools) | `adam-harness` | ported, markers to triage | HANDOFF.md: "Full harness/* port (532 tests)." `adam-harness/src/{attachment_staging,background_tools,compaction,handles/prompt}.rs` each have a stub/placeholder marker not yet individually triaged. |
| Background-task parent layer (`execution/tasks/parent/tool-execution.ts`) | `crates/adam-session/src/tasks/parent/tool_execution.rs` | **in progress** | Explicitly named by the orchestrator's brief as one of the areas other agents are actively porting right now. HANDOFF.md: "not ported... does not compile-to-feature-complete... the `e2e/fixtures/subagent` fixture is expected to still fail end-to-end until this is finished." |
| Tasks kernel | `adam-tasks` | ported (per HANDOFF.md) | Import-direction guard (`adam-tasks` depends only on `adam-protocol`) enforced by `xtask check-deps`. |
| Subagents (local/remote dispatch, HITL proxy, error classes, token budget) | `adam-subagents` | ported, with an open marker | HANDOFF.md: local subagent dispatch confirmed working end-to-end over real HTTP as of commit `42f69a4` (`local_subagent_call_reaches_the_parent_stream` passes). `adam-subagents/src/dynamic_tools.rs` has a stub/placeholder marker not yet triaged. |
| Workflow engine (own durable engine, ~59 step bodies) | `adam-workflow` | ported (per HANDOFF.md) | "Replay-based durable engine; MemoryStore, SqliteStore, PostgresStore... chaos tests." The `workflow` program tool runtime in `adam-tools` is separately flagged by the orchestrator's brief as **in progress**. |
| Authoring/compilation (definitions, discover, compiler, macros, build.rs linking) | `adam-protocol`, `adam-definitions`, `adam-catalog`, `adam-discover`, `adam-compiler`, `adam-macros`, `adam-build` | ported (per HANDOFF.md) | "Protocol v25 union, discovery v15, compiled manifest v50 with goldens; `#[adam::tool]`, `agent!`, `channel!`, … expand to `__adam_default()`; build.rs links slots." Not independently re-verified against eve source line-by-line in this pass. |
| Model layer (streaming providers, tool-call recovery, `models/auto` router) | `adam-model` | ported, one marker | HANDOFF.md: "Streaming Anthropic/OpenAI/Gemini/gateway clients, MockModel + scripted mock catalog, pricing, auto router." `adam-model/src/resolve.rs` has a stub/placeholder marker not yet triaged. |
| Docs (92 pages, snippet compile-check) | `docs/` | ported (per HANDOFF.md) | Two docs snippet tests are `#[ignore]`d pending client API settling (see Client SDK row above). |

## In-progress areas (per the orchestrator's brief — not to be read as "missing")

The following are explicitly being worked by other agents concurrently and are deliberately marked **in progress**
rather than "missing" per this task's instructions:
- Background-task parent layer (`adam-session/src/tasks/parent`, `adam-subagents`).
- The `workflow` program tool runtime (`adam-tools`).
- CLI bridges/flags in `adam-cli` (audited above as of this pass; a separate agent may still be changing them).
- Durable trace store in `adam-tracing` (`AgentTraceStateStore` beyond in-memory).
- Session-create `operationId` idempotency.
- Tool base-URL discovery.
- Sandbox fixture bootstrap.

## Known follow-up

This pass ran out of budget before the channels / connections-setup / evals-tracing-client-sandbox / runtime-core /
authoring-layer audits finished with full independent evidence (each was launched as a parallel background agent;
only the CLI+TUI one returned a completed, fully-evidenced report before the deadline). The rows above for those
areas are sourced from `HANDOFF.md`'s own status notes plus a direct `grep` sweep for stub markers done in this
pass (listed per-row), **not** from completed spot-checks of function-level coverage against the eve source. A
follow-up pass should re-run those five audits to completion and replace the corresponding rows with fully
evidenced ones.
