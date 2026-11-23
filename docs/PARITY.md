# Parity checklist: adam vs eve

Status of adam's feature parity against Vercel's `eve` (https://github.com/vercel/eve).

**Current assessment (2026-11-17):** see [Adam and current Eve](upstream/eve-review-20261117.md) and its [per-change evidence](upstream/eve-review-20261117.json). The refreshed inventory contains 1,305 Eve records, all with completed source-review dispositions. The [prioritized missing-behavior backlog](upstream/eve-gaps-20261117.md) includes both review passes. Current Eve uses stream version 27 while Adam supports 21–25. The September checklist below is historical; its open-item list is superseded by the current assessment, and a ported historical feature does not establish current protocol parity.

**Refreshed 2026-09-22 against `main` at `a2ddfbf` (PR #92).** Each row below cites the PR that closed or changed it
(`#N`). The evidence sources listed after this note describe the original rewrite. HANDOFF.md "Known gaps" is the
authoritative open-gap list, in priority order, and the table at the bottom of this file maps its items back to rows
here. Test-level parity (eve `*.test.ts` → adam test) is tracked separately in [TEST-PARITY.md](TEST-PARITY.md).

**This is a rewrite of the first-pass version** (HANDOFF.md item 10). Every row below is backed by one or more of
these four evidence sources, cited per row so a reader can re-run the check themselves:

1. **Commit log since `a65ab01`** — `git log --stat a65ab01..origin/main` (63 commits). Every commit message in that
   range documents a gap that was closed in this session; cited as `commit <sha>`.
2. **HANDOFF.md** — its "Done this session" table and numbered "Known gaps / next work" list (as of
   2026-09-21). Gaps HANDOFF left open are cited as `HANDOFF #<n>` (the old numbering; the 2026-09-22 refresh
   cites the current list as "HANDOFF gap N"); where a later commit closed one, that's called out explicitly.
3. **A fresh grep sweep** run in this pass across `crates/` and `e2e/` for stub markers:
   `grep -rnE 'todo!|unimplemented!|not available in this build|STUB|placeholder|#\[ignore|t\.skip\(' --include='*.rs' crates/ e2e/`
   — 299 hits, each read in context and classified (benign test helper / doc wording / real gap). Only the real
   gaps are listed below; the classification of every hit is summarized in "Grep sweep results" at the bottom.
4. **Per-eve-module mapping** — every top-level entry under `$EVE/packages/eve/src` (`ls`) matched to its adam
   crate and the strongest available proof (a passing fixture eval, a unit/integration test file, or "unverified"
   where neither exists).

Status legend: **ported** (real, verified implementation) · **partial** (real but with a named, still-open gap) ·
**missing** · **adapted** (eve does this differently; adam's equivalent is an intentional, sanctioned divergence —
e.g. self-host deploy targets replacing Vercel-specific flows, or Leptos/WASM replacing eve's React/Vue/Svelte
client bindings).

## How to verify this document

```bash
export PATH=/opt/homebrew/bin:$HOME/.cargo/bin:$PATH
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0

# Re-run the commit-log evidence base:
git log --stat a65ab01..origin/main

# Re-run the grep sweep:
grep -rnE 'todo!|unimplemented!|not available in this build|STUB|placeholder|#\[ignore|t\.skip\(' \
  --include='*.rs' crates/ e2e/

# Re-run a specific fixture's evals by hand (from the fixture dir, fresh DB each time):
cd e2e/fixtures/<fixture> && ADAM_DB=/tmp/x.db cargo run -q -p <fixture>-evals

# Re-record/compare conformance goldens for a fixture:
cargo run -p xtask -- conformance --fixture <fixture>

# Full workspace gates:
cargo run -p xtask -- ci
```

## CLI + dev supervisor

| eve feature | adam crate/path | status | evidence | how to verify |
|---|---|---|---|---|
| `init` | `crates/adam-cli/src/init.rs`, `crates/adam-setup/src/{init_recovery,agent_instructions}.rs`, `crates/adam-setup/src/primitives/install_diagnostics.rs`, `crates/adam-setup/src/scaffold/create/add_to_project.rs` | ported | Install diagnostics (`init-install.ts`, `cargo fetch` in place of `npm install`), `clear`/`remove`/`preserve` failure-policy cleanup (`init-recovery.ts`), coding-agent ready summary and dev handoff (`agent-instructions.ts`), the `scaffoldBaseProject` scaffold, and the existing-crate path (`addAgentToProject` + `reportExistingProjectChanges`) landed in `commit e8f702e` (#9); `isExistingEveProject` detection in `commit 2b180be` (#13). `--channel-web` (eve `--channel-web-nextjs`, refused for an existing crate as in eve) and, as an adam addition, `--non-interactive --answer` for init's `init-target`/`init-target-name` questions. eve's `--agents` workspace flag is ported (#59), and the `agents/` workspace it scaffolds compiles (#69). Channel scaffolds compile, symlinked roots build, and Web Chat follows a local checkout (#75). Docs: `docs/getting-started.md`, `docs/reference/cli.md#adam-init`. | `cargo test -p adam-cli --test cli init`; `cargo test -p adam-setup init_recovery` |
| `dev [url]` supervisor (watch/rebuild/swap) | `crates/adam-cli/src/dev/{mod.rs,classify.rs,coordinator.rs,debounce.rs}` | ported | `classify.rs:2-13,39-80`, `coordinator.rs:171-243`, `debounce.rs:13,17` (120ms/160ms matching eve's chokidar config). | `cargo test -p adam-cli --lib dev::` |
| `dev` interactive TUI wiring | `crates/adam-cli/src/bridge.rs` → `adam_tui::run_tui` | **ported (closed this session)** | The previous audit found `main.rs` always constructed `PlainTerminalTuiBridge`. That is fixed: `main.rs:459` now builds `AdamTuiBridge::default()`, whose `run` (`bridge.rs:531`) calls `adam_tui::run_tui`. Landed in `commit befbf62` ("wire real adam-setup/adam-tui bridges") and extended in `commit 90e99cb`. | `grep -n "AdamTuiBridge::default" crates/adam-cli/src/main.rs` |
| `build` / `start` / `deploy` / `eval` / `acp` / `logs` / `traces` / `info` / `set` / `channels list` / `extension init\|build` / `add`/`registry *` / `telemetry *` | `crates/adam-cli/src/{build,start,deploy,eval,acp,logs,traces,info,set,channels,extension_cmd,registry_cmd,telemetry}.rs` | ported | Unchanged from the first-pass audit; re-spot-checked in this pass, no stub markers found. `deploy` remains **adapted** (Docker/systemd, not Vercel). `add --answer` now parses JSON values like eve, and `add` runs an item's declared setups (#59) through the installed `adam` binary (setups declare `{package: "adam", bin: "adam"}`, eve's `{package: "eve", bin: "eve"}`; `adam_setup::flows::registry::declared_setup_invocation`). | `cargo test -p adam-cli` |
| `--answer key=<JSON>` setup answers (`setup-answers.ts`, `setup-headless.ts`) | `crates/adam-setup/src/setup_answers.rs`, `crates/adam-cli/src/main.rs` (`parse_answer`) | ported | `parseSetupAnswer` (JSON values; bare strings refused with eve's quoting hint), `headlessSetupContinuation`, and the headless `completed`/`cancelled`/`blocked` NDJSON events (`input_required` with an `invalid_answer` issue, `prerequisite_required`; exit 2). Used by `add`, `integration setup`, `link` and `init`. adam addition: flows with a fixed question set (`init`, `link --target`) refuse unknown answer keys; eve silently ignores them, and adam still does for integration/registry setups. eve's `setup-answers.test.ts` cases ported. | `cargo test -p adam-setup setup_answers`; `cargo test -p adam-cli --test setup_answers` |
| `integration setup <kind>` (`integration-setup.ts`) | `crates/adam-cli/src/{bridge,integration}.rs`, `crates/adam-setup/src/api.rs` (`setup_command_asker`) | ported | The real bridge now composes eve's asker stack `withAnswers(answers)(yes ? withPolicy("assume")(base) : base)` over a headless base under `--non-interactive`; before this, `--answer` values were dropped and `-y` was mapped to `--force`. Non-interactive runs print eve's NDJSON completion/blocked events. | `cargo test -p adam-setup api::`; `cargo test -p adam-cli --test setup_answers integration` |
| `link` (`link.ts`, `vercel-non-interactive.ts`, `preconditions.ts`) | `crates/adam-cli/src/link.rs`, `crates/adam-setup/src/flows/link.rs` (`run_non_interactive_link`) | **adapted** | Vercel team/project becomes a named deployment on a self-host target in `adam.toml [deploy]`: `--project <name>` as in eve, `--target docker\|systemd\|fly\|ssh` (was docker/systemd only), `--answer` for the target's link questions (adam addition). eve's not-an-agent / workspace-member / no-tty refusals, intro/outro and create-or-link picker mode are ported; cancelling is a clean exit. No equivalent for `--team` or eve's post-link `vercel env pull` (credentials stay in the shell/dotenv). | `cargo test -p adam-cli link`; `cargo test -p adam-setup flows::link` |
| Web Chat channel setup + picker overlay (`integrations/web/setup.ts`, `scaffold/channels-catalog.ts`) | `crates/adam-setup/src/integrations/web/setup.rs`, `crates/adam-setup/src/scaffold/channels_catalog.rs` | ported (adapted client) | `integration setup web` used to write a placeholder `agent/channels/web.rs` doc module; it now calls `ensure_channel(ChannelKind::Adam)` like eve's `ensureChannel({ kind: "web" })`, scaffolding the Rust/WASM Web Chat client under `web/` as a workspace member (eve: a Next.js app), with eve's overwrite/skip reporting and the toolchain-override warning (eve: Node engine). The picker overlay carries eve's `Web Chat` label, a hint and the `channel/web` registry item (was `channel/adam`, label `Web chat`). | `cargo test -p adam-setup integrations::web`; `cargo test -p adam-setup channels_catalog` |
| `integration connect <slug> <service>` (Vercel Connect OAuth) | `adam::connections::broker_authorization` (registry connection items) | adapted | There is no CLI-driven Vercel Connect step. eve's `connect("<slug>")` connection items become `adam::connections::broker_authorization("<slug>")`, backed by the self-hosted `adam-oauth` broker (discovery plus dynamic client registration), so there is nothing for the command to provision (#68). | `cargo test -p adam-registry --test embedded_offline` |
| `invoke [prompt]` | `crates/adam-cli/src/invoke.rs` | ported (closed this session) | First-pass audit flagged missing `--resume`/`--json-schema`. `commit befbf62` ("invoke --resume/--json-schema") added both. | `cargo run -p adam-cli -- invoke --help` |
| TUI: slash commands / typeahead | `crates/adam-tui/src/{prompt_commands,command_typeahead}.rs` | ported | Exercised by `scenarios.rs`. | `cargo test -p adam-tui --test scenarios` |
| TUI: model/provider pickers | `crates/adam-tui/src/{model_picker,provider_picker}.rs` | ported (closed this session) | First-pass audit called this a "STUB CONTRACT" seam. `commit ecd9909` ("model-picker page gating, provider-key validation with two-stage Esc") wired the paint/key-handling path: `terminal_renderer.rs:978` (`answer_provider_picker`) and `:982` (`answer_model_picker`) now consume the parked request. | `grep -n "answer_model_picker\|answer_provider_picker" crates/adam-tui/src/terminal_renderer.rs` |
| TUI: planner back/skip navigation, key buffering between setup questions | `crates/adam-tui/src/setup_flow_pump.rs`, `run_loop.rs` | ported (new this session) | `commit ecd9909`. | `cargo test -p adam-tui` |
| TUI: HITL approval panels / subagent panes / todo panel / trace viewer / MCP status / remote auth | `crates/adam-tui/src/{question_panel,subagent_pump,todo_panel,traces,mcp_connection_status,remote_auth,remote_startup}.rs` | ported | Unchanged from first-pass audit. | `cargo test -p adam-tui --test scenarios` |
| TUI: embedded setup wizard / `/deploy` | `crates/adam-tui/src/{setup_flow,setup_panel,setup_commands,prompt_command_handler}.rs`, `crates/adam-cli/src/setup_tui_bridge.rs` | ported (closed this session) | First-pass audit called this dependent on an unimplemented `adam-setup` seam. `commit 90e99cb` implemented `AdamSetupTuiBridge` (`/login /add /deploy`, wizard, credentials, issues, registry) over real `adam-setup` flows. The `unsafe` lifetime extension in the prompter adapter was replaced by a channel of renderer calls served inside the bridge call (`commit 0cd65d1`, #15), which also added cancellable async provider-key validation and the provider-default reasoning tier. | `grep -c "unsafe" crates/adam-cli/src/setup_tui_bridge.rs` (0) |
| TUI setup panels: scenario snapshot coverage | `crates/adam-tui/tests/scenarios.rs` | ported (closed this session) | Snapshots for the validating key field, a rejected key, the reasoning page with known and unknown capabilities (`commit 0cd65d1`, #15), and a live-terminal `/model` run (`commit c553402`, #18). | `cargo test -p adam-tui --test scenarios` |
| TUI: live terminal input and the running-agent session | `crates/adam-tui/src/{terminal_input,screen,run_loop,client_turns,session_hooks,subagent_pump}.rs`, `crates/adam-tui/src/terminal_renderer/live_input.rs`, `crates/adam-cli/src/{setup_tui_bridge,tui_trace_store}.rs` | ported | Live input: raw mode, bracketed paste, and a crossterm `EventStream` reader (#18). Mid-turn steer/queue/cancel keys, y/n approvals, keyboard answers, the `/model` gateway catalog, and resize reflow (#20). `adam dev` runs the UI against the supervisor proxy through `ClientTurnSource` (#27). Subagent child-stream sections, connection-auth panels, idle session follow, the registry `/add` handoff, and the full-screen `/traces` viewer (#37). eve's TUI tests are ported with parity fixes, including the setup panel, setup-command envelope, startup draft and output diagnostics (#78, #87). #96 added the runner test harness and the remaining `runner.test.ts` cases, dev rebuild rendering, and wired the dev supervisor's captured output and diagnostics into the renderer; the setup bridge supplies the structured `/add` and `/deploy` flows. | `cargo test -p adam-tui`; `cargo test -p adam-cli --test dev_tui_live -- --ignored --test-threads=1` |
| Multi-agent workspaces (`agents/<name>`, `--agent`, `internal/vercel/build-agent-workspace.ts`) | `crates/adam-build`, `crates/adam/src/workspace_serve.rs`, `crates/adam-host/src/workspace_gateway.rs`, `crates/adam-cli/src/agent_command.rs`, `crates/adam-cli/src/dev/watcher.rs` | partial | `adam_build::agent()` at a workspace root links every member into one binary, and `--agent` works on every agent-scoped command (#69). `adam dev` in a member watches the workspace package, tears down on SIGTERM/SIGHUP, and a member path error names the real module path (#73). `serve --workspace` runs one process per member behind a gateway at `/eve/<name>` with eve's landing page, and `adam build/start/deploy` work at a workspace root for all four targets (#86). **Open** (HANDOFF gap 2): the gateway does not proxy WebSocket upgrades, and `adam dev` at a workspace root runs one member. | `cargo test -p adam-host workspace_gateway`; `cargo test -p adam workspace_serve` |
| Distribution (npm package + `create-eve` → release binaries + git-tag deps) | `crates/adam-setup/src/scaffold/distribution.rs`, `crates/adam-registry/{build.rs,registry/}`, `.github/workflows/release.yml`, `xtask/src/release.rs` | adapted (release unexercised) | eve ships on npm. adam scaffolds `{ git = "https://github.com/gethamster/adam", tag = "v<version>" }` dependencies, and `ADAM_LOCAL_PATH` switches them to a local checkout. Generated Dockerfiles take the GitHub token as a BuildKit secret. The registry is embedded in the binary (`adam://registry`). `release.yml` builds four targets on `v*` tags after `check-release-version` (#60). **Open**: no tag has been cut, so the workflow has never run (HANDOFF "User-owned steps"). | `cargo test -p adam-setup distribution`; `cargo test -p adam-cli --test distribution -- --include-ignored` |

## Grep sweep results (crates/ + e2e/, this pass)

| Pattern | Hits | Classification |
|---|---|---|
| `todo!` | 5 | All benign — literal `todo!()` strings inside `adam-extension`'s `ast_scan.rs`/`capability_requirements.rs` test fixtures (source text being *parsed*, not executed). |
| `unimplemented!` | 16 | All benign — test-only trait mocks (`adam-sandbox/src/active_handles.rs` `FakeHandle`, `adam-channel-mcp/src/tools.rs`, `adam-channel-twilio/src/twilio_channel.rs` `StubSessionContext`) or `ast_scan.rs` fixture text. |
| `STUB` | 0 | — |
| `placeholder` (case-insensitive) | 182 | Mostly benign: UI placeholder text/attributes (`adam-tui`, `adam-web`, `adam-setup` prompt widgets), test names, and eve-parity design patterns that are *supposed* to say "placeholder" (`placeholder_auth()` deliberately mirrors eve's `placeholderAuth()`; the "placeholder executor" pattern in `adam-session/src/node_step.rs`, `adam-harness/src/background_tools.rs`, `adam-subagents/src/dynamic_tools.rs` is a documented, intentional stand-in swapped at construction, not a gap). Three doc comments (`adam-setup/src/slack/slackbot.rs:102`, `adam-setup/src/scaffold/update/channels.rs:19`, `adam-setup/src/flows/registry_session.rs:7,38`) describe sibling modules as "still a placeholder at the time of this port" — checked in this pass and all four referenced modules (`crate::scaffold::update::channels`, `crate::scaffold::update::update_slack_channel`, `crate::codegen::render_channel`, `crate::flows::deploy`) now exist with real implementations; the comments are **stale doc wording**, not live gaps — worth a follow-up cleanup pass but not a parity gap. |
| `not available in this build` | 1 | `adam-model/src/resolve.rs:258` — documented, intentional limitation (ChatGPT-subscription models need local `adam dev` login, out of scope for this build). Not a gap. |
| `#[ignore` | 3 | `adam-sandbox-microvm/src/backend.rs:782,816` — gated behind `ADAM_TEST_FIRECRACKER=1` + Linux/KVM, correctly skipped on a plain `cargo test` (one is a doc comment explaining the pattern, two are real `#[ignore = "..."]` attributes). Benign, matches eve's own environment-gated microvm tests. |
| `t.skip(` | 92 | False-positive pattern match: these are eve-doc-comment references to `adam-evals`' own `t.skip(reason)` eval-authoring primitive (`control_flow.rs`, `types.rs`, `context.rs`, `execute_task.rs`), not skipped adam tests. Zero `#[ignore]`d or `#[test]`-skipped adam unit tests found beyond the two microvm ones above. |

**Conclusion: the grep sweep found no untriaged real gap.** Every hit that looked concerning on a first read
resolved to either a benign pattern or a module that has since landed. The gaps that *are* real and open are the
ones enumerated from HANDOFF.md below, not new grep findings.

## Everything else eve ships

| eve area | adam crate(s) | status | evidence | how to verify |
|---|---|---|---|---|
| Background-task parent layer (`execution/tasks/parent/*`) | `crates/adam-session/src/tasks/parent/{delegate,dispatch,run_parent,control_shared,task_cancel,subagent_task_projection,hitl_proxy_steps,workflow_target}.rs` | ported | `commit 462580e` (initial port). The `cancelOwnedTask` watchdog (settle, then hard-cancel with `Engine::cancel_run`) had already landed, and its timer tests are ported (#5). `record_terminal_task_views` settles background-task instrumentation (#21), and there is an activity observer (#24). `routeProxiedDeliverStep` and task settlement (#62). `tasks::child::emit_task_activity_step` is called from `run_background_owner`, eve's `createBackgroundWorkflowOwner` call site (HANDOFF gap 5, closed in #102). | `cargo test -p adam-session tasks_parent_` |
| Intentional task wait (`tools/provided/task-wait.ts`, pinned `6fcd4658`) | `adam-tools::task_wait`, owning Session timer/inbox and root emission | native wait and current owner work verified | Default30-minute and explicit longer deadlines, first result/message/timeout wake, unchanged task lifetime, automatic results and root reply before waiting. Native `task_wait` follows the existing bare task-control names; current protocol27 tables and complete history translation remain separate gaps. | Actual compiled child-session/worker journeys and owning checks; `docs/upstream/integration/eve-current-work-wait-20261123.json` |
| eve's tasks tests | `crates/adam-session/tests/{tasks_parent_delegate,tasks_parent_dispatch,tasks_parent_hitl_proxy_steps,tasks_child_notify}.rs` and siblings | ported | Delegate, dispatch (including call order and fault injection), fresh dispatch, cancel-notification, HITL proxy steps, and tool-execution parent tasks (#3, #5, #19). In TEST-PARITY.md, `eve/tasks` has 6 of 7 files ported and 1 partial. | `cargo test -p adam-session --test tasks_parent_dispatch` |
| `fixture-tasks` e2e (background child tasks reach a terminal state) | `e2e/fixtures/fixture-tasks` | ported | 22 of 24 evals pass. The 2 skips match eve's own mock-world exclusions: for example, the `lifecycle-order` route audits journaled `notifyTaskParent` steps through `getWorld()`. #32 fixed workflow slot starvation, the context-take race, and task envelope routing; #77 fixed the nested-step replay-divergence hangs. | `cd e2e/fixtures/fixture-tasks && ADAM_DB=/tmp/x.db cargo run -q -p fixture-tasks-evals` |
| Workflow program tool runtime (`execution/dynamic-workflow/*`, code-mode sandbox) | `crates/adam-workflow-program` (QuickJS/`rquickjs`) | ported | New crate, `commit 70a4db2`: signed continuations, `maxSubagents`, cancellation, limits; wired into `adam-tools`' `workflow` tool. | `cargo test -p adam-workflow-program` |
| Channels (slack/github/teams/telegram/discord/linear/twilio/chat-sdk/linq/photon, `auth.ts`, `mcp.ts`) | `adam-channel-*`, `adam-chat-adapter*`, `adam-channel-auth`, `adam-channel-mcp`, facade `crates/adam/src/channels.rs` | ported, one named gap | eve's channel suites are ported (#36, #39, #55, #74). In TEST-PARITY.md, `eve/channel` has 9 of 14 files ported. Teams wire-format fix (`commit 2235722`). The Linq/Photon default webhook verifier is Vercel OIDC, as in eve (`commit c61dae4`). MCP: the generic streamable-HTTP server (#67), eve's `WorkflowAgentInvocationExecution` (#88), and the full scenario over a spawned server (#92). Every channel is re-exported as `adam::channels::<name>` behind a `channel-<name>` feature, all on by default. Generated modules and e2e fixtures import through the facade (#92, #95). Host request spans (#79). 2025-era request-bearing POSTs are answered over SSE and `DELETE` is the stateless 405, as the SDK answers them for eve. | `cargo test -p adam-channel-slack -p adam-channel-teams -p adam-channel-mcp -p adam-channel-eve`; `cargo test -p mcp-agent-channel-agent` |
| Connections (MCP client + SSE fallback, OpenAPI toolset, scoped auth/token eviction, interactive OAuth) | `adam-connections`, `adam-oauth` | ported | Dynamic-resolver boot gaps (`connection_search` visibility, `WorkflowBodyContext::get_token`/`require_auth`, ALS-context-wiping) fixed and merged (`commit ce96520`, confirmed in `commit 433c5c3`/`342eabe`/`42f69a4`). `adam-connections/src/openapi_spec.rs`'s "placeholder" grep hit is a doc comment describing its own `{name}` template-substitution feature, not a gap (checked this pass). | `cargo test -p adam-connections -p adam-oauth` |
| Setup (interactive onboarding, deploy, Slack provisioning, integration codegen) | `adam-setup` | ported, named gaps | SetupBridge, the registry session flow and the deploy flow (`commit 90e99cb`). Setup answers and `link` (#58). Declared setups (#59). Channel codegen now compiles (#75). Managed channel setups store credentials in the agent vault (#82). Test ports: scaffold, model-login, deploy-project, vercel-project and resolve-provisioning (#85). Vercel REST project/deploy stays **adapted** (Docker/systemd/fly/ssh). Stored channel credentials resolve on each use, so a rotated one applies without a restart (claude/handoff-small-gaps). Slack's signing secret and Photon's webhook secret also accept a lazily resolved secret, and the Photon setup registers the webhook and stores `IMESSAGE_WEBHOOK_SECRET` when the agent is already deployed (claude/secrets-and-prune). **Open** (HANDOFF gap 3): before the first deploy the Photon webhook stays a manual step. One stale module doc remains: `scaffold/update/connections.rs` still calls `render_connection` a placeholder. | `cargo test -p adam-setup` |
| Self-modification / source-change / ACP | `adam-self-modification`, `adam-source-change`, `adam-acp`, `adam-acp-buzz` | ported (per HANDOFF.md; not re-audited this pass) | No commits touching these crates in the `a65ab01..main` range; status unchanged from HANDOFF.md's "Done" claims from the prior session. | `cargo test -p adam-self-modification -p adam-source-change -p adam-acp -p adam-acp-buzz` |
| Evals (assertions, reporters, mock model, conformance) | `adam-evals` | ported | Scripted mock model is now content-addressed and per-session (`commit f4765bd`), and framework-authored user messages no longer shift the scripted step index (`commit c20f03e`) — this is what made authored skills run end to end. `conformance.rs`'s "placeholder" grep hit is doc text for its own id/timestamp-masking feature, not a gap (checked this pass). | `cargo test -p adam-evals` |
| Tracing/instrumentation (OTel spans, redaction, trace store, Datadog) | `adam-tracing`, `adam-instrumentation`, `adam-instrumentation-runtime` | ported | `commit 7bc0d84` ported the rest of eve's `agent-trace-context-store` and codec tests. HANDOFF's "durable `AgentTraceStateStore` beyond in-memory" gap was found, on verification, to already exist (`ContextAgentTraceStateStore`, installed at boot) — closed by verification, no code needed (per HANDOFF.md's own note). Authored instrumentation providers (`agent/instrumentation/<name>.rs` discovery → codegen) landed in `commit fff4700`. Later test ports and parity fixes: #40, #49, #53, #63, `agent-otel-provider` 67/67 (#72), and host request spans (#79). Terminal session events go through the session instrumentation seam, with a terminal span and a flush (HANDOFF gap 4, closed in #102). | `cargo test -p adam-tracing -p adam-instrumentation -p adam-instrumentation-runtime` |
| Client SDK (+ react/vue/svelte) | `adam-client` (wasm), `adam-web` (Leptos) | ported, adapted | Two `#[ignore]`d docs snippet tests re-enabled (`commit a3b453e`, "re-enable the client continuations/streaming tests"). React/Vue/Svelte are **adapted**: replaced by `adam-web` (Leptos/WASM) — an intentional architectural divergence, not a missing feature. | `cargo test -p adam-client -p adam-web`; `cargo test -p docs-snippets` |
| Current authorization client state | `adam-client::{session_utils,session,eve_agent_store,message_reducer}` | native attempt identity verified; complete work/history projection open | Response/store waits and message cards retain provider, exact optional attempt, original turn and sequence. Sibling sign-ins remain independent; foreign/unidentified completion cannot close an identified prompt. `EveAuthorizationPart` adds `attempt_id` and `sequence`; Rust struct-literal callers must supply them. `MessagePartIdentity::Authorization` keys reducer upserts. Server event wire types/status strings remain unchanged. Browser and deployed SDK consumers are not verified by these library/transport checks. | Owning client library and public Session/Store integration checks; `docs/upstream/integration/eve-authorization-client-20261123.json` |
| Current native work and waiting | `adam-client::session_utils::{CurrentWork,WaitingOn}`, Store snapshots and Web bridge | current native owner projection verified | Typed original turn, sequence, step and call identity distinguish session/model processing, pending human input and runtime work; descendant/stale results and opaque task-looking output cannot own or retire a call. No synthetic turn-wait boundary is emitted. Resumed answers restore compact pre-delivery state from a bounded prefix: partial answers retain their sibling, while the last answer waits for its receiving call and returns completed only after the owner finishes. Store initialization, live updates and reset share the work fold. Rust `TurnEventSummary` and `EveAgentStoreSnapshot` literals require the new `work` field. Current protocol27 tables/history, browser compilation/rendering and deployed SDK consumers are outside this proof. | Owning Client, actual compiled Session/worker human/task waits and native Web bridge checks; `docs/upstream/integration/eve-current-work-projection-20261123.json` |
| Required workflow authorization owner reports | `adam-session::tools::workflow::step_auth` | owner-ACK boundary verified; broader workflow/child wait P1 partial | New required reports use bounded native retries and a stable run/step resume identity; lost write acknowledgement does not duplicate the owner delivery. Failed required reports do not wait for an impossible ACK. Completion failure prevents returning a bearer; a body failure latch and report barrier prevent cached bearer retry from bypassing the owner acknowledgement. Abort refuses further resolution. Terminal cleanup remains best effort. Already-journaled swallowed failures, provider-completion replay and nested-child sign-in remain open; no bearer or callback token is added to a journal. | Session library, real Workflow body/owner exit and postcommit-loss tests, Workflow run and compiled child/session checks; `docs/upstream/integration/eve-workflow-authorization-owner-20261123.json` |
| Sandbox (docker/microvm/shell/process backends, workspace seeding, skills mount) | `adam-sandbox*` | ported, housekeeping gaps | `seed_workspace` now resolves the `$HOME/.agents/skills` model prefix per file (`commit d5fff4e`). SQLite pool acquire bounded to 20s to avoid a starved `get_hook_by_token` hang (`commit a855548`). `adam-sandbox/src/active_handles.rs`'s `unimplemented!()` hits are test-only mocks (checked this pass, benign). HANDOFF #8's empty-`seed_files` note was stale: `lazy_backend.rs:128` is a unit-test fixture, production prewarm passes `adam-session` `collect_seed_files`; stored templates are keyed by `adam_sandbox::template_build` (build version, base identity, docker seed-hash label). eve's `vercel`/`just-bash` backend names remain intentionally not carried over (**adapted**). Docker enforces domain allow-lists through the egress proxy, with pid-wrapper exec and tree kill, template pruning, and app-wide boot prewarm (#51). The process backend enforces network policy, sandboxes shut down on server exit, and prewarm.scenario is 14/14 (#71). The shell backend has no network at all. The shell and process backends' directory templates are built in a temporary sibling, touched on reuse and pruned by `adam dev` (claude/secrets-and-prune). **Open** (HANDOFF gap 6): there is no dev-run container cleanup (`stopDevelopmentSandboxResources`), stopped session containers accumulate, and the bundled artifacts source shares one sandbox key scope across binaries. | `grep -n collect_seed_files crates/adam-session/src/sandbox_provider.rs`; `cargo test -p adam-sandbox -p adam-sandbox-docker` |
| Registry (`eve add`), extension packaging | `adam-registry`, `adam-extension` | ported | `adam-extension` now detects the `state` capability and scans `dynamic!`/`context_key!` with a `syn` AST walk (`commit 2b061da`), `build_extension` mirrors the discoverable source tree into `dist` (`commit bbd7865`) — fixing dist-only extensions being unmountable. Grep hits in `config.rs`/`search.rs`/`ast_scan.rs`/`capability_requirements.rs` are all test names or fixture source text (checked this pass, benign). | `cargo test -p adam-registry -p adam-extension` |
| Registry items (eve `apps/docs/registry.json` + `apps/docs/registry/**`) | `crates/adam-registry/registry/{registry.json,connections,tools,instrumentation,channels,memory}/`, embedded by `crates/adam-registry/build.rs` | ported: 79 of eve's 106 items (27 skipped; `eve/self-modification` is `adam/self-modification`) | Each item keeps eve's name, title, description, envVars and docs/implementation metadata, and installs a Rust file at the `.rs` twin of eve's target. **Connections 45/45**: 44 new MCP connection items plus `connection/shopify` (setup only, as before). eve's Vercel Connect `connect("<slug>")` becomes `adam::connections::broker_authorization("<slug>")` (`app_broker_authorization` for `principalType: "app"`), backed by the self-hosted `adam-oauth` broker with discovery + dynamic client registration, so eve's `integration connect` provisioning setup is dropped. Datadog/Honeycomb's JWT-bearer `principalToSubject` has no broker equivalent and uses interactive OAuth (**adapted**). **Tools 13/13** re-export `adam::tools::*`. **Instrumentation 8/8** are `otel_integration` destinations over `adam_tracing::exporters::otlp_http_proto_span_processor` with eve's redacting export policy; Braintrust and PostHog use the vendors' OTLP intakes instead of their JS SDKs (**adapted**). **Channels**: `telegram` and `twilio` added (8 native channels were already present). **Memory**: `memory/file` only. **Skipped** (vendor npm packages with no Rust crate): `channel/blooio`, the 16 Chat SDK adapters (`channel/chat-sdk-{gchat,whatsapp,x,messenger,zernio,velt,sendblue,novu,liveblocks,kapso,dial,agentphone,lark,beeper,resend,gmail}`), `extension/{agent-browser,browserbase,blitzreels,github-tools,jetty,kernel,hindsight}`, `memory/{supermemory,upstash-agentkit,arcana}`. No item depends only on the Vercel platform itself; `connection/vercel` is Vercel's public MCP server and is ported. The items landed in #68 and are embedded in the binary (#60). `adam add` prints "Did you mean?" suggestions for a not-found item and checks `meta.adam.requires` before `--skip-install` setup (claude/handoff-small-gaps). **Open** (HANDOFF gap 7): the broker items were never run against live vendor servers. | `cargo test -p adam-registry --test embedded_offline`; `cargo test -p adam-cli --test registry_items_compile -- --ignored` (adds all 67 file-shipping items without setup to an `adam init` project on `ADAM_LOCAL_PATH` and runs `adam build`) |
| Extensions e2e | `e2e/fixtures/{extensions,dist-extensions,gadget-extension,gizmo-extension,toolkit-extension,js-only-extension,js-only-extension-src}` | ported | extensions 9/9, dist-extensions 3/3 passing with marker-scoped mock catalogs (`commit 8892b23`). `skill-script-resource` un-skipped and green — both underlying runtime gaps (bundled sources seeding from resolved app root, `SkillsProvider` binding `AUTHORED_SKILLS_KEY`) fixed (`commit 72eccd1`), closing the last item HANDOFF #3 flagged for this fixture. | `cd e2e/fixtures/extensions && ADAM_DB=/tmp/x.db cargo run -q -p extensions-evals` |
| Session/execution engine (turn loop, durable step contract, inbox) | `adam-session` | ported | `node_step.rs`'s "placeholder executor" grep hit is the documented background-tool stand-in pattern (benign, checked this pass), not the boundary-case marker HANDOFF flagged as untriaged — no other stub marker found in this crate this pass. | `cargo test -p adam-session` |
| Harness (tool loop, approvals/HITL, compaction, recovery, background/dynamic tools) | `adam-harness` | ported | `attachment_staging.rs`/`background_tools.rs`/`compaction.rs`/`handles/prompt.rs`'s grep hits are all test-only `unimplemented!()` mocks or doc comments for the deliberate placeholder-executor pattern (checked this pass, benign). Dynamic-tool default durable stamping (`ToolDefinition::new`/`new_durable`) landed in `commit 8db5fb7`/`ac03683`. | `cargo test -p adam-harness` |
| Subagents (local/remote dispatch, HITL proxy, error classes, token budget) | `adam-subagents` | ported | Local subagent dispatch confirmed end-to-end over real HTTP (`commit 42f69a4`, `1cdb139`). `dynamic_tools.rs`'s "placeholder executor" hit is the same documented pattern as `adam-harness`/`adam-session` (benign, checked this pass). | `cargo test -p adam-subagents`; `cd e2e/fixtures/subagent && ADAM_DB=/tmp/x.db cargo run -q -p subagent-evals` |
| Tasks kernel | `adam-tasks` | ported | Import-direction guard (`adam-tasks` depends only on `adam-protocol`) enforced by `xtask check-deps`; unchanged this session. | `cargo run -p xtask -- check-deps` |
| Authoring/compilation (definitions, discover, compiler, macros, build.rs) | `adam-protocol`, `adam-definitions`, `adam-catalog`, `adam-discover`, `adam-compiler`, `adam-macros`, `adam-build` | ported (per HANDOFF.md; not re-audited line-by-line this pass) | No commits touching these crates directly in range except downstream consumers (instrumentation codegen, `commit fff4700`). Not independently re-verified against eve source line-by-line this pass. | `cargo test -p adam-protocol -p adam-definitions -p adam-catalog -p adam-discover -p adam-compiler -p adam-macros -p adam-build` |
| Model layer (streaming providers, tool-call recovery, `models/auto` router, model auth) | `adam-model` | partial | Streaming providers and the `auto` router. Gateway `http-referer` and overloaded-stream retry (#46). Model auth: the dev broker in `adam dev`, the Codex token broker, per-request provider credentials, and ChatGPT endpoint state (#54). The "not available in this build" message in `resolve.rs` is the documented ChatGPT-subscription limitation. **Open** (HANDOFF gap 1): `/login` never writes `~/.adam/connection.json` (`write_default_connection` has no caller); the ChatGPT refresh lock covers one process only; `adam serve` has no keychain store; there is no Gateway evaluation-model client. | `cargo test -p adam-model` |
| Docs (pages, snippet compile-check) | `docs/` | ported | Client continuations/streaming snippet tests re-enabled (`commit a3b453e`); README + this file rewritten (`commit e9e99b9`, this document). Synced with #8–#18 (tool input validation, workflow `step`/`create_webhook`, `mock_fn`/`mock_evaluation_model`, extension config, `adam init`, CLI reference, Terminal UI, running evals) in the `claude/docs-sync` PR. | `cargo test -p docs-snippets` |
| Schema-validation stage before `actions.requested` | `crates/adam-harness/src/{execute_tool,model_call}.rs` | ported (closed this session) | `validate_tool_input_schema` (jsonschema) enforces the tool's input schema before `execute`, AI SDK `InvalidToolInputError` wording (`commit b861f75`, #8); unknown-tool (`AI_NoSuchToolError`), unparsable-JSON (V8 `JSON.parse` wording) and non-object messages plus the SDK check order (`commit 620a7de`, #10). Only difference: schema issue messages are jsonschema's, not zod's. Docs: `docs/tools/overview.md#when-the-model-sends-invalid-input`. | `cargo test -p adam-harness execute_tool`; `cd e2e/fixtures/agent-tools && ADAM_DB=/tmp/x.db cargo run -q -p agent-tools-evals dynamic-tools/schema-validation` |
| `WorkflowToolContext::create_webhook` / `step` | `crates/adam-definitions/src/tool.rs`, `crates/adam-session/src/tools/workflow/body.rs`, `crates/adam-session/src/workflow_webhook_route.rs` | ported (closed this session) | `createWebhook` as a durable webhook hook with static `respondWith`, the public `/.well-known/workflow/v1/webhook/:token` route (400/404/declared response or 202), and `"use step"` as a journaled `ctx.step` (`commit 13212ea`, #16). Not modelled: `respondWith: "manual"`; bodies are UTF-8 text. Docs: `docs/tools/workflows.md`. | `cd e2e/fixtures/agent-workflow-tools && ADAM_DB=/tmp/x.db cargo run -q -p agent-workflow-tools-evals` (15/15) |
| Extension config at runtime (`PACKAGE.config::<C>()`) | `crates/adam-runtime/src/extension_config.rs`, `crates/adam-definitions/src/extension.rs` | ported (closed this session) | Mount configs are validated against `adam-extension.schema.json` with defaults applied and bound per package namespace at graph resolution; `ExtensionPackage::config` and the context accessor read them (`commit 321aca0`, #11). Docs: `docs/extensions.md`. | `cargo test -p adam-runtime extension_config`; `cd e2e/fixtures/extensions && ADAM_DB=/tmp/x.db cargo run -q -p extensions-evals` |
| Sandbox seed files wiring | `crates/adam-session/src/sandbox_provider.rs` (`collect_seed_files`) | ported | The `lazy_backend.rs:128` `seed_files: vec![]` is the `delegates_prewarm_and_create` test fixture, not production (`commit 8515ea4`). | `grep -n collect_seed_files crates/adam-session/src/sandbox_provider.rs` |
| e2e goldens for `agent-agent-tool-controls`/`agent-basic-runtime`/`agent-subagents`/`agent-tools-sandbox` | `e2e/goldens/{agent-agent-tool-controls,agent-basic-runtime,agent-subagents,agent-tools-sandbox}` | **ported (closed this session)** | HANDOFF #9 said these were recorded but left untracked. `commit da384e5` recorded and committed all four, each verified stable across two independent fresh-DB runs. | `git log -1 --stat da384e5`; re-record with `cargo run -p xtask -- conformance --fixture agent-basic-runtime` |
| Mock model: scripted catalog and programmatic mocks | `adam-model/src/mock.rs`, `adam::models::mock_fn`, `adam_evals::mock_evaluation_model` | ported | Content-addressed per-session selection (`commit f4765bd`). Framework-authored user messages do not count toward the step index (`commit c20f03e`). The context-only filter (#12), the `[Task state]` exclusion (#65), and a default context window (#82). `mock_fn`/`mock_evaluation_model` (#14). The fixtures HANDOFF used to list here (`queued-request-identity`, `unified-http-session-operations`, `reset-channel-session`, `automatic-approval`) now pass: Their temporary failure exemptions were cleared in #80. | `cargo xtask ci e2e` |
| `agent-cancellation/generated-program-child-hitl` | `e2e/fixtures/agent-cancellation`, `adam_session::child_session_steps` | ported | Un-gated and 1:1 with eve's eval. The session body never awaits store I/O outside `ctx.step`, and child-runtime operations are journaled steps (#35, #38). | `cd e2e/fixtures/agent-cancellation && ADAM_DB=/tmp/x.db cargo run -q -p agent-cancellation-evals generated-program-child-hitl` |

### Compiler discovery follow-up

Eve [#4037](https://github.com/vercel/eve/commit/0e6bc96efb5c06f2b25cddb9060c89d2239e4e7b)
is adapted through the public native compiler: unresolved mounts retain the original
capability or missing-package diagnostic and write it to the diagnostics artifact.
Resolved mounts continue to contribute their bindings and child nodes.

The resource-path portion of Eve
[#3849](https://github.com/vercel/eve/commit/01cb6b47bbd192ea34f75e6a16988d44cf271880)
uses one reversible percent-encoded directory segment per compiled node. Uppercase
bytes and dots are escaped too, preventing case-folding and trailing-dot aliases.
Node IDs, source IDs and module-map keys are unchanged. Tests exercise actual disk
discovery and artifact writes with both Rust and Eve grammars, reserved punctuation,
device-name suffixes, NFC/NFD Unicode and literal percent spellings. Oversized names
propagate a filesystem error, preserve the last-good resource tree and clean staging.
Actual execution is qualified on Darwin; no Windows execution is claimed. The completed
[source review](upstream/eve-review-20261117.json) closes whole #3849 as already present:
Cargo's linked module identity needs no counterpart to the removed JavaScript global
channel-cache plugin. The [bounded receipt](upstream/receipts/discovery-diagnostics.json)
retains its original runtime and platform qualification limits.

Verify with `cargo test -p adam-compiler --test discovery_diagnostics`.

## eve top-level module → adam crate map

Every entry under `$EVE/packages/eve/src/*` (37 top-level dirs/files), matched to its adam crate and strongest
available proof.

| eve module | adam crate(s) | strongest proof |
|---|---|---|
| `acp` | `adam-acp`, `adam-acp-buzz` | `cargo run -p adam-cli -- acp --help` ported (`main.rs:601`); no dedicated e2e fixture — **unverified end-to-end**, unit-test coverage only. |
| `ai` | `adam-model` | Streaming Anthropic/OpenAI/Gemini/gateway clients, `cargo test -p adam-model`. |
| `approval` | `adam-harness` (HITL), `adam-tui/src/question_panel.rs` | `cargo test -p adam-harness`; `crates/adam-tui/tests/scenarios.rs:442-508`. |
| `channel` | `adam-channel*`, `adam-chat-adapter*` | `cargo test -p adam-channel-slack -p adam-channel-teams -p adam-channel-discord …` |
| `cli` | `adam-cli` | `cargo test -p adam-cli`. |
| `client` | `adam-client` | `cargo test -p adam-client`. |
| `compiler` | `adam-compiler` | `cargo test -p adam-compiler`. |
| `connections` | `adam-connections`, `adam-oauth` | `cargo test -p adam-connections -p adam-oauth`. |
| `context` | `adam-context` | `cargo test -p adam-context`. |
| `discover` | `adam-discover` | `cargo test -p adam-discover`. |
| `dynamic` | `adam-harness` (dynamic tools), `adam-subagents/src/dynamic_tools.rs` | `cargo test -p adam-harness -p adam-subagents`; `e2e/fixtures/agent-tools` 22/22 runnable evals green. |
| `evals` | `adam-evals` | `cargo test -p adam-evals`; used by every fixture's `-evals` binary. |
| `eve-channel` | `adam-channel-eve` | `cargo test -p adam-channel-eve`. |
| `execution` | `adam-session` (`tasks/parent`, `tasks/child`, `node_step.rs`) | `cargo test -p adam-session`; see Background-task parent layer row above. |
| `framework` | `crates/adam` (facade), `adam-macros`, `adam-protocol` | `cargo test -p adam`; `#[adam::tool]`/`agent!`/`channel!` macro-expansion tests in `adam-macros`. |
| `harness` | `adam-harness` | `cargo test -p adam-harness`; tool-loop, steering, compaction and approval-resume ports in #46, #50, #57, #61, #89. |
| `index.ts` | `crates/adam/src/lib.rs` | Facade re-exports; `cargo doc -p adam --no-deps`. |
| `instrumentation` | `adam-instrumentation`, `adam-instrumentation-runtime` | `cargo test -p adam-instrumentation -p adam-instrumentation-runtime`; `commit fff4700`. |
| `internal` | Split across `adam-definitions`, `adam-compiler`, `adam-cli/src/dev` (eve's `internal/application`/`internal/attachments` map to compiler/harness internals; `internal/dev-client` maps to `adam-cli`'s dev supervisor) | No single crate — **unverified as a unit**; covered piecemeal by the crates above. |
| `models` | `adam-model` (`auto` router) | `cargo test -p adam-model auto`. |
| `protocol` | `adam-protocol` | `cargo test -p adam-protocol`; protocol v25 union with goldens per HANDOFF.md. |
| `public` | `crates/adam/src/{channels,connections,context,...}.rs` (facade's public API surface) | `cargo doc -p adam --no-deps`. |
| `react` | `adam-web` (Leptos/WASM) | **adapted** — `cargo test -p adam-web`; not independently re-verified for full `useAgent`-style parity this pass. |
| `runtime` | `adam-runtime` | `cargo test -p adam-runtime`. Extension config is bound at graph resolution here (#11). |
| `sandbox` | `adam-sandbox`, `adam-sandbox-docker`, `adam-sandbox-microvm`, `adam-sandbox-process`, `adam-sandbox-shell`, `adam-sandbox-egress` | `cargo test -p adam-sandbox …`; `e2e/fixtures/agent-tools-sandbox` fanout/cli-install/subagent-sharing evals (`commit a2cac1b`, `b430a2f`). |
| `self-modification` | `adam-self-modification` | `cargo test -p adam-self-modification` (not re-audited this pass). |
| `services` | `adam-cli/src/dev` (`dev-client` maps to the dev supervisor's client half) | `cargo test -p adam-cli --lib dev::`. |
| `setup` | `adam-setup` | `cargo test -p adam-setup`. |
| `shared` | `adam-definitions`, `adam-protocol` (`agent-definition.ts`, `action-types.ts`) | `cargo test -p adam-definitions -p adam-protocol`. |
| `source-change` | `adam-source-change` | `cargo test -p adam-source-change` (not re-audited this pass). |
| `subagents` | `adam-subagents` | `cargo test -p adam-subagents`; `e2e/fixtures/subagent`. |
| `svelte` | `adam-web` (Leptos/WASM) | **adapted**, same as `react`/`vue`. |
| `tasks` | `adam-tasks` | `cargo run -p xtask -- check-deps` (import-direction guard). |
| `tools` | `adam-tools` | `cargo test -p adam-tools`; `e2e/fixtures/agent-tools`. |
| `tracing` | `adam-tracing` | `cargo test -p adam-tracing`; `commit 7bc0d84`. |
| `vue` | `adam-web` (Leptos/WASM) | **adapted**, same as `react`/`svelte`. |

## Init noninteractive follow-up (Eve #3596)

The complete [Eve #3596 merge](https://github.com/vercel/eve/commit/d98edb250f9179499e441e5670a188f9fc4d70c9)
adds `-n, --non-interactive` and returns after initialization when that option is explicit,
including when a terminal is interactive. Adam already had the long option and the handoff
guard; this follow-up adds the missing short alias. It preserves the native `-y` compatibility
behavior, project generation, dependency installation, new-project Git initialization, and the
default interactive `adam dev` handoff (`--onboard` only for a fresh scaffold). The merged source
does not add a `--scaffold-only` option.

The missing alias failed both a real parser regression and an actual init process before the
one-line registration change. The existing long option passed the actual scaffold/install/Git
fixture before that change. Six tests at the owning handoff seam independently prove that
explicit noninteractive mode with `interactive=true` never spawns, that the default interactive
path does spawn with the original target and onboarding choice, and that coding-agent,
non-terminal, unsuccessful-exit, and spawn-error behavior is preserved. The process fixture's
null stdin establishes its parser/pipeline contract; the injectable terminal and spawn controls
establish the interactive handoff behavior.

Qualification passed 298 CLI library tests, 3 binary tests, 39 init integration tests, 35 help
snapshots, 59 command tests, strict all-target CLI Clippy, formatting, and diff checks. These
executions used Darwin; the new shell fixture is restricted to Unix. Windows execution and
publication are separate qualifications.

The final LLVM export has a **49/49 mapped source-line union** for added production lines and
the complete handoff functions: `hand_off` 11/11 and `hand_off_with` 38/38. The alias attribute
has no executable mapping and is qualified by the parser, process, and help regressions. This
union combines the exact same source across the unit-test and CLI objects. LLVM's raw file
summary separately reports 36/49 (73.47%) and 8/9 function instantiations; it is not a 100% LLVM
summary or a branch-coverage claim. The inherited production-file unions are 188/479 (39.25%)
for `main.rs` and 701/806 (86.97%) for `init.rs`. No whole-workspace coverage claim follows.
The run used rustc 1.98.1 and the existing LLVM 22.1.8 exporter. See the
[source receipt](upstream/receipts/init-noninteractive.json) for the scoped qualification.

## Open items summary (HANDOFF.md "Known gaps", 2026-09-22)

All ten first-pass items are closed:

- generated-program-child-hitl (#35)
- the task tests and watchdog (#5, #19)
- fixture-tasks (#32, #77)
- the mock model (#12, #14, #65, #80)
- TUI setup and the dev runner (#15, #18, #20, #37, #87, #96)
- `adam init` (#9, #13, #59)
- schema validation and webhooks (#8, #10, #16)
- extension config and seed files (#11, `commit 8515ea4`)
- goldens (#1)
- this document (#2, #95)

The open list is now:

| HANDOFF gap | Item | Row above |
|---|---|---|
| 1 | Model-auth persistence (`connection.json`, cross-process lock, serve keychain, Gateway eval model) | Model layer |
| 2 | Workspace gateway WebSocket proxying; `adam dev` at a workspace root | Multi-agent workspaces |
| 3 | Photon webhook before the first deploy; Photon validation skip | Setup |
| 4 | Closed (#102): terminal session-event instrumentation span | Tracing/instrumentation |
| 5 | Closed (#102): `emit_task_activity_step` caller; hooks inside steps; serialized observability state | Background-task parent layer |
| 6 | Sandbox dev-run cleanup, container accumulation, bundled key scope | Sandbox |
| 7 | Registry breadth (27 npm-only items) | Registry items |
| 8 | Test-parity backlog | [TEST-PARITY.md](TEST-PARITY.md) |
| 9 | Small items (a stale doc comment, orphaned worker after a macOS SIGKILL, adapted `link --team`/`integration connect`) | Setup; `link`; `integration connect` |


### Upstream terminal editing follow-up (unreleased)

Adam adapts Eve [#3430](https://github.com/vercel/eve/pull/3430): Option/Alt+Backspace follows Alt+Left's Unicode/grapheme word span through the shared editor and searchable filters. The original native adaptation in `e3e25d64014ac59032c98b7d58b751e76c29470b` preserves multiline deletion, attached and standalone combining marks, Ctrl+W/plain Backspace, marked selections and fixed model pages. The decoder follow-up in `1954100c2f665bf817737918249450c1e2be50a2` completes the two missing xterm modifyOtherKeys forms while retaining crossterm as the sole terminal reader. Fresh Darwin ARM64 PTYs now qualify all six source forms through Adam's actual asynchronous host event stream: ESC+DEL, ESC+BS, kitty CSI127;3u/CSI8;3u and xterm CSI27;3;127~/CSI27;3;8~. Windows has not been qualified.

The follow-up patches the pinned published crossterm 0.28.1 source because the checked maintained decoder revisions still reject CSI-27 input. The [vendor provenance](../vendor/crossterm/ADAM-PATCH.json) binds the archive, license and unchanged source hashes; the authored production change recognizes exactly the two required forms. The [PTY runner](../crates/adam-tui/tests/terminal_protocol_pty.py) provides a repeatable fixture for the host stream. The ordinary Unix Cargo suite now invokes that same six-form runner through the current test executable, with a forty-second parent bound and six-second child bounds. Local execution remains Darwin ARM64; Linux execution is left to the existing workspace CI job.

Eve [#3627](https://github.com/vercel/eve/pull/3627) is adapted by removing only the implicit Enter badge from searchable picker rows. The cursor remains; explicit provider action badges still render. Actual narrow/wide row assertions and both existing model-picker integration snapshots verify the change.

All 1,343 affected TUI package tests and 33 direct production-parser unit cases pass, including the earlier editor/filter regressions and new decoder preservation controls. Strict affected all-target Clippy, formatting and diff checks pass. The six mapped added production lines and all 39 mapped lines of the complete touched decoder function are covered (100% each), including its error closure. The entire inherited parser measures 383/580 production lines (66.03%); no test code enters these denominators. The earlier editor/filter coverage remains documented in the [original receipt](upstream/receipts/terminal-editing.json). The [decoder completion receipt](upstream/receipts/terminal-decoder-completion.json) records the new source and execution evidence. Release and installed-consumer qualification remain integration-owner work.
