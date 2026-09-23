# adam handoff — status as of 2026-09-21 (second session)

`adam` is a Rust reimplementation of Vercel's `eve` agent framework (https://github.com/vercel/eve), built in this
cargo workspace to the plan in `docs/PLAN.md`. Non-negotiable constraints from the project owner: **full feature
parity with eve, zero TypeScript in the repo, wire names stay `eve`** (`/eve/v1/*`, `x-eve-*`, context keys `eve.*`,
workflow ids `workflow//eve//…`), self-hosted single binary with SQLite or Postgres, one crate per eve component.

**Repo:** https://github.com/gethamster/adam (private), `main` branch. README.md at the root has the crate map and
quick start; `docs/PARITY.md` is a first-pass parity checklist (partially evidenced — see its own caveats).

The eve reference checkout used for porting is a scratchpad clone (not part of this repo); re-clone with
`git clone --depth 1 https://github.com/vercel/eve.git` and set `ADAM_EVE_CLONE` for the tests that gate on it.

## Gates (run these before trusting anything)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
cargo run -p xtask -- check-deps      # import-direction guard (decision 14 in docs/PLAN.md)
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo run -p xtask -- e2e             # builds every e2e/fixtures/* agent and runs its evals (mock model)
cargo run -p xtask -- e2e --world postgres   # needs ADAM_TEST_POSTGRES_URL
cargo run -p xtask -- soak --minutes 5
cargo run -p xtask -- ci              # all of the above in CI order (.github/workflows/ci.yml mirrors it)
```

Status at the end of this session on the final tree: fmt, clippy `-D warnings`, rustdoc, `cargo deny check` and
check-deps (143 crates) all green; `cargo test --workspace` green except two tests that fail only under the
full parallel workspace run and pass alone (`adam-sandbox-docker backend::tests::create_run_and_delete_round_trip`,
`adam-evals cli::eval_client::tests::a_remote_target_without_a_token_stays_anonymous` — likely shared-env/docker
contention; make them hermetic). `xtask e2e` was
NOT re-run across all 39 fixtures this session (individual fixtures were run by the agents that touched them; see
below). `gh`/`cargo` may be missing from a fresh shell's `PATH`; check `/opt/homebrew/bin` and `~/.cargo/bin`.

## Done this session (all on `main`)

| Area | What landed |
|---|---|
| Background-task parent layer | eve `execution/tasks/parent/*` ported: `delegate`, `dispatch`, `run_parent`, `control_shared`, `task_cancel`, `subagent_task_projection`, `hitl_proxy_steps`, `tasks/workflow_target` (`crates/adam-session/src/tasks/parent/`). `WorkflowBodyContext::agents()` returns the live declared-agent snapshot. `task_cancel` is dispatched; `task.inputRequests`/`task.authorizationEvents` are routed to the child runtime. |
| Workflow program runtime | New `crates/adam-workflow-program` (QuickJS via `rquickjs`): eve's `execution/dynamic-workflow/*` + code-mode sandbox, signed continuations, `maxSubagents`, cancellation, limits; wired into `adam-tools`' `workflow` tool. eve's tests ported. |
| Authored instrumentation providers | `agent/instrumentation/<name>.rs` discovered, compiled to `instrumentation/*` bindings, codegen'd, re-exported from `adam::instrumentation`. |
| Runtime fixes | Session-create `operationId` idempotency actually converges (continuation-token namespacing bug); `ADAM_LOCAL_BASE_URL` exported by `serve` and by adam-evals' spawner; Linq/Photon default webhook verifier is Vercel OIDC (was accept-all); IPv4-mapped loopback etc. from the prior session remain. |
| CLI/TUI/setup | adam-cli wires real adam-setup/adam-tui bridges, eve's TUI `dev` flags, `invoke --resume/--json-schema`, `init` non-empty-dir confirm + staged `init-git` flow + `adam dev --onboard` handoff; TUI `/login /add /deploy` SetupBridge implemented in adam-cli (`setup_tui_bridge.rs`). Setup answers: JSON `--answer key=<value>` (eve `parseSetupAnswer`) with headless `completed`/`blocked` NDJSON events (exit 2) on `integration setup`, `link` and `init` (`adam-setup/src/setup_answers.rs`); `adam link` ports eve's preconditions and prompt-free `--project` path onto the four self-host targets (`adam-cli/src/link.rs`); `integration setup web` scaffolds the real Web Chat client instead of a placeholder module. |
| Extensions | `adam-extension` detects the `state` capability (`context_key!`) and scans `dynamic!` with a `syn` AST walk; `build_extension` mirrors the source tree into `dist` (dist-only extensions were unmountable before). |
| e2e | New fixtures: `agent-channels`, `agent-openapi-swagger`, `agent-authored-bundling`, `fixture-tasks`, `extensions`, `dist-extensions`, `gadget-extension`, `gizmo-extension`, `toolkit-extension`, `js-only-extension(-src)`; shared `e2e/e2e-config` crate (`ADAM_E2E_MODEL`, `ADAM_E2E_WORKFLOW_WORLD`, `e2e_model()` etc.); `xtask e2e/conformance --model <id>` accept real models; `.github/workflows/nightly-evals.yml` (Postgres world + real-model job). Un-skipped and passing: agent-router, hidden-subagents, disabled-subagent-tool, deploy-service.wait, fanout-deploy, session-create-idempotency, sandbox fanout/cli-install/subagent-sharing, docs client snippets. |
| Docs/tests | adam-tracing/instrumentation-runtime trace-store tests fully ported (durable store already existed); rustdoc clean on late crates; README, docs/PARITY.md. |

Closed by verification (no code needed): Slack socket mode does not exist in eve; the durable
`AgentTraceStateStore` (`ContextAgentTraceStateStore`) already existed and is installed at boot.

## Known gaps / next work (in priority order)

1. **`agent-cancellation/generated-program-child-hitl`** is un-gated and matches eve's eval 1:1 (send →
   requireInputRequest → respond → assertions). The frequent "`workflow` never recorded" failure went away with the
   content-addressed per-session mock selection (f4765bd) and the context-only mock filter (#12). The rare
   nested-hook-resume hang had the same root cause as #23's session-end deadlock: the session workflow body awaited
   store I/O directly (every `ChildSessionRuntime` call — proxying the child's question onto the parent stream,
   the `agent-settled` `resume_hook`, routing, cancellation — plus the workflow-tool-run report / subagent.completed
   writes and the cancelled-turn settlement). The executor only polls the body between its own durable operations,
   so a body future holding the SQLite writer permit or a pooled connection could be left unpolled while the
   executor waited on the same resource. `adam_session::child_session_steps::StepChildSessionRuntime` (installed by
   the session entry) now runs every child-runtime operation as a journaled step, as eve's `*Step` functions are;
   `SessionStateCursor::emit_session_event_step` covers the workflow-tool-run report / subagent.completed writes
   (#29 moved the boot and `settleCancelledTurn` into steps). The eval also went
   from ~5.5s to ~1s (the body-level I/O used to stall until the executor's next wake-up). Rule for new code: a
   workflow body must never await `Engine`/store/`RunWritable` I/O outside `ctx.step`.
2. **eve's tasks tests, partially ported**: `crates/adam-session/tests/{support/mod.rs,tasks_parent_delegate.rs,
   tasks_parent_dispatch.rs,tasks_parent_hitl_proxy_steps.rs}` port delegate (5/5), the portable dispatch and
   record-task-input-request cases, on a real Engine+MemoryStore harness (WorkflowCtx has no public constructor).
   Not yet: `recordTerminalTaskViewsStep`, `tool-execution.integration.test.ts`, `cancel-notification.integration
   .test.ts`, `child/notify.test.ts`. Real parity gaps found: eve's `cancelOwnedTask` has timer/watchdog machinery
   (hard-cancel after N seconds, retry after inbox closed) that adam's `tasks/parent/{dispatch,task_cancel}.rs`
   lacks; the child-side task machinery is now ported (`crates/adam-session/src/tasks/child/notify.rs`, tests in
   `tests/tasks_child_notify.rs`) and `BackgroundOwner` now notifies through `tasks::child::notify_task_parent` (journaled step), but
   `emit_task_activity_step` is called in production (`run_background_owner` → `emit_task_activity`, eve's
   `createBackgroundWorkflowOwner` call site; the old "no caller" note was stale). Historical note — fixture-tasks' skipped evals used to stall: e.g.
   `task.lifecycle.fail.accepted-nonterminal` passes all 96 pre-terminal gates then the task never reaches
   `failed` within 30s — the child's terminal outcome never reaches the parent; trace run_background_owner's
   outcome path (child turn end → owner `handle_report`/outcome → parent inbox) with a live run.
   claude/terminal-instr-task-leftovers: out-of-turn terminal `session.completed`/`session.failed` now go through
   `SessionInstrumentationInstaller::bind_terminal_session_event` (eve's `bindSessionInstrumentation(...).createHandleEvent`,
   terminal span + flush); `create_hook`/`set_attributes` inside a step get step-mode semantics (hook reads fail with the
   SDK error, attributes are a direct unjournaled run write); `shared/serialized-observability-state` is ported in
   `adam-protocol` and used by the turn-step result and cancelled-batch epilogue. fixture-tasks now 22/24 (2 skipped).
3. **New fixtures, first end-to-end run**: agent-channels 1/1 and agent-openapi-swagger 2/2 runnable pass.
   fixture-tasks: 2/24 pass, 21 skipped with reasons — background child tasks never reach a terminal state in
   the eval harness (needs item 2). extensions 9/9 runnable and dist-extensions 3/3 pass (marker-scoped mocks; `skill-script-resource` stays
   skipped: both runtime gaps are fixed — bundled sources now seed from the resolved app root and `SkillsProvider` binds
   `AUTHORED_SKILLS_KEY` each step — but the eval itself still needs its mock.json entry (a scripted
   `load_skill("local-guide")` then `bash` of the sibling script) and a run; also re-check
   `e2e/goldens/agent-skills/skills/auto-invocation.ndjson` with `xtask conformance`.) agent-workflow-tools 15/15 (no skips).
4. **Mock model**: framework-authored user messages (skills/agents reminders) no longer count toward the scripted
   step index (adam-model mock.rs), which made authored skills work end to end: agent-skills 5/6 (`prompt-prefix`
   still gets no `capture_prompt` call — check its queue against the injected prefix message), extensions 10/10,
   agent-tools 22/22. The scripted catalog also matches `whenUserMessageIncludes` markers against any user message in
   the session and never shares position state across sessions (multi-turn-session, cancel-turn etc. fixed). Still
   open: `agent-cancellation/queued-request-identity` (count-based index drifts when one marker group emits more
   tool results than others), `unified-http-session-operations` and `reset-channel-session` (pre-existing,
   non-mock assertions), `agent-tools` is 22/22 runnable evals green (dynamic-tool durable stamping now covers to_model_output/approval,
   channel metadata is projected onto new sessions, narrower dynamic-tool scopes shadow wider ones); and the evals eve runs against a programmatic `mockModel({respond})`
   (`agent-evaluate/*`, `agent-memory/file-provider`, `workflow-agent-metadata`) which need an authored
   programmatic-mock seam.
5. **TUI**: setup panels/pickers are painted and key-driven from a real terminal. Landed: planner batch navigation
   (back/skip), model-picker page gating (fixed/pick, external routing, custom tier), provider-default reasoning tier
   and known-vs-unknown capabilities, the provider picker's cancellable async key-validation phase and two-stage Esc,
   key buffering between questions, scenario snapshots for all of these (#15 and before), and the setup bridge in
   `crates/adam-cli/src/setup_tui_bridge.rs` no longer uses `unsafe` (a channel of renderer calls served inside the
   bridge call). The live input path is wired too: `run_loop.rs` opens stdout plus raw mode/bracketed paste
   (`screen::HostTerminalMode`) and spawns a reader over `crossterm`'s `EventStream` (`terminal_input.rs`,
   `TerminalRenderer::attach_input`, eve's `#attachInput`/`#feedRaw`) that queues keys for whichever reader is
   active — the prompt editor, or the setup pump while `/login`, `/add`, `/deploy`, `/model` or the `--onboard`
   wizard has a question parked. `next_key` now awaits the next key on a live source (no 10ms idle give-up), and
   the idle pump also wakes when a question parks (`TuiPrompter::question_opened`); covered by
   `a_live_terminal_drives_model_selection_through_the_setup_pump` (injected event stream, not `push_key`) (#18).
   #20 added key input during turns (steer/queue/Esc+Ctrl+C cancel), y/n tool approvals and keyboard question
   answers, the AI Gateway catalog behind bare `/model`, and transcript reflow on resize.
   **The TUI is now connected to the running agent**: `crates/adam-tui/src/client_turns.rs` ports eve's runner
   session plumbing (`#streamTurn`, `#createTUIStreamResult`, `#requestTurnCancellation` with 8×250ms retries,
   `#recoverFailedSession`, `#resetCurrentSession`) and `eveEventsToTUIStream` as `ClientTurnSource` +
   `EveStreamTranslator` over an `adam-client` `ClientSession` (create → `send` with `turnPolicy: "queue"` →
   `respond` for approvals/questions, mid-turn `steer` through `SteeringStream`); `TurnSource::stream_respond`
   streams resumed turns live. `AdamTuiBridge::tui_options` hands it the supervisor's public proxy URL (fixed
   across rebuild/swap, so a structural rebuild is invisible to the session), builds a Remote target for a
   non-loopback `adam dev <url>` (no `/login /add /deploy`), and backs `/traces` with the local spool
   (`crates/adam-cli/src/tui_trace_store.rs`). `adam init`'s dev handoff now passes the project via cwd/`--cwd`
   (it used to pass the path as the URL positional). Tests: 18 translator/session tests in
   `client_turns_tests.rs` (eve's `runner.test.ts` failure-cascade, reused-step-index, replay-guard,
   rejected-result, gateway-hint cases plus create/queue, session.failed recovery, approval round trip, reset,
   resume over a scripted transport), and `crates/adam-cli/tests/dev_tui_live.rs` (`#[ignore]`d: real `adam dev`
   on `hello` asserting the mock reply in the transcript, and on `agent-tools-hitl` approving `guarded-echo`
   with `y`; `DevOptions::worker_env` passes `ADAM_MOCK_SCRIPT`/`ADAM_DB` to the worker).
   The runner's session plumbing is now complete: the translator reports `subagent.*`,
   `authorization.*`, background receipts and registry handoffs through `client_turns::StreamObserver` to
   `session_hooks::SessionHooks` (eve's `#subagentPump`, `#connectionAuthRuns` /
   `#enterPendingConnectionAuthorization`, `#pendingRegistrySetups`), so subagent sections stream their
   child sessions through `SubagentPump` → `TerminalRenderer`'s `SubagentView` (proxied child approvals are
   answered through the parent session's `respond`); authorization panels render eve's
   `formatConnectionAuthContent` text and a turn parked on a framework-owned OAuth callback keeps following
   the session (`TurnSource::stream_current`) until `authorization.completed`; while the prompt is open,
   `run_loop::follow_idle_session` (eve's `#followIdleSession`, over `TurnSource::follow_idle`) renders
   server-initiated turns via `render_idle_stream` and suspends the prompt for a parked approval/question;
   a `needs-terminal` registry result (root `selfmod__registry_add` or the `self-modification__agent`
   child's `registry_add`) opens `/add <address>` between prompts (local targets only); and `/traces` opens
   the full-screen alt-screen viewer (`TraceViewerSession` wired into `TerminalRenderer` as a
   `TraceViewerRenderer`). Tests: 12 runner cases in `run_loop_session_tests.rs` over a scripted transport
   and scenario snapshots (tui-traces.ts port, idle wake/suspension). Remote vs local is still a loopback
   heuristic, not eve's `isActiveDevelopmentServerForApp` probe; the viewer's copy-to-clipboard uses the
   native clipboard command only (the `Screen` seam has no raw write for OSC 52).
6. **`adam init`**: install-diagnostics, failure-policy cleanup, agent-instructions text and the
   `scaffold_base_project` scaffold are ported (#9, #13); `--channel-web` and `--non-interactive --answer` for the
   non-empty-directory questions landed with the setup-answers PR. `init --agents <names>` and `adam add` running
   declared setups (`--non-interactive`/`--answer`/`-y`, blocked exit 2) landed in `claude/cli-add-agents`.
   Workspaces compile since `claude/multi-agent-workspace`: `adam_build::agent()` at a workspace root links every
   member into one binary (`__adam_agent_<i>_<name>` modules, `ADAM_WORKSPACE_AGENTS`), the binary selects a member
   by `--agent`/app root (`adam::entry::main_workspace`), and eve's `agentCommand` `--agent <name>` is on every
   agent-scoped command (`adam-cli/src/agent_command.rs`); `adam build` at a workspace root builds all members.
   Workspace-peer subagents (`subagent_workspace! { name: "b" }`) compile: the loader also indexes peers' linked
   modules. Since `claude/dev-followups`: a member's code that names `crate::__adam_modules` gets a `compile_error!`
   naming the file, line and its real path `crate::__adam_agent_<i>_<name>::__adam_modules` (relative `super::`
   paths work in both layouts); `adam dev` in a member also watches the workspace package's `src/`, `Cargo.toml`,
   `build.rs`, env files and `Cargo.lock`s (eve's `resolveAuthoredWatchPaths` rules, `dev/watcher.rs`
   `resolve_watch_set`); `adam dev` stops on SIGTERM/SIGHUP and drains its worker's process group; `adam deploy`
   refuses a member (eve wording). **Workspace deploy landed in `claude/multi-agent-serve`** (eve
   `internal/vercel/build-agent-workspace.ts`, `build-multi-agent-landing-page.ts`, `cli/commands/build.ts`
   workspace branch). eve deploys a workspace as one Vercel Services project with a service per member, so adam
   keeps process isolation literally: `<bin> serve --workspace` (`adam/src/workspace_serve.rs`) spawns the same
   binary once per member (`--agent <name> serve` on a loopback port, member app root, `ADAM_DB` suffixed
   `.<name>`, `EVE_PUBLIC_ROUTE_PREFIX=/eve/<name>`, shared `ADAM_PUBLIC_URL`) and serves
   `adam-host/src/workspace_gateway.rs` on the public address: eve's two route transforms per member
   (`^/eve/<name>/v1/(.*)$` → `/eve/v1/$1`, `^/eve/<name>/?$` → `/`), the landing page at `/`
   (`buildHomePageHtml` with "eve agents" / "N agents are up and accepting messages."), 404 otherwise; bodies
   stream both ways. A member exit stops the set; SIGTERM drains every member. Callback, remote-child and OAuth
   URLs join a named mount compactly (`/eve/<name>/v1/...`, `joinEveRoutePath`) in
   `adam-session/src/workflow_callback_url.rs` and `adam-oauth/src/routes.rs`; `serve.rs` prefixes the
   subagent callback base and OAuth origin. `adam build` at a root writes `<root>/.adam/agent-summary.json`
   (`createMultiAgentSummary`; `summaryPath` points at each member's frozen manifest, adam having no per-agent
   summary). `adam start` at a root (no `--agent`) runs `serve --workspace`. `adam deploy` at a root: docker's
   Dockerfile copies `agents/` (owned by the service user) and runs `serve --workspace`, `.dockerignore` drops
   `**/.adam/`; the systemd/ssh unit runs `serve --workspace`; fly reuses the Dockerfile. The eve refusal of a
   `vercel.json` service graph maps to an existing `compose.yaml` declaring other services or a `fly.toml` with
   `[processes]`. Client/CLI `--url http://host/eve/<name>` already worked (`adam-client/src/url.rs`).
   Still open: WebSocket upgrades are not proxied by the gateway; `adam dev` at a workspace root still runs one
   member.
7. **Schema validation stage**: adam-harness has no JSON-Schema constraint enforcement before `actions.requested`
   (`agent-tools/schema-validation`).
8. ~~Extension config / empty `seed_files`~~ — **both stale, verified on main 2026-09-22**. Extension config is bound
   at hydration (`adam-runtime/src/resolve_agent_graph.rs` → `extension_config::bind_extension_mount_configs`,
   `commit 321aca0`, #11) and read via `ctx.extension_config::<C>()` (`adam-extension/src/config_access.rs`).
   `lazy_backend.rs:128`'s `seed_files: vec![]` is the `delegates_prewarm_and_create` unit-test fixture; production
   prewarm passes real seeds from `adam-session/src/sandbox_provider.rs` `collect_seed_files` (`commit 8515ea4`).
   Stale templates built before seeding are now rotated by `adam_sandbox::template_build`
   (`SANDBOX_TEMPLATE_BUILD_VERSION`, base-image identity, docker seed-hash label).
9. `e2e/goldens/{agent-agent-tool-controls,agent-basic-runtime,agent-subagents,agent-tools-sandbox}` were recorded by
   agents this session but left **untracked** (stability unverified) — re-record deliberately with `xtask conformance`.
10. `docs/PARITY.md` needs the sub-audit evidence folded in (channels, connections, catalog, authoring, runtime core,
    evals/tracing/client/sandbox audits all came back "ported" except the items above).

## Conventions the next person should keep

- Commit per crate/milestone once `cargo test -p`, `clippy -D warnings`, `fmt` and `check-deps` pass; trailer
  `Co-Authored-By: Claude <model> <noreply@anthropic.com>` naming the model that wrote it.
- New crate dirs must get `Cargo.toml` + `src/lib.rs` (or `main.rs`) in the same step — a half-scaffolded member
  breaks `cargo metadata` for every concurrent session.
- Agents/automation: one worker per crate, **no nested fan-out** (this session's nested agents multiplied the task
  count to 30+ and starved the shared target-dir lock), foreground builds, commit each slice as soon as it is green.
- Fixture evals by hand: pass `ADAM_DB=<fresh file>` like `xtask` does.
- `gh`/other Homebrew tools may not be on a fresh shell's `PATH`; check `/opt/homebrew/bin` explicitly.

### Build economy

`target/` grows fast with ~40 fixture crates in the workspace (incremental caches alone hit 41 GB in one week).
`[profile.dev]`/`[profile.test]` in the root `Cargo.toml` now set `debug = "line-tables-only"` so backtraces still
resolve without paying for full DWARF. On top of that:

- Export `CARGO_INCREMENTAL=0` for agent sessions — incremental caches are the single largest contributor to
  `target/` size and buy little for one-shot `-p <crate>` builds.
- `rm -rf target/debug/incremental` is always safe to run; it only deletes incremental caches, never build output.
- Run `cargo clean -p <fixture>-agent` between sweeps of the fixture crates instead of a workspace-wide
  `cargo clean` (which forces every crate, including deps, to rebuild for the next session).
- Watch for stalled, zero-CPU `rustc` processes holding the build lock (a crashed/killed agent shell leaves these
  behind) — `ps aux | grep rustc` and `kill` any that are idle; they block every other session's build until
  cleared.
- `.cargo/config.toml` already exists and does not set `incremental = false` — several sessions' fixture-eval
  loops (`cargo run -q -p <f>-evals`) rely on incremental rebuilds staying fast, so don't add it there. Prefer
  `CARGO_INCREMENTAL=0` per-session (above) when disk is tight instead of disabling incremental workspace-wide.

## Postgres e2e world triage — complete (2026-09-22)

Every e2e fixture (except `agent-background-tools` and `fixture-tasks`, owned elsewhere) was run
against a fresh `postgres:16` database (`ADAM_POSTGRES_URL`, one `CREATE DATABASE` per fixture) and
every failure was re-run against a fresh sqlite `ADAM_DB`. **No Postgres-specific failure was
found**: each fixture that fails on Postgres fails identically on sqlite, and every fixture that
passes on sqlite passes on Postgres (row counts confirmed the Postgres store was really in use).
The per-fixture Postgres-vs-sqlite table lives in PR #7. The remaining failures were shared
runtime/fixture gaps, not store bugs. Several are already fixed on main: agent-evaluate boot
(dynamic-model `modelContextWindowTokens` config rejection, #14; agent-tools-hitl and
agent-tools-hitl-openai hit the same boot error), extensions/dist-extensions build
(#13, `xtask prepare-extensions`), agent-schedules `schedules.N.binding` info-route error (#17), and
agent-memory `custom-provider` (#12/#14). Still open as shared (non-store) gaps at triage time:
compaction envelope/measured, session token-limit, session-timeout rollover, subagents-hitl,
agent-model `catalog-cache`, agent-cancellation's four evals, agent-tools-sandbox `hook-stop`. `xtask conformance --world postgres`'s
first-fixture JSON-parse EOF was not investigated (out of scope).
