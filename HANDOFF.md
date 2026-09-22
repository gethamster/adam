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
| CLI/TUI/setup | adam-cli wires real adam-setup/adam-tui bridges, eve's TUI `dev` flags, `invoke --resume/--json-schema`, `init` non-empty-dir confirm + staged `init-git` flow + `adam dev --onboard` handoff; TUI `/login /add /deploy` SetupBridge implemented in adam-cli (`setup_tui_bridge.rs`). |
| Extensions | `adam-extension` detects the `state` capability (`context_key!`) and scans `dynamic!` with a `syn` AST walk; `build_extension` mirrors the source tree into `dist` (dist-only extensions were unmountable before). |
| e2e | New fixtures: `agent-channels`, `agent-openapi-swagger`, `agent-authored-bundling`, `fixture-tasks`, `extensions`, `dist-extensions`, `gadget-extension`, `gizmo-extension`, `toolkit-extension`, `js-only-extension(-src)`; shared `e2e/e2e-config` crate (`ADAM_E2E_MODEL`, `ADAM_E2E_WORKFLOW_WORLD`, `e2e_model()` etc.); `xtask e2e/conformance --model <id>` accept real models; `.github/workflows/nightly-evals.yml` (Postgres world + real-model job). Un-skipped and passing: agent-router, hidden-subagents, disabled-subagent-tool, deploy-service.wait, fanout-deploy, session-create-idempotency, sandbox fanout/cli-install/subagent-sharing, docs client snippets. |
| Docs/tests | adam-tracing/instrumentation-runtime trace-store tests fully ported (durable store already existed); rustdoc clean on late crates; README, docs/PARITY.md. |

Closed by verification (no code needed): Slack socket mode does not exist in eve; the durable
`AgentTraceStateStore` (`ContextAgentTraceStateStore`) already existed and is installed at boot.

## Restart checkpoint (2026-09-22, end of the second session)

**Uncommitted work in the orchestrator's worktree was checkpointed as a WIP commit on branch
`claude/handoff-subagent-orchestration-77cbdd` (NOT on main).** It bundles three verified-in-parts slices that must be
re-verified and then landed on main one at a time:
1. `crates/adam-model/src/mock.rs`: the scripted mock now ignores only `ContextInstruction`/`ContextState` user
   messages (the previous commit's broader filter hid `ExecutionBackgroundTask` notifications from scripted models,
   which is why fixture-tasks children never "reached" a terminal state). Plus DIAG tracing cleanup in adam-session/
   adam-subagents and the un-skip of `fixture-tasks/task.lifecycle.fail.accepted-nonterminal`. Verify with
   agent-skills (6/6), extensions (10/10), agent-tools (22/22) and fixture-tasks runs — run fixtures ONE AT A TIME,
   concurrent runs starve each other into 120s timeouts.
2. `adam init` remainder (crates/adam-cli/src/init.rs, crates/adam-setup: install_diagnostics, init_recovery,
   agent_instructions + templates/agent-prompt, scaffold now writes build.rs + src/main.rs, `adam_path` on
   ScaffoldBaseProjectOptions). The CLI test passes `--adam-path` to this checkout because adam is unpublished.
   `cargo test -p adam-cli -p adam-setup` was mid-run at restart.
3. JSON-Schema validation stage (crates/adam-harness/src/{execute_tool.rs,model_call.rs}, adam-model ToolSpec::
   input_schema, `jsonschema` dep + deny.toml exception); its eval `agent-tools/dynamic-tools/schema-validation`
   is still skipped with the intended body kept in the file — run it, un-skip if green.
Also fix the pre-existing ambiguous intra-doc link in `crates/adam-session/src/tasks/child/notify.rs` (rustdoc gate
on main is currently red because of it).

**Open PRs at restart:** #4 (build-economy profile `debug = "line-tables-only"` + stale adam-setup docs; gates not fully
run), plus whatever drafts the in-flight agents pushed: Postgres e2e world (`claude/postgres-e2e-world`), cancel
watchdog (`claude/task-cancel-watchdog`), SQLite e2e sweep (`claude/e2e-sweep-sqlite`). Merged this session: #1
goldens, #2 PARITY.md, #3 tasks/parent tests + retained_result self-deadlock fix.

**Operational lessons:** one shared target dir cannot serve more than ~3 concurrent cargo users; isolated worktrees
need `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0`; a zero-CPU `rustc` sleeping for minutes is a stalled jobserver
child holding the build lock — kill its cargo parent. Stale worktrees were removed (59 GB reclaimed) and
`target/debug/incremental` (41 GB) deleted.

## Known gaps / next work (in priority order)

1. **`agent-cancellation/generated-program-child-hitl`** still gated behind `ADAM_E2E_RUN_PENDING=1`: (a) a rare
   (~1 in 20) genuine async deadlock in nested hook resume (`adam_workflow::Engine::resume_hook_with_id` →
   `get_hook_by_token`; SQLite writers are now serialized behind a semaphore as hardening but that did not remove it),
   and (b) far more often the `workflow` tool call is never recorded on the parent even though the sleeper child ran
   its `ask_question` — a separate mock-model/tool-recording issue, un-diagnosed. `cancel-subagent` is fixed (the
   settle-cancelled-turn step now calls abandon_running_agent_turns/abandon_agent_invocation_owners as eve does).
   Also: running the whole agent-cancellation eval binary in one process cascades mock-queue offsets because the
   always-skipped `background-steering` never consumes its queue slot (`cancel-turn`, `clear-channel-session` then
   fail) — the positional mock queue needs per-eval isolation (see item 4).
2. **eve's tasks tests, partially ported**: `crates/adam-session/tests/{support/mod.rs,tasks_parent_delegate.rs,
   tasks_parent_dispatch.rs,tasks_parent_hitl_proxy_steps.rs}` port delegate (5/5), the portable dispatch and
   record-task-input-request cases, on a real Engine+MemoryStore harness (WorkflowCtx has no public constructor).
   Not yet: `recordTerminalTaskViewsStep`, `tool-execution.integration.test.ts`, `cancel-notification.integration
   .test.ts`, `child/notify.test.ts`. Real parity gaps found: eve's `cancelOwnedTask` has timer/watchdog machinery
   (hard-cancel after N seconds, retry after inbox closed) that adam's `tasks/parent/{dispatch,task_cancel}.rs`
   lacks; the child-side task machinery is now ported (`crates/adam-session/src/tasks/child/notify.rs`, tests in
   `tests/tasks_child_notify.rs`) and `BackgroundOwner` now notifies through `tasks::child::notify_task_parent` (journaled step), but
   `emit_task_activity_step` still has no caller and fixture-tasks' 21 skipped evals still stall: e.g.
   `task.lifecycle.fail.accepted-nonterminal` passes all 96 pre-terminal gates then the task never reaches
   `failed` within 30s — the child's terminal outcome never reaches the parent; trace run_background_owner's
   outcome path (child turn end → owner `handle_report`/outcome → parent inbox) with a live run.
3. **New fixtures, first end-to-end run**: agent-channels 1/1 and agent-openapi-swagger 2/2 runnable pass.
   fixture-tasks: 2/24 pass, 21 skipped with reasons — background child tasks never reach a terminal state in
   the eval harness (needs item 2). extensions 9/9 runnable and dist-extensions 3/3 pass (marker-scoped mocks; `skill-script-resource` stays
   skipped: both runtime gaps are fixed — bundled sources now seed from the resolved app root and `SkillsProvider` binds
   `AUTHORED_SKILLS_KEY` each step — but the eval itself still needs its mock.json entry (a scripted
   `load_skill("local-guide")` then `bash` of the sibling script) and a run; also re-check
   `e2e/goldens/agent-skills/skills/auto-invocation.ndjson` with `xtask conformance`.) Six agent-workflow-tools evals still have drafted-but-unverified bodies.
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
5. **TUI**: setup panels/pickers are now painted and key-driven (`setup_flow_pump.rs`, raced against the bridge
   dispatch in `run_loop.rs`) and `run_wizard` runs on `--onboard`. Still missing vs eve: planner batch navigation
   (back/skip), the model picker's fixed/pick + external-routing + custom-tier pages, the provider picker's async
   key-validation phase and two-stage Esc, and buffering keys pressed between questions; no scenario snapshots
   for the setup panels yet. `crates/adam-cli/src/setup_tui_bridge.rs` uses a narrow `unsafe` lifetime extension for the prompter
   adapter — replace with an owned renderer handle.
6. **`adam init`**: install-diagnostics (`init-install.ts`), failure-policy cleanup (`init-recovery.ts`), and the
   coding-agent-aware "next steps" text (`agent-instructions.ts`) are not ported; scaffold still uses adam-cli's
   hand-rolled `--adam-path` path rather than `adam_setup::api::init`.
7. **Schema validation stage**: adam-harness has no JSON-Schema constraint enforcement before `actions.requested`
   (`agent-tools/schema-validation`). `WorkflowToolContext` has no `create_webhook` primitive (`webhook-deploy`).
8. Extension config never reaches `extension::config()` at runtime (`ctx.extension_config::<C>()` unwired in
   adam-runtime); `seed_files` is passed empty in `crates/adam-sandbox/src/lazy_backend.rs:128`.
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
