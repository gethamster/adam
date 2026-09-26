# adam handoff — status as of 2026-09-23 (main at `634891f`, PR #109)

`adam` is a Rust reimplementation of Vercel's `eve` agent framework (https://github.com/vercel/eve), built in this
cargo workspace to the plan in `docs/PLAN.md`. Non-negotiable constraints from the project owner: **full feature
parity with eve, zero TypeScript in the repo, wire names stay `eve`** (`/eve/v1/*`, `x-eve-*`, context keys `eve.*`,
workflow ids `workflow//eve//…`), self-hosted single binary with SQLite or Postgres, one crate per eve component.

**Repo:** https://github.com/gethamster/adam (private), `main` branch. README.md has the crate map, install and
quick start. Status documents:

- `docs/PARITY.md`: feature parity, one row per eve feature with evidence and a verify command.
- `docs/TEST-PARITY.md`: every eve `*.test.ts` mapped to the adam test that ports it. Its per-area totals are in
  `docs/TEST-PARITY-SUMMARY.md`, generated on `main` by the `parity-summary` workflow; CI validates the rows.
- This file: what's done, how to run the gates, the rules, and what's left.

The eve reference checkout used for porting is a scratchpad clone, not part of this repo. Re-clone it with
`git clone --depth 1 https://github.com/vercel/eve.git` and set `ADAM_EVE_CLONE` for the tests that gate on it.
`gh`/`cargo` may be missing from a fresh shell's `PATH`; check `/opt/homebrew/bin` and `~/.cargo/bin`.

## Where things stand

- **CI is green on main with an empty known-failures list.** Every one of the 43 `e2e/fixtures/*` passes on the
  SQLite world with the mock model; the only skipped evals are ones eve also skips in a mock world (`real-model`
  tags, dev-only schedule dispatch, non-routable fixture endpoints). A full local sweep on 2026-09-23 was clean, and
  Postgres parity was re-checked on agent-basic-runtime, fixture-tasks, agent-workflow-tools and
  agent-background-tools. #105's squash message quoted a skip-CI marker, so no push workflow ran on `9c55a52`; #109
  fixed that and is the next main run.
- **Test parity:** each row records `matched` (ported) and `eve-only` cases; the job is finished when no case is
  undecided. At the 2026-09-25 migration: 9000 of 9620 eve cases determined (93.6%): 7836 ported, 1164 eve-only,
  620 undecided; 668 of 1058 files `complete`, 175 `adapted`. See `docs/TEST-PARITY.md` and `docs/TEST-PARITY-SUMMARY.md`.
- **A new user can go from nothing to a served agent**: `adam init` → `adam add` (tool, connection,
  instrumentation, Web Chat) → `adam build` → `adam start` → create a session and read the reply. This is the
  `#[ignore]`d `adam-cli/tests/new_user_smoke.rs`; run it with `ADAM_LOCAL_PATH` set.
- **No release has been cut.** No `v*` tag exists, so `adam init` projects cannot yet resolve their default git-tag
  dependency (see "User-owned steps").

## In flight (2026-09-23)

Work is orchestrated as isolated-worktree agents, one PR each. At the time of writing:

| PR | Branch | State |
|---|---|---|
| #106 | `claude/test-port-batch-d` | green; needs one more merge of `main` after #107 |
| #108 | `claude/test-port-batch-c` | CI running; subagent invoke/terminate, write-file, trace retention, dev world server, workflow-runtime, file memory, source-change, ACP, compiler scenarios |

To pick up an open PR: check it out, `git fetch origin main && git merge origin/main` (no rebase), keep both sides'
per-file rows in `docs/TEST-PARITY.md`, run `cargo xtask ci lint` and the touched crates' tests, push, wait for
`gh pr checks`, then squash-merge. Read each PR body's "not done" list and fold anything open into "Known gaps".

After a push to `main`, confirm the `parity-summary` workflow ran (`gh run list --workflow parity-summary.yml`); it
can also be started by hand with `gh workflow run parity-summary.yml --ref main`.

## Done, by area

PRs #1–#105, #107 and #109 are merged. Grouped by area (PR numbers in parentheses):

| Area | What landed |
|---|---|
| Session / execution engine | Session bodies never await store I/O outside `ctx.step`; child-session runtime calls, boot, and `settleCancelledTurn` run as journaled steps (#29, #35, #38). Nested steps run inline, which fixed replay-divergence hangs (#77). Session-inbox lifetime pump, latched reader failure, and durable release (#48). eve's terminal `session.failed` (#52). `routeProxiedDeliverStep` with the full envelope, task-controller answers, and metadata reindexing; task settlement (#62). Activity cohort (#70). Run-context and named-mount callback fixes (#83). Session-activity projection, workflow-owner background, and `entry.integration` ports (#90). |
| Background tasks | Parent layer (`delegate`, `dispatch`, `task_cancel` with eve's settle-then-hard-cancel watchdog, HITL proxy steps), child notify, and eve's task tests (#3, #5, #19, #21, #24). `fixture-tasks` goes 22/24 with 2 eve-equivalent skips (#32, #77). eve's task-delivery policy (`claude/task-delivery-policy`): `TaskDeliveryPolicy` (`cohort`/`auto`) and the `eve.runtime.taskDeliveryPolicy` key, `TASK_DELIVERY_AUTO_INSTRUCTION`, the input queue's `auto` selection, the turn step's resolve-and-persist, and `build_run_context`'s default (`cohort` for schedule and child sessions, `auto` otherwise). The policy rides every send surface, and `fixture-tasks` sends `cohort` as eve's evals do. |
| Harness / tool loop | JSON-Schema tool-input validation with AI SDK wording (#8, #10). Tool-loop ports: steering, compaction accounting, approval resume, recovery, dynamic model, telemetry/trace propagation, resumed tool results (#46, #50, #57, #61, #89). Workflow tool calls serialize as eve's plain tool-call (#89). Fallible `OnCompactionFn` and runtime context (#57, #61). |
| Workflow tools | `createWebhook` and the public webhook route; `step`; agent-workflow-tools 15/15 (#16). `adam-workflow-program` (QuickJS) for dynamic workflow programs. |
| Subagents / remote agents | Local and remote dispatch. Dynamic remote agents: runtime credential resolution, callback base URL fallback, and task-event callback forwarding (#66). Remote credentials survive a restart; agent-subagents remote evals (#77). Turn-step and subagent ports through a `harness_step` seam (#56). |
| Channels | eve's channel suites ported: upload policy, auth, telegram, discord, photon, teams, linear, chat-sdk, linq, github, slack, mcp, `eve.test.ts`, channel-dispatch, `defineChannel`, attachments (#36, #39, #55, #74). Attachment resolvers raise `EveAttachmentError` (#61). MCP: a generic streamable-HTTP server (#67), eve's `WorkflowAgentInvocationExecution` (#88), and the full scenario over real HTTP (#92); 2025-era POSTs are answered over SSE and `DELETE` is the stateless 405, as in eve (claude/handoff-small-gaps). Every channel is re-exported as `adam::channels::<name>` behind `channel-<name>` features, all on by default (#92). Host request spans (`agent.channel.request`) (#79). |
| Model / model auth | Dev broker in `adam dev`, Codex token broker, per-request provider credentials, ChatGPT endpoint state (#54). Broker-backed `/login`, cross-process ChatGPT refresh lock, `adam serve` reading the vaulted sign-in, Gateway evaluation model, `/login` connection selection (#98). Gateway `http-referer` and overloaded-stream retry (#46). Programmatic mock `adam::models::mock_fn` (#14). The mock model's context-only filter and default context window (#12, #65, #82). |
| Tracing / instrumentation / evals | Trace store, OTel spans, `agent-otel-provider` 67/67, `RuntimeTraceContext.isRemote`, fail-closed malformed seeds (#40, #49, #53, #63, #72, #79). Eval timeouts as in eve (#26, #81). Authored instrumentation providers. |
| Sandbox | Docker: domain allow-lists through the egress proxy, `docker(opts)`, pid-wrapper exec with tree kill, template pruning, app-wide boot prewarm (#51). Process-backend network enforcement, sandbox shutdown on server exit, prewarm.scenario 14/14 (#71). Templates keyed by build procedure and base image (#26). |
| CLI / setup | `adam init` remainder (#9, #13, #75). Setup answers (`--answer` JSON, headless NDJSON events, exit 2) and eve's `link` (#58). `adam add` runs declared setups; `init --agents` (#59). Managed channel setups store credentials in the agent vault (#82). CLI smoke test as a new user (#31, #75). Setup-test ports: scaffold index, model-login, deploy-project, vercel-project, resolve-provisioning (#85). |
| Dev TUI | Live terminal input, mid-turn keys, HITL keys, `/model` catalog, resize reflow (#15, #18, #20). Connected to the running agent through `ClientTurnSource` (#27). Subagent sections, connection-auth panels, idle session follow, registry handoff, full-screen `/traces` (#37). eve TUI test ports with parity fixes (#78). Setup panel, setup-command envelope, startup draft, output diagnostics (#87). |
| Multi-agent workspaces | `adam-build` links `agents/<name>/agent`; `--agent` on every agent-scoped command (#69). `adam dev` SIGTERM/SIGHUP teardown, workspace watch set, member module-path error (#73). `serve --workspace` mounts every member under `/eve/<name>` behind a landing page; `adam build/start/deploy` at a workspace root (#86). |
| Registry / extensions | 79 of eve's 106 registry items (45 connections, 13 tools, 8 instrumentation, telegram/twilio), with setups run through the installed `adam` binary (#68). Embedded registry (#60). Extension mount config at runtime (#11). Extension fixtures build a missing `dist/` (#13, #72). |
| Distribution | Git-tag scaffold dependencies, `ADAM_LOCAL_PATH`, BuildKit token secret, embedded registry, `release.yml` (#60). See "Distribution setup". |
| CI / infra | Split CI jobs, disk freeing, build economy (#4, #33). Known-failures list with XFAIL/XPASS reporting, now empty (#80). Flaky-test fixes (#91). `cargo xtask parity-summary --check` in the lint job (#95). |

Security (#99): `web_fetch` ignores `HTTP(S)_PROXY`/`ALL_PROXY` and pins every connection to addresses that pass
the public-address check (a proxy had bypassed DNS pinning), the fetch timeout covers the whole request including
redirects, and session/turn/activity/task-input callbacks refuse redirects as eve's `redirect: "error"` does.
Cancelled workflow runs get eve's 30 s cleanup window. CLI telemetry is ported (#94, #99) but sends nothing unless
`EVE_TELEMETRY_ENDPOINT` is set.

Also merged: #100 (workspace gateway proxies WebSocket upgrades; `adam dev` TUI targets the workspace root with the
selected member; `multi-agent-callback-routing.scenario`), #101 (sandbox dev-run cleanup, see gap 5), #102
(terminal-event instrumentation, step-mode hooks/attributes, serialized observability state), #103 (10 authored
`turnStep` cases; redeploy refresh of session dynamic tools, projection failure fails the step), #104 (MCP SSE and
stateless DELETE, `adam add` suggestions and `requires` with `--skip-install`, vault-backed credential rotation),
#107 (11 CLI/TUI test files; `adam init ../x` is refused, escape-aware terminal width, eve's boot checks and invoke resume), #105 (12 shared/runtime/public test files, `toolResultFrom` registry, local-dev capability helpers, the separate
generated parity summary), #96 (TUI runner harness, remaining `runner.test.ts`, dev rebuild rendering, dev
supervisor capture wiring), #97 (`adam-test-runtime`: `workflow-tool-run.integration` and the remaining
`entry.integration` cases), #93 (setup tests: provider, chatgpt-auth, connector, file-memory, slackbot, run-pnpm,
run-vercel) and #94 (glob/read-file/attachments/json/web-fetch/normalize-sandbox/session-routes/workspace/CLI-telemetry
tests with parity fixes).

## Gates

`cargo xtask` is a `.cargo/config.toml` alias for `cargo run --quiet --package xtask --`. The CI jobs map 1:1 onto
`cargo xtask ci <group>`:

```bash
cargo xtask ci lint     # fmt --check, clippy -D warnings, cargo deny check, xtask check-deps,
                        # xtask parity-summary --check (validates TEST-PARITY.md rows), cargo doc -D warnings
cargo xtask ci test     # cargo test --workspace --no-fail-fast
cargo xtask ci e2e      # every fixture's cargo test + sqlite/mock evals; CI shards it with --shard K/6.
                        # Evals listed in .github/e2e-known-failures.txt report XFAIL; a listed one that
                        # passes reports XPASS (delete its line)
cargo xtask ci          # all three in order
```

The postgres CI job (`cargo test -p adam-workflow` against a live Postgres) only runs locally when
`ADAM_TEST_POSTGRES_URL` is set. `nightly-evals.yml` runs `cargo xtask e2e --world postgres` and the real-model
conformance job at 03:00 UTC.

Other entry points:

```bash
cargo xtask check-deps                         # crate DAG / import-direction rules (PLAN.md decision 14)
cargo xtask parity-summary [--check]           # --check: validate TEST-PARITY.md rows; bare: write TEST-PARITY-SUMMARY.md
cargo xtask e2e [--fixture <f>] [--world postgres] [--model <id>]
cargo xtask conformance --fixture <f>          # re-record / compare e2e/goldens
cargo xtask soak --minutes 5
cargo xtask check-release-version --tag vX.Y.Z
# One fixture's evals by hand (from the fixture dir, fresh DB each run):
cd e2e/fixtures/<f> && ADAM_DB=/tmp/x.db cargo run -q -p <f>-evals [eval-id]
```

For a per-crate change, run `cargo fmt -p <c> -- --check`, `cargo clippy -p <c> --all-targets -- -D warnings`,
`cargo test -p <c>`, `RUSTDOCFLAGS="-D warnings" cargo doc -p <c> --no-deps` and `cargo xtask check-deps`.

## CI and PR rules

- Branch from `main` as `claude/<slug>`. Commit small, gate-clean slices with the `Co-Authored-By:` trailer naming
  the model, and push after every commit. No work lives only on one machine.
- Open a PR with `gh pr create`. Write the body to a scratch file named after your branch, never a shared filename.
  The body lists what was ported (eve file → adam file), the tests, gate results, and what is not done.
- After opening a PR, wait for `gh pr checks` to finish. Do **not** merge `origin/main` into an open PR unless
  GitHub reports it as `CONFLICTING`. Every merge restarts the ~2-hour CI run.
- Once a PR is open, never rebase or force-push it. To resolve a conflict, `git fetch origin main && git merge
  origin/main`, keep both sides' intent, and re-run the gates.
- A PR edits only the per-file rows of `docs/TEST-PARITY.md`. Never commit `docs/TEST-PARITY-SUMMARY.md`: the
  `parity-summary` workflow regenerates it after each push to `main` and commits it (a GITHUB_TOKEN push, which starts no CI run). The lint job
  runs `cargo xtask parity-summary --check`, which validates the rows but not the summary. Rows have seven
  columns, `| eve test | cases | adam location | matched | eve-only | status | notes |`, with
  `matched + eve-only <= cases`. `eve-only` counts cases with no adam equivalent (JS/npm/bundler/Vercel/framework/AI
  SDK internals, TypeScript type-level-only checks); list their titles in the adam test file's doc comment or the
  row note. Status `complete` or `adapted` requires `matched + eve-only == cases`, and `complete` also at least one
  matched case. `ported`, `partial` and `missing` are for rows that still have undecided cases. When a port or an
  eve-only determination brings a row to undecided = 0, set it to `complete`. See "Determinations" in
  `docs/TEST-PARITY.md`. Remove rows from "Cheapest next ports" once they are ported; the check rejects stale ones.
- Never put GitHub's skip-CI markers ("skip ci", "ci skip", "no ci" in square brackets, or a
  `skip-checks: true` trailer) in a commit message or PR body, not even quoted. Squash merges copy the PR's
  commits into the merge message, and GitHub then skips every push workflow on `main` for that commit (#105 did
  this).
- A fixture eval that starts failing on main goes into `.github/e2e-known-failures.txt` with a gap below, never a
  silent skip.
- Agents: one worker per crate and **no nested fan-out**. Run fixture evals one at a time, since concurrent runs
  starve each other into timeouts. Keep builds in the foreground and bound every wait.
- New crate directories need `Cargo.toml` plus `src/lib.rs` (or `main.rs`) in the same step. A half-scaffolded
  member breaks `cargo metadata` for every concurrent session.
- `clippy.toml` bans wall-clock, env, and random access outside injected seams. Crate-level allows need a
  justification.

## Distribution setup (#60)

- **Git-tag dependencies.** `adam init` writes `adam = { git = "https://github.com/gethamster/adam", tag =
  "v<CARGO_PKG_VERSION>" }` (and `adam-build`, `adam-client`, and extension crates the same way) through
  `adam_setup::scaffold::distribution`. The CLI built from tag `vX.Y.Z` therefore scaffolds against that same tag.
  `adam add` resolves `adam-*` item dependencies from the project's own adam source.
- **`ADAM_LOCAL_PATH`** (or `--adam-path`) switches every scaffolded adam dependency to `{ path =
  "<checkout>/crates/<name>" }`. Relative paths are made absolute, and a Web Chat client follows the checkout
  (#75). Use it to develop against a local checkout and in the `#[ignore]`d CLI smoke tests
  (`adam-cli/tests/{distribution,new_user_smoke,integration_channels_compile,registry_items_compile}.rs`).
- **Private repo auth.** Cargo fetches the private repo through git (`CARGO_NET_GIT_FETCH_WITH_CLI=true`). In CI, a
  read-only token is injected with `GIT_CONFIG_COUNT/KEY/VALUE` `insteadOf` rewriting (README "Install", step 2).
- **BuildKit token secret.** The generated `Dockerfile` (`# syntax=docker/dockerfile:1`) reads the token with `RUN
  --mount=type=secret,id=github_token,required=false`, applied only through `GIT_CONFIG_*` env for that one RUN, so
  the token is never in ENV, ARG, `git config`, or image history. `compose.yaml` forwards `secrets: [github_token]`
  from `GITHUB_TOKEN`; fly uses `--build-secret github_token=...`.
- **Embedded registry.** `crates/adam-registry/registry/` (`registry.json` plus item files) is embedded by
  `build.rs` and served as `adam://registry/...` with no network. `ADAM_DEV_OFFICIAL_REGISTRY_URL` overrides it with
  an `https://` URL or a local registry directory.
- **`release.yml`** runs on `v*` tags. `verify` runs `cargo xtask check-release-version`, which fails if any crate
  version differs from the tag. `build` produces `adam-<tag>-<target>.tar.gz` plus `.sha256` for
  `aarch64/x86_64-apple-darwin` (macos-14) and `x86_64/aarch64-unknown-linux-gnu` (ubuntu-22.04 and
  ubuntu-22.04-arm, natively). `release` runs `gh release create --verify-tag --generate-notes` with a combined
  `SHA256SUMS`. A tag containing `-` publishes a pre-release. The workflow has never run.

## User-owned steps

These need the repo owner's accounts or decisions:

1. **Create a read-only PAT** (fine-grained, *Contents: read* on `gethamster/adam`, or a GitHub App token). Store it
   as an Actions secret (the README uses `ADAM_REPO_TOKEN`) in any repository whose CI builds an adam project,
   and use it locally for Docker builds (`GITHUB_TOKEN=... docker build --secret id=github_token,env=GITHUB_TOKEN`).
2. **Check arm64 runners.** `release.yml` builds `aarch64-unknown-linux-gnu` on `ubuntu-22.04-arm`, which needs
   arm64 hosted runners on the org's plan. If they are unavailable, switch that matrix row to `os: ubuntu-22.04`
   and `cross build`, as the workflow header describes.
3. **Cut v0.1.0.** Confirm `[workspace.package] version = "0.1.0"`, run `cargo xtask check-release-version --tag
   v0.1.0`, then `git tag v0.1.0 && git push origin v0.1.0`. Until this tag exists, a default `adam init` project
   cannot resolve its adam dependency. Then verify: `gh release download`, check the sha256, run `adam init`
   without `ADAM_LOCAL_PATH`, and `cargo build` with the PAT configured.

4. **Decide the telemetry default.** CLI telemetry is off unless `EVE_TELEMETRY_ENDPOINT` is set, because adam has
   no collector and eve's default endpoint is Vercel's.
5. **Decide on CI capacity.** Each PR runs 9 jobs of ~25–40 min on GitHub-hosted runners, and the org's concurrency
   limit queues them; with several PRs open a full run takes ~1–2 h. The Blacksmith app is installed on the org
   (faster runners, higher concurrency, paid) if that becomes the bottleneck.

## Operating notes for agent sessions

- **Disk.** Every worktree builds its own `target/` (5–10 GB each). About 40 finished agent worktrees filled the
  disk (~240 GB) and stalled every agent; the Bash tool itself fails with ENOSPC because it cannot write its output
  file. Delete a worktree's `target/` as soon as its PR merges. If Bash is already failing, the desktop app's
  terminal panel (`run_in_terminal`) still works for cleanup.
- **Concurrency.** Around 8 isolated-worktree agents is the practical ceiling on the development Mac (it struggles
  past ~16 tasks); give each `CARGO_BUILD_JOBS=2`, `CARGO_INCREMENTAL=0`, one cargo build at a time, and fixture
  evals one at a time. Load averages of 40–60 turn scheduling into eval timeouts that look like bugs; check CI
  before chasing them.
- **The CI queue, not the agents, is the throughput limit.** Don't let agents merge `main` into an open PR unless it
  is `CONFLICTING`; each push restarts its run. Docs-only conflict resolutions on a PR whose code was already green
  can be merged after `cargo xtask ci lint` passes locally.
- **Scripted mock model.** Replies are picked by counting prior model calls; runtime-authored context messages such
  as `[Task state]` must not count toward `prior_model_calls` (#65). A golden change should be checked event-type by
  event-type before accepting it.
- **Workflow engine.** A `ctx.step`, `ctx.sleep`, `create_hook` or `set_attributes` inside a running step runs
  inline and is not journaled, as eve's step mode does (#77, #102). Journaling them caused replay-divergence hangs.
- **Agent brief.** Each worker got: the build-economy env above, push after every commit, PR body in a
  branch-named scratch file, the CI rules above, a fixture list to run before opening the PR, and "a failing
  ported test is a real parity bug: fix it minimally and list it; mark a case adapted only when there is no
  equivalent, listing the titles".

## Known gaps (priority order)

Drawn from the "not done / still open" notes of PRs #50–#92, re-checked against main. Items later PRs closed are
left out: the dev TUI runner harness and setup/diagnostics wiring (#96), `workflow-tool-run.integration` and the
`createTestRuntime` equivalent (#97), `init --agents` (#59), workspace compile and deploy (#69, #86), routeProxiedDeliverStep and activity cohort
(#62, #70), `agent-otel-provider` (#72), MCP invocation, invocation run attributes and the facade export (#88,
#92), channel template compile and
symlinked roots (#75), the Teams lookalike-URL case (#67), the shell-backend egress note (the shell backend has
no network at all),, the MCP channel's SSE response mode and stateless `DELETE`, `adam add`'s not-found suggestions and
`--skip-install` `requires` check, managed channel credential rotation (#104), workspace WebSocket proxying and the
callback-routing scenario (#100), and terminal-event instrumentation and step-mode hooks (#102).

1. **Model-auth leftovers (#54, #98, claude/model-auth-3).** `available-models.ts` and `vercel-team.ts` are ported
   (`adam-model/src/model_auth/{available_models,vercel_team}.rs`). `/model` lists a helper connection's own
   models, and the TUI's `/login` runs `run_model_login`'s picker: ChatGPT, Claude, AI Gateway key, OpenAI key and
   Anthropic key. `adam dev` passes `EVE_MODEL_CONNECTION` in each worker's spawn env. `EvaluationModel::Default`
   is `typesafe-ai/jev` through the gateway whenever a gateway connection exists, and the evaluation request
   sends `@ai-sdk/gateway` 4.x's headers. What remains:
   - eve's `vercel` connection (Vercel OAuth device login and team choice, `loginVercelModel`) is **adapted**:
     adam's `/login` never offers it or `vercel-cli` / `ai-gateway-project`. The runtime still honours them when
     `EVE_MODEL_CONNECTION` is set by hand. `remember_model_team_slug` has no caller, since nothing signs in to
     Vercel.
   - `applyConnection`'s authored-model rewrite is not ported ("Choose an available model", which rewrites
     `agent.rs` to a model the new connection can reach). After switching to an OpenAI or Anthropic key, the user
     changes the model with `/model`.
   - `adam-tui`'s `VercelStatusTracker` has a production team-slug resolver (`AccountModelTeamSlug`), but nothing
     constructs the tracker yet.
   - With no gateway connection, `EvaluationModel::Default` still falls back to the session's model (LLM-as-judge).
     eve would fail there. Explicit `EvaluationModel::Id`s outside `adam dev` still resolve as language models.
   - The gateway's per-request `ai-o11y-request-id` (from Vercel's request context) and the SDK's
     `ai-sdk/gateway/<version>` user-agent suffix are not sent.
2. **Managed channel credentials (#82, #75).** Stored credentials resolve on each use (the vault is re-read when
   its files change), including Slack's signing secret and Photon's webhook secret, which now take a lazy
   `adam::channels::credential(..).secret(..)` handle as well as a plain string (claude/secrets-and-prune). When the
   deploy target already has a public URL, the Photon setup registers the webhook through Spectrum's API
   (`POST /projects/{id}/webhooks/`, the only response that carries the signing secret) and stores
   `IMESSAGE_WEBHOOK_SECRET`; eve leaves this manual because its managed path uses a Connect trigger. What remains:
   - Before the first deploy the webhook is still a manual step (or a second `adam integration setup photon` run
     that adopts the existing project once the agent is deployed).
   - The Photon validation skip covers only adopting an existing project.
   - Photon's management calls now match eve's `management.ts`, which Photon's published OpenAPI documents
     (`photon.codes/docs/api-reference/dashboard-openapi.json`, `spectrum.photon.codes/openapi/json`) confirm:
     the device flow and `/api/projects{,/{id}/regenerate-secret}` on `app.photon.codes` with the device token as
     bearer, and `/projects/{id}/users/` and `/projects/{id}/lines/route` on Spectrum with basic auth (#117). Two
     differences between the docs and eve are still open. Photon's OpenAPI says the device token arrives in a
     `set-auth-token` header: adam falls back to it when the body has none, while eve reads only the body. The
     OpenAPI also says `POST /api/projects` with `spectrum: true` returns a `spectrumProjectId` for basic auth, but
     eve uses the dashboard `id` and never sends `spectrum`. Neither has been checked against live Photon.
3. **Sandbox housekeeping (#51, #71, #101).** Dev-run cleanup is ported: `adam dev` mints a run id
   (`EVE_DEVELOPMENT_SANDBOX_RUN_ID`), stops that run's containers on exit, and reconciles crashed runs' intents
   (`.adam/dev-cleanup-intent.<runId>.json`) at startup (`adam-cli/src/dev/sandbox_cleanup.rs`,
   `adam-sandbox-docker/src/development.rs`). `adam dev` also prunes stale Docker template images in the background,
   and the shell and process backends' template directories with eve's just-bash rules (retain 5, 15-minute window,
   stale `.tmp` builds removed); those backends now build a template in a `.tmp` sibling, rename it into place and
   touch it on reuse (`adam-sandbox/src/local_template_prune.rs`, claude/secrets-and-prune).
   Bundled sandbox session keys are scoped by `bundled:<root agent>:<sha256(app root)>`
   (`adam-runtime/src/sandbox_keys.rs`). Template keys keep eve's content-addressed scope, so identical content shares
   one template across deploy roots, as eve's prewarm scenario requires.
   What remains:
   - Stopped session containers still accumulate. eve has no retention policy either and removes a container only on
     an explicit session delete.
   - The Linux deny-all (`unshare`) paths have only run in CI.
4. **Registry (#68, #81, #59).** 27 eve items are skipped because they wrap vendor npm packages with no Rust crate
   (`channel/blooio`, 16 Chat SDK adapters, 7 extensions, 3 memory providers). The broker connection items were
   never run against live vendor MCP servers. pnpm build policy and install-rollback reporting have no cargo
   equivalent.
5. **Test-parity backlog** (`docs/TEST-PARITY.md`). The largest pieces:
    - `tool-loop.test.ts`: 218 of 221 titles covered (#115, `claude/task-delivery-policy`); the 3 left exercise AI SDK or JavaScript internals.
    - `workflow-runtime.test.ts` (16, #79; #108 ports part of it).
    - `cli/commands/init.integration` (32, mostly npm/pnpm/yarn specifics) and `cli/run` (21, mostly Vercel/OIDC).
    - `execution/session/turn-step.test.ts`: 3 remaining `turnStep` cases. "keeps one task stream open while
      hiding a scheduled fallback from delivery hooks", "projects inherited task tool activity while routing HITL
      only to the parent callback" (needs a fetch seam for the activity sink and parent callback), and "prepares
      the session trace boundary before instrumenting a first-turn delivery" (adam's turn step has no
      `preparePreamble`/`instrumentChannelDelivery` calls).
    - The package-level `eve/test` suite (#118 ported most of it): 20 files remain `missing`/`partial`, mostly
      scenarios that need a real agent worker under `adam dev` (steering, turn-cancellation, workflow
      generations, dynamic tools), packaged extension mounts (`mounted-extension-*`), or `cli.scenario`'s
      real-build cases. `adam dev <url>` does not load the app's `.env*` files for the TUI.
6. **Task-delivery policy leftovers (`claude/task-delivery-policy`).** eve's `agent-task-wake-policy` fixture
    (an `auto` schedule whose results report as they arrive) has no adam port. `channel/schedule.test.ts` "uses the
    schedule default unless send supplies %s" is ported only at its run-context half; the dispatcher forwards the
    send's policy but no test drives a `ScheduleDispatcher` into `build_run_context`.
7. **Small items.** `adam-setup/src/scaffold/update/connections.rs`'s module doc still calls `render_connection` "a
    placeholder", which is stale. On macOS a SIGKILLed `adam dev` supervisor can orphan its worker, since there is
    no `PDEATHSIG` (#73). eve's `link --team` and post-link `vercel env pull`, and `integration connect`, stay
    **adapted** (self-host targets; `adam::connections::broker_authorization`).

## Build economy

`target/` grows fast with ~43 fixture crates in the workspace. `[profile.dev]`/`[profile.test]` set `debug =
"line-tables-only"`. For agent sessions, also:

- Export `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0` and a low `CARGO_BUILD_JOBS` on
  a shared machine. Prefer `-p <crate>` builds.
- `rm -rf target/debug/incremental` is always safe. Use `cargo clean -p <fixture>-agent` instead of a
  workspace-wide `cargo clean`.
- Stalled zero-CPU `rustc` processes left by killed shells hold the build lock. Find them with `ps aux | grep rustc`
  and kill them.
- Don't set `incremental = false` in `.cargo/config.toml`, because fixture-eval loops rely on it. Set it per session
  instead.
