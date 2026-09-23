# Test parity: eve unit/integration tests vs adam

Every `*.test.ts` in the eve checkout (`packages/eve/src`, `packages/eve/test`, `packages/eve-buzz-acp-adapter/src`,
`packages/eve-catalog/src`; 1056 files, 9523 non-skipped `it`/`test` cases) mapped to the adam test that ports it.
Companion to [PARITY.md](PARITY.md), which tracks features; this file tracks tests. First generated on 2026-09-22;
rows have since been updated by each porting PR (a `this branch:` note means the PR that last edited
the row ported those cases; `git log -L` on the row finds it), and
the Summary was re-derived from the rows against `main` at `a2ddfbf` (PR #92).

## How each row was derived

1. **eve cases.** Every `it(...)` / `test(...)` call (including `.each`, `.concurrent`, `.skipIf`, `.runIf`; excluding
   `.skip` and `.todo`) in the eve test file; `cases` is their count.
2. **adam location.** adam modules cite their eve source in doc comments (`//! (\`runtime/sandbox/keys.ts\`)`). A row's
   candidate adam files are every `.rs` under `crates/` or `e2e/` citing the eve test file or its source (`foo.test.ts`
   → `foo.ts`/`foo.tsx`) by a path suffix of at least two components, or by bare basename when that basename is unique
   among eve's `.ts` files. The candidate test pool is every `#[test]` / `#[tokio::test]` fn in the crates those files
   belong to (so crate-level `tests/*.rs` count).
3. **case match.** An eve case counts as ported when (a) an adam test fn name is close to its title (Jaccard over
   lower-cased, stop-word-filtered, lightly stemmed word sets ≥ 0.5, or ≥ 3 shared words covering most of the fn
   name), or (b) the title is quoted verbatim somewhere in those crates (adam ports often cite the eve title in a doc
   comment). When no adam file cites the source at all, only a near-exact (≥ 0.95) name match anywhere in the
   workspace counts.
4. **status.** `ported` — ≥ 90% of cases match. `partial` — some match, or none match by name but the cited adam
   files have tests of their own (noted as such; these are adam-authored tests, not 1:1 ports). `adapted` — nothing
   matches and the file covers Vercel, Nitro/Next/Nuxt/SvelteKit bundling, or React/Vue/Svelte bindings that adam
   deliberately replaces (see PARITY.md's **adapted** rows). `missing` — nothing matches; the note says whether the
   eve source itself has an adam counterpart (`source ported, tests not`) or not (`no adam module cites this source`;
   for many of those the functionality lives in adam under a different module layout without a citation).

The method is a name-based heuristic, so it errs toward **under**-reporting: an adam test that ports an eve case under
an unrelated name counts as missing. It never reports a case as ported without an adam test (or verbatim citation)
behind it. Missing-case lists in `partial` rows are exact titles from the eve file, truncated to five.

5. **hand-checked rows.** Where adam consolidates several eve cases into one test (so names do not match), the row
   was read by hand and its note starts with `hand-checked:`; rows whose cases were ported on this branch but skip
   cases that are unrepresentable in Rust (e.g. a non-function handler, a zod response schema for a fetch adam never
   makes) note `this branch:` with the reason. Spot checks elsewhere suggest many more `partial`/`missing` rows are
   consolidation false negatives of this kind, so treat the counts as a lower bound.
6. **audit (2026-09-22, against `a2ddfbf`).** Ten rows drawn at random were re-derived from the eve and adam test
   files (`eve/test/normalize-sandbox`, `internal/model-auth/transport`, `client/session-correlation-reconnect`,
   `runtime/resolve-dynamic-connection`, `eve-buzz-acp-adapter/src/publication-state`, `runtime/sandbox/registry`,
   `cli/dev/tui/traces/trace-content`, `setup/flows/chatgpt-auth`, `subagents/adapter`,
   `self-modification/git-workspace`); all ten case counts, match counts and statuses held. A full-table
   consistency pass re-labelled four `partial` rows whose matched share was already ≥ 90% (`cli/dev/tui/setup-commands`,
   `cli/dev/tui/terminal-renderer`, `harness/input-requests`, `internal/model-auth/development-broker.integration`)
   and pruned three `Cheapest next ports` entries that had since been ported. `hand-checked:` rows marked `ported`
   below 90% (consolidated tests such as `protocol/cancel-turn`, `shared/continuation-token`) were read and hold.

## Summary

Generated from the per-file map by `cargo xtask parity-summary`; the `lint` CI job fails when it is stale
(`cargo xtask parity-summary --check`), so edit the per-file rows and re-run the command rather than editing
this table.

| Area | eve test files | ported | partial | missing | adapted | eve cases | cases matched |
|---|---:|---:|---:|---:|---:|---:|---:|
| eve-buzz-acp-adapter | 10 | 8 | 1 | 1 | 0 | 39 | 34 |
| eve-catalog | 1 | 1 | 0 | 0 | 0 | 27 | 27 |
| eve/acp | 3 | 1 | 2 | 0 | 0 | 20 | 6 |
| eve/ai | 2 | 0 | 0 | 2 | 0 | 7 | 0 |
| eve/approval | 1 | 1 | 0 | 0 | 0 | 3 | 3 |
| eve/channel | 14 | 9 | 4 | 1 | 0 | 112 | 97 |
| eve/cli | 101 | 33 | 29 | 37 | 2 | 1339 | 917 |
| eve/client | 18 | 18 | 0 | 0 | 0 | 200 | 196 |
| eve/compiler | 16 | 11 | 0 | 4 | 1 | 117 | 98 |
| eve/connections | 1 | 1 | 0 | 0 | 0 | 13 | 10 |
| eve/context | 19 | 7 | 9 | 3 | 0 | 193 | 162 |
| eve/discover | 10 | 10 | 0 | 0 | 0 | 102 | 98 |
| eve/evals | 30 | 27 | 3 | 0 | 0 | 224 | 214 |
| eve/eve-channel | 5 | 0 | 1 | 4 | 0 | 14 | 0 |
| eve/execution | 144 | 51 | 44 | 39 | 10 | 1086 | 583 |
| eve/harness | 56 | 53 | 0 | 3 | 0 | 871 | 832 |
| eve/instrumentation | 22 | 12 | 2 | 6 | 2 | 191 | 136 |
| eve/internal | 142 | 21 | 14 | 46 | 61 | 1107 | 421 |
| eve/models | 1 | 0 | 0 | 1 | 0 | 7 | 0 |
| eve/protocol | 8 | 8 | 0 | 0 | 0 | 67 | 56 |
| eve/public | 105 | 74 | 11 | 7 | 13 | 1282 | 1076 |
| eve/react | 1 | 0 | 0 | 0 | 1 | 18 | 0 |
| eve/runtime | 36 | 20 | 10 | 6 | 0 | 320 | 233 |
| eve/self-modification | 21 | 12 | 6 | 3 | 0 | 132 | 109 |
| eve/services | 7 | 0 | 5 | 1 | 1 | 61 | 2 |
| eve/setup | 101 | 24 | 66 | 6 | 5 | 785 | 380 |
| eve/shared | 31 | 8 | 9 | 12 | 2 | 184 | 68 |
| eve/source-change | 3 | 0 | 2 | 1 | 0 | 28 | 0 |
| eve/subagents | 19 | 12 | 6 | 1 | 0 | 179 | 155 |
| eve/svelte | 1 | 0 | 0 | 0 | 1 | 4 | 0 |
| eve/tasks | 7 | 6 | 1 | 0 | 0 | 27 | 26 |
| eve/test (package-level) | 81 | 6 | 1 | 62 | 12 | 443 | 133 |
| eve/tools | 12 | 7 | 2 | 0 | 3 | 59 | 33 |
| eve/tracing | 26 | 17 | 2 | 4 | 3 | 250 | 184 |
| eve/vue | 1 | 0 | 0 | 0 | 1 | 12 | 0 |
| **all** | 1056 | 458 | 230 | 250 | 118 | 9523 | 6289 |


## Cheapest next ports

`missing` rows whose eve source is already ported but whose adam files hold no tests at all, smallest first:

| eve test | cases | adam module |
|---|---:|---|
| `eve-channel/audience.test.ts` | 1 | `adam-channel-eve/src/audience.rs` |
| `execution/effective-agent-config.test.ts` | 1 | `adam-session/src/effective_agent_config.rs` |
| `cli/telemetry/command.test.ts` | 2 | `adam-cli/src/telemetry.rs` |
| `execution/tools/workflow/start.test.ts` | 2 | `adam-session/src/tools/workflow/start.rs` |
| `public/agents/auth.test.ts` | 2 | `adam-definitions/src/subagent.rs` |
| `cli/commands/info.test.ts` | 3 | `adam-cli/src/info.rs` |
| `cli/commands/register-integration-commands.test.ts` | 3 | `adam-cli/src/integration.rs` |
| `internal/user-agent.test.ts` | 4 | `adam-model/src/http.rs` |
| `execution/tools/workflow/cancel.test.ts` | 6 | `adam-session/src/tools/workflow/cancel.rs` |

## Per-file map

### eve-buzz-acp-adapter

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `eve-buzz-acp-adapter/src/buzz-context.test.ts` | 7 | `adam-acp-buzz/src/buzz_context.rs` | 7 | ported |  |
| `eve-buzz-acp-adapter/src/environment.test.ts` | 4 | `adam-acp-buzz/src/environment.rs` | 4 | ported |  |
| `eve-buzz-acp-adapter/src/eve-target.test.ts` | 4 | `adam-acp-buzz/src/target.rs` | 1 | partial | missing: "reads deployed runtime information"; "explains Vercel Deployment Protection redirects"; "sends configured Vercel authentication headers" |
| `eve-buzz-acp-adapter/src/harness.test.ts` | 3 | `adam-acp-buzz/src/harness.rs` | 3 | ported |  |
| `eve-buzz-acp-adapter/src/install-flow.test.ts` | 4 | `adam-acp-buzz/src/install_flow.rs` | 4 | ported |  |
| `eve-buzz-acp-adapter/src/model.test.ts` | 2 | `adam-acp-buzz/src/model.rs` | 2 | ported |  |
| `eve-buzz-acp-adapter/src/proxy.test.ts` | 3 | `adam-acp-buzz/tests/proxy_transcript.rs` | 3 | ported |  |
| `eve-buzz-acp-adapter/src/publication-state.test.ts` | 5 | `adam-acp-buzz/src/publication_state.rs` | 5 | ported |  |
| `eve-buzz-acp-adapter/src/publisher.test.ts` | 5 | `adam-acp-buzz/src/publisher.rs` | 5 | ported |  |
| `eve-buzz-acp-adapter/src/remote-target-auth.test.ts` | 2 | — | 0 | missing | no adam module cites this source |

### eve-catalog

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `eve-catalog/src/index.test.ts` | 27 | `adam-catalog/src/index_eve_tests.rs` | 27 | ported | this branch: all 27 cases ported by name against the embedded `catalog.toml` |

### eve/acp

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `acp/adapter.test.ts` | 16 | `adam-acp/src/adapter.rs` | 3 | partial | missing: "does not treat a remote ACP client's cwd as a deployment workspace"; "round-trips a confirmation response through the same logical prompt"; "round-trips fixed-choice and freeform questions through form elicitation"; "cancels an outstanding permission request without parking the ACP prompt"; "does not dispatch a prompt whose JSON-RPC request is already cancelled"; +8 more |
| `acp/line-limit.test.ts` | 2 | `adam-acp/src/line_limit.rs` | 1 | partial | missing: "rejects an oversized unterminated line" |
| `acp/server.test.ts` | 2 | `adam-acp/src/adapter.rs`, `adam-acp/src/server.rs` | 2 | ported |  |

### eve/ai

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `ai/evaluate.integration.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `ai/package.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |

### eve/approval

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `approval/definition.test.ts` | 3 | `adam-definitions/src/approval.rs` | 3 | ported | this branch: two cases in `adam-definitions/src/approval.rs`; the capability-narrowness case is type-level and enforced by `ApprovalResponseContext`'s fields |

### eve/channel

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `channel/activity-sink.test.ts` | 3 | `adam-channel/src/activity_sink.rs` | 3 | ported | hand-checked: `validates_sinks` covers the absolute-URL and opaque-token/reserved-host cases; this branch ports the named-agent case |
| `channel/adapter.test.ts` | 13 | `adam-channel/src/adapter.rs` | 13 | ported | this branch: fetchFile, getAdapterKind, defaultDeliverResult, and waiting-continuation cases |
| `channel/channel-address.test.ts` | 7 | `adam-channel/src/channel_address.rs`, `adam-channel/src/channel_address_tests.rs` | 6 | partial | this branch: 6 cases in `channel_address_tests.rs`. missing: "enables activity only for a newly created session with configured renderers" |
| `channel/channel-operations.test.ts` | 4 | `adam-channel/src/channel_operations_tests.rs` | 4 | ported | this branch |
| `channel/cross-channel-receive.test.ts` | 10 | `adam-channel/src/cross_channel_receive_tests.rs` | 8 | partial | this branch: 8 runtime cases. The two `@ts-expect-error` cases are compile-time in Rust (`CrossChannelToFn` takes `&dyn ChannelExport`) |
| `channel/forwarded-principal.test.ts` | 14 | `adam-channel/src/forwarded_principal.rs` | 14 | ported | this branch |
| `channel/instrumentation.test.ts` | 10 | `adam-channel/src/instrumentation_tests.rs` | 6 | partial | this branch: 6 cases. Not representable: the invalid-audience case (closed `ChannelAudience` enum) and the three promise/thenable cases (projectors are synchronous) |
| `channel/resolve-text.test.ts` | 14 | `adam-channel/src/resolve_text.rs` | 14 | ported | this branch |
| `channel/schedule-auth.test.ts` | 2 | `adam-channel/src/schedule_auth.rs` | 2 | ported | this branch |
| `channel/schedule.test.ts` | 7 | `adam-host/src/cron.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "starts a Session via runtime.createSession with the SCHEDULE_ADAPTER"; "propagates runtime.createSession failures"; "invokes the author's run() with { to, waitUntil, appAuth }"; "collects waitUntil promises so the caller can await them"; "scopes user-auth sessions started through waitUntil to the active schedule"; +2 more |
| `channel/session-callback.test.ts` | 9 | `adam-channel/src/session_callback.rs` | 9 | ported | this branch |
| `channel/session.test.ts` | 13 | `adam-channel/src/session.rs`, `adam-channel/src/session_tests.rs` | 13 | ported | this branch: 13 cases in `session_tests.rs`; the two `@ts-expect-error` checks are compile-time in Rust (`respond` takes `Vec<InputResponse>`, `SessionDeliveryOptions` has no `caller`) |
| `channel/subagent-emitter.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `channel/websocket-upgrade-server.test.ts` | 5 | `adam-channel/src/websocket_upgrade_tests.rs` | 5 | ported | this branch |

### eve/cli

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `cli/agent-command.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `cli/agent-detection.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `cli/application-command.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `cli/application-root.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `cli/commands/agent-instructions.test.ts` | 9 | `adam-cli/src/init.rs`, `adam-setup/src/agent_instructions.rs` | 0 | partial | no case maps by name; cited adam files hold 26 tests of their own. missing: "collects intent one question at a time and scaffolds with a universal command"; "routes both channels and connections through Vercel Connect"; "reports the model and generated instructions path"; "reports the agents directory for a workspace"; "composes the shared sections and keeps verification headless"; +4 more |
| `cli/commands/deploy.integration.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `cli/commands/extension-build.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `cli/commands/extension-init.integration.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `cli/commands/info.test.ts` | 3 | `adam-cli/src/info.rs` | 0 | missing | source ported, tests not |
| `cli/commands/init-confirm.test.ts` | 3 | `adam-cli/src/init.rs` | 0 | partial | no case maps by name; cited adam files hold 19 tests of their own. missing: "selects the current directory with an overwrite warning"; "asks for and normalizes a new subdirectory name"; "refuses a non-interactive scaffold instead of opening a prompt" |
| `cli/commands/init-git.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `cli/commands/init-install.test.ts` | 4 | `adam-setup/src/primitives/install_diagnostics.rs` | 4 | ported |  |
| `cli/commands/init-target.integration.test.ts` | 8 | `adam-cli/src/init.rs` | 2 | partial | missing: "treats nested and absolute targets as filesystem paths"; "rejects targets that traverse outside the parent directory"; "preserves the small environment-only allowlist"; "adds to an existing package when target is %j"; "adds to an existing package addressed by a relative path"; +1 more |
| `cli/commands/init.integration.test.ts` | 56 | `adam-cli/tests/init_integration.rs` | 24 | partial | this branch: 24 cases ported against the `adam` binary (cargo fetch via `--adam-path`; a broken `--adam-path` is the install failure). The rest are npm/pnpm/yarn/bun specifics (lockfiles, `pnpm-workspace.yaml`, node engines, `packageManager`, npm log filtering, `EVE_INIT_PACKAGE_SPEC`, Web Chat pnpm policy) or eve's live progress row / TUI first-chat handoff, which adam has no counterpart for. Parity bugs fixed: `init .`/`./` treated `.` as a subdirectory; an explicit new target was sanitized instead of validated; `--reasoning provider-default` was authored into agent.rs |
| `cli/commands/integration-connect.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `cli/commands/integration-setup.test.ts` | 8 | `adam-cli/src/bridge.rs` | 0 | missing | source ported, tests not |
| `cli/commands/link.integration.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `cli/commands/logs-events.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `cli/commands/logs.integration.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `cli/commands/register-integration-commands.test.ts` | 3 | `adam-cli/src/integration.rs` | 0 | missing | source ported, tests not |
| `cli/commands/registry-metadata.test.ts` | 3 | `adam-registry/src/metadata.rs` | 1 | partial | missing: "rejects malformed official catalog items"; "returns undefined for values that cannot be presented as manifests" |
| `cli/commands/registry-pnpm-build-policy-flow.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `cli/commands/registry-pnpm-build-policy.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `cli/commands/registry-project.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `cli/commands/registry-project.test.ts` | 3 | `adam-registry/src/config.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "adds the shadcn import alias while preserving JSONC"; "does not duplicate an existing compatible alias"; "rejects an incompatible existing alias" |
| `cli/commands/registry-setup-command.test.ts` | 12 | — | 0 | missing | no adam module cites this source |
| `cli/commands/registry.test.ts` | 49 | `adam-cli/src/registry_add/tests.rs`, `adam-cli/src/registry_cmd/tests.rs` | 39 | partial | hand-checked: 19 add/setup cases in `registry_add/tests.rs`, 20 discovery cases (add-mapping, list, search, view, official-registry override) in `registry_cmd/tests.rs` (this branch). Not ported: "installs official items through the registry SDK", "reads registry configuration from a workspace package while targeting its agent", the two pnpm build-policy cases (npm-specific), the two install-rollback reporting cases, the two not-found suggestion cases, the web/slack/photon workspace cases, "rejects Web Chat before it can write into an agent workspace member", "rejects an item that requires a newer eve before installation". eve's terminal-width wrapping of descriptions is not ported (sanitization is). Parity bugs fixed: list/search/view presentation and JSON, per-source failures and exit code, explicit catalog-URL sources, `@skills` ordering, first-sentence summaries, terminal-control stripping |
| `cli/commands/set.test.ts` | 7 | `adam-cli/src/set.rs` | 0 | missing | source ported, tests not |
| `cli/commands/setup-answers.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `cli/commands/trace-detail.test.ts` | 11 | — | 0 | missing | no adam module cites this source |
| `cli/commands/trace.integration.test.ts` | 10 | — | 0 | missing | no adam module cites this source |
| `cli/commands/vercel-non-interactive.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `cli/dev/diagnostic-dump.integration.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `cli/dev/diagnostic-sink.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `cli/dev/diagnostics.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `cli/dev/local-server-cleanup.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `cli/dev/local-server-process.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `cli/dev/tui/agent-header.test.ts` | 4 | `adam-tui/src/agent_header.rs` | 4 | ported |  |
| `cli/dev/tui/blocks.test.ts` | 39 | `adam-tui/src/blocks.rs`, `adam-tui/src/line_diff.rs` | 34 | partial | missing: "summarizes a completed tool with a result line"; "bolds only the leading verb of a tool header"; "renders a coalesced tool presentation as a railed item region"; "caps a coalesced batch's item list behind an elision line"; "drops non-write detail once the call settles" |
| `cli/dev/tui/clipboard.test.ts` | 3 | `adam-tui/src/clipboard.rs` | 3 | ported |  |
| `cli/dev/tui/command-typeahead.test.ts` | 20 | `adam-tui/src/command_typeahead.rs` | 20 | ported |  |
| `cli/dev/tui/dev-rebuild-status.test.ts` | 6 | `adam-tui/src/dev_rebuild_status.rs` | 6 | ported |  |
| `cli/dev/tui/diagnostic-presentation.test.ts` | 4 | `adam-tui/src/diagnostic_presentation.rs` | 4 | ported |  |
| `cli/dev/tui/errors.test.ts` | 4 | `adam-tui/src/errors.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "projects the structured catalog fields and drops everything else"; "returns an empty projection for missing or malformed details"; "swaps gateway-auth catalog ids for the in-session /model fix"; "keeps the harness hint for every other failure" |
| `cli/dev/tui/file-content-cache.test.ts` | 6 | `adam-tui/src/file_content_cache.rs` | 6 | ported |  |
| `cli/dev/tui/line-diff.test.ts` | 8 | `adam-tui/src/line_diff.rs` | 8 | ported |  |
| `cli/dev/tui/line-editor.test.ts` | 27 | `adam-tui/src/line_editor.rs`, `adam-tui/src/line_editor/eve_tests.rs` | 27 | ported | this branch: 1:1 port; eve's UTF-16 cursor offsets are restated as UTF-8 byte offsets where the text is non-ASCII |
| `cli/dev/tui/log-display-mode.test.ts` | 3 | `adam-tui/src/log_display_mode.rs` | 1 | partial | missing: "accepts every supported mode and rejects unknown values"; "returns to the start after one full lap" |
| `cli/dev/tui/markdown.test.ts` | 11 | `adam-tui/src/markdown.rs` | 9 | partial | missing: "uses level-specific heading styles without a leading glyph"; "renders links and images as OSC-8 underlined labels" |
| `cli/dev/tui/mcp-connection-status.test.ts` | 3 | `adam-tui/src/mcp_connection_status.rs` | 2 | partial | missing: "probes at boot and refreshes the cached warning during the session" |
| `cli/dev/tui/message-queue.test.ts` | 16 | `adam-tui/src/message_queue.rs` | 16 | ported |  |
| `cli/dev/tui/prompt-command-handler.test.ts` | 9 | `adam-tui/src/prompt_command_handler.rs` | 5 | partial | missing: "sends a bare /model down the setup-flow path, not a bespoke picker"; "routes a /add argument to the registry flow's initial address"; "installs /add items into the selected workspace agent"; "folds setup-module load failures at the command adapter boundary" |
| `cli/dev/tui/prompt-commands.test.ts` | 23 | `adam-tui/src/prompt_commands.rs`, `adam-tui/src/prompt_commands/eve_tests.rs` | 23 | ported | this branch: 1:1 port |
| `cli/dev/tui/question-panel.test.ts` | 6 | `adam-tui/src/question_panel.rs` | 6 | ported |  |
| `cli/dev/tui/registry-result-message.test.ts` | 3 | `adam-tui/src/registry_result_message.rs` | 3 | ported |  |
| `cli/dev/tui/remote-auth.test.ts` | 10 | `adam-tui/src/remote_auth.rs`, `adam-tui/src/remote_auth_result.rs` | 9 | ported |  |
| `cli/dev/tui/remote-connection.test.ts` | 15 | `adam-tui/src/remote_connection_probe.rs` | 1 | partial | missing: "classifies $name"; "stays ready after an unusable info payload when health confirms Eve"; "is unavailable after an unusable info payload when health cannot confirm Eve"; "stays ready when the info route is missing but health confirms a live deployment"; "is unavailable when the info route is missing and health does not confirm a deployment"; +9 more |
| `cli/dev/tui/runner.test.ts` | 108 | `adam-tui/src/runner/eve_tests.rs`, `adam-tui/src/runner/eve_tests/{session,commands,registry,startup,idle,setup_attention,remote}.rs`, `adam-tui/src/runner/harness.rs`, `adam-tui/src/run_loop_session_tests.rs`, `adam-tui/src/client_turns_tests.rs`, `adam-tui/tests/runner_eve.rs` | 108 | ported | this branch: +72, all 108 titles ported. `runner/harness.rs` is eve's mocks one layer lower: `FakeEve` is an in-memory `HttpTransport` answering the session, `/eve/v1/info` and dev runtime-artifact routes from per-session scripts (`sessionYielding`, `sessionYieldingTurns`, `mockSessionCreation`, spied `stream`/`cancel`/`reset`), and `FakeRenderer` is `fakeRenderer` with every member recorded; tokio's paused clock is `vi.useFakeTimers()`. The run loop was restructured after eve's `#run()` (startup inspection and header, boot setup detection, Vercel status, remote access repair, handler-based onboarding with the startup draft, idle and pre-turn runtime-artifact revisions, command effects, identity-checked failed-session recovery, lost-stream notice, lifecycle interruption, teardown on every exit path). Adapted: renderers always carry `renderSessionBoundary`/`renderCommandResult`, so the fallback-notice assertions check those; a throwing renderer or handler is a panic that still shuts the renderer down once; `/info`'s inspector seam returns the rendered report; `ProjectIdentity` has no team name. Parity bugs fixed: an early key-driven cancel was deferred and scoped (eve fires the first attempt at once, unscoped, at the source session); the subagent pump opened child streams lazily, so an exit right after the parent turn never opened or aborted them; the loop drained queued input across failed or lost turns; `/reset` repainted a boundary and session id; idle `/cancel`, `/clear`, `/compact` ignored the server's `no_active_*` answer and never followed the session |
| `cli/dev/tui/setup-commands.test.ts` | 31 | `adam-tui/src/setup_commands/eve_tests.rs`, `adam-tui/src/setup_commands.rs` | 30 | ported | structured flows through `TuiSetupFlows` (eve's `flows` seam) plus the `/model` override; eve's `runTuiSetupCommand` interrupt loop and `executeSetupCommand` catch arm ported. missing: "suspends the runtime during registry installation" (adam's `with_exclusive_terminal` is typed to the command result, not a generic task). The `adam-cli` bridge still reports coarse `SetupOutcome`s when no structured flow is injected |
| `cli/dev/tui/setup-issues.integration.test.ts` | 4 | `adam-tui/tests/scenarios.rs` | 0 | partial | no case maps by name; cited adam files hold 51 tests of their own. missing: "stays quiet when a compiled gateway model has a credential present"; "defers model diagnosis when runtime info is unavailable"; "diagnoses a linked project with disconnected model access"; "opens only login during onboarding when inspection is unavailable" |
| `cli/dev/tui/setup-issues.test.ts` | 16 | `adam-tui/src/setup_issues.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "defers model diagnosis while runtime info is unavailable"; "diagnoses a disconnected gateway"; "treats a newly loaded gateway credential as configured while runtime info catches up"; "uses compiled gateway routing before a stale endpoint kind"; "does not infer AI Gateway routing from a local credential alone"; +11 more |
| `cli/dev/tui/setup-panel.test.ts` | 36 | `adam-tui/src/setup_panel/eve_tests.rs`, `adam-tui/src/setup_panel.rs`, `adam-tui/src/option_row.rs` | 36 | ported | eve's `setup-panel.ts` and `setup/cli/option-row.ts` ported as styled spans; ANSI assertions pinned through a picocolors-order span serializer. Adapted: "appends a reset when clipping cuts a row before its color close" (spans cannot leave a color open; asserts the clipped row keeps its styling and fits) |
| `cli/dev/tui/setup-selection-input.test.ts` | 12 | `adam-tui/src/setup_selection_input.rs`, `adam-tui/src/traces/trace_viewer_state.rs` | 12 | ported |  |
| `cli/dev/tui/status-line.test.ts` | 22 | `adam-tui/src/status_line.rs` | 21 | ported |  |
| `cli/dev/tui/steering-stream.test.ts` | 6 | `adam-tui/src/steering_stream.rs` | 6 | ported |  |
| `cli/dev/tui/stream-format.test.ts` | 32 | `adam-tui/src/stream_format.rs`, `adam-tui/src/stream_format/eve_tests.rs` | 17 | adapted | this branch: 17 ported (the `parseKey` cases against crossterm-decoded `terminal_key_from_event`/`terminal_key_from_paste`; fixed Alt/Ctrl+Left/Right to decode as word movement). 15 adapted, no adam counterpart: 10 `nextKey` byte-tokenizer cases (partial CSI/SS3/OSC buffering) and 2 `parseKey` byte cases (batched control stripping, SGR mouse) are crossterm's decoder in adam; 3 `takeUntil` async-iterator cases are `tokio::select!` stream cancellation |
| `cli/dev/tui/subagent-pump.test.ts` | 13 | `adam-tui/src/subagent_pump.rs` | 4 | partial | missing: "closes live sections and stops stale child output after cancellation"; "keeps the section open until the child stream reaches its own boundary"; "reopens after parent completion and upgrades at the child boundary"; "aborts a cloned open child stream at $type"; "does not let a repeated call consume the previous call's trailing boundary"; +4 more |
| `cli/dev/tui/subagent-section.test.ts` | 1 | `adam-tui/src/blocks.rs` | 1 | ported |  |
| `cli/dev/tui/target.test.ts` | 3 | `adam-tui/src/target.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "humanizes the app folder name for a local server"; "uses the remote host when connecting to a URL"; "prefers an explicit --name over both" |
| `cli/dev/tui/terminal-background.test.ts` | 3 | `adam-tui/src/terminal_background.rs` | 1 | partial | missing: "parses the common 16-bit-per-channel reply"; "rejects anything that is not an OSC 11 rgb reply" |
| `cli/dev/tui/terminal-renderer.test.ts` | 204 | `adam-tui/src/terminal_renderer/eve_tests.rs`, `adam-tui/src/terminal_renderer/eve_tests/{turns,questions,commands,status,setup,startup,logs,rebuild}.rs`, `adam-tui/src/terminal_renderer/live_input.rs` +6 | 184 | ported | 184 by exact-title match (the earlier 189 used a looser count). test-port-tui-runner: +16 (dev rebuild status rows and delayed rebuild errors ×10 over the ported `parse_dev_rebuild_log_line`; per-source stream-section coalescing ×2; Ctrl+L transient hint; tool-failure and session-stats diagnostics ×2; freeform-question Ctrl+C). still missing: bracketed-paste recovery ×2 and an arrow key split across reads (crossterm owns byte decoding); cataloged stream-error summary (the catalog lives in adam-harness, which the TUI may not depend on); provider-picker ChatGPT/validation/abort cases and text validation ×5 (adam's provider picker and `read_text` take no validator); fake-timer background/turn tickers ×4; inherited stdio ×2; setup status elapsed time; search-action loading; remote auth panel layout; heading anchor; forced-exit teardown |
| `cli/dev/tui/todo-panel.test.ts` | 11 | `adam-tui/src/todo_panel.rs` | 11 | ported |  |
| `cli/dev/tui/tool-block-groups.test.ts` | 24 | `adam-tui/src/tool_block_groups.rs` | 24 | ported |  |
| `cli/dev/tui/tool-format.test.ts` | 12 | `adam-tui/src/tool_format.rs` | 12 | ported |  |
| `cli/dev/tui/tool-presentation.test.ts` | 18 | `adam-tui/src/tool_presentation.rs` | 18 | ported |  |
| `cli/dev/tui/traces/trace-content.test.ts` | 11 | `adam-tui/src/traces/trace_content.rs` | 11 | ported |  |
| `cli/dev/tui/traces/trace-conversation.test.ts` | 29 | `adam-tui/src/traces/trace_conversation.rs` | 28 | ported |  |
| `cli/dev/tui/traces/trace-store.integration.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `cli/dev/tui/traces/trace-surfaces.test.ts` | 5 | `adam-tui/src/traces/trace_surfaces.rs` | 5 | ported |  |
| `cli/dev/tui/traces/trace-view.test.ts` | 21 | `adam-tui/src/traces/trace_view.rs` | 21 | ported |  |
| `cli/dev/tui/traces/trace-viewer-session.test.ts` | 6 | `adam-tui/src/traces/trace_viewer_session.rs` | 6 | ported |  |
| `cli/dev/tui/traces/trace-viewer-state.test.ts` | 25 | `adam-tui/src/traces/trace_viewer_state.rs` | 25 | ported |  |
| `cli/dev/tui/tui-prompter.test.ts` | 13 | `adam-cli/src/setup_tui_bridge.rs`, `adam-tui/src/tui_prompter.rs` | 0 | partial | no case maps by name; cited adam files hold 20 tests of their own. missing: "round-trips non-string option values through the panel's string keys"; "forwards question-level descriptions and metadata to the panel"; "maps a searchable action back to its typed value"; "encodes replacement rows for an in-place search action"; "returns the marked set from a multi-select"; +8 more |
| `cli/dev/tui/tui.test.ts` | 2 | `adam-tui/src/tui.rs`, `adam-tui/tests/scenarios.rs` | 0 | partial | no case maps by name; cited adam files hold 54 tests of their own. missing: "creates a fresh client and defers session creation until the first prompt"; "passes explicit headers to %s TUI client requests" |
| `cli/dev/tui/vercel-status.test.ts` | 9 | `adam-tui/src/vercel_status.rs` | 6 | partial | missing: "emits the resolved identity after a refresh"; "discards a stale probe that loses the race to a newer refresh"; "keeps the last identity when a probe throws" |
| `cli/dev/tui/vercel-trusted-sources.test.ts` | 14 | `adam-tui/src/vercel_trusted_sources.rs`, `adam-tui/src/vercel_trusted_sources_policy.rs` | 12 | partial | missing: "re-reads the target policy immediately before patching"; "serializes Trusted Sources through the SDK contract" |
| `cli/dev/url.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `cli/format-elapsed.test.ts` | 2 | `adam-tui/src/traces/trace_conversation.rs` | 0 | partial | no case maps by name; cited adam files hold 30 tests of their own. missing: "formats %dms as %s"; "rejects invalid elapsed times" |
| `cli/invoke/invoke.test.ts` | 14 | `adam-cli/src/invoke.rs` | 1 | partial | missing: "accepts a complete result containing durable session coordinates"; "rejects standalone capsules, malformed results, and non-resumable results"; "preserves an accepted session when its stream later rejects authorization"; "reduces a blocking input event into one resumable result"; "returns a ready snapshot when a recoverable turn parks the session"; +8 more |
| `cli/run.test.ts` | 65 | `adam-cli/tests/run.rs` | 44 | partial | this branch: 44 cases (registration/argument cases against the binary, `dev` target cases through a recording `TuiBridge`). Not ported: Vercel-only cases (`--scope`, OIDC ACP credentials, `EVE_INTERNAL_*` build output, `--profile`), mocked-`startHost` boot progress / local server ownership / composer-before-host-ready (covered by `tests/dev_supervisor.rs`, `tests/dev_tui_live.rs`), the telemetry command allowlist, `info --json` and bare-`eve` dev dispatch (need a built agent), ACP local/remote server handoff, invoke fresh-remote/resume-URL (need a live server), and "keeps an unverified loopback URL on the remote credential path" (adam has no active-dev-server registry). Parity bugs fixed: dev URL targets (http:// remotes, userinfo, `-H`/`--host`/`--port`/`--no-ui` rules), `--input` headless, non-TTY headless dev, init usage-error setup guide for coding agents, `logs show`, `<model>`/`<effort>`/`<count>` value names, bare `adam` honoring `ADAM_LOCAL_PATH` |
| `cli/shutdown.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `cli/telemetry/command.test.ts` | 2 | `adam-cli/src/telemetry.rs` | 0 | missing | source ported, tests not |
| `cli/telemetry/flush.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `cli/telemetry/identity.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `cli/telemetry/index.test.ts` | 15 | `adam-cli/src/telemetry/mod.rs`, `adam-cli/tests/cli_telemetry.rs` | 15 | ported | this branch: 15/15; eve's CLI telemetry ported as a feature (was a stub) behind a `TelemetryHost` seam standing in for the `vi.mock`s; adapted: adam ships no collector, so delivery, identity creation and the first-run notice need `EVE_TELEMETRY_ENDPOINT`; the notice names `adam telemetry disable` |
| `cli/telemetry/preference.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `cli/ui/alt-screen.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `cli/ui/live-region.test.ts` | 4 | `adam-setup/src/cli/rail_log.rs` | 0 | partial | no case maps by name; cited adam files hold 11 tests of their own. missing: "repaints the live region in place"; "commits rows above the live region and keeps them on repaint"; "grows and shrinks the live region without leaving artifacts"; "clears the live region entirely" |
| `cli/ui/live-row.test.ts` | 10 | — | 0 | missing | no adam module cites this source |
| `cli/ui/output.test.ts` | 5 | `adam-cli/src/ui.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "removes control characters while preserving tabs and newlines"; "removes ANSI, OSC, DCS, and C1 terminal controls"; "sanitize tagged-line messages and tags before rendering"; "sanitize speaker-line messages and speakers before rendering"; "sanitize banner and section fields before rendering" |
| `cli/ui/terminal-text.test.ts` | 12 | `adam-tui/src/terminal_text.rs` | 1 | partial | missing: "removes C0 and C1 controls while preserving tabs and newlines"; "neutralizes OSC and DCS introducers"; "strips CSI sequences and unsafe terminal controls"; "treats renderer-owned OSC-8 links as zero-width terminal controls"; "measures graphemes rather than summing their code points"; +6 more |

### eve/client

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `client/agent-host.test.ts` | 5 | `adam-client/src/agent_host.rs` | 5 | ported | hand-checked: all 5 cases ported by name in `agent_host.rs` `eve_ports` |
| `client/client-error.test.ts` | 3 | `adam-client/src/client_error.rs` | 3 | ported | hand-checked: all 3 cases ported by name in `client_error.rs` `eve_ports` |
| `client/client.integration.test.ts` | 1 | `adam-client/tests/client_integration.rs` | 1 | ported | this branch: ported against two local HTTP/1.1 servers. Porting found: `ReqwestTransport` ignored `redirect` and always followed, so a credential-bearing `redirect: manual` request reached another origin; manual/error now use a non-following client |
| `client/client.test.ts` | 20 | `adam-client/src/client.rs`, `adam-client/src/agent_info.rs` | 19 | ported | hand-checked: 19 cases ported in `client.rs` `eve_ports` (the three endpoint `it.each` rows in one test); "keeps an in-flight remote request on one credential snapshot after rollback" belongs to the dev-client credential gate (`services/dev-client`), not this crate. Porting found: info/health errors dropped response headers; null/strict model endpoints were accepted; shape issues lacked field paths |
| `client/eve-agent-store.test.ts` | 43 | `adam-client/tests/eve_agent_store.rs`, `adam-client/src/eve_agent_store.rs` | 42 | ported | this branch: every case but one ported, `it.each` rows as separate tests (prewarming 13, stream overlap 6, session resume 14, steering 5, terminal failure 1, cancellation 4) after porting `prewarm()`, `resume()`, `prepareSend`/`setCallbacks`, and `attach`/`detachEveAgentStore` into `AgentStore` and rebuilding `SessionEventStream` on eve's shape (`onEvent`/`onError`, catch-up, `setOptions`, abortable readers). Not portable: "rejects a prepared turn containing both a message and input responses" (adam's `SendTurnPayload` enum cannot hold both) |
| `client/message-reducer.test.ts` | 29 | `adam-client/src/message_reducer_eve_ports.rs` | 29 | ported | this branch: all 29 cases ported by name; events are built from eve's wire JSON and parts compared as eve's UIMessage JSON |
| `client/message-response.test.ts` | 3 | `adam-client/src/message_response.rs` | 3 | ported | hand-checked: all 3 cases ported in `message_response.rs` `eve_ports`; porting found `cancel()` lacked eve's single guarded cancellation and post-boundary `no_active_turn` |
| `client/open-stream.test.ts` | 6 | `adam-client/src/open_stream.rs` | 5 | ported | hand-checked: 5 cases ported in `open_stream.rs` `eve_ports` (the `it.each` rows folded per test); "cancels an opened response body when the stream follower closes" is JS `ReadableStream.cancel` bookkeeping (dropping the Rust body closes it) |
| `client/optimistic-message-submissions.test.ts` | 6 | `adam-client/src/optimistic_message_submissions.rs` | 6 | ported | hand-checked: all 6 cases ported in `optimistic_message_submissions.rs` `eve_ports` (the optimistic `it.each` folded into one loop) |
| `client/output-schema.test.ts` | 1 | `adam-client/src/output_schema.rs` | 1 | ported | hand-checked: `keeps_the_last_result_completed_event` asserts the most recent structured result |
| `client/session-correlation-reconnect.test.ts` | 5 | `adam-client/tests/session_correlation.rs` | 5 | ported | hand-checked: all 5 cases ported by name; header forwarding is asserted on every transport request instead of counting `resolveHeaders` calls |
| `client/session-correlation.test.ts` | 5 | `adam-client/tests/session_correlation.rs` | 5 | ported | hand-checked: all 5 cases ported by name (steer/queue `it.each` in one loop); fixtures add the `sessionId` eve's protocol requires on `session.failed` |
| `client/session-utils.test.ts` | 3 | `adam-client/src/session_utils.rs` | 3 | ported | hand-checked: all 3 cases ported by name in `session_utils.rs` `eve_ports` |
| `client/session.test.ts` | 44 | `adam-client/tests/session.rs` | 44 | ported | this branch: all 44 cases ported by name (`it.each` rows folded into loops; fake timers become `FakeSleeper`'s recorded backoffs). Porting found: `snapshot()` returned an empty snapshot for an aborted signal instead of rejecting, and the `session_not_ready` backoff ignored the send's abort signal |
| `client/sessions.test.ts` | 4 | `adam-client/src/sessions.rs` | 3 | ported | hand-checked: 3 cases ported in `sessions.rs` `eve_ports`; "returns structured output when fetch instrumentation clones the live stream" exercises a JS `Response.clone()` tee |
| `client/stream-follow.integration.test.ts` | 7 | `adam-client/tests/stream_follow_integration.rs` | 7 | ported | this branch: all 7 cases ported over real sockets (reqwest against a local chunked HTTP/1.1 server). Porting found: an abruptly dropped chunked body surfaced as a non-retryable decode error; body read errors are now disconnects, as eve treats any mid-stream TypeError |
| `client/stream-version.test.ts` | 3 | `adam-protocol/src/stream_version.rs` | 3 | ported |  |
| `client/url.test.ts` | 12 | `adam-client/src/url.rs` | 12 | ported | hand-checked: all 12 cases ported by name in `url.rs` `eve_ports` |

### eve/compiler

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `compiler/compile-from-memory.test.ts` | 3 | `adam-compiler/tests/compile_from_memory.rs` | 3 | ported |  |
| `compiler/extension-compatibility.test.ts` | 9 | `adam-discover/src/extension_compatibility.rs` | 9 | ported | this branch: all 9 cases in `adam-discover/src/extension_compatibility.rs` |
| `compiler/load-binding-namespace.test.ts` | 2 | `adam-compiler/tests/module_lifecycle.rs` | 2 | ported |  |
| `compiler/manifest.test.ts` | 10 | `adam-compiler/tests/compile_from_memory.rs` | 10 | ported |  |
| `compiler/model-catalog.test.ts` | 25 | `adam-compiler/src/model_catalog.rs` | 22 | ported | this branch: 21/25; fetch-only and modelCatalogResponseSchema cases have no adam counterpart (no compile-time network fetch) |
| `compiler/module-lifecycle.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `compiler/module-lifecycle.test.ts` | 3 | `adam-compiler/tests/module_lifecycle.rs` | 3 | ported |  |
| `compiler/module-map.test.ts` | 6 | `adam-compiler/tests/compile_from_memory.rs` | 6 | ported |  |
| `compiler/normalize-manifest.test.ts` | 32 | `adam-compiler/tests/normalize_manifest.rs` | 29 | ported |  |
| `compiler/normalize-sandbox.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `compiler/normalize-sandbox.test.ts` | 5 | `adam-compiler/src/normalize_sandbox.rs` | 0 | adapted | hand-checked: every case probes a JS `defineSandbox` callback; adam models parent selection as the typed `SandboxDefinition::Parent` variant, so there is no callback to introspect |
| `compiler/normalize-subagent.test.ts` | 5 | `adam-compiler/tests/normalize_subagent.rs` | 5 | ported |  |
| `compiler/project-sources.test.ts` | 3 | `adam-compiler/tests/project_sources.rs` | 3 | ported | hand-checked: "scopes %s" is `scopes_extension_contribution_paths` |
| `compiler/source-graph.test.ts` | 6 | `adam-compiler/tests/source_graph.rs` | 6 | ported | hand-checked: "does not memoize calls that pass arguments" is unrepresentable (adam definition factories take no arguments) |
| `compiler/subagent-execution.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `compiler/workspace-agent.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |

### eve/connections

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `connections/errors.test.ts` | 13 | `adam-connections/src/errors_tests.rs` | 10 | ported | this branch: 1:1; the "look-alike" and "non-error values" guard cases are unrepresentable (guards take a typed `ConnectionAuthError`) |

### eve/context

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `context/accessors.integration.test.ts` | 11 | `adam-context/tests/scope_and_providers.rs` | 9 | partial | missing: "passes file operations through the expanded session surface"; "throws when authored runtime execution does not include skill access" |
| `context/build-base-tool-context.integration.test.ts` | 2 | `adam-context/tests/scope_and_providers.rs` | 1 | partial | missing: "returns a session bound to the turn abort signal" |
| `context/dynamic-connection-lifecycle.test.ts` | 11 | `adam-connections/src/dynamic_connections.rs`, `adam-connections/src/registry.rs`, `adam-runtime/src/lifecycles/dynamic_connection_lifecycle.rs` | 10 | ported | this branch: static override and resolver collisions ported against `ConnectionRegistry` (where adam applies them), the shadowed-static case against the lifecycle dispatcher (a failed turn never replaces a scope). Not ported: "fails closed when a handler returns an unbranded connection" (unrepresentable: a resolver returns a typed `DynamicConnectionResult`, so there is no unbranded value to reject) |
| `context/dynamic-instruction-lifecycle.test.ts` | 19 | `adam-runtime/src/lifecycles/dynamic_connection_lifecycle.rs`, `adam-runtime/src/lifecycles/dynamic_instruction_lifecycle.rs`, `adam-runtime/src/lifecycles/dynamic_skill_lifecycle.rs` +1 | 17 | partial | this branch: step-boundary durability and durable-key serialization ported. missing: "exposes static and session-start user history to the correct lifecycle snapshots"; "logs and skips unbranded return values" (unrepresentable: resolvers return a typed `InstructionsDefinition`) |
| `context/dynamic-model-lifecycle.test.ts` | 11 | `adam-runtime/src/lifecycles/dynamic_model_lifecycle.rs` | 10 | ported |  |
| `context/dynamic-resolve-context.test.ts` | 6 | `adam-context/tests/keys_and_serialize.rs` | 6 | ported |  |
| `context/dynamic-skill-lifecycle.test.ts` | 7 | `adam-runtime/src/lifecycles/dynamic_skill_lifecycle.rs` | 7 | ported | this branch: the authored-skill override case checks the manifest; the sandbox write path is not asserted (no recording sandbox access in the lifecycle tests) |
| `context/dynamic-subagent-lifecycle.test.ts` | 15 | `adam-runtime/src/lifecycles/dynamic_subagent_lifecycle.rs` | 15 | ported | this branch: the background-execution cases assert the prepared tool (`execution: "background"`, task receipt description) rather than running the delegated task, which is the execution tier's job; "exposes a dynamic selection without root configuration" and the local/remote background cases share one test |
| `context/dynamic-tool-lifecycle.test.ts` | 65 | `adam-runtime/src/lifecycles/dynamic_tool_lifecycle.rs`, `adam-runtime/src/lifecycles/dynamic_tool_lifecycle_parity_tests.rs`, `adam-runtime/tests/dynamic_tool_eviction.rs` | 65 | ported | this branch: the remaining 46 cases, driven through the lifecycle entry points and `build_dynamic_tools` replay; the registry-eviction case runs in its own test binary. The non-serializable/cyclic capture cases are type-enforced (a closure is a `JsonObject`); "still requires durable behavioral callbacks" asserts the always-present approval descriptor because adam derives callback stamps at validation time |
| `context/dynamic-tool-metadata.test.ts` | 7 | `adam-context/tests/durable_callbacks.rs` | 6 | partial | missing: "requires a matching resolver replacement before converting source offsets" |
| `context/dynamic-tool-schema-replay.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `context/effective-model.test.ts` | 3 | `adam-context/tests/keys_and_serialize.rs` | 3 | ported |  |
| `context/hook-lifecycle.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `context/key.registry.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `context/key.test.ts` | 6 | `adam-context/tests/keys_and_serialize.rs` | 5 | partial | missing: "does not expose an initial factory" |
| `context/memory-lifecycle.test.ts` | 8 | `adam-memory/src/dispatch.rs` | 6 | partial | hand-checked + this branch: scope-locking order and invalid-batch cases added; compaction and sibling-capture cases are covered by `compaction_completed_*` / `turn_completed_settles_*`. missing: "instruments recalls as memory searches with validated result records"; "captures only the settled projected history for a successful turn" |
| `context/memory-tools.test.ts` | 2 | `adam-runtime/src/lifecycles/memory_tool_lifecycle.rs`, `adam-runtime/src/lifecycles/session_lifecycles.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "qualifies provider tools, prepends the slot description, and rebinds latest code with the captured scope"; "omits tools when the provider has no tool factory" |
| `context/providers/sandbox.test.ts` | 2 | `adam-session/src/sandbox_provider.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "uses explicit sharing metadata for self-delegation even without inheritsParent"; "tags sandbox backend resources with agent, channel, and session id" |
| `context/serialize.test.ts` | 4 | `adam-context/tests/keys_and_serialize.rs` | 2 | partial | missing: "warns when a deserialized key is not registered"; "deserializes adapters when the bundle registry is present in context" |

### eve/discover

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `discover/agent.integration.test.ts` | 44 | `adam-discover/tests/agent_integration.rs` | 44 | ported |  |
| `discover/extension-specifier.test.ts` | 7 | `adam-discover/src/extension_specifier.rs` | 7 | ported |  |
| `discover/extensions.test.ts` | 7 | `adam-discover/src/extensions.rs` | 3 | ported | hand-checked: the four packageStateNamespace cases are consolidated in `package_state_namespaces` |
| `discover/filesystem.test.ts` | 2 | `adam-discover/src/filesystem.rs` | 2 | ported |  |
| `discover/grammar.test.ts` | 6 | `adam-discover/tests/grammar.rs` | 6 | ported |  |
| `discover/project-source.test.ts` | 7 | `adam-discover/src/project_source.rs` | 7 | ported | hand-checked: "accepts both string and {content} values" is unrepresentable (`MemoryProjectSourceInput.files` is `Vec<(String, String)>`) |
| `discover/project.integration.test.ts` | 5 | `adam-discover/tests/project_integration.rs` | 5 | ported |  |
| `discover/sandbox.integration.test.ts` | 11 | `adam-discover/tests/sandbox_integration.rs` | 11 | ported |  |
| `discover/skills.integration.test.ts` | 5 | `adam-discover/tests/skills_integration.rs` | 5 | ported |  |
| `discover/subagent.integration.test.ts` | 8 | `adam-discover/tests/subagent_integration.rs` | 8 | ported |  |

### eve/evals

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `evals/abort.test.ts` | 2 | `adam-evals/src/abort.rs` | 2 | ported | hand-checked: both cases ported in `abort.rs` `eve_ports` (adam's abort outcome is `None`, not the signal reason) |
| `evals/assertions/run.test.ts` | 16 | `adam-evals/src/assertions/run_eve_ports.rs` | 16 | ported | this branch: 15 cases ported by name; "validates exact-count options" is a Rust type error (`CountMatcher::Exact(usize)`) |
| `evals/cli/eval-client.test.ts` | 6 | `adam-evals/src/cli/eval_client.rs` | 4 | ported | this branch: 4 cases ported by name (`EVE_EVAL_AUTH_TOKEN` is `ADAM_EVAL_AUTH_TOKEN`); the 2 ambient-OIDC cases drive Vercel deployment lookup, which adam's self-hosted targets do not have |
| `evals/cli/eval-json-report.scenario.test.ts` | 2 | `adam-evals/tests/runner.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "writes the complete JSON report to piped stdout"; "still exits when stdout $name" |
| `evals/cli/eval.test.ts` | 4 | `adam-evals/src/cli/eval_eve_ports.rs` | 4 | ported | this branch: all 4 list-mode cases ported by name over `#[adam::eval]` registrations |
| `evals/cli/filter.test.ts` | 6 | `adam-evals/src/cli/filter.rs` | 6 | ported | hand-checked: all 6 cases ported by name in `filter.rs` `eve_ports` |
| `evals/define-eval-config.test.ts` | 6 | `adam-evals/src/define_eval_config.rs` | 6 | ported | hand-checked: 4 cases ported in `eve_ports`; the negative `timeoutMs` and non-array `reporters` cases are Rust type errors. Porting found adam rejected `timeout_ms: 0`, which eve accepts (also fixed in `define_eval.rs`) |
| `evals/define-eval.test.ts` | 9 | `adam-evals/src/define_eval.rs` | 9 | ported | this branch: 3 runtime cases ported in `define_eval.rs` `eve_ports`; hand-checked: the authored `id`/`name`, removed-key and missing-`test` cases are compile errors from `#[adam::eval]` (`adam-macros` `rejects_every_removed_legacy_key`), and an invalid `timeoutMs` is a `u64` type error |
| `evals/diagnostics.test.ts` | 2 | `adam-evals/src/diagnostics.rs` | 2 | ported | hand-checked: not portable as written; `to_diagnostic_metadata_value` takes a `serde_json::Value`, which cannot hold shared or circular references |
| `evals/expect/index.test.ts` | 10 | `adam-evals/src/expect/mod.rs` | 10 | ported | hand-checked: 8 cases ported in `expect/mod.rs` `eve_ports`; the bigint/circular case is unrepresentable in `serde_json::Value` and schema issue paths are covered by `matches_validates_against_a_typed_schema`. Porting found similarity counted chars, not UTF-16 code units |
| `evals/judge.integration.test.ts` | 5 | `adam-evals/src/judge_eve_ports.rs` | 4 | partial | this branch: 3 cases ported by name (the rubric and batch-failure `it.each` rows folded into loops; the "unsupported" capability row has no analogue); the deadline case is `does_not_hang_when_a_provider_ignores_cancellation`. missing: "uses evaluate's default model..." (adam's default judge model comes from `evals.config.rs`). Porting found: an undersized score rubric reported adam's own wording instead of eve's |
| `evals/judge.test.ts` | 9 | `adam-evals/src/judge_eve_ports.rs` | 9 | ported | this branch: all 9 cases ported by name over a recording evaluation model. adam's boolean answer is a decided value, not eve's probability, and a deadline-cut judge reports the runner's timeout message (the eval signal carries no reason) |
| `evals/loaders/json.integration.test.ts` | 4 | `adam-evals/tests/loaders_integration.rs` | 4 | ported | this branch: all 4 cases ported over real temp files |
| `evals/loaders/yaml.integration.test.ts` | 4 | `adam-evals/tests/loaders_integration.rs` | 4 | ported | this branch: all 4 cases ported over real temp files |
| `evals/mock-model.test.ts` | 6 | `adam-model/src/mock.rs` | 6 | ported | this branch: four cases added in `adam-model/src/mock.rs`; hand-checked: "rejects empty advanced responses" is `rejects_empty_responses`; the tool-call loop is covered by `emits_tool_calls_with_derived_ids` plus the harness tool-loop tests |
| `evals/runner/artifacts.test.ts` | 3 | `adam-evals/src/runner/artifacts.rs` | 3 | ported | this branch: all 3 cases ported in `artifacts.rs` `eve_ports` (real temp directory instead of mocked `fs`) |
| `evals/runner/derive-run-facts.test.ts` | 22 | `adam-evals/src/runner/derive_run_facts_eve_ports.rs` | 22 | ported | this branch: all 22 cases ported by name over eve's wire-JSON fixtures |
| `evals/runner/discover.integration.test.ts` | 21 | `adam-evals/tests/discover_integration.rs` | 16 | partial | this branch: 15 filesystem cases ported by name; "throws on duplicate eval ids across files" is `registry.rs` `a_duplicate_id_names_both_sources`. Not portable: TS helper imports, zero-padded array-export ids and non-eval array entries (adam registers functions), and the 2 `defineEvalConfig` import cases (checked at compile time by `adam::eval_config!`) |
| `evals/runner/execute-eval.test.ts` | 6 | `adam-evals/src/runner/execute_eval.rs` | 6 | ported | this branch: 4 cases ported by name over the real task; hand-checked: the gate-failure and soft-threshold cases are `a_failing_gate_fails_the_eval` and `a_soft_threshold_miss_scores_the_eval` |
| `evals/runner/execute-task.test.ts` | 26 | `adam-evals/src/runner/execute_task_eve_ports.rs`, `adam-evals/src/runner/execute_task_scripted_eve_ports.rs`, `adam-evals/src/session_cleanup.rs` | 26 | ported | this branch: all 26 cases ported by name. The 20 scripted-stream cases run over `ScriptedServer`, an `HttpTransport` port of eve's `createScriptedServer`; session identity (`toBe`) is compared by session id. Porting found: timeout cleanup reset sessions alphabetically instead of in the order the eval met them |
| `evals/runner/reporters/assertion-diagnostics.test.ts` | 1 | `adam-evals/src/runner/reporters/eve_ports.rs` | 1 | ported | this branch: ported by name |
| `evals/runner/reporters/braintrust.test.ts` | 6 | `adam-evals/src/runner/reporters/eve_ports.rs` | 6 | ported | this branch: all 6 cases ported by name over a recording `BraintrustApi`. Porting found: both SaaS reporters wrote adam-prefixed metadata keys, metric labels and tags; they now use eve's `eve*`/`eve_*`/`eve` names |
| `evals/runner/reporters/console.test.ts` | 3 | `adam-evals/src/runner/reporters/eve_ports.rs` | 3 | ported | this branch: all 3 cases ported by name |
| `evals/runner/reporters/datadog.test.ts` | 11 | `adam-evals/src/runner/reporters/datadog_eve_ports.rs`, `adam-evals/tests/datadog_project_env.rs` | 11 | ported | this branch: all 11 cases ported by name over a recording `DatadogExperimentsClient`; "uses the dd-trace project environment variable by default" writes `DD_LLMOBS_PROJECT_NAME`, so it runs alone in its own test binary |
| `evals/runner/reporters/junit.test.ts` | 3 | `adam-evals/src/runner/reporters/junit.rs` | 3 | ported | hand-checked: suite name/escaping, skipped, and failure headline cases covered by `junit.rs` tests (adam's classname/suite default is `adam.eval`/`adam evals`) |
| `evals/runner/resolve-git-metadata.integration.test.ts` | 2 | `adam-evals/tests/discover_integration.rs` | 2 | ported | this branch: both cases ported by name |
| `evals/runner/run-evals.test.ts` | 14 | `adam-evals/src/runner/run_evals_eve_ports.rs` | 14 | ported | this branch: all 14 cases ported by name, with eval bodies standing in for the mocked `executeTask`; the negative/`NaN`/fractional `maxConcurrency` values are `usize` type errors (the `0` case is ported) |
| `evals/runner/verdict.test.ts` | 8 | `adam-evals/src/runner/verdict.rs` | 8 | ported | hand-checked: the 3 remaining cases ported by name in `verdict.rs` `eve_ports` |
| `evals/session.test.ts` | 3 | `adam-evals/src/session_eve_ports.rs` | 3 | ported | this branch: all 3 cases ported by name (the `it.each` over respond/startRespond/readTurn folded into one loop), reading the judge's graded `state.input` |
| `evals/target.test.ts` | 4 | `adam-evals/src/target_eve_ports.rs` | 4 | ported | this branch: all 4 cases ported by name. Porting found: an expected `@scope/name` target never matched a runtime reporting `name`, because adam did not strip the npm scope as eve's `matchesExpectedAgentName` does |

### eve/eve-channel

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `eve-channel/audience.test.ts` | 1 | `adam-channel-eve/src/audience.rs` | 0 | missing | source ported, tests not |
| `eve-channel/request.activity.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `eve-channel/request.cancel.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve-channel/request.stream.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve-channel/request.test.ts` | 4 | `adam-channel-eve/src/request.rs` | 0 | partial | no case maps by name; cited adam files hold 7 tests of their own. missing: "accepts a conversation session without a message"; "rejects an explicitly empty message"; "rejects turn-only fields without a message"; "requires a message for task mode" |

### eve/execution

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `execution/activity-cohort.test.ts` | 1 | `adam-session/src/activity_cohort.rs` | 1 | ported | claude/test-port-subagents-2: the activity cohort itself was ported (adam never wrote `ActivityRootTurnIdKey`/`ActivityPendingBlockersKey`); eve's fixture callback gains the `method` adam's typed `AuthorizationCallback` requires |
| `execution/activity-collector.test.ts` | 3 | `adam-session/src/activity_collector.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "flushes the final buffered snapshot when the activity stream closes"; "expires with a pending hook read (debouncing: %s)"; "marks only presentation revision advances as changed" |
| `execution/activity-events.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `execution/activity-route.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `execution/activity-work.test.ts` | 4 | `adam-subagents/src/activity_work.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "derives root work from the active root turn"; "preserves immediate parent and root-turn lineage for nested work"; "keeps colon-containing root tuples distinct"; "keeps colon-containing child tuples distinct" |
| `execution/agent-messaging.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `execution/authorization-callback-match.test.ts` | 3 | `adam-session/src/authorization_callback_match.rs` | 1 | partial | missing: "ignores an unmatched attempt %s"; "carries the resolved connection instance into the callback result" |
| `execution/cancel-descendant-turns-step.test.ts` | 9 | `adam-session/src/child_session_runtime.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "cancels every running local and remote child in parallel"; "signals owned children while their workflow is still unwinding"; "does not deserialize remote context for local-only descendants"; "uses the selected dynamic remote config when cancelling"; "skips parked handles: an idle child has no turn to cancel"; +4 more |
| `execution/cancel-indexed-session-tasks-step.test.ts` | 2 | `adam-session/src/child_session_runtime.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "cancels every indexed task sequentially with the hydrated parent session"; "does not require runtime context when no tasks are indexed" |
| `execution/cancelled-turn-message.test.ts` | 2 | `adam-session/src/cancelled_turn_message.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "preserves the framework kind on a cancelled task delivery"; "brands a cancelled real user message as user" |
| `execution/compaction.test.ts` | 3 | `adam-runtime/src/lifecycles/compaction.rs` | 3 | ported |  |
| `execution/context.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `execution/continuation-conflict-step.test.ts` | 2 | `adam-session/tests/session_steps.rs` | 2 | ported | this branch: real-engine port; fixed collector cancel reason and propagation of forwarding failures |
| `execution/create-session-step.test.ts` | 9 | `adam-session/src/create_session_step.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "preserves task ownership without injecting progress-reporting instructions"; "defaults root sessions to the root input token budget"; "limits delegated subagent sessions to the inherited token budget"; "leaves delegated subagent sessions uncapped with uncapped inherited axes"; "caps configured child token limits at the inherited token budget"; +4 more |
| `execution/deliver-payloads.test.ts` | 4 | `adam-session/src/deliver_payloads.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "preserves messages and authored callback context in arrival order"; "omits blank messages after preserving adapter fields"; "preserves queued input responses and adapter fields"; "preserves task agent requests and authorization events across queued payloads" |
| `execution/durable-session-store.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `execution/durable-session-store.test.ts` | 3 | `adam-session/src/durable_session_store.rs` | 2 | partial | missing: "embeds the durable session and its workflow projections together" |
| `execution/dynamic-connections.test.ts` | 2 | `adam-connections/src/dynamic_connections.rs`, `adam-runtime/src/lifecycles/dynamic_connection_lifecycle.rs` | 0 | partial | no case maps by name; cited adam files hold 20 tests of their own. missing: "rehydrates the active session and turn before a resumed step"; "rehydrates only the session while between turns" |
| `execution/dynamic-workflow/program-step.scenario.test.ts` | 5 | `adam-workflow-program/tests/program_scenarios.rs` | 5 | ported |  |
| `execution/dynamic-workflow/program-step.test.ts` | 3 | `adam-workflow-program/src/schema.rs` | 1 | partial | missing: "exposes one restricted agent bridge and returns pending calls"; "returns JSON output after ordered continuation resolutions" |
| `execution/dynamic-workflow/schema.test.ts` | 2 | `adam-workflow-program/src/schema.rs` | 2 | ported |  |
| `execution/dynamic-workflow/workflow.test.ts` | 6 | `adam-workflow-program/tests/run_js_program.rs` | 6 | ported |  |
| `execution/effective-agent-config.test.ts` | 1 | `adam-session/src/effective_agent_config.rs` | 0 | missing | source ported, tests not |
| `execution/eve-workflow-attributes.test.ts` | 40 | `adam-session/src/eve_workflow_attributes.rs` | 40 | ported | PR #52 ported all 40 in the module's own tests (names differ slightly where eve repeats a title across `describe` blocks, e.g. `session_emits_the_channel_request_id_when_present`) |
| `execution/file-memory.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `execution/harness-tool-execution.integration.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/authorization.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/completion-step.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/import.integration.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/inbox.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/input.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/interrupt-step.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/prepare-step.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `execution/legacy-session/snapshot.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `execution/model-call-batching.test.ts` | 1 | `adam-session/src/model_call_batching.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "checkpoints a completed tool result instead of starting another model call with pending steering" |
| `execution/multi-agent-callback-routing.scenario.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/ndjson-stream.test.ts` | 6 | `adam-protocol/src/ndjson.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "parses newline-delimited JSON into values"; "emits a trailing line that is not newline-terminated at EOF"; "reassembles values split across chunk boundaries"; "maps parsed values before exposing them"; "forwards cancellation to a source that never reaches EOF"; +1 more |
| `execution/node-step.test.ts` | 10 | `adam-runtime/src/lifecycles/dynamic_model_lifecycle.rs`, `adam-runtime/src/lifecycles/session_lifecycles.rs`, `adam-session/src/node_step.rs` | 0 | partial | no case maps by name; cited adam files hold 14 tests of their own. missing: "adds the framework label start callback to provider-managed web search"; "does not add the framework label to an authored web_search override"; "keeps the compiled framework question tool client-side"; "lowers the compiled framework agent tool as a background tool"; "keeps an authored agent tool separate from self-delegation"; +5 more |
| `execution/reconcile-session-continuation-token.test.ts` | 3 | `adam-session/src/reconcile_session_continuation_token.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "returns the same session when no token write happened during the step"; "returns the same session when the live token matches the session token"; "re-stamps the session's continuation token when a handler called continuation.alias" |
| `execution/route-child-delivery.test.ts` | 8 | `adam-session/tests/tasks_parent_hitl_proxy_steps.rs` | 1 | partial | missing: "commits the task route before emitting and consumes the framework-only delivery"; "ignores stale requests coalesced with their task's terminal outcome"; "uses the parent's cancelled outcome when a late child reports success"; "drops an unowned task envelope before it can reach the parent model"; "proxies a task-owned agent authorization event through the parent channel"; +2 more |
| `execution/runtime-context.test.ts` | 20 | `adam-session/tests/runtime_context_eve_ports.rs`, `adam-session/src/runtime_context.rs`, `adam-session/src/channel_context.rs` | 20 | ported | all 20 cases ported by name. Porting found: `build_run_context` never classified the conversation (`eve.conversation` only when inherited), `set_channel_context` never stamped `eve.channelInstrumentation`, and a run's `channelMetadata` overwrote its own kind; all three now match eve |
| `execution/sandbox/abort-bound-session.test.ts` | 5 | `adam-context/tests/abort_bound_session.rs` | 4 | ported | this branch: 1:1 over the operations that take an abort token; the listener-accumulation case is unrepresentable (`CancelToken` registers no listeners) |
| `execution/sandbox/active-handles.test.ts` | 4 | `adam-sandbox/src/active_handles.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "shuts down every tracked handle and clears the registry"; "replaces the tracked handle when the same session is reopened"; "tracks the same session key on different backends separately"; "logs a failed shutdown and still shuts down the remaining handles" |
| `execution/sandbox/bash.test.ts` | 1 | `adam-tools/tests/provided_tools.rs` | 1 | ported | this branch: result contract pinned; the dev progress lines go through `tracing`, not captured |
| `execution/sandbox/bindings/docker-cli.test.ts` | 2 | `adam-sandbox-docker/src/daemon.rs` | 2 | ported | this branch: adam queries the daemon through bollard rather than `docker version`, so the Linux/Windows decision is ported as `is_linux_daemon_os` and enforced once per backend on the first `create`/`prewarm` |
| `execution/sandbox/bindings/docker-options.test.ts` | 3 | `adam-sandbox-docker/src/options.rs` | 3 | ported | this branch: `docker(DockerSandboxCreateOptions { image, env, pull_policy, network_policy })` resolves and hashes 1:1; the default image is the locally built `adam-sandbox-base:latest` (adam's counterpart of eve's published image), and `network_policy` takes the full policy (domain allow-lists are enforced through `adam-sandbox-egress`). The hash keys template images; live coverage in `backend.rs` (`honors_env_image_and_pull_policy_options`, `options_participate_in_the_template_tag`) |
| `execution/sandbox/bindings/docker.integration.test.ts` | 22 | `adam-sandbox-docker/src/backend.rs`, `adam-sandbox-docker/src/exec.rs` | 22 | ported | this branch: run against the real daemon (skips without one) instead of a fake CLI, asserting container state rather than argv. All 22: prewarm reuse (and marker touch)/build/seed-then-bootstrap/cleanup, unreachable daemon (`DockerDaemonUnavailableError`), missing template and unstartable template (`SandboxTemplateNotProvisionedError`), labels/tags (incl. the dev run id), restart/reattach, base-image create with base setup, the pid-recording `bash -lc` wrapper with cwd/env, in-container tree kill on `kill()` and on abort, sentinel missing-file read, binary round trip, `rm` flag mapping, deny-all/allow-all switching, deny-all after base setup, and both template-prune cases. Adapted: "rejects domain-level network policies with guidance toward the Vercel backend" becomes `enforces_a_domain_allow_list_through_the_egress_proxy`: adam enforces the allow-list through `adam-sandbox-egress` instead of rejecting it (`docs/sandbox.md`, decision 10) |
| `execution/sandbox/bindings/docker.scenario.test.ts` | 7 | `adam-sandbox-docker/tests/docker_scenario.rs` | 7 | ported | this branch: runs whenever a daemon and `adam-sandbox-base` are present (eve gates on `EVE_RUN_DOCKER_SANDBOX_SCENARIOS=1`). The missing-`docker`-executable case becomes an unreachable daemon (adam talks to the API, not the CLI); the network flip reads the default route from `/proc/net/route` because the base image has no `ip` |
| `execution/sandbox/bindings/docker.test.ts` | 2 | `adam-sandbox-docker/src/backend.rs` | 2 | ported | this branch: run against the real daemon (skips without one) instead of a fake CLI; asserts container state rather than argv |
| `execution/sandbox/bindings/eve-image.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/sandbox/bindings/just-bash-runtime.integration.test.ts` | 1 | `adam-sandbox-shell/tests/just_bash_scenario.rs` | 1 | ported | this branch: against adam's `shell` backend, the counterpart of eve's `just-bash` (`docs/sandbox.md`, decision 10) |
| `execution/sandbox/bindings/just-bash.integration.test.ts` | 2 | — | 0 | adapted | both cases cover installing the `just-bash` npm package on demand (install hint, `autoInstall`); adam's `shell` backend is compiled in, so there is nothing to install (`docs/sandbox.md`, decision 10; PARITY.md sandbox row) |
| `execution/sandbox/bindings/just-bash.scenario.test.ts` | 23 | `adam-sandbox-shell/tests/just_bash_scenario.rs` | 18 | partial | this branch: session surface, env, file API, capture/reconnect, templates and seed-before-bootstrap ported 1:1 against adam's `shell` backend (the `just-bash` counterpart, `docs/sandbox.md`). Not ported: the two custom-filesystem cases and the custom-command case (the shell backend takes no authored filesystem or command factories) and the template prune/touch cases (it keeps no template recency index) |
| `execution/sandbox/bindings/local-template-prune.test.ts` | 3 | `adam-sandbox/src/local_template_prune.rs` | 3 | ported | this branch |
| `execution/sandbox/bindings/local.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `execution/sandbox/bindings/microsandbox-lifecycle.test.ts` | 8 | — | 0 | adapted | adam does not carry over eve's microsandbox VM backend (`docs/sandbox.md` Backends, decision 10; PARITY.md sandbox row lists docker/microvm/shell/process); `adam-sandbox-microvm` is the local-VM tier and carries its own tests |
| `execution/sandbox/bindings/microsandbox-platform.test.ts` | 1 | — | 0 | adapted | adam does not carry over eve's microsandbox VM backend (`docs/sandbox.md` Backends, decision 10; PARITY.md sandbox row) |
| `execution/sandbox/bindings/microsandbox-runtime.test.ts` | 13 | — | 0 | adapted | adam does not carry over eve's microsandbox VM backend (`docs/sandbox.md` Backends, decision 10; PARITY.md sandbox row) |
| `execution/sandbox/bindings/microsandbox.scenario.test.ts` | 10 | — | 0 | adapted | adam does not carry over eve's microsandbox VM backend (`docs/sandbox.md` Backends, decision 10; PARITY.md sandbox row) |
| `execution/sandbox/bindings/microsandbox.test.ts` | 11 | — | 0 | adapted | adam does not carry over eve's microsandbox VM backend (`docs/sandbox.md` Backends, decision 10; PARITY.md sandbox row) |
| `execution/sandbox/bindings/vercel.test.ts` | 54 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `execution/sandbox/development-cleanup.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `execution/sandbox/development-prewarm.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `execution/sandbox/ensure.test.ts` | 16 | `adam-sandbox/src/ensure.rs`, `adam-sandbox/src/ensure_tests.rs`, `adam-session/src/sandbox_provider.rs` | 15 | ported | this branch: 15 ported in `ensure_tests.rs` against already-resolved inputs (eve's mocked prewarm collaborators are the `before_templated_create` / `on_template_missing` hooks). Fixed: templated creates never waited for an in-flight template prewarm (now `before_templated_create`, wired to the template prewarm lock), and a wrapped `SandboxTemplateNotProvisionedError` was not retried (now matched anywhere in the source chain). Not ported: "derives an inherited sandbox from the parent owner identity" (resolved in `build_ensure_input` over a compiled bundle) |
| `execution/sandbox/logging-session.test.ts` | 5 | `adam-sandbox/src/logging_session.rs` | 1 | partial | missing: "logs bootstrap commands and file operations without logging contents"; "redacts brokered credential values from network policy logs"; "wraps the original session when no logger is provided"; "truncates bootstrap failure stdout and stderr" |
| `execution/sandbox/multiplexed-command.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/sandbox/prewarm.scenario.test.ts` | 14 | `adam-runtime/src/sandbox_prewarm_tests.rs`, `adam-sandbox-prewarm-scenario/tests/prewarm_scenario.rs` | 14 | ported | the graph-level cases run against hand-built per-node sandboxes. The seven compiled-app cases (invocation-owned compiler directory, dev runtime snapshots, seed-only and bootstrap template keys across deploy roots, revalidation key not re-evaluated at prewarm, unseeded bootstrap stability across instruction changes, sandbox source when `revalidationKey` is omitted, authored override with a skill package) compile `adam-sandbox-prewarm-scenario`, a tiny linked test app, into temporary app roots with its linked manifest relocated onto each copy. What eve varies in `sandbox.ts` code (bootstrap command, `revalidationKey`) goes through the app's `control` seam; the source-hash change is a change to the copied `sandbox.rs` text. eve scopes its cross-root keys by `VERCEL_PROJECT_ID`; adam runs those cases on the bundled source `adam serve` prewarms, which is scoped independently of the app root |
| `execution/sandbox/prewarm.test.ts` | 3 | `adam-runtime/src/sandbox_prewarm_tests.rs` | 2 | partial | this branch: `adam-runtime::sandbox_prewarm` is the app-wide `prewarmAppSandboxes` pass over the compiled graph, run by `adam::serve` in the background at boot; stable dev-snapshot app root and warm-signature skip ported. The Vercel-prewarm error case (`it.each` docker/microsandbox) is adapted: adam has no Vercel deploy target |
| `execution/sandbox/session.test.ts` | 31 | `adam-sandbox/src/session_builder.rs`, `adam-sandbox/tests/sandbox_session.rs` | 31 | ported | claude/test-port-exec-sandbox: 1:1 over recording primitives. "No applier" is a no-op `set_network_policy` primitive (adam folds the applier into `InternalSandboxSession`); the non-integer/negative line cases run with the zero values a `u64` can carry |
| `execution/sandbox/truncate-output.test.ts` | 9 | `adam-sandbox-shell/src/truncate_output.rs` | 9 | ported |  |
| `execution/scheduled-launch-delivery.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/session-activity-projection.test.ts` | 11 | `adam-session/src/session_activity_projection.rs` | 11 | ported | this branch: new module (with `activity-events.ts`'s `projectActivityEvents`); the session event sink now submits every projected event to the session's activity observer, which adam never did |
| `execution/session-activity-renderer-step.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `execution/session-activity.test.ts` | 12 | `adam-session/src/session_activity.rs`, `adam-channel-slack/src/slack_channel_route_tests.rs` | 12 | ported | this branch: new `reduceActivityBatch` module; the `it.each` delivery-order case is one test over all three orders |
| `execution/session-callback-request.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `execution/session-inbox/inbox.integration.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/session-inbox/inbox.test.ts` | 20 | `adam-session/src/session/hook_tokens.rs`, `adam-session/src/tools/workflow/owner_inbox.rs`, `adam-session/tests/session_steps.rs` | 20 | ported | this branch: +9 on the real engine (observer/interrupt timing, 1500-message burst, several-before-read, failed reader, release/restore). Fixed: adam had no lifetime pump (the session loop now runs under `with_pump`; the pump reads only registered claims and re-reads the claimed set), reader failures were swallowed (now latched; `next`/`drain`/`has_pending` surface them), and `release()` dropped accepted-but-unpumped payloads (now commits `releaseSessionHooksStep` and sweeps every hook) |
| `execution/session-inbox/protocol.test.ts` | 2 | `adam-session/src/session_inbox/protocol.rs` | 2 | ported | this branch |
| `execution/session-inbox/release-step.test.ts` | 4 | `adam-session/tests/session_steps.rs` | 4 | ported | this branch: real-engine port (store fault injection) |
| `execution/session-inbox/resume.test.ts` | 5 | `adam-session/tests/session_steps.rs` | 5 | ported | this branch: real-engine port; metadata laziness reduces to the identity contract (adam's resume returns metadata inline); fixed the accepted-identity error message |
| `execution/session-limit-cancellation.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `execution/session-reset.integration.test.ts` | 1 | `adam-session/tests/session_runtime.rs` | 0 | partial | no case maps by name; cited adam files hold 11 tests of their own. missing: "releases a parked continuation token and initializes a fresh sandbox" |
| `execution/session-workflow-tool-run.test.ts` | 1 | `adam-session/src/child_session_runtime.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "settles the agent request once and treats workflow completion as an ordinary tool result" |
| `execution/session.test.ts` | 26 | `adam-session/src/session/create_tests.rs` | 26 | ported | claude/test-port-exec-sandbox. `model_reference` also carries the reasoning level, so model assertions compare the reference's model; `mint_subagent_continuation_token` takes a deterministic suffix |
| `execution/session/entry.integration.test.ts` | 25 | `adam-session/tests/session_runtime.rs`, `adam-session/tests/session_entry_integration.rs`, `adam-test-runtime/tests/session_entry.rs` | 20 | ported | 6 in `session_runtime.rs::entry_integration`, 4 in `session_entry_integration.rs` (fixed there: a losing continuation contender returned `{ output: null }` instead of `{ output: "" }`; the first turn step now tags the run with `$eve.title`). claude/test-port-workflow-tool-run: the 10 cases that need eve's full test runtime ported on `adam-test-runtime` (authored `session.started` / `session.completed` hooks with the in-memory sandbox, the stream flush window, the five interactive-authorization cases, both delegated-caller cases, the agent-declared task output schema, and the subagent run's `$eve.trigger`); fixed: an authorization callback landing after the park closed its turn continued with an empty turn id and no `turn.started` (eve opens the next turn with `emitTurnPreamble`). Not ported: `describe("deployment handoff")` (5; adam has no deployment handoff) |
| `execution/session/handoff-steps.test.ts` | 4 | — | 0 | adapted | eve's cross-deployment session handoff is intentionally absent: adam's per-run streams outlive their run (`adam-session/src/lib.rs`, PLAN decision 4) |
| `execution/session/handoff.test.ts` | 7 | — | 0 | adapted | eve's cross-deployment session handoff is intentionally absent: adam's per-run streams outlive their run (`adam-session/src/lib.rs`, PLAN decision 4). The inbox `release`/`restore` primitives it drives are ported and tested in `inbox.test.ts` |
| `execution/session/next-input.test.ts` | 30 | `adam-session/src/session/next_input.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `execution/session/state-compatibility.test.ts` | 9 | `adam-session/tests/state_compatibility.rs` | 1 | partial | this branch: "additive durable state" ported but `#[ignore]`d: adam-tasks `WorkflowToolRunOrigin`/`WorkflowToolRunAddress` and adam-protocol `ActivityWorkIdentityV1` drop additive fields. The 8 "handoff state inspection" cases test `isSessionStateIdleForHandoff` (no adam subject: no deployment handoff) |
| `execution/session/state-cursor.test.ts` | 2 | `adam-session/tests/session_steps.rs` | 2 | ported | this branch: real-engine port |
| `execution/session/task-settlement.integration.test.ts` | 2 | `adam-session/tests/task_settlement.rs` | 2 | ported | this branch: both `it.each` cases, one test per status (6), on a real owner run |
| `execution/session/timeout-control.test.ts` | 3 | `adam-session/tests/session_steps.rs` | 3 | ported | this branch: real-engine port |
| `execution/session/timeout-steps.test.ts` | 6 | `adam-session/tests/session_steps.rs` | 6 | ported | this branch: real-engine port; fixed swallowing of non-inactive signal/cancel failures |
| `execution/session/timeout-workflow.test.ts` | 1 | `adam-session/tests/session_steps.rs` | 1 | ported | this branch: real-engine port (virtual-time sleep) |
| `execution/session/turn-step.test.ts` | 54 | `adam-session/tests/session_turn_step.rs`, `adam-test-runtime/tests/session_turn_step_authored.rs`, `adam-session/src/terminal_session_event.rs`, `adam-session/src/effective_output_schema.rs` | 51 | partial | 24 of 32 `turnStep` `it`s run the real `run_session_step` with only the harness model call scripted (`TurnStepDependencies::harness_step`), plus 9 `routeProxiedDeliverStep` (`adam-subagents/src/proxied_deliver.rs`) and 3 `resolveEffectiveOutputSchema`. claude/test-port-subagents-2: `recordTaskInputRequestStep` (2) and `dispatchCoordinationStep` (4) in `adam-session/tests/session_turn_step_coordination.rs`, `runProxySubagentEventStep` (2) in `adam-subagents/src/event_proxy_step/tests.rs`, and "refreshes the system prompt from the current bundled deployment" through the new per-step bundle override (`TurnStepDependencies::bundle_override`, `test-seams` feature). `emitTerminalSessionFailureStep` (3) are the tests in `terminal_session_event.rs`. claude/test-port-turn-step-rest: resumed-session history before dynamic refresh, history-projection failure, selected dynamic subagent model, session-scoped dynamic tool refresh and auth resume (x6, one test per row) in `adam-test-runtime/tests/session_turn_step_authored.rs` over memory-compiled authored resolvers and memory (`adam_test_runtime::authored`), with eve's projector mock as `TurnStepDependencies::history_identity_stage`. missing (3): scheduled-fallback task stream, inherited task tool activity (needs a fetch seam), session trace boundary (adam's turn step has no `preparePreamble`/`instrumentChannelDelivery`) |
| `execution/session/turn.test.ts` | 13 | `adam-session/src/session/turn.rs`, `adam-session/tests/session_turn.rs` | 12 | ported | this branch: 12 rows on a real owner run via the `TurnStepDependencies::step_runner` seam (each `.each` row is its own fn). Not ported: "keeps a correction pumped during boundary admission attached to the next step" (microtask window that the engine does not have), "cancels an admitted workflow action…", "applies steering accepted during a blocking action…", "routes a task-owned answer to a descendant…", "retains task observability when a %s step races cancellation", the background-tasks `true` row |
| `execution/settle-cancelled-turn-step.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `execution/skills/instructions.test.ts` | 5 | `adam-runtime/src/skills.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "returns null when there are no skills"; "produces available skills menu listing all skills"; "formats skill line with the resolved skill root"; "always lists all skills in the menu regardless of activation state"; "never includes active skill markdown content" |
| `execution/submit-activity.test.ts` | 3 | `adam-subagents/src/submit_activity.rs` | 3 | ported |  |
| `execution/task-input-capability.test.ts` | 3 | `adam-session/src/task_input_capability.rs`, `adam-subagents/src/task_input_route.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "round-trips only an eve create-once session hook"; "does not mint a task-input capability for %s"; "rejects malformed task-input capabilities" |
| `execution/task-model-retry.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `execution/tasks/child/notify.test.ts` | 14 | `adam-session/tests/tasks_child_notify.rs` | 10 | partial | missing: "includes terminal output in the parent notification"; "reports cancellation without inventing output"; "uses the persisted child address after its continuation alias changes"; "propagates transient delivery failures so the durable step can retry" |
| `execution/tasks/parent/cancel-notification.integration.test.ts` | 1 | `adam-session/tests/tasks_cancel_notification.rs` | 1 | ported |  |
| `execution/tasks/parent/delegate.test.ts` | 2 | `adam-session/tests/tasks_parent_delegate.rs` | 2 | ported |  |
| `execution/tasks/parent/dispatch.test.ts` | 9 | `adam-session/tests/tasks_parent_dispatch.rs` | 9 | ported |  |
| `execution/tasks/parent/hitl-proxy-steps.test.ts` | 5 | `adam-session/tests/tasks_parent_hitl_proxy_steps.rs` | 4 | partial | missing: "records a narrowed remote response route for a claimed remote child" |
| `execution/tasks/parent/tool-execution.integration.test.ts` | 15 | `adam-session/tests/tasks_parent_tool_execution.rs` | 15 | ported |  |
| `execution/terminate-child-sessions-step.test.ts` | 10 | `adam-session/src/child_session_runtime.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "terminates running and parked local/self children"; "resets remote children and terminates local children"; "does not send current credentials to a legacy child's previous URL"; "uses fresh current credentials when a legacy child's URL still matches"; "resets a remote child with its creation-time credential resolver"; +5 more |
| `execution/tool-auth.integration.test.ts` | 23 | `adam-connections/tests/tool_auth_integration.rs` | 22 | ported | claude/test-port-exec-sandbox: through the real `create_tool_execute_with_auth` wrapper with the connections factory installed (park, resume, loop guard, eviction, localhost connector callback, bound approval responder vs ambient auth). "rejects no-provider token access at runtime" is unrepresentable (`ctx.get_token` takes a provider by type) |
| `execution/tools/connection-search-authorization.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `execution/tools/connection-search.test.ts` | 14 | `adam-tools/src/tools/connection_search.rs`, `adam-tools/src/tools/connection_search_tests.rs` | 11 | ported | this branch: 11 ported against a fake `ConnectionRegistryAccess`. The parked-callback-instance and both token-cache cases exercise registry-side authorization completion, which adam implements in `adam-harness/src/authorization.rs` and `adam-connections/src/scoped_authorization.rs` |
| `execution/tools/load-skill.test.ts` | 7 | `adam-tools/src/tools/load_skill.rs` | 2 | partial | missing: "loads an authored markdown skill from the active compiled bundle"; "opens the sandbox only when a loaded static skill's sibling file is read"; "loads an active dynamic skill from the sandbox instead of a same-named authored skill"; "surfaces dynamic skill names when the requested id is missing"; "redirects an installed connection mistakenly passed as a skill" |
| `execution/tools/subagent/accept-event-step.test.ts` | 5 | `adam-subagents/src/tools/accept_event_step.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "accepts an authorization event from the task's claimed child agent"; "accepts the owning workflow tool's event without an agent handle"; "accepts the first authorization event while the task child start is still reserved"; "rejects an authorization event from a child session not claimed by the task"; "rejects an authorization event once the task is terminal" |
| `execution/tools/subagent/emit-event-step.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `execution/tools/subagent/invoke-agent.test.ts` | 11 | `adam-session/src/tools/workflow/agent_delegate.rs`, `adam-session/src/workflow_errors.rs`, `adam-subagents/src/tools/invoke_agent.rs` +1 | 0 | partial | no case maps by name; cited adam files hold 7 tests of their own. missing: "rejects %s before creating hooks or dispatching work"; "requires a non-empty positional agent name"; "rejects a non-object output schema (%j)"; "stops waiting when the workflow body is cancelled"; "sends the invocation through the task owner after admission"; +6 more |
| `execution/tools/subagent/invoke-origin.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `execution/tools/subagent/invoke-preparation.test.ts` | 3 | `adam-subagents/src/tools/invoke_preparation.rs` | 3 | ported | this branch: fixed RECURSIVE_AGENT_ROOT_ONLY / SUBAGENT_UNAVAILABLE codes and messages |
| `execution/tools/subagent/invoke-step.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `execution/tools/subagent/invoke-step.test.ts` | 10 | `adam-subagents/src/tools/invoke_step.rs`, `adam-subagents/tests/workflow_agent_invocation.rs` | 0 | partial | no case maps by name; cited adam files hold 8 tests of their own. missing: "resumes an addressed agent through its owning task"; "reuses a continuation claim admitted before the workflow body starts"; "reuses one handle across blocking invocations with the same agentId"; "resolves task activity for $dispatchKind ($taskKind, observed=$observed)"; "uses an anonymous task's captured auth despite an authenticated receiving turn"; +5 more |
| `execution/tools/subagent/metadata.test.ts` | 4 | `adam-subagents/src/tools/metadata.rs` | 4 | ported | this branch |
| `execution/tools/subagent/start.test.ts` | 1 | `adam-subagents/src/tools/start.rs` | 1 | ported | this branch: both `%s` rows (local, remote) ported |
| `execution/tools/subagent/task-activity.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `execution/tools/subagent/task-agent-requests.test.ts` | 4 | `adam-session/src/child_session_runtime.rs`, `adam-subagents/src/tools/task_agent_requests.rs`, `adam-subagents/tests/workflow_agent_invocation.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "reuses the settlement step's flushed trace context during workflow replay"; "emits completion and acknowledges only after settlement"; "does not acknowledge a failed settlement"; "retains existing context when replaying a dispatch result without tracing state" |
| `execution/tools/subagent/task-cancel.test.ts` | 4 | `adam-subagents/src/tools/task_cancel.rs` | 4 | ported | this branch: background/waiting owners share one adam entry point (`cancel_agent_invocation_owner`) |
| `execution/tools/todo.test.ts` | 11 | `adam-tools/tests/todo_tool.rs` | 11 | ported | claude/test-port-exec-sandbox |
| `execution/tools/workflow/background.test.ts` | 3 | `adam-harness/src/coordination.rs` | 1 | partial | missing: "preserves agent identity on workflow-backed tools"; "rejects an input that cannot cross the run boundary, naming the tool" |
| `execution/tools/workflow/body.test.ts` | 2 | `adam-session/src/tools/workflow/agent_delegate.rs`, `adam-session/src/tools/workflow/body.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "defaults agent metadata to an empty registry for older workflow payloads"; "binds workflow-only methods to the run context" |
| `execution/tools/workflow/cancel.test.ts` | 6 | `adam-session/src/tools/workflow/cancel.rs` | 0 | missing | source ported, tests not |
| `execution/tools/workflow/owner-channels.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `execution/tools/workflow/owner-inbox.test.ts` | 5 | `adam-session/src/tools/workflow/owner_inbox.rs` | 1 | partial | missing: "preserves a forwarded child request id independently of its session route"; "uses child event coordinates for repeated forwarded requests"; "keeps a structured workflow failure as task failure data"; "keeps ordinary workflow-tool task failures as message strings" |
| `execution/tools/workflow/start.test.ts` | 2 | `adam-session/src/tools/workflow/start.rs` | 0 | missing | source ported, tests not |
| `execution/tools/workflow/step-execution.test.ts` | 6 | `adam-session/src/tools/workflow/step_auth.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "fails $capability misuse without retrying the step"; "does not exchange a consumed code again when the rest of the step retries"; "uses the captured requester instead of another ambient user and caches only within a step"; "resumes the exact provider callback and stops a freshly authorized token rejection"; "does not turn an ordinary step result into an authorization signal"; +1 more |
| `execution/tools/workflow/step.test.ts` | 2 | `adam-session/src/tools/workflow/step_auth.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "preserves native arguments and receivers for calls without workflow context"; "preserves the SDK step reference and bind metadata through serialization" |
| `execution/tools/workflow/workflow-owner-background.test.ts` | 15 | `adam-session/tests/workflow_owner_background.rs`, `adam-session/tests/tasks_background_owner_activity.rs` | 15 | ported | this branch: drives the real owner run (commands on the task inbox, messages on the owner channel, webhook-gated registered bodies). Fixed: the run's own authorization events were never acknowledged (the body waited until aborted); a pre-admission cancel ended the run instead of waiting for `ready`, and a cancel followed by `reject-dispatch` published a cancelled view; a duplicate `reject-dispatch` after admission failed running work; the outcome settled before persisted reports were delivered |
| `execution/tools/workflow/workflow-tool-run.integration.test.ts` | 16 | `adam-test-runtime/tests/workflow_tool_run.rs` | 15 | ported | claude/test-port-workflow-tool-run: on the new dev-only `adam-test-runtime` (eve's `createTestRuntime` plus workflow world: memory-compiled bundle, authored mock model, SQLite engine with a live worker, session runtime, subagent tier, tool registry); every `it.each` row is its own test (24 tests). Fixed: a cancelled turn never cancelled the blocking workflow tool run it waited on (`cancelDescendantTurnsStep`); `waitForTaskCommandOwner` delivered `ready` before the parent committed, so a fast-failing background task stalled the turn for 30s; a workflow body minted its sign-in challenge (random attempt id, provider I/O) outside a step, so a body that parked before the callback never matched it. Not ported: "fails workflow-context misuse in a step with actionable guidance" (a Rust step body receives only its JSON input; there is no serialized context to misuse) |
| `execution/tools/workflow/workflow.test.ts` | 7 | `adam-session/src/tools/workflow/mod.rs`, `adam-session/src/tools/workflow/workflow.rs` | 0 | missing | source ported, tests not |
| `execution/turn-cancellation.integration.test.ts` | 8 | `adam-session/tests/session_runtime.rs` | 0 | partial | no case maps by name; cited adam files hold 11 tests of their own. missing: "settles an abort-shaped memory recall error after explicit cancellation"; "keeps an abort-shaped memory recall error terminal while the turn signal is active"; "admits $turnPolicy deliveries without aborting ($turnCount turns)"; "cancels a turn mid-tool and accepts the next message normally"; "cancels a turn through the eve channel cancel route"; +3 more |
| `execution/web-fetch/dispatcher.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `execution/web-fetch/execute.test.ts` | 17 | `adam-tools/src/web_fetch/execute.rs`, `adam-tools/tests/web_fetch_execute.rs` | 17 | ported | this branch: 17/17 via the injected request function `execute_web_fetch_tool_with`; fixed: the Cloudflare-retry User-Agent was `adam`, eve sends its package name `eve` |
| `execution/web-fetch/request.test.ts` | 10 | `adam-tools/src/web_fetch/request.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "rejects HTTP and non-network URLs"; "rejects direct loopback, private, link-local, and address-translation targets"; "rejects localhost names before DNS resolution"; "rejects a hostname when any resolved address is private"; "resolves and validates addresses inside the socket lookup"; +5 more |
| `execution/workflow-callback-url.test.ts` | 15 | `adam-session/src/workflow_callback_url.rs` | 8 | partial | claude/test-port-exec-sandbox: the 8 cases with an adam subject. The named-mount join (`joinEveRoutePath`) landed in #86. The 7 Vercel production-URL and protection-bypass cases have no adam subject |
| `execution/workflow-errors.test.ts` | 2 | `adam-session/src/workflow_errors.rs` | 2 | ported |  |
| `execution/workflow-runtime.test.ts` | 45 | `adam-session/tests/workflow_runtime_eve_ports.rs`, `adam-session/src/workflow_runtime.rs`, `adam-protocol/src/stable_workflow_names.rs` | 29 | partial | 29 ported against a real in-memory engine (stub inbox owners, `ObservedStore` for resumes and faults, stub `workflowEntry`). Porting found: `createSession` ignored the dynamic subagent selection's and the bundled agent's `limits.sessionTimeoutMs`; fixed. Not ported (16): OTel start detachment (adam's `Engine::start` reads no ambient context), 2 handoff owner starts (handoff family absent), 2 `waitForCommandHookOwner` (no metadata-free owner lookup), 5 activity-collector cases (adam starts the collector inside the entry workflow), 6 trace-seed allocation cases (allocated in session init, not at ingress) |
| `execution/workflow-webhook-route.test.ts` | 5 | `adam-session/src/workflow_webhook_route.rs` | 3 | partial | missing: "materializes lazy server headers before Workflow serializes the request"; "lets unexpected failures surface" |

### eve/harness

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `harness/action-result-helpers.test.ts` | 4 | `adam-harness/src/action_result_helpers.rs` | 4 | ported | hand-checked: "rejects non-JSON-serializable successful action results" is unrepresentable (outputs are `JsonValue`, always serializable) |
| `harness/active-turn-id.test.ts` | 2 | `adam-harness/src/active_turn_id.rs` | 2 | ported |  |
| `harness/advertised-tools.test.ts` | 9 | `adam-harness/src/advertised_tools.rs` | 9 | ported |  |
| `harness/ai-sdk-approval-resume.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `harness/approval-candidates.test.ts` | 13 | `adam-harness/src/approval_candidates.rs` | 13 | ported |  |
| `harness/approval-delivery-coordinator.test.ts` | 9 | `adam-harness/src/approval_delivery_coordinator.rs` | 9 | ported |  |
| `harness/attachment-staging.integration.test.ts` | 25 | `adam-harness/src/tool_loop/tests/ported/attachment_staging_integration.rs` | 25 | ported | test-port-tool-loop-4: through the ambient context (mock `SandboxAccess` under `SANDBOX_KEY`, the adapter under `eve.channel`); the `getSandbox().readFile` round trip reads back through the bound access; found a parity bug: a plain `fetch_file` failure was appended verbatim to the model-visible note (fixed: only a channel-authored `adam_channel::attachment_error::EveAttachmentError` message is surfaced, anything else becomes "Attachment retrieval failed in the \"<kind>\" channel.") |
| `harness/attachment-staging.test.ts` | 14 | `adam-harness/src/attachment_staging.rs` | 13 | ported |  |
| `harness/authorization.test.ts` | 11 | `adam-harness/src/authorization.rs` | 10 | ported |  |
| `harness/cancelled-turn-emission.test.ts` | 2 | `adam-harness/src/cancelled_turn_emission.rs` | 2 | ported |  |
| `harness/compaction-prompt.test.ts` | 10 | `adam-harness/src/compaction_prompt.rs` | 10 | ported |  |
| `harness/compaction.test.ts` | 39 | `adam-harness/src/compaction.rs` | 39 | ported |  |
| `harness/coordination.test.ts` | 28 | `adam-harness/src/coordination.rs` | 26 | ported |  |
| `harness/current-messages.test.ts` | 11 | `adam-harness/src/current_messages.rs` | 11 | ported |  |
| `harness/emission.test.ts` | 31 | `adam-harness/src/emission.rs` | 31 | ported | this branch: "emits tool labels for provider-executed calls" ported; hand-checked: label projections are infallible `Fn -> String` and stream errors are typed `HarnessError`s, so the throwing-label and plain-object-throwable cases are unrepresentable |
| `harness/generation-steering.test.ts` | 3 | `adam-harness/src/generation_steering.rs` | 3 | ported |  |
| `harness/hitl/approval-prompt.test.ts` | 3 | `adam-harness/src/hitl/approval_prompt.rs` | 3 | ported |  |
| `harness/inline-tool-authorization.test.ts` | 3 | `adam-harness/src/inline_tool_authorization.rs` | 3 | ported |  |
| `harness/input-extraction.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `harness/input-extraction.test.ts` | 11 | `adam-harness/src/input_extraction.rs` | 11 | ported |  |
| `harness/input-request-class.test.ts` | 6 | `adam-harness/src/input_request_class.rs` | 6 | ported |  |
| `harness/input-requests.test.ts` | 36 | `adam-harness/src/input_requests.rs` | 35 | ported | this branch: the three `createRuntimeToolCallActionFromToolCall` cases ported in `adam-harness/src/tool_call_action.rs`; "omits undefined properties" is unrepresentable; missing: "approval survives the authorization park so an auth+approval tool is not approved twice" |
| `harness/messages.test.ts` | 32 | `adam-harness/src/input_extraction.rs`, `adam-harness/src/messages.rs` | 31 | ported |  |
| `harness/model-call-error.test.ts` | 38 | `adam-harness/src/model_call_error.rs` | 35 | ported |  |
| `harness/ordered-stream-emitter.test.ts` | 8 | `adam-harness/src/ordered_stream_emitter.rs` | 8 | ported |  |
| `harness/pending-input-batches.test.ts` | 6 | `adam-harness/src/pending_input_batches.rs` | 6 | ported | this branch: "rejects an unknown request kind" ported; fixed a parity bug (the typed decode silently dropped a batch with an unknown kind) |
| `harness/prompt-cache-accounting.test.ts` | 10 | `adam-model/tests/prompt_cache_accounting.rs` | 10 | ported | benchmark-trace replay through the prefix-cache simulator; eve's per-trace `describe` loop becomes one test per (trace, case), 16 test functions for the 10 authored cases |
| `harness/prompt-cache.test.ts` | 30 | `adam-model/src/prompt_cache.rs` | 30 | ported | this branch: all 30 cases in `adam-model/src/prompt_cache.rs`; the no-mutation/frozen cases assert ownership-level equivalents |
| `harness/provider-safety.test.ts` | 7 | `adam-harness/src/provider_safety.rs` | 7 | ported |  |
| `harness/provider-tool-history.test.ts` | 4 | `adam-harness/src/provider_tool_history.rs` | 4 | ported |  |
| `harness/provider-tools.test.ts` | 17 | `adam-harness/src/provider_tools.rs` | 16 | ported |  |
| `harness/proxy-input-requests.test.ts` | 16 | `adam-harness/src/proxy_input_requests.rs` | 16 | ported |  |
| `harness/request-envelope.test.ts` | 4 | `adam-harness/src/request_envelope.rs` | 4 | ported | hand-checked: "resolves lazy and asynchronous JSON schemas" is unrepresentable (adam tool schemas are plain JSON objects) |
| `harness/semantic-errors/semantic-errors.test.ts` | 13 | `adam-harness/src/semantic_errors/mod.rs`, `adam-harness/src/semantic_errors/rule.rs` | 13 | ported | hand-checked: the four unmatched titles are `classifies_every_cataloged_error_shape`, `splits_what_happened_from_what_to_do`, `returns_none_for_unrecognized_errors`, `carries_the_rules_recovery_judgment_so_classifiers_need_no_second_registry` |
| `harness/session-limit-continuation.test.ts` | 10 | `adam-harness/src/session_limit_continuation.rs` | 10 | ported |  |
| `harness/session-usage-limits.test.ts` | 4 | `adam-harness/src/session_usage_limits.rs` | 4 | ported |  |
| `harness/stale-input-responses.test.ts` | 9 | `adam-harness/src/stale_input_responses.rs` | 9 | ported |  |
| `harness/step-hooks.test.ts` | 1 | `adam-harness/src/step_hooks.rs`, `adam-harness/src/tool_loop/tests/ported.rs` | 1 | ported | this branch: adam has no separate prepareStep/onStepStart hooks; ported as step.started carrying the model id and coordinates before the model call |
| `harness/tool-input-validation.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `harness/tool-interrupts.test.ts` | 10 | `adam-harness/src/tool_interrupts.rs` | 9 | ported |  |
| `harness/tool-loop-cancellation.integration.test.ts` | 3 | `adam-harness/src/tool_loop/tests/ported.rs` | 3 | ported | a hanging stream model cancels the turn token mid-stream; the tool case observes the forwarded `ToolExecuteOptions::abort` |
| `harness/tool-loop-compaction-accounting.test.ts` | 9 | `adam-harness/src/tool_loop/tests/ported/compaction_accounting.rs` | 9 | ported | summarizer and turn calls share one scripted model, told apart by the compaction system prompt. test-port-tool-loop-4: "propagates a compaction callback failure" (`OnCompactionFn` now returns `HarnessResult`, as eve lets the callback throw; adam-runtime/adam-session callers wrap in `Ok`) |
| `harness/tool-loop-content-filter.integration.test.ts` | 2 | `adam-harness/src/tool_loop/tests/ported.rs` | 2 | ported | this branch: both cases (streamed park and non-streaming rejection), each over the empty and partial text |
| `harness/tool-loop-generate-approval-resume.integration.test.ts` | 8 | `adam-harness/src/tool_loop/tests/ported/approval_resume.rs`, `adam-runtime/src/lifecycles/dynamic_tool_approval_resume_tests.rs` | 8 | ported | all 10 of eve's test blocks (it.each expanded). test-port-tool-loop-4: "keeps a migrated step callback binding through $label approval" (direct and response-authorized) and "does not resolve removed dynamic tools when an approval is cancelled" run in adam-runtime against the real `dispatch_dynamic_tool_event`/`prepare_persisted_step_dynamic_tool_metadata` with old source-offset metadata |
| `harness/tool-loop-request-envelope.integration.test.ts` | 3 | `adam-harness/src/tool_loop/tests/ported.rs` | 3 | ported | two scripted models resolved by reference id (`task`/`summary`) |
| `harness/tool-loop-steering.integration.test.ts` | 6 | `adam-harness/src/tool_loop/tests/ported/steering.rs` | 6 | ported | this branch: all six (it.each expanded to 9 test fns) on a stream-driven model; found parity bugs: steering never woke a stalled provider stream or the retry backoff (fixed: `GenerationSteering::watch_steering` raced against the model call and backoff, and the stream loop races the call signal), and local tool execution never protected the generation from steering (fixed: effective tools wrap `execute`/`on_input_available` with `protect_tool_execution`) |
| `harness/tool-loop-stream-retry.integration.test.ts` | 2 | `adam-harness/src/tool_loop/tests/ported.rs` | 2 | ported | found a parity bug: mid-stream provider errors lost their `overloaded_error` type, so overloaded streams were never retried in-step (fixed: `ModelStreamPart::Error::error_type`, Anthropic `error` SSE event) |
| `harness/tool-loop.test.ts` | 226 | `adam-harness/src/action_result_helpers.rs`, `adam-harness/src/advertised_tools.rs`, `adam-harness/src/compaction.rs` +9 | 206 | ported | previous branch: 45 cases in `adam-harness/src/tool_loop/tests/ported.rs`; test-port-tool-loop-2: +65 more there (appendMissingToolResultMessages 3, boundary event failures 7, context routing 27, approval multi-batch/follow-up 6, deferred input behind approvals + ask_question 8, gateway attribution 5, prompt caching 7, attachment staging 2); found a parity bug: gateway attribution never sent `http-referer` (fixed via `ToolLoopHarnessConfig::deployment_host`). Adapted assertions (adam runs the approved call before the model call, so the approval-response prompt also carries the tool result): "consumes text approval shortcuts", "resolves text approve/cancel before replaying a deferred task message". test-port-tool-loop-3: +21 in `adam-harness/src/tool_loop/tests/ported/` (unsupported-provider-tool recovery 6 and empty-response delivery/NoOutputGenerated 6 in `recovery.rs`, provider web_search 3 in `provider_search.rs` with two adapted assertions since adam's stream keeps the provider marker, dynamic model selection 6 in `dynamic_model.rs` with the live instance resolved through `resolve_model`). test-port-tool-loop-4: +13 in `adam-harness/src/tool_loop/tests/ported/` (tool execution error logging 4 in `logging.rs` via a thread-local tracing subscriber, found a parity bug: failed tool executions and provider stream errors were never logged, fixed as eve's "tool execution failed"/"tool-loop stream error" with the config-failure skip; manual/authored compaction 7 in `manual_compaction.rs` on the real summarizer, two adapted assertions where eve mocks `compactMessages`; runtime context 2 in `runtime_context.rs` at the `HarnessInstrumentation` seam, the `eve.*` key merge itself lives in adam-instrumentation-runtime). channel-attachment-errors: +8 in `adam-harness/src/tool_loop/tests/ported/` ("continues the normal turn flow when runtime context throws" in `runtime_context.rs`: `HarnessInstrumentation::resolve_runtime_context` is now fallible and a failure is logged and the call runs without runtime context; the `eve.*` keys eve still sends come from adam-instrumentation-runtime's warning-only provider loop; retained compaction on a failed next call, reannounced context after clear/manual/automatic compaction, and ephemeral client context kept out of compaction in `compaction_context.rs` on the real summarizer with a one-message recent window, the reannounce harness built without an event handler as in eve; the open-turn steering case in `open_turn.rs`; three stream-ordering cases in `stream_ordering.rs`, the tool declared without `execute` as eve declares it on the session agent). test-port-tool-loop-telemetry: +27. The 17 "turn trace propagation" and "telemetry metadata" titles (20 test fns, the capture-decision `it.each` expanded) in `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs`, driving the real `ToolLoopHarness` on `MockModel` under a real `InstrumentationStepScope`/`HarnessStepInstrumentation` bound as adam-session binds it, with a real SDK tracer provider; adapted: eve's AI SDK telemetry `integrations` list (hook bridge + `getRegisteredTelemetryIntegrations`) has no adam counterpart, so those assertions check the capture decisions they encode (`recordInputs`/`recordOutputs`, the bound hooks' `captures*`, `sanitizeEveOtelErrors` as the step not recording both directions), and "keeps compaction telemetry metadata-only on a rejected trace" asserts the step telemetry the summarizer runs under. "emits action.result before message events when a resumed tool-result lands ahead of the LLM call" in `approval_resume.rs`, driven through adam's real approval resume (which streams the approved result ahead of the model call as the AI SDK does): no extra `actions.requested`, the earlier failure came from scripting a provider-executed stream result. "keeps declared subagent tools visible in delegated sessions" and "publishes declared subagent calls from nested sessions" in `subagents.rs`; found a parity bug: a workflow tool call went on the wire as kind `workflow-tool-call` where eve emits a plain `tool-call` whose workflow marker never leaves the process (fixed: `RuntimeActionRequest::WorkflowToolCall` serializes as `tool-call`, the older kind still deserializes; Linear labels it by tool name). "registers atomic background tool calls before AI SDK execution" in `background.rs` (the executor under `BACKGROUND_TOOL_EXECUTOR_KEY` sees both calls of the model call). "does not park dynamic background subagent calls on the turn" in `adam-runtime/src/lifecycles/dynamic_subagent_lifecycle.rs` (a resolver-dispatched selection lowered as the execution tier lowers it). "normalizes an unmarked provider call without assistant text" in `adam-harness/src/provider_tool_history.rs` at the normalizer (adam's stream always carries the provider marker). "forwards the agent reasoning effort to the model call", "preserves turn ids across recreated harness instances during tool continuation" (request id adapted to adam's `approval_<callId>`), "emits result.completed when a run output schema is requested" in `model_call_options.rs`. About 70 titles still have no same-named adam test (the heuristic credits many through loosely matching unit tests in other `adam-harness` modules); they were not re-audited on this branch.
| `harness/tool-model-output.test.ts` | 8 | `adam-harness/src/coordination.rs`, `adam-harness/src/tool_model_output.rs` | 8 | ported | hand-checked: "normalizes top-level undefined to null" is `normalizes_an_absent_output_to_null` |
| `harness/tools.test.ts` | 37 | `adam-harness/src/coordination.rs`, `adam-harness/src/tools.rs` | 35 | ported |  |
| `harness/turn-cancellation.test.ts` | 11 | `adam-harness/src/turn_cancellation.rs` | 11 | ported | hand-checked: cause cycles cannot be built from owned `Arc` chains, and `CancelToken` carries no reason, so "rethrows as-is"/"normalizes" are `normalizes_an_aborted_signal_to_the_canonical_error` |
| `harness/turn-tag-state.test.ts` | 16 | `adam-harness/src/turn_tag_state.rs` | 16 | ported |  |
| `harness/workflow-stream-error.test.ts` | 9 | `adam-harness/src/workflow_stream_error.rs` | 9 | ported | hand-checked: "returns null for non-error inputs" is unrepresentable (the extractor takes `&HarnessError`) |
| `harness/workflow-tool-run-registry.test.ts` | 11 | `adam-harness/tests/workflow_tool_run_registry.rs` | 11 | ported | this branch: against the shared registry in `adam-tasks`; the VM-restore and frozen-container cases assert the serialized round trip (Rust has no shared mutable containers); found a parity bug: retained dispatch auth missing `initiator` was accepted (fixed: both `current` and `initiator` are required, as eve's `isSessionAuthContext(undefined)` is false) |
| `harness/workflow-tool-run-tasks.test.ts` | 19 | `adam-harness/tests/workflow_tool_run_tasks.rs` | 19 | ported | this branch: against the shared registry in `adam-tasks`, including `deriveTaskId` |
| `harness/workflow-tool-runs.test.ts` | 6 | `adam-tasks/tests/workflow_tool_runs.rs` | 6 | ported |  |

### eve/instrumentation

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `instrumentation/ai-sdk-hook-bridge.test.ts` | 21 | `adam-instrumentation-runtime/src/native_events.rs` | 0 | adapted | this branch: eve bridges AI SDK telemetry callbacks (`onStart`/`onFinish`, repeated terminal callbacks, the SDK's context runner) into lifecycle events; adam has no AI SDK and publishes `step.attempt.*`/`model.call.*` from its own step stream events in `native_events.rs` (`publish_attempt_start`, `publish_model_call_completed`/`failed`), so the callback-level cases have nothing to drive |
| `instrumentation/ai-sdk-telemetry.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `instrumentation/channel-delivery.test.ts` | 4 | `adam-instrumentation/src/channel_delivery_eve_ports.rs` | 4 | ported | this branch: all 4 cases ported by name over `start_channel_deliveries`/`settle_channel_deliveries` (adam's channel-agnostic split of `instrumentChannelDelivery`) |
| `instrumentation/content-policy.test.ts` | 5 | `adam-instrumentation/src/content_eve_ports.rs` | 5 | ported | this branch: all 5 cases ported by name over eve's wire JSON |
| `instrumentation/content.test.ts` | 5 | `adam-instrumentation/src/content_eve_ports.rs` | 5 | ported | this branch: all 5 cases ported by name over eve's wire JSON |
| `instrumentation/eve-channel-audience-production.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `instrumentation/lifecycle.test.ts` | 43 | `adam-instrumentation/src/lifecycle_eve_ports.rs` | 42 | ported | this branch: 42 cases ported by name over eve's wire JSON (`Object.isFrozen` checks become owned per-handler events; fake timers are tokio's paused clock). Not portable: "runs serial cleanup before rethrowing an unexpected parallel rejection" (a provider whose `events` getter throws). Porting found: a turn's cleanup released the state of an action an admitted background task still owned, and a panicking handler unwound through the dispatcher instead of being isolated |
| `instrumentation/native-events-background-tasks.test.ts` | 2 | `adam-instrumentation-runtime/tests/background_task_settlement.rs` | 2 | ported |  |
| `instrumentation/native-events.test.ts` | 8 | `adam-instrumentation-runtime/tests/native_events_eve_ports.rs` | 8 | ported | this branch: all 8 cases ported by name (the `it.each` over turn outcomes folded into one loop). Porting found: a settled channel delivery always published `channel.delivery.completed`, whatever its outcome |
| `instrumentation/parent-lineage.test.ts` | 4 | `adam-instrumentation/src/lineage_principal_eve_ports.rs` | 4 | ported | this branch: all 4 cases ported by name |
| `instrumentation/prepare-trace-context.test.ts` | 3 | `adam-instrumentation-runtime/src/prepare_trace_context.rs` | 3 | ported | this branch: all 3 cases ported by name |
| `instrumentation/principal-summary.test.ts` | 5 | `adam-instrumentation/src/lineage_principal_eve_ports.rs` | 5 | ported | this branch: all 5 cases ported by name |
| `instrumentation/providers-local.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `instrumentation/providers-otel-policy.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `instrumentation/providers-production.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `instrumentation/providers.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `instrumentation/providers.test.ts` | 18 | `adam-instrumentation-runtime/src/installer.rs` | 0 | adapted | this branch: eve registers providers at run time into a `globalThis` slot registry with async `setup` contexts, Vercel/Agent Runs seeding and later-file disables; adam links `instrumentation/<n>.rs` exports at compile time and `boot_instrumentation` composes them once, so the registry cases have no counterpart |
| `instrumentation/runtime-context.test.ts` | 12 | `adam-instrumentation-runtime/src/runtime_context_eve_ports.rs` | 12 | ported | this branch: all 12 cases ported by name. Porting found: resolvers only received agent/session/turn ids; they now receive eve's channel kind and metadata, session auth, turn sequence, step index and (content-gated) model input |
| `instrumentation/runtime.test.ts` | 33 | `adam-instrumentation-runtime/tests/runtime_eve_ports.rs` | 32 | ported | 32 cases ported by name (`it.each` rows folded into loops); the global-slot cases share one lock. The 2 malformed durable decision/assertion cases load a saved context whose seed carries the malformed value: a malformed `decision` reads as drop and a malformed `forwardedTracePolicy` as the fail-closed assertion, instead of failing the context load. Not portable: "retains content after a local subagent adapter refresh" (`setChannelContext` is outside this crate's dependencies); the AI SDK integrations half of the span-tree case is dropped. Porting found: provider trace policies saw only agent/audience/environment, not eve's full `TraceCaptureContext` (channel, mode, `principalType`), and a malformed durable seed decision failed the whole context load |
| `instrumentation/session-context.test.ts` | 4 | `adam-instrumentation-runtime/src/session_context.rs` | 3 | partial | this branch: 3 cases ported in `session_context.rs` `eve_ports`. missing: "resolves legacy sessions consistently in development" (stubs `EVE_DEV`, a process-env read a parallel test cannot set safely) |
| `instrumentation/session-init.test.ts` | 1 | `adam-instrumentation-runtime/tests/session_init_eve_ports.rs` | 1 | ported | this branch: ported by name; it sets `EVE_DEV`, so it runs alone in its own test binary. Porting found: `TraceCaptureContext` lacked `principalType` (and channel, mode) |
| `instrumentation/state.test.ts` | 12 | `adam-instrumentation/src/state_eve_ports.rs` | 10 | partial | this branch: 9 cases ported by name; "rejects values that cannot survive serialization" is a type error (slots hold `serde_json::Value`). missing: the 2 `preserveSerialized*` cases cover `shared/serialized-observability-state.ts`, which adam implements in `adam-session`. Porting found: durable action state wrote `task_id` instead of eve's `taskId` and could not read eve's previous scope-only record |

### eve/internal

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `internal/agent-workspace.integration.test.ts` | 19 | `adam-discover/src/project_context.rs`, `adam-discover/tests/agent_workspace_integration.rs` | 19 | ported | this branch: 19/19 on real temp-dir trees with eve's module grammar |
| `internal/aisdk-provider-contract.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/application/build-profile.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/application/compiled-artifacts.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `internal/application/import-specifier.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `internal/application/optional-package-install.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `internal/application/output-publication.integration.test.ts` | 9 | — | 0 | missing | no adam module cites this source |
| `internal/application/package.integration.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `internal/application/package.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/application/paths.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/application/paths.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/attachments/data.test.ts` | 23 | `adam-harness/src/attachment_data_tests.rs`, `adam-channel/src/upload_policy_data_tests.rs` | 23 | ported | this branch: `fileDataToBytes` half in adam-harness, `getKnownByteLength` half in adam-channel; eve's untyped `42`/`null`/`{}` inputs map onto `FileData::Tagged(Reference)` |
| `internal/attachments/errors.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/attachments/refs.test.ts` | 18 | `adam-protocol/src/attachments.rs`, `adam-protocol/tests/attachment_refs.rs` | 18 | ported | this branch: 18/18; the encode-side non-integer/negative/non-finite size cases and the string/non-URL `isAttachmentRefUrl` cases are unrepresentable (`Option<u64>`, `&Url`) and assert the wire-side rejection / nearest typed input |
| `internal/attachments/sandbox-refs.test.ts` | 18 | `adam-protocol/src/attachments.rs`, `adam-protocol/tests/sandbox_refs.rs` | 18 | ported | this branch: 18/18; negative / fractional sizes (`u64`) assert the decode-side rejection; string and non-URL predicate inputs are typed out |
| `internal/authored-definition/connection.test.ts` | 60 | `adam-compiler/tests/authored_definition.rs`, `adam-connections/src/validate_authorization.rs` | 60 | ported | this branch: 50 cases through `compile_connection_definition` and the auth validator; 10 type-enforced cases (non-boolean/non-string/non-function values, unknown keys) adapted and listed in the test module doc |
| `internal/authored-definition/core.test.ts` | 27 | `adam-macros/src/authored_definition_tests.rs`, `adam-definitions/src/agent.rs`, `adam-discover/src/lowering.rs` | 27 | ported | this branch: `agent!` expansion checks, `AgentDefinition::validate` and the discover instructions/schedule normalizers; fixed: zero/non-finite limits and a blank workflow world were accepted, and the removed `experimental.tasks` flag was still authorable |
| `internal/authored-definition/memory.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `internal/authored-definition/openapi-connection.test.ts` | 13 | — | 0 | missing | no adam module cites this source |
| `internal/authored-definition/schema-backed.test.ts` | 21 | `adam-compiler/tests/authored_definition.rs`, `adam-macros/src/authored_definition_tests.rs` | 21 | ported | this branch: 19 cases through `compile_tool_entry` and `#[adam::tool]`/`dynamic!` expansion; 2 type-enforced cases (malformed labels, non-function `toModelOutput`) adapted |
| `internal/authored-module-conditions.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `internal/authored-module-loader.scenario.test.ts` | 31 | `adam-compiler/tests/authored_definition.rs` | 31 | adapted | this branch: 4 compile-time analogues ported (background executor rejected, workflow tool handling, dynamic callback stamping, module initialization failure); 27 esbuild/npm/tsconfig/`"use workflow"` cases have no counterpart (adam links authored crates) and are listed in the test module doc |
| `internal/authored-package-boundary.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `internal/authored-package-tsconfig-paths.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/authored-relative-extension-resolver.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/bundler/extension-scope-plugin.integration.test.ts` | 4 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/bundler/extension-scope-plugin.test.ts` | 12 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/bundler/nitro-rolldown.integration.test.ts` | 4 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/classify-model-routing.test.ts` | 5 | `adam-setup/src/flows/model.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "classifies a bare string id as gateway-routed"; "classifies a gateway() instance as gateway-routed"; "classifies a direct provider instance as external"; "records the byok provider when providerOptions.gateway.byok is present"; "does NOT flip to external for non-byok providerOptions on a string id" |
| `internal/compiled-manifest-fingerprint.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/dev-boot-progress.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/gateway.test.ts` | 5 | `adam-model/src/providers/gateway.rs` | 5 | ported | this branch: endpoints and user-agent in `adam-model/src/providers/gateway.rs`; the `resolveProviderHeaders` cases in `adam-harness/src/tool_loop/tests/ported.rs`; fixed a parity bug (`USER_AGENT` was `adam/<v>`, eve sends `eve/<v>`) |
| `internal/helpers/gray-matter.test.ts` | 4 | `adam-discover/src/frontmatter.rs` | 1 | partial | missing: "rejects a JavaScript frontmatter fence by default without evaluating it"; "evaluates a JavaScript fence only when allowCodeEngines is opted in"; "detects a leading frontmatter delimiter" |
| `internal/helpers/markdown.test.ts` | 18 | `adam-discover/src/lowering.rs` | 5 | partial | missing: "lowers instructions markdown into the same shape as a module-authored instructions definition"; "ignores unmodeled skill frontmatter"; "silently ignores authored name fields in flat skill markdown frontmatter"; "treats unknown skill frontmatter as a no-op"; "accepts skill markdown that derives identity entirely from the filesystem"; +8 more |
| `internal/instrumentation-layout.integration.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `internal/instrumentation.test.ts` | 10 | `adam-channel/src/instrumentation.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "accepts framework kinds and path-derived channel kinds"; "rejects the unknown fallback and unregistered kinds"; "passes through valid kinds"; "falls back to unknown for missing or unrecognized kinds"; "returns the record a projector produced"; +5 more |
| `internal/invocation/mcp-agent-channel.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `internal/invocation/workflow-execution.test.ts` | 21 | — | 0 | missing | feature gap: eve's `WorkflowAgentInvocationExecution` (+ `metadata.ts`) has no adam port; `adam-channel-mcp/src/invocation.rs` is a minimal reconstruction because channel crates may not reach the session tier |
| `internal/logging.test.ts` | 20 | `adam-tracing/src/logging.rs`, `adam-tracing/src/logging_eve_tests.rs` | 20 | ported | eve's `internal/logging.ts` ported (`create_logger`, `log_error`, `format_error`, `record_error_on_span`, `EVE_LOG_LEVEL`, record subscriber); the console is a swappable sink defaulting to `tracing`. All 20 cases ported by name |
| `internal/mcp/http-security.test.ts` | 5 | `adam-channel-mcp/src/http_security.rs`, `adam-connections/src/mcp/http_security.rs` | 5 | ported | this branch: "allows cross-origin OAuth metadata discovery while retaining base guards", "allows plain HTTP only on loopback" |
| `internal/mcp/protected-resource.test.ts` | 2 | `adam-channel-mcp/src/protected_resource.rs`, `adam-connections/src/mcp/protected_resource.rs` | 2 | ported | this branch: `builds_rfc_9728_metadata`, `challenges_with_the_metadata_url` |
| `internal/mcp/streamable-http-server.test.ts` | 16 | `adam-channel-mcp/src/streamable_http_server.rs`, `adam-channel-mcp/src/streamable_http_server_tests.rs` | 16 | ported | this branch: generic `define_mcp_tool` / `create_mcp_streamable_http_server` layer; the four-tool agent server is built on it. The echo tool's zod schema is the equivalent JSON Schema (validated with `jsonschema`) |
| `internal/model-auth/available-models.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/model-auth/development-broker-session.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `internal/model-auth/development-broker.integration.test.ts` | 10 | `adam-model/tests/model_auth_development_broker.rs`, `adam-model/src/model_auth/broker_server.rs` | 9 | ported | this branch. missing: "evaluates through the Gateway connection selected by /login" (adam has no Gateway evaluation-model endpoint client) |
| `internal/model-auth/providers.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/model-auth/store.test.ts` | 4 | `adam-model/src/model_auth/store.rs` | 4 | ported | |
| `internal/model-auth/transport.test.ts` | 6 | `adam-model/src/model_auth/api_key.rs`, `adam-model/tests/model_auth_development_broker.rs` | 6 | ported | hand-checked: "injects %s credentials only into request headers" is `uses_host_owned_keys_only_in_provider_headers` |
| `internal/model-auth/vercel-cli.test.ts` | 4 | `adam-model/src/model_auth/vercel_cli.rs` | 4 | ported | keychain reads go through an injected reader (adam-setup supplies the OS keychain) |
| `internal/model-auth/vercel-team.test.ts` | 4 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/model-auth/vercel.test.ts` | 6 | `adam-model/src/model_auth/vercel.rs` | 6 | ported | |
| `internal/model-catalog.test.ts` | 7 | `adam-compiler/src/model_catalog.rs` | 7 | ported |  |
| `internal/nitro/dev-client-address.test.ts` | 7 | `adam-runtime/src/local_dev_capability.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "round-trips a stamped address through signature verification"; "strips forged public copies before stamping"; "stamps Node request headers used by WebSocket upgrades"; "drops the metadata entirely when no secret or address is available"; "rejects a tampered address or signature"; +2 more |
| `internal/nitro/dev-generation-artifacts.scenario.test.ts` | 12 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/dev-runtime-artifacts.integration.test.ts` | 22 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/development-generation.test.ts` | 5 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/application-route-registry.test.ts` | 2 | `adam-host/src/dispatch.rs`, `adam-host/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/artifacts-config.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/authored-runtime-artifacts.scenario.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/authored-workflow-scope.scenario.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/build-application.scenario.test.ts` | 12 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/build-extension.integration.test.ts` | 6 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/build-extension.scenario.test.ts` | 15 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/build-vercel-agent-summary.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/channel-routes.test.ts` | 3 | `adam-host/src/cors.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "wraps CORS-enabled HTTP routes and registers preflight handlers"; "registers one preflight handler per CORS-enabled path"; "registers websocket routes with the websocket dispatcher" |
| `internal/nitro/host/compiled-sandbox-backend-prune-plugin.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/configure-nitro-routes.test.ts` | 13 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/copy-host-middleware.integration.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/create-application-nitro.scenario.test.ts` | 21 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/create-application-nitro.test.ts` | 4 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/cron-handler-route.test.ts` | 5 | `adam-host/src/cron.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "returns a route under the eve protocol prefix with a random base64url suffix"; "emits a unique route on every call"; "replaces the Vercel preset's default cron handler route"; "populates the route even when the preset has not initialized one yet"; "is a no-op when the Vercel preset is not in use" |
| `internal/nitro/host/dev-authored-rebuild-coordinator.test.ts` | 4 | `adam-host/src/dev_routes.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/dev-authored-source-watcher.scenario.test.ts` | 12 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/dev-environment-watcher.integration.test.ts` | 7 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/dev-host-fingerprint.integration.test.ts` | 9 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/dev-runner.scenario.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/dev-server-state.integration.test.ts` | 4 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/dev-watcher-log.test.ts` | 7 | `adam-tui/src/dev_watcher_log.rs` | 7 | ported | `parse_dev_rebuild_log_line` and the watcher line formatters; `adam dev`'s supervisor emits the same `[eve:dev]` lines into the TUI's captured output |
| `internal/nitro/host/dev-workspace-extensions.integration.test.ts` | 6 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/dispatch-schedule-in-dev.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/drained-nitro-dev-server.scenario.test.ts` | 15 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/extension-distribution.integration.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/extension-external-dependency-plugin.test.ts` | 4 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/extension-state-usage.integration.test.ts` | 8 | `adam-extension/src/capability_requirements.rs` | 1 | partial | missing: "detects a direct aliased import"; "detects usage through a local re-export barrel"; "detects usage through an aliased multi-hop barrel chain"; "detects usage through an `export *` barrel and a namespace import"; "detects an import-then-re-export barrel"; +2 more |
| `internal/nitro/host/nitro-bundler-config.test.ts` | 2 | `adam-host/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/normalize-vercel-service-crons.integration.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/optional-engine-dependency-plugin.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/prepare-application-host.scenario.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/react-server-module-map.scenario.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/relocated-production.scenario.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/sandbox-shutdown-plugin.test.ts` | 9 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/schedule-task-routes.test.ts` | 4 | `adam-host/src/cron.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "registers virtual task handlers and cron entries for compiled schedules"; "does nothing when there are no registrations"; "removes only eve-owned task entries, virtual modules, and cron mappings"; "syncs registrations and reports whether the registration set changed" |
| `internal/nitro/host/start-development-server.test.ts` | 36 | `adam-host/src/lib.rs`, `adam-host/src/serve.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/start-production-server.test.ts` | 4 | `adam-host/src/lib.rs`, `adam-host/src/serve.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/host/vercel-build-output-config.test.ts` | 6 | `adam-host/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/routes/agent-info/build-agent-info-response.test.ts` | 5 | `adam-host/tests/host.rs` | 1 | partial | missing: "projects v4 exclusively from the effective compiled graph"; "reports selected memory and provider-tool wrapper provenance"; "derives kernel effects only from active framework-owned canonical slots"; "reports an authored webSearch sentinel as a prepared provider effect" |
| `internal/nitro/routes/agent-info/load-agent-info-data.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/routes/channel-dispatch.test.ts` | 28 | `adam-host/tests/channel_dispatch.rs`, `adam-host/tests/channel_request_tracing.rs`, `adam-host/src/dispatch.rs`, `adam-host/src/request_tracing.rs` | 23 | partial | 9 dispatch cases + all 14 request-tracing cases (`agent.channel.request` SERVER span, now implemented in `request_tracing.rs`; 2 adapted: no `x-vercel-id` request id, a panicking handler stands in for per-request bundle resolution). Not ported: 4 Vercel platform cases (adapted: OIDC linked project, `x-vercel-id`, `VERCEL_DEPLOYMENT_ID`, dev-worker generation); "logs rejected background tasks" is unrepresentable (`wait_until` futures are `()`) |
| `internal/nitro/routes/dev-runtime-artifacts.test.ts` | 1 | `adam-host/src/dev_routes.rs`, `adam-host/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/routes/dev-schedule-dispatch.test.ts` | 4 | `adam-host/src/dev_routes.rs`, `adam-host/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/routes/index.test.ts` | 12 | `adam-host/src/home.rs` | 1 | partial | missing: "returns a barebones HTML response"; "links out to the public docs site"; "renders the eve wordmark as an inline SVG"; "renders the eve favicon as an embedded SVG"; "renders dollar-containing values literally"; +6 more |
| `internal/nitro/routes/info.test.ts` | 4 | `adam-host/src/agent_info.rs`, `adam-host/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/nitro/routes/runtime-artifacts.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/node-esm-compat-banner.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/node-esm-compat-banner.test.ts` | 15 | — | 0 | missing | no adam module cites this source |
| `internal/resolve-model-endpoint-status.test.ts` | 9 | `adam-host/src/agent_info.rs`, `adam-model/src/model_auth/ranking.rs` | 9 | ported | this branch: the 4 `resolveGatewayCredential` ranking cases |
| `internal/runtime-model.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `internal/structural-tests/file-length.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `internal/structural-tests/runtime-boundary.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `internal/testing/app-harness.integration.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/testing/events.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `internal/testing/memory-agent-source.test.ts` | 4 | `adam-discover/src/project_source.rs`, `adam-discover/tests/project_integration.rs` | 2 | partial | missing: "materializes flat layouts without an agent/ subdirectory"; "allows omitting the auto-authored package.json for 'no agent found' cases" |
| `internal/testing/mocks/mock-skill.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/testing/mocks/mocks.test.ts` | 12 | — | 0 | missing | no adam module cites this source |
| `internal/testing/scenario-app.scenario.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `internal/testing/unit-guard.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `internal/user-agent.test.ts` | 4 | `adam-model/src/http.rs` | 0 | missing | source ported, tests not |
| `internal/vercel/api-resource.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/vercel/build-agent-workspace.integration.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/vercel/eve-service-contribution.test.ts` | 6 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/vercel/project-link.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/vercel/vercel-service-name.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/vercel/vercel-services-config.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/authored-workflow-directives.test.ts` | 13 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/builder-support.integration.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/builder-support.test.ts` | 4 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/builder.scenario.test.ts` | 13 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/dynamic-remote-agent-transform.test.ts` | 5 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/dynamic-tool-transform.test.ts` | 70 | `adam-runtime/src/lifecycles/dynamic_tool_transform_parity_tests.rs` | 70 | ported | this branch: 50 cases ported as observable behaviour (per-phase durable descriptors, stable callback identities, replayed tool shape) using `ToolDefinition::new_durable`/stamped callbacks in the eve source shapes; 20 cases that only test the JavaScript rewrite are adapted and listed in the test module doc |
| `internal/workflow-bundle/nitro-step-entry.scenario.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/workflow-builders.test.ts` | 20 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow-bundle/workflow-core-shim.test.ts` | 5 | `adam-session/src/tools/workflow/body.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "forwards durable durations to the workflow VM implementation"; "rejects use outside a workflow body"; "creates a publicly resumable webhook with an encoded generated token"; "preserves the webhook response mode as hook metadata"; "rejects authored tokens before creating a public hook" |
| `internal/workflow/development-world-codec.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/development-world-server.integration.test.ts` | 11 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/development-world-spec-version.drift.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/local-world-delivery-timeouts.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/local-world-file-reads.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/queue-namespace.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/validate-world.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/vercel-world-defaults.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `internal/workflow/world-compatibility.test.ts` | 9 | — | 0 | missing | no adam module cites this source |
| `internal/workflow/world-target.test.ts` | 2 | — | 0 | missing | no adam module cites this source |

### eve/models

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `models/auto.integration.test.ts` | 7 | — | 0 | missing | no adam module cites this source |

### eve/protocol

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `protocol/baggage.test.ts` | 12 | `adam-protocol/src/baggage.rs` | 12 | ported | hand-checked: every case is asserted in `baggage.rs` (whitespace, absent, malformed and write cases consolidated into `reads_an_origin_audience_with_its_ceiling`, `preserves_unrelated_entries_and_replaces_authored_eve_assertions`, and `round_trips_lineage_while_preserving_unrelated_members`) |
| `protocol/cancel-turn.test.ts` | 4 | `adam-protocol/src/command_results.rs` | 0 | ported | hand-checked: all 4 cases asserted in `command_results.rs` `cancel_turn_response_is_strict` |
| `protocol/clear-session.test.ts` | 2 | `adam-protocol/src/command_results.rs` | 0 | ported | hand-checked: consolidated in `command_results.rs` `maintenance_responses_accept_both_outcomes_and_require_a_session_id` |
| `protocol/compact-session.test.ts` | 2 | `adam-protocol/src/command_results.rs` | 0 | ported | hand-checked: same shared `SessionMaintenanceResponse` test as clear-session |
| `protocol/event-dedupe.test.ts` | 4 | `adam-protocol/src/event_dedupe.rs` | 3 | ported | hand-checked: the no-envelope case is folded into `admits_events_written_before_ids_existed_or_without_an_envelope` |
| `protocol/event-id.test.ts` | 3 | `adam-protocol/src/event_id.rs` | 2 | ported | hand-checked: `prefixes_a_ulid` asserts `is_event_id` on a minted id |
| `protocol/message.test.ts` | 31 | `adam-protocol/src/message.rs`, `adam-protocol/src/message_version.rs` | 31 | ported | hand-checked: every case is asserted; simple event builders are consolidated in `simple_events_serialize_with_their_type`, v24/v25 normalization in `message_version.rs`, authorization and denied-action cases in `builds_authorization_events_with_optional_fields` and `normalizes_failed_action_results_onto_the_event_payload`, message.received projections in `projects_message_received_parts` |
| `protocol/traceparent.test.ts` | 9 | `adam-protocol/src/traceparent.rs` | 8 | ported | hand-checked: the transport-identity case is the last assertion of `ignores_unusable_state` |

### eve/public

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `public/agents/auth.test.ts` | 2 | `adam-definitions/src/subagent.rs` | 0 | missing | source ported, tests not |
| `public/channels/auth.test.ts` | 91 | `adam-channel-auth/src/oidc.rs`, `adam-connections/src/mcp_client.rs` | 88 | ported | this branch (`adam-channel-auth/src/auth_tests.rs`): 88 of 91; Vercel OIDC cases verify against a seeded discovery + JWKS cache instead of a stubbed fetch. Unrepresentable: "recognizes response-carrying auth errors from another bundle instance" (one `AuthError` type), "rejects unknown environment values" (closed enum), "emits debug logs on the auth.vercel-oidc namespace for rejection paths" (adam logs through `tracing`) |
| `public/channels/chat-sdk/chatSdkChannel.test.ts` | 24 | `adam-channel-chat/src/channel.rs`, `adam-channel-chat/src/channel_route_tests.rs`, `adam-channel-chat/src/message_to_user_content.rs` | 24 | ported | this branch: 15 route, receive, default-event and `isNotImplemented` cases (`channel_route_tests.rs`; the non-error `isNotImplemented` inputs are unrepresentable) |
| `public/channels/discord/api.test.ts` | 6 | `adam-channel-discord/src/api.rs` | 6 | ported | hand-checked: `adam-channel-discord/src/api.rs` ports all six (`split_discord_message_content_splits_long_content_at_discords_2000_character_cap`, `trigger_discord_typing_indicator_posts_to_discords_typing_endpoint_with_bot_auth`, ...) |
| `public/channels/discord/discordChannel.test.ts` | 14 | `adam-channel-discord/src/channel.rs`, `adam-channel-discord/src/defaults.rs` | 14 | ported | this branch: "uses the environment bot token for proactive messages" |
| `public/channels/discord/hitl.test.ts` | 4 | `adam-channel-discord/src/hitl.rs` | 4 | ported |  |
| `public/channels/discord/inbound.test.ts` | 7 | `adam-channel-discord/src/inbound.rs` | 7 | ported | hand-checked: `returns_none_for_unsupported_or_incomplete_interactions`, `command_interaction_message_prefers_a_string_option_named_message`, `command_interaction_message_falls_back_to_a_deterministic_command_summary` |
| `public/channels/discord/verify.test.ts` | 8 | `adam-channel-discord/src/verify.rs`, `adam-channel-slack/src/verify.rs` | 8 | ported | hand-checked: `rejects_when_the_timestamp_is_older_than_the_default_five_minute_skew` |
| `public/channels/eve-forwarded-principal.integration.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `public/channels/eve-session-routes.test.ts` | 15 | `adam-channel-eve/src/channel.rs`, `adam-channel-eve/tests/eve_channel/session_routes.rs` | 15 | ported | this branch: 15/15 (`it.each` rows looped in one test); `parentTraceContext.isRemote` has no adam field, so trace id / span id / flags are compared |
| `public/channels/eve-subagent-stream.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `public/channels/eve.test.ts` | 109 | `adam-channel-eve/tests/eve_channel/*.rs` | 108 | ported | this branch: route-level ports over a recording `Runtime` + `RouteSessionCreator`; "rejects an invalid null onMessage result" is unrepresentable (`on_message` must return an `EveMessageResult`) |
| `public/channels/github/api.test.ts` | 6 | `adam-channel-github/src/api.rs` | 6 | ported |  |
| `public/channels/github/auth.test.ts` | 6 | `adam-channel-github/src/auth.rs` | 6 | ported |  |
| `public/channels/github/checkout.test.ts` | 4 | `adam-channel-github/src/checkout.rs` | 4 | ported |  |
| `public/channels/github/githubChannel.test.ts` | 26 | `adam-channel-github/src/github_route_tests.rs`, `adam-channel-github/src/auth.rs`, `adam-channel-github/src/inbound.rs`, `adam-channel-github/src/verify.rs` | 25 | ported | this branch: 23 route and default-event cases (`github_route_tests.rs`). missing: "turn.started checks out the triggering GitHub ref" (needs a sandbox mock; `checkout.rs` tests cover the command sequence) |
| `public/channels/github/inbound.test.ts` | 10 | `adam-channel-github/src/inbound.rs` | 9 | ported |  |
| `public/channels/github/limits.test.ts` | 1 | `adam-channel-github/src/limits.rs` | 1 | ported |  |
| `public/channels/github/pr-context.test.ts` | 6 | `adam-channel-github/src/pr_context.rs` | 6 | ported |  |
| `public/channels/github/verify.test.ts` | 10 | `adam-channel-github/src/verify.rs` | 10 | ported |  |
| `public/channels/linear/defaults.test.ts` | 4 | `adam-channel-linear/src/defaults.rs` | 4 | ported |  |
| `public/channels/linear/hitl.test.ts` | 3 | `adam-channel-linear/src/hitl.rs` | 3 | ported |  |
| `public/channels/linear/inbound-images.test.ts` | 5 | `adam-channel-linear/src/inbound_images.rs` | 5 | ported |  |
| `public/channels/linear/linearChannel.test.ts` | 11 | `adam-channel-linear/tests/linear_channel.rs`, `adam-channel-linear/src/defaults.rs` | 11 | ported | this branch: upload images (route), select elicitation, response/progress activities, pre-tool-call thought |
| `public/channels/linear/verify.test.ts` | 6 | `adam-channel-linear/src/verify.rs` | 5 | partial | hand-checked: "rejects invalid maxSkewMs values (%s)" is unrepresentable (`max_skew_ms: Option<u64>` rejects NaN/Infinity/-1 at the type level) |
| `public/channels/linq/linqChannel.test.ts` | 3 | `adam-channel-linq/src/channel_tests.rs` | 3 | ported | this branch |
| `public/channels/mcp.test.ts` | 12 | `adam-channel-mcp/src/mcp_channel_tests.rs`, `adam-channel-mcp/src/channel.rs`, `adam-channel-mcp/src/tools.rs`, `adam-channel-mcp/src/streamable_http_server.rs` | 12 | ported | this branch: all 12 cases; the port fixed fail-closed empty auth, `server/discover`, tool output/response schemas, argument validation and `outputSchema` bounds, HEAD metadata content type, joined `www-authenticate` fields |
| `public/channels/oauth-resource.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `public/channels/photon/inboundContent.test.ts` | 3 | `adam-channel-photon/src/lib.rs` | 3 | ported | this branch: `photon_inbound_content` (eve `inboundContent.ts`) extracted from dispatch |
| `public/channels/photon/photonIMessageChannel.test.ts` | 4 | `adam-channel-photon/src/channel_tests.rs` | 4 | ported | this branch |
| `public/channels/slack/action-status.test.ts` | 7 | `adam-channel-slack/src/action_status.rs` | 7 | ported |  |
| `public/channels/slack/activity-plan.test.ts` | 1 | `adam-channel-slack/src/activity_plan.rs` | 1 | ported |  |
| `public/channels/slack/activity-progress.test.ts` | 13 | `adam-channel-slack/src/activity.rs` | 13 | ported |  |
| `public/channels/slack/activity.test.ts` | 10 | `adam-channel-slack/src/activity.rs` | 9 | ported |  |
| `public/channels/slack/api.test.ts` | 31 | `adam-channel-slack/src/api_tests.rs` | 31 | ported |  |
| `public/channels/slack/attachments.test.ts` | 24 | `adam-channel-slack/src/attachments_tests.rs` | 23 | ported | channel-attachment-errors: the HTTP-status and HTML sign-in failures are `EveAttachmentError`s (`adapter_kind` "slack"), asserted by type and exact message |
| `public/channels/slack/blocks.test.ts` | 11 | `adam-channel-slack/src/blocks.rs` | 11 | ported |  |
| `public/channels/slack/connections.test.ts` | 11 | `adam-channel-slack/src/connections.rs` | 11 | ported |  |
| `public/channels/slack/defaults.test.ts` | 26 | `adam-channel-slack/src/defaults_tests.rs` | 26 | ported |  |
| `public/channels/slack/hitl.test.ts` | 33 | `adam-channel-slack/src/hitl.rs` | 32 | ported |  |
| `public/channels/slack/inbound-content.test.ts` | 41 | `adam-channel-slack/src/inbound_content_tests.rs` | 41 | ported |  |
| `public/channels/slack/inbound.test.ts` | 33 | `adam-channel-slack/src/inbound.rs` | 33 | ported |  |
| `public/channels/slack/interactions.test.ts` | 5 | `adam-channel-slack/src/interactions_tests.rs` | 5 | ported |  |
| `public/channels/slack/limits.test.ts` | 21 | `adam-channel-slack/src/limits.rs` | 21 | ported |  |
| `public/channels/slack/model-context.test.ts` | 4 | `adam-channel-slack/src/model_context.rs` | 4 | ported |  |
| `public/channels/slack/mrkdwn.test.ts` | 14 | `adam-channel-slack/src/mrkdwn.rs` | 14 | ported | hand-checked: `converts_double_star_and_underscore_bold_to_single_star_bold`, `converts_double_tilde_strike_to_single_tilde`, `converts_markdown_links_to_slack_link_syntax` |
| `public/channels/slack/privacy.test.ts` | 4 | `adam-channel-slack/src/privacy.rs` | 4 | ported |  |
| `public/channels/slack/slackChannel.test.ts` | 122 | `adam-channel-slack/src/slack_channel_route_tests.rs`, `adam-channel-slack/src/slack_channel_events_tests.rs`, `adam-channel-slack/src/slack_channel_hitl_tests.rs`, `adam-channel-slack/src/inbound.rs` | 122 | ported | this branch: the remaining mention, onMessage (the `%s` own-message `it.each` rows in one test), generic Events API, direct-message and HITL pipeline cases; "is exported from the public Slack entry point" is `derives_workspace_scoped_session_auth_from_the_slack_message_author` |
| `public/channels/slack/thread.test.ts` | 8 | `adam-channel-slack/src/thread.rs` | 8 | ported |  |
| `public/channels/slack/verify.test.ts` | 16 | `adam-channel-slack/src/verify.rs` | 15 | ported |  |
| `public/channels/teams/api.test.ts` | 7 | `adam-channel-teams/src/api.rs` | 6 | partial | missing: "exposes a raw Connector request helper" |
| `public/channels/teams/attachments.test.ts` | 9 | `adam-channel-teams/src/attachments.rs` | 9 | ported | "never authenticates an explicitly allowlisted alternate port", "never sends the Connector token to arbitrary allowlisted hosts". channel-attachment-errors: every fetch failure is an `EveAttachmentError` (`adapter_kind` "teams"); "reports the status and host without leaking signed URL query parameters" (adapted: the 401 comes from the allowlisted plain-HTTP mock host, through the post-allowlist `fetch_allowed_teams_file`), "rejects disallowed redirects before requesting %s" now runs all four `it.each` locations and checks only the first hop was requested. "does not send the Connector token to lookalike URLs: %s" drives the full resolver with the real https lookalike URL through an injected transport (eve stubs `fetch`); passed without a fix |
| `public/channels/teams/defaults.test.ts` | 7 | `adam-channel-teams/src/teams_route_tests.rs` | 7 | ported | this branch |
| `public/channels/teams/hitl.test.ts` | 5 | `adam-channel-teams/src/hitl.rs` | 5 | ported |  |
| `public/channels/teams/inbound.test.ts` | 4 | `adam-channel-teams/src/inbound.rs` | 4 | ported |  |
| `public/channels/teams/teamsChannel.test.ts` | 16 | `adam-channel-teams/src/teams_channel.rs`, `adam-channel-teams/src/teams_route_tests.rs` | 16 | ported | this branch: 13 route, receive and approval-settlement cases |
| `public/channels/teams/verify.test.ts` | 5 | `adam-channel-teams/src/verify.rs` | 5 | ported |  |
| `public/channels/telegram/api.test.ts` | 10 | `adam-channel-telegram/src/api.rs` | 9 | ported |  |
| `public/channels/telegram/attachments.test.ts` | 4 | `adam-channel-telegram/src/attachments.rs` | 4 | ported | channel-attachment-errors: the HTTP-status and upload-policy failures are `EveAttachmentError`s (`adapter_kind` "telegram"); the status case asserts the type and exact message |
| `public/channels/telegram/hitl.test.ts` | 5 | `adam-channel-telegram/src/hitl.rs` | 5 | ported |  |
| `public/channels/telegram/inbound.test.ts` | 5 | `adam-channel-telegram/src/inbound.rs` | 5 | ported |  |
| `public/channels/telegram/telegramChannel.test.ts` | 27 | `adam-channel-telegram/src/channel.rs`, `adam-channel-telegram/src/channel_route_tests.rs`, `adam-channel-telegram/src/defaults.rs`, `adam-channel-telegram/src/hitl.rs` | 27 | ported | `channel_route_tests.rs` (#36 and this branch); hand-checked: "group message posts alias the session to the posted message id" = `post_anchors_the_conversation_in_group_chats_and_aliases_the_continuation` |
| `public/channels/telegram/verify.test.ts` | 4 | `adam-channel-telegram/src/verify.rs` | 4 | ported |  |
| `public/channels/twilio/api.test.ts` | 6 | `adam-channel-twilio/src/api.rs` | 6 | ported | hand-checked: `update_twilio_call_posts_replacement_twiml_to_calls_resource`, `send_twilio_message_errors_before_calling_fetch_when_no_sender_is_configured` |
| `public/channels/twilio/twilioChannel.test.ts` | 20 | `adam-channel-twilio/src/inbound.rs`, `adam-channel-twilio/src/twilio_channel.rs` | 18 | ported |  |
| `public/channels/twilio/verify.test.ts` | 6 | `adam-channel-slack/src/verify.rs`, `adam-channel-twilio/src/verify.rs` | 6 | ported | hand-checked: `builds_signature_base_with_exact_url_and_sorted_params`, `sign_twilio_request_matches_direct_hmac_sha1_base64`, `rejects_signature_computed_with_another_token` |
| `public/channels/upload-policy.test.ts` | 33 | `adam-channel/src/upload_policy.rs` | 30 | ported | this branch: 30 of 33; unrepresentable in Rust: "rejects non-finite maxBytes" / "rejects negative maxBytes" (`u64`), "is frozen so consumers cannot mutate the shared default" (no shared mutable default) |
| `public/definitions/channel.test.ts` | 25 | `adam-channel/src/define_channel_eve_tests.rs`, `adam-definitions/src/channel.rs` | 21 | ported | this branch: 20 runtime cases ported plus the existing CORS case; 5 TS type-level cases (`@ts-expect-error` metadata/state inference, Slack/Twilio wrapper metadata) are enforced by Rust signatures; the deprecation `console.warn` assertion is not captured (adam logs it via `tracing`) |
| `public/definitions/connections/dynamic.test.ts` | 1 | `adam-connections/src/definitions/definition_eve_tests.rs`, `adam-connections/src/definitions/dynamic.rs` | 1 | ported | this branch: "creates the shared dynamic sentinel" ported (the sentinel is the event-keyed `DynamicDefinition`) |
| `public/definitions/connections/mcp.test.ts` | 4 | `adam-connections/src/validate_authorization.rs`, `adam-connections/src/definitions/definition_eve_tests.rs` | 4 | ported | this branch: the context-aware auth resolver and application-provided tool-argument cases ported |
| `public/definitions/connections/openapi.test.ts` | 6 | `adam-connections/src/definitions/openapi.rs`, `adam-connections/src/validate_authorization.rs`, `adam-connections/src/definitions/definition_eve_tests.rs` | 6 | ported | this branch: context-aware auth resolver, inline spec object and application-provided operation-argument cases ported |
| `public/definitions/exact.test.ts` | 7 | — | 0 | adapted | this branch, triaged: every case is an `expectTypeOf`/`@ts-expect-error` check of TypeScript's `ExactDefinition` inference (literal inference, generator/async executor return types, background receipts, Zod 3 input inference, hook event-map alignment); Rust definition structs and signatures enforce the same shapes at compile time |
| `public/definitions/extension.test.ts` | 9 | `adam-definitions/src/extension.rs`, `adam-runtime/src/extension_config.rs` | 5 | ported | this branch, triaged: the 4 unmatched cases are adapted — "exposes the declared schema" and "has an empty config and undefined schema with no config declared" read a runtime Standard Schema object (adam's config schema is the serde type itself), "rejects a config schema that validates asynchronously" needs an async Standard Schema validator, and "types the config reader from the schema" is a `tsc` check whose runtime half (defaults applied on read) `binds_and_reads_the_typed_mount_value` covers |
| `public/definitions/skill.test.ts` | 1 | `adam-definitions/src/skill.rs` | 1 | ported | this branch |
| `public/definitions/state.test.ts` | 6 | `adam-context/src/state.rs` | 6 | ported | this branch: all 6 cases ported by name; fixed: eve's public `defineState` (`eve/context`) had no adam counterpart — added as `adam::context::define_state` |
| `public/definitions/workspace-agent.test.ts` | 6 | `adam-definitions/src/subagent.rs`, `adam-definitions/src/workspace_agent_eve_tests.rs` | 4 | ported | this branch: 4 cases ported (the route-namespace rows through the new pure `resolve_workspace_agent_url`); 2 adapted: the Vercel deployment-URL + OIDC trusted-token cases (adam's default transport reads `ADAM_PUBLIC_URL`, no Vercel OIDC) |
| `public/instrumentation/index.test.ts` | 5 | `adam-instrumentation/src/provider.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "compares instrumentation input to the compiler-stamped channel identity"; "returns false when the instrumentation channel kind does not match"; "accepts the DynamicResolveContext.channel shape (optional kind)"; "recognizes a separately evaluated copy of the authored channel"; "returns false for DynamicResolveContext.channel with undefined kind" |
| `public/instrumentation/provider.test.ts` | 11 | `adam-instrumentation/src/provider.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "brands a provider-shaped declaration"; "preserves a provider trace policy"; "infers terminal handler events from union-typed discriminants"; "exposes durable input request and resolution events"; "exposes channel delivery lifecycle events"; +6 more |
| `public/memory/file/backends/default.test.ts` | 12 | `adam-memory/src/file/backends/default.rs` | 2 | partial | missing: "caches the lazily selected backend for one provider"; "defers Vercel Blob selection until the first operation"; "uses Vercel Blob with a read-write token"; "prefers namespaced read-write credentials over generic Blob credentials"; "uses namespaced store identity with Vercel OIDC"; +5 more |
| `public/memory/file/backends/in-memory.test.ts` | 3 | `adam-memory/src/file/backends/in_memory.rs`, `adam-memory/src/file/backends/sqlite.rs` | 3 | ported |  |
| `public/memory/file/backends/vercel-blob.test.ts` | 4 | `adam-memory/src/file/backends/object_store_backend.rs` | 1 | partial | missing: "reads private uncached Markdown by stable pathname"; "creates and conditionally replaces deterministic private objects"; "normalizes conditional and duplicate-create failures" |
| `public/memory/file/provider.test.ts` | 13 | `adam-memory/src/file/provider.rs` | 8 | partial | missing: "returns an identical keyed item for an unchanged document"; "defaults to a 4,000-character recalled message"; "counts characters instead of UTF-8 bytes"; "enforces UTF-8 entry and document byte limits"; "rejects invalid backend documents and exhausted indexes" |
| `public/memory/index.test.ts` | 6 | `adam-definitions/src/memory.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "derives stable local namespaces without persisting the raw application root"; "separates production and preview namespaces by stable deployment coordinates"; "separates workspace agents mounted within the same Vercel project"; "preserves standalone Vercel namespaces when a public route prefix is configured"; "disables anonymous and runtime principals and normalizes local development"; +1 more |
| `public/models/openai/chatgpt/auth.test.ts` | 3 | `adam-model/src/model_auth/chatgpt/auth.rs` | 3 | ported | |
| `public/models/openai/chatgpt/codex-app-server.test.ts` | 5 | `adam-model/src/model_auth/chatgpt/app_server.rs` | 5 | ported | |
| `public/models/openai/chatgpt/credential-store.scenario.test.ts` | 17 | `adam-model/src/model_auth/chatgpt/credential_store.rs`, `adam-setup/src/model_auth_store.rs` | 0 | partial | cited adam files hold 8 tests of their own (sign-in states, rotation, revoked refresh, malformed session, vault storage); eve's file-lock and legacy-file cases have no adam counterpart |
| `public/models/openai/chatgpt/model.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `public/models/openai/chatgpt/model.test.ts` | 5 | `adam-model/src/model_auth/chatgpt/model.rs` | 0 | partial | cited adam file holds 4 tests of its own (instruction hoisting, `max_output_tokens`/`store`, item-id stripping) |
| `public/models/openai/chatgpt/oauth.test.ts` | 6 | `adam-model/src/model_auth/chatgpt/oauth.rs` | 6 | ported | |
| `public/models/openai/chatgpt/token-broker.test.ts` | 9 | `adam-model/src/model_auth/chatgpt/token_broker.rs` | 9 | ported | |
| `public/models/openai/chatgpt/transport.test.ts` | 4 | `adam-model/src/model_auth/chatgpt/model.rs` | 3 | partial | this branch: "does not replay a Request body after 401" is unrepresentable (adam request bodies are always owned bytes and replayable) |
| `public/models/openai/index.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `public/next/index.integration.test.ts` | 12 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/next/index.test.ts` | 19 | `adam-axum/src/lib.rs`, `adam-axum/src/nest.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/next/server.integration.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/nuxt/dev-server.integration.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/nuxt/dev-server.test.ts` | 3 | `adam-axum/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/nuxt/routing.test.ts` | 13 | `adam-axum/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/sandbox/vercel.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/sveltekit/dev-server.integration.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/sveltekit/dev-server.test.ts` | 3 | `adam-axum/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/sveltekit/index.test.ts` | 4 | `adam-axum/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/sveltekit/routing.test.ts` | 3 | `adam-axum/src/lib.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `public/tools/result.test.ts` | 12 | — | 0 | missing | no adam module cites this source |
| `public/vercel/index.integration.test.ts` | 11 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |

### eve/react

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `react/use-eve-agent.test.ts` | 18 | `adam-web/src/agent_bridge.rs`, `adam-web/src/use_agent.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |

### eve/runtime

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `runtime/agent/bootstrap.test.ts` | 6 | `adam-runtime/tests/bootstrap.rs` | 6 | ported | this branch: 1:1; the "omits" cases assert the absence of the `Agent messaging` block (eve's "Pass `agentId`" marker is stale and never present) |
| `runtime/agent/mock-model-adapter.test.ts` | 26 | `adam-model/src/mock_authored.rs`, `adam-model/src/mock_authored_eve_tests.rs` | 26 | ported | this branch: all 26 cases ported by name; fixed: the authored-model mock under `EVE_MOCK_AUTHORED_MODELS=1`/`NODE_ENV=test` only echoed `Mock reply: <message>` — eve's heuristic adapter (skill loading, subagent delegation, named-tool calls with derived inputs, the `lookup-step` chain, `final_output` samples, fixture tokens, `Bootstrap reply` labels) is now ported as `MockAuthoredModel` |
| `runtime/agent/model-catalog.test.ts` | 3 | `adam-model/src/catalog.rs` | 3 | ported | this branch: against a loopback catalog server; the 401 case asserts the structured `ModelError::ApiCall { status: 401 }` rather than eve's message text |
| `runtime/agent/resolve-model.test.ts` | 12 | `adam-runtime/src/lifecycles/dynamic_model_lifecycle.rs` | 1 | partial | missing: "retains reasoning for a %s selection"; "rejects invalid reasoning before resolving model metadata"; "does not resolve a source-free eve mock model without the test seam"; "resolves a source-free eve mock model through the explicit test seam"; "loads resolver-only definitions and normalizes explicit metadata"; +6 more |
| `runtime/attributes/emit.drift.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `runtime/attributes/emit.test.ts` | 11 | `adam-runtime/src/attributes.rs` | 10 | ported | this branch: 1:1 over `normalize_eve_attributes`/`truncate_for_tag`; the once-per-process warning goes through `tracing`, not captured |
| `runtime/cache-key.scenario.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `runtime/channels/registry.test.ts` | 13 | `adam-channel/src/registry.rs` | 1 | partial | missing: "locks the HTTP framework adapter kind value at the literal "http""; "rehydrates a serialized schedule adapter through the framework registry"; "rehydrates a serialized HTTP adapter through the framework registry"; "rehydrates non-enumerable activity renderer behavior"; "silently merges a bare pass-through that re-declares a framework kind"; +7 more |
| `runtime/connections/authorization-tokens.test.ts` | 11 | `adam-connections/src/authorization_tokens.rs` | 11 | ported | hand-checked: consolidated tests cover every case; the three uncovered cases were added on this branch |
| `runtime/connections/callback-route.test.ts` | 6 | `adam-connections/src/callback_route.rs` | 6 | ported | hand-checked: every case ported under near-identical names |
| `runtime/connections/define-interactive-authorization.test.ts` | 3 | `adam-connections/src/scoped_authorization_tests.rs` | 0 | partial | no case maps by name; cited adam files hold 31 tests of their own. missing: "sets principalType to user"; "preserves all callback references"; "infers resume type from startAuthorization to completeAuthorization" |
| `runtime/connections/mcp-client.integration.test.ts` | 4 | `adam-connections/src/mcp_client_live_tests.rs` | 4 | ported | this branch: 1:1 against an in-process HTTP server driving the real rmcp client (eve stubs `fetch`). The static/dynamic `describe.each` axis is collapsed: both build the same `ResolvedConnection`. rmcp requires the draft `ttlMs`/`cacheScope` fields in the discover result, which eve's fixture omits; the version-mismatch case surfaces rmcp's `NoCompatibleProtocolVersion` (naming both version sets) instead of the raw `-32022` error object |
| `runtime/connections/mcp-client.test.ts` | 45 | `adam-connections/src/mcp_client.rs`, `adam-connections/src/mcp_client_live_tests.rs`, `adam-connections/src/mcp_sse_transport.rs` | 45 | ported | this branch: the live-transport cases (SSE fallback on 400/404/405, no fallback otherwise, protocol discovery kept across the SSE switch, provided-argument schemas, 401/403 classification on connect/listTools/executeTool, stale-token eviction) run the real rmcp client and SSE transport against an in-process HTTP server instead of mocking `createMCPClient`; the active-context principal-resolution cases run inside a scoped `ContextContainer` |
| `runtime/connections/openapi-client.test.ts` | 36 | `adam-connections/src/openapi_client_tests.rs`, `adam-connections/src/openapi_spec.rs` | 34 | ported |  |
| `runtime/connections/openapi-spec.test.ts` | 3 | `adam-connections/src/openapi_client_tests.rs`, `adam-connections/src/openapi_spec.rs` | 2 | partial | missing: "does not evaluate a JavaScript frontmatter fence" |
| `runtime/connections/principal.test.ts` | 19 | `adam-connections/src/principal.rs` | 18 | ported |  |
| `runtime/connections/registry.test.ts` | 8 | `adam-connections/src/registry.rs` | 8 | ported | hand-checked: consolidated tests plus three eve-named cases added on this branch |
| `runtime/connections/scoped-authorization.test.ts` | 6 | `adam-connections/src/scoped_authorization_tests.rs` | 6 | ported | hand-checked: "uses localhost for a Vercel Connect callback at %s" is `uses_localhost_for_a_connector_callback_on_a_loopback_literal` |
| `runtime/connections/validate-authorization.test.ts` | 29 | `adam-connections/src/validate_authorization.rs` | 23 | partial | hand-checked: every representable case ported (happy paths as `returns_none_*`); the null/primitive/non-function/non-string cases are unrepresentable against the typed `AuthorizationSpec` |
| `runtime/durable-compiled-artifacts-source.test.ts` | 4 | `adam-runtime/src/artifacts_source.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "preserves deployed artifact sources"; "persists a logical selector and resolves it from the admitted child generation"; "stores untagged development sources verbatim and resolves them without delivery context"; "rejects resolving a logical selector outside a generation-bound delivery" |
| `runtime/hooks/registry.test.ts` | 2 | `adam-runtime/src/hook_registry.rs` | 2 | ported |  |
| `runtime/input/types.test.ts` | 10 | — | 0 | missing | no adam module cites this source |
| `runtime/loaders/bundled-artifacts.test.ts` | 4 | `adam-runtime/tests/bundled_artifacts.rs` | 4 | ported | this branch: 1:1 |
| `runtime/local-dev-capability.test.ts` | 12 | `adam-runtime/src/local_dev_capability.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "publishes the authored app root and control origin, and restores them"; "is absent without both the dev environment and a local request"; "is scoped to a parent-verified loopback client"; "follows the request into nested authored execution contexts"; "survives durable workflow context serialization"; +7 more |
| `runtime/prompt/compose.test.ts` | 4 | `adam-runtime/src/prompt_compose_tests.rs` | 4 | ported | this branch: 1:1 |
| `runtime/resolve-connection.test.ts` | 1 | `adam-connections/src/dynamic_connections.rs` | 0 | partial | no case maps by name; cited adam files hold 10 tests of their own. missing: "preserves live MCP callbacks for request-time resolution" |
| `runtime/resolve-dynamic-connection.test.ts` | 1 | `adam-runtime/src/resolve_dynamic_tests.rs` | 1 | ported | this branch: 1:1 |
| `runtime/resolve-dynamic-subagent.test.ts` | 1 | `adam-runtime/src/resolve_dynamic_tests.rs` | 1 | ported | this branch: 1:1 |
| `runtime/resolve-hook.test.ts` | 4 | `adam-runtime/src/resolve_hook.rs` | 3 | ported | this branch: 3/4; the non-function handler case is unrepresentable with typed handlers |
| `runtime/resolve-tool.test.ts` | 2 | `adam-session/src/node_step.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "reattaches authored label callbacks"; "validates and reattaches the scoped key callback" |
| `runtime/sandbox/keys.test.ts` | 11 | `adam-runtime/src/sandbox_keys.rs` | 11 | ported |  |
| `runtime/sandbox/registry.test.ts` | 2 | `adam-runtime/src/sandbox_registry.rs` | 2 | ported |  |
| `runtime/skills/sandbox-access.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `runtime/subagents/registry.test.ts` | 4 | `adam-runtime/src/lifecycles/dynamic_subagent_lifecycle.rs` | 1 | partial | missing: "registers a tool-disabled subagent without preparing a model tool"; "allows an authored wrapper to use a tool-disabled subagent name"; "rejects an authored tool that collides with a model-visible subagent" |
| `runtime/task-input-response-route.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `runtime/workspace/spec.test.ts` | 1 | — | 0 | missing | no adam module cites this source |

### eve/self-modification

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `self-modification/agent.test.ts` | 3 | `adam-self-modification/src/extension/subagents/agent/agent.rs` | 1 | partial | missing: "resolves to null on %s regardless of options"; "does not warn in production" |
| `self-modification/authored-runtime-boundary.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `self-modification/classify-registry-item.test.ts` | 2 | `adam-self-modification/src/extension/classify_registry_item.rs` | 2 | ported |  |
| `self-modification/config.test.ts` | 11 | `adam-self-modification/src/config.rs`, `adam-self-modification/src/credentials.rs` | 11 | ported |  |
| `self-modification/credentials.test.ts` | 3 | `adam-self-modification/src/credentials.rs` | 3 | ported |  |
| `self-modification/edit-file.test.ts` | 11 | `adam-self-modification/src/extension/subagents/agent/tools/edit_file.rs` | 11 | ported |  |
| `self-modification/extension/extension.test.ts` | 3 | `adam-self-modification/src/extension/mod.rs` | 2 | partial | missing: "rejects invalid agent options: %j" |
| `self-modification/git-workspace.test.ts` | 6 | `adam-self-modification/src/git_workspace.rs` | 6 | ported |  |
| `self-modification/identifiers.test.ts` | 3 | `adam-self-modification/src/identifiers.rs` | 3 | ported |  |
| `self-modification/migration.integration.test.ts` | 6 | `adam-self-modification/src/migration.rs` | 4 | partial | missing: "defaults to removing a legacy scaffold without reporting customizations"; "keeps a declined legacy scaffold while continuing setup" |
| `self-modification/package-consumption.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `self-modification/production-registry-add.test.ts` | 5 | `adam-self-modification/src/extension/production_registry_add.rs` | 5 | ported |  |
| `self-modification/proposal.test.ts` | 8 | `adam-self-modification/src/github_publisher.rs`, `adam-self-modification/src/proposal.rs` | 8 | ported |  |
| `self-modification/publish-tool.test.ts` | 2 | `adam-self-modification/src/extension/subagents/agent/tools/publish.rs` | 2 | ported |  |
| `self-modification/registry-add.test.ts` | 22 | `adam-self-modification/src/extension/adam_add.rs`, `adam-self-modification/src/extension/subagents/agent/tools/registry_add.rs` | 17 | partial | missing: "returns the exact installation command for a headless Linear handoff"; "waits for a cancelled child to close before releasing the install"; "treats an empty value as unset"; "treats a missing envVars field as declaring none"; "finds the terminal event among the registry SDK's own output" |
| `self-modification/sandbox.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `self-modification/sandbox.test.ts` | 3 | `adam-self-modification/src/sandbox.rs` | 3 | ported |  |
| `self-modification/search-models.test.ts` | 4 | `adam-self-modification/src/extension/subagents/agent/tools/search_models.rs` | 4 | ported |  |
| `self-modification/search-registry.test.ts` | 22 | `adam-self-modification/src/extension/subagents/agent/tools/search_registry.rs` | 17 | partial | missing: "reads whether an item declares a setup flow, used by selfmod__registry_add's split rule"; "reads an item's declared environment variable names"; "honors an HTTP(S) override, trailing slash included"; "rejects an override that is not a plain HTTP(S) location"; "combines the turn abort signal with the registry timeout" |
| `self-modification/setup.test.ts` | 11 | `adam-self-modification/src/setup.rs` | 7 | partial | missing: "adapts Connect tokens to checkout and publish credential requests"; "preserves Connect setup guidance when the generated provider fails"; "checks the generated policy's issuer %s"; "finds a connector on a later Vercel list page" |
| `self-modification/workspace-lock.test.ts` | 3 | `adam-self-modification/src/workspace_lock.rs` | 3 | ported |  |

### eve/services

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `services/dev-client.test.ts` | 7 | `adam-client/src/dev_routes.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "keeps the active local session for normal prompts after the dev artifact revision changes"; "keeps the active session eligible when a candidate rebuild fails"; "keeps the active local session for input-response resumes after the dev artifact revision changes"; "forces a rebuild without replacing an active session after a known source change"; "keeps an active session after a known source change without a baseline revision"; +2 more |
| `services/dev-client/agent-info-probe.test.ts` | 5 | `adam-tui/src/remote_connection_probe.rs` | 1 | partial | missing: "bounds stalled inspection, aborts the request, and does not retry"; "retries a transient server failure and returns inspection once the server is ready"; "stops after one retry"; "does not retry %s" |
| `services/dev-client/client-options.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `services/dev-client/credential-gate.test.ts` | 6 | `adam-tui/src/remote_auth.rs` | 1 | partial | missing: "stays anonymous until an authoritative target is installed"; "rejects authority for a different origin without replacing current authority"; "permits an automation bypass only after origin verification"; "resolves the current token for every request"; "keeps a restored grant's failure when a retired request completes" |
| `services/dev-client/request-headers.test.ts` | 13 | `adam-tui/src/remote_connection_types.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "returns a token whose owner and project match the verified target"; "forces a refresh for an explicitly selected project"; "reports a token minted for a different project"; "reports claims that do not match the Vercel OIDC schema"; "reports a token without a JWT payload"; +8 more |
| `services/dev-client/runtime-artifacts.test.ts` | 6 | `adam-client/src/dev_routes.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "returns the revision from a successful response"; "returns undefined on a non-2xx response"; "returns undefined when the fetch rejects"; "returns undefined on a malformed or empty body"; "posts to suspend and resume routes"; +1 more |
| `services/dev-client/vercel-auth-error.test.ts` | 16 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |

### eve/setup

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `setup/ai-gateway-api-key.test.ts` | 1 | `adam-setup/src/credentials.rs` | 1 | ported |  |
| `setup/ask.test.ts` | 38 | `adam-setup/src/ask/mod.rs` | 38 | ported |  |
| `setup/boxes/apply-ai-gateway-credential.test.ts` | 10 | `adam-setup/src/boxes/apply_credential.rs` | 4 | partial | missing: "pulls env for a linked project and returns the detected AI Gateway (inherit)"; "does not claim success when the env pull fails (inherit)"; "skips when a key is already resolved and the plan only inherits"; "runs and writes the key for a byok plan even when a key already exists"; "inherits for a freshly-linked project even with a key already detected"; +1 more |
| `setup/boxes/deploy-project.test.ts` | 21 | `adam-setup/src/boxes/deploy_project.rs`, `adam-setup/tests/deploy_project_ported.rs` | 17 | ported | hand-checked: 17 cases ported 1:1 onto the deploy-target driver. adapted (no adam counterpart: Vercel framework presets, `vercel env pull`): "reconciles the host framework preset for the linked project before deploying"; "reconciles the preset only after linking a previously unlinked directory"; "does not reconcile the preset when the deploy is skipped"; "warns when the env pull fails but the deployment succeeded". this branch fixed: a headless deploy without a link now always raises the `adam-link` human action (it raised a plain error when the composition had no ensure-link fallback) |
| `setup/boxes/detect-ai-gateway.integration.test.ts` | 4 | `adam-setup/src/boxes/detect_credential.rs` | 3 | partial | missing: "keeps project resolution separate from API-key detection" |
| `setup/boxes/link-project.test.ts` | 6 | `adam-setup/src/boxes/link_project.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "re-links to the planned project even when a different link already exists"; "passes headless mode into project linking"; "does not run when no Vercel project is planned"; "throws when linkProject does not complete"; "throws when the post-link resolution stays unresolved"; +1 more |
| `setup/boxes/model-capabilities.test.ts` | 3 | `adam-setup/src/boxes/model_capabilities.rs` | 3 | ported |  |
| `setup/boxes/resolve-provisioning.test.ts` | 16 | `adam-setup/src/boxes/resolve_provisioning.rs` | 11 | partial | hand-checked: 11 cases ported (the target/`--target` flags stand in for team/project; this branch adds the fail-fast case through `run_headless` on the missing `--target`). adapted (Vercel team/project pickers and name lookups): "rejects a missing headless project before recording the plan"; "keeps the create-or-link question for onboarding and uses the replacement name"; "checks an inline-edited project name instead of the directory default"; "plans a new project when the Q3 link branch returns a typed-in name"; "asks the question tree when the linked directory has no CLI login" |
| `setup/boxes/select-model.test.ts` | 14 | `adam-setup/src/boxes/select_model.rs`, `adam-tui/src/model_catalog.rs` | 7 | partial | missing: "identifies eve when fetching the AI Gateway catalog"; "short-circuits both runners on a preset model"; "offers a searchable picker over the filtered, release-sorted catalog"; "pre-selects the configured default model when present in the catalog"; "skips malformed catalog entries instead of rejecting the whole catalog"; +2 more |
| `setup/cli/option-row.test.ts` | 18 | `adam-setup/src/cli/option_row.rs` | 18 | ported |  |
| `setup/cli/prompt-ui.test.ts` | 22 | `adam-setup/src/cli/prompt_ui.rs` | 22 | ported |  |
| `setup/cli/rail-log.test.ts` | 12 | `adam-setup/src/cli/rail_log.rs` | 11 | ported |  |
| `setup/cli/select-component.test.ts` | 9 | `adam-setup/src/cli/select_component.rs` | 9 | ported |  |
| `setup/cli/select-option-codec.test.ts` | 2 | `adam-setup/src/cli/select_option_codec.rs` | 2 | ported |  |
| `setup/cli/select-state.test.ts` | 31 | `adam-setup/src/cli/select_state.rs` | 31 | ported |  |
| `setup/connect-provisioning.test.ts` | 2 | `adam-setup/src/connect_provisioning.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "replaces a project-scoped production trigger destination"; "does not attach when detaching fails" |
| `setup/connection-connector.integration.test.ts` | 11 | `adam-setup/src/connection_connector.rs` | 4 | partial | this branch: 4 cases mapped onto the broker-backed connector (reuse, evict on failure, error surfacing). adapted (Vercel Connect connector directory: JSON parsing, name lookup, app/user principal filtering, pagination, separate services): "selects created connectors by principal support"; "finds a canonical connector by name instead of assuming its UID namespace"; "does not attach an app-only canonical connector"; "attaches an app-only canonical connector when requested"; "creates an app-only connector when requested"; "paginates and offers only existing connectors that support user authorization"; "uses separate discovery and creation services when requested" |
| `setup/flows/chatgpt-auth.scenario.test.ts` | 4 | `adam-setup/tests/chatgpt_auth_scenario.rs` | 4 | ported | this branch: all four against a real loopback listener on port 1455 and a `wiremock` token endpoint |
| `setup/flows/chatgpt-auth.test.ts` | 13 | `adam-setup/tests/chatgpt_auth_ported.rs`, `adam-setup/src/flows/chatgpt_auth.rs` | 12 | ported | this branch: driven through `adam_model`'s `CodexTokenBroker` over a fake credential store, a `wiremock` issuer and an injected poll sleep. Parity fixes: `ensure_chatgpt_auth` gains eve's broker path (ready reuse, `codex login` with the missing-binary fallback, store replace verified through the broker); browser and device waits and the credential-lock wait now honour cancellation. adapted: "does not enter eve-owned sign-in with an unresolved credential owner" (adam's broker always records an owner once `refresh_state` resolves) |
| `setup/flows/deploy.test.ts` | 8 | `adam-setup/src/flows/deploy.rs` | 2 | partial | missing: "blocks a local ChatGPT subscription model before Vercel effects"; "deploys an already-linked project without asking anything"; "refuses an unlinked non-interactive run before any effect"; "cancels before project selection when Vercel login is cancelled"; "installs the missing CLI and logs in before deploying an already-linked project"; +1 more |
| `setup/flows/ensure-vercel-project.test.ts` | 2 | `adam-setup/src/flows/ensure_project.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "logs in before reusing an existing project link"; "cancels before project selection when login is cancelled" |
| `setup/flows/install-vercel-cli.test.ts` | 7 | `adam-setup/src/flows/install_cli.rs` | 1 | partial | missing: "installs globally with the project's package manager, then re-probes"; "uses the active Vercel CLI's native upgrader instead of the project's manager"; "reports the useful stderr line when the native upgrade exits non-zero"; "reports failed when the install exits non-zero"; "reports failed when the install exits clean but the CLI still isn't on PATH"; +1 more |
| `setup/flows/link.test.ts` | 10 | `adam-setup/src/flows/link.rs` | 2 | partial | missing: "reports the env-file key as active when both credentials exist"; "reports the shell key as active when both credentials exist"; "shows the current link, then goes directly from team to the existing-project picker"; "offers create when the caller passes create-or-link (the /model branch)"; "runs the pickers on re-link even when the on-disk link is adoptable"; +3 more |
| `setup/flows/login-first-response.integration.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `setup/flows/login.test.ts` | 10 | `adam-setup/src/flows/install_cli.rs`, `adam-setup/src/flows/login.rs` | 3 | partial | missing: "opens vercel login when a caller explicitly forces re-authentication"; "keeps the Vercel device-login URL visible"; "reports failed when vercel login exits non-zero"; "reports failed when login exits clean but the re-probe is still logged out"; "reports a missing CLI without starting vercel login"; +2 more |
| `setup/flows/model-login.test.ts` | 21 | `adam-setup/src/flows/model_login.rs`, `adam-setup/tests/model_login_ported.rs` | 9 | partial | hand-checked: 9 cases ported onto adam's three rungs (`connects %s` covers the API-key rows; the ChatGPT/Claude OAuth rows need a browser). adapted (Vercel CLI team, Vercel OAuth session, Gateway catalog, eve model helpers and runtime activation have no adam counterpart): "reuses the CLI team without any prompts or project linking"; "opens login without warning when a saved Vercel session belongs to another client"; "asks for an available model if the preferred model is unavailable"; "preserves the project's team when the CLI has switched teams"; "does not mistake a foreign %s model for an eve helper"; "preserves an explicitly authored eve helper's compatible custom model"; "reuses CLI validation and source inspection exactly once"; "retains %s models from automatic credential validation"; "overlaps Gateway catalog loading with OAuth and does not validate the returned team again"; "waits for a single runtime activation before reporting a changed connection ready"; "does not save a connection when an overlapping catalog request fails"; "changes teams without recompiling an unchanged Gateway model". this branch fixed: a cancelled connection picker now returns `Cancelled` instead of failing `/login`; automatic reuse no longer rewrites unchanged provider settings |
| `setup/flows/model-source-change.scenario.test.ts` | 2 | `adam-setup/tests/model_source_change_scenario.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "rewrites models and settings from a %s starting path"; "applies catalog-validated selections while preserving source guards (dynamic: %s)" |
| `setup/flows/model-source-change.test.ts` | 2 | `adam-setup/src/flows/model_source_change.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "accepts a valid ChatGPT selection without consulting the Gateway catalog"; "rejects a ChatGPT selection whose model is not a bare OpenAI id" |
| `setup/flows/model.test.ts` | 6 | `adam-setup/src/flows/model.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "opens settings directly and applies a selection without a review or provider prompt"; "cancels without touching authored settings"; "reports a rejected edit without claiming a change"; "removes default reasoning and standard service tier rather than writing sentinels"; "keeps a foreign %s call fixed without requesting eve credentials"; +1 more |
| `setup/flows/provider-selection-cycle.integration.test.ts` | 1 | `adam-setup/tests/provider_selection_cycle.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "switches all five connections while keeping keys out of project files" |
| `setup/flows/provider.test.ts` | 17 | `adam-setup/tests/provider_ported.rs`, `adam-setup/src/flows/provider.rs` | 10 | partial | this branch: 10 cases ported (adam's picker offers ChatGPT, Claude, the key rung and "Other providers"; the one-menu half of the first case). adapted (the Vercel project-link rung and its auth/link recovery loop, which adam does not have): "selects an available linked project without opening the link flow"; "keeps a transiently unavailable project selectable for retry"; "keeps a declined login recoverable from the project row"; "repairs a missing CLI and login in place before linking"; "repairs a link-time Vercel capability and resumes the same link"; "preserves cancellation from the project link flow"; "returns the committed key when interruption races the env write" (adam's env write has no await point after it starts that observes the signal, so the race cannot be staged) |
| `setup/flows/registry.test.ts` | 6 | `adam-setup/src/flows/registry.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "finds providers by capability or title and installs the filtered selection"; "installs into a workspace agent while keeping project effects at the workspace root"; "searches one catalog and installs the chosen item without a review"; "installs an explicit address without another confirmation"; "reports an installation failure without another decision prompt"; +1 more |
| `setup/flows/vercel-model-login.test.ts` | 7 | `adam-setup/src/flows/claude_auth.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "lets an explicit login switch away from the current team (project: %s)"; "asks for a team when the CLI selection is unavailable"; "does not save a team rejected by Gateway"; "selects the only team without prompting"; "preserves the saved session when team selection is cancelled"; +2 more |
| `setup/gateway-models.test.ts` | 1 | `adam-setup/src/models.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "identifies eve on the Vercel-authenticated catalog request" |
| `setup/headless.test.ts` | 4 | `adam-setup/src/prompter/headless.rs` | 4 | ported |  |
| `setup/integrations/discord/api.test.ts` | 3 | `adam-setup/src/integrations/discord/api.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "resolves application metadata from a bot token"; "registers the default message command shape"; "sets the Connect interaction callback URL" |
| `setup/integrations/discord/connect.test.ts` | 2 | `adam-setup/src/integrations/discord/connect.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "parses an app-scoped Discord connector"; "creates the connector with stdin credentials and replaces its trigger" |
| `setup/integrations/discord/setup.test.ts` | 4 | `adam-setup/src/integrations/discord/setup.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "prepares all input before applying"; "refuses missing input before mutation"; "requires a linked project"; "routes logged-out setup through the project resolver" |
| `setup/integrations/file-memory/setup.test.ts` | 2 | `adam-setup/src/integrations/file_memory/setup.rs` | 2 | ported | this branch: prepare resolves the deploy target and writes nothing; apply prints the note and returns the facts |
| `setup/integrations/file-memory/vercel-client.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `setup/integrations/file-memory/vercel.test.ts` | 13 | `adam-setup/src/integrations/file_memory/store.rs` | 7 | partial | this branch: 7 cases ported onto the env-recorded location. adapted (Vercel Blob regions, access and project connections): "uses local, project, default, then Vercel region precedence"; "leaves a public application Blob store alone"; "rejects an incompatible eve-prefixed binding: %s"; "rejects a public store connected as eve memory"; "rejects duplicate eve connections"; "rejects duplicate eve connections on one store" |
| `setup/integrations/github/connect.test.ts` | 2 | `adam-setup/src/integrations/github/connect.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "parses an app-scoped GitHub connector"; "creates the connector and replaces its trigger" |
| `setup/integrations/github/setup.test.ts` | 4 | `adam-setup/src/integrations/github/setup.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "prepares before provisioning and scaffolding"; "refuses missing input before discovery"; "requires a linked project"; "routes logged-out setup through the project resolver" |
| `setup/integrations/linear/connect.test.ts` | 3 | `adam-setup/src/integrations/linear/connect.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "parses an app-scoped Linear connector"; "finds an existing Linear connector"; "creates the connector and replaces its trigger" |
| `setup/integrations/linear/setup.test.ts` | 5 | `adam-setup/src/integrations/linear/setup.rs` | 1 | partial | missing: "prepares before provisioning"; "prepares reuse without attaching"; "requires a linked project"; "routes logged-out setup through the project resolver" |
| `setup/integrations/linq/connect.test.ts` | 2 | `adam-setup/src/integrations/linq/connect.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "parses the provisioned phone number"; "creates a connector for an existing Linq account without exposing its token in argv" |
| `setup/integrations/linq/management.test.ts` | 2 | `adam-setup/src/integrations/linq/management.rs` | 1 | partial | missing: "reports an API failure without exposing the partner API token" |
| `setup/integrations/linq/setup.test.ts` | 2 | `adam-setup/src/integrations/slack/setup.rs` | 1 | partial | missing: "fetches an existing Linq account's agent phone numbers" |
| `setup/integrations/photon/connect.test.ts` | 5 | `adam-setup/src/integrations/photon/connect.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "parses an app-scoped connector"; "includes Vercel stderr when connector creation fails"; "creates a native connector, detaches, then attaches the routed trigger"; "rejects empty connector identifiers"; "fails closed when the default trigger destination cannot be removed" |
| `setup/integrations/photon/management.test.ts` | 6 | `adam-setup/src/integrations/photon/management.rs` | 0 | partial | no case maps by name; cited adam files hold 11 tests of their own. missing: "authorizes and creates a dedicated project with an operator"; "uses an existing project's dedicated line without registering the operator"; "registers the operator on an existing shared project"; "returns no dedicated line when Photon reports none"; "validates phone number %s"; +1 more |
| `setup/integrations/photon/setup-flow.test.ts` | 5 | `adam-setup/src/integrations/photon/setup_flow.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "collects all decisions before mutation"; "applies a portable plan"; "uses an existing dedicated project without asking for an operator number"; "requires a linked project for Connect"; "routes unavailable Connect setup through the project resolver" |
| `setup/integrations/registry.test.ts` | 4 | `adam-setup/src/integrations/registry.rs` | 3 | partial | missing: "registers GitHub" |
| `setup/integrations/self-modification/setup.test.ts` | 6 | `adam-self-modification/src/setup.rs`, `adam-setup/src/integrations/self_modification/setup.rs` | 0 | partial | no case maps by name; cited adam files hold 22 tests of their own. missing: "keeps the default setup local without mutation"; "offers deployed and local modes before collecting deployed settings"; "prepares deployed configuration before applying connector effects"; "resolves a Vercel project before configuring deployed self-modification"; "registers the production setup separately from local setup"; +1 more |
| `setup/integrations/shared/environment.test.ts` | 2 | `adam-setup/src/integrations/shared/environment.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "keeps authenticated and unlinked as an available Vercel setup"; "reports the credential choice when logged out" |
| `setup/integrations/shared/ui.test.ts` | 2 | `adam-setup/src/integrations/shared/ui.rs` | 2 | ported |  |
| `setup/integrations/shared/vercel-project.test.ts` | 2 | `adam-setup/src/integrations/shared/project.rs` | 2 | ported |  |
| `setup/integrations/shopify/setup.test.ts` | 5 | `adam-setup/src/integrations/shopify/setup.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "requires the Shopify storefront domain"; "strips the protocol and path from a storefront URL"; "rejects an invalid storefront domain after normalization"; "writes the storefront environment and a UCP channel containing the anonymous profile"; "does not advertise order support for anonymous traffic" |
| `setup/integrations/slack/setup.test.ts` | 5 | `adam-setup/src/integrations/slack/setup.rs` | 0 | partial | no case maps by name; cited adam files hold 9 tests of their own. missing: "accepts recommendations before apply"; "scaffolds portable credentials without provisioning"; "refuses missing credentials before discovery"; "resolves connector choice during prepare"; "allows the project resolver to authenticate and link Vercel Connect" |
| `setup/integrations/teams/connect.test.ts` | 3 | `adam-setup/src/integrations/teams/connect.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "parses a connector created by the Vercel CLI"; "delegates app creation to Connect and registers the trigger destination"; "reports the recovery command when trigger registration fails" |
| `setup/integrations/teams/setup.test.ts` | 1 | `adam-setup/src/integrations/teams/setup.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "delegates setup to the Connect CLI and scaffolds its connector" |
| `setup/integrations/web/setup.test.ts` | 1 | `adam-setup/src/integrations/web/setup.rs` | 1 | ported |  |
| `setup/node-engine.test.ts` | 0 | `adam-setup/src/toolchain.rs` | 0 | ported |  |
| `setup/package-manager.test.ts` | 9 | `adam-setup/src/package_manager.rs` | 0 | partial | no case maps by name; cited adam files hold 6 tests of their own. missing: "prefers the packageManager field over lockfiles"; "ignores an unknown packageManager field and falls back to lockfiles"; "maps %s to %s"; "resolves competing lockfiles in precedence order, pnpm first"; "defaults to pnpm when nothing identifies a manager"; +4 more |
| `setup/primitives/coding-agent-env.test.ts` | 2 | `adam-setup/src/primitives/coding_agent_env.rs` | 1 | partial | missing: "does not mutate the input" |
| `setup/primitives/open-url.test.ts` | 4 | `adam-setup/src/primitives/open_url.rs` | 1 | partial | missing: "normalizes valid http(s) URLs and trims surrounding whitespace"; "launches the OS opener for an http(s) URL"; "refuses any non-web scheme rather than handing it to the opener" |
| `setup/primitives/pm/process-result.test.ts` | 3 | `adam-setup/src/primitives/process_result.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "preserves split UTF-8 code points"; "bounds captured stdout without splitting a UTF-8 code point"; "distinguishes every termination kind from success" |
| `setup/primitives/pm/run.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `setup/primitives/process-abort.test.ts` | 2 | `adam-setup/src/primitives/process_abort.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "terminates on abort and escalates a child that does not close"; "removes the abort listener when the child has already closed" |
| `setup/primitives/run-pnpm.test.ts` | 17 | `adam-setup/src/primitives/run.rs`, `adam-setup/src/primitives/cargo.rs` | 13 | partial | this branch: 13 cases on the cargo runner, with a shell script as `CARGO`. Parity fixes: setup installs no longer pass `--locked` (eve `--no-frozen-lockfile`); cancellation reaches a child that holds its pipes open. adapted (pnpm/npm/bun prompt and release-age flags; cargo has neither): "supports prompt-free installs with a scoped release-age override"; "retries without auto-approval when pnpm rejects the option"; "automatically approves npm prompts and bypasses inherited release-age policies"; "bypasses inherited Bun release-age policies without passing an unsupported yes flag"; the npm/pnpm/yarn/bun rows of "maps %s to its local-binary invocation" (the cargo row is ported) |
| `setup/primitives/run-vercel.test.ts` | 17 | `adam-setup/src/deploy/driver.rs` | 9 | partial | this branch: 9 cases on the deploy drivers' `run_tool`/`capture_tool` (adam's `runVercel`/`captureVercel`), with `sh` as the tool. Parity fixes: tools spawn from the nearest existing ancestor directory; a failed `run_tool` reports eve's exit diagnostic; capture failures name the exit code or the abort; cancellation reaches a child that holds its pipes open. adapted (Windows shims, secret stdin, per-command timeouts, a capture output handler): "uses shell fallback for PATH Vercel CLI shims on Windows"; "keeps Unix invocation shell-free"; "writes supplied stdin without exposing it in argv"; "settles as a failure when the child closes stdin before secrets are written"; "runVercelCaptureStdout settles as a failure and kills a stalled child"; "captureVercel reports the timeout as a failure diagnostic, not a success"; "a clean exit before the deadline disarms the kill timer"; "routes lookup stderr through the output handler when the lookup fails" |
| `setup/project-name.test.ts` | 2 | `adam-setup/src/project_name.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "normalizes a valid project name"; "rejects %j as a project name" |
| `setup/project-resolution.test.ts` | 4 | `adam-setup/src/flows/registry_session.rs`, `adam-setup/src/project_resolution.rs` | 0 | partial | no case maps by name; cited adam files hold 13 tests of their own. missing: "parses a complete owner and project pair"; "rejects incomplete and empty pairs"; "does not carry deployment metadata across project ids"; "keeps prior project state when a deployment attempt fails" |
| `setup/provider-settings.integration.test.ts` | 4 | `adam-setup/src/provider_settings.rs` | 2 | partial | missing: "stores one normalized provider selection under .eve"; "compares connection, team, and key source before deciding whether activation is needed" |
| `setup/quit-guard.test.ts` | 7 | `adam-setup/src/prompter/quit_guard.rs` | 7 | ported |  |
| `setup/registry-setup-client.test.ts` | 3 | `adam-setup/src/registry_setup/client.rs` | 0 | partial | no case maps by name; cited adam files hold 7 tests of their own. missing: "disconnects the IPC channel after reporting a terminal outcome"; "reports expected setup blockers separately from failures"; "reports only the first terminal outcome" |
| `setup/registry-setup-completion.test.ts` | 1 | `adam-setup/src/registry_setup/completion.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "merges facts and preserves the deployment requirement" |
| `setup/runner.test.ts` | 11 | `adam-setup/src/runner.rs` | 11 | ported |  |
| `setup/scaffold/channels-catalog.test.ts` | 5 | `adam-setup/src/scaffold/channels_catalog.rs` | 5 | ported |  |
| `setup/scaffold/connections/catalog.test.ts` | 19 | `adam-setup/src/scaffold/connections/catalog.rs` | 16 | partial | missing: "uses the provider's managed service identifier"; "returns undefined for missing or unparseable input"; "returns undefined for an unknown slug" |
| `setup/scaffold/create-in-place.test.ts` | 2 | `adam-extension/src/init.rs`, `adam-setup/src/scaffold/create_in_place.rs` | 0 | partial | no case maps by name; cited adam files hold 9 tests of their own. missing: "allows source-controlled development environment manifests needed before init"; "blocks private configuration and scaffold conflicts" |
| `setup/scaffold/create/project.test.ts` | 5 | `adam-setup/src/scaffold/create/project.rs` | 1 | partial | missing: "authors a ChatGPT subscription model with the stable API"; "falls back to anthropic for an id without a provider prefix"; "derives the env var name, uppercased with non-alphanumerics folded"; "keeps generated source valid for hostile provider prefixes" |
| `setup/scaffold/extension-peer-compatibility.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `setup/scaffold/index.integration.test.ts` | 49 | `adam-setup/src/scaffold/update/channels.rs`, `adam-setup/tests/scaffold_index_integration.rs`, `adam-setup/tests/scaffold_index_ported.rs` | 17 | ported | hand-checked: every case with an adam counterpart is ported (17: Slack channel, Web Chat client crate skip/finish, extension, base/workspace-member/byok scaffolds, in-place overwrite). adapted (32; Next.js Web Chat app, npm-family package managers, Vercel framework detection): "writes the Next AI Elements Web Chat app and patches package.json"; "writes a Sign in with Vercel authenticated Web Chat app"; "overrides an incompatible node engine when adding Web Chat"; "preserves a compatible node engine when adding Web Chat"; "scaffolds Web Chat with the source app channel definition"; "scaffolds Web Chat questions as visible response forms"; "scaffolds a Web Chat Stop button with the agent cancellation API"; "writes npm dist-tags for Web Chat without semver range decoration"; "preserves existing Vercel configuration when adding Web Chat"; "scaffolds Web Chat without Vercel Services for preview-only targets"; "reports Next config files that compete with the generated Web Chat config"; "adds Web Chat build policy after an existing YAML document marker"; "preserves an existing release-age policy"; "adds Web Chat pnpm policy and a missing package pattern at the ancestor workspace root"; the 3 `isNextJsProject`, 6 `hasVercelHostFramework` and 3 `resolveVercelHostFrameworkPreset` cases; "scaffolds a standalone %s project without an AI package-manager pin"; "scaffolds a %s workspace member with root-only package fields at the workspace root"; "scaffolds under an unclaimed %s workspace directory by adding a package pattern"; "derives @types/node from the selected Node engine major"; "writes npm dist-tags without semver range decoration"; "recognizes flat channel modules and folder connection modules" (adam's `list_authored_channels` lives in `adam-cli/src/channels.rs`). this branch fixed: Slack slug normalization now keeps `_`/`-` like eve's regex; a registry-installed Web Chat client (`skip_dependency_mutation`) is finished instead of skipped |
| `setup/scaffold/update/connections.integration.test.ts` | 9 | — | 0 | missing | no adam module cites this source |
| `setup/scaffold/update/dependencies.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `setup/scaffold/update/update-connection-connector.integration.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `setup/scaffold/version-tokens.test.ts` | 5 | `adam-setup/src/scaffold/version_tokens.rs` | 1 | partial | missing: "returns stamped values untouched"; "uses concrete production integration dependency versions"; "resolves the node engine token from eve's own package.json engines.node"; "throws the unstamped error for a token with no known source" |
| `setup/scaffold/workspace-glob.test.ts` | 3 | `adam-setup/src/scaffold/workspace_glob.rs` | 1 | partial | missing: "checks whether pattern %j claims %j"; "applies negative patterns after positive matches" |
| `setup/setup-question-wire.test.ts` | 6 | `adam-setup/src/ask/mod.rs` | 1 | partial | missing: "projects selects to stable option ids without runtime values"; "projects confirms and ordinary text without runtime behavior"; "projects editable selects to separate stable keys"; "rejects recommendations that are not represented by an option id"; "exposes only the environment name for sensitive questions" |
| `setup/slack-connect.test.ts` | 5 | `adam-setup/src/slack/connect.rs` | 5 | ported |  |
| `setup/slackbot.test.ts` | 47 | `adam-setup/src/slack/slackbot.rs`, `adam-setup/src/slack/connect.rs` | 32 | partial | this branch: 32 cases on adam's direct Slack API lifecycle (manifest create, local app record, install poll, manifest request URLs). Parity fixes: progress phases run behind spinners ("Waiting for Slack setup to finish...", "Configuring Slack event delivery for this agent..."); an outer abort removes the app the attempt created; a failed installation check reports `installation-check-failed` instead of an error. adapted (Vercel Connect CLI: `connect list` JSON, cross-project connectors, parked `connect create`, exact-ref ownership proofs): "reads the `connectors` key emitted by `vercel connect list -F json` (CLI 54+)"; "does not adopt the expected UID from another project"; "does not adopt any connector when the linked project is unknown"; "does not fall back to an unrelated newest Slack connector"; "requires both uid and id to be strings"; "returns undefined for malformed input rather than throwing"; "finishes a parked create when connector details prove the workspace connection"; "retries the exact connector lookup while connect create remains parked"; "retains exact connector ownership when create fails before its lookup settles"; "warns when an outer abort has no exact connector ownership proof"; "fails closed when create returns no exact connector ref and the inventory changed"; "does not retry an aborted request when no exact connector ref was returned"; "waits for the aborted attempt to settle before cleaning up and retrying"; "reports a malformed connector detail response instead of calling it pending"; "never creates when project ownership is unknown and Slack connectors already exist" |
| `setup/validate-gateway-key.test.ts` | 4 | `adam-setup/src/credentials.rs` | 0 | partial | no case maps by name; cited adam files hold 3 tests of their own. missing: "is valid when the gateway accepts the key"; "is invalid on an authentication rejection (401 / authentication_error)"; "is inconclusive on a non-auth failure (offline, timeout)"; "rethrows when the caller's signal aborted (not a verdict on the key)" |
| `setup/vercel-api-failure.test.ts` | 5 | `adam-setup/src/deploy_failure.rs` | 1 | partial | missing: "classifies structured resource errors"; "classifies the Vercel CLI's stderr-only resource errors"; "does not infer an HTTP status from the process exit code or command text"; "recognizes an explicit SSO diagnostic from stderr" |
| `setup/vercel-deployment.test.ts` | 8 | `adam-setup/src/deploy/driver.rs` | 0 | partial | no case maps by name; cited adam files hold 5 tests of their own. missing: "resolves from the host alone, without a scope, when no source is provided"; "scopes the lookup and cross-checks the project when a source is provided"; "scopes the lookup to a selected team without requiring a project"; "derives the canonical owner id from the response, not the queried scope"; "reports a denied scope as forbidden so the caller can re-authenticate"; +3 more |
| `setup/vercel-project-api.test.ts` | 9 | `adam-setup/src/deploy/mod.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `setup/vercel-project-framework.test.ts` | 7 | `adam-setup/src/deploy/mod.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `setup/vercel-project.integration.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `setup/vercel-project.test.ts` | 51 | `adam-setup/src/flows/ensure_project.rs` | 3 | adapted | hand-checked: the `ensureLinkedVercelProject` cases have an adam deploy-target equivalent (`flows/ensure_project.rs`) and are ported: "returns the existing project link without invoking the CLI"; "links interactively and reads the resulting project link"; "fails when the interactive link does not complete". The other 48 are Vercel-specific and adapted (see PARITY.md): `vercelAuthBlockerReason` (1), `getVercelAuthStatus` (5), `requireAuth` (3), `pickTeam` spinner/selection (5), `pickProject` search/spinner/selection (12), `pickNewProjectName` (1), `assertNewProjectNameAvailable` (3), `resolveProjectByNameOrId` (2), `linkProject` incl. the framework-preset cases (13), `validateTeam` (3) |
| `setup/verified-remote-agent.test.ts` | 3 | `adam-setup/src/verified_remote.rs` | 0 | partial | no case maps by name; cited adam files hold 8 tests of their own. missing: "inspects with verified ambient credentials and returns the deployment scope"; "runs interactive authentication after an authorized origin returns 401"; "does not start Vercel authentication for an unverified origin returning 401" |
| `setup/verified-remote-client.test.ts` | 6 | `adam-setup/src/verified_remote.rs` | 0 | partial | no case maps by name; cited adam files hold 8 tests of their own. missing: "resolves scoped credentials per request after exact deployment verification"; "exposes the token failure while preserving anonymous fallback"; "preserves explicit non-authorization headers with verified ambient credentials"; "lets explicit authorization bypass ambient credential discovery"; "exposes a missed deployment lookup to callers"; +1 more |
| `setup/with-spinner.test.ts` | 5 | `adam-setup/src/prompter/spinner.rs` | 5 | ported |  |

### eve/shared

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `shared/agent-definition.drift.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `shared/atomic-write-file.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `shared/atomic-write-file.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `shared/chatgpt-model.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `shared/continuation-token.test.ts` | 2 | `adam-protocol/src/continuation_token.rs` | 0 | ported | hand-checked: consolidated in `strips_the_first_namespace_segment_only` |
| `shared/conversation-context.test.ts` | 13 | `adam-context/src/keys.rs`, `adam-protocol/src/conversation.rs` | 0 | missing | source ported, tests not |
| `shared/empty-delivery.test.ts` | 3 | `adam-tasks/src/empty_delivery.rs` | 0 | partial | no case maps by name; cited adam files hold 1 tests of their own. missing: "recognizes a standalone sentinel with optional surrounding whitespace"; "preserves message content: %s"; "rejects absent, empty, and partial sentinels" |
| `shared/errors.test.ts` | 14 | — | 0 | missing | no adam module cites this source |
| `shared/eve-route-path.test.ts` | 5 | `adam-protocol/src/routes.rs` | 5 | ported |  |
| `shared/extension-package-contract.test.ts` | 6 | `adam-definitions/src/extension.rs` | 6 | ported | this branch: all 6 cases in `adam-definitions/src/extension.rs` |
| `shared/forwarded-trace-policy.test.ts` | 6 | `adam-protocol/src/instrumentation.rs` | 1 | partial | missing: "distinguishes absence from malformed durable state"; "normalizes a valid assertion"; "rejects drop and malformed durable decisions"; "clears sampled flags for a malformed decision"; "handles the %s delivery audience" |
| `shared/gateway-service-tier.test.ts` | 3 | `adam-setup/src/boxes/model_capabilities.rs` | 1 | partial | missing: "surfaces any other authored tier as custom"; "treats absent or malformed provider options as standard" |
| `shared/git.test.ts` | 3 | `adam-self-modification/src/git.rs`, `adam-self-modification/src/identifiers.rs` | 2 | partial | missing: "uses a clean GitHub remote and brokers credentials only at the firewall" |
| `shared/guards.test.ts` | 9 | `adam-protocol/src/json.rs` | 7 | ported | this branch: JSON-applicable cases ported; isThenable / class-instance cases have no serde_json analogue |
| `shared/history-view.test.ts` | 3 | `adam-harness/src/history_view.rs` | 3 | ported | this branch: identity comparison is by value in Rust (a new-but-equal state reuses the view), so that step is exercised with a changed state; projector failure is a panic |
| `shared/instrumentation-decision.test.ts` | 2 | `adam-protocol/src/instrumentation.rs` | 0 | ported | hand-checked: consolidated in `instrumentation.rs` `reads_decisions_and_fails_closed` |
| `shared/json.test.ts` | 17 | `adam-protocol/src/json.rs`, `adam-protocol/src/json_parse.rs`, `adam-protocol/tests/shared_json.rs` | 17 | ported | this branch: 17/17; added the `parseJsonValue`/`parseJsonObject` boundary normalizer as a serde serializer (`None` = `undefined`, rejects non-finite floats, undefined array entries, oversized 128-bit ints, non-string map keys); cyclic objects, `Date`/`Map`/`Set`/class instances, symbols and functions have no `Serialize` form and assert the nearest typed input |
| `shared/map-concurrent.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `shared/memory-state.test.ts` | 8 | `adam-context/src/memory_state.rs` | 7 | partial | missing: "canonicalizes private records independently" |
| `shared/network-address.test.ts` | 8 | `adam-protocol/src/network_address.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "accepts the IPv4 loopback block, IPv6 loopback, and the localhost namespace"; "rejects wildcard binds, public hosts, and non-loopback IPs"; "accepts http(s) URLs on loopback hosts"; "rejects non-loopback hosts, non-http schemes, and junk"; "blocks non-public IPv4 and IPv6 address ranges"; +3 more |
| `shared/objects.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `shared/public-route-prefix.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `shared/rename-with-retry.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `shared/resolve-eve-binary.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `shared/result.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `shared/skill-package.test.ts` | 7 | `adam-sandbox/src/workspace.rs` | 1 | partial | missing: "generates SKILL.md and sorts package files deterministically"; "rejects unsafe names and package-relative paths"; "writes generated and sibling files into the live skill package directory"; "removes only the resolved HOME package directory"; "removes /workspace/skills only when HOME is unavailable"; +1 more |
| `shared/skill-paths.test.ts` | 8 | `adam-sandbox/src/workspace.rs` | 3 | partial | missing: "formats model-facing and fallback skill paths"; "expands a leading $HOME in model-supplied paths"; "does not treat lookalike variables or embedded $HOME as home paths"; "reads from /workspace/skills only when that root is selected"; "resolves model-facing seed paths before writing to the sandbox" |
| `shared/ulid.test.ts` | 13 | `adam-protocol/src/event_id.rs`, `adam-protocol/src/ulid.rs` | 9 | partial | missing: "throws when Web Crypto is unavailable"; "stays monotonic when the clock moves backwards"; "isolates each generator's state from the others"; "accepts values this module mints" |
| `shared/vercel-project.test.ts` | 6 | `adam-runtime/src/vercel_project.rs` | 6 | ported |  |
| `shared/vercel-services.integration.test.ts` | 12 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `shared/vercel-services.test.ts` | 9 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |

### eve/source-change

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `source-change/apply-agent-model-settings.test.ts` | 10 | `adam-source-change/src/apply_agent_model_settings.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "applies model, reasoning, and Fast mode in one in-memory edit"; "preserves sibling Gateway and provider options"; "removes provider-default reasoning and only the priority tier"; "prunes wrappers emptied by disabling Fast mode"; "refuses to overwrite a custom service tier"; +5 more |
| `source-change/apply-model-selection.test.ts` | 14 | `adam-source-change/src/apply_model_selection.rs` | 0 | partial | no case maps by name; cited adam files hold 4 tests of their own. missing: "switches a Gateway string to chatgpt() and adds its import"; "switches chatgpt() back to a Gateway string and removes its sole import"; "switches the documented no-argument chatgpt() call back to Gateway"; "normalizes an openai-prefixed chatgpt() argument when changing models"; "preserves other imports from eve/models/openai"; +9 more |
| `source-change/static-source-change.integration.test.ts` | 4 | — | 0 | missing | no adam module cites this source |

### eve/subagents

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `subagents/adapter.test.ts` | 9 | `adam-subagents/src/parent_notification.rs` | 1 | partial | missing: "forwards a required event through each nested subagent adapter hop"; "forwards authorization.completed unchanged via resumeHook"; "skips forwarding when the adapter state is invalid"; "advertises the durable public session address"; "forwards continuation HITL to the newly bound parent turn"; +3 more |
| `subagents/agent-handle-errors.test.ts` | 1 | `adam-session/src/agent_handle_errors.rs` | 1 | ported |  |
| `subagents/auth-proxy.integration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `subagents/callback-route.test.ts` | 15 | `adam-subagents/src/callback_route.rs` | 15 | ported | this branch: every case ported under eve's name at the `project_session_callback` level (the resumed hook payload is compared as JSON); `authorization.required` fixture drops a non-schema `data.url` |
| `subagents/callback-step.test.ts` | 10 | `adam-subagents/src/callback_step.rs` | 10 | ported | this branch: fixed the serialized callback being parsed leniently (now `parse_session_callback`, the strict wire schema) and `"usage": null` on failed callbacks |
| `subagents/handle-dispatch.test.ts` | 4 | `adam-subagents/src/handle_dispatch.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "steers without replacing the active turn's caller"; "supplies a new caller when continuing an idle child"; "reports a missing child without starting a replacement"; "steers a remote child without replacing its callback" |
| `subagents/handles/prompt.test.ts` | 8 | `adam-harness/src/handles/prompt.rs` | 8 | ported |  |
| `subagents/handles/store.test.ts` | 9 | `adam-harness/src/handles/store.rs` | 8 | partial | missing: "returns a valid store unchanged in shape" |
| `subagents/handles/transitions.test.ts` | 22 | `adam-harness/src/handles/transitions.rs` | 22 | ported |  |
| `subagents/hitl-proxy.integration.test.ts` | 3 | `adam-subagents/src/hitl_proxy.rs` | 1 | partial | missing: "persists adapter-state mutations across a serialize/deserialize boundary so text replies resolve against th..."; "in task mode, skips the `turn.completed` + `session.waiting` boundary so scheduled chains do not fake a wait" |
| `subagents/hitl-proxy.test.ts` | 7 | `adam-subagents/src/hitl_proxy.rs` | 7 | ported | this branch: every case ported under eve's name |
| `subagents/invocation.test.ts` | 3 | `adam-subagents/src/invocation.rs` | 1 | partial | missing: "normalizes %s to undefined"; "normalizes an absent value to undefined" |
| `subagents/parent-notification.test.ts` | 16 | `adam-subagents/src/parent_notification.rs` | 15 | ported | this branch: cases assert the exact hook payload / callback body the steps send (the steps are thin wrappers over these projections). missing: "warns and returns when the caller hook no longer exists" (behaviour lives in `SubagentChildRuntime::deliver_settled_result`) |
| `subagents/remote-dispatch.test.ts` | 32 | `adam-subagents/src/remote_dispatch.rs`, `adam-subagents/src/remote_route_url.rs` | 28 | partial | all `startRemoteAgentSession` (10), forwarded-principal (7), `continueRemoteAgentSession` (4), `cancelRemoteAgentTurn` (5) and `resetRemoteAgentSession` (2) cases; claude/test-port-subagents-2 added the header/trace-context, formatted-message, forwarded-principal and continue cases in `adam-subagents/src/remote_dispatch/tests/eve_cases.rs`. adapted: the Vercel bypass-secret case (adam has no Vercel protection bypass; `workflow_callback_url.rs`). not ported 1:1: the dynamic overlay/stream-header resolver cases (3), covered by adam-native tests and left to the dynamic remote-agent resolution work |
| `subagents/remote-route-url.test.ts` | 1 | `adam-subagents/src/remote_route_url.rs` | 1 | ported |  |
| `subagents/start-local.test.ts` | 2 | `adam-subagents/src/start_local.rs` | 2 | ported | this branch: fixed start_local addressing the candidate session instead of the continuation owner |
| `subagents/start-remote.test.ts` | 1 | `adam-subagents/src/start_remote.rs` | 1 | ported | this branch |
| `subagents/token-budget.test.ts` | 11 | `adam-subagents/src/token_budget.rs` | 11 | ported |  |
| `subagents/tool.test.ts` | 23 | `adam-subagents/src/tool.rs` | 23 | ported | all 23 `buildSubagentRunInput` cases in `tool.rs`; the declared-subagent sandbox cases use `test_support::inheriting_graph` (eve's `makeInheritingGraph`) |

### eve/svelte

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `svelte/use-eve-agent.test.ts` | 4 | `adam-web/src/agent_bridge.rs`, `adam-web/src/use_agent.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |

### eve/tasks

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `tasks/delivery-context.test.ts` | 10 | `adam-tasks/tests/delivery.rs` | 10 | ported |  |
| `tasks/delivery-policy.test.ts` | 4 | `adam-tasks/tests/delivery.rs` | 4 | ported | hand-checked: `resolves %s` and `keeps %s mandatory` rows are table-driven in `resolves_delivery_policies_by_phase` / `keeps_structured_output_and_child_sessions_mandatory` |
| `tasks/json.test.ts` | 2 | `adam-tasks/tests/json_and_tokens.rs` | 1 | partial | missing: "preserves the broad task-control output contract" |
| `tasks/session-task-cohorts.test.ts` | 3 | `adam-tasks/tests/delivery.rs` | 3 | ported |  |
| `tasks/task-inbox-token.test.ts` | 2 | `adam-tasks/tests/json_and_tokens.rs` | 2 | ported | hand-checked: both cases in `reads_an_ordinary_task_token_and_rejects_executor_suffixes` |
| `tasks/transitions.test.ts` | 3 | `adam-tasks/tests/transitions.rs` | 3 | ported |  |
| `tasks/types.test.ts` | 3 | `adam-tasks/tests/transitions.rs` | 3 | ported |  |

### eve/test (package-level)

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `eve/test/bin-bootstrap.test.ts` | 10 | — | 0 | missing | no adam module cites this source |
| `eve/test/build-profile-report.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `eve/test/client.test.ts` | 30 | `adam-client/src/client_test_eve_ports.rs` | 30 | ported | this branch: all 30 cases ported by name over an in-memory fetch mock; fixed: a `MessageResponse` could be consumed more than once (eve throws `MessageResponse has already been consumed.`), and `HandleMessageStreamEvent` was not exported |
| `eve/test/default-backend.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `eve/test/dev-request-headers.test.ts` | 11 | — | 0 | missing | no adam module cites this source |
| `eve/test/dev-send-message.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `eve/test/discover-diagnostics.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/discover-filesystem.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `eve/test/discover-manifest.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `eve/test/eve-run-stream-channel.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `eve/test/file-tool-compaction.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/glob-tool.test.ts` | 20 | `adam-tools/src/tools/glob.rs`, `adam-tools/tests/glob_tool.rs` | 20 | ported | this branch: 20/20 on the shared fake sandbox |
| `eve/test/grep-tool.test.ts` | 29 | `adam-tools/tests/grep_tool.rs` | 29 | ported | this branch: all 29 cases ported by name against `execute_grep_on_sandbox` with the shared fake sandbox |
| `eve/test/normalize-sandbox.test.ts` | 16 | `adam-sandbox/src/definition.rs`, `adam-sandbox-docker/tests/normalize_sandbox.rs` | 9 | ported | this branch: 9 ported (vercel adapted: no vercel backend); 7 unrepresentable in the typed `DefineSandboxInput`/`SandboxBackend` (non-function revalidationKey, legacy cacheKey, non-object backend, missing create, non-function prewarm, `adapter` key, non-string description). Fixed: backend factories were re-invoked by every consumer (now memoized via `lazy_backend` like eve's `lazyBackend`), empty backend names were accepted, and the revalidationKey error text differed from eve's |
| `eve/test/package-identity.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/read-file-tool.test.ts` | 18 | `adam-tools/src/tools/read_file.rs`, `adam-tools/tests/read_file_tool.rs` | 18 | ported | this branch: 18/18 inside a scoped context holding the durable read-file state |
| `eve/test/resolve-agent.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/runtime-agent-graph.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/runtime-prompt-compose.test.ts` | 8 | — | 0 | missing | no adam module cites this source |
| `eve/test/runtime-schedule-registration.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/runtime-schedule-resolution.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/runtime-subagent-registry.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `eve/test/runtime-tool-registry.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/add-to-chat.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/agent-info-route.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/app-runtime-dependencies.scenario.test.ts` | 9 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/bin-build-output.scenario.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/bundle-module-evaluation.scenario.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/cli.scenario.test.ts` | 17 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/compile-agent.scenario.test.ts` | 26 | `adam-compiler/tests/compile_agent_scenario.rs` | 15 | partial | this branch: 15 cases ported against a memory project + linked-module loader; 8 adapted (Node module-map import, `tsc` declaration check, bundler aliases, cjs/cts formats, and four untyped-config shape rejections the Rust type system enforces); not yet ported: the provided `sleep` workflow tool, mounted-extension tools, extension-variant fixture app |
| `eve/test/scenarios/compiled-artifacts-bootstrap.scenario.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/compiled-vendor-assets.scenario.test.ts` | 12 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/compiler-model-catalog.scenario.test.ts` | 12 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/cross-channel-receive.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-command-url.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-environment.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-apps.scenario.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-bun.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-chaos.scenario.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-connections.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-drain.scenario.test.ts` | 5 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-rebuild.scenario.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-shutdown.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dev-server-workflow-generations.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dynamic-tool-cold-replay.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/dynamic-tool-source-edit.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/eval-command-environment.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/eve-init.scenario.test.ts` | 11 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/file-memory-provider.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/framework-next-build.scenario.test.ts` | 3 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/framework-nuxt-build.scenario.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/framework-sveltekit-build.scenario.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/hooks-end-to-end.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/hostless-agent-workspace.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/load-agent-info-data.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/mounted-extension-authored-source.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/mounted-extension-directory-override.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/mounted-extension-installed.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/mounted-extension-no-config.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/next-entrypoint-isolation.scenario.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/nitro-bundle-report.scenario.test.ts` | 6 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/nitro-rolldown-packed.scenario.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/post-build-scripts.scenario.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/production-build-isolation.scenario.test.ts` | 4 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/public-api-portability.scenario.test.ts` | 0 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/recursive-session-result.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/remote-agent-principal-forwarding.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/runtime-loaders.scenario.test.ts` | 9 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/runtime-model-resolution.scenario.test.ts` | 6 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/runtime-sandbox-keys.scenario.test.ts` | 12 | `adam-runtime/src/sandbox_keys_scenario_tests.rs` | 12 | ported | this branch: 1:1 with an injected environment seam |
| `eve/test/scenarios/sandbox-workspace-folders.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/schedule-trigger.scenario.test.ts` | 3 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/steering.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/turn-cancellation.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `eve/test/scenarios/vercel-build-prewarm.scenario.test.ts` | 7 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/scenarios/verify-oidc.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `eve/test/vercel/next-eve-proxy.vercel.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/vercel/session-reset.vercel.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/vercel/vercel-sandbox-bundling.vercel.test.ts` | 1 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/vercel/vercel-verbose-bundling.vercel.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |
| `eve/test/write-file-tool.test.ts` | 11 | — | 0 | missing | no adam module cites this source |

### eve/tools

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `tools/approval/policies.test.ts` | 9 | `adam-model/tests/approval_policies.rs` | 8 | ported | this branch: 1:1; "requires approval without evaluating lossy input %#" is unrepresentable (Date/Map/Set/NaN cannot appear in a `serde_json::Value`); fixed `auto()` to propagate cancellation |
| `tools/definition-auth.test.ts` | 3 | `adam-runtime/tests/tool_schema.rs` | 1 | adapted | this branch: the approval-key case is ported. The other two are unrepresentable in Rust: `ToolDefinition` has no top-level `auth` field to reject, and an inline `ToolDefinition` cannot carry background execution (`ToolExecution::Background` requires a workflow, i.e. `define_workflow_tool`) |
| `tools/durable-callbacks.test.ts` | 2 | `adam-context/tests/durable_callbacks.rs` | 2 | ported |  |
| `tools/durable-schema.test.ts` | 5 | — | 0 | adapted | every case covers `defineDurableSchema` preserving zod composition, inferred transform types and frozen zod objects across serialization; adam tool schemas are plain serializable JSON Schema objects, so there is no live schema to preserve |
| `tools/framework/ask-question.test.ts` | 1 | `adam-tools/tests/provided_tools.rs` | 1 | ported | this branch: 1:1 |
| `tools/provided/agent-router.test.ts` | 7 | `adam-tools/tests/provided_tools.rs`, `adam-tools/src/tools/agent_router.rs` | 7 | ported | this branch: 1:1; evaluation answered by a mock model through a bound resolver |
| `tools/provided/sleep.test.ts` | 2 | `adam-tools/tests/provided_tools.rs` | 2 | ported | this branch: 1:1 |
| `tools/provided/web-search.test.ts` | 1 | `adam-tools/tests/provided_tools.rs` | 1 | ported | this branch: 1:1 |
| `tools/provided/workflow.test.ts` | 4 | `adam-tools/tests/workflow_tool.rs` | 3 | partial | missing: "preserves the trusted budget in the compiled definition" |
| `tools/schema.test.ts` | 17 | `adam-runtime/tests/tool_schema.rs` | 6 | adapted | this branch: adam keeps tool schemas as plain JSON Schema and validates input in the harness (`validate_tool_input_schema`), so the JSON Schema cases (validation, constraints, `$defs`, malformed-schema passthrough, null/unspecified schemas) run against it. The other 11 are zod-specific and adapted: live-schema identity, per-object validator caching, emitted-copy mutation, Zod 3 and Standard Schema serialization, `$schema` stripping and transforming-schema serialization from a live schema, and zod's conversion-subset passthrough (adam's `jsonschema` validator resolves arbitrary JSON Pointer `$ref`s, so that schema is validated rather than passed through) |
| `tools/tool-label.test.ts` | 2 | `adam-tools/tests/provided_tools.rs` | 2 | ported | this branch: 1:1 |
| `tools/workflow-definition.test.ts` | 6 | `adam-definitions/src/tool.rs` | 0 | partial | no case maps by name; cited adam files hold 2 tests of their own. missing: "infers input, output, and the workflow context"; "exposes only step-safe capabilities on WorkflowStepToolContext"; "provides progress yields and receipt projections for background workflows"; "keeps workflow capabilities off ordinary tools and top-level exports"; "rejects an uncompiled workflow tool rather than running it inline"; +1 more |

### eve/tracing

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `tracing/agent-invocation-coordinator.test.ts` | 7 | `adam-instrumentation-runtime/tests/agent_invocation_coordinator_eve_ports.rs` | 7 | ported | this branch: all 7 cases ported by name (`it.each` rows folded into loops). Porting found: a recorded nested invocation never survived a step boundary (`deserialize_invocation` required a `name` invocations never serialize), and invocation state lived in a `HashMap`, so parallel invocations read back in random order (now insertion-ordered, as eve's record is) |
| `tracing/agent-otel-attributes.test.ts` | 2 | `adam-tracing/src/agent_otel_attributes.rs` | 1 | ported | hand-checked: the non-Vercel case is ported in `eve_ports`; the Vercel `vercel.session_id` case has no adam deploy target |
| `tracing/agent-otel-content.test.ts` | 10 | `adam-tracing/src/agent_otel_content.rs` | 10 | ported | this branch: all 10 cases ported in `agent_otel_content.rs` `eve_ports` (`it.each` rows folded into loops; `Buffer`/`Uint8Array` payloads are their JSON byte-array form) |
| `tracing/agent-otel-provider.test.ts` | 67 | `adam-instrumentation-runtime/tests/agent_otel_provider_eve_ports.rs` | 67 | ported | all 67 cases ported by name. `emitAttempt` publishes the AI SDK bridge's lifecycle events directly, and assertions read the exported `SpanData`. The `projectEvent` cases call `InstrumentationProviderDefinition::project_event`, the hook the bus now applies before each handler, as eve's does. `context.with` spies become reads of the context `run_in_context` hands an operation; the bounded-activation case drops only its model-body `context.with` check (no bridge runs a model body). The background-action case reloads the whole durable context, since `preserveSerializedBackgroundTaskObservabilityState` is not ported. Porting found: serialized action/tool errors put the whole JSON object in the span status, a failed action's `error.type` ignored its `errorCode`, the gateway `generationId` never reached the step span, a sampler probe ignored activation attributes, `RuntimeTraceContext` dropped `isRemote` (a remote parent linked as local), adam had no per-provider `projectEvent` hook, an event-carried seed was not normalized to its resolved decision, a background task's serialized error lost its detail, and a workflow tool's action span was never renamed `invoke_workflow <name>` |
| `tracing/agent-otel-runtime-context.test.ts` | 4 | `adam-tracing/src/agent_otel_runtime_context.rs` | 4 | ported | this branch: all 4 cases ported in `agent_otel_runtime_context.rs` `eve_ports` |
| `tracing/agent-telemetry-contract.integration.test.ts` | 7 | — | 0 | missing | no adam module cites this source |
| `tracing/agent-trace-context-store.test.ts` | 9 | `adam-instrumentation-runtime/src/agent_trace_context_store.rs` | 8 | partial | missing: "removes terminal state" |
| `tracing/agent-trace-retention.test.ts` | 4 | `adam-instrumentation-runtime/tests/agent_trace_retention_eve_ports.rs`, `adam-tracing/src/agent_trace_span_processor_eve_ports.rs` | 4 | ported | this branch: all 4 cases ported by name; the flush/unpin case drives `AgentTraceSpanProcessor` over real SDK spans |
| `tracing/agent-trace-span-processor.test.ts` | 6 | `adam-tracing/src/agent_trace_span_processor_eve_ports.rs` | 6 | ported | this branch: all 6 cases ported by name over real SDK spans. Porting found: `on_start` never read the starting span, so a trace became owned only at `on_end`. `release_conversation` missed live traces, and children never saw `on_start`. It now reads `Span::exported_data` as eve's `onStart` reads `span.attributes` |
| `tracing/batch-span-processor.test.ts` | 10 | — | 0 | adapted | this branch: eve's hand-written batch processor backs its `traceExporter` sugar; adam destinations take span processors (`OtelIntegrationOptions::span_processors`), so batching is the author's `opentelemetry_sdk::trace::BatchSpanProcessor` (the same OTel-spec queue/batch/delay/timeout defaults, tested upstream) and adam has no module of its own to port against |
| `tracing/content-attributes.test.ts` | 8 | `adam-tracing/src/content_attributes.rs` | 8 | ported | hand-checked: all 8 cases ported by name in `content_attributes.rs` `eve_ports` |
| `tracing/content-span-processor.test.ts` | 20 | `adam-tracing/src/content_span_processor_eve_ports.rs` | 14 | ported | this branch: 14 cases ported by name (the audience `it.each` folded into one loop). Not portable: the 4 JS `Proxy` facade cases (`on_end` receives an owned `SpanData`, and `on_start` receives a live span shared by every processor), a decision that combines `emit` and `redact` (unrepresentable in the typed enum), and the `releaseConversation` passthrough. Porting found: a panicking span or attribute policy unwound through the export pipeline, where eve's try/catch drops the span or attribute |
| `tracing/conversation-context.test.ts` | 5 | `adam-tracing/src/conversation_context.rs` | 5 | ported | hand-checked: all 5 cases ported in `eve_ports` (the lone-surrogate assertion is unrepresentable in a Rust `&str`) |
| `tracing/install-instrumentation-runtime.test.ts` | 5 | `adam-instrumentation-runtime/tests/install_instrumentation_runtime_eve_ports.rs` | 4 | partial | this branch: 4 cases ported by name over the real pipeline (eve's mocked exporter drain counts are not observable). missing: "releases conversation traces after %s for %s" (adam passes conversation release an explicit processor list instead of probing authored processors) |
| `tracing/local-instrumentation-runtime-conflict.scenario.test.ts` | 1 | — | 0 | missing | no adam module cites this source |
| `tracing/local-instrumentation-runtime.scenario.test.ts` | 2 | — | 0 | missing | no adam module cites this source |
| `tracing/local-trace-reader.test.ts` | 6 | `adam-tracing/src/local_trace_reader.rs`, `adam-tui/src/trace_store.rs`, `adam-tui/src/traces/trace_conversation.rs` +1 | 0 | adapted | hand-checked: eve's cases parse OTLP `resourceSpans` segments; adam's local spool writes one flat JSON segment per span, so the cases do not port 1:1 |
| `tracing/local-trace-retention.integration.test.ts` | 11 | — | 0 | missing | no adam module cites this source |
| `tracing/local-trace-retention.test.ts` | 6 | `adam-tracing/src/local_trace_retention.rs` | 6 | ported | this branch: all 6 cases ported in `local_trace_retention.rs` `eve_ports` |
| `tracing/local-traces.test.ts` | 7 | `adam-tracing/src/local_traces_eve_ports.rs`, `adam-instrumentation-runtime/src/local_instrumentation_runtime.rs` | 7 | ported | this branch: 6 cases ported by name; `localTracePolicy` is hand-checked against `the_local_policy_admits_every_trace` (the `defaultEveAudience` half lives in adam-channel-eve). Porting found the `agent-trace-span-processor` ownership bug below |
| `tracing/otel-declaration.test.ts` | 15 | `adam-tracing/src/otel_declaration_eve_ports.rs` | 10 | ported | this branch: 10 cases ported by name. Not portable: `traceExporter` batching (adam destinations take processors), the removed `recordInputs`/`recordOutputs` options (a Rust type error), `agentRunsIntegration` (Vercel), and the 2 `instrumentations` cases (Node module patching) |
| `tracing/otel-registration.scenario.test.ts` | 12 | `adam-tracing/tests/otel_registration_scenario_eve_ports.rs` | 6 | ported | this branch: 6 cases ported by name over the process-global provider (the 2 ratio rows declare a typed `0` ratio instead of `OTEL_TRACES_SAMPLER_ARG`). Not portable: logger-to-span errors (adam logs through `tracing`), a tracer cached before registration (Rust's global tracer does not proxy), the 2 ownership-rollback cases the module does not port, and meter readers/instrumentations (not declared by adam's pipeline). Porting found: `samples_trace` never passed the activation's attributes to the sampler, and the pipeline could not take an authored sampler (`Sampler::Custom`) |
| `tracing/otel-registration.test.ts` | 12 | `adam-tracing/src/otel_registration.rs` | 6 | ported | this branch: the 6 filtering-processor cases ported over real SDK spans. Not portable: the 3 `@vercel/otel` option cases, the 2 global-slot ownership cases the module documents as not ported, and cross-registration replay dedup (adam registers one provider per process). Porting found: `on_start` recorded a started span under its parent context's trace id, which is invalid for a root span, so children of a root never waited for it |
| `tracing/sampled-trace.test.ts` | 7 | `adam-tracing/src/sampled_trace.rs`, `adam-instrumentation/src/trace_policy.rs` | 6 | ported | hand-checked: 6 cases ported in `trace_policy.rs` `eve_ports`; "fails closed when policy error reporting also throws" has no analogue (the reporter is an infallible `FnOnce`) |
| `tracing/telemetry-budget.test.ts` | 5 | `adam-instrumentation/src/telemetry_budget.rs` | 5 | ported | this branch: 5/5 (it.each variants folded into loops) |
| `tracing/vercel-runtime-span-exporter.test.ts` | 2 | — | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |

### eve/vue

| eve test | cases | adam location | matched | status | notes |
|---|---:|---|---:|---|---|
| `vue/use-eve-agent.test.ts` | 12 | `adam-web/src/agent_bridge.rs`, `adam-web/src/use_agent.rs` | 0 | adapted | Vercel/bundler/framework-specific; adam adapts (see PARITY.md) |

