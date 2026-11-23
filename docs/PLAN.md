# adam: a Rust reimplementation of the eve agent framework

## Context

[vercel/eve](https://github.com/vercel/eve) is a "filesystem-first framework for durable AI agents" written in TypeScript
(~250k LOC in `packages/eve`, deeply tied to Vercel Workflows, Vercel Sandbox, AI Gateway, and the Vercel AI SDK).
The user wants a Rust version. Decisions made with the user:

- **Scope: FULL PARITY. No subset is acceptable.** Every eve subsystem is replicated in adam: discover/compiler,
  harness/agent loop, durable workflow engine, sessions + NDJSON protocol, all channels (eve/HTTP, Slack, Discord,
  Teams, Telegram, GitHub, Linear, Twilio, chat-sdk, Linq, Photon, MCP server), connections (MCP client, OpenAPI,
  OAuth authorization), subagents/tasks, skills/memory/context, sandbox backends, schedules, approval/HITL,
  CLI (all commands) + TUI, client SDK + web framework bindings, evals + reporters, tracing/OTel + instrumentation,
  setup wizard + deploy, self-modification, source-change, ACP, extension/registry system, catalog.
  The phases below are *build order*, not scope cuts.
- **Zero TypeScript carried over.** No embedded JS engine, no vendored TS, no JS in the repo. Where eve leans on a
  JS ecosystem package (Vercel AI SDK, `@workflow/*`, Nitro, chat-sdk, shadcn registry, `@vercel/connect`, Next/Nuxt/
  SvelteKit adapters) adam implements the equivalent natively in Rust. Web-framework bindings (react/vue/svelte)
  become a Rust-hosted web client (WASM via leptos/yew/dioxus) rather than JS packages.
- **Tools:** written in Rust, compiled in. An agent directory is a cargo crate; `tools/*.rs` + a `#[tool]` macro.
- **Deploy target:** self-hosted single static binary + SQLite (and Postgres) for durability. No Vercel dependency.
  Model calls via provider APIs directly (or any OpenAI/Anthropic-compatible gateway).
- **Structure:** one crate per component in a cargo workspace, named `adam`, in `/Users/andrew/code/adam` (empty).

A reference clone of eve is at
`/private/tmp/claude-501/-Users-andrew-code-adam/3fa4dedc-b6fe-4119-ad22-d1d20850174f/scratchpad/eve` (scratchpad;
re-clone with `git clone --depth 1 https://github.com/vercel/eve.git` if it's gone).

## Reference findings from the eve clone (what adam must reproduce)

Sizes: `packages/eve/src` is 249,905 non-test lines + 256,354 test lines (1:1). Line-weighted breakdown:
core loop 16% · channels 13% · setup/deploy/self-mod 11% · TUI 9% · evals+tracing 7% · discover/compiler 5% ·
CLI 5% · Nitro host 5% · sandbox 3% · framework adapters 3% · client SDKs 3% · durability bindings 2.5% ·
protocol 1.3% · misc/shared 13%.

### Pipeline (eve) → mapping (adam)
```
authored dir ──discover──▶ AgentSourceManifest v15 (pure fs scan, JSON)      → adam-discover (1:1 port)
             ──compile───▶ CompiledAgentManifest v50 + module-map.mjs          → adam-compiler + #[tool]/#[agent] macros + cargo build
             ──runtime───▶ resolved agent graph; Nitro host; @workflow/* steps → adam-runtime + adam-host (axum) + adam-workflow (own engine)
             ──HTTP──────▶ /eve/v1/* NDJSON stream                             → adam-protocol (wire-compatible)
```

### Filesystem grammar (from `discover/filesystem.ts:145-232`, `discover/grammar.ts:119-149`)
Project resolution walks upward: `agent/` nested under a project root (`package.json`/`vercel.json` → in adam: `Cargo.toml`
or `adam.toml`), or flat root, or `agents/<name>/` workspace. Agent id from package name / dir basename.
Slots at agent root: `agent.*`, `instructions.md|.*|instructions/`, `system.md` (deprecated), `tools/**` (recursive,
`billing/refund → billing-refund`), `channels/**`, `connections/<n>.*|<n>/connection.*`, `skills/<n>.md|<n>/SKILL.md`,
`schedules/**.{rs,md}` (slashes kept), `subagents/<id>/` (recursive agent dir) or `subagents/<id>.*` (remote/workspace),
`hooks/**`, `memory.*|memory/<slot>.*`, `sandbox.*|sandbox/sandbox.*`, `sandbox/workspace/**`, `extensions/<ns>.*`,
`lib/**`, `instrumentation/<n>.*`; `evals/**/*.eval.*` + `evals/evals.config.*` at the app root.
Ignored dirs: `.devtools .eve .next .output .vercel node_modules` (adam adds `target`).
Slug patterns: tool/hook/extension `^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`, connection `^[a-z][a-z0-9-]{0,63}$`,
channel `^(\.?[a-z][a-z0-9-]{0,63}|\[[a-zA-Z][a-zA-Z0-9_]{0,63}\])$`. Local subagents forbid `channels/`, `schedules/`.
Diagnostics are stable string codes (`discover/module-slot-collision`, `compile/reserved-route-collision`, ...).

### Markdown formats (`internal/helpers/markdown.ts`) — language-neutral, port exactly
- Skill `SKILL.md`: YAML frontmatter, `description` required (packaged) / derived from first line (flat); `license`, `metadata`.
- Schedule `.md`: frontmatter `cron` required; body is the prompt; `run` key is an error.
- Instructions `.md`: no frontmatter; whole body → `{content, role:"system"}`.

### Composition algebra (`compiler/source-graph.ts`)
Layers `framework-default(0) < extension-package(1) < extension-override(2) < application(3)`; forms `derived(0) < direct(1)`.
Canonical slot = logical path minus ext, collapsing `connections/<n>/connection`, `sandbox/sandbox`, `skills/<n>/SKILL`.
Highest wins; losers recorded as shadowed; ties error. Framework defaults are real sources: `tools/{bash,read_file,
write_file,todo,web_fetch,load_skill,connection_search,ask_question,task_cancel,task_wait,web_search}`, root-only `tools/agent`,
`channels/eve`, `channels/home`. `disable_tool()`/`disable_route()` sentinels delete slots. `connection_search` cannot be
disabled; `task_cancel` and `task_wait` cannot be reimplemented. Extension contributions namespaced into 2nd path segment: `tools/crm__search`.

### Compiled manifest essentials (`compiler/manifest.ts`, strict zod → serde with `deny_unknown_fields`)
Flattened node tree: root `__root__`, children `parent::sourceId`. `bindings: Record<sourceId, {backing, logicalPath, owner,
usage:{compile, runtimeEntry}}>`. Static things baked: instructions `{content, role}`, skills `{markdown, description,
metadata}`, schedules `{cron, markdown, hasRun}`, tools `{inputSchema: JSON Schema, outputSchema?, hasExecute,
requiresApproval, hasModelOutputProjection}` + `CompiledToolBehavior {availability[], handling, shape:{lifetime, suspend},
presentation?}`. `channelRoutes: {effective, preflight, shadowed}` fully resolved route plan with `[param]`/`:param`
overlap detection + CORS preflight derivation. `config: {model:{id, routing:{gateway|external}}} | {dynamicModel}`.
Artifacts under `.eve/` (adam: `.adam/`): `discovery/agent-discovery-manifest.json`, `discovery/diagnostics.json`,
`compile/compiled-agent-manifest.json`, `compile/compile-metadata.json` (sha256s, status ready|failed), module map.

### Public definition API (to become Rust traits/macros)
- `defineAgent {description?, model: string|dynamic, modelContextWindowTokens?, modelOptions?, reasoning: provider-default|
  none|minimal|low|medium|high|xhigh, limits:{sessionTimeoutMs (default 30d), maxInputTokensPerSession (40M), maxOutput..,
  maxTokenCostUsd..}, compaction?, defaultTools (true), tool (true), outputSchema?, experimental:{workflow:{
  modelCallsPerStep=1, retention, world}}, build?}`. No `name` field ever.
- `defineTool {description, inputSchema, outputSchema?, execute(input, ctx) -> T | Stream<T>, approval: auto|always|once|
  never|fn, approvalKey?, label:{start,delta?,complete?}, toModelOutput?, availableInSubagents (true), execution?:
  "background"}`; `ToolContext = SessionContext + {abortSignal, callId, toolName, getToken, requireAuth}`.
- `defineChannel {routes[], receive?, deliver?, state?, context?, cors?, events?{22 keys}, fetchFile?, metadata?,
  audience?, turnPolicy?, kindHint?}`; routes `{method: GET..OPTIONS|WS, path (verbatim app URL), handler(args:{from,
  resolveSession, attachSession, to, params, waitUntil, requestIp})}`.
- `defineSchedule {cron, markdown} | {cron, run(args:{to, waitUntil, appAuth})}`.
- `defineSkill {description, license?, markdown, metadata?, files?}`; `defineInstructions {content, role?}`.
- `defineHook {events: {<33 protocol events|'*'>: fn}}` observe-only.
- Subagents: local dir (`description` required), `defineDynamic`, `defineRemoteAgent {url, path="/eve/v1/session",
  description, auth?, headers?, forwardPrincipal?, outputSchema?, tool?}`, `defineWorkspaceAgent {name, transport?}`.
  Model-facing subagent tool input: `{message, agentId?, outputSchema?}`.
- `defineDynamic {events: session.started|turn.started|step.started}` sentinel available for agent model, tools, skills,
  instructions, connections, subagents.
- Memory (`defineMemory`), sandbox (`defineSandbox`), extensions (`MountedExtension`), instrumentation, connections
  (`defineMcpClientConnection`, `defineOpenAPIConnection`, `defineInteractiveAuthorization`).

### Prompt assembly (`runtime/prompt/compose.ts:34-43`)
`[instructions blocks] + [workspace block] + [PARALLEL_ACTION_INSTRUCTION if tools] + [AGENT_MESSAGING_INSTRUCTION if
subagents] + [connections blocks] + [skills list]`. Instructions: system-role only, joined `\n\n`, block titled
`Instructions (<name>)`; flat file first, then `instructions/` dir sorted by filename. Skills never inlined: one line each
`- <name>: <description> (path: $HOME/.agents/skills/<name>/SKILL.md)`; body fetched via `load_skill`.
User-role instructions are appended to durable history once at session start.

### HTTP surface (`protocol/routes.ts`) — wire-compatible target
`/eve/v1/{health,info}`, `POST /eve/v1/session`, `POST /eve/v1/session/:id` (send), `.../{cancel,compact,clear,reset}`,
`GET .../stream` (NDJSON `application/x-ndjson`, resumable via tail-index header + control-version query),
`.../:pid/subagents/:callId/:cid/stream`, `/eve/v1/callback/:token`, `/eve/v1/connections/:name/callback/:attemptId/:token`,
`/eve/v1/task-input/:token`, `/eve/v1/cron/:token`, dev: `/eve/v1/dev/schedules/:id`, `/eve/v1/dev/runtime-artifacts{,
/rebuild,/suspend,/resume}`. Workspace agents mount at `/eve/<name>/v1/...`. Client reconnect policy: idle 15s, retry
statuses 404/409/425/500/502/503/504, 12 open retries / 5 idle retries, exp backoff to 5s.
`protocol/message.ts` (1,848 lines) is THE event schema; port it first and verbatim. Stream event vocabulary a channel
can hook: approval.candidate/settled, context.cleared, compaction.requested/completed, turn.started/failed/completed/
cancelled, actions.requested, action.partial/result, message.completed/appended, reasoning.appended/completed,
input.requested, session.failed/completed/waiting, authorization.required/completed.

### Everything else eve ships (all in scope for adam)
- **CLI** (`cli/run.ts:105-380`, commander): `init, dev [url], build, start, deploy, link, eval, acp [url], logs show|ls,
  traces [id]|ls, info, set, channels list, extension init|build, add + registry *, integration *, invoke, telemetry *`.
  Bare `eve` → dev or init. Dev server: chokidar watcher (120ms debounce, awaitWriteFinish 160ms), rebuild transaction with
  outcomes `unchanged|runtime|structural`, candidate worker built while old serves, swap worker then generation pointer;
  in-flight sessions keep old snapshot. TUI is hand-rolled ANSI, 21,903 lines (`terminal-renderer.ts` 5,465): slash
  commands, typeahead, model/provider pickers, HITL approval panels, subagent panes, todo panel, trace viewer, MCP status,
  remote auth, embedded setup wizard, `/deploy`; tested by 18 scripted terminal scenarios.
- **Channels** (`public/channels/`, 25k lines): slack 7.6k (own API client, Block Kit, interactions, HITL, live activity
  posts, attachments), github 3.9k (App auth + webhooks), teams 2.7k, telegram 2.4k, discord 2.0k (ed25519 verify, HITL),
  linear 1.9k, twilio 1.3k, chat-sdk 0.9k, linq, photon (iMessage), `auth.ts` 1.2k (HMAC/ECDSA JWT, OIDC, basic, none),
  `mcp.ts` (publish agent as MCP Streamable-HTTP server), `upload-policy.ts`. Channel adapter state is JSON-snapshotted at
  durable step boundaries and behavior re-attached from a registry on rehydration.
- **Connections**: MCP client (Streamable-HTTP then SSE fallback, per-connection-per-session lazy, tool metadata cache),
  OpenAPI → toolset, scoped authorization/token eviction, interactive OAuth suspends workflow and resumes via hook token.
  Catalog (`packages/eve-catalog`, one 1,166-line file): integration identity registry `{slug,name,kind: channel|
  connection|extension|instrumentation|memory, tagline, surfaces, mcp?, openapi?}` → adam: a TOML data file.
- **Setup** (22k): interactive onboarding state machine ("boxes"/flows: login, provider, model, model-login, chatgpt-auth,
  link, deploy, registry, install-cli), Vercel REST project/deploy, Slack app provisioning, per-integration provisioning +
  codegen of `connections/*` / `channels/*` files, scaffold (embedded web template). adam replaces Vercel-specific flows
  with self-host equivalents (Docker/fly/systemd) but keeps the wizard architecture.
- **Self-modification** (4k): agent edits own source in a git workspace inside a sandbox with network policy; proposals;
  GitHub PR publisher; built-in extension exposing `edit_file, publish, registry_add, search_registry, search_models`.
- **Source-change** (0.8k): AST-surgical edits to `agent.*` for `set --model` and TUI picker → adam uses `syn`/`ra_ap_syntax`
  or a TOML config file for model selection.
- **ACP** (0.6k): Agent Client Protocol v1 over stdio bridging initialize/newSession/prompt/cancel to the NDJSON client.
- **Evals** (6.9k): `defineEval({tags, description, test(t)})`, discovery `**/*.eval.*`, assertions `expectOk, succeeded,
  parked, messageIncludes, calledTool(name,{input,output,count,status}), notCalledTool, toolOrder, maxToolCalls,
  calledSubagent, loadedSkill, eventOrder, eventsSatisfy, outputEquals/Matches, noFailedActions, judge(criteria)`; scores
  `gate/soft/atLeast`; session control `send, start, respond, requireInputRequest, cancel, dispatchSchedule,
  attachSession, watchTurn, fetch`; reporters console, junit, braintrust, datadog; deterministic mock model.
- **Tracing/instrumentation** (11k): OpenTelemetry spans, content redaction span processor, local `.eve/` trace store +
  retention, `eve traces` viewer; user-facing lifecycle hooks, native events, channel delivery instrumentation, Datadog.
- **Client SDK** (5.5k) + react/vue/svelte (~250 each): NDJSON parser, reconnect/resume, message reducer folding events
  into a UI message tree, framework-agnostic store. Web framework adapters next/nuxt/sveltekit/vercel just mount `/eve/v1`.
- **Sandbox** (8.5k): backends vercel, docker, just-bash, microsandbox; workspace seeding; skills mounted at
  `$HOME/.agents/skills`.
- **Registry** (shadcn-style `eve add`), extension packaging (`extension init|build`), buzz-acp-adapter proxy.
- **Tests**: unit (fs/spawn/net stubbed), integration, scenario (real servers/builds), e2e fixtures (38 capability-named
  agent apps + evals, `e2e/matrix.json` models × worlds), TUI scripted scenarios.

### Runtime architecture (`execution/`, `harness/`, `tasks/`, `subagents/`)
- **A session is one long-lived durable workflow run** (`execution/session/entry.ts:48`) that executes turns inline;
  `sessionId == runId`. Ingress = `Runtime` facade (`channel/types.ts:612-662`): `createSession, dispatchSession,
  dispatchContinuation, resolveContinuation, getEventStream(startIndex), getStreamTailIndex`. Send/cancel/etc. are
  *hook resumes* into the session's inbox (`execution/session-inbox/`), hook tokens deterministically derived from
  session id / continuation token.
- Loop: `runSessionLoop → runTurn → loop { turnStep("use step") → runSessionStep → adapter.deliver → hydrate →
  runModelCallBatch(modelCallsPerStep) → tool-loop harness (ONE model call + inline tools, `stopWhen: isStepCount(1)`)
  → cursor.apply(result); if park & pending coordination → dispatchCoordinationStep + waitForRuntimeActionResults }`.
  eve owns the loop; the model SDK only ever runs one step. Compaction is the only other model call site.
- **Durable step contract** (`execution/session/turn-step-types.ts:24-78`):
  `TurnStepInput {input: {control?: clear|compact, delivery?: DeliverHookPayload, runtimeResults?}, sessionWritable,
  serializedContext, sessionState}` → `DurableStepResult = ({action: continue|done, output?, isError?, usage?} |
  {action: cancelled|steered} | {action: park, authorizationAttemptIds?, hasPendingAuthorization, hasPendingInputBatch,
  pendingCoordinationCallIds?, settled?}) & {serializedContext, sessionState, backgroundTasks?, ...}`.
- **Durable session state** (`execution/durable-session-store.ts:10-75`): `DurableSessionState {version:1, sessionId,
  continuationToken, hasProxyInputRequests, emissionState, snapshot: {history: ModelMessage[], limits, outputSchema,
  state: SessionStateMap (authored + `eve.agent.handles`, task index), sandboxState (ids only), taskId, agent:{system},
  compaction:{lastKnownInputTokens, lastKnownPromptMessageCount}}}`. History lives inside the snapshot; no message table.
  `serializedContext` = serialized ALS context (auth, initiator auth, mode, capabilities, parent session, title, ...).
- **Workflow engine contract to implement in Rust** (replaces `@workflow/*` "World"): run start pinned to a deploymentId
  (reject "" / "latest"); replayable step results (memoized by step index); hooks = capability tokens with
  `createHook/getHookByToken/resumeHook/dispose`; per-run append-only byte streams with absolute indices + tail index
  (`getReadable({startIndex})`, `getWritable()`); queues; timers/sleep; retention; serde (eve uses devalue+zstd; adam
  uses serde_json/CBOR). Stable workflow ids `workflow//eve//<name>` (no version stamp). Workflows: session entry,
  workflow-tool run (background/blocking), session timeout, activity collector, subagent execute, agent router, sleep,
  dynamic workflow tool. ~59 step bodies. **Because a Rust engine can give streams independent of run lifetime, the
  deployment-handoff/stream-anchor mechanism (`execution/session/handoff*.ts`) is not needed** (eve's doc says so).
- Session commands (`channel/types.ts:205-231`): `send{payload, auth?, caller?, title?, delivery?, requestId?,
  taskDeliveryId?, turnPolicy: steer|queue}`, `cancel{taskId?, tasks?, turnId?}`, `compact`, `clear`, `reset{reason?}`.
  Inbox payload kinds: `clear|compact|deliver|runtime-action-result|session-timeout|subagent-authorization-event|
  subagent-input-request`. Undecodable payloads fail loudly. Steering = abort in-flight generation, re-run with new input.
  RunMode `conversation|task`. Default session timeout 30d. Limits default 40M input tokens.
- Streaming: NDJSON, headers `x-eve-session-id`, `x-eve-stream-format: ndjson`, `x-eve-stream-version: 25`,
  `x-eve-stream-tail-index`; `?startIndex=N` (negative = tail-relative); leased mode `?streamControlVersion=1`: blank-line
  heartbeat every 10s, hard 60s lease, then `{ "$eve": "stream.lease-ended", "version": 1 }`. Old-version events
  normalized on read (`protocol/message-version.ts`).
- **Event union (stream v25, `protocol/message.ts:755-792`), every event `{type, data, meta:{id, at, deliveryIds?}}`:**
  action.input.appended, approval.candidate, approval.settled, context.cleared, compaction.completed/requested,
  authorization.completed/required, message.appended/completed/received, reasoning.appended/completed,
  session.completed/failed/started/waiting, result.completed, subagent.called/event/completed/started,
  actions.requested, input.requested/resolved, action.partial/result, step.completed/failed/started,
  turn.cancelled/completed/failed/started. `data` carries `{sequence, stepIndex?, turnId}` almost everywhere.
  Request body: `{message: string|UserContent, clientContext?, context?, outputSchema?} | {inputResponses: InputResponse[], ...}`. `context` (adam addition) is durable caller context;
  `[HOST CONTEXT]` is neutralised in eve user `message` text and free-text `inputResponses`.
  Action types (`shared/action-types.ts`): requests `load-skill | remote-agent-call | subagent-call | tool-call |
  workflow-tool-call`; results `load-skill-result | subagent-result (child|dispatch-failure) | tool-result`.
  Input requests (`shared/input.ts`): `{kind: question|session-limit|tool-approval, action, prompt, requestId, display?:
  confirmation|select|text, options?, allowFreeform?}`; responses `{requestId, optionId?, text?}`.
- Model layer: eve uses AI SDK v6 `ToolLoopAgent` with `stopWhen: isStepCount(1)`; AI Gateway default, direct provider
  fetch for OpenAI/Anthropic/Google. adam needs a streaming provider client (Anthropic Messages, OpenAI Responses/Chat,
  Google, OpenAI-compatible gateways incl. Vercel AI Gateway by URL+key) with tool calling, reasoning levels, provider
  options, usage incl. cache read/write + cost. Model-call recovery pipeline: invalid tool-call input repair, missing tool
  result backfill, unsupported provider tool recovery, empty response recovery, retries. `models/auto` LLM-router.
- Tools at harness level (`harness/execute-tool.ts:18-46`): `{name, description, inputSchema, outputSchema?, execute?
  (input, opts) -> value | Stream, executeInput?, execution?: background, approval?, approvalKey?, label?, behavior?,
  frameworkAction?: load-skill, runtimeAction?, availableInSubagents?, rootOnly?, nodeId?, workflowId?, toModelOutput?}`.
  Streaming tool output → `action.partial`. AuthorizationSignal returned by a tool is stashed and replaced by an opaque
  pending marker so OAuth URLs never enter history. Background tools register in a batch and return a task receipt.
- Approval (`approval/definition.ts`): two-phase. Request policy → `not-applicable|approved|denied|user-approval`
  (+reason); response policy `(ctx with responder auth) → allowed | rejected{reason}`. Park is durable: `action: park,
  hasPendingInputBatch`; the session waits on its inbox. Task mode without `capabilities.requestInput` fails fast.
- Sandbox: exactly one per agent at `/workspace`; backends vercel (only on Vercel), docker, microsandbox, just-bash
  (pure interpreter over virtual FS). Session persists `{backendName, metadata, sessionKey}` only; live handles cached
  per process and rehydrated per step. Template prewarm (bootstrap + seed → snapshot). Network policy.
  adam: docker, a pure-Rust bash interpreter over a virtual FS (brush-shell or own), firecracker/microVM later, plus
  a `process` backend (host subprocess in a temp dir) for dev.
- Tasks kernel (`src/tasks/`, executor-neutral): `TaskStatus working|input_required|completed|failed|cancelled`,
  `TaskCommand reject-dispatch|cancel|require-input|ready|answered`, opaque `TaskInputRequest = JsonValue`,
  deterministic `deriveTaskId({callId, parentSessionId, parentTurnId})`, `deriveTaskInboxToken`. Admission barrier:
  parent commits task index first, then sends `ready`. Keep this crate free of subagent concepts (import guard).
- Subagents: local child = sibling workflow run with own session/stream (`start-local.ts`); remote = HTTP POST to
  `<url>/eve/v1/session` with callback + traceparent/baggage, reply via `/eve/v1/callback/:token`; local reply via hook
  token. `TurnCaller {callId, subagentName, taskId?, replyTo: hook{token} | callback{token,url}, activityObserver?}`.
  Handles in session state `eve.agent.handles` with phases starting/running/parked; persistent child sessions default.
  Child HITL proxied to parent stream verbatim; answers routed via `/eve/v1/task-input/:token` without a parent turn.
  Error classes AGENT_BUSY/MISMATCH/UNREACHABLE. Token budget flows parent→child.
- Persistence: no eve-owned DB; everything is the World. Memory files: `MemoryDocumentBackend` with optimistic
  `expectedVersion` + conflict error (fs, in-memory, lazy, blob). Model credentials in OS keychain. Traces on disk.
- Dynamic tools/instructions/skills/models: resolvers keyed on `session.started|turn.started|step.started`, scopes
  step > turn > session; callbacks and schemas made durable (`tools/durable-callbacks.ts`, `durable-schema.ts`).

---

# Design

## Global decisions (resolve every cross-slice question once)

1. **Authored slots are linked by `build.rs`, not reflection.** The agent crate's `build.rs` calls `adam_build::agent()`, which
   runs `adam-discover` over `agent/`, writes the discovery manifest to `OUT_DIR`, and generates `modules.rs`: a module tree
   (`#[path = "<abs>/agent/tools/get_weather.rs"] pub mod get_weather;`) plus a `static MANIFEST: LinkedManifest` table
   of `(logical_path, fn() -> Export)` per node and embedded markdown/skill/workspace resources (`include_str!`).
   `adam::main!()` includes it. Proc macros (`#[adam::tool]`, `adam::agent!`, `adam::channel!`, ...) only validate item
   shape and expand to one uniform `pub fn __adam_default() -> adam::Export`. No `inventory`/`linkme` for user slots.
   `inventory` is allowed for framework-internal registrations only (context keys, durable-callback ids, approval policies).
2. **Compilation is two-tier.** Tier 1 (build.rs, pure fs): discovery manifest v15, diagnostics, markdown lowering, resources.
   Tier 2 (inside the built binary, `<bin> adam-compile` and at boot): call the side-effect-free `__adam_default()`
   constructors to freeze descriptions, `schemars` JSON schemas, routes/CORS, approval flags, and dynamic source bindings → compiled
   manifest v50. No user code runs under `cargo build`; nothing with side effects runs at manifest compile.
3. **One binary, supervisor dev loop.** `adam dev` is a supervisor (public port, reverse proxy, watcher, dev routes, TUI).
   Rebuild outcomes: `unchanged` / `runtime` (markdown, skills, workspace, env: overlay generation swapped in-process,
   no cargo) / `structural` (any `.rs`/Cargo change: `cargo build --profile adam-dev` of a candidate worker while the old
   one serves; health check; proxy swap = commit; drain old worker; it releases run leases; sessions resume at the next
   step boundary from SQLite).
4. **Own durable engine (`adam-workflow`), replay-based like `@workflow/core`.** Bodies are deterministic `async fn`s that
   only touch the world through `WorkflowCtx` journaled ops (`step`, `now`, `random_bytes`, `sleep_until`, `create_hook`,
   `hook_events`, `start_run`, `cancel_run`, `stream_writer`). Steps are at-least-once, memoized by `name#n` call id.
   Per-run append-only streams outlive the run, so eve's deployment-handoff/stream-anchor machinery is dropped.
5. **Deployment pinning stays**, as `build:<hash(manifest+binary)>` in prod / `dev:<generation>` in dev, with a
   `DeploymentPolicy { takeover: Compatible (default) | Always | Never }` so a replaced binary can adopt runs whose
   manifest hash matches.
6. **`Runtime` ingress trait and command/payload types live in `adam-channel`** (eve `channel/types.ts`); wire structs in
   `adam-protocol`; `adam-session` implements `Runtime`. `adam-context` is a leaf crate so channels never depend on the
   whole runtime.
7. **`adam-session` absorbs eve `execution/`** (session entry, inbox, turn loop, turn step, cursor, steps, workflow tools,
   tasks composition); splitting it from "execution" creates cycles. Modules mirror eve files one-to-one for reviewability.
8. **Own LLM client (`adam-model`).** No existing crate (genai, rig, llm-connector, async-openai) delivers tool-argument
   deltas, Anthropic cache_control + cache usage, Responses API reasoning, provider options passthrough, and cost together.
9. **Model selection is authored in `agent.rs`** and edited by `adam-source-change` (syn span-based literal replacement,
   `bail` on anything computed), for `adam set --model` and the TUI picker. Not `adam.toml`. (Resolves a disagreement
   between the tooling and setup designs.)
10. **Sandbox default chain:** docker → microvm → shell (pure-Rust bash via `brush-core` over a `cap-std` jail, the just-bash
    equivalent). `process` backend (host subprocess in a scratch dir) only with `ADAM_SANDBOX=process` or under `adam dev`.
    A new `adam-sandbox-egress` TLS-terminating proxy gives per-domain network policy + header injection on every backend.
11. **OAuth broker (`adam-oauth`) replaces Vercel Connect:** stable redirect `<public_url>/eve/v1/oauth/callback` +
    `state`-indexed pending table that bridges to eve's per-attempt hook route; PKCE; RFC 9728/8414/7591 discovery + DCR for
    MCP servers; encrypted SQLite token vault keyed by session principal; single-flight refresh.
12. **Web UI is Leptos (CSR) compiled to WASM**, served by `adam-host`; framework adapters (next/nuxt/sveltekit/vercel)
    become `adam-axum` (mount the router as a tower service). **Flag:** wasm-bindgen emits a small generated JS glue file
    and `index.html` needs one `<script type="module">`. This is a build artifact, not carried-over TypeScript; the plan
    treats it as acceptable. The only zero-JS alternative is no browser UI.
13. **Wire names stay `eve`.** Routes `/eve/v1/*`, headers `x-eve-*`, context keys `eve.*`, manifest `kind` strings,
    hook tokens `eve:inbox:v1:...` are kept verbatim so eve clients, recorded fixtures, and goldens work unchanged.
14. **Import-direction guards** enforced by an `xtask check-deps` + `cargo deny bans`: `adam-tasks` depends only on
    `adam-protocol`; `adam-definitions/discover/compiler/macros/source-change` never depend on tokio/runtime/host; nothing
    in the integrations slice depends on `adam-host`; workflow bodies live under `mod workflow_bodies` with clippy
    `disallowed-methods` (SystemTime, tokio::time::sleep, rand, env, reqwest).

## Workspace layout

```
/Users/andrew/code/adam/
├── Cargo.toml                 # [workspace] members = ["crates/*", "xtask"], resolver = "3"
├── rust-toolchain.toml        # stable, edition 2024
├── deny.toml, clippy.toml, .cargo/config.toml (lld/mold if present)
├── xtask/                     # check-deps, goldens refresh, e2e matrix, release
├── crates/                    # one crate per component (below)
├── fixtures/                  # eve fixture trees + captured JSON/NDJSON goldens (no .ts executed, ever)
├── e2e/fixtures/<38 agents>/  # eve's e2e agents re-authored in Rust + their evals
├── sandbox/Dockerfile         # adam-sandbox-base image
├── docs/                      # ported eve docs (mdx → md), shipped in the `adam` crate for coding agents
└── templates/                 # init/scaffold templates (minijinja)
```

## Crate map (DAG; arrows = depends on)

| Crate | Responsibility | eve source | Key deps |
|---|---|---|---|
| **Foundations** | | | |
| `adam-protocol` | v25 event union (34 variants), request bodies, session commands, inbox payload union, action types, input requests, routes/headers, NDJSON codec, event ids, message-version normalization, traceparent/baggage, activity v1 | `protocol/*`, `shared/{action-types,input,token-usage,...}`, wire half of `channel/types.ts` | serde, ulid, chrono, bytes |
| `adam-definitions` | Authored definition data types (`AgentDefinition`, `SkillDefinition`, `ScheduleDefinition`, `Approval`, `ToolLabel`, `DynamicDefinition`...), the `Export` enum, `ToolExport`/`ChannelExport`/... traits, `LinkedManifest`/`LinkedNode`/`LinkedModule`/`LinkedResource`/`ExtensionPackage` | `public/definitions/*`, `shared/*-definition.ts`, `tools/definition.ts` | serde, schemars, futures-core |
| `adam-context` | Keyed durable + virtual context (`Ctx`, `ContextKey<T>`, `serialize/deserialize_context`), `tokio::task_local` ambient, framework context providers (create/commit/rollback/decorate), `SessionContext`, `DurableCallbackRef` | `context/*`, `tools/durable-callbacks.ts` | inventory, parking_lot |
| `adam-tasks` | Executor-neutral task kernel: status machine, commands, views, `derive_task_id`, inbox tokens, delivery policy, notifications | `tasks/*` | sha2 (→ protocol only) |
| `adam-approval` | Two-phase approval types + policies `always/never/once/auto` with durable refs | `approval/`, `tools/approval/policies.ts` | → protocol, context |
| `adam-model` | Own streaming LLM client: Anthropic, OpenAI Responses + Chat, Gemini, OpenAI-compatible/Vercel AI Gateway by URL, Ollama; `ModelStreamPart`, `ModelMessage`, usage + cost (`pricing.toml`), prompt-cache policy, `ModelResolver`, catalog, `mock`/scripted models, `evaluate`, `auto` router | `runtime/agent/*model*`, `models/auto.ts`, `ai/evaluate.ts`, `evals/mock-model.ts`, `harness/{messages,prompt-cache,provider-tools}` | reqwest, eventsource-stream, jsonschema, backon |
| `adam-catalog` | Integration identity registry as embedded `catalog.toml` + typed loader (+ OAuth provider defaults) | `packages/eve-catalog` | toml (leaf) |
| **Authoring & build** | | | |
| `adam-discover` | 1:1 port: project resolution, slot classifier, slug regexes, recursive walker (icu_collator ordering), markdown lowering, skill packages, extensions locator (`cargo metadata`), diagnostics, discovery manifest v15 + `.adam/discovery/*`; `ModuleGrammar::{rust(), eve()}` presets | `discover/*`, `internal/helpers/markdown.ts` | serde_yaml, regex, icu_collator, cargo_metadata, indexmap |
| `adam-compiler` | Composition algebra, default-tool policy, extension namespacing, channel route plan, normalizers, compiled manifest v50 (`deny_unknown_fields`, zod key order), artifacts + compile-metadata sha256s, workspace resources; `ModuleNamespaceLoader` trait with `LinkedLoader` (real) and `JsonLoader` (goldens); framework source registry (`eve:defaults`, `eve:root-defaults`, memory wrapper template) | `compiler/*`, `framework/sources/*` | sha2, indexmap |
| `adam-macros` | `#[tool]`, `#[workflow_tool]`, `agent!`, `channel!`, `schedule!`, `skill!`, `instructions!`, `hook!`, `memory!`, `sandbox!`, `mcp_connection!`, `openapi_connection!`, `interactive_authorization!`, `subagent_remote!`, `subagent_workspace!`, `dynamic!`, `mount!`, `disable_tool!`, `disable_route!`, `#[eval]`, `eval_config!`, `main!`, `extension!` — all expand to `__adam_default()` | `defineX` functions | syn, quote (no adam deps) |
| `adam-build` | `[build-dependencies]` crate: `agent()`, `extension()`, `evals()` — run discovery, emit `modules.rs` + `LinkedManifest`, `rerun-if-changed`, eve-worded diagnostics | `compiler/module-map.ts`, `internal/nitro/host/dev-*` (partly) | → discover, compiler |
| `adam-tools` | Framework default tools with hand-written JSON schemas byte-identical to eve's zod output: `bash, read_file, write_file, glob, grep, todo, web_fetch, web_search, load_skill, ask_question, sleep, agent, agent-router, connection_search, task_cancel, task_wait, workflow`; `ToolContext` | `public/tools/*`, `tools/*` | → definitions, context, approval, sandbox |
| `adam` | Facade crate an agent depends on: prelude, re-exports, `models::{anthropic,openai,google,gateway}` helpers, `entry::run(&LinkedManifest)` with subcommands `serve`, `adam-compile`, `adam-worker`, `adam-info`, `adam-invoke` | `index.ts`, `public/*` | → everything runtime |
| **Runtime** | | | |
| `adam-workflow` | Durable engine: `Engine`, `Workflow` trait, `WorkflowCtx`, `StepCtx`, `Hook<P>`, `Streams`, `WorldStore` trait; `SqliteStore`, `PostgresStore`, `MemoryStore`, `ChaosStore`; worker with leases, timers, queues, retention sweep, replay fingerprint, non-determinism detection | `@workflow/*`, `internal/workflow/*`, `execution/workflow-runtime.ts` | sqlx (sqlite+postgres), zstd, tokio (leaf) |
| `adam-harness` | One-model-step harness: prepare tools, stream model, parallel inline tools with ordered emission, approval candidates, HITL parks, session limits, compaction, recovery pipeline, retries, background tool batch, streaming tool output, AuthorizationSignal stashing, `toModelOutput`, emission state, semantic errors | `harness/*` (70 files), `execution/{compaction,model-call-batching}.ts` | → protocol, context, tasks, approval, model, tools |
| `adam-channel` | `ChannelDefinition<S,C>`/`define_channel`/`Channel`, routes (GET..OPTIONS|WS), `RouteHandlerArgs`, addresses/continuation tokens, sessions, cross-channel `to()`, `ErasedAdapter` + `ChannelAdapterRegistry` (state JSON-snapshotted per step, behavior re-attached), WebSocket peers + topic hub, CORS, upload policy, audience, activity presentation, **`Runtime` trait + `RunInput`/`SessionCommand`** | `channel/*`, `shared/channel-definition.ts`, `public/definitions/channel.ts`, `runtime/channels/registry.ts` | axum, dashmap |
| `adam-channel-auth` | Route auth verifiers: basic, JWT HMAC/ECDSA, OIDC (JWKS cache), none, local_dev, `oauth_resource` (RFC 9728), `adam_token`, IP allow list, challenges | `public/channels/auth.ts`, `channel/auth/*` | jsonwebtoken, subtle, moka |
| `adam-subagents` | Local/remote/workspace dispatch, handles store (`eve.agent.handles`), HITL proxy, parent notification steps, token budget, callback + task-input routes, remote stream proxy, `ChildSessionRuntime` trait (installed by session via a context key) | `subagents/*`, `execution/tools/subagent/*` | → harness, runtime, workflow |
| `adam-session` | `SessionEntry` workflow, inbox (hook-token addressing, decode-or-fail), input queue/admission/steering, state cursor, turn loop, `turn_step`, durable session state v1, timeout workflow, activity collector, workflow-tool runs (background/blocking), sleep/agent-router/dynamic workflows, finalization, node-step, tasks composition, `SessionRuntime: Runtime + ChildSessionRuntime` | `execution/*` | → workflow, harness, subagents, channel, runtime |
| `adam-runtime` | Compiled manifest + `LinkedManifest` → resolved agent graph and registries (tools, channels, subagents, hooks, sandbox, schedules, skills, memory), prompt composition, effective agent config, bundle cache, `CompiledBundleSource` (bundled vs dev overlay) | `runtime/*` | → compiler, definitions, model |
| `adam-host` | axum host: reserved `/eve/v1/*`, channel route plan (effective + preflight + CORS), WS routes, workspace mounts `/eve/<name>/v1`, cron route + in-process `croner` scheduler, dev routes, leased NDJSON (`ndjson_response`), callback/task-input/connection-callback/activity routes, health/info, home page, worker + sweeper startup, graceful drain | `internal/nitro/*`, `eve-channel/*` | axum, tower-http, croner |
| `adam-axum` | Embed adam in an existing axum/tower app; replaces next/nuxt/sveltekit/vercel adapters | `public/{next,nuxt,sveltekit,vercel}` | → host |
| **Channels** | | | |
| `adam-channel-eve` | Canonical HTTP channel: session create/send/cancel/compact/clear/reset/stream, subagent stream, forwarded principal + trusted forwarders, upload policy, operation continuation tokens | `eve-channel/*`, `public/channels/eve.ts` | → channel, channel-auth |
| `adam-channel-slack` | Own Web API client (rate-limit retry), Block Kit builders + mrkdwn + limits, interactions/modals, HITL cards (`eve_input:` prefixes), 3 activity renderers (status/tree/plan via `chat.startStream`), attachments, multi-workspace token resolver, retries/dedupe; optional `socket-mode` feature after parity | `public/channels/slack` (18.5k incl. tests) | reqwest, wiremock (dev) |
| `adam-channel-discord` | ed25519 interaction verify, app commands, components for HITL, audience | `discord` | ed25519-dalek |
| `adam-channel-teams` | Bot Framework JWT verify, Adaptive Cards HITL, token provider | `teams` | |
| `adam-channel-telegram` | secret-token verify, inline keyboards HITL, topics, audience | `telegram` | |
| `adam-channel-github` | App JWT + installation tokens, webhook HMAC, issue/PR/check events, reactions, PR diff context, sandbox checkout | `github` | jsonwebtoken |
| `adam-channel-linear` | HMAC verify, GraphQL client, comment threads, image proxy | `linear` | |
| `adam-channel-twilio` | HMAC-SHA1 verify, SMS/WhatsApp/voice TwiML routes | `twilio` | |
| `adam-chat-adapter` + `adam-channel-chat` | `ChatAdapter` trait (replaces the `chat`/`@chat-adapter/*` npm family) + generic chat channel (streaming edits, cards, HITL) | `chat-sdk` | |
| `adam-chat-adapter-linq`, `adam-chat-adapter-imessage`, `adam-channel-linq`, `adam-channel-photon` | Thin adapters/wrappers | `linq`, `photon` | |
| `adam-channel-mcp` | Publish the agent as a stateless MCP Streamable-HTTP server (`rmcp` server) + `/.well-known/oauth-protected-resource` | `public/channels/mcp.ts`, `internal/mcp/*` | rmcp |
| **Connections & auth** | | | |
| `adam-oauth` | OAuth broker (decision 11), `TokenStore` (SQLite, chacha20poly1305), `PendingStore`, DCR, device-code flow | `@vercel/connect` (absent), `setup/integrations/*` | oauth2, openidconnect |
| `adam-connections` | `define_mcp_client_connection`, `define_openapi_connection`, `define_interactive_authorization`, dynamic connections, `Authorization`/`InteractiveAuthorization` traits, `McpConnectionClient` (rmcp: streamable-http → SSE fallback, stdio), `OpenApiConnectionClient` (openapiv3 + swagger2 → toolset), `ConnectionRegistry`, `ScopedAuthorization` + `just_authorized` guard, callback route handler, `ToolAuthProvider` | `public/definitions/connections/*`, `runtime/connections/*`, `connections/*`, `tools/auth.ts` | rmcp, openapiv3 |
| **Sandbox & memory** | | | |
| `adam-sandbox` | `SandboxBackend`/`SandboxHandle`/`InternalSandboxSession` traits, `SandboxState` (ids only), per-process handle cache, `define_sandbox`, `NetworkPolicy`, workspace seeding + skills mount at `$HOME/.agents/skills`, template prewarm + lock, `default_backend()` chain | `shared/sandbox-*.ts`, `sandbox/*`, `execution/sandbox/*`, `public/sandbox/*` | cap-std, fs4, blake3 |
| `adam-sandbox-docker`, `-process`, `-shell`, `-microvm`, `-egress` | Backends per decision 10; egress proxy with adam CA (rustls + rcgen) | `sandbox/backends/*`, just-bash/microsandbox/vercel equivalents | bollard, brush-core, uu_*, hyper |
| `adam-memory` | `define_memory`, `MemoryProvider`, `MemoryDocumentBackend` (optimistic `expected_version`), backends in-memory/lazy/fs/sqlite/object_store (S3/R2/GCS replaces vercel-blob), file memory format v1, `save_memory`/`remove_memory` derived tools, scope by principal | `public/memory/*` | object_store |
| **Observability** | | | |
| `adam-instrumentation` | 28-variant `InstrumentationEvent`, idempotency keys, `define_instrumentation`/`disable_instrumentation`, `Dispatcher` (bounded, failure-isolated, ordered per provider), native events, channel-delivery instrumentation, content policy | `instrumentation/*`, `public/instrumentation/*` | |
| `adam-tracing` | OTel via `tracing`/`tracing-opentelemetry`/`opentelemetry-otlp`; `otel()`/`otel_integration()`; content-filtering span processor; agent trace processor; local store `.adam/traces/v1/<trace>/segments/*.json` + retention + reader; exporters otlp/datadog/braintrust; span contract helpers | `tracing/*` | opentelemetry* |
| **Developer tooling** | | | |
| `adam-client` | Rust client: NDJSON parser, reconnect/lease/resume policy (eve defaults), message reducer → UI message tree, `AgentStore`, dev routes | `client/*` | reqwest |
| `adam-cli` | Every command (`init, dev [url], build, start, deploy, link, eval, acp, logs, traces, info, set, channels list, extension init|build, add, registry *, integration *, invoke, telemetry *`; bare → dev/init); `dev` supervisor: proxy, watcher (`notify` 120ms debounce, 160ms stability), `RebuildCoordinator` transaction, dev routes, logs sink | `cli/*`, `internal/nitro/host/dev-*` | clap, notify, hyper |
| `adam-tui` | ratatui/crossterm full parity: transcript (pulldown-cmark + syntect), streaming, tool blocks with display modes, subagent panes, stats, line editor, slash commands + typeahead, model/provider pickers, HITL/question/session-limit panels, todo, MCP status + auth flows, remote auth, trace viewer, embedded setup wizard, `/deploy`; `MockScreen`/`MockUserInput` harness | `cli/dev/tui/*`, `test/tui-client` | ratatui, crossterm, insta |
| `adam-evals` | `EvalContext`/`Turn`/`Session`/`LiveTurn`/`TargetHandle`, full assertion API, `gate/soft/at_least`, `Judge`, reporters console/junit/braintrust/datadog, mock model, runner + `derive_run_facts`; evals are a sibling `evals/` cargo package with `adam_build::evals()` | `evals/*` | quick-xml |
| `adam-source-change` | syn span-based edit of `model:`/`reasoning:` in `agent.rs`, `Applied|Bail` | `source-change/*` | syn, proc-macro2 (no adam deps) |
| `adam-acp` | Agent Client Protocol v1 over stdio (JSON-RPC 2.0) bridging to `adam-client` | `acp/*` | |
| `adam-acp-buzz` | Proxy presenting an adam agent to Buzz (install/doctor/run) | `packages/eve-buzz-acp-adapter` | |
| `adam-registry`, `adam-extension` | shadcn-style `adam add` (registry item TOML/JSON, deps via `toml_edit`, transaction + rollback, declared setups); extension crates (`adam::extension!`, `PACKAGE` static, `adam-extension.json` contract, compatibility checks, `ns__name` namespacing, config via `ctx.extension_config::<C>()`) | `cli/commands/registry-*`, `extension-*`, `shared/extension-package-contract.ts` | |
| `adam-setup` | `SetupBox`/`run_interactive`/`run_headless`/`Asker`/`Prompter`; flows login/provider/model/model-login (API keys → `keyring`; ChatGPT OAuth port; Claude subscription OAuth)/link/deploy/registry/install-cli; integrations (web, file-memory, slack, discord, github, linear, linq, photon, teams, shopify, self-modification) with Rust codegen templates; scaffold; Slack app manifest provisioning through the broker; deploy targets docker, systemd, fly, ssh (`link` binds a target in `adam.toml [deploy]`) | `setup/*` (22k) | keyring, toml_edit, minijinja, russh |
| `adam-self-modification` | Git workspace in a sandbox, brokered GitHub credential via egress transform, proposals (agent-only paths), `cargo check --offline` validation in a toolchain-equipped template before `publish`, GitHub draft PR publisher (octocrab), built-in extension tools `edit_file, publish, registry_add, search_registry, search_models` | `self-modification/*` | octocrab, gix |
| `adam-web` | Leptos CSR chat UI (`use_agent` hook = react/vue/svelte hooks) built by `trunk`, embedded via `rust-embed`, served at a mount path | `client/*` bindings, `apps/docs/registry/channel/web` template | leptos |

## Worked example (what a user writes)

```
weather-agent/
├── Cargo.toml        # [package.metadata.adam]; deps adam, schemars, serde; [build-dependencies] adam-build; [profile.adam-dev]
├── build.rs          # fn main() { adam_build::agent(); }
├── src/main.rs       # adam::main!();
├── agent/
│   ├── agent.rs      # adam::agent! { description: "...", model: "anthropic/claude-sonnet-4.5", reasoning: Reasoning::Medium }
│   ├── instructions.md
│   ├── tools/get_weather.rs   # #[derive(Deserialize, JsonSchema)] struct Input {..}; /// doc = description
│   │                          # #[adam::tool(approval = "auto")] async fn get_weather(input: Input, ctx: &ToolContext) -> Result<Output>
│   ├── channels/slack.rs      # adam::channel! { kind: "slack", routes: [POST("/slack/events", h)], state: SlackState::default(), events: {..} }
│   ├── schedules/weekly.md    # --- cron: "0 9 * * 1" --- + prompt body
│   ├── skills/forecasting/SKILL.md
│   └── subagents/researcher/{agent.rs, instructions.md}
├── evals/            # sibling package: Cargo.toml, build.rs = adam_build::evals(), evals.config.rs, weather.eval.rs (#[adam::eval(tags=[..])])
└── .adam/            # generated: discovery/*.json, compile/{compiled-agent-manifest.json, module-map.rs, compile-metadata.json}, dev/, traces/, logs/, adam.db
```
Tool name = file path slug (`tools/billing/refund.rs` → `billing-refund`); the fn name is free; `name` keys are compile errors.

## Key contracts (sketches; full signatures were designed and must be kept when implementing)

- `adam_definitions::Export` enum: `Agent | Subagent | Tool(Arc<dyn ToolExport>) | DisabledTool | WebSearch | DynamicTools |
  Channel(Arc<dyn ChannelExport>) | DisabledRoute | Schedule | Skill | DynamicSkills | Instructions | DynamicInstructions |
  Hook | Memory | Sandbox | Connection | DynamicConnections | Extension`. `ToolExport { describe() -> ToolDescriptor,
  execute(Value, Box<dyn ToolContextApi>) -> BoxFuture<Result<ToolOutcome::{Value|Stream|Authorization}>>, approval(),
  approval_key(), label(), to_model_output() }`.
- `adam_workflow::WorkflowCtx { step(name, |StepCtx| ..), step_with(opts), now(), random_bytes(), sleep_until(),
  create_hook(HookSpec) -> Hook<P>{claim(), next(), dispose()}, hook_events(&[HookId]), start_run(), cancel_run(),
  stream_writer(), stream_writer_for(run), cancellation() }`; `WorldStore` trait (create/claim/renew/release run,
  load/append journal with optimistic `expected_len`, hooks create/get_by_token/dispose/resume, blobs, chunks
  append/read/tail/close, timers, queue, sweep, notifications stream). Journal kinds: `step_started|step_completed|
  step_failed|effect|sleep_created|sleep_fired|hook_created|hook_received|hook_disposed|child_started|child_settled|
  cancel_requested`. Suspension = private non-catchable `WorkflowError::Suspended`; live hook delivery via per-run broadcast
  after journal commit; replay fingerprint on `runs`.
- SQLite schema: `deployments, workers, blobs (content-addressed, zstd), runs (status, deployment_id, journal_len,
  replay_fingerprint, wake_at, lease_worker/expires, retention_expires_at, attributes, idempotency_key, parent_run_id),
  run_journal (run_id, seq, kind, call_id, hook_id, attempt, payload_hash, meta), hooks (unique active token partial index),
  streams (tail_index, closed_at), stream_chunks (run_id, idx, bytes), timers, queue_messages` + Postgres twin with
  `FOR UPDATE SKIP LOCKED` and `LISTEN/NOTIFY`.
- `adam_channel::Runtime { create_session(RunInput) -> RunHandle, dispatch_session(id, SessionCommand),
  dispatch_continuation(token, cmd), resolve_continuation(token), event_stream(id, start_index), stream_tail_index(id) }`.
- `adam_channel::ErasedAdapter { kind, initial_state, hydrate(Value) -> Box<dyn AdapterStateObj>, deliver, on_event,
  fetch_file, instrumentation_metadata, audience, activity_presentation }`; `SerializedAdapter { kind, state, presentation }`
  persisted in the durable session; handlers run serially on the session actor; `context()` rebuilt per step.
- `adam_session::TurnStepInput / DurableStepResult / DurableSessionState` are the serde twins of eve's types (see
  findings); workflow ids `workflow//adam//{workflowEntry, sessionTimeoutWorkflow, activityCollectorWorkflow,
  workflowToolRunWorkflow, taskRunWorkflow, sleepWorkflow, agentRouterWorkflow, subagentToolExecuteWorkflow}`.
- `adam_model::LanguageModel { stream(ModelRequest) -> Stream<ModelStreamPart>, generate(), capabilities() }` with parts
  `TextDelta, ReasoningDelta, ToolInputStart/Delta/End, ToolCall{invalid?}, ProviderToolResult, FinishStep{usage,
  provider_metadata}`.
- `adam_sandbox::SandboxBackend { name, prewarm(PrewarmInput), create(CreateInput) -> Box<dyn SandboxHandle> }`,
  `SandboxHandle { session, capture_state -> {backend_name, metadata, session_key}, delete, stop, shutdown }`.
- `adam_connections::Authorization { principal_type, get_token(principal, cx), evict, interactive() }` +
  `InteractiveAuthorization { start_authorization, complete_authorization }`; `ConnectionAuthError::{Required, Failed}`.
- `adam_setup::SetupBox<State> { id, should_run, gather(GatherCtx) -> Input, perform(PerformCtx) -> Payload, apply }`.

## Roadmap (build order across all slices; every phase ends green in CI)

**Phase 0 — skeleton and wire types.** Workspace, xtask, deny/clippy config, `adam-definitions`, `adam-protocol` (34
events + all wire types), `adam-catalog`. Gate: golden JSON round-trips from eve protocol tests (`insta`, preserve_order).

**Phase 1 — pure ports and the engine.** `adam-discover` (with eve preset), `adam-compiler` (`JsonLoader`), `adam-workflow`
(`MemoryStore` + `SqliteStore`, worker, chaos harness), `adam-context`, `adam-tasks`, `adam-approval`. Gates: discovery/
compiler goldens byte-identical on eve fixture trees (`fixtures/eve/**`); crash-injection at every journal append yields
exactly one terminal outcome; non-determinism guard test fails as designed.

**Phase 2 — authoring pipeline.** `adam-macros`, `adam-build`, `adam-tools` (schemas byte-identical), `adam` facade with
`adam-compile`, `adam-source-change`, `adam-model` (mock + Anthropic + OpenAI-compatible, pricing). Gate: the worked example
builds and `<bin> adam-compile` writes `.adam/*` identical to the `JsonLoader` path; `adam-cli` `init/build/info/set`.

**Phase 3 — first HTTP session.** `adam-harness` (event sequences vs recorded eve NDJSON on the mock model), `adam-channel`,
`adam-channel-auth`, `adam-channel-eve`, `adam-session`, `adam-runtime`, `adam-host`. Gate: `curl -N -X POST
localhost:3000/eve/v1/session -d '{"message":"hi"}'` returns a v25 leased NDJSON stream; send/cancel/reset/clear/compact/
timeout; worker crash inside `turnStep` recovers; CORS/preflight from the route plan; WS route; cron scheduler.

**Phase 4 — developer loop and the rest of the core.** `adam-client`, `adam dev` supervisor (proxy, watcher, rebuild
transaction, dev routes, logs), `adam-tui` core + scripted scenarios, `adam-subagents` (local + HITL proxy + tasks +
background/blocking workflow tools), `adam-sandbox` + docker/process + built-in tools, `adam-memory` (in-memory/fs/sqlite/
object_store), `adam-oauth` + `adam-connections` (MCP via rmcp, OpenAPI, scoped auth, callback). Gate: dev-server rebuild/
drain/chaos scenarios; in-flight session survives a structural swap; 18 TUI scenarios.

**Phase 5 — evals and observability.** `adam-evals` + `adam eval` + conformance suite (all 38 e2e fixtures re-authored,
golden streams), `adam-instrumentation`, `adam-tracing` (OTLP, local store, `adam traces`), `adam-acp`, `adam invoke/logs/
telemetry`, remote/workspace subagents, activity collector, Gemini/Responses/Ollama providers, `models/auto`.

**Phase 6 — platform channels** in verification order: telegram → discord → github → linear → twilio → teams → chat
adapters (linq, photon) → slack (module-by-module in eve file order with Block Kit snapshots) → mcp channel. All via the
record/replay webhook testkit (signatures recomputed from fixture secrets) + wiremock outbound.

**Phase 7 — setup, extensions, self-modification, web, hardening.** `adam-setup` (wizard, flows, integrations codegen, Slack
provisioning, keyring, ChatGPT/Claude OAuth, deploy docker+systemd then fly+ssh), `adam-registry`/`adam-extension` + TUI
setup wizard + `/deploy`, `adam-self-modification` (local, then deployed + PR publisher), `adam-web` + `adam-axum`,
`adam-sandbox-shell/-egress/-microvm`, `adam-acp-buzz`, `PostgresStore` + multi-worker, Slack socket-mode feature, ported
docs, 1h chaos soak. Gate: parity checklist (every eve CLI command, every public export subpath, every channel, every
fixture) ticked.

## Verification

- **Unit transliteration:** every eve `*.test.ts` under a ported dir becomes a Rust test with the same name and assertions
  (eve's 1:1 test ratio is the bar). `proptest` for queues, transitions, codecs, replayer.
- **Goldens:** discovery v15 + compiled v50 JSON byte-identical (modulo `.ts`→`.rs`, root prefix, generator, revision) on
  eve fixture trees; framework tool schemas byte-identical; harness event sequences vs recorded eve NDJSON; Block Kit /
  Adaptive Cards / TwiML / OTLP / codegen `insta` snapshots; client reducer trees vs eve captures.
- **Engine:** chaos-store crash injection at every mutation, twice-from-journal replay equality, Postgres in CI (docker
  service), non-determinism guard.
- **Conformance over HTTP:** the Rust `adam eval` runner executes the 38 re-authored fixtures' evals against a spawned
  adam server with the mock model (`worlds = [sqlite, postgres]`), diffing event streams against eve goldens with id
  renaming; nightly `real-model` job (anthropic, openai). Optionally a CI-only container runs eve's TS client against
  adam-host (no TS in the repo).
- **Scenarios:** dev-server rebuild/drain/chaos/generations, TUI scripted screens, ACP JSON-RPC transcripts, docker/minio/
  firecracker-gated sandbox and memory tests, kill-and-resume with stateful channels, security tests (signature replay,
  skew, body caps, OAuth state replay, egress deny-by-default).
- **Static gates:** `cargo deny`, clippy `-D warnings`, `xtask check-deps` (DAG + import-direction rules), the protocol
  event inventory, `cargo doc` for every `define_*`.

## First implementation steps (Phase 0, concrete)

1. `cargo new --lib` the workspace at `/Users/andrew/code/adam` with `Cargo.toml` `[workspace] members = ["crates/*",
   "xtask"]`, `rust-toolchain.toml` (stable), `deny.toml`, `clippy.toml`, `.cargo/config.toml`, `.gitignore` (`target/`,
   `.adam/`), `git init`.
2. Create `crates/adam-protocol` and port `packages/eve/src/protocol/message.ts` variant-by-variant, then
   `shared/action-types.ts`, `shared/input.ts`, `channel/types.ts` wire half, `protocol/{routes,event-id,message-version,
   traceparent,baggage,activity}.ts`; copy eve protocol test fixtures into `fixtures/protocol/` and snapshot-test.
3. Create `crates/adam-definitions` with the definition structs, `Export`, and `LinkedManifest` types.
4. Create `crates/adam-catalog` with `catalog.toml` transcribed from `packages/eve-catalog/src/index.ts`.
5. Create `xtask` with `check-deps` and wire CI (`cargo test --workspace`, `cargo deny check`, clippy).
