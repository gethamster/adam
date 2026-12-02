---
title: "Rust API Reference"
description: "The adam::*! authoring macros, the runtime ctx, and where each one comes from."
---

> **Renamed from eve's "TypeScript API Reference."** eve's page documents the `define*` helper
> functions you import from `eve`/`eve/tools`/etc. adam has no TypeScript and no per-subpath
> package exports; the equivalent authoring surface is the `adam::*!`/`#[adam::*]` macro family
> re-exported from the single `adam` facade crate (`crates/adam/src/lib.rs`). This page is that
> macro's reference, one row per eve `define*` helper.

This is the public authoring surface of the `adam` crate: the macros you write agent files with,
the `ctx` argument they receive at runtime, and which crate actually implements each one.
Identity comes from the filesystem, not a field you set — a tool at `agent/tools/get_weather.rs`
is `get_weather`, and a connection at `agent/connections/linear.rs` is `linear`, so no definition
macro accepts a `name` key (it's a compile error — enforced in `crates/adam-macros/src/config.rs`).

Most files look the same: bring in the prelude, write the macro or attribute.

```rust title="agent/agent.rs"
adam::agent! { model: "anthropic/claude-opus-4.8" }
```

```rust title="agent/tools/get_weather.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub city: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub city: String,
    pub condition: String,
}

/// Get the weather for a city.
#[adam::tool]
pub async fn get_weather(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { city: input.city, condition: "Sunny".to_string() })
}
```

## The macro family

| Macro (eve helper) | Authored at | Implemented in |
| --- | --- | --- |
| `adam::agent!` (`defineAgent`) | `agent/agent.rs`, `agent/subagents/<id>/agent.rs` | `adam-macros/src/agent.rs` |
| `#[adam::tool]` (`defineTool`) | `agent/tools/<name>.rs` | `adam-macros/src/tool.rs` |
| `#[adam::workflow_tool]` (`defineWorkflowTool`) | `agent/tools/<name>.rs` | `adam-macros/src/tool.rs` |
| `adam::skill!` (`defineSkill`) | `agent/skills/<name>.rs` | `adam-macros/src/simple.rs` |
| `adam::instructions!` (`defineInstructions`) | `agent/instructions.rs` | `adam-macros/src/simple.rs` |
| `adam::schedule!` (`defineSchedule`) | `agent/schedules/<name>.rs` | `adam-macros/src/simple.rs` |
| `adam::hook!` (`defineHook`) | `agent/hooks/<name>.rs` | `adam-macros/src/simple.rs` |
| `adam::memory!` (`defineMemory`/`defineMemoryProvider`) | `agent/memory.rs` | `adam-macros/src/simple.rs`, builder types in `adam-memory`/`adam_definitions::memory` |
| `adam::sandbox!` (`defineSandbox`) | `agent/sandbox.rs` | `adam-macros/src/simple.rs`, builder types in `adam-sandbox` |
| `adam::connection!` (`defineMcpClientConnection`, `defineOpenAPIConnection`) | `agent/connections/<name>.rs` | `adam-macros/src/simple.rs`, builder types in `adam-connections` |
| `adam::instrumentation!` (`defineInstrumentation`) | `agent/instrumentation/<name>.rs` | `adam-macros/src/simple.rs`, builder types in `adam-instrumentation` |
| `adam::dynamic!` (`defineDynamic`) | any slot that accepts a resolver | `adam-macros/src/simple.rs` |
| `adam::mount!` | `agent/extensions/<ns>.rs` | `adam-macros/src/simple.rs` |
| `adam::disable_tool!` (`disableTool`) | `agent/tools/<name>.rs` | `adam-macros/src/simple.rs` |
| `adam::disable_route!` (`disableRoute`) | `agent/channels/<name>.rs` | `adam-macros/src/simple.rs` |
| `adam::disable_instrumentation!` (`disableInstrumentation`) | `agent/instrumentation/<name>.rs` | `adam-macros/src/simple.rs` |
| `adam::subagent_remote!` (`defineRemoteAgent`) | `agent/subagents/<id>.rs` | `adam-macros/src/simple.rs` |
| `adam::subagent_workspace!` | `agent/subagents/<id>.rs` | `adam-macros/src/simple.rs` |
| `adam::export!` (escape hatch; also covers `defineChannel` today) | any slot | `adam-macros/src/simple.rs` |
| `adam::main!()` | `src/main.rs` | `adam-macros/src/simple.rs` (needs `build.rs` linking — see [Project Structure](../concepts/project-structure.md)) |
| `adam::extension!()` | extension crate `src/lib.rs` | `adam-macros/src/simple.rs` (same `build.rs` requirement) |
| `#[adam::eval]` (`defineEval`) | `evals/<path>.eval.rs` | `adam-macros/src/eval.rs` |
| `adam::eval_config!` (`defineEvalConfig`) | `evals/evals.config.rs` | `adam-macros/src/eval.rs` |

**No `channel!` macro yet.** eve's channels use `defineChannel` plus platform helpers
(`eveChannel`, `slackChannel`, ...). adam channels are defined today through the generic
`adam::export!` escape hatch wrapping `adam::channel::define_channel::define_channel(...)` — see
`e2e/fixtures/hello/agent/channels/webhook.rs` for the canonical worked example, and
[Custom channels](../channels/custom.md). This is a gap, not a permanent design choice; a dedicated
`channel!` macro may land later.

### `adam::agent!` fields

```rust
adam::agent! {
    description: "Answers weather questions and forecasts.",
    model: "anthropic/claude-sonnet-5",
    reasoning: "medium",
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000, session_usage: false },
    experimental: { workflow: { model_calls_per_step: 1, retention: "default" } },
}
```

`model` accepts a bare string (resolved through the model catalog/gateway), or an expression —
`adam::models::anthropic(..)`, `adam::models::openai(..)`, `adam::models::chatgpt(..)`,
`adam::models::gateway(..)`, `adam::models::ollama(..)`, `adam::models::mock(..)`, `adam::models::mock_fn(..)`, or
`adam::dynamic!(model |ctx| async move { .. })`. `reasoning` is `"provider-default" | "none" | "minimal" | "low" |
"medium" | "high" | "xhigh"`.

### `#[adam::tool]` / `#[adam::workflow_tool]` options

`approval = "always" | "never" | "once" | "auto" | <fn path>`, `approval_key = <path>`,
`label = "Verb {field}" | <path>`, `available_in_subagents = false`, `output_schema = false`,
`to_model_output = <path>`, `streaming` (bare flag). `#[adam::workflow_tool]` additionally accepts
a bare `background` flag for durable background tools (its signature is
`async fn(input: Input, ctx: &dyn WorkflowToolContext)`, or with `Arc<dyn WorkflowToolContext>`, vs. `#[adam::tool]`'s
`async fn(input: Input, ctx: &dyn ToolContext) -> Result<Output, E>`).

Tool-wide types (`ToolContext`, `WorkflowToolContext`, `ToolError`, approval types) come from the
`adam` facade's `prelude`; individual reusable framework tools (`bash`, `read_file`, `write_file`,
`glob`, `grep`, `todo`, `web_fetch`, `web_search`, `load_skill`, `ask_question`, `sleep`, `agent`,
`agent_router`, `connection_search`, `task_cancel`, `workflow`) live in `adam-tools`; see
[Built-in tools](../concepts/built-in-tools.md).

## Runtime context (`ctx`)

`ctx: &dyn ToolContext` (or `&dyn WorkflowToolContext` for workflow tools) is passed to your
tool's `execute` function, hook handlers, and connection auth/header resolvers. It is live only
while authored code is running. See [Session context](../guides/session-context.md) for the full
model; `adam-context` (`crates/adam-context/src/lib.rs`) implements the underlying `Ctx`/
`ContextKey<T>`/`SessionContext` machinery.

| Member | Use |
| --- | --- |
| session/turn/auth accessors | Current session, turn, auth, and optional parent lineage (read-only) |
| sandbox accessor | Live sandbox handle |
| skill accessor | Handle for a named skill visible to the current agent |
| `get_token`/`require_auth` | Resolve or re-authorize a bearer token for an inline connection auth provider |
| `abort()` | The call's `CancelToken` (eve's `abortSignal`) |

Inside an extension crate, `crate::PACKAGE.config::<C>()` returns the consumer's validated mount
config (eve's `extension.config`); see [Extensions](../extensions.md#add-configuration-and-contributions).

Workflow tools additionally get `ask`, `agents`, `agent`, `sleep`, `step` (eve's `"use step"`), and
`create_webhook` (eve's `createWebhook`); see [Workflows as tools](../tools/workflows.md).

Eval fixtures use `adam::models::mock_fn` for a deterministic agent model and
`adam_evals::mock_evaluation_model` for a deterministic judge; see
[Deterministic fixture models](../evals/overview.md#deterministic-fixture-models).

Tools accept `available_in_subagents = false` to restrict a tool to top-level root sessions.

## Authored slot lifecycle

eve draws a three-way "compile only / compile and runtime / runtime only" distinction based on its
ESM bundler's module-graph reachability. adam has no separate bundler graph — `<bin> adam-compile`
(Tier 2) and `<bin> serve` load the *same* linked binary and call the *same* `__adam_default()`
constructors (see [Project Structure](../concepts/project-structure.md) for the two-tier compilation
model), so eve's exact three-way split doesn't map over verbatim. What matters in adam instead:

- **Frozen into the compiled manifest** at `adam-compile` time and never re-evaluated at boot:
  static instructions and skills content, schedule markdown, tool JSON schemas (via `schemars`),
  the channel route plan. These come from calling each slot's `__adam_default()` once during
  compilation and serializing the result.
- **Re-resolved every time the runtime process starts** (and, for `dynamic!` resolvers, before every
  model call): dynamic instructions/skills/tools/models/connections/subagents, hooks, memory
  and sandbox live objects, remote subagent dispatch.
- **Runtime only, no compile-time role**: instrumentation providers, extension mount
  initialization.

Keep module-top-level work deterministic; put request- or session-specific work in a definition's
runtime callbacks (`execute`, dynamic resolvers, hook handlers).

Shared authored helpers under `agent/lib/` are linked once by `adam-build`. Root tools and local
subagent tools that import the same helper refer to that Rust module, rather than receiving
independently bundled copies of its dependencies. For an SDK or cache that needs shared lazy
initialization, keep it in that module's `LazyLock` or `OnceLock` and clone its `Arc` into each
tool definition. The initialized object then has **process lifetime**: compiling the same linked
binary again or rebuilding its runtime module map does not reset it. Definition constructors
still run for their own namespaces; this is not a fresh evaluation scope for every compilation.

The `agent-authored-bundling` fixture checks the actual generated module tree, linked compiler,
and runtime graph with two root tools and one child tool sharing an initialized cache and
mutable SDK state. Source edits require rebuilding the binary. That fixture does not qualify
source hot reload, changes to external-dependency sets, or extension-mount isolation; those
remain separate compiler/loader qualification work.

## Direct provider models

`adam::models::anthropic(model?)` and `adam::models::openai(model?)` build model instances that
call the provider directly (no gateway). Defaults are `claude-sonnet-5` and `gpt-5.6-luna-fast`
respectively (`adam_model`'s catalog defaults). Set `ANTHROPIC_API_KEY`/`OPENAI_API_KEY`, or use
`adam::models::chatgpt(model?)` to bill an OpenAI model to a local ChatGPT login instead of an API
key (see `crates/adam/src/models.rs`'s module doc comment for the credential-resolution chain).
`adam::models::gateway(base_url, model, api_key_env)` targets any OpenAI-compatible gateway,
including Vercel AI Gateway by URL — adam has no built-in AI Gateway default the way eve does,
since adam has no Vercel dependency; every model is either a bare catalog id or one of these
explicit helpers.

`adam::models::openrouter(model)` and `adam::models::tuara(model)` use their separate
built-in Chat Completions endpoints and `OPENROUTER_API_KEY` / `TUARA_API_KEY`.
Pass the full model ID, such as `openai/gpt-oss-120b`; each provider's `::default()`
selects that model. See [provider setup](../agent-config.md#set-the-model).

## Read next

- [Agents](../agent-config.md): the `agent.rs` config these helpers configure.
- [Tools](../tools/overview.md): `#[adam::tool]`, the most-used helper.
- [Agent Files](./agent-files.md): where each macro's slot lives on disk.
- [CLI reference](./cli.md): `adam info`/`adam-info` for inspecting what got linked.
