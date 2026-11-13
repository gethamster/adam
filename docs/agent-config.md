---
title: "Agents"
description: "Configure an adam agent's model, reasoning effort, compaction, limits, and runtime behavior in agent.rs."
---

An adam app has one root agent assembled from the files under `agent/`. Its optional `agent.rs` calls the `adam::agent!` macro when you need to configure the model or other runtime behavior. Declared [subagents](./subagents) have their own `agent.rs` and capabilities; this page covers the configuration shared by root agents and subagents.

## Set the model

A typical config selects a model:

```rust title="agent/agent.rs"
adam::agent! {
    model: "anthropic/claude-sonnet-5",
}
```

For a static AI Gateway model ID, you can make the same source change from the
project root with `adam set --model anthropic/claude-sonnet-5`.

The root `agent.rs` can be omitted when no runtime config is needed. adam then selects a default agent configured with `openai/gpt-5.6-luna-fast`; authoring the file replaces that source. When `agent.rs` is present, `model` is required — it is the only required key.

**No `name` key, ever.** Every definition macro (`agent!`, `#[tool]`, `skill!`, `schedule!`, and the rest) derives identity from the file path. Writing `name: "..."` inside any of them is a hard compile error: `"{what} definitions have no \`name\`; identity is derived from the file path"` (enforced in `adam-macros/src/config.rs`).

`model` accepts a gateway model id string, which routes through the model gateway/catalog. To call a provider directly, pass one of the model helper expressions from `adam::models`:

```rust title="agent/agent.rs"
adam::agent! {
    model: adam::models::anthropic::default(), // claude-sonnet-5
}
```

`adam::models::anthropic(id)` takes an optional native provider model ID (`adam::models::anthropic::default()` uses `claude-sonnet-5`) and uses `ANTHROPIC_API_KEY`. `adam::models::openai(id)` defaults to `gpt-5.6-luna-fast` on the Responses API and uses `OPENAI_API_KEY`. `adam::models::chatgpt(id)` bills to a local ChatGPT login instead of an API key (dev-only; cannot run in a deployment). `adam::models::gateway(base_url, model, api_key_env)` targets any OpenAI-compatible gateway by URL. `adam::models::ollama(model)` targets a local Ollama daemon. `adam::models::mock(name)` resolves a model from the process-local mock registry (for example a JSON-scripted catalog; see `e2e/fixtures/hello` for a worked example), and `adam::models::mock_fn(name, respond)` registers a programmatic responder and returns the model that resolves to it — the deterministic seams used in tests (see [Deterministic fixture models](./evals/overview#deterministic-fixture-models)). Because a mock instance has no gateway catalog entry, pair it with an explicit `model_context_window_tokens`:

```rust title="agent/agent.rs — e2e/fixtures/hello"
adam::agent! {
    description: "Greets, and echoes text through its one tool.",
    model: adam::models::mock("hello"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
```

OpenRouter and Tuara are separate built-in providers. Choose either in `/login`, or use its helper explicitly:

```rust title="agent.rs"
adam::agent! {
    model: adam::models::openrouter("openai/gpt-oss-120b"),
    // Alternatively: adam::models::tuara("openai/gpt-oss-120b")
}
```

OpenRouter uses `OPENROUTER_API_KEY` and `https://openrouter.ai/api/v1`;
Tuara uses `TUARA_API_KEY` and `https://tuara.com/router/v1`. Both use Chat
Completions and preserve the complete provider model ID, including its namespace.
Their `::default()` helpers select `openai/gpt-oss-120b`. Under `adam dev`, `/login`
saves each key separately and `/model` lists the selected provider's models.
Deployments need the corresponding environment variable. No custom base URL is required.

Model use is subject to the terms, data-processing commitments, retention behavior, and available controls of the selected provider and routing path. Review the provider's terms when you configure a direct model.

For every OpenAI or Anthropic model call, adam fills the provider's end-user
safety identifier from the active turn's auth principal when you have not configured it yourself. For OpenAI, the option is
`providerOptions.openai.safetyIdentifier`; for Anthropic, it is
`providerOptions.anthropic.metadata.userId`. The default value is a SHA-256
fingerprint of the principal's authenticator, issuer, type, id, and subject;
adam does not send the raw principal fields or attributes. The fingerprint
follows the current caller when a later turn changes users. An authored value
at either provider path takes precedence and is forwarded unchanged. When
there is no current principal, adam does not add an identifier. The same rules apply
to compaction calls.

### Choose the model dynamically

`model` also accepts a `dynamic!(model { .. })` resolver. Each matching handler must
return the concrete model for its scope; a dynamic model has no compiled
default.

```rust title="agent/agent.rs"
adam::agent! {
    description: "Escalates to a stronger model for enterprise-plan callers.",
    model: adam::dynamic!(model {
        "session.started": |_event, ctx: adam::DynamicResolveContext| async move {
            let is_enterprise = ctx
                .session
                .auth
                .initiator
                .as_ref()
                .and_then(|initiator| initiator.attributes.get("plan"))
                == Some(&adam_protocol::AuthAttributeValue::One("enterprise".to_string()));
            let id = if is_enterprise {
                "anthropic/claude-opus-4.8"
            } else {
                "anthropic/claude-sonnet-5"
            };
            Ok::<_, anyhow::Error>(adam::ModelSelection::from(adam::StaticModel::from(id)))
        },
    }),
}
```

Handlers receive the shared dynamic resolver context and return a `ModelSelection` (a gateway model id, a direct-provider `StaticModel`, or the full selection struct below). Returning an error fails the turn.

- **Scopes.** `session.started` (once per session), `turn.started` (once per
  turn), `step.started` (every model step). Precedence: step > turn >
  session. Prefer `session.started`: prompt caches are per model, so every
  switch re-ingests the conversation at uncached prices. If no active
  selection exists before model-dependent work begins, the turn fails.
- **Failures stop the turn.** A resolver that errors, or returns an invalid selection, fails before the provider call. A selected
  model without valid credentials fails at request time.
- **Selection struct.** `ModelSelection { model, reasoning, model_context_window_tokens, model_options }`.
  When `model_context_window_tokens` is omitted, adam resolves it from the
  model catalog and caches successful metadata in durable session state for
  24 hours. Set it explicitly for an unlisted or custom model.

The `session.started` runtime identity does not include a model id for a
dynamic agent. Each public `step.started` event reports the concrete model id
selected for that model call.

## Reasoning effort

Set `reasoning` to control the model's reasoning effort through a
provider-agnostic option:

```rust title="agent/agent.rs"
adam::agent! {
    model: "openai/gpt-5.5",
    reasoning: "high",
}
```

Supported values are `"provider-default"`, `"none"`, `"minimal"`, `"low"`,
`"medium"`, `"high"`, and `"xhigh"`. The selected model and provider determine
which levels are available and how they map to provider-native settings. Use
provider-specific model options when you need provider-specific reasoning controls.
A dynamic model selection can return `reasoning` alongside `model` to override
the agent-level setting for that selection. Omitting it inherits the agent setting;
`"provider-default"` explicitly uses the provider's default.

Run `adam set --reasoning high` to update this field from the command line.

## Prompt cache lifetime

On a direct Anthropic model, adam marks up to four cache breakpoints per
request: the last tool, the static base system prompt, the last message, and the
previous assistant message. Cached entries expire after five minutes by default.
When an agent's turns usually arrive more than five minutes apart, set
`model_options.prompt_cache_ttl` to `"1h"` so the cached prefix survives the gap:

```rust title="agent/agent.rs"
adam::agent! {
    model: adam::models::anthropic("claude-opus-5"),
    model_options: {
        prompt_cache_ttl: "1h", // "5m" (default) or "1h"
    },
}
```

A one-hour cache write costs twice the base input price instead of 1.25×, so it
pays off only when a later request would otherwise miss the five-minute cache.
The option applies to every breakpoint in the agent's requests, and only to
Anthropic's `cache_control`; gateway, Bedrock cache points and other providers
ignore it. A dynamic model selection can return the same
`model_options.prompt_cache_ttl`.

## Compaction

Compaction summarizes older turns as you approach the context window. It's on by default, so you only tune when it kicks in. adam adds the estimated fixed checkpoint-prompt envelope to the trigger count, so compaction starts sooner than the conversation-only estimate. Lower `threshold_percent` to compact sooner:

```rust title="agent/agent.rs"
adam::agent! {
    model: "anthropic/claude-opus-4.8",
    compaction: {
        threshold_percent: 0.75, // default 0.9
    },
}
```

`compaction` also accepts `model` (a separate model used only for generating compaction summaries) and `model_context_window_tokens`.

## Runtime limits

Use `limits` for framework-owned runtime caps. Session usage limits stop the
current durable session from starting another model call after accumulated
provider-reported tokens or model token cost reaches a configured limit:

```rust title="agent/agent.rs"
adam::agent! {
    model: "anthropic/claude-opus-4.8",
    limits: {
        max_input_tokens_per_session: 200_000,
        max_output_tokens_per_session: 20_000,
        max_token_cost_usd_per_session: 1.5,
        session_timeout_ms: 7 * 24 * 60 * 60 * 1_000,
    },
}
```

`session_timeout_ms` sets the idle window for every session, including delegated
sessions. It defaults to 30 days. Each settled turn restarts the window; process
restarts preserve activity through durable replay. A successful deployment
handoff or legacy-session import starts a new window with the configured
duration. Active turns and pending human input can finish before expiration.
When the session has been idle for the full window, adam emits
`session.completed` and releases every continuation address; the next qualifying
channel message starts fresh. Set it to `false` to disable the timeout.
Expiration does not delete stored session data.

Input tokens, output tokens, and model token cost are checked independently.
The model call that crosses a limit is allowed to finish because exact usage
arrives after the call completes. Before the next model call, adam pauses the
session and sends a deterministic continuation prompt with two options:
**Approve** grants a fresh window of each configured size, and **Stop**
cancels the in-flight turn through the standard cancellation path
(`turn.cancelled` → `session.waiting`) — a user decision, not an error. The session stays resumable; because it is
still over budget, the next message re-raises the prompt. Declining a
delegated child's prompt cancels the root turn, which cascades to the whole
delegation tree — the delegating parent never receives an error result it
could retry against a fresh quota share. A reply that answers neither option
is queued while the existing prompt stays pending; adam does not raise another
copy. The reply is processed once the budget is granted.

Sessions that cannot reach a human — task-mode runs such as schedules and
delegated runs without input proxying — skip the prompt and fail the next model
call with `SESSION_TOKEN_LIMIT_REACHED` for token budgets or
`SESSION_TOKEN_COST_LIMIT_REACHED` for model token cost. A delegated task with
no inherited quota also fails instead of raising a continuation prompt that
could only grant another zero-value window.

When `max_input_tokens_per_session` is omitted, root sessions apply a default
input budget of `40_000_000` provider-reported input tokens.
`max_output_tokens_per_session` and `max_token_cost_usd_per_session` are unset by
default. `max_token_cost_usd_per_session` is a US-dollar limit on model token cost,
not tool or infrastructure spend. It uses the cost reported with each model
step; model steps without reported cost do not add to the limit. Set any usage limit to `false` to uncap that axis.

Delegated subagent sessions have no fixed default. When the parent admits a
local child, it starts the child on a share of its unreserved remaining quota
and reserves that share. The share is the remainder divided by the calls that
may still need one when the child is admitted: the child itself, sibling calls
its workflow already sent, every other running workflow tool that holds no child
yet, and one share the parent keeps for itself. A child's share therefore
depends on what is in flight when it is admitted, and later shares only shrink:
a refused call and an unsettled background task keep counting. A completed
child's usage counts against the parent's quota. Token-cost budgets follow the
same rules. Approving a continuation opens a fresh parent window for later
child grants without erasing lifetime usage. An authored child limit applies
only when it is tighter than the parent's grant; an uncapped parent delegates
uncapped children.

A child funded this way gets one top-up from the parent at its ceiling: another
share, computed the same way. A child resumed by a later call is funded with a
fresh share and keeps its top-up. At its next ceiling, or when the parent has
nothing left to grant, the child fails with `SESSION_TOKEN_LIMIT_REACHED`
(`SESSION_TOKEN_COST_LIMIT_REACHED` for a cost budget) and its caller gets an
error result. The person is not asked to continue. A child continued outside a
call the parent funds keeps the continuation prompt described above.

A reservation lasts while the parent leases the child's handle to the call. If
the workflow run that made the call ends while its child is still running, the
reservation is released and that child can keep spending up to its ceiling.

## Experimental: workflow durability

By default, adam commits a durable workflow step after every model call and its
inline tool calls. You can experimentally let one workflow step run several
sequential model calls:

```rust title="agent/agent.rs — examples/weather-agent/agent/agent.rs"
adam::agent! {
    description: "Answers weather questions and forecasts.",
    model: "anthropic/claude-sonnet-5",
    reasoning: "medium",
    limits: { session_timeout_ms: 3_600_000, max_input_tokens_per_session: false },
    experimental: { workflow: { model_calls_per_step: 1, retention: "default" } },
}
```

`experimental.workflow.model_calls_per_step` is a positive-integer ceiling. It defaults to
`1` and applies independently to each root agent or declared subagent. A higher
value can reduce checkpoint overhead in sequential tool loops, but it
widens the replay unit: if the durable step is interrupted, its earlier model
calls and inline tool executions can run again. That can repeat provider costs,
events, and side effects. Use stable idempotency keys for non-idempotent tools.

adam ends a batch before it waits for input, authorization, or blocking
coordination, and before it acknowledges a background task. A batch can also
end below the configured ceiling when the turn completes or steering arrives.
This option is experimental and may change or disappear in any release.

### Where eve's Workflow world selection goes

eve's `experimental.workflow.world` selects an npm `@workflow/world-*` package (Postgres, etc.) to swap out Vercel's durable backend. adam has no npm packages to swap: `experimental.workflow.world` here is a durable-backend *selector string* (`"sqlite"`, `"postgres"`, or a custom name registered by your own code), resolved entirely within the compiled binary — there is nothing to `pnpm add` or pin a version of.

## Run data retention

The runtime keeps each run's data after the run finishes: model and tool
payloads, streamed output, and the event log adam replays from. Set
`experimental.workflow.retention` to `0` to have it deleted as soon as the run
finishes instead:

```rust title="agent/agent.rs"
adam::agent! {
    model: "anthropic/claude-opus-4.8",
    experimental: {
        workflow: {
            retention: 0,
        },
    },
}
```

This applies to every run that owns the session, including successor owners
started after a deployment handoff, and to the run that collects session
activity. Runs adam starts for other purposes keep the durable backend's default: session
timeouts, background tasks, and [workflow tools](./tools/workflows).

The value applies per agent. A [subagent](./subagents) that runs its own session
uses its own value, unlike `experimental.workflow.world`, which is root-only.

> ⚠️ **At `0`, a finished session's output is usually gone before you can read it.** Since data is deleted immediately before it can be read back, results and transcripts become unreadable and a client polling for a finished session's output can see it disappear.

## Other `agent!` fields

The `agent!` macro takes a few more fields, all optional. For the exact struct, see the [Rust API Reference](./reference/rust-api.md).

| Field              | Type                                     | Default          | Description                                                                                                                                                                                                                                               |
| ------------------ | ----------------------------------------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `description`      | `String`                                  | none              | What this agent does. Required for a subagent (it becomes the parent-visible tool description); optional and informational on the root agent.                                                                                                           |
| `reasoning`        | reasoning effort string                   | provider default | Provider-agnostic reasoning effort forwarded to the agent's turn model calls.                                                                                                                                                                             |
| `model_options`    | `{ provider_options?, prompt_cache_ttl? }` | none              | Provider option overrides forwarded to the model call, and the Anthropic prompt-cache lifetime (`"5m"` or `"1h"`, see [Prompt cache lifetime](#prompt-cache-lifetime)).                                                                                 |
| `limits`           | `{ session_timeout_ms, max_input_tokens_per_session, max_output_tokens_per_session, max_token_cost_usd_per_session }` | field-specific   | Framework-owned runtime limits. Sessions complete after 30 idle days by default; usage-limit defaults and inheritance are described above. Set a limit to `false` to disable it.                                                                               |
| `experimental`     | `{ workflow? }`                           | unset             | Unstable opt-ins. `workflow.world` selects the durable backend on the root agent; `workflow.model_calls_per_step` batches sequential model calls into a wider replay unit; `workflow.retention` controls how long the durable runtime keeps run data. |
| `output_schema`    | a JSON Schema object                      | none              | Structured return type for function-like invocations such as a subagent turn, schedule, or remote job. Ordinary interactive turns ignore it unless the client supplies a per-message schema.                                                              |
| `build`            | `{ external_dependencies?: [String] }`    | none              | Kept for manifest shape parity with eve's hosted-build packaging controls; adam links everything statically, so this has no build-time effect today.                                                                                                     |
| `tool`             | `bool`                                    | `true`            | Exposes this agent to its parent model as a tool. On the root agent, controls the built-in `agent` tool. A subagent with `tool: false` remains callable from authored workflow tools through `ctx.agent()`.                                              |
| `default_tools`    | `bool`                                    | `true`            | Whether the framework-provided default tool set (`bash`, `read_file`, `write_file`, `load_skill`, …) is registered for this agent.                                                                                                                       |

## Where adjacent settings live

| Concern                       | Lives in                                                                          |
| ------------------------------ | ---------------------------------------------------------------------------------- |
| Instructions prompt            | `agent/instructions.md`, [Instructions](./instructions.md)                        |
| Per-tool approval (HITL)       | `agent/tools/*.rs`, [Tools](./tools)                                              |
| Inbound auth & network policy  | the channel layer, [Auth & route protection](./guides/auth-and-route-protection)  |
| Sandbox / workspace            | `agent/sandbox.rs`, [Sandbox](./sandbox.md)                                       |
| Telemetry & debugging          | `agent/instrumentation/`, [Instrumentation](./observability/instrumentation)      |

## What to read next

- [Default harness](./concepts/default-harness) for compaction and model context, and [Built-in tools](./concepts/built-in-tools) for the framework-provided tool set
- [Rust API Reference](./reference/rust-api.md) for every `agent!` field and type
- [Subagents](./subagents) for the `description` requirement and child-agent config
