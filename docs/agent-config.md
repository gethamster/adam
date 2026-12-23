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

`adam::models::anthropic(id)` takes an optional native provider model ID (`adam::models::anthropic::default()` uses `claude-sonnet-5`) and uses `ANTHROPIC_API_KEY`. `adam::models::openai(id)` defaults to `gpt-5.6-luna-fast` on the Responses API and uses `OPENAI_API_KEY`. `adam::models::chatgpt(id)` bills to a local ChatGPT login instead of an API key (dev-only; cannot run in a deployment). `adam::models::gateway(base_url, model, api_key_env)` targets any OpenAI-compatible gateway by URL. `adam::models::ollama(model)` targets a local Ollama daemon. `adam::models::mock(name)` resolves a model from the process-local mock registry (for example a JSON-scripted catalog; see `e2e/fixtures/hello` for a worked example), and `adam::models::mock_fn(name, respond)` registers a programmatic responder and returns the model that resolves to it — the deterministic seams used in tests (see [Deterministic fixture models](./evals/overview.md#deterministic-fixture-models)). Because a mock instance has no gateway catalog entry, pair it with an explicit `model_context_window_tokens`:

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

`model` also accepts a `dynamic!(model |ctx| async move { .. })` resolver. The function must
return the concrete model before each call; a dynamic model has no compiled
default.

```rust title="agent/agent.rs"
adam::agent! {
    description: "Escalates to a stronger model for enterprise-plan callers.",
    model: adam::dynamic!(model |ctx: adam::DynamicResolveContext| async move {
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
        }),
}
```

The function receives the dynamic resolver context and return a `ModelSelection` (a gateway model id, a direct-provider `StaticModel`, or the full selection struct below). Returning an error fails the turn; the session stays open for the next message.

- **Evaluation.** The function runs before each model call against the current immutable frame.
  Use `ctx.memo.get_or_init` with an explicit JSON key to reuse work for a session, principal,
  turn, or other chosen scope.
- **History.** `ctx.messages().await` reads live model history. History and sandbox access return
  errors during restoration; retained frame values and memo observations rebuild the definition.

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

Use `limits.session_usage` to decide when a durable session must pause before
another model call. The policy receives `total`, the lifetime provider-reported
usage, and `window`, usage since the last approved continuation. Return `Ok(true)`
when the limit is reached, or `Ok(false)` to continue:

```rust title="agent/agent.rs"
adam::agent! {
    model: "anthropic/claude-opus-4.8",
    limits: {
        session_usage: adam::SessionUsageLimit::new(|usage| {
            Ok(usage.window.input_tokens.saturating_sub(usage.window.cache_read_tokens) >= 200_000
                || usage.window.output_tokens >= 20_000
                || usage.window.cost_usd.unwrap_or_default() >= 1.5)
        }),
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

When `session_usage` is omitted, the default pauses at `40_000_000` input tokens
in the approved window, excluding cache reads. Cache writes still count. Set
`session_usage: false` to disable the guard. Both policy arguments contain raw
input, output, cache-read, cache-write, and optional model token cost values;
input includes cached tokens. A custom policy chooses which fields to count.
Cost is provider-reported model token cost in US dollars, not tool or
infrastructure spend. Unreported cost does not add a cost value. An empty usage
window is allowed before evaluating the policy.

A model call may cross the limit because its exact usage arrives after it
finishes. Before the next call, an interactive session presents a deterministic
continuation prompt. **Approve** starts a fresh approved window while preserving
lifetime totals, including delegated work, compaction and discarded attempts.
The active turn remains open while this prompt waits; parking emits no turn
epilogue. **Approve** resumes that same turn and the model call that was stopped
before admission. **Stop** uses the existing turn cancellation path and withdraws
the prompt. A reply that answers neither option stays queued behind the prompt;
it is processed once, after an authorized continuation. A fresh typed answer is
matched before queued text is merged. An older supported checkpoint whose turn
already completed keeps that history: queued text stays silent, and an authorized
continuation can start the next turn. A session that cannot request human input
fails with `SESSION_USAGE_LIMIT_REACHED` instead. A policy error stops admission before a
provider call rather than disabling the guard.

Each delegated child uses its own authored policy, or the root policy when it
has none. A child may explicitly disable the guard or choose a different policy.
Dynamic subagent selections use the root policy. These policies are independent:
adam does not divide the parent's remaining budget among children or grant
numeric top-ups. A child's actual usage is counted in its parent's total when
the child replies, once per settlement. Children can spend concurrently before
the parent's next policy check; this is not a cap on total in-flight spend.

The retired `max_input_tokens_per_session`, `max_output_tokens_per_session`, and
`max_token_cost_usd_per_session` options must be replaced with an explicit
policy and the application recompiled. Old compiled declarations are rejected;
they do not silently select the default. Persisted lifetime usage remains intact.
A legacy checkpoint with an unresolved numeric quota obligation is refused
before further model or child dispatch instead of inventing a settlement.

## Experimental: workflow durability

By default, adam commits a durable workflow step after every model call and its
inline tool calls. You can experimentally let one workflow step run several
sequential model calls:

```rust title="agent/agent.rs — examples/weather-agent/agent/agent.rs"
adam::agent! {
    description: "Answers weather questions and forecasts.",
    model: "anthropic/claude-sonnet-5",
    reasoning: "medium",
    limits: { session_timeout_ms: 3_600_000, session_usage: false },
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

eve's `experimental.workflow.world` selects an npm `@workflow/world-*` package (Postgres, etc.) to swap out Vercel's durable backend. adam has no npm packages to swap: `experimental.workflow.world` is accepted on the root agent for compatibility and copied into the compiled manifest, but no store is chosen from it. The server keeps its journal in SQLite, or in memory under `ADAM_STORE=memory`; see [Persist workflow state](./guides/deployment/self-hosting.md#persist-workflow-state).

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
timeouts, background tasks, and [workflow tools](./tools/workflows.md).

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
| `limits`           | `{ session_timeout_ms, session_usage }` | field-specific   | Framework-owned idle timeout and usage policy. The default usage window allows 40M input tokens excluding cache reads. Set `session_usage` to `false` to disable that guard.                                                                               |
| `experimental`     | `{ workflow? }`                           | unset             | Unstable opt-ins. `workflow.world` is eve compatibility metadata on the root agent and selects no store; `workflow.model_calls_per_step` batches sequential model calls into a wider replay unit; `workflow.retention` controls how long the durable runtime keeps run data. |
| `output_schema`    | a JSON Schema object                      | none              | Structured return type for function-like invocations such as a subagent turn, schedule, or remote job. Ordinary interactive turns ignore it unless the client supplies a per-message schema.                                                              |
| `build`            | `{ external_dependencies?: [String] }`    | none              | Kept for manifest shape parity with eve's hosted-build packaging controls; adam links everything statically, so this has no build-time effect today.                                                                                                     |
| `tool`             | `bool`                                    | `true`            | Exposes this agent to its parent model as a tool. On the root agent, controls the built-in `agent` tool. A subagent with `tool: false` remains callable from authored workflow tools through `ctx.agent()`.                                              |
| `default_tools`    | `bool`                                    | `true`            | Whether the framework-provided default tool set (`bash`, `read_file`, `write_file`, `load_skill`, …) is registered for this agent.                                                                                                                       |

## Where adjacent settings live

| Concern                       | Lives in                                                                          |
| ------------------------------ | ---------------------------------------------------------------------------------- |
| Instructions prompt            | `agent/instructions.md`, [Instructions](./instructions.md)                        |
| Per-tool approval (HITL)       | `agent/tools/*.rs`, [Tools](./tools)                                              |
| Inbound auth & network policy  | the channel layer, [Auth & route protection](./guides/auth-and-route-protection.md)  |
| Sandbox / workspace            | `agent/sandbox.rs`, [Sandbox](./sandbox.md)                                       |
| Telemetry & debugging          | `agent/instrumentation/`, [Instrumentation](./guides/instrumentation/instrumentation.md)      |

## What to read next

- [Default harness](./concepts/default-harness.md) for compaction and model context, and [Built-in tools](./concepts/built-in-tools.md) for the framework-provided tool set
- [Rust API Reference](./reference/rust-api.md) for every `agent!` field and type
- [Subagents](./subagents) for the `description` requirement and child-agent config
