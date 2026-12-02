---
title: "Overview"
description: "Define repeatable scored checks for an adam agent with #[adam::eval] and run them with the adam_evals runner."
---

An eval is a scored check that runs your agent against real sessions and grades the result, catching regressions when you change a prompt or a tool. Drive the agent through one or more turns, assert on what it did (the run completed, the right tool ran, the reply contains the right text), and optionally ship the results to Braintrust or Datadog.

Evals exercise the same HTTP surface your users hit. The runner boots (or targets) a real agent server, drives sessions through the `adam-client` Rust client the same way any other caller of the `/eve/v1/*` protocol would, and grades what comes back, so a passing eval means the agent booted, accepted a request, and produced the result you asserted.

## `#[adam::eval]`

adam discovers evals in `.eval.rs` files inside the app-root `evals/` package: a small crate whose own `evals/` source directory holds the eval files next to `evals.config.rs`. Each file is one or more evals by default: one `async fn` annotated `#[adam::eval]` per graded case (see [Cases](./cases.md) for how a dataset fans out over several functions). The file path (relative to that inner `evals/` directory) is the eval's identity, so you don't author an `id` or `name` — a file with one eval takes the file's path-derived id, and a file with several takes `<file-id>/<function name>`.

```text
my-agent/
├── agent/
├── evals/                  # the evals package
│   ├── Cargo.toml          # deps: adam, adam-evals, tokio; build-dep: adam-build
│   ├── build.rs            # fn main() { adam_build::evals(); }
│   └── evals/
│       ├── evals.config.rs
│       ├── smoke.eval.rs
│       └── weather/
│           ├── brooklyn_forecast.eval.rs
│           └── no_tools_for_greetings.eval.rs
└── Cargo.toml
```

The evals package does not need to be a member of the agent's workspace: `adam eval` builds it
from `evals/` (sharing the app's `target/` when it is its own workspace root) and writes
`evals/src/main.rs` the first time. See `e2e/fixtures/hello/evals` for a complete example.

An eval is a single `async fn(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort>`. You drive the agent with `t` and assert on the run with the same `t`:

```rust title="evals/weather/brooklyn_forecast.eval.rs"
#[adam::eval(description: "Basic message and tool-usage coverage for the weather agent.")]
async fn brooklyn_forecast(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("What is the weather in Brooklyn?").await?;
    t.succeeded();
    t.called_tool("get_weather", Default::default());
    t.check(
        turn.message.clone().unwrap_or_default().into(),
        adam_evals::expect::includes("Sunny"),
    );
    Ok(())
}
```

`test` is not a separate field the way eve's `defineEval({ test })` needed one — the annotated function *is* the test. The rest of `#[adam::eval(...)]`'s options are all optional: `description`, `judge`, `tags`, `timeout_ms`, `metadata`, and `reporters`. `#[adam::eval]` rejects eve's removed legacy keys (`id`, `name`, `input`, `run`, `checks`, `scores`, `expected`, `thresholds`, `parse_output`, `model`, `model_options`, `cases`, `requires`) at compile time with guidance toward their replacement, enforced in `adam-macros/src/eval.rs`.

## `evals/evals.config.rs`

Every `evals/` directory needs exactly one `evals.config.rs` at its root, authored with `adam::eval_config!`. It declares the defaults every eval shares:

```rust title="evals/evals.config.rs"
adam::eval_config! {
    judge: { model: EvaluationModel::Id("typesafe-ai/jev".to_string()) },
}
```

Everything is optional. `judge` sets the default model for [LLM-as-judge](./judge.md) assertions (`t.judge.criteria(...)`); omit it to use the default evaluator, `typesafe-ai/jev`. Deterministic evals make no judge requests. `reporters`, `max_concurrency`, and `timeout_ms` round out the defaults. Config `reporters` observe every eval in the run, so set one `Braintrust(...)` here instead of adding it to each eval. CLI/runner flags (`--max-concurrency`, `--timeout`) and per-eval values take precedence over the config defaults.

## Deterministic fixture models

Use `adam::models::mock_fn` when an eval fixture needs to exercise adam's runtime without calling a model provider. It is adam's form of eve's `mockModel`: it registers a responder under a name and returns the authored model that resolves to it. A static fixture can be one line:

```rust title="agent/agent.rs"
use adam::models::MockModelRequest;

adam::agent! {
    model: adam::models::mock_fn("fixture", |_: &MockModelRequest| "A deterministic reply"),
    model_context_window_tokens: 200_000,
}
```

A mock model has no gateway catalog entry, so author `model_context_window_tokens` next to it.

The responder is a function of the request, so it can branch on the conversation. It receives an adam-owned view of the prompt: `messages`, `last_user_message`, `user_messages`, `user_message_count`, the available `tools`, and prior `tool_results`:

```rust title="agent/agent.rs"
adam::agent! {
    model: adam::models::mock_fn("turn-aware", respond),
    model_context_window_tokens: 200_000,
}

fn respond(request: &MockModelRequest) -> String {
    format!(
        "Turn {}: {}",
        request.user_message_count,
        request.last_user_message.as_deref().unwrap_or_default()
    )
}
```

A responder may return plain text (`&str` or `String`), a full `MockModelResponse { text, tool_calls, usage }` for deterministic tool loops or explicit token counts, or a `Result` whose `Err` fails the model call the way a throwing eve responder does:

```rust title="agent/agent.rs"
use adam::models::{MockModelRequest, MockModelResponse, MockModelToolCall};

adam::agent! {
    model: adam::models::mock_fn("weather-fixture", respond),
    model_context_window_tokens: 200_000,
}

fn respond(request: &MockModelRequest) -> MockModelResponse {
    match request.tool_results.iter().find(|result| result.name == "get_weather") {
        None => MockModelResponse {
            tool_calls: vec![MockModelToolCall::new(
                "get_weather",
                serde_json::json!({ "city": "Brooklyn" }),
            )],
            ..Default::default()
        },
        Some(result) => format!("Weather: {}", result.output).into(),
    }
}
```

The name is the model id (the provider is `eve-mock`), so it plays the role of eve's `modelId` option. The responder is an `Fn`, not `FnMut`: a reply must depend only on the request, so a replayed durable step gets the same reply. Where an eve fixture keeps mutable state between calls, derive the same value from the request instead (for example, count the assistant messages already in `messages`). Registering the same name again replaces the earlier responder. Set `ADAM_MOCK_CAPTURE` to append every request the model sees to a file while debugging a fixture.

`mock_fn` handles both generated and streamed responses, derives deterministic response metadata, and estimates token usage when you do not supply `usage`. Because the model is part of the agent definition, use it for a dedicated fixture agent; it remains mocked whether that fixture runs locally or as a deployed eval target. The e2e fixtures `agent-evaluate`, `agent-memory`, and `agent-agent-tool-controls` use it end to end.

Related seams:

- `adam::models::mock("name")` resolves a model registered elsewhere, such as a JSON-scripted catalog loaded from `ADAM_MOCK_SCRIPT`. A catalog entry with the same name as a `mock_fn` responder replaces it, so a fixture should use one or the other.
- `adam_evals::mock_model(Some(text))` and `adam_evals::mock_model::mock_model_with(respond)` build an unregistered `MockModel` for code that drives a language model directly, such as a unit test or an `EvaluationModel::Model(..)`, rather than an agent's `model:` field.
- For a deterministic judge, see [`mock_evaluation_model`](./judge.md#deterministic-judges-for-fixtures).

## The `t` context

`t: EvalContext` is both the driver and the assertion surface. There are no separate `input`, `run`, `checks`, or `scores` fields. You write ordinary control flow, sending turns and asserting inline.

- **Drive** the agent: `t.session(options)` creates an empty session; `t.send(message, options)` / `t.send_text(text)` create a session with its first message and return a turn. Continue through `turn.session.send_text(...)`. Session handles also expose `start`, `cancel`, `respond`, `respond_all`, `send_file`, and `require_input_request`. Read output from `turn.message`, and conversation state from `turn.session`. See [Cases](./cases.md).
- **Assert** with three surfaces, covered next.

## Three assertion surfaces

Each surface matches a genuinely different kind of judgment:

- **Scoped methods** (the `EvalAssertions` trait) read the final whole run on `t`, snapshot one independent session when invoked there, or inspect one immutable `EvalTurn`. See [Assertions](./assertions.md).
- **`t.check(value, assertion)`** grades an explicit value with a deterministic builder from `adam_evals::expect`, such as `t.check(turn.message.clone().unwrap_or_default().into(), includes("sunny"))`. Grade `turn.message`, an intermediate draft, parsed JSON, or anything else. See [Assertions](./assertions.md).
- **`t.judge`** is the LLM-as-judge surface (`JudgeContext`), like `t.judge.criteria("cites a source")`. It grades the most recently settled turn's assistant message by default; pass `JudgeOpts { on: Some(turn.session.transcript().into()), .. }` to grade a multi-turn conversation. The judge uses the configured judge model, never the agent under test. See [Judge](./judge.md).

Note the one Rust-shaped difference from eve throughout: eve's `t.judge(...)` and `t.target` are a callable and a property; adam's are a field (`t.judge`) holding a small API (`.criteria(...)`, `.question(...)`, `.batch(...)`) and a method (`t.target()`), since Rust has no callable-object or dynamic-property sugar.

## Gate vs soft

Every assertion returns a chainable `AssertionHandle`, so severity rides on the assertion itself. There is no separate thresholds map.

- **Gates** are hard. A failed gate marks the eval `failed` and the run reports a non-zero outcome. Run-level methods, `includes`, `equals`, and `matches` are gates by default.
- **Soft** assertions are tracked data. They land in reports and artifacts, and a below-threshold soft assertion marks the eval `scored` (visible but not fatal, unless you pass `--strict`). `similarity` and every `t.judge` assertion are soft by default. A soft assertion with no threshold is tracked-only and never fails.

Override per assertion: `.gate(threshold)` promotes to a hard gate, `.soft(threshold)` demotes to tracked, and `.at_least(threshold)` is a soft assertion with a bar.

```rust
t.succeeded(); // gate
t.called_tool("get_weather", Default::default()).soft(None); // record as a metric, don't gate
t.judge.criteria("cites a source"); // soft, tracked (no threshold)
t.judge
    .criteria_with(
        "The response is consistent with the reference.",
        JudgeOpts { on: Some(serde_json::json!({ "response": turn.message, "reference": reference })), ..Default::default() },
    )
    .at_least(0.7); // soft, gated under --strict at 0.7
```

Use `await t.require(value, assertion)` for a gate that must pass before the script can safely continue (it returns `EvalAbort::RequirementFailed` through `?`, so a Rust eval reaches for `?` the way eve's version returns early). Use `t.skip(reason)` as the first operation for an intentionally unsupported target capability.

## Run evals

```bash
adam eval                  # run every discovered eval against a local copy of the agent
adam eval weather          # one eval, or everything under evals/weather/
adam eval --url https://<app>
```

`adam eval` builds the `evals/` package (its `build.rs` calls `adam_build::evals()`) and runs it; the runner underneath is the `adam_evals` library. See [Running evals](./running.md) for flags, exit codes, and CI.

## A good baseline

Most apps do fine with a few small smoke evals. Assert behavior with `t.succeeded()` plus one or two content checks, keep dataset fixtures alongside `evals/`, and reach for a judge or Braintrust only when you need fuzzy grading or shared result review. In CI, run with `strict: true` so soft threshold misses fail the build too.

## What to read next

The rest of this section covers each piece:

- [Cases](./cases.md): single-turn evals, scripted multi-turn evals, and dataset fan-out
- [Assertions](./assertions.md): run-level methods and `t.check` value assertions, with matchers and severity
- [Judge](./judge.md): LLM-as-judge grading and the judge model
- [Targets](./targets.md): local vs remote targets for the same eval files
- [Reporters](./reporters.md): Braintrust, Datadog, and JUnit XML
- [Running evals](./running.md): the `adam_evals` runner, exit codes, and what's missing from `adam-cli`
