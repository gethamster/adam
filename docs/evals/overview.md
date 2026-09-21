---
title: "Overview"
description: "Define repeatable scored checks for an adam agent with #[adam::eval] and run them with the adam_evals runner."
---

An eval is a scored check that runs your agent against real sessions and grades the result, catching regressions when you change a prompt or a tool. Drive the agent through one or more turns, assert on what it did (the run completed, the right tool ran, the reply contains the right text), and optionally ship the results to Braintrust or Datadog.

Evals exercise the same HTTP surface your users hit. The runner boots (or targets) a real agent server, drives sessions through the `adam-client` Rust client the same way any other caller of the `/eve/v1/*` protocol would, and grades what comes back, so a passing eval means the agent booted, accepted a request, and produced the result you asserted.

## `#[adam::eval]`

adam discovers evals under the app-root `evals/` directory, in `.eval.rs` files. Each file is one or more evals by default: one `async fn` annotated `#[adam::eval]` per graded case (see [Cases](./cases) for how a dataset fans out over several functions). The file path is the eval's identity, so you don't author an `id` or `name` — a file with one eval takes the file's path-derived id, and a file with several takes `<file-id>/<function name>`.

```text
my-agent/
├── agent/
├── evals/
│   ├── evals.config.rs
│   ├── smoke.eval.rs
│   └── weather/
│       ├── brooklyn_forecast.eval.rs
│       └── no_tools_for_greetings.eval.rs
└── Cargo.toml
```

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

Everything is optional. `judge` sets the default model for [LLM-as-judge](./judge) assertions (`t.judge.criteria(...)`); omit it to use the default evaluator, `typesafe-ai/jev`. Deterministic evals make no judge requests. `reporters`, `max_concurrency`, and `timeout_ms` round out the defaults. Config `reporters` observe every eval in the run, so set one `Braintrust(...)` here instead of adding it to each eval. CLI/runner flags (`--max-concurrency`, `--timeout`) and per-eval values take precedence over the config defaults.

## Deterministic fixture models

Use `adam_evals::mock_model` when an eval fixture needs to exercise adam's runtime without calling a model provider. A static fixture can be one line:

```rust title="agent/agent.rs"
adam::agent! {
    model: adam_evals::mock_model(Some("A deterministic reply")),
    model_context_window_tokens: 200_000,
}
```

Pass a callback (`adam_evals::mock_model::mock_model_with`) when the reply depends on the conversation. The callback receives an adam-owned view of the prompt, including `last_user_message`, `user_messages`, `user_message_count`, available `tools`, and prior `tool_results`:

```rust title="agent/agent.rs"
adam_evals::mock_model::mock_model_with(|request: MockModelRequest| -> MockModelResponse {
    format!(
        "Turn {}: {}",
        request.user_message_count,
        request.last_user_message.unwrap_or_default()
    )
    .into()
});
```

The callback may return a full `MockModelResponse { text, tool_calls, usage }` for deterministic tool loops or explicit token counts:

```rust title="agent/agent.rs"
adam_evals::mock_model::mock_model_with(|request: MockModelRequest| -> MockModelResponse {
    if request.tool_results.is_empty() {
        MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall::new(
                "get_weather",
                serde_json::json!({ "city": "Brooklyn" }),
            )],
            usage: None,
        }
    } else {
        format!("Weather: {:?}", request.tool_results[0].output).into()
    }
});
```

`mock_model(None)` uses eve's `"Mock response"` default text. It handles both generated and streamed responses, derives deterministic response metadata, and estimates token usage. Because the model is part of the agent definition, use it for a dedicated fixture agent; it remains mocked whether that fixture runs locally or as a deployed eval target. (This is a separate mechanism from `adam::models::mock("name")`, the general-purpose JSON-scripted model seam used outside evals — see [the CLI/model reference](../reference/rust-api) — pick whichever fits the fixture: `adam_evals::mock_model` needs no external script file.)

## The `t` context

`t: EvalContext` is both the driver and the assertion surface. There are no separate `input`, `run`, `checks`, or `scores` fields. You write ordinary control flow, sending turns and asserting inline.

- **Drive** the agent: `t.session(options)` creates an empty session; `t.send(message, options)` / `t.send_text(text)` create a session with its first message and return a turn. Continue through `turn.session.send_text(...)`. Session handles also expose `start`, `cancel`, `respond`, `respond_all`, `send_file`, and `require_input_request`. Read output from `turn.message`, and conversation state from `turn.session`. See [Cases](./cases).
- **Assert** with three surfaces, covered next.

## Three assertion surfaces

Each surface matches a genuinely different kind of judgment:

- **Scoped methods** (the `EvalAssertions` trait) read the final whole run on `t`, snapshot one independent session when invoked there, or inspect one immutable `EvalTurn`. See [Assertions](./assertions).
- **`t.check(value, assertion)`** grades an explicit value with a deterministic builder from `adam_evals::expect`, such as `t.check(turn.message.clone().unwrap_or_default().into(), includes("sunny"))`. Grade `turn.message`, an intermediate draft, parsed JSON, or anything else. See [Assertions](./assertions).
- **`t.judge`** is the LLM-as-judge surface (`JudgeContext`), like `t.judge.criteria("cites a source")`. It grades the most recently settled turn's assistant message by default; pass `JudgeOpts { on: Some(turn.session.transcript().into()), .. }` to grade a multi-turn conversation. The judge uses the configured judge model, never the agent under test. See [Judge](./judge).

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

There is no `adam eval` subcommand in `adam-cli` yet (`adam-cli` currently implements `init`, `build`, `start`, `dev`, `info`, `set` — see the [CLI reference](../reference/cli)). The runner itself is a complete, real library, `adam_evals`: a hand-written `evals/` package binary calls `adam_evals::run(RunOptions::new(app_root, ADAM_EVAL_FILES))`, where `ADAM_EVAL_FILES` comes from a `build.rs` that calls `adam_build::evals()`. See [Running evals](./running) for the exact shape and what's missing today.

## A good baseline

Most apps do fine with a few small smoke evals. Assert behavior with `t.succeeded()` plus one or two content checks, keep dataset fixtures alongside `evals/`, and reach for a judge or Braintrust only when you need fuzzy grading or shared result review. In CI, run with `strict: true` so soft threshold misses fail the build too.

## What to read next

The rest of this section covers each piece:

- [Cases](./cases): single-turn evals, scripted multi-turn evals, and dataset fan-out
- [Assertions](./assertions): run-level methods and `t.check` value assertions, with matchers and severity
- [Judge](./judge): LLM-as-judge grading and the judge model
- [Targets](./targets): local vs remote targets for the same eval files
- [Reporters](./reporters): Braintrust, Datadog, and JUnit XML
- [Running evals](./running): the `adam_evals` runner, exit codes, and what's missing from `adam-cli`
