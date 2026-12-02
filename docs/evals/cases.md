---
title: "Cases"
description: "Author single-turn and multi-turn evals with an async fn(t), and fan a dataset out over several #[adam::eval] functions."
---

Each `#[adam::eval]` function is one graded case by default; a dataset fans out over several functions in one file (covered below). The runner executes each annotated function against the target, captures every event, and computes a verdict from the [assertions](./assertions.md) you recorded. Every eval shares one shape, whether single-turn, multi-turn, human-in-the-loop (HITL), or dataset-driven: one `async fn(t: EvalContext) -> Result<(), EvalAbort>` that drives the agent and asserts inline.

Before adding a case, create the required config at the root of `evals/`. An empty config is enough when you do not need shared judge, reporter, concurrency, or timeout settings:

```rust title="evals/evals.config.rs"
adam::eval_config! {}
```

## Single-turn evals

The common case sends one turn and asserts on the reply. `t.send_text(input)` resolves once the turn settles, and the returned turn's `.message` is the assistant reply:

```rust title="evals/weather/brooklyn_forecast.eval.rs"
#[adam::eval]
async fn brooklyn_forecast(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("What is the weather in Brooklyn?").await?;
    t.succeeded();
    t.check(
        turn.message.clone().unwrap_or_default().into(),
        includes("Sunny"),
    );
    Ok(())
}
```

Some evals only care about behavior, not text. Assert on the run and skip the content check entirely:

```rust title="evals/weather/no_tools_for_greetings.eval.rs"
#[adam::eval]
async fn no_tools_for_greetings(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("Hello!").await?;
    t.succeeded();
    t.not_called_tool("get_weather");
    Ok(())
}
```

## Organizing with directories

Identity is the file path, so directories are the grouping mechanism. `evals/weather/brooklyn_forecast.eval.rs` gets the id `weather/brooklyn_forecast`, and running with a `weather` filter runs everything under `evals/weather/`. Shared constants and helpers live in sibling non-eval files (any name that doesn't end in `.eval.rs`):

```text
evals/
├── evals.config.rs
├── weather/
│   ├── shared.rs                     # helpers, not an eval
│   ├── brooklyn_forecast.eval.rs
│   └── no_tools_for_greetings.eval.rs
└── smoke.eval.rs
```

## Multi-turn evals

Drive several turns in sequence for branching, HITL approvals, structured output, attachments, or multiple sessions. Because assertions live in the function, an intermediate value is a local variable. Keep each turn in a local variable and continue through its `.session`.

```rust title="evals/draft_then_send.eval.rs"
#[adam::eval]
async fn draft_then_send(t: EvalContext) -> Result<(), EvalAbort> {
    let draft = t.send_text("Draft the follow-up email.").await?;
    t.check(
        draft.message.clone().unwrap_or_default().into(),
        includes("Best regards"),
    );
    t.judge.criteria("professional tone").at_least(0.6);

    draft.session.send_text("Now send it.").await?;
    t.called_tool("send_email", Default::default());
    Ok(())
}
```

Use scoped assertions for intermediate turns. When later control flow depends on a value-level check, `t.require` records a gate and stops the script (via `?`) if it fails:

```rust title="evals/session_continuity.eval.rs"
#[adam::eval]
async fn session_continuity(t: EvalContext) -> Result<(), EvalAbort> {
    let first = t.send_text("My favorite word is marigold.").await?;

    let second = first.session.send_text("What is my favorite word?").await?;
    t.require(second.session_id.clone().into(), equals(first.session_id.clone().into()))
        .await?;

    t.succeeded();
    second.message_includes("marigold");

    t.judge
        .criteria_with(
            "The assistant remembers the user's favorite word across turns",
            JudgeOpts { on: Some(first.session.transcript().into()), ..Default::default() },
        )
        .at_least(0.8);
    Ok(())
}
```

## The drive API

Every `t.session(options)` or `t.send(...)`/`t.send_text(...)` creates a new independent conversation. Continue an existing conversation through its session handle. Events from all sessions feed the same run-level assertions.

- `t.session(options)` creates a session without starting a turn or consuming its stream. It resolves once accepted with an `EvalSession` whose `.session_id()` and `.client_state()` are available. `CreateSessionOptions` accepts per-request `headers` and `signal`; creation uses the eval timeout signal by default.
- `t.send(message, options)` / `t.send_text(text)` create a new session with its first message in one request and wait for the turn to settle. The returned `EvalTurn` carries `.session`, `.message`, and `.expect_ok()`.
- `session.send(message, options)` / `session.send_text(text)` send a follow-up on that session and wait for it to settle.
- `session.start(message, options)` starts a text turn and returns as soon as the server accepts it, as an `EvalLiveTurn`. The live turn exposes `.session()`, `.session_id()`, `.wait_for_event(...)`, `.cancel()`, and `.result()`.
- `session.cancel()` requests cooperative cancellation of that session's active turn.
- `session.send_file(text, path, media_type)` attaches a local file as a data URL.
- `session.require_input_request(filter)` records a gate, requires exactly one pending request, and returns it. Filters match tool name, action input, prompt, display, and option ids.
- `session.respond(responses, options)` answers specific pending input requests and sends them as the next turn. `session.start_respond(...)` returns a live turn for the same operation.
- `session.respond_all(option_id)` answers every pending input request with the same option and sends the responses as the next turn.
- `session.events()` returns the events captured for that session. `session.transcript()` formats its observed user and assistant messages in turn order.

The transcript uses `User:` and `Assistant:` labels separated by blank lines. It excludes reasoning, tool calls, tool results, and messages from other sessions. It updates after each turn settles, so read it after `session.send(...)`, `session.respond(...)`, or `live.result()`.

Each `send`/`send_text` (and `respond`/`respond_all`) resolves to an `EvalTurn` with `.message`, `.data`, `.events`, `.input_requests`, `.tool_calls`, `.session`, `.session_id`, `.status`, and `.expect_ok()`. Turn results retain their captured output and events; `.session` references the live conversation handle. `expect_ok()` returns `Err(EvalTurnFailedError)` only when the turn ended failed; a session left open for a next message is the normal end state of a successful turn.

## Prewarming a session

Use `t.session(options)` to create a session before its first message:

```rust title="evals/prewarm.eval.rs"
#[adam::eval]
async fn prewarm(t: EvalContext) -> Result<(), EvalAbort> {
    let session = t.session(Default::default()).await?;
    let turn = session.send_text("Greet Alice briefly.").await?;
    t.require(turn.session_id.clone().into(), equals(session.session_id().into()))
        .await?;
    turn.event(EventMatch::new("session.started").count(1));
    turn.event(EventMatch::new("turn.started").count(1));
    t.succeeded();
    Ok(())
}
```

Acceptance is not an initialization barrier. The first message runs session initialization; the Rust client handles bounded retries if the workflow inbox is still starting. Creation failures reject `t.session(options)` without returning a handle. Each call creates an independent session, including concurrent calls. Accepted sessions appear in eval results and participate in timeout cleanup even when no message was sent.

## In-flight turns

Use `session.start(...)` when the eval must observe or affect a turn before it settles. A live turn owns one stream consumer: `wait_for_event(type, data)` reads typed events from its buffer, and `result()` waits for the boundary and records the same buffered stream as an immutable turn. Event data matchers use the same partial-deep matcher language as `t.event(...)`.

```rust title="evals/cancel_running_tool.eval.rs"
#[adam::eval]
async fn cancel_running_tool(t: EvalContext) -> Result<(), EvalAbort> {
    let session = t.session(Default::default()).await?;
    let live = session
        .start("Run the long operation.", Default::default())
        .await?;

    live.wait_for_event("actions.requested", None).await?;

    live.cancel().await?;
    let turn = live.result().await?;
    turn.event_order([
        EventMatch::new("turn.cancelled"),
        EventMatch::new("session.waiting"),
    ]);
    Ok(())
}
```

`wait_for_event` returns `Err(EvalAbort)` if the stream fails or reaches its turn boundary before the requested event. Call `result()` after any coordination to settle the stream and make its events available to run-level assertions.

Use `expect_ok()` only when the next operation depends on that intermediate turn succeeding. A final `t.succeeded()` already records a complete-run gate.

To intentionally omit an eval for the current target, call `t.skip(reason)` before creating sessions, sending messages, or recording assertions — it must be the first thing the function does. Skipped evals are reported separately and do not affect the exit code.

Events from every session are captured in the result and artifacts. `t.log(message)` records debug lines into the eval artifact; `--verbose` also streams them to stdout as evals run. `t.signal()` is the `EvalSignal` that fires on timeout.

For driving sessions created outside the eval, by a channel webhook or a schedule, see [Targets](./targets.md).

## Datasets: fanning out over several functions

eve fans one file out over a dataset by default-exporting an array of `defineEval(...)` values, with ids derived from the file name plus a zero-padded array index. Rust has no runtime default export and `#[adam::eval]` is a compile-time item, so the adam equivalent is declaring **several `#[adam::eval]` functions in one file**, one per case — each function's own name becomes the trailing segment of its id (`sql.eval.rs`'s `select_customers` function becomes `sql/select_customers`, not `sql/0000`).

For fixtures that are just Rust data, write them as a `const`/array literal directly in the eval file — there's no need to round-trip through a file format Rust doesn't need. `adam_evals::loaders::{load_json, load_yaml}` exist for the cases eve's `loadJson`/`loadYaml` covered — fixture files you'd rather keep out of the source, or share with non-Rust tooling — and parse relative to the app root:

```rust title="evals/sql.eval.rs (fixture loading, illustrative signature)"
async fn load_row(index: usize) -> Result<(String, String), String> {
    let doc = adam_evals::loaders::load_yaml("evals/data/cases.yaml").await?;
    let rows = doc["evals"].as_array().cloned().unwrap_or_default();
    let row = &rows[index];
    Ok((
        row["prompt"].as_str().unwrap_or_default().to_string(),
        row["sql"].as_str().unwrap_or_default().to_string(),
    ))
}
```

Call a loader like this from inside each hand-written `#[adam::eval]` function (one per row you care about), or, for a larger dataset where per-row reporting doesn't matter as much as overall coverage, loop over every row inside a single eval and assert on each — trading per-case pass/fail granularity for not hand-writing one function per row. The loaders are meant for fixtures, not runtime agent code.

## What to read next

- [Assertions](./assertions.md): assert on what the eval did
- [Judge](./judge.md): grade quality with an LLM judge
- [Rust API reference](../reference/rust-api.md): the `#[adam::eval]` macro family and model helpers eval sessions build on
