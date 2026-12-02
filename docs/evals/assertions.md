---
title: "Assertions"
description: "Scoped methods, value assertions, the matcher mini-language, and gate vs soft severity."
---

Assertions are how an eval grades what its `async fn(t)` produced. Each one records a result and returns a chainable `AssertionHandle`. The runner reads every recorded result to compute the verdict, so a single run reports every failing assertion rather than dying on the first. There are two deterministic surfaces: scoped methods (the `EvalAssertions` trait) and `t.check` for grading a specific value. For model-graded assertions, see [Judge](./judge.md).

## Scoped assertions

Scoped assertions take no explicit value and gate by default. Assertions on `t` inspect the whole run after the function finishes. Session assertions snapshot that session when called, and turn assertions inspect one immutable response. A scope is **parked** when it paused on unanswered human-in-the-loop (HITL) input.

| Assertion                                                     | Asserts                                                                       |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `t.succeeded()`                                                | The run did not fail and did not park on unanswered HITL input                 |
| `t.parked()`                                                    | The run cleanly parked on HITL input                                           |
| `t.message_includes(token)` / `t.message_matches(regex)`       | Joined assistant text contains a substring, or matches a `Regex`               |
| `turn.output_equals(value)` / `.output_matches(schema)`        | Deep equality or `OutputSchema` validation of turn/session structured output   |
| `t.called_tool(name, opts)`                                    | A matching tool call completed (`input`, `output`, `status`, `count`)          |
| `t.loaded_skill(skill, opts)`                                  | Sugar for `t.called_tool("load_skill", { input: skill, ..opts })`              |
| `t.not_called_tool(name)`                                      | No request for `name` in any lifecycle state                                   |
| `t.tool_order([...names])`                                     | Tool requests appear in order                                                  |
| `t.used_no_tools()`                                             | No tool calls at all                                                           |
| `t.max_tool_calls(n)`                                           | At most `n` tool calls                                                         |
| `t.no_failed_actions()`                                         | No tool, subagent, or skill action reported a failure                          |
| `t.called_subagent(name, opts)`                                 | A subagent delegation happened (identity, remote, output, status, count)       |
| `t.event(matcher)` / `t.not_event(matcher)`                     | Typed event presence, data, and count matching                                 |
| `t.event_order([...matchers])`                                  | Matching event groups occur in order                                           |
| `t.events_satisfy(label, predicate)`                             | Escape hatch: any predicate over the typed event stream                        |

`succeeded()` accepts both a closed session and a healthy session left open for the next user message; it rejects protocol failures and unanswered HITL. `parked()` requires a clean HITL park. Structured output assertions (`EvalOutputAssertions`) live on turns and independent sessions, where the output is unambiguous.

```rust
t.send_text("What is the weather in Brooklyn?").await?;
t.succeeded();
t.called_tool("get_weather", ToolCallMatchOptions::default());
```

The same vocabulary narrows naturally in multi-turn and externally-created session evals:

```rust
let first = t.send_text("Call get_weather for Brooklyn").await?;
first.called_tool("get_weather", ToolCallMatchOptions::default().count(1));

let attached = t.target().attach_session("session-id", None).await?;
attached.succeeded();
attached.message_includes("Sunny");
```

`t.called_tool` and `t.used_no_tools` are mutually exclusive; assert one or the other, never both in the same run.

## Value assertions with `t.check`

`t.check(value, assertion)` grades an explicit value against a builder from `adam_evals::expect`. The value is a `JsonValue`, so a turn's `.message` (a `String`) needs `.into()`:

```rust
use adam_evals::expect::{equals, includes, matches, satisfies, similarity, typed};

t.check(turn.message.clone().unwrap_or_default().into(), includes("Sunny")); // substring (gate)
t.check(parsed, equals(serde_json::json!({ "city": "Brooklyn" }))); // deep structural equality (gate)
t.check(parsed, matches(typed::<WeatherSchema>())); // a `serde::Deserialize` type, or a hand-rolled `OutputSchema` (gate)
t.check(turn.message.clone().unwrap_or_default().into(), similarity("Sunny, 72F")); // fuzzy 0-1 Levenshtein (soft)
t.check(
    latency_ms,
    satisfies(|value| value.as_i64().is_some_and(|value| value < 1_000), "latency under one second"),
);
```

| Builder                | Scores                                                  | Default |
| ----------------------- | --------------------------------------------------------- | ------- |
| `includes(value)`       | coerced string contains a substring, or `includes_regex(pattern)` for a `Regex` | gate |
| `equals(value)`         | deep structural equality                                   | gate    |
| `matches(schema)`       | validates against an `OutputSchema` (`typed::<T>()` adapts any `serde::Deserialize`) | gate |
| `similarity(expected)`  | normalized Levenshtein similarity, 1 = identical            | soft    |
| `satisfies(fn, label)`  | custom boolean predicate (`try_satisfies` returns `Result` instead of folding a blank label into a failure) | gate |

Pick the cheapest builder that captures what "correct" means. When exact match is too strict but a judge model is overkill, `similarity` is the middle ground. For nuanced grading, reach for the [judge](./judge.md).

## The matcher mini-language

`t.called_tool` and `t.called_subagent` take matcher options built from `ValueMatcher`, `CountMatcher`, `ActionStatus`, and `SubagentStatus`. `ToolCallMatchOptions` accepts `{ input, output, status, count }`; `SubagentCallMatchOptions` accepts `{ call_id, child_session_id, remote_url, output, status, count }`. Calls match `ActionStatus::Completed` by default; tool lifecycle checks also accept `Pending`, `Failed`, and `Rejected`. Subagent checks use `SubagentStatus`: `Working`, `Completed`, `Failed`, and `Cancelled` — adam's stream does not expose every task transition eve's `"input_required"` needed, so that state is not a distinct `SubagentStatus` variant (see below). A `CountMatcher::Exact(n)` requires exactly `n` calls matching every supplied constraint; `CountMatcher::predicate(|count| ..)` covers ranges or other custom count requirements.

A background subagent that has only returned a working task receipt remains `Working`; use `t.called_subagent(name, SubagentCallMatchOptions { status: Some(SubagentStatus::Working), ..Default::default() })` to assert that delegation. Both blocking and background calls become `Completed` when their actual successful result is observed through `subagent.completed`, even when the child session stays available for another call. A rejected dispatch is `Failed`; an explicit cancelled child outcome is `Cancelled`.

The runner derives these values from captured events. It does not read stored task state. A proxied input request does not move the subagent call out of `Working`; assert that request with `require_input_request` instead. Check task notifications for background failure and cancellation when no child outcome event is present.

`ValueMatcher` accepts a literal (`ValueMatcher::Literal`, and objects partial-deep-match via `ValueMatcher::object([...])`), a `Regex` (`ValueMatcher::Regex`), or a predicate (`ValueMatcher::predicate(|value: Option<&JsonValue>| ..)`):

```rust
t.called_tool(
    "bash",
    ToolCallMatchOptions::default()
        .input(ValueMatcher::object([("command", ValueMatcher::Regex(Regex::new("^pwd").unwrap()))]))
        .count(1),
);

t.called_tool("echo", ToolCallMatchOptions::default().count(CountMatcher::predicate(|count| count >= 2)));

t.called_tool(
    "echo",
    ToolCallMatchOptions::default().output(ValueMatcher::predicate(|value| {
        value.and_then(|value| value.as_str()).is_some_and(|text| text.contains(marker))
    })),
);

parked.called_tool("guarded", ToolCallMatchOptions::default().status(ActionStatus::Pending).count(1));

t.called_subagent(
    "weather",
    SubagentCallMatchOptions {
        remote_url: Some(ValueMatcher::predicate(|value| value.and_then(|v| v.as_str()) == Some(weather_agent_url))),
        output: Some(ValueMatcher::Regex(Regex::new("72F").unwrap())),
        ..Default::default()
    },
);
```

`session.require_input_request` uses the same matcher language for `input`, `prompt`, and `display`. Its `option_ids` matcher receives option ids in request order; a literal array must match that complete ordered list exactly:

```rust
let request = session.require_input_request(InputRequestMatchOptions {
    tool_name: Some("ask_question".to_string()),
    option_ids: Some(ValueMatcher::Literal(serde_json::json!(["red", "blue"]))),
    ..Default::default()
})?;
```

## Run state and derived facts

Beyond the raw `session.events()` stream, the runner derives typed facts the assertions read (`DerivedFacts`): tool calls (name, input, output, lifecycle status), subagent calls, and HITL input requests. A turn that leaves the session open for a next message is the normal end state of a successful turn; parking on unanswered HITL input is tracked separately.

Typed event matching covers presence, absence, numeric or predicate counts, partial event data, and ordering:

```rust
turn.not_event(EventMatch::new("result.completed"));
turn.event_order([
    EventMatch::new("subagent.called").data(ValueMatcher::object([("name", "researcher")])).count(2),
    EventMatch::new("subagent.completed").data(ValueMatcher::object([("subagentName", "researcher")])).count(2),
]);
```

When a protocol invariant needs cross-event correlation, `events_satisfy` remains the escape hatch:

```rust
t.events_satisfy("assistant reply includes the marker", move |events| {
    events.iter().any(|event| {
        event.event_type() == "message.completed"
            && adam_evals::r#match::event_data(event)
                .and_then(|data| data.get("message").and_then(|m| m.as_str()).map(String::from))
                .is_some_and(|message| message.contains(marker))
    })
});
```

## Required preconditions

Recorded assertions never panic and are not awaited by themselves. When later control flow depends on a value, use `await t.require(value, assertion)`. It records a gate, returns the original value when it passes, and stops the function body (via `?`, since it returns `Result<JsonValue, EvalAbort>`) without adding a duplicate execution error when it fails:

```rust
t.require(
    serde_json::json!(session_ids.len()),
    satisfies(|value| value.as_u64().is_some_and(|n| n > 0), "dispatch started a session"),
)
.await?;
t.target().attach_session(&session_ids[0], None).await?;
```

Use the matching `require_*` lookups when dependent code needs protocol data:

```rust
let call = turn.require_tool_call("search", ToolCallMatchOptions::default())?;
let request = session.require_input_request(InputRequestMatchOptions {
    tool_name: Some("guarded".to_string()),
    ..Default::default()
})?;
```

## Severity

Every assertion returns a chainable `AssertionHandle`. Severity rides on the assertion, so there is no separate thresholds map to keep in sync.

- `.gate(threshold)` is hard. A miss marks the eval `failed` and the run reports a non-zero outcome.
- `.soft(threshold)` is tracked data. A below-threshold miss marks the eval `scored`, fatal only under `--strict`. With `None`, it is tracked-only and never fails.
- `.at_least(threshold)` is soft with a bar (equivalent to `.soft(Some(threshold))`).
- `.label(name)` adds a stable name when an eval records several assertions from the same family.

The defaults are chosen so you rarely set severity. Run-level methods and `includes`/`equals`/`matches` are gates; `similarity` and every `t.judge` assertion are soft. Annotate only when you deviate:

```rust
t.called_tool("get_weather", ToolCallMatchOptions::default()).soft(None); // record the tool call as a metric, don't gate
t.check(turn.message.clone().unwrap_or_default().into(), similarity("Sunny"))
    .label("forecast wording")
    .at_least(0.8);
t.check(turn.message.unwrap_or_default().into(), includes("error")).soft(None); // track without failing the build
```

## What to read next

- [Judge](./judge.md): LLM-graded assertions with thresholds
- [Cases](./cases.md): where assertions attach
- [Running evals](./running.md): how verdicts map to exit codes
