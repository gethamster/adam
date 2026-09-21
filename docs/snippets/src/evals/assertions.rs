//! Snippets for `docs/evals/assertions.md`.

use adam_evals::expect::{equals, includes, matches, satisfies, similarity, typed};
use adam_evals::{
    ActionStatus, CountMatcher, EvalAbort, EvalAssertions, EvalContext, EventMatch,
    InputRequestMatchOptions, SubagentCallMatchOptions, ToolCallMatchOptions, ValueMatcher,
};
use serde::Deserialize;

// `evals/evals.config.rs`, required once per `evals/` directory.
adam::eval_config! {}

/// The scoped (`t`-level) assertions: run behavior, no explicit value.
#[adam::eval]
async fn scoped_assertions(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("What is the weather in Brooklyn?").await?;
    t.succeeded();
    t.called_tool("get_weather", ToolCallMatchOptions::default());
    Ok(())
}

/// The same vocabulary narrows on an independent turn and an externally attached session.
#[adam::eval]
async fn narrowed_scopes(t: EvalContext) -> Result<(), EvalAbort> {
    let first = t.send_text("Call get_weather for Brooklyn").await?;
    first.called_tool("get_weather", ToolCallMatchOptions::default().count(1));

    let attached = t.target().attach_session("session-id", None).await?;
    attached.succeeded();
    attached.message_includes("Sunny");
    Ok(())
}

/// `t.check(value, assertion)` grades an explicit value with a builder from
/// `adam_evals::expect`.
#[derive(Deserialize)]
struct Weather {
    #[allow(dead_code)]
    city: String,
}

#[adam::eval]
async fn value_assertions(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("What is the weather in Brooklyn?").await?;
    let parsed: adam_protocol::JsonValue = serde_json::json!({ "city": "Brooklyn" });
    let latency_ms: adam_protocol::JsonValue = serde_json::json!(420);

    t.check(
        turn.message.clone().unwrap_or_default().into(),
        includes(regex::Regex::new("(?i)sunny").unwrap().as_str().to_string()),
    );
    t.check(
        parsed.clone(),
        equals(serde_json::json!({ "city": "Brooklyn" })),
    );
    t.check(parsed, matches(typed::<Weather>()));
    t.check(
        turn.message.clone().unwrap_or_default().into(),
        similarity("Sunny, 72F"),
    );
    t.check(
        latency_ms,
        satisfies(
            |value| value.as_i64().is_some_and(|value| value < 1_000),
            "latency under one second",
        ),
    );
    Ok(())
}

/// The matcher mini-language: literal, regex, and predicate matchers over tool and subagent
/// calls.
#[adam::eval]
async fn matcher_mini_language(t: EvalContext) -> Result<(), EvalAbort> {
    t.called_tool(
        "bash",
        ToolCallMatchOptions::default()
            .input(ValueMatcher::object([(
                "command",
                ValueMatcher::Regex(regex::Regex::new("^pwd").unwrap()),
            )]))
            .count(1),
    );

    t.called_tool(
        "echo",
        ToolCallMatchOptions::default().count(CountMatcher::predicate(|count| count >= 2)),
    );

    t.called_tool(
        "echo",
        ToolCallMatchOptions::default().output(ValueMatcher::predicate(|value| {
            value
                .and_then(|value| value.as_str())
                .is_some_and(|text| text.contains("marker"))
        })),
    );

    t.called_tool(
        "guarded",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );

    t.called_subagent(
        "weather",
        SubagentCallMatchOptions {
            remote_url: Some(ValueMatcher::predicate(|value| {
                value.and_then(|value| value.as_str()) == Some("https://weather.example")
            })),
            output: Some(ValueMatcher::Regex(regex::Regex::new("72F").unwrap())),
            ..Default::default()
        },
    );
    Ok(())
}

/// `session.require_input_request` uses the same matcher language for `input`, `prompt`, and
/// `display`, plus an ordered `option_ids` matcher.
#[adam::eval]
async fn required_input_request(t: EvalContext) -> Result<(), EvalAbort> {
    let session = t.session(Default::default()).await?;
    let _request = session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("ask_question".to_string()),
        option_ids: Some(ValueMatcher::Literal(serde_json::json!(["red", "blue"]))),
        ..Default::default()
    })?;
    Ok(())
}

/// Typed event matching: presence, absence, and ordering over the derived event stream.
#[adam::eval]
async fn event_matching(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("Research this topic.").await?;
    turn.not_event(EventMatch::new("result.completed"));
    turn.event_order([
        EventMatch::new("subagent.called")
            .data(ValueMatcher::object([("name", "researcher")]))
            .count(2),
        EventMatch::new("subagent.completed")
            .data(ValueMatcher::object([("subagentName", "researcher")]))
            .count(2),
    ]);
    Ok(())
}

/// `events_satisfy` is the escape hatch for cross-event correlation.
#[adam::eval]
async fn events_satisfy_escape_hatch(t: EvalContext) -> Result<(), EvalAbort> {
    let marker = "unique-marker";
    t.events_satisfy("assistant reply includes the marker", move |events| {
        events.iter().any(|event| {
            event.event_type() == "message.completed"
                && adam_evals::r#match::event_data(event)
                    .and_then(|data| {
                        data.get("message")
                            .and_then(|m| m.as_str())
                            .map(String::from)
                    })
                    .is_some_and(|message| message.contains(marker))
        })
    });
    Ok(())
}

/// `t.require` records a gate and stops the script (via `?`) when it fails, returning the
/// value when it holds.
#[adam::eval]
async fn required_preconditions(t: EvalContext) -> Result<(), EvalAbort> {
    let session_ids: Vec<String> = vec!["s1".to_string()];
    t.require(
        serde_json::json!(session_ids.len()),
        satisfies(
            |value| value.as_u64().is_some_and(|n| n > 0),
            "dispatch started a session",
        ),
    )
    .await?;
    t.target().attach_session(&session_ids[0], None).await?;
    Ok(())
}

/// `require_tool_call` / `require_input_request` return the matched value for dependent code.
#[adam::eval]
async fn required_lookups(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("Search for the answer.").await?;
    let _call = turn.require_tool_call("search", ToolCallMatchOptions::default())?;
    let session = t.session(Default::default()).await?;
    let _request = session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("guarded".to_string()),
        ..Default::default()
    })?;
    Ok(())
}

/// Severity overrides: gate/soft/atLeast/label all return the same chainable handle.
#[adam::eval]
async fn severity_overrides(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("What is the weather?").await?;
    t.called_tool("get_weather", ToolCallMatchOptions::default())
        .soft(None);
    t.check(
        turn.message.clone().unwrap_or_default().into(),
        similarity("Sunny"),
    )
    .label("forecast wording")
    .at_least(0.8);
    t.check(turn.message.unwrap_or_default().into(), includes("error"))
        .soft(None);
    Ok(())
}
