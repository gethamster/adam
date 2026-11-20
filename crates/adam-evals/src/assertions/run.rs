//! The deterministic assertion vocabulary (`evals/assertions/run.ts`).

use std::collections::BTreeSet;
use std::sync::Arc;

use adam_protocol::action_types::{RuntimeActionRequest, RuntimeActionResult};
use adam_protocol::message::{
    ActionResultStatus, AssistantStepFinishReason, StreamEvent, StreamEventBody,
};
use adam_protocol::{JsonObject, JsonValue};
use regex::Regex;

use crate::assertions::collector::RunAssertion;
use crate::expect::{OutputSchema, format_schema_issues};
use crate::r#match::{
    CountMatcher, EventMatch, SkillLoadMatchOptions, SubagentCallMatchOptions,
    ToolCallMatchOptions, ValueMatcher, deep_equals, describe_count, event_matches, matches_count,
    subagent_call_matches, test_regexp, tool_call_matches,
};
use crate::types::{AssertionEvaluation, DerivedFacts, EvalOutcome, EvalTaskResult, json_map};

/// The framework `load_skill` tool name. Mirrors
/// `adam_runtime::skills::LOAD_SKILL_TOOL_NAME` (eve:
/// `runtime/skills/fragment-context.ts`); duplicated as a literal so the eval driver, which
/// only ever speaks HTTP to a target, does not link the whole runtime.
pub const LOAD_SKILL_TOOL_NAME: &str = "load_skill";

/// Minimal captured scope consumed by deterministic eval assertions
/// (`EveEvalAssertionSubject`).
#[derive(Clone, Debug, PartialEq)]
pub struct AssertionSubject {
    pub derived: DerivedFacts,
    pub events: Vec<StreamEvent>,
    pub output: JsonValue,
    pub status: EvalOutcome,
}

impl AssertionSubject {
    /// The aggregate subject eve's `timing: "final"` scope selects.
    pub fn from_task_result(result: &EvalTaskResult) -> Self {
        Self {
            derived: result.derived.clone(),
            events: result.events.clone(),
            output: result.output.clone(),
            status: result.status,
        }
    }
}

fn pass() -> AssertionEvaluation {
    AssertionEvaluation::pass()
}

fn fail(message: impl Into<String>) -> AssertionEvaluation {
    AssertionEvaluation::fail(message)
}

fn fail_with(message: impl Into<String>, metadata: JsonObject) -> AssertionEvaluation {
    AssertionEvaluation::fail(message).with_metadata(metadata)
}

/// Asserts the run finished successfully: it did not fail and did not park on an unanswered
/// HITL input request.
pub fn succeeded() -> RunAssertion {
    RunAssertion::new("succeeded", |result| {
        if let Some(failure) = run_failure(result) {
            return failure;
        }
        if result.derived.parked {
            let pending = crate::pending_inputs::project_pending_inputs(&result.events).len();
            // A response-turn assertion retains only that segment's events, while its parked
            // snapshot can refer to an older request. Do not report historical/unknown as zero.
            return fail(if pending == 0 {
                "run parked on unanswered input request(s)".to_string()
            } else {
                format!("run parked on {pending} unanswered input request(s)")
            });
        }
        pass()
    })
}

/// Asserts the run ended cleanly parked on HITL input.
pub fn parked() -> RunAssertion {
    RunAssertion::new("parked", |result| {
        if let Some(failure) = run_failure(result) {
            return failure;
        }
        if result.derived.parked {
            return pass();
        }
        fail(format!(
            "expected the run to park on HITL input; it ended \"{}\" with no pending requests",
            result.status
        ))
    })
}

/// Asserts the joined assistant message text contains `token`.
pub fn message_includes(token: impl Into<String>) -> RunAssertion {
    let token = token.into();
    let name = format!("messageIncludes({token})");
    RunAssertion::new(name, move |result| {
        let text = join_completed_messages(&result.events);
        if text.contains(&token) {
            return pass();
        }
        fail(format!(
            "assistant messages did not include {token}; got: {}",
            truncate(&text)
        ))
    })
}

/// Asserts the joined assistant message text matches `pattern`.
pub fn message_matches(pattern: Regex) -> RunAssertion {
    let name = format!("messageIncludes({})", pattern.as_str());
    RunAssertion::new(name, move |result| {
        let text = join_completed_messages(&result.events);
        if test_regexp(&pattern, &text) {
            return pass();
        }
        fail(format!(
            "assistant messages did not include {}; got: {}",
            pattern.as_str(),
            truncate(&text)
        ))
    })
}

/// Asserts a completed tool call with `name` happened.
///
/// Options constrain the call further: `input` partial-deep-matches, `output` matches the
/// result, `status` overrides the lifecycle state and `count` constrains the number of matches
/// with either an exact number or a predicate.
pub fn called_tool(name: impl Into<String>, options: ToolCallMatchOptions) -> RunAssertion {
    let tool_name = name.into();
    let assertion_name = format!("calledTool({tool_name})");
    RunAssertion::new(assertion_name, move |result| {
        let named: Vec<_> = result
            .derived
            .tool_calls
            .iter()
            .filter(|call| call.name == tool_name)
            .collect();
        let matching: Vec<_> = named
            .iter()
            .filter(|call| tool_call_matches(call, &options))
            .collect();
        if matches_count(options.count.as_ref(), matching.len()) {
            return AssertionEvaluation {
                score: 1.0,
                message: None,
                metadata: Some(json_map([(
                    "matchingCalls".into(),
                    JsonValue::from(matching.len()),
                )])),
            };
        }

        let observed = if named.is_empty() {
            format!(
                "observed tools: [{}]",
                result
                    .derived
                    .tool_calls
                    .iter()
                    .map(|call| call.name.clone())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        } else {
            format!(
                "observed {tool_name} calls: {}",
                named
                    .iter()
                    .map(|call| truncate(&serde_json::to_string(&call.input).unwrap_or_default()))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let expectation = match options.count.as_ref() {
            None => format!("expected a matching call to \"{tool_name}\""),
            Some(CountMatcher::Exact(count)) => format!(
                "expected exactly {count} matching call(s), found {}",
                matching.len()
            ),
            Some(CountMatcher::Predicate(_)) => format!(
                "expected matching call count to satisfy the count predicate, found {}",
                matching.len()
            ),
        };
        fail(format!("{expectation}; {observed}"))
    })
}

/// Sugar over [`called_tool`] for the framework `load_skill` tool.
pub fn loaded_skill(skill: impl Into<String>, options: SkillLoadMatchOptions) -> RunAssertion {
    let skill = skill.into();
    let mut tool_options = options.into_tool_call_options();
    tool_options.input = Some(ValueMatcher::object([(
        "skill",
        ValueMatcher::Literal(JsonValue::String(skill.clone())),
    )]));
    called_tool(LOAD_SKILL_TOOL_NAME, tool_options).rename(format!("loadedSkill({skill})"))
}

/// Asserts no tool call with `name` happened.
pub fn not_called_tool(name: impl Into<String>) -> RunAssertion {
    let tool_name = name.into();
    let assertion_name = format!("notCalledTool({tool_name})");
    RunAssertion::new(assertion_name, move |result| {
        let count = result
            .derived
            .tool_calls
            .iter()
            .filter(|call| call.name == tool_name)
            .count();
        if count == 0 {
            return pass();
        }
        fail(format!("\"{tool_name}\" was called {count} time(s)"))
    })
}

/// Asserts the named tools were requested in the given order (subsequence match: other calls
/// may interleave).
pub fn tool_order(names: Vec<String>) -> RunAssertion {
    let assertion_name = format!("toolOrder({})", names.join(" → "));
    RunAssertion::new(assertion_name, move |result| {
        let observed = requested_tools(&result.events);
        match missing_ordered_name(&names, &observed) {
            None => pass(),
            Some((cursor, missing)) => fail(format!(
                "missing \"{missing}\" after [{}]; observed request order: [{}]",
                names[..cursor].join(", "),
                observed.join(", ")
            )),
        }
    })
}

/// Asserts the run made no tool calls at all.
pub fn used_no_tools() -> RunAssertion {
    RunAssertion::new("usedNoTools", |result| {
        let count = result.derived.tool_call_count;
        if count == 0 {
            return pass();
        }
        fail_with(
            format!("expected no tool calls, got {count}"),
            json_map([("toolCallCount".into(), JsonValue::from(count))]),
        )
    })
}

/// Asserts the run made at most `max` tool calls.
pub fn max_tool_calls(max: usize) -> RunAssertion {
    let assertion_name = format!("maxToolCalls({max})");
    RunAssertion::new(assertion_name, move |result| {
        let count = result.derived.tool_call_count;
        if count <= max {
            return pass();
        }
        fail_with(
            format!("expected at most {max} tool calls, got {count}"),
            json_map([
                ("maxAllowed".into(), JsonValue::from(max)),
                ("toolCallCount".into(), JsonValue::from(count)),
            ]),
        )
    })
}

/// Asserts no action result (tool, subagent, or skill) reported a failure.
pub fn no_failed_actions() -> RunAssertion {
    RunAssertion::new("noFailedActions", |result| {
        let failed: Vec<_> = result
            .events
            .iter()
            .filter_map(|event| match &event.body {
                StreamEventBody::ActionResult(data)
                    if data.status == ActionResultStatus::Failed || data.result.is_error() =>
                {
                    Some(data)
                }
                _ => None,
            })
            .collect();
        if failed.is_empty() {
            return pass();
        }
        let details: Vec<String> = failed
            .iter()
            .map(|data| format_failed_action_result(data))
            .collect();
        let evidence = JsonValue::Array(
            failed
                .iter()
                .map(|data| {
                    JsonValue::Object(json_map([
                        (
                            "callId".into(),
                            JsonValue::String(data.result.call_id().to_string()),
                        ),
                        (
                            "error".into(),
                            match &data.error {
                                None => JsonValue::Null,
                                Some(error) => {
                                    serde_json::to_value(error).unwrap_or(JsonValue::Null)
                                }
                            },
                        ),
                        (
                            "kind".into(),
                            JsonValue::String(data.result.kind().to_string()),
                        ),
                        ("output".into(), data.result.output().clone()),
                        (
                            "status".into(),
                            serde_json::to_value(data.status).unwrap_or(JsonValue::Null),
                        ),
                    ]))
                })
                .collect(),
        );
        fail_with(
            format!("{} failed action(s): {}", failed.len(), details.join("; ")),
            json_map([("failedActions".into(), evidence)]),
        )
    })
}

/// Asserts a subagent delegation to `name` occurred.
pub fn called_subagent(name: impl Into<String>, options: SubagentCallMatchOptions) -> RunAssertion {
    let subagent_name = name.into();
    let assertion_name = format!("calledSubagent({subagent_name})");
    RunAssertion::new(assertion_name, move |result| {
        let named: Vec<_> = result
            .derived
            .subagent_calls
            .iter()
            .filter(|call| call.name == subagent_name)
            .collect();
        let matching: Vec<_> = named
            .iter()
            .filter(|call| subagent_call_matches(call, &options))
            .collect();
        if matches_count(options.count.as_ref(), matching.len()) {
            return AssertionEvaluation {
                score: 1.0,
                message: None,
                metadata: Some(json_map([(
                    "matchingCalls".into(),
                    JsonValue::from(matching.len()),
                )])),
            };
        }

        if named.is_empty() {
            let observed: Vec<String> = result
                .derived
                .subagent_calls
                .iter()
                .map(|call| call.name.clone())
                .collect();
            return fail_with(
                format!(
                    "subagent \"{subagent_name}\" was never called; observed: [{}]",
                    observed.join(", ")
                ),
                json_map([(
                    "observedSubagentCalls".into(),
                    serde_json::to_value(&result.derived.subagent_calls).unwrap_or(JsonValue::Null),
                )]),
            );
        }
        fail_with(
            format!(
                "subagent \"{subagent_name}\" was called but {} call(s) matched the constraints",
                matching.len()
            ),
            json_map([(
                "observedSubagentCalls".into(),
                serde_json::to_value(&named).unwrap_or(JsonValue::Null),
            )]),
        )
    })
}

/// Escape hatch: asserts an arbitrary predicate over the full typed event stream. `label`
/// names the assertion in reports.
pub fn events_satisfy(
    label: impl Into<String>,
    predicate: impl Fn(&[StreamEvent]) -> bool + Send + Sync + 'static,
) -> RunAssertion {
    let label = label.into();
    let assertion_name = format!("eventsSatisfy({label})");
    RunAssertion::new(assertion_name, move |result| {
        if predicate(&result.events) {
            return pass();
        }
        fail(format!("event predicate \"{label}\" did not hold"))
    })
}

/// Asserts a typed stream event exists, optionally constraining its count.
pub fn typed_event(matcher: EventMatch) -> RunAssertion {
    let assertion_name = format!("event({})", matcher.r#type);
    RunAssertion::new(assertion_name, move |result| {
        let matching = result
            .events
            .iter()
            .filter(|event| event_matches(event, &matcher))
            .count();
        if matches_count(matcher.count.as_ref(), matching) {
            return AssertionEvaluation {
                score: 1.0,
                message: None,
                metadata: Some(json_map([(
                    "matchingEvents".into(),
                    JsonValue::from(matching),
                )])),
            };
        }
        fail(format!(
            "expected {} matching {} event(s), found {matching}; observed: [{}]",
            describe_count(matcher.count.as_ref()),
            matcher.r#type,
            result
                .events
                .iter()
                .map(|event| event.event_type())
                .collect::<Vec<_>>()
                .join(", ")
        ))
    })
}

/// Asserts no typed stream event matches.
pub fn not_event(matcher: EventMatch) -> RunAssertion {
    let assertion_name = format!("notEvent({})", matcher.r#type);
    RunAssertion::new(assertion_name, move |result| {
        let matching = result
            .events
            .iter()
            .filter(|event| event_matches(event, &matcher))
            .count();
        if matching == 0 {
            return pass();
        }
        fail(format!(
            "expected no matching {} events, found {matching}",
            matcher.r#type
        ))
    })
}

/// Asserts typed event groups occur in order, ignoring unrelated events.
pub fn event_order(matchers: Vec<EventMatch>) -> RunAssertion {
    let assertion_name = format!(
        "eventOrder({})",
        matchers
            .iter()
            .map(|matcher| matcher.r#type.clone())
            .collect::<Vec<_>>()
            .join(" → ")
    );
    RunAssertion::new(assertion_name, move |result| {
        let mut previous_last: i64 = -1;
        for matcher in &matchers {
            let indexes: Vec<usize> = result
                .events
                .iter()
                .enumerate()
                .filter(|(_, event)| event_matches(event, matcher))
                .map(|(index, _)| index)
                .collect();
            if !matches_count(matcher.count.as_ref(), indexes.len()) {
                return fail(format!(
                    "expected {} matching {} event(s), found {}",
                    describe_count(matcher.count.as_ref()),
                    matcher.r#type,
                    indexes.len()
                ));
            }
            match indexes.first() {
                Some(first) if (*first as i64) > previous_last => {
                    previous_last = *indexes.last().unwrap_or(first) as i64;
                }
                _ => {
                    return fail(format!(
                        "event group {} did not occur after the previous group",
                        matcher.r#type
                    ));
                }
            }
        }
        pass()
    })
}

/// Asserts `result.output` deep-equals `value`.
pub fn output_equals(value: JsonValue) -> RunAssertion {
    RunAssertion::new("outputEquals", move |result| {
        if deep_equals(&result.output, &value) {
            return pass();
        }
        fail(format!(
            "output {} does not equal expected {}",
            truncate(&serde_json::to_string(&result.output).unwrap_or_default()),
            truncate(&serde_json::to_string(&value).unwrap_or_default())
        ))
    })
}

/// Asserts `result.output` validates against an [`OutputSchema`].
pub fn output_matches(schema: Arc<dyn OutputSchema>) -> RunAssertion {
    RunAssertion::new("outputMatches", move |result| {
        match schema.validate(&result.output) {
            Ok(()) => pass(),
            Err(issues) => fail(format!(
                "output failed schema validation: {}",
                format_schema_issues(&issues)
            )),
        }
    })
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn join_completed_messages(events: &[StreamEvent]) -> String {
    let mut parts = Vec::new();
    for event in events {
        if let StreamEventBody::MessageCompleted(data) = &event.body
            && let Some(message) = &data.message
        {
            parts.push(message.clone());
        }
    }
    parts.join("\n")
}

fn failure_detail(prefix: &str, code: Option<&str>) -> String {
    match code {
        None => prefix.to_string(),
        Some(code) => format!("{prefix} (code: {code})"),
    }
}

fn format_failed_action_result(data: &adam_protocol::message::ActionResultData) -> String {
    let mut parts = vec![
        action_result_label(&data.result),
        format!("callId={}", data.result.call_id()),
        format!("status={:?}", data.status).to_lowercase(),
    ];
    if data.result.is_error() {
        parts.push("isError=true".to_string());
    }
    if let Some(error) = &data.error {
        parts.push(format!("error={}", error.message));
    }
    parts.push(format!(
        "output={}",
        truncate(&format_unknown(data.result.output()))
    ));
    parts.join(" ")
}

fn action_result_label(result: &RuntimeActionResult) -> String {
    match result {
        RuntimeActionResult::ToolResult(result) => format!("tool-result:{}", result.tool_name),
        RuntimeActionResult::SubagentResult(result) => {
            format!("subagent-result:{}", result.subagent_name())
        }
        RuntimeActionResult::LoadSkillResult(result) => match &result.name {
            None => "load-skill-result".to_string(),
            Some(name) => format!("load-skill-result:{name}"),
        },
    }
}

fn run_failure(result: &AssertionSubject) -> Option<AssertionEvaluation> {
    if result.status == EvalOutcome::Failed {
        return Some(fail(failure_detail(
            "run failed",
            result.derived.failure_code.as_deref(),
        )));
    }
    result.events.iter().find_map(|event| match &event.body {
        StreamEventBody::TurnFailed(data) => Some(fail(format!(
            "turn.failed ({}): {}",
            data.code, data.message
        ))),
        StreamEventBody::StepFailed(data) => Some(fail(format!(
            "step.failed ({}): {}",
            data.code, data.message
        ))),
        _ => None,
    })
}

/// eve's `truncate(text, max = 200)`.
pub fn truncate(text: &str) -> String {
    crate::diagnostics::truncate_diagnostic(text, 200)
}

fn format_unknown(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".to_string(),
        JsonValue::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| other.to_string()),
    }
}

fn missing_ordered_name(expected: &[String], observed: &[String]) -> Option<(usize, String)> {
    let mut cursor = 0usize;
    for name in observed {
        if expected.get(cursor).is_some_and(|entry| entry == name) {
            cursor += 1;
        }
        if cursor == expected.len() {
            return None;
        }
    }
    expected.get(cursor).map(|name| (cursor, name.clone()))
}

/// The tool-call requests observed in stream order, de-duplicated by call id.
fn requested_tools(events: &[StreamEvent]) -> Vec<String> {
    let mut entries = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut append = |call_id: &str, name: &str, entries: &mut Vec<String>| {
        if seen.insert(call_id.to_string()) {
            entries.push(name.to_string());
        }
    };
    for event in events {
        match &event.body {
            StreamEventBody::ActionsRequested(data) => {
                for action in &data.actions {
                    if let RuntimeActionRequest::ToolCall {
                        parent_call_id: None,
                        call_id,
                        tool_name,
                        ..
                    } = action
                    {
                        append(call_id, tool_name, &mut entries);
                    }
                }
            }
            StreamEventBody::InputRequested(data) => {
                for request in &data.requests {
                    append(
                        &request.action.call_id,
                        &request.action.tool_name,
                        &mut entries,
                    );
                }
            }
            _ => {}
        }
    }
    entries
}

/// The assistant-message finish reason that suppresses a message from the message count
/// (`message.completed` with `finishReason: "tool-calls"`).
pub(crate) fn is_tool_call_finish(reason: AssistantStepFinishReason) -> bool {
    reason == AssistantStepFinishReason::ToolCalls
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::testing::*;
    use crate::r#match::ValueMatcher;
    use crate::runner::derive_run_facts::{DeriveRunFactsOptions, derive_run_facts};
    use crate::types::SubagentStatus;
    use serde_json::json;

    fn subject(events: Vec<StreamEvent>) -> AssertionSubject {
        let derived = derive_run_facts(&events, &DeriveRunFactsOptions::default());
        AssertionSubject {
            status: if events.iter().any(StreamEvent::is_turn_failure_event) {
                EvalOutcome::Failed
            } else if derived.parked {
                EvalOutcome::Waiting
            } else {
                EvalOutcome::Completed
            },
            derived,
            events,
            output: JsonValue::Null,
        }
    }

    fn with_output(events: Vec<StreamEvent>, output: JsonValue) -> AssertionSubject {
        AssertionSubject {
            output,
            ..subject(events)
        }
    }

    fn happy() -> Vec<StreamEvent> {
        vec![
            turn_started(0),
            actions_requested_tool("c1", "get_weather", json!({ "city": "Paris" })),
            action_result_tool("c1", "get_weather", json!({ "celsius": 21 })),
            message_completed("It is 21C in Paris."),
            turn_completed(0),
        ]
    }

    fn evaluate(assertion: &RunAssertion, subject: &AssertionSubject) -> AssertionEvaluation {
        (assertion.evaluate)(subject)
    }

    // -- succeeded / parked ------------------------------------------------

    #[test]
    fn succeeded_passes_on_a_clean_run() {
        assert_eq!(evaluate(&succeeded(), &subject(happy())).score, 1.0);
    }

    #[test]
    fn succeeded_fails_when_the_run_failed() {
        let outcome = evaluate(
            &succeeded(),
            &subject(vec![turn_started(0), turn_failed("model_error", "boom")]),
        );
        assert_eq!(outcome.score, 0.0);
        // A failed status short-circuits before the events are inspected, and the code comes
        // from `session.failed` only, so a bare `turn.failed` leaves it off.
        assert_eq!(outcome.message.as_deref(), Some("run failed"));
    }

    #[test]
    fn succeeded_reports_the_session_failure_code() {
        let outcome = evaluate(
            &succeeded(),
            &subject(vec![turn_started(0), session_failed("model_error", "boom")]),
        );
        assert_eq!(
            outcome.message.as_deref(),
            Some("run failed (code: model_error)")
        );
    }

    #[test]
    fn succeeded_reports_a_step_failure_on_an_otherwise_completed_run() {
        // The turn did not fail, so the subject's status is `completed` and the failing event
        // itself supplies the detail.
        let subject = AssertionSubject {
            status: EvalOutcome::Completed,
            ..subject(vec![
                turn_started(0),
                step_failed("tool_error", "no"),
                turn_completed(0),
            ])
        };
        assert_eq!(
            evaluate(&succeeded(), &subject).message.as_deref(),
            Some("step.failed (tool_error): no")
        );
    }

    #[test]
    fn succeeded_fails_when_the_run_parked() {
        let outcome = evaluate(
            &succeeded(),
            &subject(vec![
                turn_started(0),
                input_requested("r1", "c1", "delete_file"),
                turn_completed(0),
                session_waiting(),
            ]),
        );
        assert_eq!(outcome.score, 0.0);
        assert_eq!(
            outcome.message.as_deref(),
            Some("run parked on 1 unanswered input request(s)")
        );
    }

    #[test]
    fn parked_passes_only_when_the_run_parked() {
        let parked_events = vec![
            turn_started(0),
            input_requested("r1", "c1", "delete_file"),
            turn_completed(0),
            session_waiting(),
        ];
        assert_eq!(evaluate(&parked(), &subject(parked_events)).score, 1.0);

        let outcome = evaluate(&parked(), &subject(happy()));
        assert_eq!(outcome.score, 0.0);
        assert!(
            outcome
                .message
                .as_deref()
                .unwrap()
                .starts_with("expected the run to park on HITL input")
        );
    }

    #[test]
    fn parked_reports_a_failure_before_checking_the_park() {
        let outcome = evaluate(
            &parked(),
            &subject(vec![turn_started(0), turn_failed("model_error", "boom")]),
        );
        assert_eq!(outcome.message.as_deref(), Some("run failed"));
    }

    // -- messages ----------------------------------------------------------

    #[test]
    fn message_includes_joins_completed_messages() {
        assert_eq!(
            evaluate(&message_includes("21C"), &subject(happy())).score,
            1.0
        );
        let outcome = evaluate(&message_includes("snow"), &subject(happy()));
        assert_eq!(outcome.score, 0.0);
        assert!(
            outcome
                .message
                .as_deref()
                .unwrap()
                .contains("got: It is 21C in Paris.")
        );
    }

    #[test]
    fn message_matches_tests_a_regex() {
        assert_eq!(
            evaluate(
                &message_matches(Regex::new(r"\d+C").unwrap()),
                &subject(happy())
            )
            .score,
            1.0
        );
        assert_eq!(
            evaluate(
                &message_matches(Regex::new("^snow").unwrap()),
                &subject(happy())
            )
            .score,
            0.0
        );
    }

    // -- tool calls --------------------------------------------------------

    #[test]
    fn called_tool_matches_a_completed_call() {
        let assertion = called_tool("get_weather", ToolCallMatchOptions::default());
        let outcome = evaluate(&assertion, &subject(happy()));
        assert_eq!(outcome.score, 1.0);
        assert_eq!(outcome.metadata.unwrap()["matchingCalls"], json!(1));
        assert_eq!(assertion.name, "calledTool(get_weather)");
    }

    #[test]
    fn called_tool_constrains_the_input_and_output() {
        assert_eq!(
            evaluate(
                &called_tool(
                    "get_weather",
                    ToolCallMatchOptions::default().input(json!({ "city": "Paris" }))
                ),
                &subject(happy())
            )
            .score,
            1.0
        );
        assert_eq!(
            evaluate(
                &called_tool(
                    "get_weather",
                    ToolCallMatchOptions::default().input(json!({ "city": "Berlin" }))
                ),
                &subject(happy())
            )
            .score,
            0.0
        );
        assert_eq!(
            evaluate(
                &called_tool(
                    "get_weather",
                    ToolCallMatchOptions::default().output(json!({ "celsius": 21 }))
                ),
                &subject(happy())
            )
            .score,
            1.0
        );
    }

    #[test]
    fn called_tool_reports_the_observed_tools_when_the_name_never_appeared() {
        let outcome = evaluate(
            &called_tool("send_email", ToolCallMatchOptions::default()),
            &subject(happy()),
        );
        assert_eq!(
            outcome.message.as_deref(),
            Some("expected a matching call to \"send_email\"; observed tools: [get_weather]")
        );
    }

    #[test]
    fn called_tool_reports_the_observed_inputs_when_only_the_constraints_missed() {
        let outcome = evaluate(
            &called_tool(
                "get_weather",
                ToolCallMatchOptions::default().input(json!({ "city": "Berlin" })),
            ),
            &subject(happy()),
        );
        assert!(
            outcome
                .message
                .as_deref()
                .unwrap()
                .contains(r#"observed get_weather calls: {"city":"Paris"}"#)
        );
    }

    #[test]
    fn called_tool_honours_an_exact_count() {
        let outcome = evaluate(
            &called_tool("get_weather", ToolCallMatchOptions::default().count(2usize)),
            &subject(happy()),
        );
        assert_eq!(
            outcome.message.as_deref(),
            Some(
                "expected exactly 2 matching call(s), found 1; observed get_weather calls: {\"city\":\"Paris\"}"
            )
        );
    }

    #[test]
    fn called_tool_honours_a_count_predicate() {
        let assertion = called_tool(
            "get_weather",
            ToolCallMatchOptions::default().count(CountMatcher::predicate(|count| count >= 2)),
        );
        assert!(
            evaluate(&assertion, &subject(happy()))
                .message
                .as_deref()
                .unwrap()
                .contains("satisfy the count predicate")
        );
    }

    #[test]
    fn a_pending_call_does_not_match_the_default_completed_status() {
        let events = vec![
            turn_started(0),
            actions_requested_tool("c1", "get_weather", json!({})),
        ];
        assert_eq!(
            evaluate(
                &called_tool("get_weather", ToolCallMatchOptions::default()),
                &subject(events.clone())
            )
            .score,
            0.0
        );
        assert_eq!(
            evaluate(
                &called_tool(
                    "get_weather",
                    ToolCallMatchOptions::default().status(crate::types::ActionStatus::Pending)
                ),
                &subject(events)
            )
            .score,
            1.0
        );
    }

    #[test]
    fn loaded_skill_is_sugar_over_the_framework_tool() {
        let events = vec![
            turn_started(0),
            actions_requested_load_skill("c1", json!({ "skill": "billing" })),
            action_result_tool("c1", LOAD_SKILL_TOOL_NAME, json!("loaded")),
        ];
        let assertion = loaded_skill("billing", SkillLoadMatchOptions::default());
        assert_eq!(assertion.name, "loadedSkill(billing)");
        assert_eq!(evaluate(&assertion, &subject(events.clone())).score, 1.0);
        assert_eq!(
            evaluate(
                &loaded_skill("refunds", SkillLoadMatchOptions::default()),
                &subject(events)
            )
            .score,
            0.0
        );
    }

    #[test]
    fn not_called_tool_counts_every_call_with_the_name() {
        assert_eq!(
            evaluate(&not_called_tool("send_email"), &subject(happy())).score,
            1.0
        );
        let outcome = evaluate(&not_called_tool("get_weather"), &subject(happy()));
        assert_eq!(
            outcome.message.as_deref(),
            Some("\"get_weather\" was called 1 time(s)")
        );
    }

    #[test]
    fn tool_order_is_a_subsequence_match() {
        let events = vec![
            turn_started(0),
            actions_requested_tool("c1", "search", json!({})),
            actions_requested_tool("c2", "unrelated", json!({})),
            actions_requested_tool("c3", "summarize", json!({})),
        ];
        assert_eq!(
            evaluate(
                &tool_order(vec!["search".into(), "summarize".into()]),
                &subject(events.clone())
            )
            .score,
            1.0
        );
        let outcome = evaluate(
            &tool_order(vec!["summarize".into(), "search".into()]),
            &subject(events),
        );
        assert_eq!(
            outcome.message.as_deref(),
            Some(
                "missing \"search\" after [summarize]; observed request order: [search, unrelated, summarize]"
            )
        );
    }

    #[test]
    fn tool_order_reads_requests_from_pending_approvals_too() {
        let events = vec![
            turn_started(0),
            actions_requested_tool("c1", "search", json!({})),
            input_requested("r1", "c2", "delete_file"),
        ];
        assert_eq!(
            evaluate(
                &tool_order(vec!["search".into(), "delete_file".into()]),
                &subject(events)
            )
            .score,
            1.0
        );
    }

    #[test]
    fn used_no_tools_and_max_tool_calls_count_derived_calls() {
        assert_eq!(
            evaluate(&used_no_tools(), &subject(vec![turn_started(0)])).score,
            1.0
        );
        let outcome = evaluate(&used_no_tools(), &subject(happy()));
        assert_eq!(
            outcome.message.as_deref(),
            Some("expected no tool calls, got 1")
        );
        assert_eq!(outcome.metadata.unwrap()["toolCallCount"], json!(1));

        assert_eq!(evaluate(&max_tool_calls(1), &subject(happy())).score, 1.0);
        assert_eq!(
            evaluate(&max_tool_calls(0), &subject(happy()))
                .message
                .as_deref(),
            Some("expected at most 0 tool calls, got 1")
        );
    }

    // -- action failures ---------------------------------------------------

    #[test]
    fn no_failed_actions_passes_on_a_clean_run() {
        assert_eq!(evaluate(&no_failed_actions(), &subject(happy())).score, 1.0);
    }

    #[test]
    fn no_failed_actions_reports_a_failed_result() {
        let events = vec![
            turn_started(0),
            actions_requested_tool("c1", "get_weather", json!({})),
            action_result_tool_with(
                "c1",
                "get_weather",
                json!("upstream is down"),
                ActionResultStatus::Failed,
                None,
            ),
        ];
        let outcome = evaluate(&no_failed_actions(), &subject(events));
        assert_eq!(outcome.score, 0.0);
        let message = outcome.message.unwrap();
        assert!(
            message.starts_with("1 failed action(s): tool-result:get_weather"),
            "{message}"
        );
        assert!(message.contains("status=failed"), "{message}");
        assert!(message.contains("output=upstream is down"), "{message}");
        assert!(outcome.metadata.unwrap()["failedActions"].is_array());
    }

    #[test]
    fn no_failed_actions_also_catches_an_is_error_result() {
        let events = vec![
            turn_started(0),
            action_result_tool_with(
                "c1",
                "get_weather",
                json!("nope"),
                ActionResultStatus::Completed,
                Some(true),
            ),
        ];
        let outcome = evaluate(&no_failed_actions(), &subject(events));
        assert_eq!(outcome.score, 0.0);
        assert!(outcome.message.unwrap().contains("isError=true"));
    }

    // -- subagents ---------------------------------------------------------

    fn delegated() -> Vec<StreamEvent> {
        vec![
            turn_started(0),
            subagent_called("c1", "researcher", "child-1"),
            subagent_started("c1", "researcher"),
            subagent_completed("c1", "researcher", "done"),
        ]
    }

    #[test]
    fn called_subagent_matches_a_completed_delegation() {
        let assertion = called_subagent("researcher", SubagentCallMatchOptions::default());
        assert_eq!(assertion.name, "calledSubagent(researcher)");
        assert_eq!(evaluate(&assertion, &subject(delegated())).score, 1.0);
    }

    #[test]
    fn called_subagent_constrains_the_child_session_and_output() {
        assert_eq!(
            evaluate(
                &called_subagent(
                    "researcher",
                    SubagentCallMatchOptions {
                        child_session_id: Some(ValueMatcher::from("child-1")),
                        output: Some(ValueMatcher::from("done")),
                        ..SubagentCallMatchOptions::default()
                    }
                ),
                &subject(delegated())
            )
            .score,
            1.0
        );
        assert_eq!(
            evaluate(
                &called_subagent(
                    "researcher",
                    SubagentCallMatchOptions {
                        child_session_id: Some(ValueMatcher::from("child-2")),
                        ..SubagentCallMatchOptions::default()
                    }
                ),
                &subject(delegated())
            )
            .score,
            0.0
        );
    }

    #[test]
    fn called_subagent_names_the_observed_delegations() {
        let outcome = evaluate(
            &called_subagent("writer", SubagentCallMatchOptions::default()),
            &subject(delegated()),
        );
        assert_eq!(
            outcome.message.as_deref(),
            Some("subagent \"writer\" was never called; observed: [researcher]")
        );
        assert!(outcome.metadata.unwrap()["observedSubagentCalls"].is_array());
    }

    #[test]
    fn called_subagent_distinguishes_a_constraint_miss_from_an_absent_call() {
        let outcome = evaluate(
            &called_subagent(
                "researcher",
                SubagentCallMatchOptions {
                    status: Some(SubagentStatus::Failed),
                    ..SubagentCallMatchOptions::default()
                },
            ),
            &subject(delegated()),
        );
        assert_eq!(
            outcome.message.as_deref(),
            Some("subagent \"researcher\" was called but 0 call(s) matched the constraints")
        );
    }

    // -- events ------------------------------------------------------------

    #[test]
    fn typed_event_matches_by_type_and_data() {
        assert_eq!(
            evaluate(
                &typed_event(EventMatch::new("turn.started")),
                &subject(happy())
            )
            .score,
            1.0
        );
        assert_eq!(
            evaluate(
                &typed_event(
                    EventMatch::new("message.completed")
                        .data(ValueMatcher::object([("message", "It is 21C in Paris.")]))
                ),
                &subject(happy())
            )
            .score,
            1.0
        );
        let outcome = evaluate(
            &typed_event(EventMatch::new("session.failed")),
            &subject(happy()),
        );
        assert!(
            outcome
                .message
                .as_deref()
                .unwrap()
                .starts_with("expected at least one matching session.failed event(s), found 0")
        );
    }

    #[test]
    fn typed_event_honours_an_exact_count() {
        assert_eq!(
            evaluate(
                &typed_event(EventMatch::new("turn.started").count(1usize)),
                &subject(happy())
            )
            .score,
            1.0
        );
        assert!(
            evaluate(
                &typed_event(EventMatch::new("turn.started").count(2usize)),
                &subject(happy())
            )
            .message
            .as_deref()
            .unwrap()
            .starts_with("expected exactly 2 matching turn.started event(s), found 1")
        );
    }

    #[test]
    fn not_event_passes_only_with_no_match() {
        assert_eq!(
            evaluate(
                &not_event(EventMatch::new("session.failed")),
                &subject(happy())
            )
            .score,
            1.0
        );
        assert_eq!(
            evaluate(
                &not_event(EventMatch::new("turn.started")),
                &subject(happy())
            )
            .message
            .as_deref(),
            Some("expected no matching turn.started events, found 1")
        );
    }

    #[test]
    fn event_order_requires_each_group_after_the_previous_one() {
        let assertion = event_order(vec![
            EventMatch::new("turn.started"),
            EventMatch::new("actions.requested"),
            EventMatch::new("turn.completed"),
        ]);
        assert_eq!(evaluate(&assertion, &subject(happy())).score, 1.0);

        let reversed = event_order(vec![
            EventMatch::new("turn.completed"),
            EventMatch::new("turn.started"),
        ]);
        assert_eq!(
            evaluate(&reversed, &subject(happy())).message.as_deref(),
            Some("event group turn.started did not occur after the previous group")
        );
    }

    #[test]
    fn event_order_reports_a_count_miss_before_an_ordering_miss() {
        let assertion = event_order(vec![EventMatch::new("turn.started").count(2usize)]);
        assert_eq!(
            evaluate(&assertion, &subject(happy())).message.as_deref(),
            Some("expected exactly 2 matching turn.started event(s), found 1")
        );
    }

    #[test]
    fn events_satisfy_runs_an_arbitrary_predicate() {
        let assertion = events_satisfy("has a boundary", |events| {
            events
                .iter()
                .any(|event| event.event_type() == "turn.completed")
        });
        assert_eq!(assertion.name, "eventsSatisfy(has a boundary)");
        assert_eq!(evaluate(&assertion, &subject(happy())).score, 1.0);

        let never = events_satisfy("never", |_| false);
        assert_eq!(
            evaluate(&never, &subject(happy())).message.as_deref(),
            Some("event predicate \"never\" did not hold")
        );
    }

    // -- output ------------------------------------------------------------

    #[test]
    fn output_equals_is_exact() {
        assert_eq!(
            evaluate(
                &output_equals(json!({ "celsius": 21 })),
                &with_output(happy(), json!({ "celsius": 21 }))
            )
            .score,
            1.0
        );
        let outcome = evaluate(
            &output_equals(json!({ "celsius": 21 })),
            &with_output(happy(), json!({ "celsius": 21, "units": "c" })),
        );
        assert_eq!(outcome.score, 0.0);
        assert!(outcome.message.unwrap().starts_with("output "));
    }

    #[test]
    fn output_matches_validates_against_a_schema() {
        #[derive(serde::Deserialize)]
        struct Forecast {
            #[allow(dead_code)]
            celsius: i64,
        }
        let assertion = output_matches(crate::expect::typed::<Forecast>());
        assert_eq!(
            evaluate(&assertion, &with_output(happy(), json!({ "celsius": 21 }))).score,
            1.0
        );
        let outcome = evaluate(
            &assertion,
            &with_output(happy(), json!({ "celsius": "warm" })),
        );
        assert_eq!(outcome.score, 0.0);
        assert!(
            outcome
                .message
                .as_deref()
                .unwrap()
                .starts_with("output failed schema validation: ")
        );
    }

    // -- helpers -----------------------------------------------------------

    #[test]
    fn truncate_bounds_long_diagnostics() {
        let long = "a".repeat(250);
        let truncated = truncate(&long);
        assert_eq!(truncated.chars().count(), 201);
        assert!(truncated.ends_with('…'));
    }
}
