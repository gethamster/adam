//! Compares a captured event stream against a recorded eve NDJSON golden.
//!
//! No eve counterpart: eve is the reference implementation, so it has nothing to diff against.
//! The plan's Phase 5 conformance gate runs the re-authored fixtures' evals against a spawned
//! adam server and diffs each session's stream against the eve capture, "with id renaming" —
//! ids and timestamps are allocated fresh on every run, so they are canonicalized to positional
//! placeholders before the comparison instead of being ignored (a renamed id still has to be
//! used consistently, which is what catches a mis-joined call).

use std::collections::BTreeMap;

use adam_protocol::JsonValue;
use adam_protocol::message::StreamEvent;

/// Which volatile fields the comparison canonicalizes.
#[derive(Clone, Debug)]
pub struct ConformanceOptions {
    /// Object keys whose string values are renamed to `<key>#<n>` in first-seen order.
    pub renamed_id_keys: Vec<String>,
    /// Object keys whose values are replaced with a fixed placeholder.
    pub erased_keys: Vec<String>,
    /// Event types dropped from both sides before comparison.
    pub ignored_event_types: Vec<String>,
    /// `(key, regex)` pairs for ids embedded inside free text (a background-task report names
    /// its task, for example): every match in any string value is renamed like a `key` id.
    pub embedded_id_patterns: Vec<(String, String)>,
}

impl Default for ConformanceOptions {
    fn default() -> Self {
        Self {
            renamed_id_keys: [
                "id",
                // Derived from the parent turn's start-operation id, which is fresh per run.
                "agentId",
                "callId",
                "childSessionId",
                "continuationToken",
                "deliveryId",
                "requestId",
                "runId",
                "sessionId",
                "spanId",
                "taskId",
                "traceId",
                "turnId",
                "workflowId",
            ]
            .into_iter()
            .map(String::from)
            .collect(),
            erased_keys: [
                "at",
                "timestamp",
                "durationMs",
                "usage",
                "costUsd",
                // Server-assigned per-run delivery identity, like `at`: it is allocated fresh
                // on every run and is an array, so it is erased rather than renamed.
                "deliveryIds",
                // Embeds the child run's id in a URL path, so it is erased rather than renamed.
                "childStreamPath",
                // `session.started`'s runtime framework version: a property of the build that
                // recorded the golden, not of the stream's behavior, so a version bump must not
                // invalidate every golden that opens a session.
                "eveVersion",
            ]
            .into_iter()
            .map(String::from)
            .collect(),
            ignored_event_types: Vec::new(),
            embedded_id_patterns: [
                ("taskId", r"\btask_[0-9a-f]{8,}\b"),
                ("runId", r"\bwrun_[0-9A-Z]{26}\b"),
            ]
            .into_iter()
            .map(|(key, pattern)| (key.to_string(), pattern.to_string()))
            .collect(),
        }
    }
}

/// One positional difference between the observed stream and the golden.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConformanceDifference {
    /// The streams diverge at `index`.
    Mismatch {
        index: usize,
        expected: String,
        actual: String,
    },
    /// The golden has an event the observed stream does not.
    Missing { index: usize, expected: String },
    /// The observed stream has an event the golden does not.
    Unexpected { index: usize, actual: String },
}

impl std::fmt::Display for ConformanceDifference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConformanceDifference::Mismatch {
                index,
                expected,
                actual,
            } => write!(
                f,
                "[{index}] expected {expected}\n[{index}] actual   {actual}"
            ),
            ConformanceDifference::Missing { index, expected } => {
                write!(f, "[{index}] missing  {expected}")
            }
            ConformanceDifference::Unexpected { index, actual } => {
                write!(f, "[{index}] extra    {actual}")
            }
        }
    }
}

/// The outcome of one conformance comparison.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConformanceReport {
    pub differences: Vec<ConformanceDifference>,
}

impl ConformanceReport {
    pub fn conforms(&self) -> bool {
        self.differences.is_empty()
    }

    /// A multi-line report suitable for an assertion message.
    pub fn render(&self) -> String {
        if self.conforms() {
            return "streams conform".to_string();
        }
        let mut lines = vec![format!("{} difference(s):", self.differences.len())];
        lines.extend(
            self.differences
                .iter()
                .map(ConformanceDifference::to_string),
        );
        lines.join("\n")
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConformanceError {
    #[error("golden line {line}: {source}")]
    Golden {
        line: usize,
        #[source]
        source: serde_json::Error,
    },
}

/// Parses an eve NDJSON golden capture into raw JSON events.
///
/// Blank lines and eve's `{"$eve": ..}` stream-control frames are skipped, so a capture taken
/// straight off `/eve/v1/session/<id>/stream` can be used as-is.
pub fn parse_golden(ndjson: &str) -> Result<Vec<JsonValue>, ConformanceError> {
    let mut events = Vec::new();
    for (index, line) in ndjson.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let value: JsonValue =
            serde_json::from_str(line).map_err(|source| ConformanceError::Golden {
                line: index + 1,
                source,
            })?;
        if value.get("$eve").is_some() {
            continue;
        }
        events.push(value);
    }
    Ok(events)
}

/// Diffs a captured stream against a recorded eve NDJSON golden.
pub fn compare_to_golden(
    observed: &[StreamEvent],
    golden_ndjson: &str,
    options: &ConformanceOptions,
) -> Result<ConformanceReport, ConformanceError> {
    let expected = parse_golden(golden_ndjson)?;
    Ok(compare_values(
        &expected,
        &observed
            .iter()
            .map(|event| serde_json::to_value(event).unwrap_or(JsonValue::Null))
            .collect::<Vec<_>>(),
        options,
    ))
}

/// Diffs two already-parsed event lists.
pub fn compare_values(
    expected: &[JsonValue],
    actual: &[JsonValue],
    options: &ConformanceOptions,
) -> ConformanceReport {
    let expected = canonicalize_stream(expected, options);
    let actual = canonicalize_stream(actual, options);

    let mut differences = Vec::new();
    for index in 0..expected.len().max(actual.len()) {
        match (expected.get(index), actual.get(index)) {
            (Some(expected), Some(actual)) if expected == actual => {}
            (Some(expected), Some(actual)) => differences.push(ConformanceDifference::Mismatch {
                index,
                expected: render(expected),
                actual: render(actual),
            }),
            (Some(expected), None) => differences.push(ConformanceDifference::Missing {
                index,
                expected: render(expected),
            }),
            (None, Some(actual)) => differences.push(ConformanceDifference::Unexpected {
                index,
                actual: render(actual),
            }),
            (None, None) => {}
        }
    }
    ConformanceReport { differences }
}

fn render(value: &JsonValue) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| value.to_string())
}

/// Applies the ignore filter and canonicalizes ids/timestamps across one whole stream, so a
/// renamed id keeps its identity across every event that mentions it.
pub fn canonicalize_stream(events: &[JsonValue], options: &ConformanceOptions) -> Vec<JsonValue> {
    let mut names: BTreeMap<String, String> = BTreeMap::new();
    let mut counters: BTreeMap<String, usize> = BTreeMap::new();
    let patterns: Vec<(String, regex::Regex)> = options
        .embedded_id_patterns
        .iter()
        .filter_map(|(key, pattern)| {
            regex::Regex::new(pattern)
                .ok()
                .map(|regex| (key.clone(), regex))
        })
        .collect();
    let mut state = Canonicalizer {
        options,
        patterns: &patterns,
        names: &mut names,
        counters: &mut counters,
    };
    events
        .iter()
        .filter(|event| {
            let event_type = event.get("type").and_then(JsonValue::as_str).unwrap_or("");
            !options
                .ignored_event_types
                .iter()
                .any(|ignored| ignored == event_type)
        })
        .map(|event| state.value(event))
        .collect()
}

struct Canonicalizer<'a> {
    options: &'a ConformanceOptions,
    patterns: &'a [(String, regex::Regex)],
    names: &'a mut BTreeMap<String, String>,
    counters: &'a mut BTreeMap<String, usize>,
}

impl Canonicalizer<'_> {
    fn value(&mut self, value: &JsonValue) -> JsonValue {
        match value {
            JsonValue::Array(items) => {
                JsonValue::Array(items.iter().map(|item| self.value(item)).collect())
            }
            JsonValue::Object(map) => {
                let mut output = adam_protocol::JsonObject::new();
                for (key, entry) in map {
                    if self.options.erased_keys.iter().any(|erased| erased == key) {
                        output.insert(key.clone(), JsonValue::String(format!("<{key}>")));
                        continue;
                    }
                    if self
                        .options
                        .renamed_id_keys
                        .iter()
                        .any(|renamed| renamed == key)
                        && let JsonValue::String(text) = entry
                    {
                        output.insert(
                            key.clone(),
                            JsonValue::String(rename(key, text, self.names, self.counters)),
                        );
                        continue;
                    }
                    output.insert(key.clone(), self.value(entry));
                }
                JsonValue::Object(output)
            }
            JsonValue::String(text) => JsonValue::String(self.embedded(text)),
            other => other.clone(),
        }
    }

    /// Renames every embedded id match inside free text, sharing identities with keyed ids.
    fn embedded(&mut self, text: &str) -> String {
        let mut output = text.to_string();
        for (key, regex) in self.patterns {
            let matches: Vec<String> = regex
                .find_iter(&output)
                .map(|found| found.as_str().to_string())
                .collect();
            for found in matches {
                let renamed = rename(key, &found, self.names, self.counters);
                output = output.replace(&found, &renamed);
            }
        }
        output
    }
}

fn rename(
    key: &str,
    value: &str,
    names: &mut BTreeMap<String, String>,
    counters: &mut BTreeMap<String, usize>,
) -> String {
    if let Some(existing) = names.get(value) {
        return existing.clone();
    }
    let counter = counters.entry(key.to_string()).or_insert(0);
    *counter += 1;
    let renamed = format!("<{key}#{counter}>");
    names.insert(value.to_string(), renamed.clone());
    renamed
}

/// Stream-event constructors shared by this crate's tests and available to fixture crates
/// writing their own golden captures.
pub mod testing {
    use adam_protocol::action_types::{
        RuntimeActionRequest, RuntimeActionResult, ToolCallActionRequest, ToolResultActionResult,
    };
    use adam_protocol::input::{InputRequest, InputRequestKind};
    use adam_protocol::message::{
        ActionResultData, ActionResultStatus, ActionsRequestedData, AssistantStepFinishReason,
        EventMeta, InputRequestedData, MessageCompletedData, MessageReceivedData,
        NextUserMessageWait, ReasoningCompletedData, ResultCompletedData, SessionFailedData,
        SessionStartedData, SessionWaitingData, StepFailedData, StreamEvent, StreamEventBody,
        SubagentCalledData, SubagentCompletedData, SubagentStartedData, TurnCompletedData,
        TurnFailedData, TurnStartedData,
    };
    use adam_protocol::{JsonObject, JsonValue};

    /// Wraps a body in the durable envelope with a deterministic timestamp.
    pub fn event(body: StreamEventBody) -> StreamEvent {
        StreamEvent {
            body,
            meta: Some(EventMeta {
                at: "2026-01-01T00:00:00.000Z".to_string(),
                id: None,
                delivery_ids: None,
            }),
        }
    }

    pub fn session_started() -> StreamEvent {
        event(StreamEventBody::SessionStarted(SessionStartedData {
            invocation: None,
            runtime: None,
            trace: None,
        }))
    }

    pub fn turn_started(sequence: u64) -> StreamEvent {
        event(StreamEventBody::TurnStarted(TurnStartedData {
            sequence,
            turn_id: "turn-1".to_string(),
            trace: None,
        }))
    }

    pub fn turn_completed(sequence: u64) -> StreamEvent {
        event(StreamEventBody::TurnCompleted(TurnCompletedData {
            sequence,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn turn_failed(code: &str, message: &str) -> StreamEvent {
        event(StreamEventBody::TurnFailed(TurnFailedData {
            failure: None,
            code: code.to_string(),
            details: None,
            message: message.to_string(),
            sequence: 9,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn step_failed(code: &str, message: &str) -> StreamEvent {
        event(StreamEventBody::StepFailed(StepFailedData {
            code: code.to_string(),
            details: None,
            message: message.to_string(),
            sequence: 8,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn session_waiting() -> StreamEvent {
        event(StreamEventBody::SessionWaiting(SessionWaitingData {
            continuation_token: "session-1".to_string(),
            wait: NextUserMessageWait,
        }))
    }

    pub fn session_completed() -> StreamEvent {
        event(StreamEventBody::SessionCompleted)
    }

    pub fn session_failed(code: &str, message: &str) -> StreamEvent {
        event(StreamEventBody::SessionFailed(SessionFailedData {
            code: code.to_string(),
            details: None,
            message: message.to_string(),
            session_id: "session-1".to_string(),
        }))
    }

    pub fn message_received(message: &str) -> StreamEvent {
        event(StreamEventBody::MessageReceived(MessageReceivedData {
            author_id: None,
            kind: None,
            message: message.to_string(),
            parts: None,
            sequence: 1,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn message_completed(message: &str) -> StreamEvent {
        event(StreamEventBody::MessageCompleted(MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message.to_string()),
            sequence: 2,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn message_completed_tool_calls() -> StreamEvent {
        event(StreamEventBody::MessageCompleted(MessageCompletedData {
            finish_reason: AssistantStepFinishReason::ToolCalls,
            message: Some(String::new()),
            sequence: 2,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn reasoning_completed(reasoning: &str) -> StreamEvent {
        event(StreamEventBody::ReasoningCompleted(
            ReasoningCompletedData {
                reasoning: reasoning.to_string(),
                sequence: 2,
                step_index: 0,
                turn_id: "turn-1".to_string(),
            },
        ))
    }

    pub fn result_completed(result: JsonValue) -> StreamEvent {
        event(StreamEventBody::ResultCompleted(ResultCompletedData {
            result,
            sequence: 3,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    fn json_object(value: JsonValue) -> JsonObject {
        match value {
            JsonValue::Object(map) => map,
            _ => JsonObject::new(),
        }
    }

    pub fn actions_requested_tool(call_id: &str, tool_name: &str, input: JsonValue) -> StreamEvent {
        event(StreamEventBody::ActionsRequested(ActionsRequestedData {
            actions: vec![RuntimeActionRequest::ToolCall {
                parent_call_id: None,
                call_id: call_id.to_string(),
                input: json_object(input),
                tool_name: tool_name.to_string(),
            }],
            presentation: None,
            sequence: 2,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn actions_requested_load_skill(call_id: &str, input: JsonValue) -> StreamEvent {
        event(StreamEventBody::ActionsRequested(ActionsRequestedData {
            actions: vec![RuntimeActionRequest::LoadSkill {
                call_id: call_id.to_string(),
                input: json_object(input),
            }],
            presentation: None,
            sequence: 2,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn action_result_tool(call_id: &str, tool_name: &str, output: JsonValue) -> StreamEvent {
        action_result_tool_with(
            call_id,
            tool_name,
            output,
            ActionResultStatus::Completed,
            None,
        )
    }

    pub fn action_result_tool_with(
        call_id: &str,
        tool_name: &str,
        output: JsonValue,
        status: ActionResultStatus,
        is_error: Option<bool>,
    ) -> StreamEvent {
        event(StreamEventBody::ActionResult(ActionResultData {
            task: None,
            error: None,
            presentation: None,
            result: RuntimeActionResult::ToolResult(ToolResultActionResult {
                parent_call_id: None,
                call_id: call_id.to_string(),
                is_error,
                kind: Default::default(),
                output,
                tool_name: tool_name.to_string(),
            }),
            sequence: 3,
            status,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn subagent_called(call_id: &str, name: &str, child_session_id: &str) -> StreamEvent {
        event(StreamEventBody::SubagentCalled(SubagentCalledData {
            agent_id: None,
            call_id: call_id.to_string(),
            child_session_id: child_session_id.to_string(),
            child_stream_path: format!("/eve/v1/session/{child_session_id}/stream"),
            session_id: "session-1".to_string(),
            sequence: 2,
            name: name.to_string(),
            remote: None,
            tool_name: name.to_string(),
            turn_id: "turn-1".to_string(),
            workflow_id: "workflow-1".to_string(),
        }))
    }

    pub fn subagent_started(call_id: &str, subagent_name: &str) -> StreamEvent {
        event(StreamEventBody::SubagentStarted(SubagentStartedData {
            call_id: call_id.to_string(),
            subagent_name: subagent_name.to_string(),
        }))
    }

    pub fn subagent_completed(call_id: &str, subagent_name: &str, output: &str) -> StreamEvent {
        event(StreamEventBody::SubagentCompleted(SubagentCompletedData {
            background_task: None,
            call_id: call_id.to_string(),
            output: output.to_string(),
            subagent_name: subagent_name.to_string(),
        }))
    }

    pub fn input_requested(request_id: &str, call_id: &str, tool_name: &str) -> StreamEvent {
        event(StreamEventBody::InputRequested(InputRequestedData {
            requests: vec![input_request(request_id, call_id, tool_name)],
            sequence: 2,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        }))
    }

    pub fn input_request(request_id: &str, call_id: &str, tool_name: &str) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: call_id.to_string(),
                input: JsonObject::new(),
                kind: Default::default(),
                tool_name: tool_name.to_string(),
            },
            allow_freeform: None,
            display: Some(adam_protocol::input::InputDisplay::Confirmation),
            kind: InputRequestKind::ToolApproval,
            options: Some(vec![
                adam_protocol::input::InputOption {
                    description: None,
                    id: "approve".to_string(),
                    label: "Approve".to_string(),
                    style: None,
                },
                adam_protocol::input::InputOption {
                    description: None,
                    id: "deny".to_string(),
                    label: "Deny".to_string(),
                    style: None,
                },
            ]),
            prompt: format!("Run {tool_name}?"),
            request_id: request_id.to_string(),
        }
    }

    /// Serializes a stream to the NDJSON shape a golden capture holds.
    pub fn to_ndjson(events: &[StreamEvent]) -> String {
        let mut out = String::new();
        for event in events {
            out.push_str(&serde_json::to_string(event).unwrap_or_default());
            out.push('\n');
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;

    fn stream() -> Vec<StreamEvent> {
        vec![
            session_started(),
            turn_started(0),
            message_received("hi"),
            actions_requested_tool(
                "call-1",
                "get_weather",
                serde_json::json!({ "city": "Paris" }),
            ),
            action_result_tool("call-1", "get_weather", serde_json::json!({ "c": 21 })),
            message_completed("21C in Paris"),
            turn_completed(0),
            session_waiting(),
        ]
    }

    #[test]
    fn an_identical_stream_conforms() {
        let golden = to_ndjson(&stream());
        let report = compare_to_golden(&stream(), &golden, &ConformanceOptions::default()).unwrap();
        assert!(report.conforms(), "{}", report.render());
        assert_eq!(report.render(), "streams conform");
    }

    #[test]
    fn renamed_ids_and_timestamps_do_not_count_as_differences() {
        let golden = to_ndjson(&stream());
        let mut observed = stream();
        // A fresh run allocates new ids and a new timestamp.
        observed[3] = actions_requested_tool(
            "other-call",
            "get_weather",
            serde_json::json!({ "city": "Paris" }),
        );
        observed[4] =
            action_result_tool("other-call", "get_weather", serde_json::json!({ "c": 21 }));
        for event in &mut observed {
            if let Some(meta) = &mut event.meta {
                meta.at = "2030-06-06T12:00:00.000Z".to_string();
            }
        }
        let report = compare_to_golden(&observed, &golden, &ConformanceOptions::default()).unwrap();
        assert!(report.conforms(), "{}", report.render());
    }

    #[test]
    fn the_recording_builds_framework_version_does_not_count_as_a_difference() {
        let started = |version: &str| {
            serde_json::json!({
                "type": "session.started",
                "data": { "runtime": { "agentName": "a", "eveVersion": version } }
            })
        };
        let report = compare_values(
            &[started("0.1.0")],
            &[started("0.1.1")],
            &ConformanceOptions::default(),
        );
        assert!(report.conforms(), "{}", report.render());
    }

    #[test]
    fn an_inconsistently_renamed_id_is_a_difference() {
        let golden = to_ndjson(&stream());
        let mut observed = stream();
        // The result joins a different call id than the request: a real mis-join.
        observed[4] = action_result_tool("call-2", "get_weather", serde_json::json!({ "c": 21 }));
        let report = compare_to_golden(&observed, &golden, &ConformanceOptions::default()).unwrap();
        assert!(!report.conforms());
        assert!(matches!(
            report.differences[0],
            ConformanceDifference::Mismatch { index: 4, .. }
        ));
    }

    #[test]
    fn ids_embedded_in_free_text_are_renamed() {
        let golden = to_ndjson(&[message_received(
            "Background task task_d946cd3afc6b64ce67906bfd (stock-price) is completed.",
        )]);
        let observed = [message_received(
            "Background task task_73ba7b06b31ff3f20b45fdd4 (stock-price) is completed.",
        )];
        let report = compare_to_golden(&observed, &golden, &ConformanceOptions::default()).unwrap();
        assert!(report.conforms(), "{}", report.render());
        let other = [message_received(
            "Background task (stock-price) is completed.",
        )];
        let report = compare_to_golden(&other, &golden, &ConformanceOptions::default()).unwrap();
        assert!(!report.conforms());
    }

    #[test]
    fn a_payload_difference_is_reported_positionally() {
        let golden = to_ndjson(&stream());
        let mut observed = stream();
        observed[5] = message_completed("18C in Berlin");
        let report = compare_to_golden(&observed, &golden, &ConformanceOptions::default()).unwrap();
        assert_eq!(report.differences.len(), 1);
        assert!(report.render().contains("18C in Berlin"));
    }

    #[test]
    fn extra_and_missing_events_are_reported() {
        let golden = to_ndjson(&stream());
        let mut short = stream();
        short.pop();
        let report = compare_to_golden(&short, &golden, &ConformanceOptions::default()).unwrap();
        assert!(matches!(
            report.differences[0],
            ConformanceDifference::Missing { index: 7, .. }
        ));

        let mut long = stream();
        long.push(session_completed());
        let report = compare_to_golden(&long, &golden, &ConformanceOptions::default()).unwrap();
        assert!(matches!(
            report.differences[0],
            ConformanceDifference::Unexpected { index: 8, .. }
        ));
    }

    #[test]
    fn ignored_event_types_are_dropped_from_both_sides() {
        let golden = to_ndjson(&stream());
        let mut observed = stream();
        observed.retain(|event| event.event_type() != "session.started");
        let options = ConformanceOptions {
            ignored_event_types: vec!["session.started".to_string()],
            ..ConformanceOptions::default()
        };
        assert!(
            compare_to_golden(&observed, &golden, &options)
                .unwrap()
                .conforms()
        );
    }

    #[test]
    fn stream_control_frames_and_blank_lines_are_skipped() {
        let golden = format!("{{\"$eve\":1}}\n\n{}", to_ndjson(&stream()));
        assert_eq!(parse_golden(&golden).unwrap().len(), stream().len());
    }

    #[test]
    fn a_malformed_golden_line_names_its_line_number() {
        let error = parse_golden("{}\nnot json\n").unwrap_err();
        assert!(error.to_string().starts_with("golden line 2: "));
    }
}
