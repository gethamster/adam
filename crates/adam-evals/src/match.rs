//! Value, tool-call, subagent-call, input-request and stream-event matchers (`evals/match.ts`).

use std::fmt;
use std::sync::Arc;

use adam_protocol::JsonValue;
use adam_protocol::input::InputRequest;
use adam_protocol::message::StreamEvent;
use indexmap::IndexMap;
use regex::Regex;

use crate::types::{ActionStatus, SubagentCall, SubagentStatus, ToolCall};

/// One matcher accepted by the assertion options (`t.called_tool`, `t.called_subagent`):
///
/// - a **literal** is compared structurally; objects partial-deep-match (every key in the
///   matcher must match the observed value, recursively) and arrays match element-wise, while
///   primitives compare for equality
/// - a **regex** tests string values directly and the JSON serialization of anything else
/// - a **predicate** receives the observed value and returns a boolean verdict
///
/// [`ValueMatcher::Object`] and [`ValueMatcher::Array`] exist so a nested position can itself
/// hold a regex or predicate, exactly as eve's recursive `EveEvalDeepMatcher` allows.
#[derive(Clone)]
pub enum ValueMatcher {
    Literal(JsonValue),
    Object(IndexMap<String, ValueMatcher>),
    Array(Vec<ValueMatcher>),
    Regex(Regex),
    Predicate(Arc<dyn Fn(Option<&JsonValue>) -> bool + Send + Sync>),
}

impl fmt::Debug for ValueMatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValueMatcher::Literal(value) => write!(f, "{value}"),
            ValueMatcher::Object(entries) => f.debug_map().entries(entries.iter()).finish(),
            ValueMatcher::Array(entries) => f.debug_list().entries(entries.iter()).finish(),
            ValueMatcher::Regex(pattern) => write!(f, "/{}/", pattern.as_str()),
            ValueMatcher::Predicate(_) => f.write_str("<predicate>"),
        }
    }
}

impl fmt::Display for ValueMatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl From<JsonValue> for ValueMatcher {
    fn from(value: JsonValue) -> Self {
        ValueMatcher::Literal(value)
    }
}

impl From<&str> for ValueMatcher {
    fn from(value: &str) -> Self {
        ValueMatcher::Literal(JsonValue::String(value.to_string()))
    }
}

impl From<String> for ValueMatcher {
    fn from(value: String) -> Self {
        ValueMatcher::Literal(JsonValue::String(value))
    }
}

impl From<Regex> for ValueMatcher {
    fn from(value: Regex) -> Self {
        ValueMatcher::Regex(value)
    }
}

impl ValueMatcher {
    /// A matcher over `{ key: value }` pairs (`ValueMatcher::Object` sugar).
    pub fn object<K: Into<String>, V: Into<ValueMatcher>>(
        entries: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        ValueMatcher::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        )
    }

    /// A matcher built from a Rust closure.
    pub fn predicate(f: impl Fn(Option<&JsonValue>) -> bool + Send + Sync + 'static) -> Self {
        ValueMatcher::Predicate(Arc::new(f))
    }

    /// Returns true when the observed value satisfies this matcher.
    pub fn matches(&self, value: Option<&JsonValue>) -> bool {
        matches_value(self, value)
    }
}

/// Constraint over an observed assertion count (`EveEvalCountMatcher`). A number requires an
/// exact count; a predicate receives the observed count and returns its verdict.
///
/// eve validates at runtime that a numeric count is a non-negative integer; `usize` makes that
/// a type error instead, so the `validateCount` `TypeError` path has no Rust counterpart.
#[derive(Clone)]
pub enum CountMatcher {
    Exact(usize),
    Predicate(Arc<dyn Fn(usize) -> bool + Send + Sync>),
}

impl fmt::Debug for CountMatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CountMatcher::Exact(count) => write!(f, "{count}"),
            CountMatcher::Predicate(_) => f.write_str("<predicate>"),
        }
    }
}

impl From<usize> for CountMatcher {
    fn from(value: usize) -> Self {
        CountMatcher::Exact(value)
    }
}

impl CountMatcher {
    pub fn predicate(f: impl Fn(usize) -> bool + Send + Sync + 'static) -> Self {
        CountMatcher::Predicate(Arc::new(f))
    }
}

/// Whether an observed count satisfies an optional constraint; absent means "at least one".
pub fn matches_count(matcher: Option<&CountMatcher>, count: usize) -> bool {
    match matcher {
        None => count > 0,
        Some(CountMatcher::Exact(expected)) => count == *expected,
        Some(CountMatcher::Predicate(predicate)) => predicate(count),
    }
}

/// eve's `describeCount`.
pub fn describe_count(matcher: Option<&CountMatcher>) -> String {
    match matcher {
        None => "at least one".to_string(),
        Some(CountMatcher::Exact(expected)) => format!("exactly {expected}"),
        Some(CountMatcher::Predicate(_)) => "a count satisfying the predicate".to_string(),
    }
}

/// Constraints applied to tool calls by `t.called_tool` (`EveEvalToolCallMatchOptions`).
/// All provided constraints must hold for a call to match.
#[derive(Clone, Debug, Default)]
pub struct ToolCallMatchOptions {
    /// Partial-deep matcher over the call input.
    pub input: Option<ValueMatcher>,
    /// Matcher over the call output.
    pub output: Option<ValueMatcher>,
    /// Required lifecycle outcome. Defaults to `Completed`.
    pub status: Option<ActionStatus>,
    /// Constraint over the matching call count. Defaults to "at least one".
    pub count: Option<CountMatcher>,
}

impl ToolCallMatchOptions {
    pub fn input(mut self, matcher: impl Into<ValueMatcher>) -> Self {
        self.input = Some(matcher.into());
        self
    }
    pub fn output(mut self, matcher: impl Into<ValueMatcher>) -> Self {
        self.output = Some(matcher.into());
        self
    }
    pub fn status(mut self, status: ActionStatus) -> Self {
        self.status = Some(status);
        self
    }
    pub fn count(mut self, count: impl Into<CountMatcher>) -> Self {
        self.count = Some(count.into());
        self
    }
}

/// Constraints applied to a `load_skill` call by `t.loaded_skill`
/// (`EveEvalSkillLoadMatchOptions`): identical to [`ToolCallMatchOptions`] without `input`,
/// which the helper fixes to the loaded skill id.
#[derive(Clone, Debug, Default)]
pub struct SkillLoadMatchOptions {
    pub output: Option<ValueMatcher>,
    pub status: Option<ActionStatus>,
    pub count: Option<CountMatcher>,
}

impl SkillLoadMatchOptions {
    pub(crate) fn into_tool_call_options(self) -> ToolCallMatchOptions {
        ToolCallMatchOptions {
            input: None,
            output: self.output,
            status: self.status,
            count: self.count,
        }
    }
}

/// Constraints applied to subagent calls by `t.called_subagent`
/// (`EveEvalSubagentCallMatchOptions`).
#[derive(Clone, Debug, Default)]
pub struct SubagentCallMatchOptions {
    pub call_id: Option<ValueMatcher>,
    pub child_session_id: Option<ValueMatcher>,
    pub remote_url: Option<ValueMatcher>,
    pub output: Option<ValueMatcher>,
    /// Required lifecycle outcome. Defaults to `Completed`.
    pub status: Option<SubagentStatus>,
    pub count: Option<CountMatcher>,
}

impl SubagentCallMatchOptions {
    pub fn call_id(mut self, matcher: impl Into<ValueMatcher>) -> Self {
        self.call_id = Some(matcher.into());
        self
    }
    pub fn child_session_id(mut self, matcher: impl Into<ValueMatcher>) -> Self {
        self.child_session_id = Some(matcher.into());
        self
    }
    pub fn remote_url(mut self, matcher: impl Into<ValueMatcher>) -> Self {
        self.remote_url = Some(matcher.into());
        self
    }
    pub fn output(mut self, matcher: impl Into<ValueMatcher>) -> Self {
        self.output = Some(matcher.into());
        self
    }
    pub fn status(mut self, status: SubagentStatus) -> Self {
        self.status = Some(status);
        self
    }
    pub fn count(mut self, count: impl Into<CountMatcher>) -> Self {
        self.count = Some(count.into());
        self
    }
}

/// Constraints accepted by `require_input_request` (`EveEvalInputRequestMatchOptions`).
#[derive(Clone, Debug, Default)]
pub struct InputRequestMatchOptions {
    /// Matcher over the request's display hint.
    pub display: Option<ValueMatcher>,
    /// Partial-deep matcher over a tool-call action's input.
    pub input: Option<ValueMatcher>,
    /// Matcher over the complete option-id list in request order.
    pub option_ids: Option<ValueMatcher>,
    /// Matcher over the request prompt.
    pub prompt: Option<ValueMatcher>,
    /// Required tool name for a tool-call action.
    pub tool_name: Option<String>,
}

/// One typed stream-event matcher used by scoped event assertions (`EveEvalEventMatch`).
#[derive(Clone, Debug)]
pub struct EventMatch {
    /// Stream-event type to match (`"turn.started"`, …).
    pub r#type: String,
    /// Partial-deep matcher over the event data.
    pub data: Option<ValueMatcher>,
    /// Constraint over the matching event count. Defaults to "at least one".
    pub count: Option<CountMatcher>,
}

impl EventMatch {
    pub fn new(r#type: impl Into<String>) -> Self {
        Self {
            r#type: r#type.into(),
            data: None,
            count: None,
        }
    }
    pub fn data(mut self, matcher: impl Into<ValueMatcher>) -> Self {
        self.data = Some(matcher.into());
        self
    }
    pub fn count(mut self, count: impl Into<CountMatcher>) -> Self {
        self.count = Some(count.into());
        self
    }
}

/// Returns true when the observed value satisfies a matcher.
pub fn matches_value(matcher: &ValueMatcher, value: Option<&JsonValue>) -> bool {
    match matcher {
        ValueMatcher::Regex(pattern) => test_regexp_against(pattern, value),
        ValueMatcher::Predicate(predicate) => predicate(value),
        ValueMatcher::Array(entries) => match value {
            Some(JsonValue::Array(items)) if items.len() == entries.len() => entries
                .iter()
                .zip(items.iter())
                .all(|(entry, item)| matches_value(entry, Some(item))),
            _ => false,
        },
        ValueMatcher::Object(entries) => match value {
            Some(JsonValue::Object(map)) => entries
                .iter()
                .all(|(key, entry)| matches_value(entry, map.get(key))),
            _ => false,
        },
        ValueMatcher::Literal(literal) => matches_literal(literal, value),
    }
}

fn matches_literal(matcher: &JsonValue, value: Option<&JsonValue>) -> bool {
    match matcher {
        JsonValue::Array(entries) => match value {
            Some(JsonValue::Array(items)) if items.len() == entries.len() => entries
                .iter()
                .zip(items.iter())
                .all(|(entry, item)| matches_literal(entry, Some(item))),
            _ => false,
        },
        JsonValue::Object(entries) => match value {
            Some(JsonValue::Object(map)) => entries
                .iter()
                .all(|(key, entry)| matches_literal(entry, map.get(key))),
            _ => false,
        },
        other => value.is_some_and(|value| value == other),
    }
}

/// Returns true when one derived tool call satisfies the `input`/`output`/lifecycle
/// constraints (the `count` option is the caller's concern).
pub fn tool_call_matches(call: &ToolCall, options: &ToolCallMatchOptions) -> bool {
    if let Some(matcher) = &options.input {
        let input = JsonValue::Object(call.input.clone());
        if !matches_value(matcher, Some(&input)) {
            return false;
        }
    }
    if let Some(matcher) = &options.output
        && !matches_value(matcher, call.output.as_ref())
    {
        return false;
    }
    call.status == options.status.unwrap_or(ActionStatus::Completed)
}

/// Returns true when one derived subagent call satisfies its constraints.
pub fn subagent_call_matches(call: &SubagentCall, options: &SubagentCallMatchOptions) -> bool {
    if let Some(matcher) = &options.call_id
        && !matches_value(matcher, optional_string(&call.call_id).as_ref())
    {
        return false;
    }
    if let Some(matcher) = &options.child_session_id
        && !matches_value(matcher, optional_string(&call.child_session_id).as_ref())
    {
        return false;
    }
    if let Some(matcher) = &options.remote_url
        && !matches_value(matcher, optional_string(&call.remote_url).as_ref())
    {
        return false;
    }
    if let Some(matcher) = &options.output
        && !matches_value(matcher, call.output.as_ref())
    {
        return false;
    }
    call.status == options.status.unwrap_or(SubagentStatus::Completed)
}

fn optional_string(value: &Option<String>) -> Option<JsonValue> {
    value.as_ref().map(|text| JsonValue::String(text.clone()))
}

/// Returns true when one HITL request satisfies every supplied constraint.
pub fn input_request_matches(request: &InputRequest, options: &InputRequestMatchOptions) -> bool {
    if let Some(matcher) = &options.display {
        let display = request
            .display
            .map(|display| serde_json::to_value(display).unwrap_or(JsonValue::Null));
        if !matches_value(matcher, display.as_ref()) {
            return false;
        }
    }
    if let Some(matcher) = &options.prompt {
        let prompt = JsonValue::String(request.prompt.clone());
        if !matches_value(matcher, Some(&prompt)) {
            return false;
        }
    }
    if let Some(matcher) = &options.option_ids {
        let option_ids = JsonValue::Array(
            request
                .options
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .map(|option| JsonValue::String(option.id.clone()))
                .collect(),
        );
        if !matches_value(matcher, Some(&option_ids)) {
            return false;
        }
    }
    if let Some(tool_name) = &options.tool_name
        && &request.action.tool_name != tool_name
    {
        return false;
    }
    if let Some(matcher) = &options.input {
        let input = JsonValue::Object(request.action.input.clone());
        if !matches_value(matcher, Some(&input)) {
            return false;
        }
    }
    true
}

/// The `data` payload of one stream event, as JSON. `StreamEventBody` is serialized with
/// `#[serde(tag = "type", content = "data")]`, so this is the exact shape eve matches against.
pub fn event_data(event: &StreamEvent) -> Option<JsonValue> {
    let value = serde_json::to_value(&event.body).ok()?;
    match value {
        JsonValue::Object(mut map) => map.remove("data"),
        _ => None,
    }
}

/// Returns true when one stream event satisfies a typed event matcher.
pub fn event_matches(event: &StreamEvent, matcher: &EventMatch) -> bool {
    if event.event_type() != matcher.r#type {
        return false;
    }
    match &matcher.data {
        None => true,
        Some(data) => matches_value(data, event_data(event).as_ref()),
    }
}

/// Strict structural equality used by scoped `output_equals`: unlike matcher comparison,
/// objects must carry exactly the same keys on both sides.
pub fn deep_equals(a: &JsonValue, b: &JsonValue) -> bool {
    match (a, b) {
        (JsonValue::Array(left), JsonValue::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|(left, right)| deep_equals(left, right))
        }
        (JsonValue::Object(left), JsonValue::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| deep_equals(value, other))
                })
        }
        (JsonValue::Array(_), _) | (_, JsonValue::Array(_)) => false,
        (left, right) => left == right,
    }
}

fn test_regexp_against(pattern: &Regex, value: Option<&JsonValue>) -> bool {
    match value {
        Some(JsonValue::String(text)) => test_regexp(pattern, text),
        None => false,
        Some(other) => match serde_json::to_string(other) {
            Ok(serialized) => test_regexp(pattern, &serialized),
            Err(_) => false,
        },
    }
}

/// Tests a regex against text. eve has to reset `lastIndex` for `g`/`y`-flagged patterns
/// because a JS `RegExp` carries match state between calls; Rust's `Regex` is stateless, so
/// this is a plain `is_match` and the ordering hazard eve guards against cannot occur.
pub fn test_regexp(pattern: &Regex, text: &str) -> bool {
    pattern.is_match(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_primitives_and_partial_objects() {
        assert!(matches_value(&ValueMatcher::from("hi"), Some(&json!("hi"))));
        assert!(!matches_value(
            &ValueMatcher::from("hi"),
            Some(&json!("ho"))
        ));
        assert!(matches_value(
            &ValueMatcher::Literal(json!({ "city": "Paris" })),
            Some(&json!({ "city": "Paris", "units": "c" })),
        ));
        assert!(!matches_value(
            &ValueMatcher::Literal(json!({ "city": "Paris" })),
            Some(&json!({ "city": "Berlin" })),
        ));
    }

    #[test]
    fn matches_arrays_element_wise_with_equal_length() {
        assert!(matches_value(
            &ValueMatcher::Literal(json!([1, 2])),
            Some(&json!([1, 2]))
        ));
        assert!(!matches_value(
            &ValueMatcher::Literal(json!([1, 2])),
            Some(&json!([1, 2, 3]))
        ));
    }

    #[test]
    fn regex_tests_strings_directly_and_json_otherwise() {
        let pattern = Regex::new("Par").unwrap();
        assert!(matches_value(
            &ValueMatcher::Regex(pattern.clone()),
            Some(&json!("Paris"))
        ));
        assert!(matches_value(
            &ValueMatcher::Regex(pattern.clone()),
            Some(&json!({ "city": "Paris" }))
        ));
        assert!(!matches_value(&ValueMatcher::Regex(pattern), None));
    }

    #[test]
    fn predicates_receive_the_observed_value() {
        let matcher = ValueMatcher::predicate(|value| value.is_none());
        assert!(matches_value(&matcher, None));
        assert!(!matches_value(&matcher, Some(&json!(1))));
    }

    #[test]
    fn nested_matchers_may_hold_regexes() {
        let matcher =
            ValueMatcher::object([("city", ValueMatcher::Regex(Regex::new("^P").unwrap()))]);
        assert!(matches_value(&matcher, Some(&json!({ "city": "Paris" }))));
        assert!(!matches_value(&matcher, Some(&json!({ "city": "Berlin" }))));
    }

    #[test]
    fn deep_equals_requires_identical_key_sets() {
        assert!(deep_equals(&json!({ "a": 1 }), &json!({ "a": 1 })));
        assert!(!deep_equals(&json!({ "a": 1 }), &json!({ "a": 1, "b": 2 })));
        assert!(deep_equals(&json!([1, [2]]), &json!([1, [2]])));
        assert!(!deep_equals(&json!([1]), &json!(1)));
    }

    #[test]
    fn counts_default_to_at_least_one() {
        assert!(matches_count(None, 1));
        assert!(!matches_count(None, 0));
        assert!(matches_count(Some(&CountMatcher::Exact(2)), 2));
        assert!(matches_count(
            Some(&CountMatcher::predicate(|count| count >= 3)),
            4
        ));
        assert_eq!(describe_count(None), "at least one");
        assert_eq!(describe_count(Some(&CountMatcher::Exact(2))), "exactly 2");
    }
}
