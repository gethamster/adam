//! Small shared helpers for the `dynamic-model/*.eval.rs` evals.

use adam_evals::ValueMatcher;
use adam_protocol::JsonValue;

/// Matches an `actions.requested` event whose `actions` array contains a pending tool call named
/// `tool_name` (eve's inline `actions.some((action) => action.kind === "tool-call" &&
/// action.toolName === TOOL_NAME)`).
pub fn actions_requested_matcher(tool_name: &'static str) -> ValueMatcher {
    ValueMatcher::object([(
        "actions",
        ValueMatcher::predicate(move |value| {
            value
                .and_then(JsonValue::as_array)
                .is_some_and(|actions| {
                    actions.iter().any(|action| {
                        action.get("kind").and_then(JsonValue::as_str) == Some("tool-call")
                            && action.get("toolName").and_then(JsonValue::as_str)
                                == Some(tool_name)
                    })
                })
        }),
    )])
}
