//! Which span attributes carry conversation content, and in which direction
//! (`tracing/content-attributes.ts`).
//!
//! Two vocabularies land on the same spans: the ones eve sets on its own `agent.*` spans, and the
//! ones a model provider's own OpenTelemetry integration sets on the model-call spans beneath
//! them. A destination that declined content has to be rid of both, so both are listed here rather
//! than in the module that writes each.
//!
//! Listed by name rather than by prefix because the prefixes are shared with metadata that must
//! survive: `ai.response.finish_reason` and `gen_ai.tool.name` say what happened, not what was
//! said. The cost is that a new content attribute in a dependency is not covered until it is added
//! here.

use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;

/// Prompts, instructions, tool arguments -- what went in.
static INPUT_CONTENT_ATTRIBUTES: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    HashSet::from([
        "agent.channel.delivery.input",
        "agent.session.title",
        "agent.approval.request",
        "ai.documents",
        "ai.prompt",
        "ai.prompt.system",
        "ai.prompt.toolChoice",
        "ai.prompt.tools",
        "ai.value",
        "ai.values",
        "gen_ai.input.messages",
        "gen_ai.memory.records",
        "gen_ai.system_instructions",
        "gen_ai.tool.call.arguments",
        "gen_ai.tool.definitions",
    ])
});

/// Responses, reasoning, tool results -- what came out.
///
/// `ai.toolCall.args` is here rather than above because a model provider's own OTel integration
/// gates it on `recordOutputs`; matching that is what keeps one destination's view coherent.
static OUTPUT_CONTENT_ATTRIBUTES: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    HashSet::from([
        "agent.approval.response",
        "ai.embedding",
        "ai.embeddings",
        "ai.ranking",
        "ai.response.files",
        "ai.response.object",
        "ai.response.reasoning",
        "ai.response.text",
        "ai.response.toolCalls",
        "ai.response.tool_calls",
        "ai.response.tool_results",
        "ai.toolCall.args",
        "ai.toolCall.result",
        "gen_ai.output.messages",
        "gen_ai.tool.call.result",
    ])
});

pub const INPUT_POLICY_ATTRIBUTE: &str = "agent.trace.content.input";
pub const OUTPUT_POLICY_ATTRIBUTE: &str = "agent.trace.content.output";

/// What one destination is willing to receive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedContentOptions {
    pub record_inputs: bool,
    pub record_outputs: bool,
}

fn is_declined(key: &str, content: ResolvedContentOptions) -> bool {
    if !content.record_inputs && INPUT_CONTENT_ATTRIBUTES.contains(key) {
        return true;
    }
    !content.record_outputs && OUTPUT_CONTENT_ATTRIBUTES.contains(key)
}

fn narrows_content_policy(
    attributes: &BTreeMap<String, serde_json::Value>,
    content: ResolvedContentOptions,
) -> bool {
    (!content.record_inputs
        && attributes.get(INPUT_POLICY_ATTRIBUTE) == Some(&serde_json::Value::Bool(true)))
        || (!content.record_outputs
            && attributes.get(OUTPUT_POLICY_ATTRIBUTE) == Some(&serde_json::Value::Bool(true)))
}

fn exported_attribute_value(
    key: &str,
    value: serde_json::Value,
    content: ResolvedContentOptions,
) -> serde_json::Value {
    if key == INPUT_POLICY_ATTRIBUTE
        && value == serde_json::Value::Bool(true)
        && !content.record_inputs
    {
        return serde_json::Value::Bool(false);
    }
    if key == OUTPUT_POLICY_ATTRIBUTE
        && value == serde_json::Value::Bool(true)
        && !content.record_outputs
    {
        return serde_json::Value::Bool(false);
    }
    value
}

/// The attributes with the declined content removed, or `None` when there was none to remove.
///
/// The `None` return is what lets the caller forward the original span untouched in the common
/// case, so a destination that declined a direction the span never carried costs one pass over
/// its keys and no allocation.
pub fn without_declined_content(
    attributes: &BTreeMap<String, serde_json::Value>,
    content: ResolvedContentOptions,
) -> Option<BTreeMap<String, serde_json::Value>> {
    let any_declined = attributes.keys().any(|key| is_declined(key, content));
    if !any_declined && !narrows_content_policy(attributes, content) {
        return None;
    }
    let mut kept = BTreeMap::new();
    for (key, value) in attributes {
        if !is_declined(key, content) {
            kept.insert(
                key.clone(),
                exported_attribute_value(key, value.clone(), content),
            );
        }
    }
    Some(kept)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attrs(pairs: &[(&str, serde_json::Value)]) -> BTreeMap<String, serde_json::Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn returns_none_when_nothing_is_declined() {
        let attributes = attrs(&[("gen_ai.tool.name", serde_json::json!("search"))]);
        let full = ResolvedContentOptions {
            record_inputs: true,
            record_outputs: true,
        };
        assert_eq!(without_declined_content(&attributes, full), None);
    }

    #[test]
    fn strips_input_content_when_inputs_declined() {
        let attributes = attrs(&[
            ("ai.prompt", serde_json::json!("secret")),
            ("gen_ai.tool.name", serde_json::json!("search")),
        ]);
        let no_inputs = ResolvedContentOptions {
            record_inputs: false,
            record_outputs: true,
        };
        let kept = without_declined_content(&attributes, no_inputs).unwrap();
        assert!(!kept.contains_key("ai.prompt"));
        assert!(kept.contains_key("gen_ai.tool.name"));
    }

    #[test]
    fn narrows_the_policy_attribute_itself_when_it_over_claims() {
        let attributes = attrs(&[(INPUT_POLICY_ATTRIBUTE, serde_json::json!(true))]);
        let no_inputs = ResolvedContentOptions {
            record_inputs: false,
            record_outputs: true,
        };
        let kept = without_declined_content(&attributes, no_inputs).unwrap();
        assert_eq!(
            kept.get(INPUT_POLICY_ATTRIBUTE),
            Some(&serde_json::Value::Bool(false))
        );
    }
}

/// Ports of eve `tracing/content-attributes.test.ts` ("withoutDeclinedContent").
#[cfg(test)]
mod eve_ports {
    use super::*;
    use serde_json::{Value, json};

    fn map(value: Value) -> BTreeMap<String, Value> {
        serde_json::from_value(value).unwrap()
    }
    fn attributes() -> BTreeMap<String, Value> {
        map(json!({
            "agent.channel.delivery.input": "{\"message\":\"private\"}",
            "agent.session.title": "Private title",
            "agent.trace.content.input": true,
            "agent.trace.content.output": true,
            "gen_ai.input.messages": "what the user said",
            "ai.response.finish_reason": "stop",
            "ai.response.text": "what the model said",
            "gen_ai.request.model": "test-model",
            "gen_ai.tool.call.arguments": "{}",
            "gen_ai.tool.call.result": "42",
            "gen_ai.tool.name": "weather",
        }))
    }
    fn options(record_inputs: bool, record_outputs: bool) -> ResolvedContentOptions {
        ResolvedContentOptions {
            record_inputs,
            record_outputs,
        }
    }

    #[test]
    fn keeps_everything_when_the_destination_declined_nothing() {
        assert_eq!(
            without_declined_content(&attributes(), options(true, true)),
            None
        );
    }

    #[test]
    fn keeps_everything_when_the_span_carries_none_of_what_was_declined() {
        assert_eq!(
            without_declined_content(
                &map(json!({"gen_ai.request.model": "test-model"})),
                options(false, false)
            ),
            None
        );
    }

    #[test]
    fn drops_inputs_alone() {
        assert_eq!(
            without_declined_content(&attributes(), options(false, true)),
            Some(map(json!({
                "agent.trace.content.input": false,
                "agent.trace.content.output": true,
                "ai.response.finish_reason": "stop",
                "ai.response.text": "what the model said",
                "gen_ai.request.model": "test-model",
                "gen_ai.tool.call.result": "42",
                "gen_ai.tool.name": "weather",
            })))
        );
    }

    #[test]
    fn drops_outputs_alone() {
        assert_eq!(
            without_declined_content(&attributes(), options(true, false)),
            Some(map(json!({
                "agent.channel.delivery.input": "{\"message\":\"private\"}",
                "agent.session.title": "Private title",
                "agent.trace.content.input": true,
                "agent.trace.content.output": false,
                "gen_ai.input.messages": "what the user said",
                "ai.response.finish_reason": "stop",
                "gen_ai.request.model": "test-model",
                "gen_ai.tool.call.arguments": "{}",
                "gen_ai.tool.name": "weather",
            })))
        );
    }

    #[test]
    fn keeps_metadata_that_shares_a_prefix_with_content() {
        assert_eq!(
            without_declined_content(&attributes(), options(false, false)),
            Some(map(json!({
                "agent.trace.content.input": false,
                "agent.trace.content.output": false,
                "ai.response.finish_reason": "stop",
                "gen_ai.request.model": "test-model",
                "gen_ai.tool.name": "weather",
            })))
        );
    }

    #[test]
    fn leaves_the_attributes_it_was_handed_alone() {
        let handed = attributes();
        without_declined_content(&handed, options(false, false));
        assert_eq!(handed, attributes());
    }

    #[test]
    fn narrows_content_policy_attributes_even_when_no_content_is_present() {
        assert_eq!(
            without_declined_content(
                &map(
                    json!({"agent.trace.content.input": true, "agent.trace.content.output": true})
                ),
                options(false, true)
            ),
            Some(map(
                json!({"agent.trace.content.input": false, "agent.trace.content.output": true})
            ))
        );
    }

    #[test]
    fn redacts_recalled_memory_records_as_input_content() {
        let searched = map(json!({
            "gen_ai.memory.records": "[{\"content\":\"Private preference\"}]",
            "gen_ai.operation.name": "search_memory",
        }));
        assert_eq!(
            without_declined_content(&searched, options(false, true)),
            Some(map(json!({"gen_ai.operation.name": "search_memory"})))
        );
        assert_eq!(
            without_declined_content(&searched, options(true, false)),
            None
        );
    }
}
