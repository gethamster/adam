//! Datadog-compatible operation/resource span naming (`tracing/agent-span-naming.ts`).
//!
//! Datadog maps operation and resource separately from the OTel span name, so eve stamps both
//! attributes on every agent span regardless of exporter, letting a Datadog OTLP intake render
//! the same trace UI it would from a native Datadog APM SDK.

pub fn agent_span_naming_attributes(
    name: &str,
    operation: Option<&str>,
) -> [(&'static str, String); 2] {
    let operation = operation.unwrap_or(name);
    [
        ("operation.name", operation.to_string()),
        ("resource.name", name.to_string()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_operation_to_the_span_name() {
        let attrs = agent_span_naming_attributes("agent.step", None);
        assert_eq!(attrs[0], ("operation.name", "agent.step".to_string()));
        assert_eq!(attrs[1], ("resource.name", "agent.step".to_string()));
    }

    #[test]
    fn honors_an_explicit_operation() {
        let attrs = agent_span_naming_attributes("chat gpt-4", Some("gen_ai.chat"));
        assert_eq!(attrs[0], ("operation.name", "gen_ai.chat".to_string()));
        assert_eq!(attrs[1], ("resource.name", "chat gpt-4".to_string()));
    }
}
