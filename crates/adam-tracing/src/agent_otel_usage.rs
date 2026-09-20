//! Token-usage span attributes, structural and GenAI-standard (`tracing/agent-otel-usage.ts`).

use adam_instrumentation::lifecycle::InstrumentationUsage;
use opentelemetry::KeyValue;
use opentelemetry::trace::Span;

use crate::agent_span_contract::usage_attributes;
use crate::agent_trace_state::AgentTurnModelUsage;

/// Applies eve's structural token usage attributes to an agent span.
pub fn set_agent_usage(span: &mut impl Span, usage: &InstrumentationUsage) {
    if let Some(input_tokens) = usage.input_tokens {
        span.set_attribute(KeyValue::new(
            usage_attributes::INPUT_TOKENS,
            input_tokens as i64,
        ));
    }
    if let Some(output_tokens) = usage.output_tokens {
        span.set_attribute(KeyValue::new(
            usage_attributes::OUTPUT_TOKENS,
            output_tokens as i64,
        ));
    }
    if let Some(details) = &usage.input_token_details {
        if let Some(cache_read) = details.cache_read_tokens {
            span.set_attribute(KeyValue::new(
                usage_attributes::CACHE_READ_TOKENS,
                cache_read as i64,
            ));
        }
        if let Some(cache_write) = details.cache_write_tokens {
            span.set_attribute(KeyValue::new(
                usage_attributes::CACHE_WRITE_TOKENS,
                cache_write as i64,
            ));
        }
    }
}

/// Applies standard GenAI token usage while retaining eve's compatibility attributes.
pub fn set_gen_ai_usage(span: &mut impl Span, usage: &InstrumentationUsage) {
    set_agent_usage(span, usage);
    if let Some(input_tokens) = usage.input_tokens {
        span.set_attribute(KeyValue::new(
            "gen_ai.usage.input_tokens",
            input_tokens as i64,
        ));
    }
    if let Some(output_tokens) = usage.output_tokens {
        span.set_attribute(KeyValue::new(
            "gen_ai.usage.output_tokens",
            output_tokens as i64,
        ));
    }
    if let Some(details) = &usage.input_token_details {
        if let Some(cache_read) = details.cache_read_tokens {
            span.set_attribute(KeyValue::new(
                "gen_ai.usage.cache_read.input_tokens",
                cache_read as i64,
            ));
        }
        if let Some(cache_write) = details.cache_write_tokens {
            span.set_attribute(KeyValue::new(
                "gen_ai.usage.cache_write.input_tokens",
                cache_write as i64,
            ));
        }
    }
}

pub fn set_agent_invocation_usage(span: &mut impl Span, model_usage: Option<&AgentTurnModelUsage>) {
    let Some(model_usage) = model_usage else {
        return;
    };
    set_gen_ai_usage(
        span,
        &InstrumentationUsage {
            input_token_details: None,
            input_tokens: model_usage.input_tokens,
            output_tokens: model_usage.output_tokens,
        },
    );
}

/// Projects Vercel AI Gateway cost metadata onto GenAI span attributes.
pub fn read_gateway_cost(
    provider_metadata: &serde_json::Map<String, serde_json::Value>,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    let gateway = provider_metadata.get("gateway")?.as_object()?;
    let mut attributes = serde_json::Map::new();
    if let Some(cost) = read_usd(gateway.get("cost")) {
        attributes.insert("gen_ai.usage.cost".to_string(), serde_json::json!(cost));
    }
    if let Some(gateway_cost) = read_usd(gateway.get("gatewayCost")) {
        attributes.insert(
            "gen_ai.usage.gateway_cost".to_string(),
            serde_json::json!(gateway_cost),
        );
    }
    if let Some(input_cost) = read_usd(gateway.get("inputInferenceCost")) {
        attributes.insert(
            "gen_ai.usage.input_cost".to_string(),
            serde_json::json!(input_cost),
        );
    }
    if let Some(output_cost) = read_usd(gateway.get("outputInferenceCost")) {
        attributes.insert(
            "gen_ai.usage.output_cost".to_string(),
            serde_json::json!(output_cost),
        );
    }
    if let Some(generation_id) = gateway.get("generationId").and_then(|v| v.as_str())
        && !generation_id.is_empty()
    {
        attributes.insert(
            "gen_ai.generation.id".to_string(),
            serde_json::Value::String(generation_id.to_string()),
        );
    }
    if attributes.is_empty() {
        None
    } else {
        Some(attributes)
    }
}

fn read_usd(value: Option<&serde_json::Value>) -> Option<f64> {
    value?
        .as_str()?
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_gateway_cost_fields_that_parse() {
        let metadata = serde_json::json!({
            "gateway": {"cost": "0.5", "generationId": "gen-1", "junk": "ignored"}
        });
        let attrs = read_gateway_cost(metadata.as_object().unwrap()).unwrap();
        assert_eq!(
            attrs.get("gen_ai.usage.cost"),
            Some(&serde_json::json!(0.5))
        );
        assert_eq!(
            attrs.get("gen_ai.generation.id"),
            Some(&serde_json::json!("gen-1"))
        );
    }

    #[test]
    fn no_gateway_metadata_yields_none() {
        let metadata = serde_json::json!({"other": "value"});
        assert!(read_gateway_cost(metadata.as_object().unwrap()).is_none());
    }
}
