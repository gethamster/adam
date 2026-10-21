//! The provider-agnostic language model trait.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use futures::StreamExt;

use crate::error::{ModelError, ModelResult};
use crate::types::{
    FinishReason, GenerateResult, GeneratedPart, ModelRequest, ModelStreamPart, ModelUsage,
};

/// A stream of model parts; the stream ends after the `Finish` part.
pub type ModelStream = futures_core::stream::BoxStream<'static, ModelResult<ModelStreamPart>>;

/// A language model the harness can drive for one step.
pub trait LanguageModel: Send + Sync {
    /// Provider identity, dotted for request-shape variants (`anthropic.messages`,
    /// `openai.responses`, `openai.chat`, `gateway`, `eve-mock`, `eve-bootstrap`).
    fn provider(&self) -> &str;
    fn model_id(&self) -> &str;
    /// True for deterministic test models (`isMockModel`).
    fn is_mock(&self) -> bool {
        false
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>>;
    /// Returns usage only when this adapter validated an actual terminal provider receipt.
    /// Synthetic finishes, missing usage and unknown transports must remain unverified.
    fn verified_terminal_usage(&self, _part: &ModelStreamPart) -> Option<ModelUsage> {
        None
    }
    /// Whether this transport can count the complete input exactly and enforce a
    /// server-side ceiling on all output tokens (including hidden reasoning).
    fn supports_strict_token_budget(&self) -> bool {
        false
    }
    fn count_input_tokens(&self, _request: ModelRequest) -> BoxFuture<'_, ModelResult<u64>> {
        Box::pin(async {
            Err(ModelError::config(
                "Exact input token counting is unsupported",
            ))
        })
    }
    /// A separate entry point deliberately fails closed for transports which
    /// cannot honor a ceiling. Ordinary provider options cannot override it.
    fn stream_with_output_token_ceiling(
        &self,
        _request: ModelRequest,
        _ceiling: u64,
    ) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async {
            Err(ModelError::config(
                "Strict output token ceilings are unsupported",
            ))
        })
    }
    /// Runs the stream to completion and collects the parts.
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        Box::pin(async move {
            let stream = self.stream(request).await?;
            collect_stream(stream).await
        })
    }
}

/// This marker is authored by the parser, never copied from provider metadata.
pub(crate) fn verified_terminal_usage(part: &ModelStreamPart) -> Option<ModelUsage> {
    match part {
        ModelStreamPart::Finish {
            usage,
            provider_metadata: Some(metadata),
            ..
        } if metadata.get("adam.verifiedTerminalUsage") == Some(&serde_json::json!(true)) => {
            Some(*usage)
        }
        _ => None,
    }
}

pub(crate) fn terminal_usage_metadata() -> adam_protocol::JsonObject {
    adam_protocol::JsonObject::from_iter([(
        "adam.verifiedTerminalUsage".into(),
        serde_json::json!(true),
    )])
}

/// Gateway-style id `provider/model` for a model instance (`formatLanguageModelGatewayId`).
pub fn format_gateway_id(provider: &str, model_id: &str) -> String {
    let provider = provider.split('.').next().unwrap_or(provider);
    let model_id = rewrite_anthropic_version_separator(model_id);
    format!("{provider}/{model_id}")
}

/// `claude-opus-4-7` → `claude-opus-4.7`: the gateway routes on the dotted form.
fn rewrite_anthropic_version_separator(model_id: &str) -> String {
    let mut parts = model_id.rsplitn(2, '-');
    let (Some(minor), Some(head)) = (parts.next(), parts.next()) else {
        return model_id.to_string();
    };
    if !minor.chars().all(|c| c.is_ascii_digit()) || minor.is_empty() {
        return model_id.to_string();
    }
    let mut head_parts = head.rsplitn(2, '-');
    let (Some(major), Some(name)) = (head_parts.next(), head_parts.next()) else {
        return model_id.to_string();
    };
    if !major.chars().all(|c| c.is_ascii_digit()) || major.is_empty() {
        return model_id.to_string();
    }
    let mut name_parts = name.splitn(2, '-');
    let (Some(prefix), Some(family)) = (name_parts.next(), name_parts.next()) else {
        return model_id.to_string();
    };
    if prefix != "claude" || family.is_empty() || !family.chars().all(|c| c.is_ascii_lowercase()) {
        return model_id.to_string();
    }
    format!("{name}-{major}.{minor}")
}

/// True when the model routes through a gateway (bare ids and `gateway.*` instances).
pub fn is_gateway_provider(provider: &str) -> bool {
    provider.split('.').next() == Some("gateway")
}

/// Collects a part stream into a [`GenerateResult`].
pub async fn collect_stream(mut stream: ModelStream) -> ModelResult<GenerateResult> {
    let mut result = GenerateResult::default();
    let mut text_buffers: Vec<(String, String)> = Vec::new();
    let mut text_metadata = std::collections::BTreeMap::new();
    let mut reasoning_buffers: Vec<(String, String)> = Vec::new();
    while let Some(part) = stream.next().await {
        match part? {
            ModelStreamPart::StreamStart { warnings } => result.warnings = warnings,
            ModelStreamPart::ResponseMetadata(metadata) => result.response = metadata,
            ModelStreamPart::Custom {
                kind,
                provider_metadata,
            } => {
                result.content.push(GeneratedPart::Custom {
                    kind,
                    provider_metadata,
                });
            }
            ModelStreamPart::TextStart {
                id,
                provider_metadata,
            } => {
                if let Some(metadata) = provider_metadata {
                    text_metadata.insert(id.clone(), metadata);
                }
                text_buffers.push((id, String::new()));
            }
            ModelStreamPart::TextDelta { id, delta } => {
                append_delta(&mut text_buffers, &id, &delta);
            }
            ModelStreamPart::TextEnd {
                id,
                provider_metadata,
            } => {
                if let Some(index) = text_buffers.iter().position(|(i, _)| *i == id) {
                    let (_, text) = text_buffers.remove(index);
                    let start_metadata = text_metadata.remove(&id);
                    collect_text(
                        &mut result.content,
                        text,
                        provider_metadata.or(start_metadata),
                    );
                }
            }
            ModelStreamPart::ReasoningStart { id, .. } => {
                reasoning_buffers.push((id, String::new()));
            }
            ModelStreamPart::ReasoningDelta { id, delta } => {
                append_delta(&mut reasoning_buffers, &id, &delta);
            }
            ModelStreamPart::ReasoningEnd {
                id,
                provider_metadata,
            } => {
                if let Some(index) = reasoning_buffers.iter().position(|(i, _)| *i == id) {
                    let (_, text) = reasoning_buffers.remove(index);
                    result.content.push(GeneratedPart::Reasoning {
                        text,
                        provider_metadata,
                    });
                }
            }
            ModelStreamPart::ToolInputStart { .. }
            | ModelStreamPart::ToolInputDelta { .. }
            | ModelStreamPart::ToolInputEnd { .. }
            | ModelStreamPart::Source { .. } => {}
            ModelStreamPart::ToolCall {
                tool_call_id,
                tool_name,
                input,
                raw_input,
                provider_executed,
                invalid,
                provider_metadata,
            } => result.content.push(GeneratedPart::ToolCall {
                tool_call_id,
                tool_name,
                input,
                raw_input,
                provider_executed,
                invalid,
                provider_metadata,
            }),
            ModelStreamPart::ToolResult {
                tool_call_id,
                tool_name,
                result: value,
                is_error,
            } => result.content.push(GeneratedPart::ToolResult {
                tool_call_id,
                tool_name,
                result: value,
                is_error,
            }),
            ModelStreamPart::Finish {
                finish_reason,
                usage,
                provider_metadata,
            } => {
                result.finish_reason = Some(finish_reason);
                result.usage = usage;
                result.provider_metadata = provider_metadata;
            }
            ModelStreamPart::Error { message, .. } => return Err(ModelError::Other(message)),
        }
    }
    // Flush unterminated buffers so a provider that omits `*-end` parts still yields content.
    for (id, text) in text_buffers {
        collect_text(&mut result.content, text, text_metadata.remove(&id));
    }
    for (_, text) in reasoning_buffers {
        result.content.push(GeneratedPart::Reasoning {
            text,
            provider_metadata: None,
        });
    }
    if result.finish_reason.is_none() {
        result.finish_reason = Some(FinishReason::Unknown);
    }
    Ok(result)
}

fn append_delta(buffers: &mut Vec<(String, String)>, id: &str, delta: &str) {
    match buffers.iter_mut().find(|(i, _)| i == id) {
        Some((_, text)) => text.push_str(delta),
        None => buffers.push((id.to_string(), delta.to_string())),
    }
}

fn collect_text(
    content: &mut Vec<GeneratedPart>,
    text: String,
    provider_metadata: Option<adam_protocol::JsonObject>,
) {
    // vercel/ai#21254: a compaction attempt may legitimately return no summary.
    if text.is_empty()
        && provider_metadata.as_ref().is_some_and(|metadata| {
            metadata
                .get("anthropic")
                .is_some_and(|value| value["type"] == "compaction")
        })
    {
        return;
    }
    content.push(GeneratedPart::Text {
        text,
        provider_metadata,
    });
}

/// A shared model handle.
pub type SharedModel = Arc<dyn LanguageModel>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_gateway_ids() {
        assert_eq!(
            format_gateway_id("anthropic.messages", "claude-opus-4-7"),
            "anthropic/claude-opus-4.7"
        );
        assert_eq!(
            format_gateway_id("anthropic", "claude-sonnet-4-5-20250929"),
            "anthropic/claude-sonnet-4-5-20250929"
        );
        assert_eq!(
            format_gateway_id("openai.responses", "gpt-5.6"),
            "openai/gpt-5.6"
        );
        assert_eq!(
            format_gateway_id("anthropic", "claude-sonnet-5"),
            "anthropic/claude-sonnet-5"
        );
    }
}
