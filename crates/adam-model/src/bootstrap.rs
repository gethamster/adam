//! The framework-owned bootstrap model (`runtime/agent/bootstrap-model.ts`).

use adam_definitions::BoxFuture;
use adam_protocol::ModelMessage;

use crate::error::ModelResult;
use crate::mock::{extract_message_text, is_agents_announcement_text};
use crate::model::{LanguageModel, ModelStream};
use crate::types::{FinishReason, ModelRequest, ModelStreamPart, ModelUsage, ResponseMetadata};
use crate::usage::estimate_token_count;

/// Fixed internal model reference used only by the framework-owned bootstrap runtime path.
pub const BOOTSTRAP_RUNTIME_MODEL_ID: &str = "eve-bootstrap-model";
pub const BOOTSTRAP_MODEL_PROVIDER: &str = "eve-bootstrap";
/// Static system prompt for the bootstrap runtime path.
pub const BOOTSTRAP_RUNTIME_SYSTEM_PROMPT: &str = "You are the eve bootstrap agent. Be concise, stay grounded in the current conversation, and do not assume tools are available unless the runtime provides them.";
const BOOTSTRAP_RESPONSE_TIMESTAMP: &str = "2026-03-16T00:00:00.000Z";

/// Deterministic local model that echoes the last user message.
#[derive(Clone, Debug, Default)]
pub struct BootstrapModel;

/// Text of the last authored user message, skipping `[Agents]` announcements.
pub fn last_user_prompt_text(messages: &[ModelMessage]) -> Option<String> {
    messages.iter().rev().find_map(|message| {
        if !matches!(message, ModelMessage::User { .. }) {
            return None;
        }
        let text = extract_message_text(message).trim().to_string();
        if is_agents_announcement_text(&text) || text.is_empty() {
            return None;
        }
        Some(text)
    })
}

/// Joins all message content in the prompt into a single string.
pub fn prompt_text(request: &ModelRequest) -> String {
    request
        .system
        .iter()
        .map(|system| system.content.clone())
        .chain(request.messages.iter().map(extract_message_text))
        .collect::<Vec<_>>()
        .join(" ")
}

/// The stream parts of a deterministic text reply.
pub fn text_reply_parts(
    text: &str,
    request: &ModelRequest,
    model_id: &str,
    response_id: &str,
) -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::StreamStart { warnings: vec![] },
        ModelStreamPart::ResponseMetadata(ResponseMetadata {
            id: Some(response_id.to_string()),
            model_id: Some(model_id.to_string()),
            timestamp: Some(BOOTSTRAP_RESPONSE_TIMESTAMP.to_string()),
        }),
        ModelStreamPart::TextStart {
            id: "text_0".into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: "text_0".into(),
            delta: text.to_string(),
        },
        ModelStreamPart::TextEnd {
            id: "text_0".into(),
            provider_metadata: None,
        },
        ModelStreamPart::Finish {
            finish_reason: FinishReason::Stop,
            usage: ModelUsage {
                input_tokens: estimate_token_count(&prompt_text(request)),
                output_tokens: estimate_token_count(text),
                ..Default::default()
            },
            provider_metadata: None,
        },
    ]
}

impl LanguageModel for BootstrapModel {
    fn provider(&self) -> &str {
        BOOTSTRAP_MODEL_PROVIDER
    }
    fn model_id(&self) -> &str {
        BOOTSTRAP_RUNTIME_MODEL_ID
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            let last = last_user_prompt_text(&request.messages)
                .unwrap_or_else(|| "Hello from eve".to_string());
            let text = format!("Bootstrap reply: {last}");
            let parts = text_reply_parts(
                &text,
                &request,
                BOOTSTRAP_RUNTIME_MODEL_ID,
                "bootstrap-response",
            );
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::collect_stream;

    #[tokio::test]
    async fn replies_with_last_user_message() {
        let request = ModelRequest::new(vec![
            ModelMessage::user_text("first"),
            ModelMessage::user_text("[Agents]\n- x"),
        ]);
        let result = collect_stream(BootstrapModel.stream(request).await.unwrap())
            .await
            .unwrap();
        assert_eq!(result.text(), "Bootstrap reply: first");
    }
}
