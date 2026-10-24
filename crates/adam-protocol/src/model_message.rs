//! Model message history (the AI SDK `ModelMessage` shape that eve persists in the durable session).

use serde::{Deserialize, Serialize};

use crate::json::{JsonObject, JsonValue};
use crate::user_content::{FileData, UserContentPart};

/// One message in the model-facing history.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "lowercase")]
pub enum ModelMessage {
    System {
        content: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    User {
        content: UserMessageContent,
        /// Semantic classification of the message (`UserMessageKind`); framework history requires
        /// it, wire clients may omit it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<UserMessageKind>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<JsonObject>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    Assistant {
        content: AssistantMessageContent,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    Tool {
        content: Vec<ToolContentPart>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
}

impl ModelMessage {
    pub fn system(content: impl Into<String>) -> Self {
        ModelMessage::System {
            content: content.into(),
            provider_options: None,
        }
    }
    pub fn user_text(content: impl Into<String>) -> Self {
        ModelMessage::User {
            content: UserMessageContent::Text(content.into()),
            kind: Some(UserMessageKind::User),
            metadata: None,
            provider_options: None,
        }
    }
    /// Builds a classified user-role message (`createUserMessage`).
    pub fn user_with_kind(
        kind: UserMessageKind,
        content: UserMessageContent,
        metadata: Option<JsonObject>,
    ) -> Self {
        ModelMessage::User {
            content,
            kind: Some(kind),
            metadata,
            provider_options: None,
        }
    }
    /// Builds a framework-authored user-role message (`createFrameworkUserMessage`).
    pub fn framework_user(kind: UserMessageKind, content: impl Into<UserMessageContent>) -> Self {
        Self::user_with_kind(kind, content.into(), None)
    }
    /// The classification of a user-role message, if any.
    pub fn user_kind(&self) -> Option<UserMessageKind> {
        match self {
            ModelMessage::User { kind, .. } => *kind,
            _ => None,
        }
    }
    /// True when a user-role message was authored by the framework.
    pub fn is_framework_user_message(&self) -> bool {
        matches!(self.user_kind(), Some(kind) if kind != UserMessageKind::User)
    }
    pub fn assistant_text(content: impl Into<String>) -> Self {
        ModelMessage::Assistant {
            content: AssistantMessageContent::Text(content.into()),
            provider_options: None,
        }
    }
    pub fn role(&self) -> &'static str {
        match self {
            ModelMessage::System { .. } => "system",
            ModelMessage::User { .. } => "user",
            ModelMessage::Assistant { .. } => "assistant",
            ModelMessage::Tool { .. } => "tool",
        }
    }
}

/// Semantic classification for every user-role message in model history
/// (`harness/messages.ts` `UserMessageKind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum UserMessageKind {
    #[serde(rename = "user")]
    User,
    #[serde(rename = "context.instruction")]
    ContextInstruction,
    #[serde(rename = "context.state")]
    ContextState,
    #[serde(rename = "context.compaction")]
    ContextCompaction,
    #[serde(rename = "memory.load")]
    MemoryLoad,
    #[serde(rename = "execution.background_task")]
    ExecutionBackgroundTask,
    #[serde(rename = "execution.continuation")]
    ExecutionContinuation,
    #[serde(rename = "execution.retry")]
    ExecutionRetry,
}

impl UserMessageKind {
    /// True for every framework-authored kind.
    pub fn is_framework(self) -> bool {
        self != UserMessageKind::User
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UserMessageContent {
    Text(String),
    Parts(Vec<UserContentPart>),
}

impl From<String> for UserMessageContent {
    fn from(value: String) -> Self {
        UserMessageContent::Text(value)
    }
}
impl From<&str> for UserMessageContent {
    fn from(value: &str) -> Self {
        UserMessageContent::Text(value.to_string())
    }
}
impl From<crate::UserContent> for UserMessageContent {
    fn from(value: crate::UserContent) -> Self {
        match value {
            crate::UserContent::Text(text) => UserMessageContent::Text(text),
            crate::UserContent::Parts(parts) => UserMessageContent::Parts(parts),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AssistantMessageContent {
    Text(String),
    Parts(Vec<AssistantContentPart>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum AssistantContentPart {
    /// Opaque provider content retained in history; adapters project only known kinds.
    Custom {
        kind: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    Text {
        text: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    File {
        data: FileData,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    Reasoning {
        text: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    ToolCall {
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        input: JsonValue,
        #[serde(
            rename = "providerExecuted",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_executed: Option<bool>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    ToolResult {
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        output: ToolResultOutput,
        #[serde(
            rename = "providerExecuted",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_executed: Option<bool>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    /// A human approval gate recorded for one tool call (the AI SDK `tool-approval-request`
    /// part). Never sent to a provider; `is_automatic` marks a policy decision recorded as a
    /// request/response pair for history only.
    ToolApprovalRequest {
        #[serde(rename = "approvalId")]
        approval_id: String,
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(
            rename = "isAutomatic",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        is_automatic: Option<bool>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ToolContentPart {
    ToolResult {
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        output: ToolResultOutput,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    ToolApprovalResponse {
        #[serde(rename = "approvalId")]
        approval_id: String,
        approved: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// Model-facing tool result output (AI SDK `ToolResultOutput`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ToolResultOutput {
    Text {
        value: String,
    },
    Json {
        value: JsonValue,
    },
    ErrorText {
        value: String,
    },
    ErrorJson {
        value: JsonValue,
    },
    ExecutionDenied {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Content {
        value: Vec<ToolResultContentPart>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ToolResultContentPart {
    /// A file with an explicit payload source, including provider-owned references.
    File {
        data: FileData,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    Text {
        text: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    Media {
        data: String,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    FileData {
        data: String,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn messages_round_trip() {
        let history = vec![
            ModelMessage::system("be nice"),
            ModelMessage::user_text("hi"),
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![
                    AssistantContentPart::Reasoning {
                        text: "think".into(),
                        provider_options: None,
                    },
                    AssistantContentPart::ToolCall {
                        tool_call_id: "c1".into(),
                        tool_name: "bash".into(),
                        input: json!({"cmd": "ls"}),
                        provider_executed: None,
                        provider_options: None,
                    },
                ]),
                provider_options: None,
            },
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: "c1".into(),
                    tool_name: "bash".into(),
                    output: ToolResultOutput::Text { value: "ok".into() },
                    provider_options: None,
                }],
                provider_options: None,
            },
        ];
        let value = serde_json::to_value(&history).unwrap();
        assert_eq!(value[2]["content"][1]["type"], "tool-call");
        assert_eq!(
            value[3]["content"][0]["output"],
            json!({"type": "text", "value": "ok"})
        );
        let back: Vec<ModelMessage> = serde_json::from_value(value).unwrap();
        assert_eq!(back, history);
    }
}
