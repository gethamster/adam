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
            provider_options: None,
        }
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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UserMessageContent {
    Text(String),
    Parts(Vec<UserContentPart>),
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
    Text {
        text: String,
    },
    Media {
        data: String,
        #[serde(rename = "mediaType")]
        media_type: String,
    },
    FileData {
        data: String,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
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
