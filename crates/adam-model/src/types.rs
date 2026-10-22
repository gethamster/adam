//! Request and stream vocabulary shared by every provider.

use std::collections::BTreeMap;

use adam_definitions::agent::Reasoning;
use adam_definitions::context::CancelToken;
use adam_protocol::{JsonObject, JsonValue, ModelMessage};
use serde::{Deserialize, Serialize};

/// A system instruction block (the AI SDK `SystemModelMessage`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemMessage {
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_options: Option<JsonObject>,
}

impl SystemMessage {
    pub fn new(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            provider_options: None,
        }
    }
}

/// One tool advertised to the model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ToolSpec {
    /// A tool executed by the harness.
    Function {
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        /// JSON Schema of the input.
        input_schema: JsonObject,
        /// Provider-side strict schema validation, when supported.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        strict: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_options: Option<JsonObject>,
    },
    /// A provider-executed tool (web search, code execution); `id` is the provider's tool id
    /// such as `anthropic.web_search_20250305` or `openai.web_search`.
    Provider {
        name: String,
        id: String,
        #[serde(default)]
        args: JsonObject,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_options: Option<JsonObject>,
    },
}

impl ToolSpec {
    pub fn function(
        name: impl Into<String>,
        description: Option<String>,
        input_schema: JsonObject,
    ) -> Self {
        ToolSpec::Function {
            name: name.into(),
            description,
            input_schema,
            strict: None,
            provider_options: None,
        }
    }
    pub fn name(&self) -> &str {
        match self {
            ToolSpec::Function { name, .. } | ToolSpec::Provider { name, .. } => name,
        }
    }
    /// The advertised JSON Schema of the input, when this is a harness-executed function tool.
    /// Provider-executed tools have no adam-owned schema to validate against.
    pub fn input_schema(&self) -> Option<&JsonObject> {
        match self {
            ToolSpec::Function { input_schema, .. } => Some(input_schema),
            ToolSpec::Provider { .. } => None,
        }
    }
    pub fn provider_options(&self) -> Option<&JsonObject> {
        match self {
            ToolSpec::Function {
                provider_options, ..
            }
            | ToolSpec::Provider {
                provider_options, ..
            } => provider_options.as_ref(),
        }
    }
    pub fn provider_options_mut(&mut self) -> &mut Option<JsonObject> {
        match self {
            ToolSpec::Function {
                provider_options, ..
            }
            | ToolSpec::Provider {
                provider_options, ..
            } => provider_options,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ToolChoice {
    Auto,
    None,
    Required,
    Tool {
        #[serde(rename = "toolName")]
        tool_name: String,
    },
}

/// Structured output request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ResponseFormat {
    Text,
    Json {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema: Option<JsonObject>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
}

/// One model call.
#[derive(Clone, Default)]
pub struct ModelRequest {
    pub system: Vec<SystemMessage>,
    pub messages: Vec<ModelMessage>,
    pub tools: Vec<ToolSpec>,
    pub tool_choice: Option<ToolChoice>,
    pub max_output_tokens: Option<u64>,
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub top_k: Option<u64>,
    pub frequency_penalty: Option<f64>,
    pub presence_penalty: Option<f64>,
    pub stop_sequences: Option<Vec<String>>,
    pub seed: Option<i64>,
    pub reasoning: Option<Reasoning>,
    /// Provider options keyed by provider namespace (`anthropic`, `openai`, `gateway`, ...).
    pub provider_options: Option<JsonObject>,
    pub headers: BTreeMap<String, String>,
    pub response_format: Option<ResponseFormat>,
    pub abort: Option<CancelToken>,
}

impl std::fmt::Debug for ModelRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelRequest")
            .field("system", &self.system.len())
            .field("messages", &self.messages.len())
            .field(
                "tools",
                &self.tools.iter().map(ToolSpec::name).collect::<Vec<_>>(),
            )
            .field("reasoning", &self.reasoning)
            .finish()
    }
}

impl ModelRequest {
    pub fn new(messages: Vec<ModelMessage>) -> Self {
        Self {
            messages,
            ..Default::default()
        }
    }
    /// Provider-namespaced options: `provider_options["anthropic"]`.
    pub fn provider_namespace(&self, namespace: &str) -> Option<&JsonObject> {
        self.provider_options
            .as_ref()
            .and_then(|options| options.get(namespace))
            .and_then(JsonValue::as_object)
    }
    pub fn is_aborted(&self) -> bool {
        self.abort.as_ref().is_some_and(CancelToken::is_cancelled)
    }
}

/// Why the model stopped generating (the AI SDK unified finish reason).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FinishReason {
    Stop,
    Length,
    ContentFilter,
    ToolCalls,
    Error,
    Other,
    #[default]
    Unknown,
}

impl FinishReason {
    pub fn as_str(self) -> &'static str {
        match self {
            FinishReason::Stop => "stop",
            FinishReason::Length => "length",
            FinishReason::ContentFilter => "content-filter",
            FinishReason::ToolCalls => "tool-calls",
            FinishReason::Error => "error",
            FinishReason::Other => "other",
            FinishReason::Unknown => "unknown",
        }
    }
}

/// Provider-reported usage of one model call.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelUsage {
    /// Prompt tokens that were neither read from nor written to the cache.
    pub input_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    /// Reasoning tokens included in `output_tokens` when the provider reports them.
    pub reasoning_tokens: u64,
}

impl ModelUsage {
    /// Total prompt tokens, cached or not.
    pub fn total_input_tokens(&self) -> u64 {
        self.input_tokens + self.cache_read_tokens + self.cache_write_tokens
    }
}

/// Response identity reported by the provider.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResponseMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// A stream part emitted by [`crate::LanguageModel::stream`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ModelStreamPart {
    /// Observational or replay content in a provider-owned namespace, never a usage receipt.
    Custom {
        kind: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    StreamStart {
        #[serde(default)]
        warnings: Vec<String>,
    },
    ResponseMetadata(ResponseMetadata),
    TextStart {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    TextDelta {
        id: String,
        delta: String,
    },
    TextEnd {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    ReasoningStart {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    ReasoningDelta {
        id: String,
        delta: String,
    },
    ReasoningEnd {
        id: String,
        /// Provider-specific continuation data (Anthropic signatures, OpenAI encrypted reasoning).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    ToolInputStart {
        id: String,
        tool_name: String,
        #[serde(default)]
        provider_executed: bool,
    },
    ToolInputDelta {
        id: String,
        delta: String,
    },
    ToolInputEnd {
        id: String,
    },
    /// A complete tool call. `input` is the parsed JSON; when the provider produced text that is
    /// not valid JSON, `invalid` carries the parse error and `input` is `null`.
    ToolCall {
        tool_call_id: String,
        tool_name: String,
        input: JsonValue,
        raw_input: String,
        #[serde(default)]
        provider_executed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        invalid: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    /// The result of a provider-executed tool.
    ToolResult {
        tool_call_id: String,
        tool_name: String,
        result: JsonValue,
        #[serde(default)]
        is_error: bool,
    },
    Source {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
    },
    Finish {
        finish_reason: FinishReason,
        usage: ModelUsage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    /// A recoverable mid-stream error reported by the provider. `error_type` keeps the
    /// provider's error discriminator (`overloaded_error`) so the harness can classify it the way
    /// eve classifies the AI SDK's `{ type: "error", error }` stream part.
    Error {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_type: Option<String>,
    },
}

/// A fully collected model response (`generate`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerateResult {
    pub content: Vec<GeneratedPart>,
    pub finish_reason: Option<FinishReason>,
    pub usage: ModelUsage,
    pub response: ResponseMetadata,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_metadata: Option<JsonObject>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

impl GenerateResult {
    /// Concatenated assistant text.
    pub fn text(&self) -> String {
        self.content
            .iter()
            .filter_map(|part| match part {
                GeneratedPart::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }
    pub fn tool_calls(&self) -> impl Iterator<Item = &GeneratedPart> {
        self.content
            .iter()
            .filter(|part| matches!(part, GeneratedPart::ToolCall { .. }))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum GeneratedPart {
    /// Observational or replay content in a provider-owned namespace, never a usage receipt.
    Custom {
        kind: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    Text {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    Reasoning {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    ToolCall {
        tool_call_id: String,
        tool_name: String,
        input: JsonValue,
        raw_input: String,
        #[serde(default)]
        provider_executed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        invalid: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_metadata: Option<JsonObject>,
    },
    ToolResult {
        tool_call_id: String,
        tool_name: String,
        result: JsonValue,
        #[serde(default)]
        is_error: bool,
    },
}
