//! DeepSeek's reasoning protocol, including legacy and Azure distinctions.
use std::sync::LazyLock;

use adam_definitions::{BoxFuture, agent::Reasoning};
use adam_protocol::{JsonObject, JsonValue};
use regex::Regex;
use serde_json::json;

use super::OpenAiChatModel;
use crate::model_auth::transport::ModelAuth;
use crate::{
    GenerateResult, LanguageModel, ModelError, ModelRequest, ModelResult, ModelStream,
    ModelStreamPart, ModelUsage,
};

pub const DEEPSEEK_DEFAULT_BASE_URL: &str = "https://api.deepseek.com";

/// A native DeepSeek Chat client. Strict token budgets remain unsupported.
#[derive(Clone, Debug)]
pub struct DeepSeekModel {
    inner: OpenAiChatModel,
}
impl DeepSeekModel {
    pub fn new(model_id: impl Into<String>, auth: impl Into<ModelAuth>) -> Self {
        Self {
            inner: OpenAiChatModel::new(model_id, auth)
                .with_provider("deepseek.chat", "deepseek")
                .with_base_url(DEEPSEEK_DEFAULT_BASE_URL),
        }
    }
    /// An Azure-hosted deployment at an explicit Chat API root (before `/chat/completions`).
    /// Uses API-key authentication; resource URL discovery and Entra bearer auth are not implemented.
    pub fn azure(
        model_id: impl Into<String>,
        auth: impl Into<ModelAuth>,
        base_url: impl Into<String>,
    ) -> Self {
        Self {
            inner: OpenAiChatModel::new(model_id, auth)
                .with_provider("azure.deepseek", "azure")
                .with_base_url(base_url),
        }
    }
    pub fn with_base_url(self, base_url: impl Into<String>) -> Self {
        Self {
            inner: self.inner.with_base_url(base_url),
        }
    }
    pub fn with_header(self, name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            inner: self.inner.with_header(name, value),
        }
    }
    pub fn base_url(&self) -> &str {
        self.inner.base_url()
    }
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        self.inner.build_body(request)
    }
    pub fn generate_nonstream(
        &self,
        request: ModelRequest,
    ) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        self.inner.generate_nonstream(request)
    }
}
impl LanguageModel for DeepSeekModel {
    fn provider(&self) -> &str {
        self.inner.provider()
    }
    fn model_id(&self) -> &str {
        self.inner.model_id()
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        self.inner.stream(request)
    }
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        self.inner.generate(request)
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        self.inner.verified_terminal_usage(part)
    }
}

pub(super) fn is_provider(provider: &str) -> bool {
    matches!(provider, "deepseek.chat" | "azure.deepseek")
}

/// The source lookahead accepts a delimiter after the legacy name/version prefix.
/// Optional minor digits do not change that decision because `.` is itself a delimiter.
pub(super) fn current_reasoning_protocol(model_id: &str) -> bool {
    static LEGACY: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(^|[/.])deepseek-(chat|reasoner|v[1-3])").unwrap());
    !LEGACY.find_iter(model_id).any(|m| {
        model_id[m.end()..]
            .chars()
            .next()
            .is_none_or(|c| matches!(c, '-' | '/' | ':' | '.'))
    })
}

pub(super) fn normalize_body(
    body: &mut JsonObject,
    provider: &str,
    model_id: &str,
    request: &ModelRequest,
) -> ModelResult<Vec<String>> {
    let mut warnings = Vec::new();
    let raw_thinking = body.remove("thinking");
    let explicit = match raw_thinking.as_ref() {
        None => None,
        Some(JsonValue::Object(value)) => match value.get("type").and_then(JsonValue::as_str) {
            Some(value @ ("enabled" | "disabled" | "adaptive")) => Some(value),
            _ => {
                return Err(ModelError::config(
                    "DeepSeek thinking.type must be enabled, disabled, or adaptive.",
                ));
            }
        },
        Some(_) => return Err(ModelError::config("DeepSeek thinking must be an object.")),
    };
    if explicit == Some("adaptive") {
        warnings.push("DeepSeek thinking.type adaptive maps to enabled.".into());
    }
    let supports_thinking = provider != "azure.deepseek";
    let thinking = if !supports_thinking {
        None
    } else {
        explicit
            .map(|value| {
                if value == "adaptive" {
                    "enabled"
                } else {
                    value
                }
            })
            .or(match request.reasoning {
                None | Some(Reasoning::ProviderDefault) => None,
                Some(Reasoning::None) => Some("disabled"),
                Some(_) => Some("enabled"),
            })
    };
    if let Some(thinking) = thinking {
        body.insert("thinking".into(), json!({"type":thinking}));
    }
    let enabled = supports_thinking
        && thinking != Some("disabled")
        && (thinking.is_some()
            || model_id == "deepseek-reasoner"
            || current_reasoning_protocol(model_id));
    if enabled {
        for key in ["temperature", "top_p"] {
            if body.remove(key).is_some() {
                warnings.push(format!(
                    "DeepSeek {key} is ignored when thinking is enabled."
                ));
            }
        }
    }
    let camel = body.remove("reasoningEffort");
    let snake = body.remove("reasoning_effort");
    let authored = request.provider_namespace(if supports_thinking {
        "deepseek"
    } else {
        "azure"
    });
    let authored_snake = authored.is_some_and(|options| options.contains_key("reasoning_effort"));
    if camel.is_some() && authored_snake && snake.is_some() && camel != snake {
        return Err(ModelError::config(
            "Conflicting DeepSeek reasoning effort options.",
        ));
    }
    let has_authored = authored
        .is_some_and(|o| o.contains_key("reasoningEffort") || o.contains_key("reasoning_effort"));
    let effort = if has_authored {
        let value = camel
            .or(snake)
            .and_then(|value| value.as_str().map(str::to_owned))
            .ok_or_else(|| {
                ModelError::config(
                    "DeepSeek reasoning effort must be low, medium, high, xhigh, or max.",
                )
            })?;
        let mapped = match value.as_str() {
            "low" => "low",
            "medium" => "high",
            "high" => "high",
            "xhigh" | "max" => "max",
            _ => {
                return Err(ModelError::config(
                    "DeepSeek reasoning effort must be low, medium, high, xhigh, or max.",
                ));
            }
        };
        if mapped != value {
            warnings.push(format!(
                "DeepSeek reasoningEffort {value} maps to {mapped}."
            ));
        }
        Some(mapped)
    } else {
        let mapped = match request.reasoning {
            None | Some(Reasoning::ProviderDefault | Reasoning::None) => None,
            Some(Reasoning::Minimal | Reasoning::Low) => Some("low"),
            Some(Reasoning::Medium | Reasoning::High) => Some("high"),
            Some(Reasoning::Xhigh | Reasoning::Max) => Some("max"),
        };
        if let (Some(reasoning), Some(mapped)) = (request.reasoning, mapped)
            && reasoning.as_str() != mapped
        {
            warnings.push(format!(
                "DeepSeek reasoning {} maps to {mapped}.",
                reasoning.as_str()
            ));
        }
        mapped
    };
    if thinking != Some("disabled")
        && let Some(effort) = effort
    {
        body.insert("reasoning_effort".into(), json!(effort));
    }
    if let Some(max) = body.remove("max_completion_tokens") {
        body.entry("max_tokens").or_insert(max);
    }
    Ok(warnings)
}
