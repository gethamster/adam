//! Groq Chat identity and request-scoped structured-output tool fallback.
use adam_definitions::{BoxFuture, agent::Reasoning};
use adam_protocol::{JsonObject, JsonValue};
use futures::StreamExt;
use serde_json::json;

use super::OpenAiChatModel;
use crate::model_auth::transport::ModelAuth;
use crate::{
    GenerateResult, LanguageModel, ModelError, ModelRequest, ModelResult, ModelStream,
    ModelStreamPart, ModelUsage, ResponseFormat, ToolChoice, ToolSpec,
};

pub const GROQ_DEFAULT_BASE_URL: &str = "https://api.groq.com/openai/v1";

/// Native Groq Chat client; exact input counting and strict token budgets are unsupported.
#[derive(Clone, Debug)]
pub struct GroqModel {
    inner: OpenAiChatModel,
}
struct Prepared {
    body: JsonObject,
    warnings: Vec<String>,
    json_tool: Option<String>,
}
impl GroqModel {
    pub fn new(model_id: impl Into<String>, auth: impl Into<ModelAuth>) -> Self {
        Self {
            inner: OpenAiChatModel::new(model_id, auth)
                .with_provider("groq.chat", "groq")
                .with_base_url(GROQ_DEFAULT_BASE_URL),
        }
    }
    pub fn with_base_url(self, url: impl Into<String>) -> Self {
        Self {
            inner: self.inner.with_base_url(url),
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
        Ok(self.prepare(request)?.body)
    }
    fn prepare(&self, request: &ModelRequest) -> ModelResult<Prepared> {
        let mut prepared = request.clone();
        // Provider options are validated/projected below; they cannot replace model/messages/tools.
        prepared.provider_options = None;
        let mut warnings = Vec::new();
        prepared.tools.retain(|tool| {
            if let ToolSpec::Provider { id, .. } = tool {
                warnings.push(format!(
                    "Groq provider tool {id} is not implemented by this native adapter."
                ));
                false
            } else {
                true
            }
        });
        let json_tool = match &request.response_format {
            Some(ResponseFormat::Json {
                schema: Some(schema),
                description,
                ..
            }) if request
                .tools
                .iter()
                .any(|tool| matches!(tool, ToolSpec::Function { .. })) =>
            {
                let mut name = "json".to_string();
                let mut suffix = 0;
                while request.tools.iter().any(|tool| tool.name() == name) {
                    suffix += 1;
                    name = format!("json_{suffix}");
                }
                prepared.tools.push(ToolSpec::function(
                    &name,
                    Some(
                        description
                            .clone()
                            .unwrap_or_else(|| "Respond with a JSON object.".into()),
                    ),
                    schema.clone(),
                ));
                prepared.response_format = None;
                prepared.tool_choice = Some(match &request.tool_choice {
                    Some(ToolChoice::Tool { tool_name }) => ToolChoice::Tool {
                        tool_name: tool_name.clone(),
                    },
                    Some(ToolChoice::None) => ToolChoice::Tool {
                        tool_name: name.clone(),
                    },
                    _ => ToolChoice::Required,
                });
                Some(name)
            }
            _ => None,
        };
        let mut body = self.inner.build_body(&prepared)?;
        body.remove("stream_options");
        body.remove("max_completion_tokens");
        if let Some(max) = request.max_output_tokens {
            body.insert("max_tokens".into(), json!(max));
        }
        let options = request.provider_namespace("groq");
        let boolean = |name: &str, default| -> ModelResult<bool> {
            match options.and_then(|o| o.get(name)).filter(|v| !v.is_null()) {
                None => Ok(default),
                Some(JsonValue::Bool(value)) => Ok(*value),
                _ => Err(ModelError::config(format!(
                    "Groq {name} must be a boolean."
                ))),
            }
        };
        let structured = boolean("structuredOutputs", true)?;
        let strict = boolean("strictJsonSchema", true)?;
        let parallel = options
            .and_then(|o| o.get("parallelToolCalls"))
            .filter(|v| !v.is_null())
            .map(|_| boolean("parallelToolCalls", true))
            .transpose()?;
        if json_tool.is_some() {
            body.insert("parallel_tool_calls".into(), json!(false));
        } else {
            if let Some(parallel) = parallel {
                body.insert("parallel_tool_calls".into(), json!(parallel));
            }
            if let Some(format) = body.get_mut("response_format")
                && format["type"] == "json_schema"
            {
                if structured {
                    format["json_schema"]["strict"] = json!(strict);
                } else {
                    *format = json!({"type":"json_object"});
                    warnings.push(
                        "Groq JSON schema requires structuredOutputs; using JSON object output."
                            .into(),
                    );
                }
            }
        }
        for (name, wire, allowed) in [
            (
                "reasoningFormat",
                "reasoning_format",
                &["parsed", "raw", "hidden"][..],
            ),
            (
                "reasoningEffort",
                "reasoning_effort",
                &["none", "default", "low", "medium", "high"][..],
            ),
            (
                "serviceTier",
                "service_tier",
                &["on_demand", "performance", "flex", "auto"][..],
            ),
            ("user", "user", &[][..]),
        ] {
            if let Some(value) = options.and_then(|o| o.get(name)).filter(|v| !v.is_null()) {
                let text = value
                    .as_str()
                    .filter(|text| allowed.is_empty() || allowed.contains(text))
                    .ok_or_else(|| ModelError::config(format!("Invalid Groq {name}.")))?;
                body.insert(wire.into(), json!(text));
            }
        }
        if !options.is_some_and(|o| o.get("reasoningEffort").is_some_and(|v| !v.is_null())) {
            body.remove("reasoning_effort");
            let effort = match request.reasoning {
                Some(Reasoning::None) if self.model_id() == "qwen/qwen3.6-27b" => Some("none"),
                Some(Reasoning::None) => {
                    warnings.push("Groq reasoning none is unsupported by this model.".into());
                    None
                }
                Some(Reasoning::Minimal) => {
                    warnings.push("Groq reasoning minimal maps to low.".into());
                    Some("low")
                }
                Some(Reasoning::Low) => Some("low"),
                Some(Reasoning::Medium) => Some("medium"),
                Some(Reasoning::High) => Some("high"),
                Some(Reasoning::Xhigh) => {
                    warnings.push("Groq reasoning xhigh maps to high.".into());
                    Some("high")
                }
                Some(Reasoning::Max) => {
                    warnings.push("Groq reasoning max is unsupported by this model.".into());
                    None
                }
                _ => None,
            };
            if let Some(effort) = effort {
                body.insert("reasoning_effort".into(), json!(effort));
            }
        }
        Ok(Prepared {
            body,
            warnings,
            json_tool,
        })
    }
    pub fn generate_nonstream(
        &self,
        request: ModelRequest,
    ) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let Prepared {
                mut body,
                warnings,
                json_tool,
            } = self.prepare(&request)?;
            body.insert("stream".into(), json!(false));
            let response = self
                .inner
                .send_body(&request, &body, "application/json")
                .await?;
            let value =
                super::json_completion::read(self.provider(), response, request.abort.as_ref())
                    .await?;
            if value["choices"].as_array().is_some_and(Vec::is_empty) {
                return Err(ModelError::Parse {
                    provider: self.provider().into(),
                    message: "Response did not contain any choices.".into(),
                });
            }
            let event = super::chat_completion::completion_chunk(self.provider(), value)?;
            let events = futures::stream::iter([
                Ok(crate::sse::SseEvent {
                    data: event.to_string(),
                    ..Default::default()
                }),
                Ok(crate::sse::SseEvent {
                    data: "[DONE]".into(),
                    ..Default::default()
                }),
            ]);
            let stream = super::openai_chat::parse_chat_stream(
                self.provider(),
                events,
                request.abort.clone(),
            );
            crate::model::collect_stream(super::groq_json::convert(
                stream,
                json_tool,
                warnings,
                request.abort,
            ))
            .await
        })
    }
}
impl LanguageModel for GroqModel {
    fn provider(&self) -> &str {
        self.inner.provider()
    }
    fn model_id(&self) -> &str {
        self.inner.model_id()
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        self.inner.verified_terminal_usage(part)
    }
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<GenerateResult>> {
        if request
            .provider_namespace("groq")
            .and_then(|o| o.get("stream"))
            == Some(&json!(false))
        {
            self.generate_nonstream(request)
        } else {
            Box::pin(async move { crate::model::collect_stream(self.stream(request).await?).await })
        }
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let Prepared {
                mut body,
                warnings,
                json_tool,
            } = self.prepare(&request)?;
            body.insert("stream".into(), json!(true));
            let response = self
                .inner
                .send_body(&request, &body, "text/event-stream")
                .await?;
            let events =
                crate::sse::sse_events(crate::http::body_stream(self.provider(), response)).map(
                    |event| {
                        let mut event = event?;
                        if let Ok(mut value) = serde_json::from_str::<JsonValue>(&event.data) {
                            // Groq's native usage receipt is nested; the common parser validates counters.
                            if let Some(usage) = value["x_groq"]
                                .get("usage")
                                .filter(|u| !u.is_null())
                                .cloned()
                            {
                                value["usage"] = usage;
                            } else if let Some(object) = value.as_object_mut() {
                                object.remove("usage");
                            }
                            event.data = value.to_string();
                        }
                        Ok(event)
                    },
                );
            let stream = super::openai_chat::parse_chat_stream(
                self.provider(),
                events,
                request.abort.clone(),
            );
            Ok(super::groq_json::convert(
                stream,
                json_tool,
                warnings,
                request.abort,
            ))
        })
    }
}
