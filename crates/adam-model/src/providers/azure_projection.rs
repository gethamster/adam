//! Endpoint-specific namespace copies; authored history and existing OpenAI adapters stay intact.
use super::azure::AzureApi;
use crate::{
    GenerateResult, GeneratedPart, ModelError, ModelRequest, ModelResult, ModelStreamPart,
};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    ToolContentPart, UserContentPart, UserMessageContent,
};

fn namespace<'a>(
    options: Option<&'a JsonObject>,
    name: &str,
) -> ModelResult<Option<&'a JsonObject>> {
    match options
        .and_then(|options| options.get(name))
        .filter(|value| !value.is_null())
    {
        None => Ok(None),
        Some(JsonValue::Object(value)) => Ok(Some(value)),
        _ => Err(ModelError::config(
            "Invalid Azure/OpenAI provider-options namespace.",
        )),
    }
}
fn selected(options: Option<&JsonObject>, fallback: bool) -> ModelResult<JsonObject> {
    match namespace(options, "azure")? {
        Some(value) => Ok(value.clone()),
        None if fallback => Ok(namespace(options, "openai")?.cloned().unwrap_or_default()),
        None => Ok(JsonObject::new()),
    }
}
pub(super) fn options(request: &ModelRequest, api: AzureApi) -> ModelResult<JsonObject> {
    let options = request.provider_options.as_ref();
    let mut value = match api {
        AzureApi::Responses => selected(options, true)?,
        AzureApi::Chat => namespace(options, "openai")?.cloned().unwrap_or_default(),
        AzureApi::Completion => {
            let openai = namespace(options, "openai")?.cloned().unwrap_or_default();
            let azure = namespace(options, "azure")?.cloned().unwrap_or_default();
            super::azure_completion::validate_options(&openai)?;
            super::azure_completion::validate_options(&azure)?;
            let mut value = openai;
            value.extend(azure);
            value
        }
    };
    if api == AzureApi::Chat
        && ["strictJsonSchema", "textVerbosity"]
            .iter()
            .any(|key| value.get(*key).is_some_and(JsonValue::is_null))
    {
        return Err(ModelError::config(
            "Azure Chat optional schema controls do not accept null.",
        ));
    }
    if api == AzureApi::Responses {
        if ["reasoningContext", "includeWebSearchSources"]
            .iter()
            .any(|key| value.get(*key).is_some_and(JsonValue::is_null))
        {
            return Err(ModelError::config(
                "Azure Responses optional controls do not accept null.",
            ));
        }
        // These source controls require separate native foundations. Reject them
        // explicitly rather than forwarding internal SDK keys as service JSON.
        if value.contains_key("allowedTools") {
            return Err(ModelError::config(
                "Azure Responses allowedTools is not supported.",
            ));
        }
        if value.contains_key("passThroughUnsupportedFiles") {
            return Err(ModelError::config(
                "Azure Responses passThroughUnsupportedFiles is not supported.",
            ));
        }
    }
    for key in [
        "deploymentId",
        "modelId",
        "resourceName",
        "baseURL",
        "baseUrl",
        "apiVersion",
        "useDeploymentBasedUrls",
        "headers",
        "tokenEnv",
    ] {
        value.remove(key);
    }
    const COMMON: &[&str] = &["stream", "logprobs", "user"];
    const CHAT: &[&str] = &[
        "logitBias",
        "parallelToolCalls",
        "reasoningEffort",
        "maxCompletionTokens",
        "store",
        "metadata",
        "prediction",
        "serviceTier",
        "strictJsonSchema",
        "textVerbosity",
        "promptCacheKey",
        "promptCacheOptions",
        "promptCacheRetention",
        "safetyIdentifier",
        "systemMessageMode",
        "forceReasoning",
        "reasoningSummary",
    ];
    const RESPONSES: &[&str] = &[
        "conversation",
        "include",
        "includeWebSearchSources",
        "instructions",
        "maxToolCalls",
        "metadata",
        "parallelToolCalls",
        "previousResponseId",
        "promptCacheKey",
        "promptCacheOptions",
        "promptCacheRetention",
        "reasoningEffort",
        "reasoningEffortUpdate",
        "reasoningMode",
        "reasoningContext",
        "reasoningSummary",
        "safetyIdentifier",
        "serviceTier",
        "store",
        "passThroughUnsupportedFiles",
        "strictJsonSchema",
        "textVerbosity",
        "truncation",
        "systemMessageMode",
        "forceReasoning",
        "contextManagement",
        "compactionTrigger",
        "allowedTools",
    ];
    let endpoint = match api {
        AzureApi::Responses => RESPONSES,
        AzureApi::Chat => CHAT,
        AzureApi::Completion => &["echo", "logitBias", "suffix"][..],
    };
    value.retain(|key, _| COMMON.contains(&key.as_str()) || endpoint.contains(&key.as_str()));
    if value.get("stream").is_some_and(|value| !value.is_boolean()) {
        return Err(ModelError::config("Azure stream option must be a boolean."));
    }
    for (authored, wire) in [
        ("logitBias", "logit_bias"),
        ("parallelToolCalls", "parallel_tool_calls"),
        ("maxCompletionTokens", "max_completion_tokens"),
        ("maxToolCalls", "max_tool_calls"),
        ("promptCacheKey", "prompt_cache_key"),
        ("promptCacheOptions", "prompt_cache_options"),
        ("promptCacheRetention", "prompt_cache_retention"),
        ("safetyIdentifier", "safety_identifier"),
    ] {
        // Completion validates and projects its own logitBias option.
        if api == AzureApi::Completion {
            break;
        }
        if let Some(option) = value.remove(authored) {
            value.insert(wire.into(), option);
        }
    }
    Ok(value)
}
/// Consume source-only controls after native projection, retaining explicitly requested includes.
pub(super) fn finish_body(
    body: &mut JsonObject,
    request: &ModelRequest,
    api: AzureApi,
    model_id: &str,
    warnings: &mut Vec<String>,
) -> ModelResult<()> {
    if api == AzureApi::Completion {
        return Ok(());
    }
    let options = request.provider_namespace("openai");
    if let Some(verbosity) = body
        .remove("textVerbosity")
        .filter(|value| !value.is_null())
    {
        if !matches!(verbosity.as_str(), Some("low" | "medium" | "high")) {
            return Err(ModelError::config("Invalid Azure text verbosity."));
        }
        if api == AzureApi::Responses {
            body.entry("text").or_insert_with(|| serde_json::json!({}))["verbosity"] = verbosity;
        } else {
            body.insert("verbosity".into(), verbosity);
        }
    }
    if let Some(context) = body.remove("reasoningContext")
        && !context.is_null()
    {
        if !matches!(
            context.as_str(),
            Some("auto" | "current_turn" | "all_turns")
        ) {
            return Err(ModelError::config("Invalid Azure reasoning context."));
        }
        if super::openai_capabilities::reasoning_enabled(
            model_id,
            &mut options.cloned().unwrap_or_default(),
        )? {
            body.entry("reasoning")
                .or_insert_with(|| serde_json::json!({}))["context"] = context;
        } else {
            warnings.push("reasoningContext is not supported for non-reasoning models.".into());
        }
    }
    {
        let strict = body
            .remove("strictJsonSchema")
            .unwrap_or(JsonValue::Bool(true));
        if !strict.is_boolean() && !strict.is_null() {
            return Err(ModelError::config(
                "Invalid Azure strict JSON schema option.",
            ));
        }
        let strict = strict.as_bool().unwrap_or(true);
        let format = if api == AzureApi::Responses {
            body.get_mut("text").and_then(|text| text.get_mut("format"))
        } else {
            body.get_mut("response_format")
                .and_then(|format| format.get_mut("json_schema"))
        };
        if let Some(format) = format.and_then(JsonValue::as_object_mut)
            && format.contains_key("schema")
        {
            format.insert("strict".into(), JsonValue::Bool(strict));
        }
    }
    if let Some(include_sources) = body.remove("includeWebSearchSources") {
        if !include_sources.is_boolean() && !include_sources.is_null() {
            return Err(ModelError::config(
                "Invalid Azure web search source option.",
            ));
        }
        let explicit = options
            .and_then(|options| options.get("include"))
            .and_then(JsonValue::as_array)
            .is_some_and(|include| {
                include
                    .iter()
                    .any(|value| value == "web_search_call.action.sources")
            });
        if include_sources == JsonValue::Bool(false)
            && !explicit
            && let Some(include) = body.get_mut("include").and_then(JsonValue::as_array_mut)
        {
            include.retain(|value| value != "web_search_call.action.sources");
            if include.is_empty() {
                body.remove("include");
            }
        }
    }
    Ok(())
}
fn replace(options: &mut Option<JsonObject>, fallback: bool) -> ModelResult<()> {
    let chosen = selected(options.as_ref(), fallback)?;
    let mut copy = options.clone().unwrap_or_default();
    copy.remove("openai");
    copy.insert("openai".into(), JsonValue::Object(chosen));
    *options = Some(copy);
    Ok(())
}
pub(super) fn request(request: &ModelRequest, api: AzureApi) -> ModelResult<ModelRequest> {
    let mut projected = request.clone();
    let mut chosen = options(request, api)?;
    if api == AzureApi::Responses {
        chosen.entry("store").or_insert(JsonValue::Bool(true));
    }
    // Standardized settings enter the existing native capability normalizer.
    for (key, value) in [
        ("top_p", request.top_p.map(JsonValue::from)),
        (
            "frequency_penalty",
            request.frequency_penalty.map(JsonValue::from),
        ),
        (
            "presence_penalty",
            request.presence_penalty.map(JsonValue::from),
        ),
        ("seed", request.seed.map(JsonValue::from)),
    ] {
        if let Some(value) = value {
            chosen.entry(key).or_insert(value);
        }
    }
    let mut all = request.provider_options.clone().unwrap_or_default();
    all.insert("openai".into(), JsonValue::Object(chosen));
    projected.provider_options = Some(all);
    if api != AzureApi::Responses {
        return Ok(projected);
    }
    let mut messages = projected
        .system
        .iter()
        .map(|system| ModelMessage::System {
            content: system.content.clone(),
            provider_options: system.provider_options.clone(),
        })
        .collect::<Vec<_>>();
    messages.extend(projected.messages);
    projected.system.clear();
    projected.messages = messages;
    for message in &mut projected.messages {
        match message {
            ModelMessage::System {
                provider_options, ..
            } => replace(provider_options, true)?,
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                provider_options,
            } => {
                replace(provider_options, false)?;
                for part in parts {
                    let options = match part {
                        AssistantContentPart::Custom {
                            provider_options, ..
                        }
                        | AssistantContentPart::Text {
                            provider_options, ..
                        }
                        | AssistantContentPart::File {
                            provider_options, ..
                        }
                        | AssistantContentPart::Reasoning {
                            provider_options, ..
                        }
                        | AssistantContentPart::ToolCall {
                            provider_options, ..
                        }
                        | AssistantContentPart::ToolResult {
                            provider_options, ..
                        } => Some(provider_options),
                        AssistantContentPart::ToolApprovalRequest { .. } => None,
                    };
                    if let Some(options) = options {
                        replace(options, false)?;
                    }
                }
            }
            ModelMessage::User {
                content: UserMessageContent::Parts(parts),
                provider_options,
                ..
            } => {
                replace(provider_options, false)?;
                for part in parts {
                    let options = match part {
                        UserContentPart::Text {
                            provider_options, ..
                        }
                        | UserContentPart::Image {
                            provider_options, ..
                        }
                        | UserContentPart::File {
                            provider_options, ..
                        } => provider_options,
                    };
                    replace(options, false)?;
                }
            }
            ModelMessage::Tool {
                content,
                provider_options,
            } => {
                replace(provider_options, false)?;
                for part in content {
                    if let ToolContentPart::ToolResult {
                        provider_options, ..
                    } = part
                    {
                        replace(provider_options, false)?;
                    }
                }
            }
            ModelMessage::Assistant {
                provider_options, ..
            }
            | ModelMessage::User {
                provider_options, ..
            } => replace(provider_options, false)?,
        }
    }
    Ok(projected)
}
fn metadata(metadata: &mut Option<JsonObject>) {
    if let Some(metadata) = metadata
        && let Some(value) = metadata.remove("openai")
    {
        metadata.insert("azure".into(), value);
    }
}
pub(super) fn response(mut result: GenerateResult) -> GenerateResult {
    metadata(&mut result.provider_metadata);
    for part in &mut result.content {
        match part {
            GeneratedPart::Custom {
                provider_metadata, ..
            }
            | GeneratedPart::Text {
                provider_metadata, ..
            }
            | GeneratedPart::Reasoning {
                provider_metadata, ..
            }
            | GeneratedPart::ToolCall {
                provider_metadata, ..
            } => metadata(provider_metadata),
            GeneratedPart::ToolResult { .. } => {}
        }
    }
    result
}
pub(super) fn part(mut part: ModelStreamPart) -> ModelStreamPart {
    match &mut part {
        ModelStreamPart::Custom {
            provider_metadata, ..
        }
        | ModelStreamPart::TextStart {
            provider_metadata, ..
        }
        | ModelStreamPart::TextEnd {
            provider_metadata, ..
        }
        | ModelStreamPart::ReasoningStart {
            provider_metadata, ..
        }
        | ModelStreamPart::ReasoningEnd {
            provider_metadata, ..
        }
        | ModelStreamPart::ToolCall {
            provider_metadata, ..
        }
        | ModelStreamPart::Finish {
            provider_metadata, ..
        } => metadata(provider_metadata),
        _ => {}
    }
    sanitize_part(part)
}
pub(super) fn sanitize_part(part: ModelStreamPart) -> ModelStreamPart {
    match part {
        ModelStreamPart::Error { .. } => ModelStreamPart::Error {
            message: "Azure stream reported an error.".into(),
            error_type: None,
        },
        part => part,
    }
}
pub(super) fn error(provider: &str, error: ModelError) -> ModelError {
    let retryable = error.is_retryable();
    match error {
        ModelError::ApiCall { status, .. } => ModelError::ApiCall {
            provider: provider.into(),
            status,
            message: format!("Azure request failed with HTTP {status}."),
            body: String::new(),
            data: None,
            retryable: Some(retryable),
        },
        ModelError::Network { .. } => ModelError::Network {
            provider: provider.into(),
            message: "Azure network request failed.".into(),
        },
        ModelError::Parse { .. } => ModelError::Parse {
            provider: provider.into(),
            message: "Invalid Azure response.".into(),
        },
        ModelError::Other(_) => ModelError::Other("Azure model request failed.".into()),
        ModelError::Config(_) => ModelError::Config("Azure request configuration failed.".into()),
        ModelError::Aborted => ModelError::Aborted,
    }
}
