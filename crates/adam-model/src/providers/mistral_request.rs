//! Native Chat projection from frozen vercel/ai 4022ccf. Never merges arbitrary provider keys.
use crate::{ModelError, ModelRequest, ModelResult, ToolChoice, ToolSpec};
use adam_definitions::agent::Reasoning;
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    ToolContentPart, ToolResultOutput, UserContentPart, UserMessageContent,
};
use serde_json::json;

pub(super) fn prepare(
    request: &ModelRequest,
    body: &mut JsonObject,
    model: &str,
) -> ModelResult<Vec<String>> {
    let options = match request
        .provider_options
        .as_ref()
        .and_then(|v| v.get("mistral"))
    {
        None => JsonObject::new(),
        Some(JsonValue::Object(o)) => o.clone(),
        Some(_) => return Err(ModelError::config("Mistral options must be an object.")),
    };
    for key in [
        "safePrompt",
        "structuredOutputs",
        "strictJsonSchema",
        "parallelToolCalls",
        "stream",
    ] {
        check(&options, key, JsonValue::is_boolean, "boolean")?;
    }
    for key in ["documentImageLimit", "documentPageLimit"] {
        check(&options, key, JsonValue::is_number, "number")?;
    }
    check(&options, "promptCacheKey", JsonValue::is_string, "string")?;
    if options
        .get("reasoningEffort")
        .is_some_and(|v| !matches!(v.as_str(), Some("high" | "none")))
    {
        return Err(ModelError::config(
            "Mistral reasoningEffort must be high or none.",
        ));
    }
    for (key, wire) in [
        ("safePrompt", "safe_prompt"),
        ("documentImageLimit", "document_image_limit"),
        ("documentPageLimit", "document_page_limit"),
        ("promptCacheKey", "prompt_cache_key"),
    ] {
        if let Some(value) = options.get(key) {
            body.insert(wire.into(), value.clone());
        }
    }
    body.insert("messages".into(), JsonValue::Array(messages(request)?));
    let mut warnings = settings(request, body)?;
    let tools = request
        .tools
        .iter()
        .filter_map(|tool| match tool {
            ToolSpec::Function {
                name,
                description,
                input_schema,
                strict,
                ..
            } => {
                let mut f = json!({"name":name,"parameters":input_schema});
                if let Some(description) = description {
                    f["description"] = json!(description);
                }
                if let Some(strict) = strict {
                    f["strict"] = json!(strict);
                }
                Some(json!({"type":"function","function":f}))
            }
            ToolSpec::Provider { id, .. } => {
                warnings.push(format!("Mistral Chat does not support provider tool {id}."));
                None
            }
        })
        .collect::<Vec<_>>();
    if !tools.is_empty() {
        let (tools, choice) = match request.tool_choice.as_ref() {
            Some(ToolChoice::Tool { tool_name }) => (
                tools
                    .into_iter()
                    .filter(|tool| tool["function"]["name"] == *tool_name)
                    .collect(),
                Some("any"),
            ),
            Some(ToolChoice::None) => (tools, Some("none")),
            Some(ToolChoice::Required) => (tools, Some("any")),
            Some(ToolChoice::Auto) => (tools, Some("auto")),
            None => (tools, None),
        };
        body.insert("tools".into(), json!(tools));
        if let Some(choice) = choice {
            body.insert("tool_choice".into(), json!(choice));
        }
        if let Some(value) = options.get("parallelToolCalls") {
            body.insert("parallel_tool_calls".into(), value.clone());
        }
    }
    if supports_reasoning(model) {
        let portable = match request.reasoning {
            None | Some(Reasoning::ProviderDefault) => None,
            Some(Reasoning::None) => Some("none"),
            Some(_) => Some("high"),
        };
        if let Some(effort) = options
            .get("reasoningEffort")
            .and_then(JsonValue::as_str)
            .or(portable)
        {
            body.insert("reasoning_effort".into(), json!(effort));
        }
        if options.get("reasoningEffort").is_none()
            && matches!(
                request.reasoning,
                Some(
                    Reasoning::Minimal
                        | Reasoning::Low
                        | Reasoning::Medium
                        | Reasoning::Xhigh
                        | Reasoning::Max
                )
            )
        {
            warnings.push("Mistral Chat maps the requested reasoning level to high.".into());
        }
    } else if request
        .reasoning
        .is_some_and(|r| r != Reasoning::ProviderDefault)
    {
        warnings.push("This Mistral model does not support reasoning configuration.".into());
    }
    Ok(warnings)
}
fn settings(request: &ModelRequest, body: &mut JsonObject) -> ModelResult<Vec<String>> {
    for (key, value) in [
        ("temperature", request.temperature),
        ("top_p", request.top_p),
        ("frequency_penalty", request.frequency_penalty),
        ("presence_penalty", request.presence_penalty),
    ] {
        if let Some(value) = value {
            if !value.is_finite() {
                return Err(ModelError::config(format!("Mistral {key} must be finite.")));
            }
            body.insert(key.into(), json!(value));
        }
    }
    if let Some(seed) = request.seed {
        body.insert("random_seed".into(), json!(seed));
    }
    if let Some(stop) = &request.stop_sequences {
        body.insert("stop".into(), json!(stop));
    }
    Ok(if request.top_k.is_some() {
        vec!["Mistral Chat does not support topK.".into()]
    } else {
        vec![]
    })
}
fn check(
    options: &JsonObject,
    key: &str,
    valid: fn(&JsonValue) -> bool,
    expected: &str,
) -> ModelResult<()> {
    if options.get(key).is_some_and(|v| !valid(v)) {
        return Err(ModelError::config(format!(
            "Mistral {key} must be a {expected}."
        )));
    }
    Ok(())
}
fn supports_reasoning(model: &str) -> bool {
    !matches!(
        model,
        "codestral-2508"
            | "codestral-latest"
            | "ministral-14b-2512"
            | "ministral-14b-latest"
            | "ministral-3b-2512"
            | "ministral-3b-latest"
            | "ministral-8b-2512"
            | "ministral-8b-latest"
            | "mistral-code-fim-latest"
            | "mistral-code-latest"
            | "mistral-large-latest"
            | "mistral-large-2512"
            | "voxtral-small-2507"
            | "voxtral-small-latest"
    )
}
fn messages(request: &ModelRequest) -> ModelResult<Vec<JsonValue>> {
    let mut result = request
        .system
        .iter()
        .map(|m| json!({"role":"system","content":m.content}))
        .collect::<Vec<_>>();
    for (index, message) in request.messages.iter().enumerate() {
        match message {
            ModelMessage::System { content, .. } => {
                result.push(json!({"role":"system","content":content}))
            }
            ModelMessage::User { content, .. } => {
                let parts = match content {
                    UserMessageContent::Text(text) => vec![json!({"type":"text","text":text})],
                    UserMessageContent::Parts(parts) => {
                        parts.iter().map(user_part).collect::<ModelResult<_>>()?
                    }
                };
                result.push(json!({"role":"user","content":parts}));
            }
            ModelMessage::Assistant { content, .. } => {
                let (content, calls) = assistant(content)?;
                let mut message = json!({"role":"assistant","content":content});
                if !calls.is_empty() {
                    message["tool_calls"] = json!(calls);
                }
                if index + 1 == request.messages.len() {
                    message["prefix"] = json!(true);
                }
                result.push(message);
            }
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult {
                        tool_call_id,
                        tool_name,
                        output,
                        ..
                    } = part
                    {
                        result.push(json!({"role":"tool","tool_call_id":tool_call_id,"name":tool_name,"content":tool_output(output)}));
                    }
                }
            }
        }
    }
    Ok(result)
}
fn user_part(part: &UserContentPart) -> ModelResult<JsonValue> {
    match part {
        UserContentPart::Text { text, .. } => Ok(json!({"type":"text","text":text})),
        UserContentPart::Image {
            image, media_type, ..
        } => super::media::part(image, media_type.as_deref().unwrap_or("image/png")),
        UserContentPart::File {
            data, media_type, ..
        } => super::media::part(data, media_type),
    }
}
fn assistant(content: &AssistantMessageContent) -> ModelResult<(JsonValue, Vec<JsonValue>)> {
    let parts = match content {
        AssistantMessageContent::Text(text) => return Ok((json!(text), vec![])),
        AssistantMessageContent::Parts(parts) => parts,
    };
    let mut text = String::new();
    let mut array = Vec::new();
    let mut calls = Vec::new();
    let mut reasoning = false;
    for part in parts {
        match part {
        AssistantContentPart::Text{text:value,..}=>{text.push_str(value);array.push(json!({"type":"text","text":value}));},
        AssistantContentPart::Reasoning{text,..}=>{reasoning=true;array.push(json!({"type":"thinking","thinking":[{"type":"text","text":text}],"closed":true}));},
        AssistantContentPart::ToolCall{tool_call_id,tool_name,input,..}=>calls.push(json!({"id":tool_call_id,"type":"function","function":{"name":tool_name,"arguments":input.to_string()}})),
        AssistantContentPart::ToolApprovalRequest{..}=>{},
        _=>return Err(ModelError::config("Unsupported native Mistral assistant content.")),
    }
    }
    Ok((if reasoning { json!(array) } else { json!(text) }, calls))
}
fn tool_output(output: &ToolResultOutput) -> String {
    match output {
        ToolResultOutput::Text { value } | ToolResultOutput::ErrorText { value } => value.clone(),
        ToolResultOutput::ExecutionDenied { reason } => reason
            .clone()
            .unwrap_or_else(|| "Tool call execution denied.".into()),
        ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => {
            value.to_string()
        }
        ToolResultOutput::Content { value } => {
            serde_json::to_string(value).expect("tool content serializes")
        }
    }
}
