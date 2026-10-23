//! Native JSON Responses projection. Unsupported hosted items fail explicitly.
use crate::{
    GenerateResult, ModelError, ModelRequest, ModelResult, ModelStreamPart, ResponseMetadata,
};
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

const PROVIDER: &str = "openai.responses";

pub(super) async fn collect_response(
    response: reqwest::Response,
    request: &ModelRequest,
    warnings: Vec<String>,
) -> ModelResult<GenerateResult> {
    let value = super::json_completion::read(PROVIDER, response, request.abort.as_ref()).await?;
    if request.is_aborted() {
        return Err(ModelError::Aborted);
    }
    if !value["error"].is_null() || value["status"] == "failed" {
        return Err(ModelError::Other("OpenAI JSON response failed.".into()));
    }
    validate_terminal_status(&value)?;
    let output = value["output"].as_array().ok_or_else(invalid)?;
    let mut parts = vec![
        ModelStreamPart::StreamStart { warnings },
        ModelStreamPart::ResponseMetadata(ResponseMetadata {
            id: optional_string(&value, "id")?,
            model_id: optional_string(&value, "model")?,
            timestamp: match value.get("created_at").filter(|v| !v.is_null()) {
                Some(JsonValue::Number(n)) => Some(n.to_string()),
                Some(_) => return Err(invalid()),
                None => None,
            },
        }),
    ];
    let mut calls = false;
    let mut logprobs = Vec::new();
    for item in output {
        if request.is_aborted() {
            return Err(ModelError::Aborted);
        }
        let id = string(item, "id")?;
        match string(item, "type")? {
            "shell_call" => parts.push(super::openai_shell::call(item, &request.tools)?),
            "shell_call_output" => parts.push(super::openai_shell::result(item, &request.tools)?),
            "web_search_call" => {
                string(item, "status")?;
                let name = super::openai_web_search::custom_name(&request.tools);
                parts.extend(super::openai_web_search::call(id, &name));
                parts.push(super::openai_web_search::result(id, &name, item)?);
            }
            "message" => message(item, id, &mut parts, &mut logprobs)?,
            "reasoning" => reasoning(item, id, &mut parts)?,
            "function_call" => {
                calls = true;
                function(item, id, &request.tools, &mut parts)?;
            }
            _ => {
                return Err(ModelError::Config(
                    "This JSON Responses output item requires an unsupported native projection."
                        .into(),
                ));
            }
        }
    }
    if request.is_aborted() {
        return Err(ModelError::Aborted);
    }
    parts.extend(super::openai_responses::json_finish(&value, calls)?);
    let mut result =
        crate::model::collect_stream(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))))
            .await?;
    let mut metadata = JsonObject::new();
    if let Some(id) = value.get("id") {
        metadata.insert("responseId".into(), id.clone());
    }
    let logprobs_requested = request
        .provider_namespace("openai")
        .and_then(|options| options.get("logprobs"))
        .is_some_and(|v| v == &json!(true) || v.as_u64().is_some_and(|n| n > 0));
    if logprobs_requested && !logprobs.is_empty() {
        metadata.insert("logprobs".into(), json!(logprobs));
    }
    if let Some(tier) = optional_string(&value, "service_tier")? {
        metadata.insert("serviceTier".into(), json!(tier));
    }
    if let Some(context) = optional_string(&value["reasoning"], "context")? {
        metadata.insert("reasoningContext".into(), json!(context));
    }
    result
        .provider_metadata
        .get_or_insert_default()
        .insert("openai".into(), JsonValue::Object(metadata));
    Ok(result)
}
fn validate_terminal_status(value: &JsonValue) -> ModelResult<()> {
    let details = &value["incomplete_details"];
    if !details.is_null() && (!details.is_object() || details["reason"].as_str().is_none()) {
        return Err(invalid());
    }
    match value.get("status") {
        None => Ok(()), // Pinned JSON source schema allows the legacy status-less response.
        Some(JsonValue::String(status)) if status == "completed" && details.is_null() => Ok(()),
        Some(JsonValue::String(status)) if status == "incomplete" => Ok(()),
        _ => Err(ModelError::Other(
            "OpenAI JSON response has no valid terminal status.".into(),
        )),
    }
}
fn invalid() -> ModelError {
    ModelError::Parse {
        provider: PROVIDER.into(),
        message: "Invalid JSON Responses completion.".into(),
    }
}
fn string<'a>(value: &'a JsonValue, key: &str) -> ModelResult<&'a str> {
    value[key].as_str().ok_or_else(invalid)
}
fn optional_string(value: &JsonValue, key: &str) -> ModelResult<Option<String>> {
    value
        .get(key)
        .filter(|v| !v.is_null())
        .map(|v| v.as_str().map(str::to_owned).ok_or_else(invalid))
        .transpose()
}
fn message(
    item: &JsonValue,
    id: &str,
    parts: &mut Vec<ModelStreamPart>,
    logprobs: &mut Vec<JsonValue>,
) -> ModelResult<()> {
    if item["role"] != "assistant" {
        return Err(invalid());
    }
    let phase = optional_string(item, "phase")?;
    if phase
        .as_deref()
        .is_some_and(|phase| !matches!(phase, "commentary" | "final_answer"))
    {
        return Err(invalid());
    }
    for (index, content) in item["content"]
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .enumerate()
    {
        if content["type"] != "output_text" {
            return Err(invalid());
        }
        let text = string(content, "text")?;
        let annotations = content["annotations"].as_array().ok_or_else(invalid)?;
        let mut metadata = json!({"openai":{"itemId":id}});
        if let Some(phase) = &phase {
            metadata["openai"]["phase"] = json!(phase);
        }
        if !annotations.is_empty() {
            metadata["openai"]["annotations"] = json!(
                annotations
                    .iter()
                    .map(annotation)
                    .collect::<ModelResult<Vec<_>>>()?
            );
        }
        if let Some(values) = content.get("logprobs").filter(|v| !v.is_null()) {
            let values = values.as_array().ok_or_else(invalid)?;
            for token in values {
                string(token, "token")?;
                if !token["logprob"].is_number() {
                    return Err(invalid());
                }
                for top in token["top_logprobs"].as_array().ok_or_else(invalid)? {
                    string(top, "token")?;
                    if !top["logprob"].is_number() {
                        return Err(invalid());
                    }
                }
            }
            logprobs.push(json!(values));
        }
        let block = format!("text_{id}_{index}");
        parts.push(ModelStreamPart::TextStart {
            id: block.clone(),
            provider_metadata: metadata.as_object().cloned(),
        });
        parts.push(ModelStreamPart::TextDelta {
            id: block.clone(),
            delta: text.into(),
        });
        parts.push(ModelStreamPart::TextEnd {
            id: block,
            provider_metadata: None,
        });
    }
    Ok(())
}
fn annotation(value: &JsonValue) -> ModelResult<JsonValue> {
    let kind = string(value, "type")?;
    let (strings, numbers): (&[&str], &[&str]) = match kind {
        "url_citation" => (&["url", "title"], &["start_index", "end_index"]),
        "file_citation" => (&["file_id", "filename"], &["index"]),
        "container_file_citation" => (
            &["container_id", "file_id", "filename"],
            &["start_index", "end_index"],
        ),
        "file_path" => (&["file_id"], &["index"]),
        _ => return Err(invalid()),
    };
    let mut out = json!({"type":kind});
    for key in strings {
        out[*key] = json!(string(value, key)?);
    }
    for key in numbers {
        if !value[*key].is_number() {
            return Err(invalid());
        }
        out[*key] = value[*key].clone();
    }
    Ok(out)
}
fn reasoning(item: &JsonValue, id: &str, parts: &mut Vec<ModelStreamPart>) -> ModelResult<()> {
    let mut summary = Vec::new();
    for content in item["summary"].as_array().ok_or_else(invalid)? {
        if content["type"] != "summary_text" {
            return Err(invalid());
        }
        summary.push(string(content, "text")?);
    }
    if summary.is_empty() {
        summary.push("");
    }
    let encrypted = optional_string(item, "encrypted_content")?;
    for (index, text) in summary.into_iter().enumerate() {
        let block = format!("reasoning_{id}_{index}");
        parts.push(ModelStreamPart::ReasoningStart {
            id: block.clone(),
            provider_metadata: None,
        });
        parts.push(ModelStreamPart::ReasoningDelta {
            id: block.clone(),
            delta: text.into(),
        });
        parts.push(ModelStreamPart::ReasoningEnd {
            id: block,
            provider_metadata:
                json!({"openai":{"itemId":id,"reasoningEncryptedContent":encrypted}})
                    .as_object()
                    .cloned(),
        });
    }
    Ok(())
}
fn function(
    item: &JsonValue,
    id: &str,
    tools: &[crate::ToolSpec],
    parts: &mut Vec<ModelStreamPart>,
) -> ModelResult<()> {
    let name = string(item, "name")?;
    if name == "multi_tool_use.parallel"
        && !tools.iter().any(
            |tool| matches!(tool,crate::ToolSpec::Function{name:declared,..} if declared==name),
        )
    {
        return Err(ModelError::Config(
            "JSON parallel wrapper expansion is not yet supported.".into(),
        ));
    }
    let arguments = string(item, "arguments")?;
    let (input, invalid_input) = super::convert::parse_tool_input(arguments);
    let mut metadata = json!({"openai":{"itemId":id}});
    if let Some(value) = item.get("async").filter(|v| !v.is_null()) {
        if !value.is_boolean() {
            return Err(invalid());
        }
        metadata["openai"]["async"] = value.clone();
    }
    if let Some(namespace) = optional_string(item, "namespace")? {
        metadata["openai"]["namespace"] = json!(namespace);
    }
    if let Some(caller) = item.get("caller").filter(|v| !v.is_null()) {
        match caller["type"].as_str() {
            Some("direct") => {}
            Some("program") => {
                metadata["openai"]["callerId"] = json!(string(caller, "caller_id")?);
            }
            _ => return Err(invalid()),
        }
    }
    parts.push(ModelStreamPart::ToolCall {
        tool_call_id: string(item, "call_id")?.into(),
        tool_name: name.into(),
        input,
        raw_input: arguments.into(),
        provider_executed: false,
        invalid: invalid_input,
        provider_metadata: metadata.as_object().cloned(),
    });
    Ok(())
}
