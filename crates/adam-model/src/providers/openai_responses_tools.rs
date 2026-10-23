//! Ordered history definitions and Responses tool-choice selection.
use std::collections::BTreeMap;

use adam_protocol::{JsonObject, JsonValue, ToolResultOutput};
use serde_json::json;

use crate::{ModelError, ModelRequest, ModelResult, ToolChoice, ToolSpec};

pub(super) fn omitted(tool: &ToolSpec) -> bool {
    matches!(tool, ToolSpec::Function { .. })
        && function_options(tool).and_then(|v| v.get("omitFromRequestTools"))
            == Some(&JsonValue::Bool(true))
}

fn function_options(tool: &ToolSpec) -> Option<&JsonObject> {
    tool.provider_options()?.get("openai")?.as_object()
}

/// Optional controls are validated even when the request has no tools.
pub(super) fn validate_choice(request: &ModelRequest) -> ModelResult<()> {
    let allowed = allowed(request)?;
    if allowed.is_none()
        && let Some(ToolChoice::Tool { tool_name }) = &request.tool_choice
        && request
            .tools
            .iter()
            .any(|tool| tool.name() == tool_name && omitted(tool))
    {
        return Err(ModelError::config(format!(
            "forcing tool \"{tool_name}\" omitted from the request tools array; use automatic tool choice for history-loaded tools"
        )));
    }
    Ok(())
}

fn allowed(request: &ModelRequest) -> ModelResult<Option<(&[JsonValue], &str)>> {
    let Some(value) = request
        .provider_namespace("openai")
        .and_then(|v| v.get("allowedTools"))
    else {
        return Ok(None);
    };
    let object = value.as_object().ok_or_else(invalid_allowed)?;
    let names = object
        .get("toolNames")
        .and_then(JsonValue::as_array)
        .filter(|names| !names.is_empty() && names.iter().all(JsonValue::is_string))
        .ok_or_else(invalid_allowed)?;
    let mode = match object.get("mode") {
        None => "auto",
        Some(JsonValue::String(value)) if matches!(value.as_str(), "auto" | "required") => value,
        _ => return Err(invalid_allowed()),
    };
    Ok(Some((names, mode)))
}

fn invalid_allowed() -> ModelError {
    ModelError::config("Invalid OpenAI Responses allowedTools option.")
}

#[derive(Clone, PartialEq)]
enum Resolution {
    Entry(JsonValue),
    Unsupported(String),
    Ambiguous,
}

pub(super) fn apply_choice(
    body: &mut JsonObject,
    request: &ModelRequest,
    warnings: &mut Vec<String>,
) -> ModelResult<()> {
    let Some((names, mode)) = allowed(request)? else {
        return Ok(());
    };
    if request.tools.is_empty() {
        return Ok(());
    }
    let mut direct = BTreeMap::new();
    let mut aliases = BTreeMap::new();
    for tool in &request.tools {
        let Some(resolution) = resolution(tool)? else {
            continue;
        };
        direct.insert(tool.name(), resolution.clone());
        if let Some(alias) = canonical(tool)
            && alias != tool.name()
        {
            aliases
                .entry(alias)
                .and_modify(|old| {
                    if *old != resolution {
                        *old = Resolution::Ambiguous;
                    }
                })
                .or_insert(resolution);
        }
    }
    let mut entries = Vec::new();
    let mut dropped = Vec::new();
    for name in names {
        let name = name.as_str().expect("validated tool name");
        if direct.contains_key(name) && aliases.contains_key(name) {
            warn(
                warnings,
                name,
                "this name is both a tool name and the provider tool name of another tool in this request; the tool with this name is allowed",
            );
        }
        match direct.get(name).or_else(|| aliases.get(name)) {
            Some(Resolution::Entry(value)) => entries.push(value.clone()),
            Some(Resolution::Ambiguous) => {
                warn(
                    warnings,
                    name,
                    "several tools in this request share this provider tool name; use the tool name from the tools for this request instead",
                );
                dropped.push(name);
            }
            Some(Resolution::Unsupported(reason)) => {
                warn(
                    warnings,
                    name,
                    &format!("{reason}; the tool is removed from the allowed tools"),
                );
                dropped.push(name);
            }
            None => {
                warn(
                    warnings,
                    name,
                    "the tool is not part of the tools for this request and is sent as a function tool",
                );
                let mapped = request
                    .tools
                    .iter()
                    .rev()
                    .find(|tool| tool.name() == name)
                    .and_then(canonical)
                    .unwrap_or(name);
                entries.push(json!({"type":"function","name":mapped}));
            }
        }
    }
    if entries.is_empty() {
        return Err(ModelError::config(format!(
            "allowedTools with only tools that cannot be allow-listed ({})",
            dropped.join(", ")
        )));
    }
    body.insert(
        "tool_choice".into(),
        json!({"type":"allowed_tools","mode":mode,"tools":entries}),
    );
    Ok(())
}

fn warn(warnings: &mut Vec<String>, name: &str, reason: &str) {
    warnings.push(format!("allowedTools entry \"{name}\": {reason}"));
}

fn resolution(tool: &ToolSpec) -> ModelResult<Option<Resolution>> {
    if let ToolSpec::Function { name, .. } = tool {
        let options = function_options(tool);
        let reason = if omitted(tool) {
            Some("tools omitted from the request tools array cannot be allow-listed")
        } else if options
            .and_then(|v| v.get("namespace"))
            .is_some_and(|v| !v.is_null())
        {
            Some(
                "tools inside an OpenAI tool namespace are not visible to tool_choice.allowed_tools",
            )
        } else if options.and_then(|v| v.get("deferLoading")) == Some(&JsonValue::Bool(true)) {
            Some("deferred tools are not visible to tool_choice.allowed_tools")
        } else {
            None
        };
        return Ok(Some(match reason {
            Some(reason) => Resolution::Unsupported(reason.into()),
            None => Resolution::Entry(json!({"type":"function","name":name})),
        }));
    }
    let ToolSpec::Provider { name, id, args, .. } = tool else {
        unreachable!()
    };
    let Some(kind) = id.strip_prefix("openai.") else {
        return Ok(None);
    };
    let entry = match kind {
        "custom" => json!({"type":"custom","name":name}),
        "mcp" => {
            json!({"type":"mcp","server_label":args.get("serverLabel").and_then(JsonValue::as_str).ok_or_else(|| ModelError::config("OpenAI MCP provider tool requires serverLabel."))?})
        }
        "file_search"
        | "web_search"
        | "web_search_preview"
        | "image_generation"
        | "code_interpreter"
        | "computer"
        | "apply_patch"
        | "shell"
        | "local_shell"
        | "programmatic_tool_calling" => json!({"type":kind}),
        "tool_search" => {
            return Ok(Some(Resolution::Unsupported(format!(
                "OpenAI does not support {kind} tools in tool_choice.allowed_tools"
            ))));
        }
        _ => return Ok(None),
    };
    Ok(Some(Resolution::Entry(entry)))
}

fn canonical(tool: &ToolSpec) -> Option<&str> {
    let ToolSpec::Provider { id, .. } = tool else {
        return None;
    };
    match id.as_str() {
        "openai.custom" => None, // Custom tools retain their declared SDK name.
        "openai.file_search"
        | "openai.web_search"
        | "openai.web_search_preview"
        | "openai.image_generation"
        | "openai.code_interpreter"
        | "openai.computer"
        | "openai.apply_patch"
        | "openai.shell"
        | "openai.local_shell"
        | "openai.mcp"
        | "openai.programmatic_tool_calling"
        | "openai.tool_search" => id.strip_prefix("openai."),
        _ => None,
    }
}

pub(super) fn append_definitions(
    input: &mut Vec<JsonValue>,
    options: Option<&JsonObject>,
    tool_name: &str,
    tools: &[ToolSpec],
    output: &ToolResultOutput,
) -> ModelResult<()> {
    // Hosted result converters return before the ordinary result-options schema.
    let mapped = tools
        .iter()
        .rev()
        .find(|tool| tool.name() == tool_name)
        .and_then(canonical)
        .unwrap_or(tool_name);
    let special = tools.iter().any(|tool| {
        let ToolSpec::Provider { name, id, .. } = tool else {
            return false;
        };
        id == "openai.custom" && name == mapped
            || matches!(output, ToolResultOutput::Json { .. })
                && match id.as_str() {
                    "openai.tool_search" => name == tool_name,
                    "openai.local_shell" => mapped == "local_shell",
                    "openai.shell" => mapped == "shell",
                    "openai.apply_patch" => tool_name == "apply_patch",
                    "openai.computer" => mapped == "computer",
                    _ => false,
                }
    });
    if special {
        return Ok(());
    }
    let Some(value) = options
        .and_then(|v| v.get("openai"))
        .and_then(|v| v.get("additionalTools"))
    else {
        return Ok(());
    };
    let tools = value.as_array().ok_or_else(invalid_definitions)?;
    for tool in tools {
        let tool = tool.as_object().ok_or_else(invalid_definitions)?;
        if tool.keys().any(|key| {
            !matches!(
                key.as_str(),
                "type" | "name" | "description" | "parameters" | "strict"
            )
        }) || tool.get("type") != Some(&json!("function"))
            || !tool
                .get("name")
                .and_then(JsonValue::as_str)
                .is_some_and(|name| !name.is_empty())
            || !tool.get("parameters").is_some_and(JsonValue::is_object)
            || tool.get("description").is_some_and(|v| !v.is_string())
            || tool.get("strict").is_some_and(|v| !v.is_boolean())
        {
            return Err(invalid_definitions());
        }
    }
    if !tools.is_empty() {
        input.push(json!({"type":"additional_tools","role":"developer","tools":tools}));
    }
    Ok(())
}

fn invalid_definitions() -> ModelError {
    ModelError::config("Invalid OpenAI Responses additionalTools definitions.")
}
