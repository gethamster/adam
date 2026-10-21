//! Native caller/toolset/tool-search replay (#21623/#21875/#22438).
use super::anthropic::attach_cache_control;
use super::convert::{provider_option, tool_result_text};
use crate::{ModelError, ModelResult, ToolSpec};
use adam_protocol::{AssistantContentPart, JsonObject, JsonValue, ToolResultOutput};
use serde_json::json;
use std::collections::BTreeSet;

pub(super) fn provider_name<'a>(id: &str, name: &'a str) -> &'a str {
    let id = id.strip_prefix("anthropic.").unwrap_or(id);
    if id.starts_with("code_execution_") {
        "code_execution"
    } else if id.starts_with("web_search_") {
        "web_search"
    } else if id.starts_with("web_fetch_") {
        "web_fetch"
    } else if id.starts_with("tool_search_regex_") {
        "tool_search_tool_regex"
    } else if id.starts_with("tool_search_bm25_") {
        "tool_search_tool_bm25"
    } else if id == "computer_toolset_20260801" {
        "computer"
    } else {
        name
    }
}
fn wire_name<'a>(name: &'a str, tools: &[ToolSpec]) -> &'a str {
    tools
        .iter()
        .find_map(|tool| match tool {
            ToolSpec::Provider {
                name: custom, id, ..
            } if custom == name => Some(provider_name(id, name)),
            _ => None,
        })
        .unwrap_or(name)
}
pub(super) fn custom_name(name: &str, tools: &[ToolSpec]) -> String {
    tools
        .iter()
        .find_map(|tool| match tool {
            ToolSpec::Provider {
                name: custom, id, ..
            } if provider_name(id, custom) == name => Some(custom.clone()),
            _ => None,
        })
        .unwrap_or_else(|| name.into())
}
fn toolset(name: &str, options: Option<&JsonObject>, tools: &[ToolSpec]) -> Option<String> {
    if tools.iter().any(|tool|matches!(tool,ToolSpec::Provider{name:custom,id,..} if custom==name && id=="anthropic.computer_toolset_20260801")) {return Some("computer".into());}
    provider_option(options, "anthropic", "toolsetName")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}
fn caller(options: Option<&JsonObject>) -> Option<JsonValue> {
    let caller = provider_option(options, "anthropic", "caller")?;
    match caller["type"].as_str()? {
        "direct" => Some(json!({"type":"direct"})),
        kind @ ("code_execution_20250825" | "code_execution_20260120") => {
            let id = caller["toolId"].as_str().filter(|id| !id.is_empty())?;
            Some(json!({"type":kind,"tool_id":id}))
        }
        _ => None,
    }
}
fn object_input(input: &JsonValue) -> JsonValue {
    if input.is_object() {
        input.clone()
    } else {
        json!({"rawInvalidInput":input})
    }
}
fn value(output: &ToolResultOutput) -> JsonValue {
    match output {
        ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => value.clone(),
        other => json!(tool_result_text(other)),
    }
}
fn search_error(output: &ToolResultOutput) -> Option<JsonValue> {
    let raw = value(output);
    let parsed = raw
        .as_str()
        .and_then(|text| serde_json::from_str::<JsonValue>(text).ok())
        .unwrap_or(raw);
    if matches!(output, ToolResultOutput::ErrorJson { .. })
        || parsed["type"] == "tool_search_tool_result_error"
    {
        Some(
            json!({"type":"tool_search_tool_result_error","error_code":parsed.get("errorCode").filter(|v|!v.is_null()).cloned().unwrap_or_else(||json!("unavailable"))}),
        )
    } else {
        None
    }
}

pub(super) fn assistant(
    part: &AssistantContentPart,
    tools: &[ToolSpec],
    warnings: &mut Vec<String>,
) -> Option<JsonValue> {
    let (mut block, options) = match part {
        AssistantContentPart::Text {
            text,
            provider_options,
        } => {
            if text.is_empty() {
                return None;
            }
            let block = if provider_option(provider_options.as_ref(), "anthropic", "type")
                == Some(&json!("compaction"))
            {
                let mut block = json!({"type":"compaction","content":text});
                if let Some(sig) =
                    provider_option(provider_options.as_ref(), "anthropic", "signature")
                        .and_then(JsonValue::as_str)
                {
                    block["signature"] = json!(sig);
                }
                block
            } else {
                json!({"type":"text","text":text})
            };
            (block, provider_options.as_ref())
        }
        AssistantContentPart::Reasoning {
            text,
            provider_options,
        } => {
            let block = if let Some(signature) =
                provider_option(provider_options.as_ref(), "anthropic", "signature")
                    .and_then(JsonValue::as_str)
            {
                json!({"type":"thinking","thinking":text,"signature":signature})
            } else {
                let data = provider_option(provider_options.as_ref(), "anthropic", "redactedData")
                    .and_then(JsonValue::as_str)?;
                json!({"type":"redacted_thinking","data":data})
            };
            (block, provider_options.as_ref())
        }
        AssistantContentPart::ToolCall {
            tool_call_id,
            tool_name,
            input,
            provider_executed,
            provider_options,
        } => {
            let name = wire_name(tool_name, tools);
            let mut block = if provider_executed.unwrap_or(false) {
                if !matches!(
                    name,
                    "code_execution"
                        | "web_search"
                        | "web_fetch"
                        | "tool_search_tool_regex"
                        | "tool_search_tool_bm25"
                        | "advisor"
                ) {
                    warnings.push(format!(
                        "Provider executed tool call for tool {tool_name} is not supported."
                    ));
                    return None;
                }
                let mut input = input.clone();
                let mut name = name;
                if name == "code_execution"
                    && let Some(kind) = input["type"].as_str().map(str::to_string)
                    && matches!(
                        kind.as_str(),
                        "programmatic-tool-call"
                            | "bash_code_execution"
                            | "text_editor_code_execution"
                    )
                {
                    input.as_object_mut().unwrap().remove("type");
                    name = match kind.as_str() {
                        "bash_code_execution" => "bash_code_execution",
                        "text_editor_code_execution" => "text_editor_code_execution",
                        _ => "code_execution",
                    };
                }
                json!({"type":"server_tool_use","id":tool_call_id,"name":name,"input":input})
            } else if let Some(set) = toolset(tool_name, provider_options.as_ref(), tools) {
                let input = object_input(input);
                let action = input["action"].as_str();
                if action.is_none() {
                    warnings.push(format!(
                        "Toolset tool call for tool {tool_name} is missing the action."
                    ));
                }
                json!({"type":"tool_use","id":tool_call_id,"name":action.unwrap_or(&set),"toolset_name":set,"input":input})
            } else {
                json!({"type":"tool_use","id":tool_call_id,"name":name,"input":object_input(input)})
            };
            if let Some(caller) = caller(provider_options.as_ref()) {
                block["caller"] = caller;
            }
            (block, provider_options.as_ref())
        }
        AssistantContentPart::ToolResult {
            tool_call_id,
            tool_name,
            output,
            provider_options,
            ..
        } => {
            let name = wire_name(tool_name, tools);
            let block = if matches!(
                name,
                "tool_search_tool_regex" | "tool_search_tool_bm25" | "tool_search"
            ) {
                let content = if let Some(error) = search_error(output) {
                    error
                } else {
                    let refs = value(output);
                    if let Some(refs) = refs.as_array() {
                        json!({"type":"tool_search_tool_search_result","tool_references":refs.iter().map(|r|json!({"type":"tool_reference","tool_name":r["toolName"]})).collect::<Vec<_>>()})
                    } else {
                        warnings.push("Unsupported Anthropic tool-search result content.".into());
                        return None;
                    }
                };
                json!({"type":"tool_search_tool_result","tool_use_id":tool_call_id,"content":content})
            } else {
                let mut block = json!({"type":format!("{name}_tool_result"),"tool_use_id":tool_call_id,"content":value(output)});
                if let Some(caller) = caller(provider_options.as_ref()) {
                    block["caller"] = caller;
                }
                block
            };
            (block, provider_options.as_ref())
        }
        AssistantContentPart::Custom { .. }
        | AssistantContentPart::File { .. }
        | AssistantContentPart::ToolApprovalRequest { .. } => {
            return None;
        }
    };
    attach_cache_control(&mut block, options);
    Some(block)
}

pub(super) fn decorate_client_result(
    block: &mut JsonValue,
    name: &str,
    options: Option<&JsonObject>,
    tools: &[ToolSpec],
) {
    if let Some(set) = toolset(name, options, tools) {
        block["toolset_name"] = json!(set);
    }
    attach_cache_control(block, options);
}

pub(super) fn normalize_callers(
    messages: &mut [JsonValue],
    last_user: Option<usize>,
    warnings: &mut Vec<String>,
) {
    let sources: BTreeSet<String> = messages
        .iter()
        .filter(|m| m["role"] == "assistant")
        .flat_map(|m| m["content"].as_array().into_iter().flatten())
        .filter(|b| b["type"] == "server_tool_use" && b["name"] == "code_execution")
        .filter_map(|b| b["id"].as_str().map(str::to_string))
        .collect();
    let mut warned = BTreeSet::new();
    for message in messages
        .iter_mut()
        .take(last_user.unwrap_or(0))
        .filter(|m| m["role"] == "assistant")
    {
        for block in message["content"].as_array_mut().into_iter().flatten() {
            let Some(caller) = block.get("caller") else {
                continue;
            };
            if caller["type"] == "direct"
                || caller["tool_id"]
                    .as_str()
                    .is_some_and(|id| sources.contains(id))
            {
                continue;
            }
            let source = caller["tool_id"].as_str().unwrap_or("").to_string();
            let id = block
                .get("id")
                .or_else(|| block.get("tool_use_id"))
                .and_then(JsonValue::as_str)
                .unwrap_or("")
                .to_string();
            block.as_object_mut().unwrap().remove("caller");
            if warned.insert(id.clone()) {
                warnings.push(format!("Omitted caller metadata for tool {id} because source code execution tool {source} is missing from the conversation history."));
            }
        }
    }
}

pub(super) fn computer_configs(value: &JsonValue) -> ModelResult<JsonValue> {
    const MEMBERS: &[&str] = &[
        "screenshot",
        "zoom",
        "left_click",
        "right_click",
        "middle_click",
        "double_click",
        "triple_click",
        "left_click_drag",
        "mouse_move",
        "left_mouse_down",
        "left_mouse_up",
        "cursor_position",
        "scroll",
        "type",
        "key",
        "hold_key",
        "wait",
    ];
    let configs = value.as_object().ok_or_else(|| {
        ModelError::config("Anthropic computer toolset configs must be an object.")
    })?;
    let mut out = JsonObject::new();
    for (member, value) in configs {
        if !MEMBERS.contains(&member.as_str()) {
            return Err(ModelError::config(
                "Unknown Anthropic computer toolset member.",
            ));
        }
        let value = value.as_object().ok_or_else(|| {
            ModelError::config("Anthropic computer member configuration must be an object.")
        })?;
        let mut config = JsonObject::new();
        for (native, wire) in [("enabled", "enabled"), ("deferLoading", "defer_loading")] {
            if let Some(value) = value.get(native) {
                if !value.is_boolean() {
                    return Err(ModelError::config(
                        "Anthropic computer member flags must be boolean.",
                    ));
                }
                config.insert(wire.into(), value.clone());
            }
        }
        out.insert(member.clone(), json!(config));
    }
    Ok(json!(out))
}
