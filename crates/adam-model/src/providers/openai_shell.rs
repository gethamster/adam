//! Provider-hosted Responses shell vocabulary; this module never executes commands.
use adam_protocol::{JsonObject, JsonValue, ToolResultOutput};
use serde_json::json;

use crate::{ModelError, ModelResult, ModelStreamPart, ToolSpec};

fn invalid() -> ModelError {
    ModelError::config("Invalid OpenAI shell declaration, input or output.")
}
fn object(value: &JsonValue) -> ModelResult<&JsonObject> {
    value.as_object().ok_or_else(invalid)
}
fn string(value: &JsonValue) -> ModelResult<&str> {
    value.as_str().ok_or_else(invalid)
}
fn strings(value: &JsonValue) -> ModelResult<JsonValue> {
    let values = value.as_array().ok_or_else(invalid)?;
    for value in values {
        string(value)?;
    }
    Ok(value.clone())
}
fn optional_number(
    from: &JsonValue,
    key: &str,
    out: &mut JsonObject,
    mapped: &str,
    nullable: bool,
) -> ModelResult<()> {
    if let Some(value) = from.get(key) {
        if nullable && value.is_null() {
            return Ok(());
        }
        if !value.is_number() {
            return Err(invalid());
        }
        out.insert(mapped.into(), value.clone());
    }
    Ok(())
}
fn fields(value: &JsonValue, keys: &[&str]) -> ModelResult<JsonValue> {
    object(value)?;
    let mut out = JsonObject::new();
    for key in keys {
        out.insert((*key).into(), json!(string(&value[*key])?));
    }
    Ok(out.into())
}
fn array(
    value: &JsonValue,
    convert: impl Fn(&JsonValue) -> ModelResult<JsonValue>,
) -> ModelResult<JsonValue> {
    value
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(convert)
        .collect::<ModelResult<Vec<_>>>()
        .map(JsonValue::Array)
}

pub(super) fn is_name(name: &str, tools: &[ToolSpec]) -> bool {
    tools
        .iter()
        .any(|tool| matches!(tool, ToolSpec::Provider { id, .. } if id=="openai.shell"))
        && mapped_name(name, tools) == "shell"
}
fn mapped_name<'a>(name: &'a str, tools: &'a [ToolSpec]) -> &'a str {
    tools
        .iter()
        .rev()
        .find_map(|tool| match tool {
            ToolSpec::Provider {
                name: custom, id, ..
            } if custom == name => {
                let kind = id.strip_prefix("openai.")?;
                matches!(
                    kind,
                    "code_interpreter"
                        | "computer"
                        | "file_search"
                        | "image_generation"
                        | "local_shell"
                        | "shell"
                        | "web_search"
                        | "web_search_preview"
                        | "mcp"
                        | "apply_patch"
                        | "tool_search"
                        | "programmatic_tool_calling"
                )
                .then_some(kind)
            }
            _ => None,
        })
        .unwrap_or(name)
}
/// Preserve source forced-choice fallback only for the shell surface owned here.
pub(super) fn choice(name: &str, tools: &[ToolSpec]) -> Option<JsonValue> {
    if !tools.iter().any(|tool| matches!(tool,ToolSpec::Provider{name:custom,id,..} if id=="openai.shell" && (custom==name || name=="shell"))) {
        return None;
    }
    let mapped = mapped_name(name, tools);
    Some(
        if matches!(
            mapped,
            "code_interpreter"
                | "file_search"
                | "image_generation"
                | "web_search_preview"
                | "web_search"
                | "mcp"
                | "apply_patch"
                | "computer"
                | "programmatic_tool_calling"
        ) {
            json!({"type":mapped})
        } else {
            json!({"type":"function","name":mapped})
        },
    )
}
fn custom_name(tools: &[ToolSpec]) -> &str {
    tools
        .iter()
        .rev()
        .find_map(|tool| match tool {
            ToolSpec::Provider { name, id, .. } if id == "openai.shell" => Some(name.as_str()),
            _ => None,
        })
        .unwrap_or("shell")
}
fn provider_executed(tools: &[ToolSpec]) -> bool {
    tools
        .iter()
        .find_map(|tool| match tool {
            ToolSpec::Provider { id, args, .. } if id == "openai.shell" => Some(matches!(
                args.get("environment").and_then(|v| v["type"].as_str()),
                Some("containerAuto" | "containerReference")
            )),
            _ => None,
        })
        .unwrap_or(false)
}

pub(super) fn prepare(args: &JsonObject) -> ModelResult<JsonValue> {
    let mut out = json!({"type":"shell"});
    if let Some(environment) = args.get("environment") {
        out["environment"] = environment_value(environment)?;
    }
    Ok(out)
}
fn environment_value(value: &JsonValue) -> ModelResult<JsonValue> {
    object(value)?;
    match value.get("type").map(string).transpose()? {
        Some("containerReference") => {
            Ok(json!({"type":"container_reference","container_id":string(&value["containerId"])?}))
        }
        Some("containerAuto") => {
            let mut out = json!({"type":"container_auto"});
            if let Some(ids) = value.get("fileIds") {
                out["file_ids"] = strings(ids)?;
            }
            if let Some(memory) = value.get("memoryLimit") {
                if !matches!(string(memory)?, "1g" | "4g" | "16g" | "64g") {
                    return Err(invalid());
                }
                out["memory_limit"] = memory.clone();
            }
            if let Some(policy) = value.get("networkPolicy") {
                out["network_policy"] = network_policy(policy)?;
            }
            if let Some(skills) = value.get("skills") {
                out["skills"] = array(skills, skill)?;
            }
            Ok(out)
        }
        None | Some("local") => {
            let mut out = json!({"type":"local"});
            if let Some(skills) = value.get("skills") {
                out["skills"] = array(skills, |v| fields(v, &["name", "description", "path"]))?;
            }
            Ok(out)
        }
        _ => Err(invalid()),
    }
}
fn network_policy(value: &JsonValue) -> ModelResult<JsonValue> {
    match string(&value["type"])? {
        "disabled" => Ok(json!({"type":"disabled"})),
        "allowlist" => {
            let mut out =
                json!({"type":"allowlist","allowed_domains":strings(&value["allowedDomains"])?});
            if let Some(secrets) = value.get("domainSecrets") {
                out["domain_secrets"] =
                    array(secrets, |v| fields(v, &["domain", "name", "value"]))?;
            }
            Ok(out)
        }
        _ => Err(invalid()),
    }
}
fn skill(value: &JsonValue) -> ModelResult<JsonValue> {
    match string(&value["type"])? {
        "skillReference" => {
            let mapping = object(&value["providerReference"])?;
            for id in mapping.values() {
                string(id)?;
            }
            let id = string(&value["providerReference"]["openai"])?;
            let version = value
                .get("version")
                .map(string)
                .transpose()?
                .unwrap_or("latest");
            Ok(json!({"type":"skill_reference","skill_id":id,"version":version}))
        }
        "inline" => {
            if value["source"]["type"] != "base64"
                || value["source"]["mediaType"] != "application/zip"
            {
                return Err(invalid());
            }
            Ok(
                json!({"type":"inline","name":string(&value["name"] )?,"description":string(&value["description"] )?,"source":{"type":"base64","media_type":"application/zip","data":string(&value["source"]["data"])?}}),
            )
        }
        _ => Err(invalid()),
    }
}

fn action(value: &JsonValue, from_wire: bool) -> ModelResult<JsonValue> {
    object(value)?;
    let mut out = JsonObject::from_iter([("commands".into(), strings(&value["commands"])?)]);
    for (wire, native) in [
        ("timeout_ms", "timeoutMs"),
        ("max_output_length", "maxOutputLength"),
    ] {
        let (from, to) = if from_wire {
            (wire, native)
        } else {
            (native, wire)
        };
        optional_number(value, from, &mut out, to, from_wire)?;
    }
    Ok(out.into())
}
fn output(value: &JsonValue, from_wire: bool) -> ModelResult<JsonValue> {
    object(value)?;
    let values = array(&value["output"], |item| {
        let mut out = fields(item, &["stdout", "stderr"])?;
        out["outcome"] = match string(&item["outcome"]["type"])? {
            "timeout" => json!({"type":"timeout"}),
            "exit" => {
                let (from, to) = if from_wire {
                    ("exit_code", "exitCode")
                } else {
                    ("exitCode", "exit_code")
                };
                let n = &item["outcome"][from];
                if !n.is_number() {
                    return Err(invalid());
                }
                let mut outcome = json!({"type":"exit"});
                outcome[to] = n.clone();
                outcome
            }
            _ => return Err(invalid()),
        };
        Ok(out)
    })?;
    let mut out = JsonObject::from_iter([("output".into(), values)]);
    let (from, to) = if from_wire {
        ("max_output_length", "maxOutputLength")
    } else {
        ("maxOutputLength", "max_output_length")
    };
    optional_number(value, from, &mut out, to, from_wire)?;
    Ok(out.into())
}
fn identity(item: &JsonValue) -> ModelResult<()> {
    string(&item["id"])?;
    string(&item["call_id"])?;
    if !matches!(
        string(&item["status"])?,
        "in_progress" | "completed" | "incomplete"
    ) {
        return Err(invalid());
    }
    Ok(())
}
pub(super) fn call(item: &JsonValue, tools: &[ToolSpec]) -> ModelResult<ModelStreamPart> {
    identity(item)?;
    let input = json!({"action":action(&item["action"],true)?});
    Ok(ModelStreamPart::ToolCall {
        tool_call_id: string(&item["call_id"])?.into(),
        tool_name: custom_name(tools).into(),
        raw_input: serde_json::to_string(&input).expect("JSON value"),
        input,
        provider_executed: provider_executed(tools),
        invalid: None,
        provider_metadata: json!({"openai":{"itemId":string(&item["id"])?}})
            .as_object()
            .cloned(),
    })
}
pub(super) fn result(item: &JsonValue, tools: &[ToolSpec]) -> ModelResult<ModelStreamPart> {
    identity(item)?;
    Ok(ModelStreamPart::ToolResult {
        tool_call_id: string(&item["call_id"])?.into(),
        tool_name: custom_name(tools).into(),
        result: output(item, true)?,
        is_error: false,
    })
}
pub(super) fn replay_call(
    call_id: &str,
    id: Option<&str>,
    input: &JsonValue,
) -> ModelResult<JsonValue> {
    let mut out = json!({"type":"shell_call","call_id":call_id,"status":"completed","action":action(&input["action"],false)?});
    if let Some(id) = id {
        out["id"] = json!(id);
    }
    Ok(out)
}
pub(super) fn replay_result(
    call_id: &str,
    value: &ToolResultOutput,
) -> ModelResult<Option<JsonValue>> {
    let ToolResultOutput::Json { value } = value else {
        return Ok(None);
    };
    let mut out = output(value, false)?;
    out["type"] = json!("shell_call_output");
    out["call_id"] = json!(call_id);
    Ok(Some(out))
}
