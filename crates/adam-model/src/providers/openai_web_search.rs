//! Hosted web-search status and stateless replay (#22330/#22346).
use crate::{ModelError, ModelResult, ModelStreamPart, ToolSpec};
use adam_protocol::{JsonObject, JsonValue, ToolResultOutput};
use serde_json::json;

/// Upstream requests retrieved sources whenever either hosted search tool is configured.
pub(super) fn include_sources(body: &mut JsonObject, tools: &[ToolSpec]) -> ModelResult<()> {
    if !tools.iter().any(|tool| matches!(tool, ToolSpec::Provider{id,..} if matches!(id.as_str(),"openai.web_search"|"openai.web_search_preview"))) {
        return Ok(());
    }
    let mut includes = match body.get("include").filter(|value| !value.is_null()) {
        None => Vec::new(),
        Some(JsonValue::Array(values)) if values.iter().all(JsonValue::is_string) => values.clone(),
        Some(_) => {
            return Err(ModelError::Config(
                "OpenAI include options must be an array of strings.".into(),
            ));
        }
    };
    if !includes
        .iter()
        .any(|value| value == "web_search_call.action.sources")
    {
        includes.push(json!("web_search_call.action.sources"));
    }
    body.insert("include".into(), json!(includes));
    Ok(())
}

pub(super) fn wire_name<'a>(name: &'a str, tools: &[ToolSpec]) -> Option<&'a str> {
    if matches!(name, "web_search" | "web_search_preview") {
        return Some(name);
    }
    tools.iter().find_map(|tool| match tool {
        ToolSpec::Provider {
            name: custom, id, ..
        } if name == custom => match id.as_str() {
            "openai.web_search" => Some("web_search"),
            "openai.web_search_preview" => Some("web_search_preview"),
            _ => None,
        },
        _ => None,
    })
}
pub(super) fn custom_name(tools: &[ToolSpec]) -> String {
    for id in ["openai.web_search", "openai.web_search_preview"] {
        if let Some(name) = tools.iter().find_map(|tool| match tool {
            ToolSpec::Provider {
                name, id: actual, ..
            } if actual == id => Some(name),
            _ => None,
        }) {
            return name.clone();
        }
    }
    "web_search".into()
}
fn optional_string(from: &JsonValue, key: &str, to: &mut JsonObject, nullable: bool) -> Option<()> {
    if let Some(value) = from.get(key) {
        if value.is_string() || nullable && value.is_null() {
            to.insert(key.into(), value.clone());
        } else {
            return None;
        }
    }
    Some(())
}
fn strings(value: &JsonValue) -> Option<JsonValue> {
    value
        .as_array()
        .filter(|items| items.iter().all(JsonValue::is_string))
        .map(|_| value.clone())
}
fn sources(value: &JsonValue) -> Option<JsonValue> {
    value
        .as_array()?
        .iter()
        .map(|source| match source["type"].as_str()? {
            "url" => Some(json!({"type":"url","url":source["url"].as_str()?})),
            "api" => Some(json!({"type":"api","name":source["name"].as_str()?})),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
        .map(JsonValue::Array)
}
fn action(value: &JsonValue, from_wire: bool) -> Option<JsonValue> {
    let kind = value["type"].as_str()?;
    let mapped = match (kind, from_wire) {
        ("search", _) => "search",
        ("open_page", true) => "openPage",
        ("openPage", false) => "open_page",
        ("find_in_page", true) => "findInPage",
        ("findInPage", false) => "find_in_page",
        _ => return None,
    };
    let mut out = JsonObject::from_iter([("type".into(), json!(mapped))]);
    if kind == "search" {
        // Wire query/queries are nullable; the native output schema omits null values.
        if !from_wire || !value["query"].is_null() {
            optional_string(value, "query", &mut out, false)?;
        }
        if let Some(queries) = value.get("queries").filter(|v| !from_wire || !v.is_null()) {
            out.insert("queries".into(), strings(queries)?);
        }
    } else {
        optional_string(value, "url", &mut out, true)?;
        if matches!(kind, "find_in_page" | "findInPage") {
            optional_string(value, "pattern", &mut out, true)?;
        }
    }
    Some(JsonValue::Object(out))
}
pub(super) fn replay(id: &str, output: &ToolResultOutput) -> Option<JsonValue> {
    let ToolResultOutput::Json { value } = output else {
        return None;
    };
    let mut action = action(value.get("action")?, false)?;
    let sources = match value.get("sources") {
        Some(values) => Some(sources(values)?),
        None => None,
    };
    if action["type"] == "search"
        && let Some(sources) = sources
    {
        action["sources"] = sources;
    }
    Some(json!({"type":"web_search_call","id":id,"status":"completed","action":action}))
}
pub(super) fn call(id: &str, name: &str) -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::ToolInputStart {
            id: id.into(),
            tool_name: name.into(),
            provider_executed: true,
        },
        ModelStreamPart::ToolInputEnd { id: id.into() },
        ModelStreamPart::ToolCall {
            tool_call_id: id.into(),
            tool_name: name.into(),
            input: json!({}),
            raw_input: "{}".into(),
            provider_executed: true,
            invalid: None,
            provider_metadata: None,
        },
    ]
}
pub(super) fn result(id: &str, name: &str, item: &JsonValue) -> ModelResult<ModelStreamPart> {
    let error = || ModelError::Parse {
        provider: "openai.responses".into(),
        message: "Invalid OpenAI web search output.".into(),
    };
    let failed = matches!(item["status"].as_str(), Some("failed" | "incomplete"));
    let result = if failed {
        json!({"status":item["status"]})
    } else if item["action"].is_null() {
        json!({})
    } else {
        let mut output = json!({"action":action(&item["action"],true).ok_or_else(error)?});
        if item["action"]["type"] == "search"
            && let Some(values) = item["action"].get("sources").filter(|v| !v.is_null())
        {
            output["sources"] = sources(values).ok_or_else(error)?;
        }
        output
    };
    Ok(ModelStreamPart::ToolResult {
        tool_call_id: id.into(),
        tool_name: name.into(),
        result,
        is_error: failed,
    })
}

pub(super) fn prepare_tool(id: &str, args: &JsonObject) -> ModelResult<JsonValue> {
    let invalid = || ModelError::config("Invalid OpenAI web search tool options.");
    let mut out = JsonObject::from_iter([(
        "type".into(),
        json!(id.strip_prefix("openai.").unwrap_or(id)),
    )]);
    if let Some(size) = option_alias(args, "searchContextSize", "search_context_size")? {
        if !matches!(size.as_str(), Some("low" | "medium" | "high")) {
            return Err(invalid());
        }
        out.insert("search_context_size".into(), size.clone());
    }
    if let Some(location) = option_alias(args, "userLocation", "user_location")? {
        if location["type"] != "approximate" {
            return Err(invalid());
        }
        let mut mapped = JsonObject::from_iter([("type".into(), json!("approximate"))]);
        for key in ["country", "city", "region", "timezone"] {
            optional_string(location, key, &mut mapped, false).ok_or_else(invalid)?;
        }
        out.insert("user_location".into(), JsonValue::Object(mapped));
    }
    if id == "openai.web_search" {
        if let Some(external) = option_alias(args, "externalWebAccess", "external_web_access")? {
            if !external.is_boolean() {
                return Err(invalid());
            }
            out.insert("external_web_access".into(), external.clone());
        }
        if let Some(filters) = args.get("filters") {
            if !filters.is_object() {
                return Err(invalid());
            }
            let mut mapped = JsonObject::new();
            for (native, wire) in [
                ("allowedDomains", "allowed_domains"),
                ("blockedDomains", "blocked_domains"),
            ] {
                if let Some(value) =
                    option_alias(filters.as_object().expect("validated object"), native, wire)?
                {
                    mapped.insert(wire.into(), strings(value).ok_or_else(invalid)?);
                }
            }
            out.insert("filters".into(), JsonValue::Object(mapped));
        }
    }
    Ok(JsonValue::Object(out))
}

fn option_alias<'a>(
    options: &'a JsonObject,
    native: &str,
    wire: &str,
) -> ModelResult<Option<&'a JsonValue>> {
    match (options.get(native), options.get(wire)) {
        (Some(left), Some(right)) if left != right => Err(ModelError::config(
            "Conflicting OpenAI web search tool option spellings.",
        )),
        (Some(value), _) | (_, Some(value)) => Ok(Some(value)),
        _ => Ok(None),
    }
}
