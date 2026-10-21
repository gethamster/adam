//! Regional model capabilities and reasoning options (vercel/ai#22394/#22045/#21989).
use crate::{ModelError, ModelRequest, ModelResult, ResponseFormat, ToolChoice, ToolSpec};
use adam_definitions::agent::Reasoning;
use adam_protocol::JsonObject;
use serde_json::json;

pub(super) struct Prepared {
    pub body: JsonObject,
    pub warnings: Vec<String>,
    pub json_tool: Option<String>,
}

fn model_name(id: &str) -> String {
    let id = id.to_lowercase();
    let index = id.rfind("gemini-").unwrap_or(0);
    if index == 0 || matches!(id.as_bytes()[index - 1], b'/' | b'.') {
        id[index..].to_string()
    } else {
        id
    }
}

pub(super) fn modern(id: &str) -> bool {
    let id = model_name(id);
    id.starts_with("gemini-")
        && !family(&id, "gemini-1")
        && !family(&id, "gemini-2")
        && !matches!(id.as_str(), "gemini-pro" | "gemini-pro-vision")
        && !family(&id, "gemini-robotics-er-1.5")
}

fn family(id: &str, prefix: &str) -> bool {
    id.strip_prefix(prefix)
        .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with(['.', '-']))
}

fn minimum_thinking_level(id: &str) -> &'static str {
    let name = model_name(id);
    if name == "gemini-flash-latest" {
        return "low";
    }
    let mut parts = name.split('-');
    let _ = parts.next();
    let version = parts.next().unwrap_or("");
    let kind = parts.next().unwrap_or("");
    let mut numbers = version.split('.');
    let major = numbers
        .next()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let minor = numbers.next().and_then(|v| v.parse::<u64>().ok());
    if kind == "pro" && major >= 3
        || kind == "flash"
            && parts.next() != Some("lite")
            && minor.is_some_and(|minor| major > 3 || major == 3 && minor >= 7)
    {
        "low"
    } else {
        "minimal"
    }
}

pub(super) fn prepare(id: &str, vertex: bool, request: &ModelRequest) -> ModelResult<Prepared> {
    let options = super::google_messages::metadata(request.provider_options.as_ref(), vertex);
    let mut warnings = Vec::new();
    let modern = modern(id);
    let (contents, system) =
        super::google_messages::convert(request, vertex, modern, &mut warnings)?;
    let mut body = json!({"contents":contents,"generationConfig":{}})
        .as_object()
        .unwrap()
        .clone();
    if !system.is_empty() {
        body.insert("systemInstruction".into(), json!({"parts":system}));
    }
    let mut generation = JsonObject::new();
    if let Some(max) = request.max_output_tokens {
        generation.insert("maxOutputTokens".into(), json!(max));
    }
    if let Some(temp) = request.temperature {
        generation.insert("temperature".into(), json!(temp));
    }
    let raw_thinking = options.and_then(|o| o.get("thinkingConfig"));
    let mut thinking = match raw_thinking {
        None => JsonObject::new(),
        Some(value) => value
            .as_object()
            .cloned()
            .ok_or_else(|| ModelError::config("Google thinkingConfig must be an object."))?,
    };
    if let Some(value) = thinking.get("thinkingBudget").filter(|v| !v.is_null())
        && !value.as_i64().is_some_and(|value| value >= -1)
    {
        return Err(ModelError::config(
            "Google thinkingBudget must be an integer >= -1.",
        ));
    }
    if let Some(value) = thinking.get("thinkingLevel").filter(|v| !v.is_null())
        && !value
            .as_str()
            .is_some_and(|value| matches!(value, "minimal" | "low" | "medium" | "high"))
    {
        return Err(ModelError::config("Invalid Google thinkingLevel."));
    }
    if thinking
        .get("includeThoughts")
        .is_some_and(|v| !v.is_null() && !v.is_boolean())
    {
        return Err(ModelError::config(
            "Google includeThoughts must be a boolean.",
        ));
    }
    if thinking.get("thinkingBudget").is_some_and(|v| !v.is_null())
        && thinking.get("thinkingLevel").is_some_and(|v| !v.is_null())
    {
        return Err(ModelError::config(
            "Google thinkingBudget and thinkingLevel are mutually exclusive.",
        ));
    }
    if !thinking.get("thinkingBudget").is_some_and(|v| !v.is_null())
        && !thinking.get("thinkingLevel").is_some_and(|v| !v.is_null())
        && let Some(reasoning) = request
            .reasoning
            .filter(|r| *r != Reasoning::ProviderDefault)
    {
        if modern && !id.contains("gemini-3-pro-image") {
            let minimum = minimum_thinking_level(id);
            let level = match reasoning {
                Reasoning::None | Reasoning::Minimal => minimum,
                Reasoning::Low => "low",
                Reasoning::Medium => "medium",
                _ => "high",
            };
            thinking.insert("thinkingLevel".into(), json!(level));
        } else {
            let cap = if id.contains("2.5-pro") || id.contains("gemini-3-pro-image") {
                32768u64
            } else {
                24576
            };
            let percent = match reasoning {
                Reasoning::None => 0,
                Reasoning::Minimal => 2,
                Reasoning::Low => 10,
                Reasoning::Medium => 30,
                Reasoning::High => 60,
                Reasoning::Xhigh => 90,
                Reasoning::Max => 95,
                Reasoning::ProviderDefault => unreachable!(),
            };
            let budget = ((65_536 * percent + 50) / 100).min(cap);
            thinking.insert("thinkingBudget".into(), json!(budget));
        }
    }
    if !thinking.is_empty() {
        generation.insert("thinkingConfig".into(), json!(thinking));
    }
    if let Some(options) = options {
        for key in [
            "topK",
            "topP",
            "frequencyPenalty",
            "presencePenalty",
            "stopSequences",
            "seed",
            "responseModalities",
            "mediaResolution",
            "imageConfig",
            "audioTimestamp",
        ] {
            if let Some(value) = options.get(key) {
                if !vertex
                    && family(&model_name(id), "gemini-2.5")
                    && matches!(key, "frequencyPenalty" | "presencePenalty")
                {
                    warnings.push(format!(
                        "{key} is unsupported on Gemini 2.5 Developer API models."
                    ));
                    continue;
                }
                generation.insert(key.into(), value.clone());
            }
        }
        for key in [
            "safetySettings",
            "cachedContent",
            "labels",
            "continuationToken",
        ] {
            if let Some(value) = options.get(key) {
                body.insert(key.into(), value.clone());
            }
        }
        if let Some(value) = options.get("serviceTier") {
            if vertex {
                warnings.push(
                    "Google serviceTier is unsupported on Vertex; use sharedRequestType instead."
                        .into(),
                );
            } else {
                body.insert("serviceTier".into(), value.clone());
            }
        }
    }
    if let Some(options) = options {
        if options
            .get("streamFunctionCallArguments")
            .and_then(|v| v.as_bool())
            == Some(true)
        {
            if vertex {
                return Err(ModelError::config(
                    "Native Vertex partial function-call streaming is not implemented.",
                ));
            }
            warnings.push("streamFunctionCallArguments is only supported by Vertex and is ignored on the Google Developer API.".into());
        }
        if !vertex
            && (options.contains_key("sharedRequestType") || options.contains_key("requestType"))
        {
            warnings.push("sharedRequestType and requestType are Vertex-only options and are ignored on the Google Developer API.".into());
        }
    }
    let mut tools = request.tools.clone();
    let mut json_tool = None;
    let mut choice = request.tool_choice.clone();
    if let Some(ResponseFormat::Json {
        schema,
        name: _,
        description,
    }) = &request.response_format
    {
        let gemini = id
            .to_ascii_lowercase()
            .split('/')
            .any(|part| part.starts_with("gemini-"));
        let fallback = gemini
            && schema.is_some()
            && tools.iter().any(|t| matches!(t, ToolSpec::Function { .. }))
            && (!modern || matches!(choice, Some(ToolChoice::Required | ToolChoice::Tool { .. })));
        if fallback {
            let mut name = "json".to_string();
            let mut suffix = 0;
            while tools.iter().any(|t| t.name() == name) {
                suffix += 1;
                name = format!("json_{suffix}");
            }
            tools.push(ToolSpec::function(
                &name,
                Some(
                    description
                        .clone()
                        .unwrap_or_else(|| "Respond with a JSON object.".into()),
                ),
                schema.clone().unwrap(),
            ));
            choice = Some(match choice {
                Some(ToolChoice::Tool { tool_name }) => ToolChoice::Tool { tool_name },
                Some(ToolChoice::None) => ToolChoice::Tool {
                    tool_name: name.clone(),
                },
                _ => ToolChoice::Required,
            });
            json_tool = Some(name);
        } else {
            generation.insert("responseMimeType".into(), json!("application/json"));
            if let Some(schema) = schema
                && options
                    .and_then(|o| o.get("structuredOutputs"))
                    .and_then(|v| v.as_bool())
                    != Some(false)
            {
                generation.insert("responseJsonSchema".into(), sanitize_schema(json!(schema)));
            }
        }
    }
    let mut declarations = Vec::new();
    let mut provider_tools = Vec::new();
    for tool in &tools {
        match tool {
            ToolSpec::Function {
                name,
                description,
                input_schema,
                ..
            } => {
                let mut declaration = json!({"name":name,"parametersJsonSchema":input_schema});
                if let Some(description) = description {
                    declaration["description"] = json!(description);
                }
                declarations.push(declaration);
            }
            ToolSpec::Provider { id, args, .. } => {
                let key = match id.as_str() {
                    "google.google_search" => "googleSearch",
                    "google.enterprise_web_search" => "enterpriseWebSearch",
                    "google.url_context" => "urlContext",
                    "google.code_execution" => "codeExecution",
                    "google.file_search" => "fileSearch",
                    "google.google_maps" => "googleMaps",
                    _ => {
                        return Err(ModelError::config(format!(
                            "Unsupported native Google provider tool: {id}"
                        )));
                    }
                };
                provider_tools.push(json!({key:args}));
            }
        }
    }
    if !provider_tools.is_empty() && !declarations.is_empty() && !modern {
        warnings.push("This Gemini generation does not support mixed function and provider tools; function tools are omitted.".into());
        declarations.clear();
    }
    let mixed = !provider_tools.is_empty() && !declarations.is_empty();
    if !declarations.is_empty() {
        provider_tools.push(json!({"functionDeclarations":declarations}));
    }
    if !provider_tools.is_empty() {
        body.insert("tools".into(), json!(provider_tools));
    }
    if choice.is_some() || mixed {
        let (mode, names) = match &choice {
            Some(ToolChoice::None) => ("NONE", None),
            Some(ToolChoice::Required) => ("ANY", None),
            Some(ToolChoice::Tool { tool_name }) => ("ANY", Some(vec![tool_name])),
            _ => (if mixed { "VALIDATED" } else { "AUTO" }, None),
        };
        let mut config = json!({"functionCallingConfig":{"mode":mode}});
        if let Some(names) = names {
            config["functionCallingConfig"]["allowedFunctionNames"] = json!(names);
        }
        if mixed && !vertex {
            config["includeServerSideToolInvocations"] = json!(true);
        }
        body.insert("toolConfig".into(), config);
    }
    body.insert("generationConfig".into(), json!(generation));
    Ok(Prepared {
        body,
        warnings,
        json_tool,
    })
}

// Visit schema positions only: instance data such as default/enum/example must remain opaque.
fn sanitize_schema(mut value: serde_json::Value) -> serde_json::Value {
    if let Some(values) = value.as_array_mut() {
        for child in values {
            *child = sanitize_schema(child.take());
        }
    }
    if let Some(map) = value.as_object_mut() {
        if let Some(constant) = map.remove("const") {
            map.insert("enum".into(), json!([constant]));
        }
        for key in ["properties", "$defs"] {
            if let Some(children) = map.get_mut(key).and_then(|v| v.as_object_mut()) {
                for child in children.values_mut() {
                    *child = sanitize_schema(child.take());
                }
            }
        }
        for key in ["items", "additionalProperties"] {
            if let Some(child) = map.get_mut(key) {
                *child = sanitize_schema(child.take());
            }
        }
        for key in ["anyOf", "oneOf"] {
            if let Some(children) = map.get_mut(key).and_then(|v| v.as_array_mut()) {
                for child in children {
                    *child = sanitize_schema(child.take());
                }
            }
        }
    }
    value
}
