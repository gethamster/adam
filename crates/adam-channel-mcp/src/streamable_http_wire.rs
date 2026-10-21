//! MCP 2026-07-28 envelope and response codecs. Legacy replies keep their original shape.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

const CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const SERVER_INFO: &str = "io.modelcontextprotocol/serverInfo";
const CLIENT_INFO: &str = "io.modelcontextprotocol/clientInfo";

pub(super) struct Envelope {
    pub modern: bool,
    pub client_capabilities: Option<JsonValue>,
    pub meta: Option<JsonObject<String, JsonValue>>,
}

pub(super) fn validate_request<'a>(
    request: &ChannelRequest,
    message: &JsonObject<String, JsonValue>,
    id: &JsonValue,
    schema: impl Fn(&str) -> Option<&'a JsonObject<String, JsonValue>>,
) -> Result<Envelope, Box<ChannelResponse>> {
    if message.get("jsonrpc") != Some(&json!("2.0"))
        || message
            .get("id")
            .is_some_and(|id| !id.is_string() && !id.is_number())
    {
        return Err(Box::new(invalid_request_response(id.clone())));
    }
    let params = message.get("params");
    if params.is_some_and(|params| !params.is_object()) {
        return Err(invalid_params(id, "params must be an object"));
    }
    let meta = params.and_then(|p| p.get("_meta"));
    if meta.is_some_and(|meta| !meta.is_object()) {
        return Err(invalid_params(id, "_meta must be an object"));
    }
    let meta = meta.and_then(JsonValue::as_object);
    let body_version = meta.and_then(|m| m.get(PROTOCOL_VERSION_META_KEY));
    let header_version = request.header("mcp-protocol-version");
    let modern = body_version.is_some() || header_version == Some(MCP_PROTOCOL_VERSION);
    if modern && message.contains_key("id") {
        let Some(version) = body_version.and_then(JsonValue::as_str) else {
            return Err(invalid_params(
                id,
                "A modern request requires protocol version metadata",
            ));
        };
        if version != MCP_PROTOCOL_VERSION {
            return Err(unsupported_version(id, json!(version)));
        }
        if !meta
            .and_then(|m| m.get(CLIENT_CAPABILITIES))
            .is_some_and(JsonValue::is_object)
        {
            return Err(invalid_params(
                id,
                "A modern request requires clientCapabilities metadata",
            ));
        }
        if meta.and_then(|m| m.get(CLIENT_INFO)).is_some_and(|info| {
            !info.is_object() || !info["name"].is_string() || !info["version"].is_string()
        }) {
            return Err(invalid_params(
                id,
                "clientInfo must contain a name and version",
            ));
        }
    }
    if let Some(version) = header_version
        && !SUPPORTED_PROTOCOL_VERSIONS.contains(&version)
    {
        return Err(unsupported_version(id, json!(version)));
    }
    if modern {
        validate_headers(request, message, schema).map_err(|reason| mismatch(id, &reason))?;
    }
    Ok(Envelope {
        modern,
        client_capabilities: modern
            .then(|| meta.and_then(|m| m.get(CLIENT_CAPABILITIES)).cloned())
            .flatten(),
        meta: meta.map(|meta| {
            meta.iter()
                .filter(|(key, _)| !key.starts_with("io.modelcontextprotocol/"))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        }),
    })
}

fn invalid_params(id: &JsonValue, message: &str) -> Box<ChannelResponse> {
    Box::new(json_rpc_error(
        id.clone(),
        StatusCode::BAD_REQUEST,
        -32602,
        message,
        None,
    ))
}

fn unsupported_version(id: &JsonValue, requested: JsonValue) -> Box<ChannelResponse> {
    Box::new(json_rpc_error(
        id.clone(),
        StatusCode::BAD_REQUEST,
        -32022,
        "Unsupported protocol version",
        Some(json!({"requested":requested, "supported":SUPPORTED_PROTOCOL_VERSIONS})),
    ))
}

fn mismatch(id: &JsonValue, reason: &str) -> Box<ChannelResponse> {
    Box::new(json_rpc_error(
        id.clone(),
        StatusCode::BAD_REQUEST,
        -32020,
        &format!("Header mismatch: {reason}"),
        None,
    ))
}

fn validate_headers<'a>(
    request: &ChannelRequest,
    message: &JsonObject<String, JsonValue>,
    schema: impl Fn(&str) -> Option<&'a JsonObject<String, JsonValue>>,
) -> Result<(), String> {
    let method = message["method"]
        .as_str()
        .expect("method already validated");
    if request.header("mcp-protocol-version") != Some(MCP_PROTOCOL_VERSION) {
        return Err(
            "the required MCP-Protocol-Version header is absent or disagrees with the envelope"
                .into(),
        );
    }
    compare_header(request, "mcp-method", Some(method))?;
    let params = message.get("params");
    let key = match method {
        "tools/call" | "prompts/get" => Some("name"),
        "resources/read" => Some("uri"),
        _ => None,
    };
    if let Some(key) = key {
        compare_header(
            request,
            "mcp-name",
            params.and_then(|p| p.get(key)).and_then(JsonValue::as_str),
        )?;
    }
    if method == "tools/call"
        && let Some(name) = params
            .and_then(|p| p.get("name"))
            .and_then(JsonValue::as_str)
        && let Some(schema) = schema(name)
    {
        validate_parameter_headers(
            request,
            &JsonValue::Object(schema.clone()),
            params.and_then(|p| p.get("arguments")),
        )?;
    }
    Ok(())
}

fn compare_header(
    request: &ChannelRequest,
    name: &str,
    expected: Option<&str>,
) -> Result<(), String> {
    let actual = request.header(name).map(decode_header).transpose()?;
    if actual.as_deref() != expected {
        // Do not echo argument/header contents: these can carry credentials or personal data.
        return Err(format!("{name} does not match its request body field"));
    }
    Ok(())
}

fn decode_header(raw: &str) -> Result<String, String> {
    if let Some(encoded) = raw
        .strip_prefix("=?base64?")
        .and_then(|s| s.strip_suffix("?="))
    {
        let bytes = STANDARD
            .decode(encoded)
            .map_err(|_| "Invalid Base64 header value")?;
        String::from_utf8(bytes).map_err(|_| "Invalid UTF-8 header value".into())
    } else if raw.is_ascii()
        && raw
            .bytes()
            .all(|b| b == b'\t' || (0x20..=0x7e).contains(&b))
    {
        Ok(raw.to_owned())
    } else {
        Err("Invalid header value characters".into())
    }
}

fn validate_parameter_headers(
    request: &ChannelRequest,
    schema: &JsonValue,
    arguments: Option<&JsonValue>,
) -> Result<(), String> {
    let Some(properties) = schema.get("properties").and_then(JsonValue::as_object) else {
        return Ok(());
    };
    for (property, definition) in properties {
        let argument = arguments.and_then(|arguments| arguments.get(property));
        if let Some(header) = definition.get("x-mcp-header").and_then(JsonValue::as_str) {
            let name = format!("mcp-param-{header}");
            let expected = match argument {
                None | Some(JsonValue::Null) => None,
                Some(JsonValue::String(value)) => Some(value.clone()),
                Some(JsonValue::Bool(value)) => Some(value.to_string()),
                Some(JsonValue::Number(value)) if value.is_i64() || value.is_u64() => {
                    Some(value.to_string())
                }
                Some(_) => return Err(format!("{name} requires a primitive argument")),
            };
            compare_header(request, &name, expected.as_deref())?;
        }
        validate_parameter_headers(request, definition, argument)?;
    }
    Ok(())
}

pub(super) fn response(
    mut message: JsonValue,
    modern: bool,
    method: &str,
    server_info: JsonValue,
) -> JsonValue {
    let Some(result) = message.get_mut("result").and_then(JsonValue::as_object_mut) else {
        return message;
    };
    if modern {
        result.insert("resultType".into(), json!("complete"));
        let meta = result.entry("_meta").or_insert(json!({}));
        if let Some(meta) = meta.as_object_mut() {
            meta.insert(SERVER_INFO.into(), server_info);
        }
        if [
            "server/discover",
            "tools/list",
            "resources/list",
            "resources/read",
            "resources/templates/list",
        ]
        .contains(&method)
        {
            result.insert("cacheScope".into(), json!("private"));
            result.insert("ttlMs".into(), json!(300000));
        }
        if method == "server/discover" {
            result.remove("serverInfo");
            result.insert("supportedVersions".into(), json!([MCP_PROTOCOL_VERSION]));
        }
    } else {
        result.remove("resultType");
        result.remove("cacheScope");
        result.remove("ttlMs");
        if let Some(value) = result.get("structuredContent")
            && !value.is_object()
        {
            result.insert("structuredContent".into(), json!({"result":value}));
        }
    }
    message
}
