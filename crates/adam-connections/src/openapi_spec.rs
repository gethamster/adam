//! Parsing a fetched OpenAPI document and picking its base URL
//! (`runtime/connections/openapi-spec.ts`).

use adam_definitions::connection::OpenApiSpecSource;
use adam_protocol::JsonValue;

/// Parses a fetched spec body as either JSON or YAML.
///
/// JSON is tried first (the common case and fastest path); on a parse failure the body is
/// treated as YAML. eve's YAML loader routes through its `gray-matter` port
/// (`internal/helpers/gray-matter.ts`), which rejects a `---js`/`---javascript` frontmatter fence
/// instead of evaluating it; a spec body that opens with one is rejected here the same way before
/// any YAML parse is attempted (adam never evaluates a code-capable frontmatter engine, so there
/// is no side effect to guard against beyond returning this error).
pub fn parse_spec_document(text: &str) -> Result<JsonValue, String> {
    if let Ok(value) = serde_json::from_str::<JsonValue>(text) {
        return Ok(value);
    }
    let body = text.strip_prefix('\u{feff}').unwrap_or(text);
    if let Some(language) = frontmatter_fence_language(body)
        && (language.eq_ignore_ascii_case("js") || language.eq_ignore_ascii_case("javascript"))
    {
        return Err("JavaScript frontmatter is not supported.".to_string());
    }
    serde_yaml::from_str::<JsonValue>(body).map_err(|error| error.to_string())
}

/// Returns the language tag of a leading frontmatter fence (`---js` → `Some("js")`), or `None`
/// when the body does not open with one (eve's `gray-matter` fence/language detection, narrowed
/// to just the language tag adam needs to reject).
fn frontmatter_fence_language(body: &str) -> Option<&str> {
    let rest = body.strip_prefix("---")?;
    // A run of more than three dashes is not a frontmatter delimiter.
    if rest.starts_with('-') {
        return None;
    }
    let line_end = rest.find(['\r', '\n']).unwrap_or(rest.len());
    let language = rest[..line_end].trim();
    if language.is_empty() {
        None
    } else {
        Some(language)
    }
}

/// Picks a base URL from an OpenAPI document.
///
/// OpenAPI 3.x documents use `servers`; Swagger 2.0 documents use `schemes`/`host`/`basePath`.
/// Returns `None` when neither shape yields an absolute HTTP(S) URL.
pub fn extract_server_url(
    document: &JsonValue,
    spec_source: Option<&OpenApiSpecSource>,
) -> Option<String> {
    extract_openapi_server_url(document, spec_source)
        .or_else(|| extract_swagger_base_url(document, spec_source))
}

fn spec_url(spec_source: Option<&OpenApiSpecSource>) -> Option<url::Url> {
    match spec_source {
        Some(OpenApiSpecSource::Url(url)) => url::Url::parse(url).ok(),
        _ => None,
    }
}

/// Returns the first OpenAPI 3.x server whose URL resolves to an absolute `http(s)` origin.
fn extract_openapi_server_url(
    document: &JsonValue,
    spec_source: Option<&OpenApiSpecSource>,
) -> Option<String> {
    let servers = document.get("servers")?.as_array()?;
    for server in servers {
        let Some(server) = server.as_object() else {
            continue;
        };
        let Some(raw) = server.get("url").and_then(JsonValue::as_str) else {
            continue;
        };
        if raw.is_empty() {
            continue;
        }
        let url = match server.get("variables") {
            Some(JsonValue::Object(variables)) => substitute_server_variables(raw, variables),
            _ => raw.to_string(),
        };
        if url.starts_with("http://") || url.starts_with("https://") {
            return Some(url);
        }
        if let Some(base) = spec_url(spec_source)
            && let Ok(joined) = base.join(&url)
        {
            return Some(joined.to_string());
        }
    }
    None
}

/// Builds the Swagger 2.0 base URL from `schemes`, `host`, and `basePath`.
fn extract_swagger_base_url(
    document: &JsonValue,
    spec_source: Option<&OpenApiSpecSource>,
) -> Option<String> {
    let base_path = document
        .get("basePath")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let host = document
        .get("host")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let spec_url = spec_url(spec_source);
    let scheme = extract_swagger_scheme(document)
        .or_else(|| spec_url.as_ref().map(|url| url.scheme().to_string()))
        .unwrap_or_else(|| "https".to_string());

    if !host.is_empty() {
        return Some(format!(
            "{scheme}://{host}{}",
            normalize_base_path(base_path)
        ));
    }

    let spec_url = spec_url?;
    let normalized = normalize_base_path(base_path);
    let origin = format!(
        "{}://{}",
        spec_url.scheme(),
        spec_url.host_str().map(|host| match spec_url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        })?
    );
    let joined = url::Url::parse(&origin)
        .ok()?
        .join(if normalized.is_empty() {
            "/"
        } else {
            &normalized
        })
        .ok()?;
    let text = joined.to_string();
    Some(if text.ends_with('/') && normalized.is_empty() {
        text[..text.len() - 1].to_string()
    } else {
        text
    })
}

/// Picks the first HTTP(S) scheme from a Swagger 2.0 `schemes` array.
fn extract_swagger_scheme(document: &JsonValue) -> Option<String> {
    let schemes = document.get("schemes")?.as_array()?;
    schemes
        .iter()
        .filter_map(JsonValue::as_str)
        .find(|scheme| *scheme == "https" || *scheme == "http")
        .map(str::to_string)
}

fn normalize_base_path(base_path: &str) -> String {
    let trimmed = base_path.trim();
    if trimmed.is_empty() || trimmed == "/" {
        return String::new();
    }
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

/// Replaces `{name}` placeholders in a server URL with each variable's `default`.
fn substitute_server_variables(url: &str, variables: &adam_protocol::JsonObject) -> String {
    let mut out = String::with_capacity(url.len());
    let mut rest = url;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let Some(end) = rest[start..].find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        let end = start + end;
        let name = &rest[start + 1..end];
        match variables
            .get(name)
            .and_then(|variable| variable.get("default"))
            .and_then(JsonValue::as_str)
        {
            Some(default) => out.push_str(default),
            None => out.push_str(&rest[start..=end]),
        }
        rest = &rest[end + 1..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn url_source(url: &str) -> OpenApiSpecSource {
        OpenApiSpecSource::Url(url.to_string())
    }

    #[test]
    fn parses_a_json_document() {
        assert_eq!(
            parse_spec_document("{\"openapi\":\"3.0.0\"}").expect("parsed"),
            json!({ "openapi": "3.0.0" })
        );
    }

    #[test]
    fn parses_a_yaml_document() {
        let parsed = parse_spec_document("openapi: 3.0.0\npaths: {}\n").expect("parsed");
        assert_eq!(parsed.get("openapi"), Some(&json!("3.0.0")));
    }

    #[test]
    fn rejects_a_body_that_is_neither() {
        assert!(parse_spec_document("\t- : : :\n\tnope").is_err());
    }

    #[test]
    fn does_not_evaluate_a_javascript_frontmatter_fence() {
        let body = "---js\n(globalThis.eve_openapi_spec_js_marker = true)\n---\n";
        let error = parse_spec_document(body).expect_err("js frontmatter is rejected");
        assert!(
            error.contains("JavaScript frontmatter is not supported"),
            "{error}"
        );
    }

    #[test]
    fn prefers_the_first_absolute_server() {
        let document =
            json!({ "servers": [{ "url": "/api" }, { "url": "https://api.example.com" }] });
        assert_eq!(
            extract_server_url(&document, None),
            Some("https://api.example.com".to_string())
        );
    }

    #[test]
    fn substitutes_server_variables_from_their_defaults() {
        let document = json!({ "servers": [{
            "url": "https://{region}.example.com/{version}",
            "variables": { "region": { "default": "eu" }, "version": { "default": "v2" } },
        }] });
        assert_eq!(
            extract_server_url(&document, None),
            Some("https://eu.example.com/v2".to_string())
        );
    }

    #[test]
    fn leaves_a_placeholder_without_a_default_in_place() {
        let document = json!({ "servers": [{
            "url": "https://{region}.example.com",
            "variables": { "region": {} },
        }] });
        assert_eq!(
            extract_server_url(&document, None),
            Some("https://{region}.example.com".to_string())
        );
    }

    #[test]
    fn resolves_a_relative_server_against_the_spec_url() {
        let document = json!({ "servers": [{ "url": "/api/v3" }] });
        assert_eq!(
            extract_server_url(
                &document,
                Some(&url_source("https://example.com/openapi.json"))
            ),
            Some("https://example.com/api/v3".to_string())
        );
    }

    #[test]
    fn builds_a_swagger_base_url_from_host_and_base_path() {
        let document =
            json!({ "schemes": ["https"], "host": "api.example.com", "basePath": "/v1" });
        assert_eq!(
            extract_server_url(&document, None),
            Some("https://api.example.com/v1".to_string())
        );
    }

    #[test]
    fn defaults_the_swagger_scheme_to_https() {
        let document = json!({ "host": "api.example.com" });
        assert_eq!(
            extract_server_url(&document, None),
            Some("https://api.example.com".to_string())
        );
    }

    #[test]
    fn falls_back_to_the_spec_origin_when_swagger_has_no_host() {
        let document = json!({ "basePath": "/v1" });
        assert_eq!(
            extract_server_url(
                &document,
                Some(&url_source("https://example.com/swagger.json"))
            ),
            Some("https://example.com/v1".to_string())
        );
    }

    #[test]
    fn returns_none_when_no_base_url_can_be_derived() {
        assert_eq!(extract_server_url(&json!({ "paths": {} }), None), None);
    }
}
