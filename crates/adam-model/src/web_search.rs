//! Provider-managed web search (`harness/provider-tools.ts`, `harness/provider-tool-schemas.ts`).

use adam_definitions::tool::WebSearchProvider;
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

use crate::types::ToolSpec;

pub const WEB_SEARCH_TOOL_NAME: &str = "web_search";

/// The provider backend resolved for one web search tool invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WebSearchBackend {
    Anthropic,
    Exa,
    Google,
    OpenAi,
    Parallel,
}

impl WebSearchBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            WebSearchBackend::Anthropic => "anthropic",
            WebSearchBackend::Exa => "exa",
            WebSearchBackend::Google => "google",
            WebSearchBackend::OpenAi => "openai",
            WebSearchBackend::Parallel => "parallel",
        }
    }
}

/// Maps an upstream provider tool type back to the framework tool that injected it.
pub fn resolve_framework_tool_from_upstream_type(upstream_type: &str) -> Option<&'static str> {
    match upstream_type {
        "web_search_20250305" => Some(WEB_SEARCH_TOOL_NAME),
        _ => None,
    }
}

/// Determines the web search backend for a model: gateway models use the configured search
/// provider, direct OpenAI/Anthropic/Google models use their native search.
pub fn resolve_web_search_backend(
    model_id: &str,
    is_source_backed: bool,
    gateway_provider: WebSearchProvider,
) -> Option<WebSearchBackend> {
    if !is_source_backed {
        return Some(match gateway_provider {
            WebSearchProvider::Exa => WebSearchBackend::Exa,
            WebSearchProvider::Parallel => WebSearchBackend::Parallel,
        });
    }
    let provider_id = model_id.split('/').next().unwrap_or("");
    if provider_id == "openai" || provider_id.starts_with("openai.") {
        return Some(WebSearchBackend::OpenAi);
    }
    if provider_id == "anthropic" || provider_id.starts_with("anthropic.") {
        return Some(WebSearchBackend::Anthropic);
    }
    if provider_id.starts_with("google.") {
        return Some(WebSearchBackend::Google);
    }
    None
}

/// Constructs the provider tool spec for web search.
pub fn resolve_web_search_provider_tool(backend: WebSearchBackend) -> ToolSpec {
    let (id, args) = match backend {
        WebSearchBackend::OpenAi => ("openai.web_search", json!({})),
        WebSearchBackend::Anthropic => ("anthropic.web_search_20250305", json!({})),
        WebSearchBackend::Google => ("google.google_search", json!({})),
        WebSearchBackend::Exa => (
            "gateway.exa_search",
            json!({ "contents": { "highlights": { "maxCharacters": 1000 } }, "numResults": 10 }),
        ),
        WebSearchBackend::Parallel => ("gateway.parallel_search", json!({})),
    };
    ToolSpec::Provider {
        name: WEB_SEARCH_TOOL_NAME.to_string(),
        id: id.to_string(),
        args: args.as_object().cloned().unwrap_or_default(),
        provider_options: None,
    }
}

/// Activity label for a web search action input.
pub fn resolve_web_search_activity_label(input: &JsonValue) -> String {
    let Some(record) = input.as_object() else {
        return "Search".to_string();
    };
    let action = record.get("action").and_then(JsonValue::as_object);
    let provider_detail =
        action.and_then(
            |action| match action.get("queries").and_then(JsonValue::as_array) {
                Some(queries) => queries
                    .iter()
                    .find_map(JsonValue::as_str)
                    .map(str::to_string),
                None => action
                    .get("query")
                    .or_else(|| action.get("url"))
                    .or_else(|| action.get("pattern"))
                    .and_then(detail_text),
            },
        );
    let detail = record
        .get("query")
        .or_else(|| record.get("objective"))
        .or_else(|| record.get("search_query"))
        .or_else(|| record.get("searchQuery"))
        .and_then(detail_text)
        .or(provider_detail);
    match detail {
        Some(detail) if !detail.trim().is_empty() => format!("Search {}", detail.trim()),
        _ => "Search".to_string(),
    }
}

fn detail_text(value: &JsonValue) -> Option<String> {
    match value {
        JsonValue::String(text) => Some(text.clone()),
        JsonValue::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn object(value: JsonValue) -> JsonObject {
    match value {
        JsonValue::Object(object) => object,
        _ => unreachable!("schema literals are objects"),
    }
}

/// Output schema for the provider-managed web search tool of `backend`.
pub fn resolve_web_search_output_schema(backend: WebSearchBackend) -> JsonObject {
    match backend {
        WebSearchBackend::Anthropic => web_search_anthropic_output_schema(),
        WebSearchBackend::Exa => web_search_exa_output_schema(),
        WebSearchBackend::Google => web_search_google_output_schema(),
        WebSearchBackend::OpenAi => web_search_openai_output_schema(),
        WebSearchBackend::Parallel => web_search_parallel_output_schema(),
    }
}

pub fn web_search_openai_output_schema() -> JsonObject {
    object(json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "additionalProperties": false,
        "properties": {
            "action": {
                "oneOf": [
                    {
                        "additionalProperties": false,
                        "properties": {
                            "queries": { "items": { "type": "string" }, "type": "array" },
                            "query": { "type": "string" },
                            "type": { "const": "search", "type": "string" }
                        },
                        "required": ["type"],
                        "type": "object"
                    },
                    {
                        "additionalProperties": false,
                        "properties": {
                            "type": { "const": "openPage", "type": "string" },
                            "url": { "anyOf": [{ "type": "string" }, { "type": "null" }] }
                        },
                        "required": ["type"],
                        "type": "object"
                    },
                    {
                        "additionalProperties": false,
                        "properties": {
                            "pattern": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                            "type": { "const": "findInPage", "type": "string" },
                            "url": { "anyOf": [{ "type": "string" }, { "type": "null" }] }
                        },
                        "required": ["type"],
                        "type": "object"
                    }
                ]
            },
            "sources": {
                "items": {
                    "oneOf": [
                        {
                            "additionalProperties": false,
                            "properties": {
                                "type": { "const": "url", "type": "string" },
                                "url": { "type": "string" }
                            },
                            "required": ["type", "url"],
                            "type": "object"
                        },
                        {
                            "additionalProperties": false,
                            "properties": {
                                "name": { "type": "string" },
                                "type": { "const": "api", "type": "string" }
                            },
                            "required": ["type", "name"],
                            "type": "object"
                        }
                    ]
                },
                "type": "array"
            }
        },
        "type": "object"
    }))
}

pub fn web_search_anthropic_output_schema() -> JsonObject {
    object(json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "items": {
            "additionalProperties": false,
            "properties": {
                "encryptedContent": { "type": "string" },
                "pageAge": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                "title": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                "type": { "const": "web_search_result", "type": "string" },
                "url": { "type": "string" }
            },
            "required": ["url", "title", "pageAge", "encryptedContent", "type"],
            "type": "object"
        },
        "type": "array"
    }))
}

pub fn web_search_google_output_schema() -> JsonObject {
    object(json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "additionalProperties": false,
        "properties": {},
        "type": "object"
    }))
}

pub fn web_search_exa_output_schema() -> JsonObject {
    object(json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "anyOf": [
            {
                "properties": {
                    "costDollars": {
                        "additionalProperties": false,
                        "properties": {
                            "search": { "additionalProperties": { "type": "number" }, "type": "object" },
                            "total": { "type": "number" }
                        },
                        "type": "object"
                    },
                    "requestId": { "type": "string" },
                    "resolvedSearchType": { "type": "string" },
                    "results": {
                        "items": {
                            "properties": {
                                "author": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                                "entities": {
                                    "items": {
                                        "properties": {
                                            "id": { "type": "string" },
                                            "properties": { "type": "object" },
                                            "type": { "type": "string" },
                                            "version": { "type": "number" }
                                        },
                                        "required": ["id", "type", "version", "properties"],
                                        "type": "object"
                                    },
                                    "type": "array"
                                },
                                "extras": {
                                    "additionalProperties": false,
                                    "properties": {
                                        "imageLinks": { "items": { "type": "string" }, "type": "array" },
                                        "links": { "items": { "type": "string" }, "type": "array" }
                                    },
                                    "type": "object"
                                },
                                "favicon": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                                "highlightScores": { "items": { "type": "number" }, "type": "array" },
                                "highlights": { "items": { "type": "string" }, "type": "array" },
                                "id": { "type": "string" },
                                "image": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                                "publishedDate": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                                "score": { "anyOf": [{ "type": "number" }, { "type": "null" }] },
                                "subpages": { "items": {}, "type": "array" },
                                "summary": { "type": "string" },
                                "text": { "type": "string" },
                                "title": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                                "url": { "type": "string" }
                            },
                            "required": ["url", "id"],
                            "type": "object"
                        },
                        "type": "array"
                    },
                    "searchTime": { "type": "number" },
                    "searchType": { "type": "string" }
                },
                "required": ["requestId", "results"],
                "type": "object"
            },
            {
                "additionalProperties": false,
                "properties": {
                    "error": {
                        "enum": ["api_error", "rate_limit", "timeout", "invalid_input", "configuration_error", "execution_error", "unknown"],
                        "type": "string"
                    },
                    "message": { "type": "string" },
                    "statusCode": { "type": "number" }
                },
                "required": ["error", "message"],
                "type": "object"
            }
        ]
    }))
}

pub fn web_search_parallel_output_schema() -> JsonObject {
    object(json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "anyOf": [
            {
                "additionalProperties": false,
                "properties": {
                    "results": {
                        "items": {
                            "additionalProperties": false,
                            "properties": {
                                "excerpt": { "type": "string" },
                                "publishDate": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                                "relevanceScore": { "type": "number" },
                                "title": { "type": "string" },
                                "url": { "type": "string" }
                            },
                            "required": ["url", "title", "excerpt"],
                            "type": "object"
                        },
                        "type": "array"
                    },
                    "searchId": { "type": "string" }
                },
                "required": ["searchId", "results"],
                "type": "object"
            },
            {
                "additionalProperties": false,
                "properties": {
                    "error": {
                        "enum": ["api_error", "rate_limit", "timeout", "invalid_input", "configuration_error", "unknown"],
                        "type": "string"
                    },
                    "message": { "type": "string" },
                    "statusCode": { "type": "number" }
                },
                "required": ["error", "message"],
                "type": "object"
            }
        ]
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_backends() {
        assert_eq!(
            resolve_web_search_backend("anthropic/claude-sonnet-5", false, WebSearchProvider::Exa),
            Some(WebSearchBackend::Exa)
        );
        assert_eq!(
            resolve_web_search_backend("openai/gpt-5.6", true, WebSearchProvider::Exa),
            Some(WebSearchBackend::OpenAi)
        );
        assert_eq!(
            resolve_web_search_backend("mistral/large", true, WebSearchProvider::Parallel),
            None
        );
    }

    #[test]
    fn labels_searches() {
        assert_eq!(
            resolve_web_search_activity_label(&json!({"query": "rust"})),
            "Search rust"
        );
        assert_eq!(
            resolve_web_search_activity_label(&json!({"action": {"queries": ["a", "b"]}})),
            "Search a"
        );
        assert_eq!(resolve_web_search_activity_label(&json!(null)), "Search");
    }
}
