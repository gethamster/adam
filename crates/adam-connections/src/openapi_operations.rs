//! Operation naming and description for OpenAPI connections
//! (`runtime/connections/openapi-operations.ts`).

use std::collections::HashSet;

use adam_protocol::{JsonObject, JsonValue};

use crate::openapi_schema::{OpenApiParameter, OpenApiRequestBody};
use crate::openapi_security::SecurityPlacement;

/// HTTP methods OpenAPI defines operations for.
pub const HTTP_METHODS: [HttpMethod; 7] = [
    HttpMethod::Get,
    HttpMethod::Put,
    HttpMethod::Post,
    HttpMethod::Delete,
    HttpMethod::Patch,
    HttpMethod::Head,
    HttpMethod::Options,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Put,
    Post,
    Delete,
    Patch,
    Head,
    Options,
}

impl HttpMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            HttpMethod::Get => "get",
            HttpMethod::Put => "put",
            HttpMethod::Post => "post",
            HttpMethod::Delete => "delete",
            HttpMethod::Patch => "patch",
            HttpMethod::Head => "head",
            HttpMethod::Options => "options",
        }
    }
    pub fn to_uppercase(self) -> String {
        self.as_str().to_uppercase()
    }
}

/// Internal descriptor for one resolved OpenAPI operation.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenApiOperation {
    pub tool_name: String,
    pub method: HttpMethod,
    pub path_template: String,
    pub description: String,
    pub parameters: Vec<OpenApiParameter>,
    pub request_body: Option<OpenApiRequestBody>,
    pub input_schema: JsonObject,
    pub security: Option<SecurityPlacement>,
}

/// Derives a tool name for an operation that is legal for model providers.
///
/// Provider tool-name rules only permit `[a-zA-Z0-9_-]`, so an `operationId` is sanitized
/// rather than used verbatim. Operations without one get a deterministic `<method>_<path>` name.
pub fn operation_name(operation: &JsonObject, method: HttpMethod, path_template: &str) -> String {
    if let Some(JsonValue::String(operation_id)) = operation.get("operationId")
        && !operation_id.is_empty()
    {
        let sanitized = sanitize_tool_name(operation_id);
        if !sanitized.is_empty() {
            return sanitized;
        }
    }
    let stripped: String = path_template
        .chars()
        .filter(|character| *character != '{' && *character != '}')
        .collect();
    let collapsed = collapse(&stripped, |character| character.is_ascii_alphanumeric());
    let sanitized_path = collapsed.trim_matches('_').to_string();
    sanitize_tool_name(&format!("{}_{sanitized_path}", method.as_str()))
}

const MAX_TOOL_NAME_LENGTH: usize = 64;

/// Coerces an arbitrary string into a provider-legal tool name (`[a-zA-Z0-9_-]`, <= 64).
fn sanitize_tool_name(name: &str) -> String {
    let collapsed = collapse(name, |character| {
        character.is_ascii_alphanumeric() || character == '_' || character == '-'
    });
    let trimmed = collapsed.trim_matches(|character| character == '_' || character == '-');
    trimmed.chars().take(MAX_TOOL_NAME_LENGTH).collect()
}

/// Replaces every maximal run of characters rejected by `keep` with a single `_`.
fn collapse(value: &str, keep: impl Fn(char) -> bool) -> String {
    let mut out = String::with_capacity(value.len());
    let mut in_run = false;
    for character in value.chars() {
        if keep(character) {
            out.push(character);
            in_run = false;
        } else if !in_run {
            out.push('_');
            in_run = true;
        }
    }
    out
}

/// Disambiguates a tool name against names already used in the same connection.
pub fn unique_name(name: &str, used: &mut HashSet<String>) -> String {
    let mut candidate = name.to_string();
    let mut suffix = 2;
    while used.contains(&candidate) {
        let ending = format!("_{suffix}");
        let base: String = name
            .chars()
            .take(MAX_TOOL_NAME_LENGTH - ending.len())
            .collect();
        candidate = format!("{base}{ending}");
        suffix += 1;
    }
    used.insert(candidate.clone());
    candidate
}

/// Picks a human description for an operation, preferring `summary` over `description`.
pub fn operation_description(operation: &JsonObject) -> String {
    if let Some(JsonValue::String(summary)) = operation.get("summary")
        && !summary.is_empty()
    {
        return summary.clone();
    }
    match operation.get("description") {
        Some(JsonValue::String(description)) => description.clone(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().expect("object").clone()
    }

    #[test]
    fn uses_a_sanitized_operation_id() {
        assert_eq!(
            operation_name(
                &object(json!({ "operationId": "get.projects/v2" })),
                HttpMethod::Get,
                "/p"
            ),
            "get_projects_v2"
        );
    }

    #[test]
    fn synthesizes_a_name_from_the_method_and_path() {
        assert_eq!(
            operation_name(&object(json!({})), HttpMethod::Get, "/projects/{id}/files"),
            "get_projects_id_files"
        );
    }

    #[test]
    fn falls_back_when_an_operation_id_sanitizes_to_nothing() {
        assert_eq!(
            operation_name(
                &object(json!({ "operationId": "///" })),
                HttpMethod::Post,
                "/a"
            ),
            "post_a"
        );
    }

    #[test]
    fn truncates_a_long_name_to_sixty_four_characters() {
        let long = "a".repeat(100);
        let name = operation_name(
            &object(json!({ "operationId": long })),
            HttpMethod::Get,
            "/a",
        );
        assert_eq!(name.len(), 64);
    }

    #[test]
    fn disambiguates_repeated_names() {
        let mut used = HashSet::new();
        assert_eq!(unique_name("list", &mut used), "list");
        assert_eq!(unique_name("list", &mut used), "list_2");
        assert_eq!(unique_name("list", &mut used), "list_3");
    }

    #[test]
    fn collision_suffixes_stay_within_the_sixty_four_character_limit() {
        let base = "a".repeat(64);
        let mut used = HashSet::from([base.clone(), format!("{}_2", "a".repeat(62))]);
        let names: Vec<_> = (0..9).map(|_| unique_name(&base, &mut used)).collect();
        assert_eq!(names[0], format!("{}_3", "a".repeat(62)));
        assert_eq!(names[8], format!("{}_11", "a".repeat(61)));
        assert!(names.iter().all(|name| name.len() <= 64));
        assert_eq!(names.iter().collect::<HashSet<_>>().len(), 9);
    }

    #[test]
    fn prefers_summary_over_description() {
        assert_eq!(
            operation_description(&object(
                json!({ "summary": "Lists projects", "description": "long" })
            )),
            "Lists projects"
        );
        assert_eq!(
            operation_description(&object(json!({ "description": "long" }))),
            "long"
        );
        assert_eq!(operation_description(&object(json!({}))), "");
    }
}
