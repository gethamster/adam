//! RFC 9728 protected-resource metadata for an MCP endpoint (`internal/mcp/protected-resource.ts`).

use adam_protocol::{JsonObject, JsonValue};

/// Options for [`create_mcp_protected_resource_metadata`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct McpProtectedResourceMetadataOptions {
    pub authorization_servers: Vec<String>,
    pub resource: String,
    pub scopes_supported: Option<Vec<String>>,
}

/// Creates RFC 9728 protected-resource metadata for an MCP endpoint.
pub fn create_mcp_protected_resource_metadata(
    options: McpProtectedResourceMetadataOptions,
) -> JsonObject {
    let mut metadata = JsonObject::new();
    metadata.insert(
        "authorization_servers".into(),
        JsonValue::Array(
            options
                .authorization_servers
                .into_iter()
                .map(JsonValue::String)
                .collect(),
        ),
    );
    metadata.insert("resource".into(), JsonValue::String(options.resource));
    if let Some(scopes) = options.scopes_supported {
        metadata.insert(
            "scopes_supported".into(),
            JsonValue::Array(scopes.into_iter().map(JsonValue::String).collect()),
        );
    }
    metadata
}

/// Creates the RFC 9728 bearer discovery challenge for an MCP resource.
pub fn create_mcp_resource_challenge(
    resource_metadata_url: &str,
    scopes: Option<&[String]>,
) -> String {
    let mut parameters = vec![format!(
        "resource_metadata=\"{}\"",
        escape_auth_challenge_parameter(resource_metadata_url)
    )];
    if let Some(scopes) = scopes.filter(|scopes| !scopes.is_empty()) {
        parameters.push(format!(
            "scope=\"{}\"",
            escape_auth_challenge_parameter(&scopes.join(" "))
        ));
    }
    format!("Bearer {}", parameters.join(", "))
}

/// Escapes a quoted `WWW-Authenticate` parameter value (`channels/auth.ts`).
pub fn escape_auth_challenge_parameter(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn creates_metadata_without_scopes() {
        let metadata =
            create_mcp_protected_resource_metadata(McpProtectedResourceMetadataOptions {
                authorization_servers: vec!["https://idp.example".into()],
                resource: "https://agent.example/mcp".into(),
                scopes_supported: None,
            });
        assert_eq!(
            JsonValue::Object(metadata),
            json!({
                "authorization_servers": ["https://idp.example"],
                "resource": "https://agent.example/mcp",
            })
        );
    }

    #[test]
    fn includes_supported_scopes_when_provided() {
        let metadata =
            create_mcp_protected_resource_metadata(McpProtectedResourceMetadataOptions {
                authorization_servers: vec!["https://idp.example".into()],
                resource: "https://agent.example/mcp".into(),
                scopes_supported: Some(vec!["read".into(), "write".into()]),
            });
        assert_eq!(
            metadata.get("scopes_supported"),
            Some(&json!(["read", "write"]))
        );
    }

    #[test]
    fn builds_a_bearer_challenge_with_the_metadata_url() {
        assert_eq!(
            create_mcp_resource_challenge("https://agent.example/.well-known/x", None),
            "Bearer resource_metadata=\"https://agent.example/.well-known/x\""
        );
    }

    #[test]
    fn includes_a_space_separated_scope_list() {
        assert_eq!(
            create_mcp_resource_challenge(
                "https://agent.example/.well-known/x",
                Some(&["read".to_string(), "write".to_string()])
            ),
            "Bearer resource_metadata=\"https://agent.example/.well-known/x\", scope=\"read write\""
        );
    }

    #[test]
    fn escapes_quotes_and_backslashes() {
        assert_eq!(escape_auth_challenge_parameter("a\"b\\c"), "a\\\"b\\\\c");
    }
}
