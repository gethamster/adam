//! RFC 9728 OAuth protected-resource metadata and the bearer discovery challenge
//! (`internal/mcp/protected-resource.ts`).

use serde_json::{Map, Value as JsonValue, json};

use adam_channel_auth::escape_auth_challenge_parameter;

/// Input to [`create_mcp_protected_resource_metadata`].
pub struct McpProtectedResourceMetadataOptions<'a> {
    pub authorization_servers: &'a [String],
    pub resource: &'a str,
    pub scopes_supported: Option<&'a [String]>,
}

/// `createMcpProtectedResourceMetadata`.
pub fn create_mcp_protected_resource_metadata(
    options: McpProtectedResourceMetadataOptions<'_>,
) -> JsonValue {
    let mut metadata = Map::new();
    metadata.insert(
        "authorization_servers".to_string(),
        json!(options.authorization_servers),
    );
    metadata.insert("resource".to_string(), json!(options.resource));
    if let Some(scopes) = options.scopes_supported {
        metadata.insert("scopes_supported".to_string(), json!(scopes));
    }
    JsonValue::Object(metadata)
}

/// `createMcpResourceChallenge`: the RFC 9728 bearer discovery challenge for an MCP resource.
pub fn create_mcp_resource_challenge(
    resource_metadata_url: &str,
    scopes: Option<&[String]>,
) -> String {
    let mut parameters = vec![format!(
        "resource_metadata=\"{}\"",
        escape_auth_challenge_parameter(resource_metadata_url)
    )];
    if let Some(scopes) = scopes
        && !scopes.is_empty()
    {
        parameters.push(format!(
            "scope=\"{}\"",
            escape_auth_challenge_parameter(&scopes.join(" "))
        ));
    }
    format!("Bearer {}", parameters.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_protected_resource_metadata() {
        let servers = vec!["https://issuer.example".to_string()];
        let metadata =
            create_mcp_protected_resource_metadata(McpProtectedResourceMetadataOptions {
                authorization_servers: &servers,
                resource: "https://example.com/eve/v1/mcp",
                scopes_supported: None,
            });
        assert_eq!(
            metadata,
            json!({
                "authorization_servers": ["https://issuer.example"],
                "resource": "https://example.com/eve/v1/mcp",
            })
        );
    }

    // Cases ported 1:1 from eve `internal/mcp/protected-resource.test.ts`.

    #[test]
    fn builds_rfc_9728_metadata() {
        let servers = vec!["https://issuer.example".to_string()];
        let scopes = vec!["agent:invoke".to_string()];
        assert_eq!(
            create_mcp_protected_resource_metadata(McpProtectedResourceMetadataOptions {
                authorization_servers: &servers,
                resource: "https://agent.example/mcp",
                scopes_supported: Some(&scopes),
            }),
            json!({
                "authorization_servers": ["https://issuer.example"],
                "resource": "https://agent.example/mcp",
                "scopes_supported": ["agent:invoke"],
            })
        );
    }

    #[test]
    fn challenges_with_the_metadata_url() {
        assert_eq!(
            create_mcp_resource_challenge(
                "https://agent.example/.well-known/oauth-protected-resource",
                Some(&["agent:invoke".to_string()]),
            ),
            "Bearer resource_metadata=\"https://agent.example/.well-known/oauth-protected-resource\", scope=\"agent:invoke\""
        );
    }

    #[test]
    fn builds_a_bearer_challenge_with_scopes() {
        let challenge = create_mcp_resource_challenge(
            "https://example.com/.well-known/oauth-protected-resource",
            Some(&["read".to_string(), "write".to_string()]),
        );
        assert_eq!(
            challenge,
            "Bearer resource_metadata=\"https://example.com/.well-known/oauth-protected-resource\", scope=\"read write\""
        );
    }
}
