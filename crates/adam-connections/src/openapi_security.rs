//! Credential placement derived from an operation's security requirement
//! (`runtime/connections/openapi-security.ts`).

use std::collections::BTreeMap;

use adam_protocol::{JsonObject, JsonValue};

use crate::openapi_schema::deref;
use crate::resolved::ResolvedConnection;

/// How the connection's resolved credential is placed on a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SecurityPlacement {
    /// `Authorization: Bearer <token>` (the default; also covers `oauth2` / `openIdConnect`).
    Bearer,
    /// `Authorization: Basic <token>`; the author supplies the base64-encoded `user:pass`.
    Basic,
    /// The token is placed in the named header, query param, or cookie.
    ApiKey {
        location: ApiKeyLocation,
        name: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApiKeyLocation {
    Header,
    Query,
    Cookie,
}

/// Resolves how an operation's credential should be placed, from its effective `security`
/// requirement (operation-level overrides the document-level default) and the document's
/// `securitySchemes`. The first recognized scheme in the first requirement object wins.
pub fn resolve_security(document: &JsonValue, operation: &JsonObject) -> Option<SecurityPlacement> {
    let requirement = match operation.get("security") {
        Some(JsonValue::Array(entries)) => entries.clone(),
        _ => match document.get("security") {
            Some(JsonValue::Array(entries)) => entries.clone(),
            _ => return None,
        },
    };
    if requirement.is_empty() {
        return None;
    }
    let schemes = get_security_schemes(document)?;
    for entry in &requirement {
        let Some(entry) = entry.as_object() else {
            continue;
        };
        let Some(scheme_name) = entry.keys().next() else {
            continue;
        };
        let Some(JsonValue::Object(raw_scheme)) = schemes.get(scheme_name) else {
            continue;
        };
        let scheme = deref(document, raw_scheme);
        let Some(scheme) = scheme.as_object() else {
            continue;
        };
        if let Some(placement) = map_security_scheme(scheme) {
            return Some(placement);
        }
    }
    None
}

fn get_security_schemes(document: &JsonValue) -> Option<JsonObject> {
    if let Some(JsonValue::Object(components)) = document.get("components")
        && let Some(JsonValue::Object(schemes)) = components.get("securitySchemes")
    {
        return Some(schemes.clone());
    }
    match document.get("securityDefinitions") {
        Some(JsonValue::Object(schemes)) => Some(schemes.clone()),
        _ => None,
    }
}

/// Maps one OpenAPI security scheme object to a [`SecurityPlacement`].
fn map_security_scheme(scheme: &JsonObject) -> Option<SecurityPlacement> {
    match scheme.get("type").and_then(JsonValue::as_str) {
        Some("apiKey") => {
            let location = match scheme.get("in").and_then(JsonValue::as_str) {
                Some("header") => ApiKeyLocation::Header,
                Some("query") => ApiKeyLocation::Query,
                Some("cookie") => ApiKeyLocation::Cookie,
                _ => return None,
            };
            let name = scheme.get("name").and_then(JsonValue::as_str)?;
            if name.is_empty() {
                return None;
            }
            Some(SecurityPlacement::ApiKey {
                location,
                name: name.to_string(),
            })
        }
        Some("http") => {
            let http_scheme = scheme
                .get("scheme")
                .and_then(JsonValue::as_str)
                .unwrap_or("")
                .to_lowercase();
            Some(if http_scheme == "basic" {
                SecurityPlacement::Basic
            } else {
                SecurityPlacement::Bearer
            })
        }
        Some("basic") => Some(SecurityPlacement::Basic),
        Some("oauth2") | Some("openIdConnect") => Some(SecurityPlacement::Bearer),
        _ => None,
    }
}

/// Reshapes the resolved credential according to the operation's [`SecurityPlacement`].
///
/// The credential is resolved once by `resolve_headers` as `Authorization: Bearer <token>`;
/// this moves it where the scheme says or rewrites the `Authorization` scheme. A bearer
/// placement, a missing placement, or a connection without `auth` is a no-op.
pub fn apply_security(
    placement: Option<&SecurityPlacement>,
    connection: &ResolvedConnection,
    headers: &mut BTreeMap<String, String>,
    query: &mut Vec<(String, String)>,
    cookies: &mut Vec<String>,
) {
    let Some(placement) = placement else {
        return;
    };
    if connection.authorization().is_none() {
        return;
    }
    let Some(token) = extract_bearer_token(headers) else {
        return;
    };
    match placement {
        SecurityPlacement::Bearer => (),
        SecurityPlacement::Basic => {
            headers.insert("Authorization".into(), format!("Basic {token}"));
        }
        SecurityPlacement::ApiKey { location, name } => {
            headers.remove("Authorization");
            headers.remove("authorization");
            match location {
                ApiKeyLocation::Header => {
                    headers.insert(name.clone(), token);
                }
                ApiKeyLocation::Query => {
                    query.retain(|(key, _)| key != name);
                    query.push((name.clone(), token));
                }
                ApiKeyLocation::Cookie => cookies.push(format!("{name}={token}")),
            }
        }
    }
}

/// Extracts the token from an `Authorization: Bearer <token>` header, if present.
fn extract_bearer_token(headers: &BTreeMap<String, String>) -> Option<String> {
    let value = headers
        .get("Authorization")
        .or_else(|| headers.get("authorization"))?;
    let (scheme, token) = value.split_once(char::is_whitespace)?;
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return None;
    }
    let token = token.trim_start();
    (!token.is_empty()).then(|| token.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use adam_definitions::connection::{
        ConnectionAuthDefinition, ConnectionDefinition, CredentialOwner, GetTokenFn,
        OpenApiConnectionDefinition, OpenApiSpecSource, StaticAuthorization, TokenResult,
    };
    use serde_json::json;

    use super::*;

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().expect("object").clone()
    }

    fn get_token_fn() -> GetTokenFn {
        Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "t".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        })
    }

    fn connection(authenticated: bool) -> ResolvedConnection {
        let auth = authenticated.then(|| {
            ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
                credential_owner: CredentialOwner::App,
                display_name: None,
                connector: None,
                get_token: get_token_fn(),
                evict: None,
            }))
        });
        ResolvedConnection::new(
            "vercel",
            "Vercel",
            Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
                spec: OpenApiSpecSource::Url("https://api.example.com/openapi.json".into()),
                base_url: Some("https://api.example.com".into()),
                description: "API".into(),
                auth,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: None,
                operations: None,
            })),
        )
    }

    fn bearer_headers() -> BTreeMap<String, String> {
        BTreeMap::from([("Authorization".to_string(), "Bearer secret".to_string())])
    }

    #[test]
    fn prefers_the_operation_security_over_the_document_default() {
        let document = json!({
            "security": [{ "apiKeyAuth": [] }],
            "components": { "securitySchemes": {
                "apiKeyAuth": { "type": "apiKey", "in": "header", "name": "X-Api-Key" },
                "bearerAuth": { "type": "http", "scheme": "bearer" },
            } },
        });
        let placement = resolve_security(
            &document,
            &object(json!({ "security": [{ "bearerAuth": [] }] })),
        );
        assert_eq!(placement, Some(SecurityPlacement::Bearer));
    }

    #[test]
    fn maps_swagger_security_definitions() {
        let document = json!({
            "security": [{ "basicAuth": [] }],
            "securityDefinitions": { "basicAuth": { "type": "basic" } },
        });
        assert_eq!(
            resolve_security(&document, &object(json!({}))),
            Some(SecurityPlacement::Basic)
        );
    }

    #[test]
    fn maps_oauth2_and_openid_connect_to_bearer() {
        let document = json!({
            "security": [{ "oauth": [] }],
            "components": { "securitySchemes": { "oauth": { "type": "oauth2", "flows": {} } } },
        });
        assert_eq!(
            resolve_security(&document, &object(json!({}))),
            Some(SecurityPlacement::Bearer)
        );
    }

    #[test]
    fn returns_none_without_a_requirement_or_scheme() {
        assert_eq!(resolve_security(&json!({}), &object(json!({}))), None);
        assert_eq!(
            resolve_security(
                &json!({ "security": [{ "missing": [] }] }),
                &object(json!({}))
            ),
            None
        );
    }

    #[test]
    fn skips_an_unrecognized_scheme_and_takes_the_next() {
        let document = json!({
            "security": [{ "weird": [] }, { "bearerAuth": [] }],
            "components": { "securitySchemes": {
                "weird": { "type": "mutualTLS" },
                "bearerAuth": { "type": "http", "scheme": "bearer" },
            } },
        });
        assert_eq!(
            resolve_security(&document, &object(json!({}))),
            Some(SecurityPlacement::Bearer)
        );
    }

    #[test]
    fn leaves_a_bearer_placement_alone() {
        let mut headers = bearer_headers();
        apply_security(
            Some(&SecurityPlacement::Bearer),
            &connection(true),
            &mut headers,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        assert_eq!(
            headers.get("Authorization").map(String::as_str),
            Some("Bearer secret")
        );
    }

    #[test]
    fn rewrites_the_authorization_scheme_for_basic() {
        let mut headers = bearer_headers();
        apply_security(
            Some(&SecurityPlacement::Basic),
            &connection(true),
            &mut headers,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        assert_eq!(
            headers.get("Authorization").map(String::as_str),
            Some("Basic secret")
        );
    }

    #[test]
    fn moves_the_token_into_an_api_key_header() {
        let mut headers = bearer_headers();
        apply_security(
            Some(&SecurityPlacement::ApiKey {
                location: ApiKeyLocation::Header,
                name: "X-Api-Key".into(),
            }),
            &connection(true),
            &mut headers,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        assert!(!headers.contains_key("Authorization"));
        assert_eq!(headers.get("X-Api-Key").map(String::as_str), Some("secret"));
    }

    #[test]
    fn moves_the_token_into_a_query_parameter() {
        let mut headers = bearer_headers();
        let mut query = Vec::new();
        apply_security(
            Some(&SecurityPlacement::ApiKey {
                location: ApiKeyLocation::Query,
                name: "api_key".into(),
            }),
            &connection(true),
            &mut headers,
            &mut query,
            &mut Vec::new(),
        );
        assert_eq!(query, vec![("api_key".to_string(), "secret".to_string())]);
    }

    #[test]
    fn moves_the_token_into_a_cookie() {
        let mut headers = bearer_headers();
        let mut cookies = Vec::new();
        apply_security(
            Some(&SecurityPlacement::ApiKey {
                location: ApiKeyLocation::Cookie,
                name: "session".into(),
            }),
            &connection(true),
            &mut headers,
            &mut Vec::new(),
            &mut cookies,
        );
        assert_eq!(cookies, vec!["session=secret".to_string()]);
    }

    #[test]
    fn is_a_no_op_without_authorization_or_a_bearer_header() {
        let mut headers = bearer_headers();
        apply_security(
            Some(&SecurityPlacement::Basic),
            &connection(false),
            &mut headers,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        assert_eq!(
            headers.get("Authorization").map(String::as_str),
            Some("Bearer secret")
        );

        let mut empty = BTreeMap::new();
        apply_security(
            Some(&SecurityPlacement::Basic),
            &connection(true),
            &mut empty,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        assert!(empty.is_empty());
    }
}
