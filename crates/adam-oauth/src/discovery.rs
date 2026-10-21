//! OAuth discovery for MCP servers: RFC 9728 protected-resource metadata, RFC 8414
//! authorization-server metadata, and the OpenID Connect discovery fallback.

use serde::{Deserialize, Serialize};

use crate::error::OAuthError;
use crate::http_client::OAuthHttpClient;

/// RFC 9728 protected-resource metadata.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectedResourceMetadata {
    #[serde(default)]
    pub authorization_servers: Vec<String>,
    #[serde(default)]
    pub resource: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes_supported: Option<Vec<String>>,
}

/// RFC 8414 / OpenID Connect authorization-server metadata (the fields the broker uses).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationServerMetadata {
    #[serde(default)]
    pub issuer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_authorization_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revocation_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes_supported: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_challenge_methods_supported: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_types_supported: Option<Vec<String>>,
}

impl AuthorizationServerMetadata {
    /// Whether the server advertises PKCE with `S256`.
    pub fn supports_pkce_s256(&self) -> bool {
        self.code_challenge_methods_supported
            .as_ref()
            .is_some_and(|methods| methods.iter().any(|method| method == "S256"))
    }

    /// Whether the server advertises the device authorization grant.
    pub fn supports_device_code(&self) -> bool {
        self.device_authorization_endpoint.is_some()
            && self.grant_types_supported.as_ref().is_none_or(|grants| {
                grants
                    .iter()
                    .any(|grant| grant == "urn:ietf:params:oauth:grant-type:device_code")
            })
    }
}

/// Builds the RFC 9728 metadata URL for a resource: the well-known segment is inserted between
/// the origin and the resource's path.
pub fn protected_resource_metadata_url(resource: &str) -> Result<String, OAuthError> {
    let url = url::Url::parse(resource)
        .map_err(|error| OAuthError::Discovery(format!("invalid resource URL: {error}")))?;
    let origin = origin_of(&url);
    let path = url.path().trim_end_matches('/');
    Ok(if path.is_empty() {
        format!("{origin}/.well-known/oauth-protected-resource")
    } else {
        format!("{origin}/.well-known/oauth-protected-resource{path}")
    })
}

/// The RFC 8414 and OIDC metadata URLs to try, in order, for an issuer.
pub fn authorization_server_metadata_urls(issuer: &str) -> Result<Vec<String>, OAuthError> {
    let url = url::Url::parse(issuer)
        .map_err(|error| OAuthError::Discovery(format!("invalid issuer URL: {error}")))?;
    if !matches!(url.scheme(), "https" | "http") || !url.has_host() {
        return Err(OAuthError::Discovery(
            "issuer must have an HTTP authorization-server origin".into(),
        ));
    }
    let origin = url.origin();
    let root = url::Url::parse(&origin.ascii_serialization())
        .map_err(|_| OAuthError::Discovery("invalid authorization-server origin".into()))?;
    // Remove only the trailing separator. Repeated slashes are meaningful path bytes.
    let path = url.path().strip_suffix('/').unwrap_or(url.path());
    let paths = if path.is_empty() {
        vec![
            "/.well-known/oauth-authorization-server".to_owned(),
            "/.well-known/openid-configuration".to_owned(),
        ]
    } else {
        vec![
            format!("/.well-known/oauth-authorization-server{path}"),
            format!("/.well-known/openid-configuration{path}"),
            format!("{path}/.well-known/openid-configuration"),
        ]
    };
    let candidates = paths
        .iter()
        .map(|path| {
            let mut candidate = root.clone();
            // A URL reference beginning with // would replace the authority with the path.
            candidate.set_path(path);
            candidate
        })
        .collect::<Vec<_>>();
    // Validate the entire candidate set before the caller can issue its first request.
    if candidates
        .iter()
        .any(|candidate| candidate.origin() != origin)
    {
        return Err(OAuthError::Discovery(
            "OAuth discovery URL changed authorization-server origin".into(),
        ));
    }
    Ok(candidates.into_iter().map(String::from).collect())
}

/// Reads the `resource_metadata` parameter from a `WWW-Authenticate: Bearer ...` challenge.
pub fn parse_resource_metadata_challenge(header: &str) -> Option<String> {
    let rest = header
        .strip_prefix("Bearer")
        .or_else(|| header.strip_prefix("bearer"))?;
    for parameter in split_challenge_parameters(rest) {
        let (name, value) = parameter.split_once('=')?;
        if name.trim() == "resource_metadata" {
            return Some(unquote(value.trim()));
        }
    }
    None
}

fn split_challenge_parameters(rest: &str) -> Vec<String> {
    let mut parameters = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut escaped = false;
    for character in rest.chars() {
        match character {
            '\\' if quoted && !escaped => {
                escaped = true;
                current.push(character);
            }
            '"' if !escaped => {
                quoted = !quoted;
                current.push(character);
            }
            ',' if !quoted => {
                parameters.push(current.trim().to_string());
                current = String::new();
            }
            _ => {
                escaped = false;
                current.push(character);
            }
        }
    }
    if !current.trim().is_empty() {
        parameters.push(current.trim().to_string());
    }
    parameters
}

fn unquote(value: &str) -> String {
    let trimmed = value.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        return trimmed[1..trimmed.len() - 1]
            .replace("\\\"", "\"")
            .replace("\\\\", "\\");
    }
    trimmed.to_string()
}

fn origin_of(url: &url::Url) -> String {
    match url.port() {
        Some(port) => format!("{}://{}:{port}", url.scheme(), url.host_str().unwrap_or("")),
        None => format!("{}://{}", url.scheme(), url.host_str().unwrap_or("")),
    }
}

/// Fetches RFC 9728 protected-resource metadata for an MCP server URL.
/// Legacy custom-client entry point; the caller owns DNS, proxy and redirect safety.
/// Prefer [`discover_protected_resource_with_transport`] for native target pinning.
pub async fn discover_protected_resource(
    http: &reqwest::Client,
    resource: &str,
) -> Result<ProtectedResourceMetadata, OAuthError> {
    discover_protected_resource_with_transport(&OAuthHttpClient::custom(http.clone()), resource)
        .await
}

/// Uses the policy-owned transport for every metadata and redirect request.
pub async fn discover_protected_resource_with_transport(
    http: &OAuthHttpClient,
    resource: &str,
) -> Result<ProtectedResourceMetadata, OAuthError> {
    let url = protected_resource_metadata_url(resource)?;
    let response = http
        .send(
            http.request(reqwest::Method::GET, &url)
                .header("accept", "application/json"),
        )
        .await
        .map_err(|error| OAuthError::Discovery(format!("{url}: {error}")))?;
    if !response.status().is_success() {
        return Err(OAuthError::Discovery(format!(
            "{url}: HTTP {}",
            response.status().as_u16()
        )));
    }
    crate::http_client::read_json::<ProtectedResourceMetadata>(response)
        .await
        .map_err(|error| OAuthError::Discovery(format!("{url}: {error}")))
}

/// Fetches authorization-server metadata, trying RFC 8414 then OpenID Connect discovery.
/// Legacy custom-client entry point; the caller owns DNS, proxy and redirect safety.
/// Prefer [`discover_authorization_server_with_transport`] for native target pinning.
pub async fn discover_authorization_server(
    http: &reqwest::Client,
    issuer: &str,
) -> Result<AuthorizationServerMetadata, OAuthError> {
    discover_authorization_server_with_transport(&OAuthHttpClient::custom(http.clone()), issuer)
        .await
}

/// Uses the policy-owned transport for every metadata and redirect request.
pub async fn discover_authorization_server_with_transport(
    http: &OAuthHttpClient,
    issuer: &str,
) -> Result<AuthorizationServerMetadata, OAuthError> {
    let mut last = None;
    for url in authorization_server_metadata_urls(issuer)? {
        let response = match http
            .send(
                http.request(reqwest::Method::GET, &url)
                    .header("accept", "application/json"),
            )
            .await
        {
            Ok(response) => response,
            Err(error) => {
                if matches!(
                    error,
                    crate::OAuthHttpError::UnsafeTarget
                        | crate::OAuthHttpError::InvalidTarget
                        | crate::OAuthHttpError::MetadataRedirect
                ) {
                    return Err(OAuthError::Discovery(error.to_string()));
                }
                last = Some(format!("{url}: {error}"));
                continue;
            }
        };
        if !response.status().is_success() {
            last = Some(format!("{url}: HTTP {}", response.status().as_u16()));
            continue;
        }
        match crate::http_client::read_json::<AuthorizationServerMetadata>(response).await {
            Ok(metadata) => {
                if metadata.issuer != issuer {
                    return Err(OAuthError::AuthorizationServerMismatch {
                        expected: issuer.to_owned(),
                        actual: metadata.issuer,
                    });
                }
                return Ok(metadata);
            }
            Err(error) => last = Some(format!("{url}: {error}")),
        }
    }
    match discover_oidc_provider_metadata_with_transport(http, issuer).await {
        Ok(metadata) => Ok(metadata),
        Err(error) => Err(OAuthError::Discovery(
            last.unwrap_or_else(|| error.to_string()),
        )),
    }
}

/// The last-resort OpenID Connect discovery path, validated by the `openidconnect` crate: it
/// enforces the issuer match and fetches the provider's JWKS, so a provider that answers here is
/// a real OpenID Provider rather than an arbitrary JSON document.
/// Legacy custom-client entry point; the caller owns DNS, proxy and redirect safety.
/// Prefer [`discover_oidc_provider_metadata_with_transport`] for native target pinning.
pub async fn discover_oidc_provider_metadata(
    http: &reqwest::Client,
    issuer: &str,
) -> Result<AuthorizationServerMetadata, OAuthError> {
    discover_oidc_provider_metadata_with_transport(&OAuthHttpClient::custom(http.clone()), issuer)
        .await
}

/// Uses the policy-owned transport for every metadata and redirect request.
pub async fn discover_oidc_provider_metadata_with_transport(
    http: &OAuthHttpClient,
    issuer: &str,
) -> Result<AuthorizationServerMetadata, OAuthError> {
    use openidconnect::IssuerUrl;
    use openidconnect::core::CoreProviderMetadata;

    let issuer_url = IssuerUrl::new(issuer.to_string())
        .map_err(|error| OAuthError::Discovery(format!("{issuer}: {error}")))?;
    let metadata = CoreProviderMetadata::discover_async(issuer_url, http)
        .await
        .map_err(|error| OAuthError::Discovery(format!("{issuer}: {error}")))?;

    Ok(AuthorizationServerMetadata {
        issuer: metadata.issuer().to_string(),
        authorization_endpoint: Some(metadata.authorization_endpoint().to_string()),
        token_endpoint: metadata.token_endpoint().map(ToString::to_string),
        registration_endpoint: metadata.registration_endpoint().map(ToString::to_string),
        device_authorization_endpoint: None,
        revocation_endpoint: None,
        scopes_supported: metadata.scopes_supported().map(|scopes| {
            scopes
                .iter()
                .map(|scope| scope.to_string())
                .collect::<Vec<_>>()
        }),
        code_challenge_methods_supported: None,
        grant_types_supported: metadata.grant_types_supported().map(|grants| {
            grants
                .iter()
                .map(|grant| grant.as_ref().to_string())
                .collect::<Vec<_>>()
        }),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    #[test]
    fn builds_the_rfc_9728_metadata_url_for_a_path_scoped_resource() {
        assert_eq!(
            protected_resource_metadata_url("https://mcp.example.com/mcp").expect("url"),
            "https://mcp.example.com/.well-known/oauth-protected-resource/mcp"
        );
    }

    #[test]
    fn builds_the_rfc_9728_metadata_url_for_a_root_resource() {
        assert_eq!(
            protected_resource_metadata_url("https://mcp.example.com/").expect("url"),
            "https://mcp.example.com/.well-known/oauth-protected-resource"
        );
    }

    #[test]
    fn keeps_a_non_default_port_in_the_metadata_url() {
        assert_eq!(
            protected_resource_metadata_url("http://127.0.0.1:3000/mcp").expect("url"),
            "http://127.0.0.1:3000/.well-known/oauth-protected-resource/mcp"
        );
    }

    #[test]
    fn lists_the_rfc_8414_url_before_the_oidc_url() {
        assert_eq!(
            authorization_server_metadata_urls("https://idp.example").expect("urls"),
            vec![
                "https://idp.example/.well-known/oauth-authorization-server",
                "https://idp.example/.well-known/openid-configuration",
            ]
        );
    }

    #[test]
    fn includes_the_path_insertion_and_suffix_forms_for_a_path_scoped_issuer() {
        assert_eq!(
            authorization_server_metadata_urls("https://idp.example/tenant").expect("urls"),
            vec![
                "https://idp.example/.well-known/oauth-authorization-server/tenant",
                "https://idp.example/.well-known/openid-configuration/tenant",
                "https://idp.example/tenant/.well-known/openid-configuration",
            ]
        );
    }

    #[test]
    fn reads_the_resource_metadata_parameter_from_a_challenge() {
        assert_eq!(
            parse_resource_metadata_challenge(
                "Bearer resource_metadata=\"https://mcp.example.com/.well-known/oauth-protected-resource\", scope=\"read write\""
            ),
            Some("https://mcp.example.com/.well-known/oauth-protected-resource".to_string())
        );
    }

    #[test]
    fn ignores_a_challenge_without_resource_metadata() {
        assert_eq!(
            parse_resource_metadata_challenge("Bearer realm=\"mcp\""),
            None
        );
        assert_eq!(
            parse_resource_metadata_challenge("Basic realm=\"mcp\""),
            None
        );
    }

    #[test]
    fn unescapes_a_quoted_parameter() {
        assert_eq!(
            parse_resource_metadata_challenge("Bearer resource_metadata=\"https://a/\\\"b\""),
            Some("https://a/\"b".to_string())
        );
    }

    #[test]
    fn reads_the_advertised_capabilities() {
        let metadata = AuthorizationServerMetadata {
            code_challenge_methods_supported: Some(vec!["plain".into(), "S256".into()]),
            device_authorization_endpoint: Some("https://idp.example/device".into()),
            ..Default::default()
        };
        assert!(metadata.supports_pkce_s256());
        assert!(metadata.supports_device_code());
        assert!(!AuthorizationServerMetadata::default().supports_pkce_s256());
        assert!(!AuthorizationServerMetadata::default().supports_device_code());
    }

    #[tokio::test]
    async fn fetches_protected_resource_metadata() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/.well-known/oauth-protected-resource/mcp"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "resource": format!("{}/mcp", server.uri()),
                "authorization_servers": ["https://idp.example"],
                "scopes_supported": ["read"],
            })))
            .mount(&server)
            .await;

        let metadata =
            discover_protected_resource(&reqwest::Client::new(), &format!("{}/mcp", server.uri()))
                .await
                .expect("metadata");
        assert_eq!(metadata.authorization_servers, vec!["https://idp.example"]);
        assert_eq!(metadata.scopes_supported, Some(vec!["read".to_string()]));
    }

    #[tokio::test]
    async fn surfaces_a_missing_protected_resource_document() {
        let server = MockServer::start().await;
        let error =
            discover_protected_resource(&reqwest::Client::new(), &format!("{}/mcp", server.uri()))
                .await
                .expect_err("rejected");
        assert!(error.to_string().contains("HTTP 404"), "{error}");
    }

    #[tokio::test]
    async fn falls_back_to_openid_configuration() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/.well-known/oauth-authorization-server"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "issuer": server.uri(),
                "authorization_endpoint": format!("{}/authorize", server.uri()),
                "token_endpoint": format!("{}/token", server.uri()),
                "code_challenge_methods_supported": ["S256"],
            })))
            .mount(&server)
            .await;

        let metadata = discover_authorization_server(&reqwest::Client::new(), &server.uri())
            .await
            .expect("metadata");
        assert_eq!(
            metadata.authorization_endpoint,
            Some(format!("{}/authorize", server.uri()))
        );
        assert!(metadata.supports_pkce_s256());
    }

    #[tokio::test]
    async fn surfaces_an_issuer_with_no_metadata_at_all() {
        let server = MockServer::start().await;
        let error = discover_authorization_server(&reqwest::Client::new(), &server.uri())
            .await
            .expect_err("rejected");
        assert!(error.to_string().contains("HTTP 404"), "{error}");
    }
}

#[cfg(test)]
#[path = "discovery_path_tests.rs"]
mod discovery_path_tests;

#[cfg(test)]
mod issuer_binding_tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    #[tokio::test]
    async fn rejects_metadata_claiming_a_different_authorization_server() {
        let server = MockServer::start().await;
        Mock::given(method("GET")).and(path("/.well-known/oauth-authorization-server")).respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"issuer":"https://other.example","token_endpoint":"https://other.example/token"}))).mount(&server).await;
        assert!(
            discover_authorization_server(&reqwest::Client::new(), &server.uri())
                .await
                .is_err()
        );
    }
}
