//! Bounded metadata-only OIDC discovery; token crypto remains with its owning verifier.
use crate::{
    discovery::AuthorizationServerMetadata, error::OAuthError, http_client::OAuthHttpClient,
};
use serde::Deserialize;
use url::{Host, Url};
#[derive(Deserialize)]
struct ProviderMetadata {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: Option<String>,
    jwks_uri: String,
    registration_endpoint: Option<String>,
    scopes_supported: Option<Vec<String>>,
    grant_types_supported: Option<Vec<String>>,
    #[serde(rename = "response_types_supported")]
    _response_types_supported: Vec<String>,
    #[serde(rename = "subject_types_supported")]
    _subject_types_supported: Vec<String>,
    #[serde(rename = "id_token_signing_alg_values_supported")]
    _id_token_signing_alg_values_supported: Vec<serde_json::Value>,
}
#[derive(Deserialize)]
struct JsonWebKeySet {
    // The old parser discarded unrecognized keys. Discovery never uses these keys
    // for signing or verification, so only the bounded array envelope is needed.
    #[serde(rename = "keys")]
    _keys: Vec<serde_json::Value>,
}
fn invalid() -> OAuthError {
    OAuthError::Discovery("invalid OIDC provider metadata".into())
}
fn endpoint(value: &str) -> Result<Url, OAuthError> {
    let url = Url::parse(value).map_err(|_| invalid())?;
    let loopback = match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(name)) => name == "localhost",
        None => false,
    };
    if url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || (url.scheme() != "https" && !(url.scheme() == "http" && loopback))
    {
        return Err(invalid());
    }
    Ok(url)
}
async fn document<T: serde::de::DeserializeOwned>(
    http: &OAuthHttpClient,
    url: &Url,
    jwks: bool,
) -> Result<T, OAuthError> {
    let response = http
        .send(
            http.request(reqwest::Method::GET, url.as_str())
                .header("accept", "application/json"),
        )
        .await
        .map_err(|error| OAuthError::Discovery(error.to_string()))?;
    endpoint(response.url().as_str())?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(invalid());
    }
    if let Some(content_type) = response.headers().get(reqwest::header::CONTENT_TYPE) {
        let content_type = content_type
            .to_str()
            .map_err(|_| invalid())?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        if !content_type.eq_ignore_ascii_case("application/json")
            && !(jwks && content_type.eq_ignore_ascii_case("application/jwk-set+json"))
        {
            return Err(invalid());
        }
    }
    crate::http_client::read_json(response)
        .await
        .map_err(|error| OAuthError::Discovery(error.to_string()))
}
pub(crate) async fn discover(
    http: &OAuthHttpClient,
    issuer: &str,
) -> Result<AuthorizationServerMetadata, OAuthError> {
    let issuer_url = endpoint(issuer)?;
    if issuer_url.query().is_some() {
        return Err(invalid());
    }
    let separator = if issuer.ends_with('/') { "" } else { "/" };
    let discovery = endpoint(&format!(
        "{issuer}{separator}.well-known/openid-configuration"
    ))?;
    let metadata: ProviderMetadata = document(http, &discovery, false).await?;
    if metadata.issuer != issuer {
        return Err(OAuthError::Discovery(
            "OIDC issuer does not match configured issuer".into(),
        ));
    }
    endpoint(&metadata.authorization_endpoint)?;
    for value in [&metadata.token_endpoint, &metadata.registration_endpoint]
        .into_iter()
        .flatten()
    {
        endpoint(value)?;
    }
    let jwks_url = endpoint(&metadata.jwks_uri)?;
    let _: JsonWebKeySet = document(http, &jwks_url, true).await?;
    Ok(AuthorizationServerMetadata {
        issuer: metadata.issuer,
        authorization_endpoint: Some(metadata.authorization_endpoint),
        token_endpoint: metadata.token_endpoint,
        registration_endpoint: metadata.registration_endpoint,
        scopes_supported: metadata.scopes_supported,
        grant_types_supported: metadata.grant_types_supported,
        device_authorization_endpoint: None,
        revocation_endpoint: None,
        code_challenge_methods_supported: None,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};
    fn metadata(issuer: &str) -> serde_json::Value {
        serde_json::json!({"issuer":issuer,"authorization_endpoint":format!("{issuer}/authorize"),"token_endpoint":format!("{issuer}/token"),"jwks_uri":format!("{issuer}/jwks"),"response_types_supported":["code"],"subject_types_supported":["public"],"id_token_signing_alg_values_supported":["RS256"],"scopes_supported":["openid","email"]})
    }
    #[test]
    fn requires_https_except_explicit_loopback_testing() {
        assert!(endpoint("https://accounts.example.test/tenant").is_ok());
        assert!(endpoint("http://127.0.0.1:3210").is_ok());
        for value in [
            "http://accounts.example.test",
            "file:///etc/passwd",
            "https://user:pass@accounts.example.test",
            "https://accounts.example.test/#fragment",
        ] {
            assert!(endpoint(value).is_err(), "{value}");
        }
    }
    #[tokio::test]
    async fn validates_exact_issuer_required_metadata_and_jwks_document() {
        let server = MockServer::start().await;
        Mock::given(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(metadata(&server.uri())))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"keys":[]})))
            .expect(1)
            .mount(&server)
            .await;
        let client = OAuthHttpClient::new()
            .with_configured_origin(&server.uri())
            .unwrap();
        let found = discover(&client, &server.uri()).await.unwrap();
        assert_eq!(found.issuer, server.uri());
        assert_eq!(
            found.scopes_supported,
            Some(vec!["openid".into(), "email".into()])
        );
    }
    #[tokio::test]
    async fn issuer_mismatch_does_not_fetch_jwks() {
        let server = MockServer::start().await;
        let mut body = metadata(&server.uri());
        body["issuer"] = "https://other.example".into();
        Mock::given(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let client = OAuthHttpClient::new()
            .with_configured_origin(&server.uri())
            .unwrap();
        assert!(discover(&client, &server.uri()).await.is_err());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
    #[tokio::test]
    async fn malformed_or_missing_metadata_and_jwks_are_rejected() {
        for invalid_jwks in [false, true] {
            let server = MockServer::start().await;
            let mut body = metadata(&server.uri());
            if !invalid_jwks {
                body.as_object_mut()
                    .unwrap()
                    .remove("response_types_supported");
            }
            Mock::given(path("/.well-known/openid-configuration"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .mount(&server)
                .await;
            Mock::given(path("/jwks"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({"keys":"not-an-array"})),
                )
                .mount(&server)
                .await;
            let client = OAuthHttpClient::new()
                .with_configured_origin(&server.uri())
                .unwrap();
            assert!(discover(&client, &server.uri()).await.is_err());
        }
    }
    #[tokio::test]
    async fn metadata_jwks_cannot_expand_trusted_origin() {
        let source = MockServer::start().await;
        let target = MockServer::start().await;
        let mut body = metadata(&source.uri());
        body["jwks_uri"] = format!("{}/jwks", target.uri()).into();
        Mock::given(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&source)
            .await;
        let client = OAuthHttpClient::new()
            .with_configured_origin(&source.uri())
            .unwrap();
        assert!(discover(&client, &source.uri()).await.is_err());
        assert!(target.received_requests().await.unwrap().is_empty());
    }
}
