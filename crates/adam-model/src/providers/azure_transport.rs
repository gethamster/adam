//! Azure routing and credential application use the shared guarded network boundary.
use adam_protocol::JsonObject;
use futures::StreamExt;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use url::Url;

use super::azure::{AzureApi, AzureAuthentication, AzureProviderSettings};
use crate::model_auth::transport::{ModelAuth, send_authenticated_raw};
use crate::{ModelError, ModelRequest, ModelResult};

#[derive(Clone)]
pub(super) struct AzureTransport {
    settings: AzureProviderSettings,
    base: Url,
    auth: AzureAuthentication,
    azure_host: bool,
    versioned: bool,
    project_endpoint: bool,
}
impl std::fmt::Debug for AzureTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureTransport")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}
impl AzureTransport {
    pub(super) fn new(
        settings: AzureProviderSettings,
        auth: AzureAuthentication,
    ) -> ModelResult<Self> {
        let base = if let Some(base) = &settings.base_url {
            Url::parse(base).map_err(|_| ModelError::config("Invalid Azure base URL."))?
        } else {
            let name = settings.resource_name.as_deref().ok_or_else(|| {
                ModelError::config("Azure requires resourceName or an explicit base URL.")
            })?;
            if !hostname_part(name) {
                return Err(ModelError::config(
                    "Azure resourceName must be one DNS label.",
                ));
            }
            Url::parse(&format!("https://{name}.openai.azure.com/openai"))
                .expect("validated DNS label")
        };
        if !matches!(base.scheme(), "http" | "https")
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.fragment().is_some()
        {
            return Err(ModelError::config(
                "Azure base URL must be an HTTP endpoint without credentials or a fragment.",
            ));
        }
        let host = base.host_str().unwrap_or_default();
        let azure_host = [
            ".openai.azure.com",
            ".services.ai.azure.com",
            ".cognitiveservices.azure.com",
        ]
        .iter()
        .any(|suffix| host.ends_with(suffix));
        let path = base.path().trim_end_matches('/');
        let versioned = azure_host && path.to_ascii_lowercase().ends_with("/openai/v1");
        let project_endpoint =
            host.ends_with(".services.ai.azure.com") && path.starts_with("/api/projects/");
        headers(&settings.headers)?;
        Ok(Self {
            settings,
            base,
            auth,
            azure_host,
            versioned,
            project_endpoint,
        })
    }
    pub(super) fn explicit_message_item_type(&self) -> bool {
        self.project_endpoint
    }
    pub(super) fn auth(&self) -> ModelAuth {
        match &self.auth {
            AzureAuthentication::ApiKey(auth) | AzureAuthentication::EntraToken(auth) => {
                auth.clone()
            }
        }
    }
    pub(super) fn url(&self, api: AzureApi, deployment: &str) -> ModelResult<Url> {
        let mut url = self.base.clone();
        let mut path = url.path().trim_end_matches('/').to_string();
        if self.settings.use_deployment_based_urls {
            // A deployment is one path component, never a host/query override.
            url.set_path(&format!("{path}/deployments/"));
            url.path_segments_mut()
                .map_err(|_| ModelError::config("Invalid Azure endpoint path."))?
                .pop_if_empty()
                .push(deployment);
            path = url.path().to_string();
        } else if self.azure_host && !self.versioned {
            path.push_str("/v1");
        }
        url.set_path(&format!("{path}{}", api.path()));
        if self.settings.use_deployment_based_urls
            || self.azure_host && !self.versioned && !self.project_endpoint
        {
            let pairs: Vec<_> = url
                .query_pairs()
                .filter(|(key, _)| key != "api-version")
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect();
            url.set_query(None);
            url.query_pairs_mut().extend_pairs(pairs).append_pair(
                "api-version",
                self.settings.api_version.as_deref().unwrap_or("v1"),
            );
        }
        Ok(url)
    }
    pub(super) async fn send(
        &self,
        api: AzureApi,
        deployment: &str,
        request: &ModelRequest,
        body: &JsonObject,
        accept: &str,
    ) -> ModelResult<reqwest::Response> {
        if request.is_aborted() {
            return Err(ModelError::Aborted);
        }
        let url = self.url(api, deployment)?;
        let mut custom = headers(&self.settings.headers)?;
        custom.extend(headers(&request.headers)?);
        let build = || {
            crate::http::credential_client()
                .post(url.clone())
                .header("accept", accept)
                .json(body)
        };
        let response = if matches!(self.auth, AzureAuthentication::EntraToken(_))
            && custom.contains_key("authorization")
        {
            // Source tokenProvider is not called when the caller already supplied Authorization.
            crate::http::send_raw(
                api.provider(),
                build().headers(custom),
                request.abort.as_ref(),
            )
            .await
        } else {
            send_authenticated_raw(
                api.provider(),
                &self.auth(),
                request.abort.as_ref(),
                |credential| {
                    let values = custom.clone();
                    let (key, value) = match &self.auth {
                        AzureAuthentication::ApiKey(_) => ("api-key", credential.token.clone()),
                        AzureAuthentication::EntraToken(_) => {
                            ("authorization", format!("Bearer {}", credential.token))
                        }
                    };
                    // Headers in source provider/request options override the auth defaults.
                    if values.contains_key(key) {
                        build().headers(values)
                    } else {
                        build().headers(values).header(key, value)
                    }
                },
            )
            .await
        }
        .map_err(|error| super::azure_projection::error(api.provider(), error))?;
        project_response(api.provider(), response, request).await
    }
}
fn hostname_part(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        && name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
}
fn headers(values: &std::collections::BTreeMap<String, String>) -> ModelResult<HeaderMap> {
    values
        .iter()
        .map(|(name, value)| {
            Ok((
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| ModelError::config("Invalid Azure header name."))?,
                HeaderValue::from_str(value)
                    .map_err(|_| ModelError::config("Invalid Azure header value."))?,
            ))
        })
        .collect()
}
async fn project_response(
    provider: &str,
    response: reqwest::Response,
    request: &ModelRequest,
) -> ModelResult<reqwest::Response> {
    if request.is_aborted() {
        return Err(ModelError::Aborted);
    }
    let status = response.status().as_u16();
    if response.status().is_success() {
        return Ok(response);
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    loop {
        let next = match &request.abort {
            Some(token) => {
                tokio::select! { biased; _ = token.cancelled() => return Err(ModelError::Aborted), next = stream.next() => next }
            }
            None => stream.next().await,
        };
        match next {
            Some(Ok(chunk)) if chunk.len() <= (64 * 1024usize).saturating_sub(bytes.len()) => {
                bytes.extend_from_slice(&chunk)
            }
            Some(_) => {
                bytes.clear();
                break;
            }
            None => break,
        }
    }
    if request.is_aborted() {
        return Err(ModelError::Aborted);
    }
    // Classify using the owning HTTP policy, then retain no server echo or credential material.
    let body = String::from_utf8_lossy(&bytes);
    Err(super::azure_projection::error(
        provider,
        crate::http::api_error(provider, status, &body),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn transport(base: Option<&str>, deployment_urls: bool) -> AzureTransport {
        AzureTransport::new(
            AzureProviderSettings {
                resource_name: Some("resource".into()),
                base_url: base.map(str::to_string),
                use_deployment_based_urls: deployment_urls,
                ..Default::default()
            },
            AzureAuthentication::ApiKey(ModelAuth::from("test-key")),
        )
        .unwrap()
    }
    #[test]
    fn azure_and_gateway_url_modes_keep_source_owned_prefix_and_versioning() {
        for (base, prefix, query, project_endpoint) in [
            (
                None,
                "https://resource.openai.azure.com/openai/v1",
                Some("api-version=v1"),
                false,
            ),
            (
                Some("https://r.openai.azure.com/openai/"),
                "https://r.openai.azure.com/openai/v1",
                Some("api-version=v1"),
                false,
            ),
            (
                Some("https://r.openai.azure.com/OPENAI/v1/"),
                "https://r.openai.azure.com/OPENAI/v1",
                None,
                false,
            ),
            (
                Some("https://r.cognitiveservices.azure.com/openai"),
                "https://r.cognitiveservices.azure.com/openai/v1",
                Some("api-version=v1"),
                false,
            ),
            (
                Some("https://r.services.ai.azure.com/api/projects/project"),
                "https://r.services.ai.azure.com/api/projects/project/v1",
                None,
                true,
            ),
            (
                Some("https://gateway.example/owned/prefix"),
                "https://gateway.example/owned/prefix",
                None,
                false,
            ),
        ] {
            let transport = transport(base, false);
            assert_eq!(transport.explicit_message_item_type(), project_endpoint);
            for api in [AzureApi::Responses, AzureApi::Chat, AzureApi::Completion] {
                let url = transport.url(api, "deployment").unwrap();
                assert_eq!(
                    url.as_str().split('?').next().unwrap(),
                    format!("{prefix}{}", api.path())
                );
                assert_eq!(url.query(), query);
            }
        }
        let transport = transport(Some("https://r.openai.azure.com/openai/v1"), true);
        assert_eq!(
            transport
                .url(AzureApi::Completion, "deployment")
                .unwrap()
                .as_str(),
            "https://r.openai.azure.com/openai/v1/deployments/deployment/completions?api-version=v1"
        );
    }
    #[test]
    fn deployment_is_one_encoded_segment_and_resource_labels_are_strict() {
        let transport = transport(Some("https://gateway.example/owned"), true);
        let url = transport
            .url(AzureApi::Responses, "dep/with?#% space")
            .unwrap();
        assert_eq!(url.host_str(), Some("gateway.example"));
        assert_eq!(
            url.path(),
            "/owned/deployments/dep%2Fwith%3F%23%25%20space/responses"
        );
        for invalid in ["", "-a", "a-", "a.b", "a\n", "a/host", "é"] {
            assert!(!hostname_part(invalid), "{invalid:?}");
        }
        assert!(!hostname_part(&"x".repeat(64)));
        for valid in ["a", "A-9", &"x".repeat(63)] {
            assert!(hostname_part(valid));
        }
    }
    #[test]
    fn invalid_endpoints_headers_and_missing_resource_fail_without_echoing_values() {
        for endpoint in [
            "not-a-url",
            "file:///private",
            "https://secret:credential@example.com",
            "https://example.com/#secret",
        ] {
            let error = AzureTransport::new(
                AzureProviderSettings {
                    base_url: Some(endpoint.into()),
                    ..Default::default()
                },
                AzureAuthentication::ApiKey(ModelAuth::from("key")),
            )
            .unwrap_err();
            assert!(!format!("{error:?}").contains("secret"));
        }
        assert!(
            AzureTransport::new(
                AzureProviderSettings::default(),
                AzureAuthentication::ApiKey(ModelAuth::from("key"))
            )
            .is_err()
        );
        for (name, value) in [("bad\nname", "safe"), ("x-safe", "secret\nvalue")] {
            assert!(
                headers(&std::collections::BTreeMap::from([(
                    name.into(),
                    value.into()
                )]))
                .is_err()
            );
        }
        assert!(
            AzureTransport::new(
                AzureProviderSettings {
                    base_url: Some("https://gateway.example".into()),
                    resource_name: Some("invalid/ignored".into()),
                    ..Default::default()
                },
                AzureAuthentication::ApiKey(ModelAuth::from("key"))
            )
            .is_ok()
        );
    }
}
