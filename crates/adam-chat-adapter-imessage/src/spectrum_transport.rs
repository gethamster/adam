//! Authenticated Spectrum Cloud token exchange followed by native TLS gRPC.
use crate::{BoxError, IMessageCredentials};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;

fn secure_url(value: &str, rpc: bool) -> Result<url::Url, BoxError> {
    let url = url::Url::parse(value).map_err(|_| "Invalid Spectrum endpoint.")?;
    let loopback = matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
        || matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback());
    if url.host().is_none()
        || !(url.scheme() == "https" || url.scheme() == "http" && loopback)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || rpc && url.path() != "/"
    {
        return Err(
            "Spectrum endpoints require HTTPS (HTTP is limited to loopback IP tests).".into(),
        );
    }
    Ok(url)
}

#[allow(
    clippy::disallowed_methods,
    reason = "HTTP response deadlines are native transport boundaries outside durable workflow bodies."
)]
async fn bounded_token_json(mut response: reqwest::Response) -> Result<Value, BoxError> {
    if !response.status().is_success() {
        return Err("Spectrum Cloud rejected token exchange.".into());
    }
    if response
        .content_length()
        .is_some_and(|size| size > MAX_TOKEN_RESPONSE_BYTES as u64)
    {
        return Err("Spectrum token response exceeds the size limit.".into());
    }
    let body = tokio::time::timeout(Duration::from_secs(5), async {
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "Spectrum token response failed.")?
        {
            if chunk.len() > MAX_TOKEN_RESPONSE_BYTES - body.len() {
                return Err::<Vec<u8>, BoxError>(
                    "Spectrum token response exceeds the size limit.".into(),
                );
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    })
    .await
    .map_err(|_| "Spectrum token response timed out.")??;
    serde_json::from_slice(&body).map_err(|_| "Spectrum token response is invalid JSON.".into())
}
#[derive(Clone)]
struct Grant {
    data: Value,
    refresh_at: Instant,
    fingerprint: [u8; 32],
}
pub(crate) struct SpectrumTransport {
    http: reqwest::Client,
    cloud_url: String,
    grant: Mutex<Option<Grant>>,
    endpoint_override: Option<String>,
}
impl SpectrumTransport {
    pub fn new(cloud_url: String, endpoint_override: Option<String>) -> Self {
        Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .build()
                .expect("valid Spectrum HTTP client"),
            cloud_url,
            grant: Mutex::new(None),
            endpoint_override,
        }
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "Native transport token expiry uses monotonic time outside durable workflow bodies."
    )]
    async fn grant(&self, credentials: &IMessageCredentials) -> Result<Value, BoxError> {
        if credentials.project_id.is_empty()
            || !credentials
                .project_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            || credentials.project_id.len() > 512
            || credentials.project_id.chars().any(char::is_control)
            || credentials.project_secret.is_empty()
        {
            return Err("Invalid Spectrum project credentials.".into());
        }
        let mut digest = Sha256::new();
        digest.update(credentials.project_id.as_bytes());
        digest.update([0]);
        digest.update(credentials.project_secret.as_bytes());
        let fingerprint: [u8; 32] = digest.finalize().into();
        let mut cached = self.grant.lock().await;
        if let Some(grant) = cached
            .as_ref()
            .filter(|g| g.fingerprint == fingerprint && Instant::now() < g.refresh_at)
        {
            return Ok(grant.data.clone());
        }
        let mut url = secure_url(&self.cloud_url, false)?;
        url.path_segments_mut()
            .map_err(|_| "Invalid Spectrum Cloud URL.")?
            .pop_if_empty()
            .extend(["projects", &credentials.project_id, "imessage", "tokens"]);
        let response = self
            .http
            .post(url)
            .basic_auth(&credentials.project_id, Some(&credentials.project_secret))
            .send()
            .await
            .map_err(|_| "Spectrum token exchange failed.")?;
        let response = bounded_token_json(response).await?;
        if response["succeed"] != true {
            return Err("Spectrum Cloud rejected token exchange.".into());
        }
        let data = response["data"].clone();
        let ttl = data["expiresIn"]
            .as_u64()
            .filter(|ttl| *ttl > 0 && *ttl <= 86400 * 365)
            .ok_or("Invalid Spectrum token expiry.")?;
        *cached = Some(Grant {
            data: data.clone(),
            refresh_at: Instant::now() + Duration::from_millis(ttl * 800),
            fingerprint,
        });
        Ok(data)
    }
    pub async fn connect(
        &self,
        credentials: &IMessageCredentials,
        phone: Option<&str>,
    ) -> Result<(Channel, String), BoxError> {
        secure_url(&self.cloud_url, false)?;
        if let Some(endpoint) = &self.endpoint_override {
            secure_url(endpoint, true)?;
        }
        let grant = self.grant(credentials).await?;
        let (endpoint, token) = match grant["type"].as_str() {
            Some("shared") => (
                "https://imessage.spectrum.photon.codes:443".to_owned(),
                grant["token"]
                    .as_str()
                    .ok_or("Spectrum shared token is missing.")?
                    .to_owned(),
            ),
            Some("dedicated") => {
                let auth = grant["auth"]
                    .as_object()
                    .ok_or("Spectrum dedicated tokens are missing.")?;
                let mut matches = auth.iter().filter(|(instance, _)| {
                    phone.map_or(auth.len() == 1, |phone| {
                        grant["numbers"][*instance] == phone
                    })
                });
                let (instance, token) = matches
                    .next()
                    .ok_or("Spectrum phone does not identify a dedicated instance.")?;
                if matches.next().is_some()
                    || instance.is_empty()
                    || instance.len() > 63
                    || instance.starts_with('-')
                    || instance.ends_with('-')
                    || !instance
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                {
                    return Err("Invalid or ambiguous Spectrum instance identity.".into());
                }
                (
                    format!("https://{instance}.imsg.photon.codes:443"),
                    token
                        .as_str()
                        .ok_or("Spectrum dedicated token is invalid.")?
                        .to_owned(),
                )
            }
            _ => return Err("Unsupported Spectrum token grant.".into()),
        };
        if token.is_empty() || token.len() > 32768 || token.chars().any(char::is_control) {
            return Err("Invalid Spectrum bearer token.".into());
        }
        let endpoint = self.endpoint_override.as_deref().unwrap_or(&endpoint);
        let mut config = Endpoint::from_shared(endpoint.to_owned())?
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30));
        if endpoint.starts_with("https:") {
            config = config.tls_config(ClientTlsConfig::new().with_native_roots())?;
        }
        Ok((config.connect().await?, token))
    }
    pub async fn unary<Q, R>(
        &self,
        credentials: &IMessageCredentials,
        phone: Option<&str>,
        path: &'static str,
        request: Q,
    ) -> Result<R, BoxError>
    where
        Q: prost::Message + Default + Send + Sync + 'static,
        R: prost::Message + Default + Send + Sync + 'static,
    {
        let (channel, token) = self.connect(credentials, phone).await?;
        let mut client =
            tonic::client::Grpc::new(channel).max_decoding_message_size(16 * 1024 * 1024);
        client.ready().await?;
        let mut request = tonic::Request::new(request);
        request.set_timeout(Duration::from_secs(30));
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {token}").parse()?);
        let response = client
            .unary(
                request,
                http::uri::PathAndQuery::from_static(path),
                tonic_prost::ProstCodec::<Q, R>::default(),
            )
            .await?;
        Ok(response.into_inner())
    }
}

#[cfg(test)]
mod endpoint_tests {
    use super::*;
    #[test]
    fn only_https_and_exact_loopback_ip_endpoints_can_receive_credentials() {
        for endpoint in [
            "http://example.com",
            "http://localhost",
            "https://user:password@example.com",
            "https://example.com?token=query",
            "https://example.com#fragment",
            "file:///tmp/socket",
        ] {
            assert!(secure_url(endpoint, false).is_err());
        }
        for endpoint in [
            "https://spectrum.photon.codes",
            "http://127.0.0.1:1234",
            "http://[::1]:1234",
        ] {
            assert!(secure_url(endpoint, false).is_ok());
        }
        assert!(secure_url("https://rpc.example/path", true).is_err());
    }
}
