//! Policy-owned OAuth I/O. The validated DNS answer is the connector's only answer.
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use futures::future::BoxFuture;
use reqwest::{Client, Method, Request, RequestBuilder, Response};
use url::{Origin, Url};

use crate::target_policy::{is_unsafe_ip, validate_url};

const MAX_METADATA_REDIRECTS: usize = 10;
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// A transport error deliberately excludes request URLs, credentials and response bodies.
#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum OAuthHttpError {
    #[error("OAuth target must be an HTTP(S) URL without user information")]
    InvalidTarget,
    #[error("OAuth target is private or reserved; configure its exact trusted origin if intended")]
    UnsafeTarget,
    #[error("OAuth DNS lookup failed or returned no addresses")]
    Dns,
    #[error("OAuth HTTP request failed")]
    Request,
    #[error("OAuth credential endpoint must not redirect")]
    CredentialRedirect,
    #[error("OAuth metadata redirect is invalid or exceeds ten hops")]
    MetadataRedirect,
    #[error("OAuth response exceeds the 4 MiB limit")]
    ResponseLimit,
    #[error("OAuth response is not valid JSON or UTF-8")]
    InvalidResponse,
}

trait HostLookup: Send + Sync {
    fn lookup<'a>(&'a self, hostname: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>>;
}

struct SystemLookup;
impl HostLookup for SystemLookup {
    fn lookup<'a>(&'a self, hostname: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>> {
        Box::pin(async move {
            Ok(tokio::net::lookup_host((hostname, 0))
                .await?
                .map(|a| a.ip())
                .collect())
        })
    }
}

struct PinnedResolver {
    lookup: Arc<dyn HostLookup>,
    trusted: bool,
}
impl reqwest::dns::Resolve for PinnedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let lookup = self.lookup.clone();
        let trusted = self.trusted;
        Box::pin(async move {
            let addresses = lookup
                .lookup(name.as_str())
                .await
                .map_err(|_| OAuthHttpError::Dns)?;
            if addresses.is_empty() {
                return Err(OAuthHttpError::Dns.into());
            }
            if !trusted && addresses.iter().any(|ip| is_unsafe_ip(*ip)) {
                return Err(OAuthHttpError::UnsafeTarget.into());
            }
            let addrs: reqwest::dns::Addrs =
                Box::new(addresses.into_iter().map(|ip| SocketAddr::new(ip, 0)));
            Ok(addrs)
        })
    }
}

/// Native OAuth transport with exact authored-origin trust, pinned DNS and no proxies.
///
/// Private origins must be added by the owning application, never from response metadata,
/// redirects, pending authorizations or stored grants. Each request has its own client/pool,
/// preserving the URL's Host and TLS certificate hostname while preventing policy reuse.
#[derive(Clone)]
pub struct OAuthHttpClient {
    trusted_origins: Vec<Origin>,
    lookup: Arc<dyn HostLookup>,
    builders: Client,
    custom: Option<Client>,
}

impl std::fmt::Debug for OAuthHttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthHttpClient")
            .field("custom_transport", &self.custom.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for OAuthHttpClient {
    fn default() -> Self {
        Self::new()
    }
}

impl OAuthHttpClient {
    pub fn new() -> Self {
        Self {
            trusted_origins: Vec::new(),
            lookup: Arc::new(SystemLookup),
            builders: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("OAuth request builder configuration is valid"),
            custom: None,
        }
    }

    /// Explicit application configuration for one origin (scheme, host and effective port).
    /// A URL path is ignored; trust never extends to another port, scheme or hostname.
    pub fn with_configured_origin(mut self, origin: &str) -> Result<Self, OAuthHttpError> {
        let url = Url::parse(origin).map_err(|_| OAuthHttpError::InvalidTarget)?;
        validate_url(&url, true)?;
        if !self.trusted_origins.contains(&url.origin()) {
            self.trusted_origins.push(url.origin());
        }
        Ok(self)
    }

    /// Legacy compatibility only: the supplied client owns DNS, proxy and redirect policy.
    /// This path has no native target-pinning guarantee and is never used by default.
    pub(crate) fn custom(client: Client) -> Self {
        Self {
            custom: Some(client),
            ..Self::new()
        }
    }

    pub(crate) fn request(&self, method: Method, url: &str) -> RequestBuilder {
        self.builders.request(method, url)
    }

    pub(crate) async fn send(&self, request: RequestBuilder) -> Result<Response, OAuthHttpError> {
        self.execute(request.build().map_err(|_| OAuthHttpError::InvalidTarget)?)
            .await
    }

    async fn execute(&self, mut request: Request) -> Result<Response, OAuthHttpError> {
        if let Some(custom) = &self.custom {
            return custom
                .execute(request)
                .await
                .map_err(|_| OAuthHttpError::Request);
        }
        let metadata = request.method() == Method::GET;
        for redirects in 0..=MAX_METADATA_REDIRECTS {
            let trusted = self.trusted_origins.contains(&request.url().origin());
            validate_url(request.url(), trusted)?;
            let client = Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .dns_resolver(Arc::new(PinnedResolver {
                    lookup: self.lookup.clone(),
                    trusted,
                }))
                .build()
                .map_err(|_| OAuthHttpError::Request)?;
            let retry = request.try_clone();
            let response = client
                .execute(request)
                .await
                .map_err(classify_request_error)?;
            if !response.status().is_redirection() {
                return Ok(response);
            }
            if !metadata {
                return Err(OAuthHttpError::CredentialRedirect);
            }
            let Some(location) = response.headers().get(reqwest::header::LOCATION) else {
                return Ok(response);
            };
            if redirects == MAX_METADATA_REDIRECTS {
                return Err(OAuthHttpError::MetadataRedirect);
            }
            let target = response
                .url()
                .join(
                    location
                        .to_str()
                        .map_err(|_| OAuthHttpError::MetadataRedirect)?,
                )
                .map_err(|_| OAuthHttpError::MetadataRedirect)?;
            let mut next = retry.ok_or(OAuthHttpError::MetadataRedirect)?;
            if target.origin() != next.url().origin() {
                // Metadata requests have no credential-bearing headers at the next origin.
                next.headers_mut().clear();
            }
            *next.url_mut() = target;
            request = next;
        }
        Err(OAuthHttpError::MetadataRedirect)
    }
}

fn classify_request_error(error: reqwest::Error) -> OAuthHttpError {
    use std::error::Error;
    let mut source: &dyn Error = &error;
    loop {
        if let Some(policy) = source.downcast_ref::<OAuthHttpError>() {
            return *policy;
        }
        match source.source() {
            Some(next) => source = next,
            None => return OAuthHttpError::Request,
        }
    }
}

pub(crate) async fn read_body(mut response: Response) -> Result<Vec<u8>, OAuthHttpError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| OAuthHttpError::Request)?
    {
        if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(bytes.len()) {
            return Err(OAuthHttpError::ResponseLimit);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(crate) async fn read_text(response: Response) -> Result<String, OAuthHttpError> {
    String::from_utf8(read_body(response).await?).map_err(|_| OAuthHttpError::InvalidResponse)
}

pub(crate) async fn read_json<T: serde::de::DeserializeOwned>(
    response: Response,
) -> Result<T, OAuthHttpError> {
    serde_json::from_slice(&read_body(response).await?).map_err(|_| OAuthHttpError::InvalidResponse)
}

impl<'a> oauth2::AsyncHttpClient<'a> for OAuthHttpClient {
    type Error = OAuthHttpError;
    type Future = BoxFuture<'a, Result<oauth2::HttpResponse, Self::Error>>;

    fn call(&'a self, request: oauth2::HttpRequest) -> Self::Future {
        Box::pin(async move {
            let request: Request = request
                .try_into()
                .map_err(|_| OAuthHttpError::InvalidTarget)?;
            let response = self.execute(request).await?;
            let mut builder = oauth2::http::Response::builder()
                .status(response.status())
                .version(response.version());
            for (name, value) in response.headers() {
                builder = builder.header(name, value);
            }
            builder
                .body(read_body(response).await?)
                .map_err(|_| OAuthHttpError::Request)
        })
    }
}

#[cfg(test)]
#[path = "http_client_tests.rs"]
mod tests;
