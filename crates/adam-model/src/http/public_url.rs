//! Requests an untrusted HTTPS URL while preventing access to non-public destinations
//! (`execution/web-fetch/request.ts`).
//!
//! The same layering as eve: [`request_public_url`] validates the scheme and any IP-literal
//! host before each hop, then hands the hop to a [`PublicUrlTransport`] together with a
//! [`PublicLookup`]. The transport resolves hostnames only through that lookup, which rejects
//! the hostname if *any* resolved address is non-public and connects using exactly those
//! results (eve's `createPublicLookup` socket lookup). Because the check runs inside the
//! connection's own resolution, a DNS answer cannot change between validation and connect
//! (DNS rebinding). Redirects are followed manually so every hop is re-validated.
//!
//! [`PublicUrlNetwork`] is the seam eve's tests mock through `node:dns` and `undici`: a
//! [`HostLookup`] (DNS) and a [`PublicUrlTransport`] (fetch). [`PublicUrlNetwork::system`]
//! wires the OS resolver and a reqwest client.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_definitions::tool::ToolError;
use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use parking_lot::Mutex;
use url::Url;

use adam_protocol::network_address::{is_loopback_hostname, is_private_or_reserved_ip};

const MAX_REDIRECTS: usize = 10;
const UNSAFE_DESTINATION_ERROR: &str =
    "URL must not target localhost, private, link-local, or reserved IP addresses.";
const TIMEOUT_ERROR: &str = "The operation was aborted due to timeout";

/// Options for an SSRF-safe HTTPS request.
#[derive(Clone, Debug)]
pub struct PublicUrlRequestOptions {
    pub headers: BTreeMap<String, String>,
    pub max_response_size: usize,
    /// The deadline for the whole request, every redirect hop and the body included (eve's
    /// `AbortSignal.timeout`).
    pub timeout: Duration,
    pub abort: Option<CancelToken>,
}

/// A fully read response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicUrlResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    /// The final URL after redirects.
    pub url: String,
}

impl PublicUrlResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }
    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Why a [`PublicLookup`] refused a hostname.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LookupError {
    /// At least one resolved address is loopback, private, link-local, or reserved.
    UnsafeDestination,
    /// DNS failed or returned nothing (Node's `getaddrinfo ENOTFOUND`).
    NotFound { hostname: String, detail: String },
}

impl fmt::Display for LookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LookupError::UnsafeDestination => f.write_str(UNSAFE_DESTINATION_ERROR),
            LookupError::NotFound { hostname, detail } if detail.is_empty() => {
                write!(f, "getaddrinfo ENOTFOUND {hostname}")
            }
            LookupError::NotFound { hostname, detail } => {
                write!(f, "getaddrinfo ENOTFOUND {hostname}: {detail}")
            }
        }
    }
}

impl std::error::Error for LookupError {}

/// DNS resolution for public-URL requests (eve: `dns.lookup(hostname, { all: true, verbatim:
/// true })`): every address, in resolver order.
pub trait HostLookup: Send + Sync {
    fn lookup<'a>(&'a self, hostname: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>>;
}

/// The operating system resolver.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemHostLookup;

impl HostLookup for SystemHostLookup {
    fn lookup<'a>(&'a self, hostname: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>> {
        Box::pin(async move {
            Ok(tokio::net::lookup_host((hostname, 0))
                .await?
                .map(|address| address.ip())
                .collect())
        })
    }
}

/// The validating socket lookup a transport must resolve hostnames through (eve's
/// `createPublicLookup`). It records the first rejection so the request can report it verbatim
/// instead of a transport's wrapped connect error.
#[derive(Clone)]
pub struct PublicLookup {
    dns: Arc<dyn HostLookup>,
    rejection: Arc<Mutex<Option<LookupError>>>,
}

impl fmt::Debug for PublicLookup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublicLookup").finish_non_exhaustive()
    }
}

impl PublicLookup {
    pub fn new(dns: Arc<dyn HostLookup>) -> Self {
        Self {
            dns,
            rejection: Arc::new(Mutex::new(None)),
        }
    }

    /// Resolves `hostname` and returns every address, or rejects it when any address is not
    /// public. A connection must use exactly the returned addresses.
    pub async fn resolve(&self, hostname: &str) -> Result<Vec<IpAddr>, LookupError> {
        let result = self.resolve_unrecorded(hostname).await;
        if let Err(error) = &result {
            self.rejection.lock().get_or_insert_with(|| error.clone());
        }
        result
    }

    async fn resolve_unrecorded(&self, hostname: &str) -> Result<Vec<IpAddr>, LookupError> {
        let addresses = self
            .dns
            .lookup(hostname)
            .await
            .map_err(|error| LookupError::NotFound {
                hostname: hostname.to_string(),
                detail: error.to_string(),
            })?;
        if addresses.is_empty() {
            return Err(LookupError::NotFound {
                hostname: hostname.to_string(),
                detail: String::new(),
            });
        }
        if addresses
            .iter()
            .any(|address| is_private_or_reserved_ip(*address))
        {
            return Err(LookupError::UnsafeDestination);
        }
        Ok(addresses)
    }

    /// The first hostname this lookup refused, if any.
    pub fn rejection(&self) -> Option<LookupError> {
        self.rejection.lock().clone()
    }
}

/// One hop handed to a [`PublicUrlTransport`]. Redirects are never followed by the transport
/// (eve's `redirect: "manual"`).
#[derive(Clone, Debug)]
pub struct PublicUrlHop {
    pub url: Url,
    pub headers: BTreeMap<String, String>,
    /// The only resolver the transport may use for a hostname URL.
    pub lookup: PublicLookup,
}

/// The transport's response: status and headers, with the body still streaming.
pub struct PublicUrlHopResponse {
    pub status: u16,
    /// Lower-cased header names.
    pub headers: BTreeMap<String, String>,
    pub body: BoxStream<'static, Result<Bytes, ToolError>>,
}

impl fmt::Debug for PublicUrlHopResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublicUrlHopResponse")
            .field("status", &self.status)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

/// Performs a single request hop (eve: `fetch` with the per-request undici dispatcher).
pub trait PublicUrlTransport: Send + Sync {
    fn fetch(&self, hop: PublicUrlHop) -> BoxFuture<'_, Result<PublicUrlHopResponse, ToolError>>;
}

/// A reqwest transport whose only DNS resolver is the hop's [`PublicLookup`]. Environment
/// proxies are ignored, as undici's `Agent` ignores them: a proxy would resolve the host
/// itself and bypass the pinned, validated addresses.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReqwestPublicUrlTransport;

struct PinnedResolver(PublicLookup);

impl reqwest::dns::Resolve for PinnedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let lookup = self.0.clone();
        Box::pin(async move {
            let addresses = lookup.resolve(name.as_str()).await?;
            let addrs: reqwest::dns::Addrs = Box::new(
                addresses
                    .into_iter()
                    .map(|address| SocketAddr::new(address, 0)),
            );
            Ok(addrs)
        })
    }
}

impl PublicUrlTransport for ReqwestPublicUrlTransport {
    fn fetch(&self, hop: PublicUrlHop) -> BoxFuture<'_, Result<PublicUrlHopResponse, ToolError>> {
        Box::pin(async move {
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .dns_resolver(Arc::new(PinnedResolver(hop.lookup.clone())))
                .user_agent(crate::http::USER_AGENT)
                .build()
                .map_err(|error| ToolError::message(error.to_string()))?;
            let mut request = client.get(hop.url.as_str());
            for (name, value) in &hop.headers {
                request = request.header(name, value);
            }
            let response = request
                .send()
                .await
                .map_err(|error| match hop.lookup.rejection() {
                    Some(rejection) => ToolError::message(rejection.to_string()),
                    None => ToolError::message(format!("fetch failed: {error}")),
                })?;
            let status = response.status().as_u16();
            let headers = response
                .headers()
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .to_str()
                        .ok()
                        .map(|value| (name.as_str().to_ascii_lowercase(), value.to_string()))
                })
                .collect();
            let body = response
                .bytes_stream()
                .map(|chunk| {
                    chunk.map_err(|error| ToolError::message(format!("fetch failed: {error}")))
                })
                .boxed();
            Ok(PublicUrlHopResponse {
                status,
                headers,
                body,
            })
        })
    }
}

/// DNS plus transport for [`request_public_url_with`].
#[derive(Clone)]
pub struct PublicUrlNetwork {
    pub dns: Arc<dyn HostLookup>,
    pub transport: Arc<dyn PublicUrlTransport>,
}

impl fmt::Debug for PublicUrlNetwork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublicUrlNetwork").finish_non_exhaustive()
    }
}

impl PublicUrlNetwork {
    /// The OS resolver and a reqwest client.
    pub fn system() -> Self {
        Self {
            dns: Arc::new(SystemHostLookup),
            transport: Arc::new(ReqwestPublicUrlTransport),
        }
    }
}

/// Fetches `url_text`, following up to ten redirects, refusing loopback/private/reserved
/// destinations at every hop (both literal hosts and every resolved address).
pub async fn request_public_url(
    url_text: &str,
    options: &PublicUrlRequestOptions,
) -> Result<PublicUrlResponse, ToolError> {
    request_public_url_with(&PublicUrlNetwork::system(), url_text, options).await
}

/// [`request_public_url`] over an injected network (the seam eve's `request.test.ts` mocks).
pub async fn request_public_url_with(
    network: &PublicUrlNetwork,
    url_text: &str,
    options: &PublicUrlRequestOptions,
) -> Result<PublicUrlResponse, ToolError> {
    let request = tokio::time::timeout(options.timeout, request_hops(network, url_text, options));
    let result = match &options.abort {
        Some(abort) => tokio::select! {
            result = request => result,
            _ = abort.cancelled() => return Err(ToolError::Cancelled),
        },
        None => request.await,
    };
    result.unwrap_or_else(|_| Err(ToolError::message(TIMEOUT_ERROR)))
}

async fn request_hops(
    network: &PublicUrlNetwork,
    url_text: &str,
    options: &PublicUrlRequestOptions,
) -> Result<PublicUrlResponse, ToolError> {
    let mut url = parse_https_url(url_text)?;
    let mut redirect_count = 0;
    loop {
        let response = request_once(network, &url, options).await?;
        let location = response.headers.get("location").cloned();
        if let Some(location) = location
            && matches!(response.status, 301 | 302 | 303 | 307 | 308)
            && redirect_count < MAX_REDIRECTS
        {
            // Dropping the response cancels its body.
            drop(response);
            let next = url
                .join(&location)
                .map_err(|_| ToolError::message("URL must be a valid absolute https:// URL."))?;
            url = parse_https_url(next.as_str())?;
            redirect_count += 1;
            continue;
        }
        return consume_response(response, url.as_str(), options.max_response_size).await;
    }
}

fn parse_https_url(url_text: &str) -> Result<Url, ToolError> {
    let url = Url::parse(url_text)
        .map_err(|_| ToolError::message("URL must be a valid absolute https:// URL."))?;
    if url.scheme() != "https" {
        return Err(ToolError::message("URL must start with https://"));
    }
    if url.host_str().is_none() {
        return Err(ToolError::message(
            "URL must be a valid absolute https:// URL.",
        ));
    }
    Ok(url)
}

/// Rejects IP-literal hosts outside the public ranges and every `localhost` name before any
/// DNS resolution (eve's `assertPublicHostname`).
fn assert_public_hostname(url: &Url) -> Result<(), ToolError> {
    let unsafe_destination = match url.host() {
        Some(url::Host::Ipv4(address)) => is_private_or_reserved_ip(IpAddr::V4(address)),
        Some(url::Host::Ipv6(address)) => is_private_or_reserved_ip(IpAddr::V6(address)),
        Some(url::Host::Domain(domain)) => match domain.parse::<IpAddr>() {
            Ok(address) => is_private_or_reserved_ip(address),
            Err(_) => is_loopback_hostname(domain),
        },
        None => true,
    };
    if unsafe_destination {
        return Err(ToolError::message(UNSAFE_DESTINATION_ERROR));
    }
    Ok(())
}

async fn request_once(
    network: &PublicUrlNetwork,
    url: &Url,
    options: &PublicUrlRequestOptions,
) -> Result<PublicUrlHopResponse, ToolError> {
    assert_public_hostname(url)?;
    let lookup = PublicLookup::new(network.dns.clone());
    let result = network
        .transport
        .fetch(PublicUrlHop {
            url: url.clone(),
            headers: options.headers.clone(),
            lookup: lookup.clone(),
        })
        .await;
    // A transport that swallowed the lookup's rejection must still fail the hop with it.
    match (result, lookup.rejection()) {
        (_, Some(rejection)) => Err(ToolError::message(rejection.to_string())),
        (result, None) => result,
    }
}

async fn consume_response(
    response: PublicUrlHopResponse,
    url: &str,
    max_response_size: usize,
) -> Result<PublicUrlResponse, ToolError> {
    let declared = response
        .headers
        .get("content-length")
        .and_then(|value| parse_content_length(value));
    if declared.is_some_and(|declared| declared > max_response_size as u64) {
        return Err(response_too_large());
    }
    let PublicUrlHopResponse {
        status,
        headers,
        body: mut stream,
    } = response;
    let mut body: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if body.len() + chunk.len() > max_response_size {
            return Err(response_too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(PublicUrlResponse {
        status,
        headers,
        body,
        url: url.to_string(),
    })
}

/// `Number.parseInt(value, 10)`: leading digits after optional whitespace; a non-numeric value
/// declares nothing.
fn parse_content_length(value: &str) -> Option<u64> {
    let trimmed = value.trim_start();
    if trimmed.starts_with('-') {
        return None;
    }
    let digits: String = trimmed
        .strip_prefix('+')
        .unwrap_or(trimmed)
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    if digits.is_empty() {
        return None;
    }
    Some(digits.parse::<u64>().unwrap_or(u64::MAX))
}

fn response_too_large() -> ToolError {
    ToolError::message("Response too large (exceeds 5 MB limit).")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_urls() {
        assert!(parse_https_url("http://example.com").is_err());
        assert!(parse_https_url("not a url").is_err());
        assert!(parse_https_url("https://example.com/x").is_ok());
    }

    #[test]
    fn parses_content_length_like_parse_int() {
        assert_eq!(parse_content_length("101"), Some(101));
        assert_eq!(parse_content_length(" 12abc"), Some(12));
        assert_eq!(parse_content_length("-1"), None);
        assert_eq!(parse_content_length("abc"), None);
    }
}
