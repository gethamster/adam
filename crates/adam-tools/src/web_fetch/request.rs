//! Requests an untrusted HTTPS URL while preventing access to non-public destinations
//! (`execution/web-fetch/request.ts`).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_definitions::tool::ToolError;
use futures::StreamExt;
use url::Url;

use crate::network_address::{is_loopback_hostname, is_private_or_reserved_ip};

const MAX_REDIRECTS: usize = 10;
const UNSAFE_DESTINATION_ERROR: &str =
    "URL must not target localhost, private, link-local, or reserved IP addresses.";

/// Options for an SSRF-safe HTTPS request.
#[derive(Clone, Debug)]
pub struct PublicUrlRequestOptions {
    pub headers: BTreeMap<String, String>,
    pub max_response_size: usize,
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

/// Fetches `url_text`, following up to ten redirects, refusing loopback/private/reserved
/// destinations at every hop (both literal hosts and every resolved address).
pub async fn request_public_url(
    url_text: &str,
    options: &PublicUrlRequestOptions,
) -> Result<PublicUrlResponse, ToolError> {
    let mut url = parse_https_url(url_text)?;
    for _ in 0..=MAX_REDIRECTS {
        let response = request_once(&url, options).await?;
        let status = response.status().as_u16();
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        if let Some(location) = location
            && matches!(status, 301 | 302 | 303 | 307 | 308)
        {
            let next = url
                .join(&location)
                .map_err(|_| ToolError::message("URL must be a valid absolute https:// URL."))?;
            url = parse_https_url(next.as_str())?;
            continue;
        }
        return consume_response(response, url.as_str(), options).await;
    }
    Err(ToolError::message("Too many redirects."))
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

async fn request_once(
    url: &Url,
    options: &PublicUrlRequestOptions,
) -> Result<reqwest::Response, ToolError> {
    let host = url.host_str().unwrap_or_default().to_string();
    let hostname = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(&host)
        .to_string();
    let port = url.port_or_known_default().unwrap_or(443);
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(options.timeout)
        .user_agent(adam_model::http::USER_AGENT);
    if let Ok(ip) = hostname.parse::<std::net::IpAddr>() {
        if is_private_or_reserved_ip(ip) {
            return Err(ToolError::message(UNSAFE_DESTINATION_ERROR));
        }
    } else {
        if is_loopback_hostname(&hostname) {
            return Err(ToolError::message(UNSAFE_DESTINATION_ERROR));
        }
        let addresses: Vec<SocketAddr> = tokio::net::lookup_host((hostname.as_str(), port))
            .await
            .map_err(|error| {
                ToolError::message(format!("getaddrinfo ENOTFOUND {hostname}: {error}"))
            })?
            .collect();
        if addresses.is_empty() {
            return Err(ToolError::message(format!(
                "getaddrinfo ENOTFOUND {hostname}"
            )));
        }
        if addresses
            .iter()
            .any(|address| is_private_or_reserved_ip(address.ip()))
        {
            return Err(ToolError::message(UNSAFE_DESTINATION_ERROR));
        }
        builder = builder.resolve_to_addrs(&hostname, &addresses);
    }
    let client = builder
        .build()
        .map_err(|error| ToolError::message(error.to_string()))?;
    let mut request = client.get(url.as_str());
    for (name, value) in &options.headers {
        request = request.header(name, value);
    }
    let send = request.send();
    let response = match &options.abort {
        Some(abort) => tokio::select! {
            response = send => response,
            _ = abort.cancelled() => return Err(ToolError::Cancelled),
        },
        None => send.await,
    };
    response.map_err(|error| {
        if error.is_timeout() {
            ToolError::message("The operation was aborted due to timeout")
        } else {
            ToolError::message(format!("fetch failed: {error}"))
        }
    })
}

async fn consume_response(
    response: reqwest::Response,
    url: &str,
    options: &PublicUrlRequestOptions,
) -> Result<PublicUrlResponse, ToolError> {
    if let Some(declared) = response.content_length()
        && declared as usize > options.max_response_size
    {
        return Err(response_too_large());
    }
    let status = response.status().as_u16();
    let headers: BTreeMap<String, String> = response
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_ascii_lowercase(), value.to_string()))
        })
        .collect();
    let mut body: Vec<u8> = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        if options
            .abort
            .as_ref()
            .is_some_and(CancelToken::is_cancelled)
        {
            return Err(ToolError::Cancelled);
        }
        let chunk = chunk.map_err(|error| ToolError::message(format!("fetch failed: {error}")))?;
        if body.len() + chunk.len() > options.max_response_size {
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
}
