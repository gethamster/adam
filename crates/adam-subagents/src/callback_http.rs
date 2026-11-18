//! The restricted HTTP transport for caller-supplied callback capabilities.

use std::net::SocketAddr;
use std::sync::Arc;

use adam_protocol::network_address::{is_loopback_hostname, is_private_or_reserved_ip_address};
use adam_tools::web_fetch::HostLookup;
use parking_lot::Mutex;
use url::Url;

use crate::http::{HttpError, HttpRequest, HttpResponse, HttpResult, is_redirect_status};

/// Callback replies are acknowledgements, not an unbounded data download.
pub(crate) const MAX_CALLBACK_RESPONSE_BYTES: usize = 64 * 1024;

// Callback I/O executes in durable steps (or standalone HTTP callers), never a workflow body.
#[allow(clippy::disallowed_methods)]
pub(crate) fn allow_development_loopback() -> bool {
    local_development_server(|name| std::env::var(name).ok())
}

fn local_development_server(env: impl Fn(&str) -> Option<String>) -> bool {
    ["ADAM_DEV", "EVE_DEV"]
        .iter()
        .any(|name| env(name).as_deref() == Some("1"))
        || (env("VERCEL").is_some_and(|value| !value.is_empty())
            && env("ADAM_ENV").or_else(|| env("VERCEL_ENV")).as_deref() == Some("development"))
}

fn blocked(host: &str, allow_loopback: bool) -> bool {
    is_private_or_reserved_ip_address(host) && !(allow_loopback && is_loopback_hostname(host))
}

pub(crate) fn validate_url(url_text: &str, allow_loopback: bool) -> HttpResult<Url> {
    let url = Url::parse(url_text)
        .map_err(|_| HttpError::unsafe_destination("Callback URL must use http or https."))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(HttpError::unsafe_destination(
            "Callback URL must use http or https.",
        ));
    }
    if blocked(url.host_str().expect("host checked"), allow_loopback) {
        return Err(HttpError::blocked_destination());
    }
    Ok(url)
}

#[derive(Clone)]
struct CallbackResolver {
    dns: Arc<dyn HostLookup>,
    allow_loopback: bool,
    blocked: Arc<Mutex<bool>>,
}

impl reqwest::dns::Resolve for CallbackResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let resolver = self.clone();
        Box::pin(async move {
            let addresses = resolver.dns.lookup(name.as_str()).await?;
            if addresses
                .iter()
                .any(|address| blocked(&address.to_string(), resolver.allow_loopback))
            {
                *resolver.blocked.lock() = true;
                return Err(Box::new(HttpError::blocked_destination()) as _);
            }
            if addresses.is_empty() {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "Callback hostname did not resolve.",
                )) as _);
            }
            let addresses: reqwest::dns::Addrs =
                Box::new(addresses.into_iter().map(|ip| SocketAddr::new(ip, 0)));
            Ok(addresses)
        })
    }
}

pub(crate) async fn send(
    request: HttpRequest,
    allow_loopback: bool,
    dns: Arc<dyn HostLookup>,
) -> HttpResult<HttpResponse> {
    let url = validate_url(&request.url, allow_loopback)?;
    let resolver = CallbackResolver {
        dns,
        allow_loopback,
        blocked: Arc::new(Mutex::new(false)),
    };
    // The socket uses only this lookup's validated answers. A proxy could resolve the name
    // independently, and a shared connection pool could reuse a socket from another policy.
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        // Acknowledgements do not need compressed payloads. Automatic decoding removes the
        // declared Content-Length before it can be checked against the wire response limit.
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .dns_resolver(Arc::new(resolver.clone()))
        .build()
        .map_err(|_| HttpError::new("Callback transport could not be initialized."))?;
    let mut builder = client.post(url);
    for (name, value) in request.headers {
        builder = builder.header(name, value);
    }
    if let Some(body) = request.body {
        builder = builder.body(body);
    }
    let mut response = builder.send().await.map_err(|_| {
        if *resolver.blocked.lock() {
            HttpError::blocked_destination()
        } else {
            // reqwest errors carry the capability URL. Neither returned errors nor logs may
            // reveal that token, including errors produced while reading the response.
            HttpError::new("Callback request failed before receiving a response.")
        }
    })?;
    let status = response.status().as_u16();
    if is_redirect_status(status) {
        return Err(HttpError::new(crate::http::UNEXPECTED_REDIRECT_ERROR));
    }
    if response
        .content_length()
        .is_some_and(|size| size > MAX_CALLBACK_RESPONSE_BYTES as u64)
    {
        return Err(response_too_large());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| HttpError::new("Callback response body could not be read."))?
    {
        if chunk.len() > MAX_CALLBACK_RESPONSE_BYTES - body.len() {
            return Err(response_too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(HttpResponse {
        status,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

pub(crate) fn response_too_large() -> HttpError {
    HttpError::new(format!(
        "Response too large (exceeds {MAX_CALLBACK_RESPONSE_BYTES} bytes)."
    ))
}

#[cfg(test)]
#[path = "callback_http_tests.rs"]
mod tests;
