//! The outbound HTTP seam for remote agent dispatch.
//!
//! eve calls the global `fetch`; adam injects this trait so every remote-dispatch code path is
//! testable without a live server and so the host can supply one configured client.

use std::collections::BTreeMap;

use adam_definitions::BoxFuture;
use serde::Serialize;

pub type HttpResult<T> = Result<T, HttpError>;

/// A transport-level failure (DNS, connect, TLS, body read). Never an HTTP status.
#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error("{0}")]
    Transport(String),
    /// A callback destination forbidden by the network policy; retrying cannot authorize it.
    #[error("Callback delivery refused: {0}")]
    UnsafeDestination(String),
}

impl HttpError {
    pub fn new(message: impl std::fmt::Display) -> Self {
        HttpError::Transport(message.to_string())
    }
    pub(crate) fn unsafe_destination(message: impl Into<String>) -> Self {
        Self::UnsafeDestination(message.into())
    }
    pub(crate) fn blocked_destination() -> Self {
        Self::unsafe_destination(
            "URL must not target localhost, private, link-local, or reserved IP addresses.",
        )
    }
    /// A destination-policy refusal is permanent and must not be retried.
    pub fn is_unsafe_destination(&self) -> bool {
        matches!(self, Self::UnsafeDestination(_))
    }
}

/// What a request does with a 3xx response (`RequestInit["redirect"]`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RedirectPolicy {
    /// Follow redirects (`fetch`'s default).
    #[default]
    Follow,
    /// Fail the request on any redirect status (`redirect: "error"`). eve uses it for every
    /// callback-shaped POST (`postSessionCallbackRequest`, task input delivery): a validated
    /// callback host could otherwise 3xx-bounce the framework to an internal or metadata
    /// address after the URL check already passed.
    Error,
}

/// The transport error a refused redirect raises (undici's `fetch failed` with cause
/// `unexpected redirect`).
pub const UNEXPECTED_REDIRECT_ERROR: &str = "fetch failed: unexpected redirect";

/// The statuses `fetch` treats as redirects.
pub fn is_redirect_status(status: u16) -> bool {
    matches!(status, 301 | 302 | 303 | 307 | 308)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: &'static str,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    /// Already-serialized JSON body, or `None` for a bodyless request.
    pub body: Option<String>,
    pub redirect: RedirectPolicy,
    /// Restricts callback capabilities to validated destinations and bounded replies.
    pub callback: bool,
}

impl HttpRequest {
    pub fn post(url: impl Into<String>) -> Self {
        HttpRequest {
            method: "POST",
            url: url.into(),
            headers: BTreeMap::new(),
            body: None,
            redirect: RedirectPolicy::Follow,
            callback: false,
        }
    }
    /// Applies the runtime callback transport policy, including refusing redirects.
    pub fn for_callback(mut self) -> Self {
        self.callback = true;
        self.redirect = RedirectPolicy::Error;
        self
    }
    /// Refuses redirects (`redirect: "error"`).
    pub fn refusing_redirects(mut self) -> Self {
        self.redirect = RedirectPolicy::Error;
        self
    }
    pub fn with_json_body<T: Serialize>(mut self, body: &T) -> HttpResult<Self> {
        self.body = Some(serde_json::to_string(body).map_err(HttpError::new)?);
        self.headers
            .insert("content-type".into(), "application/json".into());
        Ok(self)
    }
    pub fn with_headers(mut self, headers: BTreeMap<String, String>) -> Self {
        self.headers.extend(headers);
        self
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
}

impl HttpResponse {
    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }
    pub fn json(&self) -> Option<adam_protocol::JsonValue> {
        serde_json::from_str(&self.body).ok()
    }
}

/// One outbound request/response round trip.
pub trait RemoteHttp: Send + Sync {
    fn send<'a>(&'a self, request: HttpRequest) -> BoxFuture<'a, HttpResult<HttpResponse>>;
}

/// The process HTTP client. Requests that refuse redirects go through a second client whose
/// redirect policy is `none`, and any redirect status they receive fails the request.
#[derive(Clone, Debug)]
pub struct ReqwestRemoteHttp {
    client: reqwest::Client,
    no_redirect_client: reqwest::Client,
}

impl Default for ReqwestRemoteHttp {
    fn default() -> Self {
        Self::new(reqwest::Client::new())
    }
}

impl ReqwestRemoteHttp {
    pub fn new(client: reqwest::Client) -> Self {
        let no_redirect_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("a default reqwest client builds");
        Self {
            client,
            no_redirect_client,
        }
    }
}

impl RemoteHttp for ReqwestRemoteHttp {
    fn send<'a>(&'a self, request: HttpRequest) -> BoxFuture<'a, HttpResult<HttpResponse>> {
        if request.callback {
            return Box::pin(async move {
                if adam_workflow::body_guard::in_workflow_body_poll() {
                    return Err(HttpError::new(
                        "Callback HTTP requests must run inside a durable step.",
                    ));
                }
                crate::callback_http::send(
                    request,
                    crate::callback_http::allow_development_loopback(),
                    std::sync::Arc::new(adam_tools::web_fetch::SystemHostLookup),
                )
                .await
            });
        }
        let client = match request.redirect {
            RedirectPolicy::Follow => self.client.clone(),
            RedirectPolicy::Error => self.no_redirect_client.clone(),
        };
        Box::pin(async move {
            let mut builder = match request.method {
                "GET" => client.get(&request.url),
                _ => client.post(&request.url),
            };
            for (name, value) in &request.headers {
                builder = builder.header(name, value);
            }
            if let Some(body) = request.body {
                builder = builder.body(body);
            }
            let response = builder.send().await.map_err(HttpError::new)?;
            let status = response.status().as_u16();
            if request.redirect == RedirectPolicy::Error && is_redirect_status(status) {
                return Err(HttpError::new(UNEXPECTED_REDIRECT_ERROR));
            }
            let body = response.text().await.map_err(HttpError::new)?;
            Ok(HttpResponse { status, body })
        })
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod testing {
    //! A recording double for the outbound HTTP seam.

    use std::sync::{Arc, Mutex};

    use super::*;

    type Responder = Arc<dyn Fn(&HttpRequest) -> HttpResult<HttpResponse> + Send + Sync>;

    #[derive(Clone)]
    pub struct FakeRemoteHttp {
        requests: Arc<Mutex<Vec<HttpRequest>>>,
        respond: Responder,
    }

    impl FakeRemoteHttp {
        /// Answers every request with `status` and `body`.
        pub fn constant(status: u16, body: impl Into<String>) -> Self {
            let body = body.into();
            Self::responding(move |_| {
                Ok(HttpResponse {
                    status,
                    body: body.clone(),
                })
            })
        }
        pub fn responding(
            respond: impl Fn(&HttpRequest) -> HttpResult<HttpResponse> + Send + Sync + 'static,
        ) -> Self {
            FakeRemoteHttp {
                requests: Arc::new(Mutex::new(Vec::new())),
                respond: Arc::new(respond),
            }
        }
        pub fn requests(&self) -> Vec<HttpRequest> {
            self.requests.lock().expect("not poisoned").clone()
        }
        pub fn last_request(&self) -> Option<HttpRequest> {
            self.requests.lock().expect("not poisoned").last().cloned()
        }
        pub fn last_body(&self) -> Option<adam_protocol::JsonValue> {
            serde_json::from_str(&self.last_request()?.body?).ok()
        }
    }

    impl RemoteHttp for FakeRemoteHttp {
        fn send<'a>(&'a self, request: HttpRequest) -> BoxFuture<'a, HttpResult<HttpResponse>> {
            if request.callback {
                if let Err(error) = crate::callback_http::validate_url(
                    &request.url,
                    crate::callback_http::allow_development_loopback(),
                ) {
                    return Box::pin(async move { Err(error) });
                }
            }
            self.requests
                .lock()
                .expect("not poisoned")
                .push(request.clone());
            // Behaves like the real transport: a refused redirect is a transport error.
            let result = (self.respond)(&request).and_then(|response| {
                if request.redirect == RedirectPolicy::Error && is_redirect_status(response.status)
                {
                    Err(HttpError::new(UNEXPECTED_REDIRECT_ERROR))
                } else if request.callback
                    && response.body.len() > crate::callback_http::MAX_CALLBACK_RESPONSE_BYTES
                {
                    Err(crate::callback_http::response_too_large())
                } else {
                    Ok(response)
                }
            });
            Box::pin(async move { result })
        }
    }
}
