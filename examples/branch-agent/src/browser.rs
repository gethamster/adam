//! Narrow HTTP adapter to Runs-owned browser sessions. Tokens never enter tool state.
use adam::channel::http::{ChannelRequest, ChannelResponse};
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Clone, Copy)]
pub enum BrowserOperation {
    Login,
    Callback,
    Session,
    Logout,
}
impl BrowserOperation {
    fn path(self) -> &'static str {
        match self {
            Self::Login => "/internal/browser/login",
            Self::Callback => "/internal/browser/callback",
            Self::Session => "/internal/browser/session",
            Self::Logout => "/internal/browser/logout",
        }
    }
}

pub struct BrowserReply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

pub struct BrowserClient {
    base: String,
    token: String,
    client: reqwest::Client,
}

impl BrowserClient {
    pub fn new(base: &str, token: String, public_origin: &str) -> anyhow::Result<Self> {
        Self::new_with_local_mode(base, token, public_origin, false)
    }
    pub fn new_with_local_mode(
        base: &str,
        token: String,
        public_origin: &str,
        local: bool,
    ) -> anyhow::Result<Self> {
        let base_url = url::Url::parse(base)?;
        let origin = url::Url::parse(public_origin)?;
        let bare_origin = |u: &url::Url| {
            u.host_str().is_some()
                && u.username().is_empty()
                && u.password().is_none()
                && u.path() == "/"
                && u.query().is_none()
                && u.fragment().is_none()
        };
        anyhow::ensure!(bare_origin(&base_url), "invalid Runs origin");
        let loopback = base_url.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        anyhow::ensure!(
            base_url.scheme() == "https" || (base_url.scheme() == "http" && loopback),
            "private auth requires HTTPS or loopback"
        );
        anyhow::ensure!(
            bare_origin(&origin)
                && (origin.scheme() == "https"
                    || (local && adam_runs::local_auth::validate_origin(public_origin).is_ok())),
            "public origin must use HTTPS"
        );
        anyhow::ensure!(token.len() >= 32, "private auth token is too short");
        Ok(Self {
            base: base.trim_end_matches('/').into(),
            token,
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }

    // Host configuration is read outside deterministic agent workflows.
    #[allow(clippy::disallowed_methods)]
    pub fn configured() -> anyhow::Result<Self> {
        Self::new_with_local_mode(
            &std::env::var("ADAM_RUNS_API_URL")?,
            std::env::var("ADAM_RUNS_AGENT_TOKEN")?,
            &std::env::var("ADAM_BROWSER_PUBLIC_ORIGIN")?,
            local_login_enabled(),
        )
    }

    pub async fn request(
        &self,
        operation: BrowserOperation,
        cookie: Option<&str>,
        body: Value,
    ) -> anyhow::Result<BrowserReply> {
        self.request_path(operation.path(), cookie, body).await
    }
    async fn request_path(
        &self,
        path: &str,
        cookie: Option<&str>,
        body: Value,
    ) -> anyhow::Result<BrowserReply> {
        let mut request = self
            .client
            .post(format!("{}{}", self.base, path))
            .bearer_auth(&self.token)
            .json(&body);
        if let Some(cookie) = cookie {
            anyhow::ensure!(cookie.len() <= 8192, "cookie header too large");
            request = request.header("cookie", cookie);
        }
        let mut response = request.send().await?;
        let status = response.status().as_u16();
        let mut headers = Vec::new();
        for name in ["set-cookie", "location", "content-type"] {
            for value in response.headers().get_all(name) {
                headers.push((name.into(), value.to_str()?.into()));
            }
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            anyhow::ensure!(
                body.len() + chunk.len() <= 64 * 1024,
                "private auth response too large"
            );
            body.extend_from_slice(&chunk);
        }
        Ok(BrowserReply {
            status,
            headers,
            body,
        })
    }
}

pub fn session_metadata(request: &ChannelRequest) -> Value {
    json!({"method":request.method.as_str(),"origin":request.header("origin"),
        "csrf_token":request.header("x-adam-csrf")})
}

#[allow(clippy::disallowed_methods)]
pub(crate) fn local_login_enabled() -> bool {
    std::env::var("ADAM_LOCAL_MODE").ok().as_deref() == Some("loopback-compose")
}

fn local_login_form() -> ChannelResponse {
    ChannelResponse::html(http::StatusCode::OK, r#"<!doctype html><title>Local sign in</title><form><label>Installation access token <input type=password id=token autocomplete=off></label><button>Sign in</button></form><p id=error></p><script>document.querySelector('form').onsubmit=async(e)=>{e.preventDefault();let r=await fetch('/auth/login',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({token:document.querySelector('#token').value})});if(r.ok)location.href='/';else document.querySelector('#error').textContent='Sign in failed';}</script>"#).with_header("cache-control", "no-store")
}

#[allow(clippy::disallowed_methods)]
pub async fn public_route(request: ChannelRequest, operation: BrowserOperation) -> ChannelResponse {
    let local = local_login_enabled();
    if local && matches!(operation, BrowserOperation::Login) && request.method == http::Method::GET
    {
        return local_login_form();
    }
    match BrowserClient::configured() {
        Ok(client) => public_route_with_client(request, operation, &client, local).await,
        Err(_) => ChannelResponse::json(
            http::StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error":"browser authentication unavailable"}),
        )
        .with_header("cache-control", "no-store"),
    }
}
pub async fn public_route_with_client(
    request: ChannelRequest,
    operation: BrowserOperation,
    client: &BrowserClient,
    local: bool,
) -> ChannelResponse {
    if local && matches!(operation, BrowserOperation::Login) && request.method == http::Method::GET
    {
        return local_login_form();
    }

    let result = async {
        let body = match operation {
            BrowserOperation::Login if local => {
                let input: Value = request.json::<Value>()?;
                json!({"token":input.get("token").and_then(Value::as_str).unwrap_or_default(),"origin":request.header("origin").unwrap_or_default()})
            },
            BrowserOperation::Login => json!({}),
            BrowserOperation::Callback => json!({"code":request.query("code").unwrap_or_default(),
                "state":request.query("state").unwrap_or_default()}),
            BrowserOperation::Session | BrowserOperation::Logout => session_metadata(&request),
        };
        client
            .request(operation, request.header("cookie"), body)
            .await
    }
    .await;
    let mut response = match result {
        Ok(reply) => {
            let status =
                http::StatusCode::from_u16(reply.status).unwrap_or(http::StatusCode::BAD_GATEWAY);
            let mut response = ChannelResponse::new(status).with_body(reply.body);
            for (name, value) in reply.headers {
                if let (Ok(name), Ok(value)) = (
                    http::header::HeaderName::from_bytes(name.as_bytes()),
                    http::header::HeaderValue::from_str(&value),
                ) {
                    response.headers.append(name, value);
                }
            }
            response
        }
        Err(_) => ChannelResponse::json(
            http::StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error":"browser authentication unavailable"}),
        ),
    };
    response = response
        .with_header("cache-control", "no-store")
        .with_header("referrer-policy", "no-referrer");
    response
}

pub async fn session_subject(
    request: &ChannelRequest,
) -> Result<String, adam_runs::auth::AuthError> {
    if request.header("cookie").is_none() {
        return Err(adam_runs::auth::AuthError::Unauthenticated);
    }
    let client =
        BrowserClient::configured().map_err(|_| adam_runs::auth::AuthError::Unavailable)?;
    session_subject_with_client(request, &client).await
}
pub async fn session_subject_with_client(
    request: &ChannelRequest,
    client: &BrowserClient,
) -> Result<String, adam_runs::auth::AuthError> {
    use adam_runs::auth::AuthError;
    if request.header("cookie").is_none() {
        return Err(AuthError::Unauthenticated);
    }
    let reply = client
        .request(
            BrowserOperation::Session,
            request.header("cookie"),
            session_metadata(request),
        )
        .await
        .map_err(|_| AuthError::Unavailable)?;
    match reply.status {
        200 => serde_json::from_slice::<Value>(&reply.body)
            .ok()
            .and_then(|value| {
                value
                    .get("subject")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .filter(|subject| !subject.is_empty())
            .ok_or(AuthError::Unauthenticated),
        401 => Err(AuthError::Unauthenticated),
        403 => Err(AuthError::Forbidden),
        _ => Err(AuthError::Unavailable),
    }
}

/// Fixed operation adapter; no URL or credential comes from the browser body.
pub async fn delivery_route(request: ChannelRequest, operation: &'static str) -> ChannelResponse {
    match BrowserClient::configured() {
        Ok(client) => delivery_route_with_client(request, operation, &client).await,
        Err(_) => ChannelResponse::json(
            http::StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error":"browser operation unavailable; reconcile the same operation"}),
        )
        .with_header("cache-control", "no-store"),
    }
}
pub async fn delivery_route_with_client(
    request: ChannelRequest,
    operation: &'static str,
    client: &BrowserClient,
) -> ChannelResponse {
    let result = async {
        let data = if request.method == http::Method::GET {
            json!({"after":request.query("after").and_then(|v|v.parse::<i64>().ok()).unwrap_or(0)})
        } else {
            request.json::<Value>()?
        };
        let mut body = session_metadata(&request);
        body["session_id"] = json!(request.path().split('/').nth(4).unwrap_or_default());
        body["data"] = data;
        client
            .delivery(operation, request.header("cookie"), body)
            .await
    }
    .await;
    match result {
        Ok(reply) => ChannelResponse::new(
            http::StatusCode::from_u16(reply.status).unwrap_or(http::StatusCode::BAD_GATEWAY),
        )
        .with_body(reply.body)
        .with_header("content-type", "application/json")
        .with_header("cache-control", "no-store"),
        Err(_) => ChannelResponse::json(
            http::StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error":"browser operation unavailable; reconcile the same operation"}),
        )
        .with_header("cache-control", "no-store"),
    }
}
impl BrowserClient {
    pub async fn delivery(
        &self,
        operation: &str,
        cookie: Option<&str>,
        body: Value,
    ) -> anyhow::Result<BrowserReply> {
        anyhow::ensure!(
            matches!(
                operation,
                "projects"
                    | "snapshot"
                    | "context"
                    | "events"
                    | "feedback"
                    | "accept"
                    | "promote"
                    | "chatclaim"
                    | "sync"
                    | "sync-retry"
            ),
            "unknown browser operation"
        );
        self.request_path(
            &format!("/internal/browser/delivery/{operation}"),
            cookie,
            body,
        )
        .await
    }
}

/// Recognize the fixed Eve create and continuation routes, excluding controls and streams.
pub fn chat_operation_field(path: &str) -> Option<&'static str> {
    if path == "/eve/v1/session" {
        Some("operationId")
    } else if path
        .strip_prefix("/eve/v1/session/")
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        Some("deliveryId")
    } else {
        None
    }
}
