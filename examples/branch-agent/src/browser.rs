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
            bare_origin(&origin) && origin.scheme() == "https",
            "public origin must use HTTPS"
        );
        anyhow::ensure!(token.len() >= 32, "private auth token is too short");
        Ok(Self {
            base: base.trim_end_matches('/').into(),
            token,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }

    // Host configuration is read outside deterministic agent workflows.
    #[allow(clippy::disallowed_methods)]
    pub fn configured() -> anyhow::Result<Self> {
        Self::new(
            &std::env::var("ADAM_RUNS_API_URL")?,
            std::env::var("ADAM_RUNS_AGENT_TOKEN")?,
            &std::env::var("ADAM_BROWSER_PUBLIC_ORIGIN")?,
        )
    }

    pub async fn request(
        &self,
        operation: BrowserOperation,
        cookie: Option<&str>,
        body: Value,
    ) -> anyhow::Result<BrowserReply> {
        let mut request = self
            .client
            .post(format!("{}{}", self.base, operation.path()))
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

pub async fn public_route(request: ChannelRequest, operation: BrowserOperation) -> ChannelResponse {
    let result = async {
        let client = BrowserClient::configured()?;
        let body = match operation {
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
    use adam_runs::auth::AuthError;
    if request.header("cookie").is_none() {
        return Err(AuthError::Unauthenticated);
    }
    let client = BrowserClient::configured().map_err(|_| AuthError::Unavailable)?;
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
