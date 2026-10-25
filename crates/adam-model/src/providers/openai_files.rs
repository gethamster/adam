//! Authenticated OpenAI Files upload interface. Optional lifecycle follows separately.
use super::openai_files_multipart;
use crate::files::{FilesApi, UploadFileCall, UploadFileResult, UploadSourceGuard};
use crate::http;
use crate::model_auth::transport::{ModelAuth, apply_bearer, send_authenticated_once_raw};
use crate::{ModelError, ModelResult};
use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_protocol::{JsonObject, JsonValue};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct OpenAiFiles {
    auth: ModelAuth,
    base_url: String,
    headers: BTreeMap<String, String>,
}
impl std::fmt::Debug for OpenAiFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenAiFiles")
            .field("provider", &"openai.files")
            .finish_non_exhaustive()
    }
}
impl OpenAiFiles {
    pub fn new(auth: impl Into<ModelAuth>) -> Self {
        Self {
            auth: auth.into(),
            base_url: "https://api.openai.com/v1".into(),
            headers: BTreeMap::new(),
        }
    }
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_owned();
        self
    }
    pub fn with_headers(mut self, headers: BTreeMap<String, String>) -> Self {
        self.headers = headers;
        self
    }
}
impl FilesApi for OpenAiFiles {
    fn provider(&self) -> &str {
        "openai.files"
    }
    fn upload_file<'a>(
        &'a self,
        call: UploadFileCall,
    ) -> BoxFuture<'a, ModelResult<UploadFileResult>> {
        Box::pin(async move {
            // A separate disposal handle releases sources even when the HTTP
            // implementation retains a request body after an early response.
            let (data, _cleanup) = UploadSourceGuard::wrap(call.data);
            let (purpose, expiry) = options(call.provider_options.as_ref())?;
            let mut headers = headers(&self.headers, &call.headers)?;
            let (body, content_type) = openai_files_multipart::body(
                data,
                call.filename.as_deref(),
                &call.media_type,
                &purpose,
                expiry,
            )?;
            headers.insert(
                "content-type",
                HeaderValue::from_str(&content_type)
                    .expect("generated multipart Content-Type is ASCII"),
            );
            let response = send_authenticated_once_raw(
                self.provider(),
                &self.auth,
                call.abort.as_ref(),
                |credential| {
                    apply_bearer(
                        http::credential_client().post(format!("{}/files", self.base_url)),
                        credential,
                    )
                    .headers(headers)
                    .body(body)
                },
            )
            .await?;
            let status = response.status();
            let bytes = response_bytes(response, call.abort.as_ref()).await?;
            if !status.is_success() {
                return Err(http::api_error(
                    self.provider(),
                    status.as_u16(),
                    &String::from_utf8_lossy(&bytes),
                ));
            }
            project(&bytes, call.media_type, call.filename)
        })
    }
}

fn options(options: Option<&JsonObject>) -> ModelResult<(String, Option<f64>)> {
    let Some(value) = options
        .and_then(|options| options.get("openai"))
        .filter(|value| !value.is_null())
    else {
        return Ok(("assistants".into(), None));
    };
    let value = value
        .as_object()
        .ok_or_else(|| ModelError::config("Invalid OpenAI Files options."))?;
    let purpose = match value.get("purpose") {
        None => "assistants",
        Some(value) => value
            .as_str()
            .ok_or_else(|| ModelError::config("Invalid OpenAI Files purpose."))?,
    };
    let expiry = value
        .get("expiresAfter")
        .map(|value| {
            value
                .as_f64()
                .filter(|value| value.is_finite())
                .ok_or_else(|| ModelError::config("Invalid OpenAI Files expiresAfter."))
        })
        .transpose()?;
    Ok((purpose.into(), expiry))
}

fn headers(
    configured: &BTreeMap<String, String>,
    call: &BTreeMap<String, String>,
) -> ModelResult<HeaderMap> {
    let mut headers = HeaderMap::new();
    for (name, value) in configured.iter().chain(call) {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| ModelError::config("Invalid OpenAI Files header name."))?;
        let value = HeaderValue::from_str(value)
            .map_err(|_| ModelError::config("Invalid OpenAI Files header value."))?;
        headers.insert(name, value);
    }
    let user_agent = http::append_user_agent_product(
        headers
            .get("user-agent")
            .and_then(|value| value.to_str().ok()),
    );
    // The original value is already validated and the appended product is
    // ASCII. Keep the defensive conversion explicit without a separate error closure.
    let user_agent = match HeaderValue::from_str(&user_agent) {
        Ok(value) => value,
        Err(_) => return Err(ModelError::config("Invalid OpenAI Files User-Agent.")),
    };
    headers.insert("user-agent", user_agent);
    Ok(headers)
}

async fn response_bytes(
    response: reqwest::Response,
    abort: Option<&CancelToken>,
) -> ModelResult<bytes::Bytes> {
    let bytes = match abort {
        Some(token) => tokio::select! {
            biased;
            _ = token.cancelled() => return Err(ModelError::Aborted),
            bytes = response.bytes() => bytes,
        },
        None => response.bytes().await,
    };
    bytes.map_err(|_| ModelError::Network {
        provider: "openai.files".into(),
        message: "Could not read file upload response.".into(),
    })
}

fn invalid_response() -> ModelError {
    ModelError::Parse {
        provider: "openai.files".into(),
        message: "Invalid file upload response.".into(),
    }
}

fn date(value: Option<&JsonValue>) -> ModelResult<Option<SystemTime>> {
    value
        .map(|value| {
            let millis = (value.as_f64().ok_or_else(invalid_response)? * 1000.0).trunc();
            // Rust has no Invalid Date value. Reject dates outside JavaScript's
            // TimeClip range rather than fabricate an upload timestamp.
            if !millis.is_finite() || millis.abs() > 8.64e15 {
                return Err(invalid_response());
            }
            let duration = Duration::from_millis(millis.abs() as u64);
            if millis < 0.0 {
                UNIX_EPOCH.checked_sub(duration)
            } else {
                UNIX_EPOCH.checked_add(duration)
            }
            .ok_or_else(invalid_response)
        })
        .transpose()
}

fn project(
    bytes: &[u8],
    media_type: String,
    requested_filename: Option<String>,
) -> ModelResult<UploadFileResult> {
    let response: JsonValue = serde_json::from_slice(bytes).map_err(|_| invalid_response())?;
    let response = response.as_object().ok_or_else(invalid_response)?;
    let id = response
        .get("id")
        .and_then(JsonValue::as_str)
        .ok_or_else(invalid_response)?;
    for name in ["object", "filename", "purpose", "status"] {
        if response
            .get(name)
            .is_some_and(|v| !v.is_null() && !v.is_string())
        {
            return Err(invalid_response());
        }
    }
    for name in ["bytes", "created_at", "expires_at"] {
        if response
            .get(name)
            .is_some_and(|v| !v.is_null() && !v.as_f64().is_some_and(f64::is_finite))
        {
            return Err(invalid_response());
        }
    }
    let present = |name| response.get(name).filter(|value| !value.is_null());
    let filename = present("filename")
        .and_then(JsonValue::as_str)
        .map(str::to_owned)
        .or(requested_filename)
        .filter(|name| !name.is_empty());
    let mut metadata = JsonObject::new();
    for (source, target) in [
        ("filename", "filename"),
        ("purpose", "purpose"),
        ("bytes", "bytes"),
        ("created_at", "createdAt"),
        ("status", "status"),
        ("expires_at", "expiresAt"),
    ] {
        if let Some(value) = present(source) {
            metadata.insert(target.into(), value.clone());
        }
    }
    Ok(UploadFileResult {
        provider_reference: BTreeMap::from([("openai".into(), id.into())]),
        media_type: Some(media_type),
        filename,
        byte_size: present("bytes").and_then(JsonValue::as_f64),
        created_at: date(present("created_at"))?,
        expires_at: date(present("expires_at"))?,
        provider_metadata: Some(JsonObject::from_iter([(
            "openai".into(),
            JsonValue::Object(metadata),
        )])),
        warnings: Vec::new(),
    })
}
