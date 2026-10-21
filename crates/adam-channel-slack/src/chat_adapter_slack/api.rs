//! `@chat-adapter/slack/api`: the Slack Web API client the channel posts through.
//!
//! Ported from the package's own source (`packages/adapter-slack/src/api/client.ts`): every
//! method is a form-encoded POST to `https://slack.com/api/<operation>` carrying
//! `Authorization: Bearer <bot token>`, the token is resolved at call time so rotated credentials
//! are picked up, a non-2xx HTTP status raises [`SlackApiError`], the message/upload helpers
//! additionally assert `ok === true`, and `call_slack_api` itself leaves `ok` to the caller.
//!
//! The upstream client performs no retries, so [`SlackRetryPolicy::default`] makes exactly one
//! attempt and the channel's behaviour is identical to the package's. Raising `max_attempts` opts
//! into Slack's published rate-limit contract: an HTTP 429 is retried after the number of seconds
//! in `Retry-After`, and transport errors / 5xx responses back off exponentially. Sleeping goes
//! through the injected [`SharedSleeper`] so tests never wait on real time.

mod history;
pub use history::{
    SlackThreadRepliesPage, fetch_slack_thread_replies_before, fetch_slack_thread_replies_forward,
};

use std::sync::Arc;
use std::time::Duration;

use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

use crate::api_encoding::{SLACK_API_CONTENT_TYPE, encode_slack_api_body};
use crate::card::FileUpload;
use crate::clock::SharedSleeper;

/// Default Slack Web API origin.
pub const SLACK_API_BASE_URL: &str = "https://slack.com/api";

/// Resolves the bot token for one call. eve's `SlackApiOptions["token"]` is a thunk for exactly
/// this reason: the channel resolves per call so a rotated token is picked up without rebuilding
/// the binding.
pub type SlackTokenProvider =
    Arc<dyn Fn() -> crate::BoxFuture<'static, Result<String, crate::BoxError>> + Send + Sync>;

/// How the client retries throttled and transient Slack responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlackRetryPolicy {
    /// Total attempts, including the first. `1` disables retries.
    pub max_attempts: u32,
    /// Base delay for the exponential backoff applied to transport errors and 5xx responses.
    pub base_backoff: Duration,
    /// Delay used when a 429 arrives without a usable `Retry-After` header.
    pub default_retry_after: Duration,
    /// Upper bound honoured for any single sleep, including a server-provided `Retry-After`.
    pub max_backoff: Duration,
}

impl Default for SlackRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            base_backoff: Duration::from_secs(1),
            default_retry_after: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
        }
    }
}

/// Transport + credentials for one Slack Web API call (`SlackApiOptions`).
#[derive(Clone)]
pub struct SlackApiOptions {
    /// Per-call bot-token resolver.
    pub token: SlackTokenProvider,
    /// API origin; overridden in tests to point at a local mock server.
    pub base_url: String,
    /// The crate's own HTTP client.
    pub client: reqwest::Client,
    /// Rate-limit / transient-failure policy.
    pub retry: SlackRetryPolicy,
    /// Sleep seam used between retries.
    pub sleeper: SharedSleeper,
}

impl std::fmt::Debug for SlackApiOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackApiOptions")
            .field("base_url", &self.base_url)
            .field("retry", &self.retry)
            .finish_non_exhaustive()
    }
}

/// Slack Web API JSON response envelope. `ok` signals success, `error` carries Slack's error code
/// on failure, and method-specific fields pass through verbatim.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackApiResponse(pub JsonObject);

impl SlackApiResponse {
    /// `{ ok: true }`.
    pub fn ok_response() -> Self {
        let mut object = JsonObject::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        Self(object)
    }

    /// `response.ok === true`.
    pub fn is_ok(&self) -> bool {
        self.0.get("ok") == Some(&JsonValue::Bool(true))
    }

    /// `response.error`.
    pub fn error(&self) -> Option<&str> {
        self.0.get("error").and_then(JsonValue::as_str)
    }

    /// `response.error ?? "unknown_error"`, the string eve interpolates into its failure messages.
    pub fn error_or_unknown(&self) -> &str {
        self.error().unwrap_or("unknown_error")
    }

    /// Any top-level field.
    pub fn get(&self, key: &str) -> Option<&JsonValue> {
        self.0.get(key)
    }

    /// A top-level string field.
    pub fn string(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(JsonValue::as_str)
    }

    /// `response.ts`.
    pub fn ts(&self) -> Option<&str> {
        self.string("ts")
    }
}

impl From<JsonObject> for SlackApiResponse {
    fn from(value: JsonObject) -> Self {
        Self(value)
    }
}

/// `SlackApiError`: a Slack call that failed at the HTTP layer or answered `ok: false`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct SlackApiError {
    /// Human-readable failure, matching the package's wording.
    pub message: String,
    /// Slack Web API method (or `files.upload` / `files.fetch` / `response_url`).
    pub method: String,
    /// Slack's parsed response, when one was read.
    pub response: Option<SlackApiResponse>,
    /// HTTP status, when the failure was at the transport layer.
    pub status: Option<u16>,
}

/// `assertSlackOk(method, response)`.
///
/// The error is boxed because [`SlackApiError`] carries Slack's whole response, which the crate's
/// `result_large_err` lint budget does not allow inline.
pub fn assert_slack_ok(
    method: &str,
    response: &SlackApiResponse,
) -> Result<(), Box<SlackApiError>> {
    if response.is_ok() {
        return Ok(());
    }
    Err(Box::new(SlackApiError {
        message: format!("Slack {method} failed: {}", response.error_or_unknown()),
        method: method.to_string(),
        response: Some(response.clone()),
        status: None,
    }))
}

/// `resolveSlackBotToken(source)` at the primitive layer: a literal token passes through.
pub fn resolve_slack_bot_token_primitive(token: &str) -> String {
    token.to_string()
}

/// `callSlackApi(operation, body, options)`.
pub async fn call_slack_api(
    operation: &str,
    body: &JsonValue,
    options: &SlackApiOptions,
) -> Result<SlackApiResponse, crate::BoxError> {
    let encoded = encode_slack_api_body(body);
    let url = format!("{}/{operation}", options.base_url.trim_end_matches('/'));
    let mut attempt = 1u32;
    loop {
        let token = (options.token)().await?;
        let outcome = options
            .client
            .post(&url)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", encoded.content_type)
            .body(encoded.body.clone())
            .send()
            .await;

        match outcome {
            Ok(response) => {
                let status = response.status();
                if status.as_u16() == 429 {
                    let delay = retry_after(&response, options.retry.default_retry_after);
                    if attempt >= options.retry.max_attempts {
                        return Err(format!(
                            "Slack {operation} was rate limited (HTTP 429) after {attempt} attempts."
                        )
                        .into());
                    }
                    options
                        .sleeper
                        .sleep(clamp(delay, options.retry.max_backoff))
                        .await;
                    attempt += 1;
                    continue;
                }
                if status.is_server_error() {
                    if attempt >= options.retry.max_attempts {
                        return Err(format!(
                            "Slack {operation} returned HTTP {} after {attempt} attempts.",
                            status.as_u16()
                        )
                        .into());
                    }
                    options
                        .sleeper
                        .sleep(clamp(
                            backoff(&options.retry, attempt),
                            options.retry.max_backoff,
                        ))
                        .await;
                    attempt += 1;
                    continue;
                }
                let status = status.as_u16();
                let text = response.text().await?;
                let payload = parse_api_response(&text);
                if !(200..300).contains(&status) {
                    return Err(Box::new(SlackApiError {
                        message: format!("Slack {operation} returned HTTP {status}"),
                        method: operation.to_string(),
                        response: Some(payload),
                        status: Some(status),
                    }));
                }
                return Ok(payload);
            }
            Err(error) => {
                if attempt >= options.retry.max_attempts {
                    return Err(Box::new(error));
                }
                options
                    .sleeper
                    .sleep(clamp(
                        backoff(&options.retry, attempt),
                        options.retry.max_backoff,
                    ))
                    .await;
                attempt += 1;
            }
        }
    }
}

fn parse_api_response(text: &str) -> SlackApiResponse {
    match serde_json::from_str::<JsonValue>(text) {
        Ok(JsonValue::Object(object)) => SlackApiResponse(object),
        _ => {
            let mut object = JsonObject::new();
            object.insert("ok".to_string(), JsonValue::Bool(false));
            object.insert(
                "error".to_string(),
                JsonValue::String("invalid_json_response".to_string()),
            );
            object.insert("raw".to_string(), JsonValue::String(text.to_string()));
            SlackApiResponse(object)
        }
    }
}

fn retry_after(response: &reqwest::Response, fallback: Duration) -> Duration {
    response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(fallback)
}

fn backoff(policy: &SlackRetryPolicy, attempt: u32) -> Duration {
    policy
        .base_backoff
        .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)))
}

fn clamp(duration: Duration, max: Duration) -> Duration {
    if duration > max { max } else { duration }
}

/// Outbound message payload shared by `chat.postMessage` and `chat.postEphemeral`
/// (`SlackMessageOptions`).
#[derive(Clone)]
pub struct SlackMessageOptions {
    /// Transport + credentials.
    pub api: SlackApiOptions,
    /// Slack channel id.
    pub channel: String,
    /// Thread root; omitted from the body when `None`.
    pub thread_ts: Option<String>,
    /// Slack's native `markdown_text` field.
    pub markdown_text: Option<String>,
    /// Slack's mrkdwn `text` field.
    pub text: Option<String>,
    /// Block Kit blocks.
    pub blocks: Option<Vec<JsonValue>>,
    /// Ephemeral recipient (`chat.postEphemeral` only).
    pub user: Option<String>,
    /// `unfurl_links`.
    pub unfurl_links: bool,
    /// `unfurl_media`.
    pub unfurl_media: bool,
}

impl SlackMessageOptions {
    /// A bare payload targeting `channel`, with unfurling disabled as eve does.
    pub fn new(api: SlackApiOptions, channel: impl Into<String>) -> Self {
        Self {
            api,
            channel: channel.into(),
            thread_ts: None,
            markdown_text: None,
            text: None,
            blocks: None,
            user: None,
            unfurl_links: false,
            unfurl_media: false,
        }
    }

    fn to_body(&self) -> JsonValue {
        let mut body = JsonObject::new();
        body.insert(
            "channel".to_string(),
            JsonValue::String(self.channel.clone()),
        );
        if let Some(thread_ts) = self.thread_ts.as_deref().filter(|ts| !ts.is_empty()) {
            body.insert(
                "thread_ts".to_string(),
                JsonValue::String(thread_ts.to_string()),
            );
        }
        if let Some(user) = &self.user {
            body.insert("user".to_string(), JsonValue::String(user.clone()));
        }
        if let Some(markdown) = &self.markdown_text {
            body.insert(
                "markdown_text".to_string(),
                JsonValue::String(markdown.clone()),
            );
        }
        if let Some(text) = &self.text {
            body.insert("text".to_string(), JsonValue::String(text.clone()));
        }
        if let Some(blocks) = &self.blocks {
            body.insert("blocks".to_string(), JsonValue::Array(blocks.clone()));
        }
        body.insert(
            "unfurl_links".to_string(),
            JsonValue::Bool(self.unfurl_links),
        );
        body.insert(
            "unfurl_media".to_string(),
            JsonValue::Bool(self.unfurl_media),
        );
        JsonValue::Object(body)
    }
}

/// Result of [`post_slack_message`] / [`post_slack_ephemeral`] / [`update_slack_message`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackPostedMessageRaw {
    /// Slack channel the message landed in, when Slack reported one.
    pub channel: Option<String>,
    /// Slack message `ts` (`message_ts` for an ephemeral), empty when Slack did not return one.
    pub id: String,
    /// Slack's raw JSON response.
    pub raw: SlackApiResponse,
}

/// `postSlackMessage(options)`. Raises [`SlackApiError`] when Slack answers `ok: false`.
pub async fn post_slack_message(
    options: &SlackMessageOptions,
) -> Result<SlackPostedMessageRaw, crate::BoxError> {
    let raw = call_slack_api("chat.postMessage", &options.to_body(), &options.api).await?;
    assert_slack_ok("chat.postMessage", &raw)?;
    Ok(SlackPostedMessageRaw {
        channel: raw.string("channel").map(str::to_string),
        id: raw.ts().unwrap_or_default().to_string(),
        raw,
    })
}

/// `postSlackEphemeral(options)`. Slack answers an ephemeral post with `message_ts`, not `ts`.
pub async fn post_slack_ephemeral(
    options: &SlackMessageOptions,
) -> Result<SlackPostedMessageRaw, crate::BoxError> {
    let raw = call_slack_api("chat.postEphemeral", &options.to_body(), &options.api).await?;
    assert_slack_ok("chat.postEphemeral", &raw)?;
    Ok(SlackPostedMessageRaw {
        channel: raw.string("channel").map(str::to_string),
        id: raw.string("message_ts").unwrap_or_default().to_string(),
        raw,
    })
}

/// `updateSlackMessage(options)`: `chat.update` with the same body shape plus `ts`.
pub async fn update_slack_message(
    options: &SlackMessageOptions,
    ts: &str,
) -> Result<SlackPostedMessageRaw, crate::BoxError> {
    let mut body = options.to_body();
    if let JsonValue::Object(object) = &mut body {
        object.insert("ts".to_string(), JsonValue::String(ts.to_string()));
    }
    let raw = call_slack_api("chat.update", &body, &options.api).await?;
    assert_slack_ok("chat.update", &raw)?;
    Ok(SlackPostedMessageRaw {
        channel: raw.string("channel").map(str::to_string),
        id: raw.ts().unwrap_or_default().to_string(),
        raw,
    })
}

/// `deleteSlackMessage(options)`.
pub async fn delete_slack_message(
    api: &SlackApiOptions,
    channel: &str,
    ts: &str,
) -> Result<SlackApiResponse, crate::BoxError> {
    let raw = call_slack_api("chat.delete", &json!({ "channel": channel, "ts": ts }), api).await?;
    assert_slack_ok("chat.delete", &raw)?;
    Ok(raw)
}

/// Arguments for [`fetch_slack_thread_replies`].
#[derive(Clone)]
pub struct SlackThreadRepliesOptions {
    /// Transport + credentials.
    pub api: SlackApiOptions,
    /// Slack channel id.
    pub channel: String,
    /// Thread root ts.
    pub ts: String,
    /// Maximum returned messages; provider pages are traversed to select the newest.
    pub limit: u32,
}

/// `fetchSlackThreadReplies(options)`: returns the raw `messages` array, throwing when Slack
/// answers `ok: false` so the caller's `catch` can swallow the failure.
pub async fn fetch_slack_thread_replies(
    options: &SlackThreadRepliesOptions,
) -> Result<Vec<JsonObject>, crate::BoxError> {
    Ok(fetch_slack_thread_replies_before(options, None)
        .await?
        .messages)
}

/// One file handed to [`upload_slack_files`] (`SlackFileUpload`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackFileUpload {
    /// Alt text for an image upload (`alt_txt`).
    pub alt_text: Option<String>,
    /// Raw bytes.
    pub data: Vec<u8>,
    /// File name, used as the Slack file title when [`Self::title`] is absent.
    pub filename: String,
    /// Slack snippet syntax type (for example `markdown`).
    pub snippet_type: Option<String>,
    /// Explicit Slack file title.
    pub title: Option<String>,
}

impl SlackFileUpload {
    /// `toSlackFileUpload(file, snippetType)`.
    pub fn from_file_upload(file: &FileUpload, snippet_type: Option<&str>) -> Self {
        Self {
            alt_text: None,
            data: file.data.clone(),
            filename: file.filename.clone(),
            snippet_type: snippet_type.map(str::to_string),
            title: None,
        }
    }
}

/// Destination for [`upload_slack_files`].
#[derive(Clone)]
pub struct SlackUploadOptions {
    /// Transport + credentials.
    pub api: SlackApiOptions,
    /// Block Kit caption above the shared files. Cannot be combined with `initial_comment`.
    pub blocks: Option<Vec<JsonValue>>,
    /// Target channel; omitted from `files.completeUploadExternal` when `None`.
    pub channel_id: Option<String>,
    /// Target thread; omitted when `None`.
    pub thread_ts: Option<String>,
    /// Text shown above the files, interpreted as mrkdwn.
    pub initial_comment: Option<String>,
}

/// Result of one [`upload_slack_files`] call.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackUploadFilesResultRaw {
    /// Slack file ids in upload order.
    pub file_ids: Vec<String>,
    /// Slack's raw `files.completeUploadExternal` response.
    pub raw: SlackApiResponse,
}

/// `uploadSlackFiles(files, options)`: Slack's modern three-step external-upload flow
/// (`files.getUploadURLExternal` -> POST bytes -> `files.completeUploadExternal`).
///
/// `blocks` and `initial_comment` are mutually exclusive, including for empty file lists.
/// A valid empty `files` list is a no-op that performs no HTTP at all.
pub async fn upload_slack_files(
    files: &[SlackFileUpload],
    options: &SlackUploadOptions,
) -> Result<SlackUploadFilesResultRaw, crate::BoxError> {
    if options.blocks.is_some() && options.initial_comment.is_some() {
        return Err("blocks cannot be used with initialComment".into());
    }
    if files.is_empty() {
        return Ok(SlackUploadFilesResultRaw {
            file_ids: Vec::new(),
            raw: SlackApiResponse::ok_response(),
        });
    }

    let mut uploaded = Vec::new();
    for file in files {
        let mut body = JsonObject::new();
        body.insert(
            "filename".to_string(),
            JsonValue::String(file.filename.clone()),
        );
        body.insert(
            "length".to_string(),
            JsonValue::Number(file.data.len().into()),
        );
        if let Some(snippet_type) = &file.snippet_type {
            body.insert(
                "snippet_type".to_string(),
                JsonValue::String(snippet_type.clone()),
            );
        }
        if let Some(alt_text) = &file.alt_text {
            body.insert("alt_txt".to_string(), JsonValue::String(alt_text.clone()));
        }
        let response = call_slack_api(
            "files.getUploadURLExternal",
            &JsonValue::Object(body),
            &options.api,
        )
        .await?;
        assert_slack_ok("files.getUploadURLExternal", &response)?;
        let (Some(upload_url), Some(file_id)) =
            (response.string("upload_url"), response.string("file_id"))
        else {
            return Err(Box::new(SlackApiError {
                message: "Slack files.getUploadURLExternal returned no upload URL".to_string(),
                method: "files.getUploadURLExternal".to_string(),
                response: Some(response.clone()),
                status: None,
            }));
        };
        let upload_url = upload_url.to_string();
        let file_id = file_id.to_string();

        let token = (options.api.token)().await?;
        let upload = options
            .api
            .client
            .post(&upload_url)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/octet-stream")
            .body(file.data.clone())
            .send()
            .await?;
        if !upload.status().is_success() {
            return Err(Box::new(SlackApiError {
                message: format!(
                    "Slack file upload returned HTTP {}",
                    upload.status().as_u16()
                ),
                method: "files.upload".to_string(),
                response: None,
                status: Some(upload.status().as_u16()),
            }));
        }
        uploaded.push((
            file_id,
            file.title.clone().unwrap_or_else(|| file.filename.clone()),
        ));
    }

    let mut body = JsonObject::new();
    body.insert(
        "files".to_string(),
        JsonValue::Array(
            uploaded
                .iter()
                .map(|(id, title)| json!({ "id": id, "title": title }))
                .collect(),
        ),
    );
    if let Some(blocks) = &options.blocks {
        body.insert("blocks".to_string(), JsonValue::Array(blocks.clone()));
    }
    if let Some(channel_id) = options.channel_id.as_deref().filter(|id| !id.is_empty()) {
        body.insert(
            "channel_id".to_string(),
            JsonValue::String(channel_id.to_string()),
        );
    }
    if let Some(thread_ts) = options.thread_ts.as_deref().filter(|ts| !ts.is_empty()) {
        body.insert(
            "thread_ts".to_string(),
            JsonValue::String(thread_ts.to_string()),
        );
    }
    if let Some(comment) = &options.initial_comment {
        body.insert(
            "initial_comment".to_string(),
            JsonValue::String(comment.clone()),
        );
    }

    let raw = call_slack_api(
        "files.completeUploadExternal",
        &JsonValue::Object(body),
        &options.api,
    )
    .await?;
    assert_slack_ok("files.completeUploadExternal", &raw)?;
    Ok(SlackUploadFilesResultRaw {
        file_ids: uploaded.into_iter().map(|(id, _)| id).collect(),
        raw,
    })
}

/// The content type every Slack Web API call is sent with.
pub const SLACK_API_REQUEST_CONTENT_TYPE: &str = SLACK_API_CONTENT_TYPE;
