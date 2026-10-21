//! Native Slack Web API surface used by the channel (`public/channels/slack/api.ts`).
//!
//! Exposes two handles to author code through `ctx`:
//!
//! - [`SlackThread`]: operations scoped to the bound thread. `ctx.thread.post(...)` reads as
//!   "post a reply to this thread".
//! - [`SlackHandle`]: Slack identity plus the raw API escape hatch. `ctx.slack.request(...)`
//!   reads as "raw Slack API call, possibly not the bound thread".
//!
//! Kept in a thin module so the channel core (`slack_channel.rs`), the interaction handler
//! (`interactions.rs`) and the default event handlers (`defaults.rs`) can all share the same
//! low-level helpers without depending on each other.

mod history;
pub use history::SlackThreadHistoryPage;

use std::sync::Arc;

use adam_protocol::{JsonObject, JsonValue};
use futures::FutureExt;
use futures::future::{BoxFuture as FuturesBoxFuture, Shared};
use parking_lot::Mutex;
use serde_json::json;

use crate::blocks::{card_to_blocks, card_to_fallback_text};
use crate::card::{CardElement, FileUpload};
use crate::chat_adapter_slack::api::{
    SLACK_API_BASE_URL, SlackApiOptions, SlackApiResponse, SlackFileUpload, SlackMessageOptions,
    SlackRetryPolicy, SlackThreadRepliesOptions, SlackTokenProvider, SlackUploadOptions,
    call_slack_api as call_slack_api_primitive, fetch_slack_thread_replies, post_slack_ephemeral,
    post_slack_message, resolve_slack_bot_token_primitive, upload_slack_files,
};
use crate::clock::{SharedSleeper, tokio_sleeper};
use crate::env::{SharedEnv, process_env};
use crate::inbound_content::{resolve_slack_inbound_markdown, resolve_slack_inbound_mrkdwn};
use crate::limits::truncate_typing_status;
use crate::{BoxError, BoxFuture};

pub use crate::chat_adapter_slack::api::{
    SlackApiResponse as SlackApiResponseEnvelope, SlackThreadRepliesPage,
    fetch_slack_thread_replies_before,
};

/// Number of thread replies eve fetches per [`SlackThread::refresh`].
pub const SLACK_THREAD_REPLY_LIMIT: u32 = 50;

/// HTTP transport shared by every Slack Web API call the channel makes.
///
/// eve reaches for the ambient `fetch` and `process.env`; adam threads this struct through the
/// channel config instead so tests can point the client at a local mock server, inject a fixed
/// environment, and drive retry backoff without real time passing.
#[derive(Clone)]
pub struct SlackTransport {
    /// API origin, defaulting to [`SLACK_API_BASE_URL`].
    pub base_url: String,
    /// The crate's own HTTP client.
    pub client: reqwest::Client,
    /// Rate-limit / transient-failure policy.
    pub retry: SlackRetryPolicy,
    /// Sleep seam used between retries.
    pub sleeper: SharedSleeper,
    /// Environment seam backing the `SLACK_BOT_TOKEN` fallback.
    pub env: SharedEnv,
}

impl std::fmt::Debug for SlackTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackTransport")
            .field("base_url", &self.base_url)
            .field("retry", &self.retry)
            .finish_non_exhaustive()
    }
}

impl Default for SlackTransport {
    fn default() -> Self {
        Self {
            base_url: SLACK_API_BASE_URL.to_string(),
            client: reqwest::Client::new(),
            retry: SlackRetryPolicy::default(),
            sleeper: tokio_sleeper(),
            env: process_env(),
        }
    }
}

impl SlackTransport {
    /// A transport pointed at `base_url` (a wiremock server in tests).
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    /// A transport reading environment variables from `env`.
    pub fn with_env(mut self, env: SharedEnv) -> Self {
        self.env = env;
        self
    }

    /// A transport sleeping through `sleeper`.
    pub fn with_sleeper(mut self, sleeper: SharedSleeper) -> Self {
        self.sleeper = sleeper;
        self
    }

    /// A transport using `retry`.
    pub fn with_retry(mut self, retry: SlackRetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    fn api_options(
        &self,
        token: Option<SlackBotToken>,
        context: SlackBotTokenContext,
    ) -> SlackApiOptions {
        let env = self.env.clone();
        let provider: SlackTokenProvider = Arc::new(move || {
            let token = token.clone();
            let context = context.clone();
            let env = env.clone();
            Box::pin(async move { resolve_slack_bot_token(token.as_ref(), &context, &env).await })
        });
        SlackApiOptions {
            token: provider,
            base_url: self.base_url.clone(),
            client: self.client.clone(),
            retry: self.retry,
            sleeper: self.sleeper.clone(),
        }
    }
}

/// Slack app installation workspace available when adam resolves a bot token.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackBotTokenContext {
    /// Workspace whose app installation supplies the token.
    pub team_id: Option<String>,
}

impl SlackBotTokenContext {
    /// `{ teamId }`.
    pub fn new(team_id: Option<String>) -> Self {
        Self { team_id }
    }
}

/// Slack bot token, materialized either as a literal `xoxb-...` string or as a (possibly async)
/// provider that receives the app installation workspace.
#[derive(Clone)]
pub enum SlackBotToken {
    /// A literal token.
    Literal(String),
    /// A per-workspace resolver.
    Provider(
        Arc<
            dyn Fn(SlackBotTokenContext) -> BoxFuture<'static, Result<String, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

impl std::fmt::Debug for SlackBotToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SlackBotToken::Literal(_) => f.write_str("SlackBotToken::Literal(<redacted>)"),
            SlackBotToken::Provider(_) => f.write_str("SlackBotToken::Provider(..)"),
        }
    }
}

impl From<&str> for SlackBotToken {
    fn from(value: &str) -> Self {
        SlackBotToken::Literal(value.to_string())
    }
}

impl From<String> for SlackBotToken {
    fn from(value: String) -> Self {
        SlackBotToken::Literal(value)
    }
}

impl SlackBotToken {
    /// Wraps a synchronous per-workspace resolver.
    pub fn provider<F>(resolve: F) -> Self
    where
        F: Fn(SlackBotTokenContext) -> Result<String, BoxError> + Send + Sync + 'static,
    {
        SlackBotToken::Provider(Arc::new(move |context| {
            let resolved = resolve(context);
            Box::pin(async move { resolved })
        }))
    }

    /// Wraps an asynchronous per-workspace resolver.
    pub fn async_provider<F, Fut>(resolve: F) -> Self
    where
        F: Fn(SlackBotTokenContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        SlackBotToken::Provider(Arc::new(move |context| Box::pin(resolve(context))))
    }
}

/// Builds the channel-local continuation token (`<channelId>:<threadTs>`).
///
/// The runtime's `send()` later namespaces it with the channel's path-derived name
/// (`<channelName>:<channelId>:<threadTs>`). `threadTs` may be empty for threadless sessions; the
/// channel auto-anchors on its first post.
pub fn slack_continuation_token(channel_id: &str, thread_ts: &str) -> String {
    format!("{channel_id}:{thread_ts}")
}

/// Materializes a [`SlackBotToken`] to a string, falling back to `SLACK_BOT_TOKEN`. Fails when
/// neither is set.
pub async fn resolve_slack_bot_token(
    token: Option<&SlackBotToken>,
    context: &SlackBotTokenContext,
    env: &SharedEnv,
) -> Result<String, BoxError> {
    match token {
        Some(SlackBotToken::Provider(provider)) => provider(context.clone()).await,
        Some(SlackBotToken::Literal(literal)) if !literal.is_empty() => {
            Ok(resolve_slack_bot_token_primitive(literal))
        }
        _ => match env.var("SLACK_BOT_TOKEN").filter(|value| !value.is_empty()) {
            Some(value) => Ok(resolve_slack_bot_token_primitive(&value)),
            None => Err("SLACK_BOT_TOKEN is required.".into()),
        },
    }
}

/// Arguments for [`call_slack_api`].
#[derive(Clone)]
pub struct CallSlackApiInput {
    /// Bot token, or `None` to fall back to `SLACK_BOT_TOKEN`.
    pub bot_token: Option<SlackBotToken>,
    /// Installation workspace handed to a token provider.
    pub context: SlackBotTokenContext,
    /// Slack Web API method name.
    pub operation: String,
    /// Request body; non-object values are normalized to `{}` as eve does.
    pub body: JsonValue,
    /// HTTP transport.
    pub transport: SlackTransport,
}

/// Low-level POST to a Slack Web API method, signed with the bot token and form-encoded.
///
/// Form is the only safe default: Slack's JSON support is partial (`conversations.replies` rejects
/// JSON). Returns the raw JSON response; callers inspect `response.ok` themselves.
pub async fn call_slack_api(input: CallSlackApiInput) -> Result<SlackApiResponse, BoxError> {
    let options = input.transport.api_options(input.bot_token, input.context);
    call_slack_api_primitive(
        &input.operation,
        &normalize_slack_api_body(&input.body),
        &options,
    )
    .await
}

/// `normalizeSlackApiBody(body)`: arrays and scalars become `{}`.
fn normalize_slack_api_body(body: &JsonValue) -> JsonValue {
    match body {
        JsonValue::Object(_) => body.clone(),
        _ => JsonValue::Object(JsonObject::new()),
    }
}

/// The `request(op, body)` Slack API caller installed on every [`SlackHandle`].
pub type SlackRequestFn = Arc<
    dyn Fn(&str, JsonValue) -> BoxFuture<'static, Result<SlackApiResponse, BoxError>> + Send + Sync,
>;

/// Builds the `request(op, body)` caller. The bot token resolves at call time so rotated
/// credentials are picked up without rebuilding the binding.
pub fn create_slack_requester(
    bot_token: Option<SlackBotToken>,
    context: SlackBotTokenContext,
    transport: SlackTransport,
) -> SlackRequestFn {
    Arc::new(move |operation, body| {
        let input = CallSlackApiInput {
            bot_token: bot_token.clone(),
            context: context.clone(),
            operation: operation.to_string(),
            body,
            transport: transport.clone(),
        };
        Box::pin(call_slack_api(input))
    })
}

/// Result of [`SlackThread::post`] / [`SlackThread::post_ephemeral`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackPostedMessage {
    /// Slack message `ts`. Empty when Slack did not return one.
    pub id: String,
    /// Slack's raw JSON response.
    pub raw: SlackApiResponse,
}

/// Body of a [`SlackPostInput`].
#[derive(Clone, Debug, PartialEq)]
pub enum SlackPostBody {
    /// Slack's native `markdown_text` field (headings, tables, lists).
    Markdown(String),
    /// Slack's `text` field, interpreted as Slack mrkdwn.
    Text(String),
    /// Raw Block Kit blocks with optional fallback text.
    Blocks {
        /// Block Kit blocks.
        blocks: Vec<JsonValue>,
        /// Notification fallback text.
        text: Option<String>,
    },
    /// A [`CardElement`] converted to Block Kit internally.
    Card {
        /// The card.
        card: Box<CardElement>,
        /// Overrides the text extracted from the card's children.
        fallback_text: Option<String>,
    },
}

/// Inbound shape for [`SlackThread::post`] and [`SlackThread::post_ephemeral`].
#[derive(Clone, Debug, PartialEq)]
pub struct SlackPostInput {
    /// The message body.
    pub body: SlackPostBody,
    /// Files uploaded alongside the message.
    ///
    /// For [`SlackPostBody::Text`] the text becomes the file post's `initial_comment`, producing a
    /// single Slack message with text and files. For the other variants the message lands first
    /// via `chat.postMessage`, then the files upload as a follow-up in the same thread.
    pub files: Vec<FileUpload>,
}

impl SlackPostInput {
    /// `{ markdown }`.
    pub fn markdown(markdown: impl Into<String>) -> Self {
        Self {
            body: SlackPostBody::Markdown(markdown.into()),
            files: Vec::new(),
        }
    }

    /// `{ text }`.
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            body: SlackPostBody::Text(text.into()),
            files: Vec::new(),
        }
    }

    /// `{ blocks, text }`.
    pub fn blocks(blocks: Vec<JsonValue>, text: Option<String>) -> Self {
        Self {
            body: SlackPostBody::Blocks { blocks, text },
            files: Vec::new(),
        }
    }

    /// `{ card, fallbackText }`.
    pub fn card(card: CardElement, fallback_text: Option<String>) -> Self {
        Self {
            body: SlackPostBody::Card {
                card: Box::new(card),
                fallback_text,
            },
            files: Vec::new(),
        }
    }

    /// Attaches files.
    pub fn with_files(mut self, files: Vec<FileUpload>) -> Self {
        self.files = files;
        self
    }

    fn has_structured_body(&self) -> bool {
        matches!(
            self.body,
            SlackPostBody::Blocks { .. } | SlackPostBody::Card { .. }
        )
    }

    /// `shouldPostBeforeFiles`: everything except the `{ text }` variant posts first.
    fn should_post_before_files(&self) -> bool {
        self.has_structured_body() || matches!(self.body, SlackPostBody::Markdown(_))
    }
}

/// `normalizePostInput`: `string` becomes `{ markdown }` so `**bold**` / `[label](url)` render.
impl From<&str> for SlackPostInput {
    fn from(value: &str) -> Self {
        SlackPostInput::markdown(value)
    }
}

impl From<String> for SlackPostInput {
    fn from(value: String) -> Self {
        SlackPostInput::markdown(value)
    }
}

/// `normalizePostInput`: a `CardElement` becomes `{ card }`.
impl From<CardElement> for SlackPostInput {
    fn from(value: CardElement) -> Self {
        SlackPostInput::card(value, None)
    }
}

/// Options for [`SlackHandle::upload_files`]. Defaults follow the bound thread.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackUploadFilesOptions {
    /// Block Kit caption above the shared files. Cannot be combined with `initial_comment`.
    pub blocks: Option<Vec<JsonValue>>,
    /// Upload as snippets with this Slack syntax type (for example, `markdown`).
    pub snippet_type: Option<String>,
    /// Override the channel id. Defaults to the binding's `channel_id`.
    pub channel_id: Option<String>,
    /// Override the thread ts. Defaults to the binding's `thread_ts`.
    pub thread_ts: Option<String>,
    /// Optional text shown above the files in the thread, interpreted as mrkdwn.
    pub initial_comment: Option<String>,
}

/// Result of one [`SlackHandle::upload_files`] call.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackUploadFilesResult {
    /// Slack file ids in upload order.
    pub file_ids: Vec<String>,
    /// Slack's raw `files.completeUploadExternal` response.
    pub raw: SlackApiResponse,
}

/// One thread message returned by [`SlackThread::refresh`] / [`SlackThread::recent_messages`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackThreadMessage {
    /// Message body as mrkdwn.
    pub text: String,
    /// [`Self::text`] re-rendered as GFM markdown.
    pub markdown: String,
    /// Author user id.
    pub user: Option<String>,
    /// `bot_id`.
    pub bot_id: Option<String>,
    /// Message ts.
    pub ts: String,
    /// Thread root ts.
    pub thread_ts: String,
    /// Whether this message was authored by the Slack app bound to the thread.
    ///
    /// Classification requires the binding to carry the app identity (bot user id or app id).
    /// Inbound event bindings do; bindings rebuilt from session state or interaction payloads
    /// currently do not and mark every message `false`.
    pub is_me: bool,
    /// Raw Slack message object.
    pub raw: JsonObject,
}

/// App identity used to classify fetched thread replies.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct SlackAppIdentity {
    app_id: Option<String>,
    bot_user_id: Option<String>,
}

/// Fired when an unanchored binding adopts its first post's `ts` as the thread root.
pub type OnThreadTsChanged = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Default)]
struct SlackBindingState {
    messages: Vec<SlackThreadMessage>,
    thread_ts: String,
    refresh_in_flight: Option<Shared<FuturesBoxFuture<'static, ()>>>,
}

struct SlackBindingInner {
    app_identity: SlackAppIdentity,
    bot_token: Option<SlackBotToken>,
    channel_id: String,
    context: SlackBotTokenContext,
    on_thread_ts_changed: Option<OnThreadTsChanged>,
    request: SlackRequestFn,
    state: Mutex<SlackBindingState>,
    team_id: Option<String>,
    transport: SlackTransport,
}

/// Thread-scoped Slack handle exposed at `ctx.thread`.
#[derive(Clone)]
pub struct SlackThread {
    inner: Arc<SlackBindingInner>,
}

/// Slack identity + raw-API handle exposed at `ctx.slack`.
#[derive(Clone)]
pub struct SlackHandle {
    inner: Arc<SlackBindingInner>,
}

impl std::fmt::Debug for SlackThread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackThread")
            .field("channelId", &self.inner.channel_id)
            .field("threadTs", &self.thread_ts())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for SlackHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackHandle")
            .field("channelId", &self.inner.channel_id)
            .field("threadTs", &self.thread_ts())
            .field("teamId", &self.inner.team_id)
            .finish_non_exhaustive()
    }
}

/// The `{ thread, slack }` pair exposed through `ctx` to every mention handler, interaction
/// handler and event handler.
#[derive(Clone, Debug)]
pub struct SlackBinding {
    /// Thread-scoped operations.
    pub thread: SlackThread,
    /// Slack identity and the raw Web API escape hatch.
    pub slack: SlackHandle,
}

/// Arguments for [`build_slack_binding`].
#[derive(Clone, Default)]
pub struct SlackBindingInput {
    /// Slack app id used to identify this app's fetched thread replies.
    pub app_id: Option<String>,
    /// Bot token.
    pub bot_token: Option<SlackBotToken>,
    /// Slack bot user id used to identify this app's fetched thread replies.
    pub bot_user_id: Option<String>,
    /// Slack channel id.
    pub channel_id: String,
    /// Slack thread root ts; empty for an unanchored binding.
    pub thread_ts: String,
    /// Workspace whose app installation supplies the bot token.
    pub installation_team_id: Option<String>,
    /// Actor/content workspace exposed on the public handle.
    pub team_id: Option<String>,
    /// Anchor callback.
    pub on_thread_ts_changed: Option<OnThreadTsChanged>,
    /// HTTP transport.
    pub transport: SlackTransport,
}

/// Constructs the `{ thread, slack }` pair.
///
/// Auto-anchor: when the binding starts without a `thread_ts`, the first `chat.postMessage` adopts
/// its own `ts` as the thread root, updating the live `thread_ts` and firing
/// [`SlackBindingInput::on_thread_ts_changed`] so the caller can persist the anchor. Ephemerals and
/// upload-only file posts do not anchor.
pub fn build_slack_binding(input: SlackBindingInput) -> SlackBinding {
    let context = SlackBotTokenContext::new(input.installation_team_id.clone());
    let request = create_slack_requester(
        input.bot_token.clone(),
        context.clone(),
        input.transport.clone(),
    );
    let inner = Arc::new(SlackBindingInner {
        app_identity: SlackAppIdentity {
            app_id: input.app_id,
            bot_user_id: input.bot_user_id,
        },
        bot_token: input.bot_token,
        channel_id: input.channel_id,
        context,
        on_thread_ts_changed: input.on_thread_ts_changed,
        request,
        state: Mutex::new(SlackBindingState {
            thread_ts: input.thread_ts,
            ..Default::default()
        }),
        team_id: input.team_id,
        transport: input.transport,
    });
    SlackBinding {
        thread: SlackThread {
            inner: inner.clone(),
        },
        slack: SlackHandle { inner },
    }
}

/// Workspace-scoped Slack API handle exposed to generic inbound event handlers.
#[derive(Clone)]
pub struct SlackWorkspaceHandle {
    /// Slack team id carried by the Events API envelope, when present.
    pub team_id: Option<String>,
    request: SlackRequestFn,
}

impl std::fmt::Debug for SlackWorkspaceHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackWorkspaceHandle")
            .field("teamId", &self.team_id)
            .finish_non_exhaustive()
    }
}

impl SlackWorkspaceHandle {
    /// POST to a Slack Web API method. Callers must check `response.ok` themselves.
    pub async fn request(
        &self,
        operation: &str,
        body: JsonValue,
    ) -> Result<SlackApiResponse, BoxError> {
        (self.request)(operation, body).await
    }
}

/// Arguments for [`build_slack_workspace_handle`].
#[derive(Clone, Default)]
pub struct SlackWorkspaceHandleInput {
    /// Bot token.
    pub bot_token: Option<SlackBotToken>,
    /// Workspace whose app installation supplies the bot token.
    pub installation_team_id: Option<String>,
    /// Actor/content workspace exposed on the public handle.
    pub team_id: Option<String>,
    /// HTTP transport.
    pub transport: SlackTransport,
}

/// Builds the workspace-scoped API handle used by generic event callbacks.
pub fn build_slack_workspace_handle(input: SlackWorkspaceHandleInput) -> SlackWorkspaceHandle {
    SlackWorkspaceHandle {
        team_id: input.team_id,
        request: create_slack_requester(
            input.bot_token,
            SlackBotTokenContext::new(input.installation_team_id),
            input.transport,
        ),
    }
}

impl SlackHandle {
    /// Slack channel id.
    pub fn channel_id(&self) -> &str {
        &self.inner.channel_id
    }

    /// Slack thread root ts (or the message ts when not in a thread).
    pub fn thread_ts(&self) -> String {
        self.inner.state.lock().thread_ts.clone()
    }

    /// Slack team id, when the inbound event carried one.
    pub fn team_id(&self) -> Option<&str> {
        self.inner.team_id.as_deref()
    }

    /// POST to a Slack Web API method. Returns Slack's raw JSON response; callers must check
    /// `response.ok` themselves.
    pub async fn request(
        &self,
        operation: &str,
        body: JsonValue,
    ) -> Result<SlackApiResponse, BoxError> {
        (self.inner.request)(operation, body).await
    }

    /// The bound `request` function, for helpers that only need the escape hatch.
    pub fn requester(&self) -> SlackRequestFn {
        self.inner.request.clone()
    }

    /// Upload files via Slack's modern external-upload flow, returning the resolved file ids and
    /// the raw `files.completeUploadExternal` response. The bot token resolves at call time.
    /// Empty `files` is a no-op returning `{ file_ids: [], raw: { ok: true } }`.
    pub async fn upload_files(
        &self,
        files: &[FileUpload],
        options: Option<&SlackUploadFilesOptions>,
    ) -> Result<SlackUploadFilesResult, BoxError> {
        self.inner.upload_files(files, options).await
    }
}

impl SlackBindingInner {
    fn api_options(&self) -> SlackApiOptions {
        self.transport
            .api_options(self.bot_token.clone(), self.context.clone())
    }

    fn handle_message_ts(&self, ts: &str) {
        let changed = {
            let mut state = self.state.lock();
            if !state.thread_ts.is_empty() || ts.is_empty() {
                false
            } else {
                state.thread_ts = ts.to_string();
                true
            }
        };
        if changed && let Some(callback) = &self.on_thread_ts_changed {
            callback(ts);
        }
    }

    async fn upload_files(
        &self,
        files: &[FileUpload],
        options: Option<&SlackUploadFilesOptions>,
    ) -> Result<SlackUploadFilesResult, BoxError> {
        let channel_id = options
            .and_then(|options| options.channel_id.clone())
            .unwrap_or_else(|| self.channel_id.clone());
        let thread_ts = options
            .and_then(|options| options.thread_ts.clone())
            .unwrap_or_else(|| self.state.lock().thread_ts.clone());
        let snippet_type = options.and_then(|options| options.snippet_type.clone());
        let uploads: Vec<SlackFileUpload> = files
            .iter()
            .map(|file| SlackFileUpload::from_file_upload(file, snippet_type.as_deref()))
            .collect();
        let result = upload_slack_files(
            &uploads,
            &SlackUploadOptions {
                blocks: options.and_then(|options| options.blocks.clone()),
                api: self.api_options(),
                channel_id: Some(channel_id).filter(|id| !id.is_empty()),
                thread_ts: Some(thread_ts).filter(|ts| !ts.is_empty()),
                initial_comment: options.and_then(|options| options.initial_comment.clone()),
            },
        )
        .await?;
        Ok(SlackUploadFilesResult {
            file_ids: result.file_ids,
            raw: result.raw,
        })
    }

    fn build_post_message_options(
        &self,
        message: &SlackPostInput,
        channel_id: &str,
        thread_ts: &str,
    ) -> SlackMessageOptions {
        let mut options = SlackMessageOptions::new(self.api_options(), channel_id);
        options.thread_ts = Some(thread_ts.to_string()).filter(|ts| !ts.is_empty());
        match &message.body {
            SlackPostBody::Card {
                card,
                fallback_text,
            } => {
                options.blocks = Some(card_to_blocks(card));
                options.text = Some(
                    fallback_text
                        .clone()
                        .unwrap_or_else(|| card_to_fallback_text(card)),
                );
            }
            SlackPostBody::Blocks { blocks, text } => {
                options.blocks = Some(blocks.clone());
                options.text = text.clone();
            }
            SlackPostBody::Markdown(markdown) => {
                options.markdown_text = Some(markdown.clone());
            }
            SlackPostBody::Text(text) => {
                options.text = Some(text.clone());
            }
        }
        options
    }
}

impl SlackThread {
    /// Recently fetched thread messages. Populated by [`Self::refresh`].
    pub fn recent_messages(&self) -> Vec<SlackThreadMessage> {
        self.inner.state.lock().messages.clone()
    }

    /// Slack thread root ts, tracking the auto-anchor.
    pub fn thread_ts(&self) -> String {
        self.inner.state.lock().thread_ts.clone()
    }

    /// Fetch the latest replies via [`Self::refresh`] and return the unique human Slack user ids
    /// participating in this thread, ordered by first appearance.
    ///
    /// Shares [`Self::refresh`] semantics: it observes at most the first
    /// [`SLACK_THREAD_REPLY_LIMIT`] messages of the thread, and refresh failures are logged and
    /// swallowed, so the returned list may be empty or stale.
    pub async fn list_participants(&self) -> Vec<String> {
        self.refresh().await;
        let mut participants: Vec<String> = Vec::new();
        for message in self.inner.state.lock().messages.iter() {
            if let Some(user) = &message.user
                && message.bot_id.is_none()
                && !participants.iter().any(|seen| seen == user)
            {
                participants.push(user.clone());
            }
        }
        participants
    }

    /// Post a reply to this thread.
    ///
    /// With `files`, the channel runs Slack's three-step upload flow. The `{ text }` variant
    /// attaches files with the text as the upload comment; `{ markdown }`, `{ blocks }` and
    /// `{ card }` post the message first and upload files as a follow-up in the same thread.
    pub async fn post(
        &self,
        message: impl Into<SlackPostInput>,
    ) -> Result<SlackPostedMessage, BoxError> {
        let message = message.into();
        let should_post_before_files = message.should_post_before_files();

        // text + files: one Slack message with files attached through
        // files.completeUploadExternal's mrkdwn-only initial_comment.
        if !message.files.is_empty() && !should_post_before_files {
            let comment = match &message.body {
                SlackPostBody::Text(text) => Some(text.clone()),
                _ => None,
            };
            let result = self
                .inner
                .upload_files(
                    &message.files,
                    Some(&SlackUploadFilesOptions {
                        initial_comment: comment,
                        ..Default::default()
                    }),
                )
                .await?;
            let id = result
                .raw
                .get("files")
                .and_then(JsonValue::as_array)
                .and_then(|files| files.first())
                .and_then(JsonValue::as_object)
                .and_then(|file| file.get("id"))
                .map(|id| {
                    id.as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| id.to_string())
                })
                .unwrap_or_default();
            return Ok(SlackPostedMessage {
                id,
                raw: result.raw,
            });
        }

        let thread_ts = self.inner.state.lock().thread_ts.clone();
        let options =
            self.inner
                .build_post_message_options(&message, &self.inner.channel_id, &thread_ts);
        let response = post_slack_message(&options).await?;
        let id = response.id.clone();
        self.inner.handle_message_ts(&id);

        // markdown / blocks / card + files: the message lands first, then files upload as a
        // follow-up post in the same thread.
        if !message.files.is_empty()
            && should_post_before_files
            && let Err(error) = self.inner.upload_files(&message.files, None).await
        {
            tracing::warn!(error = %error, "file upload after message post failed");
        }
        Ok(SlackPostedMessage {
            id,
            raw: response.raw,
        })
    }

    /// Post an ephemeral reply (`chat.postEphemeral`) visible only to one user in this thread.
    /// The `files` field is ignored: Slack does not support file uploads on ephemeral messages.
    pub async fn post_ephemeral(
        &self,
        user_id: &str,
        message: impl Into<SlackPostInput>,
    ) -> Result<SlackPostedMessage, BoxError> {
        let message = message.into();
        let thread_ts = self.inner.state.lock().thread_ts.clone();
        let mut options =
            self.inner
                .build_post_message_options(&message, &self.inner.channel_id, &thread_ts);
        options.user = Some(user_id.to_string());
        let response = post_slack_ephemeral(&options).await?;
        Ok(SlackPostedMessage {
            id: response.id,
            raw: response.raw,
        })
    }

    /// Post a direct message to one user — their IM conversation with the bot, outside this
    /// thread. Opens the conversation through `conversations.open` (requires the `im:write`
    /// scope). The `files` field is ignored.
    pub async fn post_direct_message(
        &self,
        user_id: &str,
        message: impl Into<SlackPostInput>,
    ) -> Result<SlackPostedMessage, BoxError> {
        let open = (self.inner.request)("conversations.open", json!({ "users": user_id })).await?;
        let im_channel_id = if open.is_ok() {
            open.get("channel")
                .and_then(JsonValue::as_object)
                .and_then(|channel| channel.get("id"))
                .and_then(JsonValue::as_str)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
        } else {
            None
        };
        let Some(im_channel_id) = im_channel_id else {
            return Err(format!(
                "Slack conversations.open failed: {}",
                open.error_or_unknown()
            )
            .into());
        };
        let message = message.into();
        let options = self
            .inner
            .build_post_message_options(&message, &im_channel_id, "");
        let response = post_slack_message(&options).await?;
        Ok(SlackPostedMessage {
            id: response.id,
            raw: response.raw,
        })
    }

    /// Show a typing/status indicator in this thread through `assistant.threads.setStatus`.
    /// Called with `None`, clears the indicator (empty status). Failures are logged and swallowed:
    /// the indicator is a UX nicety, never a reason to fail a turn.
    pub async fn start_typing(&self, status: Option<&str>) {
        let thread_ts = self.inner.state.lock().thread_ts.clone();
        if self.inner.channel_id.is_empty() || thread_ts.is_empty() {
            return;
        }
        let normalized_status = match status {
            None => String::new(),
            Some(status) => truncate_typing_status(status),
        };
        let mut body = JsonObject::new();
        body.insert(
            "channel_id".to_string(),
            JsonValue::String(self.inner.channel_id.clone()),
        );
        body.insert("thread_ts".to_string(), JsonValue::String(thread_ts));
        body.insert(
            "status".to_string(),
            JsonValue::String(normalized_status.clone()),
        );
        if !normalized_status.is_empty() {
            body.insert(
                "loading_messages".to_string(),
                JsonValue::Array(vec![JsonValue::String(normalized_status)]),
            );
        }
        match (self.inner.request)("assistant.threads.setStatus", JsonValue::Object(body)).await {
            Ok(response) if !response.is_ok() => {
                tracing::warn!(
                    error = response.error_or_unknown(),
                    "assistant.threads.setStatus returned not-ok"
                );
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(
                    channel_id = %self.inner.channel_id,
                    error = %error,
                    "startTyping threw — swallowed"
                );
            }
        }
    }

    /// Fetch the latest replies in this thread into [`Self::recent_messages`] through
    /// `conversations.replies` (newest 50 messages, traversing provider cursors). Overlapping calls
    /// share one complete refresh. Failures are
    /// logged and swallowed without discarding the most recently loaded messages.
    pub async fn refresh(&self) {
        let shared = {
            let mut state = self.inner.state.lock();
            if let Some(existing) = state.refresh_in_flight.clone() {
                existing
            } else {
                let inner = self.inner.clone();
                let future: FuturesBoxFuture<'static, ()> =
                    Box::pin(async move { fetch_and_replace(inner).await });
                let shared = future.shared();
                state.refresh_in_flight = Some(shared.clone());
                shared
            }
        };
        shared.await;
        let mut state = self.inner.state.lock();
        if state
            .refresh_in_flight
            .as_ref()
            .is_some_and(|in_flight| in_flight.peek().is_some())
        {
            state.refresh_in_flight = None;
        }
    }

    /// Returns the Slack mention syntax for a user (`<@U123>`).
    pub fn mention_user(&self, user_id: &str) -> String {
        format!("<@{user_id}>")
    }
}

async fn fetch_and_replace(inner: Arc<SlackBindingInner>) {
    let thread_ts = inner.state.lock().thread_ts.clone();
    if inner.channel_id.is_empty() || thread_ts.is_empty() {
        inner.state.lock().messages = Vec::new();
        return;
    }
    let replies = fetch_slack_thread_replies(&SlackThreadRepliesOptions {
        api: inner.api_options(),
        channel: inner.channel_id.clone(),
        ts: thread_ts.clone(),
        limit: SLACK_THREAD_REPLY_LIMIT,
    })
    .await;
    match replies {
        Ok(messages) => {
            let parsed = messages
                .into_iter()
                .map(|raw| parse_thread_message(raw, &thread_ts, &inner.app_identity))
                .collect();
            inner.state.lock().messages = parsed;
        }
        Err(error) => {
            tracing::warn!(
                channel_id = %inner.channel_id,
                error = %error,
                "refresh threw — swallowed"
            );
        }
    }
}

fn parse_thread_message(
    raw: JsonObject,
    thread_root_ts: &str,
    identity: &SlackAppIdentity,
) -> SlackThreadMessage {
    let top_level_text = raw
        .get("text")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    let text = resolve_slack_inbound_mrkdwn(&top_level_text, &raw);
    let ts = raw
        .get("ts")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    let thread_ts = raw
        .get("thread_ts")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| thread_root_ts.to_string());
    let user = raw
        .get("user")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let bot_id = raw
        .get("bot_id")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let app_id = raw.get("app_id").and_then(JsonValue::as_str);
    let is_me = (identity.bot_user_id.is_some()
        && user.as_deref() == identity.bot_user_id.as_deref())
        || (identity.app_id.is_some() && app_id == identity.app_id.as_deref());
    SlackThreadMessage {
        markdown: resolve_slack_inbound_markdown(&top_level_text, &raw),
        text,
        user,
        bot_id,
        ts,
        thread_ts,
        is_me,
        raw,
    }
}
