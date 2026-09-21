//! `@chat-adapter/slack/webhook`: inbound request verification and payload parsing.
//!
//! Ported from the package's own source (`packages/adapter-slack/src/webhook/{verify,parse}.ts`),
//! narrowed to the payload kinds eve's Slack channel routes: URL verification, `app_mention`,
//! `direct_message`, `block_actions`, `view_submission`, slash commands, and everything else as
//! `Unsupported` (which is how eve reaches shortcuts). `block_suggestion` and `view_closed` are
//! classified as `Unsupported` because eve never handles them.

use adam_channel::http::ChannelRequest;
use adam_protocol::{JsonObject, JsonValue};
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;
use subtle::ConstantTimeEq;

use crate::clock::SharedClock;

type HmacSha256 = Hmac<Sha256>;

/// Slack's request timestamp header.
pub const SLACK_REQUEST_TIMESTAMP_HEADER: &str = "x-slack-request-timestamp";
/// Slack's request signature header.
pub const SLACK_SIGNATURE_HEADER: &str = "x-slack-signature";
/// Slack's retry counter header.
pub const SLACK_RETRY_NUM_HEADER: &str = "x-slack-retry-num";
/// Slack's retry reason header.
pub const SLACK_RETRY_REASON_HEADER: &str = "x-slack-retry-reason";

/// Default timestamp skew Slack recommends: five minutes.
pub const DEFAULT_MAX_SKEW_SECONDS: i64 = 60 * 5;

/// Outcome of a caller-supplied webhook verifier.
///
/// eve types the verifier as returning `unknown` and treats the result as JavaScript truthiness:
/// `null` / `false` / `undefined` / `""` / `0` reject, a string replaces the body, and any other
/// truthy value accepts the original body. The three variants here name exactly those cases.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlackWebhookVerifierOutcome {
    /// Rejects the request (`verifier rejected`).
    Reject,
    /// Accepts the request and keeps the original body.
    Accept,
    /// Accepts the request, substituting this canonicalized body.
    AcceptWithBody(String),
}

/// A caller-supplied inbound webhook verifier (`SlackWebhookVerifier`).
///
/// Receives the request and its raw body; integrations that authenticate webhooks out-of-band
/// (for example a platform's OIDC header) install one in place of the signing secret.
pub type SlackWebhookVerifier = std::sync::Arc<
    dyn Fn(
            &ChannelRequest,
            &str,
        )
            -> crate::BoxFuture<'static, Result<SlackWebhookVerifierOutcome, crate::BoxError>>
        + Send
        + Sync,
>;

/// Why [`verify_slack_request`] rejected an inbound request. The message text is what eve's
/// `normalizeSlackWebhookError` matches on.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SlackWebhookError {
    /// The caller-supplied verifier returned a falsy value.
    #[error("verifier rejected the request")]
    VerifierRejected,
    /// The timestamp or signature header is absent.
    #[error("missing Slack signature headers")]
    MissingSignatureHeaders,
    /// The timestamp header is not an integer.
    #[error("request timestamp is invalid")]
    InvalidTimestamp,
    /// The timestamp sits outside the allowed skew.
    #[error("request timestamp is too old")]
    TimestampTooOld,
    /// The recomputed `v0=` digest does not match.
    #[error("request signature is invalid")]
    InvalidSignature,
}

/// Verification inputs shared by [`verify_slack_request`] and eve's `SlackVerifyOptions`.
#[derive(Clone)]
pub struct SlackWebhookVerifyOptions {
    /// Signing secret used for the `v0=` HMAC path.
    pub signing_secret: Option<String>,
    /// Caller-supplied verifier. Wins over [`Self::signing_secret`] when present.
    pub webhook_verifier: Option<SlackWebhookVerifier>,
    /// Allowed timestamp skew; defaults to [`DEFAULT_MAX_SKEW_SECONDS`].
    pub max_skew_seconds: Option<i64>,
    /// Clock used for the skew comparison.
    pub clock: SharedClock,
}

/// `verifySlackRequest(request, options)`: returns the raw body when the request is authentic.
pub async fn verify_slack_request(
    request: &ChannelRequest,
    options: &SlackWebhookVerifyOptions,
) -> Result<String, crate::BoxError> {
    let body = String::from_utf8_lossy(&request.body).into_owned();

    if let Some(verifier) = &options.webhook_verifier {
        return match verifier(request, &body).await? {
            SlackWebhookVerifierOutcome::Reject => Err(SlackWebhookError::VerifierRejected.into()),
            SlackWebhookVerifierOutcome::Accept => Ok(body),
            SlackWebhookVerifierOutcome::AcceptWithBody(substituted) => Ok(substituted),
        };
    }

    let secret = options.signing_secret.as_deref().unwrap_or_default();
    let (Some(timestamp), Some(signature)) = (
        request.header(SLACK_REQUEST_TIMESTAMP_HEADER),
        request.header(SLACK_SIGNATURE_HEADER),
    ) else {
        return Err(SlackWebhookError::MissingSignatureHeaders.into());
    };

    let parsed: i64 = timestamp
        .parse()
        .map_err(|_| SlackWebhookError::InvalidTimestamp)?;
    let max_skew = options.max_skew_seconds.unwrap_or(DEFAULT_MAX_SKEW_SECONDS);
    if (options.clock.now().timestamp() - parsed).abs() > max_skew {
        return Err(SlackWebhookError::TimestampTooOld.into());
    }

    let expected = sign_slack_request(secret, timestamp, &body);
    if !bool::from(expected.as_bytes().ct_eq(signature.as_bytes())) {
        return Err(SlackWebhookError::InvalidSignature.into());
    }
    Ok(body)
}

/// Computes Slack's `v0=<hex>` signature over `v0:<timestamp>:<body>`.
pub fn sign_slack_request(signing_secret: &str, timestamp: &str, body: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(signing_secret.as_bytes())
        .expect("HMAC accepts a key of any length");
    mac.update(b"v0:");
    mac.update(timestamp.as_bytes());
    mac.update(b":");
    mac.update(body.as_bytes());
    format!("v0={}", hex::encode(mac.finalize().into_bytes()))
}

/// Slack's inbound retry metadata, read from the `x-slack-retry-*` headers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackRetryInfo {
    /// `x-slack-retry-num`.
    pub num: Option<u32>,
    /// `x-slack-retry-reason`.
    pub reason: Option<String>,
}

/// Reads [`SlackRetryInfo`] off an inbound request.
pub fn read_slack_retry_info(request: &ChannelRequest) -> SlackRetryInfo {
    SlackRetryInfo {
        num: request
            .header(SLACK_RETRY_NUM_HEADER)
            .and_then(|value| value.parse().ok()),
        reason: request
            .header(SLACK_RETRY_REASON_HEADER)
            .map(str::to_string),
    }
}

/// One inbound Slack file as the shared webhook parser normalizes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackFile {
    /// Slack file id.
    pub id: String,
    /// Coarse type inferred from the file's MIME type.
    pub kind: SlackFileKind,
    /// `url_private`.
    pub url: Option<String>,
    /// File name.
    pub name: Option<String>,
    /// `mimetype`.
    pub mime_type: Option<String>,
    /// Size in bytes.
    pub size: Option<u64>,
}

/// Coarse inbound attachment classification (`SlackFile["type"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlackFileKind {
    /// `image/*`.
    Image,
    /// Anything else.
    File,
    /// `video/*`.
    Video,
    /// `audio/*`.
    Audio,
}

impl SlackFileKind {
    /// `inferAttachmentType(mimeType)`.
    pub fn from_mime_type(mime_type: Option<&str>) -> Self {
        match mime_type {
            None => SlackFileKind::File,
            Some(value) if value.starts_with("image/") => SlackFileKind::Image,
            Some(value) if value.starts_with("video/") => SlackFileKind::Video,
            Some(value) if value.starts_with("audio/") => SlackFileKind::Audio,
            Some(_) => SlackFileKind::File,
        }
    }

    /// The wire spelling used by eve's `SlackAttachment["type"]`.
    pub fn as_str(self) -> &'static str {
        match self {
            SlackFileKind::Image => "image",
            SlackFileKind::File => "file",
            SlackFileKind::Video => "video",
            SlackFileKind::Audio => "audio",
        }
    }
}

/// The inbound message shape shared by `app_mention` and `direct_message` payloads.
#[derive(Clone, Debug, PartialEq)]
pub struct SlackMessagePayload {
    /// Slack channel id.
    pub channel_id: String,
    /// Message ts.
    pub ts: String,
    /// Thread root ts; equals [`Self::ts`] for non-thread events.
    pub thread_ts: String,
    /// Team id from the envelope.
    pub team_id: Option<String>,
    /// Top-level `text`.
    pub text: String,
    /// Author user id.
    pub user_id: Option<String>,
    /// `bot_id`, when the message came from a bot.
    pub bot_id: Option<String>,
    /// `subtype`, when present.
    pub subtype: Option<String>,
    /// Normalized attachments.
    pub files: Vec<SlackFile>,
    /// The raw Slack event object.
    pub raw: JsonObject,
}

/// One decoded `block_actions` element.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackBlockAction {
    /// `action_id`.
    pub action_id: String,
    /// `value` on button payloads.
    pub value: Option<String>,
    /// `block_id`.
    pub block_id: Option<String>,
    /// `selected_option.value` on radio / static-select payloads.
    pub selected_option_value: Option<String>,
    /// `selected_option.text.text`, else `text.text`.
    pub label: Option<String>,
    /// Actor, when the shared parser attached one per action.
    pub user: Option<SlackPayloadUser>,
}

/// Slack actor carried on an interactive payload (`body.user`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackPayloadUser {
    /// `id`.
    pub id: String,
    /// `username`.
    pub username: Option<String>,
    /// `name`.
    pub name: Option<String>,
    /// `team_id`.
    pub team_id: Option<String>,
}

/// Decoded `block_actions` payload.
#[derive(Clone, Debug, PartialEq)]
pub struct SlackBlockActionsPayload {
    /// The clicked components.
    pub actions: Vec<SlackBlockAction>,
    /// `channel.id`, when the action came from a message in a channel.
    pub channel_id: Option<String>,
    /// `message.thread_ts ?? message.ts`.
    pub thread_ts: Option<String>,
    /// `message.ts`.
    pub message_ts: Option<String>,
    /// `message.blocks`.
    pub message_blocks: Vec<JsonValue>,
    /// `user.id`.
    pub user_id: String,
    /// `user`, with `team_id` when Slack supplied one.
    pub user: Option<SlackPayloadUser>,
    /// `team.id`.
    pub team_id: Option<String>,
    /// The raw interactivity payload.
    pub raw: JsonObject,
}

/// One submitted modal input value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackViewValue {
    /// `block_id`.
    pub block_id: String,
    /// `action_id`.
    pub action_id: String,
    /// Submitted text.
    pub value: String,
}

/// Decoded `view_submission` payload.
#[derive(Clone, Debug, PartialEq)]
pub struct SlackViewSubmissionPayload {
    /// `view.callback_id`.
    pub callback_id: String,
    /// `view.private_metadata`.
    pub private_metadata: Option<String>,
    /// Flattened `view.state.values`.
    pub values: Vec<SlackViewValue>,
    /// `user.id`.
    pub user_id: String,
    /// `user`.
    pub user: Option<SlackPayloadUser>,
    /// `team.id`.
    pub team_id: Option<String>,
    /// The raw interactivity payload.
    pub raw: JsonObject,
}

/// Decoded slash-command payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackSlashCommandPayload {
    /// Configured command name, including its leading slash.
    pub command: String,
    /// Command arguments.
    pub text: String,
    /// `user_id`.
    pub user_id: String,
    /// `user_name`.
    pub user_name: Option<String>,
    /// `team_id`.
    pub team_id: Option<String>,
    /// `channel_id`.
    pub channel_id: String,
    /// `channel_name`.
    pub channel_name: Option<String>,
    /// `enterprise_id`.
    pub enterprise_id: Option<String>,
    /// `is_enterprise_install`.
    pub is_enterprise_install: bool,
    /// `trigger_id`.
    pub trigger_id: Option<String>,
    /// `response_url`.
    pub response_url: Option<String>,
}

/// The discriminated result of [`parse_slack_webhook_body`].
#[derive(Clone, Debug, PartialEq)]
pub enum SlackWebhookPayload {
    /// Slack's one-time endpoint challenge.
    UrlVerification {
        /// Value to echo back verbatim.
        challenge: String,
    },
    /// An `app_mention` Events API callback.
    AppMention(Box<SlackMessagePayload>),
    /// A `message` Events API callback with `channel_type: "im"`.
    DirectMessage(Box<SlackMessagePayload>),
    /// An interactive `block_actions` callback.
    BlockActions(Box<SlackBlockActionsPayload>),
    /// An interactive `view_submission` callback.
    ViewSubmission(Box<SlackViewSubmissionPayload>),
    /// A slash-command invocation.
    SlashCommand(Box<SlackSlashCommandPayload>),
    /// Anything else, kept raw so the channel can route shortcuts and generic events.
    Unsupported {
        /// Slack's discriminator (`type`, or the inner `event.type`).
        kind: String,
        /// The raw payload.
        raw: JsonObject,
    },
}

/// Content-type / header hints handed to [`parse_slack_webhook_body`].
#[derive(Clone, Debug, Default)]
pub struct SlackWebhookParseOptions {
    /// Explicit content type (the interactivity path passes the form type directly).
    pub content_type: Option<String>,
}

/// Raised when the body cannot be decoded at all.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("slack webhook body is not valid {0}")]
pub struct SlackWebhookParseError(pub &'static str);

/// `parseSlackWebhookBody(body, options)`.
///
/// A form-encoded body is Slack's interactivity or slash-command transport; anything else is an
/// Events API JSON envelope.
pub fn parse_slack_webhook_body(
    body: &str,
    options: &SlackWebhookParseOptions,
) -> Result<SlackWebhookPayload, SlackWebhookParseError> {
    let is_form = options
        .content_type
        .as_deref()
        .is_some_and(|value| value.contains("application/x-www-form-urlencoded"));
    if is_form {
        return parse_form_payload(body);
    }
    let envelope: Value = serde_json::from_str(body).map_err(|_| SlackWebhookParseError("JSON"))?;
    let Value::Object(envelope) = envelope else {
        return Err(SlackWebhookParseError("JSON"));
    };
    Ok(parse_event_envelope(envelope))
}

fn parse_form_payload(body: &str) -> Result<SlackWebhookPayload, SlackWebhookParseError> {
    let mut fields = JsonObject::new();
    for (key, value) in url::form_urlencoded::parse(body.as_bytes()) {
        fields.insert(key.into_owned(), Value::String(value.into_owned()));
    }

    if let Some(payload) = fields.get("payload").and_then(Value::as_str) {
        let parsed: Value =
            serde_json::from_str(payload).map_err(|_| SlackWebhookParseError("JSON"))?;
        let Value::Object(parsed) = parsed else {
            return Err(SlackWebhookParseError("JSON"));
        };
        return Ok(parse_interactivity_payload(parsed));
    }

    if let Some(command) = fields.get("command").and_then(Value::as_str) {
        return Ok(SlackWebhookPayload::SlashCommand(Box::new(
            SlackSlashCommandPayload {
                command: command.to_string(),
                text: read_string(&fields, "text").unwrap_or_default(),
                user_id: read_string(&fields, "user_id").unwrap_or_default(),
                user_name: read_string(&fields, "user_name"),
                team_id: read_string(&fields, "team_id"),
                channel_id: read_string(&fields, "channel_id").unwrap_or_default(),
                channel_name: read_string(&fields, "channel_name"),
                enterprise_id: read_string(&fields, "enterprise_id"),
                is_enterprise_install: read_string(&fields, "is_enterprise_install")
                    .as_deref()
                    .is_some_and(|value| value == "true"),
                trigger_id: read_string(&fields, "trigger_id"),
                response_url: read_string(&fields, "response_url"),
            },
        )));
    }

    Err(SlackWebhookParseError("Slack interactivity form"))
}

fn parse_interactivity_payload(payload: JsonObject) -> SlackWebhookPayload {
    match payload.get("type").and_then(Value::as_str) {
        Some("block_actions") => {
            SlackWebhookPayload::BlockActions(Box::new(parse_block_actions(payload)))
        }
        Some("view_submission") => {
            SlackWebhookPayload::ViewSubmission(Box::new(parse_view_submission(payload)))
        }
        other => SlackWebhookPayload::Unsupported {
            kind: other.unwrap_or_default().to_string(),
            raw: payload,
        },
    }
}

fn parse_block_actions(payload: JsonObject) -> SlackBlockActionsPayload {
    let user = read_payload_user(payload.get("user"));
    let message = payload.get("message").and_then(Value::as_object);
    // Slack omits `message` for actions hosted outside a posted message (ephemerals, modals) and
    // carries the identity on `container` instead.
    let container = payload.get("container").and_then(Value::as_object);
    let message_ts = message
        .and_then(|message| read_string(message, "ts"))
        .or_else(|| container.and_then(|container| read_string(container, "message_ts")));
    let thread_ts = message
        .and_then(|message| read_string(message, "thread_ts"))
        .or_else(|| container.and_then(|container| read_string(container, "thread_ts")))
        .or_else(|| message_ts.clone());
    let message_blocks = message
        .and_then(|message| message.get("blocks"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let actions = payload
        .get("actions")
        .and_then(Value::as_array)
        .map(|actions| {
            actions
                .iter()
                .filter_map(Value::as_object)
                .map(|action| SlackBlockAction {
                    action_id: read_string(action, "action_id").unwrap_or_default(),
                    value: read_any_string(action.get("value")),
                    block_id: read_any_string(action.get("block_id")),
                    selected_option_value: action
                        .get("selected_option")
                        .and_then(Value::as_object)
                        .and_then(|option| read_string(option, "value")),
                    label: read_action_label(action),
                    user: user.clone(),
                })
                .collect()
        })
        .unwrap_or_default();

    SlackBlockActionsPayload {
        actions,
        channel_id: payload
            .get("channel")
            .and_then(Value::as_object)
            .and_then(|channel| read_string(channel, "id"))
            .or_else(|| container.and_then(|container| read_string(container, "channel_id"))),
        thread_ts,
        message_ts,
        message_blocks,
        user_id: user
            .as_ref()
            .map(|user| user.id.clone())
            .unwrap_or_default(),
        user,
        team_id: payload
            .get("team")
            .and_then(Value::as_object)
            .and_then(|team| read_string(team, "id")),
        raw: payload,
    }
}

fn parse_view_submission(payload: JsonObject) -> SlackViewSubmissionPayload {
    let user = read_payload_user(payload.get("user"));
    let view = payload.get("view").and_then(Value::as_object);
    let mut values = Vec::new();
    if let Some(state) = view
        .and_then(|view| view.get("state"))
        .and_then(Value::as_object)
        .and_then(|state| state.get("values"))
        .and_then(Value::as_object)
    {
        for (block_id, actions) in state {
            let Some(actions) = actions.as_object() else {
                continue;
            };
            for (action_id, value) in actions {
                let Some(value) = value.as_object() else {
                    continue;
                };
                values.push(SlackViewValue {
                    block_id: block_id.clone(),
                    action_id: action_id.clone(),
                    value: read_string(value, "value").unwrap_or_default(),
                });
            }
        }
    }

    SlackViewSubmissionPayload {
        callback_id: view
            .and_then(|view| read_string(view, "callback_id"))
            .unwrap_or_default(),
        private_metadata: view.and_then(|view| read_string(view, "private_metadata")),
        values,
        user_id: user
            .as_ref()
            .map(|user| user.id.clone())
            .unwrap_or_default(),
        user,
        team_id: payload
            .get("team")
            .and_then(Value::as_object)
            .and_then(|team| read_string(team, "id")),
        raw: payload,
    }
}

fn parse_event_envelope(envelope: JsonObject) -> SlackWebhookPayload {
    match envelope.get("type").and_then(Value::as_str) {
        Some("url_verification") => SlackWebhookPayload::UrlVerification {
            challenge: read_string(&envelope, "challenge").unwrap_or_default(),
        },
        Some("event_callback") => {
            let Some(event) = envelope.get("event").and_then(Value::as_object).cloned() else {
                return SlackWebhookPayload::Unsupported {
                    kind: "event_callback".to_string(),
                    raw: envelope,
                };
            };
            let team_id = read_string(&envelope, "team_id");
            match event.get("type").and_then(Value::as_str) {
                Some("app_mention") => {
                    SlackWebhookPayload::AppMention(Box::new(parse_message_event(event, team_id)))
                }
                Some("message")
                    if event.get("channel_type").and_then(Value::as_str) == Some("im") =>
                {
                    SlackWebhookPayload::DirectMessage(Box::new(parse_message_event(
                        event, team_id,
                    )))
                }
                other => SlackWebhookPayload::Unsupported {
                    kind: other.unwrap_or_default().to_string(),
                    raw: envelope,
                },
            }
        }
        other => SlackWebhookPayload::Unsupported {
            kind: other.unwrap_or_default().to_string(),
            raw: envelope,
        },
    }
}

fn parse_message_event(event: JsonObject, envelope_team_id: Option<String>) -> SlackMessagePayload {
    let ts = read_string(&event, "ts").unwrap_or_default();
    // `event.team_id` wins over the envelope's: on a Slack Connect channel they differ, and the
    // event's is the workspace the message was authored in.
    let team_id = read_string(&event, "team_id").or(envelope_team_id);
    SlackMessagePayload {
        channel_id: read_string(&event, "channel").unwrap_or_default(),
        thread_ts: read_string(&event, "thread_ts").unwrap_or_else(|| ts.clone()),
        ts,
        team_id,
        text: read_string(&event, "text").unwrap_or_default(),
        user_id: read_string(&event, "user"),
        bot_id: read_string(&event, "bot_id"),
        subtype: read_string(&event, "subtype"),
        files: read_files(event.get("files")),
        raw: event,
    }
}

fn read_files(files: Option<&Value>) -> Vec<SlackFile> {
    files
        .and_then(Value::as_array)
        .map(|files| {
            files
                .iter()
                .filter_map(Value::as_object)
                .map(|file| {
                    let mime_type = read_string(file, "mimetype");
                    SlackFile {
                        id: read_string(file, "id").unwrap_or_default(),
                        kind: SlackFileKind::from_mime_type(mime_type.as_deref()),
                        url: read_string(file, "url_private"),
                        name: read_string(file, "name"),
                        mime_type,
                        size: file.get("size").and_then(Value::as_u64),
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

fn read_payload_user(value: Option<&Value>) -> Option<SlackPayloadUser> {
    let user = value?.as_object()?;
    Some(SlackPayloadUser {
        id: read_string(user, "id").unwrap_or_default(),
        username: read_string(user, "username"),
        name: read_string(user, "name"),
        team_id: read_string(user, "team_id"),
    })
}

fn read_action_label(action: &JsonObject) -> Option<String> {
    let from_selected = action
        .get("selected_option")
        .and_then(Value::as_object)
        .and_then(|option| option.get("text"))
        .and_then(Value::as_object)
        .and_then(|text| read_string(text, "text"));
    if from_selected.is_some() {
        return from_selected;
    }
    action
        .get("text")
        .and_then(Value::as_object)
        .and_then(|text| read_string(text, "text"))
}

fn read_string(object: &JsonObject, key: &str) -> Option<String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// `a.value != null ? String(a.value) : undefined`: Slack sends button values as strings, but a
/// hand-written payload may carry a number or boolean.
fn read_any_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        other => Some(other.to_string()),
    }
}
