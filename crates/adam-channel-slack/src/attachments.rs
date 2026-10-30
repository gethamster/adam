//! Inbound attachment shaping and Slack file download (`public/channels/slack/attachments.ts`).

use adam_channel::adapter::{FetchFileContext, FetchFileResult};
use adam_channel::attachment_error::EveAttachmentError;
use adam_channel::upload_policy::{
    UploadPolicy, evaluate_file_part, format_upload_policy_violation, is_uploads_disabled,
};
use adam_protocol::{FileData, JsonValue, UserContent, UserContentPart};
use bytes::Bytes;
use url::Url;

use crate::BoxError;
use crate::api::{SlackBotToken, SlackThread, resolve_slack_bot_token};
use crate::chat_adapter_slack::webhook::SlackFileKind;
use crate::env::SharedEnv;
use crate::inbound::SlackAttachment;

/// Emits one [`UserContentPart::File`] per supported attachment in the inbound message, with
/// `data` set to a URL pointing at the Slack file.
///
/// Audio, video, URL-less and policy-violating attachments are dropped so a single bad upload
/// never blocks the text portion. The URL in `data` is resolved by the channel's `fetch_file`
/// function at staging time inside the workflow step.
pub fn collect_slack_file_parts(
    attachments: &[SlackAttachment],
    policy: &UploadPolicy,
) -> Vec<UserContentPart> {
    let mut parts: Vec<UserContentPart> = Vec::new();
    for attachment in attachments {
        let Some(part) = to_slack_file_part(attachment, parts.len()) else {
            continue;
        };
        let UserContentPart::File {
            data,
            filename,
            media_type,
            ..
        } = &part
        else {
            continue;
        };
        if let Some(violation) = evaluate_file_part(data, media_type, filename.as_deref(), policy) {
            tracing::warn!(
                name = ?attachment.name,
                "dropped attachment — {}",
                format_upload_policy_violation(&violation)
            );
            continue;
        }
        parts.push(part);
    }
    parts
}

fn to_slack_file_part(attachment: &SlackAttachment, index: usize) -> Option<UserContentPart> {
    if matches!(attachment.kind, SlackFileKind::Audio | SlackFileKind::Video) {
        return None;
    }
    let Some(url) = attachment.url.as_deref().filter(|url| !url.is_empty()) else {
        tracing::warn!(name = ?attachment.name, "dropped attachment — no url available");
        return None;
    };
    let Ok(url) = Url::parse(url) else {
        tracing::warn!(name = ?attachment.name, "dropped attachment — no url available");
        return None;
    };
    Some(UserContentPart::File {
        data: FileData::Url(url),
        filename: Some(
            attachment
                .name
                .clone()
                .unwrap_or_else(|| format!("attachment-{index}")),
        ),
        media_type: attachment
            .mime_type
            .clone()
            .unwrap_or_else(|| "application/octet-stream".to_string()),
        provider_options: None,
    })
}

/// Collects file parts for an inbound mention.
///
/// Prefers attachments on the triggering mention (the common case: a user uploads a file and
/// mentions the bot in the same message). When the mention has none, refreshes the thread and
/// picks the attachments of the latest message this app did not author (the thread message
/// `is_me` classification) — covering the case where a user or another bot dropped a file in the
/// thread first and a user mentioned the bot in a follow-up. A refresh failure is logged and
/// treated as "no attachments" so the text portion still gets delivered.
///
/// Skips the thread-history lookback when the policy disables uploads, since the refresh cannot
/// surface anything the channel would deliver.
pub async fn collect_inbound_file_parts(
    mention_attachments: &[SlackAttachment],
    thread: &SlackThread,
    policy: &UploadPolicy,
) -> Vec<UserContentPart> {
    let from_mention = collect_slack_file_parts(mention_attachments, policy);
    if !from_mention.is_empty() {
        return from_mention;
    }
    if is_uploads_disabled(policy) {
        return Vec::new();
    }

    if thread.recent_messages().is_empty() {
        thread.refresh().await;
    }

    let recent = thread.recent_messages();
    for candidate in recent.iter().rev() {
        if candidate.is_me {
            continue;
        }
        let attachments = extract_attachments_from_raw(candidate.raw.get("files"));
        let parts = collect_slack_file_parts(&attachments, policy);
        // eve returns after the first non-self message regardless of whether it had attachments.
        return parts;
    }
    Vec::new()
}

fn extract_attachments_from_raw(files: Option<&JsonValue>) -> Vec<SlackAttachment> {
    let Some(files) = files.and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    files
        .iter()
        .filter_map(JsonValue::as_object)
        .map(|file| {
            let mime_type = file
                .get("mimetype")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            SlackAttachment {
                id: file
                    .get("id")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string(),
                kind: SlackFileKind::from_mime_type(mime_type.as_deref()),
                url: file
                    .get("url_private")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string),
                name: file
                    .get("name")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string),
                mime_type,
                size: file.get("size").and_then(JsonValue::as_u64),
            }
        })
        .collect()
}

/// Combines text + file parts into the [`UserContent`] shape the harness expects. Returns the raw
/// text when there are no parts (the common path).
pub fn build_slack_turn_message(text: &str, file_parts: Vec<UserContentPart>) -> UserContent {
    if file_parts.is_empty() {
        return UserContent::text(text);
    }
    if text.trim().is_empty() {
        return UserContent::Parts(file_parts);
    }
    let mut parts = vec![UserContentPart::Text {
        text: text.to_string(),
        provider_options: None,
    }];
    parts.extend(file_parts);
    UserContent::Parts(parts)
}

/// Creates the channel's `fetch_file` function.
///
/// Returns `Ok(None)` for URLs that do not belong to Slack so they pass through to the model
/// provider unchanged, and fetches Slack file URLs with the bot token.
///
/// `base_url_override` is a test-only seam (mirrors `adam-channel-linear`'s
/// `LinearInboundImagesOptions::base_url_override`): once a URL has passed the real
/// [`is_slack_file_url`] check — `https://files.slack.com/...` or
/// `https://*.enterprise.slack.com/files/...` — the *outbound* request's scheme+authority is
/// rewritten to this base (path and query are preserved) before the GET fires. This lets tests
/// point the actual HTTP call at a plain-HTTP `wiremock` server while the security-relevant
/// origin check still runs against the real Slack hostname. Production callers pass `None`.
///
/// `file_base_url` is production configuration (`SlackTransportOptions.apiBaseUrl`/
/// `fileBaseUrl`, resolved by the caller): a second way for a URL to authorize a bot-token
/// download, alongside the hard-coded Slack hosts (`isConfiguredSlackFileUrl`, ORed with
/// [`is_slack_file_url`]). eve threads a caller-supplied `fetch` confined to that base's origin so
/// a stand-in transport never receives traffic for another host; adam has one `client` for every
/// download regardless of which check matched, so there is nothing to confine — `file_base_url`
/// only widens which URLs are authorized, never which transport serves them.
pub fn create_slack_fetch_file(
    bot_token: Option<SlackBotToken>,
    client: reqwest::Client,
    env: SharedEnv,
    base_url_override: Option<String>,
    file_base_url: Option<String>,
) -> impl Fn(
    String,
    Option<FetchFileContext>,
) -> crate::BoxFuture<'static, Result<Option<FetchFileResult>, BoxError>>
+ Send
+ Sync
+ 'static {
    create_slack_fetch_file_with_policy(
        bot_token,
        client,
        env,
        base_url_override,
        file_base_url,
        UploadPolicy::Config(adam_channel::upload_policy::default_upload_policy()),
    )
}

/// Builds the resolver with the same policy used at channel ingestion.
pub fn create_slack_fetch_file_with_policy(
    bot_token: Option<SlackBotToken>,
    client: reqwest::Client,
    env: SharedEnv,
    base_url_override: Option<String>,
    file_base_url: Option<String>,
    policy: UploadPolicy,
) -> impl Fn(
    String,
    Option<FetchFileContext>,
) -> crate::BoxFuture<'static, Result<Option<FetchFileResult>, BoxError>>
+ Send
+ Sync
+ 'static {
    move |url: String, context: Option<FetchFileContext>| {
        let policy = policy.clone();
        let bot_token = bot_token.clone();
        let client = client.clone();
        let env = env.clone();
        let base_url_override = base_url_override.clone();
        let file_base_url = file_base_url.clone();
        Box::pin(async move {
            if !is_slack_file_url(&url)
                && !is_configured_slack_file_url(file_base_url.as_deref(), &url)
            {
                return Ok(None);
            }
            let max_bytes = match &policy {
                UploadPolicy::Config(config) if !is_uploads_disabled(&policy) => config.max_bytes,
                _ => {
                    return Err(slack_attachment_error(
                        "Slack file uploads are disabled.".into(),
                    ));
                }
            };
            let installation_team_id = context
                .as_ref()
                .and_then(|context| context.state.get("installationTeamId"))
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            let token = resolve_slack_bot_token(
                bot_token.as_ref(),
                &crate::api::SlackBotTokenContext::new(installation_team_id),
                &env,
            )
            .await?;
            let request_url = match base_url_override.as_deref() {
                Some(base) => rewrite_slack_file_origin(&url, base)?,
                None => url,
            };
            let response = client
                .get(&request_url)
                .header("authorization", format!("Bearer {token}"))
                .send()
                .await?;
            if !response.status().is_success() {
                return Err(slack_attachment_error(format!(
                    "Slack file fetch returned HTTP {}.",
                    response.status().as_u16()
                )));
            }
            let media_type = response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let normalized_media_type = media_type
                .as_deref()
                .and_then(|value| value.split(';').next())
                .map(|value| value.trim().to_lowercase());
            if normalized_media_type.as_deref() == Some("text/html") {
                return Err(slack_attachment_error(
                    "Slack returned an HTML sign-in page instead of file bytes. The bot token may be missing the files:read scope. Add the scope, reinstall the Slack app, and retry.".to_string(),
                ));
            }
            let bytes = read_slack_file_bytes(response, max_bytes).await?;
            Ok(Some(FetchFileResult {
                bytes,
                media_type,
                filename: None,
            }))
        })
    }
}

async fn read_slack_file_bytes(
    mut response: reqwest::Response,
    max_bytes: u64,
) -> Result<Bytes, BoxError> {
    let too_large = || {
        slack_attachment_error(format!(
            "Slack file exceeds the upload limit of {max_bytes} bytes."
        ))
    };
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes)
    {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() as u64 > max_bytes.saturating_sub(bytes.len() as u64) {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes.into())
}

/// `isSlackFileUrl(url)`.
pub fn is_slack_file_url(url: &str) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    if parsed.scheme() != "https" {
        return false;
    }
    let Some(host) = parsed.host_str() else {
        return false;
    };
    if host == "files.slack.com" {
        return true;
    }
    (host == "enterprise.slack.com" || host.ends_with(".enterprise.slack.com"))
        && parsed.path().starts_with("/files/")
}

/// `isConfiguredSlackFileUrl`: true when a configured file base (`SlackTransportOptions`'s
/// `fileBaseUrl`, falling back to `apiBaseUrl`) serves `url`, authorizing a bot-token download the
/// same way a real Slack host does. The match is at a path boundary, so an `apiBaseUrl` of
/// `https://slack.com/api/` authorizes downloads under that path alone — it does not widen
/// authorization to every `https://slack.com/...` URL, nor (regardless of whether the configured
/// base carries a trailing slash, which eve's `slackBaseHref` normalizes but adam does not) to an
/// unrelated sibling path that merely shares the base as a string prefix, such as `.../tenant-42`
/// authorizing `.../tenant-42-other/secret.png`. `None` (no file base configured) never matches.
pub fn is_configured_slack_file_url(file_base_url: Option<&str>, url: &str) -> bool {
    let Some(base) = file_base_url else {
        return false;
    };
    let base = base.strip_suffix('/').unwrap_or(base);
    match url.strip_prefix(base) {
        Some(rest) => rest.is_empty() || rest.starts_with('/'),
        None => false,
    }
}

/// Rewrites `url`'s scheme+authority to `base`, preserving path and query. Used only by
/// [`create_slack_fetch_file`]'s `base_url_override` test seam; `url` has already passed
/// [`is_slack_file_url`] by the time this runs, so the security-relevant origin check is never
/// bypassed — only the destination of the already-authorized request changes.
fn rewrite_slack_file_origin(url: &str, base: &str) -> Result<String, BoxError> {
    let original = Url::parse(url)?;
    let mut rewritten = Url::parse(base)?;
    rewritten.set_path(original.path());
    rewritten.set_query(original.query());
    Ok(rewritten.to_string())
}

/// A model-safe `resolver-threw` failure tagged with the `slack` adapter kind.
fn slack_attachment_error(message: String) -> BoxError {
    Box::new(EveAttachmentError::resolver_threw(Some("slack"), message))
}
