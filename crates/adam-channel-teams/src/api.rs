//! Minimal Microsoft Teams Bot Framework Connector REST wrapper (`public/channels/teams/api.ts`).
//!
//! The native Teams channel talks directly to the Bot Framework Activity protocol instead of
//! exposing a BotBuilder- or Teams-SDK-shaped surface.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Mutex;

use crate::BoxError;

/// Async resolver for a Teams secret (app id, app password, or tenant id).
pub type TeamsSecretResolver =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send>> + Send + Sync>;

/// Microsoft application id / password / tenant id, materialized directly or from an async
/// secret provider.
#[derive(Clone)]
pub enum TeamsSecret {
    Value(String),
    Resolver(TeamsSecretResolver),
}

impl TeamsSecret {
    pub fn resolver<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        TeamsSecret::Resolver(Arc::new(move || Box::pin(f())))
    }

    async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            TeamsSecret::Value(value) => Ok(value.clone()),
            TeamsSecret::Resolver(resolver) => resolver().await,
        }
    }
}

impl From<&str> for TeamsSecret {
    fn from(value: &str) -> Self {
        TeamsSecret::Value(value.to_string())
    }
}
impl From<String> for TeamsSecret {
    fn from(value: String) -> Self {
        TeamsSecret::Value(value)
    }
}

/// Microsoft application id, materialized directly or from an async secret provider.
pub type TeamsAppId = TeamsSecret;
/// Microsoft application password, materialized directly or from an async secret provider.
pub type TeamsAppPassword = TeamsSecret;
/// Microsoft tenant id, materialized directly or from an async secret provider.
pub type TeamsTenantId = TeamsSecret;

/// Result shape accepted from a caller-owned Bot Connector token provider.
#[derive(Clone, Debug)]
pub enum TeamsAccessTokenResult {
    Token(String),
    WithExpiry {
        access_token: String,
        /// Epoch milliseconds, mirroring `Date.getTime()` / a bare millisecond number in eve.
        expires_at: Option<i64>,
    },
}

impl TeamsAccessTokenResult {
    fn access_token(&self) -> &str {
        match self {
            TeamsAccessTokenResult::Token(token) => token,
            TeamsAccessTokenResult::WithExpiry { access_token, .. } => access_token,
        }
    }
}

/// Caller-owned Bot Connector token provider.
pub type TeamsTokenProviderFn = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Result<TeamsAccessTokenResult, BoxError>> + Send>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct TeamsTokenProvider(pub TeamsTokenProviderFn);

impl TeamsTokenProvider {
    pub fn new<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<TeamsAccessTokenResult, BoxError>> + Send + 'static,
    {
        Self(Arc::new(move || Box::pin(f())))
    }
}

/// Credentials used by the native Teams channel.
#[derive(Clone, Default)]
pub struct TeamsCredentials {
    pub app_id: Option<TeamsAppId>,
    pub app_password: Option<TeamsAppPassword>,
    pub tenant_id: Option<TeamsTenantId>,
    pub token_provider: Option<TeamsTokenProvider>,
}

/// Shared Teams API options.
#[derive(Clone, Default)]
pub struct TeamsApiOptions {
    pub credentials: Option<TeamsCredentials>,
    /// Microsoft OAuth host for the client-credentials token flow. Defaults to
    /// `https://login.microsoftonline.com`. Ignored when `credentials.token_provider` is set.
    pub login_base_url: Option<String>,
}

/// Raw Teams Connector API response body.
#[derive(Clone, Debug)]
pub struct TeamsApiResponse {
    pub status: u16,
    pub ok: bool,
    pub body: Value,
}

/// Minimal ResourceResponse object returned by Teams write operations.
#[derive(Clone, Debug, Default)]
pub struct TeamsPostedActivity {
    /// Teams/Bot Framework activity id, when one was returned.
    pub id: String,
    /// Connector's raw JSON response.
    pub raw: Value,
}

/// Bot Framework channel account shape surfaced by the native Teams channel.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamsChannelAccount {
    #[serde(
        rename = "aadObjectId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub aad_object_id: Option<String>,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

/// Bot Framework mention entity shape used by Teams messages.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamsMention {
    pub mentioned: TeamsChannelAccount,
    pub text: String,
    #[serde(rename = "type")]
    pub kind: TeamsMentionKind,
}

/// Fixed `"mention"` discriminator for [`TeamsMention`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TeamsMentionKind {
    #[default]
    Mention,
}

/// Bot Framework/Teams attachment shape supported by adam-owned APIs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TeamsAttachment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<JsonObject>,
    #[serde(rename = "contentType")]
    pub content_type: String,
    #[serde(
        rename = "contentUrl",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub content_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// JSON body supported by Teams message endpoints used by adam.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TeamsMessageBody {
    /// Opt in to Teams AI-generated-content labeling. Consumed before Connector serialization.
    #[serde(rename = "aiGenerated", default, skip_serializing)]
    pub ai_generated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachments: Option<Vec<TeamsAttachment>>,
    #[serde(
        rename = "channelData",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub channel_data: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entities: Option<Vec<crate::TeamsMessageEntity>>,
    #[serde(rename = "inputHint", default, skip_serializing_if = "Option::is_none")]
    pub input_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speak: Option<String>,
    #[serde(
        rename = "suggestedActions",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub suggested_actions: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(
        rename = "textFormat",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub text_format: Option<String>,
}

/// `type` discriminator for [`TeamsOutboundActivity`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TeamsOutboundActivityType {
    Message,
    Typing,
}

/// Outbound Bot Framework activity body sent through the Connector API. `type: "message"`
/// carries the message fields; `type: "typing"` is a content-free typing indicator sent as-is,
/// without normalization or channelData merging.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TeamsOutboundActivity {
    #[serde(flatten)]
    pub body: TeamsMessageBody,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<TeamsChannelAccount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<TeamsChannelAccount>,
    #[serde(rename = "replyToId", default, skip_serializing_if = "Option::is_none")]
    pub reply_to_id: Option<String>,
    #[serde(rename = "type")]
    pub activity_type: TeamsOutboundActivityType,
}

/// Message posted through `TeamsHandle` / `TeamsThread`: a plain string, a message body, or the
/// content-free typing indicator (`string | TeamsMessageBody | TeamsOutboundActivity` in eve,
/// narrowed to the shapes actually posted).
#[derive(Clone, Debug)]
pub enum TeamsPostInput {
    Text(String),
    Body(TeamsMessageBody),
    Typing,
}

impl From<&str> for TeamsPostInput {
    fn from(value: &str) -> Self {
        TeamsPostInput::Text(value.to_string())
    }
}
impl From<String> for TeamsPostInput {
    fn from(value: String) -> Self {
        TeamsPostInput::Text(value)
    }
}
impl From<TeamsMessageBody> for TeamsPostInput {
    fn from(value: TeamsMessageBody) -> Self {
        TeamsPostInput::Body(value)
    }
}

/// Maximum character length for a single outbound Teams activity before
/// `split_teams_message_text` chunks it (80 KiB).
pub const TEAMS_MESSAGE_TEXT_MAX_LENGTH: usize = 80 * 1024;

const DEFAULT_LOGIN_BASE_URL: &str = "https://login.microsoftonline.com";
const BOT_FRAMEWORK_TENANT: &str = "botframework.com";
const BOT_FRAMEWORK_SCOPE: &str = "https://api.botframework.com/.default";

static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    let builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(format!("adam/{}", env!("CARGO_PKG_VERSION")));
    #[cfg(test)]
    let builder = builder.add_root_certificate(crate::test_support::connector_certificate());
    builder.build().expect("reqwest client")
});

static ACCESS_TOKEN_CACHE: LazyLock<Mutex<HashMap<String, (String, i64)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

const ENCODE_URI_COMPONENT_SET: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');

/// `encodeURIComponent`-equivalent percent encoding.
pub(crate) fn encode_uri_component(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, ENCODE_URI_COMPONENT_SET).to_string()
}

fn trim_trailing_slash(value: &str) -> &str {
    value.trim_end_matches('/')
}

/// Builds the channel-local continuation token for one Teams conversation/thread.
pub fn teams_continuation_token(
    conversation_id: &str,
    reply_to_activity_id: Option<&str>,
    tenant_id: Option<&str>,
) -> String {
    let address = normalize_teams_continuation_address(conversation_id, reply_to_activity_id);
    [
        tenant_id.unwrap_or("_"),
        address.conversation_id.as_str(),
        address.reply_to_activity_id.as_deref().unwrap_or(""),
    ]
    .iter()
    .map(|component| encode_uri_component(component))
    .collect::<Vec<_>>()
    .join(":")
}

/// Normalized Teams continuation address.
pub struct TeamsContinuationAddress {
    pub conversation_id: String,
    pub reply_to_activity_id: Option<String>,
}

/// Normalizes the thread suffix that Teams inconsistently includes in channel conversation ids.
pub fn normalize_teams_continuation_address(
    conversation_id: &str,
    reply_to_activity_id: Option<&str>,
) -> TeamsContinuationAddress {
    const MARKER: &str = ";messageid=";
    let Some(marker_index) = conversation_id.rfind(MARKER) else {
        return TeamsContinuationAddress {
            conversation_id: conversation_id.to_string(),
            reply_to_activity_id: reply_to_activity_id.map(str::to_string),
        };
    };
    let base_id = conversation_id[..marker_index].to_string();
    let thread_root = &conversation_id[marker_index + MARKER.len()..];
    let reply_to_activity_id = if !thread_root.is_empty() {
        Some(thread_root.to_string())
    } else {
        reply_to_activity_id.map(str::to_string)
    };
    TeamsContinuationAddress {
        conversation_id: base_id,
        reply_to_activity_id,
    }
}

/// Resolves a Teams app id, falling back to `MICROSOFT_APP_ID` then `TEAMS_APP_ID`.
pub async fn resolve_teams_app_id(app_id: Option<&TeamsAppId>) -> Result<String, BoxError> {
    let source = match app_id {
        Some(value) => value.clone(),
        None => std::env::var("MICROSOFT_APP_ID")
            .or_else(|_| std::env::var("TEAMS_APP_ID"))
            .map(TeamsSecret::Value)
            .map_err(|_| "MICROSOFT_APP_ID or TEAMS_APP_ID is required.")?,
    };
    source.resolve().await
}

/// Resolves a Teams app password, falling back to `MICROSOFT_APP_PASSWORD` then
/// `TEAMS_APP_PASSWORD`.
pub async fn resolve_teams_app_password(
    app_password: Option<&TeamsAppPassword>,
) -> Result<String, BoxError> {
    let source = match app_password {
        Some(value) => value.clone(),
        None => std::env::var("MICROSOFT_APP_PASSWORD")
            .or_else(|_| std::env::var("TEAMS_APP_PASSWORD"))
            .map(TeamsSecret::Value)
            .map_err(|_| "MICROSOFT_APP_PASSWORD or TEAMS_APP_PASSWORD is required.")?,
    };
    source.resolve().await
}

/// Resolves a Teams tenant id, falling back to `MICROSOFT_TENANT_ID` then `TEAMS_TENANT_ID`.
pub async fn resolve_teams_tenant_id(
    tenant_id: Option<&TeamsTenantId>,
) -> Result<Option<String>, BoxError> {
    let source = match tenant_id {
        Some(value) => value.clone(),
        None => match std::env::var("MICROSOFT_TENANT_ID")
            .or_else(|_| std::env::var("TEAMS_TENANT_ID"))
        {
            Ok(value) => TeamsSecret::Value(value),
            Err(_) => return Ok(None),
        },
    };
    Ok(Some(source.resolve().await?))
}

/// Resolves a Bot Connector access token, using a custom provider or client credentials.
pub async fn resolve_teams_access_token(options: &TeamsApiOptions) -> Result<String, BoxError> {
    let credentials = options.credentials.as_ref();
    if let Some(provider) = credentials.and_then(|c| c.token_provider.as_ref()) {
        let result = (provider.0)().await?;
        return Ok(result.access_token().to_string());
    }

    let app_id = resolve_teams_app_id(credentials.and_then(|c| c.app_id.as_ref())).await?;
    let app_password =
        resolve_teams_app_password(credentials.and_then(|c| c.app_password.as_ref())).await?;
    let tenant_id = resolve_teams_tenant_id(credentials.and_then(|c| c.tenant_id.as_ref())).await?;
    let login_base_url = trim_trailing_slash(
        options
            .login_base_url
            .as_deref()
            .unwrap_or(DEFAULT_LOGIN_BASE_URL),
    )
    .to_string();
    let cache_key = format!(
        "{login_base_url}:{}:{app_id}",
        tenant_id.as_deref().unwrap_or(BOT_FRAMEWORK_TENANT)
    );
    let now = now_millis();
    if let Some((token, expires_at)) = ACCESS_TOKEN_CACHE.lock().unwrap().get(&cache_key).cloned()
        && expires_at - 60_000 > now
    {
        return Ok(token);
    }

    let token_url = format!(
        "{login_base_url}/{}/oauth2/v2.0/token",
        encode_uri_component(tenant_id.as_deref().unwrap_or(BOT_FRAMEWORK_TENANT))
    );
    let form = [
        ("client_id", app_id.as_str()),
        ("client_secret", app_password.as_str()),
        ("grant_type", "client_credentials"),
        ("scope", BOT_FRAMEWORK_SCOPE),
    ];
    let response = HTTP_CLIENT.post(&token_url).form(&form).send().await?;
    let status = response.status();
    let body = parse_response_body(response).await?;
    if !status.is_success() {
        return Err(format!("Teams access-token request failed with HTTP {status}.").into());
    }
    let access_token = body
        .get("access_token")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if access_token.is_empty() {
        return Err("Teams access-token response did not include access_token.".into());
    }
    let expires_in_seconds = body
        .get("expires_in")
        .and_then(Value::as_i64)
        .unwrap_or(3600);
    let expires_at = now + expires_in_seconds * 1000;
    ACCESS_TOKEN_CACHE
        .lock()
        .unwrap()
        .insert(cache_key, (access_token.clone(), expires_at));
    Ok(access_token)
}

async fn parse_response_body(response: reqwest::Response) -> Result<Value, BoxError> {
    let text = response.text().await?;
    if text.is_empty() {
        return Ok(Value::Null);
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

fn validate_connector_service_url(service_url: &str) -> Result<(), BoxError> {
    let destination = url::Url::parse(service_url).ok();
    if destination.is_none_or(|url| {
        url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
    }) {
        return Err("Teams Connector service URL must be an absolute HTTPS URL without credentials, query, or fragment.".into());
    }
    Ok(())
}

/// Low-level Bot Framework Connector API call.
pub async fn call_teams_connector_api(
    service_url: &str,
    path: &str,
    method: http::Method,
    body: Option<&Value>,
    api: &TeamsApiOptions,
) -> Result<TeamsApiResponse, BoxError> {
    validate_connector_service_url(service_url)?;
    let url = format!("{}{path}", trim_trailing_slash(service_url));
    // Validate the assembled destination too: the raw helper accepts a caller-owned path.
    validate_connector_service_url(&url)?;
    let token = resolve_teams_access_token(api)
        .await
        .map_err(|_| "Teams Connector access-token resolution failed.")?;
    let mut request = HTTP_CLIENT
        .request(method, &url)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json; charset=utf-8");
    if let Some(body) = body {
        request = request.body(serde_json::to_vec(body)?);
    }
    let response = request
        .send()
        .await
        .map_err(|_| "Teams Connector request failed.")?;
    let status = response.status();
    if status.is_redirection() {
        return Err("Teams Connector redirects are not allowed.".into());
    }
    let body = parse_response_body(response)
        .await
        .map_err(|_| "Teams Connector response could not be read.")?;
    Ok(TeamsApiResponse {
        status: status.as_u16(),
        ok: status.is_success(),
        body,
    })
}

fn to_posted_activity(body: &Value) -> TeamsPostedActivity {
    TeamsPostedActivity {
        id: body
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        raw: body.clone(),
    }
}

fn activity_wire_value(activity: &TeamsOutboundActivity) -> Result<Value, serde_json::Error> {
    let body = match activity.activity_type {
        TeamsOutboundActivityType::Message => {
            normalize_teams_post_input(activity.body.clone().into())
        }
        TeamsOutboundActivityType::Typing => activity.body.clone(),
    };
    serde_json::to_value(TeamsOutboundActivity {
        body,
        ..activity.clone()
    })
}

/// Sends a non-reply activity to one Teams conversation.
pub async fn send_teams_activity(
    service_url: &str,
    conversation_id: &str,
    body: &TeamsOutboundActivity,
    api: &TeamsApiOptions,
) -> Result<TeamsPostedActivity, BoxError> {
    let path = format!(
        "/v3/conversations/{}/activities",
        encode_uri_component(conversation_id)
    );
    let response = call_teams_connector_api(
        service_url,
        &path,
        http::Method::POST,
        Some(&activity_wire_value(body)?),
        api,
    )
    .await?;
    if !response.ok {
        return Err(format!("Teams send activity failed with HTTP {}.", response.status).into());
    }
    Ok(to_posted_activity(&response.body))
}

/// Sends a reply activity to one Teams conversation activity.
pub async fn reply_to_teams_activity(
    service_url: &str,
    conversation_id: &str,
    activity_id: &str,
    body: &TeamsOutboundActivity,
    api: &TeamsApiOptions,
) -> Result<TeamsPostedActivity, BoxError> {
    let path = format!(
        "/v3/conversations/{}/activities/{}",
        encode_uri_component(conversation_id),
        encode_uri_component(activity_id)
    );
    let response = call_teams_connector_api(
        service_url,
        &path,
        http::Method::POST,
        Some(&activity_wire_value(body)?),
        api,
    )
    .await?;
    if !response.ok {
        return Err(format!("Teams reply activity failed with HTTP {}.", response.status).into());
    }
    Ok(to_posted_activity(&response.body))
}

/// Updates an existing Teams bot activity.
pub async fn update_teams_activity(
    service_url: &str,
    conversation_id: &str,
    activity_id: &str,
    body: &TeamsOutboundActivity,
    api: &TeamsApiOptions,
) -> Result<TeamsPostedActivity, BoxError> {
    let path = format!(
        "/v3/conversations/{}/activities/{}",
        encode_uri_component(conversation_id),
        encode_uri_component(activity_id)
    );
    let response = call_teams_connector_api(
        service_url,
        &path,
        http::Method::PUT,
        Some(&activity_wire_value(body)?),
        api,
    )
    .await?;
    if !response.ok {
        return Err(format!(
            "Teams update activity failed with HTTP {}.",
            response.status
        )
        .into());
    }
    Ok(to_posted_activity(&response.body))
}

/// Triggers Teams' typing indicator for one conversation.
pub async fn trigger_teams_typing_indicator(
    service_url: &str,
    conversation_id: &str,
    api: &TeamsApiOptions,
) -> Result<(), BoxError> {
    let path = format!(
        "/v3/conversations/{}/activities",
        encode_uri_component(conversation_id)
    );
    let response = call_teams_connector_api(
        service_url,
        &path,
        http::Method::POST,
        Some(&serde_json::json!({ "type": "typing" })),
        api,
    )
    .await?;
    if !response.ok {
        return Err(format!(
            "Teams typing indicator failed with HTTP {}.",
            response.status
        )
        .into());
    }
    Ok(())
}

fn last_index_of(haystack: &[char], needle: &[char], at_most: usize) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    let limit = at_most.min(haystack.len() - needle.len());
    for start in (0..=limit).rev() {
        if haystack[start..start + needle.len()] == *needle {
            return Some(start);
        }
    }
    None
}

fn pick_teams_text_cut(rest: &[char]) -> usize {
    for needle in [['\n', '\n'].as_slice(), ['\n'].as_slice(), [' '].as_slice()] {
        if let Some(cut) = last_index_of(rest, needle, TEAMS_MESSAGE_TEXT_MAX_LENGTH)
            && cut > 0
        {
            return cut;
        }
    }
    TEAMS_MESSAGE_TEXT_MAX_LENGTH
}

/// Splits `content` into chunks no longer than [`TEAMS_MESSAGE_TEXT_MAX_LENGTH`] (measured in
/// `char`s), breaking on paragraph, then line, then word boundaries before a hard cut. Returns a
/// single-element vector when `content` already fits.
pub fn split_teams_message_text(content: &str) -> Vec<String> {
    if content.chars().count() <= TEAMS_MESSAGE_TEXT_MAX_LENGTH {
        return vec![content.to_string()];
    }

    let mut chunks = Vec::new();
    let mut rest: Vec<char> = content.chars().collect();
    while rest.len() > TEAMS_MESSAGE_TEXT_MAX_LENGTH {
        let cut = pick_teams_text_cut(&rest);
        let piece: String = rest[..cut]
            .iter()
            .collect::<String>()
            .trim_end()
            .to_string();
        chunks.push(piece);
        let remainder: String = rest[cut..].iter().collect();
        rest = remainder.trim_start().chars().collect();
    }
    chunks.push(rest.into_iter().collect());
    chunks
}

/// Normalizes a string or message body into a Teams message activity body.
pub fn normalize_teams_post_input(message: TeamsPostInput) -> TeamsMessageBody {
    let mut body = match message {
        TeamsPostInput::Text(text) => TeamsMessageBody {
            text: Some(text),
            text_format: Some("markdown".to_string()),
            ..Default::default()
        },
        TeamsPostInput::Body(body) => body,
        TeamsPostInput::Typing => TeamsMessageBody::default(),
    };
    if body.ai_generated.take() == Some(true) {
        let entities = body.entities.get_or_insert_with(Vec::new);
        if !entities
            .iter()
            .any(|entity| matches!(entity, crate::TeamsMessageEntity::AiGenerated(_)))
        {
            entities.push(crate::TeamsMessageEntity::AiGenerated(
                crate::TeamsAiGeneratedEntity,
            ));
        }
    }
    body
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::ConnectorServer;
    use pretty_assertions::assert_eq;
    use wiremock::matchers::{body_string_contains, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn builds_url_encoded_continuation_tokens() {
        assert_eq!(
            teams_continuation_token("19:abc@thread.skype", Some("A:1"), Some("T 1")),
            "T%201:19%3Aabc%40thread.skype:A%3A1"
        );
    }

    #[test]
    fn normalizes_channel_thread_suffixes_before_building_continuation_tokens() {
        let address = normalize_teams_continuation_address(
            "19:abc@thread.tacv2;messageid=THREAD_ROOT",
            Some("VOLATILE_ACTIVITY"),
        );
        assert_eq!(address.conversation_id, "19:abc@thread.tacv2");
        assert_eq!(address.reply_to_activity_id.as_deref(), Some("THREAD_ROOT"));

        assert_eq!(
            teams_continuation_token(
                "19:abc@thread.tacv2;messageid=THREAD_ROOT",
                None,
                Some("TENANT")
            ),
            "TENANT:19%3Aabc%40thread.tacv2:THREAD_ROOT"
        );
    }

    #[tokio::test]
    async fn requests_and_caches_bot_connector_access_tokens() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botframework.com/oauth2/v2.0/token"))
            .and(body_string_contains("client_id=APP"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                serde_json::json!({ "access_token": "token-1", "expires_in": 3600 }),
            ))
            .expect(1)
            .mount(&server)
            .await;

        let options = TeamsApiOptions {
            credentials: Some(TeamsCredentials {
                app_id: Some(TeamsSecret::Value("APP".into())),
                app_password: Some(TeamsSecret::Value("secret".into())),
                ..Default::default()
            }),
            login_base_url: Some(server.uri()),
        };
        assert_eq!(
            resolve_teams_access_token(&options).await.unwrap(),
            "token-1"
        );
        assert_eq!(
            resolve_teams_access_token(&options).await.unwrap(),
            "token-1"
        );
    }

    #[tokio::test]
    async fn calls_connector_endpoints_with_bearer_auth() {
        let server = ConnectorServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v3/conversations/CONV/activities"))
            .and(header("authorization", "Bearer connector-token"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": "ACTIVITY_1" })),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v3/conversations/CONV/activities/ROOT"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": "ACTIVITY_1" })),
            )
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/v3/conversations/CONV/activities/ACTIVITY_1"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": "ACTIVITY_1" })),
            )
            .mount(&server)
            .await;

        let api = TeamsApiOptions {
            credentials: Some(TeamsCredentials {
                token_provider: Some(TeamsTokenProvider::new(|| async {
                    Ok(TeamsAccessTokenResult::Token("connector-token".into()))
                })),
                ..Default::default()
            }),
            ..Default::default()
        };
        let service_url = server.uri();

        let msg = |text: &str| TeamsOutboundActivity {
            body: TeamsMessageBody {
                text: Some(text.to_string()),
                ..Default::default()
            },
            conversation: None,
            from: None,
            recipient: None,
            reply_to_id: None,
            activity_type: TeamsOutboundActivityType::Message,
        };

        send_teams_activity(&service_url, "CONV", &msg("hello"), &api)
            .await
            .unwrap();
        reply_to_teams_activity(&service_url, "CONV", "ROOT", &msg("reply"), &api)
            .await
            .unwrap();
        update_teams_activity(&service_url, "CONV", "ACTIVITY_1", &msg("updated"), &api)
            .await
            .unwrap();
        trigger_teams_typing_indicator(&service_url, "CONV", &api)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn reports_connector_update_failures_without_response_contents() {
        let server = ConnectorServer::start().await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": { "code": "BadArgument", "message": "connector-token https://private-destination.invalid" }
            })))
            .mount(&server)
            .await;
        let api = TeamsApiOptions {
            credentials: Some(TeamsCredentials {
                token_provider: Some(TeamsTokenProvider::new(|| async {
                    Ok(TeamsAccessTokenResult::Token("connector-token".into()))
                })),
                ..Default::default()
            }),
            ..Default::default()
        };
        let body = TeamsOutboundActivity {
            body: TeamsMessageBody {
                text: Some("updated".to_string()),
                ..Default::default()
            },
            conversation: None,
            from: None,
            recipient: None,
            reply_to_id: None,
            activity_type: TeamsOutboundActivityType::Message,
        };
        let error = update_teams_activity(&server.uri(), "CONV", "ACTIVITY_1", &body, &api)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Teams update activity failed with HTTP 400")
        );
        assert_eq!(
            error.to_string(),
            "Teams update activity failed with HTTP 400."
        );
    }

    /// Ports "exposes a raw Connector request helper" (`public/channels/teams/api.test.ts`).
    #[tokio::test]
    async fn exposes_a_raw_connector_request_helper() {
        let server = ConnectorServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v3/conversations/C/activities"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "ok": true })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let api = TeamsApiOptions {
            credentials: Some(TeamsCredentials {
                token_provider: Some(TeamsTokenProvider::new(|| async {
                    Ok(TeamsAccessTokenResult::Token("token".into()))
                })),
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = call_teams_connector_api(
            &server.uri(),
            "/v3/conversations/C/activities",
            http::Method::POST,
            Some(&serde_json::json!({ "type": "message", "text": "hello" })),
            &api,
        )
        .await
        .unwrap();
        assert!(response.ok);
        assert_eq!(response.body, serde_json::json!({ "ok": true }));
    }

    #[test]
    fn splits_long_text_under_the_conservative_teams_message_budget() {
        let message = format!("a{}\n\nlast", "x".repeat(90 * 1024));
        let chunks = split_teams_message_text(&message);
        assert!(chunks.len() > 1);
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.chars().count() <= TEAMS_MESSAGE_TEXT_MAX_LENGTH)
        );
        let joined: String = chunks.concat();
        let strip_ws = |s: &str| s.chars().filter(|c| !c.is_whitespace()).collect::<String>();
        assert_eq!(strip_ws(&joined), strip_ws(&message));
    }

    #[test]
    fn normalizes_plain_string_post_input_to_markdown() {
        let body = normalize_teams_post_input(TeamsPostInput::Text("hi".into()));
        assert_eq!(body.text.as_deref(), Some("hi"));
        assert_eq!(body.text_format.as_deref(), Some("markdown"));
    }
}
