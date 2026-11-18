//! `adam-channel-linq`: the first-class eve channel for Linq-powered iMessage and SMS
//! conversations (`public/channels/linq/linqChannel.ts`), a thin wrapper around
//! [`adam_channel_chat::chat_channel`] configured with the [`adam_chat_adapter_linq`] adapter.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_channel::compiled_channel::Channel;
use adam_channel::http::ChannelRequest;
use adam_channel::{SessionAuthContext, TurnPolicy};
use adam_channel_auth::{AuthFn, VerifyVercelOidcOptions, vercel_oidc};
use adam_channel_chat::channel::{ChatSdkChannelConfig, chat_channel};
use adam_channel_chat::message_to_user_content::message_to_user_content;
use adam_chat_adapter::chat::{Chat, Concurrency};
use adam_chat_adapter::message::Message;
use adam_chat_adapter::thread::Thread;
use adam_chat_adapter::{ChatAdapter, memory_state::MemoryState};
use adam_chat_adapter_linq::adapter::{
    LinqAdapterConfig, LinqCredentialProvider, create_linq_adapter,
};
use adam_chat_adapter_linq::client::LinqCredentials;
use adam_chat_adapter_linq::verify::{LinqWebhookVerifier, StandardWebhookVerifier};
use adam_protocol::UserContent;
use async_trait::async_trait;
use regex::Regex;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Context passed to [`LinqChannelConfig::on_message`].
pub struct LinqInboundMessageContext {
    pub thread: Thread,
}

/// Result of [`LinqChannelConfig::on_message`]. `None` drops the message.
pub struct LinqInboundResult {
    pub auth: Option<SessionAuthContext>,
    pub context: Vec<String>,
    pub title: Option<String>,
}

type OnMessageFuture = Pin<Box<dyn Future<Output = Option<LinqInboundResult>> + Send>>;
/// `(ctx, message) -> Option<LinqInboundResult>`.
pub type LinqOnMessage =
    Arc<dyn Fn(LinqInboundMessageContext, Message) -> OnMessageFuture + Send + Sync>;

/// A direct value or a lazy resolver for a Linq credential.
#[derive(Clone)]
pub enum LinqCredentialValue {
    Static(String),
    Resolver(Arc<dyn Fn() -> Pin<Box<dyn Future<Output = String> + Send>> + Send + Sync>),
}

impl LinqCredentialValue {
    async fn resolve(&self) -> String {
        match self {
            LinqCredentialValue::Static(value) => value.clone(),
            LinqCredentialValue::Resolver(resolver) => resolver().await,
        }
    }
}

impl From<&str> for LinqCredentialValue {
    fn from(value: &str) -> Self {
        LinqCredentialValue::Static(value.to_string())
    }
}
impl From<String> for LinqCredentialValue {
    fn from(value: String) -> Self {
        LinqCredentialValue::Static(value)
    }
}

/// Linq credentials for outbound API calls and inbound webhook verification.
#[derive(Default)]
pub struct LinqChannelCredentials {
    pub api_key: Option<LinqCredentialValue>,
    pub signing_secret: Option<LinqCredentialValue>,
    /// A trusted verifier for webhooks forwarded by a provider such as Vercel Connect. Takes
    /// precedence over `signing_secret`.
    pub webhook_verifier: Option<Arc<dyn LinqWebhookVerifier>>,
}

/// Configuration for [`linq_channel`].
#[derive(Default)]
pub struct LinqChannelConfig {
    pub base_url: Option<String>,
    pub credentials: Option<LinqChannelCredentials>,
    pub on_message: Option<LinqOnMessage>,
    pub route: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    pub user_name: Option<String>,
}

/// `defaultLinqAuth(message)`.
pub fn default_linq_auth(message: &Message) -> SessionAuthContext {
    let mut attributes = BTreeMap::new();
    if !message.author.user_name.is_empty() {
        attributes.insert(
            "user_name".to_string(),
            adam_protocol::AuthAttributeValue::One(message.author.user_name.clone()),
        );
    }
    SessionAuthContext {
        attributes,
        authenticator: "linq-message".to_string(),
        issuer: Some("linq".to_string()),
        principal_id: format!("linq:{}", message.author.user_id),
        principal_type: if message.author.is_bot.is_true() {
            "service".to_string()
        } else {
            "user".to_string()
        },
        subject: Some(message.author.user_id.clone()),
    }
}

/// The default inbound webhook verifier when neither a signing secret nor an explicit verifier
/// is configured (`vercelOidc()` in `linqChannel.ts`'s `normalizeCredentials`): a trusted-
/// forwarder check for webhooks relayed by Vercel Connect, backed by `adam-channel-auth`'s
/// bearer-JWT Vercel OIDC verifier. Only the current environment's runtime may forward.
struct VercelOidcWebhookVerifier {
    auth: AuthFn,
}

impl VercelOidcWebhookVerifier {
    fn new() -> Self {
        Self {
            auth: vercel_oidc(VerifyVercelOidcOptions::default()),
        }
    }
}

#[async_trait]
impl LinqWebhookVerifier for VercelOidcWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, crate::BoxError> {
        match self.auth.call(request.clone()).await {
            Ok(session_auth) => {
                Ok(session_auth.is_some_and(|auth| auth.principal_type == "runtime"))
            }
            Err(error) => Err(Box::new(error) as crate::BoxError),
        }
    }
}

/// Turns the configured credentials into a [`LinqCredentialProvider`] and picks a webhook
/// verifier (eve `normalizeCredentials`). Like eve, nothing is resolved at construction: the
/// provider re-resolves the API key and signing secret on every outbound call, and the HMAC
/// verifier resolves the signing secret on every inbound request, so rotating values work and
/// the channel can be built synchronously.
fn normalize_credentials(
    credentials: Option<LinqChannelCredentials>,
) -> (Option<LinqCredentialProvider>, Arc<dyn LinqWebhookVerifier>) {
    let Some(credentials) = credentials else {
        return (None, Arc::new(VercelOidcWebhookVerifier::new()));
    };
    let LinqChannelCredentials {
        api_key,
        signing_secret,
        webhook_verifier,
    } = credentials;

    let provider: Option<LinqCredentialProvider> = api_key.map(|api_key| {
        let signing_secret = signing_secret.clone();
        Arc::new(move || {
            let api_key = api_key.clone();
            let signing_secret = signing_secret.clone();
            Box::pin(async move {
                let signing_secret = match signing_secret {
                    Some(value) => Some(value.resolve().await),
                    None => None,
                };
                Ok(LinqCredentials {
                    api_key: api_key.resolve().await,
                    signing_secret,
                })
            })
                as Pin<Box<dyn Future<Output = Result<LinqCredentials, crate::BoxError>> + Send>>
        }) as LinqCredentialProvider
    });

    let verifier: Arc<dyn LinqWebhookVerifier> = match webhook_verifier {
        Some(verifier) => verifier,
        None => match signing_secret {
            Some(signing_secret) => Arc::new(LazyStandardWebhookVerifier { signing_secret }),
            None => {
                // eve's default here is `vercelOidc()`, a trusted-forwarder verifier for
                // webhooks relayed by Vercel Connect.
                Arc::new(VercelOidcWebhookVerifier::new())
            }
        },
    };

    (provider, verifier)
}

/// [`StandardWebhookVerifier`] over a signing secret resolved per request.
struct LazyStandardWebhookVerifier {
    signing_secret: LinqCredentialValue,
}

#[async_trait]
impl LinqWebhookVerifier for LazyStandardWebhookVerifier {
    async fn verify(
        &self,
        request: &adam_channel::http::ChannelRequest,
    ) -> Result<bool, adam_chat_adapter_linq::BoxError> {
        StandardWebhookVerifier {
            signing_secret: self.signing_secret.resolve().await,
        }
        .verify(request)
        .await
    }
}

/// Creates an eve channel for Linq-powered iMessage and SMS conversations.
pub fn linq_channel(config: LinqChannelConfig) -> Channel {
    let (credentials, webhook_verifier) = normalize_credentials(config.credentials);
    let adapter = create_linq_adapter(LinqAdapterConfig {
        credentials,
        webhook_verifier: Some(webhook_verifier),
        base_url: config.base_url,
    });

    let route = config
        .route
        .clone()
        .unwrap_or_else(|| "/eve/v1/linq".to_string());
    let mut chat_config = ChatSdkChannelConfig::new(
        config.user_name.unwrap_or_else(|| "eve".to_string()),
        Arc::new(MemoryState::new()),
    );
    chat_config
        .adapters
        .insert("linq".to_string(), adapter as Arc<dyn ChatAdapter>);
    chat_config.routes.insert("linq".to_string(), route);
    chat_config.streaming = Some(false);
    chat_config.turn_policy = config.turn_policy;
    chat_config.concurrency = Concurrency::Concurrent;

    let bridge = Arc::new(chat_channel(chat_config));
    let on_message: LinqOnMessage = config.on_message.unwrap_or_else(default_on_message);

    register_handlers(&bridge, on_message);

    bridge.channel.clone()
}

/// The default inbound hook: dispatch every message with [`default_linq_auth`].
fn default_on_message() -> LinqOnMessage {
    Arc::new(|_ctx, message: Message| {
        Box::pin(async move {
            Some(LinqInboundResult {
                auth: Some(default_linq_auth(&message)),
                context: Vec::new(),
                title: None,
            })
        })
    })
}

/// Routes every direct message and every unsubscribed group message to [`dispatch_message`]
/// (eve's `bridge.bot.onDirectMessage` / `onNewMessage(/[\s\S]*/)` registrations).
fn register_handlers(
    bridge: &Arc<adam_channel_chat::channel::ChatSdkChannelBridge>,
    on_message: LinqOnMessage,
) {
    let bridge_for_dm = bridge.clone();
    let on_message_dm = on_message.clone();
    bridge.bot.on_direct_message(move |thread, message| {
        let bridge = bridge_for_dm.clone();
        let on_message = on_message_dm.clone();
        async move { dispatch_message(&bridge.bot, &bridge, &on_message, thread, message).await }
    });

    let match_all = Regex::new(r"[\s\S]*").expect("static pattern");
    let bridge_for_new = bridge.clone();
    let on_message_new = on_message.clone();
    bridge.bot.on_new_message(match_all, move |thread, message| {
        let bridge = bridge_for_new.clone();
        let on_message = on_message_new.clone();
        async move { dispatch_message(&bridge.bot, &bridge, &on_message, thread, message).await }
    });
}

async fn dispatch_message(
    _bot: &Chat,
    bridge: &adam_channel_chat::channel::ChatSdkChannelBridge,
    on_message: &LinqOnMessage,
    thread: Thread,
    message: Message,
) -> Result<(), crate::BoxError> {
    let ctx = LinqInboundMessageContext {
        thread: thread.clone(),
    };
    let Some(result) = on_message(ctx, message.clone()).await else {
        return Ok(());
    };
    let content = message_to_user_content(&message);
    let (_, quoted) = tokio::join!(mark_read_best_effort(&thread, &message), async {
        if is_blank(&content) {
            None
        } else {
            linq_quoted_message(thread.adapter.as_ref(), &message).await
        }
    });
    if is_blank(&content) {
        return Ok(());
    }
    let mut context = result.context;
    if let Some(quoted) = quoted {
        context.push(adam_channel_chat::format_reply_context(
            &quoted,
            &message.text,
        ));
    }
    bridge
        .send(
            content,
            adam_channel_chat::channel::ChatSdkSendOptions {
                idempotency_key: None,
                task_delivery_policy: None,
                auth: result.auth,
                callback: None,
                context: Some(context),
                mode: None,
                thread: thread.to_json(),
                title: result.title,
                turn_policy: None,
            },
        )
        .await?;
    Ok(())
}

/// A failed, unsupported or slow lookup still tells the model which message was replied to.
pub async fn linq_quoted_message(
    adapter: &dyn ChatAdapter,
    message: &Message,
) -> Option<adam_channel_chat::QuotedMessage> {
    let id = message.raw["reply_to"]["message_id"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 512 && !id.chars().any(char::is_control))?;
    let target =
        adam_channel_chat::fetch_message_best_effort(adapter, &message.thread_id, id).await;
    Some(adam_channel_chat::QuotedMessage {
        id: id.into(),
        text: target.as_ref().map(|m| m.text.clone()),
        from_agent: target.map(|m| m.author.is_me),
    })
}

fn is_blank(content: &UserContent) -> bool {
    match content {
        UserContent::Text(text) => text.trim().is_empty(),
        UserContent::Parts(parts) => parts.is_empty(),
    }
}

async fn mark_read_best_effort(thread: &Thread, message: &Message) {
    // A read receipt should never prevent the user's message from reaching eve.
    let _ = thread.adapter.mark_read(&thread.id, &message.id).await;
}

#[cfg(test)]
mod channel_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use adam_chat_adapter::message::Author;

    fn message_from(user_id: &str, user_name: Option<&str>, is_bot: bool) -> Message {
        Message {
            author: Author {
                user_id: user_id.to_string(),
                user_name: user_name.unwrap_or_default().to_string(),
                full_name: String::new(),
                email: None,
                is_bot: adam_chat_adapter::message::IsBot::Known(is_bot),
                is_me: false,
                is_system: None,
            },
            text: "hello".into(),
            ..Default::default()
        }
    }

    #[test]
    fn default_linq_auth_maps_the_message_author() {
        let auth = default_linq_auth(&message_from("user", Some("user"), false));
        assert_eq!(auth.authenticator, "linq-message");
        assert_eq!(auth.issuer.as_deref(), Some("linq"));
        assert_eq!(auth.principal_id, "linq:user");
        assert_eq!(auth.principal_type, "user");
        assert_eq!(auth.subject.as_deref(), Some("user"));
        assert_eq!(
            auth.attributes.get("user_name"),
            Some(&adam_protocol::AuthAttributeValue::One("user".to_string()))
        );
    }

    #[test]
    fn default_linq_auth_marks_bot_authors_as_a_service_principal() {
        let auth = default_linq_auth(&message_from("bot-1", None, true));
        assert_eq!(auth.principal_type, "service");
        assert!(auth.attributes.is_empty());
    }

    #[tokio::test]
    async fn normalize_credentials_prefers_an_explicit_webhook_verifier() {
        struct Marker;
        #[async_trait::async_trait]
        impl LinqWebhookVerifier for Marker {
            async fn verify(
                &self,
                _request: &adam_channel::http::ChannelRequest,
            ) -> Result<bool, adam_chat_adapter_linq::BoxError> {
                Ok(true)
            }
        }
        let (provider, verifier) = normalize_credentials(Some(LinqChannelCredentials {
            api_key: Some("key".into()),
            signing_secret: Some("secret".into()),
            webhook_verifier: Some(Arc::new(Marker)),
        }));
        assert!(provider.is_some());
        let request = adam_channel::http::ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
        );
        assert!(verifier.verify(&request).await.unwrap());
    }

    #[tokio::test]
    async fn normalize_credentials_resolves_the_api_key_lazily() {
        struct AlwaysTrue;
        #[async_trait::async_trait]
        impl LinqWebhookVerifier for AlwaysTrue {
            async fn verify(
                &self,
                _request: &adam_channel::http::ChannelRequest,
            ) -> Result<bool, adam_chat_adapter_linq::BoxError> {
                Ok(true)
            }
        }
        let (provider, _verifier) = normalize_credentials(Some(LinqChannelCredentials {
            api_key: Some("rotating-token".into()),
            signing_secret: None,
            webhook_verifier: Some(Arc::new(AlwaysTrue)),
        }));
        let provider = provider.expect("api key configured");
        let credentials = provider().await.unwrap();
        assert_eq!(credentials.api_key, "rotating-token");
    }

    #[tokio::test]
    async fn normalize_credentials_defaults_to_vercel_oidc_when_unconfigured() {
        // eve: `normalizeCredentials` sets `config.webhookVerifier = vercelOidc()` when neither
        // `webhookVerifier` nor `signingSecret` is given (`linqChannel.ts`).
        let (provider, verifier) = normalize_credentials(Some(LinqChannelCredentials {
            api_key: None,
            signing_secret: None,
            webhook_verifier: None,
        }));
        assert!(provider.is_none());
        let unsigned_request = adam_channel::http::ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
        );
        assert!(!verifier.verify(&unsigned_request).await.unwrap());
    }

    #[tokio::test]
    async fn normalize_credentials_defaults_to_vercel_oidc_when_credentials_are_absent() {
        let (provider, verifier) = normalize_credentials(None);
        assert!(provider.is_none());
        let unsigned_request = adam_channel::http::ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
        );
        assert!(!verifier.verify(&unsigned_request).await.unwrap());
    }

    #[test]
    fn is_blank_treats_whitespace_text_and_empty_parts_as_blank() {
        assert!(is_blank(&UserContent::Text("   \n".into())));
        assert!(is_blank(&UserContent::Parts(vec![])));
        assert!(!is_blank(&UserContent::Text("hi".into())));
    }
}
