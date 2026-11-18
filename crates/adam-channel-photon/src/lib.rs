//! `adam-channel-photon`: the first-class eve channel for Photon-powered iMessage conversations
//! (`public/channels/photon/photonIMessageChannel.ts`), a thin wrapper around
//! [`adam_channel_chat::chat_channel`] configured with the [`adam_chat_adapter_imessage`]
//! adapter.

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
use adam_chat_adapter::chat::Concurrency;
use adam_chat_adapter::message::Message;
use adam_chat_adapter::thread::Thread;
use adam_chat_adapter::{ChatAdapter, memory_state::MemoryState};
/// The lazy project-credential provider [`PhotonIMessageChannelConfig::credentials`] takes.
pub use adam_chat_adapter_imessage::adapter::IMessageCredentialProvider;
use adam_chat_adapter_imessage::adapter::{IMessageAdapterConfig, create_imessage_adapter};
use adam_chat_adapter_imessage::verify::{IMessageWebhookVerifier, SpectrumWebhookVerifier};
use adam_protocol::UserContent;
use async_trait::async_trait;
use regex::Regex;
mod reply_context;
pub use reply_context::photon_quoted_message;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Context passed to [`PhotonIMessageChannelConfig::on_message`].
pub struct PhotonInboundMessageContext {
    pub thread: Thread,
}

/// Result of [`PhotonIMessageChannelConfig::on_message`]. `None` drops the message.
pub struct PhotonInboundResult {
    pub auth: Option<SessionAuthContext>,
    pub context: Vec<String>,
    pub title: Option<String>,
}

type OnMessageFuture = Pin<Box<dyn Future<Output = Option<PhotonInboundResult>> + Send>>;
pub type PhotonOnMessage =
    Arc<dyn Fn(PhotonInboundMessageContext, Message) -> OnMessageFuture + Send + Sync>;

/// Configuration for [`photon_imessage_channel`].
pub struct PhotonIMessageChannelConfig {
    /// Lazy Photon project credentials, such as a brokered `connectPhotonCredentials(...)`
    /// equivalent.
    pub credentials: IMessageCredentialProvider,
    pub on_message: Option<PhotonOnMessage>,
    pub route: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    pub user_name: Option<String>,
    /// Photon webhook signing secret. eve falls back to the `IMESSAGE_WEBHOOK_SECRET`
    /// environment variable when this is unset; adam does not read environment variables inside
    /// library crates (`clippy.toml`'s `disallowed-methods` bans `std::env::var` here), so the
    /// caller must read it and pass it in explicitly. A plain string converts with `.into()`; a
    /// resolver (for example `adam::channels::credential("photon")
    /// .secret("IMESSAGE_WEBHOOK_SECRET")`) is called on every inbound request, so a rotated
    /// secret applies without a restart.
    pub webhook_secret: Option<PhotonWebhookSecret>,
    /// Trusted webhook verifier. Takes precedence over `webhook_secret`.
    pub webhook_verifier: Option<Arc<dyn IMessageWebhookVerifier>>,
    pub base_url: Option<String>,
}

/// Photon's webhook signing secret: a literal string, or a resolver called on every inbound
/// request.
#[derive(Clone)]
pub enum PhotonWebhookSecret {
    /// A fixed secret.
    Static(String),
    /// A per-request resolver.
    Resolver(PhotonWebhookSecretResolver),
}

/// The resolver [`PhotonWebhookSecret::Resolver`] wraps.
pub type PhotonWebhookSecretResolver =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send>> + Send + Sync>;

impl PhotonWebhookSecret {
    /// Wraps an asynchronous resolver, called once per inbound request.
    pub fn resolver<F, Fut>(resolve: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        PhotonWebhookSecret::Resolver(Arc::new(move || Box::pin(resolve())))
    }

    /// The current secret.
    pub async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            PhotonWebhookSecret::Static(secret) => Ok(secret.clone()),
            PhotonWebhookSecret::Resolver(resolve) => resolve().await,
        }
    }
}

impl std::fmt::Debug for PhotonWebhookSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PhotonWebhookSecret::Static(_) => {
                f.write_str("PhotonWebhookSecret::Static(<redacted>)")
            }
            PhotonWebhookSecret::Resolver(_) => f.write_str("PhotonWebhookSecret::Resolver(..)"),
        }
    }
}

impl From<&str> for PhotonWebhookSecret {
    fn from(value: &str) -> Self {
        PhotonWebhookSecret::Static(value.to_string())
    }
}

impl From<String> for PhotonWebhookSecret {
    fn from(value: String) -> Self {
        PhotonWebhookSecret::Static(value)
    }
}

/// [`SpectrumWebhookVerifier`] over a webhook secret resolved per request. A secret that fails to
/// resolve rejects the request.
struct LazySpectrumWebhookVerifier {
    webhook_secret: PhotonWebhookSecret,
}

#[async_trait]
impl IMessageWebhookVerifier for LazySpectrumWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, crate::BoxError> {
        let webhook_secret = match &self.webhook_secret {
            PhotonWebhookSecret::Static(secret) => secret.clone(),
            PhotonWebhookSecret::Resolver(resolve) => resolve().await?,
        };
        SpectrumWebhookVerifier { webhook_secret }
            .verify(request)
            .await
    }
}

/// A credential provider over fixed Photon project credentials (eve's plain
/// `{ projectId, projectSecret }` credentials object).
pub fn photon_static_credentials(
    project_id: impl Into<String>,
    project_secret: impl Into<String>,
) -> IMessageCredentialProvider {
    let credentials = adam_chat_adapter_imessage::client::IMessageCredentials {
        project_id: project_id.into(),
        project_secret: project_secret.into(),
    };
    Arc::new(move || {
        let credentials = credentials.clone();
        Box::pin(async move { Ok(credentials) })
    })
}

/// A credential provider that resolves `(project_id, project_secret)` on each use, so rotated
/// project credentials apply without rebuilding the channel (eve's brokered
/// `connectPhotonCredentials(uid)`).
pub fn photon_lazy_credentials<F, Fut>(resolve: F) -> IMessageCredentialProvider
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(String, String), BoxError>> + Send + 'static,
{
    Arc::new(move || {
        let resolved = resolve();
        Box::pin(async move {
            let (project_id, project_secret) = resolved.await?;
            Ok(adam_chat_adapter_imessage::client::IMessageCredentials {
                project_id,
                project_secret,
            })
        })
    })
}

/// `defaultPhotonAuth(message)`.
pub fn default_photon_auth(message: &Message) -> SessionAuthContext {
    let mut attributes = BTreeMap::new();
    if !message.author.user_name.is_empty() {
        attributes.insert(
            "user_name".to_string(),
            adam_protocol::AuthAttributeValue::One(message.author.user_name.clone()),
        );
    }
    SessionAuthContext {
        attributes,
        authenticator: "photon-imessage".to_string(),
        issuer: Some("photon".to_string()),
        principal_id: format!("photon:{}", message.author.user_id),
        principal_type: if message.author.is_bot.is_true() {
            "service".to_string()
        } else {
            "user".to_string()
        },
        subject: Some(message.author.user_id.clone()),
    }
}

/// The default inbound webhook verifier when neither a webhook secret nor an explicit verifier
/// is configured (`vercelOidc()` in `photonIMessageChannel.ts`): a trusted-forwarder check for
/// webhooks relayed by Vercel Connect, backed by `adam-channel-auth`'s bearer-JWT Vercel OIDC
/// verifier. Only the current environment's runtime may forward.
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
impl IMessageWebhookVerifier for VercelOidcWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, crate::BoxError> {
        match self.auth.call(request.clone()).await {
            Ok(session_auth) => {
                Ok(session_auth.is_some_and(|auth| auth.principal_type == "runtime"))
            }
            Err(error) => Err(Box::new(error) as crate::BoxError),
        }
    }
}

fn resolve_verifier(
    webhook_verifier: Option<Arc<dyn IMessageWebhookVerifier>>,
    webhook_secret: Option<PhotonWebhookSecret>,
) -> Arc<dyn IMessageWebhookVerifier> {
    if let Some(verifier) = webhook_verifier {
        return verifier;
    }
    if let Some(webhook_secret) = webhook_secret {
        return Arc::new(LazySpectrumWebhookVerifier { webhook_secret });
    }
    // eve's default here is `vercelOidc()`, a trusted-forwarder verifier for webhooks relayed by
    // Vercel Connect. See `adam-channel-linq`'s matching `VercelOidcWebhookVerifier`.
    Arc::new(VercelOidcWebhookVerifier::new())
}

/// Creates an eve channel for Photon-powered iMessage.
pub fn photon_imessage_channel(config: PhotonIMessageChannelConfig) -> Channel {
    let verifier = resolve_verifier(config.webhook_verifier, config.webhook_secret);
    let adapter = create_imessage_adapter(IMessageAdapterConfig {
        credentials: config.credentials,
        webhook_verifier: Some(verifier),
        base_url: config.base_url,
        user_name: config.user_name.clone(),
    });

    let route = config
        .route
        .clone()
        .unwrap_or_else(|| "/eve/v1/photon".to_string());
    let mut chat_config = ChatSdkChannelConfig::new(
        config.user_name.unwrap_or_else(|| "eve".to_string()),
        Arc::new(MemoryState::new()),
    );
    chat_config
        .adapters
        .insert("imessage".to_string(), adapter as Arc<dyn ChatAdapter>);
    chat_config.routes.insert("imessage".to_string(), route);
    chat_config.streaming = Some(false);
    chat_config.turn_policy = config.turn_policy;
    chat_config.concurrency = Concurrency::Concurrent;

    let bridge = Arc::new(chat_channel(chat_config));
    let on_message: PhotonOnMessage = config.on_message.unwrap_or_else(default_on_message);

    register_handlers(&bridge, on_message);

    bridge.channel.clone()
}

/// The default inbound hook: dispatch every message with [`default_photon_auth`].
fn default_on_message() -> PhotonOnMessage {
    Arc::new(|_ctx, message: Message| {
        Box::pin(async move {
            Some(PhotonInboundResult {
                auth: Some(default_photon_auth(&message)),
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
    on_message: PhotonOnMessage,
) {
    let bridge_for_dm = bridge.clone();
    let on_message_dm = on_message.clone();
    bridge.bot.on_direct_message(move |thread, message| {
        let bridge = bridge_for_dm.clone();
        let on_message = on_message_dm.clone();
        async move { dispatch_message(&bridge, &on_message, thread, message).await }
    });

    let match_all = Regex::new(r"[\s\S]*").expect("static pattern");
    let bridge_for_new = bridge.clone();
    let on_message_new = on_message.clone();
    bridge
        .bot
        .on_new_message(match_all, move |thread, message| {
            let bridge = bridge_for_new.clone();
            let on_message = on_message_new.clone();
            async move { dispatch_message(&bridge, &on_message, thread, message).await }
        });
}

async fn dispatch_message(
    bridge: &adam_channel_chat::channel::ChatSdkChannelBridge,
    on_message: &PhotonOnMessage,
    thread: Thread,
    message: Message,
) -> Result<(), crate::BoxError> {
    let ctx = PhotonInboundMessageContext {
        thread: thread.clone(),
    };
    let Some(result) = on_message(ctx, message.clone()).await else {
        return Ok(());
    };
    mark_read_best_effort(&thread, &message).await;
    let Some(content) = photon_inbound_content(&message) else {
        return Ok(());
    };
    let mut context = result.context;
    if let Some(quoted) = photon_quoted_message(&message) {
        context.push(adam_channel_chat::format_reply_context(
            &quoted,
            &message.text,
        ));
    }
    bridge
        .send(
            content,
            adam_channel_chat::channel::ChatSdkSendOptions {
                idempotency_key: Some(message.id.clone()),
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

/// The model-visible content of an inbound Photon message, or `None` for a blank message
/// (`photon/inboundContent.ts` `photonInboundContent`). Attachments Photon delivers without a
/// URL cannot be fetched, so an attachment-only message without URLs is blank.
pub fn photon_inbound_content(message: &Message) -> Option<UserContent> {
    let content = message_to_user_content(message);
    (!is_blank(&content)).then_some(content)
}

fn is_blank(content: &UserContent) -> bool {
    match content {
        UserContent::Text(text) => text.trim().is_empty(),
        UserContent::Parts(parts) => parts.is_empty(),
    }
}

async fn mark_read_best_effort(thread: &Thread, message: &Message) {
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

    // Ported 1:1 from eve `photon/inboundContent.test.ts`.

    fn message(text: &str, attachments: Vec<adam_chat_adapter::message::Attachment>) -> Message {
        Message {
            attachments,
            text: text.into(),
            ..message_from("user", Some("user"), false)
        }
    }

    #[test]
    fn returns_plain_text() {
        assert_eq!(
            photon_inbound_content(&message("hello", Vec::new())),
            Some(UserContent::Text("hello".into()))
        );
    }

    #[test]
    fn quoted_reply_keeps_provider_preview_and_gateway_author_direction() {
        let mut reply = message("yes", Vec::new());
        reply.raw = serde_json::json!({"content":{"type":"reply","target":{"id":"earlier","contentPreview":"Meet at seven?","direction":"outbound"}}});
        let quote = photon_quoted_message(&reply).unwrap();
        assert_eq!(quote.id, "earlier");
        assert_eq!(quote.text.as_deref(), Some("Meet at seven?"));
        assert_eq!(quote.from_agent, Some(true));
        reply.raw = serde_json::json!({"content":{"type":"reply","target":{"id":"earlier","content":{"type":"group","items":[{"content":{"type":"text","text":"first"}},{"content":{"type":"reply","content":{"type":"text","text":"second"}}}]}}}});
        assert_eq!(
            photon_quoted_message(&reply).unwrap().text.as_deref(),
            Some("first\nsecond")
        );
    }

    #[test]
    fn drops_blank_messages() {
        assert_eq!(photon_inbound_content(&message("  \n", Vec::new())), None);
    }

    #[test]
    fn drops_attachment_only_messages_when_photon_provides_no_attachment_url() {
        let attachment: adam_chat_adapter::message::Attachment =
            serde_json::from_value(serde_json::json!({
                "mimeType": "image/jpeg",
                "name": "photo.jpg",
                "size": 10,
                "type": "image",
            }))
            .unwrap();
        assert_eq!(photon_inbound_content(&message("", vec![attachment])), None);
    }

    #[test]
    fn default_photon_auth_maps_the_message_author() {
        let auth = default_photon_auth(&message_from("user", Some("user"), false));
        assert_eq!(auth.authenticator, "photon-imessage");
        assert_eq!(auth.issuer.as_deref(), Some("photon"));
        assert_eq!(auth.principal_id, "photon:user");
        assert_eq!(auth.principal_type, "user");
    }

    #[test]
    fn default_photon_auth_marks_bot_authors_as_a_service_principal() {
        let auth = default_photon_auth(&message_from("bot-1", None, true));
        assert_eq!(auth.principal_type, "service");
    }

    #[tokio::test]
    async fn resolve_verifier_prefers_explicit_verifier_over_secret() {
        struct Marker;
        #[async_trait::async_trait]
        impl IMessageWebhookVerifier for Marker {
            async fn verify(
                &self,
                _request: &adam_channel::http::ChannelRequest,
            ) -> Result<bool, adam_chat_adapter_imessage::BoxError> {
                Ok(true)
            }
        }
        let verifier = resolve_verifier(Some(Arc::new(Marker)), Some("secret".into()));
        let unsigned_request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/photon").unwrap(),
        );
        assert!(verifier.verify(&unsigned_request).await.unwrap());
    }

    #[tokio::test]
    async fn resolve_verifier_defaults_to_vercel_oidc_when_unconfigured() {
        // eve: `photonIMessageChannel` passes `webhookVerifier: vercelOidc()` when neither
        // `webhookVerifier` nor a webhook secret is configured.
        let verifier = resolve_verifier(None, None);
        let unsigned_request = adam_channel::http::ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/photon").unwrap(),
        );
        assert!(!verifier.verify(&unsigned_request).await.unwrap());
    }

    /// adam-only: a resolver-backed webhook secret is read on every request, so a rotated
    /// secret applies without rebuilding the channel, and a resolver failure rejects.
    #[tokio::test]
    async fn resolves_a_lazy_webhook_secret_on_every_request() {
        use hmac::Mac;
        #[allow(clippy::disallowed_methods)]
        fn signed(secret: &str) -> ChannelRequest {
            let body = b"{}".to_vec();
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                .to_string();
            let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).unwrap();
            mac.update(b"v0:");
            mac.update(timestamp.as_bytes());
            mac.update(b":");
            mac.update(&body);
            ChannelRequest::new(
                http::Method::POST,
                url::Url::parse("https://example.com/eve/v1/photon").unwrap(),
            )
            .with_header("x-spectrum-timestamp", &timestamp)
            .with_header(
                adam_chat_adapter_imessage::verify::IMESSAGE_SIGNATURE_HEADER,
                &format!("v0={}", hex::encode(mac.finalize().into_bytes())),
            )
            .with_body(body)
        }

        let current = Arc::new(std::sync::Mutex::new(Some("first".to_string())));
        let source = current.clone();
        let verifier = resolve_verifier(
            None,
            Some(PhotonWebhookSecret::resolver(move || {
                let value = source.lock().unwrap().clone();
                async move { value.ok_or_else(|| BoxError::from("unset")) }
            })),
        );
        assert!(verifier.verify(&signed("first")).await.unwrap());
        *current.lock().unwrap() = Some("rotated".to_string());
        assert!(!verifier.verify(&signed("first")).await.unwrap());
        assert!(verifier.verify(&signed("rotated")).await.unwrap());
        *current.lock().unwrap() = None;
        assert!(verifier.verify(&signed("rotated")).await.is_err());

        let literal = resolve_verifier(None, Some("whsec".into()));
        assert!(literal.verify(&signed("whsec")).await.unwrap());
    }

    #[test]
    fn is_blank_treats_whitespace_text_and_empty_parts_as_blank() {
        assert!(is_blank(&UserContent::Text("   \n".into())));
        assert!(is_blank(&UserContent::Parts(vec![])));
        assert!(!is_blank(&UserContent::Text("hi".into())));
    }
}
