//! Telegram inbound-webhook verification (eve `telegram/verify.ts`).
//!
//! When you configure a webhook with `secret_token`, Telegram includes that exact value in the
//! `X-Telegram-Bot-Api-Secret-Token` header on every webhook request. The native channel
//! verifies the header directly (constant-time compare) or delegates to a caller-supplied
//! verifier for forwarded webhooks.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_channel::http::ChannelRequest;
use subtle::ConstantTimeEq;

use crate::BoxError;

/// An async secret provider: `() -> Future<Output = Result<String, BoxError>>`.
type AsyncSecretProvider =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send>> + Send + Sync>;

/// Secret token you set on Telegram's `setWebhook` call: a static string, or an async provider
/// (`TelegramWebhookSecretToken = string | (() => string | Promise<string>)`).
#[derive(Clone)]
pub enum TelegramWebhookSecretToken {
    Static(String),
    Provider(AsyncSecretProvider),
}

impl std::fmt::Debug for TelegramWebhookSecretToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TelegramWebhookSecretToken::Static(_) => {
                f.write_str("TelegramWebhookSecretToken::Static(..)")
            }
            TelegramWebhookSecretToken::Provider(_) => {
                f.write_str("TelegramWebhookSecretToken::Provider(..)")
            }
        }
    }
}

impl From<String> for TelegramWebhookSecretToken {
    fn from(value: String) -> Self {
        TelegramWebhookSecretToken::Static(value)
    }
}
impl From<&str> for TelegramWebhookSecretToken {
    fn from(value: &str) -> Self {
        TelegramWebhookSecretToken::Static(value.to_string())
    }
}

impl TelegramWebhookSecretToken {
    /// Wraps an async provider function (the `() => string | Promise<string>` arm).
    pub fn provider<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        TelegramWebhookSecretToken::Provider(Arc::new(move || Box::pin(f())))
    }

    async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            TelegramWebhookSecretToken::Static(value) => Ok(value.clone()),
            TelegramWebhookSecretToken::Provider(provider) => provider().await,
        }
    }
}

/// Outcome of a [`TelegramWebhookVerifier`]: mirrors the TS `unknown | Promise<unknown>` return
/// value, whose truthiness selects how the channel handles the request. A falsy return rejects
/// the request; a string accepts it and substitutes that string as the verified body; any other
/// truthy value accepts it and keeps the original body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TelegramWebhookVerifierOutcome {
    Reject,
    AcceptWithBody(String),
    Accept,
}

/// Caller-supplied inbound webhook verifier. Use it instead of Telegram's secret-token header
/// when an integration authenticates forwarded webhooks before they reach the channel.
pub type TelegramWebhookVerifier = Arc<
    dyn Fn(
            ChannelRequest,
            String,
        )
            -> Pin<Box<dyn Future<Output = Result<TelegramWebhookVerifierOutcome, BoxError>> + Send>>
        + Send
        + Sync,
>;

/// Options for [`verify_telegram_request`].
#[derive(Clone)]
pub struct TelegramVerifyOptions {
    pub secret_token: Option<TelegramWebhookSecretToken>,
    pub webhook_verifier: Option<TelegramWebhookVerifier>,
}

/// Reads `TELEGRAM_WEBHOOK_SECRET_TOKEN` from the process environment. This is the only place in
/// this crate allowed to call `std::env::var` directly (`clippy.toml` disallows it elsewhere); it
/// exists solely to reproduce eve's `resolveTelegramWebhookSecretToken` fallback.
#[allow(clippy::disallowed_methods)]
fn webhook_secret_token_env_fallback() -> Option<String> {
    std::env::var("TELEGRAM_WEBHOOK_SECRET_TOKEN").ok()
}

/// Resolves a Telegram webhook secret token, falling back to `TELEGRAM_WEBHOOK_SECRET_TOKEN`.
pub async fn resolve_telegram_webhook_secret_token(
    secret_token: Option<&TelegramWebhookSecretToken>,
) -> Result<String, BoxError> {
    match secret_token {
        Some(token) => token.resolve().await,
        None => webhook_secret_token_env_fallback()
            .ok_or_else(|| "TELEGRAM_WEBHOOK_SECRET_TOKEN is required.".into()),
    }
}

/// Verifies an inbound Telegram webhook and returns its raw body.
///
/// Errors when no secret/verifier is configured, the secret header is missing, or the
/// supplied verifier/header rejects.
pub async fn verify_telegram_request(
    request: &ChannelRequest,
    options: &TelegramVerifyOptions,
) -> Result<String, BoxError> {
    let body = request
        .text()
        .map_err(|error| format!("inbound Telegram body is not valid UTF-8: {error}"))?
        .to_string();

    if let Some(verifier) = &options.webhook_verifier {
        let outcome = verifier(request.clone(), body.clone()).await?;
        return match outcome {
            TelegramWebhookVerifierOutcome::Reject => {
                Err("telegramChannel: inbound webhook verifier rejected the request.".into())
            }
            TelegramWebhookVerifierOutcome::AcceptWithBody(replacement) => Ok(replacement),
            TelegramWebhookVerifierOutcome::Accept => Ok(body),
        };
    }

    let secret_token = resolve_telegram_webhook_secret_token(options.secret_token.as_ref()).await?;
    let header = request
        .header("x-telegram-bot-api-secret-token")
        .unwrap_or("");
    if header.is_empty() {
        return Err(
            "telegramChannel: inbound request missing Telegram secret-token header.".into(),
        );
    }
    if !constant_time_compare(&secret_token, header) {
        return Err("telegramChannel: inbound request secret-token mismatch.".into());
    }
    Ok(body)
}

/// Constant-time string compare (`timingSafeEqual` in eve). Equal-length check first (Telegram
/// secret tokens are not secret-length-sensitive; the length check mirrors eve exactly), then a
/// constant-time byte compare — never a short-circuiting `==`.
fn constant_time_compare(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;
    use url::Url;

    fn request(body: &str, secret_header: Option<&str>) -> ChannelRequest {
        let mut request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/telegram").unwrap(),
        )
        .with_body(body.as_bytes().to_vec());
        if let Some(header) = secret_header {
            request = request.with_header("x-telegram-bot-api-secret-token", header);
        }
        request
    }

    #[tokio::test]
    async fn returns_the_raw_body_when_the_secret_token_header_matches() {
        let body = r#"{"update_id":1}"#;
        let req = request(body, Some("secret"));
        let result = verify_telegram_request(
            &req,
            &TelegramVerifyOptions {
                secret_token: Some("secret".into()),
                webhook_verifier: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result, body);
    }

    #[tokio::test]
    async fn rejects_when_the_secret_token_header_is_missing_or_different() {
        let missing = request("{}", None);
        let error = verify_telegram_request(
            &missing,
            &TelegramVerifyOptions {
                secret_token: Some("secret".into()),
                webhook_verifier: None,
            },
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("missing Telegram secret-token header")
        );

        let mismatch = request("{}", Some("wrong"));
        let error = verify_telegram_request(
            &mismatch,
            &TelegramVerifyOptions {
                secret_token: Some("secret".into()),
                webhook_verifier: None,
            },
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("secret-token mismatch"));
    }

    #[tokio::test]
    async fn delegates_to_a_custom_verifier_and_can_substitute_the_body() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let verifier: TelegramWebhookVerifier = Arc::new(move |_req, _body| {
            calls_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async {
                Ok(TelegramWebhookVerifierOutcome::AcceptWithBody(
                    r#"{"ok":true}"#.to_string(),
                ))
            })
        });
        let req = request("{}", None);
        let result = verify_telegram_request(
            &req,
            &TelegramVerifyOptions {
                secret_token: Some("wrong".into()),
                webhook_verifier: Some(verifier),
            },
        )
        .await
        .unwrap();
        assert_eq!(result, r#"{"ok":true}"#);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn rejects_when_the_custom_verifier_returns_a_falsy_value() {
        let verifier: TelegramWebhookVerifier =
            Arc::new(|_req, _body| Box::pin(async { Ok(TelegramWebhookVerifierOutcome::Reject) }));
        let req = request("{}", None);
        let error = verify_telegram_request(
            &req,
            &TelegramVerifyOptions {
                secret_token: None,
                webhook_verifier: Some(verifier),
            },
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("verifier rejected"));
    }

    #[test]
    fn constant_time_compare_matches_and_rejects() {
        assert!(constant_time_compare("secret", "secret"));
        assert!(!constant_time_compare("secret", "wrong!"));
        assert!(!constant_time_compare("secret", "shorter"));
    }
}
