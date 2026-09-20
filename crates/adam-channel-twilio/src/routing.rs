//! `routing.ts`: route path derivation, inbound verification, and action-URL rendering.

use std::sync::Arc;

use adam_channel::http::ChannelRequest;
use tracing::warn;
use url::Url;

use crate::BoxError;
use crate::BoxFuture;
use crate::twilio_channel::TwilioChannelConfig;
use crate::verify::{TwilioVerifiedRequest, TwilioVerifyOptions, verify_twilio_request};

/// The three routes a Twilio channel mounts below its base route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TwilioRoutes {
    pub messages: String,
    pub transcription: String,
    pub voice: String,
}

/// Public base URL used to render absolute voice `<Gather action>` URLs: a literal string, or a
/// resolver run against the inbound request.
#[derive(Clone)]
pub enum TwilioPublicBaseUrl {
    Literal(String),
    Resolver(
        Arc<dyn Fn(&ChannelRequest) -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>,
    ),
}

impl std::fmt::Debug for TwilioPublicBaseUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TwilioPublicBaseUrl::Literal(url) => f.debug_tuple("Literal").field(url).finish(),
            TwilioPublicBaseUrl::Resolver(_) => f.write_str("Resolver(..)"),
        }
    }
}

impl From<&str> for TwilioPublicBaseUrl {
    fn from(value: &str) -> Self {
        TwilioPublicBaseUrl::Literal(value.to_string())
    }
}
impl From<String> for TwilioPublicBaseUrl {
    fn from(value: String) -> Self {
        TwilioPublicBaseUrl::Literal(value)
    }
}

/// Mounts `/messages`, `/voice`, and `/voice/transcription` below `base_route`.
pub fn build_twilio_routes(base_route: &str) -> TwilioRoutes {
    let base = base_route.strip_suffix('/').unwrap_or(base_route);
    TwilioRoutes {
        messages: format!("{base}/messages"),
        transcription: format!("{base}/voice/transcription"),
        voice: format!("{base}/voice"),
    }
}

/// Verifies an inbound Twilio webhook against the channel's configured credentials and webhook
/// URL. Verification failures are logged and reported as `None` rather than propagated, so route
/// handlers can uniformly answer `401 unauthorized`.
pub async fn verify_twilio_inbound(
    request: &ChannelRequest,
    config: &TwilioChannelConfig,
) -> Option<TwilioVerifiedRequest> {
    let options = TwilioVerifyOptions {
        auth_token: config
            .credentials
            .as_ref()
            .and_then(|credentials| credentials.auth_token.clone()),
        webhook_url: config.webhook_url.clone(),
    };
    match verify_twilio_request(request, &options).await {
        Ok(verified) => Some(verified),
        Err(error) => {
            warn!(%error, "twilio inbound verification failed");
            None
        }
    }
}

/// Builds an absolute `<Gather action>` URL for `route`, preferring `config.publicBaseUrl` (for
/// proxy/tunnel deployments) and otherwise rewriting the inbound request's own URL.
pub async fn build_twilio_action_url(
    request: &ChannelRequest,
    config: &TwilioChannelConfig,
    route: &str,
) -> Result<String, BoxError> {
    let base = match &config.public_base_url {
        Some(TwilioPublicBaseUrl::Literal(base)) => Some(base.clone()),
        Some(TwilioPublicBaseUrl::Resolver(resolver)) => Some(resolver(request).await?),
        None => None,
    };
    if let Some(base) = base {
        let base_url = ensure_trailing_slash(&base);
        let joined = Url::parse(&base_url)?.join(route)?;
        return Ok(joined.to_string());
    }

    let mut url = request.url.clone();
    url.set_path(route);
    url.set_query(None);
    Ok(url.to_string())
}

fn ensure_trailing_slash(value: &str) -> String {
    if value.ends_with('/') {
        value.to_string()
    } else {
        format!("{value}/")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;

    #[test]
    fn builds_routes_below_the_base_route_trimming_trailing_slash() {
        let routes = build_twilio_routes("/twilio/");
        assert_eq!(routes.messages, "/twilio/messages");
        assert_eq!(routes.voice, "/twilio/voice");
        assert_eq!(routes.transcription, "/twilio/voice/transcription");

        let routes = build_twilio_routes("/eve/v1/twilio");
        assert_eq!(routes.messages, "/eve/v1/twilio/messages");
    }

    #[tokio::test]
    async fn builds_action_url_from_public_base_url() {
        let config = TwilioChannelConfig {
            public_base_url: Some("https://public.example.com".into()),
            ..TwilioChannelConfig::new("*")
        };
        let request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://internal.local/eve/v1/twilio/voice").unwrap(),
        );
        let url = build_twilio_action_url(&request, &config, "/eve/v1/twilio/voice/transcription")
            .await
            .unwrap();
        assert_eq!(
            url,
            "https://public.example.com/eve/v1/twilio/voice/transcription"
        );
    }

    #[tokio::test]
    async fn builds_action_url_from_the_inbound_request_when_no_public_base_url() {
        let config = TwilioChannelConfig::new("*");
        let request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/twilio/voice?x=1").unwrap(),
        );
        let url = build_twilio_action_url(&request, &config, "/eve/v1/twilio/voice/transcription")
            .await
            .unwrap();
        assert_eq!(url, "https://example.com/eve/v1/twilio/voice/transcription");
    }
}
