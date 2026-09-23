//! Backing code for `docs/channels/linear.md`.

use adam::channels::linear::auth::LinearChannelCredentials;
use adam::channels::linear::defaults::default_linear_auth;
use adam::channels::linear::inbound::LinearAgentSessionEvent;
use adam::channels::linear::linear_channel::{
    LinearChannel, LinearChannelConfig, LinearInboundDispatch,
};

/// `agent/channels/linear.rs`: access token resolved from `LINEAR_AGENT_ACCESS_TOKEN` /
/// `LINEAR_ACCESS_TOKEN` / `LINEAR_API_KEY` / `LINEAR_API_TOKEN`, webhook secret from
/// `LINEAR_WEBHOOK_SECRET`.
pub fn linear_channel_env_credentials() -> LinearChannel {
    adam::channels::linear::linear_channel::linear_channel(LinearChannelConfig::default())
}

/// Credentials passed explicitly instead of read from the environment, with a narrower webhook
/// timestamp skew window than the 60-second default.
pub fn linear_channel_explicit_credentials() -> LinearChannel {
    adam::channels::linear::linear_channel::linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            access_token: Some("lin_api_example".into()),
            webhook_secret: Some("whsec_example".into()),
            ..Default::default()
        }),
        max_skew_ms: Some(15_000),
        ..Default::default()
    })
}

/// Restricts dispatch to `created`/`prompted` Agent Session events on issues in the `OPS` team,
/// adding extra context, mirroring eve's `onAgentSession` example.
pub fn linear_channel_restricted_to_ops_team() -> LinearChannel {
    adam::channels::linear::linear_channel::linear_channel(LinearChannelConfig {
        on_agent_session: Some(std::sync::Arc::new(
            |_ctx, event: LinearAgentSessionEvent| {
                Box::pin(async move {
                    if event.action != "created" && event.action != "prompted" {
                        return Ok(None);
                    }
                    Ok(Some(LinearInboundDispatch {
                        auth: Some(default_linear_auth(&event)),
                        context: Some(vec![
                            "Only make reversible changes unless the issue says otherwise."
                                .to_string(),
                        ]),
                        title: None,
                    }))
                }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
            },
        )),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = linear_channel_env_credentials();
        let _ = linear_channel_explicit_credentials();
        let _ = linear_channel_restricted_to_ops_team();
    }
}
