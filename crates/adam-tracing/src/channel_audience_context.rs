//! The originating channel's audience, carried on the active OTel context
//! (`tracing/channel-audience-context.ts`).

use adam_protocol::ChannelAudience;
use opentelemetry::Context;

#[derive(Clone, Copy)]
struct ContextChannelAudience(ChannelAudience);

pub fn channel_audience_from_context(context: &Context) -> ChannelAudience {
    context
        .get::<ContextChannelAudience>()
        .map(|value| value.0)
        .unwrap_or(ChannelAudience::Unknown)
}

pub fn with_channel_audience(context: Context, audience: ChannelAudience) -> Context {
    context.with_value(ContextChannelAudience(audience))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_unknown() {
        assert_eq!(
            channel_audience_from_context(&Context::new()),
            ChannelAudience::Unknown
        );
    }

    #[test]
    fn round_trips_an_explicit_audience() {
        let cx = with_channel_audience(Context::new(), ChannelAudience::Public);
        assert_eq!(channel_audience_from_context(&cx), ChannelAudience::Public);
    }
}
