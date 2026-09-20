//! Delivery identity minting (`channel/delivery-metadata.ts`).

use adam_protocol::{ChannelDeliveryMetadata, SessionTraceContext};

/// The channel-provided half of a delivery identity.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChannelDeliverySource {
    pub accepted_deployment_id: Option<String>,
    pub channel_kind: String,
    pub channel_name: String,
    pub request_id: Option<String>,
    pub request_trace_context: Option<SessionTraceContext>,
}

/// Mints the opaque identity for one inbound channel operation (`createChannelDeliveryMetadata`).
pub fn create_channel_delivery_metadata(source: &ChannelDeliverySource) -> ChannelDeliveryMetadata {
    ChannelDeliveryMetadata {
        accepted_deployment_id: source.accepted_deployment_id.clone(),
        channel_kind: source.channel_kind.clone(),
        channel_name: source.channel_name.clone(),
        delivery_id: uuid::Uuid::new_v4().to_string(),
        request_id: source.request_id.clone(),
        request_trace_context: source.request_trace_context.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mints_a_fresh_delivery_id_each_time() {
        let source = ChannelDeliverySource {
            channel_kind: "http".into(),
            channel_name: "eve".into(),
            ..Default::default()
        };
        let a = create_channel_delivery_metadata(&source);
        let b = create_channel_delivery_metadata(&source);
        assert_ne!(a.delivery_id, b.delivery_id);
        assert_eq!(a.channel_name, "eve");
        assert_eq!(a.accepted_deployment_id, None);
    }
}
