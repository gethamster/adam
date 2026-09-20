//! The exact trusted deployment shared by every payload in a delivery
//! (`execution/session/accepted-deployment.ts`).

use adam_protocol::DeliverHookPayload;

/// Returns the accepted deployment id only when every payload agrees on one exact value.
pub fn read_accepted_deployment_id(delivery: &DeliverHookPayload) -> Option<String> {
    let entries = delivery.delivery_metadata.as_ref()?;
    let accepted = entries
        .first()?
        .metadata
        .accepted_deployment_id
        .as_deref()
        .filter(|id| !id.is_empty() && *id != "latest")?;
    entries
        .iter()
        .all(|entry| entry.metadata.accepted_deployment_id.as_deref() == Some(accepted))
        .then(|| accepted.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{ChannelDeliveryMetadata, ChannelDeliveryMetadataEntry};

    fn entry(accepted: Option<&str>, index: u64) -> ChannelDeliveryMetadataEntry {
        ChannelDeliveryMetadataEntry {
            metadata: ChannelDeliveryMetadata {
                accepted_deployment_id: accepted.map(str::to_string),
                channel_kind: "http".into(),
                channel_name: "eve".into(),
                delivery_id: format!("d{index}"),
                request_id: None,
                request_trace_context: None,
            },
            payload_index: index,
        }
    }

    #[test]
    fn requires_one_exact_shared_deployment() {
        let delivery = |entries: Vec<ChannelDeliveryMetadataEntry>| DeliverHookPayload {
            delivery_metadata: Some(entries),
            ..Default::default()
        };
        assert_eq!(
            read_accepted_deployment_id(&delivery(vec![entry(Some("build:1"), 0)])),
            Some("build:1".to_string())
        );
        assert_eq!(
            read_accepted_deployment_id(&delivery(vec![
                entry(Some("build:1"), 0),
                entry(Some("build:2"), 1)
            ])),
            None
        );
        assert_eq!(
            read_accepted_deployment_id(&delivery(vec![entry(Some("latest"), 0)])),
            None
        );
        assert_eq!(
            read_accepted_deployment_id(&delivery(vec![entry(None, 0)])),
            None
        );
        assert_eq!(
            read_accepted_deployment_id(&DeliverHookPayload::default()),
            None
        );
    }
}
