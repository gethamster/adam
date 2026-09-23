//! Decoding one raw inbox payload (`execution/session-inbox/protocol.ts`).
//!
//! The decoder normalizes the one authored `send` convenience command into a `deliver` envelope
//! and fails loudly on anything unrecognized; historical wire shapes are not accepted.

pub use adam_protocol::session::{
    DecodedSessionInbox, SessionInboxPayloadError, decode_session_inbox_payload,
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// eve: `normalizes send into the current delivery shape` (the send's task policy rides
    /// through).
    #[test]
    fn normalizes_send_into_a_delivery() {
        let decoded = decode_session_inbox_payload(&json!({
            "taskDeliveryPolicy": "cohort",
            "kind": "send",
            "payload": { "message": "hi" },
            "delivery": {
                "channelKind": "http",
                "channelName": "eve",
                "deliveryId": "d1"
            },
        }))
        .unwrap();
        let DecodedSessionInbox::Deliver(delivery) = decoded else {
            panic!("expected a delivery");
        };
        assert_eq!(delivery.payloads.len(), 1);
        assert_eq!(
            delivery.delivery_metadata.as_ref().unwrap()[0].payload_index,
            0
        );
        assert_eq!(
            delivery.task_delivery_policy,
            Some(adam_protocol::TaskDeliveryPolicy::Cohort)
        );
    }

    /// eve's decoder rejects any task policy other than `auto` or `cohort`.
    #[test]
    fn rejects_an_unknown_task_delivery_policy() {
        let error = decode_session_inbox_payload(&json!({
            "kind": "deliver",
            "payloads": [],
            "taskDeliveryPolicy": "individual",
        }))
        .unwrap_err();
        assert_eq!(
            error.0,
            "Task delivery policy must be \"auto\" or \"cohort\"."
        );
    }

    #[test]
    fn rejects_unknown_and_malformed_payloads() {
        assert!(decode_session_inbox_payload(&json!({ "kind": "explode" })).is_err());
        assert!(decode_session_inbox_payload(&json!({})).is_err());
        assert!(decode_session_inbox_payload(&json!({ "kind": "deliver" })).is_err());
    }

    #[test]
    fn accepts_every_control_command() {
        for kind in ["clear", "compact", "cancel", "reset"] {
            assert!(decode_session_inbox_payload(&json!({ "kind": kind })).is_ok());
        }
        assert!(
            decode_session_inbox_payload(
                &json!({ "kind": "session-timeout", "ownerRunId": "wrun_1" })
            )
            .is_ok()
        );
    }

    /// eve: `accepts only current delivery and control kinds`.
    #[test]
    fn accepts_only_current_delivery_and_control_kinds() {
        let decoded =
            decode_session_inbox_payload(&json!({ "kind": "deliver", "payloads": [] })).unwrap();
        let DecodedSessionInbox::Deliver(delivery) = decoded else {
            panic!("expected a delivery");
        };
        assert!(delivery.payloads.is_empty());
        assert!(decode_session_inbox_payload(&json!({ "kind": "legacy-send" })).is_err());
    }
}
