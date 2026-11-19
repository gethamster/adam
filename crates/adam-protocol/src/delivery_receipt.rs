//! Optional evidence of one committed session-inbox delivery. A receipt identifies an
//! acknowledgement; it is never responder authentication or authorization.

use serde::{Deserialize, Serialize};

use crate::JsonValue;

/// Runtime-only provenance for one structured answer. JSON cannot supply this sidecar.
/// It affects optional acknowledgement credit only, never answer authorization.
#[derive(Clone, Debug, PartialEq)]
pub struct NativeApprovalReceipt {
    receipt: AcceptedDeliveryReceipt,
    responder: Option<crate::SessionAuthContext>,
    source_delivery_id: Option<String>,
    response: crate::InputResponse,
}

impl NativeApprovalReceipt {
    #[doc(hidden)]
    pub fn for_admitted_response(
        receipt: AcceptedDeliveryReceipt,
        session_id: &str,
        responder: Option<crate::SessionAuthContext>,
        source_delivery_id: Option<String>,
        response: crate::InputResponse,
    ) -> Option<Self> {
        receipt.belongs_to(session_id).then_some(Self {
            receipt,
            responder,
            source_delivery_id,
            response,
        })
    }

    pub fn matches(
        &self,
        session_id: &str,
        responder: Option<&crate::SessionAuthContext>,
        source_delivery_id: Option<&str>,
        response: &crate::InputResponse,
    ) -> bool {
        self.receipt.belongs_to(session_id)
            && self.responder.as_ref() == responder
            && self.source_delivery_id.as_deref() == source_delivery_id
            && &self.response == response
    }

    pub fn receipt_id(&self) -> &str {
        &self.receipt.receipt_id
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AcceptedDeliveryReceipt {
    pub session_id: String,
    pub receipt_id: String,
}

impl AcceptedDeliveryReceipt {
    pub fn new(session_id: String, receipt_id: String) -> Option<Self> {
        let receipt = Self {
            session_id,
            receipt_id,
        };
        receipt.is_valid().then_some(receipt)
    }

    pub fn is_valid(&self) -> bool {
        is_receipt_identifier(&self.session_id) && is_receipt_identifier(&self.receipt_id)
    }

    pub fn belongs_to(&self, expected_session: &str) -> bool {
        self.is_valid() && self.session_id == expected_session
    }
}

/// Frozen receipt bounds are UTF-16 based; UTF-8 storage also has an explicit limit.
pub fn is_receipt_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && value.encode_utf16().count() <= 256
        && !value.chars().any(char::is_control)
}

/// An older or malformed successful acknowledgement remains accepted with no credit.
pub fn read_accepted_delivery_receipt(
    value: &JsonValue,
    expected_session: &str,
) -> Option<AcceptedDeliveryReceipt> {
    let receipt: AcceptedDeliveryReceipt = serde_json::from_value(value.clone()).ok()?;
    receipt.belongs_to(expected_session).then_some(receipt)
}

/// Reads optional evidence only after a successful HTTP acknowledgement. Parsing failure is
/// no credit, never a failure of the already accepted request. Typed parsing also refuses
/// duplicate receipt fields rather than silently choosing one of their claimed identities.
pub fn read_accepted_delivery_response(
    body: &str,
    expected_session: &str,
) -> Option<AcceptedDeliveryReceipt> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct AcceptedResponse {
        session_id: Option<String>,
        receipt: Option<AcceptedDeliveryReceipt>,
        ok: Option<bool>,
        status: Option<String>,
    }
    let response: AcceptedResponse = serde_json::from_str(body).ok()?;
    if response.ok == Some(false)
        || response
            .status
            .as_deref()
            .is_some_and(|status| status != "accepted")
        || response
            .session_id
            .as_deref()
            .is_some_and(|id| id != expected_session)
    {
        return None;
    }
    response
        .receipt
        .filter(|receipt| receipt.belongs_to(expected_session))
}

pub(crate) fn deserialize_optional_receipt<'de, D>(
    deserializer: D,
) -> Result<Option<AcceptedDeliveryReceipt>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = JsonValue::deserialize(deserializer)?;
    Ok(serde_json::from_value::<AcceptedDeliveryReceipt>(value)
        .ok()
        .filter(AcceptedDeliveryReceipt::is_valid))
}

#[doc(hidden)]
pub fn deserialize_optional_receipt_id<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = JsonValue::deserialize(deserializer)?;
    Ok(value
        .as_str()
        .filter(|value| is_receipt_identifier(value))
        .map(str::to_owned))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn successful_response_body_never_substitutes_a_claim_for_same_child_receipt() {
        let valid = r#"{"ok":true,"sessionId":"child","receipt":{"sessionId":"child","receiptId":"event"}}"#;
        assert_eq!(
            read_accepted_delivery_response(valid, "child")
                .unwrap()
                .receipt_id,
            "event"
        );
        for body in [
            "",
            "not json",
            "[]",
            r#"{"ok":true,"deliveryId":"requested-label"}"#,
            r#"{"ok":false,"receipt":{"sessionId":"child","receiptId":"event"}}"#,
            r#"{"sessionId":"other","receipt":{"sessionId":"child","receiptId":"event"}}"#,
            r#"{"receipt":{"sessionId":"other","receiptId":"event"}}"#,
            r#"{"receipt":{"sessionId":"child","receiptId":"event","extra":true}}"#,
            r#"{"receipt":{"sessionId":"child","receiptId":"first","receiptId":"second"}}"#,
            r#"{"receipt":{"sessionId":"child","receiptId":"event"},"receipt":null}"#,
            r#"{"receipt":false}"#,
        ] {
            assert!(
                read_accepted_delivery_response(body, "child").is_none(),
                "{body}"
            );
        }
    }

    #[test]
    fn receipt_bounds_use_utf16_and_reject_controls_without_rewriting_identity() {
        assert!(is_receipt_identifier(&"a".repeat(256)));
        assert!(!is_receipt_identifier(&"a".repeat(257)));
        assert!(is_receipt_identifier(&"😀".repeat(128)));
        assert!(!is_receipt_identifier(&"😀".repeat(129)));
        assert!(!is_receipt_identifier(""));
        assert!(!is_receipt_identifier("event\n1"));
        assert!(!is_receipt_identifier("event\u{007f}1"));
    }

    #[test]
    fn receipt_requires_exact_session_and_complete_bounded_evidence() {
        assert!(
            read_accepted_delivery_receipt(
                &json!({"sessionId":"child-a","receiptId":"event-a"}),
                "child-a"
            )
            .is_some()
        );
        for value in [
            json!(null),
            json!(true),
            json!({}),
            json!({"sessionId":"child-b","receiptId":"event-a"}),
            json!({"sessionId":"child-a","receiptId":""}),
            json!({"sessionId":"child-a","receiptId":"event-a","extra":true}),
        ] {
            assert!(read_accepted_delivery_receipt(&value, "child-a").is_none());
        }
    }

    #[test]
    fn native_answer_receipts_are_not_json_authority_or_model_input() {
        let response = crate::InputResponse {
            request_id: "approval".into(),
            option_id: Some("approve".into()),
            text: None,
        };
        let evidence = NativeApprovalReceipt::for_admitted_response(
            AcceptedDeliveryReceipt::new("child".into(), "committed-event".into()).unwrap(),
            "child",
            None,
            Some("native-source".into()),
            response.clone(),
        )
        .unwrap();
        assert!(evidence.matches("child", None, Some("native-source"), &response));
        assert!(!evidence.matches("other-child", None, Some("native-source"), &response));
        assert!(!evidence.matches("child", None, Some("other-source"), &response));
        let input = crate::StepInput {
            native_approval_receipts: vec![evidence],
            input_responses: Some(vec![response]),
            ..Default::default()
        };
        let mut wire = serde_json::to_value(input).unwrap();
        assert!(wire.get("nativeApprovalReceipts").is_none());
        assert!(!wire.to_string().contains("committed-event"));
        wire["nativeApprovalReceipts"] = json!([{
            "sessionId":"child","receiptId":"caller-forged"
        }]);
        let restored: crate::StepInput = serde_json::from_value(wire).unwrap();
        assert!(restored.native_approval_receipts.is_empty());
    }

    #[test]
    fn optional_deciding_receipt_is_bounded_and_old_settlement_shape_is_preserved() {
        let old = json!({"outcome":"approved","requestId":"approval",
            "responderPrincipalId":"reviewer","sequence":0,"stepIndex":0,"turnId":"turn"});
        let event: crate::ApprovalSettledData = serde_json::from_value(old.clone()).unwrap();
        assert!(event.deciding_receipt_id.is_none());
        assert_eq!(serde_json::to_value(event).unwrap(), old);
        for value in [
            json!(true),
            json!(""),
            json!("a".repeat(257)),
            json!("event\n1"),
        ] {
            let mut wire = old.clone();
            wire["decidingReceiptId"] = value;
            let event: crate::ApprovalSettledData = serde_json::from_value(wire).unwrap();
            assert!(event.deciding_receipt_id.is_none());
        }
        let mut wire = old;
        wire["decidingReceiptId"] = json!("actual-event");
        let event: crate::ApprovalSettledData = serde_json::from_value(wire).unwrap();
        assert_eq!(event.deciding_receipt_id.as_deref(), Some("actual-event"));
    }
}
