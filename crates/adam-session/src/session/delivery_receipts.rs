//! Private native receipt sidecars carried by the existing durable turn input.

use adam_protocol::{AcceptedDeliveryReceipt, DeliverHookPayload, InputResponse, JsonValue};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_SOURCE_TRACE_IDS: usize = 64;
const MAX_SOURCE_TRACE_BYTES: usize = 1024;

/// Data-only identity of an original native source. The digest binds payload/auth provenance;
/// it does not authenticate a caller or protect against a malicious private-store writer.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeAnswerSource {
    receipt: AcceptedDeliveryReceipt,
    payload_ordinal: u64,
    provenance_digest: String,
    delivery_ids: Vec<String>,
    complete: bool,
}

impl NativeAnswerSource {
    pub fn is_valid_for(&self, parent_session_id: &str) -> bool {
        self.complete
            && self.receipt.belongs_to(parent_session_id)
            && self.provenance_digest.len() == 64
            && self
                .provenance_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && self.delivery_ids.len() <= MAX_SOURCE_TRACE_IDS
            && self.delivery_ids.iter().map(String::len).sum::<usize>() <= MAX_SOURCE_TRACE_BYTES
            && self
                .delivery_ids
                .iter()
                .all(|id| adam_protocol::is_receipt_identifier(id))
    }

    pub fn receipt(&self) -> &AcceptedDeliveryReceipt {
        &self.receipt
    }
    pub fn delivery_ids(&self) -> &[String] {
        &self.delivery_ids
    }
}

/// Receipt evidence from the native inbox reader, never decoded from a public delivery.
/// The private turn journal retains it so replay uses the same accepted inbox event.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryReceiptEvidence {
    source: NativeAnswerSource,
    source_group: Option<String>,
    submitted_responses: Vec<InputResponse>,
}

pub(crate) fn capture_delivery_receipts(
    delivery: &DeliverHookPayload,
    receipt: &AcceptedDeliveryReceipt,
    inherited_auth: Option<&JsonValue>,
) -> Vec<DeliveryReceiptEvidence> {
    if !receipt.is_valid() {
        return Vec::new();
    }
    delivery
        .payloads
        .iter()
        .enumerate()
        .filter_map(|(index, payload)| {
            let responses = payload.input_responses.as_ref()?;
            if responses.is_empty() {
                return None;
            }
            let mut delivery_ids = Vec::new();
            let mut trace_bytes = 0usize;
            let mut complete = true;
            for entry in delivery
                .delivery_metadata
                .iter()
                .flatten()
                .filter(|entry| entry.payload_index == index as u64)
            {
                let id = &entry.metadata.delivery_id;
                if !adam_protocol::is_receipt_identifier(id)
                    || (!delivery_ids.contains(id)
                        && trace_bytes.saturating_add(id.len()) > MAX_SOURCE_TRACE_BYTES)
                    || (delivery_ids.len() == MAX_SOURCE_TRACE_IDS && !delivery_ids.contains(id))
                {
                    complete = false;
                    delivery_ids.clear();
                    break;
                }
                if !delivery_ids.contains(id) {
                    trace_bytes += id.len();
                    delivery_ids.push(id.clone());
                }
            }
            let provenance = serde_json::json!({
                "payload": payload,
                "authPresent": delivery.auth.is_some(), "auth": delivery.auth,
                "workflowResponder": delivery.workflow_responder,
                "originalAuth": delivery.original_delivery_auth.as_ref().and_then(|entries|
                    entries.iter().find(|entry| entry.payload_index == index as u64)),
                "inheritedAuthPresent": inherited_auth.is_some(), "inheritedAuth": inherited_auth,
            });
            let provenance_digest = hex::encode(Sha256::digest(
                serde_json::to_vec(&provenance).expect("native source data serializes"),
            ));
            Some(DeliveryReceiptEvidence {
                source: NativeAnswerSource {
                    receipt: receipt.clone(),
                    payload_ordinal: index as u64,
                    provenance_digest,
                    delivery_ids,
                    complete,
                },
                source_group: payload.approval_response_source_id.clone(),
                submitted_responses: responses.clone(),
            })
        })
        .collect()
}

pub(crate) fn prefix_receipt_evidence(
    evidence: &[DeliveryReceiptEvidence],
    coalesced_index: Option<usize>,
) -> Vec<DeliveryReceiptEvidence> {
    evidence
        .iter()
        .cloned()
        .map(|mut entry| {
            if let Some(index) = coalesced_index {
                entry.source_group = Some(
                    entry
                        .source_group
                        .as_ref()
                        .map_or_else(|| index.to_string(), |source| format!("{index}:{source}")),
                );
            }
            entry
        })
        .collect()
}

/// Selects all distinct native sources contributing the requested payload shares. Labels or
/// equal auth claims never collapse two actual native events/payload ordinals into one source.
#[doc(hidden)]
pub fn native_sources_for_payloads(
    evidence: &[DeliveryReceiptEvidence],
    parent_session_id: &str,
    delivery: &DeliverHookPayload,
    payload_indexes: &[usize],
) -> Vec<NativeAnswerSource> {
    let mut sources = Vec::new();
    for index in payload_indexes {
        let Some(payload) = delivery.payloads.get(*index) else {
            continue;
        };
        for entry in evidence {
            if entry.source.receipt.belongs_to(parent_session_id)
                && entry.source_group == payload.approval_response_source_id
                && payload
                    .input_responses
                    .iter()
                    .flatten()
                    .any(|response| entry.submitted_responses.contains(response))
                && !sources.contains(&entry.source)
            {
                sources.push(entry.source.clone());
            }
        }
    }
    sources
}

/// Unknown, malformed, or ambiguous evidence gives no credit. Channel-created answers that
/// were not actually present in the admitted structured responses also give no credit.
pub(crate) fn receipt_for_response(
    evidence: &[DeliveryReceiptEvidence],
    session_id: &str,
    source_group: Option<&str>,
    response: &InputResponse,
) -> Option<AcceptedDeliveryReceipt> {
    let mut matched: Option<&AcceptedDeliveryReceipt> = None;
    for evidence in evidence {
        if evidence.source_group.as_deref() != source_group
            || !evidence.source.receipt.belongs_to(session_id)
            || !evidence.submitted_responses.contains(response)
        {
            continue;
        }
        if matched.is_some_and(|prior| prior != &evidence.source.receipt) {
            return None;
        }
        matched = Some(&evidence.source.receipt);
    }
    matched.cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn native_sources_remain_distinct_despite_identical_trace_labels_and_claims() {
        let delivery: DeliverHookPayload = serde_json::from_value(json!({
            "kind":"deliver", "auth":{"attributes":{"role":"private-provenance"},
                "authenticator":"test","principalType":"user","principalId":"same-label"},
            "deliveryMetadata":[{"payloadIndex":0,"deliveryId":"same-label",
                "channelKind":"test","channelName":"test"}],
            "payloads":[{"inputResponses":[{"requestId":"approval","optionId":"approve"}]}]
        }))
        .unwrap();
        let receipt =
            |event: &str| AcceptedDeliveryReceipt::new("parent".into(), event.into()).unwrap();
        let mut evidence = capture_delivery_receipts(&delivery, &receipt("event-a"), None);
        evidence.extend(capture_delivery_receipts(
            &delivery,
            &receipt("event-b"),
            None,
        ));
        let sources = native_sources_for_payloads(&evidence, "parent", &delivery, &[0]);
        assert_eq!(sources.len(), 2);
        assert_ne!(sources[0], sources[1]);
        assert!(sources.iter().all(|source| source.is_valid_for("parent")));
        assert_eq!(sources[0].delivery_ids(), &["same-label".to_string()]);
        assert!(
            !serde_json::to_string(&sources)
                .unwrap()
                .contains("private-provenance")
        );

        let mut two_payloads = delivery.clone();
        two_payloads.payloads.push(delivery.payloads[0].clone());
        let evidence = capture_delivery_receipts(&two_payloads, &receipt("one-native-event"), None);
        let sources = native_sources_for_payloads(&evidence, "parent", &two_payloads, &[0, 1]);
        assert_eq!(sources.len(), 2);
        assert_ne!(sources[0].payload_ordinal, sources[1].payload_ordinal);

        let mut malformed = delivery;
        malformed.delivery_metadata.as_mut().unwrap()[0]
            .metadata
            .delivery_id = "x".repeat(257);
        let evidence = capture_delivery_receipts(&malformed, &receipt("bounded"), None);
        assert!(!evidence[0].source.is_valid_for("parent"));
        assert!(evidence[0].source.delivery_ids().is_empty());
    }

    #[test]
    fn private_turn_receipts_match_original_structured_answers_and_refuse_ambiguity() {
        let delivery: DeliverHookPayload = serde_json::from_value(json!({
            "kind":"deliver","payloads":[{"inputResponses":[{
                "requestId":"approval","optionId":"approve"
            }]}]
        }))
        .unwrap();
        let response = delivery.payloads[0].input_responses.as_ref().unwrap()[0].clone();
        let receipt = AcceptedDeliveryReceipt::new("child".into(), "event-a".into()).unwrap();
        let captured = prefix_receipt_evidence(
            &capture_delivery_receipts(&delivery, &receipt, None),
            Some(1),
        );
        let restored: Vec<DeliveryReceiptEvidence> =
            serde_json::from_value(serde_json::to_value(&captured).unwrap()).unwrap();
        assert_eq!(
            receipt_for_response(&restored, "child", Some("1"), &response),
            Some(receipt)
        );
        assert!(receipt_for_response(&restored, "child", Some("0"), &response).is_none());
        assert!(receipt_for_response(&restored, "other-child", Some("1"), &response).is_none());
        let mut changed = response.clone();
        changed.option_id = Some("cancel".into());
        assert!(receipt_for_response(&restored, "child", Some("1"), &changed).is_none());
        let mut ambiguous = restored;
        ambiguous.extend(prefix_receipt_evidence(
            &capture_delivery_receipts(
                &delivery,
                &AcceptedDeliveryReceipt::new("child".into(), "event-b".into()).unwrap(),
                None,
            ),
            Some(1),
        ));
        assert!(receipt_for_response(&ambiguous, "child", Some("1"), &response).is_none());
    }
}
