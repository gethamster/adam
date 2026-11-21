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

    pub(crate) fn payload_ordinal(&self) -> u64 {
        self.payload_ordinal
    }

    /// Recomputes the original evidence from a verified owning HookReceived event. The
    /// structural receipt check alone never authorizes a response projection.
    pub(crate) fn validate_native_response(
        &self,
        session_id: &str,
        event: &adam_workflow::Event,
        inherited_auth: Option<&JsonValue>,
        request: &adam_protocol::InputRequest,
        response: &InputResponse,
    ) -> crate::error::SessionResult<()> {
        let refused = || {
            crate::error::SessionError::message(
                "The native relay answer source could not be verified.",
            )
        };
        if !self.is_valid_for(session_id)
            || event.run_id != session_id
            || event.event_id != self.receipt.receipt_id
        {
            return Err(refused());
        }
        let adam_workflow::EventData::HookReceived { payload, .. } = &event.data else {
            return Err(refused());
        };
        let adam_protocol::DecodedSessionInbox::Deliver(delivery) =
            adam_protocol::decode_session_inbox_payload(payload).map_err(|_| refused())?
        else {
            return Err(refused());
        };
        let expected = capture_delivery_receipts(&delivery, &self.receipt, inherited_auth);
        if !expected.iter().any(|evidence| evidence.source == *self) {
            return Err(refused());
        }
        let payload = delivery
            .payloads
            .get(usize::try_from(self.payload_ordinal).map_err(|_| refused())?)
            .ok_or_else(refused)?;
        if response.request_id != request.request_id {
            return Err(refused());
        }
        let structured = payload
            .input_responses
            .iter()
            .flatten()
            .any(|native| native == response);
        let typed = payload.input_responses.as_ref().is_none_or(Vec::is_empty)
            && answer_text(payload)
                .and_then(|text| {
                    adam_channel::resolve_text::resolve_text_to_response(text, request)
                })
                .as_ref()
                == Some(response);
        if !structured && !typed {
            return Err(refused());
        }
        Ok(())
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    admitted_text: Option<AdmittedText>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AdmittedText {
    payload_digest: String,
    responder_digest: String,
}

fn payload_digest(payload: &adam_protocol::DeliverPayload) -> String {
    let mut payload = payload.clone();
    payload.approval_response_source_id = None;
    hex::encode(Sha256::digest(
        serde_json::to_vec(&payload).expect("native payload"),
    ))
}
fn responder_digest(
    delivery: &DeliverHookPayload,
    index: usize,
    inherited_auth: Option<&JsonValue>,
) -> String {
    let original = delivery
        .original_delivery_auth
        .as_ref()
        .and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry.payload_index == index as u64)
        });
    let declared = original.map(|entry| &entry.auth).unwrap_or(&delivery.auth);
    let auth = match declared {
        Some(auth) => serde_json::to_value(auth).expect("native auth"),
        None => inherited_auth.cloned().unwrap_or(JsonValue::Null),
    };
    hex::encode(Sha256::digest(
        serde_json::to_vec(&serde_json::json!({
            "auth":auth,"workflowResponder":delivery.workflow_responder,"caller":delivery.caller,
            "taskDeliveryId":delivery.task_delivery_id,
        }))
        .expect("native responder"),
    ))
}
fn answer_text(payload: &adam_protocol::DeliverPayload) -> Option<&str> {
    if !matches!(payload.message, Some(adam_protocol::UserContent::Text(_))) {
        return None;
    }
    match payload.extra.get(adam_protocol::INPUT_TEXT_KEY) {
        Some(value) => value.as_str(),
        None => match &payload.message {
            Some(adam_protocol::UserContent::Text(text)) => Some(text),
            _ => None,
        },
    }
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
            let responses = payload.input_responses.clone().unwrap_or_default();
            let admitted_text =
                (responses.is_empty() && answer_text(payload).is_some()).then(|| AdmittedText {
                    payload_digest: payload_digest(payload),
                    responder_digest: responder_digest(delivery, index, inherited_auth),
                });
            if responses.is_empty() && admitted_text.is_none() {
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
                submitted_responses: responses,
                admitted_text,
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

/// Binds only a response actually derived from the unchanged admitted native text and current
/// private proxy head. Authored replacement text/response JSON and public prompt views cannot
/// create this evidence. The caller still owns child policy admission and final decision credit.
#[doc(hidden)]
pub fn bind_typed_proxy_response(
    evidence: &[DeliveryReceiptEvidence],
    session: &adam_harness::types::HarnessSession,
    delivery: &DeliverHookPayload,
    payload_index: usize,
    head: &adam_harness::prompt_selection::PromptHead,
    response: &InputResponse,
    inherited_auth: Option<&JsonValue>,
) -> Vec<DeliveryReceiptEvidence> {
    let Some(payload) = delivery.payloads.get(payload_index) else {
        return Vec::new();
    };
    if !head.is_proxy()
        || !head.is_live_in(session).unwrap_or(false)
        || delivery.caller.is_some()
        || delivery.task_delivery_id.is_some()
        || payload
            .input_responses
            .as_ref()
            .is_some_and(|v| !v.is_empty())
    {
        return Vec::new();
    }
    let Some(text) = answer_text(payload) else {
        return Vec::new();
    };
    if adam_channel::resolve_text::resolve_text_to_response(text, head.request()).as_ref()
        != Some(response)
    {
        return Vec::new();
    }
    let binding = AdmittedText {
        payload_digest: payload_digest(payload),
        responder_digest: responder_digest(delivery, payload_index, inherited_auth),
    };
    evidence
        .iter()
        .filter(|entry| {
            entry.source.is_valid_for(&session.session_id)
                && entry.source_group == payload.approval_response_source_id
                && entry.admitted_text.as_ref() == Some(&binding)
        })
        .cloned()
        .map(|mut entry| {
            entry.submitted_responses = vec![response.clone()];
            entry.admitted_text = None;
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
    fn completed_relay_projection_requires_exact_native_payload_auth_receipt_and_ordinal() {
        let delivery:DeliverHookPayload=serde_json::from_value(json!({
            "kind":"deliver","auth":{"attributes":{},"authenticator":"test","principalType":"user","principalId":"alice"},
            "deliveryMetadata":[{"payloadIndex":0,"deliveryId":"accepted-answer","channelKind":"http","channelName":"eve"}],
            "payloads":[{"inputResponses":[{"requestId":"question","optionId":"continue"}]}]
        })).unwrap();
        let receipt = AcceptedDeliveryReceipt::new("parent".into(), "event-1".into()).unwrap();
        let request:adam_protocol::InputRequest=serde_json::from_value(json!({"requestId":"question","kind":"question","prompt":"Continue?","action":{"kind":"tool-call","callId":"native-call","toolName":"ask","input":{}}})).unwrap();
        let response = delivery.payloads[0].input_responses.as_ref().unwrap()[0].clone();
        let event = adam_workflow::Event {
            event_id: "event-1".into(),
            slot: 1,
            run_id: "parent".into(),
            correlation_id: None,
            created_at: "2026-11-21T00:00:00Z".parse().unwrap(),
            resume_id: None,
            spec_version: 1,
            data: adam_workflow::EventData::HookReceived {
                token: None,
                expected_purpose: None,
                payload: serde_json::to_value(&delivery).unwrap(),
            },
        };
        let inherited = JsonValue::Null;
        let source = capture_delivery_receipts(&delivery, &receipt, Some(&inherited))[0]
            .source
            .clone();
        assert!(
            source
                .validate_native_response("parent", &event, Some(&inherited), &request, &response)
                .is_ok()
        );
        assert!(
            source
                .validate_native_response("parent", &event, None, &request, &response)
                .is_err(),
            "absent auth must not replace an explicitly null native context"
        );
        for field in ["ordinal", "receipt", "digest", "trace"] {
            let mut changed = source.clone();
            match field {
                "ordinal" => changed.payload_ordinal = 1,
                "receipt" => changed.receipt.receipt_id = "event-other".into(),
                "digest" => changed.provenance_digest = "0".repeat(64),
                _ => changed.delivery_ids = vec!["forged-delivery".into()],
            }
            assert!(
                changed
                    .validate_native_response(
                        "parent",
                        &event,
                        Some(&inherited),
                        &request,
                        &response
                    )
                    .is_err(),
                "{field}"
            );
        }
        let mut changed = event.clone();
        if let adam_workflow::EventData::HookReceived { payload, .. } = &mut changed.data {
            payload["auth"]["principalId"] = json!("bob");
        }
        assert!(
            source
                .validate_native_response("parent", &changed, Some(&inherited), &request, &response)
                .is_err()
        );
        let mut changed = response.clone();
        changed.option_id = Some("other".into());
        assert!(
            source
                .validate_native_response("parent", &event, Some(&inherited), &request, &changed)
                .is_err()
        );
    }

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
    #[test]
    fn native_raw_receipt_binding_refuses_replacements_stale_owners_and_forged_answers() {
        use adam_harness::pending_input_batches::PendingInputBatchEvent;
        use adam_harness::prompt_selection::{next_prompt_head, record_proxy_requests};
        use adam_harness::types::HarnessSession;
        let request: adam_protocol::InputRequest = serde_json::from_value(json!({
            "requestId":"approval","kind":"tool-approval","prompt":"Approve?","allowFreeform":false,
            "options":[{"id":"approve","label":"Approve"}],
            "action":{"kind":"tool-call","callId":"child-tool","toolName":"send","input":{}}
        }))
        .unwrap();
        let route=serde_json::from_value(json!({"kind":"tool-approval","childContinuationToken":"test-child",
            "requestOwner":{"callId":"parent-subagent","childSessionId":"child","turnId":"turn_0"}})).unwrap();
        let mut session = adam_harness::proxy_input_requests::upsert_proxy_input_requests(
            &HarnessSession {
                session_id: "parent".into(),
                ..Default::default()
            },
            &[("approval".into(), route)],
            "test-child",
        );
        let event = PendingInputBatchEvent {
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".into(),
        };
        session.state = adam_harness::clear_context::remember_proxy_coordinates(
            session.state.as_ref(),
            &["approval".into()],
            event.clone(),
        )
        .unwrap();
        session = record_proxy_requests(&session, &[request], event).unwrap();
        let head = next_prompt_head(&session, &Default::default())
            .unwrap()
            .unwrap();
        let mut delivery:DeliverHookPayload=serde_json::from_value(json!({"kind":"deliver",
            "auth":{"authenticator":"fixture","principalId":"alice","principalType":"user","attributes":{}},
            "payloads":[{"message":"speaker: decorated text","__eveInputText":"Approve"}]})).unwrap();
        let receipt = AcceptedDeliveryReceipt::new("parent".into(), "actual-event".into()).unwrap();
        let captured = capture_delivery_receipts(&delivery, &receipt, None);
        assert!(
            receipt_for_response(
                &captured,
                "parent",
                None,
                &InputResponse {
                    request_id: "approval".into(),
                    option_id: Some("approve".into()),
                    text: None
                }
            )
            .is_none()
        );
        let response =
            adam_channel::resolve_text::resolve_text_to_response("Approve", head.request())
                .unwrap();
        let bind = |session: &HarnessSession,
                    delivery: &DeliverHookPayload,
                    index,
                    response: &InputResponse| {
            bind_typed_proxy_response(&captured, session, delivery, index, &head, response, None)
        };
        assert_eq!(bind(&session, &delivery, 0, &response).len(), 1);
        for (field, value) in [
            ("__eveInputText", json!("")),
            ("__eveInputText", json!("no")),
        ] {
            let mut changed = delivery.clone();
            changed.payloads[0].extra.insert(field.into(), value);
            assert!(bind(&session, &changed, 0, &response).is_empty());
        }
        let mut changed = delivery.clone();
        changed.payloads[0].message = Some("authored replacement".into());
        assert!(bind(&session, &changed, 0, &response).is_empty());
        let mut changed = delivery.clone();
        changed
            .auth
            .as_mut()
            .unwrap()
            .as_mut()
            .unwrap()
            .principal_id = "mallory".into();
        assert!(bind(&session, &changed, 0, &response).is_empty());
        assert!(bind(&session, &delivery, 1, &response).is_empty());
        let mut forged = response.clone();
        forged.option_id = Some("cancel".into());
        assert!(bind(&session, &delivery, 0, &forged).is_empty());
        let retired = adam_harness::proxy_input_requests::retire_proxy_input_requests(
            &session,
            &["approval".into()],
        );
        assert!(bind(&retired, &delivery, 0, &response).is_empty());
        // Queue labels change on coalescing; private payload/actor binding and original ordinal do not.
        delivery.payloads[0].approval_response_source_id = Some("1".into());
        let prefixed = prefix_receipt_evidence(&captured, Some(1));
        let derived =
            bind_typed_proxy_response(&prefixed, &session, &delivery, 0, &head, &response, None);
        assert_eq!(derived.len(), 1);
        assert_eq!(derived[0].source.receipt(), &receipt);
        assert_eq!(derived[0].source.payload_ordinal, 0);
    }
}
