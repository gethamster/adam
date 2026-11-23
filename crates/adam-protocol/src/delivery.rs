//! Public delivery receipts and settled results, independent of legacy message responses.

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{JsonValue, delivery_receipt::is_receipt_identifier};

/// The public identity of accepted work, never execution or responder authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryReceipt {
    pub session_id: String,
    pub delivery_id: String,
}

impl DeliveryReceipt {
    pub fn is_valid(&self) -> bool {
        is_receipt_identifier(&self.session_id) && is_receipt_identifier(&self.delivery_id)
    }

    pub fn belongs_to(&self, session_id: &str) -> bool {
        self.is_valid() && self.session_id == session_id
    }
}

/// How accepted work settled, separately from the session's lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeliveryOutcome {
    Handled,
    AwaitingInput,
    Applied,
    Ignored,
    Refused,
    Failed,
}

/// The result of a settled request, including cancellation of its owning turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RequestStatus {
    AwaitingInput,
    Completed,
    Failed,
    Cancelled,
}

/// A public failure code and reason with optional diagnostic coordinates.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryErrorInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl DeliveryErrorInfo {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            name: None,
            code: code.into(),
            message: message.into(),
            id: None,
            hint: None,
        }
    }
}

/// Distinguishes unpublished output from a published value, including JSON null.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum OutputPresence<T> {
    #[default]
    Absent,
    Value(T),
}

impl OutputPresence<JsonValue> {
    /// Decodes published output without conflating a decoding failure with absence.
    pub fn decode<T: DeserializeOwned>(&self) -> Result<OutputPresence<T>, DeliveryReadError> {
        match self {
            Self::Absent => Ok(OutputPresence::Absent),
            Self::Value(value) => serde_json::from_value(value.clone())
                .map(OutputPresence::Value)
                .map_err(|error| DeliveryReadError::OutputDecode(error.to_string())),
        }
    }
}

/// An interaction visible in this delivery's owning turn; no owner is invented.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryInteraction {
    pub interaction_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub request: JsonValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<JsonValue>,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<JsonValue>,
}

/// A complete delivery result; only successful observations may be cached by readers.
#[derive(Clone, Debug, PartialEq)]
pub struct DeliveryResult<T = JsonValue> {
    pub session_id: String,
    pub delivery_id: String,
    pub outcome: DeliveryOutcome,
    pub status: RequestStatus,
    pub session_ended: bool,
    pub reply: Option<String>,
    pub data: OutputPresence<T>,
    pub interactions: Vec<DeliveryInteraction>,
    pub error: Option<DeliveryErrorInfo>,
}

/// Stream 27 is distinct from the legacy message and control protocol versions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionStreamVersion27;

impl SessionStreamVersion27 {
    pub const VALUE: &'static str = "27";
}

impl Serialize for SessionStreamVersion27 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(27)
    }
}

impl<'de> Deserialize<'de> for SessionStreamVersion27 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if u8::deserialize(deserializer)? == 27 {
            Ok(Self)
        } else {
            Err(serde::de::Error::custom(
                "expected session stream version 27",
            ))
        }
    }
}

/// A complete-line cursor with explicit modern provenance; legacy cursors cannot deserialize.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliverySessionState {
    pub stream_version: SessionStreamVersion27,
    pub session_id: String,
    pub next_line: u64,
}

/// An observation failure never authorizes resending already accepted work.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DeliveryReadError {
    #[error("delivery receipt does not belong to this session")]
    ReceiptMismatch,
    #[error("accepted delivery admission is unavailable or expired")]
    AdmissionUnavailable,
    #[error("stream ended before the accepted delivery settled")]
    Incomplete,
    #[error("invalid session line: {0}")]
    InvalidLine(String),
    #[error("conflicting delivery projection: {0}")]
    Conflict(String),
    #[error("structured output could not be decoded: {0}")]
    OutputDecode(String),
    #[error("published output is referenced or withheld and unavailable inline")]
    OutputUnavailable,
    #[error("session line exceeds the {limit} byte limit ({bytes} bytes)")]
    LineTooLarge { bytes: usize, limit: usize },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CommitLine, DeliveryProjection, DeliverySegment, StoredSessionLine};
    use serde_json::json;

    fn commit(facts: Vec<JsonValue>) -> StoredSessionLine {
        StoredSessionLine::Commit(CommitLine {
            at: "2026-11-20T00:00:00.000Z".into(),
            facts,
        })
    }

    fn receipt(id: &str) -> DeliveryReceipt {
        DeliveryReceipt {
            session_id: "session".into(),
            delivery_id: id.into(),
        }
    }

    fn admitted(id: &str) -> JsonValue {
        json!({"type":"delivery.admitted","data":{"deliveryId":id}})
    }

    fn consumed(id: &str, turn: &str) -> JsonValue {
        json!({"type":"delivery.consumed","data":{"deliveryId":id,"turnId":turn,"parts":[]}})
    }

    fn content(part: &str, turn: &str, kind: &str, value: JsonValue) -> JsonValue {
        json!({"type":"content.completed","scope":{"turnId":turn},"data":{"partId":part,"kind":kind,"phase":"reply","value":value}})
    }

    #[test]
    fn settlement_observes_entire_line_and_keeps_exact_turn_reply_and_null() {
        let mut projection = DeliveryProjection::new("session");
        projection
            .apply_line(
                0,
                &commit(vec![
                    admitted("one"),
                    consumed("one", "turn-one"),
                    admitted("two"),
                    consumed("two", "turn-two"),
                ]),
            )
            .unwrap();
        let final_line = commit(vec![
            json!({"type":"delivery.settled","data":{"deliveryId":"one","outcome":"handled","turnId":"turn-one"}}),
            content("text-one", "turn-one", "text", json!("own reply")),
            content("data-one", "turn-one", "result", JsonValue::Null),
            content("text-two", "turn-two", "text", json!("foreign reply")),
            json!({"type":"turn.settled","data":{"turnId":"turn-one","outcome":"completed","reply":["text-one","data-one"]}}),
            json!({"type":"session.ended","data":{"outcome":"completed"}}),
        ]);
        assert!(projection.apply_line(1, &final_line).unwrap());
        assert!(!projection.apply_line(1, &final_line).unwrap());
        let result = projection
            .result::<Option<String>>(&receipt("one"))
            .unwrap();
        assert_eq!(result.reply.as_deref(), Some("own reply"));
        assert_eq!(result.data, OutputPresence::Value(None));
        assert!(result.session_ended);
        assert_eq!(result.status, RequestStatus::Completed);
        assert!(matches!(
            projection.result::<String>(&receipt("one")),
            Err(DeliveryReadError::OutputDecode(_))
        ));
        assert_eq!(
            projection.result::<JsonValue>(&receipt("two")),
            Err(DeliveryReadError::Incomplete)
        );
    }

    #[test]
    fn malformed_or_foreign_settlement_installs_none_of_the_commit() {
        let mut projection = DeliveryProjection::new("session");
        projection
            .apply_line(0, &commit(vec![admitted("d"), consumed("d", "actual")]))
            .unwrap();
        let bad = commit(vec![
            content("text", "actual", "text", json!("must not install")),
            json!({"type":"delivery.settled","data":{"deliveryId":"d","outcome":"handled","turnId":"foreign"}}),
        ]);
        assert!(matches!(
            projection.apply_line(1, &bad),
            Err(DeliveryReadError::Conflict(_))
        ));
        assert_eq!(projection.next_line(), 1);
        assert_eq!(
            projection.result::<JsonValue>(&receipt("d")),
            Err(DeliveryReadError::Incomplete)
        );
        let missing = commit(vec![
            json!({"type":"delivery.settled","data":{"deliveryId":"d","turnId":"actual"}}),
        ]);
        assert!(matches!(
            projection.apply_line(1, &missing),
            Err(DeliveryReadError::InvalidLine(_))
        ));
        assert_eq!(projection.next_line(), 1);
    }

    #[test]
    fn waiting_is_settled_delivery_and_cancelled_turn_changes_only_handled_status() {
        let mut projection = DeliveryProjection::new("session");
        projection.apply_line(0, &commit(vec![admitted("d"), consumed("d", "t"),
            json!({"type":"interaction.opened","scope":{"turnId":"t"},"data":{"interactionId":"ask","subject":{"callId":"real-call"},"request":{"kind":"question","prompt":"Continue?"}}}),
            json!({"type":"turn.paused","data":{"turnId":"t","awaiting":[{"interactionId":"ask"}]}}),
            json!({"type":"delivery.settled","data":{"deliveryId":"d","outcome":"awaiting-input","turnId":"t"}}),
        ])).unwrap();
        let waiting = projection.result::<JsonValue>(&receipt("d")).unwrap();
        assert_eq!(waiting.status, RequestStatus::AwaitingInput);
        assert_eq!(waiting.data, OutputPresence::Absent);
        assert_eq!(waiting.interactions.len(), 1);
        projection.apply_line(1, &commit(vec![admitted("cancel"),
            json!({"type":"delivery.settled","data":{"deliveryId":"cancel","outcome":"applied"}}),
            json!({"type":"turn.settled","data":{"turnId":"t","outcome":"cancelled"}}),
        ])).unwrap();
        assert_eq!(
            projection
                .result::<JsonValue>(&receipt("cancel"))
                .unwrap()
                .status,
            RequestStatus::Completed
        );
        assert_eq!(
            projection.result::<JsonValue>(&receipt("d")).unwrap(),
            waiting
        );
        projection.apply_line(2, &commit(vec![admitted("handled"), consumed("handled", "t"),
            json!({"type":"delivery.settled","data":{"deliveryId":"handled","outcome":"handled","turnId":"t"}}),
        ])).unwrap();
        assert_eq!(
            projection
                .result::<JsonValue>(&receipt("handled"))
                .unwrap()
                .status,
            RequestStatus::Cancelled
        );
    }

    #[test]
    fn failed_and_refused_have_source_reason_and_no_conversational_output() {
        let mut projection = DeliveryProjection::new("session");
        projection.apply_line(0, &commit(vec![admitted("d"),
            json!({"type":"delivery.settled","data":{"deliveryId":"d","outcome":"refused","reason":"Owner no longer accepts answers."}}),
        ])).unwrap();
        let result = projection.result::<JsonValue>(&receipt("d")).unwrap();
        assert_eq!(
            result.error.unwrap(),
            DeliveryErrorInfo::new("DELIVERY_REFUSED", "Owner no longer accepts answers.")
        );
        assert_eq!(result.status, RequestStatus::Failed);
        assert_eq!(result.data, OutputPresence::Absent);
    }

    #[test]
    fn response_ownership_preserves_pre_admission_interaction_without_latest_turn_fallback() {
        let mut projection = DeliveryProjection::new("session");
        projection.apply_line(0, &commit(vec![
            json!({"type":"interaction.opened","scope":{"turnId":"owner"},"data":{"interactionId":"ask","subject":{"turnId":"owner"},"request":{"kind":"question","prompt":"Answer"}}}),
            json!({"type":"interaction.opened","scope":{"turnId":"other"},"data":{"interactionId":"foreign","subject":{"turnId":"other"},"request":{"kind":"question","prompt":"Other"}}}),
        ])).unwrap();
        projection.apply_line(1, &commit(vec![admitted("answer"), consumed("answer", "owner"),
            json!({"type":"response.submitted","data":{"responseId":"real-response","interactionId":"ask","deliveryId":"answer","value":{"text":"yes"}}}),
            json!({"type":"response.admitted","data":{"responseId":"real-response"}}),
            json!({"type":"delivery.settled","data":{"deliveryId":"answer","outcome":"awaiting-input","turnId":"owner"}}),
        ])).unwrap();
        let result = projection.result::<JsonValue>(&receipt("answer")).unwrap();
        assert_eq!(result.interactions.len(), 1);
        assert_eq!(result.interactions[0].interaction_id, "ask");
        assert_eq!(
            result.interactions[0].answer,
            Some(json!({"interactionId":"ask","text":"yes"}))
        );
    }

    #[test]
    fn independent_segments_include_whole_boundary_lines_and_refuse_premature_eof() {
        let mut one = DeliverySegment::new(receipt("one"));
        let mut two = DeliverySegment::new(receipt("two"));
        let first = commit(vec![
            json!({"type":"session.started","data":{}}),
            admitted("one"),
            admitted("two"),
        ]);
        assert_eq!(one.observe_line(3, &first).unwrap(), Some(first.clone()));
        assert_eq!(two.observe_line(3, &first).unwrap(), Some(first));
        let last = commit(vec![
            json!({"type":"delivery.settled","data":{"deliveryId":"one","outcome":"ignored"}}),
            json!({"type":"session.ended","data":{"outcome":"completed"}}),
        ]);
        assert_eq!(one.observe_line(4, &last).unwrap(), Some(last.clone()));
        assert!(one.finish().is_ok());
        assert_eq!(two.observe_line(4, &last).unwrap(), Some(last));
        assert_eq!(two.finish(), Err(DeliveryReadError::Incomplete));
    }
    #[test]
    fn persisted_modern_cursor_rejects_legacy_or_missing_provenance() {
        let state = DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: "session".into(),
            next_line: 8,
        };
        let wire = serde_json::to_value(&state).unwrap();
        assert_eq!(
            wire,
            json!({"streamVersion":27,"sessionId":"session","nextLine":8})
        );
        assert_eq!(
            serde_json::from_value::<DeliverySessionState>(wire).unwrap(),
            state
        );
        for legacy in [
            json!({"sessionId":"session","streamIndex":8}),
            json!({"sessionId":"session","nextLine":8}),
            json!({"streamVersion":25,"sessionId":"session","nextLine":8}),
        ] {
            assert!(serde_json::from_value::<DeliverySessionState>(legacy).is_err());
        }
    }

    #[test]
    fn unknown_trailing_lines_and_position_markers_cover_without_fabricating_result() {
        let mut reader = crate::SessionLineReader::new(0);
        let mut projection = DeliveryProjection::new("session");
        for raw in [
            json!({"at":"time","facts":[admitted("d")]}),
            json!({"at":"time","facts":[{"type":"future.terminal","data":{}}]}),
            json!({"$eve":"heartbeat"}),
            json!({"$eve":"position","next":5}),
        ] {
            projection.apply_read(&reader.read(raw).unwrap()).unwrap();
        }
        assert_eq!(projection.next_line(), 5);
        assert_eq!(
            projection.result::<JsonValue>(&receipt("d")),
            Err(DeliveryReadError::Incomplete)
        );
    }
    #[test]
    fn partial_answer_settlement_preserves_sibling_and_its_immutable_waiting_result_after_replay() {
        let opened = |id: &str| {
            json!({"type":"interaction.opened","scope":{"turnId":"held-parent"},"data":{
                "interactionId":id,"subject":{"callId":format!("call-{id}")},"request":{"kind":"question","prompt":format!("Continue {id}?")}
            }})
        };
        let prefix = commit(vec![
            admitted("initial"),
            consumed("initial", "held-parent"),
            json!({"type":"turn.started","data":{"turnId":"held-parent","cause":{"deliveryId":"initial"},"follows":null}}),
            opened("a"),
            opened("b"),
        ]);
        let first = commit(vec![
            admitted("answer-a"),
            consumed("answer-a", "held-parent"),
            json!({"type":"response.submitted","data":{"responseId":"response-a","interactionId":"a","deliveryId":"answer-a","value":{"text":"yes"}}}),
            json!({"type":"response.admitted","data":{"responseId":"response-a"}}),
            json!({"type":"turn.paused","data":{"turnId":"held-parent","awaiting":[{"interactionId":"b"}]}}),
            json!({"type":"delivery.settled","data":{"deliveryId":"answer-a","outcome":"awaiting-input","turnId":"held-parent"}}),
        ]);
        let mut projection = DeliveryProjection::new("session");
        projection.apply_line(0, &prefix).unwrap();
        projection.apply_line(1, &first).unwrap();
        let waiting = projection
            .result::<JsonValue>(&receipt("answer-a"))
            .unwrap();
        assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
        assert_eq!(waiting.status, RequestStatus::AwaitingInput);
        assert!(!waiting.session_ended);
        assert_eq!(waiting.interactions.len(), 2);
        let submitted = waiting
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == "a")
            .unwrap();
        assert_eq!(submitted.status, "open");
        assert_eq!(
            submitted.answer,
            Some(json!({"interactionId":"a","text":"yes"}))
        );
        let sibling = waiting
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == "b")
            .unwrap();
        assert_eq!(sibling.turn_id.as_deref(), Some("held-parent"));
        assert_eq!(sibling.status, "open");
        assert_eq!(sibling.answer, None);
        assert!(
            !projection.apply_line(1, &first).unwrap(),
            "exact publication replay is read-only"
        );
        let foreign = commit(vec![
            json!({"type":"interaction.settled","scope":{"turnId":"foreign"},"data":{"interactionId":"b","outcome":"answered"}}),
        ]);
        assert!(projection.apply_line(2, &foreign).is_err());
        assert_eq!(projection.next_line(), 2);
        assert_eq!(
            projection
                .result::<JsonValue>(&receipt("answer-a"))
                .unwrap(),
            waiting
        );
        // A later actual decision may settle the interactions; forwarding did not invent it.
        let last = commit(vec![
            json!({"type":"interaction.settled","scope":{"turnId":"held-parent"},"data":{"interactionId":"a","outcome":"answered","response":{"text":"yes"}}}),
            admitted("answer-b"),
            consumed("answer-b", "held-parent"),
            json!({"type":"interaction.settled","scope":{"turnId":"held-parent"},"data":{"interactionId":"b","outcome":"answered"}}),
            json!({"type":"turn.settled","data":{"turnId":"held-parent","outcome":"completed","reply":[]}}),
            json!({"type":"delivery.settled","data":{"deliveryId":"answer-b","outcome":"handled","turnId":"held-parent"}}),
        ]);
        projection.apply_line(2, &last).unwrap();
        assert_eq!(
            projection
                .result::<JsonValue>(&receipt("answer-b"))
                .unwrap()
                .status,
            RequestStatus::Completed
        );
        assert_eq!(
            projection
                .result::<JsonValue>(&receipt("answer-a"))
                .unwrap(),
            waiting,
            "B's later completion cannot rewrite A's accepted rest result"
        );
        let mut cold = DeliveryProjection::new("session");
        for (index, line) in [prefix, first, last].iter().enumerate() {
            cold.apply_line(index as u64, line).unwrap();
        }
        assert_eq!(
            cold.result::<JsonValue>(&receipt("answer-a")).unwrap(),
            waiting
        );
    }

    #[test]
    fn malformed_consumed_history_leaves_projection_and_segment_at_the_original_line() {
        for history in [
            json!(null),
            json!([{"role":"system","text":"old"}]),
            json!([{"role":"user","text":42}]),
        ] {
            let mut wrong = consumed("one", "turn");
            wrong["data"]["history"] = history;
            let bad = commit(vec![admitted("one"), wrong]);
            let mut projection = DeliveryProjection::new("session");
            let mut segment = DeliverySegment::new(receipt("one"));
            assert!(projection.apply_line(0, &bad).is_err());
            assert_eq!(projection.next_line(), 0);
            assert!(segment.observe_line(0, &bad).is_err());
            assert!(!segment.is_complete());
            let good = commit(vec![
                admitted("one"),
                consumed("one", "turn"),
                json!({"type":"turn.settled","data":{"turnId":"turn","outcome":"completed","reply":[]}}),
                json!({"type":"delivery.settled","data":{"deliveryId":"one","turnId":"turn","outcome":"handled"}}),
            ]);
            projection.apply_line(0, &good).unwrap();
            assert_eq!(projection.next_line(), 1);
            assert_eq!(
                projection
                    .result::<JsonValue>(&receipt("one"))
                    .unwrap()
                    .outcome,
                DeliveryOutcome::Handled
            );
            assert!(segment.observe_line(0, &good).unwrap().is_some());
            assert!(segment.is_complete());
        }
    }
}
