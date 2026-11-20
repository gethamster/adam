//! Results of session control commands and their HTTP response shapes
//! (`protocol/{cancel-turn,clear-session,compact-session,reset-session}.ts`, `channel/types.ts`).

use serde::{Deserialize, Serialize};

use crate::True;

/// Result of requesting cooperative turn cancellation. Both statuses are successful.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum CancelTurnResult {
    Accepted {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    NoActiveTurn,
}

/// Successful standard turn-cancellation response (`CancelTurnResult & { ok: true }`), strict.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CancelTurnResponse {
    pub result: CancelTurnResult,
}

impl Serialize for CancelTurnResponse {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = s.serialize_map(None)?;
        map.serialize_entry("ok", &True)?;
        match &self.result {
            CancelTurnResult::Accepted { session_id } => {
                map.serialize_entry("sessionId", session_id)?;
                map.serialize_entry("status", "accepted")?;
            }
            CancelTurnResult::NoActiveTurn => map.serialize_entry("status", "no_active_turn")?,
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for CancelTurnResponse {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = serde_json::Value::deserialize(d)?;
        let object = value
            .as_object()
            .ok_or_else(|| D::Error::custom("expected an object"))?;
        if object.get("ok") != Some(&serde_json::Value::Bool(true)) {
            return Err(D::Error::custom("expected ok: true"));
        }
        match object.get("status").and_then(serde_json::Value::as_str) {
            Some("accepted") => {
                if !object
                    .keys()
                    .all(|k| matches!(k.as_str(), "ok" | "sessionId" | "status"))
                {
                    return Err(D::Error::custom("unexpected key"));
                }
                let session_id = object
                    .get("sessionId")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| D::Error::custom("sessionId must be a non-empty string"))?;
                Ok(CancelTurnResponse {
                    result: CancelTurnResult::Accepted {
                        session_id: session_id.to_string(),
                    },
                })
            }
            Some("no_active_turn") => {
                if !object.keys().all(|k| matches!(k.as_str(), "ok" | "status")) {
                    return Err(D::Error::custom("unexpected key"));
                }
                Ok(CancelTurnResponse {
                    result: CancelTurnResult::NoActiveTurn,
                })
            }
            other => Err(D::Error::custom(format!("invalid status {other:?}"))),
        }
    }
}

/// Result of queueing manual context compaction / clear for a session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SessionMaintenanceResult {
    Accepted {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    NoActiveSession,
}

pub type CompactSessionResult = SessionMaintenanceResult;
pub type ClearSessionResult = SessionMaintenanceResult;

/// Successful response of the compact and clear routes (`{ ok: true } & result`). Unknown keys are
/// tolerated (eve's zod schema is non-strict here).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionMaintenanceResponse {
    pub result: SessionMaintenanceResult,
}

pub type CompactResponse = SessionMaintenanceResponse;
pub type ClearResponse = SessionMaintenanceResponse;

impl Serialize for SessionMaintenanceResponse {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = s.serialize_map(None)?;
        map.serialize_entry("ok", &True)?;
        match &self.result {
            SessionMaintenanceResult::Accepted { session_id } => {
                map.serialize_entry("sessionId", session_id)?;
                map.serialize_entry("status", "accepted")?;
            }
            SessionMaintenanceResult::NoActiveSession => {
                map.serialize_entry("status", "no_active_session")?
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for SessionMaintenanceResponse {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = serde_json::Value::deserialize(d)?;
        let object = value
            .as_object()
            .ok_or_else(|| D::Error::custom("expected an object"))?;
        if object.get("ok") != Some(&serde_json::Value::Bool(true)) {
            return Err(D::Error::custom("expected ok: true"));
        }
        match object.get("status").and_then(serde_json::Value::as_str) {
            Some("accepted") => {
                let session_id = object
                    .get("sessionId")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| D::Error::custom("sessionId must be a non-empty string"))?;
                Ok(Self {
                    result: SessionMaintenanceResult::Accepted {
                        session_id: session_id.to_string(),
                    },
                })
            }
            Some("no_active_session") => Ok(Self {
                result: SessionMaintenanceResult::NoActiveSession,
            }),
            other => Err(D::Error::custom(format!("invalid status {other:?}"))),
        }
    }
}

/// Result of terminally retiring a session. The reset status stays wire compatible.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ResetSessionResult {
    Reset {
        #[serde(rename = "previousSessionId")]
        previous_session_id: String,
    },
    NoActiveSession,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResetResponse {
    pub result: ResetSessionResult,
}

/// Result of ending a Session; retains the reset wire status and previousSessionId.
pub type EndSessionResult = ResetSessionResult;
/// Response of the end route, with the existing reset response encoding.
pub type EndResponse = ResetResponse;

impl Serialize for ResetResponse {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = s.serialize_map(None)?;
        map.serialize_entry("ok", &True)?;
        match &self.result {
            ResetSessionResult::Reset {
                previous_session_id,
            } => {
                map.serialize_entry("previousSessionId", previous_session_id)?;
                map.serialize_entry("status", "reset")?;
            }
            ResetSessionResult::NoActiveSession => {
                map.serialize_entry("status", "no_active_session")?
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for ResetResponse {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = serde_json::Value::deserialize(d)?;
        let object = value
            .as_object()
            .ok_or_else(|| D::Error::custom("expected an object"))?;
        if object.get("ok") != Some(&serde_json::Value::Bool(true)) {
            return Err(D::Error::custom("expected ok: true"));
        }
        match object.get("status").and_then(serde_json::Value::as_str) {
            Some("reset") => {
                let previous = object
                    .get("previousSessionId")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        D::Error::custom("previousSessionId must be a non-empty string")
                    })?;
                Ok(Self {
                    result: ResetSessionResult::Reset {
                        previous_session_id: previous.to_string(),
                    },
                })
            }
            Some("no_active_session") => Ok(Self {
                result: ResetSessionResult::NoActiveSession,
            }),
            other => Err(D::Error::custom(format!("invalid status {other:?}"))),
        }
    }
}

/// Result of a `send` command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SessionSendCommandResult {
    Accepted {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(
            rename = "deliveryId",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        delivery_id: Option<String>,
        /// Optional committed inbox acknowledgement. Validate its exact session before credit;
        /// missing or malformed evidence never reverses acceptance or permits resending work.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::delivery_receipt::deserialize_optional_receipt"
        )]
        receipt: Option<crate::AcceptedDeliveryReceipt>,
    },
    /// The workflow exists but its inbox is not yet available; no delivery was accepted.
    SessionNotActive {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retryable: Option<bool>,
    },
}

/// Result of any session command, discriminated by the command kind that produced it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionCommandResult {
    Send(SessionSendCommandResult),
    Cancel(CancelTurnResult),
    Compact(CompactSessionResult),
    Clear(ClearSessionResult),
    Reset(ResetSessionResult),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn optional_inbox_receipt_never_rejects_an_accepted_send() {
        for evidence in [
            json!(null),
            json!(false),
            json!({}),
            json!({"sessionId":"child","receiptId":""}),
            json!({"sessionId":"child","receiptId":"event\n1"}),
            json!({"sessionId":"child","receiptId":"a".repeat(257)}),
            json!({"sessionId":"child","receiptId":"event","unknown":true}),
        ] {
            let result: SessionSendCommandResult = serde_json::from_value(json!({
                "ok":true,"status":"accepted","sessionId":"child","receipt":evidence
            }))
            .expect("malformed evidence does not reverse successful acceptance");
            assert!(matches!(
                result,
                SessionSendCommandResult::Accepted { receipt: None, .. }
            ));
        }
        let old: SessionSendCommandResult = serde_json::from_value(json!({
            "status":"accepted","sessionId":"child"
        }))
        .unwrap();
        assert_eq!(
            serde_json::to_value(old).unwrap(),
            json!({"status":"accepted","sessionId":"child"})
        );
        let current: SessionSendCommandResult = serde_json::from_value(json!({
            "status":"accepted","sessionId":"child",
            "receipt":{"sessionId":"child","receiptId":"actual-event"}
        }))
        .unwrap();
        let SessionSendCommandResult::Accepted {
            receipt: Some(receipt),
            ..
        } = current
        else {
            panic!("valid native acknowledgement evidence")
        };
        assert!(receipt.belongs_to("child"));
        assert!(!receipt.belongs_to("different-child"));
    }

    #[test]
    fn end_keeps_the_retirement_response_encoding() {
        for value in [
            json!({"ok":true,"status":"reset","previousSessionId":"session-a"}),
            json!({"ok":true,"status":"no_active_session"}),
        ] {
            let response: EndResponse = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(response).unwrap(), value);
        }
        for invalid in [
            json!({"status":"reset","previousSessionId":"session-a"}),
            json!({"ok":true,"status":"reset","previousSessionId":""}),
            json!({"ok":true,"status":"ended","sessionId":"session-a"}),
        ] {
            assert!(serde_json::from_value::<EndResponse>(invalid).is_err());
        }
    }

    #[test]
    fn cancel_turn_response_is_strict() {
        assert!(
            serde_json::from_value::<CancelTurnResponse>(
                json!({"ok": true, "sessionId": "session-1", "status": "accepted"})
            )
            .is_ok()
        );
        assert!(
            serde_json::from_value::<CancelTurnResponse>(
                json!({"ok": true, "status": "no_active_turn"})
            )
            .is_ok()
        );
        assert!(
            serde_json::from_value::<CancelTurnResponse>(
                json!({"ok": true, "sessionId": "session-1", "status": "no_active_turn"})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<CancelTurnResponse>(
                json!({"ok": true, "sessionId": "session-1", "status": "cancelling"})
            )
            .is_err()
        );
        let value = serde_json::to_value(CancelTurnResponse {
            result: CancelTurnResult::Accepted {
                session_id: "s".into(),
            },
        })
        .unwrap();
        assert_eq!(
            value,
            json!({"ok": true, "sessionId": "s", "status": "accepted"})
        );
    }

    #[test]
    fn maintenance_responses_accept_both_outcomes_and_require_a_session_id() {
        let accepted: SessionMaintenanceResponse = serde_json::from_value(
            json!({"ok": true, "sessionId": "sess_1", "status": "accepted"}),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(&accepted).unwrap(),
            json!({"ok": true, "sessionId": "sess_1", "status": "accepted"})
        );
        let none: SessionMaintenanceResponse =
            serde_json::from_value(json!({"ok": true, "status": "no_active_session"})).unwrap();
        assert_eq!(
            serde_json::to_value(&none).unwrap(),
            json!({"ok": true, "status": "no_active_session"})
        );
        assert!(
            serde_json::from_value::<SessionMaintenanceResponse>(
                json!({"ok": true, "status": "accepted"})
            )
            .is_err()
        );
        let reset: ResetResponse = serde_json::from_value(
            json!({"ok": true, "previousSessionId": "p", "status": "reset"}),
        )
        .unwrap();
        assert_eq!(
            reset.result,
            ResetSessionResult::Reset {
                previous_session_id: "p".into()
            }
        );
    }
}
