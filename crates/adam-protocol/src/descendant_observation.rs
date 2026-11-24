//! Bounded descendant coordinates and exact committed child openings for read-only observation.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Maximum ancestry depth accepted by the current descendant observation protocol.
pub const DESCENDANT_MAX_DEPTH: usize = 8;
/// Identifies the local or composed observation independently of transport retries.
pub const EVE_OBSERVATION_KEY_HEADER: &str = "x-eve-observation-key";
const MAX_PATH_LENGTH: usize = 4096;
const MAX_SESSION_ID_LENGTH: usize = 256;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// Caller-supplied coordinates; the owning server must verify the committed opening.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DescendantHop {
    pub session_id: String,
    pub position: u64,
}

/// Invalid paths cannot trigger history reads or credential resolution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid descendant path")]
pub struct InvalidDescendantPath;

/// Parses the current bounded path; extra object fields do not become authority.
///
/// # Errors
/// Rejects missing, malformed, oversized, empty or nonintegral coordinates.
pub fn parse_descendant_path(
    raw: Option<&str>,
) -> Result<Vec<DescendantHop>, InvalidDescendantPath> {
    let raw = raw.ok_or(InvalidDescendantPath)?;
    if raw.encode_utf16().count() > MAX_PATH_LENGTH {
        return Err(InvalidDescendantPath);
    }
    let value: Value = serde_json::from_str(raw).map_err(|_| InvalidDescendantPath)?;
    let hops = value
        .as_array()
        .filter(|h| !h.is_empty() && h.len() <= DESCENDANT_MAX_DEPTH)
        .ok_or(InvalidDescendantPath)?;
    hops.iter()
        .map(|hop| {
            let session_id = hop["sessionId"]
                .as_str()
                .filter(|s| !s.is_empty() && s.encode_utf16().count() <= MAX_SESSION_ID_LENGTH)
                .ok_or(InvalidDescendantPath)?;
            let position = hop["position"]
                .as_f64()
                .filter(|p| {
                    p.is_finite() && *p >= 0.0 && *p <= MAX_SAFE_INTEGER && p.fract() == 0.0
                })
                .ok_or(InvalidDescendantPath)?;
            Ok(DescendantHop {
                session_id: session_id.into(),
                position: position as u64,
            })
        })
        .collect()
}

/// One local session retains the same observation identity across readers.
pub fn local_observation_key(session_id: &str) -> String {
    serde_json::to_string(&["local", session_id]).expect("observation key serializes")
}

/// A verified recorded opening; it still requires root authorization and a supported stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedChild {
    pub call_id: Option<String>,
    pub stream: String,
}

/// Matches only the requested committed slot; later or unrelated openings cannot substitute.
/// Duplicate current introductions are invalid rather than an ambiguous delegation proof.
pub fn recorded_child(record: &Value, child_session_id: &str) -> Option<RecordedChild> {
    match crate::classify_session_line(record.clone()) {
        crate::SessionLineRecord::Commit(line) => {
            let mut matches = line.facts.iter().filter(|fact| {
                fact["type"] == "child.opened"
                    && fact["data"]["sessionId"].as_str() == Some(child_session_id)
            });
            let child = matches.next()?;
            if matches.next().is_some() {
                None
            } else {
                current_child(child, child_session_id)
            }
        }
        crate::SessionLineRecord::Progress(_) => None,
        crate::SessionLineRecord::Invalid(_) if record["type"] == "agent.started" => {
            let data = &record["data"];
            if data["sessionId"].as_str()? != child_session_id {
                return None;
            }
            Some(RecordedChild {
                call_id: Some(data["callId"].as_str()?.into()),
                stream: data["streamPath"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("/eve/v1/session/{child_session_id}/stream")),
            })
        }
        _ => None,
    }
}

fn current_child(fact: &Value, session_id: &str) -> Option<RecordedChild> {
    if fact["type"] != "child.opened" || fact["data"]["sessionId"].as_str()? != session_id {
        return None;
    }
    let data = &fact["data"];
    let owner = data["owner"].as_object()?;
    let call = owner.get("callId").and_then(Value::as_str);
    let task = owner.get("taskId").and_then(Value::as_str);
    if call.is_none() == task.is_none() {
        return None;
    }
    Some(RecordedChild {
        call_id: call.map(str::to_owned),
        stream: data["stream"].as_str()?.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn bounded_paths_accept_safe_numeric_positions_and_discard_extra_authority() {
        assert_eq!(
            parse_descendant_path(Some(
                r#"[{"sessionId":"child","position":1.0,"owner":"forged"}]"#
            ))
            .unwrap(),
            vec![DescendantHop {
                session_id: "child".into(),
                position: 1
            }]
        );
        for value in [
            Value::Null,
            json!([]),
            json!([{"sessionId":"","position":0}]),
            json!([{"sessionId":"c","position":-1}]),
            json!([{"sessionId":"c","position":0.5}]),
            json!([{"sessionId":"c","position":9007199254740992_u64}]),
            json!([{"sessionId":"x".repeat(257),"position":0}]),
            json!(vec![json!({"sessionId":"c","position":0}); 9]),
        ] {
            assert!(
                parse_descendant_path(Some(&value.to_string())).is_err(),
                "{value}"
            );
        }
        assert!(parse_descendant_path(None).is_err());
        assert!(parse_descendant_path(Some(&" ".repeat(4097))).is_err());
    }
    #[test]
    fn exact_openings_reject_unrelated_progress_and_duplicate_proofs() {
        let opened = json!({"type":"child.opened","data":{"sessionId":"child","owner":{"callId":"call"},"stream":"/eve/v1/session/child/stream"}});
        let current = json!({"at":"a","facts":[{"type":"unknown"},opened]});
        let old = json!({"type":"agent.started","data":{"sessionId":"child","callId":"call"}});
        let expected = Some(RecordedChild {
            call_id: Some("call".into()),
            stream: "/eve/v1/session/child/stream".into(),
        });
        assert_eq!(recorded_child(&current, "child"), expected);
        assert_eq!(recorded_child(&old, "child"), expected);
        for record in [
            json!({"at":"a","facts":[opened.clone(),opened.clone()]}),
            json!({"progress":opened}),
            json!({"type":"message.received","data":{"sessionId":"child","callId":"call"}}),
            json!({"at":"a","facts":[{"type":"child.opened","data":{"sessionId":"child","owner":{"callId":"a","taskId":"b"},"stream":"/eve/v1/session/child/stream"}}]}),
        ] {
            assert!(recorded_child(&record, "child").is_none());
        }
        assert!(recorded_child(&current, "other").is_none());
        assert_eq!(local_observation_key("child"), r#"["local","child"]"#);
    }
}
