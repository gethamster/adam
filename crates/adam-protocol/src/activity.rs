//! Best-effort activity batches and snapshots (`protocol/activity.ts`).

use serde::{Deserialize, Serialize};

use crate::json::js_length;

pub const MAX_ACTIVITY_EVENTS_PER_BATCH: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ActivityWorkKind {
    RootTurn,
    Subagent,
    RemoteAgent,
    Task,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityWorkPhase {
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityActionKind {
    Tool,
    Skill,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityActionPhase {
    Running,
    Completed,
    Failed,
    Rejected,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityBlockerKind {
    Approval,
    Authorization,
    Input,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityBlockerPhase {
    Blocked,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityWorkIdentityV1 {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    pub id: String,
    pub kind: ActivityWorkKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    pub root_session_id: String,
    pub root_turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Additive fields a newer writer recorded; eve's parser spreads the input (`...value`), so
    /// they survive parsing, persistence and routing verbatim.
    #[serde(flatten)]
    pub extra: crate::JsonObject,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingActivitySettlementV1 {
    pub entity_kind: ActivityEntityKind,
    pub event_id: String,
    /// One of the action/blocker/work phase vocabularies.
    pub outcome: String,
    pub settled_at: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityEntityKind {
    Action,
    Blocker,
    Work,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityWorkStateV1 {
    #[serde(flatten)]
    pub identity: ActivityWorkIdentityV1,
    pub phase: ActivityWorkPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_at: Option<String>,
    pub started_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityActionIdentityV1 {
    pub id: String,
    pub kind: ActivityActionKind,
    pub name: String,
    pub parent_work_id: String,
    pub root_turn_id: String,
    pub step_index: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityActionStateV1 {
    #[serde(flatten)]
    pub identity: ActivityActionIdentityV1,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub phase: ActivityActionPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_at: Option<String>,
    pub started_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityBlockerIdentityV1 {
    pub id: String,
    pub kind: ActivityBlockerKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_action_id: Option<String>,
    pub parent_work_id: String,
    pub root_turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityBlockerStateV1 {
    #[serde(flatten)]
    pub identity: ActivityBlockerIdentityV1,
    pub phase: ActivityBlockerPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_at: Option<String>,
    pub started_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ActivityEventV1 {
    #[serde(rename = "work.started")]
    WorkStarted {
        #[serde(rename = "eventId")]
        event_id: String,
        #[serde(rename = "startedAt")]
        started_at: String,
        work: ActivityWorkIdentityV1,
    },
    #[serde(rename = "work.settled")]
    WorkSettled {
        #[serde(rename = "eventId")]
        event_id: String,
        outcome: ActivityWorkPhase,
        #[serde(rename = "settledAt")]
        settled_at: String,
        #[serde(rename = "workId")]
        work_id: String,
    },
    #[serde(rename = "action.started")]
    ActionStarted {
        action: ActivityActionIdentityV1,
        #[serde(rename = "eventId")]
        event_id: String,
        #[serde(rename = "startedAt")]
        started_at: String,
    },
    #[serde(rename = "action.settled")]
    ActionSettled {
        #[serde(rename = "actionId")]
        action_id: String,
        #[serde(rename = "eventId")]
        event_id: String,
        outcome: ActivityActionPhase,
        #[serde(rename = "settledAt")]
        settled_at: String,
    },
    #[serde(rename = "action.label.updated")]
    ActionLabelUpdated {
        #[serde(rename = "actionId")]
        action_id: String,
        #[serde(rename = "eventId")]
        event_id: String,
        label: String,
    },
    #[serde(rename = "blocker.started")]
    BlockerStarted {
        blocker: ActivityBlockerIdentityV1,
        #[serde(rename = "eventId")]
        event_id: String,
        #[serde(rename = "startedAt")]
        started_at: String,
    },
    #[serde(rename = "blocker.settled")]
    BlockerSettled {
        #[serde(rename = "blockerId")]
        blocker_id: String,
        #[serde(rename = "eventId")]
        event_id: String,
        outcome: ActivityBlockerPhase,
        #[serde(rename = "settledAt")]
        settled_at: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityBatchV1 {
    pub events: Vec<ActivityEventV1>,
    pub version: ActivityVersion1,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ActivityVersion1;
impl Serialize for ActivityVersion1 {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u8(1)
    }
}
impl<'de> Deserialize<'de> for ActivityVersion1 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match u64::deserialize(d)? {
            1 => Ok(ActivityVersion1),
            other => Err(serde::de::Error::custom(format!(
                "unsupported activity version {other}"
            ))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivitySnapshotV1 {
    pub actions: std::collections::BTreeMap<String, ActivityActionStateV1>,
    pub blockers: std::collections::BTreeMap<String, ActivityBlockerStateV1>,
    pub pending_settlements: std::collections::BTreeMap<String, PendingActivitySettlementV1>,
    pub revision: u64,
    pub seen_event_ids: Vec<String>,
    pub version: ActivityVersion1,
    pub work: std::collections::BTreeMap<String, ActivityWorkStateV1>,
}

impl Default for ActivitySnapshotV1 {
    fn default() -> Self {
        Self {
            actions: Default::default(),
            blockers: Default::default(),
            pending_settlements: Default::default(),
            revision: 0,
            seen_event_ids: Vec::new(),
            version: ActivityVersion1,
            work: Default::default(),
        }
    }
}

type V = serde_json::Value;

fn is_bounded_string(value: Option<&V>) -> Option<&str> {
    value
        .and_then(V::as_str)
        .filter(|s| !s.is_empty() && js_length(s) <= 500)
}
fn is_identity(value: Option<&V>) -> Option<&str> {
    value
        .and_then(V::as_str)
        .filter(|s| !s.is_empty() && js_length(s) <= 1_000)
}
fn optional_identity(value: Option<&V>) -> Option<Option<String>> {
    match value {
        None | Some(V::Null) if value.is_none() => Some(None),
        None => Some(None),
        Some(v) => is_identity(Some(v)).map(|s| Some(s.to_string())),
    }
}
fn optional_bounded(value: Option<&V>) -> Option<Option<String>> {
    match value {
        None => Some(None),
        Some(v) => is_bounded_string(Some(v)).map(|s| Some(s.to_string())),
    }
}
fn has_only_keys(object: &serde_json::Map<String, V>, keys: &[&str]) -> bool {
    object.keys().all(|k| keys.contains(&k.as_str()))
}

pub fn parse_activity_work_identity_v1(value: &V) -> Option<ActivityWorkIdentityV1> {
    let object = value.as_object()?;
    let kind = match object.get("kind").and_then(V::as_str)? {
        "root-turn" => ActivityWorkKind::RootTurn,
        "subagent" => ActivityWorkKind::Subagent,
        "remote-agent" => ActivityWorkKind::RemoteAgent,
        "task" => ActivityWorkKind::Task,
        _ => return None,
    };
    Some(ActivityWorkIdentityV1 {
        call_id: optional_identity(object.get("callId"))?,
        id: is_identity(object.get("id"))?.to_string(),
        kind,
        label: optional_bounded(object.get("label"))?,
        name: optional_bounded(object.get("name"))?,
        parent_id: optional_identity(object.get("parentId"))?,
        root_session_id: is_identity(object.get("rootSessionId"))?.to_string(),
        root_turn_id: is_identity(object.get("rootTurnId"))?.to_string(),
        session_id: optional_identity(object.get("sessionId"))?,
        turn_id: optional_identity(object.get("turnId"))?,
        extra: object
            .iter()
            .filter(|(key, _)| !ACTIVITY_WORK_IDENTITY_KEYS.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    })
}

/// Fields [`ActivityWorkIdentityV1`] models; every other key is carried in `extra`.
const ACTIVITY_WORK_IDENTITY_KEYS: [&str; 10] = [
    "callId",
    "id",
    "kind",
    "label",
    "name",
    "parentId",
    "rootSessionId",
    "rootTurnId",
    "sessionId",
    "turnId",
];

/// Parses known lifecycle events while ignoring additive unknown event kinds.
pub fn parse_activity_batch_v1(value: &V) -> Option<ActivityBatchV1> {
    let object = value.as_object()?;
    if !has_only_keys(object, &["events", "version"]) || object.get("version") != Some(&V::from(1))
    {
        return None;
    }
    let raw_events = object.get("events")?.as_array()?;
    if raw_events.len() > MAX_ACTIVITY_EVENTS_PER_BATCH {
        return None;
    }
    let mut events = Vec::new();
    for candidate in raw_events {
        let record = candidate.as_object()?;
        is_bounded_string(record.get("kind"))?;
        match parse_known_event(record) {
            KnownEvent::Unknown => continue,
            KnownEvent::Invalid => return None,
            KnownEvent::Event(event) => events.push(event),
        }
    }
    Some(ActivityBatchV1 {
        events,
        version: ActivityVersion1,
    })
}

enum KnownEvent {
    Event(ActivityEventV1),
    Unknown,
    Invalid,
}

fn parse_known_event(value: &serde_json::Map<String, V>) -> KnownEvent {
    use KnownEvent::*;
    let kind = value.get("kind").and_then(V::as_str).unwrap_or("");
    macro_rules! req {
        ($e:expr) => {
            match $e {
                Some(v) => v,
                None => return Invalid,
            }
        };
    }
    match kind {
        "work.started" => {
            if !has_only_keys(value, &["eventId", "kind", "startedAt", "work"]) {
                return Invalid;
            }
            let work = req!(value.get("work").and_then(parse_activity_work_identity_v1));
            Event(ActivityEventV1::WorkStarted {
                event_id: req!(is_identity(value.get("eventId"))).to_string(),
                started_at: req!(is_bounded_string(value.get("startedAt"))).to_string(),
                work,
            })
        }
        "work.settled" => {
            if !has_only_keys(
                value,
                &["eventId", "kind", "outcome", "settledAt", "workId"],
            ) {
                return Invalid;
            }
            let outcome = match value.get("outcome").and_then(V::as_str) {
                Some("completed") => ActivityWorkPhase::Completed,
                Some("failed") => ActivityWorkPhase::Failed,
                Some("cancelled") => ActivityWorkPhase::Cancelled,
                _ => return Invalid,
            };
            Event(ActivityEventV1::WorkSettled {
                event_id: req!(is_identity(value.get("eventId"))).to_string(),
                outcome,
                settled_at: req!(is_bounded_string(value.get("settledAt"))).to_string(),
                work_id: req!(is_identity(value.get("workId"))).to_string(),
            })
        }
        "action.started" => {
            if !has_only_keys(value, &["action", "eventId", "kind", "startedAt"]) {
                return Invalid;
            }
            let action = req!(value.get("action").and_then(parse_action_identity));
            Event(ActivityEventV1::ActionStarted {
                action,
                event_id: req!(is_identity(value.get("eventId"))).to_string(),
                started_at: req!(is_bounded_string(value.get("startedAt"))).to_string(),
            })
        }
        "action.settled" => {
            if !has_only_keys(
                value,
                &["actionId", "eventId", "kind", "outcome", "settledAt"],
            ) {
                return Invalid;
            }
            let outcome = match value.get("outcome").and_then(V::as_str) {
                Some("completed") => ActivityActionPhase::Completed,
                Some("failed") => ActivityActionPhase::Failed,
                Some("rejected") => ActivityActionPhase::Rejected,
                Some("cancelled") => ActivityActionPhase::Cancelled,
                _ => return Invalid,
            };
            Event(ActivityEventV1::ActionSettled {
                action_id: req!(is_identity(value.get("actionId"))).to_string(),
                event_id: req!(is_identity(value.get("eventId"))).to_string(),
                outcome,
                settled_at: req!(is_bounded_string(value.get("settledAt"))).to_string(),
            })
        }
        "action.label.updated" => {
            if !has_only_keys(value, &["actionId", "eventId", "kind", "label"]) {
                return Invalid;
            }
            Event(ActivityEventV1::ActionLabelUpdated {
                action_id: req!(is_identity(value.get("actionId"))).to_string(),
                event_id: req!(is_identity(value.get("eventId"))).to_string(),
                label: req!(is_bounded_string(value.get("label"))).to_string(),
            })
        }
        "blocker.started" => {
            if !has_only_keys(value, &["blocker", "eventId", "kind", "startedAt"]) {
                return Invalid;
            }
            let blocker = req!(value.get("blocker").and_then(parse_blocker_identity));
            Event(ActivityEventV1::BlockerStarted {
                blocker,
                event_id: req!(is_identity(value.get("eventId"))).to_string(),
                started_at: req!(is_bounded_string(value.get("startedAt"))).to_string(),
            })
        }
        "blocker.settled" => {
            if !has_only_keys(
                value,
                &["blockerId", "eventId", "kind", "outcome", "settledAt"],
            ) {
                return Invalid;
            }
            let outcome = match value.get("outcome").and_then(V::as_str) {
                Some("completed") => ActivityBlockerPhase::Completed,
                Some("cancelled") => ActivityBlockerPhase::Cancelled,
                Some("failed") => ActivityBlockerPhase::Failed,
                _ => return Invalid,
            };
            Event(ActivityEventV1::BlockerSettled {
                blocker_id: req!(is_identity(value.get("blockerId"))).to_string(),
                event_id: req!(is_identity(value.get("eventId"))).to_string(),
                outcome,
                settled_at: req!(is_bounded_string(value.get("settledAt"))).to_string(),
            })
        }
        _ => Unknown,
    }
}

fn parse_action_identity(value: &V) -> Option<ActivityActionIdentityV1> {
    let object = value.as_object()?;
    if !has_only_keys(
        object,
        &[
            "id",
            "kind",
            "name",
            "parentWorkId",
            "rootTurnId",
            "stepIndex",
        ],
    ) {
        return None;
    }
    let kind = match object.get("kind").and_then(V::as_str)? {
        "tool" => ActivityActionKind::Tool,
        "skill" => ActivityActionKind::Skill,
        _ => return None,
    };
    Some(ActivityActionIdentityV1 {
        id: is_identity(object.get("id"))?.to_string(),
        kind,
        name: is_bounded_string(object.get("name"))?.to_string(),
        parent_work_id: is_identity(object.get("parentWorkId"))?.to_string(),
        root_turn_id: is_identity(object.get("rootTurnId"))?.to_string(),
        step_index: object.get("stepIndex")?.as_u64()?,
    })
}

fn parse_blocker_identity(value: &V) -> Option<ActivityBlockerIdentityV1> {
    let object = value.as_object()?;
    if !has_only_keys(
        object,
        &[
            "id",
            "kind",
            "label",
            "parentActionId",
            "parentWorkId",
            "rootTurnId",
        ],
    ) {
        return None;
    }
    let kind = match object.get("kind").and_then(V::as_str)? {
        "approval" => ActivityBlockerKind::Approval,
        "authorization" => ActivityBlockerKind::Authorization,
        "input" => ActivityBlockerKind::Input,
        _ => return None,
    };
    Some(ActivityBlockerIdentityV1 {
        id: is_identity(object.get("id"))?.to_string(),
        kind,
        label: optional_bounded(object.get("label"))?,
        parent_action_id: optional_identity(object.get("parentActionId"))?,
        parent_work_id: is_identity(object.get("parentWorkId"))?.to_string(),
        root_turn_id: is_identity(object.get("rootTurnId"))?.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn work_identity_keeps_additive_fields_verbatim_through_parse_and_serde() {
        let activity = json!({
            "id": "work",
            "kind": "task",
            "rootSessionId": "root",
            "rootTurnId": "turn",
            "futureActivity": { "label": "Alice's research" },
        });
        let parsed = parse_activity_work_identity_v1(&activity).expect("parses");
        assert_eq!(
            parsed.extra["futureActivity"],
            json!({ "label": "Alice's research" })
        );
        assert_eq!(serde_json::to_value(&parsed).unwrap(), activity);
        let decoded: ActivityWorkIdentityV1 = serde_json::from_value(activity.clone()).unwrap();
        assert_eq!(decoded, parsed);

        let batch = json!({
            "version": 1,
            "events": [{"eventId": "e1", "kind": "work.started", "startedAt": "t", "work": activity}],
        });
        let routed = parse_activity_batch_v1(&batch).expect("batch parses");
        assert_eq!(
            serde_json::to_value(&routed).unwrap()["events"][0]["work"]["futureActivity"],
            json!({ "label": "Alice's research" })
        );
    }

    #[test]
    fn parses_known_events_and_skips_unknown_kinds() {
        let batch = json!({
            "version": 1,
            "events": [
                {"eventId": "e1", "kind": "work.started", "startedAt": "t", "work": {"id": "w1", "kind": "root-turn", "rootSessionId": "s", "rootTurnId": "t"}},
                {"eventId": "e2", "kind": "future.kind", "anything": true},
                {"actionId": "a1", "eventId": "e3", "kind": "action.label.updated", "label": "Working"}
            ]
        });
        let parsed = parse_activity_batch_v1(&batch).unwrap();
        assert_eq!(parsed.events.len(), 2);
        assert_eq!(
            serde_json::to_value(&parsed).unwrap()["events"][0]["kind"],
            "work.started"
        );
        assert!(parse_activity_batch_v1(&json!({"version": 2, "events": []})).is_none());
        assert!(
            parse_activity_batch_v1(&json!({"version": 1, "events": [], "extra": 1})).is_none()
        );
        assert!(parse_activity_batch_v1(&json!({"version": 1, "events": [{"kind": "work.started", "eventId": "e", "startedAt": "t", "work": {"id": "w"}}]})).is_none());
    }
}
