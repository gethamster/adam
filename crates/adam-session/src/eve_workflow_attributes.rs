//! Workflow attributes and the session title (`execution/eve-workflow-attributes.ts`).
//!
//! Workflow runs carry a small plaintext attribute set so a session can be found by its lineage
//! without reading its stream. Names are kept verbatim so recorded fixtures still match.

use std::collections::BTreeMap;

use adam_context::key_names::*;
use adam_protocol::{JsonObject, JsonValue, UserContent};

/// Longest session title derived from an opening message.
pub const MAX_SESSION_TITLE_LENGTH: usize = 80;

/// Reserved attribute names.
pub const TITLE_ATTRIBUTE: &str = "$eve.title";
pub const SESSION_ID_ATTRIBUTE: &str = "eve.sessionId";
pub const ROOT_SESSION_ID_ATTRIBUTE: &str = "eve.rootSessionId";
pub const PARENT_SESSION_ID_ATTRIBUTE: &str = "eve.parentSessionId";
pub const PARENT_TURN_ID_ATTRIBUTE: &str = "eve.parentTurnId";
pub const PARENT_CALL_ID_ATTRIBUTE: &str = "eve.parentCallId";
pub const CHANNEL_REQUEST_ID_ATTRIBUTE: &str = "eve.channelRequestId";

/// Derives the workflow title from the opening message: its first line, trimmed and clipped.
pub fn derive_session_title(message: &UserContent) -> Option<String> {
    let text = match message {
        UserContent::Text(text) => text.clone(),
        other => adam_protocol::summarize_user_content(other),
    };
    let first_line = text.lines().find(|line| !line.trim().is_empty())?.trim();
    if first_line.is_empty() {
        return None;
    }
    Some(clip(first_line))
}

fn clip(value: &str) -> String {
    if value.chars().count() <= MAX_SESSION_TITLE_LENGTH {
        return value.to_string();
    }
    let clipped: String = value.chars().take(MAX_SESSION_TITLE_LENGTH - 1).collect();
    format!("{}…", clipped.trim_end())
}

/// Reads the root session id recorded on a serialized context.
pub fn read_root_session_id(serialized_context: &JsonObject) -> Option<String> {
    let parent = serialized_context.get("eve.parentSession")?;
    parent
        .get("rootSessionId")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

/// Reads the inbound channel request id recorded on a serialized context.
pub fn read_channel_request_id(serialized_context: &JsonObject) -> Option<String> {
    serialized_context
        .get("eve.channelRequestId")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

/// Parent lineage recorded on a serialized context.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParentLineage {
    pub call_id: Option<String>,
    pub root_session_id: Option<String>,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
}

/// Reads the parent lineage a delegated session carries.
pub fn read_parent_lineage(serialized_context: &JsonObject) -> ParentLineage {
    let Some(parent) = serialized_context.get("eve.parentSession") else {
        return ParentLineage::default();
    };
    let read = |key: &str| {
        parent
            .get(key)
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    };
    ParentLineage {
        call_id: read("callId"),
        root_session_id: read("rootSessionId"),
        session_id: read("sessionId"),
        turn_id: parent
            .get("turn")
            .and_then(|turn| turn.get("id"))
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    }
}

/// Builds the attribute set for one root session run.
pub fn build_session_attributes(
    session_id: &str,
    serialized_context: &JsonObject,
) -> BTreeMap<String, String> {
    let mut attributes = BTreeMap::new();
    attributes.insert(SESSION_ID_ATTRIBUTE.to_string(), session_id.to_string());
    if let Some(title) = serialized_context
        .get("eve.sessionTitle")
        .and_then(JsonValue::as_str)
    {
        attributes.insert(TITLE_ATTRIBUTE.to_string(), title.to_string());
    }
    if let Some(request_id) = read_channel_request_id(serialized_context) {
        attributes.insert(CHANNEL_REQUEST_ID_ATTRIBUTE.to_string(), request_id);
    }
    attributes
}

/// Builds the attribute set for a delegated child run.
pub fn build_subagent_root_attributes(
    session_id: &str,
    lineage: &ParentLineage,
    serialized_context: &JsonObject,
) -> BTreeMap<String, String> {
    let mut attributes = build_session_attributes(session_id, serialized_context);
    if let Some(root) = lineage
        .root_session_id
        .clone()
        .or_else(|| lineage.session_id.clone())
    {
        attributes.insert(ROOT_SESSION_ID_ATTRIBUTE.to_string(), root);
    }
    if let Some(parent) = &lineage.session_id {
        attributes.insert(PARENT_SESSION_ID_ATTRIBUTE.to_string(), parent.clone());
    }
    if let Some(turn) = &lineage.turn_id {
        attributes.insert(PARENT_TURN_ID_ATTRIBUTE.to_string(), turn.clone());
    }
    if let Some(call) = &lineage.call_id {
        attributes.insert(PARENT_CALL_ID_ATTRIBUTE.to_string(), call.clone());
    }
    attributes
}

/// Keeps the channel slot name in one place for callers that inspect serialized contexts.
pub const CHANNEL_SLOT: &str = CHANNEL_CONTEXT_KEY_NAME;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn derives_a_title_from_the_first_nonempty_line() {
        assert_eq!(
            derive_session_title(&UserContent::text("\n  Ship the release  \nmore")),
            Some("Ship the release".to_string())
        );
        assert_eq!(derive_session_title(&UserContent::text("   ")), None);
    }

    #[test]
    fn clips_a_long_title() {
        let title = derive_session_title(&UserContent::text("a".repeat(200))).unwrap();
        assert_eq!(title.chars().count(), MAX_SESSION_TITLE_LENGTH);
        assert!(title.ends_with('…'));
    }

    #[test]
    fn reads_the_parent_lineage() {
        let mut ctx = JsonObject::new();
        ctx.insert(
            "eve.parentSession".into(),
            json!({
                "callId": "c1",
                "rootSessionId": "root",
                "sessionId": "parent",
                "turn": { "id": "turn_1", "sequence": 0 }
            }),
        );
        let lineage = read_parent_lineage(&ctx);
        assert_eq!(lineage.call_id.as_deref(), Some("c1"));
        assert_eq!(lineage.root_session_id.as_deref(), Some("root"));
        assert_eq!(lineage.session_id.as_deref(), Some("parent"));
        assert_eq!(lineage.turn_id.as_deref(), Some("turn_1"));
        assert_eq!(read_root_session_id(&ctx).as_deref(), Some("root"));
    }

    #[test]
    fn builds_the_attribute_sets() {
        let mut ctx = JsonObject::new();
        ctx.insert("eve.sessionTitle".into(), json!("Ship it"));
        ctx.insert("eve.channelRequestId".into(), json!("req_1"));
        let attributes = build_session_attributes("sess_1", &ctx);
        assert_eq!(attributes[TITLE_ATTRIBUTE], "Ship it");
        assert_eq!(attributes[SESSION_ID_ATTRIBUTE], "sess_1");
        assert_eq!(attributes[CHANNEL_REQUEST_ID_ATTRIBUTE], "req_1");
        let child = build_subagent_root_attributes(
            "sess_2",
            &ParentLineage {
                call_id: Some("c1".into()),
                root_session_id: Some("root".into()),
                session_id: Some("parent".into()),
                turn_id: Some("turn_1".into()),
            },
            &ctx,
        );
        assert_eq!(child[ROOT_SESSION_ID_ATTRIBUTE], "root");
        assert_eq!(child[PARENT_SESSION_ID_ATTRIBUTE], "parent");
    }
}
