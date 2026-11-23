//! Small helpers shared by [`crate::eve_agent_store`] (`client/eve-agent-store-helpers.ts`).

use std::sync::atomic::{AtomicU64, Ordering};

use adam_protocol::message::StreamEvent;
use adam_protocol::user_content::{UserContent, UserContentPart};

use crate::session_utils::{PendingAuthorizations, WaitingOn, WorkProjection};

pub fn is_settled_session_tail(events: &[StreamEvent]) -> bool {
    let Some(tail) = events.last() else {
        return false;
    };
    if tail.is_current_turn_boundary_event()
        && !matches!(tail.body, adam_protocol::StreamEventBody::SessionWaiting(_))
    {
        return true;
    }
    if !tail.is_current_turn_boundary_event()
        && !matches!(
            tail.body,
            adam_protocol::StreamEventBody::InputRequested(_)
                | adam_protocol::StreamEventBody::InputResolved(_)
                | adam_protocol::StreamEventBody::ApprovalSettled(_)
        )
    {
        return false;
    }
    let mut work = WorkProjection::default();
    for event in events {
        work.observe(&event.body);
    }
    if work.is_input_pause(&tail.body) {
        return collect_pending_authorizations(events).is_empty();
    }
    if !tail.is_current_turn_boundary_event() {
        return false;
    }
    if !matches!(tail.body, adam_protocol::StreamEventBody::SessionWaiting(_)) {
        return true;
    }
    collect_pending_authorizations(events).is_empty() && work.waiting() != Some(WaitingOn::Work)
}

pub fn collect_pending_authorizations(
    events: &[StreamEvent],
) -> std::collections::BTreeSet<String> {
    let mut pending = PendingAuthorizations::default();
    for event in events {
        pending.update(event);
    }
    pending.provider_names()
}

static SUBMISSION_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Generates a locally unique submission id. eve prefers `crypto.randomUUID()` and falls back to
/// a counter; adam always uses the counter, since it has no ambient UUID source in this crate.
pub fn create_submission_id() -> String {
    let next = SUBMISSION_SEQUENCE.fetch_add(1, Ordering::SeqCst) + 1;
    format!("submission_{next}")
}

pub fn summarize_user_content(message: &UserContent) -> String {
    match message {
        UserContent::Text(text) => text.clone(),
        UserContent::Parts(parts) => {
            let mut lines = Vec::new();
            for part in parts {
                match part {
                    UserContentPart::Text { text, .. } => lines.push(text.clone()),
                    UserContentPart::File { filename, .. } => {
                        lines.push(match filename {
                            Some(name) => format!("[file: {name}]"),
                            None => "[file]".to_string(),
                        });
                    }
                    UserContentPart::Image { .. } => {}
                }
            }
            lines.join("\n")
        }
    }
}

pub fn to_terminal_stream_failure_error(
    event: &StreamEvent,
) -> Option<crate::client_error::ClientError> {
    match &event.body {
        adam_protocol::message::StreamEventBody::SessionFailed(data) => Some(
            crate::client_error::ClientError::new(0, data.message.clone(), Vec::new()),
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submission_ids_are_unique_and_monotonic() {
        let a = create_submission_id();
        let b = create_submission_id();
        assert_ne!(a, b);
    }

    #[test]
    fn summarizes_text_and_file_parts() {
        let content = UserContent::Parts(vec![
            UserContentPart::Text {
                text: "hi".into(),
                provider_options: None,
            },
            UserContentPart::File {
                data: adam_protocol::user_content::FileData::Text("x".into()),
                filename: Some("a.png".into()),
                media_type: "image/png".into(),
                provider_options: None,
            },
        ]);
        assert_eq!(summarize_user_content(&content), "hi\n[file: a.png]");
    }
}

/// Updates busy state only from a whole installed modern line.
pub(crate) fn update_delivery_pending(
    pending: &mut std::collections::HashSet<String>,
    read: &adam_protocol::session_lines::MaterializedSessionLine,
) {
    for fact in &read.facts {
        let Some(id) = fact
            .record
            .data
            .get("deliveryId")
            .and_then(serde_json::Value::as_str)
        else {
            continue;
        };
        match fact.record.record_type.as_str() {
            "delivery.admitted" => {
                pending.insert(id.into());
            }
            "delivery.settled" => {
                pending.remove(id);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod current_authorization_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn current_authorization_saved_tail_retains_the_remaining_attempt() {
        let event = |kind: &str, data: serde_json::Value| {
            serde_json::from_value::<StreamEvent>(json!({"type":kind,"data":data})).unwrap()
        };
        let mut events = Vec::new();
        for id in ["first", "second"] {
            events.push(event("authorization.required",json!({"name":"service","description":id,"attemptId":id,"webhookUrl":format!("https://fixture.invalid/{id}"),"sequence":0,"stepIndex":0,"turnId":"owner"})));
        }
        events.push(event("authorization.completed",json!({"name":"service","attemptId":"first","outcome":"authorized","sequence":0,"stepIndex":0,"turnId":"owner"})));
        events.push(event(
            "session.waiting",
            json!({"continuationToken":"session","wait":"next-user-message"}),
        ));
        assert_eq!(
            collect_pending_authorizations(&events),
            std::collections::BTreeSet::from(["service".into()])
        );
        assert!(!is_settled_session_tail(&events));
        events.push(serde_json::from_value(json!({"type":"session.completed"})).unwrap());
        assert!(is_settled_session_tail(&events));
        assert!(
            collect_pending_authorizations(&events).is_empty(),
            "a terminal session has no answerable attempts"
        );
    }
}
