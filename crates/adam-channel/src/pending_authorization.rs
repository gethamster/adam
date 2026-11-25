//! Recent, completion-aware lookup for private connection sign-in reveals.

use adam_protocol::{AuthorizationRequiredData, GetEventStreamOptions, StreamEventBody};
use futures::StreamExt;

use crate::BoxError;
use crate::runtime::EventStream;
use crate::session::Session;

const PENDING_AUTHORIZATION_WINDOW: i64 = 500;

mod current;

#[cfg(test)]
#[path = "pending_authorization/current_tests.rs"]
mod current_tests;

/// Returns the newest matching sign-in whose exact attempt and owning session remain open.
///
/// Only the recent raw-chunk window is read. Any read, parse, timeout or decoded-event budget
/// failure rejects the whole lookup: a partial read could miss a later completion.
#[allow(
    clippy::disallowed_methods,
    reason = "bounded private lookup runs outside workflow bodies"
)]
pub async fn find_pending_authorization(
    session: &Session,
    matches: impl Fn(&AuthorizationRequiredData) -> bool,
) -> Result<Option<AuthorizationRequiredData>, BoxError> {
    let lookup = async {
        let stream = session
            .get_event_snapshot(GetEventStreamOptions {
                start_index: Some(-PENDING_AUTHORIZATION_WINDOW),
            })
            .await?;
        let pending = read_pending(&session.id, stream, matches).await?;
        let retired = if pending
            .iter()
            .any(|event| event.attempt_id.as_deref().is_some_and(|id| !id.is_empty()))
        {
            current::settled_attempts(session).await?
        } else {
            Default::default()
        };
        Ok(pending.into_iter().rev().find(|event| {
            event
                .attempt_id
                .as_ref()
                .is_none_or(|id| !retired.contains(id))
        }))
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), lookup)
        .await
        .map_err(|_| -> BoxError { "Pending authorization lookup timed out.".into() })?
}

async fn read_pending(
    session_id: &str,
    mut stream: EventStream,
    matches: impl Fn(&AuthorizationRequiredData) -> bool,
) -> Result<Vec<AuthorizationRequiredData>, BoxError> {
    let mut pending = Vec::<AuthorizationRequiredData>::new();
    let mut ended = false;
    let mut count = 0;
    while let Some(event) = stream.next().await {
        count += 1;
        if count > PENDING_AUTHORIZATION_WINDOW {
            return Err("Pending authorization lookup exceeded its event budget.".into());
        }
        match event?.body {
            StreamEventBody::SessionCompleted => {
                ended = true;
                pending.clear();
            }
            StreamEventBody::SessionFailed(event) if event.session_id == session_id => {
                ended = true;
                pending.clear();
            }
            StreamEventBody::AuthorizationRequired(event) if !ended && matches(&event) => {
                pending.retain(|active| {
                    active.name != event.name || active.attempt_id != event.attempt_id
                });
                pending.push(event);
            }
            StreamEventBody::AuthorizationCompleted(event) => {
                pending.retain(|active| {
                    active.name != event.name || active.attempt_id != event.attempt_id
                });
            }
            _ => {}
        }
    }
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::StreamEvent;
    use futures::stream;
    use serde_json::json;

    fn required(name: &str, attempt: Option<&str>) -> StreamEvent {
        serde_json::from_value(json!({"type":"authorization.required","data":{
            "description":"connect", "name":name, "attemptId":attempt,
            "sequence":0,"stepIndex":0,"turnId":"turn"
        }}))
        .unwrap()
    }
    fn completed(name: &str, attempt: Option<&str>, outcome: &str) -> StreamEvent {
        serde_json::from_value(json!({"type":"authorization.completed","data":{
            "name":name, "attemptId":attempt,"outcome":outcome,
            "sequence":0,"stepIndex":0,"turnId":"turn"
        }}))
        .unwrap()
    }
    async fn lookup(events: Vec<StreamEvent>) -> Option<AuthorizationRequiredData> {
        read_pending(
            "session",
            stream::iter(events.into_iter().map(Ok)).boxed(),
            |_| true,
        )
        .await
        .unwrap()
        .pop()
    }

    #[tokio::test]
    async fn every_completion_outcome_retires_the_exact_attempt_including_legacy_none() {
        for outcome in ["authorized", "declined", "failed", "timed-out"] {
            for attempt in [None, Some("attempt")] {
                assert!(
                    lookup(vec![
                        required("notion", attempt),
                        completed("notion", attempt, outcome)
                    ])
                    .await
                    .is_none()
                );
            }
        }
    }

    #[tokio::test]
    async fn interleaved_names_attempts_and_repeated_requirements_preserve_the_newest_active_match()
    {
        let first = required("notion", Some("first"));
        let second = required("notion", Some("second"));
        let other = required("other", Some("second"));
        let events = vec![
            first.clone(),
            second,
            other,
            completed("notion", Some("second"), "authorized"),
        ];
        assert_eq!(lookup(events.clone()).await.unwrap().name, "other");
        let found = read_pending(
            "session",
            stream::iter(events.into_iter().map(Ok)).boxed(),
            |event| event.name == "notion",
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
        assert_eq!(found.attempt_id.as_deref(), Some("first"));
        let found = lookup(vec![
            first.clone(),
            required("other", Some("second")),
            first,
        ])
        .await
        .unwrap();
        assert_eq!(found.name, "notion");
    }

    #[tokio::test]
    async fn session_termination_retires_private_signins_without_reopening_from_late_events() {
        for terminal in [
            serde_json::from_value::<StreamEvent>(json!({"type":"session.completed"})).unwrap(),
            serde_json::from_value(json!({"type":"session.failed","data":{
                "code":"FAILED","message":"failed","sessionId":"session"
            }}))
            .unwrap(),
        ] {
            for later in [false, true] {
                let mut events = vec![required("notion", Some("first")), terminal.clone()];
                if later {
                    events.push(required("other", Some("late")));
                }
                assert!(
                    lookup(events).await.is_none(),
                    "ended session exposed a sign-in"
                );
            }
        }
    }

    #[tokio::test]
    async fn turn_end_and_foreign_session_failure_do_not_retire_background_signins() {
        for event in [
            json!({"type":"turn.completed","data":{"sequence":0,"turnId":"turn"}}),
            json!({"type":"turn.cancelled","data":{"sequence":0,"turnId":"turn"}}),
            json!({"type":"turn.failed","data":{"sequence":0,"turnId":"turn","code":"FAILED","message":"failed"}}),
            json!({"type":"session.failed","data":{"code":"FAILED","message":"failed","sessionId":"other-session"}}),
        ] {
            let active = lookup(vec![
                required("notion", Some("first")),
                serde_json::from_value(event).unwrap(),
            ])
            .await
            .unwrap();
            assert_eq!(active.attempt_id.as_deref(), Some("first"));
        }
    }

    #[tokio::test]
    async fn read_error_or_over_budget_never_returns_a_partial_active_attempt() {
        let stream = stream::iter([
            Ok(required("notion", Some("first"))),
            Err("owned read failure".into()),
        ])
        .boxed();
        assert!(read_pending("session", stream, |_| true).await.is_err());
        let events = (0..501).map(|_| Ok(required("notion", Some("first"))));
        assert!(
            read_pending("session", stream::iter(events).boxed(), |_| true)
                .await
                .is_err()
        );
        let events = (0..500).map(|_| Ok(required("notion", Some("first"))));
        assert!(
            read_pending("session", stream::iter(events).boxed(), |_| true)
                .await
                .unwrap()
                .pop()
                .is_some()
        );
    }
}
