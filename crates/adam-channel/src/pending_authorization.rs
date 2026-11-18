//! Recent, completion-aware lookup for private connection sign-in reveals.

use adam_protocol::{AuthorizationRequiredData, GetEventStreamOptions, StreamEventBody};
use futures::StreamExt;

use crate::BoxError;
use crate::runtime::EventStream;
use crate::session::Session;

const PENDING_AUTHORIZATION_WINDOW: i64 = 500;

/// Returns the newest matching sign-in whose exact `(name, attempt_id)` has not completed.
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
        read_pending(stream, matches).await
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), lookup)
        .await
        .map_err(|_| -> BoxError { "Pending authorization lookup timed out.".into() })?
}

async fn read_pending(
    mut stream: EventStream,
    matches: impl Fn(&AuthorizationRequiredData) -> bool,
) -> Result<Option<AuthorizationRequiredData>, BoxError> {
    let mut pending = Vec::<AuthorizationRequiredData>::new();
    let mut count = 0;
    while let Some(event) = stream.next().await {
        count += 1;
        if count > PENDING_AUTHORIZATION_WINDOW {
            return Err("Pending authorization lookup exceeded its event budget.".into());
        }
        match event?.body {
            StreamEventBody::AuthorizationRequired(event) if matches(&event) => {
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
    Ok(pending.pop())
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
        read_pending(stream::iter(events.into_iter().map(Ok)).boxed(), |_| true)
            .await
            .unwrap()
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
        let found = read_pending(stream::iter(events.into_iter().map(Ok)).boxed(), |event| {
            event.name == "notion"
        })
        .await
        .unwrap()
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
    async fn read_error_or_over_budget_never_returns_a_partial_active_attempt() {
        let stream = stream::iter([
            Ok(required("notion", Some("first"))),
            Err("owned read failure".into()),
        ])
        .boxed();
        assert!(read_pending(stream, |_| true).await.is_err());
        let events = (0..501).map(|_| Ok(required("notion", Some("first"))));
        assert!(
            read_pending(stream::iter(events).boxed(), |_| true)
                .await
                .is_err()
        );
        let events = (0..500).map(|_| Ok(required("notion", Some("first"))));
        assert!(
            read_pending(stream::iter(events).boxed(), |_| true)
                .await
                .unwrap()
                .is_some()
        );
    }
}
