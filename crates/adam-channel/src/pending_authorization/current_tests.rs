use super::*;
use crate::delivery::{DeliveryRuntimeError, SessionLineReadOptions, SessionLineStream};
use crate::runtime::{ResolvedContinuation, RunHandle, RunInput, Runtime};
use crate::session::{SessionHandleMetadata, create_session};
use crate::testing::RecordingRuntime;
use adam_protocol::{SessionCommand, SessionCommandResult};
use bytes::Bytes;
use futures::stream;
use serde_json::{Value, json};
use std::sync::Arc;

enum Tail {
    Index(i64),
    Unsupported,
    Unavailable,
}
struct CurrentRuntime {
    legacy: RecordingRuntime,
    tail: Tail,
    lines: Vec<Bytes>,
}
#[async_trait::async_trait]
impl Runtime for CurrentRuntime {
    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        self.legacy.create_session(input).await
    }
    async fn dispatch_continuation(
        &self,
        token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.legacy.dispatch_continuation(token, command).await
    }
    async fn dispatch_session(
        &self,
        id: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.legacy.dispatch_session(id, command).await
    }
    async fn resolve_continuation(
        &self,
        token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        self.legacy.resolve_continuation(token).await
    }
    async fn get_event_stream(
        &self,
        id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.legacy.get_event_stream(id, options).await
    }
    async fn get_stream_tail_index(&self, id: &str) -> Result<i64, BoxError> {
        self.legacy.get_stream_tail_index(id).await
    }
    async fn get_event_snapshot(
        &self,
        id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.legacy.get_event_snapshot(id, options).await
    }
    async fn get_session_line_tail(&self, _: &str) -> Result<i64, BoxError> {
        match self.tail {
            Tail::Index(index) => Ok(index),
            Tail::Unsupported => Err(Box::new(DeliveryRuntimeError::UnsupportedSession)),
            Tail::Unavailable => Err("current history unavailable".into()),
        }
    }
    async fn get_session_lines(
        &self,
        _: &str,
        options: SessionLineReadOptions,
    ) -> Result<SessionLineStream, BoxError> {
        let start = usize::try_from(options.start_index.unwrap_or(0)).unwrap();
        // The real source follows writes. A lookup must stop at the previously captured tail.
        Ok(stream::iter(
            self.lines
                .iter()
                .skip(start)
                .cloned()
                .map(Ok)
                .collect::<Vec<_>>(),
        )
        .chain(stream::pending())
        .boxed())
    }
}
fn commit(facts: Value) -> Bytes {
    serde_json::to_vec(&json!({"at":"2026-01-01T00:00:00.000Z","facts":facts}))
        .unwrap()
        .into()
}
fn settlement(id: &str, outcome: &str) -> Value {
    json!({"type":"interaction.settled","scope":{"taskId":"task"},"data":{"interactionId":id,"outcome":outcome}})
}
async fn lookup(
    lines: Vec<Bytes>,
    tail: Tail,
) -> Result<Option<AuthorizationRequiredData>, BoxError> {
    lookup_attempts(lines, tail, &["own"]).await
}
async fn lookup_attempts(
    lines: Vec<Bytes>,
    tail: Tail,
    attempts: &[&str],
) -> Result<Option<AuthorizationRequiredData>, BoxError> {
    let events = attempts.iter().map(|attempt| serde_json::from_value(json!({"type":"authorization.required","data":{"name":"drive","attemptId":attempt,"description":"connect","sequence":0,"stepIndex":0,"turnId":"original"}})).unwrap()).collect();
    let runtime = Arc::new(CurrentRuntime {
        legacy: RecordingRuntime {
            session_events: Some(events),
            ..Default::default()
        },
        tail,
        lines,
    });
    find_pending_authorization(
        &create_session("session-1", runtime, SessionHandleMetadata::default()),
        |_| true,
    )
    .await
}

#[tokio::test]
async fn a_current_settled_newest_prompt_preserves_an_older_active_own_attempt() {
    let active = lookup_attempts(
        vec![commit(json!([settlement("own", "withdrawn")]))],
        Tail::Index(0),
        &["older", "own"],
    )
    .await
    .unwrap()
    .expect("older active sign-in was hidden by its settled sibling");
    assert_eq!(active.attempt_id.as_deref(), Some("older"));
}

#[tokio::test]
async fn current_task_settlement_retires_an_otherwise_uncompleted_private_attempt() {
    for outcome in ["accepted", "declined", "expired", "failed", "withdrawn"] {
        let lines = vec![commit(json!([settlement("own", outcome)]))];
        assert!(
            lookup(lines, Tail::Index(0)).await.unwrap().is_none(),
            "current {outcome} left a private challenge active"
        );
    }
}

#[tokio::test]
async fn captured_current_tail_ignores_future_settlements_and_foreign_attempts() {
    let lines = vec![
        commit(json!([{"type":"future.unknown","data":{}}])),
        Bytes::from_static(b"{\"progress\":{\"type\":\"future.progress\",\"data\":{}}}"),
        commit(json!([settlement("other", "withdrawn")])),
        commit(json!([settlement("own", "withdrawn")])),
    ];
    assert!(lookup(lines, Tail::Index(2)).await.unwrap().is_some());
}

#[tokio::test]
async fn unavailable_or_invalid_current_history_never_falls_back_to_private_legacy_data() {
    for (lines, tail) in [
        (vec![], Tail::Unavailable),
        (vec![], Tail::Index(-2)),
        (vec![Bytes::from_static(b"not json")], Tail::Index(0)),
        (
            vec![Bytes::from_static(b"{\"$eve\":\"heartbeat\"}")],
            Tail::Index(0),
        ),
        (
            vec![commit(
                json!([{"type":"interaction.settled","data":{"outcome":"withdrawn"}}]),
            )],
            Tail::Index(0),
        ),
        (
            vec![commit(json!([settlement("other", "withdrawn")]))],
            Tail::Index(1),
        ),
    ] {
        // The truncated live source is bounded by the existing five-second lookup deadline.
        assert!(lookup(lines, tail).await.is_err());
    }
}

#[tokio::test]
async fn absent_current_profile_preserves_the_native_legacy_private_attempt() {
    assert!(lookup(vec![], Tail::Unsupported).await.unwrap().is_some());
}

#[tokio::test]
async fn current_window_keeps_physical_positions_and_rejects_excessive_bytes() {
    let mut lines = vec![commit(json!([])); 502];
    lines[501] = commit(json!([settlement("own", "withdrawn")]));
    assert!(lookup(lines, Tail::Index(501)).await.unwrap().is_none());
    assert!(
        lookup(
            vec![commit(
                json!([{"type":"future.large","data":{"text":"x".repeat(4*1024*1024)}}])
            )],
            Tail::Index(0)
        )
        .await
        .is_err()
    );
}
