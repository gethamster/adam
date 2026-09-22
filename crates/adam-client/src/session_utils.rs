//! Reduces one turn's protocol events into client-facing lifecycle state (`client/session-utils.ts`).

use std::collections::BTreeMap;

use adam_protocol::connection::ConnectionAuthorizationChallenge;
use adam_protocol::input::InputRequest;
use adam_protocol::message::{AuthorizationOutcome, StreamEvent, StreamEventBody};

/// A connection authorization challenge that remains unresolved at a turn boundary.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingAuthorization {
    pub authorization: Option<ConnectionAuthorizationChallenge>,
    pub description: String,
    pub name: String,
    pub webhook_url: Option<String>,
}

/// How a turn ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnStatus {
    Completed,
    Failed,
    Waiting,
}

impl TurnStatus {
    /// The wire value eve's client uses (`client/session-utils.ts`'s `"completed" | "failed" |
    /// "waiting"` union) — `Debug`'s `PascalCase` variant name is a Rust-ism callers must not
    /// leak into anything eve-facing (a JSON payload, a log line another tool parses, …).
    pub fn as_str(&self) -> &'static str {
        match self {
            TurnStatus::Completed => "completed",
            TurnStatus::Failed => "failed",
            TurnStatus::Waiting => "waiting",
        }
    }
}

impl std::fmt::Display for TurnStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Canonical projection of the lifecycle state represented by one turn's events.
#[derive(Clone, Debug, Default)]
pub struct TurnEventSummary {
    pub boundary: Option<StreamEventBody>,
    pub failure: Option<StreamEventBody>,
    pub input_requests: Vec<InputRequest>,
    pub message: Option<String>,
    pub pending_authorizations: Vec<PendingAuthorization>,
    pub status: Option<TurnStatus>,
}

/// Reduces one turn's protocol events into their client-facing lifecycle state.
pub fn summarize_turn_events(events: &[StreamEvent]) -> TurnEventSummary {
    let mut boundary: Option<StreamEventBody> = None;
    let mut failure: Option<StreamEventBody> = None;
    let mut message: Option<String> = None;
    let mut input_requests = Vec::new();
    let mut pending_authorizations: BTreeMap<String, PendingAuthorization> = BTreeMap::new();

    for event in events {
        if event.is_current_turn_boundary_event() {
            boundary = Some(event.body.clone());
        }
        if event.is_turn_failure_event() {
            failure = Some(event.body.clone());
        }
        if let StreamEventBody::MessageCompleted(data) = &event.body {
            let is_final =
                data.finish_reason != adam_protocol::message::AssistantStepFinishReason::ToolCalls;
            if is_final {
                message = data.message.clone();
            }
        }
        match &event.body {
            StreamEventBody::InputRequested(data) => {
                input_requests.extend(data.requests.iter().cloned());
            }
            StreamEventBody::AuthorizationRequired(data) => {
                pending_authorizations.insert(
                    data.name.clone(),
                    PendingAuthorization {
                        authorization: data.authorization.clone(),
                        description: data.description.clone(),
                        name: data.name.clone(),
                        webhook_url: data.webhook_url.clone(),
                    },
                );
            }
            StreamEventBody::AuthorizationCompleted(data) => {
                pending_authorizations.remove(&data.name);
            }
            _ => {}
        }
    }

    let status = boundary.as_ref().map(|b| match b {
        StreamEventBody::SessionWaiting(_) => TurnStatus::Waiting,
        StreamEventBody::SessionFailed(_) => TurnStatus::Failed,
        _ => TurnStatus::Completed,
    });

    TurnEventSummary {
        boundary,
        failure,
        input_requests,
        message,
        pending_authorizations: pending_authorizations.into_values().collect(),
        status,
    }
}

/// Collects one segment of an event stream through its current-turn boundary.
pub async fn collect_turn_events<S>(mut stream: std::pin::Pin<&mut S>) -> Vec<StreamEvent>
where
    S: futures::Stream<Item = StreamEvent>,
{
    use futures::StreamExt;
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        let boundary = event.is_current_turn_boundary_event();
        events.push(event);
        if boundary {
            break;
        }
    }
    events
}

/// Tracks authorization challenges that remain pending, keyed by connection name.
pub fn update_pending_authorizations(
    pending: &mut std::collections::BTreeSet<String>,
    event: &StreamEvent,
) {
    match &event.body {
        StreamEventBody::AuthorizationRequired(data) if data.webhook_url.is_some() => {
            pending.insert(data.name.clone());
        }
        StreamEventBody::AuthorizationCompleted(data) => {
            pending.remove(&data.name);
        }
        _ => {}
    }
}

/// Convenience re-export used by callers that only need to branch on the outcome enum.
pub type AuthOutcome = AuthorizationOutcome;

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::message::EventMeta;

    fn meta() -> Option<EventMeta> {
        Some(EventMeta {
            at: "2026-01-01T00:00:00Z".into(),
            id: None,
            delivery_ids: None,
        })
    }

    /// `client/session-utils.ts`'s status union is `"completed" | "failed" | "waiting"`;
    /// `TurnStatus`'s `Debug` output (`"Completed"`, …) must never leak into anything
    /// eve-facing — see `agent/tools/call_child.rs` in the `agent-basic-runtime` fixture, which
    /// used to serialize `result.status` with `format!("{:?}", ..)` and broke the
    /// `runtime/recursive-client-result` eval's `"status":"waiting"` assertion.
    #[test]
    fn as_str_matches_eves_lowercase_wire_values() {
        assert_eq!(TurnStatus::Completed.as_str(), "completed");
        assert_eq!(TurnStatus::Failed.as_str(), "failed");
        assert_eq!(TurnStatus::Waiting.as_str(), "waiting");
        assert_eq!(TurnStatus::Waiting.to_string(), "waiting");
    }

    #[test]
    fn summarizes_a_completed_turn_with_its_final_message() {
        let events = vec![
            StreamEvent {
                body: StreamEventBody::MessageCompleted(
                    adam_protocol::message::MessageCompletedData {
                        finish_reason: adam_protocol::message::AssistantStepFinishReason::Stop,
                        message: Some("hi".into()),
                        sequence: 1,
                        step_index: 0,
                        turn_id: "t1".into(),
                    },
                ),
                meta: meta(),
            },
            StreamEvent {
                body: StreamEventBody::SessionCompleted,
                meta: meta(),
            },
        ];
        let summary = summarize_turn_events(&events);
        assert_eq!(summary.message.as_deref(), Some("hi"));
        assert_eq!(summary.status, Some(TurnStatus::Completed));
    }

    #[test]
    fn a_waiting_boundary_reports_waiting_status() {
        let events = vec![StreamEvent {
            body: StreamEventBody::SessionWaiting(adam_protocol::message::SessionWaitingData {
                continuation_token: "s1".into(),
                wait: adam_protocol::message::NextUserMessageWait,
            }),
            meta: meta(),
        }];
        let summary = summarize_turn_events(&events);
        assert_eq!(summary.status, Some(TurnStatus::Waiting));
    }
}
