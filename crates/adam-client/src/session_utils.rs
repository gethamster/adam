//! Reduces one turn's protocol events into client-facing lifecycle state (`client/session-utils.ts`).

use adam_protocol::connection::ConnectionAuthorizationChallenge;
use adam_protocol::input::InputRequest;
use adam_protocol::message::{AuthorizationOutcome, StreamEvent, StreamEventBody};

mod current_work;
pub(crate) use current_work::WorkProjection;
pub use current_work::{CurrentWork, RuntimeCallWork, WaitingOn};

mod pending_authorizations;
use pending_authorizations::AuthorizationIdentity;
pub(crate) use pending_authorizations::PendingAuthorizations;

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
    pub work: CurrentWork,
    pub boundary: Option<StreamEventBody>,
    pub failure: Option<StreamEventBody>,
    pub input_requests: Vec<InputRequest>,
    pub message: Option<String>,
    pub pending_authorizations: Vec<PendingAuthorization>,
    pub status: Option<TurnStatus>,
}

#[derive(Clone)]
struct PendingInput {
    request: InputRequest,
    sequence: u64,
    step_index: u64,
    turn_id: String,
}
impl PendingInput {
    fn has_origin(&self, sequence: u64, step_index: u64, turn_id: &str) -> bool {
        self.sequence == sequence && self.step_index == step_index && self.turn_id == turn_id
    }
}
#[derive(Clone)]
struct PendingSignIn {
    identity: AuthorizationIdentity,
    pending: PendingAuthorization,
}
impl PendingSignIn {
    fn matches(&self, name: &str, attempt: Option<&str>, sequence: u64, turn_id: &str) -> bool {
        self.identity.matches(name, attempt, sequence, turn_id)
    }
}

/// Incremental summary of admitted native events, reusable when an answer resumes prior work.
#[derive(Clone, Default)]
pub(crate) struct TurnEventProjection {
    pub(crate) work: WorkProjection,
    boundary: Option<StreamEventBody>,
    failure: Option<StreamEventBody>,
    message: Option<String>,
    input_requests: Vec<PendingInput>,
    pending_authorizations: Vec<PendingSignIn>,
}
impl TurnEventProjection {
    pub(crate) fn observe(&mut self, event: &StreamEvent) {
        let Self {
            work,
            boundary,
            failure,
            message,
            input_requests,
            pending_authorizations,
        } = self;
        work.observe(&event.body);
        if event.is_current_turn_boundary_event() {
            *boundary = Some(event.body.clone());
        }
        if event.is_turn_failure_event() {
            *failure = Some(event.body.clone());
        }
        if let StreamEventBody::MessageCompleted(data) = &event.body {
            let is_final =
                data.finish_reason != adam_protocol::message::AssistantStepFinishReason::ToolCalls;
            if is_final {
                *message = data.message.clone();
            }
        }
        match &event.body {
            StreamEventBody::InputRequested(data) => {
                for request in &data.requests {
                    let pending = PendingInput {
                        request: request.clone(),
                        sequence: data.sequence,
                        step_index: data.step_index,
                        turn_id: data.turn_id.clone(),
                    };
                    match input_requests
                        .iter_mut()
                        .find(|entry| entry.request.request_id == request.request_id)
                    {
                        Some(entry) => *entry = pending,
                        None => input_requests.push(pending),
                    }
                }
            }
            StreamEventBody::InputResolved(data) => {
                input_requests.retain(|entry| {
                    !entry.has_origin(data.sequence, data.step_index, &data.turn_id)
                        || !data.resolutions.iter().any(|resolution| {
                            resolution.request_id == entry.request.request_id
                                && resolution.kind == entry.request.kind
                        })
                });
            }
            StreamEventBody::ApprovalSettled(data) => {
                input_requests.retain(|entry| {
                    entry.request.kind != adam_protocol::InputRequestKind::ToolApproval
                        || entry.request.request_id != data.request_id
                        || !entry.has_origin(data.sequence, data.step_index, &data.turn_id)
                });
            }
            StreamEventBody::AuthorizationRequired(data) => {
                let pending = PendingSignIn {
                    identity: AuthorizationIdentity::required(data),
                    pending: PendingAuthorization {
                        authorization: data.authorization.clone(),
                        description: data.description.clone(),
                        name: data.name.clone(),
                        webhook_url: data.webhook_url.clone(),
                    },
                };
                match pending_authorizations.iter_mut().find(|entry| {
                    entry.matches(
                        &data.name,
                        data.attempt_id.as_deref(),
                        data.sequence,
                        &data.turn_id,
                    )
                }) {
                    Some(entry) => *entry = pending,
                    None => pending_authorizations.push(pending),
                }
            }
            StreamEventBody::AuthorizationCompleted(data) => {
                pending_authorizations.retain(|entry| {
                    !entry.matches(
                        &data.name,
                        data.attempt_id.as_deref(),
                        data.sequence,
                        &data.turn_id,
                    )
                });
            }
            StreamEventBody::SessionCompleted | StreamEventBody::SessionFailed(_) => {
                input_requests.clear();
                pending_authorizations.clear();
            }
            _ => {}
        }
    }
    pub(crate) fn summary(self) -> TurnEventSummary {
        let Self {
            work,
            boundary,
            failure,
            message,
            input_requests,
            pending_authorizations,
        } = self;

        let current_status = work.observed().then(|| work.status());
        let work = work.snapshot();
        let status = current_status.unwrap_or_else(|| {
            boundary
                .as_ref()
                .map(|b| match b {
                    StreamEventBody::SessionWaiting(_) => TurnStatus::Waiting,
                    StreamEventBody::SessionFailed(_) => TurnStatus::Failed,
                    _ => TurnStatus::Completed,
                })
                .or_else(|| {
                    (!input_requests.is_empty()
                        || !pending_authorizations.is_empty()
                        || work.waiting == Some(WaitingOn::Work))
                    .then_some(TurnStatus::Waiting)
                })
        });

        TurnEventSummary {
            work,
            boundary,
            failure,
            input_requests: input_requests
                .into_iter()
                .map(|entry| entry.request)
                .collect(),
            message,
            pending_authorizations: pending_authorizations
                .into_iter()
                .map(|entry| entry.pending)
                .collect(),
            status,
        }
    }
}

/// Reduces one turn's protocol events into their client-facing lifecycle state.
pub fn summarize_turn_events(events: &[StreamEvent]) -> TurnEventSummary {
    let mut projection = TurnEventProjection::default();
    for event in events {
        projection.observe(event);
    }
    projection.summary()
}

/// Collects one segment of an event stream through its current-turn boundary.
pub async fn collect_turn_events<S>(mut stream: std::pin::Pin<&mut S>) -> Vec<StreamEvent>
where
    S: futures::Stream<Item = StreamEvent>,
{
    use futures::StreamExt;
    let mut events = Vec::new();
    let mut work = WorkProjection::default();
    while let Some(event) = stream.next().await {
        work.observe(&event.body);
        let boundary = event.is_current_turn_boundary_event() || work.is_input_pause(&event.body);
        events.push(event);
        if boundary {
            break;
        }
    }
    events
}

/// Tracks authorization challenges that remain pending, keyed by connection name.
/// Name-level convenience projection. Native Session/Store boundaries retain full attempt identity.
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

/// Ports of eve `client/session-utils.test.ts`.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use serde_json::json;

    fn events(values: Vec<serde_json::Value>) -> Vec<StreamEvent> {
        values
            .into_iter()
            .map(|value| serde_json::from_value(value).unwrap())
            .collect()
    }
    fn event_data() -> serde_json::Value {
        json!({"sequence": 1, "stepIndex": 0, "turnId": "turn_1"})
    }
    fn with(extra: serde_json::Value) -> serde_json::Value {
        let mut data = event_data();
        for (key, value) in extra.as_object().unwrap() {
            data[key] = value.clone();
        }
        data
    }
    fn waiting() -> serde_json::Value {
        json!({"type": "session.waiting", "data": {"continuationToken": "session-id", "wait": "next-user-message"}})
    }

    #[test]
    fn projects_the_complete_waiting_turn_lifecycle_in_one_pass() {
        let request = json!({
            "action": {"callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "bash"},
            "kind": "tool-approval",
            "display": "confirmation",
            "options": [{"id": "approve", "label": "Approve"}],
            "prompt": "Approve?",
            "requestId": "request_1",
        });
        let summary = summarize_turn_events(&events(vec![
            json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "Working on it", "sequence": 1, "stepIndex": 0, "turnId": "turn_1"}}),
            json!({"type": "input.requested", "data": with(json!({"requests": [request.clone()]}))}),
            json!({"type": "authorization.required", "data": with(json!({"description": "Sign in", "name": "linear", "webhookUrl": "https://auth"}))}),
            waiting(),
        ]));

        assert!(matches!(
            summary.boundary,
            Some(StreamEventBody::SessionWaiting(_))
        ));
        let requests = serde_json::to_value(&summary.input_requests).unwrap();
        assert_eq!(requests.as_array().unwrap().len(), 1);
        for key in [
            "kind",
            "display",
            "options",
            "prompt",
            "requestId",
            "action",
        ] {
            assert_eq!(requests[0][key], request[key], "{key}");
        }
        assert_eq!(summary.message.as_deref(), Some("Working on it"));
        assert_eq!(
            summary.pending_authorizations,
            vec![PendingAuthorization {
                authorization: None,
                description: "Sign in".into(),
                name: "linear".into(),
                webhook_url: Some("https://auth".into()),
            }]
        );
        assert_eq!(summary.status, Some(TurnStatus::Waiting));
    }

    #[test]
    fn removes_completed_authorizations_and_retains_the_final_turn_failure() {
        let summary = summarize_turn_events(&events(vec![
            json!({"type": "authorization.required", "data": with(json!({"description": "Sign in", "name": "linear"}))}),
            json!({"type": "authorization.completed", "data": with(json!({"name": "linear", "outcome": "authorized"}))}),
            json!({"type": "turn.failed", "data": {"code": "provider_error", "message": "Unavailable", "sequence": 2, "turnId": "turn_1"}}),
            waiting(),
        ]));

        match summary.failure {
            Some(StreamEventBody::TurnFailed(data)) => assert_eq!(data.message, "Unavailable"),
            other => panic!("expected turn.failed, got {other:?}"),
        }
        assert!(summary.pending_authorizations.is_empty());
        assert_eq!(summary.status, Some(TurnStatus::Waiting));
    }

    #[tokio::test]
    async fn stops_at_the_current_turn_boundary() {
        let stream = futures::stream::iter(events(vec![
            waiting(),
            json!({"type": "session.completed"}),
        ]));
        futures::pin_mut!(stream);
        let collected = collect_turn_events(stream).await;
        assert_eq!(collected, events(vec![waiting()]));
    }
}

#[cfg(test)]
mod held_interactions;

#[cfg(test)]
#[path = "session_utils/current_work_tests.rs"]
mod current_work_tests;
