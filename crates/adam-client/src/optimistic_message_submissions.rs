//! Owns optimistic message projection and server-delivery reconciliation
//! (`client/optimistic-message-submissions.ts`).

use adam_protocol::message::{MessageReceivedData, StreamEvent, StreamEventBody};

use crate::eve_agent_projection::EveAgentProjection;
use crate::eve_agent_store_helpers::{create_submission_id, summarize_user_content};
use crate::reducer::{
    ClientMessageFailedEvent, ClientMessageSubmittedEvent, EveAgentReducer, EveAgentReducerEvent,
};
use crate::types::SendTurnPayload;

#[derive(Clone, Debug)]
pub struct PendingMessageSubmission {
    pub created_at: u64,
    pub event_start_index: usize,
    pub id: String,
    pub message: String,
    pub requires_delivery_id: bool,
    pub delivery_id: Option<String>,
}

pub struct Reconciled {
    pub already_projected: bool,
    pub data: MessageReceivedData,
    /// The `message.received` event the submissions were reconciled against (eve's
    /// `reconciliation.event`, which the store keys received follow-ups by).
    pub event: StreamEvent,
    pub ids: Vec<String>,
}

/// Store-only settlement without manufacturing received-message data for unread deliveries.
pub(crate) enum SubmissionSettlement {
    Received(Reconciled),
    Terminal {
        already_projected: bool,
        event: StreamEvent,
        ids: Vec<String>,
    },
}

/// Owns optimistic message projection and server-delivery reconciliation.
pub struct OptimisticMessageSubmissions {
    optimistic: bool,
    pending: Vec<PendingMessageSubmission>,
}

impl OptimisticMessageSubmissions {
    pub fn new(optimistic: bool) -> Self {
        Self {
            optimistic,
            pending: Vec::new(),
        }
    }

    pub fn reset(&mut self) {
        self.pending.clear();
    }

    pub fn submit<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        input: &SendTurnPayload,
        event_start_index: usize,
        now_ms: u64,
    ) -> Option<String> {
        let SendTurnPayload::Message { message, .. } = input else {
            return None;
        };
        let id = create_submission_id();
        let text = summarize_user_content(message);
        self.pending.push(PendingMessageSubmission {
            created_at: now_ms,
            event_start_index,
            id: id.clone(),
            message: text.clone(),
            requires_delivery_id: true,
            delivery_id: None,
        });
        if self.optimistic {
            projection.append(EveAgentReducerEvent::ClientMessageSubmitted(
                ClientMessageSubmittedEvent {
                    created_at: now_ms,
                    message: text,
                    submission_id: id.clone(),
                },
            ));
        }
        Some(id)
    }

    pub fn apply<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        event: StreamEvent,
    ) -> Option<Reconciled> {
        match self.apply_outcome(projection, event) {
            Some(SubmissionSettlement::Received(received)) => Some(received),
            _ => None,
        }
    }

    pub(crate) fn apply_outcome<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        event: StreamEvent,
    ) -> Option<SubmissionSettlement> {
        let matching = self.settling(&event);
        if matching.is_empty() {
            projection.append(EveAgentReducerEvent::Server(event));
            return None;
        }
        Some(self.settle(projection, &matching, event, false))
    }

    pub fn correlate<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        submission_id: Option<&str>,
        delivery_id: Option<&str>,
        events: &[StreamEvent],
    ) -> Option<Reconciled> {
        match self.correlate_outcome(projection, submission_id, delivery_id, events) {
            Some(SubmissionSettlement::Received(received)) => Some(received),
            _ => None,
        }
    }

    pub(crate) fn correlate_outcome<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        submission_id: Option<&str>,
        delivery_id: Option<&str>,
        events: &[StreamEvent],
    ) -> Option<SubmissionSettlement> {
        let submission_id = submission_id?;
        for pending in &mut self.pending {
            if pending.id == submission_id {
                pending.delivery_id = delivery_id.map(str::to_string);
                pending.requires_delivery_id = delivery_id.is_some();
            }
        }
        let pending = self.pending.iter().find(|p| p.id == submission_id)?.clone();
        for event in events.iter().skip(pending.event_start_index) {
            let matching = self.settling(event);
            if matching.iter().any(|c| c.id == submission_id) {
                return Some(self.settle(projection, &matching, event.clone(), true));
            }
        }
        None
    }

    pub fn fail<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        error_message: &str,
        submission_id: Option<&str>,
    ) {
        let pending = match submission_id {
            Some(id) => self.pending.iter().find(|p| p.id == id).cloned(),
            None => self.pending.first().cloned(),
        };
        let Some(pending) = pending else { return };
        self.pending.retain(|p| p.id != pending.id);
        projection.replace(
            |event| matches!(event, EveAgentReducerEvent::ClientMessageSubmitted(e) if e.submission_id == pending.id),
            EveAgentReducerEvent::ClientMessageFailed(ClientMessageFailedEvent {
                created_at: pending.created_at,
                error_message: error_message.to_string(),
                message: pending.message.clone(),
                submission_id: pending.id.clone(),
            }),
        );
    }

    pub fn fail_all<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        error_message: &str,
    ) {
        for pending in self.pending.clone() {
            self.fail(projection, error_message, Some(&pending.id));
        }
    }

    fn settling(&self, event: &StreamEvent) -> Vec<PendingMessageSubmission> {
        match &event.body {
            StreamEventBody::MessageReceived(data) if data.kind.is_none() => self.matching(event),
            StreamEventBody::TurnCancelled(_) | StreamEventBody::TurnFailed(_) => self
                .pending
                .iter()
                .filter(|pending| {
                    pending.delivery_id.as_ref().is_some_and(|id| {
                        event
                            .meta
                            .as_ref()
                            .and_then(|meta| meta.delivery_ids.as_ref())
                            .is_some_and(|ids| ids.contains(id))
                    })
                })
                .cloned()
                .collect(),
            _ => Vec::new(),
        }
    }

    fn settle<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        submissions: &[PendingMessageSubmission],
        event: StreamEvent,
        already_projected: bool,
    ) -> SubmissionSettlement {
        if matches!(event.body, StreamEventBody::MessageReceived(_)) {
            return SubmissionSettlement::Received(self.reconcile(
                projection,
                submissions,
                event,
                already_projected,
            ));
        }
        let ids: Vec<String> = submissions
            .iter()
            .map(|pending| pending.id.clone())
            .collect();
        for id in &ids {
            self.fail(
                projection,
                "The turn ended before the agent read the message.",
                Some(id),
            );
        }
        if !already_projected {
            projection.append(EveAgentReducerEvent::Server(event.clone()));
        }
        SubmissionSettlement::Terminal {
            already_projected,
            event,
            ids,
        }
    }

    fn matching(&self, event: &StreamEvent) -> Vec<PendingMessageSubmission> {
        let StreamEventBody::MessageReceived(_) = &event.body else {
            return Vec::new();
        };
        self.pending
            .iter()
            .filter(|pending| match &pending.delivery_id {
                None => !pending.requires_delivery_id,
                Some(delivery_id) => event
                    .meta
                    .as_ref()
                    .and_then(|m| m.delivery_ids.as_ref())
                    .is_some_and(|ids| ids.contains(delivery_id)),
            })
            .cloned()
            .collect()
    }

    fn reconcile<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        submissions: &[PendingMessageSubmission],
        event: StreamEvent,
        already_projected: bool,
    ) -> Reconciled {
        let ids: Vec<String> = submissions.iter().map(|p| p.id.clone()).collect();
        self.pending.retain(|p| !ids.contains(&p.id));
        if already_projected {
            projection.remove(|candidate| matches!(candidate, EveAgentReducerEvent::ClientMessageSubmitted(e) if ids.contains(&e.submission_id)));
        } else {
            let first = ids[0].clone();
            projection.replace(
                |candidate| matches!(candidate, EveAgentReducerEvent::ClientMessageSubmitted(e) if e.submission_id == first),
                EveAgentReducerEvent::Server(event.clone()),
            );
            projection.remove(|candidate| matches!(candidate, EveAgentReducerEvent::ClientMessageSubmitted(e) if ids.contains(&e.submission_id)));
        }
        let StreamEventBody::MessageReceived(data) = &event.body else {
            unreachable!()
        };
        Reconciled {
            already_projected,
            data: data.clone(),
            event,
            ids,
        }
    }
}

/// Ports of eve `client/optimistic-message-submissions.test.ts`.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::message_reducer::{DefaultMessageReducer, default_message_reducer};
    use crate::message_reducer_types::{EveMessageData, EveMessagePart, MessageRole, RunState};
    use crate::types::SendTurnOptions;
    use adam_protocol::message::{EventMeta, create_message_received_event};
    use adam_protocol::user_content::UserContent;

    type Projection = EveAgentProjection<EveMessageData, DefaultMessageReducer>;

    fn received_content(message: &UserContent, delivery_ids: &[&str]) -> StreamEvent {
        let first = delivery_ids.first().copied().unwrap_or("none");
        StreamEvent {
            body: create_message_received_event(None, message, 0, format!("turn_{first}")),
            meta: Some(EventMeta {
                at: "2026-01-01T00:00:00.000Z".into(),
                id: Some(format!("event_{first}")),
                delivery_ids: Some(delivery_ids.iter().map(|id| id.to_string()).collect()),
            }),
        }
    }
    fn received(message: &str, delivery_ids: &[&str]) -> StreamEvent {
        received_content(&UserContent::Text(message.into()), delivery_ids)
    }
    fn setup(optimistic: bool) -> (Projection, OptimisticMessageSubmissions) {
        (
            EveAgentProjection::new(default_message_reducer(), Vec::new()),
            OptimisticMessageSubmissions::new(optimistic),
        )
    }
    fn message(content: UserContent) -> SendTurnPayload {
        SendTurnPayload::Message {
            message: content,
            options: SendTurnOptions::default(),
        }
    }
    fn text(value: &str) -> SendTurnPayload {
        message(UserContent::Text(value.into()))
    }
    fn optimistic_count(projection: &Projection) -> usize {
        projection
            .data()
            .messages
            .iter()
            .filter(|m| m.metadata.optimistic)
            .count()
    }

    #[test]
    fn reconciles_by_delivery_identity_rather_than_message_text() {
        let (mut projection, mut submissions) = setup(true);
        let id = submissions
            .submit(&mut projection, &text("Same text"), 0, 0)
            .unwrap();
        let other = received("Same text", &["other"]);
        submissions.apply(&mut projection, other.clone());
        assert_eq!(optimistic_count(&projection), 1);

        let own = received("Same text", &["mine"]);
        submissions.apply(&mut projection, own.clone());
        submissions.correlate(&mut projection, Some(&id), Some("mine"), &[other, own]);

        let users = projection
            .data()
            .messages
            .iter()
            .filter(|m| m.role == MessageRole::User)
            .count();
        assert_eq!(users, 2);
        assert_eq!(optimistic_count(&projection), 0);
    }

    #[test]
    fn does_not_reconcile_framework_authored_task_input() {
        let (mut projection, mut submissions) = setup(true);
        let id = submissions
            .submit(&mut projection, &text("Hello"), 0, 0)
            .unwrap();
        submissions.correlate(&mut projection, Some(&id), Some("mine"), &[]);
        let mut task_wake = received("Task completed", &["mine"]);
        task_wake.body = create_message_received_event(
            Some(serde_json::from_value(serde_json::json!("execution.background_task")).unwrap()),
            &UserContent::Text("Task completed".into()),
            0,
            "turn_mine",
        );
        submissions.apply(&mut projection, task_wake);

        assert_eq!(projection.data().messages.len(), 1);
        assert!(projection.data().messages[0].metadata.optimistic);
    }

    #[test]
    fn reconciles_events_that_arrive_before_the_post_response() {
        let (mut projection, mut submissions) = setup(true);
        let id = submissions
            .submit(&mut projection, &text("Hello"), 0, 0)
            .unwrap();
        let event = received("Hello", &["mine"]);
        submissions.apply(&mut projection, event.clone());

        assert_eq!(optimistic_count(&projection), 1);
        submissions.correlate(&mut projection, Some(&id), Some("mine"), &[event]);
        assert_eq!(projection.data().messages.len(), 1);
        assert!(!projection.data().messages[0].metadata.optimistic);
    }

    #[test]
    fn folds_coalesced_deliveries_once() {
        for optimistic in [true, false] {
            let (mut projection, mut submissions) = setup(optimistic);
            let first = submissions
                .submit(&mut projection, &text("First"), 0, 0)
                .unwrap();
            let second = submissions
                .submit(&mut projection, &text("Second"), 0, 0)
                .unwrap();
            submissions.correlate(&mut projection, Some(&first), Some("first"), &[]);
            submissions.correlate(&mut projection, Some(&second), Some("second"), &[]);

            submissions.apply(
                &mut projection,
                received("First\n\nSecond", &["first", "second"]),
            );

            assert_eq!(
                projection.data().messages.len(),
                1,
                "optimistic={optimistic}"
            );
            assert!(
                projection.data().messages[0]
                    .parts
                    .contains(&EveMessagePart::Text {
                        text: "First\n\nSecond".into(),
                        state: Some(RunState::Done),
                        step_index: None,
                    }),
                "optimistic={optimistic}: {:?}",
                projection.data().messages[0].parts
            );
        }
    }

    #[test]
    fn reconciles_structured_file_input_without_comparing_summaries() {
        let (mut projection, mut submissions) = setup(true);
        let content: UserContent = serde_json::from_value(serde_json::json!([
            {"text": "Review", "type": "text"},
            {"data": "data:text/plain;base64,SGVsbG8=", "filename": "note.txt", "mediaType": "text/plain", "type": "file"},
        ]))
        .unwrap();
        let id = submissions
            .submit(&mut projection, &message(content.clone()), 0, 0)
            .unwrap();
        submissions.correlate(&mut projection, Some(&id), Some("mine"), &[]);
        submissions.apply(&mut projection, received_content(&content, &["mine"]));

        let messages = &projection.data().messages;
        assert_eq!(messages.len(), 1);
        match &messages[0].parts[..] {
            [
                EveMessagePart::Text { text, state, .. },
                EveMessagePart::File {
                    filename,
                    media_type,
                    ..
                },
            ] => {
                assert_eq!(text, "Review");
                assert_eq!(*state, Some(RunState::Done));
                assert_eq!(filename.as_deref(), Some("note.txt"));
                assert_eq!(media_type, "text/plain");
            }
            parts => panic!("unexpected parts {parts:?}"),
        }
    }

    #[test]
    fn uses_the_first_message_boundary_only_for_a_newly_created_session() {
        let (mut projection, mut submissions) = setup(true);
        let id = submissions.submit(&mut projection, &text("Hello"), 0, 0);
        let event = received("Hello", &[]);
        submissions.apply(&mut projection, event.clone());
        submissions.correlate(&mut projection, id.as_deref(), None, &[event]);
        assert_eq!(projection.data().messages.len(), 1);
        assert!(!projection.data().messages[0].metadata.optimistic);
    }

    fn terminal(kind: &str, ids: Option<&[&str]>) -> StreamEvent {
        serde_json::from_value(serde_json::json!({
            "type":kind,
            "data":{"sequence":0,"turnId":"original-turn","code":"LOCAL","message":"Local failure"},
            "meta":{"at":"fixture","id":format!("{kind}-terminal"),"deliveryIds":ids}
        }))
        .unwrap()
    }

    fn failed_text(projection: &Projection) -> Vec<String> {
        projection
            .events()
            .iter()
            .filter_map(|event| match event {
                EveAgentReducerEvent::ClientMessageFailed(failed) => Some(failed.message.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn named_terminal_settles_only_unread_a_and_preserves_b_in_both_projection_modes() {
        for optimistic in [true, false] {
            for kind in ["turn.cancelled", "turn.failed"] {
                let (mut projection, mut submissions) = setup(optimistic);
                let a = submissions
                    .submit(&mut projection, &text("Original unread A"), 0, 0)
                    .unwrap();
                let b = submissions
                    .submit(&mut projection, &text("Unrelated B"), 0, 0)
                    .unwrap();
                submissions.correlate(&mut projection, Some(&a), Some("delivery-a"), &[]);
                submissions.correlate(&mut projection, Some(&b), Some("delivery-b"), &[]);
                let end = terminal(kind, Some(&["delivery-a"]));
                let outcome = submissions
                    .apply_outcome(&mut projection, end.clone())
                    .unwrap();
                let SubmissionSettlement::Terminal {
                    already_projected,
                    event,
                    ids,
                } = outcome
                else {
                    panic!("terminal result cannot manufacture received data")
                };
                assert!(!already_projected);
                assert_eq!(event, end);
                assert_eq!(ids, vec![a]);
                assert_eq!(failed_text(&projection), vec!["Original unread A"]);
                assert_eq!(
                    submissions
                        .pending
                        .iter()
                        .map(|p| p.id.as_str())
                        .collect::<Vec<_>>(),
                    vec![b.as_str()]
                );
                assert!(submissions.apply_outcome(&mut projection, end).is_none());
                assert_eq!(
                    failed_text(&projection),
                    vec!["Original unread A"],
                    "repeated terminal must not fail twice"
                );
                let received = submissions
                    .apply(&mut projection, received("Unrelated B", &["delivery-b"]))
                    .unwrap();
                assert_eq!(received.ids, vec![b]);
                let _: MessageReceivedData = received.data;
                assert!(submissions.pending.is_empty());
            }
        }
    }

    #[test]
    fn pre_receipt_terminal_correlation_uses_actual_event_once_and_preserves_other_unknown_submission()
     {
        for kind in ["turn.cancelled", "turn.failed"] {
            let (mut projection, mut submissions) = setup(true);
            let a = submissions
                .submit(&mut projection, &text("Unread before receipt"), 0, 0)
                .unwrap();
            let b = submissions
                .submit(&mut projection, &text("Same timing different B"), 0, 0)
                .unwrap();
            let end = terminal(kind, Some(&["delivery-a"]));
            assert!(
                submissions
                    .apply_outcome(&mut projection, end.clone())
                    .is_none()
            );
            let outcome = submissions
                .correlate_outcome(
                    &mut projection,
                    Some(&a),
                    Some("delivery-a"),
                    &[end.clone()],
                )
                .unwrap();
            let SubmissionSettlement::Terminal {
                already_projected,
                event,
                ids,
            } = outcome
            else {
                panic!("terminal outcome")
            };
            assert!(already_projected);
            assert_eq!(event, end);
            assert_eq!(ids, vec![a.clone()]);
            assert_eq!(
                projection
                    .events()
                    .iter()
                    .filter(|e| matches!(e,EveAgentReducerEvent::Server(event) if event==&end))
                    .count(),
                1
            );
            assert_eq!(failed_text(&projection), vec!["Unread before receipt"]);
            assert!(
                submissions
                    .correlate_outcome(
                        &mut projection,
                        Some(&a),
                        Some("delivery-a"),
                        &[end.clone()]
                    )
                    .is_none()
            );
            assert!(
                submissions
                    .correlate_outcome(&mut projection, Some(&b), Some("delivery-b"), &[end])
                    .is_none()
            );
            assert_eq!(submissions.pending.len(), 1);
            assert_eq!(submissions.pending[0].id, b);
        }
    }

    #[test]
    fn terminal_never_uses_legacy_first_message_fallback_or_unknown_delivery_identity() {
        for named in [None, Some(vec![]), Some(vec!["other"])] {
            let (mut projection, mut submissions) = setup(true);
            let a = submissions
                .submit(&mut projection, &text("Keep A"), 0, 0)
                .unwrap();
            submissions.correlate(&mut projection, Some(&a), Some("delivery-a"), &[]);
            assert!(
                submissions
                    .apply_outcome(
                        &mut projection,
                        terminal("turn.cancelled", named.as_deref())
                    )
                    .is_none()
            );
            assert_eq!(submissions.pending.len(), 1);
            assert!(failed_text(&projection).is_empty());
        }
        let (mut projection, mut submissions) = setup(true);
        let a = submissions
            .submit(&mut projection, &text("Legacy uncorrelated"), 0, 0)
            .unwrap();
        submissions.correlate(&mut projection, Some(&a), None, &[]);
        assert!(
            submissions
                .apply_outcome(
                    &mut projection,
                    terminal("turn.failed", Some(&["delivery-a"]))
                )
                .is_none()
        );
        assert_eq!(submissions.pending.len(), 1);
        assert!(failed_text(&projection).is_empty());
    }

    #[test]
    fn already_received_a_cannot_retarget_same_text_b_on_late_terminal() {
        let (mut projection, mut submissions) = setup(true);
        let a = submissions
            .submit(&mut projection, &text("Same text"), 0, 0)
            .unwrap();
        submissions.correlate(&mut projection, Some(&a), Some("delivery-a"), &[]);
        submissions
            .apply(&mut projection, received("Same text", &["delivery-a"]))
            .unwrap();
        let b = submissions
            .submit(&mut projection, &text("Same text"), 0, 0)
            .unwrap();
        submissions.correlate(&mut projection, Some(&b), Some("delivery-b"), &[]);
        assert!(
            submissions
                .apply_outcome(
                    &mut projection,
                    terminal("turn.cancelled", Some(&["delivery-a"]))
                )
                .is_none()
        );
        assert_eq!(submissions.pending.len(), 1);
        assert_eq!(submissions.pending[0].id, b);
        assert!(failed_text(&projection).is_empty());
    }

    #[test]
    fn public_received_only_wrappers_apply_terminal_projection_without_changing_return_contract() {
        let (mut projection, mut submissions) = setup(true);
        let a = submissions
            .submit(&mut projection, &text("A"), 0, 0)
            .unwrap();
        submissions.correlate(&mut projection, Some(&a), Some("delivery-a"), &[]);
        assert!(
            submissions
                .apply(
                    &mut projection,
                    terminal("turn.cancelled", Some(&["delivery-a"]))
                )
                .is_none()
        );
        let b = submissions
            .submit(&mut projection, &text("B"), 0, 0)
            .unwrap();
        let end = terminal("turn.failed", Some(&["delivery-b"]));
        assert!(submissions.apply(&mut projection, end.clone()).is_none());
        assert!(
            submissions
                .correlate(&mut projection, Some(&b), Some("delivery-b"), &[end])
                .is_none()
        );
        assert_eq!(failed_text(&projection), vec!["A", "B"]);
        assert!(submissions.pending.is_empty());
    }
}
