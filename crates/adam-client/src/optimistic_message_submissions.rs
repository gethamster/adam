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
    pub ids: Vec<String>,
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
        let StreamEventBody::MessageReceived(data) = &event.body else {
            projection.append(EveAgentReducerEvent::Server(event));
            return None;
        };
        if data.kind.is_some() {
            projection.append(EveAgentReducerEvent::Server(event));
            return None;
        }
        let matching = self.matching(&event);
        if matching.is_empty() {
            projection.append(EveAgentReducerEvent::Server(event));
            return None;
        }
        Some(self.reconcile(projection, &matching, event, false))
    }

    pub fn correlate<TData, R: EveAgentReducer<TData>>(
        &mut self,
        projection: &mut EveAgentProjection<TData, R>,
        submission_id: Option<&str>,
        delivery_id: Option<&str>,
        events: &[StreamEvent],
    ) -> Option<Reconciled> {
        let submission_id = submission_id?;
        for pending in &mut self.pending {
            if pending.id == submission_id {
                pending.delivery_id = delivery_id.map(str::to_string);
                pending.requires_delivery_id = delivery_id.is_some();
            }
        }
        let pending = self.pending.iter().find(|p| p.id == submission_id)?.clone();
        for event in events.iter().skip(pending.event_start_index) {
            let StreamEventBody::MessageReceived(data) = &event.body else {
                continue;
            };
            if data.kind.is_some() {
                continue;
            }
            let matching = self.matching(event);
            if matching.iter().any(|c| c.id == submission_id) {
                return Some(self.reconcile(projection, &matching, event.clone(), true));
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
        let StreamEventBody::MessageReceived(data) = event.body else {
            unreachable!()
        };
        Reconciled {
            already_projected,
            data,
            ids,
        }
    }
}
