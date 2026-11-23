//! Transport waits retain native attempt identity before projecting provider names.
use adam_protocol::message::{AuthorizationRequiredData, StreamEvent, StreamEventBody};
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct AuthorizationIdentity {
    name: String,
    attempt_id: Option<String>,
    sequence: u64,
    turn_id: String,
}
impl AuthorizationIdentity {
    pub(super) fn required(data: &AuthorizationRequiredData) -> Self {
        Self {
            name: data.name.clone(),
            attempt_id: data.attempt_id.clone(),
            sequence: data.sequence,
            turn_id: data.turn_id.clone(),
        }
    }
    pub(super) fn matches(
        &self,
        name: &str,
        attempt: Option<&str>,
        sequence: u64,
        turn_id: &str,
    ) -> bool {
        self.name == name
            && self.attempt_id.as_deref() == attempt
            && self.sequence == sequence
            && self.turn_id == turn_id
    }
}

#[derive(Clone, Default)]
pub(crate) struct PendingAuthorizations {
    attempts: BTreeSet<AuthorizationIdentity>,
}
impl PendingAuthorizations {
    pub(crate) fn update(&mut self, event: &StreamEvent) {
        match &event.body {
            StreamEventBody::AuthorizationRequired(data) if data.webhook_url.is_some() => {
                self.attempts.insert(AuthorizationIdentity::required(data));
            }
            StreamEventBody::AuthorizationCompleted(data) => {
                self.attempts.retain(|attempt| {
                    !attempt.matches(
                        &data.name,
                        data.attempt_id.as_deref(),
                        data.sequence,
                        &data.turn_id,
                    )
                });
            }
            StreamEventBody::SessionCompleted | StreamEventBody::SessionFailed(_) => self.clear(),
            _ => {}
        }
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.attempts.is_empty()
    }
    pub(crate) fn clear(&mut self) {
        self.attempts.clear();
    }
    pub(crate) fn provider_names(&self) -> BTreeSet<String> {
        self.attempts
            .iter()
            .map(|attempt| attempt.name.clone())
            .collect()
    }
}
