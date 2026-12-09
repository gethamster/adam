//! Native sign-in publication shares the existing run-wide completion log and admission fence.

use std::sync::Arc;

use adam_harness::authorization::SignInPublicationObservation;
use adam_harness::pending_input_batches::PendingInputBatchEvent;
use adam_harness::types::{HarnessEmitFn, HarnessSession};
use adam_harness::{HarnessError, HarnessResult};
use adam_protocol::{AuthorizationCompletedData, AuthorizationOutcome, StreamEventBody};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CompletionBinding, CompletionLog, Record, invalid};
use crate::authorization_callback_match::MatchedAuthorizationCallback;

const MAX_ID_BYTES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AuthorizationBinding {
    pub(super) lease_id: String,
    run_id: String,
    session_id: String,
    attempt_id: String,
    name: String,
    candidate_id: Option<String>,
    original: Option<PendingInputBatchEvent>,
    current: PendingInputBatchEvent,
    challenge_sha256: String,
    call_sha256: Option<String>,
    settlement_sha256: String,
    outcome: AuthorizationOutcome,
}

fn digest(value: &impl Serialize) -> HarnessResult<String> {
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(value).map_err(|_| invalid())?,
    )))
}
fn hash(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}
fn id(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_ID_BYTES
}
impl AuthorizationBinding {
    pub(super) fn attempt_id(&self) -> &str {
        &self.attempt_id
    }
    pub(super) fn session_id(&self) -> &str {
        &self.session_id
    }
    fn identity(&self) -> HarnessResult<String> {
        // Deliberately excludes the outcome: a retry may not publish a contradictory result
        // for an already-attempted native attempt under another generated lease id.
        digest(&(
            &self.run_id,
            &self.session_id,
            &self.attempt_id,
            &self.name,
            &self.candidate_id,
            &self.original,
            &self.current,
            &self.challenge_sha256,
            &self.call_sha256,
        ))
    }
    pub(super) fn valid_for_run(&self, run: &str) -> bool {
        self.run_id == run
            && id(&self.session_id)
            && id(&self.attempt_id)
            && id(&self.name)
            && self.candidate_id.as_deref().is_none_or(id)
            && self
                .original
                .as_ref()
                .is_none_or(|owner| owner.turn_id.len() <= MAX_ID_BYTES)
            && self.current.turn_id.len() <= MAX_ID_BYTES
            && hash(&self.challenge_sha256)
            && hash(&self.settlement_sha256)
            && self.call_sha256.as_deref().is_none_or(hash)
            && (self.outcome != AuthorizationOutcome::Authorized
                || (self.original.is_some()
                    && (self.call_sha256.is_some() || self.candidate_id.is_some())))
            && self
                .identity()
                .is_ok_and(|identity| self.lease_id == format!("authorization:{identity}"))
    }
}

pub(crate) async fn validate_session(
    log: &CompletionLog,
    session_id: Option<&str>,
) -> HarnessResult<()> {
    for (binding, _) in log.records().await?.values() {
        if let CompletionBinding::Authorization(binding) = binding
            && session_id != Some(binding.session_id.as_str())
        {
            return Err(invalid());
        }
    }
    Ok(())
}

/// Cancellation cannot replace an authorization publication whose full handler ACK is unknown.
pub(crate) async fn check_cancellation(log: &CompletionLog, session_id: &str) -> HarnessResult<()> {
    validate_session(log, Some(session_id)).await?;
    if log
        .records()
        .await?
        .into_values()
        .any(|(binding, acknowledged)| {
            matches!(binding, CompletionBinding::Authorization(_)) && !acknowledged
        })
    {
        return Err(HarnessError::boundary_hook(HarnessError::message(
            "The sign-in publication acknowledgement is unavailable.",
        )));
    }
    Ok(())
}

/// The factory is constructed only inside the owning Session's actual Workflow scope.
#[derive(Clone)]
pub(crate) struct AuthorizationPublisher {
    log: CompletionLog,
    session: Arc<HarnessSession>,
    current: PendingInputBatchEvent,
    gate: Arc<tokio::sync::Mutex<()>>,
}
impl AuthorizationPublisher {
    pub(crate) fn new(
        log: CompletionLog,
        session: HarnessSession,
        current: PendingInputBatchEvent,
    ) -> Self {
        Self {
            log,
            session: Arc::new(session),
            current,
            gate: Arc::default(),
        }
    }
    pub(crate) async fn before_completion(
        &self,
        matched: &MatchedAuthorizationCallback,
    ) -> HarnessResult<()> {
        self.before_challenge(&matched.challenge, matched.origin.as_ref())
            .await
    }
    async fn before_challenge(
        &self,
        challenge: &adam_definitions::authorization::AuthorizationChallenge,
        original: Option<&PendingInputBatchEvent>,
    ) -> HarnessResult<()> {
        validate_session(&self.log, Some(&self.session.session_id)).await?;
        self.log.check_admission().await?;
        let challenge_sha = digest(challenge)?;
        let attempts = challenge.attempt_id.iter().cloned().collect::<Vec<_>>();
        for (binding, _) in self.log.authorization_records(&attempts).await?.iter() {
            if let CompletionBinding::Authorization(binding) = binding
                && Some(binding.attempt_id.as_str()) == challenge.attempt_id.as_deref()
            {
                // An acknowledged old publication is not a credential/result to replay. A
                // missing original checkpoint requires a fresh request, never another exchange.
                let same_owner = binding.session_id == self.session.session_id
                    && binding.name == challenge.name
                    && binding.challenge_sha256 == challenge_sha
                    && binding.original.as_ref() == original
                    && binding.current == self.current
                    && binding.call_sha256
                        == adam_harness::authorization::captured_signin_fingerprint(
                            &self.session,
                            challenge,
                        )
                        .ok()
                        .flatten();
                if !same_owner {
                    return Err(invalid());
                }
                return Err(HarnessError::boundary_hook(HarnessError::message(
                    "This sign-in settlement was already attempted. Automatic call replay is blocked.",
                )));
            }
        }
        Ok(())
    }
    pub(crate) async fn publish(
        &self,
        matched: &MatchedAuthorizationCallback,
        event: AuthorizationCompletedData,
        emit: &HarnessEmitFn,
    ) -> HarnessResult<()> {
        self.publish_native(&matched.challenge, matched.origin.as_ref(), event, emit)
            .await
    }
    pub(crate) async fn publish_cancelled(
        &self,
        publication: &adam_harness::authorization::CancelledSignInPublication,
        event: AuthorizationCompletedData,
        emit: &HarnessEmitFn,
    ) -> HarnessResult<()> {
        self.publish_native(
            &publication.challenge,
            Some(&publication.original),
            event,
            emit,
        )
        .await
    }
    async fn publish_native(
        &self,
        challenge: &adam_definitions::authorization::AuthorizationChallenge,
        original: Option<&PendingInputBatchEvent>,
        event: AuthorizationCompletedData,
        emit: &HarnessEmitFn,
    ) -> HarnessResult<()> {
        let _gate = self.gate.lock().await;
        self.before_challenge(challenge, original).await?;
        let call_sha256 = match adam_harness::authorization::captured_signin_fingerprint(
            &self.session,
            challenge,
        ) {
            Ok(value) => value,
            Err(_) if event.outcome != AuthorizationOutcome::Authorized => None,
            Err(error) => return Err(error),
        };
        let mut binding = AuthorizationBinding {
            lease_id: String::new(),
            run_id: self.log.writable.run_id().into(),
            session_id: self.session.session_id.clone(),
            attempt_id: challenge.attempt_id.clone().ok_or_else(invalid)?,
            name: challenge.name.clone(),
            candidate_id: challenge.candidate_id.clone(),
            original: original.cloned(),
            current: self.current.clone(),
            challenge_sha256: digest(challenge)?,
            call_sha256,
            settlement_sha256: digest(&event)?,
            outcome: event.outcome,
        };
        binding.lease_id = format!("authorization:{}", binding.identity()?);
        if !binding.valid_for_run(self.log.writable.run_id()) {
            return Err(invalid());
        }
        // This direct private append is durable before any outward dispatch, independent of
        // whether the enclosing Workflow step later produces a checkpoint.
        self.log
            .append(Record::AuthorizationBegin {
                binding: binding.clone(),
            })
            .await?;
        emit(StreamEventBody::AuthorizationCompleted(event), None).await?;
        self.log
            .append(Record::AuthorizationAcknowledge { binding })
            .await
    }
}

/// Only exact private captured bindings consume these facts; no public event is authority.
pub(crate) async fn fold(
    log: &CompletionLog,
    session: &HarnessSession,
) -> HarnessResult<HarnessSession> {
    validate_session(log, Some(&session.session_id)).await?;
    let attempts = adam_harness::authorization::get_pending_authorization(session.state.as_ref())
        .map(|pending| {
            pending
                .challenges
                .iter()
                .filter_map(|challenge| challenge.attempt_id.clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let publications = log
        .authorization_records(&attempts)
        .await?
        .into_iter()
        .filter_map(|(binding, acknowledged)| {
            let CompletionBinding::Authorization(binding) = binding else {
                return None;
            };
            Some(SignInPublicationObservation {
                attempt_id: binding.attempt_id,
                challenge_sha256: binding.challenge_sha256,
                call_sha256: binding.call_sha256,
                acknowledged,
            })
        })
        .collect::<Vec<_>>();
    if publications.is_empty() {
        return Ok(session.clone());
    }
    Ok(session.with_state(
        adam_harness::authorization::fold_logged_signin_publications(
            session.state.as_ref(),
            &publications,
        )?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::authorization::AuthorizationChallenge;
    use adam_definitions::connection::{AuthorizationCallback, ConnectionPrincipal};
    use adam_protocol::ConnectionAuthorizationChallenge;
    use adam_workflow::{MemoryStore, RunWritable, SharedStore, SqliteStore};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn completion_log(store: SharedStore) -> CompletionLog {
        CompletionLog {
            native: None,
            writable: RunWritable::new(store, "auth-run".into(), Some(super::super::NAMESPACE)),
        }
    }
    fn matched() -> MatchedAuthorizationCallback {
        MatchedAuthorizationCallback {
            attempt_id: "attempt-native".into(),
            name: "weather".into(),
            requester: Some(None),
            origin: Some(PendingInputBatchEvent {
                turn_id: "original".into(),
                sequence: 1,
                step_index: 2,
            }),
            challenge: AuthorizationChallenge {
                attempt_id: Some("attempt-native".into()),
                name: "weather".into(),
                instance_id: Some("resolved-instance".into()),
                principal: Some(ConnectionPrincipal::App),
                principal_identity: None,
                candidate_id: Some("native-candidate".into()),
                challenge: ConnectionAuthorizationChallenge {
                    url: Some("https://private.example/signin".into()),
                    ..Default::default()
                },
                hook_url: "https://private.example/callback".into(),
                resume: Some(serde_json::json!({"verifier":"private-verifier"})),
            },
            callback: AuthorizationCallback {
                method: "GET".into(),
                params: std::collections::BTreeMap::from([("code".into(), "private-code".into())]),
                body: None,
            },
        }
    }
    fn publisher(log: CompletionLog) -> AuthorizationPublisher {
        AuthorizationPublisher::new(
            log,
            HarnessSession {
                session_id: "cold-session".into(),
                ..Default::default()
            },
            PendingInputBatchEvent {
                turn_id: "resumed".into(),
                sequence: 2,
                step_index: 0,
            },
        )
    }
    fn event(matched: &MatchedAuthorizationCallback) -> AuthorizationCompletedData {
        AuthorizationCompletedData {
            name: matched.name.clone(),
            attempt_id: Some(matched.attempt_id.clone()),
            authorization: Some(matched.challenge.challenge.clone()),
            candidate_id: matched.challenge.candidate_id.clone(),
            outcome: AuthorizationOutcome::Authorized,
            reason: None,
            turn_id: "resumed".into(),
            sequence: 2,
            step_index: 0,
        }
    }
    async fn metadata_only(log: &CompletionLog) {
        let page = log.writable.read_chunks(0, 16).await.unwrap();
        let bytes = page
            .chunks
            .into_iter()
            .flat_map(|chunk| chunk.to_vec())
            .collect::<Vec<_>>();
        let text = String::from_utf8(bytes).unwrap();
        for value in [
            "private-code",
            "private-verifier",
            "https://private.example",
        ] {
            assert!(
                !text.contains(value),
                "private publication record leaked {value}"
            );
        }
    }
    #[tokio::test]
    async fn authorization_lost_ack_survives_sqlite_reopen_and_blocks_actual_cold_model_admission()
    {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("authorization.sqlite");
        let store = Arc::new(SqliteStore::open(&path).await.unwrap());
        let log = completion_log(store.clone());
        let publisher = publisher(log.clone());
        let matched = matched();
        let public = RunWritable::new(store.clone(), "auth-run".into(), None);
        let written = public.clone();
        let sends = Arc::new(AtomicUsize::new(0));
        let count = sends.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            let written = written.clone();
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                written
                    .write(serde_json::to_vec(&event).unwrap())
                    .await
                    .unwrap();
                Err(HarnessError::boundary_hook(HarnessError::message(
                    "The native handler ACK was lost.",
                )))
            })
        });
        assert!(
            publisher
                .publish(&matched, event(&matched), &emit)
                .await
                .unwrap_err()
                .is_boundary_hook()
        );
        assert_eq!(public.tail_index().await.unwrap(), 0);
        assert!(publisher.before_completion(&matched).await.is_err());
        let mut failed = event(&matched);
        failed.outcome = AuthorizationOutcome::Failed;
        assert!(publisher.publish(&matched, failed, &emit).await.is_err());
        assert_eq!(
            sends.load(Ordering::SeqCst),
            1,
            "no contradictory settlement after unknown publication"
        );
        metadata_only(&log).await;
        drop(publisher);
        drop(public);
        drop(log);
        store.pool().close().await;
        drop(store);
        let reopened = Arc::new(SqliteStore::open(&path).await.unwrap());
        let cold = completion_log(reopened.clone());
        assert!(cold.check_admission().await.unwrap_err().is_boundary_hook());
        assert!(
            check_cancellation(&cold, "cold-session")
                .await
                .unwrap_err()
                .is_boundary_hook()
        );
        super::super::tests::harness_admission(cold, true, false).await;
        let events = RunWritable::new(reopened.clone(), "auth-run".into(), None)
            .read_chunks(0, 8)
            .await
            .unwrap();
        assert_eq!(events.chunks.len(), 1);
        let persisted: StreamEventBody = serde_json::from_slice(&events.chunks[0]).unwrap();
        assert!(
            matches!(persisted,StreamEventBody::AuthorizationCompleted(data) if data.outcome == AuthorizationOutcome::Authorized)
        );
        reopened.pool().close().await;
    }
    #[tokio::test]
    async fn acknowledged_publication_opens_fresh_model_admission_but_never_reexchanges_the_old_callback()
     {
        let log = completion_log(Arc::new(MemoryStore::new()));
        let publisher = publisher(log.clone());
        let matched = matched();
        let sends = Arc::new(AtomicUsize::new(0));
        let count = sends.clone();
        let emit: HarnessEmitFn = Arc::new(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        });
        publisher
            .publish(&matched, event(&matched), &emit)
            .await
            .unwrap();
        log.check_admission().await.unwrap();
        check_cancellation(&log, "cold-session").await.unwrap();
        assert!(check_cancellation(&log, "foreign-session").await.is_err());
        assert!(
            publisher.before_completion(&matched).await.is_err(),
            "no replay without original result checkpoint"
        );
        assert!(
            publisher
                .publish(&matched, event(&matched), &emit)
                .await
                .is_err()
        );
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        super::super::tests::harness_admission(log, false, false).await;
    }
    #[tokio::test]
    async fn authorization_ack_requires_the_complete_original_native_binding() {
        for field in [
            "run",
            "session",
            "attempt",
            "name",
            "original",
            "current",
            "challenge",
            "call",
            "event",
            "outcome",
        ] {
            let log = completion_log(Arc::new(MemoryStore::new()));
            let publisher = publisher(log.clone());
            let matched = matched();
            let failed: HarnessEmitFn =
                Arc::new(|_, _| Box::pin(async { Err(HarnessError::message("unknown ACK")) }));
            assert!(
                publisher
                    .publish(&matched, event(&matched), &failed)
                    .await
                    .is_err()
            );
            let records = log.records().await.unwrap();
            let (binding, _) = records.into_values().next().unwrap();
            let CompletionBinding::Authorization(mut binding) = binding else {
                panic!("native authorization begin");
            };
            match field {
                "run" => binding.run_id = "foreign".into(),
                "session" => binding.session_id = "foreign".into(),
                "attempt" => binding.attempt_id = "foreign".into(),
                "name" => binding.name = "foreign".into(),
                "original" => binding.original.as_mut().unwrap().turn_id = "foreign".into(),
                "current" => binding.current.turn_id = "foreign".into(),
                "challenge" => binding.challenge_sha256 = "0".repeat(64),
                "call" => binding.call_sha256 = Some("0".repeat(64)),
                "event" => binding.settlement_sha256 = "0".repeat(64),
                "outcome" => binding.outcome = AuthorizationOutcome::Failed,
                _ => unreachable!(),
            }
            log.append(Record::AuthorizationAcknowledge { binding })
                .await
                .unwrap();
            assert!(
                log.check_admission().await.is_err(),
                "foreign {field} ACK must fail closed"
            );
        }
    }
}
