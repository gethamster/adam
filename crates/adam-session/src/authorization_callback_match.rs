//! Matching authorization callbacks out of a delivery
//! (`execution/authorization-callback-match.ts`).
//!
//! A callback is an answer to an open challenge, never model input: it is taken out of the
//! delivery before the adapter sees it. Actual strategy completion, not receipt of the callback,
//! settles its `authorization.completed` event.

use adam_context::ContextContainer;
use adam_context::emission_state::HarnessEmissionState;
use adam_definitions::authorization::AuthorizationChallenge;
use adam_harness::authorization::{
    AuthorizationResult, NamedAuthorizationResult, PENDING_AUTHORIZATION_RESULT_KEY,
    clear_pending_authorization, get_pending_authorization,
};
use adam_harness::types::HarnessEmitFn;
use adam_protocol::{
    AuthorizationCompletedData, DeliverHookPayload, DeliverPayload, JsonValue, SessionAuthContext,
};

use crate::durable_session_store::DurableSession;
use crate::error::SessionResult;

/// Preserve the strategy's actual verdict. OAuth access denial is a declined sign-in;
/// receiving a callback by itself never proves that authorization succeeded.
pub(crate) fn authorization_completion_outcome(
    result: Result<(), adam_definitions::connection::ConnectionAuthError>,
) -> (adam_protocol::AuthorizationOutcome, Option<String>) {
    use adam_definitions::connection::ConnectionAuthError;
    use adam_protocol::AuthorizationOutcome;
    match result {
        Ok(()) => (AuthorizationOutcome::Authorized, None),
        Err(ConnectionAuthError::Failed(error)) => {
            let outcome = if error.reason.as_deref() == Some("access_denied") {
                AuthorizationOutcome::Declined
            } else {
                AuthorizationOutcome::Failed
            };
            (outcome, error.reason)
        }
        Err(_) => (
            AuthorizationOutcome::Failed,
            Some("Authorization could not be completed.".into()),
        ),
    }
}

/// One callback matched to exactly one pending attempt.
#[derive(Clone, Debug, PartialEq)]
pub struct MatchedAuthorizationCallback {
    pub challenge: AuthorizationChallenge,
    pub origin: Option<adam_harness::pending_input_batches::PendingInputBatchEvent>,
    /// Private full execution identity; never included in completion events.
    pub requester: Option<Option<SessionAuthContext>>,
    pub attempt_id: String,
    pub name: String,
    /// The strategy-specific callback payload the channel delivered.
    pub callback: adam_definitions::connection::AuthorizationCallback,
}

/// The result of taking callbacks out of a delivery.
pub struct TakenAuthorizationCallbacks {
    pub matches: Vec<MatchedAuthorizationCallback>,
    pub session: DurableSession,
}

/// Matches each callback payload to exactly one pending authorization attempt.
pub fn match_authorization_callbacks(
    pending: &adam_harness::authorization::PendingAuthorizationState,
    payloads: &[DeliverPayload],
) -> (Vec<MatchedAuthorizationCallback>, Vec<DeliverPayload>) {
    let mut matches: Vec<MatchedAuthorizationCallback> = Vec::new();
    let mut remaining: Vec<DeliverPayload> = Vec::new();
    for payload in payloads {
        let Some(callback) = payload.extra.get("authorizationCallback") else {
            remaining.push(payload.clone());
            continue;
        };
        let attempt_id = callback.get("attemptId").and_then(JsonValue::as_str);
        let connection_name = callback.get("connectionName").and_then(JsonValue::as_str);
        let Some(challenge) = pending.challenges.iter().find(|candidate| {
            Some(candidate.name.as_str()) == connection_name
                && candidate.attempt_id.as_deref() == attempt_id
                && attempt_id.is_some()
        }) else {
            // A stale callback for an attempt that is no longer open is dropped, never queued.
            continue;
        };
        let attempt_id = challenge.attempt_id.clone().unwrap_or_default();
        if challenge.principal.is_none()
            || matches
                .iter()
                .any(|matched| matched.attempt_id == attempt_id)
        {
            continue;
        }
        let Some(callback) = callback
            .get("callback")
            .and_then(|value| serde_json::from_value(value.clone()).ok())
        else {
            continue;
        };
        matches.push(MatchedAuthorizationCallback {
            challenge: challenge.clone(),
            origin: None,
            requester: challenge
                .candidate_id
                .is_none()
                .then(|| pending.requesters.get(&attempt_id).cloned())
                .flatten(),
            attempt_id,
            name: challenge.name.clone(),
            callback,
        });
    }
    (matches, remaining)
}

/// Takes every authorization callback out of `delivery`, clearing the attempts it answered.
pub fn take_authorization_callbacks(
    ctx: &mut ContextContainer,
    session: &DurableSession,
    delivery: &mut Option<DeliverHookPayload>,
) -> SessionResult<TakenAuthorizationCallbacks> {
    let Some(pending) = get_pending_authorization(session.state.as_ref()) else {
        return Ok(TakenAuthorizationCallbacks {
            matches: Vec::new(),
            session: session.clone(),
        });
    };
    let Some(payload) = delivery.as_mut() else {
        return Ok(TakenAuthorizationCallbacks {
            matches: Vec::new(),
            session: session.clone(),
        });
    };
    payload
        .validate_original_delivery_auth()
        .map_err(crate::error::SessionError::message)?;
    // Callback-shaped payloads are all consumed/dropped by the matcher; only ordinary payloads remain.
    let remaining_indexes: Vec<_> = payload
        .payloads
        .iter()
        .enumerate()
        .filter(|(_, part)| !part.extra.contains_key("authorizationCallback"))
        .map(|(index, _)| index)
        .collect();
    let (mut matches, remaining) = match_authorization_callbacks(&pending, &payload.payloads);
    for matched in &mut matches {
        matched.origin = adam_harness::clear_context::authorization_coordinates(
            session.state.as_ref(),
            &matched.challenge,
        )?;
    }
    payload.original_delivery_auth = payload.select_original_delivery_auth(&remaining_indexes);
    payload.payloads = remaining;
    if matches.is_empty() {
        return Ok(TakenAuthorizationCallbacks {
            matches,
            session: session.clone(),
        });
    }
    let attempt_ids: Vec<String> = matches
        .iter()
        .map(|matched| matched.attempt_id.clone())
        .collect();
    crate::activity_cohort::restore_authorization_activity(ctx, &attempt_ids, &pending);
    let results: Vec<NamedAuthorizationResult> = matches
        .iter()
        .map(|matched| NamedAuthorizationResult {
            name: matched.name.clone(),
            result: AuthorizationResult {
                attempt_id: Some(matched.attempt_id.clone()),
                instance_id: matched.challenge.instance_id.clone(),
                resume: matched.challenge.resume.clone(),
                callback: matched.callback.clone(),
                hook_url: matched.challenge.hook_url.clone(),
                principal: matched.challenge.principal.clone(),
            },
        })
        .collect();
    // Durable, as in eve's turn step (`ctx.set(PendingAuthorizationResultKey, ..)`): the step
    // scope clears every virtual value before the harness runs, and the tool that parked for
    // this callback consumes the result from inside that scope.
    ctx.set(&PENDING_AUTHORIZATION_RESULT_KEY, results);
    let next = DurableSession {
        state: clear_pending_authorization(session.state.as_ref(), Some(&attempt_ids)),
        ..session.clone()
    };
    if payload.payloads.is_empty() {
        *delivery = None;
    }
    Ok(TakenAuthorizationCallbacks {
        matches,
        session: next,
    })
}

/// Installs reports for the exact privately matched attempts; callback data cannot mint a report.
pub(crate) fn install_authorization_completions(
    ctx: &mut ContextContainer,
    emit: &HarnessEmitFn,
    matches: &[MatchedAuthorizationCallback],
    state: &HarnessEmissionState,
    publisher: crate::inline_completion::authorization::AuthorizationPublisher,
) {
    let matches = matches.to_vec();
    let emit = emit.clone();
    let state = state.clone();
    let reported = std::sync::Arc::new(tokio::sync::Mutex::new(std::collections::HashSet::new()));
    let required_calls = matches
        .iter()
        .filter(|matched| matched.challenge.candidate_id.is_none())
        .map(|matched| NamedAuthorizationResult {
            name: matched.name.clone(),
            result: AuthorizationResult {
                attempt_id: Some(matched.attempt_id.clone()),
                instance_id: matched.challenge.instance_id.clone(),
                resume: matched.challenge.resume.clone(),
                callback: matched.callback.clone(),
                hook_url: matched.challenge.hook_url.clone(),
                principal: matched.challenge.principal.clone(),
            },
        })
        .collect();
    let before_matches = matches.clone();
    let before_publisher = publisher.clone();
    let matched_results = matches
        .iter()
        .map(|matched| AuthorizationResult {
            attempt_id: Some(matched.attempt_id.clone()),
            instance_id: matched.challenge.instance_id.clone(),
            resume: matched.challenge.resume.clone(),
            callback: matched.callback.clone(),
            hook_url: matched.challenge.hook_url.clone(),
            principal: matched.challenge.principal.clone(),
        })
        .collect();
    adam_harness::authorization::install_completion_reporter(
        ctx,
        matched_results,
        std::sync::Arc::new(move |result, outcome| {
            let matched = matches
                .iter()
                .find(|matched| {
                    result.attempt_id.as_ref() == Some(&matched.attempt_id)
                        && result.instance_id == matched.challenge.instance_id
                        && result.principal == matched.challenge.principal
                        && result.hook_url == matched.challenge.hook_url
                        && result.resume == matched.challenge.resume
                        && result.callback == matched.callback
                })
                .cloned();
            let (emit, state, reported, publisher) = (
                emit.clone(),
                state.clone(),
                reported.clone(),
                publisher.clone(),
            );
            Box::pin(async move {
                let matched = matched.ok_or_else(|| {
                    adam_harness::HarnessError::type_error(
                        "The authorization completion owner changed.",
                    )
                })?;
                let mut reported = reported.lock().await;
                if reported.contains(&matched.attempt_id) {
                    return Ok(());
                }
                let (outcome, reason) = authorization_completion_outcome(outcome);
                let event = AuthorizationCompletedData {
                    attempt_id: Some(matched.attempt_id.clone()),
                    authorization: Some(matched.challenge.challenge.clone()),
                    candidate_id: matched.challenge.candidate_id.clone(),
                    name: matched.name.clone(),
                    outcome,
                    reason,
                    sequence: state.sequence,
                    step_index: state.step_index,
                    turn_id: state.turn_id,
                };
                publisher.publish(&matched, event, &emit).await?;
                // Underlying sink acknowledgement owns settlement; a failed publication is not success.
                reported.insert(matched.attempt_id);
                Ok(())
            })
        }),
    );
    adam_harness::authorization::install_before_authorization_completion(
        ctx,
        std::sync::Arc::new(move |result| {
            let matched = before_matches
                .iter()
                .find(|matched| {
                    result.attempt_id.as_ref() == Some(&matched.attempt_id)
                        && result.instance_id == matched.challenge.instance_id
                        && result.principal == matched.challenge.principal
                        && result.resume == matched.challenge.resume
                        && result.hook_url == matched.challenge.hook_url
                        && result.callback == matched.callback
                })
                .cloned();
            let publisher = before_publisher.clone();
            Box::pin(async move {
                let matched = matched.ok_or_else(|| {
                    adam_harness::HarnessError::type_error(
                        "The authorization completion owner changed.",
                    )
                })?;
                publisher.before_completion(&matched).await
            })
        }),
    );
    adam_harness::authorization::require_captured_signin_calls(ctx, required_calls);
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::authorization::AuthorizationChallenge;
    use adam_definitions::connection::ConnectionPrincipal;
    use serde_json::json;

    fn challenge(name: &str, attempt_id: &str) -> AuthorizationChallenge {
        AuthorizationChallenge {
            principal_identity: None,
            attempt_id: Some(attempt_id.into()),
            candidate_id: None,
            instance_id: None,
            name: name.into(),
            challenge: serde_json::from_value(json!({
                "kind": "redirect",
                "url": "https://example.test/authorize"
            }))
            .expect("challenge"),
            hook_url: "https://example.test/hook".into(),
            principal: Some(ConnectionPrincipal::App),
            resume: None,
        }
    }

    fn pending(
        challenges: Vec<AuthorizationChallenge>,
    ) -> adam_harness::authorization::PendingAuthorizationState {
        adam_harness::authorization::PendingAuthorizationState {
            activity_root_turn_ids: None,
            requesters: Default::default(),
            challenges,
        }
    }

    fn callback_payload(connection: &str, attempt_id: &str) -> DeliverPayload {
        DeliverPayload {
            extra: serde_json::from_value(json!({
                "authorizationCallback": {
                    "attemptId": attempt_id,
                    "connectionName": connection,
                    "callback": { "params": {}, "method": "GET" },
                }
            }))
            .expect("payload"),
            ..Default::default()
        }
    }

    #[test]
    fn matches_one_callback_per_open_attempt() {
        let pending = pending(vec![challenge("github", "a1")]);
        let (matches, remaining) = match_authorization_callbacks(
            &pending,
            &[
                callback_payload("github", "a1"),
                DeliverPayload {
                    message: Some(adam_protocol::UserContent::text("hi")),
                    ..Default::default()
                },
            ],
        );
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].attempt_id, "a1");
        assert_eq!(remaining.len(), 1, "the ordinary message is kept");
    }

    #[test]
    fn a_repeated_callback_for_one_attempt_is_dropped() {
        let pending = pending(vec![challenge("github", "a1")]);
        let (matches, remaining) = match_authorization_callbacks(
            &pending,
            &[
                callback_payload("github", "a1"),
                callback_payload("github", "a1"),
            ],
        );
        assert_eq!(matches.len(), 1);
        assert!(remaining.is_empty());
    }

    /// eve: "ignores an unmatched attempt %s" (`undefined`, `"another-attempt"`).
    #[test]
    fn ignores_an_unmatched_attempt() {
        let pending = pending(vec![challenge("crm", "attempt-1")]);
        for attempt_id in [None, Some("another-attempt")] {
            let payload = DeliverPayload {
                extra: serde_json::from_value(json!({
                    "authorizationCallback": {
                        "attemptId": attempt_id,
                        "connectionName": "crm",
                        "callback": { "params": {} },
                    }
                }))
                .expect("payload"),
                ..Default::default()
            };
            let (matches, _) = match_authorization_callbacks(&pending, &[payload]);
            assert!(matches.is_empty(), "attempt {attempt_id:?} must not match");
        }
    }

    /// eve: "carries the resolved connection instance into the callback result".
    #[test]
    fn carries_the_resolved_connection_instance_into_the_callback_result() {
        let mut challenge = challenge("crm", "attempt-1");
        challenge.instance_id = Some("connection:instance-a".into());
        let pending = pending(vec![challenge]);
        let (matches, remaining) =
            match_authorization_callbacks(&pending, &[callback_payload("crm", "attempt-1")]);
        assert_eq!(matches.len(), 1);
        assert_eq!(
            matches[0].challenge.instance_id.as_deref(),
            Some("connection:instance-a")
        );
        assert!(remaining.is_empty());
    }

    #[test]
    fn a_stale_callback_matches_nothing() {
        let pending = pending(vec![challenge("github", "a1")]);
        let (matches, remaining) =
            match_authorization_callbacks(&pending, &[callback_payload("github", "old")]);
        assert!(matches.is_empty());
        assert!(remaining.is_empty(), "a callback is never model input");
        let (matches, _) =
            match_authorization_callbacks(&pending, &[callback_payload("other", "a1")]);
        assert!(matches.is_empty());
    }

    #[test]
    fn a_matched_delivery_without_payloads_is_consumed_entirely() {
        let mut ctx = ContextContainer::new();
        let mut state = adam_protocol::JsonObject::new();
        state.insert(
            adam_harness::authorization::PENDING_AUTHORIZATION_KEY.into(),
            serde_json::to_value(pending(vec![challenge("github", "a1")])).expect("state"),
        );
        let session = DurableSession {
            state: Some(state),
            ..Default::default()
        };
        let mut delivery = Some(DeliverHookPayload {
            payloads: vec![callback_payload("github", "a1")],
            ..Default::default()
        });
        let taken = take_authorization_callbacks(&mut ctx, &session, &mut delivery).unwrap();
        assert_eq!(taken.matches.len(), 1);
        assert!(delivery.is_none());
        assert!(
            adam_harness::authorization::get_pending_authorization(taken.session.state.as_ref())
                .is_none(),
            "the answered attempt is cleared"
        );
    }
    #[test]
    fn requester_snapshot_requires_exact_normal_attempt_and_never_uses_candidate_or_stale_callback()
    {
        let mut candidate = challenge("github", "candidate");
        candidate.candidate_id = Some("approval-bob".into());
        let mut pending = pending(vec![challenge("linear", "normal"), candidate]);
        pending.requesters.insert("normal".into(), None);
        pending.requesters.insert("candidate".into(), None);
        for (name, attempt, expected) in [
            ("linear", "normal", Some(None)),
            ("github", "candidate", None),
        ] {
            let (matched, _) =
                match_authorization_callbacks(&pending, &[callback_payload(name, attempt)]);
            assert_eq!(matched[0].requester, expected);
        }
        for (name, attempt) in [("linear", "stale"), ("github", "normal")] {
            assert!(
                match_authorization_callbacks(&pending, &[callback_payload(name, attempt)])
                    .0
                    .is_empty()
            );
        }
    }
}
