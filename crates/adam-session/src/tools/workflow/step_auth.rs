//! Requester authorization inside a workflow tool body (`execution/tools/workflow/step.ts`,
//! `step-execution.ts` and `authorization-completion.ts`, folded into one type).
//!
//! eve runs the authored code that needs credentials as a nested `"use step"` whose
//! `ctx.getToken` / `ctx.requireAuth` resolve through a fresh authorization context, and loops
//! from the `"use workflow"` side: a step that ends in an authorization signal has its challenge
//! reported to the owning session (`authorization.required` on the session stream, acknowledged
//! through a reply hook), the workflow waits for the sign-in callback on a hook it owns, records
//! the callback result and re-invokes the step, whose `getToken` now completes the pending
//! authorization and mints the token. adam's workflow tool body is one durable unit with no
//! separate step, so the same loop lives here:
//!
//! - `ctx.get_token` loops *inside* the call: a `Required` outcome signs in and retries, so the
//!   body never re-runs for the implicit case;
//! - `ctx.require_auth` returns the error the body propagates, and
//!   [`execute_workflow_body`](crate::tools::workflow::body::execute_workflow_body) re-runs the
//!   body after the sign-in — the analogue of eve re-invoking the step.
//!
//! The capability itself is the connections tier's [`AuthorizationContext`], run under an ambient
//! context this type owns for the body's lifetime: the session identity and requester auth the
//! run carried in its input, the deployment's callback base URL, the hook token the callback URL
//! resumes (`AUTHORIZATION_HOOK_KEY`), the callback results collected so far
//! (`PENDING_AUTHORIZATION_RESULT_KEY`) and the per-body bearer cache.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_connections::authorization_context::AuthorizationContext;
use adam_connections::callback_route::AuthorizationCallbackPayload;
use adam_connections::errors::is_connection_authorization_required_error;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, scoped, share};
use adam_definitions::authorization::AuthorizationChallenge;
use adam_definitions::connection::{
    AuthorizationCallback, ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::CancelToken;
use adam_harness::authorization::{
    AUTHORIZATION_HOOK_KEY, AuthorizationResult, CALLBACK_BASE_URL_KEY, NamedAuthorizationResult,
    PENDING_AUTHORIZATION_RESULT_KEY,
};
use adam_protocol::{
    AuthorizationCompletedData, AuthorizationOutcome, AuthorizationRequiredData, JsonValue,
    SubagentAuthorizationEvent, SubagentAuthorizationEventHookPayload, WorkflowToolRequest,
    WorkflowToolRunRef,
};
use adam_workflow::{HookHandle, HookOptions, HookPurpose, WorkflowCtx};
use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;

use crate::tools::workflow::types::WorkflowToolRunSession;
use crate::tools::workflow::workflow::RESUME_OWNER_HOOK_STEP;

/// The requester-authorization capability of one workflow tool body.
pub struct WorkflowBodyAuthorization {
    ctx: WorkflowCtx,
    from: WorkflowToolRunRef,
    owner_inbox: String,
    abort: CancelToken,
    /// The ambient context the authorization capability resolves in.
    context: SharedContext,
    tool_name: String,
    requester: Option<adam_protocol::SessionAuthContext>,
    owner_report_failed: AtomicBool,
    // Hold the report barrier through ACK before any caller can receive its resolved bearer.
    completion_gate: tokio::sync::Mutex<()>,
    /// The capability of the current body run. eve builds one per `"use step"` invocation
    /// (`withWorkflowStepAuthorization`), so a re-run body that constructs a fresh inline
    /// provider object is not mistaken for a second anonymous provider; the run-wide state that
    /// must survive a re-run (callback results, the bearer cache) lives in `context` instead.
    auth: Mutex<Arc<AuthorizationContext>>,
    /// Challenges reported to the owner and not yet settled, keyed by attempt id
    /// (`pending` in `executeAuthorizedStep`).
    pending: Mutex<IndexMap<String, AuthorizationChallenge>>,
    completions: Arc<
        Mutex<
            Vec<(
                adam_harness::authorization::AuthorizationResult,
                Result<(), ConnectionAuthError>,
            )>,
        >,
    >,
}

impl WorkflowBodyAuthorization {
    /// Builds the capability for one body. `callback_base_url` is the deployment origin the
    /// sign-in callback URLs are minted against; without it interactive authorization fails
    /// closed with the connections tier's own "no callback URL" diagnostic.
    pub fn new(
        ctx: WorkflowCtx,
        from: WorkflowToolRunRef,
        owner_inbox: String,
        abort: CancelToken,
        session: &WorkflowToolRunSession,
        tool_name: &str,
        callback_base_url: Option<String>,
    ) -> Self {
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, session.id.clone());
        container.set(&AUTH_KEY, session.auth.current.clone());
        if let Some(base_url) = callback_base_url {
            container.set(&CALLBACK_BASE_URL_KEY, base_url);
        }
        let completions = Arc::new(Mutex::new(Vec::new()));
        let observed = completions.clone();
        adam_harness::authorization::install_completion_reporter(
            &mut container,
            Vec::new(),
            Arc::new(move |result, outcome| {
                observed.lock().push((result, outcome));
                Box::pin(async { Ok(()) })
            }),
        );
        Self {
            ctx,
            from,
            owner_inbox,
            abort,
            context: share(container),
            tool_name: tool_name.to_string(),
            requester: session.auth.current.clone(),
            owner_report_failed: AtomicBool::new(false),
            completion_gate: tokio::sync::Mutex::new(()),
            auth: Mutex::new(Arc::new(AuthorizationContext::with_principal_snapshot(
                tool_name,
                session.auth.current.clone(),
            ))),
            pending: Mutex::new(IndexMap::new()),
            completions,
        }
    }

    /// `ctx.get_token(provider, options)`: resolves the bearer, signing the requester in first
    /// when the provider reports that authorization is required.
    pub async fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> Result<TokenResult, ConnectionAuthError> {
        loop {
            self.check_available()?;
            let auth = self.auth.lock().clone();
            let attempt = scoped(
                self.context.clone(),
                auth.get_token(provider.clone(), options.clone()),
            )
            .await;
            {
                let _report = self.completion_gate.lock().await;
                self.check_available()?;
                self.report_completed_authorizations().await?;
            }
            match attempt {
                Ok(token) => return Ok(token),
                Err(error) if is_connection_authorization_required_error(&error) => {
                    self.sign_in(error).await?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn check_available(&self) -> Result<(), ConnectionAuthError> {
        if self.abort.is_cancelled() {
            return Err(ConnectionAuthError::Other(
                "Workflow authorization cancelled.".into(),
            ));
        }
        if self.owner_report_failed.load(Ordering::Acquire) {
            return Err(owner_report_error());
        }
        Ok(())
    }

    /// `ctx.require_auth(provider, options)`: records the scope and returns the error the body
    /// propagates; the body runner then signs in and re-runs the body.
    pub fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError {
        self.auth.lock().require_auth(provider, options)
    }

    /// Handles the authorization error a body returned: signs the requester in when the error
    /// is a `Required` this capability recorded, so the caller can re-run the body. Any other
    /// error comes back unchanged.
    pub async fn resolve_body_error(
        &self,
        error: ConnectionAuthError,
    ) -> Result<(), ConnectionAuthError> {
        if !is_connection_authorization_required_error(&error) {
            self.report_pending(AuthorizationOutcome::Failed).await;
            return Err(error);
        }
        self.sign_in(error).await?;
        // The re-run gets a fresh capability, as eve's re-invoked step does.
        *self.auth.lock() = Arc::new(AuthorizationContext::with_principal_snapshot(
            &self.tool_name,
            self.requester.clone(),
        ));
        Ok(())
    }

    /// Settles the challenges still open once the body finished: consumed callback results
    /// were authorized (`reconcileCompletedAuthorizations`), everything else failed
    /// (`reportPendingAsFailed`).
    pub async fn settle(&self, succeeded: bool) {
        let _report = self.completion_gate.lock().await;
        if self.report_completed_authorizations().await.is_err() {
            tracing::warn!("Workflow authorization settlement was not acknowledged by its owner");
        }
        if succeeded {
            let remaining: Vec<String> = {
                let guard = self.context.lock();
                guard
                    .get(&PENDING_AUTHORIZATION_RESULT_KEY)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|entry| entry.result.attempt_id)
                    .collect()
            };
            let authorized: Vec<AuthorizationChallenge> = {
                let mut pending = self.pending.lock();
                let ids: Vec<String> = pending
                    .keys()
                    .filter(|attempt_id| !remaining.contains(attempt_id))
                    .cloned()
                    .collect();
                ids.iter()
                    .filter_map(|attempt_id| pending.shift_remove(attempt_id))
                    .collect()
            };
            for challenge in authorized {
                self.report(&challenge, Some(AuthorizationOutcome::Authorized))
                    .await;
            }
        }
        self.report_pending(AuthorizationOutcome::Failed).await;
    }

    /// Mints the challenge for a recorded `Required` error, reports it, waits for the sign-in
    /// callback and records the result for the next `get_token`.
    async fn sign_in(&self, error: ConnectionAuthError) -> Result<(), ConnectionAuthError> {
        self.check_available()?;
        let hook = self.ctx.create_hook(HookOptions {
            purpose: Some(HookPurpose::ConnectionAuthorization),
            ..Default::default()
        });
        self.context
            .lock()
            .set(&AUTHORIZATION_HOOK_KEY, hook.token().to_string());
        let signal = self.start_challenges(error).await;
        let outcome = match signal {
            Err(error) => {
                // The loop guard: a scope authorized this body that still reports `Required`
                // has a token the service itself rejected (`token_rejected_after_authorization`).
                self.report_pending(AuthorizationOutcome::Failed).await;
                Err(error)
            }
            Ok(signal) => self.collect_callbacks(&hook, signal.challenges).await,
        };
        hook.dispose();
        outcome
    }

    /// Mints the challenges for one `Required` error (`start_authorization`) as a journaled step,
    /// as eve's `"use step"` authorization attempt does: a challenge's attempt id is a fresh ULID
    /// and the provider call is I/O, so a replayed body must read both back from the journal.
    /// Minting them again would report one attempt id and wait for another, and a sign-in
    /// callback arriving after the run parked could never match.
    async fn start_challenges(
        &self,
        error: ConnectionAuthError,
    ) -> Result<adam_definitions::authorization::AuthorizationSignal, ConnectionAuthError> {
        let auth = self.auth.lock().clone();
        let context = self.context.clone();
        // A live failure keeps its exact error; a replayed one is rebuilt from its message.
        let live_error: Arc<Mutex<Option<ConnectionAuthError>>> = Arc::new(Mutex::new(None));
        let slot = live_error.clone();
        let recorded = self
            .ctx
            .step(
                "startWorkflowAuthorization",
                JsonValue::Null,
                move |_step, _input| {
                    let (auth, context, error, slot) =
                        (auth.clone(), context.clone(), error.clone(), slot.clone());
                    async move {
                        match scoped(context, auth.execution().handle_error(error, None)).await {
                            Ok(signal) => Ok(serde_json::json!({ "signal": signal })),
                            Err(error) => {
                                let message = error.to_string();
                                *slot.lock() = Some(error);
                                Ok(serde_json::json!({ "error": message }))
                            }
                        }
                    }
                },
            )
            .await
            .map_err(|error| ConnectionAuthError::Other(error.to_string()))?;
        if let Some(signal) = recorded.get("signal") {
            return serde_json::from_value(signal.clone())
                .map_err(|error| ConnectionAuthError::Other(error.to_string()));
        }
        let message = recorded
            .get("error")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        Err(live_error
            .lock()
            .take()
            .unwrap_or(ConnectionAuthError::Other(message)))
    }

    /// `collectAuthorizationCallbacks`: reports each challenge and waits for its callback.
    async fn collect_callbacks(
        &self,
        hook: &HookHandle,
        challenges: Vec<AuthorizationChallenge>,
    ) -> Result<(), ConnectionAuthError> {
        for challenge in challenges {
            let Some(attempt_id) = challenge.attempt_id.clone() else {
                return Err(ConnectionAuthError::Other(format!(
                    "Workflow authorization challenge \"{}\" has no attempt id.",
                    challenge.name
                )));
            };
            self.pending
                .lock()
                .insert(attempt_id.clone(), challenge.clone());
            self.report_with_reason(&challenge, None, None).await?;

            match self.wait_for_callback(hook, &challenge).await {
                Ok(callback) => {
                    let mut guard = self.context.lock();
                    let mut results = guard
                        .get(&PENDING_AUTHORIZATION_RESULT_KEY)
                        .cloned()
                        .unwrap_or_default();
                    results.push(NamedAuthorizationResult {
                        name: challenge.name.clone(),
                        result: AuthorizationResult {
                            attempt_id: Some(attempt_id),
                            instance_id: challenge.instance_id.clone(),
                            resume: challenge.resume.clone(),
                            callback,
                            hook_url: challenge.hook_url.clone(),
                            principal: challenge.principal.clone(),
                        },
                    });
                    guard.set(&PENDING_AUTHORIZATION_RESULT_KEY, results);
                }
                Err(error) => {
                    // Cancelled turns close their inbox; the owner discards further reports.
                    if !self.abort.is_cancelled() {
                        self.report_pending(AuthorizationOutcome::Failed).await;
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// `waitForCallback`: the first callback payload addressed to this exact attempt.
    async fn wait_for_callback(
        &self,
        hook: &HookHandle,
        challenge: &AuthorizationChallenge,
    ) -> Result<AuthorizationCallback, ConnectionAuthError> {
        loop {
            let next = futures::select_biased! {
                () = self.abort.cancelled().fuse() => {
                    return Err(ConnectionAuthError::Other(
                        "Workflow authorization cancelled.".to_string(),
                    ));
                }
                next = hook.next().fuse() => next,
            };
            let payload = next.map_err(|_| {
                ConnectionAuthError::Other(
                    "Authorization callback closed before sign-in completed.".to_string(),
                )
            })?;
            if let Some(callback) = read_callback(&payload, challenge) {
                return Ok(callback);
            }
        }
    }

    async fn report_completed_authorizations(&self) -> Result<(), ConnectionAuthError> {
        let completions = std::mem::take(&mut *self.completions.lock());
        for (result, outcome) in completions {
            let challenge = {
                let pending = self.pending.lock();
                result.attempt_id.as_ref().and_then(|id| {
                    let challenge = pending.get(id)?;
                    (challenge.instance_id == result.instance_id
                        && challenge.principal == result.principal
                        && challenge.hook_url == result.hook_url
                        && challenge.resume == result.resume)
                        .then(|| challenge.clone())
                })
            };
            if let Some(challenge) = challenge {
                let (outcome, reason) =
                    crate::authorization_callback_match::authorization_completion_outcome(outcome);
                self.report_with_reason(&challenge, Some(outcome), reason)
                    .await?;
                if let Some(id) = &challenge.attempt_id {
                    self.pending.lock().shift_remove(id);
                }
            }
        }
        Ok(())
    }

    /// Reports every still-open challenge with `outcome` and forgets them.
    async fn report_pending(&self, outcome: AuthorizationOutcome) {
        let pending: Vec<AuthorizationChallenge> =
            self.pending.lock().drain(..).map(|(_, c)| c).collect();
        for challenge in pending {
            self.report(&challenge, Some(outcome)).await;
        }
    }

    /// `reportAuthorization`: sends one `authorization.required` / `authorization.completed`
    /// event to the owner and waits for its acknowledgement. Terminal cleanup is best effort;
    /// required and completed authorization reports propagate failure before waiting or token use.
    async fn report(
        &self,
        challenge: &AuthorizationChallenge,
        outcome: Option<AuthorizationOutcome>,
    ) {
        if self
            .report_with_reason(challenge, outcome, None)
            .await
            .is_err()
        {
            tracing::warn!("Workflow authorization cleanup was not acknowledged by its owner");
        }
    }

    async fn report_with_reason(
        &self,
        challenge: &AuthorizationChallenge,
        outcome: Option<AuthorizationOutcome>,
        reason: Option<String>,
    ) -> Result<(), ConnectionAuthError> {
        if self.owner_report_failed.load(Ordering::Acquire) {
            return Err(owner_report_error());
        }
        let event = match outcome {
            None => SubagentAuthorizationEvent::AuthorizationRequired(required_authorization_data(
                challenge, &self.from,
            )),
            Some(outcome) => {
                SubagentAuthorizationEvent::AuthorizationCompleted(AuthorizationCompletedData {
                    name: challenge.name.clone(),
                    outcome,
                    sequence: self.from.sequence,
                    step_index: self.from.step_index,
                    turn_id: self.from.turn_id.clone(),
                    attempt_id: challenge.attempt_id.clone(),
                    authorization: Some(challenge.challenge.clone()),
                    candidate_id: None,
                    reason,
                })
            }
        };
        let request = WorkflowToolRequest::Authorization {
            event: SubagentAuthorizationEventHookPayload {
                input_source: None,
                call_id: self.from.call_id.clone(),
                child_session_id: self.from.run_id.clone(),
                event,
                kind: Default::default(),
                subagent_name: self.from.tool_name.clone(),
            },
        };
        let acknowledged = self.ctx.create_hook(HookOptions::default());
        let message = serde_json::json!({
            "kind": "request",
            "from": self.from,
            "replyTo": acknowledged.token(),
            "request": request,
        });
        let delivered = send_authorization_report(&self.ctx, &self.owner_inbox, message).await;
        let result = match delivered {
            Err(_) => Err(owner_report_error()),
            Ok(()) => futures::select_biased! {
                () = self.abort.cancelled().fuse() => Err(owner_report_error()),
                reply = acknowledged.next().fuse() => reply.map(|_| ()).map_err(|_| owner_report_error()),
            },
        };
        acknowledged.dispose();
        if result.is_err() {
            self.owner_report_failed.store(true, Ordering::Release);
        }
        result
    }
}

fn owner_report_error() -> ConnectionAuthError {
    ConnectionAuthError::Other(
        "Workflow authorization could not be acknowledged by its owner.".into(),
    )
}

/// Required reports cannot discard a failed owner resume and then wait forever for its ACK.
/// Historical Null results did not prove delivery: refuse them before waiting, without resend.
/// Only a checked native send can memoize the current success result; ACK remains separate.
async fn send_authorization_report(
    ctx: &WorkflowCtx,
    inbox: &str,
    message: JsonValue,
) -> Result<(), adam_workflow::WorkflowError> {
    let input = serde_json::json!({"inbox":inbox,"message":message});
    let delivered = ctx
        .step(RESUME_OWNER_HOOK_STEP, input, |step, input| async move {
            let inbox = input["inbox"].as_str().ok_or_else(|| {
                adam_workflow::StepError::fatal("The authorization owner report is invalid.")
            })?;
            let resume_id = format!("workflow-authorization:{}:{}", step.run_id, step.step_id);
            step.engine()
                .resume_hook_with_id(inbox, input["message"].clone(), Some(resume_id))
                .await
                .map_err(|error| match error {
                    adam_workflow::WorldError::ExecutionOwnershipLost => {
                        adam_workflow::StepError::OwnershipLost
                    }
                    _ => adam_workflow::StepError::failed(
                        "The workflow authorization owner report could not be delivered.",
                    ),
                })?;
            Ok(JsonValue::Bool(true))
        })
        .await?;
    if delivered != JsonValue::Bool(true) {
        return Err(adam_workflow::WorkflowError::failed(
            "The workflow authorization owner report has no checked delivery outcome.",
        ));
    }
    Ok(())
}

/// `readCallback`: the callback out of a `{ payloads: [{ authorizationCallback }] }` delivery
/// when it names this attempt; anything else is skipped.
fn read_callback(
    payload: &JsonValue,
    challenge: &AuthorizationChallenge,
) -> Option<AuthorizationCallback> {
    let payload: AuthorizationCallbackPayload = serde_json::from_value(payload.clone()).ok()?;
    payload
        .payloads
        .into_iter()
        .map(|envelope| envelope.authorization_callback)
        .find(|received| {
            Some(received.attempt_id.as_str()) == challenge.attempt_id.as_deref()
                && received.connection_name == challenge.name
        })
        .map(|received| received.callback)
}

/// Shared handle type the body context holds.
pub type SharedWorkflowBodyAuthorization = Arc<WorkflowBodyAuthorization>;

fn required_authorization_data(
    challenge: &AuthorizationChallenge,
    from: &WorkflowToolRunRef,
) -> AuthorizationRequiredData {
    AuthorizationRequiredData {
        principal_identity: challenge.principal_identity.clone(),
        principal_id: challenge
            .principal
            .as_ref()
            .and_then(|principal| principal.user_id())
            .map(str::to_string),
        description: format!("Sign in to {} to continue.", challenge.name),
        name: challenge.name.clone(),
        sequence: from.sequence,
        step_index: from.step_index,
        turn_id: from.turn_id.clone(),
        attempt_id: challenge.attempt_id.clone(),
        authorization: Some(challenge.challenge.clone()),
        candidate_id: None,
        webhook_url: Some(challenge.hook_url.clone()),
    }
}

#[cfg(test)]
#[path = "step_auth_report_tests.rs"]
mod report_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::ConnectionAuthorizationChallenge;

    fn challenge(attempt_id: &str, name: &str) -> AuthorizationChallenge {
        AuthorizationChallenge {
            principal_identity: None,
            attempt_id: Some(attempt_id.to_string()),
            candidate_id: None,
            instance_id: None,
            name: name.to_string(),
            challenge: ConnectionAuthorizationChallenge::default(),
            hook_url: "http://127.0.0.1/cb".to_string(),
            principal: None,
            resume: None,
        }
    }

    #[test]
    fn reports_the_trusted_challenge_principal_without_a_caller_fallback() {
        let from = WorkflowToolRunRef {
            call_id: "call-1".into(),
            execution: adam_protocol::WorkflowToolExecution::Blocking,
            input: Default::default(),
            run_id: "run-1".into(),
            sequence: 3,
            step_index: 2,
            tool_name: "protected".into(),
            turn_id: "turn-1".into(),
            task_id: None,
        };
        let mut challenge = challenge("attempt", "protected");
        challenge.principal = Some(adam_definitions::connection::ConnectionPrincipal::User {
            id: "employee:challenge-owner".into(),
            issuer: None,
            attributes: None,
        });
        challenge.principal_identity = Some(adam_protocol::AuthorizationPrincipalIdentity {
            authenticator: "verified-challenge-authenticator".into(),
            issuer: Some("corp".into()),
            principal_id: "employee:challenge-owner".into(),
            principal_type: "user".into(),
        });
        let event = required_authorization_data(&challenge, &from);
        assert_eq!(
            event.principal_id.as_deref(),
            Some("employee:challenge-owner")
        );
        assert_eq!(event.principal_identity, challenge.principal_identity);
        challenge.principal_identity = None;
        assert!(
            required_authorization_data(&challenge, &from)
                .principal_identity
                .is_none()
        );
        assert_eq!(event.attempt_id.as_deref(), Some("attempt"));
        for principal in [
            None,
            Some(adam_definitions::connection::ConnectionPrincipal::App),
            Some(adam_definitions::connection::ConnectionPrincipal::User {
                id: "".into(),
                issuer: None,
                attributes: None,
            }),
        ] {
            challenge.principal = principal;
            assert!(
                required_authorization_data(&challenge, &from)
                    .principal_id
                    .is_none()
            );
        }
    }

    #[test]
    fn reads_only_the_callback_addressed_to_the_attempt() {
        let payload = serde_json::json!({
            "kind": "authorization-callback",
            "payloads": [
                { "authorizationCallback": { "attemptId": "other", "connectionName": "svc", "callback": { "params": {}, "method": "GET" } } },
                { "authorizationCallback": { "attemptId": "a1", "connectionName": "svc", "callback": { "params": { "code": "u1" }, "method": "GET" } } }
            ]
        });
        let callback = read_callback(&payload, &challenge("a1", "svc")).expect("matched");
        assert_eq!(callback.params.get("code").map(String::as_str), Some("u1"));
        assert!(read_callback(&payload, &challenge("a1", "elsewhere")).is_none());
        assert!(
            read_callback(
                &serde_json::json!({ "kind": "cancel" }),
                &challenge("a1", "svc")
            )
            .is_none()
        );
    }
}
