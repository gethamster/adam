//! Invocation-owned sign-in completion reports and their exact captured-call facts.
use super::{AuthorizationChallenge, AuthorizationResult, NamedAuthorizationResult};
use crate::types::SessionStateMap;
use crate::{HarnessError, HarnessResult};
use adam_context::keys::SESSION_ID_KEY;
use adam_context::{ContextContainer, ContextReaderExt, current_context};

/// Restores only the native per-invocation authorization capability after model preparation.
#[doc(hidden)]
pub type NativeAuthorizationScope = std::sync::Arc<dyn Fn(&mut ContextContainer) + Send + Sync>;
adam_context::context_key!(transient static NATIVE_AUTHORIZATION_SCOPE: NativeAuthorizationScope = "eve.internal.nativeAuthorizationScope");

#[doc(hidden)]
pub fn install_native_authorization_scope(
    context: &mut ContextContainer,
    install: NativeAuthorizationScope,
) {
    install(context);
    context.set_virtual_context(&NATIVE_AUTHORIZATION_SCOPE, install);
}

pub(crate) fn current_native_authorization_scope() -> Option<NativeAuthorizationScope> {
    current_context().and_then(|context| context.lock().get(&NATIVE_AUTHORIZATION_SCOPE).cloned())
}

/// Native completion observation. The callback/result remains private to its invocation.
#[doc(hidden)]
pub type AuthorizationCompletionReporter = std::sync::Arc<
    dyn Fn(
            AuthorizationResult,
            Result<(), adam_definitions::connection::ConnectionAuthError>,
        ) -> adam_definitions::BoxFuture<'static, HarnessResult<()>>
        + Send
        + Sync,
>;

#[doc(hidden)]
pub struct CompletionReport {
    report: AuthorizationCompletionReporter,
    before: parking_lot::Mutex<Option<BeforeAuthorizationCompletion>>,
    matched: Vec<AuthorizationResult>,
    required_calls: parking_lot::Mutex<Vec<NamedAuthorizationResult>>,
    sealed: std::sync::atomic::AtomicBool,
    session_id: Option<String>,
    attempted: parking_lot::Mutex<Vec<AuthorizationResult>>,
    acknowledged: parking_lot::Mutex<Vec<AuthorizationResult>>,
    failure_settled: std::sync::atomic::AtomicBool,
    failure: parking_lot::Mutex<Option<HarnessError>>,
}

adam_context::context_key!(transient static COMPLETION_REPORT_KEY: std::sync::Arc<CompletionReport> = "eve.internal.authorizationCompletionReport");

/// Installed only by the native callback owner after matching its private pending attempts.
#[doc(hidden)]
pub fn install_completion_reporter(
    context: &mut ContextContainer,
    matched: Vec<AuthorizationResult>,
    report: AuthorizationCompletionReporter,
) {
    context.set_virtual_context(
        &COMPLETION_REPORT_KEY,
        std::sync::Arc::new(CompletionReport {
            report,
            before: parking_lot::Mutex::new(None),
            matched,
            required_calls: parking_lot::Mutex::new(Vec::new()),
            sealed: std::sync::atomic::AtomicBool::new(false),
            session_id: context.get(&SESSION_ID_KEY).cloned(),
            attempted: parking_lot::Mutex::new(Vec::new()),
            acknowledged: parking_lot::Mutex::new(Vec::new()),
            failure_settled: std::sync::atomic::AtomicBool::new(false),
            failure: parking_lot::Mutex::new(None),
        }),
    );
}

#[doc(hidden)]
pub type BeforeAuthorizationCompletion = std::sync::Arc<
    dyn Fn(AuthorizationResult) -> adam_definitions::BoxFuture<'static, HarnessResult<()>>
        + Send
        + Sync,
>;
#[doc(hidden)]
pub fn install_before_authorization_completion(
    context: &mut ContextContainer,
    before: BeforeAuthorizationCompletion,
) {
    if let Some(report) = context.get(&COMPLETION_REPORT_KEY) {
        *report.before.lock() = Some(before);
    }
}
#[doc(hidden)]
pub async fn before_authorization_completion(result: &AuthorizationResult) -> HarnessResult<()> {
    let Some(report) = current_completion_report() else {
        return Ok(());
    };
    if report.sealed.load(std::sync::atomic::Ordering::Acquire) {
        return Err(HarnessError::from(adam_model::ModelError::Aborted));
    }
    let before = report.before.lock().clone();
    if let Some(before) = before
        && let Err(error) = before(result.clone()).await
    {
        *report.failure.lock() = Some(error.clone());
        return Err(error);
    }
    Ok(())
}

#[doc(hidden)]
#[derive(Clone)]
pub struct CancelledSignInPublication {
    pub challenge: AuthorizationChallenge,
    pub original: crate::pending_input_batches::PendingInputBatchEvent,
    pub current: crate::pending_input_batches::PendingInputBatchEvent,
}
#[doc(hidden)]
pub fn cancelled_signin_publications(
    session: &crate::types::HarnessSession,
    turn_id: &str,
) -> HarnessResult<Vec<CancelledSignInPublication>> {
    crate::signin_resume::cancelled_publications(session, turn_id)
}

/// Exact metadata from private captured calls; no callback/public projection can construct it.
#[doc(hidden)]
pub fn captured_signin_fingerprint(
    session: &crate::types::HarnessSession,
    challenge: &AuthorizationChallenge,
) -> HarnessResult<Option<String>> {
    crate::signin_resume::binding_fingerprint(session, challenge)
}
#[doc(hidden)]
pub struct SignInPublicationObservation {
    pub attempt_id: String,
    pub challenge_sha256: String,
    pub call_sha256: Option<String>,
    pub acknowledged: bool,
}
#[doc(hidden)]
pub fn fold_logged_signin_publications(
    state: Option<&SessionStateMap>,
    publications: &[SignInPublicationObservation],
) -> HarnessResult<Option<SessionStateMap>> {
    crate::signin_resume::fold_logged_publications(state, publications)
}

/// Marks ordinary Session callbacks whose original inline calls must be retained. Approval
/// candidates and workflow-body callbacks have separate owners and do not set this value.
#[doc(hidden)]
pub fn require_captured_signin_calls(
    context: &mut ContextContainer,
    results: Vec<NamedAuthorizationResult>,
) {
    if let Some(report) = context.get(&COMPLETION_REPORT_KEY) {
        *report.required_calls.lock() = results;
    }
}
pub(crate) fn required_signin_calls() -> Vec<NamedAuthorizationResult> {
    current_completion_report()
        .map(|report| report.required_calls.lock().clone())
        .unwrap_or_default()
}

/// Owns only this invocation's completion publisher, including detached tool futures.
#[doc(hidden)]
pub struct CompletionReportOwner(std::sync::Arc<CompletionReport>);
impl Drop for CompletionReportOwner {
    fn drop(&mut self) {
        self.0
            .sealed
            .store(true, std::sync::atomic::Ordering::Release);
    }
}
#[doc(hidden)]
pub fn completion_report_owner() -> Option<CompletionReportOwner> {
    current_completion_report().map(CompletionReportOwner)
}

/// Reports actual strategy completion before the protected call can receive its token.
#[doc(hidden)]
pub async fn report_authorization_completion(
    result: AuthorizationResult,
    outcome: Result<(), adam_definitions::connection::ConnectionAuthError>,
) -> HarnessResult<()> {
    let report = current_context().and_then(|ctx| ctx.lock().get(&COMPLETION_REPORT_KEY).cloned());
    report_completion_to(report.as_ref(), result, outcome).await
}

pub(crate) async fn report_completion_to(
    report: Option<&std::sync::Arc<CompletionReport>>,
    result: AuthorizationResult,
    outcome: Result<(), adam_definitions::connection::ConnectionAuthError>,
) -> HarnessResult<()> {
    let Some(report) = report else {
        return Ok(());
    };
    if report.sealed.load(std::sync::atomic::Ordering::Acquire) {
        return Err(HarnessError::from(adam_model::ModelError::Aborted));
    }
    if let Some(error) = report.failure.lock().clone() {
        return Err(error);
    }
    {
        let mut attempted = report.attempted.lock();
        if !attempted.contains(&result) {
            attempted.push(result.clone());
        }
    }
    if let Err(error) = (report.report)(result.clone(), outcome).await {
        *report.failure.lock() = Some(error.clone());
        return Err(error);
    }
    let mut acknowledged = report.acknowledged.lock();
    if !acknowledged.contains(&result) {
        acknowledged.push(result);
    }
    if report.sealed.load(std::sync::atomic::Ordering::Acquire) {
        return Err(HarnessError::from(adam_model::ModelError::Aborted));
    }
    Ok(())
}

pub(crate) fn restore_completion_report(
    context: &mut ContextContainer,
    report: std::sync::Arc<CompletionReport>,
) {
    context.set_virtual_context(&COMPLETION_REPORT_KEY, report);
}

pub(crate) fn is_matched_completion(result: &AuthorizationResult) -> bool {
    current_completion_report().is_some_and(|report| {
        !report.sealed.load(std::sync::atomic::Ordering::Acquire) && report.matched.contains(result)
    })
}

#[doc(hidden)]
pub fn current_completion_report() -> Option<std::sync::Arc<CompletionReport>> {
    current_context().and_then(|ctx| ctx.lock().get(&COMPLETION_REPORT_KEY).cloned())
}

#[doc(hidden)]
pub fn check_completion_report(
    report: Option<&std::sync::Arc<CompletionReport>>,
) -> HarnessResult<()> {
    match report.and_then(|report| report.failure.lock().clone()) {
        Some(error)
            if error.is_boundary_hook()
                || crate::session_stream_write_error::find_session_stream_write_error(&error)
                    .is_some() =>
        {
            Err(error)
        }
        Some(error) => Err(HarnessError::boundary_hook(error)),
        None => Ok(()),
    }
}

pub(crate) fn completion_failure_settled(report: Option<&std::sync::Arc<CompletionReport>>) {
    if let Some(report) = report {
        report
            .failure_settled
            .store(true, std::sync::atomic::Ordering::Release);
    }
}
#[doc(hidden)]
pub fn check_unhandled_completion_report(
    report: Option<&std::sync::Arc<CompletionReport>>,
) -> HarnessResult<()> {
    if report.is_some_and(|report| {
        report
            .failure_settled
            .load(std::sync::atomic::Ordering::Acquire)
    }) {
        return Ok(());
    }
    check_completion_report(report)
}

/// Folds only this Session's actual completion publication facts into its retained calls.
#[doc(hidden)]
pub fn fold_completion_reports(
    session_id: &str,
    state: Option<&SessionStateMap>,
    reports: &[std::sync::Arc<CompletionReport>],
) -> HarnessResult<Option<SessionStateMap>> {
    let mut next = state.cloned();
    for report in reports
        .iter()
        .filter(|report| report.session_id.as_deref() == Some(session_id))
    {
        next = crate::signin_resume::fold_publications(
            next.as_ref(),
            &report.attempted.lock(),
            &report.acknowledged.lock(),
        )?;
    }
    Ok(next)
}
