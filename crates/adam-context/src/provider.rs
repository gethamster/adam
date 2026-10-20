//! Framework context providers and the step scope that drives them (`context/provider.ts`,
//! `context/run-step.ts`).
//!
//! Providers are generic over the harness session type `S` and step result type `R`, which the
//! harness crate defines; this crate only orchestrates their lifecycle.

use adam_definitions::{BoxError, BoxFuture};

use crate::container::{SharedContext, scoped};

/// Value returned by a provider's `create`: the provider stored its step-local value on the
/// context itself; `session` carries an optional harness session patch produced while deriving it.
pub struct ProviderResult<S> {
    pub session: Option<S>,
}

impl<S> ProviderResult<S> {
    pub fn created() -> Self {
        Self { session: None }
    }
    pub fn with_session(session: S) -> Self {
        Self {
            session: Some(session),
        }
    }
}

/// Framework-only provider contract.
///
/// Framework providers may derive virtual values from context, observe the current harness
/// session, and optionally commit mutable provider-owned state back onto the harness session
/// after the authored step completes.
pub trait FrameworkContextProvider<S: Send + 'static, R: Send + 'static>: Send + Sync {
    /// Name of the context key this provider populates.
    fn key_name(&self) -> &str;

    /// Builds the step-local value and stores it under the provider's key with
    /// `set_virtual_context`. Returns `None` when the provider does not apply to this session.
    fn create<'a>(
        &'a self,
        ctx: &'a SharedContext,
        session: &'a S,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<S>>, BoxError>>;

    /// Commits provider-owned state onto the session after the authored step completes.
    fn commit<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        session: S,
    ) -> BoxFuture<'a, Result<S, BoxError>> {
        Box::pin(async move { Ok(session) })
    }

    /// Rolls back provider-owned effects when the callback or a later commit fails.
    fn rollback<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        _cause: &'a BoxError,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }

    /// Releases step-local resources after commit or rollback, on success and failure alike.
    /// Disposal must not fail; implementations handle best-effort close errors internally.
    fn dispose<'a>(&'a self, _ctx: &'a SharedContext) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// Adds provider-owned durable effects to a successfully committed harness step.
    fn decorate_step_result<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        result: R,
    ) -> BoxFuture<'a, Result<R, BoxError>> {
        Box::pin(async move { Ok(result) })
    }
}

/// Result of a callback run inside a context scope.
pub struct ContextScopeResult<T, S> {
    pub result: T,
    pub session: S,
}

/// A step result that carries the harness session it produced.
pub trait StepResultLike<S> {
    fn session(&self) -> &S;
    fn with_session(self, session: S) -> Self;
}

/// Error raised when a scope's callback failed and at least one rollback also failed.
#[derive(Debug)]
pub struct ContextRollbackError {
    pub cause: BoxError,
    pub rollback_errors: Vec<BoxError>,
}

impl std::fmt::Display for ContextRollbackError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Framework context rollback did not complete.")?;
        write!(f, " cause: {}", self.cause)?;
        for error in &self.rollback_errors {
            write!(f, "; rollback: {error}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ContextRollbackError {}

/// Runs `callback` inside a fully-initialized scope with every provider built and committed.
///
/// The callback receives the enriched session and must return both its own result and the
/// (possibly mutated) session so provider commit hooks can persist provider-owned state.
pub async fn with_context_scope<S, R, T, F>(
    ctx: SharedContext,
    harness_session: S,
    providers: &[&dyn FrameworkContextProvider<S, R>],
    callback: F,
) -> Result<ContextScopeResult<T, S>, BoxError>
where
    S: Send + 'static,
    R: Send + 'static,
    T: 'static,
    F: FnOnce(S) -> BoxFuture<'static, Result<ContextScopeResult<T, S>, BoxError>>,
{
    let mut session = harness_session;
    let mut created: Vec<&dyn FrameworkContextProvider<S, R>> = Vec::new();
    ctx.lock().clear_virtual_context();

    let outcome: Result<ContextScopeResult<T, S>, BoxError> = async {
        for provider in providers {
            if let Some(result) = provider.create(&ctx, &session).await? {
                created.push(*provider);
                if let Some(patched) = result.session {
                    session = patched;
                }
            }
        }
        let scope_result = scoped(ctx.clone(), callback(session)).await?;
        let mut committed = scope_result.session;
        for provider in &created {
            committed = provider.commit(&ctx, committed).await?;
        }
        Ok(ContextScopeResult {
            result: scope_result.result,
            session: committed,
        })
    }
    .await;

    let outcome: Result<ContextScopeResult<T, S>, BoxError> = match outcome {
        Ok(result) => Ok(result),
        Err(error) => {
            let mut rollback_errors = Vec::new();
            for provider in created.iter().rev() {
                if let Err(rollback_error) = provider.rollback(&ctx, &error).await {
                    rollback_errors.push(rollback_error);
                }
            }
            if rollback_errors.is_empty() {
                Err(error)
            } else {
                Err(Box::new(ContextRollbackError {
                    cause: error,
                    rollback_errors,
                }))
            }
        }
    };
    // Every successfully created provider releases resources after commit or rollback,
    // including when a later provider's creation fails (Eve #4797).
    for provider in created.iter().rev() {
        provider.dispose(&ctx).await;
    }
    outcome
}

/// Runs one harness step inside the unified context: provider lifecycle through
/// [`with_context_scope`], then step-result decoration by every applicable provider.
pub async fn run_step<S, R, F>(
    ctx: SharedContext,
    harness_session: S,
    providers: &[&dyn FrameworkContextProvider<S, R>],
    callback: F,
) -> Result<R, BoxError>
where
    S: Clone + Send + 'static,
    R: StepResultLike<S> + Send + 'static,
    F: FnOnce(S) -> BoxFuture<'static, Result<R, BoxError>>,
{
    let scoped_result = with_context_scope(ctx.clone(), harness_session, providers, |enriched| {
        let future = callback(enriched);
        Box::pin(async move {
            let result = future.await?;
            let session = result.session().clone();
            Ok(ContextScopeResult { result, session })
        })
    })
    .await?;

    let mut result = scoped_result.result.with_session(scoped_result.session);
    for provider in providers {
        let applies = ctx.lock().get_erased_name(provider.key_name());
        if applies {
            result = provider.decorate_step_result(&ctx, result).await?;
        }
    }
    Ok(result)
}
