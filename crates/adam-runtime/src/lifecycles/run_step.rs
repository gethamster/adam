//! One harness step inside the unified context (`context/run-step.ts`).
//!
//! The provider engine (`with_context_scope` / `run_step`) is generic and lives in
//! `adam_context::provider`. What eve puts in `run-step.ts` on top of it is the concrete,
//! ordered framework provider list and the `HarnessSession`/`StepResult` binding; that is what
//! this module supplies.
//!
//! Session runs first (it depends only on durable seed values). Later providers may read
//! framework-derived virtual values through the unified context view. The connection and sandbox
//! providers are owned by their own crates and are passed in as `additional`, in eve's order,
//! until they exist.

use adam_context::provider::{ContextScopeResult, FrameworkContextProvider, with_context_scope};
use adam_context::session_provider::SessionProvider;
use adam_context::{SharedContext, provider};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::types::{HarnessSession, StepResult};

/// A framework provider for the harness session/step-result pair.
pub type HarnessFrameworkProvider = dyn FrameworkContextProvider<HarnessSession, StepResult>;

/// eve's `frameworkProviders`: the session provider, then whatever the caller adds.
pub fn framework_providers<'a>(
    additional: &[&'a HarnessFrameworkProvider],
) -> Vec<&'a HarnessFrameworkProvider> {
    let mut providers: Vec<&HarnessFrameworkProvider> = vec![&SessionProvider];
    providers.extend_from_slice(additional);
    providers
}

/// `withContextScope`: runs `callback` inside a fully initialized scope with every framework
/// provider built and committed.
pub async fn with_harness_context_scope<T, F>(
    ctx: SharedContext,
    harness_session: HarnessSession,
    additional: &[&HarnessFrameworkProvider],
    callback: F,
) -> Result<ContextScopeResult<T, HarnessSession>, BoxError>
where
    T: 'static,
    F: FnOnce(
        HarnessSession,
    ) -> BoxFuture<'static, Result<ContextScopeResult<T, HarnessSession>, BoxError>>,
{
    let providers = framework_providers(additional);
    with_context_scope(ctx, harness_session, &providers, callback).await
}

/// `runStep`: runs one harness step inside the unified context.
pub async fn run_harness_step<F>(
    ctx: SharedContext,
    harness_session: HarnessSession,
    additional: &[&HarnessFrameworkProvider],
    callback: F,
) -> Result<StepResult, BoxError>
where
    F: FnOnce(HarnessSession) -> BoxFuture<'static, Result<StepResult, BoxError>>,
{
    let providers = framework_providers(additional);
    provider::run_step(ctx, harness_session, &providers, callback).await
}
