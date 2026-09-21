//! Progress instrumentation for the login/model flows (eve
//! `setup/flows/model-login-progress.ts`).
//!
//! eve times four fixed login stages through its structured logger. adam has
//! no structured-logging sink wired into `adam-setup` yet, so
//! [`measure_login_stage`] emits through `tracing` instead (fixed stage names
//! and an elapsed duration only — never credentials, team names, or provider
//! responses, exactly as eve's comment requires) and [`with_login_progress`]
//! keeps eve's "do not paint a spinner for quick local work" delay.

use std::future::Future;
use std::time::Duration;

use crate::SetupResult;
use crate::env::Clock;
use crate::prompter::{Prompter, with_spinner};

/// A named phase of a login attempt (eve `LoginStage`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginStage {
    SourceInspection,
    GatewayCatalog,
    Authentication,
    Activation,
}

impl LoginStage {
    fn as_str(self) -> &'static str {
        match self {
            Self::SourceInspection => "source_inspection",
            Self::GatewayCatalog => "gateway_catalog",
            Self::Authentication => "authentication",
            Self::Activation => "activation",
        }
    }
}

/// Fixed stage names and durations only: no credentials, team names, or
/// provider responses (eve `measureLoginStage`). `clock` is injected rather
/// than reading `std::time::Instant::now()` directly, matching every other
/// timing point in this crate.
pub async fn measure_login_stage<T, F>(clock: &dyn Clock, stage: LoginStage, task: F) -> T
where
    F: Future<Output = T>,
{
    let started = clock.now();
    let result = task.await;
    let elapsed_ms = (clock.now() - started).num_milliseconds().max(0) as u64;
    tracing::debug!(stage = stage.as_str(), elapsed_ms, "setup.model-login");
    result
}

/// Avoids painting a loading phase for quick local work (eve
/// `withLoginProgress`, a 150ms-delayed [`with_spinner`]).
pub async fn with_login_progress<T, F>(
    prompter: &dyn Prompter,
    message: &str,
    task: F,
) -> SetupResult<T>
where
    F: Future<Output = SetupResult<T>>,
{
    with_spinner(prompter, message, Duration::from_millis(150), task).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn measure_login_stage_returns_the_task_result() {
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let value = measure_login_stage(&clock, LoginStage::Authentication, async { 42 }).await;
        assert_eq!(value, 42);
    }
}
