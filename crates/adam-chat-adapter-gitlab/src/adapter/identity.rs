//! Best-effort bot discovery and self-event fencing from Chat #1006.
use super::*;
use std::time::{Duration, Instant};

const DETECT_TIMEOUT: Duration = Duration::from_secs(5);
const DETECT_COOLDOWN: Duration = Duration::from_secs(30);

impl GitLabAdapter {
    /// Discovery failure means unavailable identity, not failed initialization. Events may
    /// proceed only with a known numeric ID or an explicitly configured fallback name.
    #[expect(
        clippy::disallowed_methods,
        reason = "HTTP adapter admission is outside durable workflow bodies; retry admission uses a monotonic clock"
    )]
    pub(super) async fn ensure_identity(&self, initializing: bool) -> bool {
        let needs_lookup = self.bot_user_id().is_none()
            || initializing
                && self.config.user_name.is_none()
                && self.detected_name.get().is_none();
        if needs_lookup {
            // Waiting callers share the first lookup's result. Cancellation releases this
            // guard; recording the attempt before HTTP still bounds retries after failure.
            let mut attempted = self.identity_attempt.lock().await;
            if !(self.bot_user_id().is_some() && !initializing)
                && attempted.is_none_or(|at| at.elapsed() >= DETECT_COOLDOWN)
            {
                *attempted = Some(Instant::now());
                if let Ok(user) = self.detect_user().await {
                    self.capture_bot_id(&user);
                    if let Some(name) = user["username"].as_str().filter(|name| !name.is_empty()) {
                        let _ = self.detected_name.set(name.to_string());
                    }
                }
            }
        }
        self.bot_user_id().is_some()
            || self
                .config
                .user_name
                .as_deref()
                .is_some_and(|name| !name.is_empty())
    }

    async fn detect_user(&self) -> Result<Value, GitLabError> {
        self.response_with_timeout(Method::GET, "user", None, &[], Some(DETECT_TIMEOUT))
            .await?
            .json()
            .await
            .map_err(|_| GitLabError::InvalidResponse)
    }

    pub(super) fn is_self(&self, user: &Value) -> bool {
        if let Some(id) = self.bot_user_id() {
            return user["id"]
                .as_u64()
                .is_some_and(|candidate| candidate.to_string() == id);
        }
        self.config
            .user_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .zip(user["username"].as_str())
            .is_some_and(|(configured, candidate)| configured.eq_ignore_ascii_case(candidate))
    }

    pub(super) fn capture_bot_id(&self, user: &Value) {
        if self.bot_user_id().is_none()
            && let Some(id) = user["id"]
                .as_u64()
                .filter(|id| *id > 0 && *id <= 9_007_199_254_740_991)
        {
            let _ = self.detected_id.set(id.to_string());
        }
    }
}
