//! Builds the client one eval run talks to (`evals/cli/eval-client.ts`).

use std::sync::Arc;

use adam_client::Client;
use adam_client::types::{ClientAuth, ClientOptions, TokenValue};

use crate::types::TargetKind;

/// The environment variable that supplies a static bearer token for a remote target
/// (eve: `EVE_EVAL_AUTH_TOKEN`).
pub const ADAM_EVAL_AUTH_TOKEN_ENV: &str = "ADAM_EVAL_AUTH_TOKEN";

/// Client options for an eval target: local needs no auth, remote stays anonymous unless
/// [`ADAM_EVAL_AUTH_TOKEN_ENV`] sets a static bearer.
///
/// eve additionally resolves ambient Vercel credentials after proving the target's origin; adam
/// self-hosts, so the bearer token (or no auth at all) is the whole story.
pub fn resolve_eval_client_options(kind: TargetKind, url: &str) -> ClientOptions {
    let mut options = ClientOptions::new(url);
    if kind == TargetKind::Local {
        return options;
    }
    if let Some(token) = std::env::var(ADAM_EVAL_AUTH_TOKEN_ENV)
        .ok()
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty())
    {
        options.auth = Some(ClientAuth::Bearer(TokenValue::static_value(token)));
        options.redirect = Some(adam_client::transport::RedirectPolicy::Manual);
    }
    options
}

/// Creates one eval client.
pub fn create_eval_client(kind: TargetKind, url: &str) -> Arc<Client> {
    Arc::new(Client::new(resolve_eval_client_options(kind, url)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serializes the tests that write `ADAM_EVAL_AUTH_TOKEN_ENV`: the test harness runs them on
    /// parallel threads, and one removing the variable raced the other reading it.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn a_local_target_needs_no_auth() {
        let options = resolve_eval_client_options(TargetKind::Local, "http://localhost:3000");
        assert!(options.auth.is_none());
        assert_eq!(options.host, "http://localhost:3000");
    }

    #[test]
    fn a_remote_target_without_a_token_stays_anonymous() {
        let _env = ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // SAFETY: single-threaded test process; the variable is set and read here only.
        unsafe { std::env::remove_var(ADAM_EVAL_AUTH_TOKEN_ENV) };
        let options = resolve_eval_client_options(TargetKind::Remote, "https://agent.example");
        assert!(options.auth.is_none());
    }

    #[tokio::test]
    async fn a_remote_target_uses_the_bearer_token_when_set() {
        let options = {
            let _env = ENV_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // SAFETY: as above.
            unsafe { std::env::set_var(ADAM_EVAL_AUTH_TOKEN_ENV, "  secret  ") };
            let options = resolve_eval_client_options(TargetKind::Remote, "https://agent.example");
            unsafe { std::env::remove_var(ADAM_EVAL_AUTH_TOKEN_ENV) };
            options
        };
        match options.auth {
            Some(ClientAuth::Bearer(token)) => assert_eq!(token.resolve().await, "secret"),
            other => panic!("expected a bearer token, got {}", other.is_some()),
        }
    }
}
