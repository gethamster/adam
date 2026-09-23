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

    // 1:1 ports of eve's `evals/cli/eval-client.test.ts` (`EVE_EVAL_AUTH_TOKEN` is adam's
    // `ADAM_EVAL_AUTH_TOKEN`). Adapted, not ported: "resolves ambient OIDC per request after
    // Vercel verifies the exact remote origin" and "does not resolve or emit ambient OIDC for an
    // unverified remote origin" drive Vercel deployment lookup and OIDC, which adam's
    // self-hosted targets do not have (so no ambient credential is ever emitted).

    /// Runs `f` with the auth-token variable set to `value` (or removed), under [`ENV_LOCK`].
    fn with_token<T>(value: Option<&str>, f: impl FnOnce() -> T) -> T {
        let _env = ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // SAFETY: every writer of this variable holds `ENV_LOCK`.
        unsafe {
            match value {
                Some(value) => std::env::set_var(ADAM_EVAL_AUTH_TOKEN_ENV, value),
                None => std::env::remove_var(ADAM_EVAL_AUTH_TOKEN_ENV),
            }
        }
        let out = f();
        unsafe { std::env::remove_var(ADAM_EVAL_AUTH_TOKEN_ENV) };
        out
    }

    #[test]
    fn uses_a_bare_client_for_local_targets() {
        let options = with_token(Some("static-token"), || {
            resolve_eval_client_options(TargetKind::Local, "http://127.0.0.1:3000")
        });
        assert_eq!(options.host, "http://127.0.0.1:3000");
        assert!(options.auth.is_none());
        assert!(options.headers.is_none());
        assert!(options.redirect.is_none());
    }

    #[test]
    fn keeps_the_synchronous_remote_options_anonymous() {
        let options = with_token(None, || {
            resolve_eval_client_options(TargetKind::Remote, "https://example.vercel.app")
        });
        assert_eq!(options.host, "https://example.vercel.app");
        assert!(options.headers.is_none());
        assert!(options.auth.is_none());
    }

    #[tokio::test]
    async fn prefers_the_eve_eval_auth_token_static_bearer_override() {
        let options = with_token(Some("static-token"), || {
            resolve_eval_client_options(TargetKind::Remote, "https://example.vercel.app")
        });
        match options.auth {
            Some(ClientAuth::Bearer(token)) => assert_eq!(token.resolve().await, "static-token"),
            other => panic!("expected a bearer token, got {}", other.is_some()),
        }
        assert_eq!(
            options.redirect,
            Some(adam_client::transport::RedirectPolicy::Manual)
        );
        assert!(options.headers.is_none());
    }

    #[test]
    fn ignores_a_blank_eve_eval_auth_token() {
        let options = with_token(Some("   "), || {
            resolve_eval_client_options(TargetKind::Remote, "https://example.vercel.app")
        });
        assert!(options.auth.is_none());
    }
}
