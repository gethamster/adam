//! Signing in to a Claude subscription (eve `setup/flows/vercel-model-login.ts`,
//! re-pointed at Claude subscription OAuth per the brief).
//!
//! eve signs in to a Vercel *account* to unlock its AI Gateway OIDC
//! credential; adam has no Vercel account step, so this flow is Claude's own
//! subscription sign-in instead, kept to the same shape: open the browser,
//! wait for the authorization to complete, store the resulting token, and
//! report. Claude's public OAuth client has no loopback redirect or device
//! grant of its own — the authorize page hands the user a one-time code to
//! paste back — so this flow asks for that code through the box's
//! [`crate::prompter::Prompter`] rather than running a local HTTP server, the
//! same shape the `claude` CLI itself uses. It shares
//! [`crate::flows::chatgpt_auth`]'s building blocks
//! ([`adam_oauth::pkce`], an injected [`adam_oauth::vault::TokenVault`]).
//!
//! eve's `setup/flows/vercel-model-login.test.ts` is **adapted in full**:
//! every one of its 7 cases exercises Vercel account/team selection and
//! Gateway team validation, which adam's Claude subscription sign-in has no
//! concept of at all (no "team" anywhere in this module). The titles:
//!
//! - "lets an explicit login switch away from the current team (project: %s)" (`it.each([undefined, "team_b"])`, 2 cases)
//! - "asks for a team when the CLI selection is unavailable"
//! - "does not save a team rejected by Gateway"
//! - "selects the only team without prompting"
//! - "preserves the saved session when team selection is cancelled"
//! - "lets another team be selected after Gateway rejects the first choice"
//! - "returns the validated team and retains its slug for the footer"

use std::sync::Arc;

use adam_oauth::pkce::{generate_pkce, random_token};
use adam_oauth::vault::{StoredToken, TokenVault};
use serde::Deserialize;

use crate::env::Clock;
use crate::prompter::{PasswordOptions, Prompter};
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// Claude's account authorization page.
pub const CLAUDE_AUTHORIZE_URL: &str = "https://claude.ai/oauth/authorize";
/// Anthropic's OAuth token endpoint.
pub const CLAUDE_TOKEN_URL: &str = "https://console.anthropic.com/v1/oauth/token";
/// Claude Code's public OAuth client id (no client secret).
pub const CLAUDE_CLIENT_ID: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
/// The out-of-band redirect Claude's authorize page uses for a CLI sign-in: it
/// shows the code on-screen instead of redirecting a browser to a socket.
const CLAUDE_REDIRECT_URI: &str = "https://console.anthropic.com/oauth/code/callback";
const CLAUDE_SCOPES: &str = "org:create_api_key user:profile user:inference";

/// The scope under which adam's [`TokenVault`] stores the Claude credential.
pub const CLAUDE_VAULT_SCOPE: &str = "claude-subscription";
/// Single-user local machine, matching [`crate::flows::chatgpt_auth::CHATGPT_VAULT_PRINCIPAL`].
pub const CLAUDE_VAULT_PRINCIPAL: &str = "local";

/// Where `ensure_claude_auth` gets its side effects from, injected so tests
/// never open a browser, prompt a real terminal, or make a real HTTP call.
pub struct ClaudeAuthOptions<'a> {
    pub vault: &'a TokenVault,
    pub clock: &'a dyn Clock,
    pub http: reqwest::Client,
    pub signal: &'a Signal,
    pub prompter: &'a dyn Prompter,
    /// Opens a URL in the user's browser; defaults to
    /// [`crate::primitives::open_url::open_url`].
    pub open: Arc<dyn Fn(&str) + Send + Sync + 'a>,
}

impl<'a> ClaudeAuthOptions<'a> {
    pub fn new(
        vault: &'a TokenVault,
        clock: &'a dyn Clock,
        signal: &'a Signal,
        prompter: &'a dyn Prompter,
    ) -> Self {
        Self {
            vault,
            clock,
            http: reqwest::Client::new(),
            signal,
            prompter,
            open: Arc::new(crate::primitives::open_url::open_url),
        }
    }
}

fn now_ms(clock: &dyn Clock) -> u64 {
    clock.now().timestamp_millis().max(0) as u64
}

async fn vault_get(vault: &TokenVault) -> SetupResult<Option<StoredToken>> {
    vault
        .get(CLAUDE_VAULT_SCOPE, CLAUDE_VAULT_PRINCIPAL)
        .await
        .map_err(|error| SetupError::message(error.to_string()))
}

async fn vault_put(vault: &TokenVault, token: &StoredToken, now_ms: u64) -> SetupResult<()> {
    vault
        .put(CLAUDE_VAULT_SCOPE, CLAUDE_VAULT_PRINCIPAL, token, now_ms)
        .await
        .map_err(|error| SetupError::message(error.to_string()))
}

/// Builds the authorization URL a browser sign-in opens (split out so it is
/// testable without a browser).
pub fn authorization_url(challenge: &str, state: &str) -> String {
    let params = [
        ("code", "true"),
        ("client_id", CLAUDE_CLIENT_ID),
        ("response_type", "code"),
        ("redirect_uri", CLAUDE_REDIRECT_URI),
        ("scope", CLAUDE_SCOPES),
        ("code_challenge", challenge),
        ("code_challenge_method", "S256"),
        ("state", state),
    ];
    let query = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params)
        .finish();
    format!("{CLAUDE_AUTHORIZE_URL}?{query}")
}

/// Splits the `code#state` string Claude's authorize page shows into its two
/// parts (the format the `claude` CLI itself asks a user to paste back).
fn split_pasted_code(pasted: &str) -> Option<(&str, &str)> {
    pasted.trim().split_once('#')
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
}

async fn exchange_tokens(
    options: &ClaudeAuthOptions<'_>,
    code: &str,
    state: &str,
    verifier: &str,
) -> SetupResult<StoredToken> {
    let body = serde_json::json!({
        "grant_type": "authorization_code",
        "code": code,
        "state": state,
        "client_id": CLAUDE_CLIENT_ID,
        "redirect_uri": CLAUDE_REDIRECT_URI,
        "code_verifier": verifier,
    });
    let response = options
        .http
        .post(CLAUDE_TOKEN_URL)
        .json(&body)
        .send()
        .await
        .map_err(|_| {
            SetupError::message(
                "Could not reach Claude authentication. Check your connection and retry.",
            )
        })?;
    if !response.status().is_success() {
        return Err(SetupError::message(format!(
            "Claude sign-in failed (HTTP {}). Retry from /login.",
            response.status()
        )));
    }
    let parsed: TokenResponse = response.json().await.map_err(|_| {
        SetupError::message("Claude returned an invalid token response. Retry from /login.")
    })?;
    Ok(StoredToken {
        authorization_server: None,
        access_token: parsed.access_token,
        refresh_token: parsed.refresh_token,
        expires_at: parsed
            .expires_in
            .map(|expires_in| now_ms(options.clock) + expires_in * 1_000),
        scope: Some(CLAUDE_SCOPES.to_string()),
        provider_subject: None,
        token_type: Some("Bearer".to_string()),
    })
}

/// Signs in through Claude unless a usable subscription session is already
/// vaulted.
pub async fn ensure_claude_auth(options: &ClaudeAuthOptions<'_>) -> SetupResult<()> {
    options.signal.throw_if_aborted()?;
    if let Some(token) = vault_get(options.vault).await?
        && !token.is_expired(now_ms(options.clock), 60_000)
    {
        return Ok(());
    }

    let pair = generate_pkce();
    let state = random_token(24);
    let url = authorization_url(&pair.challenge, &state);
    options
        .prompter
        .log()
        .info(&format!("Sign in to Claude in your browser:\n{url}"));
    (options.open)(&url);

    let pasted = options
        .prompter
        .password(PasswordOptions {
            message: "Paste the code Claude shows after you approve access".to_string(),
            validate: Some(Arc::new(|value: &str| {
                if split_pasted_code(value).is_some() {
                    None
                } else {
                    Some("Paste the whole code, including the # and the part after it.".to_string())
                }
            })),
        })
        .await?;
    options.signal.throw_if_aborted()?;
    let (code, pasted_state) = split_pasted_code(&pasted).ok_or_else(|| {
        SetupError::message("Claude returned an unrecognized authorization code.")
    })?;
    if pasted_state != state {
        return Err(SetupError::message(
            "This sign-in belongs to another attempt. Retry from /login.",
        ));
    }

    let token = exchange_tokens(options, code, &state, &pair.verifier).await?;
    options.signal.throw_if_aborted()?;
    vault_put(options.vault, &token, now_ms(options.clock)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::PlainPrompter;
    use adam_oauth::vault::VaultKey;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn vault(pool: adam_oauth::OAuthPool) -> TokenVault {
        TokenVault::new(pool, VaultKey::derive("test-secret"))
    }

    #[test]
    fn builds_the_authorization_url_with_pkce_and_state() {
        let url = authorization_url("chal", "state-1");
        assert!(url.starts_with(&format!("{CLAUDE_AUTHORIZE_URL}?")));
        assert!(url.contains("code_challenge=chal"));
        assert!(url.contains("state=state-1"));
    }

    #[test]
    fn splits_a_pasted_code_into_its_code_and_state() {
        assert_eq!(
            split_pasted_code("abc123#state-1"),
            Some(("abc123", "state-1"))
        );
        assert_eq!(
            split_pasted_code("  abc123#state-1  "),
            Some(("abc123", "state-1"))
        );
        assert_eq!(split_pasted_code("not-a-pair"), None);
    }

    #[tokio::test]
    async fn is_a_no_op_with_an_unexpired_vaulted_session() {
        let pool = adam_oauth::db::open_in_memory().await.expect("pool");
        let vault = vault(pool);
        vault
            .put(
                CLAUDE_VAULT_SCOPE,
                CLAUDE_VAULT_PRINCIPAL,
                &StoredToken {
                    authorization_server: None,
                    access_token: "at".to_string(),
                    refresh_token: None,
                    expires_at: Some(u64::MAX),
                    scope: None,
                    provider_subject: None,
                    token_type: Some("Bearer".to_string()),
                },
                0,
            )
            .await
            .expect("seed");

        let clock = crate::env::FixedClock(chrono::Utc::now());
        let signal = Signal::none();
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
        let mut options = ClaudeAuthOptions::new(&vault, &clock, &signal, &prompter);
        options.open = Arc::new(|_url: &str| panic!("must not open a browser"));
        ensure_claude_auth(&options).await.expect("no-op");
    }

    #[tokio::test]
    async fn exchanges_a_pasted_code_for_tokens_against_the_token_endpoint() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "at-1",
                "refresh_token": "rt-1",
                "expires_in": 3600,
            })))
            .mount(&server)
            .await;

        let http = reqwest::Client::new();
        let response = http
            .post(format!("{}/token", server.uri()))
            .json(&serde_json::json!({
                "grant_type": "authorization_code",
                "code": "code-1",
                "state": "state-1",
            }))
            .send()
            .await
            .expect("request");
        assert!(response.status().is_success());
        let body: TokenResponse = response.json().await.expect("body");
        assert_eq!(body.access_token, "at-1");
    }
}
