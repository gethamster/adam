//! Saving and validating a model credential (eve `setup/ai-gateway-api-key.ts`
//! and `setup/validate-gateway-key.ts`), re-homed onto the OS keychain.
//!
//! eve has exactly one place to put a pasted key: `.env.local`. adam adds the
//! OS credential store as the default, since a wizard running on a
//! developer's own machine should not have to leave a secret sitting in a
//! project file. [`write_gateway_api_key_to_keyring`] is the `byok` rung
//! [`crate::state::ResolvedCredentialStore::Keyring`] records;
//! [`write_gateway_api_key_to_env`] is eve's original dotenv rung
//! ([`crate::state::ResolvedCredentialStore::ApiKey`]), kept for a user who
//! wants the key visible in the project or a headless/CI box with no
//! keychain.

use std::path::Path;
use std::time::Duration;

use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// The environment variable adam's model resolver reads
/// ([`adam_model::AI_GATEWAY_API_KEY_ENV`]) — eve's `AI_GATEWAY_API_KEY_ENV_VAR`.
pub const GATEWAY_API_KEY_ENV_VAR: &str = adam_model::AI_GATEWAY_API_KEY_ENV;
/// The dotenv file a pasted key is written to (eve `AI_GATEWAY_API_KEY_ENV_FILE`).
pub const GATEWAY_API_KEY_ENV_FILE: &str = ".env.local";
/// `keyring::Entry` service name every adam gateway-key entry is stored under.
pub const KEYRING_SERVICE: &str = "adam-model-credential";

/// Where a saved AI Gateway-style API key landed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiKeyLocation {
    pub env_key: &'static str,
    pub env_file: &'static str,
    pub env_path: String,
}

/// Trims and saves an explicit gateway API key to the project's dotenv file,
/// replacing any prior value (eve `writeAiGatewayApiKey`).
pub async fn write_gateway_api_key_to_env(
    project_root: &Path,
    api_key: &str,
) -> SetupResult<ApiKeyLocation> {
    let env_path = project_root.join(GATEWAY_API_KEY_ENV_FILE);
    crate::env_file::append_env(
        &env_path,
        &[(
            GATEWAY_API_KEY_ENV_VAR.to_string(),
            api_key.trim().to_string(),
        )],
        crate::env_file::AppendEnvOptions { force: true },
    )
    .await?;
    Ok(ApiKeyLocation {
        env_key: GATEWAY_API_KEY_ENV_VAR,
        env_file: GATEWAY_API_KEY_ENV_FILE,
        env_path: env_path.display().to_string(),
    })
}

// ---------------------------------------------------------------------------
// OS keychain
// ---------------------------------------------------------------------------

/// The keychain operations a credential box needs, injected so tests never
/// touch the real OS credential store.
pub trait CredentialKeyring: Send + Sync {
    fn set_password(&self, service: &str, account: &str, password: &str) -> SetupResult<()>;
    fn get_password(&self, service: &str, account: &str) -> SetupResult<Option<String>>;
    fn delete_password(&self, service: &str, account: &str) -> SetupResult<()>;
}

/// The real OS credential store (Keychain Services / Credential Manager /
/// Secret Service), via `keyring::Entry`.
#[derive(Debug, Default, Clone, Copy)]
pub struct OsKeyring;

fn keyring_error(context: &str, error: keyring::Error) -> SetupError {
    SetupError::message(format!("{context}: {error}"))
}

impl CredentialKeyring for OsKeyring {
    fn set_password(&self, service: &str, account: &str, password: &str) -> SetupResult<()> {
        let entry = keyring::Entry::new(service, account)
            .map_err(|error| keyring_error("Could not open the OS credential store", error))?;
        entry
            .set_password(password)
            .map_err(|error| keyring_error("Could not save the credential", error))
    }

    fn get_password(&self, service: &str, account: &str) -> SetupResult<Option<String>> {
        let entry = keyring::Entry::new(service, account)
            .map_err(|error| keyring_error("Could not open the OS credential store", error))?;
        match entry.get_password() {
            Ok(password) => Ok(Some(password)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(error) => Err(keyring_error("Could not read the credential", error)),
        }
    }

    fn delete_password(&self, service: &str, account: &str) -> SetupResult<()> {
        let entry = keyring::Entry::new(service, account)
            .map_err(|error| keyring_error("Could not open the OS credential store", error))?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(error) => Err(keyring_error("Could not delete the credential", error)),
        }
    }
}

/// The account a project's gateway key is stored under: the project's
/// canonicalized (or as-given, when canonicalization fails) absolute path, so
/// two agent directories on one machine never collide.
pub fn keyring_account(project_root: &Path) -> String {
    std::fs::canonicalize(project_root)
        .unwrap_or_else(|_| project_root.to_path_buf())
        .display()
        .to_string()
}

/// Saves `api_key` in the OS keychain under `project_root`'s account.
pub fn write_gateway_api_key_to_keyring(
    keyring: &dyn CredentialKeyring,
    project_root: &Path,
    api_key: &str,
) -> SetupResult<String> {
    let account = keyring_account(project_root);
    keyring.set_password(KEYRING_SERVICE, &account, api_key.trim())?;
    Ok(account)
}

/// Reads the gateway key saved in the OS keychain for `project_root`, if any.
pub fn read_gateway_api_key_from_keyring(
    keyring: &dyn CredentialKeyring,
    project_root: &Path,
) -> SetupResult<Option<String>> {
    keyring.get_password(KEYRING_SERVICE, &keyring_account(project_root))
}

/// Removes the gateway key saved in the OS keychain for `project_root`.
pub fn delete_gateway_api_key_from_keyring(
    keyring: &dyn CredentialKeyring,
    project_root: &Path,
) -> SetupResult<()> {
    keyring.delete_password(KEYRING_SERVICE, &keyring_account(project_root))
}

/// An in-memory keychain double, for tests.
#[derive(Debug, Default)]
pub struct FakeKeyring(std::sync::Mutex<std::collections::BTreeMap<(String, String), String>>);

impl FakeKeyring {
    pub fn new() -> Self {
        Self::default()
    }
}

impl CredentialKeyring for FakeKeyring {
    fn set_password(&self, service: &str, account: &str, password: &str) -> SetupResult<()> {
        self.0.lock().expect("lock").insert(
            (service.to_string(), account.to_string()),
            password.to_string(),
        );
        Ok(())
    }

    fn get_password(&self, service: &str, account: &str) -> SetupResult<Option<String>> {
        Ok(self
            .0
            .lock()
            .expect("lock")
            .get(&(service.to_string(), account.to_string()))
            .cloned())
    }

    fn delete_password(&self, service: &str, account: &str) -> SetupResult<()> {
        self.0
            .lock()
            .expect("lock")
            .remove(&(service.to_string(), account.to_string()));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

/// How long to wait for the gateway before treating the check as inconclusive
/// (eve `VALIDATION_TIMEOUT_MS`).
const VALIDATION_TIMEOUT: Duration = Duration::from_secs(10);

/// Outcome of round-tripping a gateway API key against adam's AI Gateway.
///
/// - `Valid`: the gateway accepted the key.
/// - `Invalid`: the gateway rejected the key (authentication failure).
/// - `Inconclusive`: the check itself failed (offline, timeout). The caller
///   can save the key anyway rather than block on a flaky network. Only an
///   explicit rejection counts as a wrong key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayKeyValidation {
    Valid,
    Invalid { message: String },
    Inconclusive { message: String },
}

/// Confirms a gateway API key authenticates before adam saves it, with one
/// request to the gateway's OpenAI-compatible model listing (which, unlike
/// the public model catalog, requires a valid key). `signal` is checked
/// before the request starts and once it completes; a request already in
/// flight is not preempted (adam's [`Signal`] carries no wake mechanism), so a
/// cancellation surfaces on the next checkpoint rather than truly aborting
/// the socket — the same "load-bearing but not preemptive" use every other
/// box makes of `signal.throw_if_aborted()`.
pub async fn validate_gateway_api_key(
    api_key: &str,
    signal: &Signal,
) -> SetupResult<GatewayKeyValidation> {
    validate_gateway_api_key_against(
        adam_model::providers::gateway::AI_GATEWAY_OPENAI_COMPAT_URL,
        api_key,
        signal,
    )
    .await
}

/// [`validate_gateway_api_key`] against an injectable base URL, so tests can
/// point it at a `wiremock` server instead of the real AI Gateway.
async fn validate_gateway_api_key_against(
    base_url: &str,
    api_key: &str,
    signal: &Signal,
) -> SetupResult<GatewayKeyValidation> {
    signal.throw_if_aborted()?;
    let url = format!("{base_url}/models");
    let client = match reqwest::Client::builder()
        .timeout(VALIDATION_TIMEOUT)
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            return Ok(GatewayKeyValidation::Inconclusive {
                message: error.to_string(),
            });
        }
    };
    let result = client.get(&url).bearer_auth(api_key).send().await;
    signal.throw_if_aborted()?;
    match result {
        Ok(response) if response.status() == reqwest::StatusCode::UNAUTHORIZED => {
            Ok(GatewayKeyValidation::Invalid {
                message: "The AI Gateway rejected this key.".to_string(),
            })
        }
        Ok(response) if response.status().is_success() => Ok(GatewayKeyValidation::Valid),
        Ok(response) => Ok(GatewayKeyValidation::Inconclusive {
            message: format!("AI Gateway responded with {}.", response.status()),
        }),
        Err(error) => Ok(GatewayKeyValidation::Inconclusive {
            message: error.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn trims_and_replaces_the_key_in_the_project_env_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let location = write_gateway_api_key_to_env(dir.path(), "  sk-test  ")
            .await
            .expect("write");
        assert_eq!(location.env_key, "AI_GATEWAY_API_KEY");
        assert_eq!(location.env_file, ".env.local");
        assert_eq!(
            location.env_path,
            dir.path().join(".env.local").display().to_string()
        );
        assert_eq!(
            tokio::fs::read_to_string(dir.path().join(".env.local"))
                .await
                .expect("read"),
            "AI_GATEWAY_API_KEY=sk-test\n"
        );
    }

    #[test]
    fn round_trips_a_credential_through_the_keyring_seam() {
        let keyring = FakeKeyring::new();
        let dir = tempfile::tempdir().expect("tempdir");
        assert_eq!(
            read_gateway_api_key_from_keyring(&keyring, dir.path()).expect("read"),
            None
        );
        write_gateway_api_key_to_keyring(&keyring, dir.path(), "  sk-secret  ").expect("write");
        assert_eq!(
            read_gateway_api_key_from_keyring(&keyring, dir.path()).expect("read"),
            Some("sk-secret".to_string())
        );
        delete_gateway_api_key_from_keyring(&keyring, dir.path()).expect("delete");
        assert_eq!(
            read_gateway_api_key_from_keyring(&keyring, dir.path()).expect("read"),
            None
        );
    }

    /// eve title: "rethrows when the caller's signal aborted (not a verdict
    /// on the key)".
    #[tokio::test]
    async fn rethrows_when_the_caller_cancelled_before_validating() {
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let error = validate_gateway_api_key("sk-x", &signal)
            .await
            .expect_err("cancelled");
        assert!(error.is_cancellation());
    }

    /// eve title: "is valid when the gateway accepts the key". eve also
    /// asserts the AI-SDK-internal custom-fetch wrapper attaches a
    /// `User-Agent: eve/...` header; adam calls the gateway directly through
    /// `reqwest` with no such wrapper to test, so that half is adapted.
    #[tokio::test]
    async fn is_valid_when_the_gateway_accepts_the_key() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/models"))
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"object": "list", "data": []})),
            )
            .mount(&server)
            .await;
        let (signal, _aborter) = Signal::new();
        let result = validate_gateway_api_key_against(&server.uri(), "sk-good", &signal)
            .await
            .expect("validated");
        assert_eq!(result, GatewayKeyValidation::Valid);
    }

    /// eve title: "is invalid on an authentication rejection (401 /
    /// authentication_error)".
    #[tokio::test]
    async fn is_invalid_on_an_authentication_rejection() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/models"))
            .respond_with(wiremock::ResponseTemplate::new(401))
            .mount(&server)
            .await;
        let (signal, _aborter) = Signal::new();
        let result = validate_gateway_api_key_against(&server.uri(), "sk-bad", &signal)
            .await
            .expect("validated");
        assert!(matches!(result, GatewayKeyValidation::Invalid { .. }));
    }

    /// eve title: "is inconclusive on a non-auth failure (offline, timeout)".
    #[tokio::test]
    async fn is_inconclusive_on_a_non_auth_failure() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let closed_addr = listener.local_addr().expect("addr");
        drop(listener);
        let (signal, _aborter) = Signal::new();
        let result =
            validate_gateway_api_key_against(&format!("http://{closed_addr}"), "sk-x", &signal)
                .await
                .expect("validated");
        assert!(matches!(result, GatewayKeyValidation::Inconclusive { .. }));
    }
}
