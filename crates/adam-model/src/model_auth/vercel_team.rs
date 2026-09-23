//! The model account's team slug for display (`internal/model-auth/vercel-team.ts`).
//!
//! The dev TUI's status line names the Vercel team a `vercel` / `vercel-cli` connection bills to.
//! Resolving it reads the selected connection's credential and asks the Vercel API for the team,
//! without changing credentials or linking a project. The token goes only into the
//! `Authorization` header; the team id is percent-encoded into the path.

use std::sync::Mutex;

use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use serde_json::Map;

use super::env::{MODEL_CONNECTION_ENV, MODEL_TEAM_ENV};
use super::gateway_credential::ModelAuthContext;
use super::http_json::{AUTH_JSON_TIMEOUT, auth_client, auth_json};
use super::vercel::{VERCEL_API_MAX_BYTES, resolve_vercel_session};
use super::vercel_cli::read_vercel_cli_connection;
use super::{ModelAuthEnv, ModelAuthResult};

/// The Vercel REST API origin.
pub const VERCEL_API_ORIGIN: &str = "https://api.vercel.com";

static KNOWN_TEAM: Mutex<Option<(String, String)>> = Mutex::new(None);

/// `rememberModelTeamSlug`: a sign-in that already knows the team's slug records it so the status
/// line does not have to ask again.
pub fn remember_model_team_slug(team_id: &str, slug: &str) {
    *KNOWN_TEAM.lock().unwrap_or_else(|e| e.into_inner()) =
        Some((team_id.to_string(), slug.to_string()));
}

fn known_slug(team_id: &str) -> Option<String> {
    KNOWN_TEAM
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|(known, _)| known == team_id)
        .map(|(_, slug)| slug.clone())
}

/// A Vercel account credential: its token and the team it was issued for.
#[derive(Clone)]
pub struct TeamCredential {
    pub token: String,
    pub team_id: String,
}

impl std::fmt::Debug for TeamCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TeamCredential")
            .field("token", &"<redacted>")
            .field("team_id", &self.team_id)
            .finish()
    }
}

/// Which Vercel connection is selected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VercelConnection {
    /// `vercel`: adam's own Vercel OAuth session.
    Account,
    /// `vercel-cli`: the Vercel CLI's login.
    Cli,
}

/// What [`resolve_model_team_slug_with`] reads, injected so tests never touch a keychain or the
/// network (eve's test mocks `resolveVercelSession`, `readVercelCliConnection` and
/// `vercelApiJson`).
pub trait ModelTeamDeps: Send + Sync {
    /// The selected connection's credential, if one exists.
    fn credential(
        &self,
        connection: VercelConnection,
    ) -> BoxFuture<'_, ModelAuthResult<Option<TeamCredential>>>;
    /// `GET url` with `token` as the bearer credential.
    fn team_json<'a>(
        &'a self,
        url: &'a str,
        token: &'a str,
        abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelAuthResult<Map<String, JsonValue>>>;
}

/// The live credential readers and Vercel API.
pub struct LiveModelTeamDeps {
    pub ctx: ModelAuthContext,
}

impl ModelTeamDeps for LiveModelTeamDeps {
    fn credential(
        &self,
        connection: VercelConnection,
    ) -> BoxFuture<'_, ModelAuthResult<Option<TeamCredential>>> {
        Box::pin(async move {
            let home = self.ctx.env.home_dir();
            Ok(match connection {
                VercelConnection::Account => {
                    let session = resolve_vercel_session(
                        &self.ctx.secrets,
                        home.as_deref(),
                        &self.ctx.vercel_issuer,
                        None,
                    )
                    .await?;
                    Some(TeamCredential {
                        token: session.access_token,
                        team_id: session.team_id,
                    })
                }
                VercelConnection::Cli => home
                    .and_then(|home| {
                        read_vercel_cli_connection(
                            &home,
                            &self.ctx.env,
                            self.ctx.cli_keyring.as_ref(),
                        )
                    })
                    .map(|cli| TeamCredential {
                        token: cli.token,
                        team_id: cli.team_id,
                    }),
            })
        })
    }

    fn team_json<'a>(
        &'a self,
        url: &'a str,
        token: &'a str,
        abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelAuthResult<Map<String, JsonValue>>> {
        Box::pin(auth_json(
            auth_client().get(url).bearer_auth(token),
            VERCEL_API_MAX_BYTES,
            AUTH_JSON_TIMEOUT,
            abort,
        ))
    }
}

/// `resolveModelTeamSlug` against the process environment and installed secret store.
pub async fn resolve_model_team_slug(
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Option<String>> {
    let ctx = ModelAuthContext::process();
    let env = ctx.env.clone();
    resolve_model_team_slug_with(&env, &LiveModelTeamDeps { ctx }, abort).await
}

/// `resolveModelTeamSlug`: the selected Vercel connection's team slug (`EVE_MODEL_TEAM` when a
/// project team is selected, else the credential's own team), or `None` for API-key connections
/// and for a team without a valid slug.
pub async fn resolve_model_team_slug_with(
    env: &ModelAuthEnv,
    deps: &dyn ModelTeamDeps,
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Option<String>> {
    let connection = match env.get(MODEL_CONNECTION_ENV).as_deref() {
        Some("vercel") => VercelConnection::Account,
        Some("vercel-cli") => VercelConnection::Cli,
        _ => return Ok(None),
    };
    let selected_team = env.get(MODEL_TEAM_ENV).filter(|team| !team.is_empty());
    if let Some(slug) = selected_team.as_deref().and_then(known_slug) {
        return Ok(Some(slug));
    }
    let Some(credential) = deps.credential(connection).await? else {
        return Ok(None);
    };
    let team_id = selected_team.unwrap_or(credential.team_id);
    if let Some(slug) = known_slug(&team_id) {
        return Ok(Some(slug));
    }
    let url = format!(
        "{VERCEL_API_ORIGIN}/v2/teams/{}",
        percent_encode_component(&team_id)
    );
    let team = deps.team_json(&url, &credential.token, abort).await?;
    Ok(read_vercel_resource_slug(&team))
}

/// `readVercelResourceSlug`: a non-empty, lowercase, hyphen-separated slug, never a substitute.
pub fn read_vercel_resource_slug(value: &Map<String, JsonValue>) -> Option<String> {
    let slug = value.get("slug")?.as_str()?;
    let valid = !slug.is_empty()
        && slug.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        });
    valid.then(|| slug.to_string())
}

/// `encodeURIComponent`.
fn percent_encode_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    //! Port of `internal/model-auth/vercel-team.test.ts`.

    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::json;

    use super::*;

    #[derive(Default)]
    struct Mocks {
        team: Mutex<Option<JsonValue>>,
        credential_calls: AtomicUsize,
        json_calls: Mutex<Vec<(String, String)>>,
    }

    impl ModelTeamDeps for Mocks {
        fn credential(
            &self,
            connection: VercelConnection,
        ) -> BoxFuture<'_, ModelAuthResult<Option<TeamCredential>>> {
            self.credential_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(Some(match connection {
                    VercelConnection::Cli => TeamCredential {
                        token: "cli-token".into(),
                        team_id: "team_cli".into(),
                    },
                    VercelConnection::Account => TeamCredential {
                        token: "oauth-token".into(),
                        team_id: "team_oauth".into(),
                    },
                }))
            })
        }

        fn team_json<'a>(
            &'a self,
            url: &'a str,
            token: &'a str,
            _abort: Option<&'a CancelToken>,
        ) -> BoxFuture<'a, ModelAuthResult<Map<String, JsonValue>>> {
            self.json_calls
                .lock()
                .unwrap()
                .push((url.to_string(), token.to_string()));
            let team = self.team.lock().unwrap().clone().unwrap_or_else(
                || json!({ "id": "team_cli", "name": "Acme Incorporated", "slug": "acme" }),
            );
            Box::pin(async move { Ok(team.as_object().cloned().unwrap_or_default()) })
        }
    }

    fn env(pairs: &[(&str, &str)]) -> ModelAuthEnv {
        ModelAuthEnv::from_map(pairs.iter().map(|(k, v)| (*k, *v)))
    }

    #[tokio::test]
    async fn resolves_the_selected_project_team_for_each_vercel_connection() {
        for (selected, token) in [("vercel", "oauth-token"), ("vercel-cli", "cli-token")] {
            let mocks = Mocks::default();
            let abort = CancelToken::new();
            let slug = resolve_model_team_slug_with(
                &env(&[
                    ("EVE_MODEL_CONNECTION", selected),
                    ("EVE_MODEL_TEAM", "team_override"),
                ]),
                &mocks,
                Some(&abort),
            )
            .await
            .expect("slug");
            assert_eq!(slug.as_deref(), Some("acme"), "{selected}");
            assert_eq!(
                *mocks.json_calls.lock().unwrap(),
                vec![(
                    "https://api.vercel.com/v2/teams/team_override".to_string(),
                    token.to_string()
                )]
            );
        }
    }

    #[tokio::test]
    async fn uses_the_clis_current_team_when_no_project_team_is_selected() {
        let mocks = Mocks::default();
        resolve_model_team_slug_with(
            &env(&[("EVE_MODEL_CONNECTION", "vercel-cli")]),
            &mocks,
            None,
        )
        .await
        .expect("slug");
        assert_eq!(
            mocks.json_calls.lock().unwrap()[0].0,
            "https://api.vercel.com/v2/teams/team_cli"
        );
    }

    #[tokio::test]
    async fn does_not_access_vercel_credentials_for_api_key_connections() {
        let mocks = Mocks::default();
        let slug =
            resolve_model_team_slug_with(&env(&[("EVE_MODEL_CONNECTION", "openai")]), &mocks, None)
                .await
                .expect("slug");
        assert_eq!(slug, None);
        assert_eq!(mocks.credential_calls.load(Ordering::SeqCst), 0);
        assert!(mocks.json_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn does_not_substitute_a_display_name_or_id_for_a_missing_slug() {
        let mocks = Mocks::default();
        *mocks.team.lock().unwrap() = Some(json!({ "id": "team_cli", "name": "Acme" }));
        let slug = resolve_model_team_slug_with(
            &env(&[("EVE_MODEL_CONNECTION", "vercel-cli")]),
            &mocks,
            None,
        )
        .await
        .expect("slug");
        assert_eq!(slug, None);
    }

    #[test]
    fn validates_slugs_and_encodes_team_ids() {
        let slug = |value: JsonValue| read_vercel_resource_slug(value.as_object().unwrap());
        assert_eq!(slug(json!({ "slug": "acme-2" })).as_deref(), Some("acme-2"));
        assert_eq!(slug(json!({ "slug": "Acme" })), None);
        assert_eq!(slug(json!({ "slug": "acme--x" })), None);
        assert_eq!(slug(json!({ "slug": "" })), None);
        assert_eq!(percent_encode_component("team/../x"), "team%2F..%2Fx");
    }
}
