//! Repository/permission-scoped installation tokens for authenticated Git tools.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;

use super::*;

/// Scope enforced by GitHub when minting an installation token.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GitHubInstallationScope {
    /// `None` selects the owner's installation; otherwise exactly this repository is selected.
    pub repository: Option<String>,
    /// GitHub permission names and `read`/`write`/`admin` levels.
    #[serde(default)]
    pub permissions: BTreeMap<String, String>,
}

/// Author-provided App credentials. Pre-resolved broad channel tokens are deliberately excluded.
#[derive(Clone)]
pub struct ScopedGitHubInstallationTokenInput {
    pub api: Option<GitHubAuthApiOptions>,
    pub app_id: Option<GitHubAppId>,
    pub private_key: Option<GitHubPrivateKey>,
    pub owner: String,
    pub scope: GitHubInstallationScope,
}

/// An installation token together with the actual requested GitHub-enforced scope.
#[derive(Clone)]
pub struct ScopedGitHubInstallationToken {
    pub token: String,
    pub owner: String,
    pub repository: Option<String>,
    pub permissions: BTreeMap<String, String>,
}

impl std::fmt::Debug for ScopedGitHubInstallationToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedGitHubInstallationToken")
            .field("owner", &self.owner)
            .field("repository", &self.repository)
            .field("permissions", &self.permissions)
            .finish_non_exhaustive()
    }
}

fn valid_part(value: &str, repository: bool) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && (repository || value.as_bytes()[0].is_ascii_alphanumeric())
        && value != "."
        && value != ".."
        && value.chars().all(|c| {
            c.is_ascii_alphanumeric() || c == '-' || (repository && matches!(c, '_' | '.'))
        })
}

fn normalized_scope(
    input: &ScopedGitHubInstallationTokenInput,
) -> Result<(String, GitHubInstallationScope), BoxError> {
    if !valid_part(&input.owner, false) {
        return Err("Invalid GitHub installation owner.".into());
    }
    if input
        .scope
        .repository
        .as_ref()
        .is_some_and(|name| !valid_part(name, true))
    {
        return Err("Invalid scoped GitHub repository name.".into());
    }
    if input.scope.permissions.iter().any(|(name, level)| {
        name.is_empty()
            || !name.chars().all(|c| c.is_ascii_lowercase() || c == '_')
            || !matches!(level.as_str(), "read" | "write" | "admin")
    }) {
        return Err("Invalid GitHub installation permission.".into());
    }
    Ok((
        input.owner.to_ascii_lowercase(),
        GitHubInstallationScope {
            repository: input
                .scope
                .repository
                .as_ref()
                .map(|name| name.to_ascii_lowercase()),
            permissions: input.scope.permissions.clone(),
        },
    ))
}

fn scoped_client(api: &GitHubAuthApiOptions) -> Result<reqwest::Client, BoxError> {
    if api.http_client.is_some() {
        return Err("Scoped GitHub token minting requires its redirect-safe transport; configure api_base_url instead of an opaque HTTP client.".into());
    }
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .user_agent(concat!("adam-git/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|_| "Could not initialize scoped GitHub token transport.".into())
}

fn endpoint(api: &GitHubAuthApiOptions) -> Result<String, BoxError> {
    let value = api.resolved_base_url();
    let url = url::Url::parse(&value).map_err(|_| "Invalid GitHub API origin.")?;
    let local = url
        .host_str()
        .is_some_and(|host| matches!(host, "localhost" | "127.0.0.1" | "[::1]" | "::1"));
    if (!matches!(url.scheme(), "https") && !(url.scheme() == "http" && local))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(
            "Scoped GitHub token API must use HTTPS without URL credentials, query or fragment."
                .into(),
        );
    }
    Ok(value.trim_end_matches('/').to_string())
}

async fn installation_id(
    client: &reqwest::Client,
    base: &str,
    owner: &str,
    jwt: &str,
) -> Result<i64, BoxError> {
    for kind in ["orgs", "users"] {
        let response = client
            .get(format!("{base}/{kind}/{owner}/installation"))
            .header("authorization", format!("Bearer {jwt}"))
            .header("accept", "application/vnd.github+json")
            .header("x-github-api-version", "2022-11-28")
            .send()
            .await
            .map_err(|_| "GitHub installation lookup failed.")?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            continue;
        }
        if !response.status().is_success() {
            return Err(format!(
                "GitHub installation lookup failed with HTTP {}.",
                response.status().as_u16()
            )
            .into());
        }
        let body = bounded_json(response).await?;
        if !body["account"]["login"]
            .as_str()
            .is_some_and(|account| account.eq_ignore_ascii_case(owner))
        {
            return Err("GitHub installation owner does not match the declared owner.".into());
        }
        return body["id"]
            .as_i64()
            .filter(|id| *id > 0)
            .ok_or_else(|| "GitHub installation lookup returned no valid installation.".into());
    }
    Err("No GitHub App installation exists for the declared owner.".into())
}

async fn bounded_json(mut response: reqwest::Response) -> Result<serde_json::Value, BoxError> {
    const MAX: usize = 1024 * 1024;
    if response
        .content_length()
        .is_some_and(|size| size > MAX as u64)
    {
        return Err("GitHub credential response exceeded its size limit.".into());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "GitHub credential response could not be read.")?
    {
        if chunk.len() > MAX - bytes.len() {
            return Err("GitHub credential response exceeded its size limit.".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| "GitHub credential response returned invalid JSON.".into())
}

/// Resolves the declared owner's installation and mints a scope-partitioned token.
/// Redirects are refused before App JWT or token credentials can reach another destination.
pub async fn resolve_scoped_github_installation_token(
    input: ScopedGitHubInstallationTokenInput,
) -> Result<ScopedGitHubInstallationToken, BoxError> {
    let (owner, scope) = normalized_scope(&input)?;
    let api = input.api.unwrap_or_default();
    let base = endpoint(&api)?;
    let client = scoped_client(&api)?;
    let app_id = resolve_github_app_id(input.app_id.as_ref(), &api.env).await?;
    let now = api.clock.now();
    let jwt = create_github_app_jwt(CreateGitHubAppJwtInput {
        app_id: Some(GitHubAppId::value(app_id.clone())),
        private_key: input.private_key,
        now: Some(now),
        env: api.env.clone(),
    })
    .await?;
    let installation = installation_id(&client, &base, &owner, &jwt).await?;
    let cache_key = format!(
        "scoped:{}",
        serde_json::to_string(&(&base, &app_id, installation, &owner, &scope))?
    );
    let cached = INSTALLATION_TOKEN_CACHE
        .lock()
        .get(&cache_key)
        .filter(|entry| {
            now < entry.expires_at - chrono::Duration::milliseconds(TOKEN_REFRESH_SKEW_MS)
        })
        .cloned();
    let token = if let Some(cached) = cached {
        cached.token
    } else {
        let mut body = json!({});
        if let Some(repository) = &scope.repository {
            body["repositories"] = json!([repository]);
        }
        if !scope.permissions.is_empty() {
            body["permissions"] = json!(scope.permissions);
        }
        let response = client
            .post(format!(
                "{base}/app/installations/{installation}/access_tokens"
            ))
            .header("authorization", format!("Bearer {jwt}"))
            .header("accept", "application/vnd.github+json")
            .header("x-github-api-version", "2022-11-28")
            .json(&body)
            .send()
            .await
            .map_err(|_| "Scoped GitHub installation token mint failed.")?;
        if !response.status().is_success() {
            return Err(format!(
                "Scoped GitHub installation token mint failed with HTTP {}.",
                response.status().as_u16()
            )
            .into());
        }
        let body = bounded_json(response).await?;
        let token = body["token"]
            .as_str()
            .filter(|value| !value.is_empty())
            .ok_or("GitHub token mint returned no token.")?
            .to_string();
        INSTALLATION_TOKEN_CACHE.lock().insert(
            cache_key,
            CachedInstallationToken {
                token: token.clone(),
                expires_at: parse_expiry_ms(body.get("expires_at"), now),
            },
        );
        token
    };
    Ok(ScopedGitHubInstallationToken {
        token,
        owner: owner.clone(),
        repository: scope.repository.map(|name| format!("{owner}/{name}")),
        permissions: scope.permissions,
    })
}

#[cfg(test)]
#[path = "auth_scoped_tests.rs"]
mod tests;
