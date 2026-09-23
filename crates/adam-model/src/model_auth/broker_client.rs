//! Reading model credentials from the `adam dev` host (`development-broker-client.ts`).

use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;

use super::http_json::{auth_client, auth_json};
use super::protocol::{
    CredentialKind, DEVELOPMENT_CONTROL_URL_ENV, DEVELOPMENT_MODEL_CREDENTIAL_ROUTE,
    DEVELOPMENT_MODEL_REJECTED_HEADER, DEVELOPMENT_WORKFLOW_SECRET_ENV,
    DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER, DevelopmentModelCredential, DevelopmentModelProvider,
    token_sha256_hex,
};
use super::{ModelAuthEnv, ModelAuthError, ModelAuthResult};

/// The host may wait for its refresh lock and complete two OAuth requests.
const BROKER_TIMEOUT: Duration = Duration::from_secs(75);
const BROKER_MAX_BYTES: usize = 256_000;

/// `developmentModelBrokerAvailable`: an `adam dev` worker that knows its host's control plane.
pub fn development_model_broker_available(env: &ModelAuthEnv) -> bool {
    env.is_dev()
        && env.non_blank(DEVELOPMENT_CONTROL_URL_ENV).is_some()
        && env.non_blank(DEVELOPMENT_WORKFLOW_SECRET_ENV).is_some()
}

fn unavailable() -> ModelAuthError {
    ModelAuthError::message("The model connection is unavailable. Run /login to reconnect.")
}

fn is_loopback_host(url: &reqwest::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// `readDevelopmentModelCredential`: the host's current credential for `provider`, or `None`
/// outside `adam dev`. A rejected token travels only as its SHA-256, never in the URL, and the
/// transport secret is only ever sent to a loopback `http:` origin.
pub async fn read_development_model_credential(
    env: &ModelAuthEnv,
    provider: DevelopmentModelProvider,
    rejected_token: Option<&str>,
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Option<DevelopmentModelCredential>> {
    if !development_model_broker_available(env) {
        return Ok(None);
    }
    let restart =
        || ModelAuthError::message("The local model connection is unavailable. Restart adam dev.");
    let origin = env
        .non_blank(DEVELOPMENT_CONTROL_URL_ENV)
        .unwrap_or_default();
    let mut url = reqwest::Url::parse(&origin)
        .and_then(|base| base.join(DEVELOPMENT_MODEL_CREDENTIAL_ROUTE))
        .map_err(|_| restart())?;
    if !is_loopback_host(&url)
        || url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(restart());
    }
    url.query_pairs_mut()
        .clear()
        .append_pair("provider", provider.as_str());
    let secret = env
        .non_blank(DEVELOPMENT_WORKFLOW_SECRET_ENV)
        .unwrap_or_default();
    let mut builder = auth_client()
        .get(url)
        .header(DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER, secret);
    if let Some(rejected) = rejected_token {
        builder = builder.header(
            DEVELOPMENT_MODEL_REJECTED_HEADER,
            token_sha256_hex(rejected),
        );
    }
    let value = match auth_json(builder, BROKER_MAX_BYTES, BROKER_TIMEOUT, abort).await {
        Ok(value) => value,
        Err(error @ ModelAuthError::Aborted(_)) => return Err(error),
        Err(_) => return Err(unavailable()),
    };
    let token = value
        .get("token")
        .and_then(JsonValue::as_str)
        .filter(|token| !token.is_empty())
        .ok_or_else(unavailable)?;
    let kind = match value.get("kind").and_then(JsonValue::as_str) {
        Some("api-key") => CredentialKind::ApiKey,
        Some("oauth") => CredentialKind::Oauth,
        Some("oidc") => CredentialKind::Oidc,
        _ => return Err(unavailable()),
    };
    let text = |name: &str| {
        value
            .get(name)
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    };
    Ok(Some(DevelopmentModelCredential {
        kind,
        token: token.to_string(),
        team_id: text("teamId"),
        team_name: text("teamName"),
        account_id: text("accountId"),
        account_label: text("accountLabel"),
    }))
}
