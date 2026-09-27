use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use adam::channels::auth::{AuthError as ChannelAuthError, AuthErrorOptions, AuthFn};
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use adam_protocol::SessionAuthContext;
use adam_runs::auth::{AuthError, Grant, JwksAuthorizer};

static VERIFIER: OnceLock<Result<Arc<JwksAuthorizer>, String>> = OnceLock::new();

fn verifier() -> Result<Arc<JwksAuthorizer>, ChannelAuthError> {
    VERIFIER
        .get_or_init(|| {
            let read = |name: &str| std::env::var(name).map_err(|_| format!("missing {name}"));
            let grants: Vec<Grant> = serde_json::from_str(&read("ADAM_RUNS_GRANTS_JSON")?)
                .map_err(|_| "invalid grants JSON".to_string())?;
            JwksAuthorizer::new(
                read("ADAM_RUNS_OIDC_ISSUER")?,
                read("ADAM_RUNS_OIDC_AUDIENCE")?,
                read("ADAM_RUNS_OIDC_JWKS_URL")?,
                grants,
            )
            .map(Arc::new)
            .map_err(str::to_string)
        })
        .clone()
        .map_err(|error| ChannelAuthError::Other(error.into()))
}

pub fn __adam_default() -> adam::Export {
    let auth = AuthFn::new(|request| async move {
        let local = std::env::var("ADAM_LOCAL_MODE").ok().as_deref() == Some("loopback-compose");
        let principal = if request.header("authorization").is_some() && local {
            let identity = adam_runs::local_auth::LocalAuthorizer::new(
                std::env::var("ADAM_LOCAL_SUBJECT").unwrap_or_default(),
                std::env::var("ADAM_LOCAL_TOKEN").unwrap_or_default(),
                serde_json::from_str(&std::env::var("ADAM_RUNS_GRANTS_JSON").unwrap_or_default()).unwrap_or_default(),
            ).map_err(|_| ChannelAuthError::Other("Local identity unavailable".into()))?;
            identity.authenticate(&request.headers)
        } else if request.header("authorization").is_some() {
            verifier()?.authenticate_invited(&request.headers).await
        } else {
            branch_agent::browser::session_subject(&request)
                .await
                .map(|actor_id| adam_runs::auth::Principal { actor_id })
        };
        match principal {
            Ok(principal) => Ok(Some(SessionAuthContext {
                attributes: BTreeMap::new(),
                authenticator: if local { "local-compose" } else { "oidc" }.into(),
                issuer: std::env::var("ADAM_RUNS_OIDC_ISSUER").ok(),
                principal_id: principal.actor_id.clone(),
                principal_type: "user".into(),
                subject: Some(principal.actor_id),
            })),
            Err(AuthError::Unauthenticated) => Err(ChannelAuthError::unauthenticated(
                AuthErrorOptions::default(),
            )),
            Err(AuthError::Forbidden) => {
                Err(ChannelAuthError::forbidden(AuthErrorOptions::default()))
            }
            Err(AuthError::Unavailable) => {
                Err(ChannelAuthError::Other("OIDC provider unavailable".into()))
            }
        }
    });
    eve_channel(EveChannelInput::new(vec![auth]).enforce_session_ownership(true)).into_export()
}
