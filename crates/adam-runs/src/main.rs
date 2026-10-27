// Server bootstrap reads process configuration before any deterministic workflow runs.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::env;
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;

use adam_runs::auth::{Grant, JwksAuthorizer};
use adam_runs::http::{ActionPolicy, ProjectRepository, SignalsProjectToken};
use adam_runs::reconcile::{PreviewReconciler, ReleasesClient};
use adam_runs::{HordeClient, RunApi, RunStore, router};
use base64::Engine as _;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    if adam_runs::setup_only::enabled_from_env()? {
        let bind = env::var("ADAM_RUNS_BIND")
            .unwrap_or_else(|_| "127.0.0.1:8080".to_string())
            .parse()?;
        adam_runs::setup_only::serve(bind, adam_runs::setup_only::Component::Runs).await?;
        return Ok(());
    }
    let database = required("ADAM_RUNS_DATABASE")?;
    let local = env::var("ADAM_LOCAL_MODE").ok().as_deref() == Some("loopback-compose");
    if env::var("ADAM_LOCAL_MODE").is_ok() && !local {
        return Err("invalid ADAM_LOCAL_MODE".into());
    }
    let grants: Vec<Grant> = serde_json::from_str(&required("ADAM_RUNS_GRANTS_JSON")?)?;
    let bind: SocketAddr = env::var("ADAM_RUNS_BIND")
        .unwrap_or_else(|_| "0.0.0.0:8080".to_string())
        .parse()?;
    let store = RunStore::open(&database).await?.with_local_previews(local);
    let (authorizer, oidc, local_identity): (Arc<dyn adam_runs::Authorizer>, _, _) = if local {
        if env::var("ADAM_RUNS_OIDC_ISSUER").is_ok() {
            return Err("local and OIDC identity cannot be combined".into());
        }
        let identity = adam_runs::local_auth::LocalAuthorizer::new(
            required("ADAM_LOCAL_SUBJECT")?,
            required("ADAM_LOCAL_TOKEN")?,
            grants,
        )?;
        (Arc::new(identity.clone()), None, Some(identity))
    } else {
        let identity = Arc::new(JwksAuthorizer::new(
            required("ADAM_RUNS_OIDC_ISSUER")?,
            required("ADAM_RUNS_OIDC_AUDIENCE")?,
            required("ADAM_RUNS_OIDC_JWKS_URL")?,
            grants,
        )?);
        identity.preflight().await?;
        (
            identity.clone() as Arc<dyn adam_runs::Authorizer>,
            Some(identity),
            None,
        )
    };
    let signing_key = base64::engine::general_purpose::STANDARD
        .decode(required("ADAM_RUNS_ACCEPTANCE_HMAC_KEY")?)?;
    if signing_key.len() != 32 {
        return Err("ADAM_RUNS_ACCEPTANCE_HMAC_KEY must decode to 32 bytes".into());
    }
    let mut api = RunApi::new(store.clone(), authorizer.clone()).with_acceptance_key(signing_key);
    if let Ok(repositories) = env::var("ADAM_RUNS_PROJECT_REPOSITORIES_JSON") {
        let repositories: Vec<ProjectRepository> = serde_json::from_str(&repositories)?;
        api = api.with_project_repositories(repositories)?;
    }
    if let Ok(token) = env::var("ADAM_RUNS_AGENT_TOKEN") {
        if token.len() < 32 {
            return Err("ADAM_RUNS_AGENT_TOKEN must be at least 32 bytes".into());
        }
        api = api.with_agent_lookup_token(token);
    }
    let signals_tokens = env::var("ADAM_RUNS_SIGNALS_PROJECT_TOKENS_JSON").ok();
    let action_policies = env::var("ADAM_RUNS_ACTION_POLICIES_JSON").ok();
    match (signals_tokens, action_policies) {
        (Some(tokens), Some(policies)) => {
            let tokens: Vec<SignalsProjectToken> = serde_json::from_str(&tokens)?;
            let policies: Vec<ActionPolicy> = serde_json::from_str(&policies)?;
            api = api.with_signals(tokens, policies);
        }
        (None, None) => {}
        _ => {
            return Err(
                "both Signals token and policy settings must be configured together".into(),
            );
        }
    }
    let releases = match (
        env::var("ADAM_RUNS_RELEASES_API_URL").ok(),
        env::var("ADAM_RUNS_RELEASES_API_TOKEN").ok(),
    ) {
        (Some(base), Some(token)) => Some(Arc::new(ReleasesClient::new_with_local_transport(
            base, token, local,
        )?)),
        (None, None) => None,
        _ => return Err("both Releases settings must be configured together".into()),
    };
    if let Some(releases) = &releases {
        api = api.with_releases(releases.clone());
    }
    match (
        env::var("ADAM_RUNS_HORDE_BRIDGE_URL").ok(),
        env::var("ADAM_RUNS_HORDE_PROJECT_TOKENS_JSON").ok(),
    ) {
        (Some(base), Some(tokens)) => {
            let tokens: HashMap<String, String> = serde_json::from_str(&tokens)?;
            let horde = HordeClient::new_with_local_transport(&base, tokens, local)?;
            tokio::spawn(adam_runs::horde::deliver_pending_forever(
                store.clone(),
                horde.clone(),
            ));
            let horde = Arc::new(horde);
            if let Some(releases) = &releases {
                let reconciler = PreviewReconciler::new(
                    Arc::new(store.clone()),
                    horde.clone(),
                    releases.clone(),
                );
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(std::time::Duration::from_secs(20));
                    loop {
                        interval.tick().await;
                        if let Err(error) = reconciler.reconcile_once().await {
                            tracing::warn!(%error, "preview reconciliation cycle failed");
                        }
                    }
                });
            }
            api = api.with_horde(horde);
        }
        (None, None) => {}
        _ => return Err("both Horde bridge settings must be configured together".into()),
    }
    match (
        env::var("ADAM_RUNS_OBSERVATIONS_URL").ok(),
        env::var("ADAM_RUNS_OBSERVATIONS_TENANT_TOKENS_JSON").ok(),
    ) {
        (Some(base), Some(tokens)) => {
            let tokens: HashMap<String, String> = serde_json::from_str(&tokens)?;
            let publisher =
                adam_runs::observations::ObservationPublisher::new(&base, tokens, local)?;
            tokio::spawn(publisher.run_forever(store.clone()));
        }
        (None, None) => {}
        _ => return Err("both observation settings must be configured together".into()),
    }
    let mut app = router(api.clone());
    if let Some(identity) = local_identity {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&database)
                    .create_if_missing(true),
            )
            .await?;
        let browser = adam_runs::local_auth::LocalBrowser::new(
            identity,
            required("ADAM_BROWSER_PUBLIC_ORIGIN")?,
            required("ADAM_RUNS_AGENT_TOKEN")?,
            pool,
        )
        .await?;
        let browser = match env::var("ADAM_LOCAL_SESSION_TTL_SECONDS") {
            Ok(value) => browser.with_session_ttl(value.parse()?)?,
            Err(_) => browser,
        };
        app = app
            .merge(adam_runs::local_auth::router(browser.clone()))
            .merge(adam_runs::browser_delivery::router(
                api.clone(),
                browser.into(),
            ));
    } else {
        let browser_settings = [
            "ADAM_BROWSER_PUBLIC_ORIGIN",
            "ADAM_BROWSER_GOOGLE_CLIENT_ID",
            "ADAM_BROWSER_GOOGLE_CLIENT_SECRET",
        ]
        .map(|name| env::var(name).ok());
        match browser_settings {
            [Some(public_origin), Some(client_id), Some(client_secret)] => {
                if !oidc
                    .as_ref()
                    .is_some_and(|identity| identity.is_google_client(&client_id))
                {
                    return Err(
                        "browser login requires the Google issuer and matching client audience"
                            .into(),
                    );
                }
                let browser = adam_runs::browser_auth::BrowserAuth::new(
                    &database,
                    adam_runs::browser_auth::BrowserConfig {
                        public_origin,
                        client_id,
                        client_secret,
                    },
                    oidc.ok_or("OIDC browser identity missing")?,
                    required("ADAM_RUNS_AGENT_TOKEN")?,
                )
                .await?;
                app = app
                    .merge(adam_runs::browser_auth::router(browser.clone()))
                    .merge(adam_runs::browser_delivery::router(
                        api.clone(),
                        browser.into(),
                    ));
            }
            [None, None, None] => {}
            _ => return Err("all browser login settings must be configured together".into()),
        }
    }
    let listener = tokio::net::TcpListener::bind(bind).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

fn required(name: &'static str) -> Result<String, Box<dyn Error>> {
    let value = env::var(name)?;
    if value.trim().is_empty() {
        return Err(format!("{name} must not be empty").into());
    }
    Ok(value)
}
