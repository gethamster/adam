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
        // An explicitly configured private application identity. Its conversation-bound
        // principal still passes every existing Eve session-owner guard.
        if let Some(assertion) = request.header("x-foundry-assertion") {
            if request.header("cookie").is_some() || request.header("authorization").is_some() {
                return Err(ChannelAuthError::forbidden(AuthErrorOptions::default()));
            }
            let claims = adam_runs::service_auth::verify_service_assertion(
                assertion,
                &std::env::var("ADAM_FOUNDRY_SERVICE_SECRET").unwrap_or_default(),
                &std::env::var("ADAM_FOUNDRY_SERVICE_AUDIENCE")
                    .unwrap_or_else(|_| "adam-foundry".into()),
            )
            .map_err(|_| ChannelAuthError::unauthenticated(AuthErrorOptions::default()))?;
            if !request.path().starts_with("/eve/v1/session")
                || request.header("x-adam-tenant") != Some(claims.tenant_id.as_str())
                || request.header("x-adam-project") != Some(claims.project_id.as_str())
            {
                return Err(ChannelAuthError::forbidden(AuthErrorOptions::default()));
            }
            let configured: Vec<Grant> = serde_json::from_str(
                &std::env::var("ADAM_FOUNDRY_GRANTS_JSON").unwrap_or_default(),
            )
            .unwrap_or_default();
            if !configured.iter().any(|grant| {
                grant.subject == "foundry"
                    && grant.tenant_id == claims.tenant_id
                    && grant.project_id == claims.project_id
                    && grant.roles.iter().any(|r| r == "contributor")
            }) {
                return Err(ChannelAuthError::forbidden(AuthErrorOptions::default()));
            }
            let mut attributes = BTreeMap::new();
            for (key, value) in [
                ("browser_tenant_id", claims.tenant_id),
                ("browser_project_id", claims.project_id),
                ("foundry_actor_id", claims.actor_id),
                ("foundry_organization_id", claims.organization_id),
                ("foundry_conversation_id", claims.conversation_id),
            ] {
                attributes.insert(key.into(), adam_protocol::AuthAttributeValue::One(value));
            }
            if let Some(grant_id) = claims.external_grant_id {
                attributes.insert(
                    "foundry_external_grant_id".into(),
                    adam_protocol::AuthAttributeValue::One(grant_id),
                );
            }
            return Ok(Some(SessionAuthContext {
                attributes,
                authenticator: "foundry-service".into(),
                issuer: Some(claims.iss),
                principal_id: claims.sub.clone(),
                principal_type: "service".into(),
                subject: Some(claims.sub),
            }));
        }
        let local = std::env::var("ADAM_LOCAL_MODE").ok().as_deref() == Some("loopback-compose");
        let principal = if request.header("authorization").is_some() && local {
            let identity = adam_runs::local_auth::LocalAuthorizer::new(
                std::env::var("ADAM_LOCAL_SUBJECT").unwrap_or_default(),
                std::env::var("ADAM_LOCAL_TOKEN").unwrap_or_default(),
                serde_json::from_str(&std::env::var("ADAM_RUNS_GRANTS_JSON").unwrap_or_default())
                    .unwrap_or_default(),
            )
            .map_err(|_| ChannelAuthError::Other("Local identity unavailable".into()))?;
            identity.authenticate(&request.headers)
        } else if request.header("authorization").is_some() {
            verifier()?.authenticate_invited(&request.headers).await
        } else {
            branch_agent::browser::session_subject(&request)
                .await
                .map(|actor_id| adam_runs::auth::Principal { actor_id })
        };
        match principal {
            Ok(principal) => {
                let mut attributes = BTreeMap::new();
                match (
                    request.header("x-adam-tenant"),
                    request.header("x-adam-project"),
                ) {
                    (Some(tenant), Some(project)) => {
                        let grants: Vec<Grant> = serde_json::from_str(
                            &std::env::var("ADAM_RUNS_GRANTS_JSON").unwrap_or_default(),
                        )
                        .unwrap_or_default();
                        if !grants.iter().any(|g| {
                            g.subject == principal.actor_id
                                && g.tenant_id == tenant
                                && g.project_id == project
                                && g.roles.iter().any(|r| {
                                    if request.method == http::Method::POST
                                        && branch_agent::browser::chat_operation_field(
                                            request.path(),
                                        )
                                        .is_some()
                                    {
                                        matches!(r.as_str(), "contributor" | "operator")
                                    } else {
                                        matches!(
                                            r.as_str(),
                                            "reader"
                                                | "contributor"
                                                | "operator"
                                                | "release"
                                                | "approver"
                                                | "routine-policy"
                                        )
                                    }
                                })
                        }) {
                            return Err(ChannelAuthError::forbidden(AuthErrorOptions::default()));
                        }
                        attributes.insert(
                            "browser_tenant_id".into(),
                            adam_protocol::AuthAttributeValue::One(tenant.into()),
                        );
                        attributes.insert(
                            "browser_project_id".into(),
                            adam_protocol::AuthAttributeValue::One(project.into()),
                        );
                    }
                    (None, None) => {}
                    _ => return Err(ChannelAuthError::forbidden(AuthErrorOptions::default())),
                }
                if branch_agent::browser::chat_operation_field(request.path()).is_some()
                    && request.method == http::Method::POST
                    && request.header("cookie").is_some()
                {
                    let input: serde_json::Value = request
                        .json()
                        .map_err(|_| ChannelAuthError::forbidden(AuthErrorOptions::default()))?;
                    let operation = input
                        .get(
                            branch_agent::browser::chat_operation_field(request.path())
                                .unwrap_or("operationId"),
                        )
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| ChannelAuthError::forbidden(AuthErrorOptions::default()))?;
                    let mut metadata = branch_agent::browser::session_metadata(&request);
                    metadata["data"] = serde_json::json!({"idempotency_key":operation,"payload":input,"tenant_id":request.header("x-adam-tenant"),"project_id":request.header("x-adam-project"),"path":request.path()});
                    let reply = branch_agent::browser::BrowserClient::configured()
                        .map_err(|_| {
                            ChannelAuthError::Other("Conversation service unavailable".into())
                        })?
                        .delivery("chatclaim", request.header("cookie"), metadata)
                        .await
                        .map_err(|_| {
                            ChannelAuthError::Other("Conversation service unavailable".into())
                        })?;
                    if reply.status == 409 {
                        return Err(ChannelAuthError::Conflict(AuthErrorOptions {
                            code: Some("operation_conflict".into()),
                            message: Some(
                                "Reuse the original operation key and unchanged request.".into(),
                            ),
                            ..Default::default()
                        }));
                    }
                    if reply.status != 200 {
                        return Err(ChannelAuthError::forbidden(AuthErrorOptions::default()));
                    }
                }
                Ok(Some(SessionAuthContext {
                    attributes,
                    authenticator: if local { "local-compose" } else { "oidc" }.into(),
                    issuer: std::env::var("ADAM_RUNS_OIDC_ISSUER").ok(),
                    principal_id: principal.actor_id.clone(),
                    principal_type: "user".into(),
                    subject: Some(principal.actor_id),
                }))
            }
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
