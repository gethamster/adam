use adam::prelude::*;
use adam_runs::auth::Grant;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub objective: String,
    pub idempotency_key: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub run: serde_json::Value,
}

/// Submit an authorized Brief to Delivery using the approved project repository.
/// Reuse the same idempotency key when reconciling an uncertain response.
#[adam::tool]
pub async fn submit_run(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let actor = ctx
        .session()
        .auth
        .current
        .as_ref()
        .filter(|auth| {
            matches!(auth.authenticator.as_str(), "oidc" | "local-compose")
                && auth.principal_type == "user"
        })
        .map(|auth| auth.principal_id.as_str())
        .ok_or_else(|| anyhow::anyhow!("Verified user identity is required"))?;
    let auth = ctx
        .session()
        .auth
        .current
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Verified user identity is required"))?;
    let tenant = auth
        .attributes
        .get("browser_tenant_id")
        .and_then(|v| match v {
            adam_protocol::AuthAttributeValue::One(s) => Some(s),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("Choose a project before submitting work"))?;
    let project = auth
        .attributes
        .get("browser_project_id")
        .and_then(|v| match v {
            adam_protocol::AuthAttributeValue::One(s) => Some(s),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("Choose a project before submitting work"))?;
    let grants: Vec<Grant> = serde_json::from_str(&std::env::var("ADAM_RUNS_GRANTS_JSON")?)?;
    if !grants.iter().any(|grant| {
        grant.subject == actor
            && grant.tenant_id == *tenant
            && grant.project_id == *project
            && grant
                .roles
                .iter()
                .any(|role| matches!(role.as_str(), "contributor" | "operator"))
    }) {
        anyhow::bail!("Project access denied");
    }
    let base = std::env::var("ADAM_RUNS_API_URL")?;
    let base = url::Url::parse(&base)?;
    if base.scheme() != "http"
        || base.host_str() != Some("127.0.0.1")
        || base.path() != "/"
        || base.query().is_some()
        || base.fragment().is_some()
        || base.username() != ""
        || base.password().is_some()
    {
        anyhow::bail!("Run API must be a local sidecar");
    }
    let token = std::env::var("ADAM_RUNS_AGENT_TOKEN")?;
    if token.len() < 32 {
        anyhow::bail!("Run API token is not configured");
    }
    let client = reqwest::Client::builder().no_proxy()
        .timeout(std::time::Duration::from_secs(35))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let response = client
        .post(base.join("internal/v1/conversation-submit")?)
        .bearer_auth(token)
        .json(&serde_json::json!({
            "subject":actor, "tenant_id":tenant,
            "project_id":project, "session_id":ctx.session().id,
            "objective":input.objective,
            "idempotency_key":input.idempotency_key
        }))
        .send()
        .await?;
    if !response.status().is_success() {
        anyhow::bail!(
            "Run submission is held or unavailable; reconcile with the same idempotency key"
        );
    }
    Ok(Output {
        run: response.json().await?,
    })
}
