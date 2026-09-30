use adam::prelude::*;
use adam_runs::auth::Grant;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub tenant_id: String,
    pub project_id: String,
    pub run_id: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub run: serde_json::Value,
}

/// Inspect the current branch, feedback, validation, and exact preview identity of an invited Run.
#[adam::tool]
pub async fn get_run(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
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
    let grants: Vec<Grant> = serde_json::from_str(&std::env::var("ADAM_RUNS_GRANTS_JSON")?)?;
    if !grants.iter().any(|grant| {
        grant.subject == actor
            && grant.tenant_id == input.tenant_id
            && grant.project_id == input.project_id
            && grant.roles.iter().any(|role| {
                matches!(
                    role.as_str(),
                    "reader"
                        | "contributor"
                        | "operator"
                        | "release"
                        | "approver"
                        | "routine-policy"
                )
            })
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
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let response = client
        .post(base.join("internal/v1/run-lookup")?)
        .bearer_auth(token)
        .json(&serde_json::json!({
            "subject":actor, "tenant_id":input.tenant_id,
            "project_id":input.project_id, "run_id":input.run_id
        }))
        .send()
        .await?;
    if !response.status().is_success() {
        anyhow::bail!("Run is unavailable or access was denied");
    }
    Ok(Output {
        run: response.json().await?,
    })
}
