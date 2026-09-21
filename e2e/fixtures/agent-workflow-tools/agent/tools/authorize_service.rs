use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

/// Exercise requester authorization inside a durable step (`agent/tools/authorize_service.ts`).
///
/// eve nests a `"use step"` helper (`authorizeService`) inside the `"use workflow"` body; adam's
/// workflow tool is one durable unit, so `ctx.get_token` / `ctx.require_auth` resolve through
/// `crates/adam-session/src/tools/workflow/step_auth.rs` instead: the run reports the sign-in
/// challenge to its owning session's stream, waits for the callback on a hook it owns, and
/// (for `require_auth`) re-runs this body once the requester signed in.
#[adam::workflow_tool]
pub async fn authorize_service(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<String, anyhow::Error> {
    let provider = crate::support::fake_auth::create_fake_auth_provider(input.service == "EXPLICIT");
    let token = ctx.get_token(provider.clone(), None).await?;
    let url = crate::support::fake_service::fixture_url(&format!(
        "/fixture-service/{}",
        input.service
    ))?;
    let client = reqwest::Client::new();
    let response = client
        .get(&url)
        .header("Authorization", format!("Bearer {}", token.token))
        .send()
        .await?;
    if response.status().as_u16() == 401 {
        return Err(ctx.require_auth(provider, None).into());
    }
    if !response.status().is_success() {
        anyhow::bail!("Fixture service returned {}", response.status());
    }
    Ok(response.text().await?)
}
