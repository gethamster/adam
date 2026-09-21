use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

/// Exercise requester authorization inside a durable step (`agent/tools/authorize_service.ts`).
///
/// TODO(adam-session): `ctx.get_token`/`ctx.require_auth` inside a `#[adam::workflow_tool]` body
/// always error ("... resolve credentials in a step helper instead") — see
/// `crates/adam-session/src/tools/workflow/body.rs`'s `WorkflowBodyContext`, which stubs both
/// `ToolContext` methods for durable workflow-tool bodies. eve's body nests a nested `"use
/// step"` function (`authorizeService`) inside the `"use workflow"` body; adam's workflow tool is
/// one durable unit with no separate step-scoped `ToolContext`, so there is no adam primitive
/// that makes requester auth resolve from inside a workflow tool body yet. This tool is still
/// authored against the real `WorkflowToolContext`/`ToolContext` trait surface (it compiles and
/// documents the intended shape); the `step-auth.*` evals are `t.skip`-ed for this exact gap.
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
