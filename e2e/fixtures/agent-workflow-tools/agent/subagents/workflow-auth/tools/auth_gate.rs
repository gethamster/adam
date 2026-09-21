use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

/// Return a deterministic marker after interactive authorization
/// (`agent/subagents/workflow-auth/tools/auth-gate.ts`). Runs as a plain inline tool
/// (`#[adam::tool]`), so — unlike the top-level `authorize_service` workflow tool — `ctx.get_token`
/// really does resolve here: this is exactly the gap noted on `agent/tools/authorize_service.rs`.
#[adam::tool]
pub async fn auth_gate(input: Input, ctx: &dyn ToolContext) -> Result<String, anyhow::Error> {
    let auth = define_auth();
    ctx.get_token(
        auth,
        Some(adam::ToolAuthOptions {
            connection: None,
            display_name: Some("Workflow Auth".to_string()),
            auth_key: Some("workflow-auth".to_string()),
        }),
    )
    .await?;
    Ok(format!("WORKFLOW-AUTH:{}", input.marker))
}

/// `defineInteractiveAuthorization` (`agent/subagents/workflow-auth/tools/auth-gate.ts`).
fn define_auth() -> adam::ToolAuthProvider {
    adam_connections::define_interactive_authorization(adam::InteractiveAuthorizationDefinition {
        display_name: None,
        connector: None,
        get_token: std::sync::Arc::new(|_request| {
            Box::pin(async { Err(adam::ConnectionAuthError::required("workflow-auth")) })
        }),
        evict: None,
        start_authorization: std::sync::Arc::new(|_request, callback_url: String| {
            Box::pin(async move {
                let separator = if callback_url.contains('?') { '&' } else { '?' };
                let url = format!("{callback_url}{separator}code=workflow-auth-ok");
                Ok(adam::StartedAuthorization {
                    challenge: adam_protocol::ConnectionAuthorizationChallenge {
                        url: Some(url),
                        display_name: Some("Workflow Auth".to_string()),
                        ..Default::default()
                    },
                    resume: Some(adam::serde_json::json!({ "marker": "workflow-auth-resume" })),
                })
            })
        }),
        complete_authorization: std::sync::Arc::new(|request: adam::CompleteAuthorizationRequest| {
            Box::pin(async move {
                let code_ok = request.callback.params.get("code").map(String::as_str)
                    == Some("workflow-auth-ok");
                let resume_ok = request
                    .resume
                    .as_ref()
                    .and_then(|value| value.get("marker"))
                    .and_then(|value| value.as_str())
                    == Some("workflow-auth-resume");
                if !code_ok || !resume_ok {
                    return Err(adam::ConnectionAuthError::Other(
                        "Workflow authorization state mismatch.".to_string(),
                    ));
                }
                Ok(adam::TokenResult {
                    token: "workflow-auth-token".to_string(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}
