use adam::prelude::*;

const AUTHORIZATION_NAME: &str = "c7-task-authorization";
const AUTHORIZATION_CODE: &str = "c7-deterministic-code";
const AUTHORIZATION_TOKEN: &str = "c7-deterministic-token";

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "C7" (eve's `z.literal("C7")`).
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
}

/// Exercises deterministic interactive authorization for a task-owned child
/// (`agent/subagents/approval-worker/tools/authorization_gate.ts`).
#[adam::tool]
pub async fn authorization_gate(
    input: Input,
    ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    anyhow::ensure!(input.marker == "C7", "authorization_gate only accepts \"C7\"");
    let auth = define_auth();
    let result = ctx
        .get_token(
            auth,
            Some(adam::ToolAuthOptions {
                connection: None,
                display_name: Some("C7 deterministic authorization".to_string()),
                auth_key: Some(AUTHORIZATION_NAME.to_string()),
            }),
        )
        .await?;
    anyhow::ensure!(
        result.token == AUTHORIZATION_TOKEN,
        "C7 authorization returned bad token."
    );
    Ok(Output {
        marker: format!("{}-AUTHORIZED", input.marker),
    })
}

/// `defineInteractiveAuthorization` (`agent/subagents/approval-worker/tools/authorization_gate.ts`).
fn define_auth() -> adam::ToolAuthProvider {
    adam_connections::define_interactive_authorization(adam::InteractiveAuthorizationDefinition {
        display_name: None,
        connector: None,
        get_token: std::sync::Arc::new(|_request| {
            Box::pin(async { Err(adam::ConnectionAuthError::required(AUTHORIZATION_NAME)) })
        }),
        evict: None,
        start_authorization: std::sync::Arc::new(|_request, _callback_url: String| {
            Box::pin(async move {
                Ok(adam::StartedAuthorization {
                    challenge: adam_protocol::ConnectionAuthorizationChallenge {
                        display_name: Some("C7 deterministic authorization".to_string()),
                        user_code: Some(AUTHORIZATION_CODE.to_string()),
                        ..Default::default()
                    },
                    resume: Some(adam::serde_json::json!({ "marker": "C7" })),
                })
            })
        }),
        complete_authorization: std::sync::Arc::new(|request: adam::CompleteAuthorizationRequest| {
            Box::pin(async move {
                let code_ok = request.callback.params.get("code").map(String::as_str)
                    == Some(AUTHORIZATION_CODE);
                let resume_ok = request
                    .resume
                    .as_ref()
                    .and_then(|value| value.get("marker"))
                    .and_then(|value| value.as_str())
                    == Some("C7");
                if !code_ok || !resume_ok {
                    return Err(adam::ConnectionAuthError::Other(
                        "C7 authorization callback did not preserve its deterministic state."
                            .to_string(),
                    ));
                }
                Ok(adam::TokenResult {
                    token: AUTHORIZATION_TOKEN.to_string(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}
