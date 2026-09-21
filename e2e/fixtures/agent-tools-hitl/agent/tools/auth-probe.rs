use std::sync::Arc;

use adam::prelude::*;
use adam::{
    CompleteAuthorizationRequest, ConnectionAuthError, ConnectionAuthorizationContext,
    InteractiveAuthorizationDefinition, StartedAuthorization, TokenRequest, TokenResult,
    ToolAuthOptions, ToolAuthProvider, define_interactive_authorization,
};

const TOKEN: &str = "interactive-auth-token-H6P3";

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub actor: String,
    pub marker: String,
    pub token: String,
}

/// Interactive authorization lifecycle probe: always requires a fresh interactive OAuth round
/// trip (`getToken` always throws `ConnectionAuthorizationRequiredError`).
fn auth() -> ToolAuthProvider {
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("Fixture Auth".to_string()),
        connector: None,
        get_token: Arc::new(|_request: TokenRequest| {
            Box::pin(async move { Err(ConnectionAuthError::required("auth-probe")) })
        }),
        evict: None,
        start_authorization: Arc::new(|_request: TokenRequest, callback_url: String| {
            Box::pin(async move {
                let mut url = url::Url::parse(&callback_url)
                    .map_err(|error| ConnectionAuthError::Other(error.to_string()))?;
                url.query_pairs_mut().append_pair("code", "fixture-ok");
                Ok(StartedAuthorization {
                    challenge: adam_protocol::ConnectionAuthorizationChallenge {
                        url: Some(url.to_string()),
                        user_code: None,
                        expires_at: None,
                        instructions: None,
                        display_name: Some("Fixture Auth".to_string()),
                    },
                    resume: Some(adam::JsonValue::String("fixture-resume".to_string())),
                })
            })
        }),
        complete_authorization: Arc::new(|request: CompleteAuthorizationRequest| {
            Box::pin(async move {
                let code = request
                    .callback
                    .params
                    .get("code")
                    .cloned()
                    .unwrap_or_default();
                let resume_ok = matches!(
                    &request.resume,
                    Some(adam::JsonValue::String(marker)) if marker == "fixture-resume"
                );
                if code != "fixture-ok" || !resume_ok {
                    return Err(ConnectionAuthError::Other(
                        "Fixture authorization state mismatch.".to_string(),
                    ));
                }
                Ok(TokenResult {
                    token: TOKEN.to_string(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}

/// Interactive authorization lifecycle probe. Call only when explicitly requested.
#[adam::tool(approval = "never")]
pub async fn auth_probe(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let options = ToolAuthOptions {
        connection: Some(ConnectionAuthorizationContext {
            url: "fixture://auth-probe".to_string(),
        }),
        display_name: Some("Fixture Auth".to_string()),
        auth_key: Some("auth-probe".to_string()),
    };
    let token = ctx.get_token(auth(), Some(options)).await?;
    let actor = ctx
        .session()
        .auth
        .current
        .as_ref()
        .map(|auth| auth.principal_id.clone())
        .unwrap_or_else(|| "none".to_string());
    Ok(Output {
        actor,
        marker: input.marker,
        token: token.token,
    })
}
