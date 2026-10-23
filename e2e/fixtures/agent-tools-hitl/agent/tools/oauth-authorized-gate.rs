use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use adam::prelude::*;
use adam::{
    Approval, ApprovalResponseContext, ApprovalResponseDecision, ApprovalResponseKind,
    CompleteAuthorizationRequest, ConnectionAuthError, ConnectionAuthorizationContext,
    ConnectionPrincipal, InteractiveAuthorizationDefinition, StartedAuthorization, TokenRequest,
    TokenResult, ToolAuthOptions, ToolAuthProvider, define_interactive_authorization,
};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub executed: bool,
    pub marker: String,
}

/// In-process credential store standing in for eve's fixture-scoped `Map` (`tokens`).
static TOKENS: LazyLock<Mutex<HashMap<String, String>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn principal_id(principal: &ConnectionPrincipal) -> Result<String, ConnectionAuthError> {
    match principal {
        ConnectionPrincipal::User { id, .. } => Ok(id.clone()),
        ConnectionPrincipal::App => Err(ConnectionAuthError::Other(
            "Expected a user principal.".to_string(),
        )),
    }
}

/// A fake responder-driven OAuth strategy (`fakeOAuth`): the interactive half of an approval
/// response policy, standing in for a real identity provider.
fn fake_oauth() -> ToolAuthProvider {
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("Fixture OAuth".to_string()),
        connector: None,
        get_token: Arc::new(|request: TokenRequest| {
            Box::pin(async move {
                let id = principal_id(&request.principal)?;
                let token = TOKENS
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&id)
                    .cloned();
                match token {
                    Some(token) => Ok(TokenResult {
                        token,
                        expires_at: None,
                        provider_subject: Some(id),
                    }),
                    None => Err(ConnectionAuthError::required("fixture-oauth")),
                }
            })
        }),
        evict: None,
        start_authorization: Arc::new(|request: TokenRequest, callback_url: String| {
            Box::pin(async move {
                let id = principal_id(&request.principal)?;
                let mut url = url::Url::parse(&callback_url)
                    .map_err(|error| ConnectionAuthError::Other(error.to_string()))?;
                url.query_pairs_mut().append_pair("code", "fake-oauth-code");
                Ok(StartedAuthorization {
                    challenge: adam_protocol::ConnectionAuthorizationChallenge {
                        url: Some(url.to_string()),
                        user_code: None,
                        expires_at: None,
                        instructions: Some("Complete fixture OAuth.".to_string()),
                        display_name: None,
                    },
                    resume: Some(adam::JsonValue::String(id)),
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
                let id = match &request.resume {
                    Some(adam::JsonValue::String(id)) => id.clone(),
                    _ => {
                        return Err(ConnectionAuthError::Other(
                            "Unexpected fixture OAuth callback.".to_string(),
                        ));
                    }
                };
                if code != "fake-oauth-code" {
                    return Err(ConnectionAuthError::Other(
                        "Unexpected fixture OAuth callback.".to_string(),
                    ));
                }
                TOKENS
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(id.clone(), "fake-oauth-token".to_string());
                Ok(TokenResult {
                    token: "fake-oauth-token".to_string(),
                    expires_at: None,
                    provider_subject: Some(id),
                })
            })
        }),
    })
}

fn oauth_auth_options() -> ToolAuthOptions {
    ToolAuthOptions {
        connection: Some(ConnectionAuthorizationContext {
            url: "fixture://oauth-authorized-gate".to_string(),
        }),
        display_name: Some("Fixture OAuth".to_string()),
        auth_key: Some("fixture-oauth".to_string()),
    }
}

fn oauth_authorized_gate_approval() -> Approval {
    Approval::Configured {
        request: adam::approval::always().request_policy().clone(),
        response: Some(Arc::new(|ctx: ApprovalResponseContext| {
            Box::pin(async move {
                // Anyone may cancel; only approval requires the responder's OAuth identity.
                if ctx.response.decision == ApprovalResponseKind::Cancel {
                    return Ok(ApprovalResponseDecision::Allowed);
                }
                let credential = ctx
                    .auth
                    .get_token(fake_oauth(), Some(oauth_auth_options()))
                    .await
                    .map_err(|error| Box::new(error) as adam::BoxError)?;
                if credential.provider_subject.as_deref()
                    == Some(ctx.responder.principal_id.as_str())
                {
                    Ok(ApprovalResponseDecision::Allowed)
                } else {
                    Ok(ApprovalResponseDecision::Rejected {
                        reason: "Fixture OAuth identity mismatch.".to_string(),
                    })
                }
            })
        })),
    }
}

/// PROOF-ONLY: executes after a fake responder OAuth flow.
#[adam::tool(approval = oauth_authorized_gate_approval())]
pub async fn oauth_authorized_gate(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output {
        executed: true,
        marker: input.marker,
    })
}
