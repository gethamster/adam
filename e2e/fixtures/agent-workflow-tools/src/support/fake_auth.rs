//! `agent/lib/fake-auth-provider.ts`: simulates the external auth service. The tool and
//! connection that use this still go through adam's real interactive-authorization primitives
//! (`ToolAuthProvider` / `define_interactive_authorization`) — only the upstream service is
//! faked.

use adam_connections::{ToolAuthProvider, define_interactive_authorization};
use adam_definitions::connection::{
    CompleteAuthorizationRequest, ConnectionAuthError, ConnectionPrincipal,
    InteractiveAuthorizationDefinition, StartedAuthorization, TokenRequest, TokenResult,
};
use adam_protocol::ConnectionAuthorizationChallenge;

/// `createFakeAuthProvider({ expiredToken })` (`agent/lib/fake-auth-provider.ts`).
pub fn create_fake_auth_provider(expired_token: bool) -> ToolAuthProvider {
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: None,
        connector: None,
        get_token: std::sync::Arc::new(move |_request: TokenRequest| {
            Box::pin(async move {
                if expired_token {
                    Ok(TokenResult {
                        token: "expired-fixture-token".to_string(),
                        expires_at: None,
                        provider_subject: None,
                    })
                } else {
                    Err(ConnectionAuthError::required("workflow-step"))
                }
            })
        }),
        evict: None,
        start_authorization: std::sync::Arc::new(
            |request: TokenRequest, callback_url: String| {
                Box::pin(async move {
                    let ConnectionPrincipal::User { id, .. } = &request.principal else {
                        return Err(ConnectionAuthError::Other(
                            "Expected a requester".to_string(),
                        ));
                    };
                    let url = url_with_code(&callback_url, id);
                    Ok(StartedAuthorization {
                        challenge: ConnectionAuthorizationChallenge {
                            url: Some(url),
                            ..Default::default()
                        },
                        resume: Some(serde_json::json!({ "user": id })),
                    })
                })
            },
        ),
        complete_authorization: std::sync::Arc::new(
            |request: CompleteAuthorizationRequest| {
                Box::pin(async move {
                    let ConnectionPrincipal::User { id, .. } = &request.principal else {
                        return Err(ConnectionAuthError::Other(
                            "Authorization did not match the workflow requester".to_string(),
                        ));
                    };
                    let code = request.callback.params.get("code").map(String::as_str);
                    let resume_user = request
                        .resume
                        .as_ref()
                        .and_then(|value| value.get("user"))
                        .and_then(|value| value.as_str());
                    if code != Some(id.as_str()) || resume_user != Some(id.as_str()) {
                        return Err(ConnectionAuthError::Other(
                            "Authorization did not match the workflow requester".to_string(),
                        ));
                    }
                    Ok(TokenResult {
                        token: "authorized-fixture-token".to_string(),
                        expires_at: None,
                        provider_subject: None,
                    })
                })
            },
        ),
    })
}

/// Appends `?code=<id>` to the callback URL, mirroring
/// `url.searchParams.set("code", principal.id)`.
fn url_with_code(callback_url: &str, id: &str) -> String {
    let separator = if callback_url.contains('?') { '&' } else { '?' };
    format!("{callback_url}{separator}code={id}")
}
