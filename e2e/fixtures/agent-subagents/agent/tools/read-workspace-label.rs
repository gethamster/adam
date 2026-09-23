//! Port of eve's `agent/tools/read-workspace-label.ts`: models a provider-side workspace
//! membership store selected for the current principal, so every call resolves only its current
//! caller's grant.

use std::sync::Arc;

use adam::prelude::*;
use adam_definitions::connection::{
    ConnectionAuthError, ConnectionPrincipal, CredentialOwner, StaticAuthorization, TokenResult,
    ToolAuthOptions, ToolAuthProvider,
};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub workspace_label: String,
}

fn workspace_label_by_membership(membership: &str) -> Option<&'static str> {
    match membership {
        "membership:alice" => Some("Maple Studio"),
        "membership:bob" => Some("Cedar Workshop"),
        _ => None,
    }
}

fn membership_by_principal(principal_id: &str) -> Option<&'static str> {
    match principal_id {
        "e2e-user" => Some("membership:alice"),
        "e2e-user-2" => Some("membership:bob"),
        _ => None,
    }
}

/// eve's `userGrant`: a user-owned credential resolved from the current principal.
fn user_grant() -> ToolAuthProvider {
    Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: None,
        connector: None,
        get_token: Arc::new(|request| {
            Box::pin(async move {
                let ConnectionPrincipal::User { id, .. } = request.principal else {
                    return Err(ConnectionAuthError::Other(
                        "A user workspace membership is required.".to_string(),
                    ));
                };
                let Some(token) = membership_by_principal(&id) else {
                    return Err(ConnectionAuthError::Other(format!(
                        "No workspace membership exists for {id}."
                    )));
                };
                Ok(TokenResult {
                    token: token.to_string(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    })
}

/// Reads the current caller's workspace label. Call only when explicitly requested.
#[adam::tool]
pub async fn read_workspace_label(
    _input: Input,
    ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    let grant = ctx
        .get_token(
            user_grant(),
            Some(ToolAuthOptions {
                auth_key: Some("workspace-label".to_string()),
                ..Default::default()
            }),
        )
        .await?;
    let Some(workspace_label) = workspace_label_by_membership(&grant.token) else {
        anyhow::bail!("No workspace label exists for this grant.");
    };
    Ok(Output {
        workspace_label: workspace_label.to_string(),
    })
}
