//! Stable, principal-scoped submission identities. Raw client keys are never persisted.

use adam_protocol::{JsonObject, SessionAuthContext, UserContent};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::invocation_owner_key;
use crate::runtime::ExternalInvocation;

/// The immutable request digest stored alongside the invocation's owner and token.
pub const INVOCATION_REQUEST_ATTRIBUTE: &str = "$eve.invocation_request";

/// A rejected durable submission. The MCP adapter maps these to structured tool errors.
#[derive(Debug, thiserror::Error)]
pub enum InvocationStartError {
    #[error("idempotencyKey must contain 1 to 128 ASCII letters, digits, '.', '_', ':' or '-'.")]
    InvalidKey,
    #[error("idempotencyKey requires an authenticated principal.")]
    AuthenticationRequired,
    #[error(
        "This idempotencyKey was already used with different arguments. Reuse the original arguments to recover the invocation."
    )]
    Conflict,
    #[error(
        "This idempotencyKey belongs to an expired invocation. Start a new task with a new key only when intended."
    )]
    Expired,
}

pub fn validate_idempotency_key(key: &str) -> Result<(), InvocationStartError> {
    if key.is_empty()
        || key.len() > 128
        || !key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
    {
        return Err(InvocationStartError::InvalidKey);
    }
    Ok(())
}

/// Produces a new random token for old callers, or a stable owner-scoped token and canonical
/// request fingerprint for keyed callers. Do not include credentials or mutable auth claims in
/// the fingerprint: refreshed credentials must still recover the original submission.
pub fn prepare_invocation_metadata(
    auth: Option<&SessionAuthContext>,
    message: &UserContent,
    output_schema: Option<&JsonObject>,
    idempotency_key: Option<&str>,
) -> Result<ExternalInvocation, InvocationStartError> {
    let owner_key = invocation_owner_key(auth);
    let Some(key) = idempotency_key else {
        return Ok(ExternalInvocation {
            owner_key,
            continuation_token: format!("invocation:{}", uuid::Uuid::new_v4()),
            request_fingerprint: None,
        });
    };
    validate_idempotency_key(key)?;
    if !auth.is_some_and(|auth| auth.principal_type != "anonymous" && !auth.principal_id.is_empty())
    {
        return Err(InvocationStartError::AuthenticationRequired);
    }
    let identity = json!(["invocation-start-v1", owner_key, key]).to_string();
    let mut request = json!({"message": message, "outputSchema": output_schema});
    request.sort_all_objects();
    Ok(ExternalInvocation {
        owner_key,
        continuation_token: format!("invocation:key:{}", digest(&identity)),
        request_fingerprint: Some(digest(&request.to_string())),
    })
}

/// The physical channel namespace is part of the durable identity. The store's unique run id
/// insertion arbitrates concurrent attempts, even across processes and restarts.
pub fn idempotent_invocation_run_id(namespaced_token: &str) -> String {
    format!("wrun_{}", digest(namespaced_token))
}

fn digest(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auth() -> SessionAuthContext {
        SessionAuthContext {
            authenticator: "oidc".into(),
            principal_id: "alice".into(),
            principal_type: "user".into(),
            issuer: None,
            subject: None,
            attributes: Default::default(),
        }
    }

    #[test]
    fn keyed_requests_require_identity_but_old_anonymous_callers_still_work() {
        let message = UserContent::text("build");
        assert!(matches!(
            prepare_invocation_metadata(None, &message, None, Some("key")),
            Err(InvocationStartError::AuthenticationRequired)
        ));
        let a = prepare_invocation_metadata(None, &message, None, None).unwrap();
        let b = prepare_invocation_metadata(None, &message, None, None).unwrap();
        assert_ne!(a.continuation_token, b.continuation_token);
        assert!(a.request_fingerprint.is_none());
    }

    #[test]
    fn canonical_request_fingerprint_ignores_object_order_but_tracks_schema_and_message() {
        let a = serde_json::from_str::<JsonObject>(
            r#"{"type":"object","properties":{"a":{"type":"string"},"b":{"type":"number"}}}"#,
        )
        .unwrap();
        let b = serde_json::from_str::<JsonObject>(
            r#"{"properties":{"b":{"type":"number"},"a":{"type":"string"}},"type":"object"}"#,
        )
        .unwrap();
        let first = prepare_invocation_metadata(
            Some(&auth()),
            &UserContent::text("build"),
            Some(&a),
            Some("key"),
        )
        .unwrap();
        let reordered = prepare_invocation_metadata(
            Some(&auth()),
            &UserContent::text("build"),
            Some(&b),
            Some("key"),
        )
        .unwrap();
        let changed = prepare_invocation_metadata(
            Some(&auth()),
            &UserContent::text("other"),
            Some(&b),
            Some("key"),
        )
        .unwrap();
        let no_schema = prepare_invocation_metadata(
            Some(&auth()),
            &UserContent::text("build"),
            None,
            Some("key"),
        )
        .unwrap();
        assert_eq!(first, reordered);
        assert_eq!(first.continuation_token, changed.continuation_token);
        assert_ne!(first.request_fingerprint, changed.request_fingerprint);
        assert_ne!(first.request_fingerprint, no_schema.request_fingerprint);
        assert!(!first.continuation_token.ends_with("key"));
    }
}
