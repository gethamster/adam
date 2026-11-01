//! Reserved invocation attributes and identifiers (`internal/invocation/attributes.ts`,
//! `internal/invocation/metadata.ts`).

use std::collections::BTreeMap;

use adam_protocol::SessionAuthContext;
use sha2::{Digest, Sha256};

use crate::runtime::ExternalInvocation;

/// Workflow attribute carrying the invocation's channel-local continuation token.
pub const INVOCATION_TOKEN_ATTRIBUTE: &str = "$eve.invocation_token";
/// Workflow attribute binding the invocation to its initiating principal.
pub const INVOCATION_OWNER_ATTRIBUTE: &str = "$eve.invocation_owner";
/// Immutable owner of an ordinary session, captured from route-authenticated identity.
pub const SESSION_OWNER_ATTRIBUTE: &str = "$eve.session_owner";

fn sha256_hex(input: &str) -> String {
    hex::encode(Sha256::digest(input.as_bytes()))
}

/// Batch-scoped request id exposed to MCP clients for one durable pending-input event
/// (`invocationInputRequestId`).
pub fn invocation_input_request_id(pending_batch_id: &str, request_id: &str) -> String {
    let encoded = serde_json::to_string(&[pending_batch_id, request_id])
        .expect("a string pair always serializes");
    sha256_hex(&encoded)
}

/// Fixed-width fingerprint used to bind an invocation to its initiating principal
/// (`invocationOwnerKey`).
pub fn invocation_owner_key(auth: Option<&SessionAuthContext>) -> String {
    let principal: Vec<&str> = match auth {
        None => vec!["anonymous"],
        Some(auth) => vec![
            auth.authenticator.as_str(),
            auth.issuer.as_deref().unwrap_or(""),
            auth.principal_type.as_str(),
            auth.principal_id.as_str(),
            auth.subject.as_deref().unwrap_or(""),
        ],
    };
    // Project-scoped external-agent credentials must not read the same member's private
    // invocation in another project. Connection IDs rotate; they are not part of ownership.
    let encoded = match auth {
        Some(auth) if auth.authenticator == "external-agent" => serde_json::to_string(&(
            principal,
            auth.attributes.get("browser_tenant_id"),
            auth.attributes.get("browser_project_id"),
        )),
        Some(auth) if auth.authenticator == "studio-service" => serde_json::to_string(&(
            principal,
            auth.attributes.get("studio_organization_id"),
            auth.attributes.get("studio_conversation_id"),
            auth.attributes.get("studio_actor_id"),
        )),
        _ => serde_json::to_string(&principal),
    }
    .expect("principal and scope attributes always serialize");
    sha256_hex(&encoded)
}

/// The reserved workflow attributes for an external invocation (`buildInvocationAttributes`).
pub fn build_invocation_attributes(metadata: &ExternalInvocation) -> BTreeMap<String, String> {
    let mut attributes = BTreeMap::from([
        (
            INVOCATION_OWNER_ATTRIBUTE.to_string(),
            metadata.owner_key.clone(),
        ),
        (
            INVOCATION_TOKEN_ATTRIBUTE.to_string(),
            metadata.continuation_token.clone(),
        ),
    ]);
    if let Some(fingerprint) = &metadata.request_fingerprint {
        attributes.insert(
            super::INVOCATION_REQUEST_ATTRIBUTE.into(),
            fingerprint.clone(),
        );
    }
    attributes
}
