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
    let identity: Vec<&str> = match auth {
        None => vec!["anonymous"],
        Some(auth) => vec![
            auth.authenticator.as_str(),
            auth.issuer.as_deref().unwrap_or(""),
            auth.principal_type.as_str(),
            auth.principal_id.as_str(),
            auth.subject.as_deref().unwrap_or(""),
        ],
    };
    let encoded = serde_json::to_string(&identity).expect("a string list always serializes");
    sha256_hex(&encoded)
}

/// The reserved workflow attributes for an external invocation (`buildInvocationAttributes`).
pub fn build_invocation_attributes(metadata: &ExternalInvocation) -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            INVOCATION_OWNER_ATTRIBUTE.to_string(),
            metadata.owner_key.clone(),
        ),
        (
            INVOCATION_TOKEN_ATTRIBUTE.to_string(),
            metadata.continuation_token.clone(),
        ),
    ])
}
