//! Authorization signals a tool returns to park the turn for sign-in (`harness/authorization.ts`).

use adam_protocol::{AuthorizationPrincipalIdentity, ConnectionAuthorizationChallenge, JsonValue};
use serde::{Deserialize, Serialize};

use crate::connection::ConnectionPrincipal;

/// One pending authorization attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationChallenge {
    /// Opaque identity of this exact authorization attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_id: Option<String>,
    /// Opaque resolved connection identity; omitted for tool-hosted authorization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    pub name: String,
    pub challenge: ConnectionAuthorizationChallenge,
    pub hook_url: String,
    /// Principal passed to `startAuthorization`; omitted from model-facing copies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<ConnectionPrincipal>,
    /// Verified sign-in recipient frozen when authorization is requested. Private UI consumers
    /// must deny reveal when an older persisted challenge has no binding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal_identity: Option<AuthorizationPrincipalIdentity>,
    /// Opaque resume value from the strategy's `startAuthorization`, journaled across the park.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<JsonValue>,
}

/// Returned from `execute` to suspend the turn until every challenge completes.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AuthorizationSignal {
    pub challenges: Vec<AuthorizationChallenge>,
}

impl AuthorizationSignal {
    pub fn new(challenges: Vec<AuthorizationChallenge>) -> Self {
        Self { challenges }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn legacy_challenges_decode_without_assigning_a_private_recipient() {
        let legacy = serde_json::json!({"name":"linear","challenge":{},"hookUrl":"https://callback.example"});
        let challenge: AuthorizationChallenge = serde_json::from_value(legacy).unwrap();
        assert!(challenge.principal_identity.is_none());
        assert!(
            serde_json::to_value(challenge)
                .unwrap()
                .get("principalIdentity")
                .is_none()
        );
    }
}
