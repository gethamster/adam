//! Forwarded principal gate (`channel/forwarded-principal.ts`).

use std::sync::Arc;

use adam_protocol::{
    AuthAttributeValue, AuthAttributes, JsonObject, JsonValue, SessionAuthContext,
};
use http::StatusCode;

use crate::BoxError;
use crate::BoxFuture;
use crate::http::{ChannelResponse, json_error, json_error_with_id};

/// Attribute key the receiving deployment stamps onto accepted forwarded principal contexts.
/// Holds the verified transport forwarder's `principalId`, always overwriting any
/// sender-supplied value. On multi-hop chains the attribute names the most recent hop only.
pub const FORWARDED_BY_ATTRIBUTE: &str = "eve:forwarded-by";

/// Wire shape of the session-request `forwardedPrincipal` body field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardedPrincipal {
    pub current: SessionAuthContext,
    pub initiator: Option<SessionAuthContext>,
}

/// What a forwarder asks the receiving deployment to adopt, passed to [`TrustedForwarders`] next
/// to the verified forwarder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardedAssertion {
    /// The session principals the forwarder asserts, present when it forwards a principal and
    /// absent when only remote parent lineage is being trusted. Both contexts are already
    /// stamped with [`FORWARDED_BY_ATTRIBUTE`], and `initiator` is `current` when the sender
    /// omitted it.
    pub principal: Option<ForwardedAssertionPrincipal>,
}

/// The stamped session principals a forwarder asserts (see [`ForwardedAssertion::principal`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardedAssertionPrincipal {
    pub current: SessionAuthContext,
    pub initiator: SessionAuthContext,
}

/// Authorizes a transport-authenticated forwarder to supply eve delegation context. Receives the
/// *verified* route-auth principal (who is asserting) and the principals it asserts, so a
/// receiver can limit each forwarder to the identities it may speak for.
pub type TrustedForwarders = Arc<
    dyn Fn(&SessionAuthContext, &ForwardedAssertion) -> BoxFuture<'static, Result<bool, BoxError>>
        + Send
        + Sync,
>;

/// Builds a [`TrustedForwarders`] from an async predicate.
pub fn trusted_forwarders<F, Fut>(f: F) -> TrustedForwarders
where
    F: Fn(SessionAuthContext, ForwardedAssertion) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<bool, BoxError>> + Send + 'static,
{
    Arc::new(move |forwarder, assertion| Box::pin(f(forwarder.clone(), assertion.clone())))
}

/// Result of parsing the `forwardedPrincipal` body field.
#[derive(Debug)]
pub enum ForwardedPrincipalParseResult {
    Ok(ForwardedPrincipal),
    Err { message: String },
}

/// A session route's effective principals after the forwarded principal gate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolvedForwardedPrincipal {
    NotForwarded {
        auth: SessionAuthContext,
    },
    Accepted {
        auth: SessionAuthContext,
        initiator_auth: SessionAuthContext,
    },
}

impl ResolvedForwardedPrincipal {
    pub fn accepted(&self) -> bool {
        matches!(self, ResolvedForwardedPrincipal::Accepted { .. })
    }
    pub fn auth(&self) -> &SessionAuthContext {
        match self {
            ResolvedForwardedPrincipal::NotForwarded { auth }
            | ResolvedForwardedPrincipal::Accepted { auth, .. } => auth,
        }
    }
    /// The initiator: the forwarded initiator when accepted, otherwise `None`.
    pub fn initiator_auth(&self) -> Option<&SessionAuthContext> {
        match self {
            ResolvedForwardedPrincipal::NotForwarded { .. } => None,
            ResolvedForwardedPrincipal::Accepted { initiator_auth, .. } => Some(initiator_auth),
        }
    }
}

/// Inputs for [`resolve_forwarded_principal`].
pub struct ResolveForwardedPrincipalInput<'a> {
    pub trusted_forwarders: Option<&'a TrustedForwarders>,
    pub forwarder: &'a SessionAuthContext,
    pub payload: &'a JsonObject,
}

/// Gates the `forwardedPrincipal` body field and resolves the effective session principals.
/// Returns the failure response on rejection: 403 when the channel accepts no forwarded
/// principal or the predicate refuses the forwarder or what it asserts, 400 on a malformed
/// payload, 500 when the authored predicate fails. Accepted contexts are stamped with
/// [`FORWARDED_BY_ATTRIBUTE`] before the predicate runs, so it can restrict which identity types
/// a trusted forwarder may speak for and a custom `onMessage` always sees the transport forwarder
/// on the replaced principal.
pub async fn resolve_forwarded_principal(
    input: ResolveForwardedPrincipalInput<'_>,
) -> Result<ResolvedForwardedPrincipal, ChannelResponse> {
    let Some(value) = input.payload.get("forwardedPrincipal") else {
        return Ok(ResolvedForwardedPrincipal::NotForwarded {
            auth: input.forwarder.clone(),
        });
    };
    let Some(trusted) = input.trusted_forwarders else {
        return Err(json_error(
            StatusCode::FORBIDDEN,
            "This deployment does not accept a forwarded principal.",
        ));
    };
    let parsed = match parse_forwarded_principal(value) {
        ForwardedPrincipalParseResult::Ok(parsed) => parsed,
        ForwardedPrincipalParseResult::Err { message } => {
            return Err(json_error(StatusCode::BAD_REQUEST, message));
        }
    };
    let current = stamp_forwarded_by(&parsed.current, &input.forwarder.principal_id);
    let initiator = match &parsed.initiator {
        None => current.clone(),
        Some(initiator) => stamp_forwarded_by(initiator, &input.forwarder.principal_id),
    };
    let assertion = ForwardedAssertion {
        principal: Some(ForwardedAssertionPrincipal {
            current: current.clone(),
            initiator: initiator.clone(),
        }),
    };
    let accepted = match trusted(input.forwarder, &assertion).await {
        Ok(accepted) => accepted,
        Err(error) => {
            let error_id = uuid::Uuid::new_v4().to_string();
            tracing::error!(
                error_id,
                forwarder = %input.forwarder.principal_id,
                error = %error,
                "trustedForwarders handler failed"
            );
            return Err(json_error_with_id(
                StatusCode::INTERNAL_SERVER_ERROR,
                "trustedForwarders handler failed.",
                error_id,
            ));
        }
    };
    if !accepted {
        return Err(json_error(
            StatusCode::FORBIDDEN,
            "Caller is not authorized to assert a forwarded principal.",
        ));
    }
    Ok(ResolvedForwardedPrincipal::Accepted {
        auth: current,
        initiator_auth: initiator,
    })
}

/// Parses the `forwardedPrincipal` body field against the strict wire schema: strict keys,
/// formatted error strings, no exceptions.
pub fn parse_forwarded_principal(value: &JsonValue) -> ForwardedPrincipalParseResult {
    let mut issues: Vec<String> = Vec::new();
    let Some(object) = value.as_object() else {
        return ForwardedPrincipalParseResult::Err {
            message: format!(
                "Invalid forwardedPrincipal metadata: forwardedPrincipal: {}",
                expected_message("object", value)
            ),
        };
    };
    for key in object.keys() {
        if key != "current" && key != "initiator" {
            issues.push(format!("forwardedPrincipal: Unrecognized key: \"{key}\""));
        }
    }
    let current = match object.get("current") {
        Some(current) => parse_context(current, "forwardedPrincipal.current", &mut issues),
        None => {
            issues.push(
                "forwardedPrincipal.current: Invalid input: expected object, received undefined"
                    .into(),
            );
            None
        }
    };
    let initiator = object.get("initiator").and_then(|initiator| {
        parse_context(initiator, "forwardedPrincipal.initiator", &mut issues)
    });
    if !issues.is_empty() {
        return ForwardedPrincipalParseResult::Err {
            message: format!("Invalid forwardedPrincipal metadata: {}", issues.join("; ")),
        };
    }
    let Some(current) = current else {
        return ForwardedPrincipalParseResult::Err {
            message:
                "Invalid forwardedPrincipal metadata: forwardedPrincipal.current: Invalid input"
                    .into(),
        };
    };
    ForwardedPrincipalParseResult::Ok(ForwardedPrincipal { current, initiator })
}

fn expected_message(expected: &str, value: &JsonValue) -> String {
    format!(
        "Invalid input: expected {expected}, received {}",
        json_type_name(value)
    )
}

pub(crate) fn json_type_name(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

/// Validates one `SessionAuthContext` object strictly: known keys only, non-empty strings,
/// attributes of strings or string arrays. `authenticator` / `principalType` values stay open
/// because forwarded principals originate from arbitrary channel auth on the sending deployment.
fn parse_context(
    value: &JsonValue,
    path: &str,
    issues: &mut Vec<String>,
) -> Option<SessionAuthContext> {
    let Some(object) = value.as_object() else {
        issues.push(format!("{path}: {}", expected_message("object", value)));
        return None;
    };
    const KNOWN: [&str; 6] = [
        "attributes",
        "authenticator",
        "issuer",
        "principalId",
        "principalType",
        "subject",
    ];
    let mut ok = true;
    for key in object.keys() {
        if !KNOWN.contains(&key.as_str()) {
            issues.push(format!("{path}: Unrecognized key: \"{key}\""));
            ok = false;
        }
    }
    let mut attributes: AuthAttributes = AuthAttributes::new();
    match object.get("attributes") {
        Some(JsonValue::Object(entries)) => {
            for (key, entry) in entries {
                match entry {
                    JsonValue::String(s) => {
                        attributes.insert(key.clone(), AuthAttributeValue::One(s.clone()));
                    }
                    JsonValue::Array(items) if items.iter().all(JsonValue::is_string) => {
                        attributes.insert(
                            key.clone(),
                            AuthAttributeValue::Many(
                                items
                                    .iter()
                                    .filter_map(|item| item.as_str().map(str::to_string))
                                    .collect(),
                            ),
                        );
                    }
                    other => {
                        issues.push(format!(
                            "{path}.attributes.{key}: Invalid input: expected string or array of strings, received {}",
                            json_type_name(other)
                        ));
                        ok = false;
                    }
                }
            }
        }
        Some(other) => {
            issues.push(format!(
                "{path}.attributes: {}",
                expected_message("record", other)
            ));
            ok = false;
        }
        None => {
            issues.push(format!(
                "{path}.attributes: Invalid input: expected record, received undefined"
            ));
            ok = false;
        }
    }
    let mut required = |key: &str| -> Option<String> {
        match object.get(key) {
            Some(JsonValue::String(s)) if !s.is_empty() => Some(s.clone()),
            Some(JsonValue::String(_)) => {
                issues.push(format!(
                    "{path}.{key}: Too small: expected string to have >=1 characters"
                ));
                ok = false;
                None
            }
            Some(other) => {
                issues.push(format!(
                    "{path}.{key}: {}",
                    expected_message("string", other)
                ));
                ok = false;
                None
            }
            None => {
                issues.push(format!(
                    "{path}.{key}: Invalid input: expected string, received undefined"
                ));
                ok = false;
                None
            }
        }
    };
    let authenticator = required("authenticator");
    let principal_id = required("principalId");
    let principal_type = required("principalType");
    let mut optional = |key: &str| -> Option<String> {
        match object.get(key) {
            None => None,
            Some(JsonValue::String(s)) if !s.is_empty() => Some(s.clone()),
            Some(JsonValue::String(_)) => {
                issues.push(format!(
                    "{path}.{key}: Too small: expected string to have >=1 characters"
                ));
                ok = false;
                None
            }
            Some(other) => {
                issues.push(format!(
                    "{path}.{key}: {}",
                    expected_message("string", other)
                ));
                ok = false;
                None
            }
        }
    };
    let issuer = optional("issuer");
    let subject = optional("subject");
    if !ok {
        return None;
    }
    Some(SessionAuthContext {
        attributes,
        authenticator: authenticator?,
        issuer,
        principal_id: principal_id?,
        principal_type: principal_type?,
        subject,
    })
}

/// Returns a copy of `context` with [`FORWARDED_BY_ATTRIBUTE`] set to the verified transport
/// forwarder's `principalId`, overwriting any sender-supplied value.
pub fn stamp_forwarded_by(context: &SessionAuthContext, forwarded_by: &str) -> SessionAuthContext {
    let mut stamped = context.clone();
    stamped.attributes.insert(
        FORWARDED_BY_ATTRIBUTE.to_string(),
        AuthAttributeValue::One(forwarded_by.to_string()),
    );
    stamped
}

#[cfg(test)]
mod tests {
    use super::*;

    fn forwarder() -> SessionAuthContext {
        SessionAuthContext {
            attributes: AuthAttributes::new(),
            authenticator: "jwt-hmac".into(),
            issuer: None,
            principal_id: "svc".into(),
            principal_type: "service".into(),
            subject: None,
        }
    }

    fn body(value: JsonValue) -> JsonObject {
        let mut object = JsonObject::new();
        object.insert("forwardedPrincipal".into(), value);
        object
    }

    #[tokio::test]
    async fn passes_through_without_an_assertion() {
        let payload = JsonObject::new();
        let resolved = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: None,
            forwarder: &forwarder(),
            payload: &payload,
        })
        .await
        .unwrap();
        assert!(!resolved.accepted());
    }

    #[tokio::test]
    async fn rejects_when_no_forwarders_are_trusted() {
        let payload = body(serde_json::json!({ "current": {} }));
        let response = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: None,
            forwarder: &forwarder(),
            payload: &payload,
        })
        .await
        .unwrap_err();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    /// A predicate can restrict which identity types a trusted forwarder may speak for by
    /// inspecting `assertion.principal`, and sees it already stamped with
    /// [`FORWARDED_BY_ATTRIBUTE`] (eve's `channel/forwarded-principal.ts` calls
    /// `trustedForwarders` with the assertion stamped, not the raw parsed body).
    #[tokio::test]
    async fn predicate_sees_the_stamped_assertion_and_may_restrict_asserted_identity_types() {
        let trusted = trusted_forwarders(|f, assertion| async move {
            let principal = assertion.principal.expect("a principal assertion");
            Ok(f.principal_id == "svc"
                && principal.current.authenticator == "slack-webhook"
                && principal.current.attributes.get(FORWARDED_BY_ATTRIBUTE)
                    == Some(&AuthAttributeValue::One("svc".into())))
        });
        let payload = body(serde_json::json!({
            "current": { "attributes": {}, "authenticator": "slack-webhook", "principalId": "U1", "principalType": "user" }
        }));
        let resolved = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: Some(&trusted),
            forwarder: &forwarder(),
            payload: &payload,
        })
        .await
        .unwrap();
        assert!(resolved.accepted());

        // The same predicate refuses an asserted identity type it may not speak for.
        let payload = body(serde_json::json!({
            "current": { "attributes": {}, "authenticator": "app", "principalId": "app", "principalType": "service" }
        }));
        let response = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: Some(&trusted),
            forwarder: &forwarder(),
            payload: &payload,
        })
        .await
        .unwrap_err();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn accepts_and_stamps_forwarded_by() {
        let trusted =
            trusted_forwarders(|f, _assertion| async move { Ok(f.principal_id == "svc") });
        let payload = body(serde_json::json!({
            "current": { "attributes": { "eve:forwarded-by": "spoofed", "team": ["a"] }, "authenticator": "slack-webhook", "principalId": "U1", "principalType": "user" }
        }));
        let resolved = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: Some(&trusted),
            forwarder: &forwarder(),
            payload: &payload,
        })
        .await
        .unwrap();
        let ResolvedForwardedPrincipal::Accepted {
            auth,
            initiator_auth,
        } = resolved
        else {
            panic!("accepted");
        };
        assert_eq!(
            auth.attributes.get(FORWARDED_BY_ATTRIBUTE),
            Some(&AuthAttributeValue::One("svc".into()))
        );
        assert_eq!(initiator_auth, auth);
    }

    #[tokio::test]
    async fn malformed_payloads_are_400_and_refusals_403() {
        let trusted = trusted_forwarders(|_, _| async { Ok(false) });
        let payload = body(serde_json::json!({ "current": { "authenticator": "x" }, "extra": 1 }));
        let response = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: Some(&trusted),
            forwarder: &forwarder(),
            payload: &payload,
        })
        .await
        .unwrap_err();
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        let message = response.body_json::<JsonValue>().unwrap()["error"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(message.starts_with("Invalid forwardedPrincipal metadata: "));
        assert!(message.contains("forwardedPrincipal: Unrecognized key: \"extra\""));
        assert!(message.contains("forwardedPrincipal.current.principalId"));

        let payload = body(serde_json::json!({
            "current": { "attributes": {}, "authenticator": "x", "principalId": "p", "principalType": "user" }
        }));
        let response = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: Some(&trusted),
            forwarder: &forwarder(),
            payload: &payload,
        })
        .await
        .unwrap_err();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    // Ported 1:1 from eve `channel/forwarded-principal.test.ts`.

    fn slack_user_json() -> JsonValue {
        serde_json::json!({
            "attributes": { "user_id": "U123" },
            "authenticator": "slack-webhook",
            "issuer": "slack",
            "principalId": "slack:U123",
            "principalType": "user",
            "subject": "U123",
        })
    }

    fn slack_user() -> SessionAuthContext {
        serde_json::from_value(slack_user_json()).unwrap()
    }

    fn with(mut value: JsonValue, key: &str, field: JsonValue) -> JsonValue {
        value[key] = field;
        value
    }

    fn parse(value: JsonValue) -> Result<ForwardedPrincipal, String> {
        match parse_forwarded_principal(&value) {
            ForwardedPrincipalParseResult::Ok(principal) => Ok(principal),
            ForwardedPrincipalParseResult::Err { message } => Err(message),
        }
    }

    #[test]
    fn accepts_a_current_only_payload() {
        assert_eq!(
            parse(serde_json::json!({ "current": slack_user_json() })),
            Ok(ForwardedPrincipal {
                current: slack_user(),
                initiator: None,
            })
        );
    }

    #[test]
    fn accepts_a_payload_with_a_distinct_initiator() {
        let initiator = with(
            with(slack_user_json(), "principalId", "slack:U999".into()),
            "subject",
            "U999".into(),
        );
        assert_eq!(
            parse(serde_json::json!({ "current": slack_user_json(), "initiator": initiator })),
            Ok(ForwardedPrincipal {
                current: slack_user(),
                initiator: Some(serde_json::from_value(initiator).unwrap()),
            })
        );
    }

    #[test]
    fn keeps_authenticator_and_principal_type_open_for_channel_produced_contexts() {
        assert!(
            parse(serde_json::json!({
                "current": {
                    "attributes": {},
                    "authenticator": "twilio-webhook",
                    "principalId": "whatsapp:+15550001111",
                    "principalType": "anonymous",
                }
            }))
            .is_ok()
        );
    }

    #[test]
    fn accepts_string_array_attribute_values() {
        let principal = parse(serde_json::json!({
            "current": with(slack_user_json(), "attributes", serde_json::json!({ "groups": ["eng", "ops"], "team": "T1" })),
        }))
        .unwrap();
        let mut expected = AuthAttributes::new();
        expected.insert(
            "groups".into(),
            AuthAttributeValue::Many(vec!["eng".into(), "ops".into()]),
        );
        expected.insert("team".into(), AuthAttributeValue::One("T1".into()));
        assert_eq!(principal.current.attributes, expected);
    }

    #[test]
    fn omits_absent_optional_fields_instead_of_writing_undefined() {
        let principal = parse(serde_json::json!({
            "current": {
                "attributes": {},
                "authenticator": "jwt-hmac",
                "principalId": "user-1",
                "principalType": "user",
            }
        }))
        .unwrap();
        assert_eq!(principal.current.issuer, None);
        assert_eq!(principal.current.subject, None);
        let serialized = serde_json::to_value(&principal.current).unwrap();
        assert!(serialized.get("issuer").is_none());
        assert!(serialized.get("subject").is_none());
    }

    #[test]
    fn rejects_s_payload() {
        for value in [
            serde_json::json!("forwarded"),
            JsonValue::Null,
            serde_json::json!([slack_user_json()]),
        ] {
            assert!(parse(value).is_err());
        }
    }

    #[test]
    fn rejects_a_payload_without_current() {
        let message = parse(serde_json::json!({ "initiator": slack_user_json() })).unwrap_err();
        assert!(message.contains("forwardedPrincipal.current"), "{message}");
    }

    #[test]
    fn rejects_unknown_keys_at_the_top_level() {
        let message = parse(serde_json::json!({ "current": slack_user_json(), "token": "secret" }))
            .unwrap_err();
        assert!(
            message.contains("Invalid forwardedPrincipal metadata"),
            "{message}"
        );
    }

    #[test]
    fn rejects_unknown_keys_inside_a_context() {
        let message = parse(serde_json::json!({
            "current": with(slack_user_json(), "credential", "secret".into()),
        }))
        .unwrap_err();
        assert!(message.contains("forwardedPrincipal.current"), "{message}");
    }

    #[test]
    fn rejects_an_empty_principal_id() {
        let message = parse(serde_json::json!({
            "current": with(slack_user_json(), "principalId", "".into()),
        }))
        .unwrap_err();
        assert!(
            message.contains("forwardedPrincipal.current.principalId"),
            "{message}"
        );
    }

    #[test]
    fn rejects_non_string_attribute_values() {
        assert!(
            parse(serde_json::json!({
                "current": with(slack_user_json(), "attributes", serde_json::json!({ "count": 3 })),
            }))
            .is_err()
        );
    }

    #[test]
    fn records_the_transport_caller_as_an_attribute() {
        let stamped = stamp_forwarded_by(&slack_user(), "router-app");
        assert_eq!(
            stamped.attributes.get(FORWARDED_BY_ATTRIBUTE),
            Some(&AuthAttributeValue::One("router-app".into()))
        );
        assert_eq!(
            stamped.attributes.get("user_id"),
            Some(&AuthAttributeValue::One("U123".into()))
        );
        assert_eq!(stamped.principal_id, "slack:U123");
    }

    #[test]
    fn overwrites_a_sender_supplied_forwarded_by_value() {
        let mut forged = slack_user();
        forged.attributes = AuthAttributes::from([(
            FORWARDED_BY_ATTRIBUTE.to_string(),
            AuthAttributeValue::One("someone-else".into()),
        )]);
        let stamped = stamp_forwarded_by(&forged, "router-app");
        assert_eq!(
            stamped.attributes.get(FORWARDED_BY_ATTRIBUTE),
            Some(&AuthAttributeValue::One("router-app".into()))
        );
    }

    #[test]
    fn does_not_mutate_the_input_context() {
        let original = slack_user();
        let _ = stamp_forwarded_by(&original, "router-app");
        assert!(!original.attributes.contains_key(FORWARDED_BY_ATTRIBUTE));
    }
}
