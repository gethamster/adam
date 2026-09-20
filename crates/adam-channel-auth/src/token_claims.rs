//! JWT claim projection and matchers (`channel/auth/token-claims.ts`).

use adam_protocol::{
    AuthAttributeValue, JsonObject, JsonValue, RuntimeSessionAuthenticator,
    RuntimeSessionPrincipalType,
};

use crate::BoxError;
use crate::types::{AuthenticatedCallerPrincipal, ResolvedTokenClaimMatchers, RouteAuthAttributes};

const STANDARD_PROJECTED_CLAIM_KEYS: [&str; 7] = ["aud", "exp", "iat", "iss", "jti", "nbf", "sub"];

/// Verified JWT payload.
pub type JwtPayload = JsonObject;

/// Returns the normalized string-valued JWT claim projection used by eve's runtime auth layer.
pub fn normalize_jwt_claims(payload: &JwtPayload) -> RouteAuthAttributes {
    let mut normalized = RouteAuthAttributes::new();
    for (key, value) in payload {
        match value {
            JsonValue::String(s) => {
                normalized.insert(key.clone(), AuthAttributeValue::One(s.clone()));
            }
            JsonValue::Array(items) if items.iter().all(JsonValue::is_string) => {
                normalized.insert(
                    key.clone(),
                    AuthAttributeValue::Many(
                        items
                            .iter()
                            .filter_map(|item| item.as_str().map(str::to_string))
                            .collect(),
                    ),
                );
            }
            _ => {}
        }
    }
    normalized
}

/// Returns the non-standard string-valued JWT claim projection exposed as public session auth
/// attributes.
fn create_jwt_attribute_projection(payload: &JwtPayload) -> RouteAuthAttributes {
    normalize_jwt_claims(payload)
        .into_iter()
        .filter(|(key, _)| !STANDARD_PROJECTED_CLAIM_KEYS.contains(&key.as_str()))
        .collect()
}

/// Returns whether the verified JWT payload satisfies the authored subject and claim selectors.
pub fn are_token_claim_matchers_satisfied(
    payload: &JwtPayload,
    matchers: &ResolvedTokenClaimMatchers,
) -> bool {
    let normalized = normalize_jwt_claims(payload);
    if let Some(subjects) = &matchers.subjects {
        let Some(subject) = payload.get("sub").and_then(JsonValue::as_str) else {
            return false;
        };
        if !subjects
            .iter()
            .any(|pattern| matches_wildcard_pattern(pattern, subject))
        {
            return false;
        }
    }
    let Some(claims) = &matchers.claims else {
        return true;
    };
    claims.iter().all(
        |(claim_name, expected_values)| match normalized.get(claim_name) {
            None => false,
            Some(AuthAttributeValue::One(value)) => expected_values.contains(value),
            Some(AuthAttributeValue::Many(values)) => {
                values.iter().any(|value| expected_values.contains(value))
            }
        },
    )
}

/// Inputs for [`create_jwt_authenticated_caller_principal`].
pub struct JwtPrincipalInput<'a> {
    pub authenticator: RuntimeSessionAuthenticator,
    pub issuer_claims: &'a [&'a str],
    pub payload: &'a JwtPayload,
    pub principal_type: RuntimeSessionPrincipalType,
    pub subject_claim: Option<&'a str>,
}

/// Creates a normalized JWT-backed eve principal from a verified payload.
pub fn create_jwt_authenticated_caller_principal(
    input: JwtPrincipalInput<'_>,
) -> Result<AuthenticatedCallerPrincipal, BoxError> {
    let mut issuer_claims: Vec<&str> = input.issuer_claims.to_vec();
    issuer_claims.push("iss");
    let issuer = read_first_string_claim(input.payload, &issuer_claims);
    let subject_claim = input.subject_claim.unwrap_or("sub");
    let subject = read_first_string_claim(input.payload, &[subject_claim]);
    let (Some(issuer), Some(subject)) = (issuer, subject) else {
        return Err(format!(
            "Expected verified JWT payloads to include string iss and {subject_claim} claims."
        )
        .into());
    };
    Ok(AuthenticatedCallerPrincipal {
        attributes: create_jwt_attribute_projection(input.payload),
        authenticator: input.authenticator,
        claims: normalize_jwt_claims(input.payload),
        issuer: Some(issuer.clone()),
        principal_id: format!("{issuer}:{subject}"),
        principal_type: input.principal_type,
        subject: Some(subject),
    })
}

fn read_first_string_claim(payload: &JwtPayload, claim_names: &[&str]) -> Option<String> {
    claim_names.iter().find_map(|name| {
        payload
            .get(*name)
            .and_then(JsonValue::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    })
}

/// Returns whether the value matches one AWS IAM-style whole-string wildcard pattern where `*`
/// matches zero or more characters.
pub fn matches_wildcard_pattern(pattern: &str, value: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == value;
    }
    let segments: Vec<&str> = pattern.split('*').collect();
    let mut rest = value;
    for (index, segment) in segments.iter().enumerate() {
        let is_first = index == 0;
        let is_last = index == segments.len() - 1;
        if is_first {
            let Some(after) = rest.strip_prefix(segment) else {
                return false;
            };
            rest = after;
            if is_last {
                return rest.is_empty();
            }
            continue;
        }
        if is_last {
            return rest.ends_with(segment);
        }
        match rest.find(segment) {
            Some(position) => rest = &rest[position + segment.len()..],
            None => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn payload(value: serde_json::Value) -> JwtPayload {
        value.as_object().cloned().unwrap()
    }

    #[test]
    fn wildcard_patterns_match_whole_strings() {
        assert!(matches_wildcard_pattern("owner:a:*", "owner:a:project:x"));
        assert!(matches_wildcard_pattern("*", ""));
        assert!(matches_wildcard_pattern("a*c", "abc"));
        assert!(matches_wildcard_pattern("a*c", "ac"));
        assert!(!matches_wildcard_pattern("a*c", "abd"));
        assert!(matches_wildcard_pattern("*:x:*", "p:x:q"));
        assert!(!matches_wildcard_pattern("exact", "exactly"));
        assert!(matches_wildcard_pattern("a.b", "a.b"));
        assert!(!matches_wildcard_pattern("a.b", "axb"));
    }

    #[test]
    fn matchers_and_principals() {
        let payload = payload(json!({
            "iss": "https://issuer", "sub": "svc-1", "aud": "agent", "exp": 1, "roles": ["admin", "dev"], "team": "t1", "n": 3
        }));
        let matchers = ResolvedTokenClaimMatchers {
            claims: Some(BTreeMap::from([(
                "roles".to_string(),
                vec!["admin".to_string()],
            )])),
            subjects: Some(vec!["svc-*".into()]),
        };
        assert!(are_token_claim_matchers_satisfied(&payload, &matchers));
        let wrong = ResolvedTokenClaimMatchers {
            claims: Some(BTreeMap::from([(
                "team".to_string(),
                vec!["t2".to_string()],
            )])),
            subjects: None,
        };
        assert!(!are_token_claim_matchers_satisfied(&payload, &wrong));
        let missing = ResolvedTokenClaimMatchers {
            claims: Some(BTreeMap::from([("n".to_string(), vec!["3".to_string()])])),
            subjects: None,
        };
        assert!(!are_token_claim_matchers_satisfied(&payload, &missing));

        let principal = create_jwt_authenticated_caller_principal(JwtPrincipalInput {
            authenticator: RuntimeSessionAuthenticator::JwtHmac,
            issuer_claims: &[],
            payload: &payload,
            principal_type: RuntimeSessionPrincipalType::Service,
            subject_claim: None,
        })
        .unwrap();
        assert_eq!(principal.principal_id, "https://issuer:svc-1");
        assert!(principal.attributes.contains_key("roles"));
        assert!(!principal.attributes.contains_key("iss"));
        assert!(principal.claims.contains_key("iss"));
        assert!(!principal.claims.contains_key("n"));
    }
}
