//! Evaluates `adam_definitions::sandbox::SandboxNetworkPolicy` against a request's target host,
//! producing an allow/deny decision plus the headers to inject when it is allowed
//! (`shared/sandbox-network-policy.ts`'s worked example: `{ allow: { "github.com": [{
//! transform: [{ headers: { authorization: "..." } }] }], "*": [] } }`).
//!
//! Domain matching is exact-hostname, with a literal `"*"` key in the allow map acting as a
//! catch-all fallback rule (matching the shape of eve's own worked example above) — this crate
//! does not additionally support `*.example.com`-style wildcard *keys*, since
//! `adam_definitions::sandbox::SandboxNetworkPolicy` doesn't document that form either.

use std::collections::BTreeMap;

use adam_definitions::sandbox::{
    DomainRule, NetworkPolicyPreset, SandboxNetworkMatcher, SandboxNetworkPolicy,
};
use hyper::HeaderMap;

/// The catch-all key an allow-list may use to match any host not otherwise listed.
pub const WILDCARD_HOST: &str = "*";

/// The outcome of evaluating a policy against one request's target host.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PolicyDecision {
    pub allowed: bool,
    /// Headers to inject into the outbound request, merged from every matching domain rule's
    /// transforms (later rules in the list win on key conflicts, mirroring how later entries in
    /// an ordered `transform` list would naturally override earlier ones).
    pub inject_headers: BTreeMap<String, String>,
}

/// Evaluates `policy` against `host` (already lower-cased/normalized by the caller — this
/// function does not itself normalize, so callers share one normalization policy with whatever
/// else reads the same host string, e.g. request logging).
pub fn evaluate(policy: &SandboxNetworkPolicy, host: &str) -> PolicyDecision {
    evaluate_request(policy, host, &HeaderMap::new())
}

/// Evaluates conditions against the immutable original headers, never prior transforms.
pub fn evaluate_request(
    policy: &SandboxNetworkPolicy,
    host: &str,
    headers: &HeaderMap,
) -> PolicyDecision {
    match policy {
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::AllowAll) => PolicyDecision {
            allowed: true,
            inject_headers: BTreeMap::new(),
        },
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::DenyAll) => PolicyDecision::default(),
        SandboxNetworkPolicy::Allow { allow } => {
            // Default deny: a host must match either its own entry or the wildcard entry.
            let mut rules: Vec<&DomainRule> = Vec::new();
            if let Some(exact) = allow.get(host) {
                rules.extend(exact);
            }
            if let Some(wildcard) = allow.get(WILDCARD_HOST) {
                rules.extend(wildcard);
            }
            if rules.is_empty() && !allow.contains_key(host) && !allow.contains_key(WILDCARD_HOST) {
                return PolicyDecision::default();
            }

            let mut inject_headers = BTreeMap::new();
            for rule in &rules {
                if !matches_headers(rule, headers) {
                    continue;
                }
                if let Some(transforms) = &rule.transform {
                    for transform in transforms {
                        inject_headers.extend(
                            transform
                                .headers
                                .iter()
                                .map(|(key, value)| (key.to_ascii_lowercase(), value.clone())),
                        );
                    }
                }
            }
            PolicyDecision {
                allowed: true,
                inject_headers,
            }
        }
    }
}

const MAX_MATCH_PATTERN_BYTES: usize = 4096;
const MAX_MATCH_VALUE_BYTES: usize = 16 * 1024;

fn matches_headers(rule: &DomainRule, headers: &HeaderMap) -> bool {
    rule.match_
        .as_ref()
        .and_then(|matching| matching.headers.as_ref())
        .is_none_or(|conditions| {
            conditions.iter().all(|condition| {
                headers.iter().any(|(key, value)| {
                    condition
                        .key
                        .as_ref()
                        .is_none_or(|matcher| matches_value(matcher, key.as_str(), true))
                        && condition.value.as_ref().is_none_or(|matcher| {
                            value
                                .to_str()
                                .is_ok_and(|value| matches_value(matcher, value, false))
                        })
                })
            })
        })
}

fn matches_value(matcher: &SandboxNetworkMatcher, value: &str, header_key: bool) -> bool {
    if value.len() > MAX_MATCH_VALUE_BYTES {
        return false;
    }
    match matcher {
        SandboxNetworkMatcher::Exact(expected) => {
            if header_key {
                value.eq_ignore_ascii_case(expected)
            } else {
                value == expected
            }
        }
        SandboxNetworkMatcher::StartsWith(prefix) => {
            if header_key {
                value
                    .get(..prefix.len())
                    .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
            } else {
                value.starts_with(prefix)
            }
        }
        SandboxNetworkMatcher::Regex(pattern) => {
            if pattern.len() > MAX_MATCH_PATTERN_BYTES {
                return false;
            }
            // A matcher can contain a credential capability. Invalid patterns are never logged.
            regex::RegexBuilder::new(pattern)
                .case_insensitive(header_key)
                .size_limit(64 * 1024)
                .dfa_size_limit(256 * 1024)
                .nest_limit(32)
                .build()
                .is_ok_and(|regex| regex.is_match(value))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap as Map;

    use adam_definitions::sandbox::HeaderTransform;

    use super::*;

    #[test]
    fn allow_all_preset_allows_any_host() {
        let decision = evaluate(&SandboxNetworkPolicy::ALLOW_ALL, "example.com");
        assert!(decision.allowed);
        assert!(decision.inject_headers.is_empty());
    }

    #[test]
    fn deny_all_preset_denies_any_host() {
        let decision = evaluate(&SandboxNetworkPolicy::DENY_ALL, "example.com");
        assert!(!decision.allowed);
    }

    #[test]
    fn unlisted_host_is_denied_by_default() {
        let mut allow = Map::new();
        allow.insert("github.com".to_string(), vec![]);
        let policy = SandboxNetworkPolicy::Allow { allow };
        assert!(!evaluate(&policy, "evil.example").allowed);
    }

    #[test]
    fn listed_host_is_allowed() {
        let mut allow = Map::new();
        allow.insert("github.com".to_string(), vec![]);
        let policy = SandboxNetworkPolicy::Allow { allow };
        assert!(evaluate(&policy, "github.com").allowed);
    }

    #[test]
    fn wildcard_entry_allows_any_host() {
        let mut allow = Map::new();
        allow.insert(WILDCARD_HOST.to_string(), vec![]);
        let policy = SandboxNetworkPolicy::Allow { allow };
        assert!(evaluate(&policy, "anything.example").allowed);
    }

    #[test]
    fn injects_headers_from_matching_transform() {
        let mut headers = Map::new();
        headers.insert("authorization".to_string(), "Basic xyz".to_string());
        let mut allow = Map::new();
        allow.insert(
            "github.com".to_string(),
            vec![DomainRule {
                match_: None,
                transform: Some(vec![HeaderTransform { headers }]),
            }],
        );
        let policy = SandboxNetworkPolicy::Allow { allow };
        let decision = evaluate(&policy, "github.com");
        assert!(decision.allowed);
        assert_eq!(
            decision.inject_headers.get("authorization"),
            Some(&"Basic xyz".to_string())
        );
    }

    #[test]
    fn does_not_inject_headers_for_an_unrelated_host() {
        let mut headers = Map::new();
        headers.insert("authorization".to_string(), "Basic xyz".to_string());
        let mut allow = Map::new();
        allow.insert(
            "github.com".to_string(),
            vec![DomainRule {
                match_: None,
                transform: Some(vec![HeaderTransform { headers }]),
            }],
        );
        allow.insert(WILDCARD_HOST.to_string(), vec![]);
        let policy = SandboxNetworkPolicy::Allow { allow };
        let decision = evaluate(&policy, "unrelated.example");
        assert!(decision.allowed);
        assert!(decision.inject_headers.is_empty());
    }
    fn conditional_policy(matcher: SandboxNetworkMatcher) -> SandboxNetworkPolicy {
        SandboxNetworkPolicy::Allow {
            allow: Map::from([(
                "github.com".into(),
                vec![DomainRule {
                    match_: Some(adam_definitions::sandbox::SandboxNetworkMatch {
                        headers: Some(vec![adam_definitions::sandbox::SandboxNetworkHeaderMatch {
                            key: Some(SandboxNetworkMatcher::Exact("AUTHORIZATION".into())),
                            value: Some(matcher),
                        }]),
                    }),
                    transform: Some(vec![HeaderTransform {
                        headers: Map::from([("Authorization".into(), "real-secret".into())]),
                    }]),
                }],
            )]),
        }
    }

    #[test]
    fn original_header_conditions_are_case_insensitive_and_never_chain_transforms() {
        let policy = conditional_policy(SandboxNetworkMatcher::Exact("Bearer capability".into()));
        for (input, injected) in [
            (None, false),
            (Some("Bearer wrong"), false),
            (Some("Bearer capability"), true),
        ] {
            let mut headers = HeaderMap::new();
            if let Some(value) = input {
                headers.insert("authorization", value.parse().unwrap());
            }
            let decision = evaluate_request(&policy, "github.com", &headers);
            assert!(decision.allowed);
            assert_eq!(
                decision.inject_headers.get("authorization").is_some(),
                injected
            );
            assert_eq!(
                headers
                    .get("authorization")
                    .map(|value| value.to_str().unwrap()),
                input
            );
        }
        let mut policy = policy;
        let SandboxNetworkPolicy::Allow { allow } = &mut policy else {
            unreachable!()
        };
        allow.get_mut("github.com").unwrap().insert(
            0,
            DomainRule {
                match_: None,
                transform: Some(vec![HeaderTransform {
                    headers: Map::from([("authorization".into(), "Bearer capability".into())]),
                }]),
            },
        );
        let result = evaluate_request(&policy, "github.com", &HeaderMap::new());
        assert_eq!(result.inject_headers["authorization"], "Bearer capability");
    }

    #[test]
    fn bounded_regex_and_prefix_matchers_do_not_expose_invalid_patterns() {
        let headers = HeaderMap::from_iter([(
            "authorization"
                .parse::<hyper::header::HeaderName>()
                .unwrap(),
            "token capability".parse().unwrap(),
        )]);
        for matcher in [
            SandboxNetworkMatcher::Regex("^(token|Bearer) capability$".into()),
            SandboxNetworkMatcher::StartsWith("token ".into()),
        ] {
            assert_eq!(
                evaluate_request(&conditional_policy(matcher), "github.com", &headers)
                    .inject_headers["authorization"],
                "real-secret"
            );
        }
        for pattern in [
            "[secret-capability".into(),
            "a".repeat(MAX_MATCH_PATTERN_BYTES + 1),
            "a{10000000}".into(),
        ] {
            assert!(
                evaluate_request(
                    &conditional_policy(SandboxNetworkMatcher::Regex(pattern)),
                    "github.com",
                    &headers
                )
                .inject_headers
                .is_empty()
            );
        }
        assert!(
            !evaluate_request(
                &conditional_policy(SandboxNetworkMatcher::Exact("token capability".into())),
                "other.example",
                &headers
            )
            .allowed
        );
    }
}
