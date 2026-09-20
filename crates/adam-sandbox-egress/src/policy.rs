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

use adam_definitions::sandbox::{DomainRule, NetworkPolicyPreset, SandboxNetworkPolicy};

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
                if let Some(transforms) = &rule.transform {
                    for transform in transforms {
                        inject_headers.extend(transform.headers.clone());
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
                transform: Some(vec![HeaderTransform { headers }]),
            }],
        );
        allow.insert(WILDCARD_HOST.to_string(), vec![]);
        let policy = SandboxNetworkPolicy::Allow { allow };
        let decision = evaluate(&policy, "unrelated.example");
        assert!(decision.allowed);
        assert!(decision.inject_headers.is_empty());
    }
}
