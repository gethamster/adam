//! Sandbox network policy helpers (`shared/sandbox-network-policy.ts`).
//!
//! The policy type itself (`SandboxNetworkPolicy`, `NetworkPolicyPreset`, `DomainRule`,
//! `HeaderTransform`) already lives in `adam-definitions`. This module only adds the coarse
//! classification a backend uses for the postures it can apply without a proxy. eve's Docker
//! backend only distinguishes `"allow-all"` from `"deny-all"`; adam's Docker backend routes a
//! non-empty domain allow-list through `adam-sandbox-egress` instead (see
//! `adam-sandbox-docker`'s `egress` module) and only classifies the remaining policies here.

use adam_definitions::sandbox::{NetworkPolicyPreset, SandboxNetworkPolicy};

/// The coarse network posture a backend without per-domain enforcement can actually apply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoarseNetworkPolicy {
    AllowAll,
    DenyAll,
}

impl CoarseNetworkPolicy {
    /// Classifies a policy for a backend that can only tell allow-all from deny-all apart. A
    /// per-domain allow-list is treated as allow-all (the coarsest backend cannot narrow it) so
    /// callers can still log that egress control was not fully honored.
    pub fn classify(policy: &SandboxNetworkPolicy) -> Self {
        match policy {
            SandboxNetworkPolicy::Preset(NetworkPolicyPreset::DenyAll) => Self::DenyAll,
            SandboxNetworkPolicy::Preset(NetworkPolicyPreset::AllowAll) => Self::AllowAll,
            SandboxNetworkPolicy::Allow { allow } if allow.is_empty() => Self::DenyAll,
            SandboxNetworkPolicy::Allow { .. } => Self::AllowAll,
        }
    }

    /// Whether classifying `policy` had to widen a finer-grained request (a non-trivial
    /// allow-list) to `allow-all`, so the caller can warn that egress control was not fully
    /// honored.
    pub fn widened_from_allow_list(policy: &SandboxNetworkPolicy) -> bool {
        matches!(policy, SandboxNetworkPolicy::Allow { allow } if !allow.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn presets_classify_directly() {
        assert_eq!(
            CoarseNetworkPolicy::classify(&SandboxNetworkPolicy::ALLOW_ALL),
            CoarseNetworkPolicy::AllowAll
        );
        assert_eq!(
            CoarseNetworkPolicy::classify(&SandboxNetworkPolicy::DENY_ALL),
            CoarseNetworkPolicy::DenyAll
        );
    }

    #[test]
    fn empty_allow_list_is_deny_all() {
        let policy = SandboxNetworkPolicy::Allow {
            allow: BTreeMap::new(),
        };
        assert_eq!(
            CoarseNetworkPolicy::classify(&policy),
            CoarseNetworkPolicy::DenyAll
        );
        assert!(!CoarseNetworkPolicy::widened_from_allow_list(&policy));
    }

    #[test]
    fn nonempty_allow_list_widens_to_allow_all() {
        let mut allow = BTreeMap::new();
        allow.insert("github.com".to_string(), vec![]);
        let policy = SandboxNetworkPolicy::Allow { allow };
        assert_eq!(
            CoarseNetworkPolicy::classify(&policy),
            CoarseNetworkPolicy::AllowAll
        );
        assert!(CoarseNetworkPolicy::widened_from_allow_list(&policy));
    }
}
