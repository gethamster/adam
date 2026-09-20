//! The baseline network policy of a self-modification workspace (`self-modification/network-policy.ts`).

use adam_definitions::sandbox::SandboxNetworkPolicy;

/// Deployed self-modification owns an allow-all baseline. A GitHub credential is added on top of
/// it as a header transform for the duration of one checkout, then this baseline is restored —
/// see [`crate::git::with_brokered_github_credential`].
pub const SELF_MODIFICATION_BASELINE_NETWORK_POLICY: SandboxNetworkPolicy =
    SandboxNetworkPolicy::ALLOW_ALL;
