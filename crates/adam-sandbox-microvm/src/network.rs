//! Host-side network policy for microVM sessions: tap-device creation/teardown and the coarse
//! allow-all/deny-all bridge attachment (decision 10; the same two-bridge split
//! `adam-sandbox-docker`'s `network.rs` uses for its two Docker networks, adapted to tap devices
//! attached to Linux bridges instead of container network endpoints).
//!
//! Enforcement lives entirely on the host: a compromised or misbehaving guest cannot widen its
//! own network access, since the tap device's bridge membership is the only thing that decides
//! whether its traffic reaches anywhere (there is deliberately no `SetNetworkPolicy` guest-agent
//! request — see `crate::guest_agent::protocol`'s doc comment).

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxNetworkPolicy;
use adam_sandbox::network_policy::CoarseNetworkPolicy;
use sha2::{Digest, Sha256};

use crate::config::MicrovmNetworkConfig;

/// Runs (or fakes, in tests) the host `ip` commands that create/attach/detach/delete a tap
/// device. Real tap manipulation needs Linux + `CAP_NET_ADMIN`, which is exactly the condition
/// `registration::is_microvm_available` already gates `MicrovmBackend::create`/`prewarm` on, so
/// production always uses [`HostIpCommandRunner`]; tests use a recording fake.
pub trait TapCommandRunner: Send + Sync {
    /// Whether a link named `tap` already exists (`ip link show <tap>`'s exit status).
    fn exists(&self, tap: &str) -> bool;
    fn run(&self, argv: &[String]) -> Result<(), BoxError>;
}

/// Shells out to `ip` (iproute2), already present on any Linux host capable of running
/// Firecracker.
pub struct HostIpCommandRunner;

impl TapCommandRunner for HostIpCommandRunner {
    fn exists(&self, tap: &str) -> bool {
        std::process::Command::new("ip")
            .args(["link", "show", tap])
            .output()
            .is_ok_and(|output| output.status.success())
    }

    fn run(&self, argv: &[String]) -> Result<(), BoxError> {
        let output = std::process::Command::new("ip").args(argv).output()?;
        if !output.status.success() {
            return Err(format!(
                "`ip {}` failed: {}",
                argv.join(" "),
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }
}

/// Derives a stable, `IFNAMSIZ`-safe (Linux's 15-byte interface name limit) tap device name for a
/// session: `<prefix><first 8 hex chars of sha256(session_key)>`. Hashed rather than sanitized-
/// and-truncated (as `adam-sandbox-docker`'s container names are) so two session keys that only
/// differ after the truncation point don't collide.
pub fn tap_name(prefix: &str, session_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(session_key.as_bytes());
    let digest = hasher.finalize();
    let suffix = hex::encode(&digest[..4]);
    let mut name = format!("{prefix}{suffix}");
    name.truncate(15);
    name
}

fn create_argv(tap: &str) -> Vec<String> {
    vec![
        "tuntap".into(),
        "add".into(),
        "dev".into(),
        tap.into(),
        "mode".into(),
        "tap".into(),
    ]
}

fn up_argv(tap: &str) -> Vec<String> {
    vec!["link".into(), "set".into(), tap.into(), "up".into()]
}

fn attach_argv(tap: &str, bridge: &str) -> Vec<String> {
    vec![
        "link".into(),
        "set".into(),
        tap.into(),
        "master".into(),
        bridge.into(),
    ]
}

fn detach_argv(tap: &str) -> Vec<String> {
    vec!["link".into(), "set".into(), tap.into(), "nomaster".into()]
}

fn delete_argv(tap: &str) -> Vec<String> {
    vec!["link".into(), "delete".into(), tap.into()]
}

/// Creates `tap` (if it doesn't already exist) and brings it up, but attaches it to neither
/// bridge yet — the initial [`apply_network_policy`] call (from `MicrovmBackend::create`) decides
/// that, the same way `adam-sandbox-docker` picks the container's initial Docker network from the
/// requested policy before the container starts.
pub fn ensure_tap(runner: &dyn TapCommandRunner, tap: &str) -> Result<(), BoxError> {
    if !runner.exists(tap) {
        runner.run(&create_argv(tap))?;
    }
    runner.run(&up_argv(tap))
}

/// Detaches `tap` from whichever bridge it is on (a no-op if none) and attaches it to the bridge
/// matching `policy`'s coarse classification.
pub fn apply_network_policy(
    runner: &dyn TapCommandRunner,
    net: &MicrovmNetworkConfig,
    tap: &str,
    policy: &SandboxNetworkPolicy,
) -> Result<(), BoxError> {
    policy.ensure_conditional_header_support(false)?;
    let bridge = match CoarseNetworkPolicy::classify(policy) {
        CoarseNetworkPolicy::AllowAll => &net.allow_bridge,
        CoarseNetworkPolicy::DenyAll => &net.deny_bridge,
    };
    // Detaching an already-unattached tap is not an error in practice (`ip` just reports it's
    // not a bridge member); tolerate failure here so the very first attach on a fresh tap doesn't
    // need a special case.
    let _ = runner.run(&detach_argv(tap));
    runner.run(&attach_argv(tap, bridge))
}

/// Removes `tap` entirely (`MicrovmBackend`'s `delete`/`shutdown`). Firecracker does not delete
/// the host-side tap device itself on exit, so the backend must.
pub fn delete_tap(runner: &dyn TapCommandRunner, tap: &str) -> Result<(), BoxError> {
    if runner.exists(tap) {
        runner.run(&delete_argv(tap))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;

    use super::*;

    #[derive(Default)]
    struct RecordingRunner {
        existing: Mutex<Vec<String>>,
        calls: Mutex<Vec<Vec<String>>>,
    }

    impl TapCommandRunner for RecordingRunner {
        fn exists(&self, tap: &str) -> bool {
            self.existing.lock().iter().any(|t| t == tap)
        }
        fn run(&self, argv: &[String]) -> Result<(), BoxError> {
            self.calls.lock().push(argv.to_vec());
            Ok(())
        }
    }

    #[test]
    fn tap_name_is_stable_and_within_ifnamsiz() {
        let a = tap_name("adam-mvm-", "session-one");
        let b = tap_name("adam-mvm-", "session-one");
        let c = tap_name("adam-mvm-", "session-two");
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(a.len() <= 15, "{a} exceeds IFNAMSIZ");
        assert!(a.starts_with("adam-mvm-"));
    }

    #[test]
    fn ensure_tap_creates_only_when_missing() {
        let runner = RecordingRunner::default();
        ensure_tap(&runner, "adam-mvm-abcd1234").unwrap();
        let calls = runner.calls.lock().clone();
        assert_eq!(calls.len(), 2); // create + up
        assert_eq!(calls[0][0], "tuntap");
        assert_eq!(calls[1], vec!["link", "set", "adam-mvm-abcd1234", "up"]);

        runner.existing.lock().push("adam-mvm-abcd1234".to_string());
        runner.calls.lock().clear();
        ensure_tap(&runner, "adam-mvm-abcd1234").unwrap();
        let calls = runner.calls.lock().clone();
        assert_eq!(calls.len(), 1); // only "up", create skipped
    }

    #[test]
    fn apply_network_policy_selects_the_bridge_for_the_policy() {
        let runner = RecordingRunner::default();
        let net = MicrovmNetworkConfig::default();
        apply_network_policy(&runner, &net, "tap0", &SandboxNetworkPolicy::ALLOW_ALL).unwrap();
        let calls = runner.calls.lock().clone();
        assert_eq!(
            calls[1],
            vec!["link", "set", "tap0", "master", &net.allow_bridge]
        );

        runner.calls.lock().clear();
        apply_network_policy(&runner, &net, "tap0", &SandboxNetworkPolicy::DENY_ALL).unwrap();
        let calls = runner.calls.lock().clone();
        assert_eq!(
            calls[1],
            vec!["link", "set", "tap0", "master", &net.deny_bridge]
        );
    }

    #[test]
    fn delete_tap_skips_the_delete_call_when_absent() {
        let runner = RecordingRunner::default();
        delete_tap(&runner, "tap0").unwrap();
        assert!(runner.calls.lock().is_empty());

        runner.existing.lock().push("tap0".to_string());
        delete_tap(&runner, "tap0").unwrap();
        assert_eq!(
            runner.calls.lock().clone(),
            vec![vec![
                "link".to_string(),
                "delete".to_string(),
                "tap0".to_string()
            ]]
        );
    }
    #[test]
    fn conditional_credentials_never_widen_to_a_coarse_bridge() {
        let runner = RecordingRunner::default();
        let policy: SandboxNetworkPolicy = serde_json::from_value(serde_json::json!({"allow":{"github.com":[{
            "match":{"headers":[{"value":{"exact":"placeholder"}}]},"transform":[{"headers":{"authorization":"real-secret"}}]
        }]}})).unwrap();
        let error = apply_network_policy(
            &runner,
            &MicrovmNetworkConfig::default(),
            "tap-test",
            &policy,
        )
        .unwrap_err();
        assert!(error.to_string().contains("conditional"));
        assert!(runner.calls.lock().is_empty());
    }
}
