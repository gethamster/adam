//! Network-policy enforcement for host subprocesses.
//!
//! eve has no host-process backend. Its only in-process local backend, just-bash, rejects
//! `setNetworkPolicy` outright (`just-bash-runtime.ts`, `justBashSetNetworkPolicyUnsupported`).
//! A host subprocess can reach the network, so rejecting the call is not enough here. This module
//! enforces the policy with the operating system where it can, and fails closed where it
//! cannot.
//!
//! | policy       | macOS                                              | Linux                        | elsewhere |
//! |--------------|----------------------------------------------------|------------------------------|-----------|
//! | allow-all    | unrestricted                                       | unrestricted                 | unrestricted |
//! | deny-all     | `sandbox-exec` profile denying all IP traffic      | `unshare --net` (empty netns) | refused   |
//! | allow-list   | egress proxy + `sandbox-exec` allowing only the proxy port | refused               | refused   |
//!
//! "Refused" means [`plan`] returns an [`UnenforceableNetworkPolicyError`]: `set_network_policy`
//! fails, and every later command in that session fails too until the policy changes to one this
//! host can enforce. A process backend built with best-effort networking
//! ([`crate::ProcessBackend::with_best_effort_network`], or `ADAM_SANDBOX_NETWORK_BEST_EFFORT=1`)
//! instead runs a refused policy through the egress proxy by environment only
//! (`HTTP(S)_PROXY`): clients that honour the variables are held to the policy, and anything
//! that ignores them is not.
//!
//! On Linux an allow-list cannot be enforced without extra host tools. An empty network
//! namespace cannot reach a proxy on the host's loopback. Bridging it needs a relay inside the
//! namespace, such as `slirp4netns`, `pasta`, or `socat`. seccomp cannot inspect the address a
//! `connect(2)` targets, so it can only block IP sockets outright, which is what the namespace
//! already does.

use std::path::Path;
use std::sync::OnceLock;

use adam_definitions::sandbox::{NetworkPolicyPreset, SandboxNetworkPolicy};

/// Opts a process backend into best-effort networking when set to `1` or `true`.
pub const BEST_EFFORT_NETWORK_ENV: &str = "ADAM_SANDBOX_NETWORK_BEST_EFFORT";

/// Where macOS ships `sandbox-exec`.
pub const SANDBOX_EXEC_PATH: &str = "/usr/bin/sandbox-exec";

/// The host's operating system, as far as network enforcement cares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Platform {
    MacOs,
    Linux,
    Other,
}

impl Platform {
    /// The platform this binary was built for.
    pub fn current() -> Self {
        if cfg!(target_os = "macos") {
            Self::MacOs
        } else if cfg!(target_os = "linux") {
            Self::Linux
        } else {
            Self::Other
        }
    }
}

/// Which isolation tools the host provides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostTools {
    /// `sandbox-exec` exists (macOS).
    pub sandbox_exec: bool,
    /// Unprivileged `unshare --user --net --map-current-user` works (Linux).
    pub unshare_net: bool,
}

impl HostTools {
    /// Probes the host once per process.
    pub fn detect() -> Self {
        static TOOLS: OnceLock<HostTools> = OnceLock::new();
        *TOOLS.get_or_init(|| HostTools {
            sandbox_exec: Platform::current() == Platform::MacOs
                && Path::new(SANDBOX_EXEC_PATH).exists(),
            unshare_net: Platform::current() == Platform::Linux && probe_unshare_net(),
        })
    }
}

fn probe_unshare_net() -> bool {
    std::process::Command::new("unshare")
        .args(UNSHARE_NET_ARGS)
        .arg("true")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

const UNSHARE_NET_ARGS: &[&str] = &["--user", "--map-current-user", "--net", "--"];

/// How one policy is enforced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Enforcement {
    /// allow-all: no wrapper and no proxy.
    Unrestricted,
    /// deny-all under a `sandbox-exec` profile with no IP traffic at all.
    SandboxExecDenyAll,
    /// An allow-list: the egress proxy decides, and a `sandbox-exec` profile lets the command
    /// reach only the proxy's loopback port.
    SandboxExecProxyOnly,
    /// deny-all in a fresh, empty network namespace.
    NetNamespaceDenyAll,
    /// Best effort: the proxy is advertised through `HTTP(S)_PROXY` and nothing stops a client
    /// that ignores it.
    ProxyEnvOnly,
}

impl Enforcement {
    /// Whether commands need a running egress proxy.
    pub fn needs_proxy(self) -> bool {
        matches!(self, Self::SandboxExecProxyOnly | Self::ProxyEnvOnly)
    }
}

/// The error for a policy this host cannot enforce, without best-effort mode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the process sandbox backend cannot enforce a {policy} network policy on this host ({reason}). \
     Refusing to run commands in this session. Use the docker or microvm backend, or set \
     {BEST_EFFORT_NETWORK_ENV}=1 to route commands through the egress proxy by HTTP(S)_PROXY \
     only, which clients that ignore those variables bypass."
)]
pub struct UnenforceableNetworkPolicyError {
    pub policy: &'static str,
    pub reason: &'static str,
}

fn policy_label(policy: &SandboxNetworkPolicy) -> &'static str {
    match policy {
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::AllowAll) => "allow-all",
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::DenyAll) => "deny-all",
        SandboxNetworkPolicy::Allow { .. } => "domain allow-list",
    }
}

/// Decides how `policy` is enforced on `platform` with `tools`.
pub fn plan(
    policy: &SandboxNetworkPolicy,
    platform: Platform,
    tools: HostTools,
    best_effort: bool,
) -> Result<Enforcement, UnenforceableNetworkPolicyError> {
    let refused = |reason| {
        if best_effort {
            Ok(Enforcement::ProxyEnvOnly)
        } else {
            Err(UnenforceableNetworkPolicyError {
                policy: policy_label(policy),
                reason,
            })
        }
    };
    match (policy, platform) {
        (SandboxNetworkPolicy::Preset(NetworkPolicyPreset::AllowAll), _) => {
            Ok(Enforcement::Unrestricted)
        }
        (SandboxNetworkPolicy::Preset(NetworkPolicyPreset::DenyAll), Platform::MacOs) => {
            if tools.sandbox_exec {
                Ok(Enforcement::SandboxExecDenyAll)
            } else {
                refused("sandbox-exec is not available")
            }
        }
        (SandboxNetworkPolicy::Preset(NetworkPolicyPreset::DenyAll), Platform::Linux) => {
            if tools.unshare_net {
                Ok(Enforcement::NetNamespaceDenyAll)
            } else {
                refused("unprivileged network namespaces are not available")
            }
        }
        (SandboxNetworkPolicy::Allow { .. }, Platform::MacOs) => {
            if tools.sandbox_exec {
                Ok(Enforcement::SandboxExecProxyOnly)
            } else {
                refused("sandbox-exec is not available")
            }
        }
        (SandboxNetworkPolicy::Allow { .. }, Platform::Linux) => {
            refused("a network namespace cannot reach the host egress proxy without a relay")
        }
        (_, Platform::Other) => refused("this operating system has no supported network sandbox"),
    }
}

/// The `sandbox-exec` profile for `enforcement`. Everything but networking stays allowed (the
/// filesystem jail is the process backend's job). Unix sockets stay open for local IPC, except
/// the mDNSResponder socket, which would otherwise resolve DNS names and so leak data through
/// lookups.
pub fn sandbox_exec_profile(proxy_port: Option<u16>) -> String {
    let mut profile = String::from(
        "(version 1)\n\
         (allow default)\n\
         (deny network*)\n\
         (allow network* (remote unix-socket))\n\
         (deny network-outbound (remote unix-socket (path-literal \"/private/var/run/mDNSResponder\")))\n",
    );
    if let Some(port) = proxy_port {
        profile.push_str(&format!(
            "(allow network-outbound (remote ip \"localhost:{port}\"))\n"
        ));
    }
    profile
}

/// The program and arguments that run `cmd args` under `enforcement`.
pub fn wrap_command(
    enforcement: Enforcement,
    proxy_port: Option<u16>,
    cmd: &str,
    args: &[String],
) -> (String, Vec<String>) {
    let prefixed = |program: &str, prefix: Vec<String>| {
        let mut all = prefix;
        all.push(cmd.to_string());
        all.extend(args.iter().cloned());
        (program.to_string(), all)
    };
    match enforcement {
        Enforcement::Unrestricted | Enforcement::ProxyEnvOnly => (cmd.to_string(), args.to_vec()),
        Enforcement::SandboxExecDenyAll => prefixed(
            SANDBOX_EXEC_PATH,
            vec!["-p".to_string(), sandbox_exec_profile(None)],
        ),
        Enforcement::SandboxExecProxyOnly => prefixed(
            SANDBOX_EXEC_PATH,
            vec!["-p".to_string(), sandbox_exec_profile(proxy_port)],
        ),
        Enforcement::NetNamespaceDenyAll => prefixed(
            "unshare",
            UNSHARE_NET_ARGS.iter().map(ToString::to_string).collect(),
        ),
    }
}

/// Whether the environment opts into best-effort networking.
pub fn best_effort_from_env() -> bool {
    std::env::var(BEST_EFFORT_NETWORK_ENV)
        .map(|value| matches!(value.trim(), "1" | "true" | "TRUE" | "yes"))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    const ALL_TOOLS: HostTools = HostTools {
        sandbox_exec: true,
        unshare_net: true,
    };
    const NO_TOOLS: HostTools = HostTools {
        sandbox_exec: false,
        unshare_net: false,
    };

    fn allow_list() -> SandboxNetworkPolicy {
        SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([("example.com".to_string(), vec![])]),
        }
    }

    #[test]
    fn allow_all_is_never_wrapped() {
        for platform in [Platform::MacOs, Platform::Linux, Platform::Other] {
            assert_eq!(
                plan(&SandboxNetworkPolicy::ALLOW_ALL, platform, NO_TOOLS, false),
                Ok(Enforcement::Unrestricted)
            );
        }
    }

    #[test]
    fn macos_enforces_deny_all_and_allow_lists_with_sandbox_exec() {
        assert_eq!(
            plan(
                &SandboxNetworkPolicy::DENY_ALL,
                Platform::MacOs,
                ALL_TOOLS,
                false
            ),
            Ok(Enforcement::SandboxExecDenyAll)
        );
        assert_eq!(
            plan(&allow_list(), Platform::MacOs, ALL_TOOLS, false),
            Ok(Enforcement::SandboxExecProxyOnly)
        );
    }

    #[test]
    fn linux_enforces_deny_all_with_a_network_namespace() {
        assert_eq!(
            plan(
                &SandboxNetworkPolicy::DENY_ALL,
                Platform::Linux,
                ALL_TOOLS,
                false
            ),
            Ok(Enforcement::NetNamespaceDenyAll)
        );
    }

    #[test]
    fn an_unenforceable_policy_fails_closed_without_best_effort() {
        let error = plan(&allow_list(), Platform::Linux, ALL_TOOLS, false).unwrap_err();
        assert_eq!(error.policy, "domain allow-list");
        assert!(error.to_string().contains(BEST_EFFORT_NETWORK_ENV));
        assert!(
            plan(
                &SandboxNetworkPolicy::DENY_ALL,
                Platform::MacOs,
                NO_TOOLS,
                false
            )
            .is_err()
        );
        assert!(
            plan(
                &SandboxNetworkPolicy::DENY_ALL,
                Platform::Linux,
                NO_TOOLS,
                false
            )
            .is_err()
        );
        assert!(
            plan(
                &SandboxNetworkPolicy::DENY_ALL,
                Platform::Other,
                ALL_TOOLS,
                false
            )
            .is_err()
        );
        assert!(plan(&allow_list(), Platform::Other, ALL_TOOLS, false).is_err());
    }

    #[test]
    fn best_effort_falls_back_to_the_proxy_environment() {
        assert_eq!(
            plan(&allow_list(), Platform::Linux, ALL_TOOLS, true),
            Ok(Enforcement::ProxyEnvOnly)
        );
        assert_eq!(
            plan(
                &SandboxNetworkPolicy::DENY_ALL,
                Platform::Other,
                NO_TOOLS,
                true
            ),
            Ok(Enforcement::ProxyEnvOnly)
        );
        // Best effort never downgrades a policy the host can enforce.
        assert_eq!(
            plan(&allow_list(), Platform::MacOs, ALL_TOOLS, true),
            Ok(Enforcement::SandboxExecProxyOnly)
        );
    }

    #[test]
    fn only_proxied_enforcements_need_the_proxy() {
        assert!(Enforcement::SandboxExecProxyOnly.needs_proxy());
        assert!(Enforcement::ProxyEnvOnly.needs_proxy());
        assert!(!Enforcement::SandboxExecDenyAll.needs_proxy());
        assert!(!Enforcement::NetNamespaceDenyAll.needs_proxy());
        assert!(!Enforcement::Unrestricted.needs_proxy());
    }

    #[test]
    fn wraps_commands_per_enforcement() {
        let args = vec!["-c".to_string(), "echo hi".to_string()];
        assert_eq!(
            wrap_command(Enforcement::Unrestricted, None, "bash", &args),
            ("bash".to_string(), args.clone())
        );
        let (program, wrapped) =
            wrap_command(Enforcement::SandboxExecProxyOnly, Some(4321), "bash", &args);
        assert_eq!(program, SANDBOX_EXEC_PATH);
        assert_eq!(wrapped[0], "-p");
        assert!(wrapped[1].contains("(deny network*)"));
        assert!(wrapped[1].contains("\"localhost:4321\""));
        assert_eq!(&wrapped[2..], ["bash", "-c", "echo hi"]);
        let (_, deny) = wrap_command(Enforcement::SandboxExecDenyAll, None, "bash", &args);
        assert!(!deny[1].contains("localhost:"));
        assert!(deny[1].contains("mDNSResponder"));
        let (program, netns) = wrap_command(Enforcement::NetNamespaceDenyAll, None, "bash", &args);
        assert_eq!(program, "unshare");
        assert_eq!(
            netns,
            [
                "--user",
                "--map-current-user",
                "--net",
                "--",
                "bash",
                "-c",
                "echo hi"
            ]
        );
    }
}
