//! [`MicrovmConfig`]: kernel/rootfs paths, VM sizing, jailer settings, and the vsock/network
//! layout the backend needs, loaded from `ADAM_SANDBOX_MICROVM_*` environment variables.
//!
//! `adam-sandbox`'s own `SandboxEnv` injection trait is reused here (rather than a second copy of
//! the same idea) so config loading stays deterministic and testable the same way backend
//! selection is; see `adam_sandbox::env`.

use std::path::PathBuf;

use adam_sandbox::env::SandboxEnv;
use thiserror::Error;

/// Kernel/rootfs paths, VM sizing, jailer settings, and vsock/network layout for the Firecracker
/// backend. One value is shared by every session `MicrovmBackend::create`/`prewarm` opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MicrovmConfig {
    /// Path to the `firecracker` binary.
    pub firecracker_bin: PathBuf,
    /// Optional `jailer` binary; when set, every VM is launched through it instead of directly.
    pub jailer: Option<JailerConfig>,
    /// Uncompressed Linux kernel image Firecracker boots (`vmlinux`, not `vmlinuz`).
    pub kernel_image_path: PathBuf,
    /// Kernel command line appended at boot.
    pub boot_args: String,
    /// The base rootfs ext4 image sessions boot from when no template is requested, and the
    /// image `prewarm` boots to build a template from.
    pub rootfs_path: PathBuf,
    pub vcpu_count: u8,
    pub mem_size_mib: u32,
    /// Root directory for per-session state: API sockets, tap-device bookkeeping, and (for a
    /// templated session) the session-local snapshot-file copies described on
    /// [`crate::vm::process::FirecrackerProcess::spawn`].
    pub run_dir: PathBuf,
    /// Root directory for prewarmed template snapshots (`<run_dir>/<template_key>/{rootfs.ext4,
    /// mem.snap, vmstate.snap}`).
    pub templates_dir: PathBuf,
    /// Vsock port the guest agent listens on inside every VM.
    pub guest_agent_port: u32,
    pub network: MicrovmNetworkConfig,
}

/// `jailer` invocation settings (`MicrovmConfig`'s jailer knobs, plan decision 10's sandbox row).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JailerConfig {
    pub jailer_bin: PathBuf,
    pub uid: u32,
    pub gid: u32,
    pub chroot_base_dir: PathBuf,
    /// Network namespace path (`ip netns add <name>`'s `/var/run/netns/<name>`), if the tap
    /// device lives in an isolated namespace rather than the host's default one.
    pub netns: Option<PathBuf>,
}

/// Host-side network layout: the tap-device prefix and the two bridges decision 10's coarse
/// `allow-all`/`deny-all` split attaches a session's tap to (mirroring
/// `adam-sandbox-docker`'s two Docker networks; see [`crate::network`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MicrovmNetworkConfig {
    /// Tap device names are `<tap_prefix><session-derived suffix>`, kept under Linux's 15-byte
    /// interface name limit by the caller.
    pub tap_prefix: String,
    pub allow_bridge: String,
    pub deny_bridge: String,
    /// Guest-side MAC address every VM's single NIC is assigned (eve's own local backends pin a
    /// fixed guest MAC too, since only one interface exists per VM).
    pub guest_mac: String,
}

impl Default for MicrovmNetworkConfig {
    fn default() -> Self {
        Self {
            tap_prefix: "adam-mvm-".to_string(),
            allow_bridge: "adam-sandbox-allow".to_string(),
            deny_bridge: "adam-sandbox-deny".to_string(),
            guest_mac: "AA:FC:00:00:00:01".to_string(),
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MicrovmConfigError {
    #[error("environment variable \"{0}\" is required for the microvm sandbox backend")]
    MissingVar(&'static str),
    #[error("environment variable \"{name}\" (\"{value}\") is not a valid {expected}")]
    InvalidVar {
        name: &'static str,
        value: String,
        expected: &'static str,
    },
}

const FIRECRACKER_BIN_VAR: &str = "ADAM_SANDBOX_MICROVM_FIRECRACKER_BIN";
const KERNEL_VAR: &str = "ADAM_SANDBOX_MICROVM_KERNEL";
const ROOTFS_VAR: &str = "ADAM_SANDBOX_MICROVM_ROOTFS";
const BOOT_ARGS_VAR: &str = "ADAM_SANDBOX_MICROVM_BOOT_ARGS";
const VCPUS_VAR: &str = "ADAM_SANDBOX_MICROVM_VCPUS";
const MEM_MIB_VAR: &str = "ADAM_SANDBOX_MICROVM_MEM_MIB";
const RUN_DIR_VAR: &str = "ADAM_SANDBOX_MICROVM_RUN_DIR";
const TEMPLATES_DIR_VAR: &str = "ADAM_SANDBOX_MICROVM_TEMPLATES_DIR";
const GUEST_AGENT_PORT_VAR: &str = "ADAM_SANDBOX_MICROVM_GUEST_AGENT_PORT";
const JAILER_BIN_VAR: &str = "ADAM_SANDBOX_MICROVM_JAILER_BIN";
const JAILER_UID_VAR: &str = "ADAM_SANDBOX_MICROVM_JAILER_UID";
const JAILER_GID_VAR: &str = "ADAM_SANDBOX_MICROVM_JAILER_GID";
const JAILER_CHROOT_DIR_VAR: &str = "ADAM_SANDBOX_MICROVM_JAILER_CHROOT_DIR";
const JAILER_NETNS_VAR: &str = "ADAM_SANDBOX_MICROVM_JAILER_NETNS";

const DEFAULT_BOOT_ARGS: &str = "console=ttyS0 reboot=k panic=1 pci=off";
const DEFAULT_VCPUS: u8 = 2;
const DEFAULT_MEM_MIB: u32 = 512;
const DEFAULT_RUN_DIR: &str = ".adam/sandbox/microvm/run";
const DEFAULT_TEMPLATES_DIR: &str = ".adam/sandbox/microvm/templates";
const DEFAULT_GUEST_AGENT_PORT: u32 = 52;

/// Every `ADAM_SANDBOX_MICROVM_*` variable this loader reads, for `is_available`'s cheap presence
/// check and for documentation.
pub const REQUIRED_VARS: &[&str] = &[FIRECRACKER_BIN_VAR, KERNEL_VAR, ROOTFS_VAR];

/// Loads [`MicrovmConfig`] from the environment. `firecracker_bin`/`kernel_image_path`/
/// `rootfs_path` are required (there is no sane default for a path to a binary or an image this
/// backend cannot ship); everything else defaults the way eve's local backends do (2 vCPUs,
/// 512 MiB, one guest agent vsock port).
pub fn config_from_env(env: &dyn SandboxEnv) -> Result<MicrovmConfig, MicrovmConfigError> {
    let firecracker_bin = required_path(env, FIRECRACKER_BIN_VAR)?;
    let kernel_image_path = required_path(env, KERNEL_VAR)?;
    let rootfs_path = required_path(env, ROOTFS_VAR)?;
    let boot_args = env
        .var(BOOT_ARGS_VAR)
        .unwrap_or_else(|| DEFAULT_BOOT_ARGS.to_string());
    let vcpu_count = parse_or_default(env, VCPUS_VAR, DEFAULT_VCPUS)?;
    let mem_size_mib = parse_or_default(env, MEM_MIB_VAR, DEFAULT_MEM_MIB)?;
    let run_dir = env
        .var(RUN_DIR_VAR)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_RUN_DIR));
    let templates_dir = env
        .var(TEMPLATES_DIR_VAR)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_TEMPLATES_DIR));
    let guest_agent_port = parse_or_default(env, GUEST_AGENT_PORT_VAR, DEFAULT_GUEST_AGENT_PORT)?;

    let jailer = match env.var(JAILER_BIN_VAR) {
        None => None,
        Some(jailer_bin) => Some(JailerConfig {
            jailer_bin: PathBuf::from(jailer_bin),
            uid: parse_or_default(env, JAILER_UID_VAR, 0)?,
            gid: parse_or_default(env, JAILER_GID_VAR, 0)?,
            chroot_base_dir: env
                .var(JAILER_CHROOT_DIR_VAR)
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/srv/jailer")),
            netns: env.var(JAILER_NETNS_VAR).map(PathBuf::from),
        }),
    };

    Ok(MicrovmConfig {
        firecracker_bin,
        jailer,
        kernel_image_path,
        boot_args,
        rootfs_path,
        vcpu_count,
        mem_size_mib,
        run_dir,
        templates_dir,
        guest_agent_port,
        network: MicrovmNetworkConfig::default(),
    })
}

fn required_path(env: &dyn SandboxEnv, name: &'static str) -> Result<PathBuf, MicrovmConfigError> {
    env.var(name)
        .filter(|v| !v.trim().is_empty())
        .map(PathBuf::from)
        .ok_or(MicrovmConfigError::MissingVar(name))
}

fn parse_or_default<T: std::str::FromStr>(
    env: &dyn SandboxEnv,
    name: &'static str,
    default: T,
) -> Result<T, MicrovmConfigError> {
    match env.var(name) {
        None => Ok(default),
        Some(value) => value.parse().map_err(|_| MicrovmConfigError::InvalidVar {
            name,
            value,
            expected: std::any::type_name::<T>(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    struct MapEnv(HashMap<String, String>);
    impl SandboxEnv for MapEnv {
        fn var(&self, key: &str) -> Option<String> {
            self.0.get(key).cloned()
        }
    }

    fn base_map() -> HashMap<String, String> {
        let mut map = HashMap::new();
        map.insert(
            FIRECRACKER_BIN_VAR.to_string(),
            "/usr/bin/firecracker".into(),
        );
        map.insert(KERNEL_VAR.to_string(), "/var/lib/adam/vmlinux".into());
        map.insert(ROOTFS_VAR.to_string(), "/var/lib/adam/rootfs.ext4".into());
        map
    }

    #[test]
    fn missing_required_var_errors() {
        let env = MapEnv(HashMap::new());
        assert_eq!(
            config_from_env(&env).unwrap_err(),
            MicrovmConfigError::MissingVar(FIRECRACKER_BIN_VAR)
        );
    }

    #[test]
    fn applies_defaults_when_optional_vars_are_absent() {
        let env = MapEnv(base_map());
        let config = config_from_env(&env).unwrap();
        assert_eq!(config.vcpu_count, DEFAULT_VCPUS);
        assert_eq!(config.mem_size_mib, DEFAULT_MEM_MIB);
        assert_eq!(config.guest_agent_port, DEFAULT_GUEST_AGENT_PORT);
        assert_eq!(config.boot_args, DEFAULT_BOOT_ARGS);
        assert!(config.jailer.is_none());
        assert_eq!(config.run_dir, PathBuf::from(DEFAULT_RUN_DIR));
    }

    #[test]
    fn parses_overrides() {
        let mut map = base_map();
        map.insert(VCPUS_VAR.to_string(), "4".into());
        map.insert(MEM_MIB_VAR.to_string(), "1024".into());
        map.insert(JAILER_BIN_VAR.to_string(), "/usr/bin/jailer".into());
        map.insert(JAILER_UID_VAR.to_string(), "1000".into());
        map.insert(JAILER_GID_VAR.to_string(), "1000".into());
        let env = MapEnv(map);
        let config = config_from_env(&env).unwrap();
        assert_eq!(config.vcpu_count, 4);
        assert_eq!(config.mem_size_mib, 1024);
        let jailer = config.jailer.unwrap();
        assert_eq!(jailer.uid, 1000);
        assert_eq!(jailer.jailer_bin, PathBuf::from("/usr/bin/jailer"));
    }

    #[test]
    fn invalid_numeric_override_errors() {
        let mut map = base_map();
        map.insert(VCPUS_VAR.to_string(), "not-a-number".into());
        let env = MapEnv(map);
        assert_eq!(
            config_from_env(&env).unwrap_err(),
            MicrovmConfigError::InvalidVar {
                name: VCPUS_VAR,
                value: "not-a-number".into(),
                expected: std::any::type_name::<u8>(),
            }
        );
    }

    #[test]
    fn blank_required_var_is_treated_as_missing() {
        let mut map = base_map();
        map.insert(ROOTFS_VAR.to_string(), "   ".into());
        let env = MapEnv(map);
        assert_eq!(
            config_from_env(&env).unwrap_err(),
            MicrovmConfigError::MissingVar(ROOTFS_VAR)
        );
    }
}
