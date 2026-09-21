//! Registers [`MicrovmBackend`] into `adam_sandbox::backend_registry` under `"microvm"` at
//! [`adam_sandbox::backend_registry::MICROVM_PRIORITY`] — decision 10's chain places it between
//! `docker` (100) and `shell` (10). Linking this crate in is what makes the availability probe
//! reachable for `default_backend`; `adam-sandbox` itself never references this crate.

use std::sync::Arc;

use adam_definitions::sandbox::SandboxBackend;
use adam_sandbox::backend_registry::{MICROVM_PRIORITY, SandboxBackendProvider};
use adam_sandbox::env::ProcessSandboxEnv;

use crate::backend::{BACKEND_NAME, MicrovmBackend};
use crate::config::config_from_env;

inventory::submit! {
    SandboxBackendProvider {
        name: BACKEND_NAME,
        priority: MICROVM_PRIORITY,
        is_available: is_microvm_available,
        build: build_microvm_backend,
    }
}

/// `true` only on Linux, with `/dev/kvm` accessible and every required
/// `ADAM_SANDBOX_MICROVM_*` variable pointing at a path that exists — everything
/// `MicrovmBackend::create`/`prewarm` need before they even try to spawn `firecracker`. Always
/// `false` on this repo's macOS dev machine, which is why `default_backend()` never selects
/// `microvm` here and falls through to `shell`.
pub fn is_microvm_available() -> bool {
    is_microvm_available_impl()
}

#[cfg(target_os = "linux")]
fn is_microvm_available_impl() -> bool {
    kvm_accessible() && required_paths_exist()
}

#[cfg(not(target_os = "linux"))]
fn is_microvm_available_impl() -> bool {
    false
}

#[cfg(target_os = "linux")]
fn kvm_accessible() -> bool {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
        .is_ok()
}

#[cfg(target_os = "linux")]
fn required_paths_exist() -> bool {
    match config_from_env(&ProcessSandboxEnv) {
        Ok(config) => {
            config.firecracker_bin.exists()
                && config.kernel_image_path.exists()
                && config.rootfs_path.exists()
                && config.jailer.as_ref().is_none_or(|j| j.jailer_bin.exists())
        }
        Err(_) => false,
    }
}

fn build_microvm_backend() -> Arc<dyn SandboxBackend> {
    match config_from_env(&ProcessSandboxEnv) {
        Ok(config) => Arc::new(MicrovmBackend::new(config)),
        Err(error) => Arc::new(FailedMicrovmBackend {
            error: error.to_string(),
        }),
    }
}

/// Returned when `ADAM_SANDBOX=microvm` is forced but the environment did not actually describe a
/// usable config (missing/unreadable `ADAM_SANDBOX_MICROVM_*` variables). Every call reports the
/// original config error instead of panicking deep inside the runtime, mirroring
/// `adam-sandbox-docker`'s `FailedDockerBackend`.
struct FailedMicrovmBackend {
    error: String,
}

impl SandboxBackend for FailedMicrovmBackend {
    fn name(&self) -> &str {
        BACKEND_NAME
    }

    fn create(
        &self,
        _input: adam_definitions::sandbox::SandboxBackendCreateInput,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<
            Box<dyn adam_definitions::sandbox::SandboxBackendHandle>,
            adam_definitions::BoxError,
        >,
    > {
        let message = format!("microvm sandbox backend is not configured: {}", self.error);
        Box::pin(async move { Err(message.into()) })
    }

    fn prewarm(
        &self,
        _input: adam_definitions::sandbox::SandboxBackendPrewarmInput,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::sandbox::SandboxBackendPrewarmResult, adam_definitions::BoxError>,
    > {
        let message = format!("microvm sandbox backend is not configured: {}", self.error);
        Box::pin(async move { Err(message.into()) })
    }
}

#[cfg(test)]
mod tests {
    use adam_sandbox::backend_registry::find_backend;

    use super::*;

    #[test]
    fn registers_under_the_expected_name() {
        assert!(find_backend(BACKEND_NAME).is_some());
    }

    #[test]
    fn is_unavailable_on_this_non_linux_host() {
        // This crate's whole point is running only where Firecracker can: Linux + KVM. On this
        // repo's macOS dev machine (and in CI's macOS runs), it must always report unavailable so
        // `default_backend()`'s docker → microvm → shell chain falls through to shell.
        #[cfg(not(target_os = "linux"))]
        assert!(!is_microvm_available());
    }
}
