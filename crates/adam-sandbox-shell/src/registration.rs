//! Registers [`ShellBackend`] into `adam_sandbox::backend_registry` at [`SHELL_PRIORITY`]
//! (decision 10: docker -> microvm -> shell), the dependency-free fallback that sits below every
//! real backend but above `process` (which is excluded from the normal chain entirely).
//!
//! Linking this crate in is what makes the `shell` backend discoverable at all; `adam-sandbox`
//! itself never references this crate (backends depend on `adam-sandbox`, never the reverse).

use std::sync::Arc;

use adam_definitions::sandbox::SandboxBackend;
use adam_sandbox::backend_registry::{SHELL_PRIORITY, SandboxBackendProvider};

use crate::backend::ShellBackend;

inventory::submit! {
    SandboxBackendProvider {
        name: crate::backend::BACKEND_NAME,
        priority: SHELL_PRIORITY,
        // A pure-Rust, dependency-free interpreter: always available, exactly like eve's
        // just-bash backend needing no daemon or VM.
        is_available: || true,
        build: || Arc::new(ShellBackend) as Arc<dyn SandboxBackend>,
    }
}

#[cfg(test)]
mod tests {
    use adam_sandbox::backend_registry::find_backend;

    #[test]
    fn registers_under_the_expected_name() {
        assert!(find_backend("shell").is_some());
    }
}
