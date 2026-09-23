//! Registers [`ProcessBackend`] into `adam_sandbox::backend_registry`.
//!
//! Linking this crate in is what makes `ADAM_SANDBOX=process` and the `adam dev` fallback
//! resolvable at all; `adam-sandbox` itself never references this crate (backends depend on
//! `adam-sandbox`, never the reverse).

use std::sync::Arc;

use adam_definitions::sandbox::SandboxBackend;
use adam_sandbox::backend_registry::{PROCESS_BACKEND_NAME, SandboxBackendProvider};

use crate::backend::ProcessBackend;

inventory::submit! {
    SandboxBackendProvider {
        name: PROCESS_BACKEND_NAME,
        // The process backend is intentionally excluded from the normal availability-ranked
        // chain (`adam_sandbox::backend_registry::default_backend` filters it out by name); this
        // priority only matters if that filter is ever removed, so it sits at the bottom.
        priority: 0,
        is_available: || true,
        build: || Arc::new(ProcessBackend::new()) as Arc<dyn SandboxBackend>,
    }
}

#[cfg(test)]
mod tests {
    use adam_sandbox::backend_registry::find_backend;

    #[test]
    fn registers_under_the_expected_name() {
        assert!(find_backend("process").is_some());
    }
}
