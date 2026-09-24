//! The registry-setup child protocol and its parent-side client
//! (eve `setup/registry-setup-*.ts`).

pub mod child_client;
pub mod client;
pub mod completion;
pub mod protocol;

pub use child_client::{
    EVE_SETUP_PROTOCOL_ENV, cancelled_outcome, completed_outcome, failed_outcome,
    is_driven_by_parent_setup_process, registry_setup_result_line,
};
pub use client::{
    ChildProcessTransport, RegistrySetupExit, RegistrySetupTransport, parse_child_message,
    registry_setup_child_env, run_registry_setup_child, spawn_registry_setup_child,
};
pub use completion::merge_registry_setup_completions;
pub use protocol::{
    REGISTRY_SETUP_PROTOCOL_VERSION, RegistrySetupBlocker, RegistrySetupChildMessage,
    RegistrySetupCompletion, RegistrySetupError, RegistrySetupFact, RegistrySetupOutcome,
    RegistrySetupParentMessage, RegistrySetupPrompt,
};
