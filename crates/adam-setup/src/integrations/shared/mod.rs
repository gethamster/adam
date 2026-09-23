//! `integrations::shared` — effects shared across every built-in integration
//! setup (eve `setup/integrations/shared/*`). See each submodule for the eve
//! file it ports.

pub mod channel_credentials;
pub mod environment;
pub mod prerequisite;
pub mod project;
pub mod scaffold;
pub mod ui;

pub use environment::{
    DeployUnavailableReason, IntegrationSetupEnvironment, describe_integration_setup_environment,
    integration_setup_environment,
};
pub use prerequisite::SetupPrerequisite;
pub use project::resolve_integration_deploy_target;
pub use scaffold::{install_scaffold_dependencies, report_overwritten_files, with_phase};
pub use ui::{create_setup_contexts, create_setup_presenter};
