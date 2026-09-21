//! Setup boxes: the reusable units of work the flows compose
//! (eve `setup/boxes/*`).

pub mod apply_credential;
pub mod deploy_project;
pub mod detect_credential;
pub mod link_project;
pub mod model_capabilities;
pub mod resolve_provisioning;
pub mod select_model;

pub use deploy_project::{
    DeployProject, DeployProjectDeps, DeployProjectInput, DeployProjectOptions,
    DeployProjectPayload, EnsureLink, deploy_project,
};
pub use link_project::{LinkProject, LinkProjectDeps, LinkProjectOptions, link_project};
pub use resolve_provisioning::{
    ResolveProvisioning, ResolveProvisioningDeps, ResolveProvisioningOptions, ResolvedProvisioning,
    TargetSelection, byok_provider_env_var, default_config_for, resolve_provisioning,
};
