//! `integrations` — the registry-owned setup flows for adam's built-in
//! channels and connections (eve `setup/integrations/*`). See each submodule
//! for the eve file it ports.

pub mod connector;
pub mod discord;
pub mod file_memory;
pub mod github;
pub mod gitlab;
pub mod linear;
pub mod linq;
pub mod photon;
pub mod registry;
pub mod runner;
pub mod scaffolded_channels;
pub mod self_modification;
pub mod shared;
pub mod shopify;
pub mod slack;
pub mod teams;
pub mod types;
pub mod web;

pub use registry::{setup_integration, setup_integrations};
pub use runner::{IntegrationSetupRunnerDeps, RunIntegrationSetupOptions, run_integration_setup};
pub use types::{
    IntegrationSetupResult, SetupApplyContext, SetupContexts, SetupExternalAction,
    SetupPrepareContext, SetupPresenter, define_setup_integration,
};
