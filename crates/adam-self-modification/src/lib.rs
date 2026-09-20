//! `adam-self-modification`: the agent edits its own authored source.
//!
//! A one-to-one port of eve's `self-modification/*` tree. Module names mirror eve's files so the
//! two trees stay reviewable side by side:
//!
//! | adam module | eve file |
//! | --- | --- |
//! | [`agent`] | `agent.ts` (the retired scaffold) |
//! | [`config`] | `config.ts` |
//! | [`credentials`] | `credentials.ts` |
//! | [`filesystem`] | `filesystem.ts` |
//! | [`git`] | `git.ts` |
//! | [`git_workspace`] | `git-workspace.ts` |
//! | [`github_publisher`] | `github-publisher.ts` |
//! | [`identifiers`] | `identifiers.ts` |
//! | [`migration`] | `migration.ts` |
//! | [`mode`] | `mode.ts` |
//! | [`network_policy`] | `network-policy.ts` |
//! | [`proposal`] | `proposal.ts` |
//! | [`sandbox`] | `sandbox.ts` (the retired scaffold) |
//! | [`setup`] | `setup.ts` |
//! | [`workspace_lock`] | `workspace-lock.ts` |
//! | [`validation`] | *(no eve equivalent: `cargo check --offline` replaces eve's tsc/build step)* |
//! | [`extension`] | `extension/*` (the packaged `adam/self-modification` extension) |
//!
//! The credential never reaches the agent: a GitHub token is brokered at the sandbox firewall
//! through an `Authorization` header transform ([`git::with_brokered_github_credential`], which
//! `adam-sandbox-egress` applies), installed only for the duration of the checkout and revoked
//! immediately afterwards.

#![forbid(unsafe_code)]
// This crate performs I/O (sandbox commands, GitHub HTTP) and reads process configuration through
// an injected `SandboxEnv`; it never runs inside a durable workflow body. The one direct
// `std::env` read is `credentials::ProcessSelfModificationEnv`, the narrow process adapter.
#![allow(clippy::disallowed_methods)]

pub mod agent;
pub mod config;
pub mod credentials;
pub mod extension;
pub mod filesystem;
pub mod git;
pub mod git_workspace;
pub mod github_publisher;
pub mod identifiers;
pub mod migration;
pub mod mode;
pub mod network_policy;
pub mod proposal;
pub mod sandbox;
pub mod setup;
pub mod validation;
pub mod workspace_lock;

pub use config::{
    GitHubCredentialCapability, GitHubCredentialProvider, GitHubCredentialRequest,
    GitHubRepository, ResolvedDeployedSelfModificationConfig, ResolvedGitHubCredentials,
    ResolvedSelfModificationConfig, SelfModificationAuthorization,
    SelfModificationAuthorizationContext, SelfModificationConfig, SelfModificationConfigError,
    define_self_modification_config, resolve_self_modification_config,
};
pub use credentials::{
    SELF_MODIFICATION_GITHUB_TOKEN_ENV, create_github_credential_provider, has_github_credential,
    resolve_github_credential,
};
pub use extension::{
    MountedSelfModification, SELF_MODIFICATION_EXTENSION_NAMESPACE, self_modification,
    self_modification_config_schema,
};
pub use git_workspace::{
    BASE_REF, PreparedSelfModificationWorkspace, REPOSITORY_PATH, SELF_MODIFICATION_CONFIG_PATH,
    WORKSPACE_PATH, prepare_self_modification_workspace, read_prepared_self_modification_workspace,
};
pub use github_publisher::{
    GitHubDraftPublisherInput, PublishedSelfModificationProposal,
    publish_github_draft_pull_request, self_modification_branch_name,
};
pub use mode::{SelfModificationMode, resolve_self_modification_mode};
pub use network_policy::SELF_MODIFICATION_BASELINE_NETWORK_POLICY;
pub use proposal::{
    MAX_PROPOSAL_CHANGED_BYTES, MAX_PROPOSAL_CHANGED_FILES, ProposalChange, ProposalChangeKind,
    SelfModificationProposal, capture_self_modification_proposal,
};
pub use validation::{
    SelfModificationValidation, ValidationDiagnostic, validate_self_modification_workspace,
};
pub use workspace_lock::with_self_modification_workspace_lock;

/// The error type every module in this crate reports. eve throws `Error` with a message; adam
/// keeps the same message text so the model-facing strings are identical.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct SelfModificationError(pub String);

impl SelfModificationError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl From<String> for SelfModificationError {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for SelfModificationError {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

pub type SelfModificationResult<T> = Result<T, SelfModificationError>;
