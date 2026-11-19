//! Optional native Git integration. Mounting it does not grant command authority.
extern crate self as adam;
pub use adam_definitions::*;
mod api_input;
pub mod attribution;
pub mod config;
mod credential_boundary;
pub mod execution;
mod fetch_transaction;
mod git_fetch_input;
mod git_pull_input;
mod git_refs_input;
mod pull_transaction;
const PRIVATE_GIT_COMMON: &str = include_str!("private_git.py");
#[path = "tool.rs"]
mod native_tools;
mod operation;
mod pr_dispatch;
mod pr_input;
mod preflight;
pub use attribution::GitHubCoAuthor;
pub mod input;
pub mod signed_commit;
mod signed_transaction;
pub use config::{
    Config, GitHubAppConfig, GitHubAuthorize, GitHubAuthorizeRequest, GitHubConfig,
    GitHubCredentialScope, GitHubUserConfig,
};
pub use input::{GitHubShellInput, GitHubTarget, declared_target, parse_command};
include!(concat!(env!("OUT_DIR"), "/adam_extension.rs"));
