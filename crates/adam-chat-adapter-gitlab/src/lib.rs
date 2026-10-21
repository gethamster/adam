//! Native GitLab adapter, porting `vercel/chat#1006` without a JavaScript runtime.
mod adapter;
mod types;
mod verify;

pub use adapter::{GitLabAdapter, GitLabAdapterConfig, GitLabError, GitLabFile, GitLabThreadPage};
pub use types::{GitLabSubject, GitLabThreadId, NoteableType};
pub use verify::{GitLabWebhookVerification, GitLabWebhookVerifier};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod subject_tests;

#[cfg(test)]
mod subject_bridge_tests;

#[cfg(test)]
mod identity_tests;
