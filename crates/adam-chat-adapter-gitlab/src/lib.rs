//! Native GitLab adapter, porting `vercel/chat#1006` without a JavaScript runtime.
mod adapter;
mod cards;
mod channel;
mod charts;
mod config;
mod emoji;
mod types;
mod verify;

pub use adam_channel_chat::{ChatSdkChannelConfig, chat_channel};
pub use adam_chat_adapter::{
    AdapterPostableMessage, ChatAdapter, FetchMessagesOptions, FormattedContent, MemoryState,
    StateAdapter,
};
pub use adapter::{
    GitLabAdapter, GitLabAdapterConfig, GitLabChannelInfo, GitLabError, GitLabErrorKind,
    GitLabFetchOptions, GitLabFile, GitLabHistoryDirection, GitLabListedThread,
    GitLabListedThreadPage, GitLabThreadPage,
};
pub use cards::{GitLabCard, GitLabCardChild, GitLabTextStyle};
pub use channel::{gitlab_bridge, gitlab_channel};
pub use charts::{GitLabChart, GitLabChartSeries};
pub use http::Method as GitLabMethod;
pub use reqwest::multipart::{Form as GitLabMultipartForm, Part as GitLabMultipartPart};
pub use types::{GitLabSubject, GitLabThreadId, NoteableType};
pub use verify::{GitLabAsyncWebhookVerifier, GitLabWebhookVerification, GitLabWebhookVerifier};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod subject_tests;

#[cfg(test)]
mod subject_bridge_tests;

#[cfg(test)]
mod identity_tests;

#[cfg(test)]
mod completion_tests;

#[cfg(test)]
mod completion_api_tests;

#[cfg(test)]
mod receiving_identity_tests;

#[cfg(test)]
mod async_verifier_tests;
