//! Ports eve's `public/channels/github/binding.ts`.

use async_trait::async_trait;

use crate::BoxError;
use crate::api::{
    CallGitHubApiInput, GitHubApiMethod, GitHubApiOptions, GitHubApiResponse, GitHubJsonObject,
    GitHubPostedComment, GitHubReactionContent, GitHubReactionSubject, GitHubResourceContext,
    call_github_api, create_github_issue_comment, create_github_reaction,
    create_github_review_comment_reply,
};
use crate::auth::GitHubChannelCredentials;
use crate::inbound_types::{GitHubConversationKind, GitHubRepositoryRef};
use crate::state::GitHubChannelState;

/// Minimal config needed to rebuild GitHub API handles.
#[derive(Clone, Default)]
pub struct GitHubBindingConfig {
    pub api: Option<GitHubApiOptions>,
    pub credentials: Option<GitHubChannelCredentials>,
}

/// GitHub operations exposed to hooks and events.
#[async_trait]
pub trait GitHubHandle: Send + Sync {
    fn installation_id(&self) -> Option<i64>;
    fn repository(&self) -> &GitHubRepositoryRef;
    /// Calls an arbitrary GitHub REST path with installation-token auth. Use this for any
    /// GitHub operation the channel does not wrap natively.
    async fn request(
        &self,
        method: GitHubApiMethod,
        path: &str,
        body: Option<GitHubJsonObject>,
    ) -> Result<GitHubApiResponse, BoxError>;
}

/// Thread-scoped operations for the current GitHub conversation.
#[async_trait]
pub trait GitHubThread: Send + Sync {
    fn kind(&self) -> GitHubConversationKind;
    /// Posts a reply into the conversation. On review threads (`kind ==
    /// ReviewThread`) this adds a review-comment reply; otherwise it adds an issue or PR
    /// timeline comment.
    async fn post(&self, message: &str) -> Result<GitHubPostedComment, BoxError>;
    /// Adds a reaction to the triggering comment. Silently no-ops when there is no comment to
    /// react to (e.g. a proactive `receive()` conversation with no triggering comment).
    async fn react(&self, content: GitHubReactionContent) -> Result<(), BoxError>;
}

struct GitHubHandleImpl {
    config: GitHubBindingConfig,
    installation_id: Option<i64>,
    repository: GitHubRepositoryRef,
}

#[async_trait]
impl GitHubHandle for GitHubHandleImpl {
    fn installation_id(&self) -> Option<i64> {
        self.installation_id
    }

    fn repository(&self) -> &GitHubRepositoryRef {
        &self.repository
    }

    async fn request(
        &self,
        method: GitHubApiMethod,
        path: &str,
        body: Option<GitHubJsonObject>,
    ) -> Result<GitHubApiResponse, BoxError> {
        call_github_api(CallGitHubApiInput {
            api: self.config.api.clone(),
            body,
            credentials: self.config.credentials.clone(),
            installation_id: self.installation_id,
            method: Some(method),
            path: path.to_string(),
            options: None,
        })
        .await
    }
}

struct GitHubThreadImpl {
    config: GitHubBindingConfig,
    state: GitHubChannelState,
    installation_id: Option<i64>,
}

#[async_trait]
impl GitHubThread for GitHubThreadImpl {
    fn kind(&self) -> GitHubConversationKind {
        self.state.conversation_kind
    }

    async fn post(&self, message: &str) -> Result<GitHubPostedComment, BoxError> {
        let ctx = GitHubResourceContext {
            api: self.config.api.clone(),
            credentials: self.config.credentials.clone(),
            installation_id: self.installation_id,
            owner: self.state.owner.clone(),
            repo: self.state.repo.clone(),
        };
        if self.state.conversation_kind == GitHubConversationKind::ReviewThread {
            let comment_id = required_state_number(
                self.state
                    .review_thread_root_comment_id
                    .or(self.state.review_comment_id),
                "reviewThreadRootCommentId",
            )?;
            let pull_request_number =
                required_state_number(self.state.pull_request_number, "pullRequestNumber")?;
            create_github_review_comment_reply(ctx, pull_request_number, comment_id, message).await
        } else {
            let issue_number = required_state_number(
                self.state.issue_number.or(self.state.pull_request_number),
                "issueNumber",
            )?;
            create_github_issue_comment(ctx, issue_number, message).await
        }
    }

    async fn react(&self, content: GitHubReactionContent) -> Result<(), BoxError> {
        let comment_id = if self.state.conversation_kind == GitHubConversationKind::ReviewThread {
            self.state.review_comment_id
        } else {
            self.state.triggering_comment_id
        };
        let Some(comment_id) = comment_id else {
            return Ok(());
        };
        let ctx = GitHubResourceContext {
            api: self.config.api.clone(),
            credentials: self.config.credentials.clone(),
            installation_id: self.installation_id,
            owner: self.state.owner.clone(),
            repo: self.state.repo.clone(),
        };
        let subject = if self.state.conversation_kind == GitHubConversationKind::ReviewThread {
            GitHubReactionSubject::PullRequestReviewComment
        } else {
            GitHubReactionSubject::IssueComment
        };
        create_github_reaction(ctx, comment_id, content, subject).await?;
        Ok(())
    }
}

/// Rebuilds GitHub API and thread handles from durable channel state.
pub fn build_github_binding(
    config: GitHubBindingConfig,
    state: &GitHubChannelState,
) -> (Box<dyn GitHubHandle>, Box<dyn GitHubThread>) {
    let repository = GitHubRepositoryRef {
        full_name: format!("{}/{}", state.owner, state.repo),
        id: state.repository_id,
        name: state.repo.clone(),
        owner: state.owner.clone(),
        private: false,
    };
    let installation_id = state.installation_id;

    let github: Box<dyn GitHubHandle> = Box::new(GitHubHandleImpl {
        config: config.clone(),
        installation_id,
        repository,
    });
    let thread: Box<dyn GitHubThread> = Box::new(GitHubThreadImpl {
        config,
        state: state.clone(),
        installation_id,
    });
    (github, thread)
}

fn required_state_number(value: Option<i64>, name: &str) -> Result<i64, BoxError> {
    value.ok_or_else(|| format!("githubChannel: missing {name}.").into())
}
