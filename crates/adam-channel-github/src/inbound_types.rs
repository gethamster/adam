//! Ports eve's `public/channels/github/inbound-types.ts`.

use serde_json::Map as JsonObject;
use serde_json::Value as JsonValue;

/// GitHub conversation kinds represented by the channel state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitHubConversationKind {
    Issue,
    PullRequest,
    ReviewThread,
}

/// Stable repository identity normalized from webhook payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubRepositoryRef {
    pub full_name: String,
    pub id: i64,
    pub name: String,
    pub owner: String,
    pub private: bool,
}

/// GitHub actor metadata normalized from webhook payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubUser {
    pub html_url: Option<String>,
    pub id: i64,
    pub login: String,
    pub r#type: String,
    pub url: Option<String>,
}

/// GitHub webhook delivery metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubDelivery {
    pub event: String,
    pub hook_id: Option<String>,
    pub id: String,
}

/// Channel-local conversation reference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubConversationRef {
    pub issue_number: Option<i64>,
    pub kind: GitHubConversationKind,
    pub pull_request_number: Option<i64>,
}

/// Normalized GitHub comment handed to the `onComment` hook. Covers issue and PR timeline
/// comments and inline review comments alike; `ctx.conversation.kind` distinguishes them.
#[derive(Clone, Debug)]
pub struct GitHubComment {
    pub author: Option<GitHubUser>,
    pub body: String,
    pub html_url: Option<String>,
    pub id: i64,
    pub raw: JsonObject<String, JsonValue>,
    pub url: Option<String>,
}

/// Normalized issue/PR timeline comment.
#[derive(Clone, Debug)]
pub struct GitHubIssueComment {
    pub author: Option<GitHubUser>,
    pub body: String,
    pub html_url: Option<String>,
    pub id: i64,
    pub issue_number: i64,
    pub pull_request_number: Option<i64>,
    pub raw: JsonObject<String, JsonValue>,
    pub url: Option<String>,
}

/// Normalized inline pull-request review comment.
#[derive(Clone, Debug)]
pub struct GitHubPullRequestReviewComment {
    pub author: Option<GitHubUser>,
    pub body: String,
    pub html_url: Option<String>,
    pub id: i64,
    pub in_reply_to_id: Option<i64>,
    pub pull_request_number: i64,
    pub raw: JsonObject<String, JsonValue>,
    pub review_thread_root_comment_id: i64,
    pub url: Option<String>,
}

/// Normalized issue event payload.
#[derive(Clone, Debug)]
pub struct GitHubIssueEvent {
    pub action: String,
    pub issue_number: i64,
    pub raw: JsonObject<String, JsonValue>,
}

/// Normalized pull-request event payload.
#[derive(Clone, Debug)]
pub struct GitHubPullRequestEvent {
    pub action: String,
    pub head_sha: Option<String>,
    pub pull_request_number: i64,
    pub raw: JsonObject<String, JsonValue>,
}

/// GitHub App identity attached to CI webhook payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubAppRef {
    pub slug: Option<String>,
}

/// Common fields normalized from GitHub CI webhook payloads.
#[derive(Clone, Debug)]
pub struct GitHubCiEvent {
    pub action: String,
    pub app: GitHubAppRef,
    pub conclusion: Option<String>,
    pub head_sha: Option<String>,
    pub pull_requests: Vec<i64>,
    pub raw: JsonObject<String, JsonValue>,
    pub status: Option<String>,
}

/// Normalized `check_suite` webhook payload.
#[derive(Clone, Debug)]
pub struct GitHubCheckSuiteEvent {
    pub ci: GitHubCiEvent,
    pub check_suite_id: i64,
}

/// Normalized `check_run` webhook payload.
#[derive(Clone, Debug)]
pub struct GitHubCheckRunEvent {
    pub ci: GitHubCiEvent,
    pub check_run_id: i64,
}

/// Normalized `workflow_run` webhook payload.
#[derive(Clone, Debug)]
pub struct GitHubWorkflowRunEvent {
    pub ci: GitHubCiEvent,
    pub workflow_run_id: i64,
}

/// Normalized payload accepted by one of the GitHub CI event hooks.
#[derive(Clone, Debug)]
pub enum GitHubCiPayload {
    CheckRun(GitHubCheckRunEvent),
    CheckSuite(GitHubCheckSuiteEvent),
    WorkflowRun(GitHubWorkflowRunEvent),
}

impl GitHubCiPayload {
    pub fn ci(&self) -> &GitHubCiEvent {
        match self {
            GitHubCiPayload::CheckRun(event) => &event.ci,
            GitHubCiPayload::CheckSuite(event) => &event.ci,
            GitHubCiPayload::WorkflowRun(event) => &event.ci,
        }
    }

    pub fn id(&self) -> i64 {
        match self {
            GitHubCiPayload::CheckRun(event) => event.check_run_id,
            GitHubCiPayload::CheckSuite(event) => event.check_suite_id,
            GitHubCiPayload::WorkflowRun(event) => event.workflow_run_id,
        }
    }
}

/// Fields shared by every parsed GitHub webhook event.
#[derive(Clone, Debug)]
pub struct GitHubInboundEventBase {
    pub delivery: GitHubDelivery,
    pub installation_id: Option<i64>,
    pub raw: JsonObject<String, JsonValue>,
    pub repository: GitHubRepositoryRef,
    pub sender: GitHubUser,
}

#[derive(Clone, Debug)]
pub struct GitHubIssueCommentEvent {
    pub base: GitHubInboundEventBase,
    pub action: String,
    pub base_ref: Option<String>,
    pub base_sha: Option<String>,
    pub comment: GitHubIssueComment,
    pub conversation: GitHubConversationRef,
    pub default_branch: Option<String>,
    pub head_ref: Option<String>,
    pub head_sha: Option<String>,
}

#[derive(Clone, Debug)]
pub struct GitHubPullRequestReviewCommentEvent {
    pub base: GitHubInboundEventBase,
    pub action: String,
    pub base_ref: Option<String>,
    pub base_sha: Option<String>,
    pub comment: GitHubPullRequestReviewComment,
    pub conversation: GitHubConversationRef,
    pub default_branch: Option<String>,
    pub head_ref: Option<String>,
    pub head_sha: Option<String>,
}

#[derive(Clone, Debug)]
pub struct GitHubIssueWebhookEvent {
    pub base: GitHubInboundEventBase,
    pub action: String,
    pub conversation: GitHubConversationRef,
    pub issue: GitHubIssueEvent,
}

#[derive(Clone, Debug)]
pub struct GitHubPullRequestWebhookEvent {
    pub base: GitHubInboundEventBase,
    pub action: String,
    pub base_ref: Option<String>,
    pub base_sha: Option<String>,
    pub conversation: GitHubConversationRef,
    pub default_branch: Option<String>,
    pub head_ref: Option<String>,
    pub head_sha: Option<String>,
    pub pull_request: GitHubPullRequestEvent,
}

#[derive(Clone, Debug)]
pub struct GitHubCheckSuiteWebhookEvent {
    pub base: GitHubInboundEventBase,
    pub check_suite: GitHubCheckSuiteEvent,
    pub conversation: GitHubConversationRef,
}

#[derive(Clone, Debug)]
pub struct GitHubCheckRunWebhookEvent {
    pub base: GitHubInboundEventBase,
    pub check_run: GitHubCheckRunEvent,
    pub conversation: GitHubConversationRef,
}

#[derive(Clone, Debug)]
pub struct GitHubWorkflowRunWebhookEvent {
    pub base: GitHubInboundEventBase,
    pub conversation: GitHubConversationRef,
    pub workflow_run: GitHubWorkflowRunEvent,
}

/// Parsed CI webhook envelopes consumed by the GitHub channel.
#[derive(Clone, Debug)]
pub enum GitHubCiWebhookEvent {
    CheckRun(GitHubCheckRunWebhookEvent),
    CheckSuite(GitHubCheckSuiteWebhookEvent),
    WorkflowRun(GitHubWorkflowRunWebhookEvent),
}

impl GitHubCiWebhookEvent {
    pub fn base(&self) -> &GitHubInboundEventBase {
        match self {
            GitHubCiWebhookEvent::CheckRun(event) => &event.base,
            GitHubCiWebhookEvent::CheckSuite(event) => &event.base,
            GitHubCiWebhookEvent::WorkflowRun(event) => &event.base,
        }
    }

    pub fn conversation(&self) -> &GitHubConversationRef {
        match self {
            GitHubCiWebhookEvent::CheckRun(event) => &event.conversation,
            GitHubCiWebhookEvent::CheckSuite(event) => &event.conversation,
            GitHubCiWebhookEvent::WorkflowRun(event) => &event.conversation,
        }
    }

    pub fn payload(&self) -> GitHubCiPayload {
        match self {
            GitHubCiWebhookEvent::CheckRun(event) => {
                GitHubCiPayload::CheckRun(event.check_run.clone())
            }
            GitHubCiWebhookEvent::CheckSuite(event) => {
                GitHubCiPayload::CheckSuite(event.check_suite.clone())
            }
            GitHubCiWebhookEvent::WorkflowRun(event) => {
                GitHubCiPayload::WorkflowRun(event.workflow_run.clone())
            }
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            GitHubCiWebhookEvent::CheckRun(_) => "check_run",
            GitHubCiWebhookEvent::CheckSuite(_) => "check_suite",
            GitHubCiWebhookEvent::WorkflowRun(_) => "workflow_run",
        }
    }
}

/// Parsed GitHub webhook event shape consumed by the channel.
#[derive(Clone, Debug)]
pub enum GitHubInboundEvent {
    Ping(GitHubInboundEventBase),
    IssueComment(GitHubIssueCommentEvent),
    Issues(GitHubIssueWebhookEvent),
    PullRequest(GitHubPullRequestWebhookEvent),
    PullRequestReviewComment(GitHubPullRequestReviewCommentEvent),
    CheckSuite(GitHubCheckSuiteWebhookEvent),
    CheckRun(GitHubCheckRunWebhookEvent),
    WorkflowRun(GitHubWorkflowRunWebhookEvent),
}

impl GitHubInboundEvent {
    pub fn base(&self) -> &GitHubInboundEventBase {
        match self {
            GitHubInboundEvent::Ping(base) => base,
            GitHubInboundEvent::IssueComment(event) => &event.base,
            GitHubInboundEvent::Issues(event) => &event.base,
            GitHubInboundEvent::PullRequest(event) => &event.base,
            GitHubInboundEvent::PullRequestReviewComment(event) => &event.base,
            GitHubInboundEvent::CheckSuite(event) => &event.base,
            GitHubInboundEvent::CheckRun(event) => &event.base,
            GitHubInboundEvent::WorkflowRun(event) => &event.base,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            GitHubInboundEvent::Ping(_) => "ping",
            GitHubInboundEvent::IssueComment(_) => "issue_comment",
            GitHubInboundEvent::Issues(_) => "issues",
            GitHubInboundEvent::PullRequest(_) => "pull_request",
            GitHubInboundEvent::PullRequestReviewComment(_) => "pull_request_review_comment",
            GitHubInboundEvent::CheckSuite(_) => "check_suite",
            GitHubInboundEvent::CheckRun(_) => "check_run",
            GitHubInboundEvent::WorkflowRun(_) => "workflow_run",
        }
    }
}

/// Parsed mention trigger for a bot-directed GitHub comment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubCommentTrigger {
    pub message: String,
    pub token: String,
}
