//! Ports eve's `public/channels/github/state.ts`.

use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::inbound::{GitHubContinuationTokenInput, github_continuation_token};
use crate::inbound_types::{
    GitHubCheckRunWebhookEvent, GitHubCheckSuiteWebhookEvent, GitHubCiEvent, GitHubCiWebhookEvent,
    GitHubConversationKind, GitHubConversationRef, GitHubIssueCommentEvent,
    GitHubIssueWebhookEvent, GitHubPullRequestReviewCommentEvent, GitHubPullRequestWebhookEvent,
    GitHubWorkflowRunWebhookEvent,
};

/// Durable, mutable per-conversation GitHub channel state, persisted as JSON.
///
/// Which fields are populated depends on `conversation_kind`: `ReviewThread` state sets
/// `review_comment_id`/`review_thread_root_comment_id`, issue and PR timeline comments set
/// `triggering_comment_id`, and issue/PR conversations set `issue_number`/`pull_request_number`.
/// See the `state_from_*` builders for the exact mapping per kind.
///
/// The checkout-derived fields (`checkout_path`, `head_sha`, `base_ref`) start `None`. The
/// default `turn.started` handler (`crate::defaults`) fills them in once it checks out the
/// repository.
///
/// Wire-critical: field names are `camelCase` on the wire (`#[serde(rename_all = "camelCase")]`)
/// to match eve's durable-state JSON shape byte-for-byte, so existing eve deployments' persisted
/// state rehydrates unchanged.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubChannelState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_queue: Option<adam_channel::prompt_queue::PromptQueueState>,
    pub base_ref: Option<String>,
    pub base_sha: Option<String>,
    pub checkout_path: Option<String>,
    pub conversation_kind: GitHubConversationKind,
    pub default_branch: Option<String>,
    pub head_ref: Option<String>,
    pub head_sha: Option<String>,
    pub installation_id: Option<i64>,
    pub issue_number: Option<i64>,
    pub owner: String,
    pub pull_request_number: Option<i64>,
    pub repo: String,
    pub repository_id: i64,
    pub review_comment_id: Option<i64>,
    pub review_thread_root_comment_id: Option<i64>,
    pub triggering_comment_id: Option<i64>,
    pub triggering_user_login: Option<String>,
}

/// Minimal receive target needed to seed GitHub channel state.
#[derive(Clone, Debug, Default)]
pub struct GitHubReceiveStateTarget {
    pub installation_id: Option<i64>,
    pub issue_number: Option<i64>,
    pub pull_request_number: Option<i64>,
}

/// Initial empty GitHub channel state.
pub fn initial_github_state() -> GitHubChannelState {
    GitHubChannelState {
        prompt_queue: None,
        base_ref: None,
        base_sha: None,
        checkout_path: None,
        conversation_kind: GitHubConversationKind::Issue,
        default_branch: None,
        head_ref: None,
        head_sha: None,
        installation_id: None,
        issue_number: None,
        owner: String::new(),
        pull_request_number: None,
        repo: String::new(),
        repository_id: 0,
        review_comment_id: None,
        review_thread_root_comment_id: None,
        triggering_comment_id: None,
        triggering_user_login: None,
    }
}

/// Builds state for an issue or PR timeline comment.
pub fn state_from_issue_comment_event(event: &GitHubIssueCommentEvent) -> GitHubChannelState {
    GitHubChannelState {
        base_ref: event.base_ref.clone(),
        base_sha: event.base_sha.clone(),
        conversation_kind: event.conversation.kind,
        default_branch: event.default_branch.clone(),
        head_ref: event.head_ref.clone(),
        head_sha: event.head_sha.clone(),
        installation_id: event.base.installation_id,
        issue_number: Some(event.comment.issue_number),
        owner: event.base.repository.owner.clone(),
        pull_request_number: event.comment.pull_request_number,
        repo: event.base.repository.name.clone(),
        repository_id: event.base.repository.id,
        triggering_comment_id: Some(event.comment.id),
        triggering_user_login: Some(event.base.sender.login.clone()),
        ..initial_github_state()
    }
}

/// Builds state for an inline pull-request review comment.
pub fn state_from_pull_request_review_comment_event(
    event: &GitHubPullRequestReviewCommentEvent,
) -> GitHubChannelState {
    GitHubChannelState {
        base_ref: event.base_ref.clone(),
        base_sha: event.base_sha.clone(),
        conversation_kind: GitHubConversationKind::ReviewThread,
        default_branch: event.default_branch.clone(),
        head_ref: event.head_ref.clone(),
        head_sha: event.head_sha.clone(),
        installation_id: event.base.installation_id,
        owner: event.base.repository.owner.clone(),
        pull_request_number: Some(event.comment.pull_request_number),
        repo: event.base.repository.name.clone(),
        repository_id: event.base.repository.id,
        review_comment_id: Some(event.comment.id),
        review_thread_root_comment_id: Some(event.comment.review_thread_root_comment_id),
        triggering_comment_id: Some(event.comment.id),
        triggering_user_login: Some(event.base.sender.login.clone()),
        ..initial_github_state()
    }
}

/// Builds state for an issue event hook dispatch.
pub fn state_from_issue_event(event: &GitHubIssueWebhookEvent) -> GitHubChannelState {
    GitHubChannelState {
        conversation_kind: GitHubConversationKind::Issue,
        installation_id: event.base.installation_id,
        issue_number: Some(event.issue.issue_number),
        owner: event.base.repository.owner.clone(),
        repo: event.base.repository.name.clone(),
        repository_id: event.base.repository.id,
        triggering_user_login: Some(event.base.sender.login.clone()),
        ..initial_github_state()
    }
}

/// Builds state for a pull-request event hook dispatch.
pub fn state_from_pull_request_event(event: &GitHubPullRequestWebhookEvent) -> GitHubChannelState {
    GitHubChannelState {
        base_ref: event.base_ref.clone(),
        base_sha: event.base_sha.clone(),
        conversation_kind: GitHubConversationKind::PullRequest,
        default_branch: event.default_branch.clone(),
        head_ref: event.head_ref.clone(),
        head_sha: event.head_sha.clone(),
        installation_id: event.base.installation_id,
        issue_number: Some(event.pull_request.pull_request_number),
        owner: event.base.repository.owner.clone(),
        pull_request_number: Some(event.pull_request.pull_request_number),
        repo: event.base.repository.name.clone(),
        repository_id: event.base.repository.id,
        triggering_user_login: Some(event.base.sender.login.clone()),
        ..initial_github_state()
    }
}

/// Builds pull-request state for a CI event hook dispatch.
pub fn state_from_ci_event(event: &GitHubCiWebhookEvent) -> GitHubChannelState {
    let ci = ci_payload(event);
    let pull_request_number = ci.pull_requests.first().copied();
    GitHubChannelState {
        conversation_kind: GitHubConversationKind::PullRequest,
        head_sha: ci.head_sha.clone(),
        installation_id: event.base().installation_id,
        issue_number: pull_request_number,
        owner: event.base().repository.owner.clone(),
        pull_request_number,
        repo: event.base().repository.name.clone(),
        repository_id: event.base().repository.id,
        triggering_user_login: Some(event.base().sender.login.clone()),
        ..initial_github_state()
    }
}

/// Builds state for proactive `receive()` calls.
pub fn state_from_receive_target(
    target: &GitHubReceiveStateTarget,
    owner: &str,
    repo: &str,
    repository_id: i64,
) -> GitHubChannelState {
    let conversation_kind = if target.pull_request_number.is_some() {
        GitHubConversationKind::PullRequest
    } else {
        GitHubConversationKind::Issue
    };
    GitHubChannelState {
        conversation_kind,
        installation_id: target.installation_id,
        issue_number: if conversation_kind == GitHubConversationKind::Issue {
            target.issue_number
        } else {
            target.pull_request_number
        },
        owner: owner.to_string(),
        pull_request_number: target.pull_request_number,
        repo: repo.to_string(),
        repository_id,
        ..initial_github_state()
    }
}

/// Reconstructs the channel-local GitHub conversation reference from state.
pub fn conversation_from_state(state: &GitHubChannelState) -> GitHubConversationRef {
    GitHubConversationRef {
        issue_number: state.issue_number,
        kind: state.conversation_kind,
        pull_request_number: state.pull_request_number,
    }
}

/// Builds the channel-local continuation token from durable state.
pub fn continuation_token_from_state(state: &GitHubChannelState) -> Result<String, BoxError> {
    github_continuation_token(GitHubContinuationTokenInput {
        conversation_kind: state.conversation_kind,
        issue_number: state.issue_number,
        pull_request_number: state.pull_request_number,
        repository_id: state.repository_id,
        review_thread_root_comment_id: state.review_thread_root_comment_id,
    })
}

fn ci_payload(event: &GitHubCiWebhookEvent) -> &GitHubCiEvent {
    match event {
        GitHubCiWebhookEvent::CheckRun(GitHubCheckRunWebhookEvent { check_run, .. }) => {
            &check_run.ci
        }
        GitHubCiWebhookEvent::CheckSuite(GitHubCheckSuiteWebhookEvent { check_suite, .. }) => {
            &check_suite.ci
        }
        GitHubCiWebhookEvent::WorkflowRun(GitHubWorkflowRunWebhookEvent {
            workflow_run, ..
        }) => &workflow_run.ci,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn initial_state_is_empty_and_defaults_to_issue_kind() {
        let state = initial_github_state();
        assert_eq!(state.conversation_kind, GitHubConversationKind::Issue);
        assert_eq!(state.issue_number, None);
        assert_eq!(state.checkout_path, None);
    }

    #[test]
    fn state_from_receive_target_picks_issue_or_pull_request_kind() {
        let issue_state = state_from_receive_target(
            &GitHubReceiveStateTarget {
                issue_number: Some(5),
                ..Default::default()
            },
            "vercel",
            "eve",
            123,
        );
        assert_eq!(issue_state.conversation_kind, GitHubConversationKind::Issue);
        assert_eq!(issue_state.issue_number, Some(5));

        let pr_state = state_from_receive_target(
            &GitHubReceiveStateTarget {
                pull_request_number: Some(7),
                ..Default::default()
            },
            "vercel",
            "eve",
            123,
        );
        assert_eq!(
            pr_state.conversation_kind,
            GitHubConversationKind::PullRequest
        );
        assert_eq!(pr_state.issue_number, Some(7));
        assert_eq!(pr_state.pull_request_number, Some(7));
    }

    #[test]
    fn continuation_token_from_state_matches_the_conversation_kind() {
        let mut state = initial_github_state();
        state.conversation_kind = GitHubConversationKind::Issue;
        state.issue_number = Some(5);
        state.repository_id = 123;
        assert_eq!(
            continuation_token_from_state(&state).unwrap(),
            "repo:123:issue:5"
        );
    }

    #[test]
    fn state_round_trips_through_camel_case_json() {
        let mut state = initial_github_state();
        state.owner = "vercel".to_string();
        state.repo = "eve".to_string();
        state.repository_id = 123;
        state.issue_number = Some(5);
        let json = serde_json::to_value(&state).unwrap();
        assert_eq!(json["repositoryId"], 123);
        assert_eq!(json["issueNumber"], 5);
        assert_eq!(json["conversationKind"], "issue");
        let round_tripped: GitHubChannelState = serde_json::from_value(json).unwrap();
        assert_eq!(round_tripped, state);
    }
}
