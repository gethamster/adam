//! Ports eve's `public/channels/github/dispatch.ts`.

use adam_channel::channel_operations::{ChannelFrom, ChannelSendOptions};
use adam_protocol::SessionAuthContext;

use crate::BoxError;
use crate::auth::GitHubBotNameResolver;
use crate::binding::{GitHubBindingConfig, build_github_binding};
use crate::github_channel::{
    GitHubChannelConfig, GitHubInboundContext, GitHubInboundResult, GitHubOnCheckRunFn,
    GitHubOnCheckSuiteFn, GitHubOnCommentFn, GitHubOnIssueFn, GitHubOnPullRequestFn,
    GitHubOnWorkflowRunFn,
};
use crate::inbound::{FormatGitHubContextBlockInput, format_github_context_block};
use crate::inbound_types::*;
use crate::pr_context::{
    GitHubPullRequestContextInput, build_github_pull_request_context, merge_github_context,
};
use crate::state::{
    GitHubChannelState, continuation_token_from_state, state_from_ci_event,
    state_from_issue_comment_event, state_from_issue_event, state_from_pull_request_event,
    state_from_pull_request_review_comment_event,
};

/// Dispatches a bot-directed issue or PR timeline comment into the runtime.
pub async fn dispatch_issue_comment(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    event: GitHubIssueCommentEvent,
    handler: &GitHubOnCommentFn,
    from: &ChannelFrom,
) {
    let resolved_bot_name = bot_name().await.unwrap_or(None);
    if is_ignored_inbound_comment(
        &event.comment.body,
        event.comment.author.as_ref(),
        resolved_bot_name.as_deref(),
    ) {
        return;
    }
    let state = state_from_issue_comment_event(&event);
    let ctx = build_inbound_context(config, &event.base, event.conversation.clone(), &state);
    let comment_url = event.comment.html_url.clone();
    let comment = to_github_comment(
        &event.comment.author,
        &event.comment.body,
        &event.comment.html_url,
        event.comment.id,
        &event.comment.raw,
        &event.comment.url,
    );
    let delivery = event.base.delivery.clone();
    let handler_result = handler(ctx, comment).await;

    dispatch_comment_turn(
        &event.comment.body,
        resolved_bot_name.as_deref(),
        comment_url.as_deref(),
        &delivery,
        handler_result,
        config,
        from,
        state,
    )
    .await;
}

/// Dispatches a bot-directed inline pull-request review comment.
pub async fn dispatch_pull_request_review_comment(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    event: GitHubPullRequestReviewCommentEvent,
    handler: &GitHubOnCommentFn,
    from: &ChannelFrom,
) {
    let resolved_bot_name = bot_name().await.unwrap_or(None);
    if is_ignored_inbound_comment(
        &event.comment.body,
        event.comment.author.as_ref(),
        resolved_bot_name.as_deref(),
    ) {
        return;
    }
    let state = state_from_pull_request_review_comment_event(&event);
    let ctx = build_inbound_context(config, &event.base, event.conversation.clone(), &state);
    let comment_url = event.comment.html_url.clone();
    let comment = to_github_comment(
        &event.comment.author,
        &event.comment.body,
        &event.comment.html_url,
        event.comment.id,
        &event.comment.raw,
        &event.comment.url,
    );
    let delivery = event.base.delivery.clone();
    let handler_result = handler(ctx, comment).await;

    dispatch_comment_turn(
        &event.comment.body,
        resolved_bot_name.as_deref(),
        comment_url.as_deref(),
        &delivery,
        handler_result,
        config,
        from,
        state,
    )
    .await;
}

/// Dispatches an opt-in issue webhook event into the runtime.
pub async fn dispatch_issue(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    event: GitHubIssueWebhookEvent,
    handler: &GitHubOnIssueFn,
    from: &ChannelFrom,
) {
    let state = state_from_issue_event(&event);
    let ctx = build_inbound_context(config, &event.base, event.conversation.clone(), &state);
    let delivery = event.base.delivery.clone();
    let message = format_issue_event_message(&event.issue);
    let handler_result = run_inbound_handler(&delivery, handler(ctx, event.issue)).await;
    dispatch_webhook_event_turn(
        bot_name,
        config,
        &event.base,
        &delivery,
        handler_result,
        &message,
        from,
        state,
    )
    .await;
}

/// Dispatches an opt-in pull-request webhook event into the runtime.
pub async fn dispatch_pull_request(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    event: GitHubPullRequestWebhookEvent,
    handler: &GitHubOnPullRequestFn,
    from: &ChannelFrom,
) {
    let state = state_from_pull_request_event(&event);
    let ctx = build_inbound_context(config, &event.base, event.conversation.clone(), &state);
    let delivery = event.base.delivery.clone();
    let message = format_pull_request_event_message(&event.pull_request);
    let handler_result = run_inbound_handler(&delivery, handler(ctx, event.pull_request)).await;
    dispatch_webhook_event_turn(
        bot_name,
        config,
        &event.base,
        &delivery,
        handler_result,
        &message,
        from,
        state,
    )
    .await;
}

/// Dispatches an opt-in check-suite webhook event into the runtime.
pub async fn dispatch_check_suite(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    event: GitHubCheckSuiteWebhookEvent,
    handler: &GitHubOnCheckSuiteFn,
    from: &ChannelFrom,
) {
    let ci = event.check_suite.ci.clone();
    let ci_id = event.check_suite.check_suite_id;
    let label = "Check suite";
    let base = event.base.clone();
    let state = state_from_ci_event(&GitHubCiWebhookEvent::CheckSuite(event.clone()));
    let ctx = build_inbound_context(config, &base, event.conversation.clone(), &state);
    dispatch_ci_event(
        bot_name,
        config,
        &base,
        &ci,
        ci_id,
        label,
        handler(ctx, event.check_suite),
        from,
        state,
    )
    .await;
}

/// Dispatches an opt-in check-run webhook event into the runtime.
pub async fn dispatch_check_run(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    event: GitHubCheckRunWebhookEvent,
    handler: &GitHubOnCheckRunFn,
    from: &ChannelFrom,
) {
    let ci = event.check_run.ci.clone();
    let ci_id = event.check_run.check_run_id;
    let label = "Check run";
    let base = event.base.clone();
    let state = state_from_ci_event(&GitHubCiWebhookEvent::CheckRun(event.clone()));
    let ctx = build_inbound_context(config, &base, event.conversation.clone(), &state);
    dispatch_ci_event(
        bot_name,
        config,
        &base,
        &ci,
        ci_id,
        label,
        handler(ctx, event.check_run),
        from,
        state,
    )
    .await;
}

/// Dispatches an opt-in workflow-run webhook event into the runtime.
pub async fn dispatch_workflow_run(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    event: GitHubWorkflowRunWebhookEvent,
    handler: &GitHubOnWorkflowRunFn,
    from: &ChannelFrom,
) {
    let ci = event.workflow_run.ci.clone();
    let ci_id = event.workflow_run.workflow_run_id;
    let label = "Workflow run";
    let base = event.base.clone();
    let state = state_from_ci_event(&GitHubCiWebhookEvent::WorkflowRun(event.clone()));
    let ctx = build_inbound_context(config, &base, event.conversation.clone(), &state);
    dispatch_ci_event(
        bot_name,
        config,
        &base,
        &ci,
        ci_id,
        label,
        handler(ctx, event.workflow_run),
        from,
        state,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_ci_event(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    base: &GitHubInboundEventBase,
    ci: &GitHubCiEvent,
    ci_id: i64,
    label: &str,
    handler_result: impl std::future::Future<Output = Result<Option<GitHubInboundResult>, BoxError>>,
    from: &ChannelFrom,
    state: GitHubChannelState,
) {
    let result = run_inbound_handler(&base.delivery, handler_result).await;
    if state.pull_request_number.is_none() {
        if result.is_some() {
            tracing::warn!(
                delivery_id = %base.delivery.id,
                event = %base.delivery.event,
                "GitHub CI event cannot dispatch without an associated pull request"
            );
        }
        return;
    }

    let message = format_ci_event_message(label, ci, ci_id);
    dispatch_webhook_event_turn(
        bot_name,
        config,
        base,
        &base.delivery,
        result,
        &message,
        from,
        state,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_webhook_event_turn(
    bot_name: &GitHubBotNameResolver,
    config: &GitHubChannelConfig,
    base: &GitHubInboundEventBase,
    delivery: &GitHubDelivery,
    handler_result: Option<GitHubInboundResult>,
    message: &str,
    from: &ChannelFrom,
    state: GitHubChannelState,
) {
    let Some(result) = handler_result else { return };
    let resolved_bot_name = bot_name().await.unwrap_or(None);

    let github_context = build_pull_request_context(config, &state, &delivery.id).await;
    let context = merge_github_context(github_context, result.context.clone());

    send_github_turn(SendGitHubTurnInput {
        auth: result.auth,
        bot_name: resolved_bot_name,
        comment_url: None,
        base,
        delivery,
        is_mentioned: None,
        message,
        context,
        from,
        state,
        title: result.title,
    })
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_comment_turn(
    body: &str,
    bot_name: Option<&str>,
    comment_url: Option<&str>,
    delivery: &GitHubDelivery,
    handler_result: Result<Option<GitHubInboundResult>, BoxError>,
    config: &GitHubChannelConfig,
    from: &ChannelFrom,
    state: GitHubChannelState,
) {
    let result = match handler_result {
        Ok(Some(result)) => result,
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(delivery_id = %delivery.id, error = %error, "GitHub inbound handler failed");
            return;
        }
    };

    let trigger = crate::inbound::extract_github_comment_trigger(body, bot_name);
    let message = trigger
        .as_ref()
        .map(|t| t.message.clone())
        .unwrap_or_else(|| body.trim().to_string());

    let github_context = build_pull_request_context(config, &state, &delivery.id).await;
    let context = merge_github_context(github_context, result.context.clone());

    let base = GitHubInboundEventBase {
        delivery: delivery.clone(),
        installation_id: state.installation_id,
        raw: Default::default(),
        repository: GitHubRepositoryRef {
            full_name: format!("{}/{}", state.owner, state.repo),
            id: state.repository_id,
            name: state.repo.clone(),
            owner: state.owner.clone(),
            private: false,
        },
        sender: GitHubUser {
            html_url: None,
            id: 0,
            login: state.triggering_user_login.clone().unwrap_or_default(),
            r#type: "User".to_string(),
            url: None,
        },
    };

    send_github_turn(SendGitHubTurnInput {
        auth: result.auth,
        bot_name: bot_name.map(str::to_string),
        comment_url,
        base: &base,
        delivery,
        is_mentioned: Some(trigger.is_some()),
        message: &message,
        context,
        from,
        state,
        title: result.title,
    })
    .await;
}

async fn run_inbound_handler(
    delivery: &GitHubDelivery,
    handler_result: impl std::future::Future<Output = Result<Option<GitHubInboundResult>, BoxError>>,
) -> Option<GitHubInboundResult> {
    match handler_result.await {
        Ok(result) => result,
        Err(error) => {
            tracing::warn!(delivery_id = %delivery.id, error = %error, "GitHub inbound handler failed");
            None
        }
    }
}

struct SendGitHubTurnInput<'a> {
    auth: Option<SessionAuthContext>,
    bot_name: Option<String>,
    comment_url: Option<&'a str>,
    base: &'a GitHubInboundEventBase,
    delivery: &'a GitHubDelivery,
    is_mentioned: Option<bool>,
    message: &'a str,
    context: Option<Vec<String>>,
    from: &'a ChannelFrom,
    state: GitHubChannelState,
    title: Option<String>,
}

async fn send_github_turn(input: SendGitHubTurnInput<'_>) {
    let context_block = format_github_context_block(FormatGitHubContextBlockInput {
        bot_name: input.bot_name.as_deref(),
        comment_url: input.comment_url,
        delivery_id: &input.delivery.id,
        head_sha: input.state.head_sha.as_deref(),
        issue_number: input.state.issue_number,
        is_mentioned: input.is_mentioned,
        pull_request_number: input.state.pull_request_number,
        repository: &input.base.repository,
        sender: &input.base.sender,
    });

    let mut all_context = vec![context_block];
    if let Some(extra) = input.context {
        all_context.extend(extra);
    }

    let result: Result<(), BoxError> = async {
        let token = continuation_token_from_state(&input.state)?;
        let source = (input.from)(&token)?;
        let state_json = serde_json::to_value(&input.state)?
            .as_object()
            .cloned()
            .unwrap_or_default();
        source
            .send(
                input.message.to_string(),
                ChannelSendOptions {
                    auth: input.auth,
                    context: Some(all_context),
                    state: Some(state_json),
                    title: input.title,
                    ..Default::default()
                },
            )
            .await?;
        Ok(())
    }
    .await;
    if let Err(error) = result {
        tracing::warn!(delivery_id = %input.delivery.id, error = %error, "GitHub delivery failed");
    }
}

async fn build_pull_request_context(
    config: &GitHubChannelConfig,
    state: &GitHubChannelState,
    delivery_id: &str,
) -> Option<Vec<String>> {
    let result = build_github_pull_request_context(GitHubPullRequestContextInput {
        api: config.api.clone(),
        base_sha: state.base_sha.clone(),
        config: config.pull_request_context.clone(),
        credentials: config.credentials.clone(),
        head_sha: state.head_sha.clone(),
        installation_id: state.installation_id,
        owner: state.owner.clone(),
        pull_request_number: state.pull_request_number,
        repo: state.repo.clone(),
    })
    .await;
    match result {
        Ok(context) => context,
        Err(error) => {
            tracing::warn!(delivery_id = %delivery_id, error = %error, "GitHub pull-request context failed — swallowed");
            None
        }
    }
}

fn build_inbound_context(
    config: &GitHubChannelConfig,
    base: &GitHubInboundEventBase,
    conversation: GitHubConversationRef,
    state: &GitHubChannelState,
) -> GitHubInboundContext {
    let (github, thread) = build_github_binding(
        GitHubBindingConfig {
            api: config.api.clone(),
            credentials: config.credentials.clone(),
        },
        state,
    );
    GitHubInboundContext {
        conversation,
        delivery: base.delivery.clone(),
        github,
        repository: base.repository.clone(),
        sender: base.sender.clone(),
        thread,
    }
}

fn to_github_comment(
    author: &Option<GitHubUser>,
    body: &str,
    html_url: &Option<String>,
    id: i64,
    raw: &serde_json::Map<String, serde_json::Value>,
    url: &Option<String>,
) -> GitHubComment {
    GitHubComment {
        author: author.clone(),
        body: body.to_string(),
        html_url: html_url.clone(),
        id,
        raw: raw.clone(),
        url: url.clone(),
    }
}

fn format_issue_event_message(event: &GitHubIssueEvent) -> String {
    let title = read_string(&event.raw, "title");
    format!(
        "Issue {}: #{}{}",
        event.action,
        event.issue_number,
        title.map(|t| format!(" {t}")).unwrap_or_default()
    )
}

fn format_pull_request_event_message(event: &GitHubPullRequestEvent) -> String {
    let title = read_string(&event.raw, "title");
    format!(
        "Pull request {}: #{}{}",
        event.action,
        event.pull_request_number,
        title.map(|t| format!(" {t}")).unwrap_or_default()
    )
}

fn format_ci_event_message(label: &str, event: &GitHubCiEvent, ci_id: i64) -> String {
    let outcome = event.conclusion.clone().or_else(|| event.status.clone());
    format!(
        "{label} {}: {ci_id}{}",
        event.action,
        outcome.map(|o| format!(" ({o})")).unwrap_or_default()
    )
}

fn is_ignored_inbound_comment(
    body: &str,
    author: Option<&GitHubUser>,
    bot_name: Option<&str>,
) -> bool {
    if body.contains("<!-- eve:github:") {
        return true;
    }
    if author.map(|a| a.r#type == "Bot").unwrap_or(false) {
        return true;
    }
    let bot_login = bot_name.map(|name| format!("{name}[bot]").to_lowercase());
    match (bot_login, author) {
        (Some(bot_login), Some(author)) if !bot_login.is_empty() => {
            author.login.to_lowercase() == bot_login
        }
        _ => false,
    }
}

fn read_string(raw: &serde_json::Map<String, serde_json::Value>, key: &str) -> Option<String> {
    raw.get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}
