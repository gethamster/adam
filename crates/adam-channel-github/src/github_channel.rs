//! Ports eve's `public/channels/github/githubChannel.ts`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_channel::channel_operations::ChannelSendOptions;
use adam_channel::compiled_channel::Channel;
use adam_channel::define_channel::{
    ChannelContext, ChannelDefinition, ChannelEvents, define_channel,
};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::post;
use adam_protocol::{SessionAuthContext, TurnPolicy};
use http::StatusCode;

use crate::BoxError;
use crate::api::{GitHubApiOptions, GitHubResourceContext, get_github_repository};
use crate::auth::{
    CreateGitHubBotNameResolverInput, GitHubBotName, GitHubBotNameResolver,
    GitHubChannelCredentials, create_github_bot_name_resolver,
};
use crate::binding::{GitHubBindingConfig, GitHubHandle, GitHubThread, build_github_binding};
use crate::constants::GITHUB_CHANNEL_DEFAULT_ROUTE;
use crate::defaults::{
    GitHubDefaultDispatchOptions, GitHubDefaultEventOptions, create_default_events,
    default_on_comment,
};
use crate::dispatch::{
    dispatch_check_run, dispatch_check_suite, dispatch_issue, dispatch_issue_comment,
    dispatch_pull_request, dispatch_pull_request_review_comment, dispatch_workflow_run,
};
use crate::inbound::{ParseGitHubWebhookEventInput, parse_github_webhook_event};
use crate::inbound_types::*;
use crate::pr_context::GitHubPullRequestContextConfig;
use crate::state::{
    GitHubChannelState, GitHubReceiveStateTarget, continuation_token_from_state,
    conversation_from_state, initial_github_state, state_from_receive_target,
};
use crate::verify::{GitHubVerifyOptions, GitHubWebhookVerifier, verify_github_request};

/// Target accepted by `receive(github, { target })` for proactive sessions. Requires `owner`,
/// `repo`, and exactly one of `issue_number` or `pull_request_number`; supplying both numbers or
/// neither is rejected.
#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubReceiveTarget {
    pub initial_message: Option<String>,
    pub installation_id: Option<i64>,
    pub issue_number: Option<i64>,
    pub owner: String,
    pub pull_request_number: Option<i64>,
    /// Optional shortcut that avoids a repository metadata API call.
    pub repository_id: Option<i64>,
    pub repo: String,
}

/// Optional acknowledgement progress surfaces for GitHub conversations.
#[derive(Clone, Debug, Default)]
pub struct GitHubProgressConfig {
    pub reactions: Option<bool>,
}

/// Pre-dispatch GitHub context passed to inbound hooks.
pub struct GitHubInboundContext {
    pub conversation: GitHubConversationRef,
    pub delivery: GitHubDelivery,
    pub github: Box<dyn GitHubHandle>,
    pub repository: GitHubRepositoryRef,
    pub sender: GitHubUser,
    pub thread: Box<dyn GitHubThread>,
}

/// Channel-owned GitHub context rebuilt from persisted channel state, and passed as the `C` type
/// parameter of `ChannelContext<C>` to every event handler.
pub struct GitHubChannelContext {
    pub conversation: GitHubConversationRef,
    pub github: Box<dyn GitHubHandle>,
    pub repository: GitHubRepositoryRef,
    pub thread: Box<dyn GitHubThread>,
    /// Snapshot of the durable state at the start of this step. `defaults::create_default_events`
    /// writes checkout results back through `ChannelContext::state` (the raw JSON), not through
    /// this snapshot.
    pub state: GitHubChannelState,
}

/// Event-handler GitHub context, including continuation routing.
pub type GitHubEventContext = ChannelContext<GitHubChannelContext>;

/// Result of a GitHub inbound hook. `None` acknowledges without dispatching; `Some` dispatches.
/// `context` strings are added as `role: "user"` messages before the dispatched turn.
#[derive(Clone, Default)]
pub struct GitHubInboundResult {
    pub auth: Option<SessionAuthContext>,
    pub context: Option<Vec<String>>,
    /// Overrides the workflow run title without changing the message sent to the model.
    pub title: Option<String>,
}

/// Return type of GitHub inbound hooks.
pub type GitHubInboundResultFuture =
    Pin<Box<dyn Future<Output = Result<Option<GitHubInboundResult>, BoxError>> + Send>>;

/// `onComment` hook type.
pub type GitHubOnCommentFn =
    Arc<dyn Fn(GitHubInboundContext, GitHubComment) -> GitHubInboundResultFuture + Send + Sync>;
/// `onIssue` hook type.
pub type GitHubOnIssueFn =
    Arc<dyn Fn(GitHubInboundContext, GitHubIssueEvent) -> GitHubInboundResultFuture + Send + Sync>;
/// `onPullRequest` hook type.
pub type GitHubOnPullRequestFn = Arc<
    dyn Fn(GitHubInboundContext, GitHubPullRequestEvent) -> GitHubInboundResultFuture + Send + Sync,
>;
/// `onCheckSuite` hook type.
pub type GitHubOnCheckSuiteFn = Arc<
    dyn Fn(GitHubInboundContext, GitHubCheckSuiteEvent) -> GitHubInboundResultFuture + Send + Sync,
>;
/// `onCheckRun` hook type.
pub type GitHubOnCheckRunFn = Arc<
    dyn Fn(GitHubInboundContext, GitHubCheckRunEvent) -> GitHubInboundResultFuture + Send + Sync,
>;
/// `onWorkflowRun` hook type.
pub type GitHubOnWorkflowRunFn = Arc<
    dyn Fn(GitHubInboundContext, GitHubWorkflowRunEvent) -> GitHubInboundResultFuture + Send + Sync,
>;

/// Configuration for [`github_channel`].
#[derive(Clone, Default)]
pub struct GitHubChannelConfig {
    pub api: Option<GitHubApiOptions>,
    /// The name the channel answers to in `@mentions`, supplied directly or resolved lazily on
    /// first use inside request handling. Falls back to the credentials' `app_slug`.
    pub bot_name: Option<GitHubBotName>,
    pub credentials: Option<GitHubChannelCredentials>,
    /// Restricts signed webhooks to one installation (`vercel/chat#1043`). Without this
    /// setting the channel retains its existing multi-installation behavior.
    pub installation_id: Option<i64>,
    pub events: ChannelEvents<GitHubChannelContext>,
    pub progress: Option<GitHubProgressConfig>,
    pub pull_request_context: Option<GitHubPullRequestContextConfig>,
    pub route: Option<String>,
    /// Policy for accepted messages that arrive while a turn is active.
    pub turn_policy: Option<TurnPolicy>,

    /// Invoked for every `@mention` of the bot in an issue/PR timeline comment or an inline
    /// review comment; `ctx.conversation.kind` distinguishes the surface. Return `Some(result)`
    /// to dispatch or `None` to ignore. Replaces the default mention gate.
    pub on_comment: Option<GitHubOnCommentFn>,
    /// Opt-in handler for `check_suite` webhook events. There is no default dispatch. A
    /// dispatched turn is anchored to the first associated pull request.
    pub on_check_suite: Option<GitHubOnCheckSuiteFn>,
    /// Opt-in handler for `check_run` webhook events. There is no default dispatch.
    pub on_check_run: Option<GitHubOnCheckRunFn>,
    /// Opt-in handler for `issues` webhook events. There is no default dispatch.
    pub on_issue: Option<GitHubOnIssueFn>,
    /// Opt-in handler for `pull_request` webhook events. There is no default dispatch.
    pub on_pull_request: Option<GitHubOnPullRequestFn>,
    /// Opt-in handler for `workflow_run` webhook events. There is no default dispatch.
    pub on_workflow_run: Option<GitHubOnWorkflowRunFn>,
}

/// Concrete return type of [`github_channel`].
pub type GitHubChannel = Channel;

/// GitHub channel factory for GitHub App webhooks and proactive comments.
pub fn github_channel(config: GitHubChannelConfig) -> GitHubChannel {
    try_github_channel(config).unwrap_or_else(|error| panic!("{error}"))
}

/// [`github_channel`] returning configuration errors instead of panicking.
pub fn try_github_channel(config: GitHubChannelConfig) -> Result<GitHubChannel, BoxError> {
    if config
        .installation_id
        .is_some_and(|id| !(1..=crate::installation_scope::MAX_INSTALLATION_ID).contains(&id))
    {
        return Err("githubChannel: installation_id must be a positive safe integer".into());
    }
    let bot_name: GitHubBotNameResolver =
        create_github_bot_name_resolver(CreateGitHubBotNameResolverInput {
            bot_name: config.bot_name.clone(),
            credentials: config.credentials.clone(),
            env: effective_env(config.api.as_ref()),
        });
    let dispatch_options = GitHubDefaultDispatchOptions {
        bot_name: Some(bot_name.clone()),
    };
    let default_events = create_default_events(GitHubDefaultEventOptions {
        api: config.api.clone(),
        bot_name: Some(bot_name.clone()),
        credentials: config.credentials.clone(),
        progress: config.progress.clone(),
    });
    let merged_events = merge_channel_events(default_events, config.events.clone());

    let config = Arc::new(config);
    let route = config
        .route
        .clone()
        .unwrap_or_else(|| GITHUB_CHANNEL_DEFAULT_ROUTE.to_string());
    let turn_policy = config.turn_policy;

    let mut definition =
        ChannelDefinition::<GitHubChannelContext>::new(vec![post(route, {
            let config = config.clone();
            let bot_name = bot_name.clone();
            let dispatch_options = dispatch_options.clone();
            move |request: ChannelRequest, args| {
                let config = config.clone();
                let bot_name = bot_name.clone();
                let dispatch_options = dispatch_options.clone();
                async move {
                    handle_webhook_route(request, args, config, bot_name, dispatch_options).await
                }
            }
        })])
        .state(initial_github_state())
        .kind_hint("github")
        .events(merged_events)
        .context({
            let config = config.clone();
            move |state, _session| build_channel_context(&config, &state)
        })
        .receive({
            let config = config.clone();
            move |input, receive_ctx| {
                let config = config.clone();
                async move { handle_receive(input, receive_ctx, config).await }
            }
        });
    if let Some(policy) = turn_policy {
        definition = definition.turn_policy(policy);
    }

    Ok(define_channel(definition))
}

fn build_channel_context(
    config: &GitHubChannelConfig,
    state: &adam_channel::adapter_context::SharedAdapterState,
) -> Result<GitHubChannelContext, BoxError> {
    let raw = state.lock().clone();
    let typed: GitHubChannelState = serde_json::from_value(serde_json::Value::Object(raw))
        .map_err(|error| -> BoxError {
            format!("githubChannel: invalid channel state: {error}").into()
        })?;
    let (github, thread) = build_github_binding(
        GitHubBindingConfig {
            api: config.api.clone(),
            credentials: config.credentials.clone(),
        },
        &typed,
    );
    let repository = github.repository().clone();
    Ok(GitHubChannelContext {
        conversation: conversation_from_state(&typed),
        github,
        repository,
        thread,
        state: typed,
    })
}

async fn handle_webhook_route(
    request: ChannelRequest,
    args: adam_channel::routes::RouteHandlerArgs,
    config: Arc<GitHubChannelConfig>,
    bot_name: GitHubBotNameResolver,
    dispatch_options: GitHubDefaultDispatchOptions,
) -> Result<ChannelResponse, BoxError> {
    let raw_body = String::from_utf8_lossy(&request.body).into_owned();
    let verify_options = GitHubVerifyOptions {
        webhook_secret: config
            .credentials
            .as_ref()
            .and_then(|c| c.webhook_secret.clone()),
        webhook_verifier: config
            .credentials
            .as_ref()
            .and_then(|c| c.webhook_verifier.clone())
            as Option<GitHubWebhookVerifier>,
        env: effective_env(config.api.as_ref()),
    };
    let verified_body = match verify_github_request(&request, raw_body, &verify_options).await {
        Ok(body) => body,
        Err(error) => {
            tracing::warn!(error = %error, "github inbound verification failed");
            return Ok(ChannelResponse::text(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
            ));
        }
    };

    let missing_headers = missing_github_webhook_headers(&request.headers);
    let event = match parse_github_webhook_event(ParseGitHubWebhookEventInput {
        body: &verified_body,
        content_type: request.header("content-type"),
        headers: &request.headers,
    }) {
        Ok(event) => event,
        Err(error) => {
            tracing::warn!(error = %error, "inbound GitHub body is not valid JSON");
            return Ok(json_ok(true));
        }
    };

    let Some(event) = event else {
        if !missing_headers.is_empty() {
            tracing::warn!(
                ?missing_headers,
                "GitHub webhook ignored because standard headers were missing"
            );
        }
        return Ok(json_ok(true));
    };
    // A valid HMAC authenticates the GitHub app, not the configured installation. Inspect the
    // raw value too so a string or fractional ID cannot disappear during normalization.
    if let Some(expected) = config.installation_id
        && event_will_dispatch(&event, &config)
        && let Some(received) = event
            .base()
            .raw
            .get("installation")
            .and_then(|i| i.get("id"))
        && !received.is_null()
        && crate::installation_scope::installation_id(received) != Some(expected)
    {
        return Ok(ChannelResponse::text(
            StatusCode::NOT_FOUND,
            "Unknown installation",
        ));
    }
    if !missing_headers.is_empty() {
        tracing::warn!(
            delivery_id = %event.base().delivery.id,
            event = %event.base().delivery.event,
            ?missing_headers,
            repository = %event.base().repository.full_name,
            "GitHub webhook missing standard headers; inferred metadata from payload"
        );
    }

    match event {
        GitHubInboundEvent::Ping(_) => return Ok(json_ok_no_ignore()),
        GitHubInboundEvent::IssueComment(event) if event.action == "created" => {
            let config = config.clone();
            let bot_name = bot_name.clone();
            let dispatch_options = dispatch_options.clone();
            let from = args.from.clone();
            args.wait_until(async move {
                let handler = config
                    .on_comment
                    .clone()
                    .unwrap_or_else(|| default_comment_handler(dispatch_options));
                dispatch_issue_comment(&bot_name, &config, event, &handler, &from).await;
            });
            return Ok(json_ok_no_ignore());
        }
        GitHubInboundEvent::PullRequestReviewComment(event) if event.action == "created" => {
            let config = config.clone();
            let bot_name = bot_name.clone();
            let dispatch_options = dispatch_options.clone();
            let from = args.from.clone();
            args.wait_until(async move {
                let handler = config
                    .on_comment
                    .clone()
                    .unwrap_or_else(|| default_comment_handler(dispatch_options));
                dispatch_pull_request_review_comment(&bot_name, &config, event, &handler, &from)
                    .await;
            });
            return Ok(json_ok_no_ignore());
        }
        GitHubInboundEvent::Issues(event) => {
            if let Some(handler) = config.on_issue.clone() {
                let config = config.clone();
                let bot_name = bot_name.clone();
                let from = args.from.clone();
                args.wait_until(async move {
                    dispatch_issue(&bot_name, &config, event, &handler, &from).await;
                });
                return Ok(json_ok_no_ignore());
            }
        }
        GitHubInboundEvent::PullRequest(event) => {
            if let Some(handler) = config.on_pull_request.clone() {
                let config = config.clone();
                let bot_name = bot_name.clone();
                let from = args.from.clone();
                args.wait_until(async move {
                    dispatch_pull_request(&bot_name, &config, event, &handler, &from).await;
                });
                return Ok(json_ok_no_ignore());
            }
        }
        GitHubInboundEvent::CheckSuite(event) => {
            if let Some(handler) = config.on_check_suite.clone() {
                let config = config.clone();
                let bot_name = bot_name.clone();
                let from = args.from.clone();
                args.wait_until(async move {
                    dispatch_check_suite(&bot_name, &config, event, &handler, &from).await;
                });
                return Ok(json_ok_no_ignore());
            }
        }
        GitHubInboundEvent::CheckRun(event) => {
            if let Some(handler) = config.on_check_run.clone() {
                let config = config.clone();
                let bot_name = bot_name.clone();
                let from = args.from.clone();
                args.wait_until(async move {
                    dispatch_check_run(&bot_name, &config, event, &handler, &from).await;
                });
                return Ok(json_ok_no_ignore());
            }
        }
        GitHubInboundEvent::WorkflowRun(event) => {
            if let Some(handler) = config.on_workflow_run.clone() {
                let config = config.clone();
                let bot_name = bot_name.clone();
                let from = args.from.clone();
                args.wait_until(async move {
                    dispatch_workflow_run(&bot_name, &config, event, &handler, &from).await;
                });
                return Ok(json_ok_no_ignore());
            }
        }
        _ => {}
    }

    Ok(json_ok(true))
}

// Preserve ACK-only events while enforcing the same boundary for native opt-in hooks too.
fn event_will_dispatch(event: &GitHubInboundEvent, config: &GitHubChannelConfig) -> bool {
    match event {
        GitHubInboundEvent::IssueComment(event) => event.action == "created",
        GitHubInboundEvent::PullRequestReviewComment(event) => event.action == "created",
        GitHubInboundEvent::Issues(_) => config.on_issue.is_some(),
        GitHubInboundEvent::PullRequest(_) => config.on_pull_request.is_some(),
        GitHubInboundEvent::CheckSuite(_) => config.on_check_suite.is_some(),
        GitHubInboundEvent::CheckRun(_) => config.on_check_run.is_some(),
        GitHubInboundEvent::WorkflowRun(_) => config.on_workflow_run.is_some(),
        GitHubInboundEvent::Ping(_) => false,
    }
}

fn default_comment_handler(
    options: GitHubDefaultDispatchOptions,
) -> crate::github_channel::GitHubOnCommentFn {
    Arc::new(move |ctx, comment| {
        let options = options.clone();
        Box::pin(async move { default_on_comment(&ctx, &comment, &options).await })
    })
}

async fn handle_receive(
    input: adam_channel::compiled_channel::ReceiveInput,
    receive_ctx: adam_channel::channel_operations::ChannelReceiveContext,
    config: Arc<GitHubChannelConfig>,
) -> Result<adam_channel::Delivery, BoxError> {
    adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())?;
    let target: GitHubReceiveTarget = input.target_as()?;
    if target.owner.trim().is_empty() || target.repo.trim().is_empty() {
        return Err("githubChannel().receive requires target.owner and target.repo.".into());
    }
    let destination_count = [
        target.issue_number.is_some(),
        target.pull_request_number.is_some(),
    ]
    .into_iter()
    .filter(|v| *v)
    .count();
    if destination_count != 1 {
        return Err(
            "githubChannel().receive requires exactly one of issueNumber or pullRequestNumber."
                .into(),
        );
    }

    let repository_id = match target.repository_id {
        Some(id) => id,
        None => {
            get_github_repository(
                GitHubResourceContext {
                    api: config.api.clone(),
                    credentials: config.credentials.clone(),
                    installation_id: target.installation_id,
                    owner: target.owner.clone(),
                    repo: target.repo.clone(),
                },
                None,
            )
            .await?
            .id
        }
    };

    let state = state_from_receive_target(
        &GitHubReceiveStateTarget {
            installation_id: target.installation_id,
            issue_number: target.issue_number,
            pull_request_number: target.pull_request_number,
        },
        &target.owner,
        &target.repo,
        repository_id,
    );

    if let Some(initial_message) = &target.initial_message {
        let (_github, thread) = build_github_binding(
            GitHubBindingConfig {
                api: config.api.clone(),
                credentials: config.credentials.clone(),
            },
            &state,
        );
        thread.post(initial_message).await?;
    }

    let token = continuation_token_from_state(&state)?;
    let source = receive_ctx.from(&token)?;
    let state_json = serde_json::to_value(&state)?
        .as_object()
        .cloned()
        .unwrap_or_default();
    source
        .send_delivery(
            input.message,
            ChannelSendOptions {
                context: input.context,
                history: input.history,
                title: input.title,
                auth: input.auth,
                idempotency_key: input.idempotency_key,
                output_schema: input.output_schema,
                state: Some(state_json),
                ..Default::default()
            },
        )
        .await
}

/// The environment seam to use for `GITHUB_APP_ID` / `GITHUB_APP_PRIVATE_KEY` /
/// `GITHUB_WEBHOOK_SECRET` / `GITHUB_APP_SLUG` fallbacks: the one carried by `config.api` when
/// set (so callers can inject a fake for tests), else the real process environment.
fn effective_env(api: Option<&GitHubApiOptions>) -> crate::env::SharedEnv {
    api.map(|api| api.env.clone())
        .unwrap_or_else(crate::env::process_env)
}

fn missing_github_webhook_headers(headers: &http::HeaderMap) -> Vec<&'static str> {
    ["x-github-event", "x-github-delivery"]
        .into_iter()
        .filter(|name| {
            headers
                .get(*name)
                .and_then(|v| v.to_str().ok())
                .map(|v| v.trim().is_empty())
                .unwrap_or(true)
        })
        .collect()
}

fn json_ok(ignored: bool) -> ChannelResponse {
    ChannelResponse::json(
        StatusCode::OK,
        &serde_json::json!({ "ignored": ignored, "ok": true }),
    )
}

fn json_ok_no_ignore() -> ChannelResponse {
    ChannelResponse::json(StatusCode::OK, &serde_json::json!({ "ok": true }))
}

/// Merges channel-generated built-in events with caller-supplied `events`: a handler supplied in
/// `override_events` replaces the built-in for that key rather than running alongside it.
fn merge_channel_events(
    default: ChannelEvents<GitHubChannelContext>,
    override_events: ChannelEvents<GitHubChannelContext>,
) -> ChannelEvents<GitHubChannelContext> {
    ChannelEvents {
        approval_candidate: override_events
            .approval_candidate
            .or(default.approval_candidate),
        approval_settled: override_events
            .approval_settled
            .or(default.approval_settled),
        context_cleared: override_events.context_cleared.or(default.context_cleared),
        compaction_requested: override_events
            .compaction_requested
            .or(default.compaction_requested),
        compaction_completed: override_events
            .compaction_completed
            .or(default.compaction_completed),
        turn_started: override_events.turn_started.or(default.turn_started),
        actions_requested: override_events
            .actions_requested
            .or(default.actions_requested),
        action_partial: override_events.action_partial.or(default.action_partial),
        action_result: override_events.action_result.or(default.action_result),
        message_completed: override_events
            .message_completed
            .or(default.message_completed),
        message_appended: override_events
            .message_appended
            .or(default.message_appended),
        reasoning_appended: override_events
            .reasoning_appended
            .or(default.reasoning_appended),
        reasoning_completed: override_events
            .reasoning_completed
            .or(default.reasoning_completed),
        input_requested: override_events.input_requested.or(default.input_requested),
        input_resolved: override_events.input_resolved.or(default.input_resolved),
        turn_failed: override_events.turn_failed.or(default.turn_failed),
        turn_completed: override_events.turn_completed.or(default.turn_completed),
        turn_cancelled: override_events.turn_cancelled.or(default.turn_cancelled),
        session_waiting: override_events.session_waiting.or(default.session_waiting),
        authorization_required: override_events
            .authorization_required
            .or(default.authorization_required),
        authorization_completed: override_events
            .authorization_completed
            .or(default.authorization_completed),
        session_failed: override_events.session_failed.or(default.session_failed),
        session_completed: override_events
            .session_completed
            .or(default.session_completed),
    }
}

#[cfg(test)]
#[path = "github_route_tests.rs"]
mod github_route_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_a_channel_with_the_default_route() {
        let channel = github_channel(GitHubChannelConfig::default());
        assert_eq!(
            channel.route_signature().unwrap(),
            format!("POST {GITHUB_CHANNEL_DEFAULT_ROUTE}")
        );
    }

    /// Wire-critical: durable adapter state persisted by existing eve GitHub-channel
    /// deployments is keyed by the adapter kind string `"github"`; the channel must keep
    /// answering to it.
    #[test]
    fn adapter_kind_stays_github_for_wire_compatibility() {
        let channel = github_channel(GitHubChannelConfig::default());
        assert_eq!(channel.adapter.kind, "github");
    }

    #[test]
    fn honors_a_custom_route() {
        let channel = github_channel(GitHubChannelConfig {
            route: Some("/custom/github".to_string()),
            ..Default::default()
        });
        assert_eq!(channel.route_signature().unwrap(), "POST /custom/github");
    }
}
