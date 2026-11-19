//! Ports eve's `public/channels/github/defaults.ts`.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::define_channel::{ChannelContext, ChannelEvents};
use adam_definitions::context::SessionContext;
use adam_protocol::{AuthAttributeValue, SessionAuthContext};

use crate::BoxError;
use crate::api::GitHubApiOptions;
use crate::auth::{GitHubBotNameResolver, GitHubChannelCredentials};
use crate::checkout::{
    GitHubCheckoutInput, checkout_current_if_clean, checkout_for_native_event,
    recover_checkout_session, retire_checkout_session,
};
use crate::github_channel::{
    GitHubChannelContext, GitHubInboundContext, GitHubInboundResult, GitHubProgressConfig,
};
use crate::inbound::should_dispatch_github_comment;
use crate::inbound_types::GitHubComment;
use crate::limits::{GITHUB_COMMENT_BODY_MAX_LENGTH, split_github_comment_body};

/// Projects a GitHub webhook actor into an eve [`SessionAuthContext`]. Sets `principal_id` to
/// `github:<sender.id>`, `principal_type` to `"service"` for bot senders and `"user"` otherwise,
/// and copies conversation and repository metadata into `attributes`. Reuse it when composing a
/// custom `on_comment` hook.
pub fn default_github_auth(ctx: &GitHubInboundContext) -> SessionAuthContext {
    let sender = &ctx.sender;
    let mut attributes = BTreeMap::new();
    attributes.insert(
        "conversation_kind".to_string(),
        AuthAttributeValue::One(conversation_kind_str(ctx.conversation.kind).to_string()),
    );
    attributes.insert(
        "delivery_id".to_string(),
        AuthAttributeValue::One(ctx.delivery.id.clone()),
    );
    attributes.insert(
        "installation_id".to_string(),
        AuthAttributeValue::One(
            ctx.github
                .installation_id()
                .map(|id| id.to_string())
                .unwrap_or_default(),
        ),
    );
    attributes.insert(
        "issue_number".to_string(),
        AuthAttributeValue::One(
            ctx.conversation
                .issue_number
                .map(|n| n.to_string())
                .unwrap_or_default(),
        ),
    );
    attributes.insert(
        "pull_request_number".to_string(),
        AuthAttributeValue::One(
            ctx.conversation
                .pull_request_number
                .map(|n| n.to_string())
                .unwrap_or_default(),
        ),
    );
    attributes.insert(
        "repository".to_string(),
        AuthAttributeValue::One(ctx.repository.full_name.clone()),
    );
    attributes.insert(
        "repository_id".to_string(),
        AuthAttributeValue::One(ctx.repository.id.to_string()),
    );
    attributes.insert(
        "user_login".to_string(),
        AuthAttributeValue::One(sender.login.clone()),
    );
    attributes.insert(
        "user_type".to_string(),
        AuthAttributeValue::One(sender.r#type.clone()),
    );

    SessionAuthContext {
        attributes,
        authenticator: "github-webhook".to_string(),
        issuer: Some(format!("github:{}", ctx.repository.owner)),
        principal_id: format!("github:{}", sender.id),
        principal_type: if sender.r#type == "Bot" {
            "service".to_string()
        } else {
            "user".to_string()
        },
        subject: Some(sender.login.clone()),
    }
}

fn conversation_kind_str(kind: crate::inbound_types::GitHubConversationKind) -> &'static str {
    use crate::inbound_types::GitHubConversationKind::*;
    match kind {
        Issue => "issue",
        PullRequest => "pull_request",
        ReviewThread => "review_thread",
    }
}

/// Options used by the built-in GitHub comment dispatch hook.
#[derive(Clone, Default)]
pub struct GitHubDefaultDispatchOptions {
    pub bot_name: Option<GitHubBotNameResolver>,
}

/// Default comment hook: dispatch only when the comment `@mention`s the bot.
pub async fn default_on_comment(
    ctx: &GitHubInboundContext,
    comment: &GitHubComment,
    options: &GitHubDefaultDispatchOptions,
) -> Result<Option<GitHubInboundResult>, BoxError> {
    let bot_name = match &options.bot_name {
        Some(resolver) => resolver().await?,
        None => None,
    };
    if !should_dispatch_github_comment(&comment.body, comment.author.as_ref(), bot_name.as_deref())
    {
        return Ok(None);
    }
    Ok(Some(GitHubInboundResult {
        auth: Some(default_github_auth(ctx)),
        context: None,
        title: None,
    }))
}

/// Options used by built-in GitHub event handlers.
#[derive(Clone, Default)]
pub struct GitHubDefaultEventOptions {
    pub api: Option<GitHubApiOptions>,
    pub bot_name: Option<GitHubBotNameResolver>,
    pub credentials: Option<GitHubChannelCredentials>,
    pub progress: Option<GitHubProgressConfig>,
}

/// Builds GitHub's built-in event handlers for acknowledgement and terminal output.
pub fn create_default_events(
    options: GitHubDefaultEventOptions,
) -> ChannelEvents<GitHubChannelContext> {
    let checkout_options = options.clone();
    let progress_reactions = options
        .progress
        .as_ref()
        .and_then(|p| p.reactions)
        .unwrap_or(true);

    ChannelEvents::default()
        .turn_started({
            let checkout_options = checkout_options.clone();
            move |_event,
                  channel: ChannelContext<GitHubChannelContext>,
                  ctx: Arc<dyn SessionContext>| {
                let checkout_options = checkout_options.clone();
                async move {
                    if progress_reactions
                        && let Err(error) = channel
                            .channel
                            .thread
                            .react(crate::api::GitHubReactionContent::Eyes)
                            .await
                    {
                        tracing::warn!(error = %error, "GitHub reaction failed — swallowed");
                    }
                    checkout_repository_for_turn(&channel, ctx.as_ref(), &checkout_options).await?;
                    Ok(())
                }
            }
        })
        .message_completed(
            |event, channel: ChannelContext<GitHubChannelContext>, _ctx| async move {
                use adam_protocol::AssistantStepFinishReason;
                if event.finish_reason == AssistantStepFinishReason::ToolCalls {
                    return Ok(());
                }
                let Some(message) = event.message else {
                    return Ok(());
                };
                post_comment_chunks(&channel, &message).await
            },
        )
        .input_requested({
            let options = checkout_options.clone();
            move |_, channel: ChannelContext<GitHubChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .input_resolved({
            let options = checkout_options.clone();
            move |_, channel: ChannelContext<GitHubChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .approval_candidate({
            let options = checkout_options.clone();
            move |_, channel: ChannelContext<GitHubChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .approval_settled({
            let options = checkout_options.clone();
            move |_, channel: ChannelContext<GitHubChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .session_waiting({
            let options = checkout_options.clone();
            move |_, channel: ChannelContext<GitHubChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .context_cleared(
            |_, channel: ChannelContext<GitHubChannelContext>, _| async move {
                adam_channel::prompt_queue::clear(&channel.state);
                Ok(())
            },
        )
        .session_failed(
            |event, channel: ChannelContext<GitHubChannelContext>| async move {
                adam_channel::prompt_queue::clear(&channel.state);
                retire_checkout_session(&channel.session.id());
                let hint = format_error_hint(&event.message);
                let error_id = extract_error_id(event.details.as_ref());
                let mut lines = vec![
                    format!("This session could not recover from an error{hint}."),
                    String::new(),
                    "Start a new comment to continue.".to_string(),
                ];
                if let Some(error_id) = error_id {
                    lines.push(String::new());
                    lines.push(format!("Error id: {error_id}"));
                }
                post_failure(&channel, &lines.join("\n")).await
            },
        )
        .session_completed(|_, channel, _| async move {
            adam_channel::prompt_queue::clear(&channel.state);
            retire_checkout_session(&channel.session.id());
            Ok(())
        })
        .turn_failed(
            |event, channel: ChannelContext<GitHubChannelContext>, _ctx| async move {
                let hint = format_error_hint(&event.message);
                let error_id = extract_error_id(event.details.as_ref());
                let mut lines = vec![
                    format!("I hit an error while handling your request{hint}."),
                    String::new(),
                    "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
                ];
                if let Some(error_id) = error_id {
                    lines.push(String::new());
                    lines.push(format!("Error id: {error_id}"));
                }
                post_failure(&channel, &lines.join("\n")).await
            },
        )
}

fn render_input_request(request: &adam_protocol::InputRequest) -> String {
    let mut lines = vec![request.prompt.clone()];
    if let Some(options) = &request.options
        && !options.is_empty()
    {
        lines.push(String::new());
        for (index, option) in options.iter().enumerate() {
            let description = option
                .description
                .as_deref()
                .map(|d| format!(" - {d}"))
                .unwrap_or_default();
            lines.push(format!("{}. {}{description}", index + 1, option.label));
        }
    }
    if request.allow_freeform == Some(true) {
        lines.push(String::new());
        lines.push("You can also reply with a custom answer.".to_string());
    }
    lines.join("\n")
}

// The default on_comment hook only dispatches comments that @mention the bot, so a prompt
// without this instruction invites replies that are silently ignored.
fn render_reply_instruction(
    requests: &[adam_protocol::InputRequest],
    bot_name: Option<&str>,
) -> Option<String> {
    let name = bot_name?.trim();
    if name.is_empty() {
        return None;
    }
    let first_option = requests
        .iter()
        .find(|request| request.options.as_ref().is_some_and(|o| !o.is_empty()))
        .and_then(|request| request.options.as_ref().and_then(|o| o.first()));
    let example = first_option
        .map(|o| o.label.as_str())
        .unwrap_or("<your answer>");
    Some(format!(
        "Answer by mentioning me in a reply, e.g. `@{name} {example}`."
    ))
}

async fn checkout_repository_for_turn(
    channel: &ChannelContext<GitHubChannelContext>,
    ctx: &dyn SessionContext,
    options: &GitHubDefaultEventOptions,
) -> Result<(), BoxError> {
    let session_id = ctx.session().id.clone();
    recover_checkout_session(&session_id).await?;
    let state = &channel.channel.state;
    let input = GitHubCheckoutInput {
        api: options.api.clone(),
        credentials: options.credentials.clone(),
        owner: Some(state.owner.clone()),
        installation_id: state.installation_id,
        repo: Some(state.repo.clone()),
        head_sha: state.head_sha.clone(),
        head_ref: state.head_ref.clone(),
        base_ref: state.base_ref.clone(),
        base_sha: state.base_sha.clone(),
        default_branch: state.default_branch.clone(),
        pull_request_number: state.pull_request_number,
        ..Default::default()
    };
    let checkout = match checkout_current_if_clean(&channel.ctx, &session_id, input.clone()).await {
        Ok(checkout) => checkout,
        Err(_) => checkout_for_native_event(&channel.ctx, &session_id, input).await?,
    };
    let mut patch = channel.state.lock();
    patch.insert(
        "checkoutPath".into(),
        serde_json::Value::String(checkout.path),
    );
    patch.insert("headSha".into(), serde_json::Value::String(checkout.sha));
    patch.insert(
        "baseRef".into(),
        checkout
            .base_ref
            .map(serde_json::Value::String)
            .unwrap_or(serde_json::Value::Null),
    );
    Ok(())
}

/// The prompt path retains each actual acknowledged chunk; final replies keep their own path.
async fn refresh_prompt(
    channel: &ChannelContext<GitHubChannelContext>,
    options: &GitHubDefaultEventOptions,
) -> Result<(), BoxError> {
    let state: crate::state::GitHubChannelState =
        serde_json::from_value(adam_protocol::JsonValue::Object(channel.state_snapshot()))?;
    let target_present =
        if state.conversation_kind == crate::inbound_types::GitHubConversationKind::ReviewThread {
            state
                .review_thread_root_comment_id
                .or(state.review_comment_id)
                .is_some()
                && state.pull_request_number.is_some()
        } else {
            state.issue_number.or(state.pull_request_number).is_some()
        };
    if !target_present {
        // The same required target check in the thread binding would reject before dispatch.
        return Ok(());
    }
    // Resolve display-only configuration before recording an outbound attempt.
    let bot_name = match &options.bot_name {
        Some(resolver) => resolver().await.unwrap_or(None),
        None => None,
    };
    adam_channel::prompt_queue::refresh(channel, |show| async move {
        let request = show.request();
        let mut body = render_input_request(request);
        if let Some(instruction) =
            render_reply_instruction(std::slice::from_ref(request), bot_name.as_deref())
        {
            body.push_str("\n\n");
            body.push_str(&instruction);
        }
        for (index, chunk) in split_github_comment_body(&body, GITHUB_COMMENT_BODY_MAX_LENGTH)
            .into_iter()
            .enumerate()
            .skip(show.acknowledged_chunks())
        {
            match channel.channel.thread.post(&chunk).await {
                Ok(comment) if comment.id > 0 => {
                    show.acknowledge_chunk(index, comment.id.to_string())?
                }
                Ok(_) => return Err("GitHub prompt acknowledgement is unavailable".into()),
                Err(error)
                    if error
                        .downcast_ref::<crate::api::GitHubApiError>()
                        .is_some_and(|error| error.status == 422) =>
                {
                    return Ok(adam_channel::prompt_queue::PromptShowOutcome::NotShown);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(adam_channel::prompt_queue::PromptShowOutcome::Shown)
    })
    .await
}

async fn post_comment_chunks(
    channel: &ChannelContext<GitHubChannelContext>,
    body: &str,
) -> Result<(), BoxError> {
    for chunk in split_github_comment_body(body, GITHUB_COMMENT_BODY_MAX_LENGTH) {
        channel.channel.thread.post(&chunk).await?;
    }
    Ok(())
}

async fn post_failure(
    channel: &ChannelContext<GitHubChannelContext>,
    message: &str,
) -> Result<(), BoxError> {
    post_comment_chunks(channel, message).await
}

/// Renders the `<error hint>` suffix appended after an error message, e.g. `" (rate limited)"`.
/// eve derives this from `#internal/logging.js`'s `formatErrorHint`, which is outside the
/// `github/*.ts` scope this crate ports; this is a narrow, self-contained equivalent: empty
/// unless `message` carries extra detail beyond a bare code.
fn format_error_hint(message: &str) -> String {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        String::new()
    } else {
        format!(": {trimmed}")
    }
}

/// Extracts a stable error id from failure `details`, mirroring eve's `extractErrorId`.
fn extract_error_id(details: Option<&adam_protocol::JsonObject>) -> Option<String> {
    details?
        .get("errorId")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}
