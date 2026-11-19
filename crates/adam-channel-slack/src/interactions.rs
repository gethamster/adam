//! Slack interactivity wire handling (`public/channels/slack/interactions.ts`).
//!
//! Decodes and authorizes framework HITL responses, opens freeform modals inline before Slack's
//! trigger expires, and forwards user-owned actions, shortcuts and slash commands to their
//! authored hooks.

use std::sync::Arc;

use adam_channel::channel_operations::{ChannelFrom, ChannelResolveSession};
use adam_channel::http::ChannelResponse;
use adam_channel::inactive_prompt::{INACTIVE_REQUEST_NOTICE, is_unanswerable_response_error};
use adam_protocol::{JsonObject, JsonValue, parse_input_response};
use http::StatusCode;
use serde_json::json;

use crate::api::{
    SlackBotTokenContext, SlackTransport, SlackWorkspaceHandleInput, build_slack_binding,
    build_slack_workspace_handle, resolve_slack_bot_token, slack_continuation_token,
};
use crate::auth::{SlackAuthContextInput, build_slack_auth_context};
use crate::chat_adapter_slack::webhook::{
    SlackBlockActionsPayload, SlackViewSubmissionPayload, SlackWebhookParseOptions,
    SlackWebhookPayload, parse_slack_webhook_body,
};
use crate::hitl::{
    HITL_FREEFORM_MODAL_ACTION_ID, HITL_FREEFORM_MODAL_BLOCK_ID, HITL_FREEFORM_MODAL_CALLBACK_ID,
    HitlFreeformModalMetadata, build_freeform_modal_view, decode_freeform_hitl_action_id,
    derive_hitl_response, is_freeform_action, is_hitl_action,
};
use crate::inbound_content::read_slack_text_object;
use crate::input_response::{authorize_input_response, slack_responder_state_patch};
use crate::interaction_cards::{
    retire_inactive_freeform_card, retire_inactive_hitl_card, update_answered_freeform_card,
    update_answered_hitl_card,
};
use crate::session_operations::{BindSlackSessionOperationsInput, bind_slack_session_operations};
use crate::slack_channel::{
    SlackChannelConfig, SlackInputResponseHandler, SlackInputResponseSubmission,
    SlackInteractionAction, SlackInteractionContext, SlackInteractionUser, SlackShortcut,
    SlackShortcutContext, SlackShortcutMessage,
};
use crate::slash_command::{WaitUntil, dispatch_slash_command};
use crate::{BoxError, BoxFuture};

/// Decoded view of a Slack `block_actions` payload.
#[derive(Clone, Debug, PartialEq)]
pub struct ParsedBlockActionsPayload {
    /// The clicked components.
    pub actions: Vec<SlackInteractionAction>,
    /// Slack channel id.
    pub channel_id: String,
    /// Workspace whose app installation supplies credentials.
    pub installation_team_id: Option<String>,
    /// Thread root ts.
    pub thread_ts: String,
    /// Actor/content workspace.
    pub team_id: Option<String>,
    /// The full block list off the clicked message, preserved on the answered-card update so the
    /// original prompt stays visible after the interactive controls are stripped.
    pub message_blocks: Vec<JsonValue>,
}

/// Channel-supplied dependencies for [`handle_interaction_post`].
#[derive(Clone)]
pub struct InteractionHandlerDeps {
    /// The channel configuration.
    pub config: SlackChannelConfig,
    /// The effective HITL admission hook (the authored one, or adam's default).
    pub on_input_response: SlackInputResponseHandler,
}

/// Request-scoped operations handed to [`handle_interaction_post`].
#[derive(Clone)]
pub struct InteractionRouteContext {
    /// Binds a channel-local address to its current-owner operations.
    pub from: ChannelFrom,
    /// Snapshots the session owning a channel-local address.
    pub resolve_session: ChannelResolveSession,
    /// Keeps detached work alive after the webhook is acknowledged.
    pub wait_until: WaitUntil,
}

/// Decodes a Slack `block_actions` payload. Returns `None` for payloads that do not carry the
/// channel/thread metadata the handler needs.
pub fn parse_block_actions_payload(
    body: &SlackBlockActionsPayload,
) -> Option<ParsedBlockActionsPayload> {
    let channel_id = body.channel_id.clone()?;
    let thread_ts = body.thread_ts.clone()?;
    if channel_id.is_empty() || thread_ts.is_empty() {
        return None;
    }

    Some(ParsedBlockActionsPayload {
        actions: body
            .actions
            .iter()
            .map(|action| SlackInteractionAction {
                action_id: action.action_id.clone(),
                value: action.value.clone(),
                block_id: action.block_id.clone(),
                selected_option_value: action.selected_option_value.clone(),
                message_ts: body.message_ts.clone(),
                label: action.label.clone(),
                user: SlackInteractionUser {
                    id: action
                        .user
                        .as_ref()
                        .map(|user| user.id.clone())
                        .unwrap_or_else(|| body.user_id.clone()),
                    username: action.user.as_ref().and_then(|user| user.username.clone()),
                    name: action.user.as_ref().and_then(|user| user.name.clone()),
                },
            })
            .collect(),
        channel_id,
        installation_team_id: read_installation_team_id(&body.raw),
        thread_ts,
        team_id: body
            .user
            .as_ref()
            .and_then(|user| user.team_id.clone())
            .or_else(|| body.team_id.clone()),
        message_blocks: body.message_blocks.clone(),
    })
}

fn find_prompt_blocks(blocks: &[JsonValue]) -> Vec<JsonValue> {
    let mut prompt_blocks = Vec::new();
    for block in blocks {
        let Some(block) = block.as_object() else {
            continue;
        };
        match block.get("type").and_then(JsonValue::as_str) {
            Some("actions") => break,
            Some("section") | Some("context") | Some("divider") | Some("image") => {
                prompt_blocks.push(JsonValue::Object(block.clone()));
            }
            _ => {}
        }
    }
    prompt_blocks
}

fn read_prompt_text_from_blocks(blocks: &[JsonValue]) -> Option<String> {
    let prompt = find_prompt_blocks(blocks).into_iter().next()?;
    let text = read_slack_text_object(prompt.as_object().and_then(|block| block.get("text")));
    Some(text).filter(|text| !text.is_empty())
}

/// `readInstallationTeamId(value)`.
///
/// Slack Connect modal submissions put the installation workspace on the nested view, so it wins
/// over the workspace that submitted the view.
pub fn read_installation_team_id(value: &JsonObject) -> Option<String> {
    let view = value.get("view").and_then(JsonValue::as_object);
    let team = value.get("team").and_then(JsonValue::as_object);
    let user = value.get("user").and_then(JsonValue::as_object);
    let candidates = [
        view.and_then(|view| view.get("app_installed_team_id")),
        value.get("app_installed_team_id"),
        team.and_then(|team| team.get("id")),
        user.and_then(|user| user.get("team_id")),
        view.and_then(|view| view.get("team_id")),
    ];
    candidates
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_str)
        .find(|value| !value.is_empty())
        .map(str::to_string)
}

/// Entry point for Slack's form-encoded interactivity endpoint.
///
/// Routes `view_submission` payloads to the freeform-answer flow, intercepts "Type your answer"
/// button clicks to open a modal, resolves framework HITL clicks through `on_input_response` to
/// the parked session, forwards other block actions to `config.on_interaction`, shortcuts to
/// `config.on_shortcut`, and slash commands to `config.on_slash_command`.
pub async fn handle_interaction_post(
    raw_body: &str,
    ctx: &InteractionRouteContext,
    deps: &InteractionHandlerDeps,
) -> ChannelResponse {
    let ack = || ChannelResponse::text(StatusCode::OK, "ok");
    let empty_ack = || ChannelResponse::new(StatusCode::OK);

    let payload = match parse_slack_webhook_body(
        raw_body,
        &SlackWebhookParseOptions {
            content_type: Some("application/x-www-form-urlencoded".to_string()),
        },
    ) {
        Ok(payload) => payload,
        Err(_) => {
            tracing::warn!("failed to parse Slack interaction payload");
            return ack();
        }
    };

    match payload {
        SlackWebhookPayload::ViewSubmission(payload) => {
            handle_view_submission(&payload, ctx, deps).await
        }
        SlackWebhookPayload::SlashCommand(payload) => {
            dispatch_slash_command(&payload, &ctx.wait_until, &deps.config);
            empty_ack()
        }
        SlackWebhookPayload::Unsupported { kind, raw } => {
            if let Some(shortcut) = parse_shortcut_payload(&raw) {
                dispatch_shortcut(shortcut, read_installation_team_id(&raw), ctx, deps);
                return empty_ack();
            }
            tracing::warn!(payload_type = %kind, "unsupported Slack interaction payload ignored");
            ack()
        }
        SlackWebhookPayload::BlockActions(payload) => {
            handle_block_actions(&payload, ctx, deps).await
        }
        other => {
            tracing::warn!(
                payload_type = other_kind(&other),
                "unsupported Slack interaction payload ignored"
            );
            ack()
        }
    }
}

fn other_kind(payload: &SlackWebhookPayload) -> &'static str {
    match payload {
        SlackWebhookPayload::UrlVerification { .. } => "url_verification",
        SlackWebhookPayload::AppMention(_) => "app_mention",
        SlackWebhookPayload::DirectMessage(_) => "direct_message",
        SlackWebhookPayload::BlockActions(_) => "block_actions",
        SlackWebhookPayload::ViewSubmission(_) => "view_submission",
        SlackWebhookPayload::SlashCommand(_) => "slash_command",
        SlackWebhookPayload::Unsupported { .. } => "unsupported",
    }
}

async fn handle_block_actions(
    payload: &SlackBlockActionsPayload,
    ctx: &InteractionRouteContext,
    deps: &InteractionHandlerDeps,
) -> ChannelResponse {
    let ack = ChannelResponse::text(StatusCode::OK, "ok");
    if crate::sign_in_cancel::dispatch(&payload.raw, ctx) {
        return ack;
    }
    let Some(interaction) = parse_block_actions_payload(payload) else {
        return ack;
    };

    if let Some(freeform_action) = interaction
        .actions
        .iter()
        .find(|action| is_freeform_action(&action.action_id))
    {
        open_freeform_modal(&payload.raw, &interaction, freeform_action, deps).await;
        return ack;
    }

    let hitl_actions: Vec<_> = interaction
        .actions
        .iter()
        .filter_map(|action| {
            derive_hitl_response(&crate::hitl::SlackHitlAction {
                action_id: action.action_id.clone(),
                value: action.value.clone(),
                selected_option_value: action.selected_option_value.clone(),
            })
            .map(|derived| (action.clone(), derived))
        })
        .collect();

    if let Some((first_action, first_derived)) = hitl_actions.first() {
        let submission = SlackInputResponseSubmission::BlockActions {
            actions: hitl_actions
                .iter()
                .map(|(action, _)| action.clone())
                .collect(),
            input_responses: hitl_actions
                .iter()
                .map(|(_, derived)| derived.response.clone())
                .collect(),
            message_ts: first_action.message_ts.clone(),
            user: first_action.user.clone(),
        };
        let route = first_derived.route.clone();
        let deps = deps.clone();
        let from = ctx.from.clone();
        let interaction = interaction.clone();
        (ctx.wait_until)(Box::pin(async move {
            dispatch_block_input_responses(&from, &deps, &interaction, route, submission).await;
        }));
    }

    if let Some(on_interaction) = deps.config.on_interaction.clone() {
        let custom_actions: Vec<_> = interaction
            .actions
            .iter()
            .filter(|action| !is_hitl_action(&action.action_id))
            .cloned()
            .collect();
        if let Some(actor) = custom_actions.first().map(|action| action.user.clone()) {
            let binding = build_slack_binding(crate::api::SlackBindingInput {
                bot_token: deps.config.credentials.bot_token.clone(),
                channel_id: interaction.channel_id.clone(),
                thread_ts: interaction.thread_ts.clone(),
                installation_team_id: interaction.installation_team_id.clone(),
                team_id: interaction.team_id.clone(),
                transport: deps.config.transport.clone(),
                ..Default::default()
            });
            let mut state = JsonObject::new();
            state.insert(
                "channelId".to_string(),
                JsonValue::String(interaction.channel_id.clone()),
            );
            state.insert(
                "installationTeamId".to_string(),
                optional_string(interaction.installation_team_id.clone()),
            );
            state.insert(
                "teamId".to_string(),
                optional_string(interaction.team_id.clone()),
            );
            state.insert(
                "threadTs".to_string(),
                JsonValue::String(interaction.thread_ts.clone()),
            );
            state.insert(
                "triggeringUserId".to_string(),
                JsonValue::String(actor.id.clone()),
            );
            match bind_slack_session_operations(BindSlackSessionOperationsInput {
                address: slack_continuation_token(&interaction.channel_id, &interaction.thread_ts),
                default_auth: Some(build_slack_auth_context(SlackAuthContextInput {
                    channel_id: interaction.channel_id.clone(),
                    installation_team_id: interaction.installation_team_id.clone(),
                    team_id: interaction.team_id.clone(),
                    thread_ts: interaction.thread_ts.clone(),
                    user_id: actor.id.clone(),
                    user_name: actor.display_name(),
                    ..Default::default()
                })),
                from: ctx.from.clone(),
                resolve_session: ctx.resolve_session.clone(),
                state,
            }) {
                Ok(operations) => {
                    let slack_ctx = SlackInteractionContext {
                        thread: binding.thread.clone(),
                        slack: binding.slack.clone(),
                        operations,
                    };
                    for action in custom_actions {
                        let on_interaction = on_interaction.clone();
                        let slack_ctx = slack_ctx.clone();
                        (ctx.wait_until)(Box::pin(async move {
                            if let Err(error) = on_interaction(action, slack_ctx).await {
                                tracing::error!(error = %error, "custom interaction handler failed");
                            }
                        }));
                    }
                }
                Err(error) => {
                    tracing::error!(error = %error, "custom interaction handler failed");
                }
            }
        }
    }

    ack
}

fn optional_string(value: Option<String>) -> JsonValue {
    match value {
        Some(value) => JsonValue::String(value),
        None => JsonValue::Null,
    }
}

/// Normalizes Slack's two shortcut payload variants.
pub fn parse_shortcut_payload(raw: &JsonObject) -> Option<SlackShortcut> {
    let payload_type = raw.get("type").and_then(JsonValue::as_str)?;
    if payload_type != "message_action" && payload_type != "shortcut" {
        return None;
    }

    let callback_id = read_required_string(raw.get("callback_id"))?;
    let trigger_id = read_required_string(raw.get("trigger_id"))?;
    let user_block = raw.get("user").and_then(JsonValue::as_object);
    let user_id = read_required_string(user_block.and_then(|user| user.get("id")))?;

    let team_block = raw.get("team").and_then(JsonValue::as_object);
    let team_id = read_optional_string(user_block.and_then(|user| user.get("team_id")))
        .or_else(|| read_optional_string(team_block.and_then(|team| team.get("id"))));
    let user = SlackInteractionUser {
        id: user_id,
        username: read_optional_string(user_block.and_then(|user| user.get("username"))),
        name: read_optional_string(user_block.and_then(|user| user.get("name"))),
    };

    if payload_type == "shortcut" {
        return Some(SlackShortcut::Shortcut {
            callback_id,
            trigger_id,
            user,
            team_id,
        });
    }

    let channel_block = raw.get("channel").and_then(JsonValue::as_object);
    let message_block = raw.get("message").and_then(JsonValue::as_object)?;
    let channel_id = read_required_string(channel_block.and_then(|channel| channel.get("id")))?;
    let message_ts = read_required_string(message_block.get("ts"))?;

    Some(SlackShortcut::MessageAction {
        callback_id,
        trigger_id,
        user,
        team_id,
        channel_id,
        message: SlackShortcutMessage {
            text: message_block
                .get("text")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            ts: message_ts,
            thread_ts: read_optional_string(message_block.get("thread_ts")),
            user_id: read_optional_string(message_block.get("user")),
        },
        response_url: read_optional_string(raw.get("response_url")),
    })
}

fn read_required_string(value: Option<&JsonValue>) -> Option<String> {
    value
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn read_optional_string(value: Option<&JsonValue>) -> Option<String> {
    read_required_string(value)
}

fn dispatch_shortcut(
    shortcut: SlackShortcut,
    installation_team_id: Option<String>,
    ctx: &InteractionRouteContext,
    deps: &InteractionHandlerDeps,
) {
    let Some(on_shortcut) = deps.config.on_shortcut.clone() else {
        tracing::warn!(
            shortcut_type = shortcut.type_name(),
            "Slack shortcut ignored because on_shortcut is not configured"
        );
        return;
    };

    let shortcut_ctx = SlackShortcutContext {
        slack: build_slack_workspace_handle(SlackWorkspaceHandleInput {
            bot_token: deps.config.credentials.bot_token.clone(),
            installation_team_id,
            team_id: shortcut.team_id().map(str::to_string),
            transport: deps.config.transport.clone(),
        }),
    };
    (ctx.wait_until)(Box::pin(async move {
        if let Err(error) = on_shortcut(shortcut, shortcut_ctx).await {
            tracing::error!(error = %error, "shortcut handler failed");
        }
    }));
}

async fn dispatch_block_input_responses(
    from: &ChannelFrom,
    deps: &InteractionHandlerDeps,
    interaction: &ParsedBlockActionsPayload,
    route: Option<crate::hitl::SlackHitlRoute>,
    submission: SlackInputResponseSubmission,
) {
    let channel_id = route
        .as_ref()
        .map(|route| route.channel_id.clone())
        .unwrap_or_else(|| interaction.channel_id.clone());
    let thread_ts = route
        .as_ref()
        .map(|route| route.thread_ts.clone())
        .unwrap_or_else(|| interaction.thread_ts.clone());

    let Some(result) = authorize_input_response(
        &channel_id,
        deps,
        interaction.installation_team_id.clone(),
        &submission,
        interaction.team_id.clone(),
        &thread_ts,
    )
    .await
    else {
        return;
    };

    let source = match from(&slack_continuation_token(&channel_id, &thread_ts)) {
        Ok(source) => source,
        Err(error) => {
            tracing::error!(error = %error, "HITL interaction delivery failed");
            return;
        }
    };
    let responded = source
        .respond(
            submission.input_responses().to_vec(),
            adam_channel::channel_operations::ChannelRespondOptions {
                auth: result.auth.clone(),
                state: Some(slack_responder_state_patch(
                    &submission,
                    result.auth.as_ref(),
                )),
                ..Default::default()
            },
        )
        .await;
    if let Err(error) = responded {
        if is_unanswerable_response_error(error.as_ref()) {
            let retirement = retire_inactive_hitl_card(interaction, deps);
            let notice = post_inactive_notice(
                &interaction.channel_id,
                &interaction.thread_ts,
                &submission.user().id,
                interaction.installation_team_id.clone(),
                interaction.team_id.clone(),
                deps,
            );
            let (retired, _) = futures::join!(retirement, notice);
            if let Err(error) = retired {
                tracing::error!(%error, "inactive Slack prompt edit failed");
            }
        } else {
            tracing::error!(error = %error, "HITL interaction delivery failed");
        }
        return;
    }

    let SlackInputResponseSubmission::BlockActions { actions, .. } = &submission else {
        return;
    };
    // Tool approvals settle through `approval.settled`, which owns the answered-card update.
    if actions.iter().any(|action| {
        derive_hitl_response(&crate::hitl::SlackHitlAction {
            action_id: action.action_id.clone(),
            value: action.value.clone(),
            selected_option_value: action.selected_option_value.clone(),
        })
        .and_then(|derived| derived.kind)
        .is_some()
    }) {
        return;
    }

    if let Err(error) = update_answered_hitl_card(interaction, deps).await {
        tracing::error!(error = %error, "HITL answered-card update failed");
    }
}

async fn open_freeform_modal(
    payload: &JsonObject,
    interaction: &ParsedBlockActionsPayload,
    freeform_action: &SlackInteractionAction,
    deps: &InteractionHandlerDeps,
) {
    let Some(trigger_id) = payload
        .get("trigger_id")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())
    else {
        tracing::warn!("freeform button click missing trigger_id — cannot open modal");
        return;
    };

    let Some(decoded) = decode_freeform_hitl_action_id(&freeform_action.action_id) else {
        tracing::warn!("freeform button click carries invalid metadata");
        return;
    };
    if decoded.request_id.is_empty() {
        tracing::warn!("freeform button click missing requestId");
        return;
    }
    let Some(message_ts) = freeform_action
        .message_ts
        .clone()
        .filter(|ts| !ts.is_empty())
    else {
        tracing::warn!("freeform button click missing messageTs");
        return;
    };

    let channel_id = decoded
        .route
        .as_ref()
        .map(|route| route.channel_id.clone())
        .unwrap_or_else(|| interaction.channel_id.clone());
    let thread_ts = decoded
        .route
        .as_ref()
        .map(|route| route.thread_ts.clone())
        .unwrap_or_else(|| interaction.thread_ts.clone());
    let metadata = HitlFreeformModalMetadata {
        continuation_token: slack_continuation_token(&channel_id, &thread_ts),
        channel_id,
        installation_team_id: interaction.installation_team_id.clone(),
        message_channel_id: Some(interaction.channel_id.clone()),
        thread_ts,
        message_ts,
        request_id: decoded.request_id.clone(),
    };

    let prompt = read_prompt_text_from_blocks(&interaction.message_blocks);
    let view = build_freeform_modal_view(&metadata, prompt.as_deref());
    let token = match resolve_slack_bot_token(
        deps.config.credentials.bot_token.as_ref(),
        &SlackBotTokenContext::new(interaction.installation_team_id.clone()),
        &deps.config.transport.env,
    )
    .await
    {
        Ok(token) => token,
        Err(error) => {
            tracing::error!(error = %error, "Slack views.open could not resolve a bot token");
            return;
        }
    };

    match post_slack_json(
        &deps.config.transport,
        &token,
        "views.open",
        &json!({ "trigger_id": trigger_id, "view": view }),
    )
    .await
    {
        Ok(status) if !status.is_success() => {
            tracing::error!(
                status = status.as_u16(),
                "Slack views.open returned non-2xx"
            );
        }
        Ok(_) => {}
        Err(error) => {
            tracing::error!(error = %error, "Slack views.open returned non-2xx");
        }
    }
}

/// POSTs `body` as JSON to one Slack Web API method.
///
/// eve's `views.open` and `chat.update` interaction paths call `fetch` directly with a JSON body
/// rather than going through the form-encoded client, so the port keeps that shape.
pub async fn post_slack_json(
    transport: &SlackTransport,
    token: &str,
    operation: &str,
    body: &JsonValue,
) -> Result<StatusCode, BoxError> {
    let url = format!("{}/{operation}", transport.base_url.trim_end_matches('/'));
    let response = transport
        .client
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json; charset=utf-8")
        .body(serde_json::to_vec(body)?)
        .send()
        .await?;
    Ok(StatusCode::from_u16(response.status().as_u16())?)
}

async fn handle_view_submission(
    payload: &SlackViewSubmissionPayload,
    ctx: &InteractionRouteContext,
    deps: &InteractionHandlerDeps,
) -> ChannelResponse {
    // Slack view submissions require an empty 200 body to close the modal.
    let ack = ChannelResponse::new(StatusCode::OK);
    if payload.callback_id != HITL_FREEFORM_MODAL_CALLBACK_ID {
        return ack;
    }

    let Ok(metadata) = serde_json::from_str::<HitlFreeformModalMetadata>(
        payload.private_metadata.as_deref().unwrap_or_default(),
    ) else {
        tracing::warn!("freeform view_submission carries invalid private_metadata");
        return ack;
    };
    if metadata.continuation_token.is_empty()
        || metadata.request_id.is_empty()
        || metadata.message_ts.is_empty()
        || metadata.channel_id.is_empty()
        || metadata.thread_ts.is_empty()
    {
        return ack;
    }

    let text = payload
        .values
        .iter()
        .find(|value| {
            value.block_id == HITL_FREEFORM_MODAL_BLOCK_ID
                && value.action_id == HITL_FREEFORM_MODAL_ACTION_ID
        })
        .map(|value| value.value.clone())
        .unwrap_or_default();
    if text.is_empty() {
        return ack;
    }

    let team_id = payload
        .user
        .as_ref()
        .and_then(|user| user.team_id.clone())
        .or_else(|| payload.team_id.clone());
    let installation_team_id = metadata
        .installation_team_id
        .clone()
        .or_else(|| read_installation_team_id(&payload.raw));
    let Ok(response) = parse_input_response(&json!({
        "requestId": metadata.request_id,
        "text": text,
    })) else {
        tracing::warn!("freeform view_submission produced an invalid input response");
        return ack;
    };
    let submission = SlackInputResponseSubmission::ViewSubmission {
        input_responses: vec![response],
        message_ts: metadata.message_ts.clone(),
        user: SlackInteractionUser {
            id: payload.user_id.clone(),
            username: payload.user.as_ref().and_then(|user| user.username.clone()),
            name: payload.user.as_ref().and_then(|user| user.name.clone()),
        },
    };

    let deps = deps.clone();
    let from = ctx.from.clone();
    (ctx.wait_until)(Box::pin(async move {
        dispatch_view_input_response(
            &from,
            &deps,
            installation_team_id,
            metadata,
            submission,
            team_id,
            text,
        )
        .await;
    }));

    ack
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_view_input_response(
    from: &ChannelFrom,
    deps: &InteractionHandlerDeps,
    installation_team_id: Option<String>,
    metadata: HitlFreeformModalMetadata,
    submission: SlackInputResponseSubmission,
    team_id: Option<String>,
    text: String,
) {
    let Some(result) = authorize_input_response(
        &metadata.channel_id,
        deps,
        installation_team_id.clone(),
        &submission,
        team_id.clone(),
        &metadata.thread_ts,
    )
    .await
    else {
        return;
    };

    let source = match from(&metadata.continuation_token) {
        Ok(source) => source,
        Err(error) => {
            tracing::error!(error = %error, "freeform answer delivery failed");
            return;
        }
    };
    if let Err(error) = source
        .respond(
            submission.input_responses().to_vec(),
            adam_channel::channel_operations::ChannelRespondOptions {
                auth: result.auth.clone(),
                state: Some(slack_responder_state_patch(
                    &submission,
                    result.auth.as_ref(),
                )),
                ..Default::default()
            },
        )
        .await
    {
        if is_unanswerable_response_error(error.as_ref()) {
            let card_channel = metadata
                .message_channel_id
                .as_deref()
                .unwrap_or(&metadata.channel_id);
            let retirement = retire_inactive_freeform_card(
                card_channel,
                &metadata.message_ts,
                installation_team_id.as_deref(),
                deps,
            );
            let notice = post_inactive_notice(
                card_channel,
                if card_channel == metadata.channel_id {
                    &metadata.thread_ts
                } else {
                    ""
                },
                &submission.user().id,
                installation_team_id.clone(),
                team_id.clone(),
                deps,
            );
            let (retired, _) = futures::join!(retirement, notice);
            if let Err(error) = retired {
                tracing::error!(%error, "inactive Slack freeform edit failed");
            }
        } else {
            tracing::error!(error = %error, "freeform answer delivery failed");
        }
        return;
    }

    if let Err(error) = update_answered_freeform_card(
        metadata
            .message_channel_id
            .as_deref()
            .unwrap_or(&metadata.channel_id),
        &metadata.message_ts,
        &text,
        Some(submission.user().id.as_str()),
        installation_team_id.as_deref(),
        deps,
    )
    .await
    {
        tracing::error!(error = %error, "freeform answered-card update failed");
    }
}

/// Wraps a closure into the route's [`WaitUntil`] handle.
pub fn wait_until_from<F>(schedule: F) -> WaitUntil
where
    F: Fn(BoxFuture<'static, ()>) + Send + Sync + 'static,
{
    Arc::new(schedule)
}

async fn post_inactive_notice(
    channel_id: &str,
    thread_ts: &str,
    user_id: &str,
    installation_team_id: Option<String>,
    team_id: Option<String>,
    deps: &InteractionHandlerDeps,
) {
    let binding = build_slack_binding(crate::api::SlackBindingInput {
        bot_token: deps.config.credentials.bot_token.clone(),
        channel_id: channel_id.into(),
        installation_team_id,
        team_id,
        thread_ts: thread_ts.into(),
        transport: deps.config.transport.clone(),
        ..Default::default()
    });
    if let Err(error) = binding
        .thread
        .post_ephemeral(user_id, INACTIVE_REQUEST_NOTICE.to_string())
        .await
    {
        tracing::error!(%error, "inactive Slack prompt notice failed");
    }
}
