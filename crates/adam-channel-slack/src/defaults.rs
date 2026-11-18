//! Built-in Slack event handlers (`public/channels/slack/defaults.ts`).
//!
//! Typing indicators, error replies, HITL delivery and the connection-authorization status flow.
//! Each is overridable per event by passing the same field under `slack_channel({ events })`.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_protocol::{
    ApprovalCandidateOutcome, ApprovalSettledOutcome, AssistantStepFinishReason,
    AuthorizationOutcome, InputRequest, InputRequestKind, InputRequestedData, JsonObject,
    JsonValue, SessionAuthContext,
};
use parking_lot::Mutex;
use serde_json::json;

use crate::action_status::describe_action_requests;
use crate::api::{SlackPostInput, SlackUploadFilesOptions};
use crate::auth::{
    SlackAuthContextInput, build_slack_auth_context, slack_user_id_from_auth_context,
};
use crate::card::FileUpload;
use crate::clock::{SharedClock, now_ms};
use crate::connections::{
    build_auth_completed_text, build_auth_ephemeral_blocks, build_auth_required_public_text,
    format_connection_display_name,
};
use crate::error_hint::{extract_error_id, format_error_hint};
use crate::hitl::{
    BuildAnsweredBlocksInput, SlackInputRequestPostPart, build_answered_blocks,
    decode_hitl_action_id, render_input_request_post_parts,
};
use crate::inbound::SlackMessage;
use crate::limits::{
    SLACK_MARKDOWN_TEXT_MAX_LENGTH, SLACK_MAX_BLOCKS_PER_MESSAGE, truncate_message_text,
    truncate_typing_status,
};
use crate::private_approval_delivery::deliver_private_input_request;
use crate::slack_channel::{
    SlackApprovalChannel, SlackApprovalChannelResolver, SlackChannelContext,
    SlackChannelInternalEvents, SlackContext, SlackEventContext, SlackEventHandler,
    SlackMentionOutcome, SlackMentionResult, SlackPendingApprovalCard,
};
use crate::{BoxError, BoxFuture};

const REASONING_TYPING_REFRESH_INTERVAL_MS: i64 = 5_000;
const REASONING_TYPING_MIN_PROGRESS_CHARS: usize = 4;
const LONG_RESPONSE_FILENAME: &str = "eve-response.md";
const LONG_RESPONSE_NOTICE: &str = "Here's a snippet with the full response.";

/// Accumulated reasoning text for the current reasoning block.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ReasoningAccumulator {
    step_index: u64,
    text: String,
    turn_id: String,
}

/// eve keys this by the mutable `SlackChannelState` object through a `WeakMap`, which the GC
/// clears once the step's state object dies. adam keys it by the identity of the step's shared
/// adapter state and bounds the map, because Rust has no weak keying over an `Arc` the channel
/// does not own; entries are removed on `reasoning.completed` and `turn.started` exactly as eve
/// removes them, and the bound only matters for steps that end mid-reasoning.
static REASONING_BY_STATE: LazyLock<Mutex<HashMap<usize, ReasoningAccumulator>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
const MAX_REASONING_ENTRIES: usize = 1024;

fn reasoning_key(channel: &SlackEventContext) -> usize {
    Arc::as_ptr(&channel.state) as *const () as usize
}

fn reasoning_get(channel: &SlackEventContext) -> Option<ReasoningAccumulator> {
    REASONING_BY_STATE
        .lock()
        .get(&reasoning_key(channel))
        .cloned()
}

fn reasoning_set(channel: &SlackEventContext, value: ReasoningAccumulator) {
    let mut guard = REASONING_BY_STATE.lock();
    if guard.len() >= MAX_REASONING_ENTRIES
        && let Some(oldest) = guard.keys().next().copied()
    {
        guard.remove(&oldest);
    }
    guard.insert(reasoning_key(channel), value);
}

fn reasoning_delete(channel: &SlackEventContext) {
    REASONING_BY_STATE.lock().remove(&reasoning_key(channel));
}

/// A semantic (authored, remediable) error extracted from a terminal event's `details`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackSemanticErrorSummary {
    /// Remediation text, when the error carried one.
    pub hint: Option<String>,
    /// Error message.
    pub message: String,
    /// Error name, rendered as the block heading.
    pub name: String,
}

/// `extractSemanticErrorSummary(event)`.
pub fn extract_semantic_error_summary(
    message: Option<&str>,
    details: Option<&JsonObject>,
) -> Option<SlackSemanticErrorSummary> {
    let details = details?;
    let semantic_error_id = details
        .get("semanticErrorId")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())?;
    let _ = semantic_error_id;
    let name = details
        .get("name")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())?
        .to_string();

    let detail_message = details
        .get("message")
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let message = detail_message
        .or_else(|| message.map(str::trim).map(str::to_string))
        .filter(|value| !value.is_empty())?;

    let hint = details
        .get("hint")
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    Some(SlackSemanticErrorSummary {
        hint,
        message,
        name,
    })
}

/// `formatSemanticErrorBlock(summary, errorId)`: a Slack block quote.
pub fn format_semantic_error_block(
    summary: &SlackSemanticErrorSummary,
    error_id: Option<&str>,
) -> String {
    let mut lines: Vec<String> = vec![
        format!("### {}", summary.name),
        String::new(),
        summary.message.clone(),
    ];
    if let Some(hint) = &summary.hint {
        lines.push(String::new());
        lines.push("**How to fix**".to_string());
        lines.push(hint.clone());
    }
    if let Some(error_id) = error_id {
        lines.push(String::new());
        lines.push("**Error id:**".to_string());
        lines.push(format!("`{error_id}`"));
    }
    lines
        .iter()
        .flat_map(|line| line.split('\n'))
        .map(|line| {
            if line.is_empty() {
                "> ".to_string()
            } else {
                format!("> {line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `formatSemanticErrorReply(input)`.
pub fn format_semantic_error_reply(
    error_id: Option<&str>,
    follow_up: Option<&str>,
    introduction: &str,
    next_step: &str,
    summary: &SlackSemanticErrorSummary,
) -> String {
    let mut lines = vec![
        format!("{introduction}."),
        String::new(),
        format_semantic_error_block(summary, error_id),
    ];
    if summary.hint.is_none() {
        lines.push(String::new());
        lines.push(next_step.to_string());
    } else if let Some(follow_up) = follow_up {
        lines.push(String::new());
        lines.push(follow_up.to_string());
    }
    lines.join("\n")
}

fn block_contains_request_action(block: &JsonValue, request_id: &str) -> bool {
    let Some(candidate) = block.as_object() else {
        return false;
    };
    [candidate.get("actions"), candidate.get("elements")]
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_array)
        .any(|entries| {
            entries.iter().any(|entry| {
                entry
                    .as_object()
                    .and_then(|entry| entry.get("action_id"))
                    .and_then(JsonValue::as_str)
                    .and_then(decode_hitl_action_id)
                    .is_some_and(|decoded| decoded.request_id == request_id)
            })
        })
}

/// Workspace-scoped projection of the Slack actor that produced `message`, derived into a
/// [`SessionAuthContext`]. Returns `None` when the message has no author.
pub fn default_slack_auth(
    message: &SlackMessage,
    ctx: &SlackContext,
) -> Option<SessionAuthContext> {
    let author = message.author.as_ref()?;
    Some(build_slack_auth_context(SlackAuthContextInput {
        action_token: message.action_token.clone(),
        channel_id: ctx.slack.channel_id().to_string(),
        full_name: author.full_name.clone(),
        is_bot: author.is_bot,
        team_id: message.team_id.clone(),
        thread_ts: ctx.slack.thread_ts(),
        user_id: author.user_id.clone(),
        user_name: author.user_name.clone(),
    }))
}

/// Default `on_app_mention`: derives auth from the Slack actor and posts a `"Thinking..."` typing
/// indicator before the workflow runtime starts.
pub async fn default_on_app_mention(
    ctx: &SlackContext,
    message: &SlackMessage,
) -> SlackMentionResult {
    ctx.thread.start_typing(Some("Thinking...")).await;
    Some(SlackMentionOutcome {
        auth: default_slack_auth(message, ctx),
        ..Default::default()
    })
}

/// Default `on_direct_message`: matches [`default_on_app_mention`].
pub async fn default_on_direct_message(
    ctx: &SlackContext,
    message: &SlackMessage,
) -> SlackMentionResult {
    ctx.thread.start_typing(Some("Thinking...")).await;
    Some(SlackMentionOutcome {
        auth: default_slack_auth(message, ctx),
        ..Default::default()
    })
}

/// Reads the first non-empty line of a model-emitted message.
pub fn first_non_empty_line(text: &str) -> Option<String> {
    text.split('\n')
        .map(|line| line.trim_end_matches('\r').trim())
        .find(|line| !line.is_empty())
        .map(str::to_string)
}

/// Default `input.requested` handler: renders each pending HITL request as Slack `block_actions`.
///
/// Buttons by default; radio for select requests with six or fewer options; `static_select` for
/// larger ones. Batches split into multiple posts when they would exceed Slack's 50-block message
/// cap.
pub fn default_input_requested_handler(
    approval_channel: Option<SlackApprovalChannelResolver>,
) -> SlackEventHandler<InputRequestedData> {
    Arc::new(move |data, channel, ctx| {
        let approval_channel = approval_channel.clone();
        Box::pin(async move {
            let mut direct_message_requests: Vec<InputRequest> = Vec::new();
            let mut thread_requests: Vec<InputRequest> = Vec::new();
            for request in data.requests {
                let destination = match &approval_channel {
                    None => SlackApprovalChannel::Thread,
                    Some(resolver) => resolver(request.clone(), ctx.clone()).await,
                };
                match destination {
                    SlackApprovalChannel::DirectMessage => {
                        direct_message_requests.push(request);
                    }
                    SlackApprovalChannel::Thread => thread_requests.push(request),
                }
            }

            post_public_input_requests(&thread_requests, &channel).await?;
            for request in direct_message_requests {
                let reviewer = slack_user_id_from_auth_context(ctx.session().auth.current.as_ref())
                    .or_else(|| channel.channel.state().triggering_user_id.clone());
                let Some(reviewer) = reviewer.filter(|reviewer| !reviewer.is_empty()) else {
                    tracing::warn!(
                        request_id = %request.request_id,
                        session_id = %ctx.session().id,
                        "direct-message input request not delivered because no reviewer was resolved"
                    );
                    continue;
                };
                let preview_message_ts = channel
                    .channel
                    .state()
                    .triggering_message_ts
                    .unwrap_or_else(|| channel.channel.slack.thread_ts());
                let card = deliver_private_input_request(
                    &preview_message_ts,
                    &request,
                    &reviewer,
                    &channel.channel.slack,
                )
                .await?;
                record_approval_cards(&channel.channel, std::slice::from_ref(&request), &card);
                let noun = if request.kind == InputRequestKind::ToolApproval {
                    "approval"
                } else {
                    "a response"
                };
                if let Err(error) = channel
                    .channel
                    .thread
                    .post(format!("Waiting on {noun} from <@{reviewer}>…"))
                    .await
                {
                    tracing::error!(
                        request_id = %request.request_id,
                        session_id = %ctx.session().id,
                        error = %error,
                        "failed to announce private input request"
                    );
                }
            }
            Ok(())
        })
    })
}

async fn post_public_input_requests(
    requests: &[InputRequest],
    channel: &SlackEventContext,
) -> Result<(), BoxError> {
    for post in build_input_request_posts(requests) {
        let message = channel
            .channel
            .thread
            .post(SlackPostInput::blocks(post.blocks.clone(), Some(post.text)))
            .await?;
        record_approval_cards(
            &channel.channel,
            &post.requests,
            &SlackPendingApprovalCard {
                message_blocks: post.blocks,
                message_channel_id: None,
                message_ts: message.id,
            },
        );
    }
    Ok(())
}

fn record_approval_cards(
    channel: &SlackChannelContext,
    requests: &[InputRequest],
    card: &SlackPendingApprovalCard,
) {
    if card.message_ts.is_empty() {
        return;
    }
    channel.update_state(|state| {
        for request in requests {
            if request.kind == InputRequestKind::ToolApproval {
                state
                    .pending_approval_cards
                    .insert(request.request_id.clone(), card.clone());
            }
        }
    });
}

struct InputRequestPost {
    blocks: Vec<JsonValue>,
    requests: Vec<InputRequest>,
    text: String,
}

/// Groups HITL requests into `chat.postMessage` payloads that stay under Slack's block-count cap.
/// Tool input details are posted before interactive approval controls so Slack's callback body
/// cannot grow with the input.
fn build_input_request_posts(requests: &[InputRequest]) -> Vec<InputRequestPost> {
    let mut details: Vec<(SlackInputRequestPostPart, InputRequest)> = Vec::new();
    let mut controls: Vec<(SlackInputRequestPostPart, InputRequest)> = Vec::new();
    for request in requests {
        let parts = render_input_request_post_parts(request, None);
        if let Some(detail) = parts.details {
            details.push((detail, request.clone()));
        }
        controls.push((parts.controls, request.clone()));
    }
    let mut posts = group_input_request_post_parts(&details);
    posts.extend(group_input_request_post_parts(&controls));
    posts
}

fn group_input_request_post_parts(
    parts: &[(SlackInputRequestPostPart, InputRequest)],
) -> Vec<InputRequestPost> {
    struct Group {
        blocks: Vec<JsonValue>,
        fallbacks: Vec<String>,
        requests: Vec<InputRequest>,
    }
    let mut groups: Vec<Group> = Vec::new();
    for (part, request) in parts {
        match groups.last_mut() {
            Some(current)
                if current.blocks.len() + part.blocks.len() <= SLACK_MAX_BLOCKS_PER_MESSAGE =>
            {
                current.blocks.extend(part.blocks.iter().cloned());
                current.fallbacks.push(part.text.clone());
                current.requests.push(request.clone());
            }
            _ => groups.push(Group {
                blocks: part.blocks.clone(),
                fallbacks: vec![part.text.clone()],
                requests: vec![request.clone()],
            }),
        }
    }
    groups
        .into_iter()
        .map(|group| InputRequestPost {
            blocks: group.blocks,
            requests: group.requests,
            text: truncate_message_text(&group.fallbacks.join("\n")),
        })
        .collect()
}

/// Delivers a completed default Slack reply without sending content that exceeds Slack's native
/// Markdown limit. Long replies stay intact as one Markdown snippet instead of being truncated or
/// split across messages.
pub async fn post_completed_slack_reply(
    channel: &SlackChannelContext,
    message: &str,
) -> Result<(), BoxError> {
    if crate::limits::js_length(message) <= SLACK_MARKDOWN_TEXT_MAX_LENGTH {
        channel.thread.post(message.to_string()).await?;
        return Ok(());
    }

    let file = FileUpload {
        data: message.as_bytes().to_vec(),
        filename: LONG_RESPONSE_FILENAME.to_string(),
        mime_type: Some("text/markdown".to_string()),
    };

    let has_thread = !channel.slack.thread_ts().is_empty();
    if !has_thread {
        // Uploads cannot anchor proactive sessions; post the notice first.
        let anchor = channel
            .thread
            .post(LONG_RESPONSE_NOTICE.to_string())
            .await?;
        if anchor.id.is_empty() || channel.slack.thread_ts().is_empty() {
            return Err(
                "Slack did not return a thread timestamp for the long response notice.".into(),
            );
        }
    }
    channel
        .slack
        .upload_files(
            &[file],
            Some(&SlackUploadFilesOptions {
                initial_comment: has_thread.then(|| LONG_RESPONSE_NOTICE.to_string()),
                snippet_type: Some("markdown".to_string()),
                ..Default::default()
            }),
        )
        .await?;
    Ok(())
}

macro_rules! handler {
    (|$data:ident, $channel:ident, $ctx:ident| $body:block) => {
        Some(Arc::new(
            move |$data,
                  $channel: SlackEventContext,
                  $ctx: Arc<dyn adam_definitions::context::SessionContext>|
                  -> BoxFuture<'static, Result<(), BoxError>> {
                let _ = &$ctx;
                Box::pin(async move { $body })
            },
        ))
    };
}

/// Built-in Slack event handlers. `clock` replaces eve's ambient `Date.now()` in the
/// `reasoning.appended` throttle.
pub fn default_events(clock: SharedClock) -> SlackChannelInternalEvents {
    SlackChannelInternalEvents {
        approval_candidate: handler!(|event, channel, ctx| {
            let event: adam_protocol::ApprovalCandidateData = event;
            let user_id = channel
                .channel
                .state()
                .pending_approval_candidate_users
                .get(&event.candidate_id)
                .cloned();
            if event.outcome == ApprovalCandidateOutcome::Pending {
                if let Some(user_id) = user_id {
                    channel
                        .channel
                        .thread
                        .post_ephemeral(
                            &user_id,
                            "Checking whether you can respond to this approval…".to_string(),
                        )
                        .await?;
                }
                return Ok(());
            }
            let Some(user_id) = user_id else {
                return Ok(());
            };
            if matches!(
                event.outcome,
                ApprovalCandidateOutcome::Rejected | ApprovalCandidateOutcome::Failed
            ) {
                let text = event.reason.clone().unwrap_or_else(|| {
                    "We couldn’t verify your response. Please try again.".to_string()
                });
                channel
                    .channel
                    .thread
                    .post_ephemeral(&user_id, text)
                    .await?;
            }
            Ok(())
        }),

        approval_settled: handler!(|event, channel, ctx| {
            let event: adam_protocol::ApprovalSettledData = event;
            let state = channel.channel.state();
            let Some(card) = state.pending_approval_cards.get(&event.request_id).cloned() else {
                return Ok(());
            };
            let Some(message_channel_id) = card
                .message_channel_id
                .clone()
                .or_else(|| state.channel_id.clone())
            else {
                return Ok(());
            };
            let answer_label = if event.outcome == ApprovalSettledOutcome::Approved {
                "Approve"
            } else {
                "Cancel"
            };
            let user_id = state
                .approval_responder_users
                .get(&event.responder_principal_id)
                .cloned();
            let mut blocks: Vec<JsonValue> = Vec::new();
            for block in &card.message_blocks {
                if !block_contains_request_action(block, &event.request_id) {
                    blocks.push(block.clone());
                    continue;
                }
                let Some(candidate) = block.as_object() else {
                    continue;
                };
                if candidate.get("type").and_then(JsonValue::as_str) != Some("card") {
                    blocks.extend(build_answered_blocks(BuildAnsweredBlocksInput {
                        answer_label: answer_label.to_string(),
                        prompt_blocks: Vec::new(),
                        user_id: user_id.clone(),
                    }));
                    continue;
                }
                let without_actions: JsonObject = candidate
                    .iter()
                    .filter(|(key, _)| key.as_str() != "actions")
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect();
                blocks.extend(build_answered_blocks(BuildAnsweredBlocksInput {
                    answer_label: answer_label.to_string(),
                    prompt_blocks: vec![JsonValue::Object(without_actions)],
                    user_id: user_id.clone(),
                }));
            }
            channel
                .channel
                .slack
                .request(
                    "chat.update",
                    json!({
                        "blocks": blocks,
                        "channel": message_channel_id,
                        "text": format!("Answered: {answer_label}"),
                        "ts": card.message_ts,
                    }),
                )
                .await?;
            channel.channel.update_state(|state| {
                state.pending_approval_cards.remove(&event.request_id);
                for pending in state.pending_approval_cards.values_mut() {
                    if pending.message_ts == card.message_ts {
                        pending.message_blocks = blocks.clone();
                    }
                }
            });
            Ok(())
        }),

        turn_started: handler!(|_event, channel, ctx| {
            let _event: adam_protocol::TurnStartedData = _event;
            channel.channel.update_state(|state| {
                state.pending_tool_call_message = None;
                state.last_reasoning_typing_at_ms = None;
                state.last_reasoning_typing_status = None;
            });
            reasoning_delete(&channel);
            channel
                .channel
                .thread
                .start_typing(Some("Working..."))
                .await;
            Ok(())
        }),

        reasoning_appended: {
            let clock = clock.clone();
            Some(Arc::new(
                move |event: adam_protocol::ReasoningAppendedData,
                      channel: SlackEventContext,
                      _ctx: Arc<dyn adam_definitions::context::SessionContext>|
                      -> BoxFuture<'static, Result<(), BoxError>> {
                    let clock = clock.clone();
                    Box::pin(async move {
                        let current = reasoning_get(&channel);
                        let continues_current_block = current.as_ref().is_some_and(|current| {
                            current.turn_id == event.turn_id
                                && current.step_index == event.step_index
                        });
                        if !continues_current_block {
                            channel.channel.update_state(|state| {
                                state.last_reasoning_typing_at_ms = None;
                                state.last_reasoning_typing_status = None;
                            });
                        }
                        let reasoning = format!(
                            "{}{}",
                            if continues_current_block {
                                current
                                    .as_ref()
                                    .map(|c| c.text.as_str())
                                    .unwrap_or_default()
                            } else {
                                ""
                            },
                            event.reasoning_delta
                        );
                        reasoning_set(
                            &channel,
                            ReasoningAccumulator {
                                step_index: event.step_index,
                                text: reasoning.clone(),
                                turn_id: event.turn_id.clone(),
                            },
                        );
                        let Some(line) = first_non_empty_line(&reasoning) else {
                            return Ok(());
                        };

                        let status = truncate_typing_status(&line);
                        let state = channel.channel.state();
                        let last_status = state.last_reasoning_typing_status.clone();
                        let is_progressive_extension = last_status.as_ref().is_some_and(|last| {
                            status.starts_with(last.as_str())
                                && crate::limits::js_length(&status)
                                    >= crate::limits::js_length(last)
                                        + REASONING_TYPING_MIN_PROGRESS_CHARS
                        });
                        let now = now_ms(&clock);
                        if !is_progressive_extension
                            && let Some(last_at) = state.last_reasoning_typing_at_ms
                        {
                            let elapsed = now - last_at;
                            if (0..REASONING_TYPING_REFRESH_INTERVAL_MS).contains(&elapsed) {
                                return Ok(());
                            }
                        }

                        channel.channel.thread.start_typing(Some(&status)).await;
                        channel.channel.update_state(|state| {
                            state.last_reasoning_typing_at_ms = Some(now);
                            state.last_reasoning_typing_status = Some(status.clone());
                        });
                        Ok(())
                    })
                },
            ))
        },

        reasoning_completed: handler!(|event, channel, ctx| {
            let event: adam_protocol::ReasoningCompletedData = event;
            let current = reasoning_get(&channel);
            let matches_block = current.as_ref().is_some_and(|current| {
                current.turn_id == event.turn_id && current.step_index == event.step_index
            });
            if !matches_block {
                return Ok(());
            }
            reasoning_delete(&channel);
            channel.channel.update_state(|state| {
                state.last_reasoning_typing_at_ms = None;
                state.last_reasoning_typing_status = None;
            });
            Ok(())
        }),

        actions_requested: handler!(|event, channel, ctx| {
            let event: adam_protocol::ActionsRequestedData = event;
            let buffered = channel.channel.state().pending_tool_call_message.clone();
            channel
                .channel
                .update_state(|state| state.pending_tool_call_message = None);
            let status = match buffered.filter(|buffered| !buffered.is_empty()) {
                Some(buffered) => truncate_typing_status(&buffered),
                None => truncate_typing_status(&describe_action_requests(&event.actions)),
            };
            channel.channel.thread.start_typing(Some(&status)).await;
            Ok(())
        }),

        message_completed: handler!(|event, channel, ctx| {
            let event: adam_protocol::MessageCompletedData = event;
            if event.finish_reason == AssistantStepFinishReason::ToolCalls {
                let buffered = event.message.as_deref().and_then(first_non_empty_line);
                channel
                    .channel
                    .update_state(|state| state.pending_tool_call_message = buffered);
                return Ok(());
            }
            channel
                .channel
                .update_state(|state| state.pending_tool_call_message = None);
            let Some(message) = event.message.as_deref().filter(|m| !m.is_empty()) else {
                channel.channel.thread.start_typing(None).await;
                return Ok(());
            };
            post_completed_slack_reply(&channel.channel, message).await
        }),

        turn_failed: handler!(|event, channel, ctx| {
            let event: adam_protocol::TurnFailedData = event;
            let error_id = extract_error_id(event.details.as_ref());
            if let Some(summary) =
                extract_semantic_error_summary(Some(&event.message), event.details.as_ref())
            {
                channel
                    .channel
                    .thread
                    .post(format_semantic_error_reply(
                        error_id.as_deref(),
                        None,
                        "I hit an error while handling your request",
                        "Please try again, rephrase, or reach out if it keeps failing.",
                        &summary,
                    ))
                    .await?;
                return Ok(());
            }

            let summary = format_error_hint(Some(&event.message), event.details.as_ref());
            let mut lines = vec![
                format!("I hit an error while handling your request{summary}."),
                String::new(),
                "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
            ];
            if let Some(error_id) = error_id {
                lines.push(String::new());
                lines.push(format!("_Error id: `{error_id}`_"));
            }
            channel.channel.thread.post(lines.join("\n")).await?;
            Ok(())
        }),

        session_failed: Some(Arc::new(
            move |event: adam_protocol::SessionFailedData, channel: SlackEventContext| {
                Box::pin(async move {
                    let error_id = extract_error_id(event.details.as_ref());
                    if let Some(summary) =
                        extract_semantic_error_summary(Some(&event.message), event.details.as_ref())
                    {
                        channel
                            .channel
                            .thread
                            .post(format_semantic_error_reply(
                                error_id.as_deref(),
                                Some("Start a new thread to continue — I can't pick this one back up."),
                                "This session couldn't recover from an error",
                                "Resolve the issue, then start a new thread — I can't pick this one back up.",
                                &summary,
                            ))
                            .await?;
                        return Ok(());
                    }

                    let summary = format_error_hint(Some(&event.message), event.details.as_ref());
                    let mut lines = vec![
                        format!("This session couldn't recover from an error{summary}."),
                        String::new(),
                        "Start a new thread to continue — I can't pick this one back up."
                            .to_string(),
                    ];
                    if let Some(error_id) = error_id {
                        lines.push(String::new());
                        lines.push(format!("_Error id: `{error_id}`_"));
                    }
                    channel.channel.thread.post(lines.join("\n")).await?;
                    Ok(())
                }) as BoxFuture<'static, Result<(), BoxError>>
            },
        )),

        authorization_required: handler!(|event, channel, ctx| {
            let event: adam_protocol::AuthorizationRequiredData = event;
            let display_name = event
                .authorization
                .as_ref()
                .and_then(|authorization| authorization.display_name.clone())
                .unwrap_or_else(|| format_connection_display_name(&event.name));
            let state = channel.channel.state();
            let triggering_user_id = match &event.candidate_id {
                None => slack_user_id_from_auth_context(ctx.session().auth.current.as_ref())
                    .or_else(|| state.triggering_user_id.clone()),
                Some(candidate_id) => state
                    .pending_approval_candidate_users
                    .get(candidate_id)
                    .cloned(),
            };
            let challenge_url = event
                .authorization
                .as_ref()
                .and_then(|authorization| authorization.url.clone());

            // Post a public, link-free status so everyone in the thread can see the session is
            // blocked and later see it complete. The challenge itself stays private.
            if event.candidate_id.is_none()
                && !state.pending_auth_message_ts.contains_key(&event.name)
            {
                let public_text =
                    build_auth_required_public_text(&display_name, triggering_user_id.is_some());
                match channel.channel.thread.post(public_text).await {
                    Ok(sent) if !sent.id.is_empty() => {
                        channel.channel.update_state(|state| {
                            state
                                .pending_auth_message_ts
                                .insert(event.name.clone(), sent.id.clone());
                        });
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::error!(
                            name = %event.name,
                            error = %error,
                            "Slack auth public message delivery failed"
                        );
                    }
                }
            }

            // The challenge is user-specific: the sign-in link (and device code) must only ever be
            // visible to the triggering user, never posted into the shared thread.
            if let (Some(triggering_user_id), Some(challenge_url)) =
                (triggering_user_id, challenge_url)
            {
                let user_code = event
                    .authorization
                    .as_ref()
                    .and_then(|authorization| authorization.user_code.clone());
                let text = match &user_code {
                    Some(code) => {
                        format!("Sign in with {display_name}: {challenge_url} (code: {code})")
                    }
                    None => format!("Sign in with {display_name}: {challenge_url}"),
                };
                let blocks = build_auth_ephemeral_blocks(
                    &display_name,
                    &challenge_url,
                    user_code.as_deref(),
                );
                if let Err(error) = channel
                    .channel
                    .thread
                    .post_ephemeral(
                        &triggering_user_id,
                        SlackPostInput::blocks(blocks, Some(text)),
                    )
                    .await
                {
                    tracing::error!(
                        name = %event.name,
                        error = %error,
                        "Slack auth ephemeral delivery failed"
                    );
                }
            }
            Ok(())
        }),

        authorization_completed: handler!(|event, channel, ctx| {
            let event: adam_protocol::AuthorizationCompletedData = event;
            let display_name = event
                .authorization
                .as_ref()
                .and_then(|authorization| authorization.display_name.clone())
                .unwrap_or_else(|| format_connection_display_name(&event.name));
            if event.outcome == AuthorizationOutcome::Authorized && event.candidate_id.is_none() {
                channel
                    .channel
                    .thread
                    .start_typing(Some(&format!("Connected to {display_name}. Resuming...")))
                    .await;
            }

            let state = channel.channel.state();
            let Some(ts) = state.pending_auth_message_ts.get(&event.name).cloned() else {
                return Ok(());
            };

            let text =
                build_auth_completed_text(&display_name, event.outcome, event.reason.as_deref());
            if let Err(error) = channel
                .channel
                .slack
                .request(
                    "chat.update",
                    json!({
                        "channel": channel.channel.slack.channel_id(),
                        "ts": ts,
                        "text": text,
                    }),
                )
                .await
            {
                tracing::error!(
                    name = %event.name,
                    error = %error,
                    "Slack auth status edit failed"
                );
            }

            channel.channel.update_state(|state| {
                state.pending_auth_message_ts.remove(&event.name);
            });
            Ok(())
        }),

        ..Default::default()
    }
}

/// `ignoreSlackActivityEvent`: used when an activity renderer owns the typing status.
pub fn ignore_slack_activity_event<T: Send + 'static>() -> SlackEventHandler<T> {
    Arc::new(|_data, _channel, _ctx| Box::pin(async { Ok(()) }))
}

/// `activityOwnedMessageCompleted`: posts the completed reply but leaves the typing status alone.
pub fn activity_owned_message_completed() -> SlackEventHandler<adam_protocol::MessageCompletedData>
{
    Arc::new(|event, channel, _ctx| {
        Box::pin(async move {
            channel
                .channel
                .update_state(|state| state.pending_tool_call_message = None);
            if event.finish_reason != AssistantStepFinishReason::ToolCalls
                && let Some(message) = event.message.as_deref().filter(|m| !m.is_empty())
            {
                post_completed_slack_reply(&channel.channel, message).await?;
            }
            Ok(())
        })
    })
}

/// `clearSlackTurnState`: the `turn.started` replacement used when activity owns typing.
pub fn clear_slack_turn_state() -> SlackEventHandler<adam_protocol::TurnStartedData> {
    Arc::new(|_data, channel, _ctx| {
        Box::pin(async move {
            channel.channel.update_state(|state| {
                state.pending_tool_call_message = None;
                state.last_reasoning_typing_at_ms = None;
                state.last_reasoning_typing_status = None;
            });
            Ok(())
        })
    })
}
