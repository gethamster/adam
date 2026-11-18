//! `adam-channel-teams`: the Microsoft Teams / Bot Framework channel (eve
//! `public/channels/teams/*`).
//!
//! Bot Framework activity ingestion, JWT verification against the Bot Framework OpenID
//! metadata/JWKS, a client-credentials token provider for outbound calls, conversation
//! references, Adaptive Cards for messages and HITL, proactive messaging, attachments, and
//! audience / turn policy.

// `SystemTime::now()` / `std::env::var` are used for the access-token cache clock and
// `MICROSOFT_APP_*`/`TEAMS_APP_*` env fallbacks — both inherently I/O-facing route/config reads,
// never workflow-body code; `adam-channel-auth` allows the same lints for the same reason.
// `TeamsPostInput`/`TeamsReceiveInitialMessage` intentionally carry a full `TeamsMessageBody` in
// one variant next to small variants, matching eve's `string | TeamsMessageBody` unions.
#![allow(
    clippy::disallowed_methods,
    clippy::large_enum_variant,
    clippy::result_large_err
)]

pub mod api;
pub mod attachments;
mod authorization;
pub mod entities;
pub use entities::{TeamsAiGeneratedEntity, TeamsMessageEntity};
pub mod defaults;
pub(crate) mod error_hint;
pub mod hitl;
pub mod inbound;
pub mod limits;
pub mod teams_channel;
pub mod verify;

pub use api::{
    TEAMS_MESSAGE_TEXT_MAX_LENGTH, TeamsAccessTokenResult, TeamsApiOptions, TeamsApiResponse,
    TeamsAppId, TeamsAppPassword, TeamsAttachment, TeamsChannelAccount, TeamsCredentials,
    TeamsMention, TeamsMentionKind, TeamsMessageBody, TeamsOutboundActivity,
    TeamsOutboundActivityType, TeamsPostInput, TeamsPostedActivity, TeamsSecret, TeamsTenantId,
    TeamsTokenProvider, call_teams_connector_api, normalize_teams_continuation_address,
    normalize_teams_post_input, reply_to_teams_activity, resolve_teams_access_token,
    resolve_teams_app_id, resolve_teams_app_password, resolve_teams_tenant_id, send_teams_activity,
    split_teams_message_text, teams_continuation_token, trigger_teams_typing_indicator,
    update_teams_activity,
};

pub use inbound::{
    TeamsActivity, TeamsActivityBase, TeamsConversationAccount, TeamsConversationScope,
    TeamsConversationUpdateActivity, TeamsInboundContext, TeamsInvokeActivity,
    TeamsMessageActivity, TeamsMessageOrInvokeActivity, format_teams_context_block,
    is_teams_personal_message, parse_teams_activity, teams_thread_root_activity_id,
};

pub use hitl::{
    RenderAnsweredInputRequestOptions, RenderInputRequestOptions, TEAMS_ADAPTIVE_CARD_CONTENT_TYPE,
    TEAMS_HITL_CHOICE_INPUT_ID, TEAMS_HITL_DATA_KEY, TEAMS_HITL_FREEFORM_INPUT_ID,
    TEAMS_HITL_PROMPT_KEY, TEAMS_HITL_REQUEST_KIND_KEY, derive_teams_input_responses,
    is_teams_input_response_activity, is_teams_tool_approval_response_activity,
    read_teams_tool_approval_prompt, render_answered_input_request_message,
    render_input_request_attachment, render_input_request_message, teams_invoke_response,
};

pub use attachments::{
    TeamsAllowedHosts, TeamsFilesConfig, TeamsFilesPolicy, build_teams_turn_message,
    collect_teams_file_parts, create_teams_fetch_file, normalize_teams_files_policy,
};

pub use defaults::{build_auth_completed_text, default_teams_auth, format_connection_display_name};

pub use verify::{
    TeamsJwtVerifyOptions, TeamsVerifyOptions, TeamsWebhookVerifier, TeamsWebhookVerifierOutcome,
    verify_teams_jwt, verify_teams_request,
};

pub use teams_channel::{
    OnInputResponseFn, OnInvokeFn, OnMessageFn, TeamsApiConfig, TeamsChannel, TeamsChannelConfig,
    TeamsChannelContext, TeamsChannelCredentials, TeamsChannelEvents, TeamsChannelState,
    TeamsContext, TeamsHandle, TeamsInboundMessageContext, TeamsInboundResult,
    TeamsInboundResultValue, TeamsInputResponseResult, TeamsInputResponseResultValue,
    TeamsInvokeResult, TeamsPendingApprovalCard, TeamsPostedThreadMessage,
    TeamsReceiveInitialMessage, TeamsReceiveTarget, TeamsRequestOptions, TeamsThread,
    teams_channel, teams_mention_user, try_teams_channel,
};

/// Error type used across the Teams channel surface.
pub type BoxError = adam_channel::BoxError;
/// Boxed future type used across the Teams channel surface.
pub type BoxFuture<'a, T> = adam_channel::BoxFuture<'a, T>;

/// Instrumentation metadata for Teams sessions, read from the channel state: the Teams
/// team/channel id (`channel_id`), the conversation type (`personal`, `groupChat`, `channel`, or
/// platform value), and the team id. Each field is `None` when the inbound activity did not
/// include it.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamsInstrumentationMetadata {
    pub channel_id: Option<String>,
    pub conversation_type: Option<String>,
    pub team_id: Option<String>,
}

#[cfg(test)]
mod test_support;

#[cfg(test)]
mod auth_boundary_tests;
