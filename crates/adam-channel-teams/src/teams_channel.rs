//! The native Teams channel (`public/channels/teams/teamsChannel.ts`): HTTP activity dispatch,
//! HITL delivery, and the Teams handle exposed to hooks and event handlers.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_channel::ChannelDelivery;
use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::audience::AudienceContext;
use adam_channel::channel_operations::{
    ChannelFrom, ChannelReceiveContext, ChannelResolveSession, ChannelRespondOptions,
    ChannelSendOptions,
};
use adam_channel::compiled_channel::{Channel, ReceiveInput};
use adam_channel::define_channel::{
    ChannelContext, ChannelDefinition, ChannelEvents, try_define_channel,
};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::inactive_prompt::{INACTIVE_REQUEST_NOTICE, is_unanswerable_response_error};
use adam_channel::routes::{RouteHandlerArgs, WaitUntilFn, post};
use adam_channel::session::SessionHandle;
use adam_protocol::{ChannelAudience, JsonObject, SessionAuthContext, TurnPolicy};
use http::StatusCode;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::BoxError;
use crate::BoxFuture;
use crate::api::{
    TeamsApiOptions, TeamsApiResponse, TeamsChannelAccount, TeamsCredentials, TeamsMention,
    TeamsMentionKind, TeamsMessageBody, TeamsOutboundActivity, TeamsOutboundActivityType,
    TeamsPostInput, TeamsPostedActivity, call_teams_connector_api,
    normalize_teams_continuation_address, normalize_teams_post_input, reply_to_teams_activity,
    send_teams_activity, teams_continuation_token, trigger_teams_typing_indicator,
    update_teams_activity,
};
use crate::attachments::{
    TeamsFilesConfig, TeamsFilesPolicy, build_teams_turn_message, collect_teams_file_parts,
    create_teams_fetch_file, normalize_teams_files_policy,
};
use crate::defaults::{default_events, default_on_message, default_teams_auth};
use crate::hitl::{
    derive_teams_input_responses, is_teams_input_response_activity,
    is_teams_tool_approval_response_activity, read_teams_input_reply_to_activity_id,
    read_teams_tool_approval_prompt, render_inactive_input_request_message, teams_invoke_response,
};
use crate::inbound::{
    TeamsActivity, TeamsInboundContext, TeamsInvokeActivity, TeamsMessageActivity,
    TeamsMessageOrInvokeActivity, format_teams_context_block, parse_teams_activity,
    teams_thread_root_activity_id,
};
use crate::verify::{TeamsVerifyOptions, TeamsWebhookVerifier, verify_teams_request};

mod receipts;
pub use receipts::TeamsPostedThreadMessage;

/// Concrete return type of [`teams_channel`].
pub type TeamsChannel = Channel;

/// Pre-dispatch Teams context passed to invoke hooks.
#[derive(Clone)]
pub struct TeamsContext {
    pub teams: TeamsHandle,
    pub thread: TeamsThread,
}

/// Message-scoped context handed to `teams_channel({ on_message })`.
#[derive(Clone)]
pub struct TeamsInboundMessageContext {
    pub teams: TeamsHandle,
    pub thread: TeamsThread,
    resolve_session: ChannelResolveSession,
    continuation_token: String,
}

impl TeamsInboundMessageContext {
    /// Returns whether this message belongs to a thread with an active adam session.
    pub async fn is_subscribed(&self) -> Result<bool, BoxError> {
        Ok((self.resolve_session)(&self.continuation_token)
            .await?
            .is_some())
    }
}

/// Channel-owned Teams context returned by `context()`, handed to `deliver` and event handlers
/// as `ChannelContext<TeamsChannelContext>`.
#[derive(Clone)]
pub struct TeamsChannelContext {
    pub teams: TeamsHandle,
    pub thread: TeamsThread,
    pub adaptive_card_version: String,
    /// Explicit opt-in for AI-generated labels on completed model-output chunks.
    pub ai_generated: Option<bool>,
    state: SharedAdapterState,
}

impl TeamsChannelContext {
    /// Typed snapshot of the current adapter state (eve's `channel.state`).
    pub fn state(&self) -> TeamsChannelState {
        read_teams_state(&self.state)
    }

    /// Read-modify-write the current adapter state.
    pub fn update_state(&self, mutate: impl FnOnce(&mut TeamsChannelState)) {
        update_teams_state(&self.state, mutate);
    }
}

/// A pending, unanswered HITL Adaptive Card, keyed by request id.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamsPendingApprovalCard {
    pub activity_id: String,
    pub prompt: String,
}

/// JSON-serializable Teams channel state.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamsChannelState {
    /// Bot account captured from the inbound activity recipient.
    pub bot: Option<TeamsChannelAccount>,
    pub channel_id: Option<String>,
    pub conversation_id: Option<String>,
    /// Teams conversation type (`personal`, `groupChat`, `channel`, or platform value).
    pub conversation_type: Option<String>,
    /// Activity id used for thread replies in channel/group contexts.
    pub reply_to_activity_id: Option<String>,
    pub service_url: Option<String>,
    pub team_id: Option<String>,
    pub tenant_id: Option<String>,
    /// User account that triggered the latest turn/session.
    pub triggering_user: Option<TeamsChannelAccount>,
    /// Activity id for the default connection-auth card, when posted.
    #[serde(default)]
    pub pending_auth_activity_id: Option<String>,
    #[serde(default)]
    pub pending_approval_cards: BTreeMap<String, TeamsPendingApprovalCard>,
    #[serde(default)]
    pub approval_responder_accounts: BTreeMap<String, TeamsChannelAccount>,
}

/// HTTP client / base-URL override for [`TeamsChannelConfig`] (`Omit<TeamsApiOptions,
/// "credentials">` in eve).
#[derive(Clone, Debug, Default)]
pub struct TeamsApiConfig {
    pub login_base_url: Option<String>,
}

/// Teams channel credentials.
#[derive(Clone, Default)]
pub struct TeamsChannelCredentials {
    pub app_id: Option<crate::api::TeamsAppId>,
    pub app_password: Option<crate::api::TeamsAppPassword>,
    pub tenant_id: Option<crate::api::TeamsTenantId>,
    pub token_provider: Option<crate::api::TeamsTokenProvider>,
    /// Custom inbound webhook verifier. When supplied, replaces Bot Connector JWT validation.
    pub webhook_verifier: Option<TeamsWebhookVerifier>,
}

impl TeamsChannelCredentials {
    fn as_teams_credentials(&self) -> TeamsCredentials {
        TeamsCredentials {
            app_id: self.app_id.clone(),
            app_password: self.app_password.clone(),
            tenant_id: self.tenant_id.clone(),
            token_provider: self.token_provider.clone(),
        }
    }
}

/// Root or freeform message posted to a proactive Teams conversation.
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum TeamsReceiveInitialMessage {
    Text(String),
    Body(TeamsMessageBody),
}

impl From<TeamsReceiveInitialMessage> for TeamsPostInput {
    fn from(value: TeamsReceiveInitialMessage) -> Self {
        match value {
            TeamsReceiveInitialMessage::Text(text) => TeamsPostInput::Text(text),
            TeamsReceiveInitialMessage::Body(body) => TeamsPostInput::Body(body),
        }
    }
}

/// Target accepted by `receive(teams, { target })` for proactive sessions. `service_url` and
/// `conversation_id` are required. Mutually exclusive: `reply_to_activity_id` threads onto an
/// existing activity, `initial_message` posts a new root that anchors non-personal threads.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TeamsReceiveTarget {
    pub channel_id: Option<String>,
    pub conversation_id: Option<String>,
    pub conversation_type: Option<String>,
    pub initial_message: Option<TeamsReceiveInitialMessage>,
    pub reply_to_activity_id: Option<String>,
    pub service_url: Option<String>,
    pub team_id: Option<String>,
    pub tenant_id: Option<String>,
}

/// Result of an inbound Teams message hook. `None` acknowledges the activity without
/// dispatching.
#[derive(Clone, Debug, Default)]
pub struct TeamsInboundResultValue {
    pub auth: Option<SessionAuthContext>,
    pub context: Option<Vec<String>>,
    /// Overrides the workflow run title without changing the message sent to the model.
    pub title: Option<String>,
}
pub type TeamsInboundResult = Option<TeamsInboundResultValue>;

/// Inbound message hook. Defaults to [`default_on_message`].
pub type OnMessageFn = Arc<
    dyn Fn(
            TeamsInboundMessageContext,
            TeamsMessageActivity,
        ) -> BoxFuture<'static, Result<TeamsInboundResult, BoxError>>
        + Send
        + Sync,
>;

/// Result of a Teams HITL submission authorization hook. `None` rejects the submission.
#[derive(Clone, Debug, Default)]
pub struct TeamsInputResponseResultValue {
    pub auth: Option<SessionAuthContext>,
}
pub type TeamsInputResponseResult = Option<TeamsInputResponseResultValue>;

/// Authorizes HITL card submissions.
pub type OnInputResponseFn = Arc<
    dyn Fn(
            TeamsContext,
            TeamsMessageOrInvokeActivity,
        ) -> BoxFuture<'static, Result<TeamsInputResponseResult, BoxError>>
        + Send
        + Sync,
>;

/// Result of a non-HITL Teams invoke hook.
pub enum TeamsInvokeResult {
    Json(Value),
    Response(ChannelResponse),
    None,
}

/// Handler for non-HITL Teams invoke activities.
pub type OnInvokeFn = Arc<
    dyn Fn(
            TeamsContext,
            TeamsInvokeActivity,
        ) -> BoxFuture<'static, Result<TeamsInvokeResult, BoxError>>
        + Send
        + Sync,
>;

/// Per-event handlers for `teams_channel({ events, .. })`. This is the full shared
/// [`ChannelEvents`] surface (a superset of eve's narrower `TeamsChannelEvents` interface, which
/// only types the subset of lifecycle events the TS channel happens to expose); every event eve
/// implements a default for is covered.
pub type TeamsChannelEvents = ChannelEvents<TeamsChannelContext>;

/// Configuration for [`teams_channel`].
#[derive(Default)]
pub struct TeamsChannelConfig {
    /// Label every native completed model-output chunk when true. Static status messages stay unlabeled.
    pub ai_generated: Option<bool>,
    /// Adaptive Card schema version emitted for HITL input and connection-auth cards. Defaults
    /// to `"1.5"`.
    pub adaptive_card_version: Option<String>,
    pub api: Option<TeamsApiConfig>,
    pub credentials: Option<TeamsChannelCredentials>,
    pub events: Option<TeamsChannelEvents>,
    pub files: Option<TeamsFilesConfig>,
    /// Override the default webhook route path (`/eve/v1/teams`).
    pub route: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    pub on_message: Option<OnMessageFn>,
    pub on_input_response: Option<OnInputResponseFn>,
    pub on_invoke: Option<OnInvokeFn>,
}

/// Options for [`TeamsHandle::request`].
#[derive(Clone, Debug, Default)]
pub struct TeamsRequestOptions {
    pub method: Option<http::Method>,
}

/// Low-level Teams handle exposed to hooks and event handlers.
#[derive(Clone)]
pub struct TeamsHandle {
    pub channel_id: Option<String>,
    pub conversation_id: String,
    pub conversation_type: Option<String>,
    pub reply_to_activity_id: Option<String>,
    pub service_url: String,
    pub team_id: Option<String>,
    pub tenant_id: Option<String>,
    state: SharedAdapterState,
    session: Option<SessionHandle>,
    api: Option<TeamsApiConfig>,
    credentials: TeamsChannelCredentials,
}

impl TeamsHandle {
    fn api_options(&self) -> TeamsApiOptions {
        TeamsApiOptions {
            credentials: Some(self.credentials.as_teams_credentials()),
            login_base_url: self.api.as_ref().and_then(|api| api.login_base_url.clone()),
        }
    }

    fn require_address(&self) -> Result<(String, String), BoxError> {
        let current = read_teams_state(&self.state);
        let conversation_id = current.conversation_id.unwrap_or_default();
        let service_url = current.service_url.unwrap_or_default();
        if conversation_id.is_empty() || service_url.is_empty() {
            return Err(
                "teamsChannel: missing serviceUrl or conversationId for outbound message.".into(),
            );
        }
        Ok((conversation_id, service_url))
    }

    fn anchor(&self, posted: &TeamsPostedActivity) {
        if posted.id.is_empty() {
            return;
        }
        let current = read_teams_state(&self.state);
        if current.reply_to_activity_id.is_some() || !receipts::is_channel(&current) {
            return;
        }
        let Some(conversation_id) = current.conversation_id.clone() else {
            return;
        };
        update_teams_state(&self.state, |state| {
            state.reply_to_activity_id = Some(posted.id.clone());
        });
        if let Some(session) = &self.session
            && let Some(continuation) = session.continuation()
        {
            let token = teams_continuation_token(
                &conversation_id,
                Some(&posted.id),
                current.tenant_id.as_deref(),
            );
            let _ = continuation.alias(&token);
        }
    }

    /// Raw Bot Connector API escape hatch.
    pub async fn request(
        &self,
        path: &str,
        body: Option<&Value>,
        options: TeamsRequestOptions,
    ) -> Result<TeamsApiResponse, BoxError> {
        let (_, service_url) = self.require_address()?;
        call_teams_connector_api(
            &service_url,
            path,
            options.method.unwrap_or(http::Method::POST),
            body,
            &self.api_options(),
        )
        .await
    }

    /// Sends a Bot Framework activity to the current conversation.
    pub async fn send_activity(
        &self,
        activity: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedActivity, BoxError> {
        let (conversation_id, service_url) = self.require_address()?;
        let current = read_teams_state(&self.state);
        let body = build_outbound_activity(&current, activity.into());
        let posted = match &current.reply_to_activity_id {
            Some(reply_to) => {
                reply_to_teams_activity(
                    &service_url,
                    &conversation_id,
                    reply_to,
                    &body,
                    &self.api_options(),
                )
                .await?
            }
            None => {
                send_teams_activity(&service_url, &conversation_id, &body, &self.api_options())
                    .await?
            }
        };
        self.anchor(&posted);
        Ok(posted)
    }

    /// Sends a Bot Framework reply to the current thread anchor. Errors if no anchor is set
    /// (e.g. personal chats); use [`Self::send_activity`] there.
    pub async fn reply_to_activity(
        &self,
        activity: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedActivity, BoxError> {
        let (conversation_id, service_url) = self.require_address()?;
        let current = read_teams_state(&self.state);
        let activity_id = current
            .reply_to_activity_id
            .clone()
            .ok_or("teamsChannel: missing reply activity id.")?;
        let body = build_outbound_activity(&current, activity.into());
        reply_to_teams_activity(
            &service_url,
            &conversation_id,
            &activity_id,
            &body,
            &self.api_options(),
        )
        .await
    }

    pub async fn update_activity(
        &self,
        activity_id: &str,
        activity: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedActivity, BoxError> {
        let (conversation_id, service_url) = self.require_address()?;
        let body = build_update_activity(activity.into())?;
        let normalized_conversation_id =
            normalize_teams_continuation_address(&conversation_id, None).conversation_id;
        update_teams_activity(
            &service_url,
            &normalized_conversation_id,
            activity_id,
            &body,
            &self.api_options(),
        )
        .await
    }

    /// Triggers Teams' typing indicator.
    pub async fn start_typing(&self) -> Result<(), BoxError> {
        let (conversation_id, service_url) = self.require_address()?;
        trigger_teams_typing_indicator(&service_url, &conversation_id, &self.api_options()).await
    }
}

/// Conversation-scoped Teams operations.
#[derive(Clone)]
pub struct TeamsThread {
    handle: TeamsHandle,
}

impl TeamsThread {
    /// Builds a Teams mention entity and matching text for one user.
    pub fn mention_user(&self, id: &str, name: Option<&str>) -> TeamsMention {
        teams_mention_user(id, name)
    }

    pub async fn post(
        &self,
        message: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedActivity, BoxError> {
        self.handle.send_activity(message).await
    }

    /// Starts Teams' typing indicator. Ignores failures.
    pub async fn start_typing(&self) {
        if let Err(error) = self.handle.start_typing().await {
            tracing::warn!(error = %error, "Teams typing indicator failed — swallowed");
        }
    }

    pub async fn update(
        &self,
        activity_id: &str,
        message: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedActivity, BoxError> {
        self.handle.update_activity(activity_id, message).await
    }
}

/// Builds a Teams mention entity and matching text for one channel account (`teamsMentionUser`).
pub fn teams_mention_user(id: &str, name: Option<&str>) -> TeamsMention {
    let label = name.unwrap_or(id);
    TeamsMention {
        mentioned: TeamsChannelAccount {
            aad_object_id: None,
            id: id.to_string(),
            name: name.map(str::to_string),
            role: None,
        },
        text: format!("<at>{label}</at>"),
        kind: TeamsMentionKind::Mention,
    }
}

fn read_teams_state(state: &SharedAdapterState) -> TeamsChannelState {
    let snapshot = state.lock().clone();
    serde_json::from_value(Value::Object(snapshot)).unwrap_or_default()
}

/// The two fields a `deliver` payload's adapter-state patch may carry for Teams
/// (`Partial<TeamsChannelState>` in eve). A separate, all-`Option` shape from
/// [`TeamsChannelState`] itself so a field the patch omits is distinguishable from one the patch
/// explicitly clears to empty.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TeamsApprovalStatePatch {
    #[serde(default)]
    pending_approval_cards: Option<BTreeMap<String, TeamsPendingApprovalCard>>,
    #[serde(default)]
    approval_responder_accounts: Option<BTreeMap<String, TeamsChannelAccount>>,
}

/// Merges a `deliver` payload's `pendingApprovalCards` / `approvalResponderAccounts` state patch
/// onto the live channel state (`teamsChannel.ts:320-334`).
///
/// The two fields merge with opposite precedence, exactly as eve does: a card the live state
/// already knows about wins over one the patch repeats (cards accumulate as approvals come in
/// from different requests; a stale patch must never erase a newer card), while a responder
/// account the patch supplies wins over one already recorded (the latest account info is the
/// freshest). `ChannelRespondOptions.state` / `ChannelSendOptions.state` reaches `payload.state`
/// for an in-flight session, but — unlike a brand-new session, which does get the whole patch
/// shallow-merged onto its adapter state — the framework leaves a running session's
/// `payload.state` untouched for the channel's own `deliver` hook to consume, matching eve. This
/// hook is that consumer: it applies these two fields with eve's precedence directly onto the
/// live state.
fn merge_teams_approval_state(payload: &ChannelDelivery, state: &SharedAdapterState) {
    let Some(patch_state) = &payload.state else {
        return;
    };
    let patch: TeamsApprovalStatePatch =
        serde_json::from_value(Value::Object(patch_state.clone())).unwrap_or_default();
    if patch.pending_approval_cards.is_none() && patch.approval_responder_accounts.is_none() {
        return;
    }
    update_teams_state(state, |current| {
        if let Some(cards) = patch.pending_approval_cards {
            let mut merged = cards;
            merged.extend(current.pending_approval_cards.clone());
            current.pending_approval_cards = merged;
        }
        if let Some(responders) = patch.approval_responder_accounts {
            let mut merged = current.approval_responder_accounts.clone();
            merged.extend(responders);
            current.approval_responder_accounts = merged;
        }
    });
}

fn teams_state_to_object(state: &TeamsChannelState) -> JsonObject {
    match serde_json::to_value(state) {
        Ok(Value::Object(object)) => object,
        _ => JsonObject::new(),
    }
}

fn write_teams_state(state: &SharedAdapterState, value: &TeamsChannelState) {
    *state.lock() = teams_state_to_object(value);
}

fn update_teams_state(state: &SharedAdapterState, mutate: impl FnOnce(&mut TeamsChannelState)) {
    let mut current = read_teams_state(state);
    mutate(&mut current);
    write_teams_state(state, &current);
}

fn new_state_handle(state: TeamsChannelState) -> SharedAdapterState {
    Arc::new(Mutex::new(teams_state_to_object(&state)))
}

fn initial_teams_state() -> TeamsChannelState {
    TeamsChannelState::default()
}

fn build_teams_handle(
    config: &TeamsChannelConfig,
    session: Option<SessionHandle>,
    state: SharedAdapterState,
) -> TeamsHandle {
    let snapshot = read_teams_state(&state);
    TeamsHandle {
        channel_id: snapshot.channel_id.clone(),
        conversation_id: snapshot.conversation_id.clone().unwrap_or_default(),
        conversation_type: snapshot.conversation_type.clone(),
        reply_to_activity_id: snapshot.reply_to_activity_id.clone(),
        service_url: snapshot.service_url.clone().unwrap_or_default(),
        team_id: snapshot.team_id.clone(),
        tenant_id: snapshot.tenant_id.clone(),
        state,
        session,
        api: config.api.clone(),
        credentials: config.credentials.clone().unwrap_or_default(),
    }
}

fn build_teams_binding(
    config: &TeamsChannelConfig,
    session: Option<SessionHandle>,
    state: SharedAdapterState,
) -> TeamsContext {
    let handle = build_teams_handle(config, session, state);
    TeamsContext {
        thread: TeamsThread {
            handle: handle.clone(),
        },
        teams: handle,
    }
}

fn rebuild_teams_context(
    config: &TeamsChannelConfig,
    state: SharedAdapterState,
    session: Option<SessionHandle>,
) -> TeamsChannelContext {
    let binding = build_teams_binding(config, session, state.clone());
    TeamsChannelContext {
        teams: binding.teams,
        thread: binding.thread,
        ai_generated: config.ai_generated,
        adaptive_card_version: config
            .adaptive_card_version
            .clone()
            .unwrap_or_else(|| "1.5".to_string()),
        state,
    }
}

fn teams_audience(conversation_type: Option<&str>) -> ChannelAudience {
    match conversation_type {
        Some("personal") | Some("groupChat") => ChannelAudience::Private,
        _ => ChannelAudience::Unknown,
    }
}

async fn verify_inbound(
    request: &ChannelRequest,
    credentials: Option<&TeamsChannelCredentials>,
) -> Option<String> {
    let has_webhook_verifier = credentials
        .and_then(|c| c.webhook_verifier.clone())
        .is_some();
    let options = TeamsVerifyOptions {
        app_id: if has_webhook_verifier {
            None
        } else {
            credentials.and_then(|c| c.app_id.clone())
        },
        webhook_verifier: credentials.and_then(|c| c.webhook_verifier.clone()),
        ..Default::default()
    };
    match verify_teams_request(request, &options).await {
        Ok(body) => Some(body),
        Err(error) => {
            tracing::warn!(error = %error, "teams inbound verification failed");
            None
        }
    }
}

fn default_on_message_fn() -> OnMessageFn {
    Arc::new(|ctx, message| Box::pin(default_on_message(ctx, message)))
}

fn default_on_input_response(
    _ctx: TeamsContext,
    activity: TeamsMessageOrInvokeActivity,
) -> Pin<Box<dyn Future<Output = Result<TeamsInputResponseResult, BoxError>> + Send>> {
    Box::pin(async move {
        Ok(Some(TeamsInputResponseResultValue {
            auth: Some(default_teams_auth(&activity)),
        }))
    })
}

fn default_on_input_response_fn() -> OnInputResponseFn {
    Arc::new(default_on_input_response)
}

fn reject_input_fn() -> OnInputResponseFn {
    Arc::new(|_ctx, _activity| Box::pin(async { Ok(None) }))
}

/// Teams channel factory for Bot Framework Activities and proactive messages.
pub fn teams_channel(config: TeamsChannelConfig) -> TeamsChannel {
    try_teams_channel(config).unwrap_or_else(|error| panic!("{error}"))
}

/// [`teams_channel`] returning configuration errors instead of panicking.
pub fn try_teams_channel(config: TeamsChannelConfig) -> Result<TeamsChannel, BoxError> {
    let files_policy = Arc::new(normalize_teams_files_policy(config.files.clone()));
    let on_message = config
        .on_message
        .clone()
        .unwrap_or_else(default_on_message_fn);
    let on_input_response = config.on_input_response.clone().unwrap_or_else(|| {
        if config.on_message.is_some() {
            reject_input_fn()
        } else {
            default_on_input_response_fn()
        }
    });
    let merged_events = merge_teams_events(config.events.clone(), default_events());
    let route_path = config
        .route
        .clone()
        .unwrap_or_else(|| "/eve/v1/teams".to_string());
    let turn_policy = config.turn_policy;
    let config = Arc::new(config);

    let route_config = config.clone();
    let route_files_policy = files_policy.clone();
    let route_on_message = on_message.clone();
    let route_on_input_response = on_input_response.clone();
    let routes = vec![post(route_path, move |request, args| {
        let config = route_config.clone();
        let files_policy = route_files_policy.clone();
        let on_message = route_on_message.clone();
        let on_input_response = route_on_input_response.clone();
        async move {
            teams_route_handler(
                config,
                files_policy,
                on_message,
                on_input_response,
                request,
                args,
            )
            .await
        }
    })];

    let fetch_file_config = config.clone();
    let fetch_file_policy = (*files_policy).clone();
    let fetch_file = create_teams_fetch_file(
        fetch_file_policy,
        TeamsApiOptions {
            credentials: fetch_file_config
                .credentials
                .as_ref()
                .map(TeamsChannelCredentials::as_teams_credentials),
            login_base_url: fetch_file_config
                .api
                .as_ref()
                .and_then(|api| api.login_base_url.clone()),
        },
    );

    let context_config = config.clone();
    let receive_config = config.clone();

    let mut definition = ChannelDefinition::<TeamsChannelContext>::new(routes)
        .kind_hint("teams")
        .state(initial_teams_state())
        .fetch_file(move |url, context| {
            let fetch_file = fetch_file.clone();
            async move { fetch_file(url, context).await }
        })
        .metadata(|state: &JsonObject| {
            let teams_state: TeamsChannelState =
                serde_json::from_value(Value::Object(state.clone())).unwrap_or_default();
            Ok(serde_json::to_value(crate::TeamsInstrumentationMetadata {
                channel_id: teams_state.channel_id,
                conversation_type: teams_state.conversation_type,
                team_id: teams_state.team_id,
            })?)
        })
        .audience(|audience_context: &AudienceContext| {
            let teams_state: TeamsChannelState = audience_context
                .state
                .as_ref()
                .and_then(|state| serde_json::from_value(Value::Object(state.clone())).ok())
                .unwrap_or_default();
            Ok(teams_audience(teams_state.conversation_type.as_deref()))
        })
        .context(move |state: SharedAdapterState, session: SessionHandle| {
            Ok(rebuild_teams_context(&context_config, state, Some(session)))
        })
        .deliver(
            |payload: ChannelDelivery, ctx: ChannelContext<TeamsChannelContext>| async move {
                merge_teams_approval_state(&payload, &ctx.state);
                Ok(None)
            },
        )
        .receive(move |input: ReceiveInput, ctx: ChannelReceiveContext| {
            let config = receive_config.clone();
            async move { teams_receive(input, ctx, config).await }
        })
        .events(merged_events);
    if let Some(policy) = config
        .files
        .as_ref()
        .and_then(|files| files.upload_policy.clone())
    {
        definition = definition.upload_policy(policy);
    }
    if let Some(policy) = turn_policy {
        definition = definition.turn_policy(policy);
    }
    Ok(try_define_channel(definition)?)
}

async fn teams_route_handler(
    config: Arc<TeamsChannelConfig>,
    files_policy: Arc<TeamsFilesPolicy>,
    on_message: OnMessageFn,
    on_input_response: OnInputResponseFn,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let Some(body) = verify_inbound(&request, config.credentials.as_ref()).await else {
        return Ok(ChannelResponse::text(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        ));
    };

    let raw: Value = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(error = %error, "inbound Teams body is not valid JSON");
            return Ok(teams_ok());
        }
    };

    let Some(activity) = parse_teams_activity(&raw) else {
        return Ok(teams_ok());
    };

    match activity {
        TeamsActivity::Message(message) => {
            if is_teams_input_response_activity(&TeamsActivity::Message(message.clone())) {
                let config = config.clone();
                let on_input_response = on_input_response.clone();
                let from = args.from.clone();
                args.wait_until(Box::pin(async move {
                    if let Some(retirement) = dispatch_input_responses(
                        TeamsMessageOrInvokeActivity::Message(message),
                        config,
                        on_input_response,
                        from,
                    )
                    .await
                    {
                        retirement.await;
                    }
                }));
            } else {
                let config = config.clone();
                let files_policy = files_policy.clone();
                let on_message = on_message.clone();
                let from = args.from.clone();
                let resolve_session = args.resolve_session.clone();
                args.wait_until(Box::pin(async move {
                    dispatch_message(
                        message,
                        config,
                        files_policy,
                        on_message,
                        from,
                        resolve_session,
                    )
                    .await;
                }));
            }
            Ok(teams_ok())
        }
        TeamsActivity::Invoke(activity) => {
            handle_invoke(
                activity,
                config,
                on_input_response,
                args.from.clone(),
                args.wait_until.clone(),
                args.resolve_session.clone(),
            )
            .await
        }
        TeamsActivity::ConversationUpdate(_) => Ok(teams_ok()),
    }
}

async fn dispatch_message(
    activity: TeamsMessageActivity,
    config: Arc<TeamsChannelConfig>,
    files_policy: Arc<TeamsFilesPolicy>,
    on_message: OnMessageFn,
    from: ChannelFrom,
    resolve_session: ChannelResolveSession,
) {
    let state = state_from_activity(&TeamsMessageOrInvokeActivity::Message(activity.clone()));
    let continuation_token = match state_token(&state) {
        Ok(token) => token,
        Err(error) => {
            tracing::error!(error = %error, "Teams message state token failed");
            return;
        }
    };
    let shared_state = new_state_handle(state.clone());
    let binding = build_teams_binding(&config, None, shared_state);
    let ctx = TeamsInboundMessageContext {
        teams: binding.teams,
        thread: binding.thread,
        resolve_session,
        continuation_token: continuation_token.clone(),
    };

    let result = match on_message(ctx, activity.clone()).await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(error = %error, "Teams message handler failed");
            return;
        }
    };
    let Some(result) = result else { return };

    let file_parts = collect_teams_file_parts(&activity.attachments, &files_policy);
    let turn_message = build_teams_turn_message(&activity.text, file_parts);
    let inbound_context = TeamsInboundContext {
        activity_id: activity.id.clone(),
        bot_id: Some(activity.recipient.id.clone()),
        channel_id: activity.teams_channel_id.clone(),
        conversation_id: activity.conversation.id.clone(),
        conversation_type: activity.conversation_type.clone(),
        is_mentioned: Some(activity.is_bot_mentioned),
        scope: activity.scope,
        team_id: activity.team_id.clone(),
        tenant_id: activity.tenant_id.clone(),
        user_id: activity.from.id.clone(),
        user_name: activity.from.name.clone(),
    };
    let mut context_lines = vec![format_teams_context_block(&inbound_context)];
    if let Some(extra) = result.context {
        context_lines.extend(extra);
    }

    let source = match from(&continuation_token) {
        Ok(source) => source,
        Err(error) => {
            tracing::error!(error = %error, "Teams message delivery failed");
            return;
        }
    };
    if let Err(error) = source
        .send(
            turn_message,
            ChannelSendOptions {
                auth: result.auth,
                context: Some(context_lines),
                state: Some(teams_state_to_object(&state)),
                title: result.title,
                ..Default::default()
            },
        )
        .await
    {
        tracing::error!(error = %error, "Teams message delivery failed");
    }
}

async fn handle_invoke(
    activity: TeamsInvokeActivity,
    config: Arc<TeamsChannelConfig>,
    on_input_response: OnInputResponseFn,
    from: ChannelFrom,
    wait_until: WaitUntilFn,
    resolve_session: ChannelResolveSession,
) -> Result<ChannelResponse, BoxError> {
    if let Some(reveal) = crate::authorization::read_reveal(&activity) {
        let wrapped = TeamsMessageOrInvokeActivity::Invoke(activity.clone());
        let state = state_from_activity(&wrapped);
        let binding = build_teams_binding(&config, None, new_state_handle(state.clone()));
        let ctx = TeamsContext {
            teams: binding.teams,
            thread: binding.thread,
        };
        let auth = match on_input_response(ctx, wrapped).await {
            Ok(Some(result)) => result.auth,
            Ok(None) => None,
            Err(error) => {
                tracing::error!(error = %error, "Teams sign-in press authorization failed");
                None
            }
        };
        let token = match &reveal.reply_to_activity_id {
            Some(root) => teams_continuation_token(
                &activity.conversation.id,
                Some(root),
                activity.tenant_id.as_deref(),
            ),
            None => state_token(&state)?,
        };
        let session = if auth.is_some() {
            match resolve_session(&token).await {
                Ok(session) => session,
                Err(error) => {
                    tracing::error!(error = %error, "Teams sign-in session lookup failed");
                    None
                }
            }
        } else {
            None
        };
        return Ok(ChannelResponse::ok_json(
            &crate::authorization::answer_reveal(
                session,
                auth.as_ref(),
                &reveal,
                config.adaptive_card_version.as_deref().unwrap_or("1.5"),
                activity.from.name.as_deref().unwrap_or(&activity.from.id),
            )
            .await,
        ));
    }
    let teams_activity = TeamsActivity::Invoke(activity.clone());
    if is_teams_input_response_activity(&teams_activity) {
        let retirement = dispatch_input_responses(
            TeamsMessageOrInvokeActivity::Invoke(activity),
            config,
            on_input_response,
            from,
        )
        .await;
        if let Some(retirement) = retirement {
            wait_until(retirement);
            return Ok(ChannelResponse::ok_json(&teams_invoke_response(
                Some(INACTIVE_REQUEST_NOTICE),
                None,
            )));
        }
        return Ok(ChannelResponse::ok_json(&teams_invoke_response(None, None)));
    }

    let Some(on_invoke) = &config.on_invoke else {
        return Ok(teams_ok());
    };
    let state = state_from_activity(&TeamsMessageOrInvokeActivity::Invoke(activity.clone()));
    let shared_state = new_state_handle(state);
    let binding = build_teams_binding(&config, None, shared_state);
    let ctx = TeamsContext {
        teams: binding.teams,
        thread: binding.thread,
    };
    match on_invoke(ctx, activity).await? {
        TeamsInvokeResult::Response(response) => Ok(response),
        TeamsInvokeResult::Json(value) => Ok(ChannelResponse::ok_json(&value)),
        TeamsInvokeResult::None => Ok(teams_ok()),
    }
}

async fn dispatch_input_responses(
    activity: TeamsMessageOrInvokeActivity,
    config: Arc<TeamsChannelConfig>,
    on_input_response: OnInputResponseFn,
    from: ChannelFrom,
) -> Option<BoxFuture<'static, ()>> {
    let teams_activity = activity.as_teams_activity();
    let input_responses = derive_teams_input_responses(&teams_activity);
    if input_responses.is_empty() {
        return None;
    }
    let state = state_from_activity(&activity);
    let shared_state = new_state_handle(state.clone());
    let binding = build_teams_binding(&config, None, shared_state);
    let retirement_thread = binding.thread.clone();
    let ctx = TeamsContext {
        teams: binding.teams,
        thread: binding.thread,
    };
    let result = match on_input_response(ctx, activity.clone()).await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(error = %error, "Teams input response authorization failed");
            return None;
        }
    };
    let result = result?;

    let token = resolve_input_continuation_token(&activity, &state);
    let source = match from(&token) {
        Ok(source) => source,
        Err(error) => {
            tracing::error!(error = %error, "Teams input response delivery failed");
            return None;
        }
    };
    let state_patch = approval_response_state_patch(&activity, result.auth.as_ref());
    if let Err(error) = source
        .respond(
            input_responses,
            ChannelRespondOptions {
                auth: result.auth,
                state: state_patch,
                ..Default::default()
            },
        )
        .await
    {
        if is_unanswerable_response_error(error.as_ref()) {
            let prompt = read_teams_tool_approval_prompt(&teams_activity);
            let activity_id = activity.reply_to_id().map(str::to_string);
            return Some(Box::pin(async move {
                if let Some(activity_id) = activity_id {
                    let body = render_inactive_input_request_message(prompt.as_deref());
                    if let Err(error) = retirement_thread.update(&activity_id, body).await {
                        tracing::error!(%error, "inactive Teams prompt edit failed");
                    }
                }
            }));
        }
        tracing::error!(error = %error, "Teams input response delivery failed");
    }
    None
}

fn state_from_activity(activity: &TeamsMessageOrInvokeActivity) -> TeamsChannelState {
    let reply_to_root = teams_thread_root_activity_id(activity);
    let address =
        normalize_teams_continuation_address(&activity.conversation.id, reply_to_root.as_deref());
    TeamsChannelState {
        bot: Some(activity.recipient.clone()),
        channel_id: activity.teams_channel_id.clone(),
        conversation_id: Some(activity.conversation.id.clone()),
        conversation_type: activity
            .conversation_type
            .clone()
            .or_else(|| Some(activity.scope().as_str().to_string())),
        pending_auth_activity_id: None,
        reply_to_activity_id: address.reply_to_activity_id,
        service_url: Some(activity.service_url.clone()),
        team_id: activity.team_id.clone(),
        tenant_id: activity.tenant_id.clone(),
        triggering_user: Some(activity.from.clone()),
        pending_approval_cards: BTreeMap::new(),
        approval_responder_accounts: BTreeMap::new(),
    }
}

fn resolve_input_continuation_token(
    activity: &TeamsMessageOrInvokeActivity,
    state: &TeamsChannelState,
) -> String {
    let teams_activity = activity.as_teams_activity();
    match read_teams_input_reply_to_activity_id(&teams_activity) {
        Some(reply_to_activity_id) => teams_continuation_token(
            &activity.conversation.id,
            Some(&reply_to_activity_id),
            activity.tenant_id.as_deref(),
        ),
        None => state_token(state).unwrap_or_default(),
    }
}

/// Computes the state patch eve's `approvalResponseStatePatch` forwards to `.respond()`:
/// records the responder's Teams account and re-anchors `pendingApprovalCards[requestId]` when
/// a tool-approval response carries its own `replyToId`. See the `deliver()` hook above for why
/// this patch cannot currently reach an already-running session's live state.
fn approval_response_state_patch(
    activity: &TeamsMessageOrInvokeActivity,
    auth: Option<&SessionAuthContext>,
) -> Option<JsonObject> {
    let auth = auth?;
    let teams_activity = activity.as_teams_activity();
    if !is_teams_tool_approval_response_activity(&teams_activity) {
        return None;
    }
    let mut responder_accounts = BTreeMap::new();
    responder_accounts.insert(auth.principal_id.clone(), activity.from.clone());

    let request_id = derive_teams_input_responses(&teams_activity)
        .into_iter()
        .next()
        .map(|r| r.request_id);
    let activity_id = activity.reply_to_id().map(str::to_string);
    let pending_approval_cards = match (request_id, activity_id) {
        (Some(request_id), Some(activity_id)) => {
            let mut cards = BTreeMap::new();
            cards.insert(
                request_id,
                TeamsPendingApprovalCard {
                    activity_id,
                    prompt: read_teams_tool_approval_prompt(&teams_activity)
                        .unwrap_or_else(|| "Tool approval".to_string()),
                },
            );
            Some(cards)
        }
        _ => None,
    };

    let mut patch = serde_json::Map::new();
    patch.insert(
        "approvalResponderAccounts".to_string(),
        serde_json::to_value(&responder_accounts).ok()?,
    );
    if let Some(cards) = pending_approval_cards {
        patch.insert(
            "pendingApprovalCards".to_string(),
            serde_json::to_value(&cards).ok()?,
        );
    }
    Some(patch)
}

fn state_token(state: &TeamsChannelState) -> Result<String, BoxError> {
    let conversation_id = state
        .conversation_id
        .clone()
        .ok_or("teamsChannel: missing conversation id.")?;
    Ok(teams_continuation_token(
        &conversation_id,
        state.reply_to_activity_id.as_deref(),
        state.tenant_id.as_deref(),
    ))
}

fn build_outbound_activity(
    state: &TeamsChannelState,
    message: TeamsPostInput,
) -> TeamsOutboundActivity {
    if let TeamsPostInput::Typing = message {
        return TeamsOutboundActivity {
            body: TeamsMessageBody::default(),
            conversation: None,
            from: None,
            recipient: None,
            reply_to_id: None,
            activity_type: TeamsOutboundActivityType::Typing,
        };
    }

    let body = normalize_teams_post_input(message);
    let channel_data = merge_channel_data(state, body.channel_data.clone());
    TeamsOutboundActivity {
        body: TeamsMessageBody {
            channel_data,
            ..body
        },
        conversation: state.conversation_id.as_ref().map(|id| {
            let mut object = JsonObject::new();
            object.insert("id".to_string(), json!(id));
            object
        }),
        from: state.bot.clone(),
        recipient: None,
        reply_to_id: state.reply_to_activity_id.clone(),
        activity_type: TeamsOutboundActivityType::Message,
    }
}

fn build_update_activity(message: TeamsPostInput) -> Result<TeamsOutboundActivity, BoxError> {
    if let TeamsPostInput::Typing = message {
        return Err("teamsChannel: cannot replace an activity with a typing indicator.".into());
    }
    let body = normalize_teams_post_input(message);
    Ok(TeamsOutboundActivity {
        body,
        conversation: None,
        from: None,
        recipient: None,
        reply_to_id: None,
        activity_type: TeamsOutboundActivityType::Message,
    })
}

fn merge_channel_data(
    state: &TeamsChannelState,
    channel_data: Option<JsonObject>,
) -> Option<JsonObject> {
    let mut merged = channel_data.unwrap_or_default();
    if let Some(tenant_id) = &state.tenant_id {
        merged.insert("tenant".to_string(), json!({ "id": tenant_id }));
    }
    if let Some(team_id) = &state.team_id {
        merged.insert("team".to_string(), json!({ "id": team_id }));
    }
    if let Some(channel_id) = &state.channel_id {
        merged.insert("channel".to_string(), json!({ "id": channel_id }));
    }
    if merged.is_empty() {
        None
    } else {
        Some(merged)
    }
}

fn teams_ok() -> ChannelResponse {
    ChannelResponse::text(StatusCode::OK, "ok")
}

async fn teams_receive(
    input: ReceiveInput,
    ctx: ChannelReceiveContext,
    config: Arc<TeamsChannelConfig>,
) -> Result<adam_channel::Delivery, BoxError> {
    adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())?;
    let target: TeamsReceiveTarget = input
        .target_as()
        .map_err(|error| format!("invalid teams receive target: {error}"))?;
    let service_url = target
        .service_url
        .filter(|value| !value.is_empty())
        .ok_or("teamsChannel: receive requires target.serviceUrl and target.conversationId.")?;
    let conversation_id = target
        .conversation_id
        .filter(|value| !value.is_empty())
        .ok_or("teamsChannel: receive requires target.serviceUrl and target.conversationId.")?;
    if target.initial_message.is_some() && target.reply_to_activity_id.is_some() {
        return Err("teamsChannel: receive: `replyToActivityId` and `initialMessage` are mutually exclusive.".into());
    }

    let mut state = TeamsChannelState {
        channel_id: target.channel_id,
        conversation_id: Some(conversation_id.clone()),
        conversation_type: target.conversation_type,
        reply_to_activity_id: target.reply_to_activity_id,
        service_url: Some(service_url),
        team_id: target.team_id,
        tenant_id: target.tenant_id,
        ..initial_teams_state()
    };

    if let Some(initial_message) = target.initial_message {
        let shared_state = new_state_handle(state.clone());
        let binding = build_teams_binding(&config, None, shared_state);
        let posted = binding.thread.post(initial_message).await?;
        if receipts::is_channel(&state) && !posted.id.is_empty() {
            state.reply_to_activity_id = Some(posted.id);
        }
    }

    let token = teams_continuation_token(
        &conversation_id,
        state.reply_to_activity_id.as_deref(),
        state.tenant_id.as_deref(),
    );
    let source = ctx.from(&token)?;
    source
        .send_delivery(
            input.message,
            ChannelSendOptions {
                context: input.context,
                history: input.history,
                title: input.title,
                idempotency_key: input.idempotency_key,
                auth: input.auth,
                output_schema: input.output_schema,
                state: Some(teams_state_to_object(&state)),
                ..Default::default()
            },
        )
        .await
}

fn merge_teams_events(
    user: Option<TeamsChannelEvents>,
    default: TeamsChannelEvents,
) -> TeamsChannelEvents {
    let Some(user) = user else {
        return default;
    };
    TeamsChannelEvents {
        approval_candidate: user.approval_candidate.or(default.approval_candidate),
        approval_settled: user.approval_settled.or(default.approval_settled),
        context_cleared: user.context_cleared.or(default.context_cleared),
        compaction_requested: user.compaction_requested.or(default.compaction_requested),
        compaction_completed: user.compaction_completed.or(default.compaction_completed),
        turn_started: user.turn_started.or(default.turn_started),
        actions_requested: user.actions_requested.or(default.actions_requested),
        action_partial: user.action_partial.or(default.action_partial),
        action_result: user.action_result.or(default.action_result),
        message_completed: user.message_completed.or(default.message_completed),
        message_appended: user.message_appended.or(default.message_appended),
        reasoning_appended: user.reasoning_appended.or(default.reasoning_appended),
        reasoning_completed: user.reasoning_completed.or(default.reasoning_completed),
        input_requested: user.input_requested.or(default.input_requested),
        input_resolved: user.input_resolved.or(default.input_resolved),
        turn_failed: user.turn_failed.or(default.turn_failed),
        turn_completed: user.turn_completed.or(default.turn_completed),
        turn_cancelled: user.turn_cancelled.or(default.turn_cancelled),
        session_waiting: user.session_waiting.or(default.session_waiting),
        authorization_required: user
            .authorization_required
            .or(default.authorization_required),
        authorization_completed: user
            .authorization_completed
            .or(default.authorization_completed),
        session_failed: user.session_failed.or(default.session_failed),
        session_completed: user.session_completed.or(default.session_completed),
    }
}

#[cfg(test)]
#[path = "teams_route_tests.rs"]
mod teams_route_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbound::{TeamsActivityBase, TeamsConversationAccount, TeamsConversationScope};
    use pretty_assertions::assert_eq;

    fn base_activity() -> TeamsActivityBase {
        TeamsActivityBase {
            channel_data: JsonObject::new(),
            conversation: TeamsConversationAccount {
                conversation_type: Some("channel".to_string()),
                id: "CONV".to_string(),
                is_group: None,
                name: None,
                tenant_id: None,
            },
            conversation_type: Some("channel".to_string()),
            from: TeamsChannelAccount {
                id: "USER".into(),
                ..Default::default()
            },
            id: "ACT1".to_string(),
            raw: JsonObject::new(),
            recipient: TeamsChannelAccount {
                id: "BOT".into(),
                ..Default::default()
            },
            service_url: "https://smba.example.test/teams".to_string(),
            tenant_id: Some("TENANT".to_string()),
            team_id: Some("TEAM".to_string()),
            teams_channel_id: Some("CHANNEL".to_string()),
        }
    }

    fn message_activity() -> TeamsMessageActivity {
        TeamsMessageActivity {
            base: base_activity(),
            attachments: Vec::new(),
            is_bot_mentioned: true,
            mentions: Vec::new(),
            reply_to_id: None,
            scope: TeamsConversationScope::Channel,
            text: "hello".to_string(),
            text_format: None,
            value: None,
        }
    }

    #[test]
    fn state_from_activity_normalizes_suffixed_channel_conversation_ids() {
        let mut activity = message_activity();
        activity.base.conversation.id = "CONV;messageid=THREAD_ROOT".to_string();
        activity.reply_to_id = Some("VOLATILE_ACTIVITY".to_string());
        let state = state_from_activity(&TeamsMessageOrInvokeActivity::Message(activity));
        assert_eq!(
            state.conversation_id.as_deref(),
            Some("CONV;messageid=THREAD_ROOT")
        );
        assert_eq!(state.reply_to_activity_id.as_deref(), Some("THREAD_ROOT"));
    }

    #[test]
    fn build_outbound_activity_merges_channel_data_and_sets_reply_to() {
        let state = TeamsChannelState {
            bot: Some(TeamsChannelAccount {
                id: "BOT".into(),
                ..Default::default()
            }),
            conversation_id: Some("CONV".into()),
            reply_to_activity_id: Some("ROOT".into()),
            tenant_id: Some("TENANT".into()),
            team_id: Some("TEAM".into()),
            channel_id: Some("CHANNEL".into()),
            ..Default::default()
        };
        let activity = build_outbound_activity(&state, TeamsPostInput::Text("hi".into()));
        assert_eq!(activity.reply_to_id.as_deref(), Some("ROOT"));
        assert_eq!(activity.body.text.as_deref(), Some("hi"));
        let channel_data = activity.body.channel_data.unwrap();
        assert_eq!(channel_data.get("tenant").unwrap()["id"], "TENANT");
        assert_eq!(channel_data.get("team").unwrap()["id"], "TEAM");
        assert_eq!(channel_data.get("channel").unwrap()["id"], "CHANNEL");
    }

    #[test]
    fn build_outbound_activity_passes_typing_through_untouched() {
        let state = TeamsChannelState::default();
        let activity = build_outbound_activity(&state, TeamsPostInput::Typing);
        assert_eq!(activity.activity_type, TeamsOutboundActivityType::Typing);
        assert!(activity.body.text.is_none());
    }

    #[test]
    fn build_update_activity_rejects_typing() {
        assert!(build_update_activity(TeamsPostInput::Typing).is_err());
    }

    #[test]
    fn build_update_activity_strips_addressing_fields() {
        let activity = build_update_activity(TeamsPostInput::Text("updated".into())).unwrap();
        assert!(activity.conversation.is_none());
        assert!(activity.from.is_none());
        assert!(activity.reply_to_id.is_none());
        assert_eq!(activity.body.text.as_deref(), Some("updated"));
    }

    #[test]
    fn state_token_requires_a_conversation_id() {
        assert!(state_token(&TeamsChannelState::default()).is_err());
        let state = TeamsChannelState {
            conversation_id: Some("CONV".into()),
            ..Default::default()
        };
        assert_eq!(state_token(&state).unwrap(), "_:CONV:");
    }

    #[test]
    fn on_input_response_default_is_asymmetric_with_on_message() {
        // No custom on_message: the framework default on_input_response applies.
        let config_without_message = TeamsChannelConfig::default();
        let resolved = config_without_message
            .on_input_response
            .clone()
            .unwrap_or_else(|| {
                if config_without_message.on_message.is_some() {
                    reject_input_fn()
                } else {
                    default_on_input_response_fn()
                }
            });
        // Two independently-constructed Arc closures cannot be compared directly, so exercise
        // behavior instead: with a custom on_message and no on_input_response override, HITL
        // submissions must be rejected (`None`).
        let _ = resolved;

        let config_with_message = TeamsChannelConfig {
            on_message: Some(Arc::new(|_ctx, _message| Box::pin(async { Ok(None) }))),
            ..Default::default()
        };
        let resolved_with_message = config_with_message
            .on_input_response
            .clone()
            .unwrap_or_else(|| {
                if config_with_message.on_message.is_some() {
                    reject_input_fn()
                } else {
                    default_on_input_response_fn()
                }
            });
        let outcome = futures::executor::block_on((resolved_with_message)(
            TeamsContext {
                teams: build_teams_handle(
                    &TeamsChannelConfig::default(),
                    None,
                    new_state_handle(TeamsChannelState::default()),
                ),
                thread: TeamsThread {
                    handle: build_teams_handle(
                        &TeamsChannelConfig::default(),
                        None,
                        new_state_handle(TeamsChannelState::default()),
                    ),
                },
            },
            TeamsMessageOrInvokeActivity::Message(message_activity()),
        ))
        .unwrap();
        assert!(
            outcome.is_none(),
            "a custom on_message with no on_input_response override must reject HITL submissions"
        );
    }

    #[test]
    fn mounts_the_default_teams_activity_route() {
        let channel = teams_channel(TeamsChannelConfig::default());
        assert_eq!(channel.route_signature().unwrap(), "POST /eve/v1/teams");
        assert_eq!(channel.adapter.kind, "teams");
    }

    #[test]
    fn maps_conversation_types_to_the_expected_audience() {
        assert_eq!(teams_audience(Some("personal")), ChannelAudience::Private);
        assert_eq!(teams_audience(Some("groupChat")), ChannelAudience::Private);
        assert_eq!(teams_audience(Some("channel")), ChannelAudience::Unknown);
        assert_eq!(teams_audience(None), ChannelAudience::Unknown);
    }

    #[test]
    fn approval_response_state_patch_is_none_for_non_approval_activities() {
        let auth = SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test".into(),
            issuer: None,
            principal_id: "P1".into(),
            principal_type: "user".into(),
            subject: None,
        };
        let activity = TeamsMessageOrInvokeActivity::Message(message_activity());
        assert!(approval_response_state_patch(&activity, Some(&auth)).is_none());
        assert!(approval_response_state_patch(&activity, None).is_none());
    }

    #[test]
    fn pending_approval_card_uses_eve_wire_names() {
        // `teamsChannel.ts:93`: `{ activityId, prompt }` — the persisted card must round-trip
        // through the camelCase shape so on-disk state and `deliver` patches match eve.
        let card = TeamsPendingApprovalCard {
            activity_id: "A1".into(),
            prompt: "Approve?".into(),
        };
        let value = serde_json::to_value(&card).unwrap();
        assert_eq!(value, json!({ "activityId": "A1", "prompt": "Approve?" }));
        let parsed: TeamsPendingApprovalCard = serde_json::from_value(value).unwrap();
        assert_eq!(parsed, card);
    }

    #[test]
    fn deliver_merges_pending_approval_cards_with_the_live_state_winning() {
        // `teamsChannel.ts:320-334`: `{ ...cards, ...channel.state.pendingApprovalCards }` — a
        // card already known to the channel is never clobbered by a repeated patch entry, while a
        // brand-new card the patch introduces is still added.
        let state = new_state_handle(TeamsChannelState {
            pending_approval_cards: BTreeMap::from([(
                "r1".to_string(),
                TeamsPendingApprovalCard {
                    activity_id: "live-activity".into(),
                    prompt: "live prompt".into(),
                },
            )]),
            ..Default::default()
        });
        let payload = ChannelDelivery {
            state: Some(
                serde_json::from_value(json!({
                    "pendingApprovalCards": {
                        "r1": { "activityId": "stale-activity", "prompt": "stale prompt" },
                        "r2": { "activityId": "new-activity", "prompt": "new prompt" },
                    }
                }))
                .unwrap(),
            ),
            ..Default::default()
        };

        merge_teams_approval_state(&payload, &state);

        let merged = read_teams_state(&state).pending_approval_cards;
        assert_eq!(merged.len(), 2);
        assert_eq!(
            merged["r1"].activity_id, "live-activity",
            "the live card wins over the patch"
        );
        assert_eq!(
            merged["r2"].activity_id, "new-activity",
            "a new card from the patch is added"
        );
    }

    #[test]
    fn deliver_merges_approval_responder_accounts_with_the_patch_winning() {
        // `teamsChannel.ts:320-334`: `{ ...channel.state.approvalResponderAccounts, ...responders }`
        // — a responder the patch supplies overrides the one already on record.
        let state = new_state_handle(TeamsChannelState {
            approval_responder_accounts: BTreeMap::from([(
                "r1".to_string(),
                TeamsChannelAccount {
                    id: "OLD_USER".into(),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        });
        let payload = ChannelDelivery {
            state: Some(
                serde_json::from_value(json!({
                    "approvalResponderAccounts": {
                        "r1": { "id": "NEW_USER" },
                        "r2": { "id": "ANOTHER_USER" },
                    }
                }))
                .unwrap(),
            ),
            ..Default::default()
        };

        merge_teams_approval_state(&payload, &state);

        let merged = read_teams_state(&state).approval_responder_accounts;
        assert_eq!(merged.len(), 2);
        assert_eq!(
            merged["r1"].id, "NEW_USER",
            "the patch's responder wins over the live one"
        );
        assert_eq!(merged["r2"].id, "ANOTHER_USER");
    }

    #[test]
    fn deliver_leaves_state_untouched_without_a_patch() {
        let state = new_state_handle(TeamsChannelState {
            pending_approval_cards: BTreeMap::from([(
                "r1".to_string(),
                TeamsPendingApprovalCard {
                    activity_id: "live-activity".into(),
                    prompt: "live prompt".into(),
                },
            )]),
            ..Default::default()
        });
        let payload = ChannelDelivery {
            message: Some(adam_protocol::UserContent::text("hi")),
            ..Default::default()
        };

        merge_teams_approval_state(&payload, &state);

        assert_eq!(read_teams_state(&state).pending_approval_cards.len(), 1);
    }
}

#[cfg(test)]
mod final_upload_policy_tests {
    use super::*;
    #[test]
    fn final_upload_policy_preserves_absent_files_policy_and_forwards_explicit_default_or_disabled()
    {
        assert!(
            teams_channel(TeamsChannelConfig::default())
                .adapter
                .upload_policy
                .is_none()
        );
        for policy in [
            adam_channel::upload_policy::UploadPolicyInput::Default,
            adam_channel::upload_policy::UploadPolicyInput::Disabled,
        ] {
            let channel = teams_channel(TeamsChannelConfig {
                files: Some(crate::attachments::TeamsFilesConfig {
                    upload_policy: Some(policy.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            });
            assert_eq!(
                channel.adapter.upload_policy,
                Some(adam_channel::upload_policy::merge_upload_policy(policy, None).unwrap())
            );
        }
    }
}
