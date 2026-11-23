//! Ports eve's `public/channels/linear/linearChannel.ts`.

use std::sync::Arc;

use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::channel_operations::{ChannelFrom, ChannelReceiveContext, ChannelSendOptions};
use adam_channel::compiled_channel::{Channel, ReceiveInput};
use adam_channel::define_channel::{ChannelDefinition, ChannelEvents, define_channel};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{RouteHandlerArgs, post};
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext, TurnPolicy};
use http::StatusCode;
use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::BoxFuture;
use crate::api::{
    LinearAgentActivityContent, LinearAgentActivityCreateInput, LinearAgentActivityCreateResult,
    LinearAgentActivityRecord, LinearAgentActivitySignal, LinearAgentSessionRecord,
    LinearAgentSessionUpdateInput, LinearApiOptions, LinearExternalUrl,
    create_linear_agent_activity, create_linear_agent_session_on_comment,
    create_linear_agent_session_on_issue, list_linear_agent_session_activities,
    update_linear_agent_session,
};
use crate::auth::LinearChannelCredentials;
use crate::clock::{SharedClock, SystemClock};
use crate::constants::LINEAR_CHANNEL_DEFAULT_ROUTE;
use crate::defaults::{LinearDefaultEventOptions, create_default_events, default_on_agent_session};
use crate::inbound::{
    LinearAgentSessionEvent, LinearAgentSessionRef, LinearDataWebhookEvent, LinearDelivery,
    LinearInboundEvent, format_linear_context_block, linear_continuation_token,
    message_from_linear_agent_session_event, parse_linear_webhook_event,
};
use crate::inbound_images::{LinearInboundImagesOptions, attach_linear_inbound_images};
use crate::verify::{LinearVerifyOptions, verify_linear_request};

/// JSON-serializable state for one Linear Agent Session conversation.
///
/// Conversation fields retain explicit JSON `null`s, matching eve's `initialLinearState()`.
/// Optional prompt display bookkeeping is omitted until the default sender first needs it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinearChannelState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_queue: Option<adam_channel::prompt_queue::PromptQueueState>,
    pub agent_session_id: Option<String>,
    #[serde(default)]
    pub agent_session_url: Option<String>,
    #[serde(default)]
    pub comment_id: Option<String>,
    #[serde(default)]
    pub issue_id: Option<String>,
    #[serde(default)]
    pub issue_identifier: Option<String>,
    #[serde(default)]
    pub issue_title: Option<String>,
    #[serde(default)]
    pub issue_url: Option<String>,
    #[serde(default)]
    pub organization_id: Option<String>,
    /// Buffered text from a `message.completed` event whose `finishReason` was `"tool-calls"`.
    /// The default `actions.requested` handler uses this as the next ephemeral progress
    /// activity, matching Slack's typing status.
    #[serde(default)]
    pub pending_tool_call_message: Option<String>,
    #[serde(default)]
    pub source_comment_id: Option<String>,
}

/// Per-session instrumentation snapshot for Linear runtime telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinearInstrumentationMetadata {
    pub agent_session_id: Option<String>,
    pub comment_id: Option<String>,
    pub issue_id: Option<String>,
    pub issue_identifier: Option<String>,
    pub organization_id: Option<String>,
}

/// Target accepted by `receive(linear, { target })` for proactive Linear sessions.
///
/// eve models this as a three-way discriminated union (`agentSessionId` xor `issueId` xor
/// `commentId`); its *runtime* dispatcher (`resolveReceiveSession`) actually reads it as a loose
/// record with `hasString(target, key)` checks in a fixed priority order, which is exactly what
/// this flat, all-optional struct captures.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinearReceiveTarget {
    #[serde(default)]
    pub agent_session_id: Option<String>,
    #[serde(default)]
    pub issue_id: Option<String>,
    #[serde(default)]
    pub comment_id: Option<String>,
    #[serde(default)]
    pub external_link: Option<String>,
    #[serde(default)]
    pub external_urls: Option<Vec<LinearExternalUrl>>,
    #[serde(default)]
    pub initial_activity: Option<String>,
}

/// Pre-dispatch Linear context passed to inbound hooks.
#[derive(Clone)]
pub struct LinearSessionContext {
    pub delivery: LinearDelivery,
    pub linear: LinearHandle,
    pub session: LinearAgentSessionRef,
}

/// Channel-owned Linear context rebuilt from persisted channel state.
#[derive(Clone)]
pub struct LinearChannelContext {
    pub linear: LinearHandle,
    pub state: SharedAdapterState,
}

impl LinearChannelContext {
    pub fn read_state(&self) -> Result<LinearChannelState, BoxError> {
        let object = self.state.lock().clone();
        Ok(serde_json::from_value(JsonValue::Object(object))?)
    }

    pub fn write_state(&self, patch: impl FnOnce(&mut LinearChannelState)) -> Result<(), BoxError> {
        let mut typed = self.read_state()?;
        patch(&mut typed);
        if let JsonValue::Object(object) = serde_json::to_value(&typed)? {
            *self.state.lock() = object;
        }
        Ok(())
    }
}

/// Options for [`LinearHandle::create_activity`].
#[derive(Clone, Debug, Default)]
pub struct LinearCreateActivityOptions {
    pub ephemeral: Option<bool>,
    pub signal: Option<LinearAgentActivitySignal>,
    pub signal_metadata: Option<JsonObject>,
}

/// Low-level Linear handle exposed to hooks and event handlers.
#[derive(Clone)]
pub struct LinearHandle {
    pub agent_session_id: String,
    api: Option<LinearApiOptions>,
    credentials: Option<LinearChannelCredentials>,
}

impl LinearHandle {
    /// Test/internal constructor — `api`/`credentials` stay private so external callers can only
    /// obtain a `LinearHandle` through the channel (`rebuild_linear_context`,
    /// `dispatch_agent_session`), matching eve's `buildLinearHandle` being module-private.
    pub(crate) fn new(
        agent_session_id: String,
        api: Option<LinearApiOptions>,
        credentials: Option<LinearChannelCredentials>,
    ) -> Self {
        Self {
            agent_session_id,
            api,
            credentials,
        }
    }

    pub async fn create_activity(
        &self,
        content: LinearAgentActivityContent,
        options: LinearCreateActivityOptions,
    ) -> Result<LinearAgentActivityCreateResult, BoxError> {
        let activity = LinearAgentActivityCreateInput {
            agent_session_id: self.agent_session_id.clone(),
            content,
            ephemeral: options.ephemeral,
            signal: options.signal,
            signal_metadata: options.signal_metadata,
        };
        create_linear_agent_activity(self.api.as_ref(), self.credentials.as_ref(), &activity).await
    }

    pub async fn list_activities(
        &self,
        last: Option<u32>,
    ) -> Result<Vec<LinearAgentActivityRecord>, BoxError> {
        list_linear_agent_session_activities(
            self.api.as_ref(),
            self.credentials.as_ref(),
            &self.agent_session_id,
            last,
        )
        .await
    }

    pub async fn update_session(
        &self,
        update: LinearAgentSessionUpdateInput,
    ) -> Result<bool, BoxError> {
        update_linear_agent_session(
            self.api.as_ref(),
            self.credentials.as_ref(),
            &self.agent_session_id,
            &update,
        )
        .await
    }
}

/// Event handlers supported by `linear_channel({ events })`.
pub type LinearChannelEvents = ChannelEvents<LinearChannelContext>;

/// Result of a successful inbound Linear hook dispatch (`{ auth, context?, title? }` in eve).
#[derive(Clone, Debug, Default)]
pub struct LinearInboundDispatch {
    pub auth: Option<SessionAuthContext>,
    pub context: Option<Vec<String>>,
    /// Overrides the workflow run title without changing the message sent to the model.
    pub title: Option<String>,
}

/// Result of an inbound Linear hook. `None` acknowledges without dispatching; `Some` dispatches.
pub type LinearInboundResult = Option<LinearInboundDispatch>;

/// Inbound Agent Session hook. Defaults to dispatching `created` and `prompted` events.
pub type LinearOnAgentSessionFn = Arc<
    dyn Fn(
            LinearSessionContext,
            LinearAgentSessionEvent,
        ) -> BoxFuture<'static, Result<LinearInboundResult, BoxError>>
        + Send
        + Sync,
>;

/// Optional hook for generic Linear data webhooks sent to the same route.
pub type LinearOnDataWebhookFn =
    Arc<dyn Fn(LinearDataWebhookEvent) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// Configuration for [`linear_channel`].
#[derive(Clone, Default)]
pub struct LinearChannelConfig {
    pub api: Option<LinearApiOptions>,
    pub credentials: Option<LinearChannelCredentials>,
    /// Overrides merged onto [`create_default_events`]'s handlers (an override for an event
    /// eve's defaults also handle replaces the default; every other default is kept).
    pub events: Option<LinearChannelEvents>,
    /// Max allowed webhook timestamp skew in milliseconds. Defaults to 60 seconds.
    pub max_skew_ms: Option<u64>,
    pub route: Option<String>,
    /// Policy for accepted messages that arrive while a turn is active.
    pub turn_policy: Option<TurnPolicy>,
    /// Inbound Agent Session hook. Defaults to dispatching `created` and `prompted` events.
    pub on_agent_session: Option<LinearOnAgentSessionFn>,
    /// Optional hook for generic Linear data webhooks sent to the same route.
    pub on_data_webhook: Option<LinearOnDataWebhookFn>,
    /// Wall clock used for webhook timestamp-skew verification. Defaults to [`SystemClock`].
    pub clock: Option<SharedClock>,
    /// Test-only seam forwarded to [`LinearInboundImagesOptions::base_url_override`]: routes
    /// already-validated `https://uploads.linear.app` fetches to a local server (eve stubs
    /// `api.fetch`). Production callers leave this `None`.
    #[doc(hidden)]
    pub upload_base_url_override: Option<String>,
}

/// Concrete return type of [`linear_channel`].
pub type LinearChannel = Channel;

/// Linear channel factory for Linear Agent Session webhooks and Agent Activities.
pub fn linear_channel(config: LinearChannelConfig) -> LinearChannel {
    let on_agent_session = config
        .on_agent_session
        .clone()
        .unwrap_or_else(default_on_agent_session_hook);
    let default_events = create_default_events(LinearDefaultEventOptions {
        api: config.api.clone(),
        credentials: config.credentials.clone(),
    });
    let merged_events = merge_events(default_events, config.events.clone());
    let clock: SharedClock = config
        .clock
        .clone()
        .unwrap_or_else(|| Arc::new(SystemClock));
    let route = config
        .route
        .clone()
        .unwrap_or_else(|| LINEAR_CHANNEL_DEFAULT_ROUTE.to_string());
    let turn_policy = config.turn_policy;
    let config = Arc::new(config);

    let route_definition = post(route, {
        let config = config.clone();
        let on_agent_session = on_agent_session.clone();
        let clock = clock.clone();
        move |request, args| {
            let config = config.clone();
            let on_agent_session = on_agent_session.clone();
            let clock = clock.clone();
            async move { handle_linear_webhook(request, args, config, on_agent_session, clock).await }
        }
    });

    let mut definition = ChannelDefinition::<LinearChannelContext>::new(vec![route_definition])
        .kind_hint("linear")
        .state(LinearChannelState::default())
        .context({
            let config = config.clone();
            move |state, _session| Ok(rebuild_linear_context(state, &config))
        })
        .metadata(|state: &JsonObject| -> Result<JsonValue, BoxError> {
            let typed: LinearChannelState =
                serde_json::from_value(JsonValue::Object(state.clone()))?;
            Ok(serde_json::to_value(LinearInstrumentationMetadata {
                agent_session_id: typed.agent_session_id,
                comment_id: typed.comment_id,
                issue_id: typed.issue_id,
                issue_identifier: typed.issue_identifier,
                organization_id: typed.organization_id,
            })?)
        })
        .events(merged_events)
        .receive({
            let config = config.clone();
            move |input, ctx| {
                let config = config.clone();
                async move { handle_receive(input, ctx, config).await }
            }
        });
    if let Some(policy) = turn_policy {
        definition = definition.turn_policy(policy);
    }
    define_channel(definition)
}

fn default_on_agent_session_hook() -> LinearOnAgentSessionFn {
    Arc::new(|ctx, event| Box::pin(async move { Ok(default_on_agent_session(&ctx, &event)) }))
}

fn rebuild_linear_context(
    state: SharedAdapterState,
    config: &LinearChannelConfig,
) -> LinearChannelContext {
    let agent_session_id = state
        .lock()
        .get("agentSessionId")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_default();
    LinearChannelContext {
        linear: build_linear_handle(agent_session_id, config),
        state,
    }
}

fn build_linear_handle(agent_session_id: String, config: &LinearChannelConfig) -> LinearHandle {
    LinearHandle::new(
        agent_session_id,
        config.api.clone(),
        config.credentials.clone(),
    )
}

async fn handle_linear_webhook(
    request: ChannelRequest,
    args: RouteHandlerArgs,
    config: Arc<LinearChannelConfig>,
    on_agent_session: LinearOnAgentSessionFn,
    clock: SharedClock,
) -> Result<ChannelResponse, BoxError> {
    let headers = request.headers.clone();
    let verify_options = LinearVerifyOptions {
        max_skew_ms: config.max_skew_ms,
        webhook_secret: config
            .credentials
            .as_ref()
            .and_then(|credentials| credentials.webhook_secret.clone()),
        webhook_verifier: config
            .credentials
            .as_ref()
            .and_then(|credentials| credentials.webhook_verifier.clone()),
        env: crate::auth::credentials_env(config.credentials.as_ref()),
    };
    let body = match verify_linear_request(request, &verify_options, clock.as_ref()).await {
        Ok(body) => body,
        Err(error) => {
            tracing::warn!(error = %error, "linear inbound verification failed");
            return Ok(ChannelResponse::text(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
            ));
        }
    };

    let event = match parse_linear_webhook_event(&body, &headers) {
        Ok(event) => event,
        Err(error) => {
            tracing::warn!(error = %error, "inbound Linear body is not valid JSON");
            return Ok(json_ignored());
        }
    };
    let Some(event) = event else {
        return Ok(json_ignored());
    };

    match event {
        LinearInboundEvent::AgentSession(event) => {
            let config = config.clone();
            let from = args.from.clone();
            args.wait_until(async move {
                if let Err(error) =
                    dispatch_agent_session(config, event, from, on_agent_session).await
                {
                    tracing::error!(error = %error, "linear agent session dispatch failed");
                }
            });
            Ok(json_ok())
        }
        LinearInboundEvent::Data(event) => {
            if let Some(handler) = config.on_data_webhook.clone() {
                args.wait_until(async move {
                    if let Err(error) = handler(event).await {
                        tracing::error!(error = %error, "linear data webhook handler failed");
                    }
                });
                return Ok(json_ok());
            }
            Ok(json_ignored())
        }
    }
}

fn json_ok() -> ChannelResponse {
    ChannelResponse::ok_json(&serde_json::json!({ "ok": true }))
}

fn json_ignored() -> ChannelResponse {
    ChannelResponse::ok_json(&serde_json::json!({ "ignored": true, "ok": true }))
}

async fn dispatch_agent_session(
    config: Arc<LinearChannelConfig>,
    event: LinearAgentSessionEvent,
    from: ChannelFrom,
    on_agent_session: LinearOnAgentSessionFn,
) -> Result<(), BoxError> {
    let session_context = LinearSessionContext {
        delivery: event.delivery.clone(),
        linear: build_linear_handle(event.agent_session.id.clone(), &config),
        session: event.agent_session.clone(),
    };
    let Some(result) = on_agent_session(session_context, event.clone()).await? else {
        return Ok(());
    };

    let message = attach_linear_inbound_images(
        message_from_linear_agent_session_event(&event),
        &LinearInboundImagesOptions {
            credentials: config.credentials.clone(),
            base_url_override: config.upload_base_url_override.clone(),
        },
    )
    .await;

    let mut context = vec![format_linear_context_block(&event)];
    context.extend(event.previous_comments.clone());
    if let Some(extra) = result.context {
        context.extend(extra);
    }

    let source = from(&linear_continuation_token(&event.agent_session.id))?;
    source
        .send(
            message,
            ChannelSendOptions {
                auth: result.auth,
                context: Some(context),
                state: Some(state_to_json(state_from_agent_session_ref(
                    &event.agent_session,
                ))),
                title: result.title,
                ..Default::default()
            },
        )
        .await?;
    Ok(())
}

async fn handle_receive(
    input: ReceiveInput,
    ctx: ChannelReceiveContext,
    config: Arc<LinearChannelConfig>,
) -> Result<adam_channel::Delivery, BoxError> {
    adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())?;
    let target: LinearReceiveTarget = input.target_as()?;
    let session = resolve_receive_session(&target, &config).await?;

    if let Some(initial_activity) = target
        .initial_activity
        .as_ref()
        .filter(|text| !text.is_empty())
    {
        let activity = LinearAgentActivityCreateInput {
            agent_session_id: session.id.clone(),
            content: LinearAgentActivityContent::Thought {
                body: initial_activity.clone(),
            },
            ephemeral: None,
            signal: None,
            signal_metadata: None,
        };
        create_linear_agent_activity(config.api.as_ref(), config.credentials.as_ref(), &activity)
            .await?;
    }

    let source = ctx.from(&linear_continuation_token(&session.id))?;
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
                state: Some(state_to_json(state_from_agent_session_record(&session))),
                ..Default::default()
            },
        )
        .await
}

async fn resolve_receive_session(
    target: &LinearReceiveTarget,
    config: &LinearChannelConfig,
) -> Result<LinearAgentSessionRecord, BoxError> {
    if let Some(agent_session_id) = target
        .agent_session_id
        .as_ref()
        .filter(|text| !text.is_empty())
    {
        return Ok(LinearAgentSessionRecord {
            id: agent_session_id.clone(),
            app_user_id: None,
            comment_id: None,
            creator_id: None,
            issue: None,
            issue_id: None,
            source_comment_id: None,
            status: None,
            url: None,
        });
    }
    if let Some(issue_id) = target.issue_id.as_ref().filter(|text| !text.is_empty()) {
        return create_linear_agent_session_on_issue(
            config.api.as_ref(),
            config.credentials.as_ref(),
            issue_id,
            target.external_link.as_deref(),
            target.external_urls.as_deref(),
        )
        .await;
    }
    if let Some(comment_id) = target.comment_id.as_ref().filter(|text| !text.is_empty()) {
        return create_linear_agent_session_on_comment(
            config.api.as_ref(),
            config.credentials.as_ref(),
            comment_id,
            target.external_link.as_deref(),
            target.external_urls.as_deref(),
        )
        .await;
    }
    Err("linearChannel().receive requires target.agentSessionId, issueId, or commentId.".into())
}

/// Converts typed Linear channel state to the raw JSON object `ChannelSendOptions::state` needs,
/// via a round trip through the same `serde` shape `LinearChannelContext::read_state`/`write_state`
/// use, keeping every field's on-the-wire encoding (including explicit `null`s) in one place.
fn state_to_json(state: LinearChannelState) -> JsonObject {
    match serde_json::to_value(state) {
        Ok(JsonValue::Object(object)) => object,
        _ => JsonObject::new(),
    }
}

fn state_from_agent_session_ref(session: &LinearAgentSessionRef) -> LinearChannelState {
    LinearChannelState {
        prompt_queue: None,
        agent_session_id: Some(session.id.clone()),
        agent_session_url: session.url.clone(),
        comment_id: session.comment_id.clone(),
        issue_id: session
            .issue_id
            .clone()
            .or_else(|| session.issue.as_ref().map(|issue| issue.id.clone())),
        issue_identifier: session
            .issue
            .as_ref()
            .and_then(|issue| issue.identifier.clone()),
        issue_title: session.issue.as_ref().and_then(|issue| issue.title.clone()),
        issue_url: session.issue.as_ref().and_then(|issue| issue.url.clone()),
        organization_id: session.organization_id.clone(),
        pending_tool_call_message: None,
        source_comment_id: session.source_comment_id.clone(),
    }
}

/// `LinearAgentSessionRecord` never carries an `organization_id` field (eve: "only the webhook
/// session ref carries an organization id").
fn state_from_agent_session_record(session: &LinearAgentSessionRecord) -> LinearChannelState {
    LinearChannelState {
        prompt_queue: None,
        agent_session_id: Some(session.id.clone()),
        agent_session_url: session.url.clone(),
        comment_id: session.comment_id.clone(),
        issue_id: session
            .issue_id
            .clone()
            .or_else(|| session.issue.as_ref().map(|issue| issue.id.clone())),
        issue_identifier: session
            .issue
            .as_ref()
            .and_then(|issue| issue.identifier.clone()),
        issue_title: session.issue.as_ref().and_then(|issue| issue.title.clone()),
        issue_url: session.issue.as_ref().and_then(|issue| issue.url.clone()),
        organization_id: None,
        pending_tool_call_message: None,
        source_comment_id: session.source_comment_id.clone(),
    }
}

/// `{...createDefaultEvents(...), ...config.events}`: an override present in `overrides` wins,
/// every other handler falls back to eve's built-in default.
fn merge_events(
    defaults: LinearChannelEvents,
    overrides: Option<LinearChannelEvents>,
) -> LinearChannelEvents {
    let Some(overrides) = overrides else {
        return defaults;
    };
    LinearChannelEvents {
        approval_candidate: overrides.approval_candidate.or(defaults.approval_candidate),
        approval_settled: overrides.approval_settled.or(defaults.approval_settled),
        context_cleared: overrides.context_cleared.or(defaults.context_cleared),
        compaction_requested: overrides
            .compaction_requested
            .or(defaults.compaction_requested),
        compaction_completed: overrides
            .compaction_completed
            .or(defaults.compaction_completed),
        turn_started: overrides.turn_started.or(defaults.turn_started),
        actions_requested: overrides.actions_requested.or(defaults.actions_requested),
        action_partial: overrides.action_partial.or(defaults.action_partial),
        action_result: overrides.action_result.or(defaults.action_result),
        message_completed: overrides.message_completed.or(defaults.message_completed),
        message_appended: overrides.message_appended.or(defaults.message_appended),
        reasoning_appended: overrides.reasoning_appended.or(defaults.reasoning_appended),
        reasoning_completed: overrides
            .reasoning_completed
            .or(defaults.reasoning_completed),
        input_requested: overrides.input_requested.or(defaults.input_requested),
        input_resolved: overrides.input_resolved.or(defaults.input_resolved),
        turn_failed: overrides.turn_failed.or(defaults.turn_failed),
        turn_completed: overrides.turn_completed.or(defaults.turn_completed),
        turn_cancelled: overrides.turn_cancelled.or(defaults.turn_cancelled),
        session_waiting: overrides.session_waiting.or(defaults.session_waiting),
        authorization_required: overrides
            .authorization_required
            .or(defaults.authorization_required),
        authorization_completed: overrides
            .authorization_completed
            .or(defaults.authorization_completed),
        session_failed: overrides.session_failed.or(defaults.session_failed),
        session_completed: overrides.session_completed.or(defaults.session_completed),
    }
}
