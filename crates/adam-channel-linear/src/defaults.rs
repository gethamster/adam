//! Ports eve's `public/channels/linear/defaults.ts`.

use std::sync::Arc;

use adam_channel::define_channel::{ChannelContext, ChannelEvents};
use adam_definitions::context::SessionContext;
use adam_protocol::{
    AssistantStepFinishReason, AuthorizationCompletedData, AuthorizationOutcome,
    AuthorizationRequiredData, JsonObject, JsonValue, RuntimeActionRequest, SessionAuthContext,
    SessionFailedData, TurnFailedData,
};

use crate::BoxError;
use crate::api::{
    LinearAgentActivityContent, LinearAgentActivityCreateInput, LinearAgentActivitySignal,
    LinearApiOptions, create_linear_agent_activity,
};
use crate::auth::LinearChannelCredentials;
use crate::hitl::{linear_input_request_signal, render_linear_input_requests};
use crate::inbound::{LinearAgentSessionEvent, LinearUser};
use crate::linear_channel::{
    LinearChannelContext, LinearChannelEvents, LinearInboundResult, LinearSessionContext,
};

/// Authenticator string stamped on every session created from a Linear Agent Session webhook.
/// Wire-stable: this exact string is what [`linear_user_id`] matches back against.
const LINEAR_AGENT_WEBHOOK_AUTHENTICATOR: &str = "linear-agent-webhook";

/// Default Linear auth projection for Agent Session webhook actors.
pub fn default_linear_auth(event: &LinearAgentSessionEvent) -> SessionAuthContext {
    let user = event
        .agent_activity
        .as_ref()
        .and_then(|activity| activity.user.as_ref())
        .or(event.agent_session.creator.as_ref());
    let user_id = event
        .agent_activity
        .as_ref()
        .and_then(|activity| activity.user_id.clone())
        .or_else(|| event.agent_session.creator_id.clone())
        .or_else(|| user.map(|user| user.id.clone()))
        .unwrap_or_else(|| "unknown".to_string());

    let issuer = match event
        .organization_id
        .as_ref()
        .or(event.agent_session.organization_id.as_ref())
    {
        Some(organization_id) => format!("linear:{organization_id}"),
        None => "linear".to_string(),
    };
    let mut context = SessionAuthContext {
        attributes: Default::default(),
        authenticator: LINEAR_AGENT_WEBHOOK_AUTHENTICATOR.to_string(),
        issuer: Some(issuer),
        principal_id: format!("linear:{user_id}"),
        principal_type: "user".to_string(),
        subject: Some(user_id.clone()),
    };

    let attrs = &mut context.attributes;
    attrs.insert(
        "action".to_string(),
        adam_protocol::AuthAttributeValue::One(event.action.clone()),
    );
    attrs.insert(
        "agent_session_id".to_string(),
        adam_protocol::AuthAttributeValue::One(event.agent_session.id.clone()),
    );
    attrs.insert(
        "organization_id".to_string(),
        adam_protocol::AuthAttributeValue::One(
            event
                .organization_id
                .clone()
                .or_else(|| event.agent_session.organization_id.clone())
                .unwrap_or_default(),
        ),
    );
    if let Some(delivery_id) = &event.delivery.id {
        attrs.insert(
            "delivery_id".to_string(),
            adam_protocol::AuthAttributeValue::One(delivery_id.clone()),
        );
    }
    if let Some(issue_id) = &event.agent_session.issue_id {
        attrs.insert(
            "issue_id".to_string(),
            adam_protocol::AuthAttributeValue::One(issue_id.clone()),
        );
    }
    if let Some(identifier) = event
        .agent_session
        .issue
        .as_ref()
        .and_then(|issue| issue.identifier.clone())
    {
        attrs.insert(
            "issue_identifier".to_string(),
            adam_protocol::AuthAttributeValue::One(identifier),
        );
    }
    if let Some(user) = user
        && let Some(label) = linear_user_label(user)
    {
        attrs.insert(
            "user".to_string(),
            adam_protocol::AuthAttributeValue::One(label),
        );
    }

    context
}

fn linear_user_label(user: &LinearUser) -> Option<String> {
    user.display_name
        .clone()
        .or_else(|| user.name.clone())
        .or_else(|| user.email.clone())
}

/// Default Agent Session hook: dispatch created/prompted events with Linear user auth.
pub fn default_on_agent_session(
    _ctx: &LinearSessionContext,
    event: &LinearAgentSessionEvent,
) -> LinearInboundResult {
    if event.action != "created" && event.action != "prompted" {
        return None;
    }
    Some(crate::linear_channel::LinearInboundDispatch {
        auth: Some(default_linear_auth(event)),
        context: None,
        title: None,
    })
}

/// Options used by built-in Linear event handlers.
#[derive(Clone, Default)]
pub struct LinearDefaultEventOptions {
    pub api: Option<LinearApiOptions>,
    pub credentials: Option<LinearChannelCredentials>,
}

/// Options for one `postActivity` call.
#[derive(Clone, Default)]
struct PostActivityOptions {
    ephemeral: Option<bool>,
    signal: Option<LinearAgentActivitySignal>,
    signal_metadata: Option<JsonObject>,
}

fn ephemeral() -> PostActivityOptions {
    PostActivityOptions {
        ephemeral: Some(true),
        ..Default::default()
    }
}

async fn post_activity(
    channel: &ChannelContext<LinearChannelContext>,
    options: &LinearDefaultEventOptions,
    content: LinearAgentActivityContent,
    activity_options: PostActivityOptions,
) -> Result<(), BoxError> {
    let state = channel.channel.read_state()?;
    let Some(agent_session_id) = state.agent_session_id else {
        return Err(
            "linearChannel: cannot post Agent Activity without an Agent Session id.".into(),
        );
    };
    let activity = LinearAgentActivityCreateInput {
        agent_session_id,
        content,
        ephemeral: activity_options.ephemeral,
        signal: activity_options.signal,
        signal_metadata: activity_options.signal_metadata,
    };
    create_linear_agent_activity(
        options.api.as_ref(),
        options.credentials.as_ref(),
        &activity,
    )
    .await?;
    Ok(())
}

/// Built-in Linear event handlers for Agent Activity progress, replies, HITL, and errors.
pub fn create_default_events(options: LinearDefaultEventOptions) -> LinearChannelEvents {
    let options = Arc::new(options);

    ChannelEvents::default()
        .turn_started({
            let options = options.clone();
            move |_data, channel: ChannelContext<LinearChannelContext>, _ctx| {
                let options = options.clone();
                async move {
                    channel
                        .channel
                        .write_state(|state| state.pending_tool_call_message = None)?;
                    post_activity(
                        &channel,
                        &options,
                        LinearAgentActivityContent::Thought {
                            body: "Working on this.".to_string(),
                        },
                        ephemeral(),
                    )
                    .await
                }
            }
        })
        .actions_requested({
            let options = options.clone();
            move |data: adam_protocol::ActionsRequestedData,
                  channel: ChannelContext<LinearChannelContext>,
                  _ctx| {
                let options = options.clone();
                async move {
                    let buffered = channel
                        .channel
                        .read_state()?
                        .pending_tool_call_message
                        .filter(|text| !text.is_empty());
                    channel
                        .channel
                        .write_state(|state| state.pending_tool_call_message = None)?;
                    if let Some(buffered) = buffered {
                        return post_activity(
                            &channel,
                            &options,
                            LinearAgentActivityContent::Thought { body: buffered },
                            ephemeral(),
                        )
                        .await;
                    }

                    if data.actions.is_empty() {
                        return Ok(());
                    }
                    if data.actions.len() > 1 {
                        let parameter = data
                            .actions
                            .iter()
                            .map(action_label)
                            .collect::<Vec<_>>()
                            .join(", ");
                        return post_activity(
                            &channel,
                            &options,
                            LinearAgentActivityContent::Action {
                                action: "Running".to_string(),
                                parameter,
                                result: None,
                            },
                            ephemeral(),
                        )
                        .await;
                    }
                    for action in &data.actions {
                        post_activity(
                            &channel,
                            &options,
                            LinearAgentActivityContent::Action {
                                action: action_label(action),
                                parameter: action_parameter(action),
                                result: None,
                            },
                            ephemeral(),
                        )
                        .await?;
                    }
                    Ok(())
                }
            }
        })
        .input_requested({
            let options = options.clone();
            move |_, channel: ChannelContext<LinearChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .input_resolved({
            let options = options.clone();
            move |_, channel: ChannelContext<LinearChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .approval_candidate({
            let options = options.clone();
            move |_, channel: ChannelContext<LinearChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .approval_settled({
            let options = options.clone();
            move |_, channel: ChannelContext<LinearChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .session_waiting({
            let options = options.clone();
            move |_, channel: ChannelContext<LinearChannelContext>, _| {
                let options = options.clone();
                async move { refresh_prompt(&channel, &options).await }
            }
        })
        .context_cleared(
            |_, channel: ChannelContext<LinearChannelContext>, _| async move {
                adam_channel::prompt_queue::clear(&channel.state);
                Ok(())
            },
        )
        .session_completed(
            |_, channel: ChannelContext<LinearChannelContext>, _| async move {
                adam_channel::prompt_queue::clear(&channel.state);
                Ok(())
            },
        )
        .authorization_required({
            let options = options.clone();
            move |data: AuthorizationRequiredData,
                  channel: ChannelContext<LinearChannelContext>,
                  ctx| {
                let options = options.clone();
                async move { authorization_required(data, channel, ctx.as_ref(), &options).await }
            }
        })
        .authorization_completed({
            let options = options.clone();
            move |data: AuthorizationCompletedData,
                  channel: ChannelContext<LinearChannelContext>,
                  _ctx| {
                let options = options.clone();
                async move { authorization_completed(data, channel, &options).await }
            }
        })
        .message_completed({
            let options = options.clone();
            move |data: adam_protocol::MessageCompletedData,
                  channel: ChannelContext<LinearChannelContext>,
                  _ctx| {
                let options = options.clone();
                async move {
                    if data.finish_reason == AssistantStepFinishReason::ToolCalls {
                        let pending = data
                            .message
                            .as_deref()
                            .and_then(first_non_empty_line)
                            .map(str::to_string);
                        channel
                            .channel
                            .write_state(|state| state.pending_tool_call_message = pending)?;
                        return Ok(());
                    }
                    channel
                        .channel
                        .write_state(|state| state.pending_tool_call_message = None)?;
                    let Some(message) = data.message else {
                        return Ok(());
                    };
                    post_activity(
                        &channel,
                        &options,
                        LinearAgentActivityContent::Response { body: message },
                        PostActivityOptions::default(),
                    )
                    .await
                }
            }
        })
        .session_failed({
            let options = options.clone();
            move |data: SessionFailedData, channel: ChannelContext<LinearChannelContext>| {
                let options = options.clone();
                async move {
                    adam_channel::prompt_queue::clear(&channel.state);
                    let hint = format_error_hint(&data.message, data.details.as_ref());
                    let error_id = extract_error_id(data.details.as_ref());
                    let mut lines = vec![
                        format!("This session could not recover from an error{hint}."),
                        String::new(),
                        "Start a new Linear agent session to continue.".to_string(),
                    ];
                    if let Some(error_id) = error_id {
                        lines.push(String::new());
                        lines.push(format!("Error id: {error_id}"));
                    }
                    post_activity(
                        &channel,
                        &options,
                        LinearAgentActivityContent::Error {
                            body: lines.join("\n"),
                        },
                        PostActivityOptions::default(),
                    )
                    .await
                }
            }
        })
        .turn_failed({
            let options = options.clone();
            move |data: TurnFailedData, channel: ChannelContext<LinearChannelContext>, _ctx| {
                let options = options.clone();
                async move {
                    let hint = format_error_hint(&data.message, data.details.as_ref());
                    let error_id = extract_error_id(data.details.as_ref());
                    let mut lines = vec![
                        format!("I hit an error while handling your request{hint}."),
                        String::new(),
                        "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
                    ];
                    if let Some(error_id) = error_id {
                        lines.push(String::new());
                        lines.push(format!("Error id: {error_id}"));
                    }
                    post_activity(
                        &channel,
                        &options,
                        LinearAgentActivityContent::Error {
                            body: lines.join("\n"),
                        },
                        PostActivityOptions::default(),
                    )
                    .await
                }
            }
        })
}

async fn refresh_prompt(
    channel: &ChannelContext<LinearChannelContext>,
    options: &LinearDefaultEventOptions,
) -> Result<(), BoxError> {
    // These local failures precede dispatch and remain eligible when configuration is fixed.
    let state = channel.channel.read_state()?;
    let Some(agent_session_id) = state.agent_session_id.filter(|id| !id.is_empty()) else {
        return Ok(());
    };
    adam_channel::prompt_queue::refresh(channel, |show| async move {
        let requests = std::slice::from_ref(show.request());
        let signal = linear_input_request_signal(requests);
        let activity = LinearAgentActivityCreateInput {
            agent_session_id,
            content: LinearAgentActivityContent::Elicitation {
                body: render_linear_input_requests(requests),
            },
            ephemeral: None,
            signal: signal.signal,
            signal_metadata: signal.signal_metadata,
        };
        let acknowledgement = crate::api::create_linear_agent_activity_acknowledgement(
            options.api.as_ref(),
            options.credentials.as_ref(),
            &activity,
        )
        .await?;
        match (acknowledgement.success, acknowledgement.id) {
            (Some(true), Some(id)) if !id.is_empty() => {
                show.acknowledge_chunk(0, id)?;
                Ok(adam_channel::prompt_queue::PromptShowOutcome::Shown)
            }
            (Some(false), id) if id.as_ref().is_none_or(String::is_empty) => {
                Ok(adam_channel::prompt_queue::PromptShowOutcome::NotShown)
            }
            _ => Err("Linear prompt acknowledgement is unavailable".into()),
        }
    })
    .await
}

async fn authorization_required(
    data: AuthorizationRequiredData,
    channel: ChannelContext<LinearChannelContext>,
    ctx: &dyn SessionContext,
    options: &LinearDefaultEventOptions,
) -> Result<(), BoxError> {
    let display_name = authorization_display_name(
        &data.name,
        data.authorization
            .as_ref()
            .and_then(|authorization| authorization.display_name.clone()),
    );
    let url = data
        .authorization
        .as_ref()
        .and_then(|authorization| authorization.url.clone());
    let user_id = linear_user_id(ctx);

    let mut activity_options = PostActivityOptions::default();
    if let Some(url) = url {
        let mut signal_metadata = JsonObject::new();
        signal_metadata.insert(
            "providerName".to_string(),
            JsonValue::String(display_name.clone()),
        );
        signal_metadata.insert("url".to_string(), JsonValue::String(url));
        if let Some(user_id) = user_id {
            signal_metadata.insert("userId".to_string(), JsonValue::String(user_id));
        }
        activity_options.signal = Some(LinearAgentActivitySignal::Auth);
        activity_options.signal_metadata = Some(signal_metadata);
    }

    let body = authorization_required_body(
        &display_name,
        data.authorization
            .as_ref()
            .and_then(|authorization| authorization.instructions.clone()),
        data.authorization
            .as_ref()
            .and_then(|authorization| authorization.user_code.clone()),
    );
    post_activity(
        &channel,
        options,
        LinearAgentActivityContent::Elicitation { body },
        activity_options,
    )
    .await
}

async fn authorization_completed(
    data: AuthorizationCompletedData,
    channel: ChannelContext<LinearChannelContext>,
    options: &LinearDefaultEventOptions,
) -> Result<(), BoxError> {
    let display_name = authorization_display_name(
        &data.name,
        data.authorization
            .as_ref()
            .and_then(|authorization| authorization.display_name.clone()),
    );
    if data.outcome == AuthorizationOutcome::Authorized {
        return post_activity(
            &channel,
            options,
            LinearAgentActivityContent::Thought {
                body: format!("Connected to {display_name}. Resuming."),
            },
            ephemeral(),
        )
        .await;
    }

    let reason = data
        .reason
        .map(|reason| format!(" ({reason})"))
        .unwrap_or_default();
    post_activity(
        &channel,
        options,
        LinearAgentActivityContent::Thought {
            body: format!(
                "{display_name} authorization {}{reason}.",
                format_authorization_outcome(data.outcome)
            ),
        },
        PostActivityOptions::default(),
    )
    .await
}

fn authorization_display_name(name: &str, display_name: Option<String>) -> String {
    if let Some(display_name) = display_name {
        return display_name;
    }
    if name.is_empty() {
        return name.to_string();
    }
    let mut chars = name.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => name.to_string(),
    }
}

fn authorization_required_body(
    display_name: &str,
    instructions: Option<String>,
    user_code: Option<String>,
) -> String {
    let mut parts = vec![format!("Authorization required for {display_name}.")];
    if let Some(instructions) = instructions.filter(|text| !text.is_empty()) {
        parts.push(instructions);
    }
    if let Some(user_code) = user_code {
        parts.push(format!("Code: {user_code}"));
    }
    parts.join("\n\n")
}

fn linear_user_id(ctx: &dyn SessionContext) -> Option<String> {
    let auth = ctx.session().auth.current.as_ref()?;
    if auth.authenticator == LINEAR_AGENT_WEBHOOK_AUTHENTICATOR {
        auth.subject.clone()
    } else {
        None
    }
}

fn format_authorization_outcome(outcome: AuthorizationOutcome) -> &'static str {
    match outcome {
        AuthorizationOutcome::TimedOut => "timed out",
        AuthorizationOutcome::Declined => "declined",
        AuthorizationOutcome::Failed => "failed",
        AuthorizationOutcome::Authorized => "authorized",
    }
}

/// eve splits on `/\r?\n/u`; splitting on either character individually produces the same first
/// non-empty *trimmed* line (a stray empty segment between `\r` and `\n` is skipped below).
fn first_non_empty_line(text: &str) -> Option<&str> {
    text.split(['\r', '\n'])
        .map(str::trim)
        .find(|line| !line.is_empty())
}

fn action_label(action: &RuntimeActionRequest) -> String {
    match action {
        // eve's marked workflow call is a `tool-call`, so it is labelled by its tool name too.
        RuntimeActionRequest::ToolCall { tool_name, .. }
        | RuntimeActionRequest::WorkflowToolCall { tool_name, .. } => tool_name.clone(),
        other => action_kind_str(other).to_string(),
    }
}

fn action_kind_str(action: &RuntimeActionRequest) -> &'static str {
    match action {
        RuntimeActionRequest::LoadSkill { .. } => "load-skill",
        RuntimeActionRequest::RemoteAgentCall { .. } => "remote-agent-call",
        RuntimeActionRequest::SubagentCall { .. } => "subagent-call",
        RuntimeActionRequest::ToolCall { .. } => "tool-call",
        RuntimeActionRequest::WorkflowToolCall { .. } => "workflow-tool-call",
    }
}

fn action_parameter(action: &RuntimeActionRequest) -> String {
    match action {
        RuntimeActionRequest::RemoteAgentCall {
            description, name, ..
        }
        | RuntimeActionRequest::SubagentCall {
            description, name, ..
        } => {
            if !description.is_empty() {
                description.clone()
            } else if !name.is_empty() {
                name.clone()
            } else {
                serde_json::to_string(action.input()).unwrap_or_default()
            }
        }
        _ => serde_json::to_string(action.input()).unwrap_or_default(),
    }
}

/// Ports eve's `internal/logging.ts` `extractErrorId` — not part of the linear/ public surface,
/// but required to port `defaults.ts`'s `session.failed`/`turn.failed` handlers faithfully.
fn extract_error_id(details: Option<&JsonObject>) -> Option<String> {
    details?
        .get("errorId")
        .and_then(JsonValue::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

/// Ports eve's `internal/logging.ts` `formatErrorHint`.
fn format_error_hint(message: &str, details: Option<&JsonObject>) -> String {
    let name = details
        .and_then(|details| details.get("name"))
        .and_then(JsonValue::as_str)
        .filter(|name| !name.is_empty());
    let message = message.trim();
    match (name, !message.is_empty()) {
        (Some(name), true) => format!(" ({name}: {})", truncate_for_display(message, 160)),
        (Some(name), false) => format!(" ({name})"),
        (None, true) => format!(" ({})", truncate_for_display(message, 160)),
        (None, false) => String::new(),
    }
}

/// Ports eve's `internal/logging.ts` `truncateForDisplay`.
fn truncate_for_display(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    let truncated: String = value.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{}…", truncated.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_channel::session::build_session_handle;
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY};
    use adam_context::{ContextContainer, share};
    use adam_definitions::context::SessionInfo;
    use adam_definitions::sandbox::RuntimeSandboxSession;
    use adam_definitions::skill::SkillHandle;
    use adam_protocol::{ConnectionAuthorizationChallenge, SessionAuth, SessionTurn};
    use parking_lot::Mutex;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    struct StubSessionContext(SessionInfo);

    impl SessionContext for StubSessionContext {
        fn session(&self) -> &SessionInfo {
            &self.0
        }
        fn get_sandbox(
            &self,
        ) -> crate::BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, adam_definitions::BoxError>>
        {
            Box::pin(async { Err("sandbox unavailable in this test".into()) })
        }
        fn get_skill(
            &self,
            _identifier: &str,
        ) -> Result<Box<dyn SkillHandle>, adam_definitions::BoxError> {
            Err("skill unavailable in this test".into())
        }
    }

    fn session_context(auth: Option<SessionAuthContext>) -> Arc<dyn SessionContext> {
        Arc::new(StubSessionContext(SessionInfo {
            id: "test-session".to_string(),
            auth: SessionAuth {
                current: auth,
                initiator: None,
            },
            turn: SessionTurn {
                id: "test-turn".to_string(),
                sequence: 0,
            },
            parent: None,
        }))
    }

    fn channel_stub(
        agent_session_id: &str,
        api_base_url: &str,
    ) -> ChannelContext<LinearChannelContext> {
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, "test-session".to_string());
        container.set(&AUTH_KEY, None);
        let ctx = share(container);
        let session = build_session_handle(ctx.clone());

        let mut state = JsonObject::new();
        state.insert(
            "agentSessionId".to_string(),
            JsonValue::String(agent_session_id.to_string()),
        );
        state.insert("pendingToolCallMessage".to_string(), JsonValue::Null);
        let state = Arc::new(Mutex::new(state));
        let linear = crate::linear_channel::LinearHandle::new(
            agent_session_id.to_string(),
            Some(LinearApiOptions {
                api_base_url: Some(api_base_url.to_string()),
                client: None,
            }),
            Some(LinearChannelCredentials {
                access_token: Some("linear-token".into()),
                ..Default::default()
            }),
        );
        ChannelContext {
            channel: Arc::new(LinearChannelContext {
                linear,
                state: state.clone(),
            }),
            state,
            ctx,
            session,
        }
    }

    async fn mounted_activity_server() -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": {
                    "agentActivityCreate": {
                        "success": true,
                        "agentActivity": { "id": "activity_1" },
                    }
                }
            })))
            .mount(&server)
            .await;
        server
    }

    async fn posted_input(server: &MockServer) -> serde_json::Value {
        let requests = server.received_requests().await.unwrap();
        let body: serde_json::Value = requests[0].body_json().unwrap();
        body["variables"]["input"].clone()
    }

    fn options(api_base_url: &str) -> LinearDefaultEventOptions {
        LinearDefaultEventOptions {
            api: Some(LinearApiOptions {
                api_base_url: Some(api_base_url.to_string()),
                client: None,
            }),
            credentials: Some(LinearChannelCredentials {
                access_token: Some("linear-token".into()),
                ..Default::default()
            }),
        }
    }

    #[tokio::test]
    async fn posts_linears_native_auth_elicitation_for_the_triggering_user() {
        let server = mounted_activity_server().await;
        let events = create_default_events(LinearDefaultEventOptions {
            api: Some(LinearApiOptions {
                api_base_url: Some(server.uri()),
                client: None,
            }),
            credentials: Some(LinearChannelCredentials {
                access_token: Some("linear-token".into()),
                ..Default::default()
            }),
        });
        let channel = channel_stub("agent_session_1", &server.uri());
        let ctx = session_context(Some(SessionAuthContext {
            attributes: Default::default(),
            authenticator: "linear-agent-webhook".to_string(),
            issuer: None,
            principal_id: "linear:user_1".to_string(),
            principal_type: "user".to_string(),
            subject: Some("user_1".to_string()),
        }));

        (events.authorization_required.as_ref().unwrap())(
            AuthorizationRequiredData {
                attempt_id: None,
                principal_id: None,
                principal_identity: None,
                authorization: Some(ConnectionAuthorizationChallenge {
                    display_name: Some("Notion Workspace".to_string()),
                    expires_at: None,
                    instructions: None,
                    url: Some("https://connect.example.com/a/sca_1".to_string()),
                    user_code: None,
                }),
                candidate_id: None,
                description: "Authorization required for notion".to_string(),
                name: "notion".to_string(),
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".to_string(),
                webhook_url: None,
            },
            channel,
            ctx,
        )
        .await
        .unwrap();

        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        assert_eq!(
            posted_input(&server).await,
            serde_json::json!({
                "agentSessionId": "agent_session_1",
                "content": { "body": "Authorization required for Notion Workspace.", "type": "elicitation" },
                "signal": "auth",
                "signalMetadata": {
                    "providerName": "Notion Workspace",
                    "url": "https://connect.example.com/a/sca_1",
                    "userId": "user_1",
                },
            })
        );
    }

    #[tokio::test]
    async fn renders_url_less_device_authorization_instructions_without_an_auth_signal() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());
        let ctx = session_context(None);

        (events.authorization_required.as_ref().unwrap())(
            AuthorizationRequiredData {
                attempt_id: None,
                principal_id: None,
                principal_identity: None,
                authorization: Some(ConnectionAuthorizationChallenge {
                    display_name: None,
                    expires_at: None,
                    instructions: Some("Open Notion on your phone.".to_string()),
                    url: None,
                    user_code: Some("OTB-DGO".to_string()),
                }),
                candidate_id: None,
                description: "Authorization required for notion".to_string(),
                name: "notion".to_string(),
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".to_string(),
                webhook_url: None,
            },
            channel,
            ctx,
        )
        .await
        .unwrap();

        assert_eq!(
            posted_input(&server).await,
            serde_json::json!({
                "agentSessionId": "agent_session_1",
                "content": {
                    "body": "Authorization required for Notion.\n\nOpen Notion on your phone.\n\nCode: OTB-DGO",
                    "type": "elicitation",
                },
            })
        );
    }

    #[tokio::test]
    async fn posts_an_ephemeral_resuming_thought_after_authorization_succeeds() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());

        (events.authorization_completed.as_ref().unwrap())(
            AuthorizationCompletedData {
                attempt_id: None,
                authorization: Some(ConnectionAuthorizationChallenge {
                    display_name: Some("Notion Workspace".to_string()),
                    expires_at: None,
                    instructions: None,
                    url: None,
                    user_code: None,
                }),
                candidate_id: None,
                name: "notion".to_string(),
                outcome: AuthorizationOutcome::Authorized,
                reason: None,
                sequence: 1,
                step_index: 0,
                turn_id: "turn_0".to_string(),
            },
            channel,
            session_context(None),
        )
        .await
        .unwrap();

        assert_eq!(
            posted_input(&server).await,
            serde_json::json!({
                "agentSessionId": "agent_session_1",
                "content": { "body": "Connected to Notion Workspace. Resuming.", "type": "thought" },
                "ephemeral": true,
            })
        );
    }

    #[tokio::test]
    async fn posts_a_durable_thought_when_authorization_fails() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());

        (events.authorization_completed.as_ref().unwrap())(
            AuthorizationCompletedData {
                attempt_id: None,
                authorization: None,
                candidate_id: None,
                name: "notion".to_string(),
                outcome: AuthorizationOutcome::TimedOut,
                reason: Some("The challenge expired".to_string()),
                sequence: 1,
                step_index: 0,
                turn_id: "turn_0".to_string(),
            },
            channel,
            session_context(None),
        )
        .await
        .unwrap();

        assert_eq!(
            posted_input(&server).await,
            serde_json::json!({
                "agentSessionId": "agent_session_1",
                "content": {
                    "body": "Notion authorization timed out (The challenge expired).",
                    "type": "thought",
                },
            })
        );
    }

    fn event<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
        serde_json::from_value(value).unwrap()
    }

    async fn posted_inputs(server: &MockServer) -> Vec<serde_json::Value> {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|request| {
                let body: serde_json::Value = request.body_json().unwrap();
                body["variables"]["input"].clone()
            })
            .collect()
    }

    fn bind_prompts(
        channel: &ChannelContext<LinearChannelContext>,
        requests: Vec<adam_protocol::InputRequest>,
    ) {
        adam_channel::next_prompt::bind_prompt_view(
            &mut channel.ctx.lock(),
            requests
                .into_iter()
                .map(|request| adam_channel::next_prompt::PromptViewEntry {
                    owner_key: format!("native-owner:{}", request.request_id),
                    request,
                    event: Some(adam_channel::next_prompt::PromptEventCoordinates {
                        sequence: 0,
                        step_index: 0,
                        turn_id: "t1".into(),
                    }),
                })
                .collect(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn posts_input_requests_with_native_linear_select_metadata_and_no_visible_marker() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());

        bind_prompts(
            &channel,
            vec![event(serde_json::json!({
                "action":{"callId":"call_1","input":{},"kind":"tool-call","toolName":"ask_question"},
                "allowFreeform":true, "kind":"question", "prompt":"Approve deployment?", "requestId":"call_1",
                "options":[{"id":"alpha","label":"Alpha"},{"id":"beta","label":"Beta"}],
            }))],
        );
        (events.input_requested.as_ref().unwrap())(
            event(serde_json::json!({
                "requests": [{
                    "action": { "callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "ask_question" },
                    "allowFreeform": true,
                    "kind": "question",
                    "options": [
                        { "id": "alpha", "label": "Alpha" },
                        { "id": "beta", "label": "Beta" },
                    ],
                    "prompt": "Approve deployment?",
                    "requestId": "call_1",
                }],
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "t1",
            })),
            channel,
            session_context(None),
        )
        .await
        .unwrap();

        let input = posted_input(&server).await;
        assert_eq!(input["agentSessionId"], "agent_session_1");
        assert_eq!(
            input["content"],
            serde_json::json!({
                "body": "Approve deployment?\n\n1. Alpha\n2. Beta\n\nYou can also reply with a custom answer.",
                "type": "elicitation",
            })
        );
        assert_eq!(input["signal"], "select");
        assert_eq!(
            input["signalMetadata"],
            serde_json::json!({
                "options": [
                    { "label": "Alpha", "value": "alpha" },
                    { "label": "Beta", "value": "beta" },
                ],
            })
        );
        assert!(!input["content"]["body"].to_string().contains("eve-input"));
    }

    #[tokio::test]
    async fn posts_completed_messages_as_linear_response_activities() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());

        (events.message_completed.as_ref().unwrap())(
            event(serde_json::json!({
                "finishReason": "stop",
                "message": "Final answer",
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "t1",
            })),
            channel,
            session_context(None),
        )
        .await
        .unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0]
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
            Some("Bearer linear-token")
        );
        let input = posted_input(&server).await;
        assert_eq!(input["agentSessionId"], "agent_session_1");
        assert_eq!(
            input["content"],
            serde_json::json!({ "body": "Final answer", "type": "response" })
        );
        assert!(input.get("ephemeral").is_none(), "{input}");
    }

    #[tokio::test]
    async fn posts_turn_start_and_tool_call_progress_as_ephemeral_linear_activities() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());

        (events.turn_started.as_ref().unwrap())(
            event(serde_json::json!({ "sequence": 0, "turnId": "t1" })),
            channel.clone(),
            session_context(None),
        )
        .await
        .unwrap();
        (events.actions_requested.as_ref().unwrap())(
            event(serde_json::json!({
                "actions": [{ "callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "search" }],
                "sequence": 1,
                "stepIndex": 0,
                "turnId": "t1",
            })),
            channel,
            session_context(None),
        )
        .await
        .unwrap();

        let inputs = posted_inputs(&server).await;
        assert_eq!(inputs.len(), 2);
        assert_eq!(inputs[0]["agentSessionId"], "agent_session_1");
        assert_eq!(
            inputs[0]["content"],
            serde_json::json!({ "body": "Working on this.", "type": "thought" })
        );
        assert_eq!(inputs[0]["ephemeral"], true);
        assert_eq!(
            inputs[1]["content"],
            serde_json::json!({ "action": "search", "parameter": "{}", "type": "action" })
        );
        assert_eq!(inputs[1]["ephemeral"], true);
    }

    #[tokio::test]
    async fn surfaces_pre_tool_call_assistant_text_as_the_next_ephemeral_linear_thought() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());

        (events.message_completed.as_ref().unwrap())(
            event(serde_json::json!({
                "finishReason": "tool-calls",
                "message": "\nChecking the issue context first.\nThen I will run a search.",
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "t1",
            })),
            channel.clone(),
            session_context(None),
        )
        .await
        .unwrap();
        (events.actions_requested.as_ref().unwrap())(
            event(serde_json::json!({
                "actions": [{ "callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "search" }],
                "sequence": 1,
                "stepIndex": 0,
                "turnId": "t1",
            })),
            channel.clone(),
            session_context(None),
        )
        .await
        .unwrap();

        let inputs = posted_inputs(&server).await;
        assert_eq!(inputs.len(), 1);
        assert_eq!(
            inputs[0]["content"],
            serde_json::json!({ "body": "Checking the issue context first.", "type": "thought" })
        );
        assert_eq!(inputs[0]["ephemeral"], true);
        assert_eq!(
            channel.state.lock()["pendingToolCallMessage"],
            JsonValue::Null
        );
    }

    fn queued_request(
        id: &str,
        prompt: &str,
        kind: adam_protocol::InputRequestKind,
    ) -> adam_protocol::InputRequest {
        event(
            serde_json::json!({"requestId":id,"kind":kind,"prompt":prompt,"allowFreeform":false,
            "action":{"callId":id,"kind":"tool-call","toolName":"ask","input":{}}}),
        )
    }
    async fn refresh_queued_prompt(
        events: &LinearChannelEvents,
        channel: &ChannelContext<LinearChannelContext>,
    ) -> Result<(), BoxError> {
        (events.input_resolved.as_ref().unwrap())(
            event(serde_json::json!({"resolutions":[],"sequence":0,"stepIndex":0,"turnId":"t1"})),
            channel.clone(),
            session_context(None),
        )
        .await
    }
    #[tokio::test]
    async fn ordered_linear_prompt_acknowledgement_survives_progress_and_advances_one_head() {
        let server = mounted_activity_server().await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());
        let a = queued_request("a", "First", adam_protocol::InputRequestKind::Question);
        let b = queued_request("b", "Second", adam_protocol::InputRequestKind::ToolApproval);
        bind_prompts(&channel, vec![a.clone(), b.clone()]);
        refresh_queued_prompt(&events, &channel).await.unwrap();
        channel
            .channel
            .write_state(|state| state.pending_tool_call_message = Some("progress".into()))
            .unwrap();
        refresh_queued_prompt(&events, &channel).await.unwrap();
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        bind_prompts(&channel, vec![b]);
        refresh_queued_prompt(&events, &channel).await.unwrap();
        let inputs = posted_inputs(&server).await;
        assert_eq!(inputs.len(), 2);
        assert_eq!(inputs[0]["content"]["body"], "First");
        assert_eq!(inputs[1]["content"]["body"], "Second");
    }
    #[tokio::test]
    async fn ordered_linear_explicit_negative_ack_retries_but_missing_or_partial_ack_does_not() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for (payload, retries) in [
            (serde_json::json!({"success":false}), true),
            (serde_json::json!({}), false),
            (serde_json::json!({"success":true}), false),
            (serde_json::json!({"agentActivity":{"id":"partial"}}), false),
            (
                serde_json::json!({"success":false,"agentActivity":{"id":"possibly-created"}}),
                false,
            ),
        ] {
            let server = MockServer::start().await;
            let count = Arc::new(AtomicUsize::new(0));
            let sent = count.clone();
            Mock::given(method("POST"))
                .respond_with(move |_: &wiremock::Request| {
                    let body = if sent.fetch_add(1, Ordering::SeqCst) == 0 {
                        payload.clone()
                    } else {
                        serde_json::json!({"success":true,"agentActivity":{"id":"ack"}})
                    };
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({"data":{"agentActivityCreate":body}}))
                })
                .mount(&server)
                .await;
            let events = create_default_events(options(&server.uri()));
            let channel = channel_stub("agent_session_1", &server.uri());
            bind_prompts(
                &channel,
                vec![queued_request(
                    "a",
                    "Prompt",
                    adam_protocol::InputRequestKind::Question,
                )],
            );
            assert_eq!(
                refresh_queued_prompt(&events, &channel).await.is_ok(),
                retries
            );
            refresh_queued_prompt(&events, &channel).await.unwrap();
            refresh_queued_prompt(&events, &channel).await.unwrap();
            assert_eq!(count.load(Ordering::SeqCst), if retries { 2 } else { 1 });
        }
    }
    #[tokio::test]
    async fn ordered_linear_unknown_attempt_survives_budget_and_missing_target_is_not_sent() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let server = MockServer::start().await;
        let count = Arc::new(AtomicUsize::new(0));
        let sent = count.clone();
        Mock::given(method("POST")).respond_with(move |_:&wiremock::Request| {
            if sent.fetch_add(1,Ordering::SeqCst)==0 {ResponseTemplate::new(503)} else {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"data":{"agentActivityCreate":{"success":true,"agentActivity":{"id":"budget"}}}}))
            }
        }).mount(&server).await;
        let events = create_default_events(options(&server.uri()));
        let channel = channel_stub("agent_session_1", &server.uri());
        let a = queued_request(
            "a",
            "Possibly posted",
            adam_protocol::InputRequestKind::Question,
        );
        bind_prompts(&channel, vec![a.clone()]);
        channel
            .channel
            .write_state(|state| state.agent_session_id = None)
            .unwrap();
        refresh_queued_prompt(&events, &channel).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        channel
            .channel
            .write_state(|state| state.agent_session_id = Some("agent_session_1".into()))
            .unwrap();
        assert!(refresh_queued_prompt(&events, &channel).await.is_err());
        bind_prompts(
            &channel,
            vec![
                a.clone(),
                queued_request(
                    "budget",
                    "Budget",
                    adam_protocol::InputRequestKind::SessionLimit,
                ),
            ],
        );
        refresh_queued_prompt(&events, &channel).await.unwrap();
        bind_prompts(&channel, vec![a]);
        refresh_queued_prompt(&events, &channel).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }
}
