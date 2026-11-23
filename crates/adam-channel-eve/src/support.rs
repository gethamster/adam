//! Helpers shared by the eve channel routes (`eve-channel/support.ts`).

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error_with_id};
use adam_channel::session::Session;
use adam_definitions::channel::{
    ChannelCors, ChannelCorsOptions, CorsMaxAge, CorsOrigin, CorsPreflight, Star, WildcardOrList,
};
use adam_protocol::{
    GetEventStreamOptions, SessionAuthContext, StreamEventBody, SubagentCalledData, UserContent,
    workflow_entry_workflow_id,
};
use futures::StreamExt;
use http::StatusCode;

use crate::BoxError;
use crate::types::{
    EveChannelCors, EveChannelInput, EveCorsList, EveCorsOrigin, EveHandle, EveMessageContext,
    EveMessageResult, default_eve_auth,
};

/// `GET /eve/v1/health`.
pub fn health_response() -> ChannelResponse {
    ChannelResponse::ok_json(&serde_json::json!({
        "ok": true,
        "status": "ready",
        "workflowId": workflow_entry_workflow_id(),
    }))
}

/// Coordinates of one remote subagent stream.
pub struct FindRemoteSubagentBindingInput<'a> {
    pub call_id: &'a str,
    pub child_session_id: &'a str,
    pub child_stream_path: &'a str,
    pub parent_session_id: &'a str,
    pub parent: &'a Session,
}

/// Scans the parent's durable stream up to its current tail for the `subagent.called` event that
/// bound this remote child.
pub async fn find_remote_subagent_binding(
    input: FindRemoteSubagentBindingInput<'_>,
) -> Result<Option<SubagentCalledData>, BoxError> {
    let tail_index = input.parent.get_stream_tail_index().await?;
    if tail_index < 0 {
        return Ok(None);
    }
    let mut events = input
        .parent
        .get_event_stream(GetEventStreamOptions {
            start_index: Some(0),
        })
        .await?;
    let mut binding = None;
    let mut index: i64 = 0;
    while index <= tail_index {
        let Some(next) = events.next().await else {
            break;
        };
        let event = next?;
        if let StreamEventBody::SubagentCalled(data) = &event.body
            && data.session_id == input.parent_session_id
            && data.call_id == input.call_id
            && data.child_session_id == input.child_session_id
            && data.child_stream_path == input.child_stream_path
            && data.remote.is_some()
        {
            binding = Some(data.clone());
        }
        index += 1;
    }
    Ok(binding)
}

/// Lowers the eve-channel CORS shorthand onto the generic channel CORS options.
pub fn normalize_eve_cors(cors: Option<&EveChannelCors>) -> ChannelCors {
    match cors {
        None | Some(EveChannelCors::Enabled(false)) => ChannelCors::Enabled(false),
        Some(EveChannelCors::Enabled(true)) => ChannelCors::Enabled(true),
        Some(EveChannelCors::Options(options)) => {
            let list = |value: &EveCorsList<String>| match value {
                EveCorsList::Any => WildcardOrList::Wildcard(Star),
                EveCorsList::List(items) => WildcardOrList::List(items.clone()),
            };
            ChannelCors::Options(ChannelCorsOptions {
                origin: options.origin.as_ref().map(normalize_eve_cors_origin),
                methods: options.methods.as_ref().map(|methods| match methods {
                    EveCorsList::Any => WildcardOrList::Wildcard(Star),
                    EveCorsList::List(items) => WildcardOrList::List(
                        items
                            .iter()
                            .map(|method| {
                                adam_definitions::channel::ChannelRouteMethod::from(*method)
                                    .as_str()
                                    .to_string()
                            })
                            .collect(),
                    ),
                }),
                allow_headers: options.allowed_headers.as_ref().map(list),
                expose_headers: options.exposed_headers.as_ref().map(list),
                credentials: options.credentials,
                max_age: options.max_age.map(|max_age| match max_age {
                    None => CorsMaxAge::Off(adam_protocol::False),
                    Some(seconds) => CorsMaxAge::Seconds(seconds),
                }),
                preflight: options.preflight_status.map(|status_code| CorsPreflight {
                    status_code: Some(status_code),
                }),
            })
        }
    }
}

pub fn normalize_eve_cors_origin(origin: &EveCorsOrigin) -> CorsOrigin {
    match origin {
        EveCorsOrigin::Any => CorsOrigin::Any(Star),
        EveCorsOrigin::Null => CorsOrigin::Null(adam_definitions::channel::NullOrigin),
        EveCorsOrigin::One(origin) => CorsOrigin::List(vec![origin.clone()]),
        EveCorsOrigin::List(origins) => CorsOrigin::List(origins.clone()),
    }
}

/// Outcome of the `on_message` hook.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OnMessageOutcome {
    pub auth: Option<SessionAuthContext>,
    pub context: Option<Vec<String>>,
    /// Server-resolved prior conversation, authorized by the on_message hook.
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    pub title: Option<String>,
}

/// Inputs for [`resolve_on_message`].
pub struct ResolveOnMessageInput<'a> {
    pub auth: Option<SessionAuthContext>,
    pub config: &'a EveChannelInput,
    pub message: UserContent,
    pub request: &'a ChannelRequest,
    pub session_id: Option<&'a str>,
}

/// Runs the configured `on_message` hook (or the default projection). A failing hook answers
/// 500 with an error id.
pub async fn resolve_on_message(
    input: ResolveOnMessageInput<'_>,
) -> Result<OnMessageOutcome, ChannelResponse> {
    let ctx = EveMessageContext {
        eve: EveHandle {
            caller: input.auth.clone(),
            request: input.request.clone(),
            session_id: input.session_id.map(str::to_string),
        },
    };
    let result = match &input.config.on_message {
        None => Ok(default_on_message(&ctx)),
        Some(handler) => handler(ctx, input.message).await,
    };
    let result = result.and_then(|result| {
        adam_protocol::validate_session_history(result.history.as_deref().unwrap_or_default())?;
        Ok(result)
    });
    match result {
        Ok(result) => Ok(OnMessageOutcome {
            auth: result.auth,
            context: result.context,
            history: result.history,
            title: result.title,
        }),
        Err(error) => {
            let error_id = uuid::Uuid::new_v4().to_string();
            tracing::error!(error_id, session_id = ?input.session_id, error = %error, "onMessage handler failed");
            Err(json_error_with_id(
                StatusCode::INTERNAL_SERVER_ERROR,
                "onMessage handler failed.",
                error_id,
            ))
        }
    }
}

/// The default `on_message`: caller auth, no context, no title.
pub fn default_on_message(ctx: &EveMessageContext) -> EveMessageResult {
    EveMessageResult {
        auth: default_eve_auth(ctx),
        context: None,
        history: None,
        title: None,
    }
}
