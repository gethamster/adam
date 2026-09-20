//! Durable agent invocation: creates a dedicated eve session per MCP `agent_start` call and
//! folds its event stream into a compact, poll-friendly status (`internal/invocation/*` in eve;
//! not itself part of this crate's assigned file list, so this is adam's own minimal
//! reconstruction built only from `adam-channel` primitives — see the crate's module docs for
//! why: channel crates may not depend on `adam-session`/`adam-runtime`/`adam-client`, so this
//! cannot reuse eve's richer `AgentInvocation`/`WorkflowAgentInvocationExecution`, or adam's own
//! `adam-client` event-folding helpers).
//!
//! Each MCP tool call round-trips through here: `agent_start` creates a session bound to a
//! fresh channel-local address and returns its durable session id as the opaque
//! `invocationId`; `agent_get`/`agent_update`/`agent_cancel` re-attach to that exact session id
//! (`RouteHandlerArgs::attach_session`, no I/O) and act on it.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value as JsonValue;

use adam_channel::GetEventStreamOptions;
use adam_channel::channel_operations::ChannelSendOptions;
use adam_channel::routes::RouteHandlerArgs;
use adam_channel::session::Session;
use adam_protocol::input::{InputRequest, InputResponse};
use adam_protocol::message::StreamEventBody;
use adam_protocol::{JsonObject, SessionAuthContext, UserContent};

pub type BoxError = crate::BoxError;

/// One durable invocation's current state (`AgentInvocation`, adam's minimal reconstruction).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInvocation {
    pub invocation_id: String,
    pub created_at: DateTime<Utc>,
    #[serde(flatten)]
    pub status: InvocationStatus,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum InvocationStatus {
    Working {
        poll_after_ms: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    InputRequired {
        input_requests: BTreeMap<String, InputRequest>,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    AuthorizationRequired {
        authorizations: Vec<AuthorizationRequestSummary>,
        poll_after_ms: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    Completed {
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    Failed {
        error: InvocationError,
    },
    Cancelled,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationError {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<JsonValue>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationRequestSummary {
    pub name: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authorization: Option<adam_protocol::ConnectionAuthorizationChallenge>,
}

/// Default suggested poll interval, mirroring eve's guidance ("wait at least pollAfterMs").
const DEFAULT_POLL_AFTER_MS: u64 = 1_000;

/// `execution.create({ auth, message, outputSchema })`: starts a new invocation.
pub async fn create_invocation(
    args: &RouteHandlerArgs,
    auth: SessionAuthContext,
    message: String,
    output_schema: Option<JsonObject>,
) -> Result<AgentInvocation, BoxError> {
    let invocation_address = uuid::Uuid::new_v4().to_string();
    let source = (args.from)(&invocation_address)?;
    let session = source
        .send(
            UserContent::text(message),
            ChannelSendOptions {
                auth: Some(auth),
                output_schema,
                ..Default::default()
            },
        )
        .await?;
    read_invocation(&session).await
}

/// `execution.read({ auth, invocationId })`. `auth` is accepted for parity with eve's signature
/// (principal scoping for a shared invocation store) but is not consulted here: adam has no
/// separate invocation store to scope — the invocation *is* the session, and `attach_session`
/// already requires knowing its exact id.
pub async fn read_invocation_by_id(
    args: &RouteHandlerArgs,
    invocation_id: &str,
) -> Result<Option<AgentInvocation>, BoxError> {
    let session = (args.attach_session)(invocation_id);
    match read_invocation(&session).await {
        Ok(invocation) => Ok(Some(invocation)),
        Err(_) => Ok(None),
    }
}

/// `execution.update({ auth, invocationId, responses })`.
pub async fn update_invocation(
    args: &RouteHandlerArgs,
    invocation_id: &str,
    responses: Vec<InputResponse>,
) -> Result<Option<AgentInvocation>, BoxError> {
    let session = (args.attach_session)(invocation_id);
    session
        .respond(
            responses,
            adam_channel::session::SessionRespondOptions::default(),
        )
        .await?;
    Ok(Some(read_invocation(&session).await?))
}

/// `execution.cancel({ auth, invocationId })`.
pub async fn cancel_invocation(
    args: &RouteHandlerArgs,
    invocation_id: &str,
) -> Result<Option<AgentInvocation>, BoxError> {
    let session = (args.attach_session)(invocation_id);
    session
        .cancel(adam_protocol::CancelCommand::default())
        .await?;
    Ok(Some(read_invocation(&session).await?))
}

/// Reads the full event history (bounded by the current tail index, so this never blocks on a
/// live/leased connection) and folds it into an [`AgentInvocation`].
async fn read_invocation(session: &Session) -> Result<AgentInvocation, BoxError> {
    let tail = session.get_stream_tail_index().await?;
    let mut stream = session
        .get_event_stream(GetEventStreamOptions {
            start_index: Some(0),
        })
        .await?;

    let mut pending_inputs: BTreeMap<String, InputRequest> = BTreeMap::new();
    let mut pending_auth: BTreeMap<String, AuthorizationRequestSummary> = BTreeMap::new();
    let mut result: Option<JsonValue> = None;
    let mut created_at: Option<DateTime<Utc>> = None;
    let mut status = InvocationStatus::Working {
        poll_after_ms: DEFAULT_POLL_AFTER_MS,
        result: None,
    };

    let mut seen = 0i64;
    use futures::StreamExt;
    while seen < tail {
        let Some(event) = stream.next().await else {
            break;
        };
        seen += 1;
        let event = event?;
        if created_at.is_none()
            && let Some(meta) = &event.meta
            && let Ok(at) = DateTime::parse_from_rfc3339(&meta.at)
        {
            created_at = Some(at.with_timezone(&Utc));
        }
        match event.body {
            StreamEventBody::InputRequested(data) => {
                for request in data.requests {
                    pending_inputs.insert(request.request_id.clone(), request);
                }
                status = InvocationStatus::InputRequired {
                    input_requests: pending_inputs.clone(),
                    result: result.clone(),
                };
            }
            StreamEventBody::InputResolved(data) => {
                for resolution in data.resolutions {
                    pending_inputs.remove(&resolution.request_id);
                }
                if pending_inputs.is_empty() {
                    status = InvocationStatus::Working {
                        poll_after_ms: DEFAULT_POLL_AFTER_MS,
                        result: result.clone(),
                    };
                } else {
                    status = InvocationStatus::InputRequired {
                        input_requests: pending_inputs.clone(),
                        result: result.clone(),
                    };
                }
            }
            StreamEventBody::AuthorizationRequired(data) => {
                pending_auth.insert(
                    data.name.clone(),
                    AuthorizationRequestSummary {
                        name: data.name,
                        description: data.description,
                        authorization: data.authorization,
                    },
                );
                status = InvocationStatus::AuthorizationRequired {
                    authorizations: pending_auth.values().cloned().collect(),
                    poll_after_ms: DEFAULT_POLL_AFTER_MS,
                    result: result.clone(),
                };
            }
            StreamEventBody::AuthorizationCompleted(data) => {
                pending_auth.remove(&data.name);
                status = if pending_auth.is_empty() {
                    InvocationStatus::Working {
                        poll_after_ms: DEFAULT_POLL_AFTER_MS,
                        result: result.clone(),
                    }
                } else {
                    InvocationStatus::AuthorizationRequired {
                        authorizations: pending_auth.values().cloned().collect(),
                        poll_after_ms: DEFAULT_POLL_AFTER_MS,
                        result: result.clone(),
                    }
                };
            }
            StreamEventBody::ResultCompleted(data) => {
                result = Some(data.result);
            }
            StreamEventBody::MessageCompleted(data) => {
                if let Some(message) = data.message {
                    result = Some(JsonValue::String(message));
                }
            }
            StreamEventBody::TurnCancelled(_) => {
                status = InvocationStatus::Cancelled;
            }
            StreamEventBody::TurnFailed(data) => {
                status = InvocationStatus::Failed {
                    error: InvocationError {
                        code: data.code,
                        message: data.message,
                        data: data.details.map(JsonValue::Object),
                    },
                };
            }
            StreamEventBody::SessionFailed(data) => {
                status = InvocationStatus::Failed {
                    error: InvocationError {
                        code: data.code,
                        message: data.message,
                        data: data.details.map(JsonValue::Object),
                    },
                };
            }
            StreamEventBody::TurnCompleted(_) | StreamEventBody::SessionCompleted
                if pending_inputs.is_empty() && pending_auth.is_empty() =>
            {
                status = InvocationStatus::Completed {
                    result: result.clone(),
                };
            }
            _ => {}
        }
    }

    Ok(AgentInvocation {
        invocation_id: session.id.clone(),
        created_at: created_at.unwrap_or_else(Utc::now),
        status,
    })
}
