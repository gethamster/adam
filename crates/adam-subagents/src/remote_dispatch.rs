//! Remote agent dispatch over HTTP (`subagents/remote-dispatch.ts`).
//!
//! Create, continue, cancel and reset a remote child session, plus the credential resolution the
//! parent performs before each outbound request.

use std::collections::BTreeMap;

use adam_channel::forwarded_principal::ForwardedPrincipal;
use adam_context::keys::DynamicRemoteAgentConfig;
use adam_definitions::subagent::HeadersValue;
use adam_harness::types::HarnessSession;
use adam_protocol::agent_handle_error::AgentHandleError;
use adam_protocol::baggage::{
    read_conversation_id, replace_baggage_member, write_forwarded_audience_baggage,
    write_forwarded_parent_session_baggage,
};
use adam_protocol::instrumentation::{ForwardedTraceAssertion, decision_to_trace_content_ceiling};
use adam_protocol::routes::{
    create_eve_callback_route_path, create_eve_session_cancel_route_path,
    create_eve_session_reset_route_path, create_eve_session_route_path,
};
use adam_protocol::traceparent::{
    TraceparentContext, format_traceparent, write_agent_dispatch_tracestate,
};
use adam_protocol::{
    ActivityObserverConfig, CancelTurnResponse, CancelTurnResult, ChannelAudience, JsonObject,
    JsonValue, ResetResponse, ResetSessionResult, RuntimeAgentDispatchRequest, SessionAuthContext,
    SessionTraceContext,
};
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;
use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeRemoteAgentNode};
use adam_session::workflow_callback_url::create_workflow_callback_url;
use serde::Serialize;

use crate::http::{HttpError, HttpRequest, HttpResponse, RemoteHttp};
use crate::invocation::{
    SubagentInputFormatKind, SubagentParentContext, format_subagent_input,
    normalize_requested_output_schema,
};
use crate::remote_route_url::create_remote_agent_route_url;
use crate::tool::{read_dispatch_action, read_subagent_message};

/// The remote session a create request produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteAgentSessionCoordinates {
    pub session_id: String,
}

/// Failure of a continue-session request, classified at the HTTP boundary.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct RemoteAgentContinueRequestError {
    pub message: String,
    pub delivery_ambiguous: bool,
    pub retryable: bool,
}

/// Failure of a cancel-turn request, classified at the HTTP boundary.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct RemoteAgentCancelRequestError {
    pub message: String,
    pub retryable: bool,
}

/// Any remote-dispatch failure.
#[derive(Debug, thiserror::Error)]
pub enum RemoteDispatchError {
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Continue(#[from] RemoteAgentContinueRequestError),
    #[error(transparent)]
    Cancel(#[from] RemoteAgentCancelRequestError),
    #[error(transparent)]
    Http(#[from] HttpError),
}

impl RemoteDispatchError {
    pub fn message(message: impl std::fmt::Display) -> Self {
        RemoteDispatchError::Message(message.to_string())
    }
}

pub type RemoteDispatchResult<T> = Result<T, RemoteDispatchError>;

/// Returns true when a failed continue request may be retried.
///
/// Only a session that no longer exists (404 / `SESSION_NOT_RESUMABLE`) is permanent; transient
/// HTTP and network failures stay retryable so the dispatch step keeps the agent handle and
/// surfaces a retryable error instead of discarding it — the model decides whether to try the same
/// `agentId` again (the step itself never re-sends: the callee may have accepted a delivery whose
/// response was lost).
pub fn is_retryable_remote_agent_continue_error(error: &RemoteDispatchError) -> bool {
    match error {
        RemoteDispatchError::Continue(error) => error.retryable,
        _ => true,
    }
}

/// Whether the callee may have accepted the continuation before delivery failed.
pub fn is_ambiguous_remote_agent_continue_error(error: &RemoteDispatchError) -> bool {
    match error {
        RemoteDispatchError::Continue(error) => error.delivery_ambiguous,
        _ => true,
    }
}

pub fn is_retryable_remote_agent_cancel_error(error: &RemoteDispatchError) -> bool {
    match error {
        RemoteDispatchError::Cancel(error) => error.retryable,
        _ => true,
    }
}

fn is_ambiguous_remote_continue_status(status: u16) -> bool {
    status == 408 || status == 425 || status >= 500
}

fn is_retryable_remote_cancel_status(status: u16) -> bool {
    status == 408 || status == 425 || status == 429 || status >= 500
}

// -------------------------------------------------------------------------------------------
// Create
// -------------------------------------------------------------------------------------------

/// The `callback` block of a remote create/continue request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteAgentCallback {
    pub call_id: String,
    pub subagent_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub token: String,
    pub url: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateRemoteSessionBody<'a> {
    capabilities: JsonObject,
    callback: &'a RemoteAgentCallback,
    #[serde(skip_serializing_if = "Option::is_none")]
    activity_observer: Option<&'a ActivityObserverConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    forwarded_principal: Option<JsonValue>,
    message: String,
    mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_schema: Option<JsonObject>,
}

/// Input to [`start_remote_agent_session`].
pub struct StartRemoteAgentSession<'a> {
    pub action: &'a RuntimeAgentDispatchRequest,
    /// The dispatching turn's session principal, forwarded when `remote.forward_principal` is set.
    pub auth: Option<&'a SessionAuthContext>,
    pub callback_base_url: Option<&'a str>,
    pub origin_audience: Option<ChannelAudience>,
    pub activity_observer: Option<&'a ActivityObserverConfig>,
    /// The root initiator's principal, forwarded alongside `auth`.
    pub initiator_auth: Option<&'a SessionAuthContext>,
    /// Replay-stable identity of this create attempt. A retried dispatch step re-sends the same
    /// value, letting the receiver return the child it already created instead of starting a
    /// second one.
    pub operation_id: Option<&'a str>,
    pub parent: Option<&'a SubagentParentContext>,
    pub remote: &'a ResolvedRuntimeRemoteAgentNode,
    pub session: &'a HarnessSession,
    pub task_id: Option<String>,
}

/// Creates one remote child session through `POST <url><path>` (`/eve/v1/session` by default).
pub async fn start_remote_agent_session(
    http: &dyn RemoteHttp,
    input: StartRemoteAgentSession<'_>,
) -> RemoteDispatchResult<RemoteAgentSessionCoordinates> {
    let callback_token = input
        .parent
        .and_then(|parent| parent.continuation_token.clone())
        .unwrap_or_else(|| input.session.continuation_token.clone());
    if callback_token.is_empty() {
        return Err(RemoteDispatchError::message(
            "Cannot dispatch remote agent without a parent continuation token.",
        ));
    }
    let Some(callback_base_url) = input.callback_base_url.filter(|url| !url.is_empty()) else {
        return Err(RemoteDispatchError::message(
            "Cannot dispatch remote agent without a callback base URL.",
        ));
    };

    let (call_id, _, remote_agent_name, action_input) = read_dispatch_action(input.action);
    let forwarded_principal =
        build_forwarded_principal_field(input.remote, input.auth, input.initiator_auth);
    let callback = RemoteAgentCallback {
        call_id: call_id.to_string(),
        subagent_name: remote_agent_name.to_string(),
        task_id: input.task_id.clone().or_else(|| {
            adam_tasks::inbox_token::read_task_id_from_inbox_token(&callback_token)
                .map(str::to_string)
        }),
        token: callback_token.clone(),
        url: create_workflow_callback_url(
            callback_base_url,
            &create_eve_callback_route_path(&callback_token),
        ),
    };
    let body = CreateRemoteSessionBody {
        capabilities: JsonObject::new(),
        callback: &callback,
        activity_observer: input.activity_observer,
        forwarded_principal: forwarded_principal.as_ref().map(forwarded_principal_json),
        message: format_subagent_input(
            SubagentInputFormatKind::Remote,
            remote_agent_name,
            Some(&input.remote.description),
            read_subagent_message(action_input),
        ),
        mode: "conversation",
        operation_id: input.operation_id,
        output_schema: normalize_requested_output_schema(action_input.get("outputSchema"))
            .or_else(|| input.remote.output_schema.clone()),
    };

    let mut headers = resolve_remote_agent_request_headers(
        input.remote.headers.as_ref(),
        input.remote.auth.as_ref(),
    )
    .await?;
    let traceparent = input
        .parent
        .and_then(|parent| parent.trace_context.as_ref())
        .and_then(|trace| format_traceparent(Some(&to_traceparent_context(trace))));
    if let Some(traceparent) = &traceparent {
        set_header(&mut headers, "traceparent", Some(traceparent.clone()));
    }
    let tracestate = write_agent_dispatch_tracestate(
        read_header(&headers, "tracestate").as_deref(),
        input
            .parent
            .and_then(|parent| parent.trace_context.as_ref())
            .map(to_traceparent_context)
            .as_ref(),
    );
    set_header(&mut headers, "tracestate", tracestate);
    // Oversized baggage rejects the dispatch before anything is sent (eve's `replaceBaggageMember`
    // throws "Cannot forward baggage: header exceeds 8192 bytes").
    let baggage = write_forwarded_audience_baggage(
        read_header(&headers, "baggage").as_deref(),
        build_forwarded_trace_assertion(
            forwarded_principal.as_ref(),
            input.origin_audience,
            input
                .parent
                .and_then(|parent| parent.trace_context.as_ref()),
            traceparent.as_deref(),
        )
        .as_ref(),
    )
    .map_err(RemoteDispatchError::message)?;
    let conversation_baggage = write_dispatch_conversation_baggage(
        baggage.as_deref(),
        input
            .parent
            .and_then(|parent| parent.conversation_id.as_deref()),
    )?;
    let with_parent = write_forwarded_parent_session_baggage(
        conversation_baggage.as_deref(),
        input.parent.and_then(|parent| parent.lineage.as_ref()),
    )
    .map_err(RemoteDispatchError::message)?;
    set_header(&mut headers, "baggage", with_parent);

    let url = create_remote_agent_route_url(&input.remote.url, &input.remote.path)
        .map_err(RemoteDispatchError::message)?;
    let request = HttpRequest::post(url)
        .with_json_body(&body)?
        .with_headers(headers);
    let response = http.send(request).await?;
    if !response.ok() {
        return Err(RemoteDispatchError::message(format!(
            "Remote agent \"{remote_agent_name}\" create-session request failed with HTTP {}.",
            response.status
        )));
    }
    let Some(body) = response.json() else {
        return Err(RemoteDispatchError::message(format!(
            "Remote agent \"{remote_agent_name}\" create-session response was not valid JSON."
        )));
    };
    let session_id = body
        .get("sessionId")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty());
    let accepted = body.get("ok") == Some(&JsonValue::Bool(true))
        && body.get("status").and_then(JsonValue::as_str) == Some("accepted");
    match (accepted, session_id) {
        (true, Some(session_id)) => Ok(RemoteAgentSessionCoordinates {
            session_id: session_id.to_string(),
        }),
        _ => Err(RemoteDispatchError::message(format!(
            "Remote agent \"{remote_agent_name}\" create-session response was invalid."
        ))),
    }
}

/// eve's `writeConversationBaggage` on the dispatch path: an overflow propagates (eve's
/// `replaceBaggageMember` throws) instead of silently keeping the old baggage, which is what
/// `adam_protocol::baggage::write_conversation_baggage` does for its tolerant callers.
fn write_dispatch_conversation_baggage(
    value: Option<&str>,
    conversation_id: Option<&str>,
) -> RemoteDispatchResult<Option<String>> {
    match read_conversation_id(conversation_id) {
        None => Ok(value.map(str::to_string)),
        Some(id) => replace_baggage_member(
            value,
            // `adam_protocol::baggage`'s private `CONVERSATION_ID_BAGGAGE_KEY`.
            "eve.conversation.id",
            Some(&adam_protocol::routes::encode_uri_component(&id)),
        )
        .map_err(RemoteDispatchError::message),
    }
}

fn to_traceparent_context(trace: &SessionTraceContext) -> TraceparentContext {
    TraceparentContext {
        is_remote: None,
        span_id: trace.span_id.clone(),
        trace_flags: trace.trace_flags,
        trace_id: trace.trace_id.clone(),
    }
}

fn build_forwarded_trace_assertion(
    forwarded_principal: Option<&ForwardedPrincipal>,
    origin_audience: Option<ChannelAudience>,
    parent_trace_context: Option<&SessionTraceContext>,
    traceparent: Option<&str>,
) -> Option<ForwardedTraceAssertion> {
    let parent_trace_context = parent_trace_context?;
    let ceiling = decision_to_trace_content_ceiling(
        parent_trace_context
            .decision
            .as_ref()
            .map(|decision| serde_json::to_value(decision).unwrap_or(JsonValue::Null))
            .as_ref(),
    )?;
    forwarded_principal?;
    if parent_trace_context.trace_flags & 1 != 1 || traceparent.is_none() {
        return None;
    }
    Some(ForwardedTraceAssertion {
        ceiling,
        origin_audience: origin_audience.unwrap_or(ChannelAudience::Unknown),
    })
}

// -------------------------------------------------------------------------------------------
// Continue
// -------------------------------------------------------------------------------------------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContinueRemoteSessionBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    activity_observer: Option<&'a ActivityObserverConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    callback: Option<&'a RemoteAgentCallback>,
    #[serde(skip_serializing_if = "Option::is_none")]
    forwarded_principal: Option<JsonValue>,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_schema: Option<JsonObject>,
}

/// `ForwardedPrincipal` has no `Serialize` impl in `adam-channel` (it is parsed, not emitted,
/// there); the sender side writes its wire shape here.
fn forwarded_principal_json(principal: &ForwardedPrincipal) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert(
        "current".into(),
        serde_json::to_value(&principal.current).unwrap_or(JsonValue::Null),
    );
    if let Some(initiator) = &principal.initiator {
        object.insert(
            "initiator".into(),
            serde_json::to_value(initiator).unwrap_or(JsonValue::Null),
        );
    }
    JsonValue::Object(object)
}

/// Input to [`continue_remote_agent_session`].
pub struct ContinueRemoteAgentSession<'a> {
    pub activity_observer: Option<&'a ActivityObserverConfig>,
    pub auth: Option<&'a SessionAuthContext>,
    pub callback: Option<&'a RemoteAgentCallback>,
    pub message: String,
    pub output_schema: Option<JsonObject>,
    pub remote: &'a ResolvedRuntimeRemoteAgentNode,
    pub session_id: &'a str,
}

/// Continues one remote-agent session by its immutable session ID.
pub async fn continue_remote_agent_session(
    http: &dyn RemoteHttp,
    input: ContinueRemoteAgentSession<'_>,
) -> RemoteDispatchResult<()> {
    let forwarded_principal = build_forwarded_principal_field(input.remote, input.auth, None);
    let body = ContinueRemoteSessionBody {
        activity_observer: input.activity_observer,
        callback: input.callback,
        forwarded_principal: forwarded_principal.as_ref().map(forwarded_principal_json),
        message: input.message,
        output_schema: input.output_schema,
    };
    let headers = resolve_remote_agent_request_headers(
        input.remote.headers.as_ref(),
        input.remote.auth.as_ref(),
    )
    .await?;
    let url = create_remote_agent_route_url(
        &input.remote.url,
        &create_eve_session_route_path(input.session_id),
    )
    .map_err(RemoteDispatchError::message)?;
    let response = http
        .send(
            HttpRequest::post(url)
                .with_json_body(&body)?
                .with_headers(headers),
        )
        .await?;
    if response.ok() {
        return Ok(());
    }
    let response_code = read_remote_agent_error_code(&response);
    let permanent = response.status == 404
        || response_code.as_deref() == Some(AgentHandleError::SESSION_NOT_RESUMABLE.code);
    let compatibility_hint = if response.status == 400 && forwarded_principal.is_some() {
        " The receiver may support forwarded principals only on session creation; upgrade it before retrying."
    } else {
        ""
    };
    Err(RemoteAgentContinueRequestError {
        message: format!(
            "Remote agent \"{}\" continue-session request failed{} with HTTP {}.{compatibility_hint}",
            input.remote.name,
            if permanent { " permanently" } else { "" },
            response.status,
        ),
        delivery_ambiguous: is_ambiguous_remote_continue_status(response.status),
        retryable: !permanent,
    }
    .into())
}

fn read_remote_agent_error_code(response: &HttpResponse) -> Option<String> {
    response
        .json()?
        .get("code")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

// -------------------------------------------------------------------------------------------
// Cancel and reset
// -------------------------------------------------------------------------------------------

/// Requests cooperative cancellation of a remote child's active turn.
pub async fn cancel_remote_agent_turn(
    http: &dyn RemoteHttp,
    remote: &ResolvedRuntimeRemoteAgentNode,
    session_id: &str,
    task_id: Option<&str>,
    // Cancels every nonterminal background task owned by this child's session, mirroring the
    // `tasks: true` guard on a local `CancelCommand` (`requestWorkflowTurnCancellation`).
    tasks: Option<bool>,
    turn_id: Option<&str>,
    headers: Option<BTreeMap<String, String>>,
) -> RemoteDispatchResult<CancelTurnResult> {
    let headers = match headers {
        Some(headers) => headers,
        None => {
            resolve_remote_agent_request_headers(remote.headers.as_ref(), remote.auth.as_ref())
                .await?
        }
    };
    let url = create_remote_agent_route_url(
        &remote.url,
        &create_eve_session_cancel_route_path(session_id),
    )
    .map_err(RemoteDispatchError::message)?;
    let mut request = HttpRequest::post(url).with_headers(headers);
    if turn_id.is_some() || task_id.is_some() || tasks.is_some() {
        // eve's `JSON.stringify` drops an undefined guard; a `null` would reach the receiver.
        let mut guard = serde_json::Map::new();
        if let Some(task_id) = task_id {
            guard.insert("taskId".into(), task_id.into());
        }
        if let Some(tasks) = tasks {
            guard.insert("tasks".into(), tasks.into());
        }
        if let Some(turn_id) = turn_id {
            guard.insert("turnId".into(), turn_id.into());
        }
        request = request.with_json_body(&guard)?;
    }
    let response = http.send(request).await?;
    if !response.ok() {
        return Err(RemoteAgentCancelRequestError {
            message: format!(
                "Remote agent \"{}\" cancel-turn request failed with HTTP {}.",
                remote.name, response.status
            ),
            retryable: is_retryable_remote_cancel_status(response.status),
        }
        .into());
    }
    let Some(body) = response.json() else {
        return Err(RemoteAgentCancelRequestError {
            message: format!(
                "Remote agent \"{}\" cancel-turn response was not valid JSON.",
                remote.name
            ),
            retryable: false,
        }
        .into());
    };
    let parsed: Option<CancelTurnResponse> = serde_json::from_value(body).ok();
    match parsed.map(|response| response.result) {
        Some(CancelTurnResult::Accepted {
            session_id: accepted,
        }) if accepted == session_id => Ok(CancelTurnResult::Accepted {
            session_id: accepted,
        }),
        Some(CancelTurnResult::NoActiveTurn) => Ok(CancelTurnResult::NoActiveTurn),
        _ => Err(RemoteAgentCancelRequestError {
            message: format!(
                "Remote agent \"{}\" cancel-turn response was invalid.",
                remote.name
            ),
            retryable: false,
        }
        .into()),
    }
}

/// Retires one exact remote child session through eve's authenticated reset route.
pub async fn reset_remote_agent_session(
    http: &dyn RemoteHttp,
    remote: &ResolvedRuntimeRemoteAgentNode,
    session_id: &str,
    headers: Option<BTreeMap<String, String>>,
) -> RemoteDispatchResult<ResetSessionResult> {
    let headers = match headers {
        Some(headers) => headers,
        None => {
            resolve_remote_agent_request_headers(remote.headers.as_ref(), remote.auth.as_ref())
                .await?
        }
    };
    let url = create_remote_agent_route_url(
        &remote.url,
        &create_eve_session_reset_route_path(session_id),
    )
    .map_err(RemoteDispatchError::message)?;
    let response = http
        .send(
            HttpRequest::post(url)
                .with_json_body(&serde_json::json!({"reason": "Parent session ended"}))?
                .with_headers(headers),
        )
        .await?;
    if !response.ok() {
        return Err(RemoteDispatchError::message(format!(
            "Remote agent \"{}\" reset-session request failed with HTTP {}.",
            remote.name, response.status
        )));
    }
    let parsed: Option<ResetResponse> =
        response.json().and_then(|v| serde_json::from_value(v).ok());
    match parsed.map(|response| response.result) {
        Some(ResetSessionResult::Reset {
            previous_session_id,
        }) if previous_session_id == session_id => Ok(ResetSessionResult::Reset {
            previous_session_id,
        }),
        Some(ResetSessionResult::NoActiveSession) => Ok(ResetSessionResult::NoActiveSession),
        _ => Err(RemoteDispatchError::message(format!(
            "Remote agent \"{}\" reset-session response was invalid.",
            remote.name
        ))),
    }
}

// -------------------------------------------------------------------------------------------
// Resolution
// -------------------------------------------------------------------------------------------

/// Resolves the remote agent one action addresses, overlaying a dynamic selection's credentials
/// and coordinates when the node is dynamic.
pub fn resolve_remote_agent_for_action(
    registry: &RuntimeSubagentRegistry,
    node_id: &str,
    remote_agent_name: &str,
    dynamic_remote_agent: Option<&DynamicRemoteAgentConfig>,
    credentials: Option<&DynamicRemoteAgentCredentials>,
) -> RemoteDispatchResult<ResolvedRuntimeRemoteAgentNode> {
    let registered = registry.subagents_by_node_id.get(node_id);
    let definition = registered.map(|registered| &registered.definition);
    if let Some(config) = dynamic_remote_agent {
        let Some(definition) = definition else {
            return Err(missing_remote_agent(remote_agent_name));
        };
        let source = definition.source().clone();
        let credentials = match credentials {
            Some(credentials) => credentials.clone(),
            None => resolve_dynamic_remote_agent_credentials(config.credentials_step_id.as_deref())
                .map_err(RemoteDispatchError::message)?,
        };
        return Ok(ResolvedRuntimeRemoteAgentNode {
            name: remote_agent_name.to_string(),
            node_id: node_id.to_string(),
            description: config.description.clone(),
            auth: credentials.auth,
            forward_principal: config.forward_principal.unwrap_or(false),
            headers: credentials.headers,
            output_schema: config.output_schema.clone(),
            path: config.path.clone(),
            tool: config.tool,
            url: config.url.clone(),
            source,
        });
    }
    match definition {
        Some(ResolvedRuntimeDelegationNode::Remote(node)) => Ok(node.clone()),
        _ => Err(missing_remote_agent(remote_agent_name)),
    }
}

fn missing_remote_agent(remote_agent_name: &str) -> RemoteDispatchError {
    RemoteDispatchError::message(format!(
        "Missing remote agent \"{remote_agent_name}\" in runtime registry."
    ))
}

pub use adam_runtime::dynamic_remote_credentials::DynamicRemoteAgentCredentials;
use adam_runtime::dynamic_remote_credentials::resolve_dynamic_remote_agent_credentials;

/// Resolves authored outbound headers for a server-authored remote child event
/// (`resolveRemoteAgentStreamHeaders`).
///
/// `resolver_id` is the key persisted on the `subagent.called` event: it identifies the authored
/// credential functions, never their resolved values. Lookup order mirrors how dispatch chose the
/// key — first as a subagent node id (static remote definition), then as a `credentials_step_id`
/// in the dynamic credential registry. The matched static definition must still agree with the
/// event's `name`/`url`, so a stale or mismatched key fails closed rather than minting headers for
/// the wrong upstream.
pub async fn resolve_remote_agent_stream_headers(
    nodes: &[&RuntimeSubagentRegistry],
    name: &str,
    url: &str,
    resolver_id: Option<&str>,
    dynamic_credentials: Option<&DynamicRemoteAgentCredentials>,
) -> RemoteDispatchResult<BTreeMap<String, String>> {
    let Some(resolver_id) = resolver_id else {
        return Ok(BTreeMap::new());
    };
    for registry in nodes {
        let Some(registered) = registry.subagents_by_node_id.get(resolver_id) else {
            continue;
        };
        let ResolvedRuntimeDelegationNode::Remote(definition) = &registered.definition else {
            return Err(RemoteDispatchError::message(
                "Remote child stream resolver does not match the authored remote agent.",
            ));
        };
        if definition.name != name || definition.url != url {
            return Err(RemoteDispatchError::message(
                "Remote child stream resolver does not match the authored remote agent.",
            ));
        }
        return resolve_remote_agent_request_headers(
            definition.headers.as_ref(),
            definition.auth.as_ref(),
        )
        .await;
    }
    let credentials = match dynamic_credentials {
        Some(credentials) => credentials.clone(),
        None => resolve_dynamic_remote_agent_credentials(Some(resolver_id))
            .map_err(RemoteDispatchError::message)?,
    };
    resolve_remote_agent_request_headers(credentials.headers.as_ref(), credentials.auth.as_ref())
        .await
}

/// Merges authored static/resolver headers with the outbound auth hook's headers.
pub async fn resolve_remote_agent_request_headers(
    headers: Option<&HeadersValue>,
    auth: Option<&adam_definitions::subagent::OutboundAuthFn>,
) -> RemoteDispatchResult<BTreeMap<String, String>> {
    let mut resolved = BTreeMap::new();
    if let Some(headers) = headers {
        resolved.extend(
            headers
                .resolve()
                .await
                .map_err(RemoteDispatchError::message)?,
        );
    }
    if let Some(auth) = auth {
        resolved.extend(auth().await.map_err(RemoteDispatchError::message)?.headers);
    }
    Ok(resolved)
}

fn build_forwarded_principal_field(
    remote: &ResolvedRuntimeRemoteAgentNode,
    auth: Option<&SessionAuthContext>,
    initiator_auth: Option<&SessionAuthContext>,
) -> Option<ForwardedPrincipal> {
    if !remote.forward_principal {
        return None;
    }
    // No current principal (the request was accepted with no credentials): proceed on transport
    // trust alone.
    let current = auth?.clone();
    Some(ForwardedPrincipal {
        current,
        initiator: initiator_auth.cloned(),
    })
}

fn read_header(headers: &BTreeMap<String, String>, name: &str) -> Option<String> {
    headers
        .iter()
        .find(|(key, _)| key.to_ascii_lowercase() == name)
        .map(|(_, value)| value.clone())
}

fn set_header(headers: &mut BTreeMap<String, String>, name: &str, value: Option<String>) {
    let existing: Vec<String> = headers
        .keys()
        .filter(|key| key.to_ascii_lowercase() == name)
        .cloned()
        .collect();
    for key in existing {
        headers.remove(&key);
    }
    if let Some(value) = value {
        headers.insert(name.to_string(), value);
    }
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/remote-dispatch.test.ts`.

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use adam_definitions::source_ref::ModuleSourceRef;
    use adam_definitions::subagent::{HeadersValue, OutboundAuth};
    use adam_protocol::{JsonObject, SessionParent, SessionTurn};
    use serde_json::json;
    use std::sync::Arc;

    fn remote(url: &str) -> ResolvedRuntimeRemoteAgentNode {
        ResolvedRuntimeRemoteAgentNode {
            name: "researcher".into(),
            node_id: "node-1".into(),
            description: "researches".into(),
            auth: None,
            forward_principal: false,
            headers: None,
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url: url.into(),
            source: ModuleSourceRef::new("src", "agent/subagents/researcher"),
        }
    }

    fn action(message: &str) -> RuntimeAgentDispatchRequest {
        let mut input = JsonObject::new();
        input.insert("message".into(), JsonValue::String(message.into()));
        RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id: "call-1".into(),
            description: "researches".into(),
            input,
            name: "researcher".into(),
            node_id: "node-1".into(),
            remote_agent_name: "researcher".into(),
        }
    }

    fn session() -> HarnessSession {
        HarnessSession {
            continuation_token: "parent-token".into(),
            session_id: "parent-session".into(),
            ..Default::default()
        }
    }

    fn parent() -> SubagentParentContext {
        SubagentParentContext {
            conversation_id: Some("conv-1".into()),
            lineage: Some(SessionParent {
                call_id: "call-1".into(),
                root_session_id: "parent-session".into(),
                session_id: "parent-session".into(),
                turn: SessionTurn {
                    id: "turn-1".into(),
                    sequence: 0,
                },
            }),
            continuation_token: Some("parent-token".into()),
            trace_context: None,
            origin_audience: None,
        }
    }

    fn accepted() -> FakeRemoteHttp {
        FakeRemoteHttp::constant(
            200,
            json!({"ok": true, "sessionId": "child-1", "status": "accepted"}).to_string(),
        )
    }

    fn start<'a>(
        remote: &'a ResolvedRuntimeRemoteAgentNode,
        action: &'a RuntimeAgentDispatchRequest,
        session: &'a HarnessSession,
        parent: &'a SubagentParentContext,
    ) -> StartRemoteAgentSession<'a> {
        StartRemoteAgentSession {
            action,
            auth: None,
            callback_base_url: Some("https://parent.example"),
            origin_audience: None,
            activity_observer: None,
            initiator_auth: None,
            operation_id: Some("op-1"),
            parent: Some(parent),
            remote,
            session,
            task_id: None,
        }
    }

    #[tokio::test]
    async fn creates_a_child_session_at_the_mounted_path() {
        let http = accepted();
        let remote = remote("https://remote.example/eve/researcher");
        let action = action("go");
        let session = session();
        let parent = parent();
        let child = start_remote_agent_session(&http, start(&remote, &action, &session, &parent))
            .await
            .expect("started");
        assert_eq!(child.session_id, "child-1");
        let request = http.last_request().expect("request");
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url,
            "https://remote.example/eve/researcher/v1/session"
        );
        let body = http.last_body().expect("body");
        assert_eq!(body["mode"], json!("conversation"));
        assert_eq!(body["operationId"], json!("op-1"));
        assert_eq!(body["callback"]["callId"], json!("call-1"));
        assert_eq!(body["callback"]["token"], json!("parent-token"));
        assert_eq!(
            body["callback"]["url"],
            json!("https://parent.example/eve/v1/callback/parent-token")
        );
        assert!(
            body["message"]
                .as_str()
                .expect("message")
                .starts_with("You are the subagent \"researcher\".\nDescription: researches")
        );
    }

    #[tokio::test]
    async fn refuses_to_dispatch_without_a_callback_base_url_or_token() {
        let http = accepted();
        let remote = remote("https://remote.example");
        let action = action("go");
        let session = session();
        let parent = parent();
        let mut input = start(&remote, &action, &session, &parent);
        input.callback_base_url = None;
        assert!(
            start_remote_agent_session(&http, input)
                .await
                .unwrap_err()
                .to_string()
                .contains("callback base URL")
        );

        let session = HarnessSession {
            continuation_token: String::new(),
            ..session
        };
        let parent = SubagentParentContext {
            continuation_token: None,
            ..parent
        };
        assert!(
            start_remote_agent_session(&http, start(&remote, &action, &session, &parent))
                .await
                .unwrap_err()
                .to_string()
                .contains("parent continuation token")
        );
    }

    #[tokio::test]
    async fn rejects_a_non_2xx_or_invalid_create_response() {
        let remote = remote("https://remote.example");
        let action = action("go");
        let session = session();
        let parent = parent();
        for (http, expected) in [
            (FakeRemoteHttp::constant(503, ""), "failed with HTTP 503."),
            (
                FakeRemoteHttp::constant(200, "not json"),
                "was not valid JSON.",
            ),
            (
                FakeRemoteHttp::constant(200, json!({"ok": true}).to_string()),
                "was invalid.",
            ),
        ] {
            let error =
                start_remote_agent_session(&http, start(&remote, &action, &session, &parent))
                    .await
                    .unwrap_err()
                    .to_string();
            assert!(error.contains(expected), "got {error}");
        }
    }

    #[tokio::test]
    async fn forwards_the_principal_only_when_the_definition_opts_in() {
        let auth = SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test".into(),
            issuer: None,
            principal_id: "user-1".into(),
            principal_type: "user".into(),
            subject: None,
        };
        let action = action("go");
        let session = session();
        let parent = parent();

        let http = accepted();
        let remote = remote("https://remote.example");
        let mut input = start(&remote, &action, &session, &parent);
        input.auth = Some(&auth);
        start_remote_agent_session(&http, input)
            .await
            .expect("started");
        assert_eq!(
            http.last_body().expect("body").get("forwardedPrincipal"),
            None
        );

        let http = accepted();
        let remote = ResolvedRuntimeRemoteAgentNode {
            forward_principal: true,
            ..remote
        };
        let mut input = start(&remote, &action, &session, &parent);
        input.auth = Some(&auth);
        input.initiator_auth = Some(&auth);
        start_remote_agent_session(&http, input)
            .await
            .expect("started");
        let body = http.last_body().expect("body");
        assert_eq!(
            body["forwardedPrincipal"]["current"]["principalId"],
            json!("user-1")
        );
        assert_eq!(
            body["forwardedPrincipal"]["initiator"]["principalId"],
            json!("user-1")
        );
    }

    #[tokio::test]
    async fn resolves_authored_headers_and_outbound_auth() {
        let http = accepted();
        let remote = ResolvedRuntimeRemoteAgentNode {
            headers: Some(HeadersValue::Static(BTreeMap::from([(
                "x-tenant".to_string(),
                "acme".to_string(),
            )]))),
            auth: Some(Arc::new(|| {
                Box::pin(async {
                    Ok(OutboundAuth {
                        headers: BTreeMap::from([(
                            "authorization".to_string(),
                            "Bearer t".to_string(),
                        )]),
                    })
                })
            })),
            ..remote("https://remote.example")
        };
        let action = action("go");
        let session = session();
        let parent = parent();
        start_remote_agent_session(&http, start(&remote, &action, &session, &parent))
            .await
            .expect("started");
        let headers = http.last_request().expect("request").headers;
        assert_eq!(headers.get("x-tenant").map(String::as_str), Some("acme"));
        assert_eq!(
            headers.get("authorization").map(String::as_str),
            Some("Bearer t")
        );
        assert!(
            headers
                .get("baggage")
                .is_some_and(|b| b.contains("conversation"))
        );
    }

    #[tokio::test]
    async fn continues_a_session_by_its_immutable_id() {
        let http = FakeRemoteHttp::constant(202, "{}");
        let remote = remote("https://remote.example/eve/researcher");
        continue_remote_agent_session(
            &http,
            ContinueRemoteAgentSession {
                activity_observer: None,
                auth: None,
                callback: Some(&RemoteAgentCallback {
                    call_id: "call-1".into(),
                    subagent_name: "researcher".into(),
                    task_id: None,
                    token: "parent-token".into(),
                    url: "https://parent.example/eve/v1/callback/parent-token".into(),
                }),
                message: "again".into(),
                output_schema: None,
                remote: &remote,
                session_id: "child-1",
            },
        )
        .await
        .expect("continued");
        let request = http.last_request().expect("request");
        assert_eq!(
            request.url,
            "https://remote.example/eve/researcher/v1/session/child-1"
        );
        assert_eq!(http.last_body().expect("body")["message"], json!("again"));
    }

    #[tokio::test]
    async fn classifies_continue_failures() {
        let remote = remote("https://remote.example");
        async fn cont(
            http: &FakeRemoteHttp,
            remote: &ResolvedRuntimeRemoteAgentNode,
        ) -> RemoteDispatchResult<()> {
            continue_remote_agent_session(
                http,
                ContinueRemoteAgentSession {
                    activity_observer: None,
                    auth: None,
                    callback: None,
                    message: "x".into(),
                    output_schema: None,
                    remote,
                    session_id: "child-1",
                },
            )
            .await
        }

        let error = cont(&FakeRemoteHttp::constant(404, ""), &remote)
            .await
            .unwrap_err();
        assert!(!is_retryable_remote_agent_continue_error(&error));
        assert!(!is_ambiguous_remote_agent_continue_error(&error));
        assert!(error.to_string().contains("permanently"));

        let error = cont(
            &FakeRemoteHttp::constant(409, json!({"code": "SESSION_NOT_RESUMABLE"}).to_string()),
            &remote,
        )
        .await
        .unwrap_err();
        assert!(!is_retryable_remote_agent_continue_error(&error));

        let error = cont(&FakeRemoteHttp::constant(503, ""), &remote)
            .await
            .unwrap_err();
        assert!(is_retryable_remote_agent_continue_error(&error));
        assert!(is_ambiguous_remote_agent_continue_error(&error));

        let error = cont(&FakeRemoteHttp::constant(429, ""), &remote)
            .await
            .unwrap_err();
        assert!(is_retryable_remote_agent_continue_error(&error));
        assert!(!is_ambiguous_remote_agent_continue_error(&error));
    }

    #[tokio::test]
    async fn cancels_a_turn_and_validates_the_response() {
        let remote = remote("https://remote.example");
        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok": true, "sessionId": "child-1", "status": "accepted"}).to_string(),
        );
        assert_eq!(
            cancel_remote_agent_turn(&http, &remote, "child-1", None, None, Some("turn-1"), None)
                .await
                .expect("cancelled"),
            CancelTurnResult::Accepted {
                session_id: "child-1".into()
            }
        );
        assert_eq!(
            http.last_request().expect("request").url,
            "https://remote.example/eve/v1/session/child-1/cancel"
        );

        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok": true, "status": "no_active_turn"}).to_string(),
        );
        assert_eq!(
            cancel_remote_agent_turn(&http, &remote, "child-1", None, None, None, None)
                .await
                .expect("cancelled"),
            CancelTurnResult::NoActiveTurn
        );

        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok": true, "sessionId": "other", "status": "accepted"}).to_string(),
        );
        let error = cancel_remote_agent_turn(&http, &remote, "child-1", None, None, None, None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("was invalid"));
        assert!(!is_retryable_remote_agent_cancel_error(&error));

        let http = FakeRemoteHttp::constant(503, "");
        let error = cancel_remote_agent_turn(&http, &remote, "child-1", None, None, None, None)
            .await
            .unwrap_err();
        assert!(is_retryable_remote_agent_cancel_error(&error));
    }

    #[tokio::test]
    async fn resets_a_child_session_through_the_authenticated_route() {
        let remote = remote("https://remote.example");
        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok": true, "previousSessionId": "child-1", "status": "reset"}).to_string(),
        );
        assert_eq!(
            reset_remote_agent_session(&http, &remote, "child-1", None)
                .await
                .expect("reset"),
            ResetSessionResult::Reset {
                previous_session_id: "child-1".into()
            }
        );
        assert_eq!(
            http.last_request().expect("request").url,
            "https://remote.example/eve/v1/session/child-1/reset"
        );
        assert_eq!(
            http.last_body().expect("body")["reason"],
            json!("Parent session ended")
        );
    }

    /// `resolveRemoteAgentForAction`: "overlays a selected dynamic remote config on the compiled
    /// delegation node".
    #[tokio::test]
    async fn a_dynamic_selection_overlays_coordinates_without_losing_the_node() {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "node-1".to_string(),
            adam_runtime::subagent_registry::RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(remote("https://static.example")),
                prepared: None,
            },
        );
        let credentials_step_id = "eve:dynamic-remote-agent//selected-research";
        adam_runtime::dynamic_remote_credentials::register_dynamic_remote_agent_credentials(
            credentials_step_id,
            DynamicRemoteAgentCredentials {
                auth: Some(std::sync::Arc::new(|| {
                    Box::pin(async {
                        Ok(adam_definitions::subagent::OutboundAuth {
                            headers: BTreeMap::from([(
                                "authorization".to_string(),
                                "Bearer selected".to_string(),
                            )]),
                        })
                    })
                })),
                headers: Some(HeadersValue::Static(BTreeMap::from([(
                    "x-selected".to_string(),
                    "yes".to_string(),
                )]))),
            },
        );
        let dynamic = DynamicRemoteAgentConfig {
            credentials_step_id: Some(credentials_step_id.into()),
            description: "dynamic".into(),
            forward_principal: Some(true),
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url: "https://dynamic.example".into(),
        };
        let resolved = resolve_remote_agent_for_action(
            &registry,
            "node-1",
            "researcher",
            Some(&dynamic),
            None,
        )
        .expect("resolved");
        assert_eq!(resolved.url, "https://dynamic.example");
        assert_eq!(resolved.description, "dynamic");
        assert!(resolved.forward_principal);
        assert_eq!(resolved.node_id, "node-1");
        assert_eq!(
            resolved
                .headers
                .as_ref()
                .expect("headers")
                .resolve()
                .await
                .unwrap(),
            BTreeMap::from([("x-selected".to_string(), "yes".to_string())])
        );
        assert_eq!(
            (resolved.auth.as_ref().expect("auth"))()
                .await
                .unwrap()
                .headers,
            BTreeMap::from([("authorization".to_string(), "Bearer selected".to_string())])
        );

        assert!(
            resolve_remote_agent_for_action(&registry, "missing", "researcher", None, None)
                .is_err()
        );
    }

    /// `resolveRemoteAgentStreamHeaders`: "resolves static and dynamic authored credentials
    /// without storing them in events" (static half; the dynamic half is below, in
    /// `a_stream_resolver_resolves_dynamic_credentials_by_step_id`) and "rejects a static
    /// resolver whose authored URL does not match the event".
    #[tokio::test]
    async fn a_stream_resolver_must_match_the_authored_remote() {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "node-1".to_string(),
            adam_runtime::subagent_registry::RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(ResolvedRuntimeRemoteAgentNode {
                    auth: Some(std::sync::Arc::new(|| {
                        Box::pin(async {
                            Ok(adam_definitions::subagent::OutboundAuth {
                                headers: BTreeMap::from([(
                                    "authorization".to_string(),
                                    "Bearer static".to_string(),
                                )]),
                            })
                        })
                    })),
                    headers: Some(HeadersValue::Static(BTreeMap::from([(
                        "x-tenant".to_string(),
                        "acme".to_string(),
                    )]))),
                    ..remote("https://remote.example")
                }),
                prepared: None,
            },
        );
        let registries = [&registry];
        assert_eq!(
            resolve_remote_agent_stream_headers(
                &registries,
                "researcher",
                "https://remote.example",
                Some("node-1"),
                None
            )
            .await
            .expect("headers"),
            BTreeMap::from([
                ("authorization".to_string(), "Bearer static".to_string()),
                ("x-tenant".to_string(), "acme".to_string()),
            ])
        );
        assert!(
            resolve_remote_agent_stream_headers(
                &registries,
                "researcher",
                "https://evil.example",
                Some("node-1"),
                None
            )
            .await
            .is_err()
        );
        assert!(
            resolve_remote_agent_stream_headers(&registries, "researcher", "x", None, None)
                .await
                .expect("headers")
                .is_empty()
        );
    }

    #[test]
    fn a_dynamic_selection_whose_credentials_are_not_registered_fails_closed() {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "node-1".to_string(),
            adam_runtime::subagent_registry::RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(remote("https://static.example")),
                prepared: None,
            },
        );
        let dynamic = DynamicRemoteAgentConfig {
            credentials_step_id: Some("eve:dynamic-remote-agent//never-registered".into()),
            description: "dynamic".into(),
            forward_principal: None,
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url: "https://dynamic.example".into(),
        };
        let error = resolve_remote_agent_for_action(
            &registry,
            "node-1",
            "researcher",
            Some(&dynamic),
            None,
        )
        .expect_err("unregistered credentials");
        assert!(error.to_string().contains(
            "Dynamic remote subagent credentials function \"eve:dynamic-remote-agent//never-registered\" is not registered."
        ));
    }

    /// `resolveRemoteAgentStreamHeaders`: "resolves static and dynamic authored credentials
    /// without storing them in events" (dynamic half; the static half is above).
    #[tokio::test]
    async fn a_stream_resolver_resolves_dynamic_credentials_by_step_id() {
        let credentials_step_id = "eve:dynamic-remote-agent//stream-research";
        adam_runtime::dynamic_remote_credentials::register_dynamic_remote_agent_credentials(
            credentials_step_id,
            DynamicRemoteAgentCredentials {
                auth: Some(std::sync::Arc::new(|| {
                    Box::pin(async {
                        Ok(adam_definitions::subagent::OutboundAuth {
                            headers: BTreeMap::from([(
                                "authorization".to_string(),
                                "Bearer dynamic".to_string(),
                            )]),
                        })
                    })
                })),
                headers: None,
            },
        );
        let registry = RuntimeSubagentRegistry::default();
        let registries = [&registry];
        assert_eq!(
            resolve_remote_agent_stream_headers(
                &registries,
                "research",
                "https://dynamic.example",
                Some(credentials_step_id),
                None
            )
            .await
            .expect("headers"),
            BTreeMap::from([("authorization".to_string(), "Bearer dynamic".to_string())])
        );
    }

    // ---- eve cases, one per `it` (`describe("startRemoteAgentSession")`) ----

    fn eve_session() -> HarnessSession {
        HarnessSession {
            continuation_token: "eve:parent-token".into(),
            session_id: "parent-session".into(),
            ..Default::default()
        }
    }

    fn bare_parent(continuation_token: Option<&str>) -> SubagentParentContext {
        SubagentParentContext {
            conversation_id: None,
            lineage: None,
            continuation_token: continuation_token.map(str::to_string),
            trace_context: None,
            origin_audience: None,
        }
    }

    fn accepted_202() -> FakeRemoteHttp {
        FakeRemoteHttp::constant(
            202,
            json!({ "ok": true, "sessionId": "remote-session", "status": "accepted" }).to_string(),
        )
    }

    async fn start_with(
        http: &FakeRemoteHttp,
        remote: &ResolvedRuntimeRemoteAgentNode,
        action: &RuntimeAgentDispatchRequest,
        parent: Option<&SubagentParentContext>,
        operation_id: Option<&str>,
        task_id: Option<&str>,
    ) -> RemoteDispatchResult<RemoteAgentSessionCoordinates> {
        let session = eve_session();
        start_remote_agent_session(
            http,
            StartRemoteAgentSession {
                action,
                auth: None,
                callback_base_url: Some("https://caller.example.com"),
                origin_audience: None,
                activity_observer: None,
                initiator_auth: None,
                operation_id,
                parent,
                remote,
                session: &session,
                task_id: task_id.map(str::to_string),
            },
        )
        .await
    }

    /// eve: "carries a replay-stable operation id so the receiver can create once".
    #[tokio::test]
    async fn carries_a_replay_stable_operation_id_so_the_receiver_can_create_once() {
        let http = accepted_202();
        let remote = remote("https://remote.example.com");
        start_with(
            &http,
            &remote,
            &action("go"),
            None,
            Some("operation-1"),
            None,
        )
        .await
        .expect("started");
        assert_eq!(
            http.last_body().expect("body")["operationId"],
            "operation-1"
        );
    }

    /// eve: "binds a task id to an opaque invocation callback token".
    #[tokio::test]
    async fn binds_a_task_id_to_an_opaque_invocation_callback_token() {
        let http = accepted_202();
        let remote = remote("https://remote.example.com");
        let parent = bare_parent(Some("invocation-reply"));
        start_with(
            &http,
            &remote,
            &action("go"),
            Some(&parent),
            None,
            Some("task-1"),
        )
        .await
        .expect("started");
        let callback = &http.last_body().expect("body")["callback"];
        assert_eq!(callback["taskId"], "task-1");
        assert_eq!(callback["token"], "invocation-reply");
        assert_eq!(
            callback["url"],
            "https://caller.example.com/eve/v1/callback/invocation-reply"
        );
    }

    /// eve: "rejects the former create-session response shape".
    #[tokio::test]
    async fn rejects_the_former_create_session_response_shape() {
        let http = FakeRemoteHttp::constant(
            202,
            json!({ "ok": true, "sessionId": "remote-session" }).to_string(),
        );
        let remote = remote("https://remote.example.com");
        let error = start_with(&http, &remote, &action("go"), None, None, None)
            .await
            .expect_err("rejected");
        assert!(
            error
                .to_string()
                .contains("create-session response was invalid"),
            "{error}"
        );
    }

    /// eve: "rejects a create-session response without any sessionId".
    #[tokio::test]
    async fn rejects_a_create_session_response_without_any_sessionid() {
        let http = FakeRemoteHttp::constant(202, json!({ "ok": true }).to_string());
        let remote = remote("https://remote.example.com");
        let error = start_with(&http, &remote, &action("go"), None, None, None)
            .await
            .expect_err("rejected");
        assert!(
            error
                .to_string()
                .contains("create-session response was invalid"),
            "{error}"
        );
    }

    /// eve: "preserves a prefixed remote base path on create-session requests".
    #[tokio::test]
    async fn preserves_a_prefixed_remote_base_path_on_create_session_requests() {
        let http = accepted_202();
        let remote = remote("https://remote.example.com/eve/researcher");
        start_with(&http, &remote, &action("go"), None, None, None)
            .await
            .expect("started");
        let request = http.last_request().expect("request");
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url,
            "https://remote.example.com/eve/researcher/v1/session"
        );
    }

    /// eve: "sends a requested outputSchema on the remote create-session request".
    #[tokio::test]
    async fn sends_a_declared_outputschema_on_the_remote_create_session_request() {
        let http = accepted_202();
        let output_schema = json!({
            "properties": { "answer": { "type": "string" } },
            "required": ["answer"],
            "type": "object",
        });
        let remote = ResolvedRuntimeRemoteAgentNode {
            output_schema: output_schema.as_object().cloned(),
            ..remote("https://remote.example.com")
        };
        start_with(&http, &remote, &action("go"), None, None, None)
            .await
            .expect("started");
        let body = http.last_body().expect("body");
        assert_eq!(body["outputSchema"], output_schema);
        assert_eq!(body["mode"], "conversation");
        assert_eq!(body["capabilities"], json!({}));
    }

    /// eve: "ignores an empty requested outputSchema instead of forwarding it".
    #[tokio::test]
    async fn ignores_an_empty_model_passed_outputschema_instead_of_forwarding_it() {
        let http = accepted_202();
        let remote = remote("https://remote.example.com");
        let RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id,
            description,
            mut input,
            name,
            node_id,
            remote_agent_name,
        } = action("go")
        else {
            unreachable!("a remote agent call");
        };
        input.insert("outputSchema".into(), json!({}));
        let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id,
            description,
            input,
            name,
            node_id,
            remote_agent_name,
        };
        start_with(&http, &remote, &action, None, None, None)
            .await
            .expect("started");
        assert!(
            http.last_body()
                .expect("body")
                .get("outputSchema")
                .is_none()
        );
    }

    /// eve: "targets an active turn inbox when a callback token is supplied".
    #[tokio::test]
    async fn targets_an_active_turn_inbox_when_a_callback_token_is_supplied() {
        let http = accepted_202();
        let remote = remote("https://remote.example.com");
        let parent = bare_parent(Some("turn-inbox"));
        start_with(&http, &remote, &action("go"), Some(&parent), None, None)
            .await
            .expect("started");
        assert_eq!(
            http.last_body().expect("body")["callback"],
            json!({
                "callId": "call-1",
                "subagentName": "researcher",
                "token": "turn-inbox",
                "url": "https://caller.example.com/eve/v1/callback/turn-inbox",
            })
        );
    }

    // ---- eve cases (`describe("cancelRemoteAgentTurn")`, `describe("resetRemoteAgentSession")`) ----

    /// eve-only: "adds the Vercel automation bypass secret to callback URLs" — adam has no Vercel
    /// Deployment Protection / automation-bypass secret; see
    /// `adam-session/src/workflow_callback_url.rs`'s no-Vercel-bypass rationale, which the
    /// callback URL built by `startRemoteAgentSession`/`start_with` here reuses.
    ///
    /// eve's `createRemoteAgent()`: a static header plus bearer auth resolved per request; the
    /// counter makes each resolution distinguishable ("Bearer first", "Bearer second", ...).
    fn eve_remote(url: &str, bearer: Option<Vec<&'static str>>) -> ResolvedRuntimeRemoteAgentNode {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let tokens = bearer.unwrap_or_else(|| vec!["remote-token"]);
        ResolvedRuntimeRemoteAgentNode {
            headers: Some(HeadersValue::Static(BTreeMap::from([(
                "x-static".to_string(),
                "yes".to_string(),
            )]))),
            auth: Some(Arc::new(move || {
                let index = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let token = tokens[index.min(tokens.len() - 1)];
                Box::pin(async move {
                    Ok(OutboundAuth {
                        headers: BTreeMap::from([(
                            "authorization".to_string(),
                            format!("Bearer {token}"),
                        )]),
                    })
                })
            })),
            ..remote(url)
        }
    }

    fn sequence(responses: Vec<(u16, JsonValue)>) -> FakeRemoteHttp {
        let responses = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(
            responses,
        )));
        FakeRemoteHttp::responding(move |_| {
            let (status, body) = responses
                .lock()
                .expect("not poisoned")
                .pop_front()
                .expect("a scripted response");
            Ok(crate::http::HttpResponse {
                status,
                body: if body.is_null() {
                    String::new()
                } else {
                    body.to_string()
                },
            })
        })
    }

    /// eve: "posts to the standard cancel endpoint with freshly resolved remote auth".
    #[tokio::test]
    async fn posts_to_the_standard_cancel_endpoint_with_freshly_resolved_remote_auth() {
        let http = sequence(vec![
            (200, json!({ "ok": true, "status": "no_active_turn" })),
            (
                202,
                json!({ "ok": true, "sessionId": "remote/session id", "status": "accepted" }),
            ),
        ]);
        let remote = eve_remote("https://remote.example.com", Some(vec!["first", "second"]));
        assert_eq!(
            cancel_remote_agent_turn(&http, &remote, "remote/session id", None, None, None, None)
                .await
                .expect("cancelled"),
            CancelTurnResult::NoActiveTurn
        );
        assert_eq!(
            cancel_remote_agent_turn(&http, &remote, "remote/session id", None, None, None, None)
                .await
                .expect("cancelled"),
            CancelTurnResult::Accepted {
                session_id: "remote/session id".into()
            }
        );
        let requests = http.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, "POST");
        assert_eq!(
            requests[0].url,
            "https://remote.example.com/eve/v1/session/remote%2Fsession%20id/cancel"
        );
        assert_eq!(requests[0].body, None);
        assert_eq!(
            requests[0].headers,
            BTreeMap::from([
                ("authorization".to_string(), "Bearer first".to_string()),
                ("x-static".to_string(), "yes".to_string()),
            ])
        );
        assert_eq!(
            requests[1].headers,
            BTreeMap::from([
                ("authorization".to_string(), "Bearer second".to_string()),
                ("x-static".to_string(), "yes".to_string()),
            ])
        );
    }

    /// eve: "sends the observed child turn guard".
    #[tokio::test]
    async fn sends_the_observed_child_turn_guard() {
        let http = FakeRemoteHttp::constant(
            202,
            json!({ "ok": true, "sessionId": "child-1", "status": "accepted" }).to_string(),
        );
        let remote = eve_remote("https://remote.example.com", None);
        cancel_remote_agent_turn(
            &http,
            &remote,
            "child-1",
            None,
            None,
            Some("turn_child_7"),
            None,
        )
        .await
        .expect("cancelled");
        let request = http.last_request().expect("request");
        assert_eq!(
            request.url,
            "https://remote.example.com/eve/v1/session/child-1/cancel"
        );
        assert_eq!(
            request.body.as_deref(),
            Some(r#"{"turnId":"turn_child_7"}"#)
        );
    }

    /// eve: "forwards cancellation of a yielded child's background tasks".
    #[tokio::test]
    async fn forwards_cancellation_of_a_yielded_childs_background_tasks() {
        let http = FakeRemoteHttp::constant(
            202,
            json!({ "ok": true, "sessionId": "child-1", "status": "accepted" }).to_string(),
        );
        let remote = eve_remote("https://remote.example.com", None);
        cancel_remote_agent_turn(&http, &remote, "child-1", None, Some(true), None, None)
            .await
            .expect("cancelled");
        let request = http.last_request().expect("request");
        assert_eq!(
            request.url,
            "https://remote.example.com/eve/v1/session/child-1/cancel"
        );
        assert_eq!(request.body.as_deref(), Some(r#"{"tasks":true}"#));
    }

    /// eve: "preserves a prefixed remote base path on cancel-turn requests".
    #[tokio::test]
    async fn preserves_a_prefixed_remote_base_path_on_cancel_turn_requests() {
        let http = FakeRemoteHttp::constant(
            202,
            json!({ "ok": true, "sessionId": "remote/session id", "status": "accepted" })
                .to_string(),
        );
        let remote = eve_remote("https://remote.example.com/eve/researcher/", None);
        assert_eq!(
            cancel_remote_agent_turn(&http, &remote, "remote/session id", None, None, None, None)
                .await
                .expect("cancelled"),
            CancelTurnResult::Accepted {
                session_id: "remote/session id".into()
            }
        );
        assert_eq!(
            http.last_request().expect("request").url,
            "https://remote.example.com/eve/researcher/v1/session/remote%2Fsession%20id/cancel"
        );
    }

    /// eve: "rejects responses for a different session".
    #[tokio::test]
    async fn rejects_responses_for_a_different_session() {
        let http = FakeRemoteHttp::constant(
            202,
            json!({ "ok": true, "sessionId": "another-session", "status": "accepted" }).to_string(),
        );
        let remote = eve_remote("https://remote.example.com", None);
        let error =
            cancel_remote_agent_turn(&http, &remote, "remote-session", None, None, None, None)
                .await
                .expect_err("rejected");
        assert!(!is_retryable_remote_agent_cancel_error(&error));
    }

    /// eve: "classifies only propagation and transient HTTP failures as retryable". eve's
    /// third assertion (a bare network `TypeError`) is adam's transport error, covered by
    /// `is_retryable_remote_agent_cancel_error`'s `Http` arm.
    #[tokio::test]
    async fn classifies_only_propagation_and_transient_http_failures_as_retryable() {
        let http = sequence(vec![(503, JsonValue::Null), (404, JsonValue::Null)]);
        let remote = eve_remote("https://remote.example.com", None);
        let transient =
            cancel_remote_agent_turn(&http, &remote, "remote-session", None, None, None, None)
                .await
                .expect_err("503");
        let permanent =
            cancel_remote_agent_turn(&http, &remote, "remote-session", None, None, None, None)
                .await
                .expect_err("404");
        assert!(is_retryable_remote_agent_cancel_error(&transient));
        assert!(!is_retryable_remote_agent_cancel_error(&permanent));
    }

    /// eve: "retires the exact remote session with fresh auth and a preserved base path".
    #[tokio::test]
    async fn retires_the_exact_remote_session_with_fresh_auth_and_a_preserved_base_path() {
        let http = FakeRemoteHttp::constant(
            200,
            json!({ "ok": true, "previousSessionId": "remote/session id", "status": "reset" })
                .to_string(),
        );
        let remote = eve_remote("https://remote.example.com/eve/researcher/", None);
        assert_eq!(
            reset_remote_agent_session(&http, &remote, "remote/session id", None)
                .await
                .expect("reset"),
            ResetSessionResult::Reset {
                previous_session_id: "remote/session id".into()
            }
        );
        let request = http.last_request().expect("request");
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url,
            "https://remote.example.com/eve/researcher/v1/session/remote%2Fsession%20id/reset"
        );
        assert_eq!(
            request.body.as_deref(),
            Some(r#"{"reason":"Parent session ended"}"#)
        );
        assert_eq!(
            request.headers,
            BTreeMap::from([
                (
                    "authorization".to_string(),
                    "Bearer remote-token".to_string()
                ),
                ("content-type".to_string(), "application/json".to_string()),
                ("x-static".to_string(), "yes".to_string()),
            ])
        );
    }

    /// eve: "accepts an already inactive remote session and rejects a mismatched reset".
    #[tokio::test]
    async fn accepts_an_already_inactive_remote_session_and_rejects_a_mismatched_reset() {
        let http = sequence(vec![
            (200, json!({ "ok": true, "status": "no_active_session" })),
            (
                200,
                json!({ "ok": true, "previousSessionId": "other", "status": "reset" }),
            ),
        ]);
        let remote = eve_remote("https://remote.example.com", None);
        assert_eq!(
            reset_remote_agent_session(&http, &remote, "remote-session", None)
                .await
                .expect("no active session"),
            ResetSessionResult::NoActiveSession
        );
        let error = reset_remote_agent_session(&http, &remote, "remote-session", None)
            .await
            .expect_err("mismatched");
        assert!(
            error.to_string().contains("response was invalid"),
            "{error}"
        );
    }

    /// The trace-header, forwarded-principal and continue cases
    /// (`src/remote_dispatch/tests/eve_cases.rs`).
    mod eve_cases;
}
